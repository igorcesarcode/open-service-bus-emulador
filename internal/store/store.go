// Package store persists namespaces, entities and messages in SQLite.
//
// All writes go through a single persistent connection, which serializes them
// without lock contention and avoids database/sql transaction goroutine and
// statement-rebinding overhead. File-backed databases use a pool of persistent
// read connections so peeks and admin queries run concurrently with writes
// (WAL mode). An in-memory database shares the single persistent connection.
package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	_ "embed"
	"errors"
	"fmt"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/telemetry"
	_ "modernc.org/sqlite" // registers the "sqlite" driver
)

//go:embed schema.sql
var schema string

// schemaVersion is stored in PRAGMA user_version so already-migrated databases
// skip DDL and migration checks on startup.
const schemaVersion = 3

// bgCtx is reused for prepared statements on dedicated connections so
// database/sql and modernc.org/sqlite never allocate cancel contexts or
// watcher goroutines per query.
var bgCtx = context.Background()

// ErrNotFound reports a missing row.
var ErrNotFound = errors.New("store: not found")

// ErrClosed reports a write or read to a closed store.
var ErrClosed = errors.New("store: closed")

// Memory is the path that selects an in-memory database.
const Memory = ":memory:"

// Store is an open database.
type Store struct {
	write    *sql.DB
	read     *sql.DB
	inMemory bool

	// wconn is the single persistent write connection, serialized by repMu.
	wconn *connHandle
	// rpool holds persistent read connection handles for file-backed stores.
	rpool chan *connHandle

	// repMu serializes all operations on wconn (writes, ApplyBatch, CopyTo,
	// and reads on in-memory databases) together with gate checks and replication.
	repMu sync.Mutex

	// qmu guards the group-commit queue and lifecycle state.
	qmu        sync.Mutex
	queue      []*writeReq
	leading    bool
	closed     bool
	drainCh    chan struct{}
	closeCh    chan struct{}
	drainWG    sync.WaitGroup
	readers    sync.WaitGroup
	readersMu  sync.RWMutex
	readClosed bool

	// Reusable scratch buffers for commitSolo and commitGroup, owned by the active leader under repMu.
	soloTx     Tx
	soloDelta  txDelta
	groupTx    Tx
	groupDelta txDelta
	txDeltaBuf txDelta
	groupBuf   []*writeReq
	resultsBuf []error
	liveBuf    []int
	okIdxBuf   []int

	cache  storeCache
	writes atomic.Int64 // calls to Write, for tests

	// repl and gate are set by SetReplicator and SetGate.
	hookMu sync.RWMutex
	repl   Replicator
	gate   func() error
}

// readTxPool recycles lightweight read-only Tx structs (delta == nil).
var readTxPool = sync.Pool{
	New: func() any {
		return &Tx{readOnly: true}
	},
}

// writeReqPool recycles writeReq structs (and their buffered error channels)
// for contended concurrent writers.
var writeReqPool = sync.Pool{
	New: func() any {
		return &writeReq{done: make(chan error, 1)}
	},
}

// Open opens or creates the database at path and applies the schema.
// Use Memory for a database that lives only as long as the Store.
func Open(ctx context.Context, path string) (*Store, error) {
	s := &Store{
		inMemory: path == Memory,
		drainCh:  make(chan struct{}, 1),
		closeCh:  make(chan struct{}),
	}
	s.cache.initMaps()

	var err error
	if s.inMemory {
		if s.write, err = openMemoryDB(); err != nil {
			return nil, err
		}
		s.read = s.write
	} else {
		if s.write, err = openWriteDB(path); err != nil {
			return nil, err
		}
	}

	s.wconn = &connHandle{db: s.write}
	if err := s.wconn.ensureOpen(); err != nil {
		s.write.Close()
		return nil, fmt.Errorf("store: write conn: %w", err)
	}
	if err := s.initSchema(ctx); err != nil {
		s.wconn.close()
		s.write.Close()
		return nil, err
	}

	if !s.inMemory {
		nRead := max(4, runtime.NumCPU())
		if s.read, err = openReadDB(path, nRead); err != nil {
			s.wconn.close()
			s.write.Close()
			return nil, err
		}
		s.rpool = make(chan *connHandle, nRead)
		for range nRead {
			s.rpool <- &connHandle{db: s.read}
		}
	}

	if err := s.cache.loadFromConn(s.wconn); err != nil {
		s.Close()
		return nil, fmt.Errorf("store: loading cache: %w", err)
	}

	// Single persistent drainer goroutine handles queued writes handed off by a
	// finishing leader without spawning a goroutine per batch.
	s.drainWG.Add(1)
	go s.drainLoop()

	return s, nil
}

// initSchema creates or migrates the database schema inside a single
// transaction, gated by PRAGMA user_version.
func (s *Store) initSchema(ctx context.Context) error {
	var ver int
	if err := s.wconn.conn.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&ver); err != nil {
		return fmt.Errorf("store: reading user_version: %w", err)
	}
	if ver == schemaVersion {
		return nil
	}

	if _, err := s.wconn.conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		return fmt.Errorf("store: begin schema migration: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			s.wconn.conn.ExecContext(bgCtx, `ROLLBACK`)
		}
	}()

	// Check whether we are upgrading an existing database with a messages table.
	var hasMessages int
	if err := s.wconn.conn.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'messages'`).Scan(&hasMessages); err != nil {
		return fmt.Errorf("store: checking schema: %w", err)
	}
	if hasMessages > 0 {
		if err := s.migrateExisting(ctx); err != nil {
			return err
		}
	}
	if _, err := s.wconn.conn.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("store: applying schema: %w", err)
	}
	if _, err := s.wconn.conn.ExecContext(ctx, fmt.Sprintf(`PRAGMA user_version = %d`, schemaVersion)); err != nil {
		return fmt.Errorf("store: setting user_version: %w", err)
	}
	if _, err := s.wconn.conn.ExecContext(ctx, `COMMIT`); err != nil {
		return fmt.Errorf("store: committing schema: %w", err)
	}
	committed = true
	return nil
}

// migrateExisting upgrades an older database in place before schema.sql runs.
func (s *Store) migrateExisting(ctx context.Context) error {
	for _, col := range []struct{ name, ddl string }{
		{"origin_seq", `ALTER TABLE messages ADD COLUMN origin_seq INTEGER NOT NULL DEFAULT 0`},
		{"partition", `ALTER TABLE messages ADD COLUMN partition INTEGER NOT NULL DEFAULT 0`},
		{"blob_size", `ALTER TABLE messages ADD COLUMN blob_size INTEGER NOT NULL DEFAULT 0`},
	} {
		var n int
		err := s.wconn.conn.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM pragma_table_info('messages') WHERE name = ?`, col.name).Scan(&n)
		if err != nil {
			return fmt.Errorf("store: checking column %s: %w", col.name, err)
		}
		if n == 0 {
			if _, err := s.wconn.conn.ExecContext(ctx, col.ddl); err != nil {
				return fmt.Errorf("store: adding column %s: %w", col.name, err)
			}
		}
	}

	// Drop legacy per-row triggers, derived tables, and superseded indexes so
	// schema.sql creates the updated index definitions cleanly.
	const dropLegacy = `
		DROP TRIGGER IF EXISTS messages_size_insert;
		DROP TRIGGER IF EXISTS messages_size_delete;
		DROP TRIGGER IF EXISTS messages_size_update;
		DROP TRIGGER IF EXISTS messages_count_insert;
		DROP TRIGGER IF EXISTS messages_count_delete;
		DROP TRIGGER IF EXISTS messages_count_update;
		DROP TABLE IF EXISTS entity_sizes;
		DROP TABLE IF EXISTS entity_counts;
		DROP INDEX IF EXISTS messages_session;
		DROP INDEX IF EXISTS messages_seq;
		DROP INDEX IF EXISTS messages_order;
		DROP INDEX IF EXISTS messages_by_session;
		DROP INDEX IF EXISTS messages_expiry;
		DROP INDEX IF EXISTS messages_locked;
		DROP INDEX IF EXISTS sessions_locked;
		DROP INDEX IF EXISTS duplicates_seen;
		DROP INDEX IF EXISTS activity_log_time;
	`
	if _, err := s.wconn.conn.ExecContext(ctx, dropLegacy); err != nil {
		return fmt.Errorf("store: dropping legacy objects: %w", err)
	}
	return nil
}

func escapeURIPath(path string) string {
	return strings.NewReplacer("%", "%25", "?", "%3f", "#", "%23").Replace(path)
}

func openMemoryDB() (*sql.DB, error) {
	q := url.Values{}
	for _, p := range []string{
		"foreign_keys(ON)",
		"temp_store(MEMORY)",
		"cache_size(-65536)",
	} {
		q.Add("_pragma", p)
	}
	return openSQLite("file::memory:?"+q.Encode(), Memory, 1)
}

func openWriteDB(path string) (*sql.DB, error) {
	q := url.Values{}
	for _, p := range []string{
		"page_size(8192)",
		"journal_mode(WAL)",
		"synchronous(NORMAL)",
		"busy_timeout(10000)",
		"foreign_keys(ON)",
		"temp_store(MEMORY)",
		"cache_size(-65536)",
		"mmap_size(268435456)",
		"wal_autocheckpoint(4000)",
		"journal_size_limit(67108864)",
	} {
		q.Add("_pragma", p)
	}
	q.Set("_txlock", "immediate")
	return openSQLite("file:"+escapeURIPath(path)+"?"+q.Encode(), path, 1)
}

func openReadDB(path string, conns int) (*sql.DB, error) {
	q := url.Values{}
	for _, p := range []string{
		"query_only(ON)",
		"busy_timeout(10000)",
		"temp_store(MEMORY)",
		"cache_size(-16384)",
		"mmap_size(268435456)",
	} {
		q.Add("_pragma", p)
	}
	q.Set("_txlock", "deferred")
	return openSQLite("file:"+escapeURIPath(path)+"?"+q.Encode(), path, conns)
}

func openSQLite(dsn, path string, conns int) (*sql.DB, error) {
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("store: open %s: %w", path, err)
	}
	db.SetMaxOpenConns(conns)
	db.SetMaxIdleConns(conns)
	// Connections must never be closed: an in-memory database disappears
	// with its last connection, and persistent connHandles own them.
	db.SetConnMaxLifetime(0)
	db.SetConnMaxIdleTime(0)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("store: open %s: %w", path, err)
	}
	return db, nil
}

// Close closes the database after waiting for in-flight reads and writes.
func (s *Store) Close() error {
	s.qmu.Lock()
	if s.closed {
		s.qmu.Unlock()
		return nil
	}
	s.closed = true
	s.qmu.Unlock()

	// Wait for any active leader/drainer to finish queued writes.
	close(s.closeCh)
	s.drainWG.Wait()

	// Prevent new readers and wait for active readers to finish.
	s.readersMu.Lock()
	s.readClosed = true
	s.readersMu.Unlock()
	s.readers.Wait()

	// Wait for any solo leader currently executing under repMu.
	s.repMu.Lock()
	defer s.repMu.Unlock()

	var err error
	if s.wconn != nil {
		err = errors.Join(err, s.wconn.close())
	}
	if s.rpool != nil {
		close(s.rpool)
		for h := range s.rpool {
			err = errors.Join(err, h.close())
		}
	}
	if s.write != nil {
		err = errors.Join(err, s.write.Close())
	}
	if s.read != nil && s.read != s.write {
		err = errors.Join(err, s.read.Close())
	}
	return err
}

// maxGroup is the most writes committed together.
const maxGroup = 64

type soloKey struct{}

// WithSolo marks a context whose writes commit alone, never grouped with
// others. It is how an entity with batched operations disabled keeps each of
// its operations in a transaction of its own.
func WithSolo(ctx context.Context) context.Context {
	return context.WithValue(ctx, soloKey{}, true)
}

func solo(ctx context.Context) bool { return ctx.Value(soloKey{}) != nil }

// writeReq is a write waiting for the active leader.
type writeReq struct {
	ctx  context.Context
	fn   func(*Tx) error
	done chan error
	// enq is when the write was queued, for the time it waits for a commit.
	enq time.Time
}

// Writes returns how many times Write was called.
func (s *Store) Writes() int64 { return s.writes.Load() }

// Write runs fn in a write transaction, committing if fn returns nil.
//
// Writes that arrive while another is being committed are grouped: the
// caller that finds no writer running runs immediately (with zero queueing
// overhead when uncontended), and any writes that arrive meanwhile are
// committed together in one transaction per group, each write inside a
// savepoint that a failure rolls back alone.
func (s *Store) Write(ctx context.Context, fn func(*Tx) error) error {
	s.writes.Add(1)
	s.qmu.Lock()
	if s.closed {
		s.qmu.Unlock()
		return ErrClosed
	}
	if !s.leading {
		// Uncontended fast path: become leader directly without allocating
		// writeReq, channel, or group slices.
		s.leading = true
		s.qmu.Unlock()
		err := s.commitSolo(ctx, fn)
		s.qmu.Lock()
		if len(s.queue) == 0 {
			s.leading = false
			s.qmu.Unlock()
			return err
		}
		// Hand off remaining queued writes to the persistent drainer goroutine.
		s.qmu.Unlock()
		select {
		case s.drainCh <- struct{}{}:
		default:
		}
		return err
	}

	req := writeReqPool.Get().(*writeReq)
	req.ctx = ctx
	req.fn = fn
	if telemetry.Enabled() {
		req.enq = time.Now()
	} else {
		req.enq = time.Time{}
	}
	s.queue = append(s.queue, req)
	s.qmu.Unlock()

	err := <-req.done
	req.ctx = nil
	req.fn = nil
	writeReqPool.Put(req)
	return err
}

func (s *Store) drainLoop() {
	defer s.drainWG.Done()
	for {
		select {
		case <-s.drainCh:
			s.drainQueue()
		case <-s.closeCh:
			s.drainQueue()
			return
		}
	}
}

func (s *Store) drainQueue() {
	s.qmu.Lock()
	for len(s.queue) > 0 {
		group := s.takeGroupLocked()
		s.qmu.Unlock()
		s.commitGroup(group)
		s.qmu.Lock()
	}
	s.leading = false
	s.qmu.Unlock()
}

// takeGroupLocked removes up to maxGroup writes from the queue into a reusable
// slice, clearing consumed slots to avoid retaining references.
func (s *Store) takeGroupLocked() []*writeReq {
	n := 0
	for n < len(s.queue) && n < maxGroup {
		if solo(s.queue[n].ctx) {
			if n == 0 {
				n = 1 // A solo write goes alone.
			}
			break
		}
		n++
	}
	s.groupBuf = append(s.groupBuf[:0], s.queue[:n]...)
	rem := len(s.queue) - n
	if rem == 0 {
		clear(s.queue)
		s.queue = s.queue[:0]
	} else {
		copy(s.queue, s.queue[n:])
		clear(s.queue[rem:])
		s.queue = s.queue[:rem]
	}
	return s.groupBuf
}

// commitSolo executes a single uncontended write without savepoints or queue slices.
func (s *Store) commitSolo(ctx context.Context, fn func(*Tx) error) error {
	s.repMu.Lock()
	defer s.repMu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}
	s.hookMu.RLock()
	gate, repl := s.gate, s.repl
	s.hookMu.RUnlock()
	if gate != nil {
		if err := gate(); err != nil {
			return err
		}
	}

	if s.cache.dirty.Load() != 0 {
		if err := s.cache.reloadDirtyLocked(s.wconn, dirtyAll); err != nil {
			return fmt.Errorf("store: reloading cache: %w", err)
		}
	}

	telOn := telemetry.Enabled()
	var stats commitStats
	if telOn {
		stats = startSoloCommit(ctx)
	}

	if err := s.wconn.execNoArgs(stmtBeginImmediate); err != nil {
		err = fmt.Errorf("store: begin: %w", err)
		if telOn {
			stats.finishSolo(err)
		}
		return err
	}

	var stmts []Stmt
	s.soloDelta.reset()
	t := &s.soloTx
	*t = Tx{s: s, h: s.wconn, inTx: true, delta: &s.soloDelta}
	if repl != nil {
		t.rec = &stmts
	}

	var fnStart time.Time
	if telOn {
		fnStart = time.Now()
	}
	err := s.callWrite(fn, t)
	if telOn {
		stats.fn = time.Since(fnStart)
		stats.stmts = t.stmtCount
	}
	after := t.after
	t.after = nil
	t.rec = nil
	if err != nil {
		_ = s.wconn.execNoArgs(stmtRollback)
		if telOn {
			stats.finishSolo(err)
		}
		return err
	}

	// Flush coalesced sequence allocations before committing.
	seqStmts, err := s.soloDelta.flushSeqs(s.wconn, repl != nil)
	if err != nil {
		_ = s.wconn.execNoArgs(stmtRollback)
		if telOn {
			stats.finishSolo(err)
		}
		return err
	}
	if repl != nil && len(seqStmts) > 0 {
		stmts = append(stmts, seqStmts...)
	}

	var commitStart time.Time
	if telOn {
		commitStart = time.Now()
	}
	if err := s.wconn.execNoArgs(stmtCommit); err != nil {
		_ = s.wconn.execNoArgs(stmtRollback)
		err = fmt.Errorf("store: commit: %w", err)
		if telOn {
			stats.commit = time.Since(commitStart)
			stats.finishSolo(err)
		}
		return err
	}
	if telOn {
		stats.commit = time.Since(commitStart)
	}

	s.soloDelta.commit(&s.cache)
	if telOn {
		stats.finishSolo(nil)
	}
	for _, afterFn := range after {
		afterFn()
	}
	if repl == nil || len(stmts) == 0 {
		return nil
	}
	return repl(bgCtx, stmts)
}

func (s *Store) commitGroup(group []*writeReq) {
	if cap(s.resultsBuf) < len(group) {
		s.resultsBuf = make([]error, len(group))
	} else {
		s.resultsBuf = s.resultsBuf[:len(group)]
		clear(s.resultsBuf)
	}
	results := s.resultsBuf
	// Deliver results AFTER releasing repMu so woken waiters do not bounce on repMu.
	defer func() {
		for i, req := range group {
			req.done <- results[i]
		}
		clear(group)
	}()

	s.repMu.Lock()
	defer s.repMu.Unlock()
	s.hookMu.RLock()
	gate, repl := s.gate, s.repl
	s.hookMu.RUnlock()

	s.liveBuf = s.liveBuf[:0]
	for i, req := range group {
		switch {
		case req.ctx.Err() != nil:
			results[i] = req.ctx.Err()
		case gate != nil:
			if err := gate(); err != nil {
				results[i] = err
				continue
			}
			s.liveBuf = append(s.liveBuf, i)
		default:
			s.liveBuf = append(s.liveBuf, i)
		}
	}
	live := s.liveBuf
	if len(live) == 0 {
		return
	}

	if s.cache.dirty.Load() != 0 {
		if err := s.cache.reloadDirtyLocked(s.wconn, dirtyAll); err != nil {
			rerr := fmt.Errorf("store: reloading cache: %w", err)
			for _, i := range live {
				results[i] = rerr
			}
			return
		}
	}

	telOn := telemetry.Enabled()
	var stats commitStats
	if telOn {
		stats = startCommit(group, live)
		defer func() { stats.finish(results, live) }()
	}

	if err := s.wconn.execNoArgs(stmtBeginImmediate); err != nil {
		for _, i := range live {
			results[i] = fmt.Errorf("store: begin: %w", err)
		}
		return
	}

	var all []Stmt
	var afters []func()
	s.groupDelta.reset()
	s.okIdxBuf = s.okIdxBuf[:0]
	useSavepoint := len(live) > 1
	totalStmts := 0

	if !useSavepoint {
		// Single live write in group: run directly into groupDelta without
		// savepoints or txDeltaBuf merge overhead.
		i := live[0]
		t := &s.groupTx
		*t = Tx{s: s, h: s.wconn, inTx: true, delta: &s.groupDelta}
		if repl != nil {
			t.rec = &all
		}
		var fnStart time.Time
		if telOn {
			fnStart = time.Now()
		}
		err := s.callWrite(group[i].fn, t)
		if telOn {
			stats.fn = time.Since(fnStart)
		}
		totalStmts = t.stmtCount
		afters = t.after
		t.after = nil
		t.rec = nil
		if err != nil {
			results[i] = err
			_ = s.wconn.execNoArgs(stmtRollback)
			return
		}
		s.okIdxBuf = append(s.okIdxBuf, i)
	} else {
		for _, i := range live {
			s.txDeltaBuf.reset()
			t := &s.groupTx
			*t = Tx{s: s, h: s.wconn, inTx: true, delta: &s.txDeltaBuf, group: &s.groupDelta}
			var stmts []Stmt
			if repl != nil {
				t.rec = &stmts
			}
			if err := s.wconn.execNoArgs(stmtSavepoint); err != nil {
				results[i] = fmt.Errorf("store: savepoint: %w", err)
				continue
			}
			var fnStart time.Time
			if telOn {
				fnStart = time.Now()
			}
			err := s.callWrite(group[i].fn, t)
			if telOn {
				stats.fn += time.Since(fnStart)
			}
			totalStmts += t.stmtCount
			if err != nil {
				if rerr := s.wconn.execNoArgs(stmtRollbackTo); rerr != nil {
					err = errors.Join(err, rerr)
				}
			}
			if rerr := s.wconn.execNoArgs(stmtRelease); rerr != nil && err == nil {
				err = rerr
			}
			if err != nil {
				results[i] = err
				continue
			}
			s.txDeltaBuf.mergeInto(&s.groupDelta)
			s.okIdxBuf = append(s.okIdxBuf, i)
			if len(t.after) > 0 {
				afters = append(afters, t.after...)
			}
			if repl != nil && len(stmts) > 0 {
				all = append(all, stmts...)
			}
		}
	}

	okIdx := s.okIdxBuf
	if len(okIdx) == 0 {
		_ = s.wconn.execNoArgs(stmtRollback)
		return
	}

	seqStmts, err := s.groupDelta.flushSeqs(s.wconn, repl != nil)
	if err != nil {
		_ = s.wconn.execNoArgs(stmtRollback)
		for _, i := range okIdx {
			results[i] = fmt.Errorf("store: flush sequences: %w", err)
		}
		return
	}
	if repl != nil && len(seqStmts) > 0 {
		all = append(all, seqStmts...)
	}

	if telOn {
		stats.stmts = totalStmts
	}
	var commitStart time.Time
	if telOn {
		commitStart = time.Now()
	}
	if err := s.wconn.execNoArgs(stmtCommit); err != nil {
		_ = s.wconn.execNoArgs(stmtRollback)
		if telOn {
			stats.commit = time.Since(commitStart)
		}
		for _, i := range okIdx {
			results[i] = fmt.Errorf("store: commit: %w", err)
		}
		return
	}
	if telOn {
		stats.commit = time.Since(commitStart)
	}

	s.groupDelta.commit(&s.cache)
	for _, fn := range afters {
		fn()
	}
	if repl == nil || len(all) == 0 {
		return
	}
	if err := repl(bgCtx, all); err != nil {
		for _, i := range okIdx {
			results[i] = err
		}
	}
}

// callWrite runs fn, turning a panic into an error so that one bad write
// does not take the writer goroutine down.
func (s *Store) callWrite(fn func(*Tx) error, t *Tx) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("store: write panicked: %v", r)
		}
	}()
	return fn(t)
}

// acquireRead checks out a persistent read connection handle. On :memory:, it
// locks repMu and returns wconn. The caller must call releaseRead.
func (s *Store) acquireRead(ctx context.Context) (*connHandle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.readersMu.RLock()
	if s.readClosed {
		s.readersMu.RUnlock()
		return nil, ErrClosed
	}
	s.readers.Add(1)
	s.readersMu.RUnlock()

	if s.inMemory {
		s.repMu.Lock()
		return s.wconn, nil
	}
	// Fast non-blocking checkout.
	select {
	case h := <-s.rpool:
		return h, nil
	default:
	}
	select {
	case h := <-s.rpool:
		return h, nil
	case <-ctx.Done():
		s.readers.Done()
		return nil, ctx.Err()
	}
}

func (s *Store) releaseRead(h *connHandle) {
	if s.inMemory {
		s.repMu.Unlock()
	} else {
		s.rpool <- h
	}
	s.readers.Done()
}

// ensureCacheClean reloads any dirty cache subsets in mask exclusively from
// s.wconn under s.repMu, protected against concurrent Store.Close.
func (s *Store) ensureCacheClean(mask uint32) error {
	if s.cache.dirty.Load()&mask == 0 {
		return nil
	}
	s.readersMu.RLock()
	if s.readClosed {
		s.readersMu.RUnlock()
		return ErrClosed
	}
	s.readers.Add(1)
	s.readersMu.RUnlock()
	defer s.readers.Done()

	s.repMu.Lock()
	defer s.repMu.Unlock()
	return s.cache.reloadDirtyLocked(s.wconn, mask)
}

// Read runs fn in a read-only transaction. The SQLite connection and DEFERRED
// read transaction are acquired lazily on the first SQL statement, so pure
// in-memory reads (CountMessages, EntitySize, cached MessageHeaderByLock) pay
// zero connection or transaction overhead.
func (s *Store) Read(ctx context.Context, fn func(*Tx) error) (retErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.readersMu.RLock()
	if s.readClosed {
		s.readersMu.RUnlock()
		return ErrClosed
	}
	s.readers.Add(1)
	s.readersMu.RUnlock()
	defer s.readers.Done()

	t := readTxPool.Get().(*Tx)
	t.s = s
	t.readCtx = ctx
	panicked := true
	defer func() {
		h := t.h
		inTx := t.inTx
		var after []func()
		if !panicked {
			after = t.after
		}
		t.s = nil
		t.h = nil
		t.readCtx = nil
		t.readEpoch = 0
		t.inTx = false
		t.after = nil
		readTxPool.Put(t)

		if h != nil {
			if inTx {
				if panicked || retErr != nil {
					_ = h.execNoArgs(stmtRollback)
				} else if cerr := h.execNoArgs(stmtCommit); cerr != nil {
					_ = h.execNoArgs(stmtRollback)
					retErr = fmt.Errorf("store: commit: %w", cerr)
				}
			}
			if s.inMemory {
				s.repMu.Unlock()
			} else {
				s.rpool <- h
			}
		}
		if !panicked && retErr == nil {
			for _, afterFn := range after {
				afterFn()
			}
		}
	}()

	retErr = fn(t)
	panicked = false
	return retErr
}

// Tx is a database transaction.
type Tx struct {
	s         *Store
	h         *connHandle
	readOnly  bool
	readCtx   context.Context
	readEpoch uint64 // storeCache.lockEpoch captured before BEGIN DEFERRED
	inTx      bool

	// rec, when not nil, collects the statements that change the database,
	// for replication.
	rec *[]Stmt
	// stmtCount is the number of statements that changed the database.
	stmtCount int
	// after are run once the transaction has committed.
	after []func()

	// delta holds this Tx's uncommitted cache changes (nil on read-only Txs);
	// group (non-nil in commitGroup) holds earlier accepted Txs' changes in
	// the same SQLite tx.
	delta *txDelta
	group *txDelta
}

func (t *Tx) writeDelta() *txDelta {
	if t.readOnly {
		return nil
	}
	return t.delta
}

// ensureCacheClean reloads any dirty cache subsets in mask exclusively from
// s.wconn under s.repMu. Write Txs always reload dirtyAll before BEGIN IMMEDIATE.
func (t *Tx) ensureCacheClean(mask uint32) error {
	if t.s.cache.dirty.Load()&mask == 0 {
		return nil
	}
	if !t.readOnly {
		return nil
	}
	if t.s.inMemory && t.h != nil {
		// On :memory: with t.h != nil, Store.Read already holds repMu and t.h == wconn
		// with no uncommitted writes.
		return t.s.cache.reloadDirtyLocked(t.s.wconn, mask)
	}
	t.s.repMu.Lock()
	defer t.s.repMu.Unlock()
	return t.s.cache.reloadDirtyLocked(t.s.wconn, mask)
}

// ensureConn lazily acquires a read connection and starts a DEFERRED read
// transaction for read-only Txs. Write Txs always have h and inTx set up front.
func (t *Tx) ensureConn() (*connHandle, error) {
	if t.h != nil {
		return t.h, nil
	}
	if t.readCtx != nil {
		if err := t.readCtx.Err(); err != nil {
			return nil, err
		}
	}
	if t.s.inMemory {
		t.s.repMu.Lock()
		t.h = t.s.wconn
	} else {
		select {
		case h := <-t.s.rpool:
			t.h = h
		default:
			ctx := t.readCtx
			if ctx == nil {
				ctx = bgCtx
			}
			select {
			case h := <-t.s.rpool:
				t.h = h
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	// Capture lockEpoch BEFORE starting the DEFERRED transaction so no
	// WAL snapshot acquired inside this Tx can outdate our epoch check.
	t.readEpoch = t.s.cache.lockEpoch.Load()
	if err := t.h.execNoArgs(stmtBeginDeferred); err != nil {
		if t.s.inMemory {
			t.s.repMu.Unlock()
		} else {
			t.s.rpool <- t.h
		}
		t.h = nil
		return nil, fmt.Errorf("store: begin: %w", err)
	}
	t.inTx = true
	return t.h, nil
}

// AfterCommit schedules fn to run after the transaction commits. It does
// not run if the transaction fails or is rolled back, and it runs on the
// goroutine that commits, so it must be quick and must not write.
func (t *Tx) AfterCommit(fn func()) { t.after = append(t.after, fn) }

// AfterCommitFirst is AfterCommit for a function that must run before the
// ones already scheduled.
func (t *Tx) AfterCommitFirst(fn func()) { t.after = append([]func(){fn}, t.after...) }

// execPrepared executes fixed statement id using the first n entries already
// populated in h.nv (where h came from t.ensureConn). When replication is
// active, it snapshots those arguments before h.nv is cleared.
func (t *Tx) execPrepared(h *connHandle, id stmtID, n int) (driver.Result, error) {
	var recArgs []any
	if t.rec != nil {
		recArgs = make([]any, n)
		for i := range n {
			v := h.nv[i].Value
			if b, ok := v.([]byte); ok && len(b) > 0 {
				cp := make([]byte, len(b))
				copy(cp, b)
				v = cp
			}
			recArgs[i] = v
		}
	}
	res, err := h.execPreparedNV(id, n)
	if err == nil {
		t.stmtCount++
		if t.rec != nil {
			*t.rec = append(*t.rec, Stmt{Query: stmtSQL[id], Args: recArgs})
		}
	}
	return res, err
}

func placeholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}
