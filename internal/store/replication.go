package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
)

// Stmt is a statement that changed the database, with its arguments, as a
// write transaction ran it. Replaying the statements of a transaction, in
// order, on a database that began identical makes it identical again.
type Stmt struct {
	Query string
	Args  []any
}

// Replicator receives the statements of every committed write transaction,
// in commit order, while the store still orders its writes: the next write
// does not start until it returns. An error is returned to the writer, whose
// transaction has already committed.
type Replicator func(ctx context.Context, stmts []Stmt) error

// ErrThrottled is returned by a write that a gate refused.
var ErrThrottled = errors.New("store: writes are throttled")

// SetReplicator sets, or with nil removes, the function that receives the
// statements of committed writes.
func (s *Store) SetReplicator(r Replicator) {
	s.hookMu.Lock()
	s.repl = r
	s.hookMu.Unlock()
}

// SetGate sets, or with nil removes, a function consulted before every
// write; an error it returns is the write's error and nothing is written.
func (s *Store) SetGate(g func() error) {
	s.hookMu.Lock()
	s.gate = g
	s.hookMu.Unlock()
}

// ApplyBatch runs the statements of one replicated transaction, in one
// transaction of this store, directly on the persistent write connection.
func (s *Store) ApplyBatch(ctx context.Context, stmts []Stmt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.repMu.Lock()
	defer s.repMu.Unlock()

	if err := s.wconn.execNoArgs(stmtBeginImmediate); err != nil {
		return fmt.Errorf("store: begin: %w", err)
	}
	for _, st := range stmts {
		var err error
		if id, ok := stmtBySQL[st.Query]; ok {
			_, err = s.wconn.execID(id, st.Args...)
		} else {
			_, err = s.wconn.execDyn(true, st.Query, st.Args...)
		}
		if err != nil {
			_ = s.wconn.execNoArgs(stmtRollback)
			return fmt.Errorf("store: replaying %q: %w", firstLine(st.Query), err)
		}
	}
	if err := s.wconn.execNoArgs(stmtCommit); err != nil {
		_ = s.wconn.execNoArgs(stmtRollback)
		return fmt.Errorf("store: commit: %w", err)
	}
	s.cache.invalidateForReplay()
	return nil
}

func firstLine(q string) string {
	q = strings.TrimSpace(q)
	if i := strings.IndexByte(q, '\n'); i >= 0 {
		q = q[:i]
	}
	return q
}

// tables lists the tables a copy has to carry.
func tables(ctx context.Context, h *connHandle) ([]string, error) {
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	rows, err := h.conn.QueryContext(ctx, `SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func (s *Store) resetLocked(ctx context.Context) error {
	names, err := tables(ctx, s.wconn)
	if err != nil {
		return err
	}
	if err := s.wconn.execNoArgs(stmtBeginImmediate); err != nil {
		return err
	}
	for _, n := range names {
		if _, err := s.wconn.conn.ExecContext(ctx, `DELETE FROM "`+n+`"`); err != nil {
			_ = s.wconn.execNoArgs(stmtRollback)
			return err
		}
	}
	if err := s.wconn.execNoArgs(stmtCommit); err != nil {
		_ = s.wconn.execNoArgs(stmtRollback)
		return err
	}
	s.cache.invalidateForReplay()
	return nil
}

// CopyTo replaces the contents of dst with those of s, and runs after, if it
// is not nil, while s accepts no writes, so that nothing committed after the
// copy and before after is missed.
func (s *Store) CopyTo(ctx context.Context, dst *Store, after func()) error {
	s.repMu.Lock()
	defer s.repMu.Unlock()
	dst.repMu.Lock()
	defer dst.repMu.Unlock()
	if err := dst.resetLocked(ctx); err != nil {
		return err
	}
	names, err := tables(ctx, s.wconn)
	if err != nil {
		return err
	}
	if err := dst.wconn.execNoArgs(stmtBeginImmediate); err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = dst.wconn.execNoArgs(stmtRollback)
		}
	}()
	// Rows reference their entities or messages, which may be copied later.
	if _, err := dst.wconn.conn.ExecContext(ctx, `PRAGMA defer_foreign_keys = ON`); err != nil {
		return err
	}
	for _, name := range names {
		if err := copyTable(ctx, s.wconn, dst.wconn, name); err != nil {
			return fmt.Errorf("store: copying %s: %w", name, err)
		}
	}
	if err := dst.wconn.execNoArgs(stmtCommit); err != nil {
		return err
	}
	committed = true
	if err := dst.cache.loadFromConn(dst.wconn); err != nil {
		return err
	}
	if after != nil {
		after()
	}
	return nil
}

// copyTable copies all rows of name from src to dst using chunked multi-row
// INSERT statements (up to 64 rows per statement).
func copyTable(ctx context.Context, src, dst *connHandle, name string) error {
	rows, err := src.conn.QueryContext(ctx, `SELECT * FROM "`+name+`"`)
	if err != nil {
		return err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return err
	}
	ncols := len(cols)
	quoted := make([]string, ncols)
	for i, c := range cols {
		quoted[i] = `"` + c + `"`
	}
	prefix := `INSERT INTO "` + name + `" (` + strings.Join(quoted, ", ") + `) VALUES `
	rowTuple := `(` + placeholders(ncols) + `)`

	// Keep bound parameters well below SQLite's MAX_VARIABLE_NUMBER (32766).
	const batchRows = 64
	var sb strings.Builder
	sb.WriteString(prefix)
	for i := range batchRows {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(rowTuple)
	}
	batchStmt, err := dst.conn.PrepareContext(ctx, sb.String())
	if err != nil {
		return err
	}
	defer batchStmt.Close()

	singleStmt, err := dst.conn.PrepareContext(ctx, prefix+rowTuple)
	if err != nil {
		return err
	}
	defer singleStmt.Close()

	vals := make([]any, ncols)
	ptrs := make([]any, ncols)
	for i := range vals {
		ptrs[i] = &vals[i]
	}

	buf := make([]any, 0, batchRows*ncols)
	buffered := 0
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return err
		}
		// Copy []byte slices because rows.Scan may reuse buffers on some drivers.
		for _, v := range vals {
			if b, ok := v.([]byte); ok {
				cp := make([]byte, len(b))
				copy(cp, b)
				buf = append(buf, cp)
			} else {
				buf = append(buf, v)
			}
		}
		buffered++
		if buffered == batchRows {
			if _, err := batchStmt.ExecContext(ctx, buf...); err != nil {
				return err
			}
			buf = buf[:0]
			buffered = 0
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for i := range buffered {
		off := i * ncols
		if _, err := singleStmt.ExecContext(ctx, buf[off:off+ncols]...); err != nil {
			return err
		}
	}
	return nil
}

// Ref is a store that can be replaced while others use it: a Geo-Replication
// promotion swaps the store of a running namespace for its replica. Its
// Read and Write run on the current store.
type Ref struct {
	p atomic.Pointer[Store]
}

// NewRef returns a Ref to s.
func NewRef(s *Store) *Ref {
	r := &Ref{}
	r.p.Store(s)
	return r
}

// Get returns the current store.
func (r *Ref) Get() *Store { return r.p.Load() }

// Set makes s the current store.
func (r *Ref) Set(s *Store) { r.p.Store(s) }

// Read runs fn in a read-only transaction of the current store.
func (r *Ref) Read(ctx context.Context, fn func(*Tx) error) error { return r.p.Load().Read(ctx, fn) }

// Write runs fn in a write transaction of the current store.
func (r *Ref) Write(ctx context.Context, fn func(*Tx) error) error { return r.p.Load().Write(ctx, fn) }

// FastCounts returns the message counts of entityID from the current store's
// in-memory stats cache without opening a database transaction.
func (r *Ref) FastCounts(entityID int64) (Counts, error) { return r.p.Load().FastCounts(entityID) }

// FastEntitySize returns the total payload bytes stored for entityID from the
// current store's in-memory stats cache without opening a database transaction.
func (r *Ref) FastEntitySize(entityID int64) (int64, error) {
	return r.p.Load().FastEntitySize(entityID)
}

// HasAvailable reports whether an unlocked or lock-expired deliverable message
// exists matching q on the current store, using an O(1) in-memory empty fast
// path and a non-transactional read fallback.
func (r *Ref) HasAvailable(ctx context.Context, q AvailableQuery) (bool, error) {
	return r.p.Load().HasAvailable(ctx, q)
}

// TimerProbe summarizes pending timer work on the current store without
// reading message payloads or opening a transaction.
func (r *Ref) TimerProbe(ctx context.Context, now, last int64) (TimerProbeResult, error) {
	return r.p.Load().TimerProbe(ctx, now, last)
}
