package store

import (
	"database/sql"
	"slices"
	"sync"
	"sync/atomic"
)

// entityStat holds message counts and stored payload bytes for one entity.
type entityStat struct {
	// counts[subqueue][state], where subqueue in 0..2 and state in 0..2.
	counts    [3][3]int64
	sizeBytes [3]int64
}

func (e *entityStat) add(subqueue, state int, deltaCount, deltaSize int64) {
	if subqueue >= 0 && subqueue < 3 {
		e.sizeBytes[subqueue] += deltaSize
		if state >= 0 && state < 3 {
			e.counts[subqueue][state] += deltaCount
		}
	}
}

func (e *entityStat) addStat(o *entityStat) {
	for sq := range 3 {
		e.sizeBytes[sq] += o.sizeBytes[sq]
		for st := range 3 {
			e.counts[sq][st] += o.counts[sq][st]
		}
	}
}

func (e *entityStat) toCounts() Counts {
	var c Counts
	c.Active = e.counts[SubqueueActive][StateActive]
	c.Deferred = e.counts[SubqueueActive][StateDeferred]
	c.Scheduled = e.counts[SubqueueActive][StateScheduled]
	c.DeadLetter = e.counts[SubqueueDeadLetter][StateActive] +
		e.counts[SubqueueDeadLetter][StateDeferred] +
		e.counts[SubqueueDeadLetter][StateScheduled]
	c.TransferDeadLetter = e.counts[SubqueueTransferDLQ][StateActive] +
		e.counts[SubqueueTransferDLQ][StateDeferred] +
		e.counts[SubqueueTransferDLQ][StateScheduled]
	c.SizeBytes = e.sizeBytes[0] + e.sizeBytes[1] + e.sizeBytes[2]
	return c
}

func (e *entityStat) totalSize() int64 {
	return e.sizeBytes[0] + e.sizeBytes[1] + e.sizeBytes[2]
}

// tokenKey is a zero-alloc map key for lock tokens up to 32 bytes (UUIDs are 16).
type tokenKey struct {
	n uint8
	b [32]byte
}

func makeTokenKey(tok []byte) (tokenKey, bool) {
	if len(tok) == 0 || len(tok) > 32 {
		return tokenKey{}, false
	}
	var k tokenKey
	k.n = uint8(len(tok))
	copy(k.b[:], tok)
	return k, true
}

func (k tokenKey) bytes() []byte {
	out := make([]byte, k.n)
	copy(out, k.b[:k.n])
	return out
}

// lockEntry caches header metadata for an active message lock.
type lockEntry struct {
	id          int64
	entityID    int64
	subqueue    int
	seq         int64
	state       int
	sessionID   string
	messageID   string
	enqueuedAt  int64
	visibleAt   int64
	expiresAt   int64
	delivery    int
	token       tokenKey
	lockedUntil int64
	dlSource    string
	partition   int
	payloadLen  int64
	hasBlob     bool
}

func lockEntryFromMessage(m *Message, tk tokenKey, payloadLen int64, hasBlob bool) lockEntry {
	return lockEntry{
		id:          m.ID,
		entityID:    m.EntityID,
		subqueue:    m.Subqueue,
		seq:         m.Seq,
		state:       m.State,
		sessionID:   m.SessionID,
		messageID:   m.MessageID,
		enqueuedAt:  m.EnqueuedAt,
		visibleAt:   m.VisibleAt,
		expiresAt:   m.ExpiresAt,
		delivery:    m.DeliveryCount,
		token:       tk,
		lockedUntil: m.LockedUntil,
		dlSource:    m.DeadLetterSource,
		partition:   m.Partition,
		payloadLen:  payloadLen,
		hasBlob:     hasBlob,
	}
}

func (e *lockEntry) toMessage() *Message {
	return &Message{
		ID:               e.id,
		EntityID:         e.entityID,
		Subqueue:         e.subqueue,
		Seq:              e.seq,
		State:            e.state,
		SessionID:        e.sessionID,
		MessageID:        e.messageID,
		EnqueuedAt:       e.enqueuedAt,
		VisibleAt:        e.visibleAt,
		ExpiresAt:        e.expiresAt,
		DeliveryCount:    e.delivery,
		LockToken:        e.token.bytes(),
		LockedUntil:      e.lockedUntil,
		DeadLetterSource: e.dlSource,
		Partition:        e.partition,
	}
}

// msgMeta tracks immutable/current metadata of messages touched within one Tx
// so subsequent DeleteMessage/UpdateMessage/ActivateMessage/DeferMessage calls
// update stats without an extra SELECT.
type msgMeta struct {
	id         int64
	entityID   int64
	subqueue   int
	state      int
	payloadLen int64
	hasBlob    bool
}

type lockOpKind uint8

const (
	lockOpSet lockOpKind = iota + 1
	lockOpRenew
	lockOpDelByID
	lockOpSessionRenew
	lockOpSessionUnlock
	lockOpDelEntity
	lockOpInvalidate
)

type lockOp struct {
	kind        lockOpKind
	entry       lockEntry
	id          int64
	entityID    int64
	sessionID   string
	lockedUntil int64
	now         int64
}

// storeCache holds committed in-memory stats, sequence counters, parent links,
// lock metadata, and earliest message lock expiry.
type storeCache struct {
	mu            sync.RWMutex
	stats         map[int64]*entityStat
	parents       map[int64]int64
	seqs          map[int64]int64
	locks         map[tokenKey]*lockEntry
	locksByID     map[int64]tokenKey
	locksComplete bool

	// dirty flags are set on ApplyBatch (replica replay) so caches rebuild
	// lazily on demand without slowing down statement replay.
	statsDirty atomic.Bool
	seqsDirty  atomic.Bool

	// minLocked is the earliest known messages.locked_until > 0, 0 if none,
	// or 1 if unknown and SQL should be probed once.
	minLocked atomic.Int64
}

func (c *storeCache) initMaps() {
	c.stats = make(map[int64]*entityStat)
	c.parents = make(map[int64]int64)
	c.seqs = make(map[int64]int64)
	c.locks = make(map[tokenKey]*lockEntry)
	c.locksByID = make(map[int64]tokenKey)
	c.locksComplete = true
}

func (c *storeCache) invalidateForReplay() {
	c.statsDirty.Store(true)
	c.seqsDirty.Store(true)
	c.minLocked.Store(1)
	c.mu.Lock()
	clear(c.locks)
	clear(c.locksByID)
	c.locksComplete = false
	c.mu.Unlock()
}

func (c *storeCache) applyLockOpLocked(op lockOp) {
	switch op.kind {
	case lockOpInvalidate:
		clear(c.locks)
		clear(c.locksByID)
		c.locksComplete = false
	case lockOpSet:
		if oldTK, ok := c.locksByID[op.entry.id]; ok {
			delete(c.locks, oldTK)
		}
		e := op.entry
		c.locks[e.token] = &e
		c.locksByID[e.id] = e.token
	case lockOpRenew:
		if tk, ok := c.locksByID[op.id]; ok {
			if e := c.locks[tk]; e != nil {
				e.lockedUntil = op.lockedUntil
			}
		}
	case lockOpDelByID:
		if tk, ok := c.locksByID[op.id]; ok {
			delete(c.locks, tk)
			delete(c.locksByID, op.id)
		}
	case lockOpSessionRenew:
		for _, e := range c.locks {
			if e.entityID == op.entityID && e.sessionID == op.sessionID && e.lockedUntil > 0 && e.lockedUntil > op.now {
				e.lockedUntil = op.lockedUntil
			}
		}
	case lockOpSessionUnlock:
		for tk, e := range c.locks {
			if e.entityID == op.entityID && e.sessionID == op.sessionID {
				delete(c.locks, tk)
				delete(c.locksByID, e.id)
			}
		}
	case lockOpDelEntity:
		for tk, e := range c.locks {
			if e.entityID == op.entityID {
				delete(c.locks, tk)
				delete(c.locksByID, e.id)
			}
		}
	}
}

func (c *storeCache) loadFromConn(h *connHandle) error {
	stats := make(map[int64]*entityStat)
	parents := make(map[int64]int64)
	seqs := make(map[int64]int64)
	locks := make(map[tokenKey]*lockEntry)
	locksByID := make(map[int64]tokenKey)
	locksComplete := true

	if err := h.ensureOpen(); err != nil {
		return err
	}

	// 1. Entities: parent links & next_seq.
	rows, err := h.conn.QueryContext(bgCtx, `SELECT id, COALESCE(parent_id, 0), next_seq FROM entities`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var id, parentID, nextSeq int64
		if err := rows.Scan(&id, &parentID, &nextSeq); err != nil {
			rows.Close()
			return err
		}
		if parentID != 0 {
			parents[id] = parentID
		}
		seqs[id] = nextSeq
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	// 2. Single GROUP BY scan for message counts & payload sizes.
	rows, err = h.conn.QueryContext(bgCtx, `SELECT entity_id, subqueue, state, COUNT(*),
		COALESCE(SUM(CASE WHEN blob_size > 0 THEN blob_size ELSE LENGTH(payload) END), 0)
		FROM messages GROUP BY entity_id, subqueue, state`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var eid, n, sz int64
		var sq, st int
		if err := rows.Scan(&eid, &sq, &st, &n, &sz); err != nil {
			rows.Close()
			return err
		}
		es := stats[eid]
		if es == nil {
			es = &entityStat{}
			stats[eid] = es
		}
		es.add(sq, st, n, sz)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	// 3. Earliest message lock expiry.
	var minLock int64
	if err := h.conn.QueryRowContext(bgCtx, `SELECT COALESCE(MIN(locked_until), 0) FROM messages INDEXED BY messages_locked WHERE locked_until > 0`).Scan(&minLock); err != nil {
		return err
	}

	// 4. Existing active locks (only rows with lock_token IS NOT NULL).
	rows, err = h.conn.QueryContext(bgCtx, `SELECT id, entity_id, subqueue, seq, state,
		session_id, message_id, enqueued_at, visible_at, expires_at, delivery_count,
		lock_token, locked_until, dead_letter_source, partition,
		CASE WHEN blob_size > 0 THEN blob_size ELSE LENGTH(payload) END, blob_size
		FROM messages WHERE lock_token IS NOT NULL`)
	if err != nil {
		return err
	}
	var sid, mid, dls sql.NullString
	var tok sql.RawBytes
	for rows.Next() {
		var e lockEntry
		var blobSize int64
		if err := rows.Scan(&e.id, &e.entityID, &e.subqueue, &e.seq, &e.state,
			&sid, &mid, &e.enqueuedAt, &e.visibleAt, &e.expiresAt, &e.delivery,
			&tok, &e.lockedUntil, &dls, &e.partition, &e.payloadLen, &blobSize); err != nil {
			rows.Close()
			return err
		}
		tk, ok := makeTokenKey(tok)
		if !ok {
			locksComplete = false
			continue
		}
		e.sessionID = sid.String
		e.messageID = mid.String
		e.dlSource = dls.String
		e.token = tk
		e.hasBlob = blobSize > 0
		cp := e
		locks[tk] = &cp
		locksByID[cp.id] = tk
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	c.mu.Lock()
	c.stats = stats
	c.parents = parents
	c.seqs = seqs
	c.locks = locks
	c.locksByID = locksByID
	c.locksComplete = locksComplete
	c.mu.Unlock()
	c.statsDirty.Store(false)
	c.seqsDirty.Store(false)
	c.minLocked.Store(minLock)
	return nil
}

// reloadStatsFromConn rebuilds stats & parents after ApplyBatch without holding c.mu during SQL.
func (c *storeCache) reloadStatsFromConn(h *connHandle) error {
	if err := h.ensureOpen(); err != nil {
		return err
	}
	stats := make(map[int64]*entityStat)
	parents := make(map[int64]int64)

	rows, err := h.conn.QueryContext(bgCtx, `SELECT id, COALESCE(parent_id, 0) FROM entities`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var id, pid int64
		if err := rows.Scan(&id, &pid); err != nil {
			rows.Close()
			return err
		}
		if pid != 0 {
			parents[id] = pid
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	rows, err = h.conn.QueryContext(bgCtx, `SELECT entity_id, subqueue, state, COUNT(*),
		COALESCE(SUM(CASE WHEN blob_size > 0 THEN blob_size ELSE LENGTH(payload) END), 0)
		FROM messages GROUP BY entity_id, subqueue, state`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var eid, n, sz int64
		var sq, st int
		if err := rows.Scan(&eid, &sq, &st, &n, &sz); err != nil {
			rows.Close()
			return err
		}
		es := stats[eid]
		if es == nil {
			es = &entityStat{}
			stats[eid] = es
		}
		es.add(sq, st, n, sz)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	c.mu.Lock()
	c.stats = stats
	c.parents = parents
	c.mu.Unlock()
	c.statsDirty.Store(false)
	return nil
}

func (c *storeCache) reloadSeqsFromConn(h *connHandle) error {
	if err := h.ensureOpen(); err != nil {
		return err
	}
	seqs := make(map[int64]int64)
	rows, err := h.conn.QueryContext(bgCtx, `SELECT id, next_seq FROM entities`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var id, nextSeq int64
		if err := rows.Scan(&id, &nextSeq); err != nil {
			rows.Close()
			return err
		}
		seqs[id] = nextSeq
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	c.mu.Lock()
	c.seqs = seqs
	c.mu.Unlock()
	c.seqsDirty.Store(false)
	return nil
}

func minPos(a, b int64) int64 {
	if a <= 0 {
		return b
	}
	if b <= 0 {
		return a
	}
	return min(a, b)
}

// txDelta holds uncommitted in-memory cache mutations for one Tx (discarded on
// savepoint rollback, merged into groupDelta on Tx success, or applied directly
// on solo commit).
type txDelta struct {
	// Inline single-entity fast path avoids map allocation for common 1-entity ops.
	statID    int64
	statVal   entityStat
	statExtra map[int64]*entityStat

	seqID    int64
	seqVal   int64
	seqDirty bool // true if seqID needs UPDATE entities SET next_seq = ?
	seqExtra map[int64]seqEntry

	parentAdd map[int64]int64
	deleted   []int64
	lockOps   []lockOp
	minLock   int64
	resetMin  bool // set when locks were released/deleted/unlocked and minLocked may rise

	// known caches msgMeta for rows read/inserted in this Tx.
	knownArr [8]msgMeta
	knownLen int
	knownMap map[int64]msgMeta
}

type seqEntry struct {
	next  int64
	dirty bool // true when AllocSequence modified it and DB needs flush
}

func (d *txDelta) reset() {
	d.statID = 0
	d.statVal = entityStat{}
	if len(d.statExtra) > 0 {
		clear(d.statExtra)
	}
	d.seqID = 0
	d.seqVal = 0
	d.seqDirty = false
	if len(d.seqExtra) > 0 {
		clear(d.seqExtra)
	}
	if len(d.parentAdd) > 0 {
		clear(d.parentAdd)
	}
	d.deleted = d.deleted[:0]
	if len(d.lockOps) > 0 {
		clear(d.lockOps)
		d.lockOps = d.lockOps[:0]
	}
	d.minLock = 0
	d.resetMin = false
	d.knownLen = 0
	if len(d.knownMap) > 0 {
		clear(d.knownMap)
	}
}

func (d *txDelta) addStat(entityID int64, sq, st int, dc, ds int64) {
	if d.statID == 0 || d.statID == entityID {
		d.statID = entityID
		d.statVal.add(sq, st, dc, ds)
		return
	}
	if d.statExtra == nil {
		d.statExtra = make(map[int64]*entityStat, 4)
	}
	es := d.statExtra[entityID]
	if es == nil {
		es = &entityStat{}
		d.statExtra[entityID] = es
	}
	es.add(sq, st, dc, ds)
}

func (d *txDelta) statDelta(entityID int64) (entityStat, bool) {
	if d.statID == entityID {
		return d.statVal, true
	}
	if es := d.statExtra[entityID]; es != nil {
		return *es, true
	}
	return entityStat{}, false
}

func (d *txDelta) setSeq(entityID, next int64, dirty bool) {
	if d.seqID == 0 || d.seqID == entityID {
		d.seqID = entityID
		d.seqVal = next
		d.seqDirty = d.seqDirty || dirty
		return
	}
	if d.seqExtra == nil {
		d.seqExtra = make(map[int64]seqEntry, 4)
	}
	cur := d.seqExtra[entityID]
	d.seqExtra[entityID] = seqEntry{next: next, dirty: cur.dirty || dirty}
}

func (d *txDelta) getSeq(entityID int64) (int64, bool) {
	if d.seqID == entityID {
		return d.seqVal, true
	}
	if e, ok := d.seqExtra[entityID]; ok {
		return e.next, true
	}
	return 0, false
}

func (d *txDelta) isDeleted(entityID int64) bool {
	return slices.Contains(d.deleted, entityID)
}

func (d *txDelta) markDeleted(entityID int64) {
	if !slices.Contains(d.deleted, entityID) {
		d.deleted = append(d.deleted, entityID)
	}
	if d.statID == entityID {
		d.statID = 0
		d.statVal = entityStat{}
	}
	delete(d.statExtra, entityID)
	if d.seqID == entityID {
		d.seqID = 0
		d.seqVal = 0
		d.seqDirty = false
	}
	delete(d.seqExtra, entityID)
	d.lockOps = append(d.lockOps, lockOp{kind: lockOpDelEntity, entityID: entityID})
}

func (d *txDelta) addParent(id, parentID int64) {
	if parentID == 0 {
		return
	}
	if d.parentAdd == nil {
		d.parentAdd = make(map[int64]int64, 2)
	}
	d.parentAdd[id] = parentID
}

func (d *txDelta) remember(m msgMeta) {
	if m.id == 0 {
		return
	}
	for i := range d.knownLen {
		if d.knownArr[i].id == m.id {
			d.knownArr[i] = m
			return
		}
	}
	if d.knownLen < len(d.knownArr) {
		d.knownArr[d.knownLen] = m
		d.knownLen++
		return
	}
	if d.knownMap == nil {
		d.knownMap = make(map[int64]msgMeta, 16)
	}
	d.knownMap[m.id] = m
}

func (d *txDelta) lookupKnown(id int64) (msgMeta, bool) {
	for i := range d.knownLen {
		if d.knownArr[i].id == id {
			return d.knownArr[i], true
		}
	}
	if d.knownMap != nil {
		m, ok := d.knownMap[id]
		return m, ok
	}
	return msgMeta{}, false
}

func (d *txDelta) forgetKnown(id int64) {
	for i := range d.knownLen {
		if d.knownArr[i].id == id {
			d.knownArr[i] = d.knownArr[d.knownLen-1]
			d.knownLen--
			return
		}
	}
	delete(d.knownMap, id)
}

func (d *txDelta) mergeInto(g *txDelta) {
	for _, eid := range d.deleted {
		g.markDeleted(eid)
	}
	if d.statID != 0 {
		if g.statID == 0 || g.statID == d.statID {
			g.statID = d.statID
			g.statVal.addStat(&d.statVal)
		} else {
			if g.statExtra == nil {
				g.statExtra = make(map[int64]*entityStat, 4)
			}
			es := g.statExtra[d.statID]
			if es == nil {
				es = &entityStat{}
				g.statExtra[d.statID] = es
			}
			es.addStat(&d.statVal)
		}
	}
	for eid, es := range d.statExtra {
		if g.statID == 0 || g.statID == eid {
			g.statID = eid
			g.statVal.addStat(es)
		} else {
			if g.statExtra == nil {
				g.statExtra = make(map[int64]*entityStat, 4)
			}
			ges := g.statExtra[eid]
			if ges == nil {
				ges = &entityStat{}
				g.statExtra[eid] = ges
			}
			ges.addStat(es)
		}
	}
	if d.seqID != 0 {
		if idx := slices.Index(g.deleted, d.seqID); idx >= 0 {
			g.deleted = slices.Delete(g.deleted, idx, idx+1)
		}
		g.setSeq(d.seqID, d.seqVal, d.seqDirty)
	}
	for eid, se := range d.seqExtra {
		if idx := slices.Index(g.deleted, eid); idx >= 0 {
			g.deleted = slices.Delete(g.deleted, idx, idx+1)
		}
		g.setSeq(eid, se.next, se.dirty)
	}
	for id, pid := range d.parentAdd {
		g.addParent(id, pid)
	}
	if len(d.lockOps) > 0 {
		g.lockOps = append(g.lockOps, d.lockOps...)
	}
	g.minLock = minPos(g.minLock, d.minLock)
	g.resetMin = g.resetMin || d.resetMin
}

// flushSeqs writes coalesced next_seq updates to SQLite before COMMIT and
// returns statements to append to replication log when rec is true.
func (d *txDelta) flushSeqs(h *connHandle, rec bool) ([]Stmt, error) {
	var out []Stmt
	flushOne := func(eid, next int64) error {
		if d.isDeleted(eid) {
			return nil
		}
		if _, err := h.execID(stmtUpdateNextSeq, next, eid); err != nil {
			return err
		}
		if rec {
			out = append(out, Stmt{Query: stmtSQL[stmtUpdateNextSeq], Args: []any{next, eid}})
		}
		return nil
	}
	if d.seqID != 0 && d.seqDirty {
		if err := flushOne(d.seqID, d.seqVal); err != nil {
			return nil, err
		}
	}
	for eid, se := range d.seqExtra {
		if se.dirty {
			if err := flushOne(eid, se.next); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// commit applies the delta atomically to Store.cache after SQLite COMMIT.
func (d *txDelta) commit(c *storeCache) {
	hasWork := d.statID != 0 || len(d.statExtra) > 0 ||
		d.seqID != 0 || len(d.seqExtra) > 0 ||
		len(d.parentAdd) > 0 || len(d.deleted) > 0 || len(d.lockOps) > 0
	if hasWork {
		c.mu.Lock()
		for _, eid := range d.deleted {
			delete(c.stats, eid)
			delete(c.seqs, eid)
			delete(c.parents, eid)
			// Also remove any children cascaded by FK ON DELETE CASCADE.
			for child, parent := range c.parents {
				if parent == eid {
					delete(c.stats, child)
					delete(c.seqs, child)
					delete(c.parents, child)
					c.applyLockOpLocked(lockOp{kind: lockOpDelEntity, entityID: child})
				}
			}
		}
		if d.statID != 0 {
			es := c.stats[d.statID]
			if es == nil {
				es = &entityStat{}
				c.stats[d.statID] = es
			}
			es.addStat(&d.statVal)
		}
		for eid, delta := range d.statExtra {
			es := c.stats[eid]
			if es == nil {
				es = &entityStat{}
				c.stats[eid] = es
			}
			es.addStat(delta)
		}
		if d.seqID != 0 {
			c.seqs[d.seqID] = d.seqVal
		}
		for eid, se := range d.seqExtra {
			c.seqs[eid] = se.next
		}
		for id, pid := range d.parentAdd {
			c.parents[id] = pid
		}
		for _, op := range d.lockOps {
			c.applyLockOpLocked(op)
		}
		c.mu.Unlock()
	}
	if d.resetMin {
		c.minLocked.Store(1)
	} else if d.minLock > 0 {
		for {
			cur := c.minLocked.Load()
			if cur > 0 && cur <= d.minLock {
				break
			}
			if c.minLocked.CompareAndSwap(cur, d.minLock) {
				break
			}
		}
	}
}

// replayLockOps overlays a slice of lockOps onto an initial lookup result for tk.
// Returns (entry, true) on a definitive cache answer, or (nil, false) if the
// cache was invalidated and SQL should be consulted.
func replayLockOps(ops []lockOp, tk tokenKey, cur *lockEntry) (*lockEntry, bool) {
	for i := range ops {
		op := &ops[i]
		switch op.kind {
		case lockOpInvalidate:
			return nil, false
		case lockOpSet:
			if op.entry.token == tk {
				cp := op.entry
				cur = &cp
			} else if cur != nil && cur.id == op.entry.id {
				cur = nil
			}
		case lockOpRenew:
			if cur != nil && cur.id == op.id {
				cp := *cur
				cp.lockedUntil = op.lockedUntil
				cur = &cp
			}
		case lockOpDelByID:
			if cur != nil && cur.id == op.id {
				cur = nil
			}
		case lockOpSessionRenew:
			if cur != nil && cur.entityID == op.entityID && cur.sessionID == op.sessionID && cur.lockedUntil > 0 && cur.lockedUntil > op.now {
				cp := *cur
				cp.lockedUntil = op.lockedUntil
				cur = &cp
			}
		case lockOpSessionUnlock:
			if cur != nil && cur.entityID == op.entityID && cur.sessionID == op.sessionID {
				cur = nil
			}
		case lockOpDelEntity:
			if cur != nil && cur.entityID == op.entityID {
				cur = nil
			}
		}
	}
	return cur, true
}

// replayLockOpsByID overlays a slice of lockOps onto an initial lookup by message id.
func replayLockOpsByID(ops []lockOp, id int64, cur *lockEntry) (*lockEntry, bool) {
	for i := range ops {
		op := &ops[i]
		switch op.kind {
		case lockOpInvalidate:
			return nil, false
		case lockOpSet:
			if op.entry.id == id {
				cp := op.entry
				cur = &cp
			}
		case lockOpRenew:
			if cur != nil && cur.id == id {
				cp := *cur
				cp.lockedUntil = op.lockedUntil
				cur = &cp
			}
		case lockOpDelByID:
			if cur != nil && cur.id == id {
				cur = nil
			}
		case lockOpSessionRenew:
			if cur != nil && cur.entityID == op.entityID && cur.sessionID == op.sessionID && cur.lockedUntil > 0 && cur.lockedUntil > op.now {
				cp := *cur
				cp.lockedUntil = op.lockedUntil
				cur = &cp
			}
		case lockOpSessionUnlock:
			if cur != nil && cur.entityID == op.entityID && cur.sessionID == op.sessionID {
				cur = nil
			}
		case lockOpDelEntity:
			if cur != nil && cur.entityID == op.entityID {
				cur = nil
			}
		}
	}
	return cur, true
}
