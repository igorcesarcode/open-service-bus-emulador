package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
)

// Sub-queues of an entity.
const (
	SubqueueActive      = 0
	SubqueueDeadLetter  = 1
	SubqueueTransferDLQ = 2
)

// Message states.
const (
	StateActive    = 0
	StateDeferred  = 1
	StateScheduled = 2
)

// inlinePayloadMax is the largest payload stored directly in messages.payload.
// Payloads larger than this live in message_blobs so LockMessage/UnlockMessage/
// RenewMessageLock do not rewrite large blobs and overflow pages.
const inlinePayloadMax = 4096

var emptyBlob = []byte{}

// Message is a stored message. Times are Unix milliseconds.
type Message struct {
	ID               int64
	EntityID         int64
	Subqueue         int
	Seq              int64
	State            int
	SessionID        string // "" when the message has no session
	MessageID        string
	EnqueuedAt       int64
	VisibleAt        int64
	ExpiresAt        int64 // 0 means never
	DeliveryCount    int
	LockToken        []byte // nil when unlocked
	LockedUntil      int64
	DeadLetterSource string
	Payload          []byte
	// OriginSeq is set on copies made by rules with actions, to the
	// sequence number the message had on the topic. It is stored but not
	// read back with the message.
	OriginSeq int64
	// Partition is the partition a message of a partitioned entity was
	// assigned to; 0 on other entities.
	Partition int
}

const messageColumns = `id, entity_id, subqueue, seq, state, session_id, message_id,
	enqueued_at, visible_at, expires_at, delivery_count, lock_token, locked_until,
	dead_letter_source, payload, partition, blob_size`

func nullString(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func nullBytes(b []byte) any {
	if b == nil {
		return nil
	}
	return b
}

func splitPayload(payload []byte) (inline []byte, blobSize int64) {
	if len(payload) > inlinePayloadMax {
		return emptyBlob, int64(len(payload))
	}
	if payload == nil {
		return emptyBlob, 0
	}
	return payload, 0
}

// scanMessages scans rows from a query selecting messageColumns or msgHeadCols.
// Reusable sql.NullString and sql.RawBytes variables avoid COALESCE empty-string
// allocations and database/sql's redundant bytes.Clone (modernc.org/sqlite
// allocates a fresh []byte per columnBlob call).
type msgScanner struct {
	cur           Message
	sid, mid, dls sql.NullString
	tok, rawPl    sql.RawBytes
	blobSize      int64
	dst           [17]any
}

var msgScannerPool = sync.Pool{
	New: func() any {
		sc := &msgScanner{}
		sc.dst = [17]any{
			&sc.cur.ID, &sc.cur.EntityID, &sc.cur.Subqueue, &sc.cur.Seq, &sc.cur.State, &sc.sid, &sc.mid,
			&sc.cur.EnqueuedAt, &sc.cur.VisibleAt, &sc.cur.ExpiresAt, &sc.cur.DeliveryCount, &sc.tok, &sc.cur.LockedUntil,
			&sc.dls, &sc.rawPl, &sc.cur.Partition, &sc.blobSize,
		}
		return sc
	},
}

func (t *Tx) scanMessages(rows *sql.Rows, capHint int, loadBlobs bool) ([]*Message, error) {
	defer rows.Close()
	sc := msgScannerPool.Get().(*msgScanner)
	defer func() {
		sc.cur = Message{}
		sc.sid, sc.mid, sc.dls = sql.NullString{}, sql.NullString{}, sql.NullString{}
		sc.tok, sc.rawPl = nil, nil
		msgScannerPool.Put(sc)
	}()

	var (
		needBlobs []int
		backing   []Message
	)
	if capHint > 1 {
		backing = make([]Message, 0, min(capHint, 256))
	}
	for rows.Next() {
		sc.cur = Message{}
		sc.sid, sc.mid, sc.dls = sql.NullString{}, sql.NullString{}, sql.NullString{}
		sc.tok, sc.rawPl = nil, nil
		sc.blobSize = 0
		if err := rows.Scan(sc.dst[:]...); err != nil {
			return nil, err
		}
		if sc.sid.Valid {
			sc.cur.SessionID = sc.sid.String
		}
		if sc.mid.Valid {
			sc.cur.MessageID = sc.mid.String
		}
		if sc.dls.Valid {
			sc.cur.DeadLetterSource = sc.dls.String
		}
		if len(sc.tok) > 0 {
			sc.cur.LockToken = []byte(sc.tok)
		}
		if loadBlobs {
			if sc.blobSize > 0 {
				needBlobs = append(needBlobs, len(backing))
			} else if len(sc.rawPl) > 0 {
				sc.cur.Payload = []byte(sc.rawPl)
			}
		}
		if !t.readOnly {
			plLen := sc.blobSize
			if plLen == 0 {
				plLen = int64(len(sc.rawPl))
			}
			t.delta.remember(msgMeta{
				id:         sc.cur.ID,
				entityID:   sc.cur.EntityID,
				subqueue:   sc.cur.Subqueue,
				state:      sc.cur.State,
				payloadLen: plLen,
				hasBlob:    sc.blobSize > 0,
			})
		}
		backing = append(backing, sc.cur)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(backing) == 0 {
		return nil, nil
	}
	out := make([]*Message, len(backing))
	for i := range backing {
		out[i] = &backing[i]
	}
	if len(needBlobs) > 0 {
		if err := t.loadMessageBlobs(out, needBlobs); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (t *Tx) loadMessageBlobs(ms []*Message, idxs []int) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	st, err := h.stmt(stmtSelectBlob)
	if err != nil {
		return err
	}
	var raw sql.RawBytes
	for _, idx := range idxs {
		rows, err := st.Query(ms[idx].ID)
		if err != nil {
			return err
		}
		if rows.Next() {
			raw = nil
			if err := rows.Scan(&raw); err != nil {
				rows.Close()
				return err
			}
			if len(raw) > 0 {
				ms[idx].Payload = []byte(raw)
			}
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
	}
	return nil
}

// lookupLockByToken resolves tk from uncommitted tx/group lock ops and Store.cache.
// Returns (entry, true) when the cache holds a definitive answer (entry may be nil
// for a definite miss), or (nil, false) when SQL must be consulted.
func (t *Tx) lookupLockByToken(tk tokenKey) (*lockEntry, bool) {
	t.s.cache.mu.RLock()
	complete := t.s.cache.locksComplete
	var base *lockEntry
	if e := t.s.cache.locks[tk]; e != nil {
		cp := *e
		base = &cp
	}
	t.s.cache.mu.RUnlock()
	if !complete {
		return nil, false
	}
	cur := base
	var ok bool
	if t.group != nil && len(t.group.lockOps) > 0 {
		cur, ok = replayLockOps(t.group.lockOps, tk, cur)
		if !ok {
			return nil, false
		}
	}
	if !t.readOnly && len(t.delta.lockOps) > 0 {
		cur, ok = replayLockOps(t.delta.lockOps, tk, cur)
		if !ok {
			return nil, false
		}
	}
	return cur, true
}

func (t *Tx) lookupLockByID(id int64) (*lockEntry, bool) {
	t.s.cache.mu.RLock()
	complete := t.s.cache.locksComplete
	var base *lockEntry
	if tk, ok := t.s.cache.locksByID[id]; ok {
		if e := t.s.cache.locks[tk]; e != nil {
			cp := *e
			base = &cp
		}
	}
	t.s.cache.mu.RUnlock()
	if !complete {
		return nil, false
	}
	cur := base
	var ok bool
	if t.group != nil && len(t.group.lockOps) > 0 {
		cur, ok = replayLockOpsByID(t.group.lockOps, id, cur)
		if !ok {
			return nil, false
		}
	}
	if !t.readOnly && len(t.delta.lockOps) > 0 {
		cur, ok = replayLockOpsByID(t.delta.lockOps, id, cur)
		if !ok {
			return nil, false
		}
	}
	return cur, true
}

// resolveMeta returns the current metadata of message id from Tx.known, the
// in-memory lock cache, or a single primary-key SELECT fallback.
func (t *Tx) resolveMeta(id int64) (msgMeta, bool, error) {
	if !t.readOnly {
		if m, ok := t.delta.lookupKnown(id); ok {
			return m, true, nil
		}
	}
	if e, ok := t.lookupLockByID(id); ok && e != nil {
		return msgMeta{
			id:         e.id,
			entityID:   e.entityID,
			subqueue:   e.subqueue,
			state:      e.state,
			payloadLen: e.payloadLen,
			hasBlob:    e.hasBlob,
		}, true, nil
	}
	row, err := t.queryRowID(stmtSelectMessageMetaByID, id)
	if err != nil {
		return msgMeta{}, false, err
	}
	var m msgMeta
	var blobSize int64
	m.id = id
	err = row.Scan(&m.entityID, &m.subqueue, &m.state, &m.payloadLen, &blobSize)
	if errors.Is(err, sql.ErrNoRows) {
		return msgMeta{}, false, nil
	}
	if err != nil {
		return msgMeta{}, false, err
	}
	m.hasBlob = blobSize > 0
	return m, true, nil
}

// InsertMessage stores m and sets its ID.
func (t *Tx) InsertMessage(m *Message) error {
	inline, blobSize := splitPayload(m.Payload)
	res, err := t.execID(stmtInsertMessage,
		m.EntityID, m.Subqueue, m.Seq, m.State, nullString(m.SessionID), nullString(m.MessageID),
		m.EnqueuedAt, m.VisibleAt, m.ExpiresAt, m.DeliveryCount, nullBytes(m.LockToken), m.LockedUntil,
		nullString(m.DeadLetterSource), inline, m.OriginSeq, m.Partition, blobSize)
	if isForeignKeyError(err) {
		return fmt.Errorf("%w: %d", ErrEntityGone, m.EntityID)
	}
	if err != nil {
		return fmt.Errorf("store: insert message: %w", err)
	}
	m.ID, err = res.LastInsertId()
	if err != nil {
		return err
	}
	if blobSize > 0 {
		if _, err := t.execID(stmtInsertBlob, m.ID, m.Payload); err != nil {
			return fmt.Errorf("store: insert message blob: %w", err)
		}
	}
	if !t.readOnly {
		plLen := int64(len(m.Payload))
		t.delta.addStat(m.EntityID, m.Subqueue, m.State, 1, plLen)
		t.delta.remember(msgMeta{
			id:         m.ID,
			entityID:   m.EntityID,
			subqueue:   m.Subqueue,
			state:      m.State,
			payloadLen: plLen,
			hasBlob:    blobSize > 0,
		})
		if m.LockedUntil > 0 {
			t.delta.minLock = minPos(t.delta.minLock, m.LockedUntil)
		}
		if len(m.LockToken) > 0 {
			if tk, ok := makeTokenKey(m.LockToken); ok {
				t.delta.lockOps = append(t.delta.lockOps, lockOp{
					kind:  lockOpSet,
					entry: lockEntryFromMessage(m, tk, plLen, blobSize > 0),
				})
			} else {
				t.delta.lockOps = append(t.delta.lockOps, lockOp{kind: lockOpInvalidate})
			}
		}
	}
	return nil
}

// InsertMessages stores a slice of messages using chunked multi-row INSERT
// statements (64 / 16 / 4 / 1 rows) for inline unlocked payloads. Messages with
// payloads > 4096 bytes or pre-set lock tokens fall back to InsertMessage.
// For multi-row inline inserts, m.ID is not populated; use InsertMessage when
// the inserted row ID is needed.
func (t *Tx) InsertMessages(ms []*Message) error {
	if len(ms) == 0 {
		return nil
	}
	if len(ms) == 1 {
		return t.InsertMessage(ms[0])
	}

	const colsPerMsg = 17
	// Collect inline unlocked runs for multi-row INSERT.
	var batch []*Message
	var args []any
	flushBatch := func() error {
		for len(batch) > 0 {
			var (
				n  int
				id stmtID
			)
			switch {
			case len(batch) >= 64:
				n, id = 64, stmtInsertMessages64
			case len(batch) >= 16:
				n, id = 16, stmtInsertMessages16
			case len(batch) >= 4:
				n, id = 4, stmtInsertMessages4
			default:
				if err := t.InsertMessage(batch[0]); err != nil {
					return err
				}
				batch = batch[1:]
				continue
			}
			chunk := batch[:n]
			need := n * colsPerMsg
			if cap(args) < need {
				args = make([]any, 0, need)
			} else {
				args = args[:0]
			}
			for _, m := range chunk {
				inline, _ := splitPayload(m.Payload)
				args = append(args,
					m.EntityID, m.Subqueue, m.Seq, m.State, nullString(m.SessionID), nullString(m.MessageID),
					m.EnqueuedAt, m.VisibleAt, m.ExpiresAt, m.DeliveryCount, nil, m.LockedUntil,
					nullString(m.DeadLetterSource), inline, m.OriginSeq, m.Partition, int64(0),
				)
			}
			// Copy args slice if recording for replication so buffer reuse doesn't alias.
			execArgs := args
			if t.rec != nil {
				execArgs = append([]any(nil), args...)
			}
			if _, err := t.execID(id, execArgs...); err != nil {
				if isForeignKeyError(err) {
					return fmt.Errorf("%w: %d", ErrEntityGone, chunk[0].EntityID)
				}
				return fmt.Errorf("store: insert messages: %w", err)
			}
			if !t.readOnly {
				for _, m := range chunk {
					t.delta.addStat(m.EntityID, m.Subqueue, m.State, 1, int64(len(m.Payload)))
					if m.LockedUntil > 0 {
						t.delta.minLock = minPos(t.delta.minLock, m.LockedUntil)
					}
				}
			}
			batch = batch[n:]
		}
		return nil
	}

	for _, m := range ms {
		if len(m.Payload) > inlinePayloadMax || len(m.LockToken) > 0 {
			if err := flushBatch(); err != nil {
				return err
			}
			if err := t.InsertMessage(m); err != nil {
				return err
			}
			continue
		}
		batch = append(batch, m)
	}
	return flushBatch()
}

// UpdateMessage stores the mutable fields of m.
func (t *Tx) UpdateMessage(m *Message) error {
	oldMeta, found, err := t.resolveMeta(m.ID)
	if err != nil {
		return fmt.Errorf("store: update message: %w", err)
	}
	inline, blobSize := splitPayload(m.Payload)
	_, err = t.execID(stmtUpdateMessage,
		m.EntityID, m.Subqueue, m.State, m.VisibleAt, m.ExpiresAt, m.DeliveryCount, nullBytes(m.LockToken),
		m.LockedUntil, nullString(m.DeadLetterSource), inline, blobSize, m.ID)
	if err != nil {
		return fmt.Errorf("store: update message: %w", err)
	}
	if blobSize > 0 {
		if _, err := t.execID(stmtInsertBlob, m.ID, m.Payload); err != nil {
			return fmt.Errorf("store: update message blob: %w", err)
		}
	} else if found && oldMeta.hasBlob {
		if _, err := t.execID(stmtDeleteBlob, m.ID); err != nil {
			return fmt.Errorf("store: delete message blob: %w", err)
		}
	}
	if !t.readOnly {
		newLen := int64(len(m.Payload))
		if found {
			if oldMeta.entityID != m.EntityID || oldMeta.subqueue != m.Subqueue || oldMeta.state != m.State || oldMeta.payloadLen != newLen {
				t.delta.addStat(oldMeta.entityID, oldMeta.subqueue, oldMeta.state, -1, -oldMeta.payloadLen)
				t.delta.addStat(m.EntityID, m.Subqueue, m.State, 1, newLen)
			}
		}
		t.delta.remember(msgMeta{
			id:         m.ID,
			entityID:   m.EntityID,
			subqueue:   m.Subqueue,
			state:      m.State,
			payloadLen: newLen,
			hasBlob:    blobSize > 0,
		})
		if m.LockedUntil > 0 {
			t.delta.minLock = minPos(t.delta.minLock, m.LockedUntil)
		}
		if len(m.LockToken) > 0 {
			if tk, ok := makeTokenKey(m.LockToken); ok {
				t.delta.lockOps = append(t.delta.lockOps, lockOp{
					kind:  lockOpSet,
					entry: lockEntryFromMessage(m, tk, newLen, blobSize > 0),
				})
			} else {
				t.delta.lockOps = append(t.delta.lockOps, lockOp{kind: lockOpInvalidate})
			}
		} else {
			t.delta.lockOps = append(t.delta.lockOps, lockOp{kind: lockOpDelByID, id: m.ID})
		}
	}
	return nil
}

// LockMessage records a delivery: it locks m until lockedUntil with token
// and stores the delivery count.
func (t *Tx) LockMessage(m *Message) error {
	_, err := t.execID(stmtLockMessage, m.DeliveryCount, nullBytes(m.LockToken), m.LockedUntil, m.ID)
	if err != nil {
		return fmt.Errorf("store: lock message: %w", err)
	}
	if !t.readOnly {
		if m.LockedUntil > 0 {
			t.delta.minLock = minPos(t.delta.minLock, m.LockedUntil)
		}
		if len(m.LockToken) > 0 {
			if tk, ok := makeTokenKey(m.LockToken); ok {
				plLen := int64(len(m.Payload))
				hasBlob := plLen > inlinePayloadMax
				if km, ok := t.delta.lookupKnown(m.ID); ok {
					plLen = km.payloadLen
					hasBlob = km.hasBlob
				}
				t.delta.lockOps = append(t.delta.lockOps, lockOp{
					kind:  lockOpSet,
					entry: lockEntryFromMessage(m, tk, plLen, hasBlob),
				})
			} else {
				t.delta.lockOps = append(t.delta.lockOps, lockOp{kind: lockOpInvalidate})
			}
		}
	}
	return nil
}

// LockMessages records delivery locks for a batch of messages in one pass.
func (t *Tx) LockMessages(ms []*Message) error {
	for _, m := range ms {
		if err := t.LockMessage(m); err != nil {
			return err
		}
	}
	return nil
}

// RenewMessageLock stores the new lock expiry of m.
func (t *Tx) RenewMessageLock(m *Message) error {
	_, err := t.execID(stmtRenewMessageLock, m.LockedUntil, m.ID)
	if err != nil {
		return fmt.Errorf("store: renew message lock: %w", err)
	}
	if !t.readOnly {
		if m.LockedUntil > 0 {
			t.delta.minLock = minPos(t.delta.minLock, m.LockedUntil)
		}
		t.delta.lockOps = append(t.delta.lockOps, lockOp{
			kind:        lockOpRenew,
			id:          m.ID,
			lockedUntil: m.LockedUntil,
		})
	}
	return nil
}

// UnlockMessage releases the lock of m and stores its delivery count, which
// abandoning keeps and releasing lowers.
func (t *Tx) UnlockMessage(m *Message) error {
	_, err := t.execID(stmtUnlockMessage, m.DeliveryCount, m.ID)
	if err != nil {
		return fmt.Errorf("store: unlock message: %w", err)
	}
	if !t.readOnly {
		t.delta.lockOps = append(t.delta.lockOps, lockOp{kind: lockOpDelByID, id: m.ID})
	}
	return nil
}

// DeferMessage sets a locked message's state to StateDeferred and clears its
// lock without reading or rewriting the message payload.
func (t *Tx) DeferMessage(id int64) error {
	oldMeta, found, err := t.resolveMeta(id)
	if err != nil {
		return fmt.Errorf("store: defer message: %w", err)
	}
	if _, err := t.execID(stmtDeferMessage, id); err != nil {
		return fmt.Errorf("store: defer message: %w", err)
	}
	if !t.readOnly {
		if found && oldMeta.state != StateDeferred {
			t.delta.addStat(oldMeta.entityID, oldMeta.subqueue, oldMeta.state, -1, 0)
			t.delta.addStat(oldMeta.entityID, oldMeta.subqueue, StateDeferred, 1, 0)
			oldMeta.state = StateDeferred
			t.delta.remember(oldMeta)
		}
		t.delta.lockOps = append(t.delta.lockOps, lockOp{kind: lockOpDelByID, id: id})
	}
	return nil
}

// ActivateMessage stores the state of m, as when a scheduled message
// becomes active.
func (t *Tx) ActivateMessage(m *Message) error {
	oldMeta, found, err := t.resolveMeta(m.ID)
	if err != nil {
		return fmt.Errorf("store: activate message: %w", err)
	}
	if _, err := t.execID(stmtActivateMessage, m.State, m.ID); err != nil {
		return fmt.Errorf("store: activate message: %w", err)
	}
	if !t.readOnly && found && oldMeta.state != m.State {
		t.delta.addStat(oldMeta.entityID, oldMeta.subqueue, oldMeta.state, -1, 0)
		t.delta.addStat(oldMeta.entityID, oldMeta.subqueue, m.State, 1, 0)
		oldMeta.state = m.State
		t.delta.remember(oldMeta)
	}
	return nil
}

// ActivateMessages transitions scheduled messages with ids to StateActive in
// chunked UPDATE statements (64 / 16 / 4 / 1).
func (t *Tx) ActivateMessages(ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	metas := make([]msgMeta, 0, len(ids))
	for _, id := range ids {
		m, found, err := t.resolveMeta(id)
		if err != nil {
			return fmt.Errorf("store: activate messages: %w", err)
		}
		if found {
			metas = append(metas, m)
		}
	}
	var args []any
	rem := ids
	for len(rem) > 0 {
		var (
			n  int
			id stmtID
		)
		switch {
		case len(rem) >= 64:
			n, id = 64, stmtActivateMessages64
		case len(rem) >= 16:
			n, id = 16, stmtActivateMessages16
		case len(rem) >= 4:
			n, id = 4, stmtActivateMessages4
		default:
			if _, err := t.execID(stmtActivateMessage, StateActive, rem[0]); err != nil {
				return fmt.Errorf("store: activate messages: %w", err)
			}
			rem = rem[1:]
			continue
		}
		if cap(args) < n {
			args = make([]any, n)
		} else {
			args = args[:n]
		}
		for i := range n {
			args[i] = rem[i]
		}
		execArgs := args
		if t.rec != nil {
			execArgs = append([]any(nil), args...)
		}
		if _, err := t.execID(id, execArgs...); err != nil {
			return fmt.Errorf("store: activate messages: %w", err)
		}
		rem = rem[n:]
	}
	if !t.readOnly {
		for _, m := range metas {
			if m.state != StateActive {
				t.delta.addStat(m.entityID, m.subqueue, m.state, -1, 0)
				t.delta.addStat(m.entityID, m.subqueue, StateActive, 1, 0)
				m.state = StateActive
				t.delta.remember(m)
			}
		}
	}
	return nil
}

// DeleteMessage deletes a message.
func (t *Tx) DeleteMessage(id int64) error {
	meta, found, err := t.resolveMeta(id)
	if err != nil {
		return err
	}
	if _, err := t.execID(stmtDeleteMessage, id); err != nil {
		return err
	}
	if !t.readOnly {
		if found {
			t.delta.addStat(meta.entityID, meta.subqueue, meta.state, -1, -meta.payloadLen)
			t.delta.forgetKnown(id)
		}
		t.delta.lockOps = append(t.delta.lockOps, lockOp{kind: lockOpDelByID, id: id})
	}
	return nil
}

// DeleteMessages deletes messages by ID using chunked DELETE statements
// (64 / 16 / 4 / 1), updating in-memory counts, sizes and lock caches.
func (t *Tx) DeleteMessages(ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	if len(ids) == 1 {
		return t.DeleteMessage(ids[0])
	}
	metas := make([]msgMeta, 0, len(ids))
	for _, id := range ids {
		m, found, err := t.resolveMeta(id)
		if err != nil {
			return err
		}
		if found {
			metas = append(metas, m)
		}
	}
	return t.deleteIDsWithMetas(ids, metas)
}

func (t *Tx) deleteIDsWithMetas(ids []int64, metas []msgMeta) error {
	var args []any
	rem := ids
	for len(rem) > 0 {
		var (
			n  int
			id stmtID
		)
		switch {
		case len(rem) >= 64:
			n, id = 64, stmtDeleteMessages64
		case len(rem) >= 16:
			n, id = 16, stmtDeleteMessages16
		case len(rem) >= 4:
			n, id = 4, stmtDeleteMessages4
		default:
			if _, err := t.execID(stmtDeleteMessage, rem[0]); err != nil {
				return err
			}
			rem = rem[1:]
			continue
		}
		if cap(args) < n {
			args = make([]any, n)
		} else {
			args = args[:n]
		}
		for i := range n {
			args[i] = rem[i]
		}
		execArgs := args
		if t.rec != nil {
			execArgs = append([]any(nil), args...)
		}
		if _, err := t.execID(id, execArgs...); err != nil {
			return err
		}
		rem = rem[n:]
	}
	if !t.readOnly {
		for _, m := range metas {
			t.delta.addStat(m.entityID, m.subqueue, m.state, -1, -m.payloadLen)
			t.delta.forgetKnown(m.id)
		}
		for _, id := range ids {
			t.delta.lockOps = append(t.delta.lockOps, lockOp{kind: lockOpDelByID, id: id})
		}
	}
	return nil
}

// CompleteResult describes the per-token outcome of CompleteBatch.
type CompleteResult struct {
	// Message holds the message header (Payload == nil) when the lock matched
	// (entityID, subqueue), or nil if missing / wrong entity.
	Message *Message
	// Err is nil when the message was deleted, or ErrNotFound when the lock
	// was missing, belonged to a different entity/subqueue, or had expired.
	Err error
	// Expired is true when Err is ErrNotFound specifically because the lock
	// existed on (entityID, subqueue) with LockedUntil <= now.
	Expired bool
}

// CompleteBatch validates and deletes a batch of locked messages on
// (entityID, subqueue) at now, returning per-token outcomes in the same order
// as tokens. Valid tokens are deleted together in chunked DELETE statements.
func (t *Tx) CompleteBatch(entityID int64, subqueue int, tokens [][]byte, now int64) ([]CompleteResult, error) {
	results := make([]CompleteResult, len(tokens))
	if len(tokens) == 0 {
		return results, nil
	}
	var (
		toDelete []int64
		metas    []msgMeta
		seenIDs  map[int64]bool
	)
	if len(tokens) > 1 {
		seenIDs = make(map[int64]bool, len(tokens))
	}
	for i, tok := range tokens {
		m, err := t.MessageHeaderByLock(tok)
		if errors.Is(err, ErrNotFound) {
			results[i] = CompleteResult{Err: ErrNotFound}
			continue
		}
		if err != nil {
			return nil, err
		}
		if m.EntityID != entityID || m.Subqueue != subqueue {
			results[i] = CompleteResult{Err: ErrNotFound}
			continue
		}
		if m.LockedUntil <= now {
			results[i] = CompleteResult{Message: m, Err: ErrNotFound, Expired: true}
			continue
		}
		if seenIDs != nil {
			if seenIDs[m.ID] {
				results[i] = CompleteResult{Err: ErrNotFound}
				continue
			}
			seenIDs[m.ID] = true
		}
		results[i] = CompleteResult{Message: m}
		toDelete = append(toDelete, m.ID)
		if km, ok, merr := t.resolveMeta(m.ID); merr != nil {
			return nil, merr
		} else if ok {
			metas = append(metas, km)
		}
	}
	if len(toDelete) > 0 {
		if err := t.deleteIDsWithMetas(toDelete, metas); err != nil {
			return nil, err
		}
	}
	return results, nil
}

// MessagePayload loads only the payload bytes of message id, transparently
// reading from message_blobs if the payload is stored out-of-line.
func (t *Tx) MessagePayload(id int64) ([]byte, error) {
	rows, err := t.queryID(stmtSelectMessagePayloadByID, id)
	if err != nil {
		return nil, err
	}
	var raw sql.RawBytes
	var blobSize int64
	if !rows.Next() {
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return nil, err
		}
		return nil, ErrNotFound
	}
	if err := rows.Scan(&raw, &blobSize); err != nil {
		rows.Close()
		return nil, err
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	if blobSize > 0 {
		brows, err := t.queryID(stmtSelectBlob, id)
		if err != nil {
			return nil, err
		}
		raw = nil
		if brows.Next() {
			if err := brows.Scan(&raw); err != nil {
				brows.Close()
				return nil, err
			}
		}
		if err := errors.Join(brows.Err(), brows.Close()); err != nil {
			return nil, err
		}
	}
	if len(raw) == 0 {
		return nil, nil
	}
	return []byte(raw), nil
}

// MessageByLock returns the message holding lockToken.
func (t *Tx) MessageByLock(lockToken []byte) (*Message, error) {
	rows, err := t.queryID(stmtMessageByLock, lockToken)
	if err != nil {
		return nil, err
	}
	ms, err := t.scanMessages(rows, 1, true)
	if err != nil {
		return nil, err
	}
	if len(ms) == 0 {
		return nil, ErrNotFound
	}
	return ms[0], nil
}

// MessageHeaderByLock is MessageByLock without the payload, which a
// settlement that deletes the message or only moves its lock does not need.
// It serves hits directly from the in-memory active lock cache with zero SQL.
func (t *Tx) MessageHeaderByLock(lockToken []byte) (*Message, error) {
	if tk, ok := makeTokenKey(lockToken); ok {
		if e, definitive := t.lookupLockByToken(tk); definitive {
			if e == nil {
				return nil, ErrNotFound
			}
			if !t.readOnly {
				t.delta.remember(msgMeta{
					id:         e.id,
					entityID:   e.entityID,
					subqueue:   e.subqueue,
					state:      e.state,
					payloadLen: e.payloadLen,
					hasBlob:    e.hasBlob,
				})
			}
			return e.toMessage(), nil
		}
	}
	rows, err := t.queryID(stmtMessageHeaderByLock, lockToken)
	if err != nil {
		return nil, err
	}
	ms, err := t.scanMessages(rows, 1, false)
	if err != nil {
		return nil, err
	}
	if len(ms) == 0 {
		return nil, ErrNotFound
	}
	return ms[0], nil
}

// AvailableQuery selects messages that can be delivered now.
type AvailableQuery struct {
	EntityID int64
	Subqueue int
	Now      int64
	Limit    int
	// Session restricts the result to one session when HasSession is set.
	Session    string
	HasSession bool
}

// Available returns active, visible and unlocked (or lock-expired)
// messages in sequence order.
func (t *Tx) Available(q AvailableQuery) ([]*Message, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if q.HasSession {
		rows, err = t.queryID(stmtAvailableReadySession, q.EntityID, q.Subqueue, q.Session, q.Now, q.Now, q.Limit)
	} else {
		rows, err = t.queryID(stmtAvailableReady, q.EntityID, q.Subqueue, q.Now, q.Now, q.Limit)
	}
	if err != nil {
		return nil, err
	}
	ready, err := t.scanMessages(rows, q.Limit, true)
	if err != nil {
		return nil, err
	}
	// Most of the time no lock has lapsed, checked in O(1) via minLocked cache.
	if lapsed, err := t.HasLapsedLocks(q.Now); err != nil || !lapsed {
		return ready, err
	}
	if q.HasSession {
		rows, err = t.queryID(stmtAvailableLapsedSession, q.EntityID, q.Subqueue, q.Now, q.Now, q.Session, q.Limit)
	} else {
		rows, err = t.queryID(stmtAvailableLapsed, q.EntityID, q.Subqueue, q.Now, q.Now, q.Limit)
	}
	if err != nil {
		return nil, err
	}
	lapsed, err := t.scanMessages(rows, q.Limit, true)
	if err != nil || len(lapsed) == 0 {
		return ready, err
	}
	out := make([]*Message, 0, min(q.Limit, len(ready)+len(lapsed)))
	i, j := 0, 0
	for len(out) < q.Limit && (i < len(ready) || j < len(lapsed)) {
		if j == len(lapsed) || i < len(ready) && ready[i].Seq < lapsed[j].Seq {
			out = append(out, ready[i])
			i++
		} else {
			out = append(out, lapsed[j])
			j++
		}
	}
	return out, nil
}

// HasAvailable reports whether any deliverable message matching q exists,
// without reading message payloads.
func (t *Tx) HasAvailable(q AvailableQuery) (bool, error) {
	// Fast empty check from in-memory stats when non-session active count is 0.
	if !q.HasSession {
		if st, ok := t.entityStatFor(q.EntityID); ok && q.Subqueue >= 0 && q.Subqueue < 3 {
			if st.counts[q.Subqueue][StateActive] <= 0 {
				return false, nil
			}
		}
	}
	var (
		row *sql.Row
		err error
	)
	if q.HasSession {
		row, err = t.queryRowID(stmtHasAvailableSession, q.EntityID, q.Subqueue, q.Session, q.Now, q.Now)
	} else {
		row, err = t.queryRowID(stmtHasAvailable, q.EntityID, q.Subqueue, q.Now, q.Now)
	}
	if err != nil {
		return false, err
	}
	var one int
	err = row.Scan(&one)
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	lapsed, err := t.HasLapsedLocks(q.Now)
	if err != nil || !lapsed {
		return false, err
	}
	if q.HasSession {
		row, err = t.queryRowID(stmtHasAvailableLapsedSession, q.EntityID, q.Subqueue, q.Now, q.Now, q.Session)
	} else {
		row, err = t.queryRowID(stmtHasAvailableLapsed, q.EntityID, q.Subqueue, q.Now, q.Now)
	}
	if err != nil {
		return false, err
	}
	err = row.Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// HasAvailable reports whether a deliverable message matching q exists, using
// an O(1) in-memory empty check and a single-statement non-transactional read
// fallback (zero BEGIN/COMMIT overhead).
func (s *Store) HasAvailable(ctx context.Context, q AvailableQuery) (bool, error) {
	if !q.HasSession && !s.cache.statsDirty.Load() && q.Subqueue >= 0 && q.Subqueue < 3 {
		s.cache.mu.RLock()
		es := s.cache.stats[q.EntityID]
		empty := es == nil || es.counts[q.Subqueue][StateActive] <= 0
		s.cache.mu.RUnlock()
		if empty {
			return false, nil
		}
	}
	var found bool
	err := s.readOne(ctx, func(h *connHandle) error {
		var (
			row *sql.Row
			err error
		)
		if q.HasSession {
			row, err = h.queryRowID(stmtHasAvailableSession, q.EntityID, q.Subqueue, q.Session, q.Now, q.Now)
		} else {
			row, err = h.queryRowID(stmtHasAvailable, q.EntityID, q.Subqueue, q.Now, q.Now)
		}
		if err != nil {
			return err
		}
		var one int
		if err := row.Scan(&one); err == nil {
			found = true
			return nil
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		cur := s.cache.minLocked.Load()
		if cur == 0 || cur > q.Now {
			return nil
		}
		var actualMin int64
		mrow, err := h.queryRowID(stmtMinLockedUntil)
		if err != nil {
			return err
		}
		if err := mrow.Scan(&actualMin); err != nil {
			return err
		}
		if actualMin == 0 || actualMin > q.Now {
			s.cache.minLocked.CompareAndSwap(cur, actualMin)
			return nil
		}
		if q.HasSession {
			row, err = h.queryRowID(stmtHasAvailableLapsedSession, q.EntityID, q.Subqueue, q.Now, q.Now, q.Session)
		} else {
			row, err = h.queryRowID(stmtHasAvailableLapsed, q.EntityID, q.Subqueue, q.Now, q.Now)
		}
		if err != nil {
			return err
		}
		if err := row.Scan(&one); err == nil {
			found = true
			return nil
		} else if errors.Is(err, sql.ErrNoRows) {
			return nil
		} else {
			return err
		}
	})
	return found, err
}

// HasLapsedLocks reports whether a message lock expired at or before now and
// is still recorded.
func (t *Tx) HasLapsedLocks(now int64) (bool, error) {
	uncommitted := false
	if !t.readOnly {
		if t.delta.minLock > 0 && t.delta.minLock <= now {
			uncommitted = true
		}
		if t.group != nil && t.group.minLock > 0 && t.group.minLock <= now {
			uncommitted = true
		}
	}
	cur := t.s.cache.minLocked.Load()
	if !uncommitted && (cur == 0 || cur > now) {
		return false, nil
	}
	row, err := t.queryRowID(stmtMinLockedUntil)
	if err != nil {
		return false, err
	}
	var actualMin int64
	if err := row.Scan(&actualMin); err != nil {
		return false, err
	}
	if t.readOnly && (actualMin == 0 || actualMin > now) {
		t.s.cache.minLocked.CompareAndSwap(cur, actualMin)
	}
	return actualMin > 0 && actualMin <= now, nil
}

// ReleaseLapsedLocks clears the locks that expired at or before now, up to
// limit of them, oldest first, and returns the entities they belong to. The
// lock token goes, so the message is a candidate of messages_ready again.
func (t *Tx) ReleaseLapsedLocks(now int64, limit int) (entities []int64, n int, err error) {
	rows, err := t.queryID(stmtSelectLapsedLocks, now, limit)
	if err != nil {
		return nil, 0, err
	}
	var ids []int64
	seen := map[int64]bool{}
	for rows.Next() {
		var id, entity int64
		if err := rows.Scan(&id, &entity); err != nil {
			rows.Close()
			return nil, 0, err
		}
		ids = append(ids, id)
		if !seen[entity] {
			seen[entity] = true
			entities = append(entities, entity)
		}
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, 0, err
	}
	if len(ids) == 0 {
		return nil, 0, nil
	}
	// Update by explicit IDs in chunks so replication replays identically.
	var args []any
	rem := ids
	for len(rem) > 0 {
		var (
			chunk int
			sid   stmtID
		)
		switch {
		case len(rem) >= 64:
			chunk, sid = 64, stmtReleaseLocks64
		case len(rem) >= 16:
			chunk, sid = 16, stmtReleaseLocks16
		case len(rem) >= 4:
			chunk, sid = 4, stmtReleaseLocks4
		default:
			if _, err := t.execDyn(true, `UPDATE messages SET lock_token = NULL, locked_until = 0 WHERE id = ?`, rem[0]); err != nil {
				return nil, 0, err
			}
			rem = rem[1:]
			continue
		}
		if cap(args) < chunk {
			args = make([]any, chunk)
		} else {
			args = args[:chunk]
		}
		for i := range chunk {
			args[i] = rem[i]
		}
		execArgs := args
		if t.rec != nil {
			execArgs = append([]any(nil), args...)
		}
		if _, err := t.execID(sid, execArgs...); err != nil {
			return nil, 0, err
		}
		rem = rem[chunk:]
	}
	if !t.readOnly {
		for _, id := range ids {
			t.delta.lockOps = append(t.delta.lockOps, lockOp{kind: lockOpDelByID, id: id})
		}
		t.delta.resetMin = true
	}
	return entities, len(ids), nil
}

// MessagesBySeq returns the messages of a sub-queue with the given
// sequence numbers, in sequence order.
func (t *Tx) MessagesBySeq(entityID int64, subqueue int, seqs []int64) ([]*Message, error) {
	if len(seqs) == 0 {
		return nil, nil
	}
	args := make([]any, 0, 2+len(seqs))
	args = append(args, entityID, subqueue)
	for _, s := range seqs {
		args = append(args, s)
	}
	q := `SELECT ` + messageColumns + ` FROM messages
		WHERE entity_id = +? AND subqueue = +? AND seq IN (` + placeholders(len(seqs)) + `) ORDER BY seq`
	rows, err := t.queryDyn(len(seqs) <= 8, q, args...)
	if err != nil {
		return nil, err
	}
	return t.scanMessages(rows, len(seqs), true)
}

// ScheduledBySeq returns the scheduled messages of an entity's active queue
// whose sequence number, or the one they had on the topic, is in seqs.
func (t *Tx) ScheduledBySeq(entityID int64, seqs []int64) ([]*Message, error) {
	if len(seqs) == 0 {
		return nil, nil
	}
	ph := placeholders(len(seqs))
	args := make([]any, 0, 2+2*len(seqs))
	args = append(args, entityID)
	for _, s := range seqs {
		args = append(args, s)
	}
	args = append(args, entityID)
	for _, s := range seqs {
		args = append(args, s)
	}
	// UNION over two tiny partial indexes (messages_scheduled_seq and
	// messages_scheduled_origin) avoids scanning all scheduled messages.
	q := `SELECT ` + messageColumns + ` FROM messages WHERE id IN (
		SELECT id FROM messages WHERE entity_id = +? AND state = 2 AND seq IN (` + ph + `)
		UNION
		SELECT id FROM messages WHERE entity_id = +? AND state = 2 AND origin_seq > 0 AND origin_seq IN (` + ph + `)
	) AND subqueue = 0 ORDER BY seq`
	rows, err := t.queryDyn(len(seqs) <= 8, q, args...)
	if err != nil {
		return nil, err
	}
	return t.scanMessages(rows, len(seqs), true)
}

// PeekQuery selects messages to peek.
type PeekQuery struct {
	EntityID int64
	Subqueue int
	FromSeq  int64
	Limit    int
	// Session restricts the result to one session when HasSession is set.
	Session    string
	HasSession bool
}

// Peek returns messages of a sub-queue in any state, starting at FromSeq.
func (t *Tx) Peek(q PeekQuery) ([]*Message, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if q.HasSession {
		rows, err = t.queryID(stmtPeekSession, q.EntityID, q.Subqueue, q.Session, q.FromSeq, q.Limit)
	} else {
		rows, err = t.queryID(stmtPeek, q.EntityID, q.Subqueue, q.FromSeq, q.Limit)
	}
	if err != nil {
		return nil, err
	}
	return t.scanMessages(rows, q.Limit, true)
}

// DeleteOldest deletes up to limit of the oldest messages of a sub-queue that
// were enqueued before the cutoff (Unix milliseconds), in sequence order. It
// leaves alone messages that are locked at now, and scheduled ones, which
// are not enqueued yet. A non-empty session restricts it to that session.
// It returns how many it deleted.
func (t *Tx) DeleteOldest(entityID int64, subqueue int, before, now int64, limit int, session string) (int64, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if session != "" {
		rows, err = t.queryID(stmtSelectOldestSession, entityID, subqueue, session, before, now, limit)
	} else {
		rows, err = t.queryID(stmtSelectOldest, entityID, subqueue, before, now, limit)
	}
	if err != nil {
		return 0, err
	}
	var ids []int64
	var metas []msgMeta
	for rows.Next() {
		var id, sz int64
		var state int
		if err := rows.Scan(&id, &state, &sz); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, id)
		metas = append(metas, msgMeta{
			id:         id,
			entityID:   entityID,
			subqueue:   subqueue,
			state:      state,
			payloadLen: sz,
		})
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}
	if err := t.deleteIDsWithMetas(ids, metas); err != nil {
		return 0, err
	}
	return int64(len(ids)), nil
}

// DueScheduled returns scheduled messages whose enqueue time has come.
func (t *Tx) DueScheduled(now int64, limit int) ([]*Message, error) {
	rows, err := t.queryID(stmtDueScheduled, now, limit)
	if err != nil {
		return nil, err
	}
	return t.scanMessages(rows, limit, true)
}

// DueScheduledHeaders is DueScheduled without loading message payloads.
func (t *Tx) DueScheduledHeaders(now int64, limit int) ([]*Message, error) {
	rows, err := t.queryID(stmtDueScheduledHeaders, now, limit)
	if err != nil {
		return nil, err
	}
	return t.scanMessages(rows, limit, false)
}

// Expired returns unlocked messages of active sub-queues whose time to live
// has passed. Locked messages expire once their lock is released.
func (t *Tx) Expired(now int64, limit int) ([]*Message, error) {
	rows, err := t.queryID(stmtExpired, now, now, limit)
	if err != nil {
		return nil, err
	}
	return t.scanMessages(rows, limit, true)
}

// ExpiredHeaders is Expired without loading message payloads.
func (t *Tx) ExpiredHeaders(now int64, limit int) ([]*Message, error) {
	rows, err := t.queryID(stmtExpiredHeaders, now, now, limit)
	if err != nil {
		return nil, err
	}
	return t.scanMessages(rows, limit, false)
}

// NextTimer returns the earliest time after now at which a scheduled
// message becomes due, a message expires or a lock lapses, or 0 if there is
// none.
func (t *Tx) NextTimer(now int64) (int64, error) {
	row, err := t.queryRowID(stmtNextTimer, now, now, now, now)
	if err != nil {
		return 0, err
	}
	var next sql.NullInt64
	err = row.Scan(&next)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	return next.Int64, nil
}

// TimerProbeResult summarizes pending timer work at now without reading
// message payloads.
type TimerProbeResult struct {
	HasDueScheduled bool
	HasExpired      bool
	HasLapsedLocks  bool
	// LapsedEntities holds entities whose message or session locks lapsed in (last, now].
	LapsedEntities []int64
	// NextTimer is the earliest future deadline (> now), or 0 if none.
	NextTimer int64
}

func runTimerProbe(h *connHandle, now, last int64, cache *storeCache, updateMin bool) (TimerProbeResult, error) {
	var res TimerProbeResult
	row, err := h.queryRowID(stmtTimerProbe, now, last, now)
	if err != nil {
		return res, err
	}
	var minSched, minExp, minMsgLock, minSessFuture sql.NullInt64
	var hasLapsedSess int
	if err := row.Scan(&minSched, &minExp, &minMsgLock, &minSessFuture, &hasLapsedSess); err != nil {
		return res, err
	}
	if updateMin {
		cur := cache.minLocked.Load()
		val := int64(0)
		if minMsgLock.Valid {
			val = minMsgLock.Int64
		}
		if val == 0 || val > now {
			cache.minLocked.CompareAndSwap(cur, val)
		}
	}
	if minSched.Valid && minSched.Int64 <= now {
		res.HasDueScheduled = true
	}
	if minMsgLock.Valid && minMsgLock.Int64 <= now {
		res.HasLapsedLocks = true
	}
	nextExp := int64(0)
	if minExp.Valid {
		if minExp.Int64 <= now {
			// Verify at least one expired message is unlocked (locked ones wait for lock release).
			erow, err := h.queryRowID(stmtHasExpiredUnlocked, now, now)
			if err != nil {
				return res, err
			}
			var one int
			if err := erow.Scan(&one); err == nil {
				res.HasExpired = true
			} else if !errors.Is(err, sql.ErrNoRows) {
				return res, err
			} else {
				// All <= now expired messages are locked; find next future expiry for NextTimer.
				nrow, err := h.queryRowID(stmtNextExpiredAfter, now)
				if err != nil {
					return res, err
				}
				var nf sql.NullInt64
				if err := nrow.Scan(&nf); err != nil && !errors.Is(err, sql.ErrNoRows) {
					return res, err
				}
				nextExp = nf.Int64
			}
		} else {
			nextExp = minExp.Int64
		}
	}
	if res.HasDueScheduled || res.HasExpired || res.HasLapsedLocks {
		return res, nil
	}
	if hasLapsedSess != 0 {
		rows, err := h.queryID(stmtLockLapsedEntities, last, now, last, now)
		if err != nil {
			return res, err
		}
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return res, err
			}
			res.LapsedEntities = append(res.LapsedEntities, id)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return res, err
		}
	}
	next := int64(0)
	if minSched.Valid && minSched.Int64 > now {
		next = minPos(next, minSched.Int64)
	}
	if nextExp > now {
		next = minPos(next, nextExp)
	}
	if minMsgLock.Valid && minMsgLock.Int64 > now {
		next = minPos(next, minMsgLock.Int64)
	}
	if minSessFuture.Valid && minSessFuture.Int64 > now {
		next = minPos(next, minSessFuture.Int64)
	}
	res.NextTimer = next
	return res, nil
}

// TimerProbe summarizes pending timer work at now inside tx without reading payloads.
func (t *Tx) TimerProbe(now, last int64) (TimerProbeResult, error) {
	h, err := t.ensureConn()
	if err != nil {
		return TimerProbeResult{}, err
	}
	return runTimerProbe(h, now, last, &t.s.cache, t.readOnly)
}

// TimerProbe summarizes pending timer work at now on a pooled read connection
// without reading message payloads or opening a SQLite transaction.
func (s *Store) TimerProbe(ctx context.Context, now, last int64) (TimerProbeResult, error) {
	var res TimerProbeResult
	err := s.readOne(ctx, func(h *connHandle) error {
		var err error
		res, err = runTimerProbe(h, now, last, &s.cache, true)
		return err
	})
	return res, err
}

// Counts holds message counts of an entity.
type Counts struct {
	Active, DeadLetter, TransferDeadLetter, Scheduled, Deferred int64
	SizeBytes                                                   int64
}

// entityStatFor returns the effective entityStat for entityID (committed cache
// + uncommitted group/tx deltas). Returns (stat, true) when cache is valid.
func (t *Tx) entityStatFor(entityID int64) (entityStat, bool) {
	if !t.readOnly && t.delta.isDeleted(entityID) {
		return entityStat{}, true
	}
	if t.s.cache.statsDirty.Load() {
		return entityStat{}, false
	}
	var out entityStat
	deletedInGroup := t.group != nil && t.group.isDeleted(entityID)
	if !deletedInGroup {
		t.s.cache.mu.RLock()
		if es := t.s.cache.stats[entityID]; es != nil {
			out = *es
		}
		t.s.cache.mu.RUnlock()
	}
	if t.group != nil {
		if d, ok := t.group.statDelta(entityID); ok {
			out.addStat(&d)
		}
	}
	if !t.readOnly {
		if d, ok := t.delta.statDelta(entityID); ok {
			out.addStat(&d)
		}
	}
	return out, true
}

func (t *Tx) ensureStatsLoaded() error {
	if !t.s.cache.statsDirty.Load() {
		return nil
	}
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	return t.s.cache.reloadStatsFromConn(h)
}

// CountMessages counts the messages of an entity by sub-queue and state,
// served in O(1) from the transactional in-memory stats cache.
func (t *Tx) CountMessages(entityID int64) (Counts, error) {
	if err := t.ensureStatsLoaded(); err != nil {
		return Counts{}, err
	}
	st, _ := t.entityStatFor(entityID)
	return st.toCounts(), nil
}

// FastCounts returns the committed message counts of entityID directly from the
// in-memory stats cache without opening a database transaction.
func (s *Store) FastCounts(entityID int64) (Counts, error) {
	if s.cache.statsDirty.Load() {
		if err := s.readOne(bgCtx, func(h *connHandle) error {
			return s.cache.reloadStatsFromConn(h)
		}); err != nil {
			return Counts{}, err
		}
	}
	s.cache.mu.RLock()
	es := s.cache.stats[entityID]
	var c Counts
	if es != nil {
		c = es.toCounts()
	}
	s.cache.mu.RUnlock()
	return c, nil
}

// LockLapsedEntities returns the entities with message or session locks that
// lapsed in the interval (from, to].
func (t *Tx) LockLapsedEntities(from, to int64) ([]int64, error) {
	rows, err := t.queryID(stmtLockLapsedEntities, from, to, from, to)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
