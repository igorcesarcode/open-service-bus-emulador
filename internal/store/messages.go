package store

import (
	"cmp"
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"slices"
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

// IN-clause chunk bounds keep bound parameter counts well below SQLite's
// SQLITE_MAX_VARIABLE_NUMBER limit (even on legacy builds with 999).
const (
	seqQueryChunk      = 500 // 2 + 500 = 502 bound params
	schedSeqQueryChunk = 250 // 2 + 2*250 = 502 bound params
)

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

func nullString(s string) driver.Value {
	if s == "" {
		return nil
	}
	return s
}

func nullBytes(b []byte) driver.Value {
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

// lookupLockByToken resolves tk from uncommitted tx/group lock ops and Store.cache.
// Returns (entry, true) when the cache holds a definitive answer (entry may be nil
// for a definite miss), or (nil, false) when SQL must be consulted.
func (t *Tx) lookupLockByToken(tk tokenKey) (*lockEntry, bool) {
	if err := t.ensureCacheClean(dirtyLocks); err != nil {
		return nil, false
	}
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
	if err := t.ensureCacheClean(dirtyLocks); err != nil {
		return nil, false
	}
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
	h, err := t.ensureConn()
	if err != nil {
		return msgMeta{}, false, err
	}
	nv := h.prepNV(1)
	nv[0].Value = id
	found, err := h.queryOneRow(stmtSelectMessageMetaByID, 1, 5)
	if err != nil || !found {
		return msgMeta{}, false, err
	}
	m := msgMeta{
		id:         id,
		entityID:   asInt64(h.scanVals[0]),
		subqueue:   int(asInt64(h.scanVals[1])),
		state:      int(asInt64(h.scanVals[2])),
		payloadLen: asInt64(h.scanVals[3]),
		hasBlob:    asInt64(h.scanVals[4]) > 0,
	}
	h.clearScanVals(5)
	return m, true, nil
}

// InsertMessage stores m and sets its ID.
func (t *Tx) InsertMessage(m *Message) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	inline, blobSize := splitPayload(m.Payload)
	nv := h.prepNV(17)
	nv[0].Value = m.EntityID
	nv[1].Value = int64(m.Subqueue)
	nv[2].Value = m.Seq
	nv[3].Value = int64(m.State)
	nv[4].Value = nullString(m.SessionID)
	nv[5].Value = nullString(m.MessageID)
	nv[6].Value = m.EnqueuedAt
	nv[7].Value = m.VisibleAt
	nv[8].Value = m.ExpiresAt
	nv[9].Value = int64(m.DeliveryCount)
	nv[10].Value = nullBytes(m.LockToken)
	nv[11].Value = m.LockedUntil
	nv[12].Value = nullString(m.DeadLetterSource)
	nv[13].Value = inline
	nv[14].Value = m.OriginSeq
	nv[15].Value = int64(m.Partition)
	nv[16].Value = blobSize
	res, err := t.execPrepared(h, stmtInsertMessage, 17)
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
		bnv := h.prepNV(2)
		bnv[0].Value = m.ID
		bnv[1].Value = m.Payload
		if _, err := t.execPrepared(h, stmtInsertBlob, 2); err != nil {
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

func (t *Tx) insertInlineBatch(h *connHandle, batch []*Message) error {
	const colsPerMsg = 17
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
		nv := h.prepNV(need)
		// Reuse boxed int64 values for fields commonly identical across a batch.
		var (
			lastEID, lastEnq, lastVis, lastExp int64
			eidVal, enqVal, visVal, expVal     driver.Value
			zeroVal                            = driver.Value(int64(0))
		)
		off := 0
		for _, m := range chunk {
			inline, _ := splitPayload(m.Payload)
			if eidVal == nil || m.EntityID != lastEID {
				lastEID = m.EntityID
				eidVal = m.EntityID
			}
			if enqVal == nil || m.EnqueuedAt != lastEnq {
				lastEnq = m.EnqueuedAt
				enqVal = m.EnqueuedAt
			}
			if visVal == nil || m.VisibleAt != lastVis {
				lastVis = m.VisibleAt
				visVal = m.VisibleAt
			}
			if expVal == nil || m.ExpiresAt != lastExp {
				lastExp = m.ExpiresAt
				expVal = m.ExpiresAt
			}
			nv[off].Value = eidVal
			nv[off+1].Value = int64(m.Subqueue)
			nv[off+2].Value = m.Seq
			nv[off+3].Value = int64(m.State)
			nv[off+4].Value = nullString(m.SessionID)
			nv[off+5].Value = nullString(m.MessageID)
			nv[off+6].Value = enqVal
			nv[off+7].Value = visVal
			nv[off+8].Value = expVal
			nv[off+9].Value = int64(m.DeliveryCount)
			nv[off+10].Value = nil
			nv[off+11].Value = m.LockedUntil
			nv[off+12].Value = nullString(m.DeadLetterSource)
			nv[off+13].Value = inline
			nv[off+14].Value = m.OriginSeq
			nv[off+15].Value = int64(m.Partition)
			nv[off+16].Value = zeroVal
			off += colsPerMsg
		}
		if _, err := t.execPrepared(h, id, need); err != nil {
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
	h, err := t.ensureConn()
	if err != nil {
		return err
	}

	runStart := 0
	for i, m := range ms {
		if len(m.Payload) > inlinePayloadMax || len(m.LockToken) > 0 {
			if i > runStart {
				if err := t.insertInlineBatch(h, ms[runStart:i]); err != nil {
					return err
				}
			}
			if err := t.InsertMessage(m); err != nil {
				return err
			}
			runStart = i + 1
		}
	}
	if runStart < len(ms) {
		return t.insertInlineBatch(h, ms[runStart:])
	}
	return nil
}

// UpdateMessage stores the mutable fields of m.
func (t *Tx) UpdateMessage(m *Message) error {
	oldMeta, found, err := t.resolveMeta(m.ID)
	if err != nil {
		return fmt.Errorf("store: update message: %w", err)
	}
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	inline, blobSize := splitPayload(m.Payload)
	nv := h.prepNV(12)
	nv[0].Value = m.EntityID
	nv[1].Value = int64(m.Subqueue)
	nv[2].Value = int64(m.State)
	nv[3].Value = m.VisibleAt
	nv[4].Value = m.ExpiresAt
	nv[5].Value = int64(m.DeliveryCount)
	nv[6].Value = nullBytes(m.LockToken)
	nv[7].Value = m.LockedUntil
	nv[8].Value = nullString(m.DeadLetterSource)
	nv[9].Value = inline
	nv[10].Value = blobSize
	nv[11].Value = m.ID
	if _, err := t.execPrepared(h, stmtUpdateMessage, 12); err != nil {
		return fmt.Errorf("store: update message: %w", err)
	}
	if blobSize > 0 {
		bnv := h.prepNV(2)
		bnv[0].Value = m.ID
		bnv[1].Value = m.Payload
		if _, err := t.execPrepared(h, stmtInsertBlob, 2); err != nil {
			return fmt.Errorf("store: update message blob: %w", err)
		}
	} else if found && oldMeta.hasBlob {
		bnv := h.prepNV(1)
		bnv[0].Value = m.ID
		if _, err := t.execPrepared(h, stmtDeleteBlob, 1); err != nil {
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
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	return t.lockMessageOn(h, m, m.LockedUntil)
}

func (t *Tx) lockMessageOn(h *connHandle, m *Message, lockedUntilVal driver.Value) error {
	nv := h.prepNV(4)
	nv[0].Value = int64(m.DeliveryCount)
	nv[1].Value = nullBytes(m.LockToken)
	nv[2].Value = lockedUntilVal
	nv[3].Value = m.ID
	if _, err := t.execPrepared(h, stmtLockMessage, 4); err != nil {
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
	if len(ms) == 0 {
		return nil
	}
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	var (
		lastUntil int64
		untilVal  driver.Value
	)
	for _, m := range ms {
		if untilVal == nil || m.LockedUntil != lastUntil {
			lastUntil = m.LockedUntil
			untilVal = m.LockedUntil
		}
		if err := t.lockMessageOn(h, m, untilVal); err != nil {
			return err
		}
	}
	return nil
}

// RenewMessageLock stores the new lock expiry of m.
func (t *Tx) RenewMessageLock(m *Message) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(2)
	nv[0].Value = m.LockedUntil
	nv[1].Value = m.ID
	if _, err := t.execPrepared(h, stmtRenewMessageLock, 2); err != nil {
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
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(2)
	nv[0].Value = int64(m.DeliveryCount)
	nv[1].Value = m.ID
	if _, err := t.execPrepared(h, stmtUnlockMessage, 2); err != nil {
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
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(1)
	nv[0].Value = id
	if _, err := t.execPrepared(h, stmtDeferMessage, 1); err != nil {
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
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(2)
	nv[0].Value = int64(m.State)
	nv[1].Value = m.ID
	if _, err := t.execPrepared(h, stmtActivateMessage, 2); err != nil {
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
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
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
			nv := h.prepNV(2)
			nv[0].Value = int64(StateActive)
			nv[1].Value = rem[0]
			if _, err := t.execPrepared(h, stmtActivateMessage, 2); err != nil {
				return fmt.Errorf("store: activate messages: %w", err)
			}
			rem = rem[1:]
			continue
		}
		nv := h.prepNV(n)
		for i := range n {
			nv[i].Value = rem[i]
		}
		if _, err := t.execPrepared(h, id, n); err != nil {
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
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(1)
	nv[0].Value = id
	if _, err := t.execPrepared(h, stmtDeleteMessage, 1); err != nil {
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
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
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
			nv := h.prepNV(1)
			nv[0].Value = rem[0]
			if _, err := t.execPrepared(h, stmtDeleteMessage, 1); err != nil {
				return err
			}
			rem = rem[1:]
			continue
		}
		nv := h.prepNV(n)
		for i := range n {
			nv[i].Value = rem[i]
		}
		if _, err := t.execPrepared(h, id, n); err != nil {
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
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	nv := h.prepNV(1)
	nv[0].Value = id
	found, err := h.queryOneRow(stmtSelectMessagePayloadByID, 1, 2)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrNotFound
	}
	raw := asBytes(h.scanVals[0])
	blobSize := asInt64(h.scanVals[1])
	h.clearScanVals(2)
	if blobSize > 0 {
		nv := h.prepNV(1)
		nv[0].Value = id
		bfound, err := h.queryOneRow(stmtSelectBlob, 1, 1)
		if err != nil {
			return nil, err
		}
		if bfound {
			raw = asBytes(h.scanVals[0])
			h.clearScanVals(1)
		} else {
			raw = nil
		}
	}
	if len(raw) == 0 {
		return nil, nil
	}
	return raw, nil
}

// MessageByLock returns the message holding lockToken.
func (t *Tx) MessageByLock(lockToken []byte) (*Message, error) {
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	nv := h.prepNV(1)
	nv[0].Value = lockToken
	ms, err := h.scanMsgsRaw(stmtMessageByLock, 1, 1, true, t.writeDelta())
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
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	nv := h.prepNV(1)
	nv[0].Value = lockToken
	ms, err := h.scanMsgsRaw(stmtMessageHeaderByLock, 1, 1, false, t.writeDelta())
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
	if st, ok := t.entityStatFor(q.EntityID); ok && q.Subqueue >= 0 && q.Subqueue < 3 {
		if st.counts[q.Subqueue][StateActive] <= 0 {
			return nil, nil
		}
	}
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	eidVal := driver.Value(q.EntityID)
	sqVal := driver.Value(int64(q.Subqueue))
	nowVal := driver.Value(q.Now)
	limVal := driver.Value(int64(q.Limit))

	var ready []*Message
	if q.HasSession {
		nv := h.prepNV(6)
		nv[0].Value = eidVal
		nv[1].Value = sqVal
		nv[2].Value = q.Session
		nv[3].Value = nowVal
		nv[4].Value = nowVal
		nv[5].Value = limVal
		ready, err = h.scanMsgsRaw(stmtAvailableReadySession, 6, q.Limit, true, t.writeDelta())
	} else {
		nv := h.prepNV(5)
		nv[0].Value = eidVal
		nv[1].Value = sqVal
		nv[2].Value = nowVal
		nv[3].Value = nowVal
		nv[4].Value = limVal
		ready, err = h.scanMsgsRaw(stmtAvailableReady, 5, q.Limit, true, t.writeDelta())
	}
	if err != nil {
		return nil, err
	}
	// Most of the time no lock has lapsed, checked in O(1) via minLocked cache.
	if lapsed, err := t.HasLapsedLocks(q.Now); err != nil || !lapsed {
		return ready, err
	}
	var lapsed []*Message
	if q.HasSession {
		nv := h.prepNV(6)
		nv[0].Value = eidVal
		nv[1].Value = sqVal
		nv[2].Value = nowVal
		nv[3].Value = nowVal
		nv[4].Value = q.Session
		nv[5].Value = limVal
		lapsed, err = h.scanMsgsRaw(stmtAvailableLapsedSession, 6, q.Limit, true, t.writeDelta())
	} else {
		nv := h.prepNV(5)
		nv[0].Value = eidVal
		nv[1].Value = sqVal
		nv[2].Value = nowVal
		nv[3].Value = nowVal
		nv[4].Value = limVal
		lapsed, err = h.scanMsgsRaw(stmtAvailableLapsed, 5, q.Limit, true, t.writeDelta())
	}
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
	// O(1) empty-entity fast path (also valid for session queries: if total
	// active count in the subqueue is 0, no session can have active messages).
	if st, ok := t.entityStatFor(q.EntityID); ok && q.Subqueue >= 0 && q.Subqueue < 3 {
		if st.counts[q.Subqueue][StateActive] <= 0 {
			return false, nil
		}
	}
	h, err := t.ensureConn()
	if err != nil {
		return false, err
	}
	eidVal := driver.Value(q.EntityID)
	sqVal := driver.Value(int64(q.Subqueue))
	nowVal := driver.Value(q.Now)

	var found bool
	if q.HasSession {
		nv := h.prepNV(5)
		nv[0].Value = eidVal
		nv[1].Value = sqVal
		nv[2].Value = q.Session
		nv[3].Value = nowVal
		nv[4].Value = nowVal
		found, err = h.queryOneRow(stmtHasAvailableSession, 5, 1)
	} else {
		nv := h.prepNV(4)
		nv[0].Value = eidVal
		nv[1].Value = sqVal
		nv[2].Value = nowVal
		nv[3].Value = nowVal
		found, err = h.queryOneRow(stmtHasAvailable, 4, 1)
	}
	if err != nil {
		return false, err
	}
	if found {
		h.clearScanVals(1)
		return true, nil
	}
	lapsed, err := t.HasLapsedLocks(q.Now)
	if err != nil || !lapsed {
		return false, err
	}
	if q.HasSession {
		nv := h.prepNV(5)
		nv[0].Value = eidVal
		nv[1].Value = sqVal
		nv[2].Value = nowVal
		nv[3].Value = nowVal
		nv[4].Value = q.Session
		found, err = h.queryOneRow(stmtHasAvailableLapsedSession, 5, 1)
	} else {
		nv := h.prepNV(4)
		nv[0].Value = eidVal
		nv[1].Value = sqVal
		nv[2].Value = nowVal
		nv[3].Value = nowVal
		found, err = h.queryOneRow(stmtHasAvailableLapsed, 4, 1)
	}
	if err != nil {
		return false, err
	}
	if found {
		h.clearScanVals(1)
	}
	return found, nil
}

// HasAvailable reports whether a deliverable message matching q exists, using
// an O(1) in-memory empty check and a single-statement non-transactional read
// fallback (zero BEGIN/COMMIT overhead).
func (s *Store) HasAvailable(ctx context.Context, q AvailableQuery) (bool, error) {
	if s.cache.dirty.Load()&dirtyStats == 0 && q.Subqueue >= 0 && q.Subqueue < 3 {
		s.cache.mu.RLock()
		es := s.cache.stats[q.EntityID]
		empty := es == nil || es.counts[q.Subqueue][StateActive] <= 0
		s.cache.mu.RUnlock()
		if empty {
			return false, nil
		}
	}
	h, err := s.acquireRead(ctx)
	if err != nil {
		return false, err
	}
	defer s.releaseRead(h)

	eidVal := driver.Value(q.EntityID)
	sqVal := driver.Value(int64(q.Subqueue))
	nowVal := driver.Value(q.Now)

	var ok bool
	if q.HasSession {
		nv := h.prepNV(5)
		nv[0].Value = eidVal
		nv[1].Value = sqVal
		nv[2].Value = q.Session
		nv[3].Value = nowVal
		nv[4].Value = nowVal
		ok, err = h.queryOneRow(stmtHasAvailableSession, 5, 1)
	} else {
		nv := h.prepNV(4)
		nv[0].Value = eidVal
		nv[1].Value = sqVal
		nv[2].Value = nowVal
		nv[3].Value = nowVal
		ok, err = h.queryOneRow(stmtHasAvailable, 4, 1)
	}
	if err != nil {
		return false, err
	}
	if ok {
		h.clearScanVals(1)
		return true, nil
	}
	cur := s.cache.minLocked.Load()
	if cur == 0 || cur > q.Now {
		return false, nil
	}
	// Capture lockEpoch BEFORE querying stmtMinLockedUntil so a concurrent
	// commit setting an earlier lock cannot be overwritten (ABA-safe).
	epoch := s.cache.lockEpoch.Load()
	mok, err := h.queryOneRow(stmtMinLockedUntil, 0, 1)
	if err != nil {
		return false, err
	}
	var actualMin int64
	if mok {
		actualMin = asInt64(h.scanVals[0])
		h.clearScanVals(1)
	}
	if actualMin == 0 || actualMin > q.Now || cur == 1 {
		s.cache.tryAdvanceMinLocked(epoch, actualMin)
	}
	if actualMin == 0 || actualMin > q.Now {
		return false, nil
	}
	if q.HasSession {
		nv := h.prepNV(5)
		nv[0].Value = eidVal
		nv[1].Value = sqVal
		nv[2].Value = nowVal
		nv[3].Value = nowVal
		nv[4].Value = q.Session
		ok, err = h.queryOneRow(stmtHasAvailableLapsedSession, 5, 1)
	} else {
		nv := h.prepNV(4)
		nv[0].Value = eidVal
		nv[1].Value = sqVal
		nv[2].Value = nowVal
		nv[3].Value = nowVal
		ok, err = h.queryOneRow(stmtHasAvailableLapsed, 4, 1)
	}
	if err != nil {
		return false, err
	}
	if ok {
		h.clearScanVals(1)
		return true, nil
	}
	return false, nil
}

// canUpdateMinLocked reports whether a write Tx sees only committed lock state
// (no uncommitted lock mutations in t.delta or t.group), making it safe to
// advance storeCache.minLocked from wconn under Store.repMu.
func (t *Tx) canUpdateMinLocked() bool {
	if t.readOnly {
		return true
	}
	if len(t.delta.lockOps) > 0 || t.delta.resetMin || t.delta.minLock > 0 {
		return false
	}
	if t.group != nil && (len(t.group.lockOps) > 0 || t.group.resetMin || t.group.minLock > 0) {
		return false
	}
	return true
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
	h, err := t.ensureConn()
	if err != nil {
		return false, err
	}
	var epoch uint64
	canUpdate := t.canUpdateMinLocked()
	if canUpdate {
		if t.readOnly {
			// Captured before BEGIN DEFERRED in ensureConn so pinned snapshots
			// cannot race with a newer concurrent commit.
			epoch = t.readEpoch
		} else {
			// Write Tx holds repMu; no concurrent commit can race.
			epoch = t.s.cache.lockEpoch.Load()
		}
	}
	ok, err := h.queryOneRow(stmtMinLockedUntil, 0, 1)
	if err != nil {
		return false, err
	}
	var actualMin int64
	if ok {
		actualMin = asInt64(h.scanVals[0])
		h.clearScanVals(1)
	}
	if canUpdate && (actualMin == 0 || actualMin > now || cur == 1) {
		t.s.cache.tryAdvanceMinLocked(epoch, actualMin)
	}
	return actualMin > 0 && actualMin <= now, nil
}

// ReleaseLapsedLocks clears the locks that expired at or before now, up to
// limit of them, oldest first, and returns the entities they belong to. The
// lock token goes, so the message is a candidate of messages_ready again.
func (t *Tx) ReleaseLapsedLocks(now int64, limit int) (entities []int64, n int, err error) {
	h, err := t.ensureConn()
	if err != nil {
		return nil, 0, err
	}
	nv := h.prepNV(2)
	nv[0].Value = now
	nv[1].Value = int64(limit)
	var ids []int64
	seen := map[int64]bool{}
	err = h.queryRaw(stmtSelectLapsedLocks, 2, func(rows driver.Rows) error {
		vals := h.prepScanVals(2)
		defer h.clearScanVals(2)
		for {
			if err := rows.Next(vals); err == io.EOF {
				return nil
			} else if err != nil {
				return err
			}
			id := asInt64(vals[0])
			entity := asInt64(vals[1])
			ids = append(ids, id)
			if !seen[entity] {
				seen[entity] = true
				entities = append(entities, entity)
			}
		}
	})
	if err != nil {
		return nil, 0, err
	}
	if len(ids) == 0 {
		return nil, 0, nil
	}
	// Update by explicit IDs in chunks so replication replays identically.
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
			nv := h.prepNV(1)
			nv[0].Value = rem[0]
			if _, err := t.execPrepared(h, stmtReleaseLock, 1); err != nil {
				return nil, 0, err
			}
			rem = rem[1:]
			continue
		}
		nv := h.prepNV(chunk)
		for i := range chunk {
			nv[i].Value = rem[i]
		}
		if _, err := t.execPrepared(h, sid, chunk); err != nil {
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

func (t *Tx) messagesBySeqChunk(h *connHandle, entityID int64, subqueue int, chunk []int64) ([]*Message, error) {
	n := 2 + len(chunk)
	nv := h.prepNV(n)
	nv[0].Value = entityID
	nv[1].Value = int64(subqueue)
	for i, s := range chunk {
		nv[2+i].Value = s
	}
	q := `SELECT ` + msgCols + ` FROM messages
		WHERE entity_id = +? AND subqueue = +? AND seq IN (` + placeholders(len(chunk)) + `) ORDER BY seq`
	cacheable := len(chunk) <= 8 || len(chunk) == seqQueryChunk
	return h.scanMsgsDynRaw(cacheable, q, n, len(chunk), true, t.writeDelta())
}

// MessagesBySeq returns the messages of a sub-queue with the given
// sequence numbers, in sequence order.
func (t *Tx) MessagesBySeq(entityID int64, subqueue int, seqs []int64) ([]*Message, error) {
	if len(seqs) == 0 {
		return nil, nil
	}
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	if len(seqs) <= seqQueryChunk {
		return t.messagesBySeqChunk(h, entityID, subqueue, seqs)
	}
	seen := make(map[int64]struct{}, len(seqs))
	out := make([]*Message, 0, len(seqs))
	for off := 0; off < len(seqs); off += seqQueryChunk {
		end := min(off+seqQueryChunk, len(seqs))
		part, err := t.messagesBySeqChunk(h, entityID, subqueue, seqs[off:end])
		if err != nil {
			return nil, err
		}
		for _, m := range part {
			if _, dup := seen[m.ID]; dup {
				continue
			}
			seen[m.ID] = struct{}{}
			out = append(out, m)
		}
	}
	slices.SortFunc(out, func(a, b *Message) int {
		return cmp.Compare(a.Seq, b.Seq)
	})
	return out, nil
}

func (t *Tx) scheduledBySeqChunk(h *connHandle, entityID int64, chunk []int64) ([]*Message, error) {
	n := 2 + 2*len(chunk)
	nv := h.prepNV(n)
	eidVal := driver.Value(entityID)
	nv[0].Value = eidVal
	for i, s := range chunk {
		nv[1+i].Value = s
	}
	off := 1 + len(chunk)
	nv[off].Value = eidVal
	for i, s := range chunk {
		nv[off+1+i].Value = s
	}
	ph := placeholders(len(chunk))
	// UNION over two tiny partial indexes (messages_scheduled_seq and
	// messages_scheduled_origin) avoids scanning all scheduled messages.
	q := `SELECT ` + msgCols + ` FROM messages WHERE id IN (
		SELECT id FROM messages WHERE entity_id = +? AND state = 2 AND seq IN (` + ph + `)
		UNION
		SELECT id FROM messages WHERE entity_id = +? AND state = 2 AND origin_seq > 0 AND origin_seq IN (` + ph + `)
	) AND subqueue = 0 ORDER BY seq`
	cacheable := len(chunk) <= 8 || len(chunk) == schedSeqQueryChunk
	return h.scanMsgsDynRaw(cacheable, q, n, len(chunk), true, t.writeDelta())
}

// ScheduledBySeq returns the scheduled messages of an entity's active queue
// whose sequence number, or the one they had on the topic, is in seqs.
func (t *Tx) ScheduledBySeq(entityID int64, seqs []int64) ([]*Message, error) {
	if len(seqs) == 0 {
		return nil, nil
	}
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	if len(seqs) <= schedSeqQueryChunk {
		return t.scheduledBySeqChunk(h, entityID, seqs)
	}
	seen := make(map[int64]struct{}, len(seqs))
	out := make([]*Message, 0, len(seqs))
	for off := 0; off < len(seqs); off += schedSeqQueryChunk {
		end := min(off+schedSeqQueryChunk, len(seqs))
		part, err := t.scheduledBySeqChunk(h, entityID, seqs[off:end])
		if err != nil {
			return nil, err
		}
		for _, m := range part {
			if _, dup := seen[m.ID]; dup {
				continue
			}
			seen[m.ID] = struct{}{}
			out = append(out, m)
		}
	}
	slices.SortFunc(out, func(a, b *Message) int {
		return cmp.Compare(a.Seq, b.Seq)
	})
	return out, nil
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
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	if q.HasSession {
		nv := h.prepNV(5)
		nv[0].Value = q.EntityID
		nv[1].Value = int64(q.Subqueue)
		nv[2].Value = q.Session
		nv[3].Value = q.FromSeq
		nv[4].Value = int64(q.Limit)
		return h.scanMsgsRaw(stmtPeekSession, 5, q.Limit, true, t.writeDelta())
	}
	nv := h.prepNV(4)
	nv[0].Value = q.EntityID
	nv[1].Value = int64(q.Subqueue)
	nv[2].Value = q.FromSeq
	nv[3].Value = int64(q.Limit)
	return h.scanMsgsRaw(stmtPeek, 4, q.Limit, true, t.writeDelta())
}

// DeleteOldest deletes up to limit of the oldest messages of a sub-queue that
// were enqueued before the cutoff (Unix milliseconds), in sequence order. It
// leaves alone messages that are locked at now, and scheduled ones, which
// are not enqueued yet. A non-empty session restricts it to that session.
// It returns how many it deleted.
func (t *Tx) DeleteOldest(entityID int64, subqueue int, before, now int64, limit int, session string) (int64, error) {
	h, err := t.ensureConn()
	if err != nil {
		return 0, err
	}
	var (
		sid   stmtID
		nArgs int
	)
	if session != "" {
		sid, nArgs = stmtSelectOldestSession, 6
		nv := h.prepNV(6)
		nv[0].Value = entityID
		nv[1].Value = int64(subqueue)
		nv[2].Value = session
		nv[3].Value = before
		nv[4].Value = now
		nv[5].Value = int64(limit)
	} else {
		sid, nArgs = stmtSelectOldest, 5
		nv := h.prepNV(5)
		nv[0].Value = entityID
		nv[1].Value = int64(subqueue)
		nv[2].Value = before
		nv[3].Value = now
		nv[4].Value = int64(limit)
	}
	var ids []int64
	var metas []msgMeta
	err = h.queryRaw(sid, nArgs, func(rows driver.Rows) error {
		vals := h.prepScanVals(3)
		defer h.clearScanVals(3)
		for {
			if err := rows.Next(vals); err == io.EOF {
				return nil
			} else if err != nil {
				return err
			}
			id := asInt64(vals[0])
			state := int(asInt64(vals[1]))
			sz := asInt64(vals[2])
			ids = append(ids, id)
			metas = append(metas, msgMeta{
				id:         id,
				entityID:   entityID,
				subqueue:   subqueue,
				state:      state,
				payloadLen: sz,
			})
		}
	})
	if err != nil {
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
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	nv := h.prepNV(2)
	nv[0].Value = now
	nv[1].Value = int64(limit)
	return h.scanMsgsRaw(stmtDueScheduled, 2, limit, true, t.writeDelta())
}

// DueScheduledHeaders is DueScheduled without loading message payloads.
func (t *Tx) DueScheduledHeaders(now int64, limit int) ([]*Message, error) {
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	nv := h.prepNV(2)
	nv[0].Value = now
	nv[1].Value = int64(limit)
	return h.scanMsgsRaw(stmtDueScheduledHeaders, 2, limit, false, t.writeDelta())
}

// Expired returns unlocked messages of active sub-queues whose time to live
// has passed. Locked messages expire once their lock is released.
func (t *Tx) Expired(now int64, limit int) ([]*Message, error) {
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	nowVal := driver.Value(now)
	nv := h.prepNV(3)
	nv[0].Value = nowVal
	nv[1].Value = nowVal
	nv[2].Value = int64(limit)
	return h.scanMsgsRaw(stmtExpired, 3, limit, true, t.writeDelta())
}

// ExpiredHeaders is Expired without loading message payloads.
func (t *Tx) ExpiredHeaders(now int64, limit int) ([]*Message, error) {
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	nowVal := driver.Value(now)
	nv := h.prepNV(3)
	nv[0].Value = nowVal
	nv[1].Value = nowVal
	nv[2].Value = int64(limit)
	return h.scanMsgsRaw(stmtExpiredHeaders, 3, limit, false, t.writeDelta())
}

// NextTimer returns the earliest time after now at which a scheduled
// message becomes due, a message expires or a lock lapses, or 0 if there is
// none.
func (t *Tx) NextTimer(now int64) (int64, error) {
	h, err := t.ensureConn()
	if err != nil {
		return 0, err
	}
	nowVal := driver.Value(now)
	nv := h.prepNV(4)
	nv[0].Value = nowVal
	nv[1].Value = nowVal
	nv[2].Value = nowVal
	nv[3].Value = nowVal
	ok, err := h.queryOneRow(stmtNextTimer, 4, 1)
	if err != nil || !ok {
		return 0, err
	}
	next := asInt64(h.scanVals[0])
	h.clearScanVals(1)
	return next, nil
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

func runTimerProbe(h *connHandle, now, last int64, cache *storeCache, updateMin bool, epoch uint64) (TimerProbeResult, error) {
	var res TimerProbeResult
	nowVal := driver.Value(now)
	lastVal := driver.Value(last)
	nv := h.prepNV(3)
	nv[0].Value = nowVal
	nv[1].Value = lastVal
	nv[2].Value = nowVal
	ok, err := h.queryOneRow(stmtTimerProbe, 3, 5)
	if err != nil || !ok {
		return res, err
	}
	minSched, hasMinSched := asOptInt64(h.scanVals[0])
	minExp, hasMinExp := asOptInt64(h.scanVals[1])
	minMsgLock, hasMinMsgLock := asOptInt64(h.scanVals[2])
	minSessFuture, hasMinSessFuture := asOptInt64(h.scanVals[3])
	hasLapsedSess := asInt64(h.scanVals[4])
	h.clearScanVals(5)

	if updateMin {
		val := int64(0)
		if hasMinMsgLock {
			val = minMsgLock
		}
		if val == 0 || val > now || cache.minLocked.Load() == 1 {
			cache.tryAdvanceMinLocked(epoch, val)
		}
	}
	if hasMinSched && minSched <= now {
		res.HasDueScheduled = true
	}
	if hasMinMsgLock && minMsgLock <= now {
		res.HasLapsedLocks = true
	}
	nextExp := int64(0)
	if hasMinExp {
		if minExp <= now {
			// Verify at least one expired message is unlocked (locked ones wait for lock release).
			nv := h.prepNV(2)
			nv[0].Value = nowVal
			nv[1].Value = nowVal
			eok, err := h.queryOneRow(stmtHasExpiredUnlocked, 2, 1)
			if err != nil {
				return res, err
			}
			if eok {
				h.clearScanVals(1)
				res.HasExpired = true
			} else {
				// All <= now expired messages are locked; find next future expiry for NextTimer.
				nv := h.prepNV(1)
				nv[0].Value = nowVal
				nok, err := h.queryOneRow(stmtNextExpiredAfter, 1, 1)
				if err != nil {
					return res, err
				}
				if nok {
					nextExp = asInt64(h.scanVals[0])
					h.clearScanVals(1)
				}
			}
		} else {
			nextExp = minExp
		}
	}
	if res.HasDueScheduled || res.HasExpired || res.HasLapsedLocks {
		return res, nil
	}
	if hasLapsedSess != 0 {
		nv := h.prepNV(4)
		nv[0].Value = lastVal
		nv[1].Value = nowVal
		nv[2].Value = lastVal
		nv[3].Value = nowVal
		err := h.queryRaw(stmtLockLapsedEntities, 4, func(rows driver.Rows) error {
			vals := h.prepScanVals(1)
			defer h.clearScanVals(1)
			for {
				if err := rows.Next(vals); err == io.EOF {
					return nil
				} else if err != nil {
					return err
				}
				res.LapsedEntities = append(res.LapsedEntities, asInt64(vals[0]))
			}
		})
		if err != nil {
			return res, err
		}
	}
	next := int64(0)
	if hasMinSched && minSched > now {
		next = minPos(next, minSched)
	}
	if nextExp > now {
		next = minPos(next, nextExp)
	}
	if hasMinMsgLock && minMsgLock > now {
		next = minPos(next, minMsgLock)
	}
	if hasMinSessFuture && minSessFuture > now {
		next = minPos(next, minSessFuture)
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
	canUpdate := t.canUpdateMinLocked()
	var epoch uint64
	if canUpdate {
		if t.readOnly {
			epoch = t.readEpoch
		} else {
			epoch = t.s.cache.lockEpoch.Load()
		}
	}
	return runTimerProbe(h, now, last, &t.s.cache, canUpdate, epoch)
}

// TimerProbe summarizes pending timer work at now on a pooled read connection
// without reading message payloads or opening a SQLite transaction.
func (s *Store) TimerProbe(ctx context.Context, now, last int64) (TimerProbeResult, error) {
	h, err := s.acquireRead(ctx)
	if err != nil {
		return TimerProbeResult{}, err
	}
	defer s.releaseRead(h)
	epoch := s.cache.lockEpoch.Load()
	return runTimerProbe(h, now, last, &s.cache, true, epoch)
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
	if t.s.cache.dirty.Load()&dirtyStats != 0 {
		return entityStat{}, false
	}
	var out entityStat
	clearedInTx := !t.readOnly && t.delta.isCleared(entityID)
	if !clearedInTx {
		clearedInGroup := t.group != nil && t.group.isCleared(entityID)
		if !clearedInGroup {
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
	}
	if !t.readOnly {
		if d, ok := t.delta.statDelta(entityID); ok {
			out.addStat(&d)
		}
	}
	return out, true
}

func (t *Tx) ensureStatsLoaded() error {
	return t.ensureCacheClean(dirtyStats)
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
	if err := s.ensureCacheClean(dirtyStats); err != nil {
		return Counts{}, err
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
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	fromVal := driver.Value(from)
	toVal := driver.Value(to)
	nv := h.prepNV(4)
	nv[0].Value = fromVal
	nv[1].Value = toVal
	nv[2].Value = fromVal
	nv[3].Value = toVal
	var ids []int64
	err = h.queryRaw(stmtLockLapsedEntities, 4, func(rows driver.Rows) error {
		vals := h.prepScanVals(1)
		defer h.clearScanVals(1)
		for {
			if err := rows.Next(vals); err == io.EOF {
				return nil
			} else if err != nil {
				return err
			}
			ids = append(ids, asInt64(vals[0]))
		}
	})
	return ids, err
}
