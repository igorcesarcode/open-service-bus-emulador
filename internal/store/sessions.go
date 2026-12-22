package store

import (
	"database/sql/driver"
	"fmt"
	"io"
)

// Session is the stored lock and state of one message session.
type Session struct {
	EntityID    int64
	SessionID   string
	State       []byte // nil when no state is set
	LockToken   []byte // nil when unlocked
	LockedUntil int64
	UpdatedAt   int64
}

// Session returns the session row, or ErrNotFound.
func (t *Tx) Session(entityID int64, sessionID string) (*Session, error) {
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	nv := h.prepNV(2)
	nv[0].Value = entityID
	nv[1].Value = sessionID
	found, err := h.queryOneRow(stmtSelectSession, 2, 4)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrNotFound
	}
	s := &Session{
		EntityID:    entityID,
		SessionID:   sessionID,
		State:       asBytes(h.scanVals[0]),
		LockToken:   asBytes(h.scanVals[1]),
		LockedUntil: asInt64(h.scanVals[2]),
		UpdatedAt:   asInt64(h.scanVals[3]),
	}
	h.clearScanVals(4)
	return s, nil
}

// PutSession inserts or replaces a session row.
func (t *Tx) PutSession(s *Session) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(6)
	nv[0].Value = s.EntityID
	nv[1].Value = s.SessionID
	nv[2].Value = nullBytes(s.State)
	nv[3].Value = nullBytes(s.LockToken)
	nv[4].Value = s.LockedUntil
	nv[5].Value = s.UpdatedAt
	if _, err := t.execPrepared(h, stmtPutSession, 6); err != nil {
		return fmt.Errorf("store: put session %s: %w", s.SessionID, err)
	}
	return nil
}

// NextAvailableSession returns the session of the oldest deliverable
// message whose session is not locked, if any.
//
// Fast path: checks in-memory active count first (O(1) empty skip), then checks
// the earliest unlocked message in messages_ready (O(1)). When that message's
// session is currently locked, falls back to a loose index scan over
// messages_session_ready (O(distinct sessions), skipping arbitrarily long
// backlogs of locked head sessions). Also checks lapsed message locks if any.
func (t *Tx) NextAvailableSession(entityID int64, subqueue int, now int64) (string, bool, error) {
	if st, ok := t.entityStatFor(entityID); ok && subqueue >= 0 && subqueue < 3 {
		if st.counts[subqueue][StateActive] <= 0 {
			return "", false, nil
		}
	}

	h, err := t.ensureConn()
	if err != nil {
		return "", false, err
	}

	var (
		readySID string
		readySeq int64
		hasReady bool
	)

	eidVal := driver.Value(entityID)
	sqVal := driver.Value(int64(subqueue))
	nowVal := driver.Value(now)

	nv := h.prepNV(4)
	nv[0].Value = eidVal
	nv[1].Value = sqVal
	nv[2].Value = nowVal
	nv[3].Value = nowVal
	found, err := h.queryOneRow(stmtNextSessionHead, 4, 3)
	if err != nil {
		return "", false, err
	}
	if found {
		headSID := asString(h.scanVals[0])
		headSeq := asInt64(h.scanVals[1])
		headSessLock := asInt64(h.scanVals[2])
		h.clearScanVals(3)
		if headSessLock <= now {
			readySID, readySeq, hasReady = headSID, headSeq, true
		} else {
			// Head session is locked: skip locked sessions via loose index scan.
			nv := h.prepNV(10)
			nv[0].Value = eidVal
			nv[1].Value = sqVal
			nv[2].Value = eidVal
			nv[3].Value = sqVal
			nv[4].Value = eidVal
			nv[5].Value = sqVal
			nv[6].Value = nowVal
			nv[7].Value = nowVal
			nv[8].Value = eidVal
			nv[9].Value = nowVal
			sfound, serr := h.queryOneRow(stmtNextSessionSkipLocked, 10, 2)
			if serr != nil {
				return "", false, serr
			}
			if sfound {
				readySID = asString(h.scanVals[0])
				readySeq = asInt64(h.scanVals[1])
				hasReady = true
				h.clearScanVals(2)
			}
		}
	}

	// Check lapsed message locks only when some message lock has actually lapsed.
	lapsed, err := t.HasLapsedLocks(now)
	if err != nil {
		return "", false, err
	}
	if lapsed {
		nv := h.prepNV(5)
		nv[0].Value = nowVal
		nv[1].Value = eidVal
		nv[2].Value = sqVal
		nv[3].Value = nowVal
		nv[4].Value = nowVal
		lfound, err := h.queryOneRow(stmtNextSessionLapsed, 5, 2)
		if err != nil {
			return "", false, err
		}
		if lfound {
			lsid := asString(h.scanVals[0])
			lseq := asInt64(h.scanVals[1])
			h.clearScanVals(2)
			if !hasReady || lseq < readySeq {
				return lsid, true, nil
			}
		}
	}
	return readySID, hasReady, nil
}

// SetSessionMessageLocks sets the lock expiry of every message of a session
// that is currently locked, so message locks follow the session lock.
func (t *Tx) SetSessionMessageLocks(entityID int64, sessionID string, lockedUntil, now int64) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(4)
	nv[0].Value = lockedUntil
	nv[1].Value = entityID
	nv[2].Value = sessionID
	nv[3].Value = now
	_, err = t.execPrepared(h, stmtSetSessionMsgLocks, 4)
	if err == nil && !t.readOnly {
		if lockedUntil > 0 {
			t.delta.minLock = minPos(t.delta.minLock, lockedUntil)
		}
		t.delta.lockOps = append(t.delta.lockOps, lockOp{
			kind:        lockOpSessionRenew,
			entityID:    entityID,
			sessionID:   sessionID,
			lockedUntil: lockedUntil,
			now:         now,
		})
	}
	return err
}

// UnlockSessionMessages releases the message locks held through a session.
func (t *Tx) UnlockSessionMessages(entityID int64, sessionID string) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(2)
	nv[0].Value = entityID
	nv[1].Value = sessionID
	_, err = t.execPrepared(h, stmtUnlockSessionMsgs, 2)
	if err == nil && !t.readOnly {
		t.delta.lockOps = append(t.delta.lockOps, lockOp{
			kind:      lockOpSessionUnlock,
			entityID:  entityID,
			sessionID: sessionID,
		})
	}
	return err
}

// ListSessions lists session ids of an entity, ordered by id. With
// updatedAfter 0 it lists sessions that have active messages or state;
// otherwise sessions whose state changed after updatedAfter.
func (t *Tx) ListSessions(entityID int64, updatedAfter int64, skip, top int) ([]string, error) {
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	var (
		sid stmtID
		nv  = h.prepNV(4)
	)
	if updatedAfter == 0 {
		sid = stmtListSessionsAll
		nv[0].Value = entityID
		nv[1].Value = entityID
		nv[2].Value = int64(top)
		nv[3].Value = int64(skip)
	} else {
		sid = stmtListSessionsAfter
		nv[0].Value = entityID
		nv[1].Value = updatedAfter
		nv[2].Value = int64(top)
		nv[3].Value = int64(skip)
	}
	var out []string
	err = h.queryRaw(sid, 4, func(rows driver.Rows) error {
		vals := h.prepScanVals(1)
		defer h.clearScanVals(1)
		for {
			if err := rows.Next(vals); err == io.EOF {
				return nil
			} else if err != nil {
				return err
			}
			out = append(out, asString(vals[0]))
		}
	})
	return out, err
}
