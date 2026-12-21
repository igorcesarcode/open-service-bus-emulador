package store

import (
	"database/sql"
	"errors"
	"fmt"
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
	row, err := t.queryRowID(stmtSelectSession, entityID, sessionID)
	if err != nil {
		return nil, err
	}
	s := &Session{EntityID: entityID, SessionID: sessionID}
	err = row.Scan(&s.State, &s.LockToken, &s.LockedUntil, &s.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return s, nil
}

// PutSession inserts or replaces a session row.
func (t *Tx) PutSession(s *Session) error {
	_, err := t.execID(stmtPutSession,
		s.EntityID, s.SessionID, nullBytes(s.State), nullBytes(s.LockToken), s.LockedUntil, s.UpdatedAt)
	if err != nil {
		return fmt.Errorf("store: put session %s: %w", s.SessionID, err)
	}
	return nil
}

// NextAvailableSession returns the session of the oldest deliverable
// message whose session is not locked, if any.
//
// Fast path: checks the earliest unlocked message in messages_ready (O(1)).
// When that message's session is currently locked, falls back to a loose index
// scan over messages_session_ready (O(distinct sessions), skipping arbitrarily
// long backlogs of locked head sessions). Also checks lapsed message locks if
// any exist.
func (t *Tx) NextAvailableSession(entityID int64, subqueue int, now int64) (string, bool, error) {
	var (
		readySID string
		readySeq int64
		hasReady bool
	)

	row, err := t.queryRowID(stmtNextSessionHead, entityID, subqueue, now, now)
	if err != nil {
		return "", false, err
	}
	var headSID string
	var headSeq, headSessLock int64
	err = row.Scan(&headSID, &headSeq, &headSessLock)
	switch {
	case err == nil:
		if headSessLock <= now {
			readySID, readySeq, hasReady = headSID, headSeq, true
		} else {
			// Head session is locked: skip locked sessions via loose index scan.
			srow, serr := t.queryRowID(stmtNextSessionSkipLocked,
				entityID, subqueue,
				entityID, subqueue,
				entityID, subqueue, now, now,
				entityID, now)
			if serr != nil {
				return "", false, serr
			}
			serr = srow.Scan(&readySID, &readySeq)
			if serr == nil {
				hasReady = true
			} else if !errors.Is(serr, sql.ErrNoRows) {
				return "", false, serr
			}
		}
	case errors.Is(err, sql.ErrNoRows):
	default:
		return "", false, err
	}

	// Check lapsed message locks only when some message lock has actually lapsed.
	lapsed, err := t.HasLapsedLocks(now)
	if err != nil {
		return "", false, err
	}
	if lapsed {
		lrow, err := t.queryRowID(stmtNextSessionLapsed, now, entityID, subqueue, now, now)
		if err != nil {
			return "", false, err
		}
		var lsid string
		var lseq int64
		if err := lrow.Scan(&lsid, &lseq); err == nil {
			if !hasReady || lseq < readySeq {
				return lsid, true, nil
			}
		} else if !errors.Is(err, sql.ErrNoRows) {
			return "", false, err
		}
	}
	return readySID, hasReady, nil
}

// SetSessionMessageLocks sets the lock expiry of every message of a session
// that is currently locked, so message locks follow the session lock.
func (t *Tx) SetSessionMessageLocks(entityID int64, sessionID string, lockedUntil, now int64) error {
	_, err := t.execID(stmtSetSessionMsgLocks, lockedUntil, entityID, sessionID, now)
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
	_, err := t.execID(stmtUnlockSessionMsgs, entityID, sessionID)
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
	var (
		rows *sql.Rows
		err  error
	)
	if updatedAfter == 0 {
		rows, err = t.queryID(stmtListSessionsAll, entityID, entityID, top, skip)
	} else {
		rows, err = t.queryID(stmtListSessionsAfter, entityID, updatedAfter, top, skip)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}
