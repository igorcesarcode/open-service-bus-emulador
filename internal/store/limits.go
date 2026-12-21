package store

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// ErrEntityGone reports a write to an entity deleted concurrently.
var ErrEntityGone = errors.New("store: entity no longer exists")

// isForeignKeyError reports a write that referenced a deleted entity.
func isForeignKeyError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "FOREIGN KEY constraint failed")
}

// EntitySize returns the bytes stored for an entity, in every sub-queue,
// served in O(1) from the transactional in-memory stats cache.
func (t *Tx) EntitySize(entityID int64) (int64, error) {
	if err := t.ensureStatsLoaded(); err != nil {
		return 0, err
	}
	st, _ := t.entityStatFor(entityID)
	return st.totalSize(), nil
}

// FastEntitySize returns the committed payload bytes stored for entityID
// directly from the in-memory stats cache without opening a database tx.
func (s *Store) FastEntitySize(entityID int64) (int64, error) {
	if s.cache.statsDirty.Load() {
		if err := s.readOne(bgCtx, func(h *connHandle) error {
			return s.cache.reloadStatsFromConn(h)
		}); err != nil {
			return 0, err
		}
	}
	s.cache.mu.RLock()
	es := s.cache.stats[entityID]
	var n int64
	if es != nil {
		n = es.totalSize()
	}
	s.cache.mu.RUnlock()
	return n, nil
}

// RecordMessageID records a message id for duplicate detection. It
// reports whether the id was recorded after since, making the message a
// duplicate; duplicates leave the original record unchanged.
func (t *Tx) RecordMessageID(entityID int64, messageID string, now, since int64) (bool, error) {
	res, err := t.execID(stmtRecordMessageID, entityID, messageID, now, since)
	if isForeignKeyError(err) {
		return false, fmt.Errorf("%w: %d", ErrEntityGone, entityID)
	}
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 0, err
}

// PurgeMessageIDs forgets up to limit message ids of an entity recorded at
// or before until, oldest first, and returns how many it forgot. Callers
// repeat it until it returns less than limit, a batch per transaction, so
// that the writer is not held for long.
func (t *Tx) PurgeMessageIDs(entityID, until int64, limit int) (int, error) {
	// Covering index duplicates_seen(entity_id, seen_at, message_id) yields
	// the oldest message_ids with zero table lookups and no temp B-tree.
	rows, err := t.queryID(stmtSelectPurgeDuplicates, entityID, until, limit)
	if err != nil {
		return 0, err
	}
	var ids []string
	for rows.Next() {
		var mid string
		if err := rows.Scan(&mid); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, mid)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}
	var args []any
	rem := ids
	for len(rem) > 0 {
		var (
			n   int
			sid stmtID
		)
		switch {
		case len(rem) >= 64:
			n, sid = 64, stmtDeleteDuplicates64
		case len(rem) >= 16:
			n, sid = 16, stmtDeleteDuplicates16
		case len(rem) >= 4:
			n, sid = 4, stmtDeleteDuplicates4
		default:
			if _, err := t.execID(stmtDeleteDuplicate, entityID, rem[0]); err != nil {
				return 0, err
			}
			rem = rem[1:]
			continue
		}
		if cap(args) < 1+n {
			args = make([]any, 1+n)
		} else {
			args = args[:1+n]
		}
		args[0] = entityID
		for i := range n {
			args[1+i] = rem[i]
		}
		execArgs := args
		if t.rec != nil {
			execArgs = append([]any(nil), args...)
		}
		if _, err := t.execID(sid, execArgs...); err != nil {
			return 0, err
		}
		rem = rem[n:]
	}
	return len(ids), nil
}

// EntityActivity holds when an entity was last used.
type EntityActivity struct {
	ID         int64
	AccessedAt int64
}

// Activity returns when each entity was last used.
func (t *Tx) Activity() ([]EntityActivity, error) {
	rows, err := t.queryID(stmtSelectActivity)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []EntityActivity
	for rows.Next() {
		var a EntityActivity
		if err := rows.Scan(&a.ID, &a.AccessedAt); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// AccessedAt returns when an entity was last used.
func (t *Tx) AccessedAt(entityID int64) (int64, error) {
	row, err := t.queryRowID(stmtSelectAccessedAt, entityID)
	if err != nil {
		return 0, err
	}
	var at int64
	err = row.Scan(&at)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("%w: %d", ErrEntityGone, entityID)
	}
	return at, err
}

// TouchAll records activity on every entity.
func (t *Tx) TouchAll(at int64) error {
	_, err := t.execID(stmtTouchAll, at)
	return err
}
