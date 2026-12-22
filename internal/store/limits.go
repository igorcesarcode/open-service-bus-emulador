package store

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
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
	if err := s.ensureCacheClean(dirtyStats); err != nil {
		return 0, err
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
	h, err := t.ensureConn()
	if err != nil {
		return false, err
	}
	nv := h.prepNV(4)
	nv[0].Value = entityID
	nv[1].Value = messageID
	nv[2].Value = now
	nv[3].Value = since
	res, err := t.execPrepared(h, stmtRecordMessageID, 4)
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
	h, err := t.ensureConn()
	if err != nil {
		return 0, err
	}
	// Covering index duplicates_seen(entity_id, seen_at, message_id) yields
	// the oldest message_ids with zero table lookups and no temp B-tree.
	nv := h.prepNV(3)
	nv[0].Value = entityID
	nv[1].Value = until
	nv[2].Value = int64(limit)
	var ids []string
	err = h.queryRaw(stmtSelectPurgeDuplicates, 3, func(rows driver.Rows) error {
		vals := h.prepScanVals(1)
		defer h.clearScanVals(1)
		for {
			if err := rows.Next(vals); err == io.EOF {
				return nil
			} else if err != nil {
				return err
			}
			ids = append(ids, asString(vals[0]))
		}
	})
	if err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}
	eidVal := driver.Value(entityID)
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
			nv := h.prepNV(2)
			nv[0].Value = eidVal
			nv[1].Value = rem[0]
			if _, err := t.execPrepared(h, stmtDeleteDuplicate, 2); err != nil {
				return 0, err
			}
			rem = rem[1:]
			continue
		}
		nv := h.prepNV(1 + n)
		nv[0].Value = eidVal
		for i := range n {
			nv[1+i].Value = rem[i]
		}
		if _, err := t.execPrepared(h, sid, 1+n); err != nil {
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
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	var out []EntityActivity
	err = h.queryRaw(stmtSelectActivity, 0, func(rows driver.Rows) error {
		vals := h.prepScanVals(2)
		defer h.clearScanVals(2)
		for {
			if err := rows.Next(vals); err == io.EOF {
				return nil
			} else if err != nil {
				return err
			}
			out = append(out, EntityActivity{
				ID:         asInt64(vals[0]),
				AccessedAt: asInt64(vals[1]),
			})
		}
	})
	return out, err
}

// AccessedAt returns when an entity was last used.
func (t *Tx) AccessedAt(entityID int64) (int64, error) {
	h, err := t.ensureConn()
	if err != nil {
		return 0, err
	}
	nv := h.prepNV(1)
	nv[0].Value = entityID
	found, err := h.queryOneRow(stmtSelectAccessedAt, 1, 1)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, fmt.Errorf("%w: %d", ErrEntityGone, entityID)
	}
	at := asInt64(h.scanVals[0])
	h.clearScanVals(1)
	return at, nil
}

// TouchAll records activity on every entity.
func (t *Tx) TouchAll(at int64) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(1)
	nv[0].Value = at
	_, err = t.execPrepared(h, stmtTouchAll, 1)
	return err
}
