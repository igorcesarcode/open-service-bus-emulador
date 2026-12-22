package store

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
)

// Entity is a stored queue, topic or subscription.
type Entity struct {
	ID         int64
	Kind       string
	Path       string
	Name       string
	ParentID   int64 // 0 for top-level entities
	Props      []byte
	NextSeq    int64
	CreatedAt  int64
	UpdatedAt  int64
	AccessedAt int64
}

const entityColumns = `id, kind, path, name, COALESCE(parent_id, 0), props, next_seq, created_at, updated_at, accessed_at`

func nullInt(v int64) driver.Value {
	if v == 0 {
		return nil
	}
	return v
}

// InsertEntity stores e and sets its ID.
func (t *Tx) InsertEntity(e *Entity) error {
	if e.NextSeq == 0 {
		e.NextSeq = 1
	}
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(9)
	nv[0].Value = e.Kind
	nv[1].Value = e.Path
	nv[2].Value = e.Name
	nv[3].Value = nullInt(e.ParentID)
	nv[4].Value = e.Props
	nv[5].Value = e.NextSeq
	nv[6].Value = e.CreatedAt
	nv[7].Value = e.UpdatedAt
	nv[8].Value = e.AccessedAt
	res, err := t.execPrepared(h, stmtInsertEntity, 9)
	if err != nil {
		return fmt.Errorf("store: insert entity %s: %w", e.Path, err)
	}
	e.ID, err = res.LastInsertId()
	if err != nil {
		return err
	}
	if !t.readOnly {
		// Clear liveDeleted (NOT cleared!) if SQLite reused a deleted rowid in the same tx.
		t.delta.markCreated(e.ID)
		t.delta.setSeq(e.ID, e.NextSeq, false)
		t.delta.addParent(e.ID, e.ParentID)
	}
	return nil
}

// UpdateEntity stores the properties and timestamps of e.
func (t *Tx) UpdateEntity(e *Entity) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(4)
	nv[0].Value = e.Props
	nv[1].Value = e.UpdatedAt
	nv[2].Value = e.AccessedAt
	nv[3].Value = e.ID
	if _, err := t.execPrepared(h, stmtUpdateEntity, 4); err != nil {
		return fmt.Errorf("store: update entity %s: %w", e.Path, err)
	}
	return nil
}

// TouchEntity records activity on an entity.
func (t *Tx) TouchEntity(id, at int64) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(2)
	nv[0].Value = at
	nv[1].Value = id
	_, err = t.execPrepared(h, stmtTouchEntity, 2)
	return err
}

// DeleteEntity deletes an entity with its children, rules and messages.
func (t *Tx) DeleteEntity(id int64) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(1)
	nv[0].Value = id
	if _, err := t.execPrepared(h, stmtDeleteEntity, 1); err != nil {
		return err
	}
	if !t.readOnly {
		t.delta.markDeleted(id)
		// Also mark cascaded child entities (e.g. subscriptions of a topic)
		// so intra-tx/group reads see the cascade immediately, skipping any
		// child whose rowid was already deleted and recreated under another parent.
		t.s.cache.mu.RLock()
		for child, parent := range t.s.cache.parents {
			if parent == id && !t.delta.isCleared(child) && (t.group == nil || !t.group.isCleared(child)) {
				t.delta.markDeleted(child)
			}
		}
		t.s.cache.mu.RUnlock()
		if t.group != nil {
			for child, parent := range t.group.parentAdd {
				if parent == id && !t.delta.isCleared(child) {
					t.delta.markDeleted(child)
				}
			}
		}
		for child, parent := range t.delta.parentAdd {
			if parent == id {
				t.delta.markDeleted(child)
			}
		}
	}
	return nil
}

// Entities returns every entity, parents before children.
func (t *Tx) Entities() ([]*Entity, error) {
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	var out []*Entity
	err = h.queryRaw(stmtSelectEntities, 0, func(rows driver.Rows) error {
		vals := h.prepScanVals(10)
		defer h.clearScanVals(10)
		for {
			if err := rows.Next(vals); err == io.EOF {
				return nil
			} else if err != nil {
				return err
			}
			out = append(out, &Entity{
				ID:         asInt64(vals[0]),
				Kind:       asString(vals[1]),
				Path:       asString(vals[2]),
				Name:       asString(vals[3]),
				ParentID:   asInt64(vals[4]),
				Props:      asBytes(vals[5]),
				NextSeq:    asInt64(vals[6]),
				CreatedAt:  asInt64(vals[7]),
				UpdatedAt:  asInt64(vals[8]),
				AccessedAt: asInt64(vals[9]),
			})
		}
	})
	return out, err
}

// lookupSeq returns the current next_seq for entityID, consulting uncommitted
// tx/group deltas, then Store.cache, falling back to SQL if absent.
func (t *Tx) lookupSeq(entityID int64) (int64, error) {
	if !t.readOnly {
		if t.delta.isDeleted(entityID) {
			return 0, fmt.Errorf("%w: %d", ErrEntityGone, entityID)
		}
		if next, ok := t.delta.getSeq(entityID); ok {
			return next, nil
		}
		if t.group != nil {
			if t.group.isDeleted(entityID) {
				return 0, fmt.Errorf("%w: %d", ErrEntityGone, entityID)
			}
			if next, ok := t.group.getSeq(entityID); ok {
				return next, nil
			}
		}
	}
	if err := t.ensureCacheClean(dirtySeqs); err != nil {
		return 0, err
	}
	t.s.cache.mu.RLock()
	next, ok := t.s.cache.seqs[entityID]
	t.s.cache.mu.RUnlock()
	if ok {
		return next, nil
	}
	// Fallback to SQL in case entity was inserted outside normal flow.
	h, err := t.ensureConn()
	if err != nil {
		return 0, err
	}
	nv := h.prepNV(1)
	nv[0].Value = entityID
	found, err := h.queryOneRow(stmtSelectNextSeq, 1, 1)
	if err != nil {
		return 0, fmt.Errorf("store: allocating sequence numbers: %w", err)
	}
	if !found {
		return 0, fmt.Errorf("%w: %d", ErrEntityGone, entityID)
	}
	next = asInt64(h.scanVals[0])
	h.clearScanVals(1)
	return next, nil
}

// AllocSequence reserves n consecutive sequence numbers on an entity and
// returns the first. Sequence updates are coalesced in memory and flushed as a
// single UPDATE per entity when the commit group commits.
func (t *Tx) AllocSequence(entityID int64, n int) (int64, error) {
	cur, err := t.lookupSeq(entityID)
	if err != nil {
		return 0, err
	}
	t.delta.setSeq(entityID, cur+int64(n), true)
	return cur, nil
}

// AllocSequenceNext returns the next sequence number an entity would hand
// out, without reserving it.
func (t *Tx) AllocSequenceNext(entityID int64) (int64, error) {
	next, err := t.lookupSeq(entityID)
	if errors.Is(err, ErrEntityGone) {
		return 0, sql.ErrNoRows
	}
	return next, err
}

// Rule is a stored subscription rule.
type Rule struct {
	ID             int64
	SubscriptionID int64
	Name           string
	Props          []byte
	CreatedAt      int64
}

// InsertRule stores r and sets its ID.
func (t *Tx) InsertRule(r *Rule) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(4)
	nv[0].Value = r.SubscriptionID
	nv[1].Value = r.Name
	nv[2].Value = r.Props
	nv[3].Value = r.CreatedAt
	res, err := t.execPrepared(h, stmtInsertRule, 4)
	if err != nil {
		return fmt.Errorf("store: insert rule %s: %w", r.Name, err)
	}
	r.ID, err = res.LastInsertId()
	return err
}

// UpdateRule stores the properties of r.
func (t *Tx) UpdateRule(r *Rule) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(2)
	nv[0].Value = r.Props
	nv[1].Value = r.ID
	_, err = t.execPrepared(h, stmtUpdateRule, 2)
	return err
}

// DeleteRule deletes a rule.
func (t *Tx) DeleteRule(id int64) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(1)
	nv[0].Value = id
	_, err = t.execPrepared(h, stmtDeleteRule, 1)
	return err
}

// Rules returns every rule, ordered by subscription and creation.
func (t *Tx) Rules() ([]*Rule, error) {
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	var out []*Rule
	err = h.queryRaw(stmtSelectRules, 0, func(rows driver.Rows) error {
		vals := h.prepScanVals(5)
		defer h.clearScanVals(5)
		for {
			if err := rows.Next(vals); err == io.EOF {
				return nil
			} else if err != nil {
				return err
			}
			out = append(out, &Rule{
				ID:             asInt64(vals[0]),
				SubscriptionID: asInt64(vals[1]),
				Name:           asString(vals[2]),
				Props:          asBytes(vals[3]),
				CreatedAt:      asInt64(vals[4]),
			})
		}
	})
	return out, err
}
