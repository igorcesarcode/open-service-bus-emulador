package store

import (
	"database/sql"
	"errors"
	"fmt"
	"slices"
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

func scanEntity(row interface{ Scan(...any) error }) (*Entity, error) {
	e := &Entity{}
	err := row.Scan(&e.ID, &e.Kind, &e.Path, &e.Name, &e.ParentID, &e.Props, &e.NextSeq,
		&e.CreatedAt, &e.UpdatedAt, &e.AccessedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return e, err
}

func nullInt(v int64) any {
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
	res, err := t.execID(stmtInsertEntity,
		e.Kind, e.Path, e.Name, nullInt(e.ParentID), e.Props, e.NextSeq, e.CreatedAt, e.UpdatedAt, e.AccessedAt)
	if err != nil {
		return fmt.Errorf("store: insert entity %s: %w", e.Path, err)
	}
	e.ID, err = res.LastInsertId()
	if err != nil {
		return err
	}
	if !t.readOnly {
		// Clear any deletion marker if SQLite reused a deleted rowid in the same tx.
		if idx := slices.Index(t.delta.deleted, e.ID); idx >= 0 {
			t.delta.deleted = slices.Delete(t.delta.deleted, idx, idx+1)
		}
		t.delta.setSeq(e.ID, e.NextSeq, false)
		t.delta.addParent(e.ID, e.ParentID)
	}
	return nil
}

// UpdateEntity stores the properties and timestamps of e.
func (t *Tx) UpdateEntity(e *Entity) error {
	_, err := t.execID(stmtUpdateEntity, e.Props, e.UpdatedAt, e.AccessedAt, e.ID)
	if err != nil {
		return fmt.Errorf("store: update entity %s: %w", e.Path, err)
	}
	return nil
}

// TouchEntity records activity on an entity.
func (t *Tx) TouchEntity(id, at int64) error {
	_, err := t.execID(stmtTouchEntity, at, id)
	return err
}

// DeleteEntity deletes an entity with its children, rules and messages.
func (t *Tx) DeleteEntity(id int64) error {
	_, err := t.execID(stmtDeleteEntity, id)
	if err != nil {
		return err
	}
	if !t.readOnly {
		t.delta.markDeleted(id)
		// Also mark cascaded child entities (e.g. subscriptions of a topic)
		// so intra-tx/group reads see the cascade immediately.
		t.s.cache.mu.RLock()
		for child, parent := range t.s.cache.parents {
			if parent == id {
				t.delta.markDeleted(child)
			}
		}
		t.s.cache.mu.RUnlock()
		if t.group != nil {
			for child, parent := range t.group.parentAdd {
				if parent == id {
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
	rows, err := t.queryID(stmtSelectEntities)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Entity
	for rows.Next() {
		e, err := scanEntity(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// lookupSeq returns the current next_seq for entityID, consulting uncommitted
// tx/group deltas, then Store.cache, falling back to SQL if dirty or absent.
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
	if t.s.cache.seqsDirty.Load() {
		h, err := t.ensureConn()
		if err != nil {
			return 0, err
		}
		if err := t.s.cache.reloadSeqsFromConn(h); err != nil {
			return 0, err
		}
	}
	t.s.cache.mu.RLock()
	next, ok := t.s.cache.seqs[entityID]
	t.s.cache.mu.RUnlock()
	if ok {
		return next, nil
	}
	// Fallback to SQL in case entity was inserted outside normal flow.
	row, err := t.queryRowID(stmtSelectNextSeq, entityID)
	if err != nil {
		return 0, err
	}
	err = row.Scan(&next)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("%w: %d", ErrEntityGone, entityID)
	}
	if err != nil {
		return 0, fmt.Errorf("store: allocating sequence numbers: %w", err)
	}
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
	res, err := t.execID(stmtInsertRule, r.SubscriptionID, r.Name, r.Props, r.CreatedAt)
	if err != nil {
		return fmt.Errorf("store: insert rule %s: %w", r.Name, err)
	}
	r.ID, err = res.LastInsertId()
	return err
}

// UpdateRule stores the properties of r.
func (t *Tx) UpdateRule(r *Rule) error {
	_, err := t.execID(stmtUpdateRule, r.Props, r.ID)
	return err
}

// DeleteRule deletes a rule.
func (t *Tx) DeleteRule(id int64) error {
	_, err := t.execID(stmtDeleteRule, id)
	return err
}

// Rules returns every rule, ordered by subscription and creation.
func (t *Tx) Rules() ([]*Rule, error) {
	rows, err := t.queryID(stmtSelectRules)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Rule
	for rows.Next() {
		r := &Rule{}
		if err := rows.Scan(&r.ID, &r.SubscriptionID, &r.Name, &r.Props, &r.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
