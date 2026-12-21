package store

import "strings"

// Metric is one value of a one-minute metrics bucket.
type Metric struct {
	Entity string
	Minute int64
	Name   string
	Value  int64
}

// AddMetric adds m.Value to the stored value of the bucket, so that two
// flushes within the same minute, such as around a restart, add up.
func (t *Tx) AddMetric(m Metric) error {
	_, err := t.execID(stmtAddMetric, m.Entity, m.Minute, m.Name, m.Value)
	return err
}

// AddMetrics adds a batch of counter metric buckets using chunked multi-row
// UPSERT statements (64 / 16 / 4 / 1).
func (t *Tx) AddMetrics(ms []Metric) error {
	return t.batchMetrics(ms, stmtAddMetric, stmtAddMetrics4, stmtAddMetrics16, stmtAddMetrics64)
}

// SetMetric stores m, replacing the bucket.
func (t *Tx) SetMetric(m Metric) error {
	_, err := t.execID(stmtSetMetric, m.Entity, m.Minute, m.Name, m.Value)
	return err
}

// SetMetrics stores a batch of gauge metric buckets using chunked multi-row
// INSERT OR REPLACE statements (64 / 16 / 4 / 1).
func (t *Tx) SetMetrics(ms []Metric) error {
	return t.batchMetrics(ms, stmtSetMetric, stmtSetMetrics4, stmtSetMetrics16, stmtSetMetrics64)
}

func (t *Tx) batchMetrics(ms []Metric, s1, s4, s16, s64 stmtID) error {
	var args []any
	rem := ms
	for len(rem) > 0 {
		var (
			n   int
			sid stmtID
		)
		switch {
		case len(rem) >= 64:
			n, sid = 64, s64
		case len(rem) >= 16:
			n, sid = 16, s16
		case len(rem) >= 4:
			n, sid = 4, s4
		default:
			m := rem[0]
			if _, err := t.execID(s1, m.Entity, m.Minute, m.Name, m.Value); err != nil {
				return err
			}
			rem = rem[1:]
			continue
		}
		need := n * 4
		if cap(args) < need {
			args = make([]any, 0, need)
		} else {
			args = args[:0]
		}
		for _, m := range rem[:n] {
			args = append(args, m.Entity, m.Minute, m.Name, m.Value)
		}
		execArgs := args
		if t.rec != nil {
			execArgs = append([]any(nil), args...)
		}
		if _, err := t.execID(sid, execArgs...); err != nil {
			return err
		}
		rem = rem[n:]
	}
	return nil
}

// Metrics returns the buckets of entity in the minutes from..to, inclusive,
// ordered by minute.
func (t *Tx) Metrics(entity string, from, to int64) ([]Metric, error) {
	rows, err := t.queryID(stmtSelectMetrics, entity, from, to)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Metric
	for rows.Next() {
		var m Metric
		if err := rows.Scan(&m.Entity, &m.Minute, &m.Name, &m.Value); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// PruneMetrics deletes the buckets of minutes before minute.
func (t *Tx) PruneMetrics(minute int64) error {
	_, err := t.execID(stmtPruneMetrics, minute)
	return err
}

// ActivityEntry is a row of the activity log.
type ActivityEntry struct {
	ID        int64
	Time      int64 // Unix milliseconds
	Actor     string
	Operation string
	Entity    string
	Status    string
	Detail    string
}

// InsertActivityEntry appends a row to the activity log.
func (t *Tx) InsertActivityEntry(a *ActivityEntry) error {
	res, err := t.execID(stmtInsertActivity, a.Time, a.Actor, a.Operation, a.Entity, a.Status, a.Detail)
	if err != nil {
		return err
	}
	a.ID, err = res.LastInsertId()
	return err
}

// ActivityQuery selects rows of the activity log. Zero fields match all.
type ActivityQuery struct {
	From, To  int64 // Unix milliseconds; To 0 means no upper bound
	Actor     string
	Operation string
	Entity    string // matches the entity and the paths below it
	Status    string
	Limit     int
}

// ActivityEntries returns the rows matching q, newest first.
func (t *Tx) ActivityEntries(q ActivityQuery) ([]ActivityEntry, error) {
	var (
		where []string
		args  []any
	)
	add := func(cond string, arg any) {
		where = append(where, cond)
		args = append(args, arg)
	}
	add("time >= ?", q.From)
	if q.To > 0 {
		add("time <= ?", q.To)
	}
	if q.Actor != "" {
		add("actor = ?", q.Actor)
	}
	if q.Operation != "" {
		add("operation = ?", q.Operation)
	}
	if q.Entity != "" {
		where = append(where, "(entity = ? OR entity LIKE ? ESCAPE '\\')")
		esc := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(q.Entity)
		args = append(args, q.Entity, esc+"/%")
	}
	if q.Status != "" {
		add("status = ?", q.Status)
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 100
	}
	args = append(args, limit)
	// ORDER BY time DESC, id DESC uses activity_log_time_id instead of a full
	// table scan; dynamic filter combinations are not cached in h.dyn.
	rows, err := t.queryDyn(false, `SELECT id, time, actor, operation, entity, status, detail FROM activity_log
		WHERE `+strings.Join(where, " AND ")+` ORDER BY time DESC, id DESC LIMIT +?`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ActivityEntry
	for rows.Next() {
		var a ActivityEntry
		if err := rows.Scan(&a.ID, &a.Time, &a.Actor, &a.Operation, &a.Entity, &a.Status, &a.Detail); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// PruneActivity deletes the rows older than before, in Unix milliseconds.
func (t *Tx) PruneActivity(before int64) error {
	_, err := t.execID(stmtPruneActivity, before)
	return err
}
