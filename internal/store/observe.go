package store

import (
	"database/sql/driver"
	"io"
	"strings"
)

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
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(4)
	nv[0].Value = m.Entity
	nv[1].Value = m.Minute
	nv[2].Value = m.Name
	nv[3].Value = m.Value
	_, err = t.execPrepared(h, stmtAddMetric, 4)
	return err
}

// AddMetrics adds a batch of counter metric buckets using chunked multi-row
// UPSERT statements (64 / 16 / 4 / 1).
func (t *Tx) AddMetrics(ms []Metric) error {
	return t.batchMetrics(ms, stmtAddMetric, stmtAddMetrics4, stmtAddMetrics16, stmtAddMetrics64)
}

// SetMetric stores m, replacing the bucket.
func (t *Tx) SetMetric(m Metric) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(4)
	nv[0].Value = m.Entity
	nv[1].Value = m.Minute
	nv[2].Value = m.Name
	nv[3].Value = m.Value
	_, err = t.execPrepared(h, stmtSetMetric, 4)
	return err
}

// SetMetrics stores a batch of gauge metric buckets using chunked multi-row
// INSERT OR REPLACE statements (64 / 16 / 4 / 1).
func (t *Tx) SetMetrics(ms []Metric) error {
	return t.batchMetrics(ms, stmtSetMetric, stmtSetMetrics4, stmtSetMetrics16, stmtSetMetrics64)
}

func (t *Tx) batchMetrics(ms []Metric, s1, s4, s16, s64 stmtID) error {
	if len(ms) == 0 {
		return nil
	}
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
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
			nv := h.prepNV(4)
			nv[0].Value = m.Entity
			nv[1].Value = m.Minute
			nv[2].Value = m.Name
			nv[3].Value = m.Value
			if _, err := t.execPrepared(h, s1, 4); err != nil {
				return err
			}
			rem = rem[1:]
			continue
		}
		need := n * 4
		nv := h.prepNV(need)
		off := 0
		for _, m := range rem[:n] {
			nv[off].Value = m.Entity
			nv[off+1].Value = m.Minute
			nv[off+2].Value = m.Name
			nv[off+3].Value = m.Value
			off += 4
		}
		if _, err := t.execPrepared(h, sid, need); err != nil {
			return err
		}
		rem = rem[n:]
	}
	return nil
}

// Metrics returns the buckets of entity in the minutes from..to, inclusive,
// ordered by minute.
func (t *Tx) Metrics(entity string, from, to int64) ([]Metric, error) {
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	nv := h.prepNV(3)
	nv[0].Value = entity
	nv[1].Value = from
	nv[2].Value = to
	var out []Metric
	err = h.queryRaw(stmtSelectMetrics, 3, func(rows driver.Rows) error {
		vals := h.prepScanVals(4)
		defer h.clearScanVals(4)
		for {
			if err := rows.Next(vals); err == io.EOF {
				return nil
			} else if err != nil {
				return err
			}
			out = append(out, Metric{
				Entity: asString(vals[0]),
				Minute: asInt64(vals[1]),
				Name:   asString(vals[2]),
				Value:  asInt64(vals[3]),
			})
		}
	})
	return out, err
}

// PruneMetrics deletes the buckets of minutes before minute.
func (t *Tx) PruneMetrics(minute int64) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(1)
	nv[0].Value = minute
	_, err = t.execPrepared(h, stmtPruneMetrics, 1)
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
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(6)
	nv[0].Value = a.Time
	nv[1].Value = a.Actor
	nv[2].Value = a.Operation
	nv[3].Value = a.Entity
	nv[4].Value = a.Status
	nv[5].Value = a.Detail
	res, err := t.execPrepared(h, stmtInsertActivity, 6)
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
	h, err := t.ensureConn()
	if err != nil {
		return nil, err
	}
	var (
		where []string
		args  []driver.Value
	)
	add := func(cond string, arg driver.Value) {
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
	args = append(args, int64(limit))
	nv := h.prepNV(len(args))
	for i, v := range args {
		nv[i].Value = v
	}
	// ORDER BY time DESC, id DESC uses activity_log_time_id instead of a full
	// table scan; dynamic filter combinations are not cached in h.dyn.
	query := `SELECT id, time, actor, operation, entity, status, detail FROM activity_log
		WHERE ` + strings.Join(where, " AND ") + ` ORDER BY time DESC, id DESC LIMIT +?`
	var out []ActivityEntry
	err = h.queryDynRaw(false, query, len(args), func(rows driver.Rows) error {
		vals := h.prepScanVals(7)
		defer h.clearScanVals(7)
		for {
			if err := rows.Next(vals); err == io.EOF {
				return nil
			} else if err != nil {
				return err
			}
			out = append(out, ActivityEntry{
				ID:        asInt64(vals[0]),
				Time:      asInt64(vals[1]),
				Actor:     asString(vals[2]),
				Operation: asString(vals[3]),
				Entity:    asString(vals[4]),
				Status:    asString(vals[5]),
				Detail:    asString(vals[6]),
			})
		}
	})
	return out, err
}

// PruneActivity deletes the rows older than before, in Unix milliseconds.
func (t *Tx) PruneActivity(before int64) error {
	h, err := t.ensureConn()
	if err != nil {
		return err
	}
	nv := h.prepNV(1)
	nv[0].Value = before
	_, err = t.execPrepared(h, stmtPruneActivity, 1)
	return err
}
