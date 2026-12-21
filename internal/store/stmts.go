package store

import (
	"context"
	"database/sql"
	"strings"
)

// stmtID identifies a fixed SQL statement cached directly on a connHandle.
type stmtID int

const (
	// Transaction control.
	stmtBeginImmediate stmtID = iota
	stmtBeginDeferred
	stmtCommit
	stmtRollback
	stmtSavepoint
	stmtRollbackTo
	stmtRelease

	// Entities & rules.
	stmtInsertEntity
	stmtUpdateEntity
	stmtTouchEntity
	stmtDeleteEntity
	stmtSelectEntities
	stmtUpdateNextSeq
	stmtSelectNextSeq
	stmtInsertRule
	stmtUpdateRule
	stmtDeleteRule
	stmtSelectRules

	// Messages CRUD & blobs.
	stmtInsertMessage
	stmtInsertMessages4
	stmtInsertMessages16
	stmtInsertMessages64
	stmtInsertBlob
	stmtDeleteBlob
	stmtSelectBlob
	stmtUpdateMessage
	stmtLockMessage
	stmtRenewMessageLock
	stmtUnlockMessage
	stmtActivateMessage
	stmtActivateMessages4
	stmtActivateMessages16
	stmtActivateMessages64
	stmtDeferMessage
	stmtDeleteMessage
	stmtDeleteMessages4
	stmtDeleteMessages16
	stmtDeleteMessages64
	stmtReleaseLocks4
	stmtReleaseLocks16
	stmtReleaseLocks64
	stmtSelectMessageMetaByID
	stmtSelectMessagePayloadByID

	// Message queries.
	stmtMessageByLock
	stmtMessageHeaderByLock
	stmtAvailableReady
	stmtAvailableReadySession
	stmtAvailableLapsed
	stmtAvailableLapsedSession
	stmtHasAvailable
	stmtHasAvailableSession
	stmtHasAvailableLapsed
	stmtHasAvailableLapsedSession
	stmtMinLockedUntil
	stmtSelectLapsedLocks
	stmtPeek
	stmtPeekSession
	stmtSelectOldest
	stmtSelectOldestSession
	stmtDueScheduled
	stmtDueScheduledHeaders
	stmtExpired
	stmtExpiredHeaders
	stmtHasExpiredUnlocked
	stmtNextExpiredAfter
	stmtNextTimer
	stmtTimerProbe
	stmtLockLapsedEntities

	// Sessions.
	stmtSelectSession
	stmtPutSession
	stmtNextSessionHead
	stmtNextSessionSkipLocked
	stmtNextSessionLapsed
	stmtSetSessionMsgLocks
	stmtUnlockSessionMsgs
	stmtListSessionsAll
	stmtListSessionsAfter

	// Limits & duplicates.
	stmtRecordMessageID
	stmtSelectPurgeDuplicates
	stmtDeleteDuplicate
	stmtDeleteDuplicates4
	stmtDeleteDuplicates16
	stmtDeleteDuplicates64
	stmtSelectActivity
	stmtSelectAccessedAt
	stmtTouchAll

	// Observe (metrics & activity log).
	stmtAddMetric
	stmtAddMetrics4
	stmtAddMetrics16
	stmtAddMetrics64
	stmtSetMetric
	stmtSetMetrics4
	stmtSetMetrics16
	stmtSetMetrics64
	stmtSelectMetrics
	stmtPruneMetrics
	stmtInsertActivity
	stmtPruneActivity

	// Auth, geo, settings.
	stmtSelectPolicies
	stmtSavePolicy
	stmtDeletePolicy
	stmtSelectAssignments
	stmtAddAssignment
	stmtDeleteAssignment
	stmtSelectGeoAliases
	stmtSaveGeoAlias
	stmtDeleteGeoAlias
	stmtSelectSetting
	stmtDeleteSetting
	stmtSetSetting

	stmtCount
)

// maxDynStmts bounds the dynamic prepared-statement fallback cache per connHandle.
const maxDynStmts = 64

var stmtSQL [stmtCount]string

func init() {
	const msgCols = `id, entity_id, subqueue, seq, state, session_id, message_id,
		enqueued_at, visible_at, expires_at, delivery_count, lock_token, locked_until,
		dead_letter_source, payload, partition, blob_size`
	const msgHeadCols = `id, entity_id, subqueue, seq, state, session_id, message_id,
		enqueued_at, visible_at, expires_at, delivery_count, lock_token, locked_until,
		dead_letter_source, NULL, partition, blob_size`

	multiInsertMsg := func(n int) string {
		const tuple = `(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
		var b strings.Builder
		b.WriteString(`INSERT INTO messages (entity_id, subqueue, seq, state, session_id, message_id,
			enqueued_at, visible_at, expires_at, delivery_count, lock_token, locked_until, dead_letter_source, payload, origin_seq, partition, blob_size) VALUES `)
		for i := range n {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(tuple)
		}
		return b.String()
	}

	multiMetric := func(prefix, suffix string, n int) string {
		var b strings.Builder
		b.WriteString(prefix)
		for i := range n {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(`(?, ?, ?, ?)`)
		}
		b.WriteString(suffix)
		return b.String()
	}

	stmtSQL = [stmtCount]string{
		stmtBeginImmediate: `BEGIN IMMEDIATE`,
		stmtBeginDeferred:  `BEGIN DEFERRED`,
		stmtCommit:         `COMMIT`,
		stmtRollback:       `ROLLBACK`,
		stmtSavepoint:      `SAVEPOINT w`,
		stmtRollbackTo:     `ROLLBACK TO w`,
		stmtRelease:        `RELEASE w`,

		stmtInsertEntity: `INSERT INTO entities (kind, path, name, parent_id, props, next_seq, created_at, updated_at, accessed_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		stmtUpdateEntity:   `UPDATE entities SET props = ?, updated_at = ?, accessed_at = ? WHERE id = ?`,
		stmtTouchEntity:    `UPDATE entities SET accessed_at = ? WHERE id = ?`,
		stmtDeleteEntity:   `DELETE FROM entities WHERE id = ?`,
		stmtSelectEntities: `SELECT ` + entityColumns + ` FROM entities ORDER BY COALESCE(parent_id, 0), id`,
		stmtUpdateNextSeq:  `UPDATE entities SET next_seq = ? WHERE id = ?`,
		stmtSelectNextSeq:  `SELECT next_seq FROM entities WHERE id = ?`,
		stmtInsertRule:     `INSERT INTO rules (subscription_id, name, props, created_at) VALUES (?, ?, ?, ?)`,
		stmtUpdateRule:     `UPDATE rules SET props = ? WHERE id = ?`,
		stmtDeleteRule:     `DELETE FROM rules WHERE id = ?`,
		stmtSelectRules:    `SELECT id, subscription_id, name, props, created_at FROM rules ORDER BY subscription_id, id`,

		stmtInsertMessage:    multiInsertMsg(1),
		stmtInsertMessages4:  multiInsertMsg(4),
		stmtInsertMessages16: multiInsertMsg(16),
		stmtInsertMessages64: multiInsertMsg(64),
		stmtInsertBlob:       `INSERT OR REPLACE INTO message_blobs (message_id, payload) VALUES (?, ?)`,
		stmtDeleteBlob:       `DELETE FROM message_blobs WHERE message_id = ?`,
		stmtSelectBlob:       `SELECT payload FROM message_blobs WHERE message_id = ?`,
		stmtUpdateMessage: `UPDATE messages SET entity_id = ?, subqueue = ?, state = ?, visible_at = ?, expires_at = ?,
			delivery_count = ?, lock_token = ?, locked_until = ?, dead_letter_source = ?, payload = ?, blob_size = ? WHERE id = ?`,
		stmtLockMessage:        `UPDATE messages SET delivery_count = ?, lock_token = ?, locked_until = ? WHERE id = ?`,
		stmtRenewMessageLock:   `UPDATE messages SET locked_until = ? WHERE id = ?`,
		stmtUnlockMessage:      `UPDATE messages SET delivery_count = ?, lock_token = NULL, locked_until = 0 WHERE id = ?`,
		stmtActivateMessage:    `UPDATE messages SET state = ? WHERE id = ?`,
		stmtActivateMessages4:  `UPDATE messages SET state = 0 WHERE id IN (` + placeholders(4) + `)`,
		stmtActivateMessages16: `UPDATE messages SET state = 0 WHERE id IN (` + placeholders(16) + `)`,
		stmtActivateMessages64: `UPDATE messages SET state = 0 WHERE id IN (` + placeholders(64) + `)`,
		stmtDeferMessage:       `UPDATE messages SET state = 1, lock_token = NULL, locked_until = 0 WHERE id = ?`,
		stmtDeleteMessage:      `DELETE FROM messages WHERE id = ?`,
		stmtDeleteMessages4:    `DELETE FROM messages WHERE id IN (` + placeholders(4) + `)`,
		stmtDeleteMessages16:   `DELETE FROM messages WHERE id IN (` + placeholders(16) + `)`,
		stmtDeleteMessages64:   `DELETE FROM messages WHERE id IN (` + placeholders(64) + `)`,
		stmtReleaseLocks4:      `UPDATE messages SET lock_token = NULL, locked_until = 0 WHERE id IN (` + placeholders(4) + `)`,
		stmtReleaseLocks16:     `UPDATE messages SET lock_token = NULL, locked_until = 0 WHERE id IN (` + placeholders(16) + `)`,
		stmtReleaseLocks64:     `UPDATE messages SET lock_token = NULL, locked_until = 0 WHERE id IN (` + placeholders(64) + `)`,
		stmtSelectMessageMetaByID: `SELECT entity_id, subqueue, state, CASE WHEN blob_size > 0 THEN blob_size ELSE LENGTH(payload) END, blob_size
			FROM messages WHERE id = ?`,
		stmtSelectMessagePayloadByID: `SELECT payload, blob_size FROM messages WHERE id = ?`,

		stmtMessageByLock:       `SELECT ` + msgCols + ` FROM messages WHERE lock_token IS NOT NULL AND lock_token = +?`,
		stmtMessageHeaderByLock: `SELECT ` + msgHeadCols + ` FROM messages WHERE lock_token IS NOT NULL AND lock_token = +?`,
		stmtAvailableReady: `SELECT ` + msgCols + ` FROM messages
			WHERE entity_id = +? AND subqueue = +? AND state = 0 AND lock_token IS NULL AND visible_at <= ? AND locked_until <= ?
			ORDER BY seq LIMIT +?`,
		stmtAvailableReadySession: `SELECT ` + msgCols + ` FROM messages
			WHERE entity_id = +? AND subqueue = +? AND state = 0 AND session_id IS NOT NULL AND session_id = +? AND lock_token IS NULL
			AND visible_at <= ? AND locked_until <= ?
			ORDER BY seq LIMIT +?`,
		stmtAvailableLapsed: `SELECT ` + msgCols + ` FROM messages INDEXED BY messages_locked
			WHERE entity_id = +? AND subqueue = +? AND state = 0 AND locked_until > 0 AND locked_until <= ? AND visible_at <= ?
			ORDER BY seq LIMIT +?`,
		stmtAvailableLapsedSession: `SELECT ` + msgCols + ` FROM messages INDEXED BY messages_locked
			WHERE entity_id = +? AND subqueue = +? AND state = 0 AND locked_until > 0 AND locked_until <= ? AND visible_at <= ?
			AND session_id = +?
			ORDER BY seq LIMIT +?`,
		stmtHasAvailable: `SELECT 1 FROM messages
			WHERE entity_id = +? AND subqueue = +? AND state = 0 AND lock_token IS NULL AND visible_at <= ? AND locked_until <= ? LIMIT 1`,
		stmtHasAvailableSession: `SELECT 1 FROM messages
			WHERE entity_id = +? AND subqueue = +? AND state = 0 AND session_id IS NOT NULL AND session_id = +? AND lock_token IS NULL
			AND visible_at <= ? AND locked_until <= ? LIMIT 1`,
		stmtHasAvailableLapsed: `SELECT 1 FROM messages INDEXED BY messages_locked
			WHERE entity_id = +? AND subqueue = +? AND state = 0 AND locked_until > 0 AND locked_until <= ? AND visible_at <= ? LIMIT 1`,
		stmtHasAvailableLapsedSession: `SELECT 1 FROM messages INDEXED BY messages_locked
			WHERE entity_id = +? AND subqueue = +? AND state = 0 AND locked_until > 0 AND locked_until <= ? AND visible_at <= ? AND session_id = +? LIMIT 1`,
		stmtMinLockedUntil: `SELECT COALESCE(MIN(locked_until), 0) FROM messages INDEXED BY messages_locked WHERE locked_until > 0`,
		stmtSelectLapsedLocks: `SELECT id, entity_id FROM messages INDEXED BY messages_locked
			WHERE locked_until > 0 AND locked_until <= ? ORDER BY locked_until, id LIMIT +?`,
		stmtPeek: `SELECT ` + msgCols + ` FROM messages
			WHERE entity_id = +? AND subqueue = +? AND seq >= ? ORDER BY seq LIMIT +?`,
		stmtPeekSession: `SELECT ` + msgCols + ` FROM messages
			WHERE entity_id = +? AND subqueue = +? AND session_id IS NOT NULL AND session_id = +? AND seq >= ? ORDER BY seq LIMIT +?`,
		stmtSelectOldest: `SELECT id, state, CASE WHEN blob_size > 0 THEN blob_size ELSE LENGTH(payload) END FROM messages
			WHERE entity_id = +? AND subqueue = +? AND state != 2 AND enqueued_at < ?
			AND (lock_token IS NULL OR locked_until <= ?) ORDER BY seq LIMIT +?`,
		stmtSelectOldestSession: `SELECT id, state, CASE WHEN blob_size > 0 THEN blob_size ELSE LENGTH(payload) END FROM messages
			WHERE entity_id = +? AND subqueue = +? AND session_id IS NOT NULL AND session_id = +? AND state != 2 AND enqueued_at < ?
			AND (lock_token IS NULL OR locked_until <= ?) ORDER BY seq LIMIT +?`,
		stmtDueScheduled: `SELECT ` + msgCols + ` FROM messages
			WHERE state = 2 AND visible_at <= ? ORDER BY visible_at LIMIT +?`,
		stmtDueScheduledHeaders: `SELECT ` + msgHeadCols + ` FROM messages
			WHERE state = 2 AND visible_at <= ? ORDER BY visible_at LIMIT +?`,
		stmtExpired: `SELECT ` + msgCols + ` FROM messages
			WHERE expires_at > 0 AND subqueue = 0 AND state <> 2 AND expires_at <= ? AND locked_until <= ?
			ORDER BY expires_at LIMIT +?`,
		stmtExpiredHeaders: `SELECT ` + msgHeadCols + ` FROM messages
			WHERE expires_at > 0 AND subqueue = 0 AND state <> 2 AND expires_at <= ? AND locked_until <= ?
			ORDER BY expires_at LIMIT +?`,
		stmtHasExpiredUnlocked: `SELECT 1 FROM messages
			WHERE expires_at > 0 AND subqueue = 0 AND state <> 2 AND expires_at <= ? AND locked_until <= ? LIMIT 1`,
		stmtNextExpiredAfter: `SELECT MIN(expires_at) FROM messages
			WHERE expires_at > 0 AND subqueue = 0 AND state <> 2 AND expires_at > ?`,
		stmtNextTimer: `SELECT MIN(v) FROM (
			SELECT MIN(visible_at) AS v FROM messages WHERE state = 2 AND visible_at > ?
			UNION ALL SELECT MIN(expires_at) FROM messages WHERE expires_at > 0 AND subqueue = 0 AND state <> 2 AND expires_at > ?
			UNION ALL SELECT MIN(locked_until) FROM messages WHERE locked_until > 0 AND locked_until > ?
			UNION ALL SELECT MIN(locked_until) FROM sessions WHERE locked_until > 0 AND locked_until > ?
		)`,
		stmtTimerProbe: `SELECT
			(SELECT MIN(visible_at) FROM messages WHERE state = 2),
			(SELECT MIN(expires_at) FROM messages WHERE expires_at > 0 AND subqueue = 0 AND state <> 2),
			(SELECT MIN(locked_until) FROM messages WHERE locked_until > 0),
			(SELECT MIN(locked_until) FROM sessions WHERE locked_until > 0 AND locked_until > ?),
			EXISTS(SELECT 1 FROM sessions WHERE locked_until > 0 AND locked_until > ? AND locked_until <= ?)`,
		stmtLockLapsedEntities: `SELECT entity_id FROM messages WHERE locked_until > 0 AND locked_until > ? AND locked_until <= ?
			UNION SELECT entity_id FROM sessions WHERE locked_until > 0 AND locked_until > ? AND locked_until <= ?`,

		stmtSelectSession: `SELECT state, lock_token, locked_until, updated_at FROM sessions
			WHERE entity_id = +? AND session_id = +?`,
		stmtPutSession: `INSERT INTO sessions (entity_id, session_id, state, lock_token, locked_until, updated_at)
			VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT (entity_id, session_id) DO UPDATE SET
				state = excluded.state, lock_token = excluded.lock_token,
				locked_until = excluded.locked_until, updated_at = excluded.updated_at`,
		stmtNextSessionHead: `SELECT m.session_id, m.seq, COALESCE(s.locked_until, 0)
			FROM messages m
			LEFT JOIN sessions s ON s.entity_id = m.entity_id AND s.session_id = m.session_id
			WHERE m.entity_id = +? AND m.subqueue = +? AND m.state = 0 AND m.lock_token IS NULL
				AND m.visible_at <= ? AND m.locked_until <= ? AND m.session_id IS NOT NULL
			ORDER BY m.seq LIMIT 1`,
		stmtNextSessionSkipLocked: `WITH RECURSIVE sids(sid) AS (
			SELECT MIN(session_id) FROM messages
			WHERE entity_id = +? AND subqueue = +? AND session_id IS NOT NULL AND lock_token IS NULL
			UNION ALL
			SELECT (
				SELECT MIN(m.session_id) FROM messages m
				WHERE m.entity_id = +? AND m.subqueue = +? AND m.session_id IS NOT NULL AND m.lock_token IS NULL
					AND m.session_id > sids.sid
			)
			FROM sids WHERE sids.sid IS NOT NULL
		)
		SELECT sid, first_seq FROM (
			SELECT sids.sid AS sid, (
				SELECT m.seq FROM messages m
				WHERE m.entity_id = +? AND m.subqueue = +? AND m.session_id = +sids.sid
					AND m.session_id IS NOT NULL AND m.state = 0 AND m.lock_token IS NULL
					AND m.visible_at <= ? AND m.locked_until <= ?
				ORDER BY m.seq LIMIT 1
			) AS first_seq
			FROM sids
			LEFT JOIN sessions s ON s.entity_id = +? AND s.session_id = sids.sid
			WHERE sids.sid IS NOT NULL AND (s.locked_until IS NULL OR s.locked_until <= ?)
		)
		WHERE first_seq IS NOT NULL
		ORDER BY first_seq LIMIT 1`,
		stmtNextSessionLapsed: `SELECT m.session_id, m.seq
			FROM messages m INDEXED BY messages_locked
			LEFT JOIN sessions s ON s.entity_id = m.entity_id AND s.session_id = m.session_id
			WHERE m.locked_until > 0 AND m.locked_until <= ?
				AND m.entity_id = +? AND m.subqueue = +? AND m.state = 0 AND m.visible_at <= ?
				AND m.session_id IS NOT NULL
				AND (s.locked_until IS NULL OR s.locked_until <= ?)
			ORDER BY m.seq LIMIT 1`,
		stmtSetSessionMsgLocks: `UPDATE messages SET locked_until = ?
			WHERE entity_id = +? AND session_id = +? AND session_id IS NOT NULL AND lock_token IS NOT NULL AND locked_until > 0 AND locked_until > ?`,
		stmtUnlockSessionMsgs: `UPDATE messages SET lock_token = NULL, locked_until = 0
			WHERE entity_id = +? AND session_id = +? AND session_id IS NOT NULL AND lock_token IS NOT NULL`,
		stmtListSessionsAll: `SELECT session_id FROM messages
				WHERE entity_id = +? AND subqueue = 0 AND session_id IS NOT NULL
			UNION
			SELECT session_id FROM sessions WHERE entity_id = +? AND state IS NOT NULL
			ORDER BY 1 LIMIT +? OFFSET +?`,
		stmtListSessionsAfter: `SELECT session_id FROM sessions
			WHERE entity_id = +? AND updated_at > ? AND state IS NOT NULL
			ORDER BY 1 LIMIT +? OFFSET +?`,

		stmtRecordMessageID: `INSERT INTO duplicates (entity_id, message_id, seen_at) VALUES (?, ?, ?)
			ON CONFLICT (entity_id, message_id) DO UPDATE SET seen_at = excluded.seen_at
			WHERE duplicates.seen_at <= ?`,
		stmtSelectPurgeDuplicates: `SELECT message_id FROM duplicates
			WHERE entity_id = +? AND seen_at <= ? ORDER BY seen_at, message_id LIMIT +?`,
		stmtDeleteDuplicate:    `DELETE FROM duplicates WHERE entity_id = +? AND message_id = +?`,
		stmtDeleteDuplicates4:  `DELETE FROM duplicates WHERE entity_id = +? AND message_id IN (` + placeholders(4) + `)`,
		stmtDeleteDuplicates16: `DELETE FROM duplicates WHERE entity_id = +? AND message_id IN (` + placeholders(16) + `)`,
		stmtDeleteDuplicates64: `DELETE FROM duplicates WHERE entity_id = +? AND message_id IN (` + placeholders(64) + `)`,
		stmtSelectActivity:     `SELECT id, accessed_at FROM entities`,
		stmtSelectAccessedAt:   `SELECT accessed_at FROM entities WHERE id = ?`,
		stmtTouchAll:           `UPDATE entities SET accessed_at = ?`,

		stmtAddMetric:    multiMetric(`INSERT INTO metrics (entity, minute, name, value) VALUES `, ` ON CONFLICT (entity, minute, name) DO UPDATE SET value = value + excluded.value`, 1),
		stmtAddMetrics4:  multiMetric(`INSERT INTO metrics (entity, minute, name, value) VALUES `, ` ON CONFLICT (entity, minute, name) DO UPDATE SET value = value + excluded.value`, 4),
		stmtAddMetrics16: multiMetric(`INSERT INTO metrics (entity, minute, name, value) VALUES `, ` ON CONFLICT (entity, minute, name) DO UPDATE SET value = value + excluded.value`, 16),
		stmtAddMetrics64: multiMetric(`INSERT INTO metrics (entity, minute, name, value) VALUES `, ` ON CONFLICT (entity, minute, name) DO UPDATE SET value = value + excluded.value`, 64),
		stmtSetMetric:    multiMetric(`INSERT OR REPLACE INTO metrics (entity, minute, name, value) VALUES `, ``, 1),
		stmtSetMetrics4:  multiMetric(`INSERT OR REPLACE INTO metrics (entity, minute, name, value) VALUES `, ``, 4),
		stmtSetMetrics16: multiMetric(`INSERT OR REPLACE INTO metrics (entity, minute, name, value) VALUES `, ``, 16),
		stmtSetMetrics64: multiMetric(`INSERT OR REPLACE INTO metrics (entity, minute, name, value) VALUES `, ``, 64),
		stmtSelectMetrics: `SELECT entity, minute, name, value FROM metrics
			WHERE entity = +? AND minute >= ? AND minute <= ? ORDER BY minute`,
		stmtPruneMetrics: `DELETE FROM metrics WHERE minute < ?`,
		stmtInsertActivity: `INSERT INTO activity_log (time, actor, operation, entity, status, detail)
			VALUES (?, ?, ?, ?, ?, ?)`,
		stmtPruneActivity: `DELETE FROM activity_log WHERE time < ?`,

		stmtSelectPolicies:    `SELECT scope, name, rights, primary_key, secondary_key FROM auth_policies ORDER BY scope, name`,
		stmtSavePolicy:        `INSERT OR REPLACE INTO auth_policies (scope, name, rights, primary_key, secondary_key) VALUES (?, ?, ?, ?, ?)`,
		stmtDeletePolicy:      `DELETE FROM auth_policies WHERE scope = ? AND name = ?`,
		stmtSelectAssignments: `SELECT id, principal, role, scope FROM role_assignments ORDER BY id`,
		stmtAddAssignment:     `INSERT OR IGNORE INTO role_assignments (principal, role, scope) VALUES (?, ?, ?)`,
		stmtDeleteAssignment:  `DELETE FROM role_assignments WHERE id = ?`,
		stmtSelectGeoAliases:  `SELECT alias, primary_ns, secondary_ns, paired FROM geodr_aliases ORDER BY alias`,
		stmtSaveGeoAlias:      `INSERT OR REPLACE INTO geodr_aliases (alias, primary_ns, secondary_ns, paired) VALUES (?, ?, ?, ?)`,
		stmtDeleteGeoAlias:    `DELETE FROM geodr_aliases WHERE alias = ?`,
		stmtSelectSetting:     `SELECT value FROM settings WHERE key = ?`,
		stmtDeleteSetting:     `DELETE FROM settings WHERE key = ?`,
		stmtSetSetting:        `INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)`,
	}
}

// connHandle owns one persistent *sql.Conn and its prepared statements.
// It is never used concurrently by more than one goroutine.
type connHandle struct {
	db    *sql.DB
	conn  *sql.Conn
	stmts [stmtCount]*sql.Stmt
	dyn   map[string]*sql.Stmt
}

func (h *connHandle) ensureOpen() error {
	if h.conn != nil {
		return nil
	}
	c, err := h.db.Conn(context.Background())
	if err != nil {
		return err
	}
	h.conn = c
	return nil
}

func (h *connHandle) stmt(id stmtID) (*sql.Stmt, error) {
	if st := h.stmts[id]; st != nil {
		return st, nil
	}
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	st, err := h.conn.PrepareContext(context.Background(), stmtSQL[id])
	if err != nil {
		return nil, err
	}
	h.stmts[id] = st
	return st, nil
}

// dynStmt returns a cached prepared statement for query on h, up to maxDynStmts.
func (h *connHandle) dynStmt(query string) (*sql.Stmt, error) {
	if st := h.dyn[query]; st != nil {
		return st, nil
	}
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	if h.dyn == nil {
		h.dyn = make(map[string]*sql.Stmt, 16)
	} else if len(h.dyn) >= maxDynStmts {
		for k, st := range h.dyn {
			st.Close()
			delete(h.dyn, k)
		}
	}
	st, err := h.conn.PrepareContext(context.Background(), query)
	if err != nil {
		return nil, err
	}
	h.dyn[query] = st
	return st, nil
}

func (h *connHandle) execID(id stmtID, args ...any) (sql.Result, error) {
	st, err := h.stmt(id)
	if err != nil {
		return nil, err
	}
	return st.Exec(args...)
}

func (h *connHandle) queryID(id stmtID, args ...any) (*sql.Rows, error) {
	st, err := h.stmt(id)
	if err != nil {
		return nil, err
	}
	return st.Query(args...)
}

func (h *connHandle) queryRowID(id stmtID, args ...any) (*sql.Row, error) {
	st, err := h.stmt(id)
	if err != nil {
		return nil, err
	}
	return st.QueryRow(args...), nil
}

func (h *connHandle) close() error {
	for i, st := range h.stmts {
		if st != nil {
			st.Close()
			h.stmts[i] = nil
		}
	}
	for k, st := range h.dyn {
		st.Close()
		delete(h.dyn, k)
	}
	if h.conn != nil {
		err := h.conn.Close()
		h.conn = nil
		return err
	}
	return nil
}
