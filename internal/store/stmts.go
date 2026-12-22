package store

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"time"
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
	stmtReleaseLock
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

// maxDynStmts bounds the LRU dynamic prepared-statement cache per connHandle.
const maxDynStmts = 256

var (
	stmtSQL   [stmtCount]string
	stmtBySQL map[string]stmtID
)

// msgCols and msgHeadCols use single-byte column aliases so modernc.org/sqlite's
// newRows column-name conversion hits Go's zero-alloc 1-byte string table.
const (
	msgCols = `id AS a, entity_id AS b, subqueue AS c, seq AS d, state AS e, session_id AS f, message_id AS g,
		enqueued_at AS h, visible_at AS i, expires_at AS j, delivery_count AS k, lock_token AS l, locked_until AS m,
		dead_letter_source AS n, payload AS o, partition AS p, blob_size AS q`
	// msgHeadCols avoids copying inline payload bytes while reading the exact
	// byte length from SQLite's record-header varint via LENGTH(payload).
	msgHeadCols = `id AS a, entity_id AS b, subqueue AS c, seq AS d, state AS e, session_id AS f, message_id AS g,
		enqueued_at AS h, visible_at AS i, expires_at AS j, delivery_count AS k, lock_token AS l, locked_until AS m,
		dead_letter_source AS n, CASE WHEN blob_size > 0 THEN blob_size ELSE LENGTH(payload) END AS o, partition AS p, blob_size AS q`
)

func init() {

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
		stmtSelectBlob:       `SELECT payload AS p FROM message_blobs WHERE message_id = ?`,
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
		stmtReleaseLock:        `UPDATE messages SET lock_token = NULL, locked_until = 0 WHERE id = ?`,
		stmtReleaseLocks4:      `UPDATE messages SET lock_token = NULL, locked_until = 0 WHERE id IN (` + placeholders(4) + `)`,
		stmtReleaseLocks16:     `UPDATE messages SET lock_token = NULL, locked_until = 0 WHERE id IN (` + placeholders(16) + `)`,
		stmtReleaseLocks64:     `UPDATE messages SET lock_token = NULL, locked_until = 0 WHERE id IN (` + placeholders(64) + `)`,
		stmtSelectMessageMetaByID: `SELECT entity_id AS a, subqueue AS b, state AS c, CASE WHEN blob_size > 0 THEN blob_size ELSE LENGTH(payload) END AS d, blob_size AS e
			FROM messages WHERE id = ?`,
		stmtSelectMessagePayloadByID: `SELECT payload AS p, blob_size AS b FROM messages WHERE id = ?`,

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
		stmtHasAvailable: `SELECT 1 AS o FROM messages
			WHERE entity_id = +? AND subqueue = +? AND state = 0 AND lock_token IS NULL AND visible_at <= ? AND locked_until <= ? LIMIT 1`,
		stmtHasAvailableSession: `SELECT 1 AS o FROM messages
			WHERE entity_id = +? AND subqueue = +? AND state = 0 AND session_id IS NOT NULL AND session_id = +? AND lock_token IS NULL
			AND visible_at <= ? AND locked_until <= ? LIMIT 1`,
		stmtHasAvailableLapsed: `SELECT 1 AS o FROM messages INDEXED BY messages_locked
			WHERE entity_id = +? AND subqueue = +? AND state = 0 AND locked_until > 0 AND locked_until <= ? AND visible_at <= ? LIMIT 1`,
		stmtHasAvailableLapsedSession: `SELECT 1 AS o FROM messages INDEXED BY messages_locked
			WHERE entity_id = +? AND subqueue = +? AND state = 0 AND locked_until > 0 AND locked_until <= ? AND visible_at <= ? AND session_id = +? LIMIT 1`,
		stmtMinLockedUntil: `SELECT COALESCE(MIN(locked_until), 0) AS m FROM messages INDEXED BY messages_locked WHERE locked_until > 0`,
		stmtSelectLapsedLocks: `SELECT id, entity_id FROM messages INDEXED BY messages_locked
			WHERE locked_until > 0 AND locked_until <= ? ORDER BY locked_until, id LIMIT +?`,
		stmtPeek: `SELECT ` + msgCols + ` FROM messages
			WHERE entity_id = +? AND subqueue = +? AND seq >= ? ORDER BY seq LIMIT +?`,
		stmtPeekSession: `SELECT ` + msgCols + ` FROM messages
			WHERE entity_id = +? AND subqueue = +? AND session_id IS NOT NULL AND session_id = +? AND seq >= ? ORDER BY seq LIMIT +?`,
		stmtSelectOldest: `SELECT id, state, CASE WHEN blob_size > 0 THEN blob_size ELSE LENGTH(payload) END AS l FROM messages
			WHERE entity_id = +? AND subqueue = +? AND state != 2 AND enqueued_at < ?
			AND (lock_token IS NULL OR locked_until <= ?) ORDER BY seq LIMIT +?`,
		stmtSelectOldestSession: `SELECT id, state, CASE WHEN blob_size > 0 THEN blob_size ELSE LENGTH(payload) END AS l FROM messages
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
		stmtHasExpiredUnlocked: `SELECT 1 AS o FROM messages
			WHERE expires_at > 0 AND subqueue = 0 AND state <> 2 AND expires_at <= ? AND locked_until <= ? LIMIT 1`,
		stmtNextExpiredAfter: `SELECT MIN(expires_at) AS m FROM messages
			WHERE expires_at > 0 AND subqueue = 0 AND state <> 2 AND expires_at > ?`,
		stmtNextTimer: `SELECT MIN(v) AS m FROM (
			SELECT MIN(visible_at) AS v FROM messages WHERE state = 2 AND visible_at > ?
			UNION ALL SELECT MIN(expires_at) FROM messages WHERE expires_at > 0 AND subqueue = 0 AND state <> 2 AND expires_at > ?
			UNION ALL SELECT MIN(locked_until) FROM messages WHERE locked_until > 0 AND locked_until > ?
			UNION ALL SELECT MIN(locked_until) FROM sessions WHERE locked_until > 0 AND locked_until > ?
		)`,
		stmtTimerProbe: `SELECT
			(SELECT MIN(visible_at) FROM messages WHERE state = 2) AS a,
			(SELECT MIN(expires_at) FROM messages WHERE expires_at > 0 AND subqueue = 0 AND state <> 2) AS b,
			(SELECT MIN(locked_until) FROM messages WHERE locked_until > 0) AS c,
			(SELECT MIN(locked_until) FROM sessions WHERE locked_until > 0 AND locked_until > ?) AS d,
			EXISTS(SELECT 1 FROM sessions WHERE locked_until > 0 AND locked_until > ? AND locked_until <= ?) AS e`,
		stmtLockLapsedEntities: `SELECT entity_id FROM messages WHERE locked_until > 0 AND locked_until > ? AND locked_until <= ?
			UNION SELECT entity_id FROM sessions WHERE locked_until > 0 AND locked_until > ? AND locked_until <= ?`,

		stmtSelectSession: `SELECT state, lock_token, locked_until, updated_at FROM sessions
			WHERE entity_id = +? AND session_id = +?`,
		stmtPutSession: `INSERT INTO sessions (entity_id, session_id, state, lock_token, locked_until, updated_at)
			VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT (entity_id, session_id) DO UPDATE SET
				state = excluded.state, lock_token = excluded.lock_token,
				locked_until = excluded.locked_until, updated_at = excluded.updated_at`,
		stmtNextSessionHead: `SELECT m.session_id, m.seq, COALESCE(s.locked_until, 0) AS l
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

	stmtBySQL = make(map[string]stmtID, stmtCount)
	for id, q := range stmtSQL {
		if q != "" {
			stmtBySQL[q] = stmtID(id)
		}
	}
}

type dynStmtEntry struct {
	query string
	st    driver.Stmt
	prev  *dynStmtEntry
	next  *dynStmtEntry
}

// connHandle owns one persistent *sql.Conn and its driver-level prepared
// statements, executed through sql.Conn.Raw with reusable NamedValue and row
// scan buffers to bypass database/sql argument boxing and Rows allocations.
// It is never used concurrently by more than one goroutine.
type connHandle struct {
	db       *sql.DB
	conn     *sql.Conn
	rawStmts [stmtCount]driver.Stmt

	// LRU cache of dynamic statements (up to maxDynStmts).
	dyn     map[string]*dynStmtEntry
	dynHead *dynStmtEntry // MRU
	dynTail *dynStmtEntry // LRU

	// Reusable argument and scan buffers (Ordinal 1..len(nv) pre-populated).
	nv       []driver.NamedValue
	scanVals []driver.Value

	// Pre-bound closures (allocated once per connHandle) for zero-alloc Conn.Raw.
	rawExecFn       func(any) error
	rawExecDynFn    func(any) error
	rawQueryOneFn   func(any) error
	rawQueryFn      func(any) error
	rawQueryDynFn   func(any) error
	rawScanMsgsFn   func(any) error
	rawCloseStmtsFn func(any) error

	// Per-call parameters and results passed into pre-bound Conn.Raw callbacks.
	callID            stmtID
	callSQL           string
	callCacheable     bool
	callNVLen         int
	callCols          int
	callFound         bool
	callRes           driver.Result
	callRowFn         func(driver.Rows) error
	scanMsgsIsDyn     bool
	scanMsgsCapHint   int
	scanMsgsLoadBlobs bool
	scanMsgsDelta     *txDelta
	scanMsgsOut       []*Message
}

func (h *connHandle) ensureOpen() error {
	if h.conn != nil {
		return nil
	}
	c, err := h.db.Conn(bgCtx)
	if err != nil {
		return err
	}
	h.conn = c
	if h.rawExecFn == nil {
		h.rawExecFn = h.doRawExec
		h.rawExecDynFn = h.doRawExecDyn
		h.rawQueryOneFn = h.doRawQueryOne
		h.rawQueryFn = h.doRawQuery
		h.rawQueryDynFn = h.doRawQueryDyn
		h.rawScanMsgsFn = h.doRawScanMsgs
		h.rawCloseStmtsFn = h.doRawCloseStmts
	}
	return nil
}

// prepNV ensures h.nv has at least n slots with Ordinal 1..n pre-initialized
// and returns h.nv[:n]. Caller fills .Value for each slot.
func (h *connHandle) prepNV(n int) []driver.NamedValue {
	if len(h.nv) < n {
		old := len(h.nv)
		if cap(h.nv) < n {
			next := make([]driver.NamedValue, n)
			copy(next, h.nv)
			h.nv = next
		} else {
			h.nv = h.nv[:n]
		}
		for i := old; i < n; i++ {
			h.nv[i].Ordinal = i + 1
		}
	}
	return h.nv[:n]
}

func (h *connHandle) clearNV(n int) {
	nv := h.nv[:n]
	for i := range nv {
		nv[i].Value = nil
	}
}

func (h *connHandle) prepScanVals(n int) []driver.Value {
	if cap(h.scanVals) < n {
		h.scanVals = make([]driver.Value, n)
	} else {
		h.scanVals = h.scanVals[:n]
	}
	return h.scanVals
}

func (h *connHandle) clearScanVals(n int) {
	clear(h.scanVals[:n])
}

func prepareRawStmt(dc any, query string) (driver.Stmt, error) {
	if pc, ok := dc.(driver.ConnPrepareContext); ok {
		return pc.PrepareContext(bgCtx, query)
	}
	return dc.(driver.Conn).Prepare(query)
}

func (h *connHandle) rawStmtLocked(dc any, id stmtID) (driver.Stmt, error) {
	if st := h.rawStmts[id]; st != nil {
		return st, nil
	}
	st, err := prepareRawStmt(dc, stmtSQL[id])
	if err != nil {
		return nil, err
	}
	h.rawStmts[id] = st
	return st, nil
}

func (h *connHandle) dynMoveFront(e *dynStmtEntry) {
	if h.dynHead == e {
		return
	}
	// Unlink e from current position.
	if e.prev != nil {
		e.prev.next = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	}
	if h.dynTail == e {
		h.dynTail = e.prev
	}
	// Insert at head.
	e.prev = nil
	e.next = h.dynHead
	if h.dynHead != nil {
		h.dynHead.prev = e
	}
	h.dynHead = e
	if h.dynTail == nil {
		h.dynTail = e
	}
}

// dynStmtLocked returns a cached raw driver.Stmt for query on dc, evicting the
// least-recently-used statement when maxDynStmts is reached.
func (h *connHandle) dynStmtLocked(dc any, query string) (driver.Stmt, error) {
	if e, ok := h.dyn[query]; ok {
		h.dynMoveFront(e)
		return e.st, nil
	}
	st, err := prepareRawStmt(dc, query)
	if err != nil {
		return nil, err
	}
	if h.dyn == nil {
		h.dyn = make(map[string]*dynStmtEntry, 32)
	}
	var e *dynStmtEntry
	if len(h.dyn) >= maxDynStmts && h.dynTail != nil {
		// Evict LRU tail and recycle its entry node.
		e = h.dynTail
		if e.prev != nil {
			e.prev.next = nil
		}
		h.dynTail = e.prev
		if h.dynHead == e {
			h.dynHead = nil
		}
		delete(h.dyn, e.query)
		_ = e.st.Close()
		e.query = query
		e.st = st
		e.prev = nil
		e.next = nil
	} else {
		e = &dynStmtEntry{query: query, st: st}
	}
	e.next = h.dynHead
	if h.dynHead != nil {
		h.dynHead.prev = e
	}
	h.dynHead = e
	if h.dynTail == nil {
		h.dynTail = e
	}
	h.dyn[query] = e
	return st, nil
}

func execRawStmt(st driver.Stmt, nv []driver.NamedValue) (driver.Result, error) {
	if ec, ok := st.(driver.StmtExecContext); ok {
		return ec.ExecContext(bgCtx, nv)
	}
	vals := make([]driver.Value, len(nv))
	for i, v := range nv {
		vals[i] = v.Value
	}
	return st.Exec(vals)
}

func queryRawStmt(st driver.Stmt, nv []driver.NamedValue) (driver.Rows, error) {
	if qc, ok := st.(driver.StmtQueryContext); ok {
		return qc.QueryContext(bgCtx, nv)
	}
	vals := make([]driver.Value, len(nv))
	for i, v := range nv {
		vals[i] = v.Value
	}
	return st.Query(vals)
}

func (h *connHandle) doRawExec(dc any) error {
	st, err := h.rawStmtLocked(dc, h.callID)
	if err != nil {
		return err
	}
	h.callRes, err = execRawStmt(st, h.nv[:h.callNVLen])
	return err
}

func (h *connHandle) doRawExecDyn(dc any) error {
	var (
		st  driver.Stmt
		err error
	)
	if h.callCacheable {
		st, err = h.dynStmtLocked(dc, h.callSQL)
		if err != nil {
			return err
		}
	} else {
		st, err = prepareRawStmt(dc, h.callSQL)
		if err != nil {
			return err
		}
		defer st.Close()
	}
	h.callRes, err = execRawStmt(st, h.nv[:h.callNVLen])
	return err
}

func (h *connHandle) doRawQueryOne(dc any) (retErr error) {
	st, err := h.rawStmtLocked(dc, h.callID)
	if err != nil {
		return err
	}
	rows, err := queryRawStmt(st, h.nv[:h.callNVLen])
	if err != nil {
		return err
	}
	defer func() {
		if cerr := rows.Close(); cerr != nil && retErr == nil {
			h.clearScanVals(h.callCols)
			h.callFound = false
			retErr = cerr
		}
	}()
	vals := h.prepScanVals(h.callCols)
	nerr := rows.Next(vals)
	if nerr == io.EOF {
		h.clearScanVals(h.callCols)
		h.callFound = false
		return nil
	}
	if nerr != nil {
		h.clearScanVals(h.callCols)
		h.callFound = false
		return nerr
	}
	h.callFound = true
	return nil
}

func (h *connHandle) doRawQuery(dc any) (retErr error) {
	st, err := h.rawStmtLocked(dc, h.callID)
	if err != nil {
		return err
	}
	rows, err := queryRawStmt(st, h.nv[:h.callNVLen])
	if err != nil {
		return err
	}
	defer func() {
		if cerr := rows.Close(); cerr != nil && retErr == nil {
			retErr = cerr
		}
	}()
	return h.callRowFn(rows)
}

func (h *connHandle) doRawQueryDyn(dc any) (retErr error) {
	var (
		st  driver.Stmt
		err error
	)
	if h.callCacheable {
		st, err = h.dynStmtLocked(dc, h.callSQL)
		if err != nil {
			return err
		}
	} else {
		st, err = prepareRawStmt(dc, h.callSQL)
		if err != nil {
			return err
		}
		defer st.Close()
	}
	rows, err := queryRawStmt(st, h.nv[:h.callNVLen])
	if err != nil {
		return err
	}
	defer func() {
		if cerr := rows.Close(); cerr != nil && retErr == nil {
			retErr = cerr
		}
	}()
	return h.callRowFn(rows)
}

func (h *connHandle) doRawScanMsgs(dc any) error {
	var (
		st  driver.Stmt
		err error
	)
	if h.scanMsgsIsDyn {
		if h.callCacheable {
			st, err = h.dynStmtLocked(dc, h.callSQL)
			if err != nil {
				return err
			}
		} else {
			st, err = prepareRawStmt(dc, h.callSQL)
			if err != nil {
				return err
			}
			defer st.Close()
		}
	} else {
		st, err = h.rawStmtLocked(dc, h.callID)
		if err != nil {
			return err
		}
	}
	rows, err := queryRawStmt(st, h.nv[:h.callNVLen])
	if err != nil {
		return err
	}
	rowsClosed := false
	defer func() {
		if !rowsClosed {
			h.clearScanVals(17)
			_ = rows.Close()
		}
	}()

	vals := h.prepScanVals(17)
	var (
		needBlobs []int
		backing   []Message
	)
	if h.scanMsgsCapHint > 1 {
		backing = make([]Message, 0, min(h.scanMsgsCapHint, 256))
	}
	var scanErr error
	for {
		err = rows.Next(vals)
		if err == io.EOF {
			break
		}
		if err != nil {
			scanErr = err
			break
		}
		cur := Message{
			ID:               asInt64(vals[0]),
			EntityID:         asInt64(vals[1]),
			Subqueue:         int(asInt64(vals[2])),
			Seq:              asInt64(vals[3]),
			State:            int(asInt64(vals[4])),
			SessionID:        asString(vals[5]),
			MessageID:        asString(vals[6]),
			EnqueuedAt:       asInt64(vals[7]),
			VisibleAt:        asInt64(vals[8]),
			ExpiresAt:        asInt64(vals[9]),
			DeliveryCount:    int(asInt64(vals[10])),
			LockToken:        asBytes(vals[11]),
			LockedUntil:      asInt64(vals[12]),
			DeadLetterSource: asString(vals[13]),
			Partition:        int(asInt64(vals[15])),
		}
		blobSize := asInt64(vals[16])
		var plLen int64
		if h.scanMsgsLoadBlobs {
			if blobSize > 0 {
				needBlobs = append(needBlobs, len(backing))
				plLen = blobSize
			} else if b := asBytes(vals[14]); len(b) > 0 {
				cur.Payload = b
				plLen = int64(len(b))
			}
		} else {
			plLen = asInt64(vals[14])
		}
		if h.scanMsgsDelta != nil {
			h.scanMsgsDelta.remember(msgMeta{
				id:         cur.ID,
				entityID:   cur.EntityID,
				subqueue:   cur.Subqueue,
				state:      cur.State,
				payloadLen: plLen,
				hasBlob:    blobSize > 0,
			})
		}
		backing = append(backing, cur)
	}
	h.clearScanVals(17)
	rowsClosed = true
	closeErr := rows.Close()
	if scanErr != nil {
		return scanErr
	}
	if closeErr != nil {
		return closeErr
	}
	if len(backing) == 0 {
		h.scanMsgsOut = nil
		return nil
	}
	out := make([]*Message, len(backing))
	for i := range backing {
		out[i] = &backing[i]
	}
	if len(needBlobs) > 0 {
		bst, err := h.rawStmtLocked(dc, stmtSelectBlob)
		if err != nil {
			return err
		}
		bqc, hasQC := bst.(driver.StmtQueryContext)
		var bnv [1]driver.NamedValue
		bnv[0].Ordinal = 1
		var bvals [1]driver.Value
		for _, idx := range needBlobs {
			bnv[0].Value = out[idx].ID
			var brows driver.Rows
			if hasQC {
				brows, err = bqc.QueryContext(bgCtx, bnv[:])
			} else {
				brows, err = bst.Query([]driver.Value{out[idx].ID})
			}
			if err != nil {
				return err
			}
			payload, err := readBlobRow(brows, &bvals)
			if err != nil {
				return err
			}
			if payload != nil {
				out[idx].Payload = payload
			}
		}
	}
	h.scanMsgsOut = out
	return nil
}

func readBlobRow(brows driver.Rows, bvals *[1]driver.Value) (b []byte, retErr error) {
	defer func() {
		bvals[0] = nil
		if cerr := brows.Close(); cerr != nil && retErr == nil {
			retErr = cerr
		}
	}()
	nerr := brows.Next(bvals[:])
	if nerr == nil {
		return asBytes(bvals[0]), nil
	}
	if nerr == io.EOF {
		return nil, nil
	}
	return nil, nerr
}

func (h *connHandle) doRawCloseStmts(dc any) error {
	var err error
	for i, st := range h.rawStmts {
		if st != nil {
			err = errors.Join(err, st.Close())
			h.rawStmts[i] = nil
		}
	}
	for e := h.dynHead; e != nil; e = e.next {
		err = errors.Join(err, e.st.Close())
	}
	clear(h.dyn)
	h.dynHead = nil
	h.dynTail = nil
	return err
}

// execNoArgs executes a zero-argument fixed statement (BEGIN/COMMIT/ROLLBACK/SAVEPOINT/RELEASE).
func (h *connHandle) execNoArgs(id stmtID) error {
	if err := h.ensureOpen(); err != nil {
		return err
	}
	h.callID = id
	h.callNVLen = 0
	h.callRes = nil
	err := h.conn.Raw(h.rawExecFn)
	h.callRes = nil
	return err
}

// execPreparedNV executes fixed statement id using the first n slots of h.nv
// and clears those slots before returning.
func (h *connHandle) execPreparedNV(id stmtID, n int) (driver.Result, error) {
	if err := h.ensureOpen(); err != nil {
		h.clearNV(n)
		return nil, err
	}
	h.callID = id
	h.callNVLen = n
	h.callRes = nil
	err := h.conn.Raw(h.rawExecFn)
	res := h.callRes
	h.callRes = nil
	h.clearNV(n)
	return res, err
}

// execDynPreparedNV executes dynamic query using the first n slots of h.nv
// and clears those slots before returning.
func (h *connHandle) execDynPreparedNV(cacheable bool, query string, n int) (driver.Result, error) {
	if err := h.ensureOpen(); err != nil {
		h.clearNV(n)
		return nil, err
	}
	h.callSQL = query
	h.callCacheable = cacheable
	h.callNVLen = n
	h.callRes = nil
	err := h.conn.Raw(h.rawExecDynFn)
	res := h.callRes
	h.callRes = nil
	h.callSQL = ""
	h.clearNV(n)
	return res, err
}

// execID converts args into h.nv and executes fixed statement id via Conn.Raw.
func (h *connHandle) execID(id stmtID, args ...any) (driver.Result, error) {
	if len(args) == 0 {
		if err := h.ensureOpen(); err != nil {
			return nil, err
		}
		h.callID = id
		h.callNVLen = 0
		h.callRes = nil
		err := h.conn.Raw(h.rawExecFn)
		res := h.callRes
		h.callRes = nil
		return res, err
	}
	nv := h.prepNV(len(args))
	for i, a := range args {
		v, err := toDriverValue(a)
		if err != nil {
			h.clearNV(i)
			return nil, err
		}
		nv[i].Value = v
	}
	return h.execPreparedNV(id, len(args))
}

// execDyn converts args into h.nv and executes dynamic query via Conn.Raw.
func (h *connHandle) execDyn(cacheable bool, query string, args ...any) (driver.Result, error) {
	nv := h.prepNV(len(args))
	for i, a := range args {
		v, err := toDriverValue(a)
		if err != nil {
			h.clearNV(i)
			return nil, err
		}
		nv[i].Value = v
	}
	return h.execDynPreparedNV(cacheable, query, len(args))
}

// queryOneRow executes fixed statement id with the first nArgs slots of h.nv
// and populates h.scanVals[:nCols] if a row was returned. Callers that receive
// found == true must read h.scanVals[:nCols] and then call h.clearScanVals(nCols).
func (h *connHandle) queryOneRow(id stmtID, nArgs, nCols int) (bool, error) {
	if err := h.ensureOpen(); err != nil {
		h.clearNV(nArgs)
		return false, err
	}
	h.callID = id
	h.callNVLen = nArgs
	h.callCols = nCols
	h.callFound = false
	err := h.conn.Raw(h.rawQueryOneFn)
	h.clearNV(nArgs)
	if err != nil {
		return false, err
	}
	return h.callFound, nil
}

// queryRaw executes fixed statement id with the first nArgs slots of h.nv and
// passes the open driver.Rows to fn inside Conn.Raw. fn must not invoke any
// method that re-enters Conn.Raw on h.
func (h *connHandle) queryRaw(id stmtID, nArgs int, fn func(driver.Rows) error) error {
	if err := h.ensureOpen(); err != nil {
		h.clearNV(nArgs)
		return err
	}
	h.callID = id
	h.callNVLen = nArgs
	h.callRowFn = fn
	err := h.conn.Raw(h.rawQueryFn)
	h.callRowFn = nil
	h.clearNV(nArgs)
	return err
}

// queryDynRaw executes dynamic query with the first nArgs slots of h.nv and
// passes the open driver.Rows to fn inside Conn.Raw.
func (h *connHandle) queryDynRaw(cacheable bool, query string, nArgs int, fn func(driver.Rows) error) error {
	if err := h.ensureOpen(); err != nil {
		h.clearNV(nArgs)
		return err
	}
	h.callSQL = query
	h.callCacheable = cacheable
	h.callNVLen = nArgs
	h.callRowFn = fn
	err := h.conn.Raw(h.rawQueryDynFn)
	h.callRowFn = nil
	h.callSQL = ""
	h.clearNV(nArgs)
	return err
}

// scanMsgsRaw executes fixed message query id with h.nv[:nArgs] and returns
// the scanned messages (with overflow blobs loaded when loadBlobs is true).
func (h *connHandle) scanMsgsRaw(id stmtID, nArgs, capHint int, loadBlobs bool, delta *txDelta) ([]*Message, error) {
	if err := h.ensureOpen(); err != nil {
		h.clearNV(nArgs)
		return nil, err
	}
	h.scanMsgsIsDyn = false
	h.callID = id
	h.callNVLen = nArgs
	h.scanMsgsCapHint = capHint
	h.scanMsgsLoadBlobs = loadBlobs
	h.scanMsgsDelta = delta
	h.scanMsgsOut = nil
	err := h.conn.Raw(h.rawScanMsgsFn)
	out := h.scanMsgsOut
	h.scanMsgsOut = nil
	h.scanMsgsDelta = nil
	h.clearNV(nArgs)
	return out, err
}

// scanMsgsDynRaw executes a dynamic message query with h.nv[:nArgs].
func (h *connHandle) scanMsgsDynRaw(cacheable bool, query string, nArgs, capHint int, loadBlobs bool, delta *txDelta) ([]*Message, error) {
	if err := h.ensureOpen(); err != nil {
		h.clearNV(nArgs)
		return nil, err
	}
	h.scanMsgsIsDyn = true
	h.callSQL = query
	h.callCacheable = cacheable
	h.callNVLen = nArgs
	h.scanMsgsCapHint = capHint
	h.scanMsgsLoadBlobs = loadBlobs
	h.scanMsgsDelta = delta
	h.scanMsgsOut = nil
	err := h.conn.Raw(h.rawScanMsgsFn)
	out := h.scanMsgsOut
	h.scanMsgsOut = nil
	h.scanMsgsDelta = nil
	h.callSQL = ""
	h.clearNV(nArgs)
	return out, err
}

func (h *connHandle) close() error {
	if h.conn == nil {
		return nil
	}
	var err error
	if h.rawCloseStmtsFn != nil {
		err = errors.Join(err, h.conn.Raw(h.rawCloseStmtsFn))
	}
	err = errors.Join(err, h.conn.Close())
	h.conn = nil
	return err
}

// toDriverValue converts a Go value into a driver.Value accepted by modernc.org/sqlite.
func toDriverValue(v any) (driver.Value, error) {
	switch x := v.(type) {
	case nil:
		return nil, nil
	case int64:
		return x, nil
	case int:
		return int64(x), nil
	case int32:
		return int64(x), nil
	case int16:
		return int64(x), nil
	case int8:
		return int64(x), nil
	case uint:
		return int64(x), nil
	case uint32:
		return int64(x), nil
	case uint16:
		return int64(x), nil
	case uint8:
		return int64(x), nil
	case float64:
		return x, nil
	case float32:
		return float64(x), nil
	case bool:
		return x, nil
	case string:
		return x, nil
	case []byte:
		return x, nil
	case time.Time:
		return x, nil
	default:
		return driver.DefaultParameterConverter.ConvertValue(v)
	}
}

func asInt64(v driver.Value) int64 {
	if x, ok := v.(int64); ok {
		return x
	}
	return 0
}

func asOptInt64(v driver.Value) (int64, bool) {
	if x, ok := v.(int64); ok {
		return x, true
	}
	return 0, false
}

func asString(v driver.Value) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return ""
	}
}

func asBytes(v driver.Value) []byte {
	switch x := v.(type) {
	case []byte:
		if len(x) == 0 {
			return nil
		}
		return x
	case string:
		if len(x) == 0 {
			return nil
		}
		return []byte(x)
	default:
		return nil
	}
}
