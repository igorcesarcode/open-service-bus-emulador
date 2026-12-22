-- Entities: queues, topics and subscriptions. Properties are stored as
-- JSON so every Service Bus property is configurable without schema
-- changes. Paths are normalized to lower case, e.g. "orders" or
-- "events/subscriptions/audit".
CREATE TABLE IF NOT EXISTS entities (
    id          INTEGER PRIMARY KEY,
    kind        TEXT    NOT NULL,
    path        TEXT    NOT NULL UNIQUE,
    name        TEXT    NOT NULL,
    parent_id   INTEGER REFERENCES entities(id) ON DELETE CASCADE,
    props       TEXT    NOT NULL,
    next_seq    INTEGER NOT NULL DEFAULT 1,
    created_at  INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL,
    accessed_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS entities_parent ON entities(parent_id);

-- Rules of subscriptions.
CREATE TABLE IF NOT EXISTS rules (
    id              INTEGER PRIMARY KEY,
    subscription_id INTEGER NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
    name            TEXT    NOT NULL,
    props           TEXT    NOT NULL,
    created_at      INTEGER NOT NULL,
    UNIQUE (subscription_id, name)
);

-- Messages of every entity and sub-queue.
--   subqueue: 0 active, 1 dead-letter, 2 transfer dead-letter
--   state:    0 active, 1 deferred, 2 scheduled
-- Times are Unix milliseconds; expires_at 0 means never.
-- Payloads <= 4096 bytes are stored inline in payload (blob_size = 0);
-- larger payloads are stored in message_blobs with payload = X'' and
-- blob_size = length, so lock/unlock updates do not rewrite large blobs.
CREATE TABLE IF NOT EXISTS messages (
    id                 INTEGER PRIMARY KEY,
    entity_id          INTEGER NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
    subqueue           INTEGER NOT NULL DEFAULT 0,
    seq                INTEGER NOT NULL,
    state              INTEGER NOT NULL DEFAULT 0,
    session_id         TEXT,
    message_id         TEXT,
    enqueued_at        INTEGER NOT NULL,
    visible_at         INTEGER NOT NULL,
    expires_at         INTEGER NOT NULL DEFAULT 0,
    delivery_count     INTEGER NOT NULL DEFAULT 0,
    lock_token         BLOB,
    locked_until       INTEGER NOT NULL DEFAULT 0,
    dead_letter_source TEXT,
    payload            BLOB    NOT NULL,
    -- For a copy made by a rule with an action: the sequence number the
    -- message had on the topic, which CancelScheduledMessages names.
    origin_seq         INTEGER NOT NULL DEFAULT 0,
    -- The partition of a message of a partitioned entity, which is the high
    -- bits of the sequence number clients see.
    partition          INTEGER NOT NULL DEFAULT 0,
    -- Non-zero when the payload is stored in message_blobs instead of inline.
    blob_size          INTEGER NOT NULL DEFAULT 0
);

-- Overflow payloads (> 4096 bytes) kept separate from mutable lock columns.
CREATE TABLE IF NOT EXISTS message_blobs (
    message_id INTEGER PRIMARY KEY REFERENCES messages(id) ON DELETE CASCADE,
    payload    BLOB NOT NULL
);

-- Unlocked messages in delivery order. Receivers skip locked messages at the
-- head of a queue in O(log N) regardless of in-flight count.
CREATE INDEX IF NOT EXISTS messages_ready
    ON messages(entity_id, subqueue, state, seq) WHERE lock_token IS NULL;

-- Lock token lookup (unique across all locked messages).
CREATE UNIQUE INDEX IF NOT EXISTS messages_lock
    ON messages(lock_token) WHERE lock_token IS NOT NULL;

-- By sub-queue and sequence: peek, purge, sequence lookups, cascade delete.
CREATE INDEX IF NOT EXISTS messages_entity_subqueue_seq
    ON messages(entity_id, subqueue, seq);

-- Session-scoped ordering for peek, purge and session enumeration (no temp B-tree).
CREATE INDEX IF NOT EXISTS messages_by_session
    ON messages(entity_id, subqueue, session_id, seq) WHERE session_id IS NOT NULL;

-- Unlocked session messages in delivery order (skips locked head of a session
-- and supports loose index scan for NextAvailableSession).
CREATE INDEX IF NOT EXISTS messages_session_ready
    ON messages(entity_id, subqueue, session_id, state, seq)
    WHERE session_id IS NOT NULL AND lock_token IS NULL;

-- Currently locked messages of a session, for SetSessionMessageLocks and
-- UnlockSessionMessages without scanning unlocked session backlog.
CREATE INDEX IF NOT EXISTS messages_session_locked
    ON messages(entity_id, session_id)
    WHERE session_id IS NOT NULL AND lock_token IS NOT NULL;

-- Timers processed by the background scheduler.
CREATE INDEX IF NOT EXISTS messages_expiry
    ON messages(expires_at) WHERE expires_at > 0 AND subqueue = 0 AND state <> 2;
CREATE INDEX IF NOT EXISTS messages_scheduled
    ON messages(visible_at) WHERE state = 2;
CREATE INDEX IF NOT EXISTS messages_scheduled_seq
    ON messages(entity_id, seq) WHERE state = 2;
CREATE INDEX IF NOT EXISTS messages_scheduled_origin
    ON messages(entity_id, origin_seq) WHERE state = 2 AND origin_seq > 0;
CREATE INDEX IF NOT EXISTS messages_locked
    ON messages(locked_until, entity_id) WHERE locked_until > 0;

-- Message sessions: lock holder and state.
CREATE TABLE IF NOT EXISTS sessions (
    entity_id    INTEGER NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
    session_id   TEXT    NOT NULL,
    state        BLOB,
    lock_token   BLOB,
    locked_until INTEGER NOT NULL DEFAULT 0,
    updated_at   INTEGER NOT NULL,
    PRIMARY KEY (entity_id, session_id)
);

-- Covering index for session lock expiry timers.
CREATE INDEX IF NOT EXISTS sessions_locked
    ON sessions(locked_until, entity_id) WHERE locked_until > 0;

-- Message ids seen recently, for duplicate detection.
CREATE TABLE IF NOT EXISTS duplicates (
    entity_id  INTEGER NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
    message_id TEXT    NOT NULL,
    seen_at    INTEGER NOT NULL,
    PRIMARY KEY (entity_id, message_id)
);

-- Covering index for purging expired duplicate records oldest first without a temp B-tree.
CREATE INDEX IF NOT EXISTS duplicates_seen
    ON duplicates(entity_id, seen_at, message_id);

-- Metrics in one-minute buckets. entity is the normalized path of a queue,
-- topic or subscription, or "" for the namespace; minute is the Unix time
-- divided by 60. There is no foreign key: the history of a deleted entity
-- stays until retention removes it, as Azure Monitor keeps it.
CREATE TABLE IF NOT EXISTS metrics (
    entity TEXT    NOT NULL,
    minute INTEGER NOT NULL,
    name   TEXT    NOT NULL,
    value  INTEGER NOT NULL,
    PRIMARY KEY (entity, minute, name)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS metrics_minute ON metrics(minute);

-- Activity log: administrative operations on entities, rules and auth.
-- Times are Unix milliseconds.
CREATE TABLE IF NOT EXISTS activity_log (
    id        INTEGER PRIMARY KEY,
    time      INTEGER NOT NULL,
    actor     TEXT    NOT NULL,
    operation TEXT    NOT NULL,
    entity    TEXT    NOT NULL,
    status    TEXT    NOT NULL,
    detail    TEXT    NOT NULL
);

CREATE INDEX IF NOT EXISTS activity_log_time_id ON activity_log(time DESC, id DESC);

-- Shared access policies. scope is the normalized path of a queue or
-- topic, or "" for the namespace. rights is a bit set: 1 Listen, 2 Send,
-- 4 Manage.
CREATE TABLE IF NOT EXISTS auth_policies (
    scope         TEXT    NOT NULL,
    name          TEXT    NOT NULL,
    rights        INTEGER NOT NULL,
    primary_key   TEXT    NOT NULL,
    secondary_key TEXT    NOT NULL,
    PRIMARY KEY (scope, name)
) WITHOUT ROWID;

-- Role assignments of Entra ID principals: role is a Service Bus data
-- role, scope an entity path or "" for the namespace.
CREATE TABLE IF NOT EXISTS role_assignments (
    id        INTEGER PRIMARY KEY,
    principal TEXT NOT NULL,
    role      TEXT NOT NULL,
    scope     TEXT NOT NULL,
    UNIQUE (principal, role, scope)
);

-- Geo-DR aliases of the namespaces of one server, kept in the default
-- namespace's database so that a failover survives a restart.
CREATE TABLE IF NOT EXISTS geodr_aliases (
    alias        TEXT PRIMARY KEY,
    primary_ns   TEXT    NOT NULL,
    secondary_ns TEXT    NOT NULL,
    paired       INTEGER NOT NULL
) WITHOUT ROWID;

-- Namespace settings that are not entities: tags, locks and encryption,
-- each a JSON document under its key.
CREATE TABLE IF NOT EXISTS settings (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
) WITHOUT ROWID;
