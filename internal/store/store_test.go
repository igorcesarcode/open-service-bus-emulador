package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/google/go-cmp/cmp"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func openStores(t *testing.T) map[string]*Store {
	t.Helper()
	ctx := context.Background()
	out := map[string]*Store{}
	for name, path := range map[string]string{
		"memory": Memory,
		"file":   filepath.Join(t.TempDir(), "osb.db"),
	} {
		s, err := Open(ctx, path)
		if err != nil {
			t.Fatalf("Open(%s) error: %v", name, err)
		}
		t.Cleanup(func() { s.Close() })
		out[name] = s
	}
	return out
}

func TestMessageLifecycle(t *testing.T) {
	for name, s := range openStores(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			q := &Entity{Kind: "queue", Path: "orders", Name: "Orders", Props: []byte("{}")}
			err := s.Write(ctx, func(tx *Tx) error {
				if err := tx.InsertEntity(q); err != nil {
					return err
				}
				first, err := tx.AllocSequence(q.ID, 3)
				if err != nil {
					return err
				}
				if first != 1 {
					t.Errorf("AllocSequence() first = %d, want 1", first)
				}
				for i := range 3 {
					m := &Message{EntityID: q.ID, Seq: first + int64(i), EnqueuedAt: 10, VisibleAt: 10, Payload: []byte{byte(i)}}
					if i == 1 {
						m.SessionID = "s1"
					}
					if i == 2 {
						m.State, m.VisibleAt = StateScheduled, 500
					}
					if err := tx.InsertMessage(m); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				t.Fatalf("Write() error: %v", err)
			}

			err = s.Write(ctx, func(tx *Tx) error {
				avail, err := tx.Available(AvailableQuery{EntityID: q.ID, Now: 100, Limit: 10})
				if err != nil {
					return err
				}
				if len(avail) != 2 || avail[0].Seq != 1 || avail[1].Seq != 2 {
					t.Errorf("Available() = %d messages, want seq 1 and 2", len(avail))
				}
				avail[0].LockToken = []byte("token-0123456789")
				avail[0].LockedUntil = 200
				if err := tx.UpdateMessage(avail[0]); err != nil {
					return err
				}
				avail, err = tx.Available(AvailableQuery{EntityID: q.ID, Now: 100, Limit: 10})
				if err != nil {
					return err
				}
				if len(avail) != 1 || avail[0].SessionID != "s1" {
					t.Errorf("Available() after lock = %v, want only the session message", avail)
				}
				session, err := tx.Available(AvailableQuery{EntityID: q.ID, Now: 100, Limit: 10, Session: "s1", HasSession: true})
				if err != nil {
					return err
				}
				if len(session) != 1 {
					t.Errorf("Available(session s1) = %d messages, want 1", len(session))
				}
				next, err := tx.NextTimer(100)
				if err != nil {
					return err
				}
				if next != 200 {
					t.Errorf("NextTimer(100) = %d, want 200 (the lock)", next)
				}
				m, err := tx.MessageByLock([]byte("token-0123456789"))
				if err != nil {
					return err
				}
				if m.Seq != 1 {
					t.Errorf("MessageByLock() seq = %d, want 1", m.Seq)
				}
				if _, err := tx.MessageByLock([]byte("missing")); !errors.Is(err, ErrNotFound) {
					t.Errorf("MessageByLock(missing) error = %v, want ErrNotFound", err)
				}
				due, err := tx.DueScheduled(600, 10)
				if err != nil {
					return err
				}
				if len(due) != 1 || due[0].Seq != 3 {
					t.Errorf("DueScheduled(600) = %v, want seq 3", due)
				}
				c, err := tx.CountMessages(q.ID)
				if err != nil {
					return err
				}
				if c.Active != 2 || c.Scheduled != 1 {
					t.Errorf("CountMessages() = %+v, want 2 active and 1 scheduled", c)
				}
				return nil
			})
			if err != nil {
				t.Fatalf("Write() error: %v", err)
			}
		})
	}
}

func TestDeleteEntityCascades(t *testing.T) {
	s := openStores(t)["file"]
	ctx := context.Background()
	err := s.Write(ctx, func(tx *Tx) error {
		topic := &Entity{Kind: "topic", Path: "t", Name: "t", Props: []byte("{}")}
		if err := tx.InsertEntity(topic); err != nil {
			return err
		}
		sub := &Entity{Kind: "subscription", Path: "t/subscriptions/s", Name: "s", ParentID: topic.ID, Props: []byte("{}")}
		if err := tx.InsertEntity(sub); err != nil {
			return err
		}
		if err := tx.InsertMessage(&Message{EntityID: sub.ID, Seq: 1, Payload: []byte{1}}); err != nil {
			return err
		}
		if err := tx.InsertRule(&Rule{SubscriptionID: sub.ID, Name: "$Default", Props: []byte("{}")}); err != nil {
			return err
		}
		return tx.DeleteEntity(topic.ID)
	})
	if err != nil {
		t.Fatalf("Write() error: %v", err)
	}
	err = s.Read(ctx, func(tx *Tx) error {
		es, err := tx.Entities()
		if err != nil {
			return err
		}
		rules, err := tx.Rules()
		if err != nil {
			return err
		}
		if len(es) != 0 || len(rules) != 0 {
			t.Errorf("after deleting the topic: %d entities, %d rules remain, want none", len(es), len(rules))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Read() error: %v", err)
	}
}

func TestReopenKeepsData(t *testing.T) {
	path := filepath.Join(t.TempDir(), "osb.db")
	ctx := context.Background()
	s, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("Open() error: %v", err)
	}
	if err := s.Write(ctx, func(tx *Tx) error {
		return tx.InsertEntity(&Entity{Kind: "queue", Path: "q", Name: "q", Props: []byte("{}")})
	}); err != nil {
		t.Fatalf("Write() error: %v", err)
	}
	s.Close()

	s, err = Open(ctx, path)
	if err != nil {
		t.Fatalf("reopen error: %v", err)
	}
	defer s.Close()
	err = s.Read(ctx, func(tx *Tx) error {
		es, err := tx.Entities()
		if len(es) != 1 {
			t.Errorf("Entities() after reopen = %d, want 1", len(es))
		}
		return err
	})
	if err != nil {
		t.Fatalf("Read() error: %v", err)
	}
}

func TestOpenPathWithURICharacters(t *testing.T) {
	name := "odd ?#% name.db"
	if runtime.GOOS == "windows" {
		name = "odd #% name.db" // a file name cannot hold "?" there
	}
	path := filepath.Join(t.TempDir(), name)
	s, err := Open(context.Background(), path)
	if err != nil {
		t.Fatalf("Open(%q) error: %v", path, err)
	}
	defer s.Close()
	if err := s.Write(context.Background(), func(tx *Tx) error {
		return tx.InsertEntity(&Entity{Kind: "queue", Path: "q", Name: "q", Props: []byte("{}")})
	}); err != nil {
		t.Fatalf("Write() error: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Errorf("database not created at %q: %v", path, err)
	}
}

func TestEntitySizes(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "sizes.db")
	st, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	var (
		e  = &Entity{Kind: "queue", Path: "q", Name: "q", Props: []byte("{}")}
		m1 = &Message{Seq: 1, Payload: make([]byte, 100)}
		m2 = &Message{Seq: 2, Payload: make([]byte, 50)}
	)
	size := func(st *Store) int64 {
		var n int64
		if err := st.Read(ctx, func(tx *Tx) error {
			var err error
			n, err = tx.EntitySize(e.ID)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return n
	}
	err = st.Write(ctx, func(tx *Tx) error {
		if err := tx.InsertEntity(e); err != nil {
			return err
		}
		m1.EntityID, m2.EntityID = e.ID, e.ID
		if err := tx.InsertMessage(m1); err != nil {
			return err
		}
		return tx.InsertMessage(m2)
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := size(st); got != 150 {
		t.Errorf("size after inserts = %d, want 150", got)
	}
	err = st.Write(ctx, func(tx *Tx) error {
		m1.Payload = make([]byte, 30)
		m1.LockedUntil = 5 // An update that only locks keeps the total.
		if err := tx.UpdateMessage(m1); err != nil {
			return err
		}
		return tx.DeleteMessage(m2.ID)
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := size(st); got != 30 {
		t.Errorf("size after update and delete = %d, want 30", got)
	}
	// Totals are recomputed from stored messages when the store opens.
	st.cache.mu.Lock()
	if es := st.cache.stats[e.ID]; es != nil {
		es.sizeBytes[0] = 999
	}
	st.cache.mu.Unlock()
	st.Close()
	st, err = Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if got := size(st); got != 30 {
		t.Errorf("size after reopening = %d, want the recomputed 30", got)
	}
	if err := st.Write(ctx, func(tx *Tx) error { return tx.InsertMessage(&Message{EntityID: 9999, Payload: []byte("x")}) }); !errors.Is(err, ErrEntityGone) {
		t.Errorf("InsertMessage(deleted entity) error = %v, want ErrEntityGone", err)
	}
}

func TestRecordMessageID(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, Memory)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	e := &Entity{Kind: "queue", Path: "q", Name: "q", Props: []byte("{}")}
	err = st.Write(ctx, func(tx *Tx) error {
		if err := tx.InsertEntity(e); err != nil {
			return err
		}
		for _, tt := range []struct {
			now, since int64
			want       bool
		}{
			{now: 100, since: 0, want: false},   // First sight.
			{now: 150, since: 50, want: true},   // Within the window.
			{now: 250, since: 150, want: false}, // Window passed: recorded again.
			{now: 300, since: 200, want: true},
		} {
			dup, err := tx.RecordMessageID(e.ID, "m", tt.now, tt.since)
			if err != nil {
				return err
			}
			if dup != tt.want {
				t.Errorf("RecordMessageID(now %d) = %v, want %v", tt.now, dup, tt.want)
			}
		}
		_, err = tx.PurgeMessageIDs(e.ID, 300, 10)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestOpenMigratesOldMessagesTable checks that a database created before
// messages had origin_seq gets the column.
func TestOpenMigratesOldMessagesTable(t *testing.T) {
	ctx := context.Background()
	path := t.TempDir() + "/old.db"
	old, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = old.Exec(`CREATE TABLE entities (id INTEGER PRIMARY KEY, kind TEXT NOT NULL, path TEXT NOT NULL UNIQUE, name TEXT NOT NULL,
			parent_id INTEGER, props TEXT NOT NULL, next_seq INTEGER NOT NULL DEFAULT 1, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, accessed_at INTEGER NOT NULL);
		CREATE TABLE messages (id INTEGER PRIMARY KEY, entity_id INTEGER NOT NULL, subqueue INTEGER NOT NULL DEFAULT 0, seq INTEGER NOT NULL,
			state INTEGER NOT NULL DEFAULT 0, session_id TEXT, message_id TEXT, enqueued_at INTEGER NOT NULL, visible_at INTEGER NOT NULL,
			expires_at INTEGER NOT NULL DEFAULT 0, delivery_count INTEGER NOT NULL DEFAULT 0, lock_token BLOB, locked_until INTEGER NOT NULL DEFAULT 0,
			dead_letter_source TEXT, payload BLOB NOT NULL);`)
	if err != nil {
		t.Fatal(err)
	}
	old.Close()

	st, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("Open() on an old database error: %v", err)
	}
	defer st.Close()
	// Opening again finds the column and changes nothing.
	st2, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("second Open() error: %v", err)
	}
	st2.Close()
	err = st.Write(ctx, func(tx *Tx) error {
		e := &Entity{Kind: "queue", Path: "q", Name: "q", Props: []byte("{}")}
		if err := tx.InsertEntity(e); err != nil {
			return err
		}
		return tx.InsertMessage(&Message{EntityID: e.ID, Seq: 1, State: StateScheduled, OriginSeq: 7, Payload: []byte("x")})
	})
	if err != nil {
		t.Fatalf("writing after the migration: %v", err)
	}
	st.Read(ctx, func(tx *Tx) error {
		rows, err := tx.ScheduledBySeq(1, []int64{7})
		if err != nil || len(rows) != 1 {
			t.Errorf("ScheduledBySeq(origin 7) = %d, %v; want the copy", len(rows), err)
		}
		return nil
	})
}

func TestReplicationReplaysAndCopies(t *testing.T) {
	ctx := context.Background()
	primary, _ := Open(ctx, Memory)
	defer primary.Close()
	replica, _ := Open(ctx, Memory)
	defer replica.Close()

	// A copy carries what the primary has, then statements keep it equal.
	var q *Entity
	err := primary.Write(ctx, func(tx *Tx) error {
		q = &Entity{Kind: "queue", Path: "q", Name: "q", Props: []byte("{}")}
		if err := tx.InsertEntity(q); err != nil {
			return err
		}
		return tx.InsertMessage(&Message{EntityID: q.ID, Seq: 1, Payload: []byte("first")})
	})
	if err != nil {
		t.Fatal(err)
	}
	var batches [][]Stmt
	if err := primary.CopyTo(ctx, replica, func() {
		primary.SetReplicator(func(_ context.Context, stmts []Stmt) error {
			batches = append(batches, stmts)
			return replica.ApplyBatch(ctx, stmts)
		})
	}); err != nil {
		t.Fatalf("CopyTo() error: %v", err)
	}
	size := func(s *Store) (n int64) {
		s.Read(ctx, func(tx *Tx) error { n, _ = tx.EntitySize(q.ID); return nil })
		return
	}
	if size(replica) != 5 {
		t.Fatalf("the copy's entity size = %d, want 5 (recomputed)", size(replica))
	}
	for i := 0; i < 3; i++ {
		err := primary.Write(ctx, func(tx *Tx) error {
			seq, err := tx.AllocSequence(q.ID, 1)
			if err != nil {
				return err
			}
			return tx.InsertMessage(&Message{EntityID: q.ID, Seq: seq, Payload: []byte("more")})
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	// A rolled back transaction replicates nothing.
	primary.Write(ctx, func(tx *Tx) error {
		tx.InsertMessage(&Message{EntityID: q.ID, Seq: 99, Payload: []byte("rolled back")})
		return context.Canceled
	})
	if len(batches) != 3 {
		t.Errorf("batches = %d, want 3", len(batches))
	}
	same := func(s *Store) (counts Counts, next int64) {
		s.Read(ctx, func(tx *Tx) error {
			counts, _ = tx.CountMessages(q.ID)
			next, _ = tx.AllocSequenceNext(q.ID)
			return nil
		})
		return
	}
	pc, pn := same(primary)
	rc, rn := same(replica)
	if pc != rc || pn != rn || pc.Active != 4 {
		t.Errorf("primary %+v next %d, replica %+v next %d; want equal, with 4 active", pc, pn, rc, rn)
	}
	if size(replica) != size(primary) {
		t.Errorf("sizes: primary %d, replica %d", size(primary), size(replica))
	}

	// A gate refuses writes, and nothing is written.
	primary.SetGate(func() error { return ErrThrottled })
	if err := primary.Write(ctx, func(tx *Tx) error { t.Error("a gated write ran"); return nil }); !errors.Is(err, ErrThrottled) {
		t.Errorf("gated Write() error = %v, want ErrThrottled", err)
	}
	primary.SetGate(nil)
}

// TestSoloWritesCommitAlone checks that writes marked WithSolo are never
// grouped, while the others may be: the replicator sees one call per commit.
func TestSoloWritesCommitAlone(t *testing.T) {
	ctx := context.Background()
	s, err := Open(ctx, filepath.Join(t.TempDir(), "osb.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var mu sync.Mutex
	commits := 0
	s.SetReplicator(func(_ context.Context, stmts []Stmt) error {
		mu.Lock()
		commits++
		mu.Unlock()
		return nil
	})
	run := func(ctx context.Context, n int) int {
		mu.Lock()
		commits = 0
		mu.Unlock()
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				err := s.Write(ctx, func(tx *Tx) error { return tx.SetSetting("k", "v") })
				if err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		mu.Lock()
		defer mu.Unlock()
		return commits
	}
	if got := run(WithSolo(ctx), 40); got != 40 {
		t.Errorf("40 solo writes made %d commits, want 40", got)
	}
	if got := run(ctx, 40); got > 40 || got < 1 {
		t.Errorf("40 writes made %d commits", got)
	}
}

func TestNarrowUpdatesAndCounts(t *testing.T) {
	for name, s := range openStores(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			q := &Entity{Kind: "queue", Path: "q", Name: "Q", Props: []byte("{}")}
			var ms []*Message
			err := s.Write(ctx, func(tx *Tx) error {
				if err := tx.InsertEntity(q); err != nil {
					return err
				}
				for i, state := range []int{StateActive, StateActive, StateDeferred, StateScheduled} {
					m := &Message{EntityID: q.ID, Seq: int64(i + 1), State: state, EnqueuedAt: 1, VisibleAt: 1, Payload: []byte("abcd")}
					if err := tx.InsertMessage(m); err != nil {
						return err
					}
					ms = append(ms, m)
				}
				dl := &Message{EntityID: q.ID, Subqueue: SubqueueDeadLetter, Seq: 9, EnqueuedAt: 1, VisibleAt: 1, Payload: []byte("ab")}
				return tx.InsertMessage(dl)
			})
			if err != nil {
				t.Fatal(err)
			}
			err = s.Write(ctx, func(tx *Tx) error {
				c, err := tx.CountMessages(q.ID)
				if err != nil {
					return err
				}
				if want := (Counts{Active: 2, DeadLetter: 1, Scheduled: 1, Deferred: 1, SizeBytes: 18}); c != want {
					t.Errorf("CountMessages() = %+v, want %+v", c, want)
				}
				m := ms[0]
				m.DeliveryCount, m.LockToken, m.LockedUntil = 1, []byte("tok"), 500
				if err := tx.LockMessage(m); err != nil {
					return err
				}
				got, err := tx.MessageByLock([]byte("tok"))
				if err != nil || got.ID != m.ID || got.DeliveryCount != 1 || got.LockedUntil != 500 || string(got.Payload) != "abcd" {
					t.Errorf("after LockMessage: %+v, %v", got, err)
				}
				got.LockedUntil = 900
				if err := tx.RenewMessageLock(got); err != nil {
					return err
				}
				got.LockToken, got.LockedUntil, got.DeliveryCount = nil, 0, 0
				if err := tx.UnlockMessage(got); err != nil {
					return err
				}
				if _, err := tx.MessageByLock([]byte("tok")); !errors.Is(err, ErrNotFound) {
					t.Errorf("MessageByLock after UnlockMessage = %v, want ErrNotFound", err)
				}
				ms[3].State = StateActive
				if err := tx.ActivateMessage(ms[3]); err != nil {
					return err
				}
				avail, err := tx.Available(AvailableQuery{EntityID: q.ID, Now: 10, Limit: 10})
				if err != nil {
					return err
				}
				if len(avail) != 3 || avail[0].LockedUntil != 0 || avail[0].DeliveryCount != 0 {
					t.Errorf("Available() = %d messages, first %+v; want 3 unlocked", len(avail), avail[0])
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestHotQueriesUseIndexes guards the plans of the queries that run per
// message or per timer run, so a change to them does not bring back scans or
// temp B-trees on hot paths.
func TestHotQueriesUseIndexes(t *testing.T) {
	s := openStores(t)["memory"]
	ctx := context.Background()
	for _, tc := range []struct {
		name, query, want string
		args              []any
		forbidTempBTree   bool
	}{
		{"peek", stmtSQL[stmtPeek], "messages_entity_subqueue_seq", []any{1, 1, 0, 10}, true},
		{"peek session", stmtSQL[stmtPeekSession], "messages_by_session", []any{1, 0, "x", 0, 10}, true},
		{"ready", stmtSQL[stmtAvailableReady], "messages_ready", []any{1, 0, 5, 5, 10}, true},
		{"ready in a session", stmtSQL[stmtAvailableReadySession], "messages_session_ready", []any{1, 0, "x", 5, 5, 10}, true},
		{"lapsed locks", stmtSQL[stmtAvailableLapsed], "messages_locked", []any{1, 0, 5, 5, 10}, false},
		{"has available", stmtSQL[stmtHasAvailable], "messages_ready", []any{1, 0, 5, 5}, true},
		{"has available session", stmtSQL[stmtHasAvailableSession], "messages_session_ready", []any{1, 0, "x", 5, 5}, true},
		{"lock lookup", stmtSQL[stmtMessageHeaderByLock], "messages_lock", []any{[]byte("tok")}, true},
		{"session unlock", stmtSQL[stmtUnlockSessionMsgs], "messages_session_locked", []any{1, "x"}, true},
		{"session renew locks", stmtSQL[stmtSetSessionMsgLocks], "messages_session_locked", []any{10, 1, "x", 5}, true},
		{"next session head", stmtSQL[stmtNextSessionHead], "messages_ready", []any{1, 0, 5, 5}, true},
		{"next session skip locked", stmtSQL[stmtNextSessionSkipLocked], "messages_session_ready", []any{1, 0, 1, 0, 1, 0, 5, 5, 1, 5}, false},
		{"scheduled by seq", `SELECT id FROM messages WHERE id IN (
			SELECT id FROM messages WHERE entity_id = +1 AND state = 2 AND seq IN (1, 2)
			UNION
			SELECT id FROM messages WHERE entity_id = +1 AND state = 2 AND origin_seq > 0 AND origin_seq IN (1, 2)
		) AND subqueue = 0 ORDER BY seq`, "messages_scheduled_seq", nil, false},
		{"delete oldest", stmtSQL[stmtSelectOldest], "messages_entity_subqueue_seq", []any{1, 0, 5, 5, 10}, true},
		{"delete oldest session", stmtSQL[stmtSelectOldestSession], "messages_by_session", []any{1, 0, "x", 5, 5, 10}, true},
		{"purge duplicates", stmtSQL[stmtSelectPurgeDuplicates], "duplicates_seen", []any{1, 5, 10}, true},
		{"session timers", stmtSQL[stmtLockLapsedEntities], "sessions_locked", []any{1, 9, 1, 9}, false},
		{"release lapsed select", stmtSQL[stmtSelectLapsedLocks], "COVERING INDEX messages_locked", []any{5, 10}, false},
		{"timer probe", stmtSQL[stmtTimerProbe], "messages_scheduled", []any{5, 1, 5}, true},
		{"activity entries", `SELECT id, time, actor, operation, entity, status, detail FROM activity_log WHERE time >= 5 ORDER BY time DESC, id DESC LIMIT +10`, "activity_log_time_id", nil, true},
	} {
		rows, err := s.wconn.conn.QueryContext(ctx, "EXPLAIN QUERY PLAN "+tc.query, tc.args...)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		var plan string
		for rows.Next() {
			var id, parent, unused int
			var detail string
			if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
				t.Fatal(err)
			}
			plan += detail + "\n"
		}
		rows.Close()
		if !strings.Contains(plan, tc.want) {
			t.Errorf("%s plan:\n%s\nwant %q", tc.name, plan, tc.want)
		}
		for _, bad := range []string{"SCAN messages", "SCAN sessions", "SCAN duplicates", "SCAN activity_log"} {
			if strings.Contains(plan, bad) {
				t.Errorf("%s plan has table scan (%s):\n%s", tc.name, bad, plan)
			}
		}
		if tc.forbidTempBTree && strings.Contains(plan, "TEMP B-TREE") {
			t.Errorf("%s plan uses unexpected TEMP B-TREE:\n%s", tc.name, plan)
		}
	}
	for _, removed := range []string{"messages_seq", "messages_session", "messages_order", "entity_sizes", "entity_counts"} {
		var n int
		if err := s.wconn.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE name = ?`, removed).Scan(&n); err != nil || n != 0 {
			t.Errorf("%s exists (%d, %v); it was replaced/removed", removed, n, err)
		}
	}
}

func TestAvailableSkipsLockedHeadAndFindsLapsedLocks(t *testing.T) {
	for name, s := range openStores(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			q := &Entity{Kind: "queue", Path: "q", Name: "Q", Props: []byte("{}")}
			err := s.Write(ctx, func(tx *Tx) error {
				if err := tx.InsertEntity(q); err != nil {
					return err
				}
				// seq 1-3 locked (1 lapsed at now=100), 4-6 free.
				for i := int64(1); i <= 6; i++ {
					m := &Message{EntityID: q.ID, Seq: i, EnqueuedAt: 1, VisibleAt: 1, Payload: []byte("x")}
					if i <= 3 {
						m.LockToken = []byte{byte(i)}
						m.LockedUntil = 1000
					}
					if i == 1 {
						m.LockedUntil = 50
					}
					if err := tx.InsertMessage(m); err != nil {
						return err
					}
				}
				got, err := tx.Available(AvailableQuery{EntityID: q.ID, Now: 100, Limit: 3})
				if err != nil {
					return err
				}
				if seqs := seqsOf(got); len(got) != 3 || seqs[0] != 1 || seqs[1] != 4 || seqs[2] != 5 {
					t.Errorf("Available() sequences = %v, want [1 4 5]", seqs)
				}
				has, err := tx.HasLapsedLocks(100)
				if err != nil || !has {
					t.Errorf("HasLapsedLocks() = %v, %v; want true", has, err)
				}
				ents, n, err := tx.ReleaseLapsedLocks(100, 10)
				if err != nil || n != 1 || len(ents) != 1 || ents[0] != q.ID {
					t.Errorf("ReleaseLapsedLocks() = %v, %d, %v; want [%d], 1", ents, n, err, q.ID)
				}
				if has, _ := tx.HasLapsedLocks(100); has {
					t.Error("a lapsed lock is left after ReleaseLapsedLocks")
				}
				got, err = tx.Available(AvailableQuery{EntityID: q.ID, Now: 100, Limit: 10})
				if err != nil {
					return err
				}
				if seqs := seqsOf(got); len(got) != 4 || seqs[0] != 1 || seqs[1] != 4 {
					t.Errorf("Available() after release = %v, want [1 4 5 6]", seqs)
				}
				if got[0].LockToken != nil || got[0].LockedUntil != 0 {
					t.Errorf("released message still has a lock: %+v", got[0])
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func seqsOf(ms []*Message) []int64 {
	var out []int64
	for _, m := range ms {
		out = append(out, m.Seq)
	}
	return out
}

// BenchmarkAvailableLockedHead shows that the cost of Available does not
// grow with the messages locked at the head of the queue.
func BenchmarkAvailableLockedHead(b *testing.B) {
	for _, locked := range []int{0, 2000, 20000} {
		b.Run(fmt.Sprint(locked), func(b *testing.B) {
			ctx := context.Background()
			s, err := Open(ctx, Memory)
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			q := &Entity{Kind: "queue", Path: "q", Name: "Q", Props: []byte("{}")}
			err = s.Write(ctx, func(tx *Tx) error {
				if err := tx.InsertEntity(q); err != nil {
					return err
				}
				for i := 1; i <= locked+100; i++ {
					m := &Message{EntityID: q.ID, Seq: int64(i), EnqueuedAt: 1, VisibleAt: 1, Payload: []byte("x")}
					if i <= locked {
						m.LockToken = []byte(fmt.Sprint(i))
						m.LockedUntil = 1 << 40
					}
					if err := tx.InsertMessage(m); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for range b.N {
				err := s.Read(ctx, func(tx *Tx) error {
					_, err := tx.Available(AvailableQuery{EntityID: q.ID, Now: 100, Limit: 10})
					return err
				})
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestMessageHeaderByLockSkipsPayload(t *testing.T) {
	s := openStores(t)["memory"]
	ctx := context.Background()
	q := &Entity{Kind: "queue", Path: "q", Name: "Q", Props: []byte("{}")}
	err := s.Write(ctx, func(tx *Tx) error {
		if err := tx.InsertEntity(q); err != nil {
			return err
		}
		m := &Message{EntityID: q.ID, Seq: 7, EnqueuedAt: 1, VisibleAt: 1, LockToken: []byte("tok"), LockedUntil: 9, DeliveryCount: 2, Payload: []byte("body")}
		if err := tx.InsertMessage(m); err != nil {
			return err
		}
		full, err := tx.MessageByLock([]byte("tok"))
		if err != nil {
			return err
		}
		head, err := tx.MessageHeaderByLock([]byte("tok"))
		if err != nil {
			return err
		}
		if head.Payload != nil || string(full.Payload) != "body" {
			t.Errorf("payloads: header %q, full %q", head.Payload, full.Payload)
		}
		head.Payload = full.Payload
		if diff := cmp.Diff(full, head); diff != "" {
			t.Errorf("header differs from the full message (-full +header):\n%s", diff)
		}
		if _, err := tx.MessageHeaderByLock([]byte("none")); !errors.Is(err, ErrNotFound) {
			t.Errorf("MessageHeaderByLock(unknown) = %v, want ErrNotFound", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestPurgeMessageIDsInBatches(t *testing.T) {
	s := openStores(t)["memory"]
	ctx := context.Background()
	e := &Entity{Kind: "queue", Path: "q", Name: "Q", Props: []byte("{}")}
	err := s.Write(ctx, func(tx *Tx) error {
		if err := tx.InsertEntity(e); err != nil {
			return err
		}
		for i := range 25 {
			if _, err := tx.RecordMessageID(e.ID, fmt.Sprint("id", i), int64(i), -1); err != nil {
				return err
			}
		}
		var sizes []int
		for {
			n, err := tx.PurgeMessageIDs(e.ID, 19, 8) // ids 0 to 19 are old
			if err != nil {
				return err
			}
			sizes = append(sizes, n)
			if n < 8 {
				break
			}
		}
		if fmt.Sprint(sizes) != "[8 8 4]" {
			t.Errorf("batches = %v, want [8 8 4]", sizes)
		}
		// The newest ids are still known.
		if dup, err := tx.RecordMessageID(e.ID, "id24", 100, 0); err != nil || !dup {
			t.Errorf("RecordMessageID(id24) = %v, %v; want a duplicate", dup, err)
		}
		if dup, err := tx.RecordMessageID(e.ID, "id3", 100, 0); err != nil || dup {
			t.Errorf("RecordMessageID(purged id3) = %v, %v; want a new id", dup, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// scanCounts counts by reading every message, which is what CountMessages did
// before the counts were kept by triggers.
func scanCounts(tx *Tx, entityID int64) (map[[2]int64]int64, error) {
	h, err := tx.ensureConn()
	if err != nil {
		return nil, err
	}
	if err := h.ensureOpen(); err != nil {
		return nil, err
	}
	rows, err := h.conn.QueryContext(bgCtx, `SELECT subqueue, state, COUNT(*) FROM messages WHERE entity_id = ? GROUP BY subqueue, state`, entityID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[[2]int64]int64{}
	for rows.Next() {
		var sq, st, n int64
		if err := rows.Scan(&sq, &st, &n); err != nil {
			return nil, err
		}
		out[[2]int64{sq, st}] = n
	}
	return out, rows.Err()
}

func TestEntityCountsFollowMessages(t *testing.T) {
	for name, s := range openStores(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			a := &Entity{Kind: "queue", Path: "a", Name: "A", Props: []byte("{}")}
			b := &Entity{Kind: "queue", Path: "b", Name: "B", Props: []byte("{}")}
			var ms []*Message
			check := func(step string) {
				t.Helper()
				err := s.Read(ctx, func(tx *Tx) error {
					for _, e := range []*Entity{a, b} {
						want, err := scanCounts(tx, e.ID)
						if err != nil {
							return err
						}
						c, err := tx.CountMessages(e.ID)
						if err != nil {
							return err
						}
						got := Counts{}
						got.Active, got.DeadLetter = want[[2]int64{SubqueueActive, StateActive}], want[[2]int64{SubqueueDeadLetter, StateActive}]
						got.Scheduled, got.Deferred = want[[2]int64{SubqueueActive, StateScheduled}], want[[2]int64{SubqueueActive, StateDeferred}]
						got.TransferDeadLetter = want[[2]int64{SubqueueTransferDLQ, StateActive}]
						got.SizeBytes = c.SizeBytes
						if c != got {
							t.Errorf("%s: %s: CountMessages() = %+v, scan says %+v", step, e.Path, c, got)
						}
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			write := func(f func(tx *Tx) error) {
				t.Helper()
				if err := s.Write(ctx, f); err != nil {
					t.Fatal(err)
				}
			}
			write(func(tx *Tx) error {
				if err := tx.InsertEntity(a); err != nil {
					return err
				}
				if err := tx.InsertEntity(b); err != nil {
					return err
				}
				for i := 1; i <= 12; i++ {
					m := &Message{EntityID: a.ID, Seq: int64(i), EnqueuedAt: 1, VisibleAt: 1, Payload: []byte("xy")}
					if err := tx.InsertMessage(m); err != nil {
						return err
					}
					ms = append(ms, m)
				}
				return nil
			})
			check("insert")
			write(func(tx *Tx) error { // state changes, a dead letter, a move to another entity
				ms[0].State = StateDeferred
				ms[1].State = StateScheduled
				ms[2].Subqueue = SubqueueDeadLetter
				ms[3].EntityID = b.ID
				for _, m := range ms[:4] {
					if err := tx.UpdateMessage(m); err != nil {
						return err
					}
				}
				return nil
			})
			check("update")
			write(func(tx *Tx) error { // updates that touch neither group nor entity
				for _, m := range ms[4:8] {
					m.DeliveryCount++
					m.Payload = []byte("longer payload")
					if err := tx.UpdateMessage(m); err != nil {
						return err
					}
				}
				return nil
			})
			check("same group")
			write(func(tx *Tx) error {
				if err := tx.DeleteMessage(ms[5].ID); err != nil {
					return err
				}
				_, err := tx.DeleteOldest(a.ID, SubqueueDeadLetter, 100, 100, 10, "")
				return err
			})
			check("delete")
			// A rolled back write changes nothing.
			s.Write(ctx, func(tx *Tx) error {
				tx.DeleteOldest(a.ID, SubqueueActive, 100, 100, 100, "")
				return context.Canceled
			})
			check("rollback")
		})
	}
}

// BenchmarkCountMessages shows that counting does not grow with the messages
// in the queue.
func BenchmarkCountMessages(b *testing.B) {
	for _, n := range []int{1000, 20000, 200000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			ctx := context.Background()
			s, err := Open(ctx, Memory)
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			q := &Entity{Kind: "queue", Path: "q", Name: "Q", Props: []byte("{}")}
			err = s.Write(ctx, func(tx *Tx) error {
				if err := tx.InsertEntity(q); err != nil {
					return err
				}
				for i := 1; i <= n; i++ {
					if err := tx.InsertMessage(&Message{EntityID: q.ID, Seq: int64(i), EnqueuedAt: 1, VisibleAt: 1, Payload: []byte("x")}); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for range b.N {
				if err := s.Read(ctx, func(tx *Tx) error { _, err := tx.CountMessages(q.ID); return err }); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkInsertDeleteMessage is the write cost of the triggers that keep
// sizes and counts: one insert and one delete per iteration.
func BenchmarkInsertDeleteMessage(b *testing.B) {
	ctx := context.Background()
	s, err := Open(ctx, Memory)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	q := &Entity{Kind: "queue", Path: "q", Name: "Q", Props: []byte("{}")}
	if err := s.Write(ctx, func(tx *Tx) error { return tx.InsertEntity(q) }); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := range b.N {
		err := s.Write(ctx, func(tx *Tx) error {
			m := &Message{EntityID: q.ID, Seq: int64(i + 1), EnqueuedAt: 1, VisibleAt: 1, Payload: []byte("payload")}
			if err := tx.InsertMessage(m); err != nil {
				return err
			}
			return tx.DeleteMessage(m.ID)
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestAfterCommitRunsOnlyOnCommit(t *testing.T) {
	ctx := context.Background()
	s, err := Open(ctx, Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	var ran []string
	if err := s.Write(ctx, func(tx *Tx) error {
		tx.AfterCommit(func() { ran = append(ran, "committed") })
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	failed := errors.New("rolled back")
	if err := s.Write(ctx, func(tx *Tx) error {
		tx.AfterCommit(func() { ran = append(ran, "rolled back") })
		return failed
	}); !errors.Is(err, failed) {
		t.Fatalf("Write() error = %v", err)
	}
	if len(ran) != 1 || ran[0] != "committed" {
		t.Errorf("AfterCommit ran %v, want only [committed]", ran)
	}
}

func TestGroupCommitSavepointRollbackCaches(t *testing.T) {
	for name, s := range openStores(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			q := &Entity{Kind: "queue", Path: "q", Name: "Q", Props: []byte("{}")}
			if err := s.Write(ctx, func(tx *Tx) error { return tx.InsertEntity(q) }); err != nil {
				t.Fatal(err)
			}

			// Hold the active writer briefly so sibling writes queue into one commitGroup.
			entered := make(chan struct{})
			release := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = s.Write(ctx, func(tx *Tx) error {
					close(entered)
					<-release
					return nil
				})
			}()
			<-entered

			// Queue 4 concurrent writes that will share a single commitGroup:
			// 1: succeeds (allocates seq, inserts + locks message)
			// 2: fails after mutating seq, stats, locks, minLocked (savepoint rollback)
			// 3: panics after mutating seq + stats (recovered + savepoint rollback)
			// 4: succeeds (allocates seq, inserts message)
			errs := make([]error, 4)
			var goodTok = []byte("good-token-00001")
			var badTok = []byte("bad--token-00002")
			for idx := range 4 {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					errs[i] = s.Write(ctx, func(tx *Tx) error {
						seq, err := tx.AllocSequence(q.ID, 1)
						if err != nil {
							return err
						}
						m := &Message{EntityID: q.ID, Seq: seq, EnqueuedAt: 10, VisibleAt: 10, Payload: []byte("abcd")}
						if i == 0 {
							m.LockToken = goodTok
							m.LockedUntil = 5000
						}
						if i == 1 {
							m.LockToken = badTok
							m.LockedUntil = 1 // would pollute minLocked if not rolled back
						}
						if err := tx.InsertMessage(m); err != nil {
							return err
						}
						switch i {
						case 1:
							return errors.New("intentional failure")
						case 2:
							panic("intentional panic")
						}
						return nil
					})
				}(idx)
			}
			// Wait until all 4 followers have queued before releasing the leader.
			for {
				s.qmu.Lock()
				n := len(s.queue)
				s.qmu.Unlock()
				if n == 4 {
					break
				}
				runtime.Gosched()
			}
			close(release)
			wg.Wait()

			if errs[0] != nil || errs[3] != nil {
				t.Fatalf("succeeding writes failed: %v, %v", errs[0], errs[3])
			}
			if errs[1] == nil || errs[2] == nil {
				t.Fatalf("failing/panicking writes should fail: %v, %v", errs[1], errs[2])
			}

			// Verify stats, sequences, locks, and minLocked match exact SQL state.
			fc, err := s.FastCounts(q.ID)
			if err != nil {
				t.Fatal(err)
			}
			if fc.Active != 2 || fc.SizeBytes != 8 {
				t.Errorf("FastCounts = %+v, want Active=2 SizeBytes=8", fc)
			}
			err = s.Read(ctx, func(tx *Tx) error {
				c, err := tx.CountMessages(q.ID)
				if err != nil {
					return err
				}
				if c != fc {
					t.Errorf("CountMessages %+v != FastCounts %+v", c, fc)
				}
				want, err := scanCounts(tx, q.ID)
				if err != nil {
					return err
				}
				if want[[2]int64{SubqueueActive, StateActive}] != 2 {
					t.Errorf("SQL count = %v, want 2", want)
				}
				next, err := tx.AllocSequenceNext(q.ID)
				if err != nil {
					return err
				}
				if next != 3 {
					t.Errorf("AllocSequenceNext = %d, want 3 (only 2 committed)", next)
				}
				if _, err := tx.MessageHeaderByLock(goodTok); err != nil {
					t.Errorf("good lock missing: %v", err)
				}
				if _, err := tx.MessageHeaderByLock(badTok); !errors.Is(err, ErrNotFound) {
					t.Errorf("rolled-back lock returned %v, want ErrNotFound", err)
				}
				lapsed, err := tx.HasLapsedLocks(100)
				if err != nil || lapsed {
					t.Errorf("HasLapsedLocks(100) = %v, %v; want false (rolled-back lock must not leak)", lapsed, err)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestLargePayloadOverflowBlobs(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "blobs.db")
	st, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	q := &Entity{Kind: "queue", Path: "q", Name: "Q", Props: []byte("{}")}
	big64 := make([]byte, 64*1024)
	for i := range big64 {
		big64[i] = byte(i%251 + 1)
	}
	big80 := make([]byte, 80*1024)
	for i := range big80 {
		big80[i] = byte((i*7)%251 + 1)
	}
	small := []byte("small-inline")

	var mBig, mSmall *Message
	err = st.Write(ctx, func(tx *Tx) error {
		if err := tx.InsertEntity(q); err != nil {
			return err
		}
		mBig = &Message{EntityID: q.ID, Seq: 1, EnqueuedAt: 1, VisibleAt: 1, Payload: big64}
		mSmall = &Message{EntityID: q.ID, Seq: 2, EnqueuedAt: 1, VisibleAt: 1, Payload: small}
		if err := tx.InsertMessage(mBig); err != nil {
			return err
		}
		return tx.InsertMessage(mSmall)
	})
	if err != nil {
		t.Fatal(err)
	}

	// Verify 1 row in message_blobs (only the >4KB message).
	var blobCount int
	if err := st.wconn.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM message_blobs`).Scan(&blobCount); err != nil || blobCount != 1 {
		t.Fatalf("message_blobs count = %d, %v; want 1", blobCount, err)
	}
	if sz, err := st.FastEntitySize(q.ID); err != nil || sz != int64(len(big64)+len(small)) {
		t.Fatalf("FastEntitySize = %d, %v; want %d", sz, err, len(big64)+len(small))
	}

	// Verify Available, Peek, LockMessage, MessageHeaderByLock, MessageByLock, MessagePayload.
	tok := []byte("blob-tok-0000001")
	err = st.Write(ctx, func(tx *Tx) error {
		avail, err := tx.Available(AvailableQuery{EntityID: q.ID, Now: 10, Limit: 10})
		if err != nil || len(avail) != 2 {
			return fmt.Errorf("Available = %d, %v", len(avail), err)
		}
		if string(avail[0].Payload) != string(big64) || string(avail[1].Payload) != string(small) {
			return fmt.Errorf("Available payload mismatch: len %d, %d", len(avail[0].Payload), len(avail[1].Payload))
		}
		avail[0].LockToken = tok
		avail[0].LockedUntil = 500
		avail[0].DeliveryCount = 1
		if err := tx.LockMessage(avail[0]); err != nil {
			return err
		}
		head, err := tx.MessageHeaderByLock(tok)
		if err != nil || head.Payload != nil || head.ID != mBig.ID {
			return fmt.Errorf("MessageHeaderByLock = %+v, %v", head, err)
		}
		full, err := tx.MessageByLock(tok)
		if err != nil || string(full.Payload) != string(big64) {
			return fmt.Errorf("MessageByLock mismatch: len=%d err=%v", len(full.Payload), err)
		}
		pl, err := tx.MessagePayload(mBig.ID)
		if err != nil || string(pl) != string(big64) {
			return fmt.Errorf("MessagePayload(big) mismatch: len=%d err=%v", len(pl), err)
		}
		pl2, err := tx.MessagePayload(mSmall.ID)
		if err != nil || string(pl2) != string(small) {
			return fmt.Errorf("MessagePayload(small) mismatch: %q err=%v", pl2, err)
		}
		// Transition big -> small (deletes message_blobs row) then small -> 80KB (inserts).
		full.Payload = small
		if err := tx.UpdateMessage(full); err != nil {
			return err
		}
		if sz, _ := tx.EntitySize(q.ID); sz != int64(2*len(small)) {
			return fmt.Errorf("size after big->small = %d, want %d", sz, 2*len(small))
		}
		full.Payload = big80
		return tx.UpdateMessage(full)
	})
	if err != nil {
		t.Fatal(err)
	}

	// Verify CopyTo + ApplyBatch replication parity for large blobs.
	replica, err := Open(ctx, Memory)
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close()
	if err := st.CopyTo(ctx, replica, func() {
		st.SetReplicator(func(_ context.Context, stmts []Stmt) error {
			return replica.ApplyBatch(ctx, stmts)
		})
	}); err != nil {
		t.Fatalf("CopyTo error: %v", err)
	}
	if err := st.Write(ctx, func(tx *Tx) error {
		return tx.InsertMessage(&Message{EntityID: q.ID, Seq: 3, EnqueuedAt: 1, VisibleAt: 1, Payload: big64})
	}); err != nil {
		t.Fatal(err)
	}
	st.SetReplicator(nil)

	wantSize := int64(len(big80) + len(small) + len(big64))
	if rsz, err := replica.FastEntitySize(q.ID); err != nil || rsz != wantSize {
		t.Errorf("replica FastEntitySize = %d, %v; want %d", rsz, err, wantSize)
	}
	replica.Read(ctx, func(tx *Tx) error {
		ps, err := tx.Peek(PeekQuery{EntityID: q.ID, FromSeq: 1, Limit: 10})
		if err != nil || len(ps) != 3 {
			t.Fatalf("replica Peek = %d, %v", len(ps), err)
		}
		if string(ps[0].Payload) != string(big80) || string(ps[1].Payload) != string(small) || string(ps[2].Payload) != string(big64) {
			t.Errorf("replica payload mismatch")
		}
		return nil
	})

	// Close & reopen file DB; verify recomputed size and cascade blob deletion.
	st.Close()
	st, err = Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if sz, err := st.FastEntitySize(q.ID); err != nil || sz != wantSize {
		t.Errorf("reopened FastEntitySize = %d, %v; want %d", sz, err, wantSize)
	}
	if err := st.Write(ctx, func(tx *Tx) error {
		return tx.DeleteMessages([]int64{mBig.ID, mSmall.ID})
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.wconn.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM message_blobs`).Scan(&blobCount); err != nil || blobCount != 1 {
		t.Errorf("message_blobs count after delete = %d, %v; want 1", blobCount, err)
	}
}

func TestWave2BatchAndHelperAPIs(t *testing.T) {
	for name, s := range openStores(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			ref := NewRef(s)
			q := &Entity{Kind: "queue", Path: "q", Name: "Q", Props: []byte("{}")}
			sq := &Entity{Kind: "queue", Path: "sq", Name: "SQ", Props: []byte("{}")}
			if err := s.Write(ctx, func(tx *Tx) error {
				if err := tx.InsertEntity(q); err != nil {
					return err
				}
				return tx.InsertEntity(sq)
			}); err != nil {
				t.Fatal(err)
			}

			// Empty HasAvailable & TimerProbe.
			if has, err := ref.HasAvailable(ctx, AvailableQuery{EntityID: q.ID, Now: 100}); err != nil || has {
				t.Fatalf("empty HasAvailable = %v, %v; want false", has, err)
			}
			if pr, err := ref.TimerProbe(ctx, 100, 0); err != nil || pr.HasDueScheduled || pr.HasExpired || pr.HasLapsedLocks || pr.NextTimer != 0 {
				t.Fatalf("empty TimerProbe = %+v, %v", pr, err)
			}

			// InsertMessages (70 inline + 1 large 8KB + 20 scheduled).
			big8k := make([]byte, 8192)
			err := s.Write(ctx, func(tx *Tx) error {
				first, err := tx.AllocSequence(q.ID, 91)
				if err != nil {
					return err
				}
				ms := make([]*Message, 0, 91)
				for i := range 70 {
					ms = append(ms, &Message{EntityID: q.ID, Seq: first + int64(i), EnqueuedAt: 10, VisibleAt: 10, Payload: []byte("abcde")})
				}
				ms = append(ms, &Message{EntityID: q.ID, Seq: first + 70, EnqueuedAt: 10, VisibleAt: 10, Payload: big8k})
				for i := range 20 {
					ms = append(ms, &Message{EntityID: q.ID, Seq: first + 71 + int64(i), State: StateScheduled, EnqueuedAt: 10, VisibleAt: 500 + int64(i), Payload: []byte("sc")})
				}
				return tx.InsertMessages(ms)
			})
			if err != nil {
				t.Fatal(err)
			}
			fc, err := ref.FastCounts(q.ID)
			if err != nil {
				t.Fatal(err)
			}
			if fc.Active != 71 || fc.Scheduled != 20 || fc.SizeBytes != 70*5+8192+20*2 {
				t.Fatalf("FastCounts after InsertMessages = %+v", fc)
			}
			if has, err := ref.HasAvailable(ctx, AvailableQuery{EntityID: q.ID, Now: 100}); err != nil || !has {
				t.Fatalf("HasAvailable = %v, %v; want true", has, err)
			}

			// LockMessages + CompleteBatch (valid, expired, wrong entity, missing, duplicate).
			var locked []*Message
			err = s.Write(ctx, func(tx *Tx) error {
				var err error
				locked, err = tx.Available(AvailableQuery{EntityID: q.ID, Now: 100, Limit: 20})
				if err != nil {
					return err
				}
				for i, m := range locked {
					m.LockToken = []byte(fmt.Sprintf("btok-%011d", i))
					m.LockedUntil = 1000
					if i == 1 {
						m.LockedUntil = 50 // expired at now=100
					}
					m.DeliveryCount = 1
				}
				return tx.LockMessages(locked)
			})
			if err != nil {
				t.Fatal(err)
			}

			// CompleteBatch with valid[0], expired[1], valid[2], duplicate valid[0], missing, wrong-entity.
			err = s.Write(ctx, func(tx *Tx) error {
				res, err := tx.CompleteBatch(q.ID, SubqueueActive, [][]byte{
					locked[0].LockToken,
					locked[1].LockToken,
					locked[2].LockToken,
					locked[0].LockToken, // duplicate in same batch
					[]byte("missing-tok"),
				}, 100)
				if err != nil {
					return err
				}
				if res[0].Err != nil || res[0].Message == nil || res[0].Message.ID != locked[0].ID {
					t.Errorf("res[0] = %+v, want success", res[0])
				}
				if !errors.Is(res[1].Err, ErrNotFound) || !res[1].Expired {
					t.Errorf("res[1] = %+v, want expired ErrNotFound", res[1])
				}
				if res[2].Err != nil || res[2].Message.ID != locked[2].ID {
					t.Errorf("res[2] = %+v, want success", res[2])
				}
				if !errors.Is(res[3].Err, ErrNotFound) || res[3].Expired {
					t.Errorf("res[3] (dup) = %+v, want ErrNotFound", res[3])
				}
				if !errors.Is(res[4].Err, ErrNotFound) {
					t.Errorf("res[4] (missing) = %+v, want ErrNotFound", res[4])
				}
				// DeferMessage on locked[3].
				return tx.DeferMessage(locked[3].ID)
			})
			if err != nil {
				t.Fatal(err)
			}
			fc, _ = ref.FastCounts(q.ID)
			if fc.Active != 68 || fc.Deferred != 1 {
				t.Errorf("counts after CompleteBatch+Defer = %+v, want Active=68 Deferred=1", fc)
			}

			// DueScheduledHeaders + ActivateMessages.
			err = s.Write(ctx, func(tx *Tx) error {
				hdrs, err := tx.DueScheduledHeaders(600, 50)
				if err != nil || len(hdrs) != 20 {
					return fmt.Errorf("DueScheduledHeaders = %d, %v; want 20", len(hdrs), err)
				}
				ids := make([]int64, len(hdrs))
				for i, h := range hdrs {
					if h.Payload != nil {
						return fmt.Errorf("DueScheduledHeaders loaded payload")
					}
					ids[i] = h.ID
				}
				return tx.ActivateMessages(ids)
			})
			if err != nil {
				t.Fatal(err)
			}
			fc, _ = ref.FastCounts(q.ID)
			if fc.Scheduled != 0 || fc.Active != 88 {
				t.Errorf("counts after ActivateMessages = %+v, want Active=88 Scheduled=0", fc)
			}

			// ReleaseLapsedLocks clears locked[1] (LockedUntil=50), then TimerProbe sees NextTimer=1000.
			err = s.Write(ctx, func(tx *Tx) error {
				ents, n, err := tx.ReleaseLapsedLocks(100, 50)
				if err != nil || n != 1 || len(ents) != 1 || ents[0] != q.ID {
					return fmt.Errorf("ReleaseLapsedLocks = %v, %d, %v", ents, n, err)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			pr, err := ref.TimerProbe(ctx, 100, 90)
			if err != nil {
				t.Fatal(err)
			}
			if pr.HasDueScheduled || pr.HasExpired || pr.HasLapsedLocks || pr.NextTimer != 1000 {
				t.Errorf("TimerProbe = %+v, want NextTimer=1000 and no due work", pr)
			}

			// Test expired-but-locked vs expired-unlocked in TimerProbe & ExpiredHeaders.
			err = s.Write(ctx, func(tx *Tx) error {
				return tx.InsertMessage(&Message{
					EntityID: q.ID, Seq: 500, EnqueuedAt: 10, VisibleAt: 10, ExpiresAt: 80,
					LockToken: []byte("exp-locked-00001"), LockedUntil: 900, Payload: []byte("e"),
				})
			})
			if err != nil {
				t.Fatal(err)
			}
			pr, err = ref.TimerProbe(ctx, 100, 90)
			if err != nil {
				t.Fatal(err)
			}
			if pr.HasExpired || pr.NextTimer != 900 {
				t.Errorf("TimerProbe(expired-locked) = %+v, want HasExpired=false NextTimer=900", pr)
			}
			// Now add an unlocked expired message.
			err = s.Write(ctx, func(tx *Tx) error {
				return tx.InsertMessage(&Message{EntityID: q.ID, Seq: 501, EnqueuedAt: 10, VisibleAt: 10, ExpiresAt: 85, Payload: []byte("u")})
			})
			if err != nil {
				t.Fatal(err)
			}
			pr, err = ref.TimerProbe(ctx, 100, 90)
			if err != nil || !pr.HasExpired {
				t.Errorf("TimerProbe(expired-unlocked) = %+v, %v; want HasExpired=true", pr, err)
			}
			s.Read(ctx, func(tx *Tx) error {
				eh, err := tx.ExpiredHeaders(100, 10)
				if err != nil || len(eh) != 1 || eh[0].Payload != nil || eh[0].Seq != 501 {
					t.Errorf("ExpiredHeaders = %+v, %v", eh, err)
				}
				return nil
			})

			// NextAvailableSession with 200 locked-head messages in s0, skipping to s1!
			err = s.Write(ctx, func(tx *Tx) error {
				ms := make([]*Message, 0, 202)
				for i := range 200 {
					ms = append(ms, &Message{EntityID: sq.ID, Seq: int64(i + 1), SessionID: "s0", EnqueuedAt: 1, VisibleAt: 1, Payload: []byte("x")})
				}
				ms = append(ms, &Message{EntityID: sq.ID, Seq: 201, SessionID: "s1", EnqueuedAt: 1, VisibleAt: 1, Payload: []byte("x")})
				ms = append(ms, &Message{EntityID: sq.ID, Seq: 202, SessionID: "s2", EnqueuedAt: 1, VisibleAt: 1, Payload: []byte("x")})
				if err := tx.InsertMessages(ms); err != nil {
					return err
				}
				// Before locking s0, s0 is next.
				if sid, ok, err := tx.NextAvailableSession(sq.ID, SubqueueActive, 100); err != nil || !ok || sid != "s0" {
					return fmt.Errorf("NextAvailableSession(unlocked) = %q, %v, %v; want s0", sid, ok, err)
				}
				// Lock s0; now skip-locked CTE must find s1!
				if err := tx.PutSession(&Session{EntityID: sq.ID, SessionID: "s0", LockToken: []byte("slock"), LockedUntil: 1000, UpdatedAt: 1}); err != nil {
					return err
				}
				if sid, ok, err := tx.NextAvailableSession(sq.ID, SubqueueActive, 100); err != nil || !ok || sid != "s1" {
					return fmt.Errorf("NextAvailableSession(s0 locked) = %q, %v, %v; want s1", sid, ok, err)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}

			// AddMetrics & SetMetrics batching (70 entries).
			err = s.Write(ctx, func(tx *Tx) error {
				ms := make([]Metric, 70)
				for i := range 70 {
					ms[i] = Metric{Entity: "q", Minute: int64(100 + i), Name: "IncomingMessages", Value: 5}
				}
				if err := tx.AddMetrics(ms); err != nil {
					return err
				}
				if err := tx.AddMetrics(ms[:10]); err != nil {
					return err
				}
				return tx.SetMetrics([]Metric{{Entity: "q", Minute: 100, Name: "ActiveMessages", Value: 42}})
			})
			if err != nil {
				t.Fatal(err)
			}
			s.Read(ctx, func(tx *Tx) error {
				got, err := tx.Metrics("q", 100, 105)
				if err != nil {
					return err
				}
				foundInc, foundAct := int64(0), int64(0)
				for _, m := range got {
					if m.Minute == 100 && m.Name == "IncomingMessages" {
						foundInc = m.Value
					}
					if m.Minute == 100 && m.Name == "ActiveMessages" {
						foundAct = m.Value
					}
				}
				if foundInc != 10 || foundAct != 42 {
					t.Errorf("Metrics minute 100: Incoming=%d Active=%d; want 10, 42", foundInc, foundAct)
				}
				return nil
			})
		})
	}
}

func TestMigrateFromV1Schema(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "v1.db")
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a full v1.1.1 database with legacy triggers, entity_sizes, entity_counts,
	// messages_order, and old index shapes (user_version = 0).
	_, err = raw.Exec(`
		CREATE TABLE entities (id INTEGER PRIMARY KEY, kind TEXT NOT NULL, path TEXT NOT NULL UNIQUE, name TEXT NOT NULL,
			parent_id INTEGER, props TEXT NOT NULL, next_seq INTEGER NOT NULL DEFAULT 1, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, accessed_at INTEGER NOT NULL);
		CREATE TABLE messages (id INTEGER PRIMARY KEY, entity_id INTEGER NOT NULL, subqueue INTEGER NOT NULL DEFAULT 0, seq INTEGER NOT NULL,
			state INTEGER NOT NULL DEFAULT 0, session_id TEXT, message_id TEXT, enqueued_at INTEGER NOT NULL, visible_at INTEGER NOT NULL,
			expires_at INTEGER NOT NULL DEFAULT 0, delivery_count INTEGER NOT NULL DEFAULT 0, lock_token BLOB, locked_until INTEGER NOT NULL DEFAULT 0,
			dead_letter_source TEXT, payload BLOB NOT NULL, origin_seq INTEGER NOT NULL DEFAULT 0, partition INTEGER NOT NULL DEFAULT 0);
		CREATE INDEX messages_order ON messages(entity_id, subqueue, state, seq);
		CREATE INDEX messages_by_session ON messages(entity_id, subqueue, session_id, state, seq) WHERE session_id IS NOT NULL;
		CREATE INDEX messages_locked ON messages(locked_until) WHERE locked_until > 0;
		CREATE TABLE entity_sizes (entity_id INTEGER PRIMARY KEY, size_bytes INTEGER NOT NULL DEFAULT 0);
		CREATE TABLE entity_counts (entity_id INTEGER NOT NULL, subqueue INTEGER NOT NULL, state INTEGER NOT NULL, n INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (entity_id, subqueue, state)) WITHOUT ROWID;
		CREATE TRIGGER messages_size_insert AFTER INSERT ON messages BEGIN SELECT 1; END;
		CREATE TRIGGER messages_count_insert AFTER INSERT ON messages BEGIN SELECT 1; END;
		CREATE TABLE activity_log (id INTEGER PRIMARY KEY, time INTEGER NOT NULL, actor TEXT NOT NULL, operation TEXT NOT NULL, entity TEXT NOT NULL, status TEXT NOT NULL, detail TEXT NOT NULL);
		CREATE INDEX activity_log_time ON activity_log(time);
		INSERT INTO entities VALUES (1, 'queue', 'orders', 'orders', NULL, '{}', 5, 1, 1, 1);
		INSERT INTO messages VALUES (1, 1, 0, 1, 0, NULL, 'm1', 1, 1, 0, 0, NULL, 0, NULL, X'01020304', 0, 0);
		INSERT INTO messages VALUES (2, 1, 0, 2, 2, NULL, 'm2', 1, 500, 0, 0, NULL, 0, NULL, X'0102', 0, 0);
	`)
	if err != nil {
		t.Fatal(err)
	}
	raw.Close()

	st, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("Open(v1) error: %v", err)
	}
	defer st.Close()

	var ver int
	if err := st.wconn.conn.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&ver); err != nil || ver != schemaVersion {
		t.Errorf("user_version = %d, %v; want %d", ver, err, schemaVersion)
	}
	for _, gone := range []string{"entity_sizes", "entity_counts", "messages_order", "messages_size_insert", "messages_count_insert", "activity_log_time"} {
		var n int
		if err := st.wconn.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE name = ?`, gone).Scan(&n); err != nil || n != 0 {
			t.Errorf("legacy object %s still exists (%d, %v)", gone, n, err)
		}
	}
	c, err := st.FastCounts(1)
	if err != nil {
		t.Fatal(err)
	}
	if c.Active != 1 || c.Scheduled != 1 || c.SizeBytes != 6 {
		t.Errorf("migrated FastCounts = %+v, want Active=1 Scheduled=1 SizeBytes=6", c)
	}
	err = st.Read(ctx, func(tx *Tx) error {
		next, err := tx.AllocSequenceNext(1)
		if err != nil || next != 5 {
			t.Errorf("AllocSequenceNext = %d, %v; want 5", next, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func BenchmarkInsertMessagesBatch100(b *testing.B) {
	ctx := context.Background()
	s, err := Open(ctx, Memory)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	q := &Entity{Kind: "queue", Path: "q", Name: "Q", Props: []byte("{}")}
	if err := s.Write(ctx, func(tx *Tx) error { return tx.InsertEntity(q) }); err != nil {
		b.Fatal(err)
	}
	payload := make([]byte, 256)
	ms := make([]*Message, 100)
	for i := range ms {
		ms[i] = &Message{EntityID: q.ID, EnqueuedAt: 1, VisibleAt: 1, Payload: payload}
	}
	b.ResetTimer()
	for range b.N {
		err := s.Write(ctx, func(tx *Tx) error {
			first, err := tx.AllocSequence(q.ID, len(ms))
			if err != nil {
				return err
			}
			for i, m := range ms {
				m.Seq = first + int64(i)
			}
			return tx.InsertMessages(ms)
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFastCounts(b *testing.B) {
	ctx := context.Background()
	s, err := Open(ctx, Memory)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	q := &Entity{Kind: "queue", Path: "q", Name: "Q", Props: []byte("{}")}
	if err := s.Write(ctx, func(tx *Tx) error {
		if err := tx.InsertEntity(q); err != nil {
			return err
		}
		return tx.InsertMessage(&Message{EntityID: q.ID, Seq: 1, EnqueuedAt: 1, VisibleAt: 1, Payload: []byte("x")})
	}); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for range b.N {
		if _, err := s.FastCounts(q.ID); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkHasAvailableEmpty(b *testing.B) {
	ctx := context.Background()
	s, err := Open(ctx, Memory)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	q := &Entity{Kind: "queue", Path: "q", Name: "Q", Props: []byte("{}")}
	if err := s.Write(ctx, func(tx *Tx) error { return tx.InsertEntity(q) }); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for range b.N {
		if _, err := s.HasAvailable(ctx, AvailableQuery{EntityID: q.ID, Now: 100}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTimerProbe(b *testing.B) {
	ctx := context.Background()
	s, err := Open(ctx, Memory)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	q := &Entity{Kind: "queue", Path: "q", Name: "Q", Props: []byte("{}")}
	if err := s.Write(ctx, func(tx *Tx) error {
		if err := tx.InsertEntity(q); err != nil {
			return err
		}
		return tx.InsertMessage(&Message{EntityID: q.ID, Seq: 1, EnqueuedAt: 1, VisibleAt: 1, LockToken: []byte("tok"), LockedUntil: 5000, Payload: []byte("x")})
	}); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for range b.N {
		if _, err := s.TimerProbe(ctx, 100, 90); err != nil {
			b.Fatal(err)
		}
	}
}

func TestExpiredHeadersDeleteNoSizeLeak(t *testing.T) {
	for name, s := range openStores(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			q := &Entity{Kind: "queue", Path: "ttl-q", Name: "ttl-q", Props: []byte("{}")}
			inline1 := make([]byte, 128)
			inline2 := make([]byte, 1500)
			overflow := make([]byte, 6000) // > inlinePayloadMax (4096)
			wantBytes := int64(len(inline1) + len(inline2) + len(overflow))

			err := s.Write(ctx, func(tx *Tx) error {
				if err := tx.InsertEntity(q); err != nil {
					return err
				}
				for i, pl := range [][]byte{inline1, inline2, overflow} {
					if err := tx.InsertMessage(&Message{
						EntityID: q.ID, Seq: int64(i + 1), EnqueuedAt: 10, VisibleAt: 10, ExpiresAt: 50, Payload: pl,
					}); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if got, err := s.FastEntitySize(q.ID); err != nil || got != wantBytes {
				t.Fatalf("FastEntitySize before expiry = %d, %v; want %d", got, err, wantBytes)
			}

			// Mirror broker/timers.go: ExpiredHeaders -> DeleteMessages in one Write tx.
			err = s.Write(ctx, func(tx *Tx) error {
				hdrs, err := tx.ExpiredHeaders(100, 50)
				if err != nil {
					return err
				}
				if len(hdrs) != 3 {
					return fmt.Errorf("ExpiredHeaders = %d, want 3", len(hdrs))
				}
				ids := make([]int64, len(hdrs))
				for i, h := range hdrs {
					if h.Payload != nil {
						return fmt.Errorf("ExpiredHeaders loaded payload for seq %d", h.Seq)
					}
					ids[i] = h.ID
				}
				if err := tx.DeleteMessages(ids); err != nil {
					return err
				}
				sz, err := tx.EntitySize(q.ID)
				if err != nil {
					return err
				}
				if sz != 0 {
					return fmt.Errorf("intra-tx EntitySize after DeleteMessages = %d, want 0", sz)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if got, err := s.FastEntitySize(q.ID); err != nil || got != 0 {
				t.Fatalf("FastEntitySize after TTL expiry = %d, %v; want 0 (quota leak!)", got, err)
			}
			if fc, err := s.FastCounts(q.ID); err != nil || fc.Active != 0 || fc.SizeBytes != 0 {
				t.Fatalf("FastCounts after TTL expiry = %+v, %v; want zero", fc, err)
			}
			var blobCount int
			if err := s.wconn.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM message_blobs`).Scan(&blobCount); err != nil || blobCount != 0 {
				t.Fatalf("message_blobs count = %d, %v; want 0", blobCount, err)
			}
		})
	}
}

func TestPostFailoverSettlementNoSizeLeakAndLockReload(t *testing.T) {
	ctx := context.Background()
	primary, err := Open(ctx, filepath.Join(t.TempDir(), "primary.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer primary.Close()
	replica, err := Open(ctx, filepath.Join(t.TempDir(), "replica.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close()

	primary.SetReplicator(func(ctx context.Context, stmts []Stmt) error {
		return replica.ApplyBatch(ctx, stmts)
	})

	q := &Entity{Kind: "queue", Path: "orders", Name: "orders", Props: []byte("{}")}
	tokInline := []byte("0123456789abcdef") // 16-byte normal lock token
	tokBlob := []byte("fedcba9876543210")
	// >32-byte token forces locksComplete=false so SQL fallback of MessageHeaderByLock is also tested.
	tokLong := []byte("oversized-lock-token-exceeding-32-bytes-0123456789")
	err = primary.Write(ctx, func(tx *Tx) error {
		if err := tx.InsertEntity(q); err != nil {
			return err
		}
		if err := tx.InsertMessage(&Message{
			EntityID: q.ID, Seq: 1, EnqueuedAt: 10, VisibleAt: 10,
			LockToken: tokInline, LockedUntil: 5000, Payload: make([]byte, 512),
		}); err != nil {
			return err
		}
		if err := tx.InsertMessage(&Message{
			EntityID: q.ID, Seq: 2, EnqueuedAt: 10, VisibleAt: 10,
			LockToken: tokBlob, LockedUntil: 5000, Payload: make([]byte, 6000),
		}); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// Simulate failover to replica: ApplyBatch left locksDirty=true and locksComplete=false.
	// First settlement on promoted replica must reload locks cleanly and leave EntitySize == 0.
	err = replica.Write(ctx, func(tx *Tx) error {
		res, err := tx.CompleteBatch(q.ID, SubqueueActive, [][]byte{tokInline, tokBlob}, 100)
		if err != nil {
			return err
		}
		for i, r := range res {
			if r.Err != nil {
				return fmt.Errorf("res[%d] err = %v", i, r.Err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	replica.cache.mu.RLock()
	locksComplete := replica.cache.locksComplete
	replica.cache.mu.RUnlock()
	if !locksComplete {
		t.Fatalf("replica locksComplete = false after failover write; want true")
	}
	if sz, err := replica.FastEntitySize(q.ID); err != nil || sz != 0 {
		t.Fatalf("replica FastEntitySize = %d, %v; want 0", sz, err)
	}

	// Now test MessageHeaderByLock SQL fallback (>32-byte lock token -> locksComplete=false)
	// with both inline and overflow blob messages: CompleteBatch must subtract exact bytes!
	tokLongBlob := []byte("oversized-lock-token-exceeding-32-bytes-blob-9876543210")
	err = replica.Write(ctx, func(tx *Tx) error {
		if err := tx.InsertMessage(&Message{
			EntityID: q.ID, Seq: 3, EnqueuedAt: 10, VisibleAt: 10,
			LockToken: tokLong, LockedUntil: 5000, Payload: make([]byte, 777),
		}); err != nil {
			return err
		}
		return tx.InsertMessage(&Message{
			EntityID: q.ID, Seq: 4, EnqueuedAt: 10, VisibleAt: 10,
			LockToken: tokLongBlob, LockedUntil: 5000, Payload: make([]byte, 5555),
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	err = replica.Write(ctx, func(tx *Tx) error {
		res, err := tx.CompleteBatch(q.ID, SubqueueActive, [][]byte{tokLong, tokLongBlob}, 100)
		if err != nil {
			return err
		}
		for i, r := range res {
			if r.Err != nil {
				return fmt.Errorf("long-token res[%d] err = %v", i, r.Err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if sz, err := replica.FastEntitySize(q.ID); err != nil || sz != 0 {
		t.Fatalf("replica FastEntitySize after SQL-fallback CompleteBatch = %d, %v; want 0", sz, err)
	}
}

func TestMinLockedNoABARace(t *testing.T) {
	ctx := context.Background()
	s, err := Open(ctx, filepath.Join(t.TempDir(), "aba.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	q := &Entity{Kind: "queue", Path: "q", Name: "q", Props: []byte("{}")}
	var m1ID int64
	err = s.Write(ctx, func(tx *Tx) error {
		if err := tx.InsertEntity(q); err != nil {
			return err
		}
		m1 := &Message{
			EntityID: q.ID, Seq: 1, EnqueuedAt: 1, VisibleAt: 1,
			LockToken: []byte("lock-1-000000000"), LockedUntil: 1000, Payload: []byte("a"),
		}
		if err := tx.InsertMessage(m1); err != nil {
			return err
		}
		m1ID = m1.ID
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// Delete m1 so DB has 0 locks while storeCache.minLocked remains stale at 1000.
	if err := s.Write(ctx, func(tx *Tx) error { return tx.DeleteMessage(m1ID) }); err != nil {
		t.Fatal(err)
	}
	if cur := s.cache.minLocked.Load(); cur != 1000 {
		t.Fatalf("precondition minLocked = %d, want 1000", cur)
	}

	// Deterministic ABA test:
	// 1. Reader opens DEFERRED tx and pins WAL snapshot S0 (0 locks in DB).
	// 2. Concurrent writer commits a new lock m2 with LockedUntil = 2000 (epoch++ while minLocked stays 1000 <= 2000).
	// 3. Reader probes HasLapsedLocks(1500) and TimerProbe(1500, 0) on S0 (seeing 0 locks).
	// 4. Stale reader MUST NOT clobber minLocked to 0 and hide m2!
	pinned := make(chan struct{})
	committed := make(chan struct{})
	var readErr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		readErr = s.Read(ctx, func(tx *Tx) error {
			// Run a SQL query to open and pin WAL snapshot S0.
			if _, err := tx.Peek(PeekQuery{EntityID: q.ID, FromSeq: 1, Limit: 1}); err != nil {
				return err
			}
			close(pinned)
			<-committed
			if lapsed, err := tx.HasLapsedLocks(1500); err != nil || lapsed {
				return fmt.Errorf("HasLapsedLocks on S0 = %v, %v", lapsed, err)
			}
			if _, err := tx.TimerProbe(1500, 0); err != nil {
				return err
			}
			return nil
		})
	}()

	<-pinned
	if err := s.Write(ctx, func(tx *Tx) error {
		return tx.InsertMessage(&Message{
			EntityID: q.ID, Seq: 2, EnqueuedAt: 1, VisibleAt: 1,
			LockToken: []byte("lock-2-000000000"), LockedUntil: 2000, Payload: []byte("b"),
		})
	}); err != nil {
		t.Fatal(err)
	}
	close(committed)
	wg.Wait()
	if readErr != nil {
		t.Fatal(readErr)
	}

	if cur := s.cache.minLocked.Load(); cur == 0 || cur > 2000 {
		t.Fatalf("ABA clobbered minLocked = %d; want non-zero <= 2000", cur)
	}
	if ok, err := s.HasAvailable(ctx, AvailableQuery{EntityID: q.ID, Now: 2500}); err != nil || !ok {
		t.Fatalf("HasAvailable(now=2500) = %v, %v; want true (lapsed lock hidden!)", ok, err)
	}

	// Verify write-side Available() clears stale minLocked when no locks remain.
	err = s.Write(ctx, func(tx *Tx) error {
		m2, err := tx.MessageHeaderByLock([]byte("lock-2-000000000"))
		if err != nil {
			return err
		}
		if err := tx.DeleteMessage(m2.ID); err != nil {
			return err
		}
		// Insert an unlocked message so Available() runs SQL (not empty fast path).
		return tx.InsertMessage(&Message{EntityID: q.ID, Seq: 3, EnqueuedAt: 1, VisibleAt: 1, Payload: []byte("c")})
	})
	if err != nil {
		t.Fatal(err)
	}
	// minLocked is still stale (1000 or 2000). A write-side Available() at now=3000 must clear it to 0.
	err = s.Write(ctx, func(tx *Tx) error {
		ms, err := tx.Available(AvailableQuery{EntityID: q.ID, Now: 3000, Limit: 10})
		if err != nil || len(ms) != 1 {
			return fmt.Errorf("Available = %d, %v; want 1", len(ms), err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if cur := s.cache.minLocked.Load(); cur != 0 {
		t.Fatalf("write-side Available() did not clear stale minLocked: got %d, want 0", cur)
	}

	// Concurrent stress under -race: readers vs writers churning locks & probes.
	var stop atomic.Bool
	var stressWG sync.WaitGroup
	for g := range 4 {
		stressWG.Add(1)
		go func(id int) {
			defer stressWG.Done()
			for !stop.Load() {
				_, _ = s.HasAvailable(ctx, AvailableQuery{EntityID: q.ID, Now: 5000})
				_, _ = s.TimerProbe(ctx, 5000, 0)
				_ = s.Read(ctx, func(tx *Tx) error {
					_, _ = tx.HasLapsedLocks(5000)
					return nil
				})
			}
		}(g)
	}
	for i := range 80 {
		tok := []byte(fmt.Sprintf("stress-lock-%04d", i))
		var msgID int64
		if err := s.Write(ctx, func(tx *Tx) error {
			m := &Message{
				EntityID: q.ID, Seq: int64(100 + i), EnqueuedAt: 1, VisibleAt: 1,
				LockToken: tok, LockedUntil: 4000, Payload: []byte("s"),
			}
			if err := tx.InsertMessage(m); err != nil {
				return err
			}
			msgID = m.ID
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if cur := s.cache.minLocked.Load(); cur == 0 || cur > 4000 {
			stop.Store(true)
			stressWG.Wait()
			t.Fatalf("iter %d: minLocked = %d hid committed lock at 4000", i, cur)
		}
		if err := s.Write(ctx, func(tx *Tx) error { return tx.DeleteMessage(msgID) }); err != nil {
			t.Fatal(err)
		}
	}
	stop.Store(true)
	stressWG.Wait()
}

func TestApplyBatchConcurrentReloadRace(t *testing.T) {
	ctx := context.Background()
	primary, err := Open(ctx, filepath.Join(t.TempDir(), "p.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer primary.Close()
	replica, err := Open(ctx, filepath.Join(t.TempDir(), "r.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close()

	primary.SetReplicator(func(ctx context.Context, stmts []Stmt) error {
		return replica.ApplyBatch(ctx, stmts)
	})

	q := &Entity{Kind: "queue", Path: "q", Name: "q", Props: []byte("{}")}
	if err := primary.Write(ctx, func(tx *Tx) error { return tx.InsertEntity(q) }); err != nil {
		t.Fatal(err)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				_, _ = replica.FastCounts(q.ID)
				_, _ = replica.FastEntitySize(q.ID)
				_ = replica.Read(ctx, func(tx *Tx) error {
					_, _ = tx.CountMessages(q.ID)
					_, _ = tx.AllocSequenceNext(q.ID)
					_, _ = tx.MessageHeaderByLock([]byte("tok-000000000000"))
					return nil
				})
			}
		}()
	}

	const total = 60
	payload := make([]byte, 100)
	for range total {
		err := primary.Write(ctx, func(tx *Tx) error {
			seq, err := tx.AllocSequence(q.ID, 1)
			if err != nil {
				return err
			}
			return tx.InsertMessage(&Message{
				EntityID: q.ID, Seq: seq, EnqueuedAt: 1, VisibleAt: 1, Payload: payload,
			})
		})
		if err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatal(err)
		}
	}
	stop.Store(true)
	wg.Wait()

	// Verify replica's cached counts, size, and next_seq match exact SQL state.
	fc, err := replica.FastCounts(q.ID)
	if err != nil {
		t.Fatal(err)
	}
	if fc.Active != total || fc.SizeBytes != total*100 {
		t.Fatalf("replica FastCounts = %+v, want Active=%d SizeBytes=%d", fc, total, total*100)
	}
	// First write on replica after ApplyBatch must reload dirty caches BEFORE BEGIN IMMEDIATE
	// so it never double-counts its own insert.
	err = replica.Write(ctx, func(tx *Tx) error {
		seq, err := tx.AllocSequence(q.ID, 1)
		if err != nil {
			return err
		}
		if seq != total+1 {
			return fmt.Errorf("replica next seq = %d, want %d", seq, total+1)
		}
		if err := tx.InsertMessage(&Message{
			EntityID: q.ID, Seq: seq, EnqueuedAt: 1, VisibleAt: 1, Payload: payload,
		}); err != nil {
			return err
		}
		c, err := tx.CountMessages(q.ID)
		if err != nil {
			return err
		}
		if c.Active != total+1 || c.SizeBytes != (total+1)*100 {
			return fmt.Errorf("intra-tx CountMessages = %+v, want Active=%d SizeBytes=%d", c, total+1, (total+1)*100)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	fc, err = replica.FastCounts(q.ID)
	if err != nil {
		t.Fatal(err)
	}
	if fc.Active != total+1 || fc.SizeBytes != (total+1)*100 {
		t.Fatalf("post-write replica FastCounts = %+v, want Active=%d SizeBytes=%d", fc, total+1, (total+1)*100)
	}
}

func TestDeleteEntityRecreateRowidReuseAndParentCleanup(t *testing.T) {
	for name, s := range openStores(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()

			// Case A: same-Tx DeleteEntity + recreate reusing the exact same SQLite rowid.
			topic := &Entity{Kind: "topic", Path: "t1", Name: "t1", Props: []byte("{}")}
			sub := &Entity{Kind: "subscription", Path: "t1/subscriptions/s1", Name: "s1", Props: []byte("{}")}
			err := s.Write(ctx, func(tx *Tx) error {
				if err := tx.InsertEntity(topic); err != nil {
					return err
				}
				sub.ParentID = topic.ID
				if err := tx.InsertEntity(sub); err != nil {
					return err
				}
				for i := range 3 {
					m := &Message{
						EntityID: sub.ID, Seq: int64(i + 1), EnqueuedAt: 1, VisibleAt: 1,
						Payload: make([]byte, 100),
					}
					if i == 0 {
						m.LockToken = []byte("sub-old-lock-000")
						m.LockedUntil = 9000
					}
					if err := tx.InsertMessage(m); err != nil {
						return err
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			oldSubID := sub.ID

			// Delete sub (highest rowid = 2) and immediately insert a new queue in the SAME Tx:
			// SQLite non-AUTOINCREMENT INTEGER PRIMARY KEY reuses rowid == oldSubID!
			var recreated *Entity
			err = s.Write(ctx, func(tx *Tx) error {
				if err := tx.DeleteEntity(oldSubID); err != nil {
					return err
				}
				recreated = &Entity{Kind: "queue", Path: "reused-q", Name: "reused-q", Props: []byte("{}")}
				if err := tx.InsertEntity(recreated); err != nil {
					return err
				}
				if recreated.ID != oldSubID {
					return fmt.Errorf("expected SQLite rowid reuse: got %d, want %d", recreated.ID, oldSubID)
				}
				// Intra-tx counts must be 0, NOT 3 / 300 from deleted sub!
				c, err := tx.CountMessages(recreated.ID)
				if err != nil {
					return err
				}
				if c.Active != 0 || c.SizeBytes != 0 {
					return fmt.Errorf("intra-tx CountMessages after recreate = %+v, want zero", c)
				}
				if err := tx.InsertMessage(&Message{
					EntityID: recreated.ID, Seq: 1, EnqueuedAt: 1, VisibleAt: 1, Payload: make([]byte, 50),
				}); err != nil {
					return err
				}
				c, err = tx.CountMessages(recreated.ID)
				if err != nil {
					return err
				}
				if c.Active != 1 || c.SizeBytes != 50 {
					return fmt.Errorf("intra-tx CountMessages after insert = %+v, want Active=1 SizeBytes=50", c)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			fc, err := s.FastCounts(recreated.ID)
			if err != nil || fc.Active != 1 || fc.SizeBytes != 50 {
				t.Fatalf("committed FastCounts(recreated) = %+v, %v; want Active=1 SizeBytes=50", fc, err)
			}
			// Reused ID must NOT still be mapped as a child of topic in cache.parents!
			s.cache.mu.RLock()
			leakedParent := s.cache.parents[recreated.ID]
			_, oldLockExists := s.cache.locks[func() tokenKey { tk, _ := makeTokenKey([]byte("sub-old-lock-000")); return tk }()]
			s.cache.mu.RUnlock()
			if leakedParent != 0 {
				t.Fatalf("cache.parents[%d] = %d after recreate as top-level queue; want 0", recreated.ID, leakedParent)
			}
			if oldLockExists {
				t.Fatalf("old lock from deleted sub survived rowid reuse")
			}

			// Case B: create + delete subscription in the SAME Tx must NOT leak into cache.parents.
			var ephemeralSubID int64
			err = s.Write(ctx, func(tx *Tx) error {
				s2 := &Entity{Kind: "subscription", Path: "t1/subscriptions/s2", Name: "s2", ParentID: topic.ID, Props: []byte("{}")}
				if err := tx.InsertEntity(s2); err != nil {
					return err
				}
				ephemeralSubID = s2.ID
				return tx.DeleteEntity(s2.ID)
			})
			if err != nil {
				t.Fatal(err)
			}
			s.cache.mu.RLock()
			_, leakedSub := s.cache.parents[ephemeralSubID]
			s.cache.mu.RUnlock()
			if leakedSub {
				t.Fatalf("deleted same-tx subscription %d leaked into cache.parents", ephemeralSubID)
			}

			// Case C: same-commitGroup writes (W1 inserts into recreated, W2 deletes+recreates it, W3 reads).
			targetID := recreated.ID
			block := make(chan struct{})
			leaderStarted := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = s.Write(ctx, func(tx *Tx) error {
					close(leaderStarted)
					<-block
					return nil
				})
			}()
			<-leaderStarted

			errs := make([]error, 3)
			var w3Counts Counts
			// Enqueue W1, W2, W3 while leader holds the writer so they commit in ONE commitGroup.
			for i := range 3 {
				idx := i
				wg.Add(1)
				go func() {
					defer wg.Done()
					switch idx {
					case 0:
						errs[0] = s.Write(ctx, func(tx *Tx) error {
							return tx.InsertMessage(&Message{
								EntityID: targetID, Seq: 2, EnqueuedAt: 1, VisibleAt: 1, Payload: make([]byte, 200),
							})
						})
					case 1:
						errs[1] = s.Write(ctx, func(tx *Tx) error {
							if err := tx.DeleteEntity(targetID); err != nil {
								return err
							}
							nq := &Entity{Kind: "queue", Path: "group-reused", Name: "group-reused", Props: []byte("{}")}
							if err := tx.InsertEntity(nq); err != nil {
								return err
							}
							return tx.InsertMessage(&Message{
								EntityID: nq.ID, Seq: 1, EnqueuedAt: 1, VisibleAt: 1, Payload: make([]byte, 40),
							})
						})
					case 2:
						errs[2] = s.Write(ctx, func(tx *Tx) error {
							var err error
							w3Counts, err = tx.CountMessages(targetID)
							return err
						})
					}
				}()
			}
			// Wait until all 3 writes are queued behind the leader.
			for {
				s.qmu.Lock()
				qlen := len(s.queue)
				s.qmu.Unlock()
				if qlen == 3 {
					break
				}
				runtime.Gosched()
			}
			close(block)
			wg.Wait()
			// Note: W1/W2/W3 goroutine scheduling order into s.queue can vary, so verify
			// final cache matches exact SQL scan regardless of order!
			for i, e := range errs {
				if e != nil && !errors.Is(e, ErrEntityGone) {
					t.Fatalf("group write %d error: %v", i, e)
				}
			}
			_ = w3Counts
			var sqlCount, sqlBytes int64
			if err := s.wconn.conn.QueryRowContext(ctx,
				`SELECT COUNT(*), COALESCE(SUM(LENGTH(payload)), 0) FROM messages WHERE entity_id = ?`, targetID,
			).Scan(&sqlCount, &sqlBytes); err != nil {
				t.Fatal(err)
			}
			fc, err = s.FastCounts(targetID)
			if err != nil {
				t.Fatal(err)
			}
			if fc.Active != sqlCount || fc.SizeBytes != sqlBytes {
				t.Fatalf("group delete+recreate cache mismatch: FastCounts=%+v, SQL count=%d bytes=%d", fc, sqlCount, sqlBytes)
			}

			// Case D: Delete sub under topic, recreate same rowid under topic2, then delete topic in SAME tx.
			topic2 := &Entity{Kind: "topic", Path: "t2", Name: "t2", Props: []byte("{}")}
			subOld := &Entity{Kind: "subscription", Path: "t1/subscriptions/move", Name: "move", ParentID: topic.ID, Props: []byte("{}")}
			if err := s.Write(ctx, func(tx *Tx) error {
				if err := tx.InsertEntity(topic2); err != nil {
					return err
				}
				return tx.InsertEntity(subOld)
			}); err != nil {
				t.Fatal(err)
			}
			movedID := subOld.ID
			err = s.Write(ctx, func(tx *Tx) error {
				if err := tx.DeleteEntity(movedID); err != nil {
					return err
				}
				subNew := &Entity{Kind: "subscription", Path: "t2/subscriptions/moved", Name: "moved", ParentID: topic2.ID, Props: []byte("{}")}
				if err := tx.InsertEntity(subNew); err != nil {
					return err
				}
				if err := tx.DeleteEntity(topic.ID); err != nil {
					return err
				}
				return tx.InsertMessage(&Message{
					EntityID: subNew.ID, Seq: 1, EnqueuedAt: 1, VisibleAt: 1, Payload: make([]byte, 33),
				})
			})
			if err != nil {
				t.Fatal(err)
			}
			fc, err = s.FastCounts(movedID)
			if err != nil || fc.Active != 1 || fc.SizeBytes != 33 {
				t.Fatalf("moved sub FastCounts = %+v, %v; want Active=1 SizeBytes=33", fc, err)
			}
			s.cache.mu.RLock()
			gotParent := s.cache.parents[movedID]
			s.cache.mu.RUnlock()
			if gotParent != topic2.ID {
				t.Fatalf("moved sub parent = %d, want %d", gotParent, topic2.ID)
			}
		})
	}
}

func TestReadPanicSafety(t *testing.T) {
	for name, s := range openStores(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			q := &Entity{Kind: "queue", Path: "panic-q", Name: "panic-q", Props: []byte("{}")}
			if err := s.Write(ctx, func(tx *Tx) error {
				if err := tx.InsertEntity(q); err != nil {
					return err
				}
				return tx.InsertMessage(&Message{EntityID: q.ID, Seq: 1, EnqueuedAt: 1, VisibleAt: 1, Payload: []byte("ok")})
			}); err != nil {
				t.Fatal(err)
			}

			// Panic more times than the read pool capacity so any leaked conn/mutex/tx deadlocks immediately.
			iters := runtime.NumCPU()*2 + 8
			for i := range iters {
				func() {
					defer func() {
						if r := recover(); r == nil {
							t.Fatalf("iter %d: expected panic", i)
						}
					}()
					_ = s.Read(ctx, func(tx *Tx) error {
						// Touch SQL so DEFERRED tx + conn/repMu are acquired before panicking.
						if _, err := tx.Peek(PeekQuery{EntityID: q.ID, FromSeq: 1, Limit: 1}); err != nil {
							t.Fatalf("Peek error: %v", err)
						}
						panic("simulated reader panic")
					})
				}()
			}

			// Subsequent Read and Write must work cleanly (no stuck tx, no leaked rpool/repMu).
			if err := s.Write(ctx, func(tx *Tx) error {
				return tx.InsertMessage(&Message{EntityID: q.ID, Seq: 2, EnqueuedAt: 1, VisibleAt: 1, Payload: []byte("after")})
			}); err != nil {
				t.Fatalf("Write after Read panics: %v", err)
			}
			if err := s.Read(ctx, func(tx *Tx) error {
				ms, err := tx.Peek(PeekQuery{EntityID: q.ID, FromSeq: 1, Limit: 10})
				if err != nil {
					return err
				}
				if len(ms) != 2 {
					return fmt.Errorf("Peek len = %d, want 2", len(ms))
				}
				return nil
			}); err != nil {
				t.Fatalf("Read after Read panics: %v", err)
			}
		})
	}
}

func TestHasAvailableEmptySessionFastPath(t *testing.T) {
	for name, s := range openStores(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			q := &Entity{Kind: "queue", Path: "sess-q", Name: "sess-q", Props: []byte("{}")}
			if err := s.Write(ctx, func(tx *Tx) error { return tx.InsertEntity(q) }); err != nil {
				t.Fatal(err)
			}

			// On an empty session queue, both Store.HasAvailable and Tx.HasAvailable must
			// return false in O(1) without acquiring a SQLite connection.
			ok, err := s.HasAvailable(ctx, AvailableQuery{EntityID: q.ID, Now: 100, Session: "s1", HasSession: true})
			if err != nil || ok {
				t.Fatalf("Store.HasAvailable(empty session) = %v, %v; want false", ok, err)
			}
			err = s.Read(ctx, func(tx *Tx) error {
				ok, err := tx.HasAvailable(AvailableQuery{EntityID: q.ID, Now: 100, Session: "s1", HasSession: true})
				if err != nil || ok {
					return fmt.Errorf("Tx.HasAvailable(empty session) = %v, %v; want false", ok, err)
				}
				if tx.h != nil {
					return fmt.Errorf("Tx.HasAvailable(empty session) acquired SQL conn; want O(1) fast path")
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}

			// Insert one message in s1; s1 becomes available while s2 remains unavailable.
			var msgID int64
			if err := s.Write(ctx, func(tx *Tx) error {
				m := &Message{EntityID: q.ID, Seq: 1, SessionID: "s1", EnqueuedAt: 1, VisibleAt: 1, Payload: []byte("a")}
				if err := tx.InsertMessage(m); err != nil {
					return err
				}
				msgID = m.ID
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if ok, err := s.HasAvailable(ctx, AvailableQuery{EntityID: q.ID, Now: 100, Session: "s1", HasSession: true}); err != nil || !ok {
				t.Fatalf("Store.HasAvailable(s1) = %v, %v; want true", ok, err)
			}
			if ok, err := s.HasAvailable(ctx, AvailableQuery{EntityID: q.ID, Now: 100, Session: "s2", HasSession: true}); err != nil || ok {
				t.Fatalf("Store.HasAvailable(s2) = %v, %v; want false", ok, err)
			}

			// Delete message; fast path must kick back in with zero SQL.
			if err := s.Write(ctx, func(tx *Tx) error { return tx.DeleteMessage(msgID) }); err != nil {
				t.Fatal(err)
			}
			err = s.Read(ctx, func(tx *Tx) error {
				ok, err := tx.HasAvailable(AvailableQuery{EntityID: q.ID, Now: 100, Session: "s1", HasSession: true})
				if err != nil || ok {
					return fmt.Errorf("Tx.HasAvailable(drained) = %v, %v; want false", ok, err)
				}
				if tx.h != nil {
					return fmt.Errorf("Tx.HasAvailable(drained) acquired SQL conn; want O(1) fast path")
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestMessagesBySeqAndScheduledBySeqLargeChunks(t *testing.T) {
	ctx := context.Background()
	s, err := Open(ctx, Memory)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	q := &Entity{Kind: "queue", Path: "big-q", Name: "big-q", Props: []byte("{}")}
	const activeN = 1200
	const schedN = 600
	err = s.Write(ctx, func(tx *Tx) error {
		if err := tx.InsertEntity(q); err != nil {
			return err
		}
		ms := make([]*Message, 0, activeN+schedN)
		for i := range activeN {
			ms = append(ms, &Message{
				EntityID: q.ID, Seq: int64(i + 1), State: StateActive,
				EnqueuedAt: 1, VisibleAt: 1, Payload: []byte("a"),
			})
		}
		for i := range schedN {
			origin := int64(0)
			if i%2 == 0 {
				origin = int64(50000 + i)
			}
			ms = append(ms, &Message{
				EntityID: q.ID, Seq: int64(activeN + i + 1), State: StateScheduled,
				OriginSeq: origin, EnqueuedAt: 1, VisibleAt: 99999, Payload: []byte("s"),
			})
		}
		return tx.InsertMessages(ms)
	})
	if err != nil {
		t.Fatal(err)
	}

	// Query 1200 seqs in reverse order with duplicates spanning chunk boundaries (>500).
	activeSeqs := make([]int64, 0, activeN+10)
	for i := activeN; i >= 1; i-- {
		activeSeqs = append(activeSeqs, int64(i))
	}
	activeSeqs = append(activeSeqs, 1, 500, 501, 1000, 1200) // cross-chunk duplicates

	// Query 600 scheduled messages using a mix of Seq and OriginSeq + duplicates across 250-chunks.
	schedSeqs := make([]int64, 0, schedN+10)
	for i := schedN - 1; i >= 0; i-- {
		if i%2 == 0 {
			schedSeqs = append(schedSeqs, int64(50000+i)) // match by OriginSeq
		} else {
			schedSeqs = append(schedSeqs, int64(activeN+i+1)) // match by Seq
		}
	}
	// Also include matching Seq for an OriginSeq-matched row in a different chunk to test dedup by ID.
	schedSeqs = append(schedSeqs, int64(activeN+1), int64(activeN+3))

	err = s.Read(ctx, func(tx *Tx) error {
		got, err := tx.MessagesBySeq(q.ID, SubqueueActive, activeSeqs)
		if err != nil {
			return err
		}
		if len(got) != activeN {
			return fmt.Errorf("MessagesBySeq len = %d, want %d", len(got), activeN)
		}
		for i, m := range got {
			if m.Seq != int64(i+1) {
				return fmt.Errorf("MessagesBySeq[%d].Seq = %d, want %d", i, m.Seq, i+1)
			}
		}

		sgot, err := tx.ScheduledBySeq(q.ID, schedSeqs)
		if err != nil {
			return err
		}
		if len(sgot) != schedN {
			return fmt.Errorf("ScheduledBySeq len = %d, want %d", len(sgot), schedN)
		}
		for i, m := range sgot {
			want := int64(activeN + i + 1)
			if m.Seq != want {
				return fmt.Errorf("ScheduledBySeq[%d].Seq = %d, want %d", i, m.Seq, want)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestDynStmtLRUEviction(t *testing.T) {
	ctx := context.Background()
	s, err := Open(ctx, Memory)
	if err != nil {
		t.Fatal(err)
	}

	// Execute > maxDynStmts distinct cacheable dynamic statements on wconn.
	s.repMu.Lock()
	for i := range maxDynStmts + 64 {
		q := fmt.Sprintf("SELECT %d", i)
		if _, err := s.wconn.execDyn(true, q); err != nil {
			s.repMu.Unlock()
			t.Fatalf("execDyn(%q) error: %v", q, err)
		}
	}
	gotLen := len(s.wconn.dyn)
	s.repMu.Unlock()
	if gotLen != maxDynStmts {
		t.Fatalf("dyn cache size = %d, want %d", gotLen, maxDynStmts)
	}
	// Close must finalize all cached statements cleanly with nil error.
	if err := s.Close(); err != nil {
		t.Fatalf("Close after LRU evictions: %v", err)
	}
}

// BenchmarkFile4P4C exercises 4 batch-20 producers competing with 4 1-by-1
// receive+complete consumers on a file-backed WAL SQLite store.
func BenchmarkFile4P4C(b *testing.B) {
	ctx := context.Background()
	s, err := Open(ctx, filepath.Join(b.TempDir(), "pc4.db"))
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()

	q := &Entity{Kind: "queue", Path: "pc4", Name: "pc4", Props: []byte("{}")}
	payload := make([]byte, 1024)
	if err := s.Write(ctx, func(tx *Tx) error {
		if err := tx.InsertEntity(q); err != nil {
			return err
		}
		// Seed initial backlog so consumers never spin empty.
		first, err := tx.AllocSequence(q.ID, 500)
		if err != nil {
			return err
		}
		ms := make([]*Message, 500)
		for i := range ms {
			ms[i] = &Message{EntityID: q.ID, Seq: first + int64(i), EnqueuedAt: 1, VisibleAt: 1, Payload: payload}
		}
		return tx.InsertMessages(ms)
	}); err != nil {
		b.Fatal(err)
	}

	var stop atomic.Bool
	var prodWG sync.WaitGroup
	var prodBatches atomic.Int64
	for range 4 {
		prodWG.Add(1)
		go func() {
			defer prodWG.Done()
			batch := make([]*Message, 20)
			for i := range batch {
				batch[i] = &Message{EntityID: q.ID, EnqueuedAt: 1, VisibleAt: 1, Payload: payload}
			}
			for !stop.Load() {
				if err := s.Write(ctx, func(tx *Tx) error {
					first, err := tx.AllocSequence(q.ID, len(batch))
					if err != nil {
						return err
					}
					for i, m := range batch {
						m.Seq = first + int64(i)
					}
					return tx.InsertMessages(batch)
				}); err != nil {
					return
				}
				prodBatches.Add(1)
			}
		}()
	}

	var tokenGen atomic.Int64
	b.ResetTimer()
	b.SetParallelism(1)
	b.RunParallel(func(pb *testing.PB) {
		tok := make([]byte, 16)
		for pb.Next() {
			var lockedTok []byte
			err := s.Write(ctx, func(tx *Tx) error {
				ms, err := tx.Available(AvailableQuery{EntityID: q.ID, Now: 10, Limit: 1})
				if err != nil || len(ms) == 0 {
					return err
				}
				n := tokenGen.Add(1)
				for k := range 8 {
					tok[k] = byte(n >> (k * 8))
				}
				ms[0].DeliveryCount++
				ms[0].LockToken = tok
				ms[0].LockedUntil = 60000
				if err := tx.LockMessage(ms[0]); err != nil {
					return err
				}
				lockedTok = tok
				return nil
			})
			if err != nil {
				b.Error(err)
				return
			}
			if lockedTok != nil {
				err = s.Write(ctx, func(tx *Tx) error {
					_, err := tx.CompleteBatch(q.ID, SubqueueActive, [][]byte{lockedTok}, 10)
					return err
				})
				if err != nil {
					b.Error(err)
					return
				}
			}
		}
	})
	b.StopTimer()
	stop.Store(true)
	prodWG.Wait()
	b.ReportMetric(float64(prodBatches.Load()*20)/b.Elapsed().Seconds(), "prod_msgs/s")
}
