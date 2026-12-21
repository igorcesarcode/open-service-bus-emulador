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
	rows, err := tx.queryDyn(false, `SELECT subqueue, state, COUNT(*) FROM messages WHERE entity_id = ? GROUP BY subqueue, state`, entityID)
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
