package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/filter"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/metrics"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/store"
)

func TestSendManyDedupRollbackOnQuotaAndSessionErrors(t *testing.T) {
	b, _ := newTestBroker(t)
	ctx := context.Background()

	// 1. Dedup queue with 1 MB quota: multi-message batch fails mid-batch with
	// ErrQuotaExceeded after m1 wrote to duplicates; m1 must NOT stay recorded.
	newQueue(t, b, "dq", func(p *Properties) {
		p.RequiresDuplicateDetection = true
		p.DuplicateDetectionHistoryTimeWindow = time.Hour
		p.MaxSizeInMegabytes = 1
		p.MaxMessageSizeInKilobytes = 500
		p.EnablePartitioning = false
	})

	bigMsg := func(id string) IncomingMessage {
		return testMsg{id: id, body: strings.Repeat("a", 400<<10)}.incoming(t)
	}
	smallMsg := func(id string) IncomingMessage {
		return testMsg{id: id, body: "ok-" + id}.incoming(t)
	}

	res := b.SendMany(ctx, "dq", [][]IncomingMessage{
		{bigMsg("keep-1")},                                  // 0: ok (~400 KB)
		{bigMsg("retry-1"), bigMsg("retry-2")},              // 1: m1 records dedup, m2 exceeds 1 MB -> rollback!
		{smallMsg("dup-in-batch"), smallMsg("dup-in-batch")}, // 2: batch-internal duplicate still detected
		{smallMsg("keep-2")},                                // 3: ok
	})
	if res[0].Err != nil || len(res[0].Seqs) != 1 {
		t.Fatalf("batch 0 = %+v, want success", res[0])
	}
	if !errors.Is(res[1].Err, ErrQuotaExceeded) {
		t.Fatalf("batch 1 err = %v, want ErrQuotaExceeded", res[1].Err)
	}
	if res[2].Err != nil || len(res[2].Seqs) != 2 || res[2].Seqs[0] == 0 || res[2].Seqs[1] != 0 {
		t.Fatalf("batch 2 (internal dup) = %+v, want [seq>0, 0]", res[2])
	}
	if res[3].Err != nil || len(res[3].Seqs) != 1 {
		t.Fatalf("batch 3 = %+v, want success", res[3])
	}

	// Drain keep-1 to free quota, then retry retry-1 + retry-2 with the SAME MessageIDs.
	dqAddr, _ := b.Resolve("dq")
	drained, err := b.Receive(ctx, dqAddr, 10, ReceiveAndDelete)
	if err != nil || len(drained) != 3 {
		t.Fatalf("drain dq = %d, %v; want 3 (keep-1, dup-in-batch, keep-2)", len(drained), err)
	}
	retrySeqs, err := b.Send(ctx, "dq", []IncomingMessage{bigMsg("retry-1"), bigMsg("retry-2")})
	if err != nil {
		t.Fatalf("retry Send(retry-1, retry-2) error: %v", err)
	}
	if len(retrySeqs) != 2 || retrySeqs[0] == 0 || retrySeqs[1] == 0 {
		t.Fatalf("retry seqs = %v, want both non-zero (not dropped as duplicates)", retrySeqs)
	}
	got, err := b.Receive(ctx, dqAddr, 10, ReceiveAndDelete)
	if err != nil || len(got) != 2 {
		t.Fatalf("receive retried messages = %d, %v; want 2", len(got), err)
	}

	// 2. Dedup topic with a filtered session-enabled subscription: a 1-message
	// batch without SessionID matches the filter AFTER RecordMessageID runs and
	// fails with ErrSessionRequired; retrying with the same MessageID + SessionID
	// must succeed! Also test >3 failing batches to exercise per-batch fallback.
	dtProps := DefaultProperties(KindTopic)
	dtProps.RequiresDuplicateDetection = true
	dtProps.DuplicateDetectionHistoryTimeWindow = time.Hour
	if _, err := b.CreateTopic(ctx, "dt", dtProps); err != nil {
		t.Fatal(err)
	}
	if _, err := b.CreateSubscription(ctx, "dt", "all", DefaultProperties(KindSubscription)); err != nil {
		t.Fatal(err)
	}
	vipProps := DefaultProperties(KindSubscription)
	vipProps.RequiresSession = true
	if _, err := b.CreateSubscription(ctx, "dt", "vip-sess", vipProps); err != nil {
		t.Fatal(err)
	}
	if err := b.SetRules(ctx, "dt/Subscriptions/vip-sess", []Rule{{
		Name:   "vip",
		Filter: RuleFilter{Kind: FilterSQL, SQL: "kind = 'vip'"},
	}}); err != nil {
		t.Fatal(err)
	}

	vipNoSess := func(id string) IncomingMessage {
		return testMsg{id: id, body: "vip-" + id, props: encoding.Map{{Key: "kind", Value: "vip"}}}.incoming(t)
	}
	vipWithSess := func(id, sess string) IncomingMessage {
		return testMsg{id: id, session: sess, body: "vip-" + id, props: encoding.Map{{Key: "kind", Value: "vip"}}}.incoming(t)
	}
	normalMsg := func(id string) IncomingMessage {
		return testMsg{id: id, body: "norm-" + id, props: encoding.Map{{Key: "kind", Value: "normal"}}}.incoming(t)
	}

	// Batch 0..3 fail after RecordMessageID (triggering batched retries + fallback),
	// while batch 4 uses the SAME MessageID as failed batch 0 WITH a session!
	tres := b.SendMany(ctx, "dt", [][]IncomingMessage{
		{vipNoSess("vip-shared")}, // 0: fails ErrSessionRequired after dedup
		{vipNoSess("vip-fail-1")}, // 1: fails ErrSessionRequired after dedup
		{vipNoSess("vip-fail-2")}, // 2: fails ErrSessionRequired after dedup
		{vipNoSess("vip-fail-3")}, // 3: fails ErrSessionRequired after dedup (triggers fallback)
		{vipWithSess("vip-shared", "s1")},
		{normalMsg("norm-ok")},
	})
	for i := range 4 {
		if !errors.Is(tres[i].Err, ErrSessionRequired) {
			t.Errorf("topic batch %d err = %v, want ErrSessionRequired", i, tres[i].Err)
		}
	}
	if tres[4].Err != nil || len(tres[4].Seqs) != 1 || tres[4].Seqs[0] == 0 {
		t.Fatalf("topic batch 4 (same id as failed batch 0) = %+v, want accepted non-dup", tres[4])
	}
	if tres[5].Err != nil || len(tres[5].Seqs) != 1 || tres[5].Seqs[0] == 0 {
		t.Fatalf("topic batch 5 = %+v, want success", tres[5])
	}

	// Retry vip-fail-1..3 with SessionIDs: none of them may be dropped as duplicates.
	rseqs, err := b.Send(ctx, "dt", []IncomingMessage{
		vipWithSess("vip-fail-1", "s1"),
		vipWithSess("vip-fail-2", "s1"),
		vipWithSess("vip-fail-3", "s1"),
	})
	if err != nil {
		t.Fatalf("retry Send(vip-fail-1..3): %v", err)
	}
	for i, s := range rseqs {
		if s == 0 {
			t.Errorf("retried vip-fail-%d got seq 0 (leaked duplicate)", i+1)
		}
	}
	vipAddr, _ := b.Resolve("dt/Subscriptions/vip-sess")
	c, err := b.Counts(ctx, vipAddr.String())
	if err != nil {
		t.Fatal(err)
	}
	if c.Active != 4 { // vip-shared + vip-fail-1..3
		t.Errorf("vip-sess Active = %d, want 4", c.Active)
	}
}

func TestFinalLocksTrackedBeyondTimerBatch(t *testing.T) {
	b, clock := newTestBroker(t)
	ctx := context.Background()
	newQueue(t, b, "bigq", func(p *Properties) {
		p.MaxDeliveryCount = 1
		p.LockDuration = 10 * time.Second
	})

	const total = timerBatch + 150 // 650 > timerBatch (500)
	msgs := make([]IncomingMessage, total)
	for i := range total {
		msgs[i] = IncomingMessage{Payload: testPayload(t, fmt.Sprintf("m-%d", i))}
	}
	if _, err := b.Send(ctx, "bigq", msgs); err != nil {
		t.Fatalf("Send(%d): %v", total, err)
	}

	addr, _ := b.Resolve("bigq")
	received := 0
	for received < total {
		ds, err := b.Receive(ctx, addr, 200, PeekLock)
		if err != nil {
			t.Fatalf("Receive: %v", err)
		}
		if len(ds) == 0 {
			break
		}
		received += len(ds)
	}
	if received != total {
		t.Fatalf("received = %d, want %d", received, total)
	}

	// Expire all 650 locks at once and run the timer sweep.
	last := clock.Now().UnixMilli()
	clock.Advance(15 * time.Second)
	now := clock.Now().UnixMilli()
	if _, err := b.processTimers(ctx, last, now); err != nil {
		t.Fatalf("processTimers: %v", err)
	}

	c, err := b.Counts(ctx, "bigq")
	if err != nil {
		t.Fatal(err)
	}
	if c.Active != 0 || c.DeadLetter != total {
		t.Fatalf("Counts after sweep = %+v, want Active=0 DeadLetter=%d", c, total)
	}
	if addr.Entity.state.hasFinalLocks.Load() {
		t.Errorf("hasFinalLocks = true after all %d locks dead-lettered, want false", total)
	}
}

func TestChangedReturnsClosedChannelForDeletedEntity(t *testing.T) {
	b, _ := newTestBroker(t)
	ctx := context.Background()
	newQueue(t, b, "ephemeral", nil)
	addr, err := b.Resolve("ephemeral")
	if err != nil {
		t.Fatal(err)
	}

	chLive := b.Changed(addr.Entity)
	select {
	case <-chLive:
		t.Fatal("Changed() on live entity was already closed")
	default:
	}

	if err := b.DeleteEntity(ctx, "ephemeral"); err != nil {
		t.Fatal(err)
	}

	// Prior waiter is closed by DeleteEntity.
	select {
	case <-chLive:
	default:
		t.Fatal("prior Changed() channel was not closed on DeleteEntity")
	}

	// Calling Changed() AFTER deletion must return an already-closed channel,
	// never a fresh unclosed channel on the dead entityState.
	chDeleted := b.Changed(addr.Entity)
	select {
	case <-chDeleted:
	default:
		t.Fatal("Changed() on deleted entity returned an unclosed channel")
	}

	// Also check SwapStore when an entity does not exist in the new store.
	newQueue(t, b, "swapped-out", nil)
	swapAddr, err := b.Resolve("swapped-out")
	if err != nil {
		t.Fatal(err)
	}
	st2, err := store.Open(ctx, store.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st2.Close() })
	if err := b.SwapStore(ctx, st2); err != nil {
		t.Fatal(err)
	}
	chSwapped := b.Changed(swapAddr.Entity)
	select {
	case <-chSwapped:
	default:
		t.Fatal("Changed() on entity missing after SwapStore returned an unclosed channel")
	}
}

func TestNeedsDLQScanClearedOnLoadedSessionEntity(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	clock := &fakeClock{now: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)}

	b1, err := New(ctx, st, Options{Now: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	props := DefaultProperties(KindQueue)
	props.RequiresSession = true
	props.MaxDeliveryCount = 2
	props.LockDuration = 30 * time.Second
	if _, err := b1.CreateQueue(ctx, "sq", props); err != nil {
		t.Fatal(err)
	}
	if _, err := b1.Send(ctx, "sq", []IncomingMessage{
		testMsg{id: "a1", session: "s1", body: "a1"}.incoming(t),
		testMsg{id: "b1", session: "s2", body: "b1"}.incoming(t),
	}); err != nil {
		t.Fatal(err)
	}
	addr1, _ := b1.Resolve("sq")

	// Session s2: burn attempt 1 and hold attempt 2 (DeliveryCount == MaxDeliveryCount) across restart.
	s2Lock, err := b1.AcceptSession(ctx, addr1, "s2")
	if err != nil {
		t.Fatal(err)
	}
	ds2, err := b1.ReceiveSession(ctx, s2Lock, 1, PeekLock)
	if err != nil || len(ds2) != 1 {
		t.Fatalf("s2 Receive 1: %d, %v", len(ds2), err)
	}
	if err := b1.Abandon(ctx, addr1, ds2[0].LockToken, nil); err != nil {
		t.Fatal(err)
	}
	ds2, err = b1.ReceiveSession(ctx, s2Lock, 1, PeekLock)
	if err != nil || len(ds2) != 1 || ds2[0].DeliveryCount != 2 {
		t.Fatalf("s2 Receive 2: %+v, %v", ds2, err)
	}
	// Close b1 without releasing s2 so s2 stays locked in SQLite across restart.
	if err := b1.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen broker from the same store (simulates restart from disk).
	b2, err := New(ctx, st, Options{Now: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b2.Close() })
	addr2, _ := b2.Resolve("sq")
	if !addr2.Entity.state.needsDLQScan.Load() {
		t.Fatal("loaded entity should initially have needsDLQScan=true")
	}

	// Accept and release session s1: must perform one-time full scan, track s2's
	// pre-existing final lock, and clear needsDLQScan to false!
	s1Lock, err := b2.AcceptSession(ctx, addr2, "s1")
	if err != nil {
		t.Fatal(err)
	}
	ds1, err := b2.ReceiveSession(ctx, s1Lock, 1, PeekLock)
	if err != nil || len(ds1) != 1 {
		t.Fatalf("s1 Receive: %d, %v", len(ds1), err)
	}
	if err := b2.Complete(ctx, addr2, ds1[0].LockToken); err != nil {
		t.Fatal(err)
	}
	if err := b2.ReleaseSession(ctx, s1Lock); err != nil {
		t.Fatal(err)
	}
	if addr2.Entity.state.needsDLQScan.Load() {
		t.Fatal("needsDLQScan stayed true after ReleaseSession on loaded session entity")
	}
	if !addr2.Entity.state.hasFinalLocks.Load() {
		t.Fatal("s2's pre-existing final lock was not retracked during one-time scan")
	}

	// Now let s2's session lock expire and accept s2 again: even with needsDLQScan=false,
	// s2's message must be dead-lettered via finalLocks!
	clock.Advance(45 * time.Second)
	s2Lock2, err := b2.AcceptSession(ctx, addr2, "s2")
	if err != nil {
		t.Fatal(err)
	}
	defer b2.ReleaseSession(ctx, s2Lock2)

	c, err := b2.Counts(ctx, "sq")
	if err != nil {
		t.Fatal(err)
	}
	if c.Active != 0 || c.DeadLetter != 1 {
		t.Fatalf("Counts = %+v, want Active=0 DeadLetter=1", c)
	}
}

func TestTopicMultiActionBatchSequenceMonotonicity(t *testing.T) {
	b, _ := newTestBroker(t)
	ctx := context.Background()
	newTopic(t, b, "t", map[string][]Rule{
		"s": {
			{Name: "r1", Filter: RuleFilter{Kind: FilterTrue}, Action: "SET copy = 'a'"},
			{Name: "r2", Filter: RuleFilter{Kind: FilterTrue}, Action: "SET copy = 'b'"},
		},
	})

	// 1. Broker.Send batch of 3 messages -> 6 copies must be strictly monotonic.
	batch := []IncomingMessage{
		testMsg{id: "m1", body: "m1"}.incoming(t),
		testMsg{id: "m2", body: "m2"}.incoming(t),
		testMsg{id: "m3", body: "m3"}.incoming(t),
	}
	seqs, err := b.Send(ctx, "t", batch)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if len(seqs) != 3 || !(seqs[0] < seqs[1] && seqs[1] < seqs[2]) {
		t.Fatalf("Send seqs = %v, want strictly increasing", seqs)
	}
	// Expected: m1 -> (1, 2), m2 -> (3, 4), m3 -> (5, 6), so Send returns [1, 3, 5].
	if seqs[0] != 1 || seqs[1] != 3 || seqs[2] != 5 {
		t.Fatalf("Send seqs = %v, want [1 3 5]", seqs)
	}

	// 2. Broker.SendMany batch of 2 deliveries -> 4 copies must continue monotonically.
	sres := b.SendMany(ctx, "t", [][]IncomingMessage{
		{testMsg{id: "m4", body: "m4"}.incoming(t)},
		{testMsg{id: "m5", body: "m5"}.incoming(t)},
	})
	if sres[0].Err != nil || sres[1].Err != nil {
		t.Fatalf("SendMany errs = %+v", sres)
	}
	if sres[0].Seqs[0] != 7 || sres[1].Seqs[0] != 9 {
		t.Fatalf("SendMany seqs = %v / %v, want [7] / [9]", sres[0].Seqs, sres[1].Seqs)
	}

	subAddr, _ := b.Resolve("t/Subscriptions/s")
	ds, err := b.Peek(ctx, subAddr, 0, 20, "")
	if err != nil || len(ds) != 10 {
		t.Fatalf("Peek(s) = %d, %v; want 10", len(ds), err)
	}
	wantBodies := []string{"m1", "m1", "m2", "m2", "m3", "m3", "m4", "m4", "m5", "m5"}
	for i, d := range ds {
		if d.SequenceNumber != int64(i+1) {
			t.Errorf("copy[%d] seq = %d, want %d", i, d.SequenceNumber, i+1)
		}
		if body := string(decode(t, d.Payload).Data[0]); body != wantBodies[i] {
			t.Errorf("copy[%d] body = %q, want %q", i, body, wantBodies[i])
		}
	}
}

func TestEnvMessageFindUserPropertyThresholdAndBatchReuse(t *testing.T) {
	b, _ := newTestBroker(t)
	ctx := context.Background()

	// Unit check: <=16 props stays linear-scan (zero map allocs); >16 props builds and reuses maps.
	mkProps := func(n int, marker string) encoding.Map {
		m := make(encoding.Map, 0, n)
		for i := range n {
			m = append(m, encoding.MapEntry{Key: fmt.Sprintf("Prop%02d", i), Value: fmt.Sprintf("%s-%d", marker, i)})
		}
		return m
	}

	v16 := &envMessage{env: &frames.Envelope{ApplicationProperties: mkProps(16, "a")}}
	if val, ok := v16.Property(filter.User, "prop15"); !ok || val != "a-15" {
		t.Fatalf("16-prop lookup = (%v, %v), want (a-15, true)", val, ok)
	}
	if v16.exactIdx != nil || v16.lowerIdx != nil || v16.indexed {
		t.Fatalf("16-prop lookup unexpectedly allocated index maps")
	}

	v20 := &envMessage{env: &frames.Envelope{ApplicationProperties: mkProps(20, "b")}}
	if val, ok := v20.Property(filter.User, "prop19"); !ok || val != "b-19" {
		t.Fatalf("20-prop lookup = (%v, %v), want (b-19, true)", val, ok)
	}
	if !v20.indexed || v20.exactIdx == nil || v20.lowerIdx == nil {
		t.Fatalf("20-prop lookup did not populate index maps")
	}
	// Resetting indexed=false and swapping env must clear & reuse maps with no stale keys!
	v20.env = &frames.Envelope{ApplicationProperties: append(mkProps(18, "c"), encoding.MapEntry{Key: "OnlyNew", Value: "yes"})}
	v20.indexed = false
	if _, ok := v20.Property(filter.User, "Prop19"); ok {
		t.Fatalf("stale key Prop19 leaked after map clear/reuse")
	}
	if val, ok := v20.Property(filter.User, "onlynew"); !ok || val != "yes" {
		t.Fatalf("OnlyNew lookup = (%v, %v), want (yes, true)", val, ok)
	}

	// End-to-end topic batch with >16 props AND topic->topic forwarding reentrancy.
	newTopic(t, b, "t-dst", map[string][]Rule{
		"dst-sub": {{
			Name:   "dst-match",
			Filter: RuleFilter{Kind: FilterSQL, SQL: "OnlyInDst = 'yes'"},
		}},
	})
	if _, err := b.CreateTopic(ctx, "t-src", DefaultProperties(KindTopic)); err != nil {
		t.Fatal(err)
	}
	// Sub 1 on t-src forwards to t-dst; Sub 2 on t-src is evaluated AFTER Sub 1's forward!
	fwdProps := DefaultProperties(KindSubscription)
	fwdProps.ForwardTo = "t-dst"
	if _, err := b.CreateSubscription(ctx, "t-src", "a-fwd", fwdProps); err != nil {
		t.Fatal(err)
	}
	if err := b.SetRules(ctx, "t-src/Subscriptions/a-fwd", []Rule{{
		Name:   "fwd-rule",
		Filter: RuleFilter{Kind: FilterSQL, SQL: "Prop18 = 'batch-18'"},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.CreateSubscription(ctx, "t-src", "b-local", DefaultProperties(KindSubscription)); err != nil {
		t.Fatal(err)
	}
	if err := b.SetRules(ctx, "t-src/Subscriptions/b-local", []Rule{{
		Name:   "local-rule",
		Filter: RuleFilter{Kind: FilterSQL, SQL: "Prop19 = 'batch-19'"},
	}}); err != nil {
		t.Fatal(err)
	}

	p1 := append(mkProps(20, "batch"), encoding.MapEntry{Key: "OnlyInDst", Value: "yes"})
	p2 := mkProps(19, "other") // lacks Prop19 and OnlyInDst
	if _, err := b.Send(ctx, "t-src", []IncomingMessage{
		testMsg{id: "1", body: "one", props: p1}.incoming(t),
		testMsg{id: "2", body: "two", props: p2}.incoming(t),
	}); err != nil {
		t.Fatalf("Send(t-src): %v", err)
	}
	if c, _ := b.Counts(ctx, "t-dst/Subscriptions/dst-sub"); c.Active != 1 {
		t.Errorf("dst-sub Active = %d, want 1", c.Active)
	}
	if c, _ := b.Counts(ctx, "t-src/Subscriptions/b-local"); c.Active != 1 {
		t.Errorf("b-local Active = %d, want 1 (reentrant forward must not clobber filterView)", c.Active)
	}
}

func TestSettleAllAtomicRollback(t *testing.T) {
	b, _ := newTestBroker(t)
	ctx := context.Background()
	newQueue(t, b, "q", nil)
	for i := range 3 {
		send(t, b, "q", testMsg{body: fmt.Sprintf("m%d", i)})
	}
	addr, _ := b.Resolve("q")
	ds, err := b.Receive(ctx, addr, 3, PeekLock)
	if err != nil || len(ds) != 3 {
		t.Fatalf("Receive: %d, %v", len(ds), err)
	}

	badTok := LockToken{0xde, 0xad}
	// Earlier token invalid: later valid token must NOT be settled.
	if err := b.SettleAll(ctx, addr, []LockToken{badTok, ds[0].LockToken}, Settlement{Kind: SettleComplete}); !errors.Is(err, ErrLockLost) {
		t.Fatalf("SettleAll([bad, good]) = %v, want ErrLockLost", err)
	}
	// Later token invalid: earlier valid token must be rolled back.
	if err := b.SettleAll(ctx, addr, []LockToken{ds[0].LockToken, badTok}, Settlement{Kind: SettleComplete}); !errors.Is(err, ErrLockLost) {
		t.Fatalf("SettleAll([good, bad]) = %v, want ErrLockLost", err)
	}
	// Duplicate valid token in same call: must fail and roll back cleanly.
	if err := b.SettleAll(ctx, addr, []LockToken{ds[0].LockToken, ds[0].LockToken}, Settlement{Kind: SettleComplete}); !errors.Is(err, ErrLockLost) {
		t.Fatalf("SettleAll([dup, dup]) = %v, want ErrLockLost", err)
	}
	// Non-complete (Defer) with later bad token must roll back earlier Defer too.
	if err := b.SettleAll(ctx, addr, []LockToken{ds[0].LockToken, badTok}, Settlement{Kind: SettleDefer}); !errors.Is(err, ErrLockLost) {
		t.Fatalf("SettleAll(Defer [good, bad]) = %v, want ErrLockLost", err)
	}

	c, _ := b.Counts(ctx, "q")
	if c.Active != 3 || c.Deferred != 0 {
		t.Fatalf("Counts after failed SettleAll calls = %+v, want Active=3 Deferred=0", c)
	}

	// All valid tokens succeed atomically.
	if err := b.SettleAll(ctx, addr, []LockToken{ds[0].LockToken, ds[1].LockToken, ds[2].LockToken}, Settlement{Kind: SettleComplete}); err != nil {
		t.Fatalf("SettleAll(all valid) = %v", err)
	}
	c, _ = b.Counts(ctx, "q")
	if c.Active != 0 {
		t.Fatalf("Counts after valid SettleAll = %+v, want Active=0", c)
	}
}

func TestDeleteEntityForgetsMetricsAfterDrain(t *testing.T) {
	b, clock := newTestBroker(t)
	ctx := context.Background()

	hasTotalEntity := func(entity string) bool {
		counters, _, err := b.MetricTotals(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range counters {
			if c.Entity == entity {
				return true
			}
		}
		return false
	}

	// 1. Mixed-case queue deletion: undrained samples survive deletion, flush
	// persists them to the store, and Drain prunes the entity from entMap.
	newQueue(t, b, "EphemeralQueue", nil)
	send(t, b, "EphemeralQueue", testMsg{body: "a"}, testMsg{body: "b"})
	if !hasTotalEntity("ephemeralqueue") {
		t.Fatal("ephemeralqueue missing from MetricTotals before delete")
	}
	if err := b.DeleteEntity(ctx, "EphemeralQueue"); err != nil {
		t.Fatal(err)
	}
	// Undrained samples are still visible before the minute closes.
	if got := sum(readMetrics(t, b, clock, "EphemeralQueue")[metrics.IncomingMessages]); got != 2 {
		t.Fatalf("IncomingMessages right after delete = %d, want 2", got)
	}
	clock.Advance(2 * time.Minute)
	if err := b.flushMetrics(ctx, clock.Now(), false); err != nil {
		t.Fatal(err)
	}
	if hasTotalEntity("ephemeralqueue") {
		t.Fatal("ephemeralqueue was not pruned from Recorder after DeleteEntity + flush")
	}
	// Flushed samples remain queryable in historical store metrics.
	if got := sum(readMetrics(t, b, clock, "EphemeralQueue")[metrics.IncomingMessages]); got != 2 {
		t.Fatalf("historical IncomingMessages after flush = %d, want 2", got)
	}

	// Recreating the same entity name works cleanly.
	newQueue(t, b, "EphemeralQueue", nil)
	send(t, b, "EphemeralQueue", testMsg{body: "c"})
	if !hasTotalEntity("ephemeralqueue") {
		t.Fatal("recreated ephemeralqueue missing from MetricTotals")
	}

	// 2. Deleting a topic forgets BOTH the topic and its cascaded subscriptions.
	newTopic(t, b, "EphemeralTopic", map[string][]Rule{"SubA": nil, "SubB": nil})
	send(t, b, "EphemeralTopic", testMsg{body: "t1"})
	subAddr, err := b.Resolve("EphemeralTopic/Subscriptions/SubA")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Receive(ctx, subAddr, 1, ReceiveAndDelete); err != nil {
		t.Fatal(err)
	}
	if !hasTotalEntity("ephemeraltopic") || !hasTotalEntity("ephemeraltopic/subscriptions/suba") {
		t.Fatal("topic or sub missing from MetricTotals before delete")
	}
	if err := b.DeleteEntity(ctx, "EphemeralTopic"); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Minute)
	if err := b.flushMetrics(ctx, clock.Now(), false); err != nil {
		t.Fatal(err)
	}
	for _, ent := range []string{"ephemeraltopic", "ephemeraltopic/subscriptions/suba", "ephemeraltopic/subscriptions/subb"} {
		if hasTotalEntity(ent) {
			t.Errorf("%q was not pruned after cascaded topic deletion", ent)
		}
	}

	// 3. Auto-deleted idle entity also forgets its metrics.
	newQueue(t, b, "IdleQueue", func(p *Properties) { p.AutoDeleteOnIdle = time.Minute })
	send(t, b, "IdleQueue", testMsg{body: "idle"})
	clock.Advance(2 * time.Minute)
	if _, err := b.sweepIdle(ctx, clock.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Minute)
	if err := b.flushMetrics(ctx, clock.Now(), false); err != nil {
		t.Fatal(err)
	}
	if hasTotalEntity("idlequeue") {
		t.Fatal("idlequeue was not pruned after auto-delete on idle")
	}

	// 4. SwapStore forgets entities absent from the new store.
	st2, err := store.Open(ctx, store.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st2.Close() })
	if err := b.SwapStore(ctx, st2); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Minute)
	if err := b.flushMetrics(ctx, clock.Now(), false); err != nil {
		t.Fatal(err)
	}
	if hasTotalEntity("ephemeralqueue") {
		t.Fatal("ephemeralqueue was not pruned after SwapStore")
	}
}
