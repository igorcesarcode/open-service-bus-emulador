package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/filter"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/metrics"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/store"
)

func TestSendManyErrorIsolation(t *testing.T) {
	b, clock := newTestBroker(t)
	ctx := context.Background()
	newQueue(t, b, "q", func(p *Properties) {
		p.MaxSizeInMegabytes = 1
		p.MaxMessageSizeInKilobytes = 400
		p.EnablePartitioning = false
	})
	newQueue(t, b, "sq", func(p *Properties) { p.RequiresSession = true })

	small := func(body string) IncomingMessage { return testMsg{body: body}.incoming(t) }
	med := func(id string) IncomingMessage { return testMsg{body: strings.Repeat("a", 350<<10), id: id}.incoming(t) }
	huge := testMsg{body: strings.Repeat("x", 450<<10), id: "huge"}.incoming(t)

	// Wait briefly for initial timer sweep so Writes() delta is exact.
	time.Sleep(50 * time.Millisecond)
	writes := b.store.Get().Writes
	before := writes()

	clock.Advance(5 * time.Minute)
	batches := [][]IncomingMessage{
		{med("m1")},                   // 0: ok (~350 KB)
		{huge},                        // 1: ErrMessageTooLarge (pre-validated)
		{med("m2"), med("m3")},        // 2: ok (~700 KB -> total ~1050 KB? Wait: 350*3 = 1050 > 1024 -> over quota!)
		{small("s1"), small("s2")},    // 3: ok (~350 KB + tiny < 1 MB)
		{med("m4")},                   // 4: ok (~700 KB)
		{med("m5")},                   // 5: ErrQuotaExceeded (~1050 KB > 1 MB)
		{small("s3")},                 // 6: ok (still under 1 MB!)
	}
	res := b.SendMany(ctx, "q", batches)
	if got := writes() - before; got != 1 {
		t.Errorf("SendMany used %d store writes, want 1", got)
	}
	if len(res) != len(batches) {
		t.Fatalf("len(res) = %d, want %d", len(res), len(batches))
	}
	if res[0].Err != nil || len(res[0].Seqs) != 1 || res[0].Seqs[0] == 0 {
		t.Errorf("batch 0 = %+v, want success", res[0])
	}
	if !errors.Is(res[1].Err, ErrMessageTooLarge) {
		t.Errorf("batch 1 err = %v, want ErrMessageTooLarge", res[1].Err)
	}
	if !errors.Is(res[2].Err, ErrQuotaExceeded) {
		t.Errorf("batch 2 err = %v, want ErrQuotaExceeded", res[2].Err)
	}
	if res[3].Err != nil || len(res[3].Seqs) != 2 {
		t.Errorf("batch 3 = %+v, want 2 seqs", res[3])
	}
	if res[4].Err != nil || len(res[4].Seqs) != 1 {
		t.Errorf("batch 4 = %+v, want success", res[4])
	}
	if !errors.Is(res[5].Err, ErrQuotaExceeded) {
		t.Errorf("batch 5 err = %v, want ErrQuotaExceeded", res[5].Err)
	}
	if res[6].Err != nil || len(res[6].Seqs) != 1 {
		t.Errorf("batch 6 = %+v, want success", res[6])
	}

	// Verify exact messages committed (no partial messages from failed batch 2!).
	c, err := b.Counts(ctx, "q")
	if err != nil {
		t.Fatal(err)
	}
	if c.Active != 5 { // m1, s1, s2, m4, s3
		t.Errorf("Active = %d, want 5", c.Active)
	}
	// Verify in-memory AccessedAt is merged into Entity().
	ent, err := b.Entity("q")
	if err != nil {
		t.Fatal(err)
	}
	if !ent.AccessedAt.Equal(clock.Now().Truncate(time.Millisecond)) {
		t.Errorf("Entity().AccessedAt = %v, want %v", ent.AccessedAt, clock.Now())
	}

	// Verify metrics match per-delivery outcomes: 7 total (4 ok, 2 throttled, 1 user error), 5 messages.
	m := readMetrics(t, b, clock, "q")
	for name, want := range map[metrics.Name]int64{
		metrics.IncomingRequests:   7,
		metrics.SuccessfulRequests: 4,
		metrics.ThrottledRequests:  2,
		metrics.UserErrors:         1,
		metrics.IncomingMessages:   5,
	} {
		if got := sum(m[name]); got != want {
			t.Errorf("metric %s = %d, want %d", name, got, want)
		}
	}

	// Session error isolation in SendMany.
	sres := b.SendMany(ctx, "sq", [][]IncomingMessage{
		{testMsg{body: "ok1", session: "s1"}.incoming(t)},
		{testMsg{body: "nosess"}.incoming(t)},
		{testMsg{body: "ok2", session: "s2"}.incoming(t)},
	})
	if sres[0].Err != nil || !errors.Is(sres[1].Err, ErrSessionRequired) || sres[2].Err != nil {
		t.Errorf("session SendMany = %+v", sres)
	}
}

func TestSettleBatchIsolationAndMixedKinds(t *testing.T) {
	b, clock := newTestBroker(t)
	ctx := context.Background()
	newQueue(t, b, "q", func(p *Properties) { p.MaxDeliveryCount = 2 })
	for i := range 7 {
		send(t, b, "q", testMsg{body: fmt.Sprintf("m%d", i)})
	}
	addr, _ := b.Resolve("q")
	ds, err := b.Receive(ctx, addr, 7, PeekLock)
	if err != nil || len(ds) != 7 {
		t.Fatalf("Receive() = %d, %v", len(ds), err)
	}
	// Burn one attempt on ds[3] so abandoning it in SettleBatch hits MaxDeliveryCount.
	if err := b.Abandon(ctx, addr, ds[3].LockToken, nil); err != nil {
		t.Fatal(err)
	}
	ds3, err := b.Receive(ctx, addr, 1, PeekLock)
	if err != nil || len(ds3) != 1 {
		t.Fatalf("re-Receive ds[3] = %d, %v", len(ds3), err)
	}

	time.Sleep(50 * time.Millisecond)
	writes := b.store.Get().Writes
	before := writes()

	items := []BatchSettlement{
		{Token: ds[0].LockToken, Settlement: Settlement{Kind: SettleComplete}},
		{Token: ds[1].LockToken, Settlement: Settlement{Kind: SettleComplete}},
		{Token: ds[0].LockToken, Settlement: Settlement{Kind: SettleComplete}}, // duplicate in same batch -> ErrLockLost
		{Token: LockToken{1, 2, 3}, Settlement: Settlement{Kind: SettleComplete}},
		{Token: ds[2].LockToken, Settlement: Settlement{Kind: SettleDefer}},
		{Token: ds3[0].LockToken, Settlement: Settlement{Kind: SettleAbandon}}, // DeliveryCount==2 -> DLQ
		{Token: ds[4].LockToken, Settlement: Settlement{Kind: SettleAbandon, Props: encoding.Map{{Key: "retry", Value: true}}}},
		{Token: ds[5].LockToken, Settlement: Settlement{Kind: SettleRelease}},
		{Token: ds[6].LockToken, Settlement: Settlement{Kind: SettleDeadLetter, Reason: "Bad", Description: "nope"}},
		{Token: LockToken{9, 9, 9}, Settlement: Settlement{Kind: SettleAbandon}},
	}
	errs, batchErr := b.SettleBatch(ctx, addr, items)
	if batchErr != nil {
		t.Fatalf("SettleBatch() batchErr = %v", batchErr)
	}
	if got := writes() - before; got != 1 {
		t.Errorf("SettleBatch used %d store writes, want 1", got)
	}
	wantFail := map[int]bool{2: true, 3: true, 9: true}
	for i, e := range errs {
		if wantFail[i] {
			if !errors.Is(e, ErrLockLost) {
				t.Errorf("errs[%d] = %v, want ErrLockLost", i, e)
			}
		} else if e != nil {
			t.Errorf("errs[%d] = %v, want nil", i, e)
		}
	}

	c, err := b.Counts(ctx, "q")
	if err != nil {
		t.Fatal(err)
	}
	// Active: ds[4] (abandoned with prop) + ds[5] (released) = 2
	// Deferred: ds[2] = 1
	// DeadLetter: ds[3] (max delivery) + ds[6] (explicit DLQ) = 2
	if c.Active != 2 || c.Deferred != 1 || c.DeadLetter != 2 {
		t.Errorf("Counts = %+v, want Active=2 Deferred=1 DeadLetter=2", c)
	}

	// Verify ds[4] kept modified property and ds[5] kept DeliveryCount==1 after Release.
	got, err := b.Receive(ctx, addr, 5, ReceiveAndDelete)
	if err != nil || len(got) != 2 {
		t.Fatalf("Receive remaining = %d, %v", len(got), err)
	}
	if v, _ := decode(t, got[0].Payload).ApplicationProperties.Get("retry"); v != true || got[0].DeliveryCount != 2 {
		t.Errorf("ds[4] retry=%v delivery=%d", v, got[0].DeliveryCount)
	}
	if got[1].DeliveryCount != 1 {
		t.Errorf("ds[5] delivery=%d, want 1 after Release", got[1].DeliveryCount)
	}
	// Verify metrics recorded 10 requests (7 ok, 3 user errors).
	m := readMetrics(t, b, clock, "q")
	if sum(m[metrics.UserErrors]) != 3 {
		t.Errorf("UserErrors = %d, want 3", sum(m[metrics.UserErrors]))
	}
}

func TestReceiveAndDeleteSingleTxAndExpiredInBatch(t *testing.T) {
	b, clock := newTestBroker(t)
	ctx := context.Background()
	newQueue(t, b, "q", nil)

	// Send 5 messages; first has 1s TTL, rest infinite.
	exp := testMsg{body: "expired"}.incoming(t)
	exp.TimeToLive = time.Second
	msgs := []IncomingMessage{exp}
	for i := 1; i <= 4; i++ {
		msgs = append(msgs, testMsg{body: fmt.Sprintf("m%d", i)}.incoming(t))
	}
	if _, err := b.Send(ctx, "q", msgs); err != nil {
		t.Fatal(err)
	}
	clock.Advance(2 * time.Second) // msg 0 is now expired

	time.Sleep(50 * time.Millisecond)
	writes := b.store.Get().Writes
	before := writes()

	addr, _ := b.Resolve("q")
	// Ask for 3 messages: first candidate is expired, so loop fetches 2nd batch;
	// must NOT duplicate m1/m2 when flushing deleteIDs between iterations!
	ds, err := b.Receive(ctx, addr, 3, ReceiveAndDelete)
	if err != nil {
		t.Fatalf("Receive() error: %v", err)
	}
	if got := writes() - before; got != 1 {
		t.Errorf("ReceiveAndDelete used %d store writes, want 1", got)
	}
	if len(ds) != 3 {
		t.Fatalf("got %d deliveries, want 3", len(ds))
	}
	want := []string{"m1", "m2", "m3"}
	for i, d := range ds {
		if d.LockToken != (LockToken{}) || !d.LockedUntil.IsZero() {
			t.Errorf("delivery %d has non-zero lock token/expiry in ReceiveAndDelete", i)
		}
		if body := string(decode(t, d.Payload).Data[0]); body != want[i] {
			t.Errorf("delivery %d body = %q, want %q", i, body, want[i])
		}
	}
	// Only m4 remains.
	peek, err := b.Peek(ctx, addr, 0, 10, "")
	if err != nil || len(peek) != 1 || string(decode(t, peek[0].Payload).Data[0]) != "m4" {
		t.Errorf("remaining peek = %d, %v; want [m4]", len(peek), err)
	}
}

func TestFiniteTTLDoesNotThrashTimers(t *testing.T) {
	b, _ := newTestBroker(t)
	ctx := context.Background()
	newQueue(t, b, "q", func(p *Properties) {
		p.DefaultMessageTimeToLive = time.Hour
		p.LockDuration = time.Minute
	})
	// Let startup sweep finish and enter sleep.
	time.Sleep(100 * time.Millisecond)

	writes := b.store.Get().Writes
	before := writes()
	// Send 50 messages with 1h TTL and receive 25 with 1m lock.
	for i := range 50 {
		if _, err := b.Send(ctx, "q", []IncomingMessage{testMsg{body: fmt.Sprint(i)}.incoming(t)}); err != nil {
			t.Fatal(err)
		}
	}
	addr, _ := b.Resolve("q")
	ds, err := b.Receive(ctx, addr, 25, PeekLock)
	if err != nil || len(ds) != 25 {
		t.Fatalf("Receive() = %d, %v", len(ds), err)
	}
	// Neither sends nor locks (all > 5s maxTimerSleep) should have woken the timer loop.
	select {
	case <-b.poke:
		t.Error("timer loop was poked for distant 1h TTL / 1m lock")
	default:
	}
	if got := writes() - before; got != 51 {
		t.Errorf("writes = %d, want 51 (50 sends + 1 receive, no extra timer writes)", got)
	}
}

func TestDeadLetterSourceAndDLQForwardingSemantics(t *testing.T) {
	b, clock := newTestBroker(t)
	ctx := context.Background()

	// Destination DLQ queue (partitioned, 1h TTL).
	newQueue(t, b, "dlq-target", func(p *Properties) {
		p.EnablePartitioning = true
		p.DefaultMessageTimeToLive = time.Hour
	})
	// Source queue with short TTL, DLQ on expiry, forwarding dead letters to dlq-target.
	newQueue(t, b, "short", func(p *Properties) {
		p.DefaultMessageTimeToLive = time.Second
		p.DeadLetteringOnMessageExpiration = true
		p.ForwardDeadLetteredMessagesTo = "dlq-target"
	})
	// Source queue with local DLQ (no forwarding).
	newQueue(t, b, "local", func(p *Properties) { p.MaxDeliveryCount = 1 })

	// 1. Local DLQ leaves DeadLetterSource empty.
	send(t, b, "local", testMsg{body: "loc"})
	localAddr, _ := b.Resolve("local")
	lds, _ := b.Receive(ctx, localAddr, 1, PeekLock)
	if err := b.DeadLetter(ctx, localAddr, lds[0].LockToken, "LocalReason", "desc", nil); err != nil {
		t.Fatal(err)
	}
	localDLQ := drain(t, b, "local/$DeadLetterQueue")
	if len(localDLQ) != 1 || localDLQ[0].DeadLetterSource != "" {
		t.Fatalf("local DLQ DeadLetterSource = %q, want empty", localDLQ[0].DeadLetterSource)
	}

	// 2. TTL-expired message with explicit short Header.TTL and PartitionKey forwarded to dlq-target.
	ttl := 500 * time.Millisecond
	raw, err := frames.MarshalMessage(&frames.Message{
		Header:             &frames.Header{TTL: &ttl},
		MessageAnnotations: encoding.Map{{Key: annPartitionKey, Value: "pk-42"}},
		Properties:         &frames.Properties{MessageID: "exp-1"},
		Data:               [][]byte{[]byte("expired-body")},
	})
	if err != nil {
		t.Fatal(err)
	}
	seqs, err := b.Send(ctx, "short", []IncomingMessage{{Payload: raw, MessageID: "exp-1", PartitionKey: "pk-42", TimeToLive: ttl}})
	if err != nil {
		t.Fatal(err)
	}

	// Expire it via processTimers.
	last := b.nowMillis()
	clock.Advance(2 * time.Second)
	if _, err := b.processTimers(ctx, last, b.nowMillis()); err != nil {
		t.Fatal(err)
	}

	// Advance another 10s (far past original 500ms TTL, still well under dlq-target's 1h TTL)
	// and run processTimers again: forwarded message must NOT re-expire!
	last = b.nowMillis()
	clock.Advance(10 * time.Second)
	if _, err := b.processTimers(ctx, last, b.nowMillis()); err != nil {
		t.Fatal(err)
	}

	fwd := drain(t, b, "dlq-target")
	if len(fwd) != 1 {
		t.Fatalf("dlq-target got %d messages, want 1 (must not re-expire)", len(fwd))
	}
	if fwd[0].DeadLetterSource != "short" {
		t.Errorf("DeadLetterSource = %q, want %q", fwd[0].DeadLetterSource, "short")
	}
	if fwd[0].EffectiveTTL != time.Hour {
		t.Errorf("EffectiveTTL = %v, want 1h (destination TTL)", fwd[0].EffectiveTTL)
	}
	m := decode(t, fwd[0].Payload)
	if m.Header != nil && m.Header.TTL != nil {
		t.Errorf("forwarded Header.TTL = %v, want cleared nil", *m.Header.TTL)
	}
	if pk, _ := m.MessageAnnotations.Get(annPartitionKey); pk != "pk-42" {
		t.Errorf("PartitionKey = %v, want pk-42", pk)
	}
	if origSeq, _ := m.MessageAnnotations.Get(annEnqueuedSeq); origSeq != seqs[0] {
		t.Errorf("x-opt-enqueue-sequence-number = %v, want %d", origSeq, seqs[0])
	}
	if !fwd[0].Partitioned {
		t.Error("expected Partitioned == true on dlq-target delivery")
	}

	// 3. deadLetterNew (filter error & forward failure) honors ForwardDeadLetteredMessagesTo.
	newQueue(t, b, "dlq-filter", nil)
	newTopic(t, b, "ft", nil)
	sp := DefaultProperties(KindSubscription)
	sp.DeadLetteringOnFilterEvaluationExceptions = true
	sp.ForwardDeadLetteredMessagesTo = "dlq-filter"
	if _, err := b.CreateSubscription(ctx, "ft", "badsub", sp); err != nil {
		t.Fatal(err)
	}
	if err := b.SetRules(ctx, SubscriptionPath("ft", "badsub"), []Rule{sqlRule("bad", "sys.Nope = 1", "")}); err != nil {
		t.Fatal(err)
	}
	send(t, b, "ft", testMsg{body: "filter-boom"})
	gotFilter := drain(t, b, "dlq-filter")
	if len(gotFilter) != 1 || gotFilter[0].DeadLetterSource != "ft/Subscriptions/badsub" {
		t.Fatalf("dlq-filter = %d (dls=%q), want 1 from ft/Subscriptions/badsub", len(gotFilter), func() string {
			if len(gotFilter) > 0 {
				return gotFilter[0].DeadLetterSource
			}
			return ""
		}())
	}

	// 4. Cycle guard when ForwardDeadLetteredMessagesTo points back into a failing forwarder.
	newQueue(t, b, "self-dlq", func(p *Properties) {
		p.ForwardTo = "nonexistent"
		p.ForwardDeadLetteredMessagesTo = "self-dlq"
	})
	send(t, b, "self-dlq", testMsg{body: "cycle"})
	if got := drain(t, b, "self-dlq/$DeadLetterQueue"); len(got) != 1 {
		t.Errorf("self-dlq local DLQ = %d, want 1 (cycle guarded)", len(got))
	}
}

func TestSQLRuleActionsAndSystemProperties(t *testing.T) {
	b, clock := newTestBroker(t)
	ctx := context.Background()

	// Partitioned topic with finite DefaultMessageTimeToLive.
	tp := DefaultProperties(KindTopic)
	tp.EnablePartitioning = true
	tp.DefaultMessageTimeToLive = 30 * time.Minute
	if _, err := b.CreateTopic(ctx, "pt", tp); err != nil {
		t.Fatal(err)
	}
	sp := DefaultProperties(KindSubscription)
	sp.DefaultMessageTimeToLive = 10 * time.Minute
	if _, err := b.CreateSubscription(ctx, "pt", "s", sp); err != nil {
		t.Fatal(err)
	}
	rule := sqlRule("sys",
		"sys.PartitionKey = 'pk1' AND sys.ViaPartitionKey = 'vpk1' AND sys.State = 0 AND p5 = 'v5' AND P1 = 'v1'",
		"SET gotSeq = sys.SequenceNumber; SET gotEnq = sys.EnqueuedTimeUtc; SET gotExp = sys.ExpiresAtUtc; SET gotPk = sys.PartitionKey; SET gotVpk = sys.ViaPartitionKey; SET gotState = sys.State",
	)
	if err := b.SetRules(ctx, SubscriptionPath("pt", "s"), []Rule{rule}); err != nil {
		t.Fatal(err)
	}

	raw, err := frames.MarshalMessage(&frames.Message{
		Properties: &frames.Properties{MessageID: "m1"},
		MessageAnnotations: encoding.Map{
			{Key: annPartitionKey, Value: "pk1"},
			{Key: annViaPartitionKey, Value: "vpk1"},
		},
		// > 4 application properties to exercise lazy exact/lower indexing + exact-match priority.
		ApplicationProperties: encoding.Map{
			{Key: "p1", Value: "lower"},
			{Key: "P1", Value: "v1"},
			{Key: "p2", Value: "v2"},
			{Key: "p3", Value: "v3"},
			{Key: "p4", Value: "v4"},
			{Key: "p5", Value: "v5"},
		},
		Data: [][]byte{[]byte("hello")},
	})
	if err != nil {
		t.Fatal(err)
	}
	seqs, err := b.Send(ctx, "pt", []IncomingMessage{{
		Payload:         raw,
		MessageID:       "m1",
		PartitionKey:    "pk1",
		ViaPartitionKey: "vpk1",
	}})
	if err != nil {
		t.Fatal(err)
	}
	ds := drain(t, b, SubscriptionPath("pt", "s"))
	if len(ds) != 1 {
		t.Fatalf("got %d messages, want 1", len(ds))
	}
	m := decode(t, ds[0].Payload)
	if v, _ := m.ApplicationProperties.Get("gotSeq"); v != seqs[0] {
		t.Errorf("gotSeq = %v, want public seq %d", v, seqs[0])
	}
	if v, _ := m.ApplicationProperties.Get("gotEnq"); v != clock.Now().UTC() {
		t.Errorf("gotEnq = %v, want %v", v, clock.Now().UTC())
	}
	wantExp := clock.Now().UTC().Add(10 * time.Minute)
	if v, _ := m.ApplicationProperties.Get("gotExp"); v != wantExp {
		t.Errorf("gotExp = %v, want %v", v, wantExp)
	}
	if v, _ := m.ApplicationProperties.Get("gotPk"); v != "pk1" {
		t.Errorf("gotPk = %v, want pk1", v)
	}
	if v, _ := m.ApplicationProperties.Get("gotVpk"); v != "vpk1" {
		t.Errorf("gotVpk = %v, want vpk1", v)
	}
	if v, _ := m.ApplicationProperties.Get("gotState"); v != int64(0) {
		t.Errorf("gotState = %v, want 0", v)
	}

	// Test sys.DeadLetterSource filter on a DLQ-forward target topic.
	newTopic(t, b, "dlq-topic", map[string][]Rule{
		"from-orders": {sqlRule("src", "sys.DeadLetterSource = 'orders'", "SET dls = sys.DeadLetterSource")},
		"from-other":  {sqlRule("src", "sys.DeadLetterSource = 'other'", "")},
	})
	newQueue(t, b, "orders", func(p *Properties) {
		p.ForwardDeadLetteredMessagesTo = "dlq-topic"
	})
	send(t, b, "orders", testMsg{body: "bad"})
	oaddr, _ := b.Resolve("orders")
	ods, _ := b.Receive(ctx, oaddr, 1, PeekLock)
	if err := b.DeadLetter(ctx, oaddr, ods[0].LockToken, "Invalid", "oops", nil); err != nil {
		t.Fatal(err)
	}
	matched := drain(t, b, SubscriptionPath("dlq-topic", "from-orders"))
	if len(matched) != 1 || matched[0].DeadLetterSource != "orders" {
		t.Fatalf("from-orders got %d, want 1 with DeadLetterSource=orders", len(matched))
	}
	if v, _ := decode(t, matched[0].Payload).ApplicationProperties.Get("dls"); v != "orders" {
		t.Errorf("action dls = %v, want orders", v)
	}
	if other := drain(t, b, SubscriptionPath("dlq-topic", "from-other")); len(other) != 0 {
		t.Errorf("from-other got %d, want 0", len(other))
	}
}

func TestLapsedLockAndSessionUnlockDeadLetterMaxDelivery(t *testing.T) {
	b, clock := newTestBroker(t)
	ctx := context.Background()

	// 1. Non-session queue: lapsed lock at MaxDeliveryCount moves straight to DLQ on timer sweep.
	newQueue(t, b, "fwd-dlq", nil)
	newQueue(t, b, "q", func(p *Properties) {
		p.MaxDeliveryCount = 2
		p.LockDuration = time.Second
		p.ForwardDeadLetteredMessagesTo = "fwd-dlq"
	})
	send(t, b, "q", testMsg{body: "poison"})
	addr, _ := b.Resolve("q")
	// Attempt 1: lock lapses -> stays active.
	ds, _ := b.Receive(ctx, addr, 1, PeekLock)
	if len(ds) != 1 || ds[0].DeliveryCount != 1 {
		t.Fatalf("attempt 1 = %d", len(ds))
	}
	last := b.nowMillis()
	clock.Advance(2 * time.Second)
	if _, err := b.processTimers(ctx, last, b.nowMillis()); err != nil {
		t.Fatal(err)
	}
	if p, _ := b.Peek(ctx, addr, 0, 10, ""); len(p) != 1 {
		t.Fatalf("after attempt 1 lapse, active peek = %d, want 1", len(p))
	}
	// Attempt 2: lock lapses -> reaches MaxDeliveryCount -> dead-lettered & forwarded BEFORE any Receive!
	ds, _ = b.Receive(ctx, addr, 1, PeekLock)
	if len(ds) != 1 || ds[0].DeliveryCount != 2 {
		t.Fatalf("attempt 2 = %d", len(ds))
	}
	last = b.nowMillis()
	clock.Advance(2 * time.Second)
	if _, err := b.processTimers(ctx, last, b.nowMillis()); err != nil {
		t.Fatal(err)
	}
	if p, _ := b.Peek(ctx, addr, 0, 10, ""); len(p) != 0 {
		t.Errorf("after max delivery lapse, active peek = %d, want 0", len(p))
	}
	fwd := drain(t, b, "fwd-dlq")
	if len(fwd) != 1 || fwd[0].DeadLetterSource != "q" {
		t.Fatalf("fwd-dlq = %d, want 1 from q", len(fwd))
	}
	if r, _ := decode(t, fwd[0].Payload).ApplicationProperties.Get("DeadLetterReason"); r != ReasonMaxDeliveryCount {
		t.Errorf("DeadLetterReason = %v, want %s", r, ReasonMaxDeliveryCount)
	}

	// 2. Session queue: ReleaseSession dead-letters locked messages already at MaxDeliveryCount.
	newQueue(t, b, "sq", func(p *Properties) {
		p.RequiresSession = true
		p.MaxDeliveryCount = 1
		p.LockDuration = time.Minute
	})
	send(t, b, "sq", testMsg{body: "s1-msg", session: "s1"})
	saddr, _ := b.Resolve("sq")
	slock, err := b.AcceptSession(ctx, saddr, "s1")
	if err != nil {
		t.Fatal(err)
	}
	if sds, err := b.ReceiveSession(ctx, slock, 1, PeekLock); err != nil || len(sds) != 1 {
		t.Fatalf("ReceiveSession = %d, %v", len(sds), err)
	}
	if err := b.ReleaseSession(ctx, slock); err != nil {
		t.Fatal(err)
	}
	if p, _ := b.Peek(ctx, saddr, 0, 10, ""); len(p) != 0 {
		t.Errorf("session active peek after ReleaseSession at MaxDeliveryCount = %d, want 0", len(p))
	}
	if sdlq := drain(t, b, "sq/$DeadLetterQueue"); len(sdlq) != 1 {
		t.Errorf("session DLQ = %d, want 1", len(sdlq))
	}

	// 3. Session queue: AcceptSession after lapsed session lock dead-letters messages at MaxDeliveryCount.
	send(t, b, "sq", testMsg{body: "s2-msg", session: "s2"})
	slock2, err := b.AcceptSession(ctx, saddr, "s2")
	if err != nil {
		t.Fatal(err)
	}
	if sds, err := b.ReceiveSession(ctx, slock2, 1, PeekLock); err != nil || len(sds) != 1 {
		t.Fatalf("ReceiveSession s2 = %d, %v", len(sds), err)
	}
	clock.Advance(2 * time.Minute)
	if _, err := b.AcceptSession(ctx, saddr, "s2"); err != nil {
		t.Fatal(err)
	}
	if p, _ := b.Peek(ctx, saddr, 0, 10, "s2"); len(p) != 0 {
		t.Errorf("s2 active peek after AcceptSession lapse = %d, want 0", len(p))
	}
	if sdlq := drain(t, b, "sq/$DeadLetterQueue"); len(sdlq) != 1 {
		t.Errorf("s2 DLQ = %d, want 1", len(sdlq))
	}
}

func TestReceiveDeferredExpirySessionAndAbandonMaxDelivery(t *testing.T) {
	b, clock := newTestBroker(t)
	ctx := context.Background()

	// 1. Expired deferred message is dead-lettered (committed!) when ReceiveDeferred returns ErrMessageNotFound.
	newQueue(t, b, "dq", func(p *Properties) {
		p.DefaultMessageTimeToLive = 10 * time.Second
		p.DeadLetteringOnMessageExpiration = true
		p.MaxDeliveryCount = 2
	})
	send(t, b, "dq", testMsg{body: "exp-def"}, testMsg{body: "max-def"})
	daddr, _ := b.Resolve("dq")
	ds, _ := b.Receive(ctx, daddr, 2, PeekLock)
	if err := b.Defer(ctx, daddr, ds[0].LockToken, nil); err != nil {
		t.Fatal(err)
	}
	if err := b.Defer(ctx, daddr, ds[1].LockToken, nil); err != nil {
		t.Fatal(err)
	}

	// Abandon deferred message ds[1] on its 2nd delivery -> reaches MaxDeliveryCount -> DLQ!
	gotDef, err := b.ReceiveDeferred(ctx, daddr, []int64{ds[1].SequenceNumber}, PeekLock, "")
	if err != nil || len(gotDef) != 1 || gotDef[0].DeliveryCount != 2 {
		t.Fatalf("ReceiveDeferred ds[1] = %+v, %v", gotDef, err)
	}
	if err := b.Abandon(ctx, daddr, gotDef[0].LockToken, nil); err != nil {
		t.Fatal(err)
	}
	dlq1 := drain(t, b, "dq/$DeadLetterQueue")
	if len(dlq1) != 1 {
		t.Fatalf("DLQ after deferred Abandon at MaxDeliveryCount = %d, want 1", len(dlq1))
	}
	if r, _ := decode(t, dlq1[0].Payload).ApplicationProperties.Get("DeadLetterReason"); r != ReasonMaxDeliveryCount {
		t.Errorf("reason = %v, want %s", r, ReasonMaxDeliveryCount)
	}

	// Expire ds[0] and call ReceiveDeferred -> ErrMessageNotFound AND ds[0] is dead-lettered!
	clock.Advance(20 * time.Second)
	if _, err := b.ReceiveDeferred(ctx, daddr, []int64{ds[0].SequenceNumber}, PeekLock, ""); !errors.Is(err, ErrMessageNotFound) {
		t.Fatalf("ReceiveDeferred(expired) error = %v, want ErrMessageNotFound", err)
	}
	dlq2 := drain(t, b, "dq/$DeadLetterQueue")
	if len(dlq2) != 1 {
		t.Fatalf("DLQ after expired ReceiveDeferred = %d, want 1", len(dlq2))
	}
	if r, _ := decode(t, dlq2[0].Payload).ApplicationProperties.Get("DeadLetterReason"); r != ReasonTTLExpired {
		t.Errorf("reason = %v, want %s", r, ReasonTTLExpired)
	}

	// 2. Session-enabled ReceiveDeferred requires session lock and aligns LockedUntil.
	newQueue(t, b, "sdq", func(p *Properties) {
		p.RequiresSession = true
		p.LockDuration = time.Minute
	})
	send(t, b, "sdq", testMsg{body: "sdef", session: "s1"})
	saddr, _ := b.Resolve("sdq")
	slock, err := b.AcceptSession(ctx, saddr, "s1")
	if err != nil {
		t.Fatal(err)
	}
	sds, _ := b.ReceiveSession(ctx, slock, 1, PeekLock)
	if err := b.Defer(ctx, saddr, sds[0].LockToken, nil); err != nil {
		t.Fatal(err)
	}
	// Release session -> ReceiveDeferred must fail with ErrSessionLockLost!
	if err := b.ReleaseSession(ctx, slock); err != nil {
		t.Fatal(err)
	}
	if _, err := b.ReceiveDeferred(ctx, saddr, []int64{sds[0].SequenceNumber}, PeekLock, "s1"); !errors.Is(err, ErrSessionLockLost) {
		t.Fatalf("ReceiveDeferred without session lock = %v, want ErrSessionLockLost", err)
	}
	// Re-acquire session, advance 20s, and receive deferred -> LockedUntil must equal slock2.LockedUntil!
	slock2, err := b.AcceptSession(ctx, saddr, "s1")
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(20 * time.Second)
	sdef, err := b.ReceiveDeferred(ctx, saddr, []int64{sds[0].SequenceNumber}, PeekLock, "s1")
	if err != nil || len(sdef) != 1 {
		t.Fatalf("ReceiveDeferred with session lock = %d, %v", len(sdef), err)
	}
	if !sdef[0].LockedUntil.Equal(slock2.LockedUntil) {
		t.Errorf("deferred LockedUntil = %v, want session LockedUntil %v", sdef[0].LockedUntil, slock2.LockedUntil)
	}
}

func TestDeliveryMetadataAndTransactionalScheduling(t *testing.T) {
	b, clock := newTestBroker(t)
	ctx := context.Background()

	// 1. Capped EffectiveTTL + ViaPartitionKey + Forwarding EnqueuedSequenceNumber.
	newQueue(t, b, "dest", func(p *Properties) {
		p.DefaultMessageTimeToLive = 15 * time.Second
		p.EnablePartitioning = true
	})
	newQueue(t, b, "front", func(p *Properties) { p.ForwardTo = "dest" })

	im := testMsg{body: "capped"}.incoming(t)
	im.TimeToLive = time.Hour // exceeds dest's 15s default!
	im.ViaPartitionKey = "via-k"
	im.PartitionKey = "pk-1"
	if _, err := b.Send(ctx, "front", []IncomingMessage{im}); err != nil {
		t.Fatal(err)
	}
	got := drain(t, b, "dest")
	if len(got) != 1 {
		t.Fatalf("dest got %d, want 1", len(got))
	}
	if got[0].EffectiveTTL != 15*time.Second {
		t.Errorf("EffectiveTTL = %v, want 15s", got[0].EffectiveTTL)
	}
	if !got[0].Partitioned {
		t.Error("expected Partitioned == true")
	}
	msg := decode(t, got[0].Payload)
	if v, _ := msg.MessageAnnotations.Get(annViaPartitionKey); v != "via-k" {
		t.Errorf("x-opt-via-partition-key = %v, want via-k", v)
	}
	if v, _ := msg.MessageAnnotations.Get(annEnqueuedSeq); v != int64(1) {
		t.Errorf("x-opt-enqueue-sequence-number = %v, want 1", v)
	}

	// 2. Transactional scheduling & cancellation via ReserveScheduled + TxSchedule + TxCancelScheduled.
	later := testMsg{body: "tx-sched"}.incoming(t)
	later.ScheduledEnqueueTime = clock.Now().Add(time.Hour)
	later.PartitionKey = "pk-sched"
	seqs, err := b.ReserveScheduled(ctx, "front", []IncomingMessage{later})
	if err != nil || len(seqs) != 1 || seqs[0] == 0 {
		t.Fatalf("ReserveScheduled() = %v, %v", seqs, err)
	}
	// Before commit, nothing exists in dest.
	destAddr, _ := b.Resolve("dest")
	if p, _ := b.Peek(ctx, destAddr, 0, 10, ""); len(p) != 0 {
		t.Fatalf("uncommitted scheduled message appeared in peek: %d", len(p))
	}
	// Commit TxSchedule -> message appears with exact reserved sequence number!
	if err := b.Commit(ctx, []TxOp{TxSchedule("front", "", []IncomingMessage{later}, seqs)}); err != nil {
		t.Fatalf("Commit(TxSchedule) error: %v", err)
	}
	p, err := b.Peek(ctx, destAddr, 0, 10, "")
	if err != nil || len(p) != 1 || p[0].SequenceNumber != seqs[0] || p[0].State != MessageStateScheduled {
		t.Fatalf("Peek after TxSchedule = %+v, %v; want seq %d scheduled", p, err, seqs[0])
	}

	// Commit TxCancelScheduled -> scheduled message is removed!
	frontAddr, _ := b.Resolve("front")
	if err := b.Commit(ctx, []TxOp{TxCancelScheduled(frontAddr, seqs)}); err != nil {
		t.Fatalf("Commit(TxCancelScheduled) error: %v", err)
	}
	if p, _ := b.Peek(ctx, destAddr, 0, 10, ""); len(p) != 0 {
		t.Errorf("Peek after TxCancelScheduled = %d, want 0", len(p))
	}

	// TxSchedule + TxCancelScheduled in the SAME transaction cancels it atomically.
	seqs2, err := b.ReserveScheduled(ctx, "dest", []IncomingMessage{later})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Commit(ctx, []TxOp{
		TxSchedule("dest", "", []IncomingMessage{later}, seqs2),
		TxCancelScheduled(destAddr, seqs2),
	}); err != nil {
		t.Fatalf("Commit(same-tx schedule+cancel) error: %v", err)
	}
	if p, _ := b.Peek(ctx, destAddr, 0, 10, ""); len(p) != 0 {
		t.Errorf("Peek after same-tx schedule+cancel = %d, want 0", len(p))
	}
}

func TestSameRulesExported(t *testing.T) {
	now := time.Now()
	a := []Rule{{Name: "r1", Filter: RuleFilter{Kind: FilterSQL, SQL: "a = 1"}, CreatedAt: now}}
	b := []Rule{{Name: "r1", Filter: RuleFilter{Kind: FilterSQL, SQL: "a = 1"}, CreatedAt: now.Add(time.Hour)}}
	c := []Rule{{Name: "r1", Filter: RuleFilter{Kind: FilterSQL, SQL: "a = 2"}}}
	if !SameRules(a, b) {
		t.Error("SameRules(a, b) = false, want true")
	}
	if SameRules(a, c) {
		t.Error("SameRules(a, c) = true, want false")
	}
}

func TestConcurrentBrokerRaceStress(t *testing.T) {
	b, _ := newTestBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	newQueue(t, b, "q", func(p *Properties) {
		p.DefaultMessageTimeToLive = time.Hour
		p.LockDuration = 30 * time.Second
	})
	newTopic(t, b, "t", map[string][]Rule{
		"s1": {TrueRule("all")},
		"s2": {{Name: "corr", Filter: RuleFilter{Kind: FilterCorrelation, Correlation: &filter.CorrelationFilter{Subject: "hot"}}}},
	})
	qAddr, _ := b.Resolve("q")
	s1Addr, _ := b.Resolve(SubscriptionPath("t", "s1"))

	var wg sync.WaitGroup
	// Concurrent SendMany on queue.
	for g := range 4 {
		wg.Go(func() {
			for i := range 25 {
				batches := [][]IncomingMessage{
					{testMsg{body: fmt.Sprintf("g%d-%d-a", g, i)}.incoming(t)},
					{testMsg{body: fmt.Sprintf("g%d-%d-b", g, i)}.incoming(t)},
				}
				res := b.SendMany(ctx, "q", batches)
				for _, r := range res {
					if r.Err != nil {
						t.Errorf("SendMany err: %v", r.Err)
						return
					}
				}
			}
		})
	}
	// Concurrent PeekLock + SettleBatch on queue.
	for range 2 {
		wg.Go(func() {
			for range 40 {
				ds, err := b.Receive(ctx, qAddr, 8, PeekLock)
				if err != nil {
					t.Errorf("Receive PeekLock err: %v", err)
					return
				}
				if len(ds) == 0 {
					time.Sleep(time.Millisecond)
					continue
				}
				items := make([]BatchSettlement, len(ds))
				for i, d := range ds {
					items[i] = BatchSettlement{Token: d.LockToken, Settlement: Settlement{Kind: SettleComplete}}
				}
				if _, err := b.SettleBatch(ctx, qAddr, items); err != nil {
					t.Errorf("SettleBatch err: %v", err)
					return
				}
			}
		})
	}
	// Concurrent ReceiveAndDelete + Peek + Counts + Entity + EntityByID + Changed.
	wg.Go(func() {
		for range 40 {
			_ = b.Changed(qAddr.Entity)
			_, _ = b.Receive(ctx, qAddr, 4, ReceiveAndDelete)
			_, _ = b.Peek(ctx, qAddr, 0, 4, "")
			_, _ = b.Counts(ctx, "q")
			e, err := b.Entity("q")
			if err == nil {
				_, _ = b.EntityByID(e.ID())
			}
		}
	})
	// Concurrent topic Send + subscription receive + rule updates.
	wg.Go(func() {
		for i := range 30 {
			_, _ = b.Send(ctx, "t", []IncomingMessage{testMsg{body: fmt.Sprint(i), subject: "hot"}.incoming(t)})
			_, _ = b.Receive(ctx, s1Addr, 5, ReceiveAndDelete)
		}
	})
	wg.Go(func() {
		p := DefaultProperties(KindQueue)
		p.DefaultMessageTimeToLive = time.Hour
		for i := range 15 {
			p.MaxDeliveryCount = int32(5 + i%5)
			if _, err := b.UpdateEntity(ctx, "q", p); err != nil {
				t.Errorf("UpdateEntity err: %v", err)
				return
			}
		}
	})
	wg.Wait()
}

func BenchmarkSendMany64(b *testing.B) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Memory)
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	br, err := New(ctx, st, Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer br.Close()
	if _, err := br.CreateQueue(ctx, "q", DefaultProperties(KindQueue)); err != nil {
		b.Fatal(err)
	}
	payload, _ := frames.MarshalMessage(&frames.Message{
		Properties: &frames.Properties{MessageID: "bench"},
		Data:       [][]byte{make([]byte, 256)},
	})
	batches := make([][]IncomingMessage, 64)
	for i := range batches {
		batches[i] = []IncomingMessage{{Payload: payload, MessageID: "bench"}}
	}
	addr, _ := br.Resolve("q")

	b.ResetTimer()
	for b.Loop() {
		res := br.SendMany(ctx, "q", batches)
		if res[0].Err != nil {
			b.Fatal(res[0].Err)
		}
		_, _ = br.Receive(ctx, addr, 64, ReceiveAndDelete)
	}
}

func BenchmarkPeekLockSettleBatch64(b *testing.B) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Memory)
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	br, err := New(ctx, st, Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer br.Close()
	if _, err := br.CreateQueue(ctx, "q", DefaultProperties(KindQueue)); err != nil {
		b.Fatal(err)
	}
	payload, _ := frames.MarshalMessage(&frames.Message{
		Properties: &frames.Properties{MessageID: "bench"},
		Data:       [][]byte{make([]byte, 256)},
	})
	msgs := make([]IncomingMessage, 64)
	for i := range msgs {
		msgs[i] = IncomingMessage{Payload: payload, MessageID: "bench"}
	}
	addr, _ := br.Resolve("q")
	items := make([]BatchSettlement, 64)

	b.ResetTimer()
	for b.Loop() {
		if _, err := br.Send(ctx, "q", msgs); err != nil {
			b.Fatal(err)
		}
		ds, err := br.Receive(ctx, addr, 64, PeekLock)
		if err != nil || len(ds) != 64 {
			b.Fatalf("Receive = %d, %v", len(ds), err)
		}
		for i, d := range ds {
			items[i] = BatchSettlement{Token: d.LockToken, Settlement: Settlement{Kind: SettleComplete}}
		}
		if _, err := br.SettleBatch(ctx, addr, items); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCountsLockFree(b *testing.B) {
	ctx := context.Background()
	st, err := store.Open(ctx, store.Memory)
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	br, err := New(ctx, st, Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer br.Close()
	if _, err := br.CreateQueue(ctx, "q", DefaultProperties(KindQueue)); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for b.Loop() {
		if _, err := br.Counts(ctx, "q"); err != nil {
			b.Fatal(err)
		}
	}
}
