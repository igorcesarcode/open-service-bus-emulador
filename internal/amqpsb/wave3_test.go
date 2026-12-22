package amqpsb

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/auth"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/broker"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/store"
)

// TestPipelinedTransactionalDispositionBeforeDischarge verifies that a client
// pipelining a transactional Disposition followed immediately by a Discharge
// on $coordinator never races: the disposition is enlisted synchronously before
// Discharge can read tx.ops.
func TestPipelinedTransactionalDispositionBeforeDischarge(t *testing.T) {
	t.Parallel()
	b, _, h := newTestEnv(t, auth.Options{Mode: auth.ModeNone}, func(b *broker.Broker, _ *auth.Authority) {
		p := broker.DefaultProperties(broker.KindQueue)
		p.LockDuration = time.Minute
		if _, err := b.CreateQueue(context.Background(), "pipetx", p); err != nil {
			t.Fatal(err)
		}
	})

	ctx := context.Background()
	const iterations = 40
	msgs := make([]broker.IncomingMessage, iterations)
	for i := range iterations {
		msgs[i] = broker.IncomingMessage{
			Payload:   mustMarshalMsg(t, &frames.Message{Data: [][]byte{[]byte(fmt.Sprintf("m-%d", i))}}),
			MessageID: fmt.Sprintf("m-%d", i),
		}
	}
	if _, err := b.Send(ctx, "pipetx", msgs); err != nil {
		t.Fatal(err)
	}

	srv := &amqp.Server{Handler: h}
	pc := newPipeClient(t, srv)
	pc.openAndBegin()
	coord := pc.attachCoordinator()
	_, ferr := pc.attachReceiver("rx-pipe", "pipetx", frames.ReceiverSettleModeSecond, nil, "rx-pipe", iterations)
	if ferr != nil {
		t.Fatalf("attachReceiver: %v", ferr)
	}

	for i := range iterations {
		tr := pc.receiveTransfer()
		msgID := *tr.DeliveryID
		txnID := pc.declare(coord)

		settled := i%2 == 0 // Exercise both Settled=true and Settled=false pipelining.
		dischargePayload, err := frames.MarshalMessage(&frames.Message{
			Value:    &frames.Discharge{TxnID: txnID, Fail: false},
			HasValue: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		coordDelID := pc.nextID
		pc.nextID++
		var tag [4]byte
		binary.BigEndian.PutUint32(tag[:], coordDelID)
		zeroFmt := uint32(0)

		// Queue transactional Disposition AND Discharge Transfer back-to-back in ONE flush!
		pc.queueFrame(frames.TypeAMQP, 0, &frames.Disposition{
			Role:    frames.RoleReceiver,
			First:   msgID,
			Settled: settled,
			State:   &frames.TransactionalState{TxnID: txnID, Outcome: &frames.Accepted{}},
		}, nil)
		pc.queueFrame(frames.TypeAMQP, 0, &frames.Transfer{
			Handle: coord, DeliveryID: &coordDelID, DeliveryTag: tag[:],
			MessageFormat: &zeroFmt,
		}, dischargePayload)
		pc.flush()

		// Read back the coordinator's Disposition (and the message's unsettled echo when !settled).
		gotCoord := false
		gotEcho := settled
		for !gotCoord || !gotEcho {
			f := pc.readFrame()
			if tr2, ok := f.Body.(*frames.Transfer); ok {
				pc.pending = append(pc.pending, tr2)
				continue
			}
			disp, ok := f.Body.(*frames.Disposition)
			if !ok {
				continue
			}
			last := disp.First
			if disp.Last != nil {
				last = *disp.Last
			}
			if disp.Role == frames.RoleReceiver && coordDelID >= disp.First && coordDelID <= last {
				if _, ok := disp.State.(*frames.Accepted); !ok {
					t.Fatalf("iter %d: Discharge state = %T %+v, want Accepted", i, disp.State, disp.State)
				}
				gotCoord = true
			} else if disp.Role == frames.RoleSender && msgID >= disp.First && msgID <= last {
				if ts, ok := disp.State.(*frames.TransactionalState); !ok || ts.Outcome == nil {
					t.Fatalf("iter %d: msg disposition echo = %T %+v, want TransactionalState", i, disp.State, disp.State)
				}
				gotEcho = true
			}
		}
	}

	c, err := b.Counts(ctx, "pipetx")
	if err != nil {
		t.Fatal(err)
	}
	if c.Active != 0 {
		t.Fatalf("Active after %d pipelined txn dispositions + commits = %d, want 0", iterations, c.Active)
	}
}

// TestEnlistAfterDischargeRejectedAndNoLockLeak verifies every enlist* method
// checks tx.discharged under tx.mu and that racing Discharge against
// enlistReceiveDeferred never leaks deferred message locks.
func TestEnlistAfterDischargeRejectedAndNoLockLeak(t *testing.T) {
	t.Parallel()
	b, _, h := newTestEnv(t, auth.Options{Mode: auth.ModeNone}, func(b *broker.Broker, _ *auth.Authority) {
		p := broker.DefaultProperties(broker.KindQueue)
		p.LockDuration = time.Minute
		if _, err := b.CreateQueue(context.Background(), "q", p); err != nil {
			t.Fatal(err)
		}
	})
	ctx := context.Background()
	addr, _ := b.Resolve("q")

	// Seed a locked message and a deferred message on q.
	_, err := b.Send(ctx, "q", []broker.IncomingMessage{
		{Payload: mustMarshalMsg(t, &frames.Message{Data: [][]byte{[]byte("live")}}), MessageID: "live"},
		{Payload: mustMarshalMsg(t, &frames.Message{Data: [][]byte{[]byte("def")}}), MessageID: "def"},
	})
	if err != nil {
		t.Fatal(err)
	}
	ds, err := b.Receive(ctx, addr, 2, broker.PeekLock)
	if err != nil || len(ds) != 2 {
		t.Fatalf("Receive: %d, %v", len(ds), err)
	}
	if err := b.Defer(ctx, addr, ds[1].LockToken, nil); err != nil {
		t.Fatal(err)
	}
	defSeq := ds[1].SequenceNumber

	// Direct check: simulate a txn retrieved before table.take() and then discharged.
	tbl := &txnTable{}
	tx, _ := tbl.declare(time.Minute)
	tx.mu.Lock()
	tx.discharged = true
	tx.mu.Unlock()

	// Inject tbl into a context via synthetic handler lookup by keeping tx in tbl.txns
	// (simulating the race window where table.get returned tx just before Discharge ran).
	connData := &sync.Map{}
	connData.Store(txnKey{}, tbl)
	// Use a real pipe connection to get a proper amqp.ConnData context for table lookup.
	srv := &amqp.Server{Handler: h}
	pc := newPipeClient(t, srv)
	pc.openAndBegin()
	coord := pc.attachCoordinator()
	qMgmt, ferr := pc.attachSender("q-m", "q/$management", nil)
	if ferr != nil {
		t.Fatal(ferr)
	}
	if _, ferr := pc.attachReceiver("q-r", "q/$management", frames.ReceiverSettleModeFirst, nil, "q-rep", 64); ferr != nil {
		t.Fatal(ferr)
	}

	// Verify concurrent enlistReceiveDeferred vs Discharge over multiple rounds
	// never leaks deferred locks (message stays cleanly receivable afterwards).
	for round := range 20 {
		txnID := pc.declare(coord)
		// Run receive-by-sequence-number and Discharge concurrently via direct
		// handler methods using the connection's real txnTable.
		// First test via wire: discharge then attempt every enlist operation -> unknown-id.
		if st := pc.discharge(coord, txnID, true); st == nil {
			t.Fatalf("round %d: discharge nil", round)
		}
		// Post-discharge management RPCs must all report condTxnUnknownID.
		r, _ := pc.mgmtRPC(qMgmt, "q-rep", "com.microsoft:receive-by-sequence-number", nil, encoding.Map{
			{Key: "sequence-numbers", Value: encoding.Array{defSeq}},
			{Key: "receiver-settle-mode", Value: int32(0)},
		}, &frames.TransactionalState{TxnID: txnID})
		if cond, _ := r.ApplicationProperties.Get("errorCondition"); cond != string(condTxnUnknownID) {
			t.Fatalf("round %d: post-discharge receive-deferred cond = %v, want %q", round, cond, condTxnUnknownID)
		}
		break
	}

	// Simulate the exact mid-call race window: tx is still visible in tbl.get(id),
	// Discharge sets tx.discharged=true while enlist* acquires tx.mu!
	// We test every enlist* method directly against a discharged txn still in the table.
	_ = connData
	// Create a synthetic context with a real ConnData by using a minimal test helper.
	txCtx := withTestConnData(t, func(m *sync.Map) { m.Store(txnKey{}, tbl) })

	if st := h.enlistSend(txCtx, &frames.TransactionalState{TxnID: tx.id}, addr.Entity, "", []broker.IncomingMessage{
		{Payload: mustMarshalMsg(t, &frames.Message{Data: [][]byte{[]byte("x")}})},
	}); !isRejectedCond(st, condTxnUnknownID) {
		t.Errorf("enlistSend on discharged tx = %T %+v, want %q", st, st, condTxnUnknownID)
	}
	if st := h.enlistSettle(txCtx, nil, 1, addr, ds[0].LockToken, &frames.TransactionalState{TxnID: tx.id, Outcome: acceptedState}); !isRejectedCond(st, condTxnUnknownID) {
		t.Errorf("enlistSettle on discharged tx = %T %+v, want %q", st, st, condTxnUnknownID)
	}
	if err := h.enlistManagementSettle(txCtx, tx.id, addr, []broker.LockToken{ds[0].LockToken}, broker.Settlement{Kind: broker.SettleComplete}); !isFrameErrCond(err, condTxnUnknownID) {
		t.Errorf("enlistManagementSettle on discharged tx = %v, want %q", err, condTxnUnknownID)
	}
	if _, err := h.enlistSchedule(txCtx, tx.id, addr, []broker.IncomingMessage{
		{Payload: mustMarshalMsg(t, &frames.Message{Data: [][]byte{[]byte("s")}}), ScheduledEnqueueTime: time.Now().Add(time.Hour)},
	}); !isFrameErrCond(err, condTxnUnknownID) {
		t.Errorf("enlistSchedule on discharged tx = %v, want %q", err, condTxnUnknownID)
	}
	if err := h.enlistCancelScheduled(txCtx, tx.id, addr, []int64{1}); !isFrameErrCond(err, condTxnUnknownID) {
		t.Errorf("enlistCancelScheduled on discharged tx = %v, want %q", err, condTxnUnknownID)
	}
	if _, err := h.enlistReceiveDeferred(txCtx, tx.id, addr, []int64{defSeq}, broker.ReceiveAndDelete, ""); !isFrameErrCond(err, condTxnUnknownID) {
		t.Errorf("enlistReceiveDeferred on discharged tx = %v, want %q", err, condTxnUnknownID)
	}

	// Now test the exact second-lock window of enlistReceiveDeferred:
	// race Discharge against enlistReceiveDeferred repeatedly and verify the
	// deferred message is NEVER left locked!
	for i := range 25 {
		raceTx, _ := tbl.declare(time.Minute)
		var wg sync.WaitGroup
		wg.Add(2)
		var enlistErr error
		go func() {
			defer wg.Done()
			_, enlistErr = h.enlistReceiveDeferred(txCtx, raceTx.id, addr, []int64{defSeq}, broker.ReceiveAndDelete, "")
		}()
		go func() {
			defer wg.Done()
			taken := tbl.take(raceTx.id)
			if taken != nil {
				taken.mu.Lock()
				taken.discharged = true
				locks := taken.rollbackLocks
				taken.rollbackLocks = nil
				taken.ops = nil
				taken.mu.Unlock()
				h.releaseRollbackLocks(locks)
			}
		}()
		wg.Wait()
		if enlistErr != nil && !isFrameErrCond(enlistErr, condTxnUnknownID) {
			t.Fatalf("race %d: unexpected enlistErr = %v", i, enlistErr)
		}
		// Deferred message MUST be immediately receivable (not leaked/locked)!
		got, err := b.ReceiveDeferred(ctx, addr, []int64{defSeq}, broker.PeekLock, "")
		if err != nil || len(got) != 1 {
			t.Fatalf("race %d: deferred message lock leaked! ReceiveDeferred = %d, %v", i, len(got), err)
		}
		if err := b.Release(ctx, addr, got[0].LockToken); err != nil {
			t.Fatal(err)
		}
	}
}

// withTestConnData attaches a test *sync.Map as amqp.ConnData by opening a tiny
// in-memory AMQP connection and capturing its connection context.
func withTestConnData(t *testing.T, init func(*sync.Map)) context.Context {
	t.Helper()
	ctxCh := make(chan context.Context, 1)
	srv := &amqp.Server{
		Handler: &testCtxCaptureHandler{ctxCh: ctxCh},
	}
	pc := newPipeClient(t, srv)
	pc.openAndBegin()
	_, _ = pc.attachSender("cap", "cap", nil)
	ctx := <-ctxCh
	if init != nil {
		init(amqp.ConnData(ctx))
	}
	return ctx
}

type testCtxCaptureHandler struct {
	ctxCh chan context.Context
}

func (c *testCtxCaptureHandler) AttachReceiver(ctx context.Context, _ *amqp.ReceiverLink) (amqp.MessageHandler, error) {
	select {
	case c.ctxCh <- ctx:
	default:
	}
	return amqp.MessageHandlerFunc(func(context.Context, *amqp.Delivery) frames.DeliveryState {
		return acceptedState
	}), nil
}

func (c *testCtxCaptureHandler) AttachSender(context.Context, *amqp.SenderLink) error {
	return amqp.NewError(amqp.CondNotFound, "capture")
}

func isRejectedCond(st frames.DeliveryState, cond encoding.Symbol) bool {
	r, ok := st.(*frames.Rejected)
	return ok && r.Error != nil && r.Error.Condition == cond
}

func isFrameErrCond(err error, cond encoding.Symbol) bool {
	var fe *frames.Error
	return errors.As(err, &fe) && fe.Condition == cond
}

// TestExpiredTxnEvictionReleasesDeferredLocks verifies that evicting an
// abandoned expired transaction in txnTable.declare releases its deferred
// rollback locks instead of leaking them until LockDuration expires.
func TestExpiredTxnEvictionReleasesDeferredLocks(t *testing.T) {
	t.Parallel()
	b, _, h := newTestEnv(t, auth.Options{Mode: auth.ModeNone}, func(b *broker.Broker, _ *auth.Authority) {
		p := broker.DefaultProperties(broker.KindQueue)
		p.LockDuration = time.Minute // much longer than TxnTimeout!
		if _, err := b.CreateQueue(context.Background(), "q", p); err != nil {
			t.Fatal(err)
		}
	})
	h.TxnTimeout = 25 * time.Millisecond

	ctx := context.Background()
	addr, _ := b.Resolve("q")
	_, err := b.Send(ctx, "q", []broker.IncomingMessage{
		{Payload: mustMarshalMsg(t, &frames.Message{Data: [][]byte{[]byte("def")}}), MessageID: "def"},
	})
	if err != nil {
		t.Fatal(err)
	}
	ds, err := b.Receive(ctx, addr, 1, broker.PeekLock)
	if err != nil || len(ds) != 1 {
		t.Fatalf("Receive: %d, %v", len(ds), err)
	}
	if err := b.Defer(ctx, addr, ds[0].LockToken, nil); err != nil {
		t.Fatal(err)
	}
	defSeq := ds[0].SequenceNumber

	srv := &amqp.Server{Handler: h}
	pc := newPipeClient(t, srv)
	pc.openAndBegin()
	coord := pc.attachCoordinator()
	qMgmt, ferr := pc.attachSender("q-m", "q/$management", nil)
	if ferr != nil {
		t.Fatal(ferr)
	}
	if _, ferr := pc.attachReceiver("q-r", "q/$management", frames.ReceiverSettleModeFirst, nil, "q-rep", 16); ferr != nil {
		t.Fatal(ferr)
	}

	// Enlist ReceiveAndDelete deferred receive in tx1 and abandon tx1 without discharging.
	tx1 := pc.declare(coord)
	r, _ := pc.mgmtRPC(qMgmt, "q-rep", "com.microsoft:receive-by-sequence-number", nil, encoding.Map{
		{Key: "sequence-numbers", Value: encoding.Array{defSeq}},
		{Key: "receiver-settle-mode", Value: int32(0)},
	}, &frames.TransactionalState{TxnID: tx1})
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusOK {
		t.Fatalf("tx receive-deferred = %+v", r.ApplicationProperties)
	}
	// While tx1 is alive, the deferred message is locked.
	if _, err := b.ReceiveDeferred(ctx, addr, []int64{defSeq}, broker.PeekLock, ""); !errors.Is(err, broker.ErrInvalidOperation) {
		t.Fatalf("ReceiveDeferred while tx1 open = %v, want ErrInvalidOperation (locked)", err)
	}

	// Wait past eviction window (2 * TxnTimeout) and declare tx2 to trigger eviction.
	time.Sleep(70 * time.Millisecond)
	_ = pc.declare(coord)

	// Eviction must have released tx1's deferred rollback lock immediately!
	got, err := b.ReceiveDeferred(ctx, addr, []int64{defSeq}, broker.ReceiveAndDelete, "")
	if err != nil || len(got) != 1 {
		t.Fatalf("ReceiveDeferred after expired-txn eviction = %d, %v; want 1 (lock leaked!)", len(got), err)
	}
}

// TestCancelScheduledRejectsCrossEntityAfterReceive verifies that
// enlistCancelScheduled validates entity ownership and refuses cancelling
// scheduled messages on a different entity even after a receive on the first.
func TestCancelScheduledRejectsCrossEntityAfterReceive(t *testing.T) {
	t.Parallel()
	b, _, h := newTestEnv(t, auth.Options{Mode: auth.ModeNone}, func(b *broker.Broker, _ *auth.Authority) {
		ctx := context.Background()
		_, _ = b.CreateQueue(ctx, "q1", broker.DefaultProperties(broker.KindQueue))
		_, _ = b.CreateQueue(ctx, "q2", broker.DefaultProperties(broker.KindQueue))
	})
	ctx := context.Background()
	schedAt := time.Now().Add(time.Hour).UTC()
	if _, err := b.Send(ctx, "q1", []broker.IncomingMessage{
		{Payload: mustMarshalMsg(t, &frames.Message{Data: [][]byte{[]byte("m1")}}), MessageID: "m1"},
	}); err != nil {
		t.Fatal(err)
	}
	seq1s, err := b.Send(ctx, "q1", []broker.IncomingMessage{
		{Payload: mustMarshalMsg(t, &frames.Message{Data: [][]byte{[]byte("s1")}}), MessageID: "s1", ScheduledEnqueueTime: schedAt},
	})
	if err != nil {
		t.Fatal(err)
	}
	seq2s, err := b.Send(ctx, "q2", []broker.IncomingMessage{
		{Payload: mustMarshalMsg(t, &frames.Message{Data: [][]byte{[]byte("s2")}}), MessageID: "s2", ScheduledEnqueueTime: schedAt},
	})
	if err != nil {
		t.Fatal(err)
	}

	q1Addr, _ := b.Resolve("q1")
	ds1, err := b.Receive(ctx, q1Addr, 1, broker.PeekLock)
	if err != nil || len(ds1) != 1 {
		t.Fatalf("Receive(q1): %d, %v", len(ds1), err)
	}

	srv := &amqp.Server{Handler: h}
	pc := newPipeClient(t, srv)
	pc.openAndBegin()
	coord := pc.attachCoordinator()
	q1Mgmt, _ := pc.attachSender("q1-m", "q1/$management", nil)
	_, _ = pc.attachReceiver("q1-r", "q1/$management", frames.ReceiverSettleModeFirst, nil, "q1-rep", 16)
	q2Mgmt, _ := pc.attachSender("q2-m", "q2/$management", nil)
	_, _ = pc.attachReceiver("q2-r", "q2/$management", frames.ReceiverSettleModeFirst, nil, "q2-rep", 16)

	tx := pc.declare(coord)
	// Bind tx as a receive on q1 via update-disposition.
	r, _ := pc.mgmtRPC(q1Mgmt, "q1-rep", "com.microsoft:update-disposition", nil, encoding.Map{
		{Key: "lock-tokens", Value: encoding.Array{encoding.UUID(ds1[0].LockToken)}},
		{Key: "disposition-status", Value: "completed"},
		{Key: "txn-id", Value: tx},
	}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusOK {
		t.Fatalf("q1 update-disposition = %+v", r.ApplicationProperties)
	}

	// Cross-entity cancel-scheduled-message on q2 MUST be rejected!
	r, _ = pc.mgmtRPC(q2Mgmt, "q2-rep", "com.microsoft:cancel-scheduled-message",
		encoding.Map{{Key: "txn-id", Value: tx}},
		encoding.Map{{Key: "sequence-numbers", Value: encoding.Array{seq2s[0]}}}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusBadRequest {
		t.Fatalf("cross-entity cancel statusCode = %v, want 400", code)
	}
	if cond, _ := r.ApplicationProperties.Get("errorCondition"); cond != string(amqp.CondNotAllowed) {
		t.Fatalf("cross-entity cancel errorCondition = %v, want %q", cond, amqp.CondNotAllowed)
	}

	// Same-entity cancel-scheduled-message on q1 MUST succeed!
	r, _ = pc.mgmtRPC(q1Mgmt, "q1-rep", "com.microsoft:cancel-scheduled-message",
		encoding.Map{{Key: "txn-id", Value: tx}},
		encoding.Map{{Key: "sequence-numbers", Value: encoding.Array{seq1s[0]}}}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusOK {
		t.Fatalf("same-entity cancel = %+v", r.ApplicationProperties)
	}

	if _, ok := pc.discharge(coord, tx, false).(*frames.Accepted); !ok {
		t.Fatal("commit failed")
	}
	if c, _ := b.Counts(ctx, "q1"); c.Scheduled != 0 || c.Active != 0 {
		t.Errorf("q1 counts = %+v, want Active=0 Scheduled=0", c)
	}
	if c, _ := b.Counts(ctx, "q2"); c.Scheduled != 1 {
		t.Errorf("q2 Scheduled = %d, want 1 (cross-entity cancel must not take effect)", c.Scheduled)
	}
}

// TestManagementUpdateDispositionAtomicOnPartialFailure verifies that
// com.microsoft:update-disposition does not partially commit valid tokens when
// another token in the same request is invalid or lost.
func TestManagementUpdateDispositionAtomicOnPartialFailure(t *testing.T) {
	t.Parallel()
	b, _, h := newTestEnv(t, auth.Options{Mode: auth.ModeNone}, func(b *broker.Broker, _ *auth.Authority) {
		if _, err := b.CreateQueue(context.Background(), "q", broker.DefaultProperties(broker.KindQueue)); err != nil {
			t.Fatal(err)
		}
	})
	ctx := context.Background()
	for i := range 2 {
		if _, err := b.Send(ctx, "q", []broker.IncomingMessage{
			{Payload: mustMarshalMsg(t, &frames.Message{Data: [][]byte{[]byte(fmt.Sprintf("m%d", i))}})},
		}); err != nil {
			t.Fatal(err)
		}
	}
	addr, _ := b.Resolve("q")
	ds, err := b.Receive(ctx, addr, 2, broker.PeekLock)
	if err != nil || len(ds) != 2 {
		t.Fatalf("Receive: %d, %v", len(ds), err)
	}

	srv := &amqp.Server{Handler: h}
	pc := newPipeClient(t, srv)
	pc.openAndBegin()
	qMgmt, _ := pc.attachSender("q-m", "q/$management", nil)
	_, _ = pc.attachReceiver("q-r", "q/$management", frames.ReceiverSettleModeFirst, nil, "q-rep", 16)

	badUUID := encoding.UUID{0xaa, 0xbb, 0xcc}
	// 1. Earlier token fails: valid sibling must NOT be completed!
	r, _ := pc.mgmtRPC(qMgmt, "q-rep", "com.microsoft:update-disposition", nil, encoding.Map{
		{Key: "lock-tokens", Value: encoding.Array{badUUID, encoding.UUID(ds[0].LockToken)}},
		{Key: "disposition-status", Value: "completed"},
	}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusGone {
		t.Fatalf("[bad, good] statusCode = %v, want 410", code)
	}
	if c, _ := b.Counts(ctx, "q"); c.Active != 2 {
		t.Fatalf("[bad, good] partially committed! Active = %d, want 2", c.Active)
	}

	// 2. Later token fails: earlier valid token must be rolled back!
	r, _ = pc.mgmtRPC(qMgmt, "q-rep", "com.microsoft:update-disposition", nil, encoding.Map{
		{Key: "lock-tokens", Value: encoding.Array{encoding.UUID(ds[0].LockToken), badUUID}},
		{Key: "disposition-status", Value: "completed"},
	}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusGone {
		t.Fatalf("[good, bad] statusCode = %v, want 410", code)
	}
	if c, _ := b.Counts(ctx, "q"); c.Active != 2 {
		t.Fatalf("[good, bad] partially committed! Active = %d, want 2", c.Active)
	}

	// 3. Both valid tokens commit atomically.
	r, _ = pc.mgmtRPC(qMgmt, "q-rep", "com.microsoft:update-disposition", nil, encoding.Map{
		{Key: "lock-tokens", Value: encoding.Array{encoding.UUID(ds[0].LockToken), encoding.UUID(ds[1].LockToken)}},
		{Key: "disposition-status", Value: "completed"},
	}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusOK {
		t.Fatalf("[good, good] statusCode = %v, want 200", code)
	}
	if c, _ := b.Counts(ctx, "q"); c.Active != 0 {
		t.Fatalf("[good, good] Active = %d, want 0", c.Active)
	}
}

// TestAuthenticatePlainMixedModeNoneAndAuth verifies multi-namespace SASL PLAIN
// when one namespace has ModeNone and another has ModeSAS: unauthenticated
// clients can still pass SASL for the ModeNone namespace while auth-enabled
// namespaces preserve per-namespace grants and still enforce authorization.
func TestAuthenticatePlainMixedModeNoneAndAuth(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	stNone, err := store.Open(ctx, store.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stNone.Close() })
	auNone, err := auth.New(ctx, stNone, auth.Options{Mode: auth.ModeNone})
	if err != nil {
		t.Fatal(err)
	}

	stAuth, err := store.Open(ctx, store.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stAuth.Close() })
	auAuth, err := auth.New(ctx, stAuth, auth.Options{Mode: auth.ModeSAS})
	if err != nil {
		t.Fatal(err)
	}
	if err := auAuth.SavePolicy(ctx, auth.Policy{
		Scope: "orders", Name: "sender", Rights: auth.Send, PrimaryKey: "secret-k",
	}); err != nil {
		t.Fatal(err)
	}

	auths := []*auth.Authority{auNone, auAuth}

	// 1. Dummy/unmatched creds succeed at SASL (empty grant map) so ModeNone namespace is reachable.
	idDummy, err := AuthenticatePlain(ctx, auths, "guest", "guest")
	if err != nil {
		t.Fatalf("AuthenticatePlain([none, sas], dummy) err = %v, want nil", err)
	}
	mDummy, ok := idDummy.(map[*auth.Authority]*auth.Claims)
	if !ok || mDummy[auAuth] != nil {
		t.Fatalf("dummy grants = %#v, want empty map with no auAuth grant", idDummy)
	}

	// 2. Valid creds for auAuth succeed and preserve the auAuth grant!
	idValid, err := AuthenticatePlain(ctx, auths, "sender", "secret-k")
	if err != nil {
		t.Fatalf("AuthenticatePlain([none, sas], valid) err = %v, want nil", err)
	}
	mValid, ok := idValid.(map[*auth.Authority]*auth.Claims)
	if !ok || mValid[auAuth] == nil || mValid[auNone] != nil {
		t.Fatalf("valid grants = %#v, want grant scoped strictly to auAuth", idValid)
	}

	// 3. Wire-level check: dummy SASL PLAIN creds on an auth-enabled Handler still get denied!
	bAuth, err := broker.New(ctx, stAuth, broker.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { bAuth.Close() })
	if _, err := bAuth.CreateQueue(ctx, "orders", broker.DefaultProperties(broker.KindQueue)); err != nil {
		t.Fatal(err)
	}
	hAuth := &Handler{Broker: bAuth, Auth: auAuth}
	srv := &amqp.Server{
		Handler: hAuth,
		AuthenticatePlain: func(ctx context.Context, _, authcid, password string) (any, error) {
			return AuthenticatePlain(ctx, auths, authcid, password)
		},
	}

	// Dummy creds pass SASL (because auNone is in auths) but MUST be denied on hAuth!
	pcDummy := newPipeClient(t, srv)
	if code := pcDummy.saslPlain("", "guest", "guest"); code != frames.SASLCodeOK {
		t.Fatalf("SASL PLAIN dummy with mixed ModeNone = %d, want OK", code)
	}
	pcDummy.openAndBegin()
	if _, ferr := pcDummy.attachSender("s1", "orders", nil); ferr == nil || ferr.Condition != amqp.CondUnauthorizedAccess {
		t.Fatalf("attachSender(orders) on auth ns with dummy creds = %+v, want unauthorized", ferr)
	}

	// Valid auAuth creds pass SASL AND authorize sending on hAuth!
	pcValid := newPipeClient(t, srv)
	if code := pcValid.saslPlain("", "sender", "secret-k"); code != frames.SASLCodeOK {
		t.Fatalf("SASL PLAIN valid with mixed ModeNone = %d, want OK", code)
	}
	pcValid.openAndBegin()
	if _, ferr := pcValid.attachSender("s2", "orders", nil); ferr != nil {
		t.Fatalf("attachSender(orders) on auth ns with valid creds: %v", ferr)
	}
}

// TestReceiverSettleBuffersReusedAndCleared verifies that single-item settle
// bypasses batch buffers and multi-item settle reuses and clears receiver slices.
func TestReceiverSettleBuffersReusedAndCleared(t *testing.T) {
	t.Parallel()
	b, _, h := newTestEnv(t, auth.Options{Mode: auth.ModeNone}, func(b *broker.Broker, _ *auth.Authority) {
		if _, err := b.CreateQueue(context.Background(), "q", broker.DefaultProperties(broker.KindQueue)); err != nil {
			t.Fatal(err)
		}
	})
	ctx := context.Background()
	addr, _ := b.Resolve("q")
	for i := range 5 {
		if _, err := b.Send(ctx, "q", []broker.IncomingMessage{
			{Payload: mustMarshalMsg(t, &frames.Message{Data: [][]byte{[]byte(fmt.Sprintf("m%d", i))}})},
		}); err != nil {
			t.Fatal(err)
		}
	}
	ds, err := b.Receive(ctx, addr, 5, broker.PeekLock)
	if err != nil || len(ds) != 5 {
		t.Fatalf("Receive: %d, %v", len(ds), err)
	}

	r := &receiver{h: h, addr: addr, mode: broker.PeekLock}
	// 1. Single-event settle must NOT allocate r.settleItems or r.settleIdx!
	r.processSettleBatch([]amqp.SettlementEvent{{
		DeliveryID: 0,
		Tag:        deliveryTag(ds[0].LockToken),
		State:      acceptedState,
		Settled:    true,
	}})
	if r.settleItems != nil || r.settleIdx != nil {
		t.Fatalf("single-event settle touched batch buffers: items=%v idx=%v", r.settleItems, r.settleIdx)
	}

	// 2. Multi-event settle populates, clears, and retains reusable buffers.
	batch := make([]amqp.SettlementEvent, 4)
	for i := range 4 {
		batch[i] = amqp.SettlementEvent{
			DeliveryID: uint32(i + 1),
			Tag:        deliveryTag(ds[i+1].LockToken),
			State:      acceptedState,
			Settled:    true,
		}
	}
	r.processSettleBatch(batch)
	if len(r.settleItems) != 0 || cap(r.settleItems) < 4 {
		t.Fatalf("settleItems after batch = len=%d cap=%d, want len=0 cap>=4", len(r.settleItems), cap(r.settleItems))
	}
	// Verify cleared references in backing array.
	full := r.settleItems[:cap(r.settleItems)]
	for i, it := range full {
		if it.Token != (broker.LockToken{}) || it.Settlement.Props != nil {
			t.Fatalf("settleItems backing slot %d not cleared: %+v", i, it)
		}
	}
	if c, _ := b.Counts(ctx, "q"); c.Active != 0 {
		t.Fatalf("Active = %d, want 0", c.Active)
	}
}
