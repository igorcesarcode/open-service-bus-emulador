package amqpsb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
	"unsafe"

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
		if cond, _ := r.ApplicationProperties.Get("errorCondition"); cond != condTxnUnknownID {
			t.Fatalf("round %d: post-discharge receive-deferred cond = %#v (%T), want %#v", round, cond, cond, condTxnUnknownID)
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
	if cond, _ := r.ApplicationProperties.Get("errorCondition"); cond != amqp.CondNotAllowed {
		t.Fatalf("cross-entity cancel errorCondition = %#v (%T), want %#v", cond, cond, amqp.CondNotAllowed)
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

// TestDeliveryPayloadSplitMatchesAndZeroCopyTail verifies deliveryPayloadSplit
// produces byte-identical output to deliveryPayload for both locked and
// unlocked modes while returning a tail slice aliasing d.Payload without copy,
// and that scatter delivery over AMQP works for both single-frame and
// multi-frame messages.
func TestDeliveryPayloadSplitMatchesAndZeroCopyTail(t *testing.T) {
	t.Parallel()
	ttl := 45 * time.Second
	raw := mustMarshalMsg(t, &frames.Message{
		Header: &frames.Header{Durable: true, TTL: &ttl},
		DeliveryAnnotations: encoding.Map{
			{Key: encoding.Symbol("x-user-da"), Value: "keep-me"},
			{Key: encoding.Symbol("x-opt-lock-token"), Value: "spoofed"},
		},
		MessageAnnotations: encoding.Map{
			{Key: encoding.Symbol("x-user-ma"), Value: "ma-val"},
		},
		Properties: &frames.Properties{
			MessageID: "split-msg-1",
			Subject:   "split-subj",
		},
		ApplicationProperties: encoding.Map{
			{Key: "k", Value: "v"},
		},
		Data:   [][]byte{bytes.Repeat([]byte("A"), 4096)},
		Footer: encoding.Map{{Key: encoding.Symbol("x-foot"), Value: "f1"}},
	})
	enq := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	d := &broker.Delivery{
		SequenceNumber:   42,
		EnqueuedAt:       enq,
		ExpiresAt:        enq.Add(30 * time.Second),
		EffectiveTTL:     30 * time.Second,
		LockedUntil:      enq.Add(time.Minute),
		LockToken:        broker.LockToken{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		DeliveryCount:    3,
		State:            broker.MessageStateActive,
		DeadLetterSource: "origin-q",
		OriginSeq:        7,
		Partitioned:      true,
		Partition:        4,
		Payload:          raw,
	}

	for _, locked := range []bool{true, false} {
		whole, err := deliveryPayload(d, locked)
		if err != nil {
			t.Fatalf("deliveryPayload(locked=%v): %v", locked, err)
		}
		prefix, tail, err := deliveryPayloadSplit(d, locked)
		if err != nil {
			t.Fatalf("deliveryPayloadSplit(locked=%v): %v", locked, err)
		}
		combined := append(append([]byte(nil), prefix...), tail...)
		if !bytes.Equal(combined, whole) {
			t.Fatalf("locked=%v: prefix+tail (%d+%d) != deliveryPayload (%d)", locked, len(prefix), len(tail), len(whole))
		}
		if len(tail) == 0 {
			t.Fatalf("locked=%v: expected non-empty tail", locked)
		}
		// Verify zero-copy aliasing: tail must point inside d.Payload.
		wantTailPtr := unsafe.SliceData(d.Payload[len(d.Payload)-len(tail):])
		if unsafe.SliceData(tail) != wantTailPtr {
			t.Fatalf("locked=%v: tail did not alias d.Payload (unexpected body copy)", locked)
		}
	}

	// End-to-end scatter delivery across AMQP link (both small single-frame and
	// large multi-frame payloads > 64KB default frame size).
	b, _, h := newTestEnv(t, auth.Options{Mode: auth.ModeNone}, func(b *broker.Broker, _ *auth.Authority) {
		p := broker.DefaultProperties(broker.KindQueue)
		p.MaxMessageSizeInKilobytes = 1024
		if _, err := b.CreateQueue(context.Background(), "scatter-q", p); err != nil {
			t.Fatal(err)
		}
	})
	smallBody := []byte("small-scatter-body")
	largeBody := bytes.Repeat([]byte("LARGE-SCATTER-PAYLOAD-"), 5000) // ~110KB -> multi-frame
	if _, err := b.Send(context.Background(), "scatter-q", []broker.IncomingMessage{
		{Payload: mustMarshalMsg(t, &frames.Message{Properties: &frames.Properties{MessageID: "s1"}, Data: [][]byte{smallBody}}), MessageID: "s1"},
		{Payload: mustMarshalMsg(t, &frames.Message{Properties: &frames.Properties{MessageID: "s2"}, Data: [][]byte{largeBody}}), MessageID: "s2"},
	}); err != nil {
		t.Fatal(err)
	}

	srv := &amqp.Server{Handler: h}
	pc := newPipeClient(t, srv)
	pc.openAndBegin()
	if _, ferr := pc.attachReceiver("rx-scatter", "scatter-q", frames.ReceiverSettleModeSecond, nil, "rx-scatter", 2); ferr != nil {
		t.Fatalf("attachReceiver: %v", ferr)
	}

	for i, wantBody := range [][]byte{smallBody, largeBody} {
		// Reassemble possibly multi-frame transfer.
		var assembled []byte
		var delID uint32
		first := true
		for {
			tr := pc.receiveTransfer()
			if first {
				delID = *tr.DeliveryID
				first = false
			}
			assembled = append(assembled, tr.Payload...)
			if !tr.More {
				break
			}
		}
		msg, err := frames.UnmarshalMessage(assembled)
		if err != nil {
			t.Fatalf("msg %d UnmarshalMessage: %v", i, err)
		}
		if len(msg.Data) != 1 || !bytes.Equal(msg.Data[0], wantBody) {
			t.Fatalf("msg %d body mismatch: got %d bytes, want %d bytes", i, len(msg.Data[0]), len(wantBody))
		}
		if _, ok := msg.MessageAnnotations.Get(annotationSequenceNumber); !ok {
			t.Errorf("msg %d missing x-opt-sequence-number", i)
		}
		if _, ok := msg.DeliveryAnnotations.Get(annotationLockToken); !ok {
			t.Errorf("msg %d missing x-opt-lock-token", i)
		}
		pc.queueFrame(frames.TypeAMQP, 0, &frames.Disposition{
			Role: frames.RoleReceiver, First: delID, Settled: true, State: &frames.Accepted{},
		}, nil)
		pc.flush()
	}
}

func writeSymbolicSectionTest(w *encoding.Writer, sym string, body func(*encoding.Writer)) {
	w.WriteRaw([]byte{0x00})
	w.WriteSymbol(encoding.Symbol(sym))
	body(w)
}

func buildSymbolicTestPayload(msgID string, withHeader bool) []byte {
	var w encoding.Writer
	if withHeader {
		writeSymbolicSectionTest(&w, "amqp:header:list", func(w *encoding.Writer) {
			m := w.BeginList()
			w.WriteBool(true)
			w.WriteNull()
			w.WriteUint32(60000)
			w.EndList(m, 3)
		})
	}
	writeSymbolicSectionTest(&w, "amqp:delivery-annotations:map", func(w *encoding.Writer) {
		_ = w.WriteMap(encoding.Map{{Key: encoding.Symbol("x-da"), Value: "da1"}})
	})
	writeSymbolicSectionTest(&w, "amqp:message-annotations:map", func(w *encoding.Writer) {
		_ = w.WriteMap(encoding.Map{{Key: encoding.Symbol("x-opt-partition-key"), Value: "pk1"}})
	})
	if msgID != "omit-props" {
		writeSymbolicSectionTest(&w, "amqp:properties:list", func(w *encoding.Writer) {
			m := w.BeginList()
			if msgID == "" {
				w.WriteNull()
			} else {
				_ = w.WriteString(msgID)
			}
			w.WriteNull()
			w.WriteNull()
			_ = w.WriteString("sym-subj")
			w.EndList(m, 4)
		})
	}
	writeSymbolicSectionTest(&w, "amqp:application-properties:map", func(w *encoding.Writer) {
		_ = w.WriteMap(encoding.Map{{Key: "traceparent", Value: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}})
	})
	writeSymbolicSectionTest(&w, "amqp:data:binary", func(w *encoding.Writer) {
		w.WriteBinary([]byte("sym-body"))
	})
	writeSymbolicSectionTest(&w, "amqp:footer:map", func(w *encoding.Writer) {
		_ = w.WriteMap(encoding.Map{{Key: encoding.Symbol("x-f"), Value: "f1"}})
	})
	return w.Bytes()
}

// TestIngressNormalizesSymbolicDescriptors verifies all AMQP ingress paths
// (single message, 0x80013700 batch, and $management schedule-message)
// normalize symbolic section descriptors to numeric codes while keeping the
// numeric fast path zero-copy.
func TestIngressNormalizesSymbolicDescriptors(t *testing.T) {
	t.Parallel()

	assertNormalized := func(t *testing.T, label string, payload []byte, wantID string) {
		t.Helper()
		info, err := frames.InspectIncoming(payload, true)
		if err != nil {
			t.Fatalf("%s: InspectIncoming: %v", label, err)
		}
		if info.HasSymbolicDescriptors {
			t.Fatalf("%s: stored payload still has symbolic descriptors", label)
		}
		msg, err := frames.UnmarshalMessage(payload)
		if err != nil {
			t.Fatalf("%s: UnmarshalMessage: %v", label, err)
		}
		if len(msg.Data) != 1 || string(msg.Data[0]) != "sym-body" {
			t.Fatalf("%s: Data = %q, want sym-body", label, msg.Data)
		}
		if msg.Properties == nil || msg.Properties.MessageID == nil || msg.Properties.MessageID == "" {
			t.Fatalf("%s: missing MessageID: %+v", label, msg.Properties)
		}
		if wantID != "" && msg.Properties.MessageID != wantID {
			t.Fatalf("%s: MessageID = %v, want %q", label, msg.Properties.MessageID, wantID)
		}
		if v, _ := msg.DeliveryAnnotations.Get(encoding.Symbol("x-da")); v != "da1" {
			t.Errorf("%s: x-da = %v, want da1", label, v)
		}
		if v, _ := msg.Footer.Get(encoding.Symbol("x-f")); v != "f1" {
			t.Errorf("%s: x-f = %v, want f1", label, v)
		}
	}

	// 1. Numeric fast path stays zero-copy when MessageID is present.
	numRaw := mustMarshalMsg(t, &frames.Message{
		Properties: &frames.Properties{MessageID: "num-1"},
		Data:       [][]byte{[]byte("numeric-fast")},
	})
	imNum, _, err := incomingMessageWithTrace(numRaw, false)
	if err != nil {
		t.Fatalf("numeric incomingMessageWithTrace: %v", err)
	}
	if unsafe.SliceData(imNum.Payload) != unsafe.SliceData(numRaw) {
		t.Fatal("numeric fast path unexpectedly copied payload")
	}

	// 2. Single message ingress: with MessageID, nil MessageID, and omitted Properties.
	for _, tc := range []struct {
		name  string
		msgID string
		want  string
	}{
		{"with-id", "sym-id-1", "sym-id-1"},
		{"nil-id", "", ""},
		{"omit-props", "omit-props", ""},
	} {
		im, tid, err := incomingMessageWithTrace(buildSymbolicTestPayload(tc.msgID, true), true)
		if err != nil {
			t.Fatalf("%s: incomingMessageWithTrace: %v", tc.name, err)
		}
		if tid == "" {
			t.Errorf("%s: expected traceparent extracted", tc.name)
		}
		assertNormalized(t, tc.name, im.Payload, tc.want)
	}

	// 3. 0x80013700 batch with symbolic outer wrapper AND symbolic inner messages.
	var bw encoding.Writer
	writeSymbolicSectionTest(&bw, "amqp:data:binary", func(w *encoding.Writer) {
		w.WriteBinary(buildSymbolicTestPayload("batch-sym-1", true))
	})
	writeSymbolicSectionTest(&bw, "amqp:data:binary", func(w *encoding.Writer) {
		w.WriteBinary(buildSymbolicTestPayload("", false))
	})
	batchMsgs, _, err := decodeDelivery(&amqp.Delivery{
		Format:  frames.MessageFormatBatch,
		Payload: bw.Bytes(),
	}, false)
	if err != nil {
		t.Fatalf("decodeDelivery(batch): %v", err)
	}
	if len(batchMsgs) != 2 {
		t.Fatalf("batch len = %d, want 2", len(batchMsgs))
	}
	assertNormalized(t, "batch[0]", batchMsgs[0].Payload, "batch-sym-1")
	assertNormalized(t, "batch[1]", batchMsgs[1].Payload, "")

	// 4. $management schedule-message: unchanged, SpliceMessageID, and RewriteMessage paths.
	imSched1, err := scheduledMessage(encoding.Map{}, buildSymbolicTestPayload("sched-1", true))
	if err != nil {
		t.Fatalf("scheduledMessage(unchanged): %v", err)
	}
	assertNormalized(t, "sched-unchanged", imSched1.Payload, "sched-1")

	imSched2, err := scheduledMessage(encoding.Map{}, buildSymbolicTestPayload("", true))
	if err != nil {
		t.Fatalf("scheduledMessage(splice): %v", err)
	}
	assertNormalized(t, "sched-splice", imSched2.Payload, "")

	imSched3, err := scheduledMessage(encoding.Map{
		{Key: "message-id", Value: "sched-override"},
		{Key: "session-id", Value: "sess-1"},
		{Key: "partition-key", Value: "pk-override"},
	}, buildSymbolicTestPayload("orig-id", true))
	if err != nil {
		t.Fatalf("scheduledMessage(rewrite): %v", err)
	}
	assertNormalized(t, "sched-rewrite", imSched3.Payload, "sched-override")
	if imSched3.SessionID != "sess-1" || imSched3.PartitionKey != "pk-override" {
		t.Errorf("sched-rewrite metadata = (sess=%q pk=%q), want (sess-1, pk-override)", imSched3.SessionID, imSched3.PartitionKey)
	}
}

// TestManagementErrorConditionWireSymbol verifies that managementErrorReply
// encodes errorCondition on the wire as an AMQP symbol (0xa3 sym8, not 0xa1
// str8), matching real Azure Service Bus and preventing InvalidCastException
// in the .NET Azure.Messaging.ServiceBus SDK.
func TestManagementErrorConditionWireSymbol(t *testing.T) {
	t.Parallel()
	msg := managementErrorReply(statusConflict, condEntityExists, "rule already exists")
	raw, err := frames.MarshalMessage(msg)
	if err != nil {
		t.Fatalf("MarshalMessage: %v", err)
	}

	// Key "errorCondition" is AMQP str8 (0xa1), followed immediately by its
	// value encoded as AMQP sym8 (0xa3).
	wantKey := append([]byte{0xa1, byte(len("errorCondition"))}, []byte("errorCondition")...)
	wantVal := append([]byte{0xa3, byte(len(condEntityExists))}, []byte(condEntityExists)...)
	wantSeq := append(wantKey, wantVal...)
	if !bytes.Contains(raw, wantSeq) {
		t.Fatalf("wire bytes do not encode errorCondition as AMQP sym8 (0xa3): %x", raw)
	}

	decoded, err := frames.UnmarshalMessage(raw)
	if err != nil {
		t.Fatalf("UnmarshalMessage: %v", err)
	}
	if code, _ := decoded.ApplicationProperties.Get("statusCode"); code != statusConflict {
		t.Errorf("statusCode = %#v (%T), want int32(%d)", code, code, statusConflict)
	}
	if desc, _ := decoded.ApplicationProperties.Get("statusDescription"); desc != "rule already exists" {
		t.Errorf("statusDescription = %#v (%T), want %q", desc, desc, "rule already exists")
	}
	cond, ok := decoded.ApplicationProperties.Get("errorCondition")
	if !ok {
		t.Fatal("errorCondition missing after round-trip")
	}
	sym, isSym := cond.(encoding.Symbol)
	if !isSym || sym != condEntityExists {
		t.Fatalf("errorCondition = %#v (%T), want encoding.Symbol(%q)", cond, cond, condEntityExists)
	}

	// Empty condition omits errorCondition.
	emptyMsg := managementErrorReply(statusInternal, "", "boom")
	if _, has := emptyMsg.ApplicationProperties.Get("errorCondition"); has {
		t.Errorf("empty cond unexpectedly set errorCondition: %+v", emptyMsg.ApplicationProperties)
	}
}
