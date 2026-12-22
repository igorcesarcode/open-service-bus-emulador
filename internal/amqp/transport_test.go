package amqp_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
)

// pipeClient speaks raw AMQP 1.0 frames over an in-memory net.Pipe, allowing
// deterministic wire-level assertions (ranged Dispositions, exact session
// window stops, non-terminal/transactional states, SASL outcomes) without
// needing TCP sockets.
type pipeClient struct {
	t      testing.TB
	conn   net.Conn
	br     *bufio.Reader
	bw     *bufio.Writer
	scratch []byte
	done   chan struct{}
	server *amqp.Server
}

func newPipeClient(t testing.TB, s *amqp.Server) *pipeClient {
	t.Helper()
	cConn, sConn := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.ServeConn(sConn)
	}()
	pc := &pipeClient{
		t:      t,
		conn:   cConn,
		br:     bufio.NewReaderSize(cConn, 64*1024),
		bw:     bufio.NewWriterSize(cConn, 64*1024),
		done:   done,
		server: s,
	}
	t.Cleanup(func() {
		cConn.Close()
		s.Close()
		<-done
	})
	return pc
}

func (p *pipeClient) writeRaw(b []byte) {
	p.t.Helper()
	if _, err := p.bw.Write(b); err != nil {
		p.t.Fatalf("writeRaw error: %v", err)
	}
	if err := p.bw.Flush(); err != nil {
		p.t.Fatalf("flush error: %v", err)
	}
}

func (p *pipeClient) writeFrame(typ uint8, ch uint16, body frames.Body, payload []byte) {
	p.t.Helper()
	var err error
	p.scratch, err = frames.WriteFrame(p.bw, p.scratch, typ, ch, body, payload)
	if err != nil {
		p.t.Fatalf("WriteFrame(%T) error: %v", body, err)
	}
	if err := p.bw.Flush(); err != nil {
		p.t.Fatalf("Flush(%T) error: %v", body, err)
	}
}

func (p *pipeClient) queueFrame(typ uint8, ch uint16, body frames.Body, payload []byte) {
	p.t.Helper()
	var err error
	p.scratch, err = frames.WriteFrame(p.bw, p.scratch, typ, ch, body, payload)
	if err != nil {
		p.t.Fatalf("WriteFrame(%T) error: %v", body, err)
	}
}

func (p *pipeClient) flush() {
	p.t.Helper()
	if err := p.bw.Flush(); err != nil {
		p.t.Fatalf("Flush() error: %v", err)
	}
}

func (p *pipeClient) readHeader() [8]byte {
	p.t.Helper()
	var hdr [8]byte
	if _, err := io.ReadFull(p.br, hdr[:]); err != nil {
		p.t.Fatalf("readHeader error: %v", err)
	}
	return hdr
}

func (p *pipeClient) readFrame() frames.Frame {
	p.t.Helper()
	f, err := frames.ReadFrame(p.br, 1<<20)
	if err != nil {
		p.t.Fatalf("ReadFrame error: %v", err)
	}
	return f
}

func (p *pipeClient) openAMQP(maxFrame uint32) {
	p.t.Helper()
	p.writeRaw(frames.ProtocolHeaderAMQP[:])
	if hdr := p.readHeader(); hdr != frames.ProtocolHeaderAMQP {
		p.t.Fatalf("server header = % x, want AMQP", hdr)
	}
	open := &frames.Open{ContainerID: "pipe-client"}
	if maxFrame > 0 {
		open.MaxFrameSize = &maxFrame
	}
	p.writeFrame(frames.TypeAMQP, 0, open, nil)
	f := p.readFrame()
	if _, ok := f.Body.(*frames.Open); !ok {
		p.t.Fatalf("expected Open, got %T", f.Body)
	}
}

func (p *pipeClient) begin(inWin uint32) {
	p.t.Helper()
	p.writeFrame(frames.TypeAMQP, 0, &frames.Begin{
		NextOutgoingID: 0,
		IncomingWindow: inWin,
		OutgoingWindow: 5000,
	}, nil)
	f := p.readFrame()
	if _, ok := f.Body.(*frames.Begin); !ok {
		p.t.Fatalf("expected Begin, got %T", f.Body)
	}
}

// batchHandler implements amqp.BatchMessageHandler for wire verification.
type batchHandler struct {
	mu      sync.Mutex
	batches []int
	ids     []uint32
	decide  func(d *amqp.Delivery) frames.DeliveryState
	onEnter func()        // if non-nil, invoked before blocking on gate
	gate    chan struct{} // if non-nil, waits for gate to ensure subsequent deliveries queue
}

func (b *batchHandler) HandleMessage(ctx context.Context, d *amqp.Delivery) frames.DeliveryState {
	return b.HandleMessages(ctx, []*amqp.Delivery{d})[0]
}

func (b *batchHandler) HandleMessages(ctx context.Context, ds []*amqp.Delivery) []frames.DeliveryState {
	if b.gate != nil {
		if b.onEnter != nil {
			b.onEnter()
		}
		<-b.gate
	}
	b.mu.Lock()
	b.batches = append(b.batches, len(ds))
	for _, d := range ds {
		b.ids = append(b.ids, d.ID)
	}
	b.mu.Unlock()
	out := make([]frames.DeliveryState, len(ds))
	for i, d := range ds {
		if b.decide != nil {
			out[i] = b.decide(d)
		} else {
			out[i] = &frames.Accepted{}
		}
	}
	return out
}

type customHandler struct {
	attachReceiver func(ctx context.Context, l *amqp.ReceiverLink) (amqp.MessageHandler, error)
	attachSender   func(ctx context.Context, l *amqp.SenderLink) error
}

func (h *customHandler) AttachReceiver(ctx context.Context, l *amqp.ReceiverLink) (amqp.MessageHandler, error) {
	return h.attachReceiver(ctx, l)
}

func (h *customHandler) AttachSender(ctx context.Context, l *amqp.SenderLink) error {
	return h.attachSender(ctx, l)
}

func TestBatchMessageHandlerAndRangedDisposition(t *testing.T) {
	gate := make(chan struct{})
	entered := make(chan struct{})
	var enterOnce sync.Once
	bh := &batchHandler{
		onEnter: func() { enterOnce.Do(func() { close(entered) }) },
		gate:    gate,
		decide: func(d *amqp.Delivery) frames.DeliveryState {
			switch d.ID {
			case 2:
				return &frames.Rejected{Error: amqp.NewError("test:bad", "bad")}
			case 3, 4:
				return &frames.Released{}
			default:
				return &frames.Accepted{}
			}
		},
	}
	srv := &amqp.Server{
		Handler: &customHandler{
			attachReceiver: func(ctx context.Context, l *amqp.ReceiverLink) (amqp.MessageHandler, error) {
				return bh, nil
			},
		},
		ReceiverCredit: 32,
	}
	pc := newPipeClient(t, srv)
	pc.openAMQP(0)
	pc.begin(5000)

	zero := uint32(0)
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Attach{
		Name:                 "tx",
		Handle:               0,
		Role:                 frames.RoleSender,
		Target:               &frames.Target{Address: "q"},
		InitialDeliveryCount: &zero,
	}, nil)
	if _, ok := pc.readFrame().Body.(*frames.Attach); !ok {
		t.Fatal("expected Attach reply")
	}
	if _, ok := pc.readFrame().Body.(*frames.Flow); !ok {
		t.Fatal("expected initial Flow credit")
	}

	// Send delivery 0 first and wait until runBatch has popped it and parked on
	// gate. Then pipeline deliveries 1..5 followed by an Echo Flow on the same
	// connection; receiving the Echo Flow proves the frame loop has enqueued all
	// 5 deliveries into r.deliveries before we unblock delivery 0, so IDs 1..5
	// deterministically execute in a single HandleMessages batch:
	//   1: Accepted, 2: Rejected, 3..4: coalesced Released [3..4], 5: Accepted.
	payload, _ := frames.MarshalMessage(&frames.Message{Data: [][]byte{[]byte("m")}})
	id0 := uint32(0)
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Transfer{
		Handle:        0,
		DeliveryID:    &id0,
		DeliveryTag:   []byte{0},
		MessageFormat: &zero,
	}, payload)
	<-entered

	for i := uint32(1); i < 6; i++ {
		id := i
		pc.queueFrame(frames.TypeAMQP, 0, &frames.Transfer{
			Handle:        0,
			DeliveryID:    &id,
			DeliveryTag:   []byte{byte(i)},
			MessageFormat: &zero,
		}, payload)
	}
	pc.queueFrame(frames.TypeAMQP, 0, &frames.Flow{
		IncomingWindow: 5000,
		OutgoingWindow: 5000,
		Echo:           true,
	}, nil)
	pc.flush()
	if f := pc.readFrame(); f.Body == nil {
		t.Fatal("expected Echo Flow")
	} else if _, ok := f.Body.(*frames.Flow); !ok {
		t.Fatalf("expected Echo Flow barrier, got %T", f.Body)
	}
	close(gate)

	var disps []*frames.Disposition
	settled := 0
	for settled < 6 {
		f := pc.readFrame()
		d, ok := f.Body.(*frames.Disposition)
		if !ok {
			continue
		}
		disps = append(disps, d)
		last := d.First
		if d.Last != nil {
			last = *d.Last
		}
		settled += int(last-d.First) + 1
	}

	// Verify delivery IDs arrived in strict order 0..5.
	bh.mu.Lock()
	ids := append([]uint32(nil), bh.ids...)
	bh.mu.Unlock()
	for i, id := range ids {
		if id != uint32(i) {
			t.Fatalf("delivery order = %v, want 0..5", ids)
		}
	}

	// Verify IDs 3 and 4 were coalesced into a single ranged Released disposition.
	foundRangedReleased := false
	foundRejected := false
	for _, d := range disps {
		if _, ok := d.State.(*frames.Released); ok && d.First == 3 && d.Last != nil && *d.Last == 4 {
			foundRangedReleased = true
		}
		if r, ok := d.State.(*frames.Rejected); ok && d.First == 2 && d.Last == nil && r.Error.Condition == "test:bad" {
			foundRejected = true
		}
	}
	if !foundRangedReleased {
		t.Errorf("expected ranged Released disposition [3..4], got %+v", disps)
	}
	if !foundRejected {
		t.Errorf("expected single Rejected disposition [2], got %+v", disps)
	}
}

func TestSenderLinkSendBatchAndAtomicCredit(t *testing.T) {
	senders := make(chan *amqp.SenderLink, 1)
	srv := &amqp.Server{
		Handler: &customHandler{
			attachSender: func(ctx context.Context, l *amqp.SenderLink) error {
				senders <- l
				return nil
			},
		},
	}
	pc := newPipeClient(t, srv)
	pc.openAMQP(0)
	pc.begin(5000)

	pc.writeFrame(frames.TypeAMQP, 0, &frames.Attach{
		Name:   "rx",
		Handle: 0,
		Role:   frames.RoleReceiver,
		Source: &frames.Source{Address: "q"},
	}, nil)
	if _, ok := pc.readFrame().Body.(*frames.Attach); !ok {
		t.Fatal("expected Attach")
	}
	link := <-senders

	// Grant 3 credits and verify lock-free Credit() reports 3.
	h0 := uint32(0)
	dc := uint32(0)
	cr := uint32(3)
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Flow{
		IncomingWindow: 5000,
		OutgoingWindow: 5000,
		Handle:         &h0,
		DeliveryCount:  &dc,
		LinkCredit:     &cr,
	}, nil)

	deadline := time.Now().Add(2 * time.Second)
	for {
		c, _, err := link.Credit()
		if err != nil {
			t.Fatalf("Credit() error: %v", err)
		}
		if c == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Credit() = %d, want 3", c)
		}
		time.Sleep(time.Millisecond)
	}

	// SendBatch of 5 messages when only 3 credits exist; cancel ctx after 3
	// transfers arrive on the wire -> must report sent=3 and ctx error, leaving
	// the link healthy for subsequent sends.
	payload, _ := frames.MarshalMessage(&frames.Message{Data: [][]byte{[]byte("hi")}})
	msgs := make([]amqp.OutboundMessage, 5)
	for i := range msgs {
		msgs[i] = amqp.OutboundMessage{Payload: payload, Opts: amqp.SendOptions{Settled: true}}
	}
	ctx, cancel := context.WithCancel(context.Background())
	type res struct {
		sent int
		err  error
	}
	resCh := make(chan res, 1)
	go func() {
		n, err := link.SendBatch(ctx, msgs)
		resCh <- res{n, err}
	}()

	for range 3 {
		f := pc.readFrame()
		if _, ok := f.Body.(*frames.Transfer); !ok {
			t.Fatalf("expected Transfer, got %T", f.Body)
		}
	}
	cancel()
	r := <-resCh
	if r.sent != 3 || !errors.Is(r.err, context.Canceled) {
		t.Fatalf("SendBatch() = (%d, %v), want (3, context.Canceled)", r.sent, r.err)
	}

	// Grant 2 more credits and verify a follow-up SendBatch(2) completes cleanly.
	dc = 3
	cr = 2
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Flow{
		IncomingWindow: 5000,
		OutgoingWindow: 5000,
		Handle:         &h0,
		DeliveryCount:  &dc,
		LinkCredit:     &cr,
	}, nil)
	go func() {
		n, err := link.SendBatch(context.Background(), msgs[:2])
		resCh <- res{n, err}
	}()
	for range 2 {
		if f := pc.readFrame(); f.Body == nil {
			t.Fatal("expected Transfer")
		}
	}
	r = <-resCh
	if r.sent != 2 || r.err != nil {
		t.Fatalf("follow-up SendBatch() = (%d, %v), want (2, nil)", r.sent, r.err)
	}
}

func TestSenderLinkOnSettleBatchAndReplyDispositions(t *testing.T) {
	senders := make(chan *amqp.SenderLink, 1)
	batches := make(chan []amqp.SettlementEvent, 4)
	srv := &amqp.Server{
		Handler: &customHandler{
			attachSender: func(ctx context.Context, l *amqp.SenderLink) error {
				l.OnSettleBatch = func(events []amqp.SettlementEvent) {
					cp := append([]amqp.SettlementEvent(nil), events...)
					batches <- cp
					replies := make([]amqp.SettlementReply, 0, len(events))
					for _, ev := range events {
						if !ev.Settled {
							replies = append(replies, amqp.SettlementReply{
								DeliveryID: ev.DeliveryID,
								State:      ev.State,
							})
						}
					}
					l.ReplyDispositions(replies)
				}
				senders <- l
				return nil
			},
		},
	}
	pc := newPipeClient(t, srv)
	pc.openAMQP(0)
	pc.begin(5000)

	rsm := uint8(frames.ReceiverSettleModeSecond)
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Attach{
		Name:               "rx",
		Handle:             0,
		Role:               frames.RoleReceiver,
		ReceiverSettleMode: &rsm,
		Source:             &frames.Source{Address: "q"},
	}, nil)
	if _, ok := pc.readFrame().Body.(*frames.Attach); !ok {
		t.Fatal("expected Attach")
	}
	link := <-senders

	h0, dc, cr := uint32(0), uint32(0), uint32(4)
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Flow{
		IncomingWindow: 5000, OutgoingWindow: 5000,
		Handle: &h0, DeliveryCount: &dc, LinkCredit: &cr,
	}, nil)

	payload, _ := frames.MarshalMessage(&frames.Message{Data: [][]byte{[]byte("x")}})
	msgs := make([]amqp.OutboundMessage, 4)
	for i := range msgs {
		msgs[i] = amqp.OutboundMessage{Payload: payload, Opts: amqp.SendOptions{Tag: []byte{byte(i)}}}
	}
	go func() { _, _ = link.SendBatch(context.Background(), msgs) }()
	for range 4 {
		if _, ok := pc.readFrame().Body.(*frames.Transfer); !ok {
			t.Fatal("expected Transfer")
		}
	}

	// Send one ranged unsettled Accepted disposition for IDs 0..3.
	last := uint32(3)
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Disposition{
		Role: frames.RoleReceiver, First: 0, Last: &last, Settled: false, State: &frames.Accepted{},
	}, nil)

	ev := <-batches
	if len(ev) != 4 || ev[0].DeliveryID != 0 || ev[3].DeliveryID != 3 {
		t.Fatalf("OnSettleBatch events = %+v, want 4 events (0..3)", ev)
	}
	// Server must coalesce reply into a single ranged settled Accepted disposition.
	f := pc.readFrame()
	d, ok := f.Body.(*frames.Disposition)
	if !ok || !d.Settled || d.First != 0 || d.Last == nil || *d.Last != 3 {
		t.Fatalf("reply disposition = %#v, want ranged settled [0..3]", f.Body)
	}
}

func TestCompatNonTerminalReceivedAndTransactionalRollback(t *testing.T) {
	senders := make(chan *amqp.SenderLink, 1)
	dEvents := make(chan amqp.SettlementEvent, 8)
	srv := &amqp.Server{
		Handler: &customHandler{
			attachSender: func(ctx context.Context, l *amqp.SenderLink) error {
				l.OnSettleBatch = func(events []amqp.SettlementEvent) {
					replies := make([]amqp.SettlementReply, 0, len(events))
					for _, ev := range events {
						dEvents <- ev
						if !ev.Settled {
							_, isTxn := ev.State.(*frames.TransactionalState)
							replies = append(replies, amqp.SettlementReply{
								DeliveryID: ev.DeliveryID,
								State:      ev.State,
								Unsettled:  isTxn,
							})
						}
					}
					if len(replies) > 0 {
						l.ReplyDispositions(replies)
					}
				}
				senders <- l
				return nil
			},
		},
	}
	pc := newPipeClient(t, srv)
	pc.openAMQP(0)
	pc.begin(5000)

	rsm := uint8(frames.ReceiverSettleModeSecond)
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Attach{
		Name: "rx", Handle: 0, Role: frames.RoleReceiver, ReceiverSettleMode: &rsm,
		Source: &frames.Source{Address: "q"},
	}, nil)
	if _, ok := pc.readFrame().Body.(*frames.Attach); !ok {
		t.Fatal("expected Attach")
	}
	link := <-senders

	h0, dc, cr := uint32(0), uint32(0), uint32(10)
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Flow{
		IncomingWindow: 5000, OutgoingWindow: 5000,
		Handle: &h0, DeliveryCount: &dc, LinkCredit: &cr,
	}, nil)

	payload, _ := frames.MarshalMessage(&frames.Message{Data: [][]byte{[]byte("m")}})

	// Delivery 0: non-terminal *frames.Received must NOT settle or delete
	// unsettledOut[0]; subsequent *frames.Accepted MUST invoke OnSettleBatch.
	go func() { _ = link.Send(context.Background(), payload, amqp.SendOptions{}) }()
	if _, ok := pc.readFrame().Body.(*frames.Transfer); !ok {
		t.Fatal("expected Transfer 0")
	}
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Disposition{
		Role: frames.RoleReceiver, First: 0, Settled: false,
		State: &frames.Received{SectionNumber: 0, SectionOffset: 4},
	}, nil)

	// Immediately follow with Delivery 1 send so we verify no Settled:true
	// disposition was emitted for Delivery 0 before Transfer 1 arrives.
	go func() { _ = link.Send(context.Background(), payload, amqp.SendOptions{}) }()
	if f := pc.readFrame(); f.Body == nil {
		t.Fatal("expected Transfer 1")
	} else if _, ok := f.Body.(*frames.Transfer); !ok {
		t.Fatalf("got %T after non-terminal Received, expected Transfer 1 (no Disposition)", f.Body)
	}
	select {
	case ev := <-dEvents:
		t.Fatalf("OnSettleBatch unexpectedly fired for non-terminal state %T", ev.State)
	default:
	}

	// Now send terminal Accepted for delivery 0 -> must succeed!
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Disposition{
		Role: frames.RoleReceiver, First: 0, Settled: false, State: &frames.Accepted{},
	}, nil)
	if ev := <-dEvents; ev.DeliveryID != 0 || ev.State == nil {
		t.Fatalf("missing Accepted event for delivery 0: %+v", ev)
	}
	if f := pc.readFrame(); f.Body == nil {
		t.Fatal("expected settled Disposition reply for delivery 0")
	} else if d, ok := f.Body.(*frames.Disposition); !ok || !d.Settled || d.First != 0 {
		t.Fatalf("got %#v, want settled Disposition for 0", f.Body)
	}

	// Delivery 1: TransactionalState keeps unsettledOut[1] recoverable after
	// rollback when OnSettleBatch is set so a second disposition (Accepted)
	// still invokes OnSettleBatch.
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Disposition{
		Role: frames.RoleReceiver, First: 1, Settled: false,
		State: &frames.TransactionalState{TxnID: []byte("tx1"), Outcome: &frames.Accepted{}},
	}, nil)
	if ev := <-dEvents; ev.DeliveryID != 1 {
		t.Fatalf("expected event for delivery 1, got %+v", ev)
	} else if _, ok := ev.State.(*frames.TransactionalState); !ok {
		t.Fatalf("expected TransactionalState on delivery 1, got %T", ev.State)
	}
	if f := pc.readFrame(); f.Body == nil {
		t.Fatal("expected Disposition reply for txn delivery 1")
	} else if d, ok := f.Body.(*frames.Disposition); !ok || d.First != 1 || d.Settled {
		t.Fatalf("got %#v, want unsettled Disposition for 1", f.Body)
	}

	// After rollback, peer sends non-transactional Accepted for delivery 1.
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Disposition{
		Role: frames.RoleReceiver, First: 1, Settled: false, State: &frames.Accepted{},
	}, nil)
	if ev := <-dEvents; ev.DeliveryID != 1 {
		t.Fatalf("expected post-rollback event for delivery 1, got %+v", ev)
	} else if _, ok := ev.State.(*frames.Accepted); !ok {
		t.Fatalf("expected post-rollback Accepted on delivery 1, got %T", ev.State)
	}
	if f := pc.readFrame(); f.Body == nil {
		t.Fatal("expected Disposition reply for post-rollback delivery 1")
	} else if d, ok := f.Body.(*frames.Disposition); !ok || !d.Settled || d.First != 1 {
		t.Fatalf("got %#v, want settled Disposition for 1", f.Body)
	}

	// Delivery 2: transactional disposition followed by RetireDelivery (commit)
	// prevents duplicate later dispositions from firing OnSettleBatch.
	go func() { _ = link.Send(context.Background(), payload, amqp.SendOptions{}) }()
	if _, ok := pc.readFrame().Body.(*frames.Transfer); !ok {
		t.Fatal("expected Transfer 2")
	}
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Disposition{
		Role: frames.RoleReceiver, First: 2, Settled: false,
		State: &frames.TransactionalState{TxnID: []byte("tx2"), Outcome: &frames.Accepted{}},
	}, nil)
	<-dEvents
	pc.readFrame()
	link.Session().RetireDelivery(2)

	// Send duplicate Accepted for retired delivery 2, then Echo Flow to sync.
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Disposition{
		Role: frames.RoleReceiver, First: 2, Settled: false, State: &frames.Accepted{},
	}, nil)
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Flow{
		IncomingWindow: 5000, OutgoingWindow: 5000, Echo: true,
	}, nil)
	if f := pc.readFrame(); f.Body == nil {
		t.Fatal("expected Echo Flow")
	} else if _, ok := f.Body.(*frames.Flow); !ok {
		t.Fatalf("got %T for retired delivery, expected Echo Flow", f.Body)
	}
	select {
	case ev := <-dEvents:
		t.Fatalf("retired delivery 2 unexpectedly invoked OnSettleBatch with %T", ev.State)
	default:
	}
}

func TestCompatSASLPlainAuthenticate(t *testing.T) {
	type principal struct{ Name string }

	t.Run("accepted", func(t *testing.T) {
		var connectID, attachID any
		srv := &amqp.Server{
			AuthenticatePlain: func(ctx context.Context, authzid, authcid, password string) (any, error) {
				if authcid == "RootManageSharedAccessKey" && password == "secret" {
					return principal{Name: authcid}, nil
				}
				return nil, errors.New("invalid key")
			},
			OnConnect: func(ctx context.Context) {
				connectID = amqp.SASLIdentity(ctx)
			},
			Handler: &customHandler{
				attachReceiver: func(ctx context.Context, l *amqp.ReceiverLink) (amqp.MessageHandler, error) {
					attachID = amqp.SASLIdentity(ctx)
					return amqp.MessageHandlerFunc(func(context.Context, *amqp.Delivery) frames.DeliveryState {
						return &frames.Accepted{}
					}), nil
				},
			},
		}
		pc := newPipeClient(t, srv)
		pc.writeRaw(frames.ProtocolHeaderSASL[:])
		if hdr := pc.readHeader(); hdr != frames.ProtocolHeaderSASL {
			t.Fatalf("SASL header = % x", hdr)
		}
		if _, ok := pc.readFrame().Body.(*frames.SASLMechanisms); !ok {
			t.Fatal("expected SASLMechanisms")
		}
		pc.writeFrame(frames.TypeSASL, 0, &frames.SASLInit{
			Mechanism:       "PLAIN",
			InitialResponse: []byte("\x00RootManageSharedAccessKey\x00secret"),
		}, nil)
		out, ok := pc.readFrame().Body.(*frames.SASLOutcome)
		if !ok || out.Code != frames.SASLCodeOK {
			t.Fatalf("SASLOutcome = %+v, want OK", out)
		}

		pc.openAMQP(0)
		pc.begin(100)
		zero := uint32(0)
		pc.writeFrame(frames.TypeAMQP, 0, &frames.Attach{
			Name: "tx", Handle: 0, Role: frames.RoleSender,
			Target: &frames.Target{Address: "q"}, InitialDeliveryCount: &zero,
		}, nil)
		pc.readFrame() // Attach
		pc.readFrame() // Flow

		want := principal{Name: "RootManageSharedAccessKey"}
		if connectID != want || attachID != want {
			t.Fatalf("SASLIdentity: connect=%#v attach=%#v, want %#v", connectID, attachID, want)
		}
	})

	t.Run("rejected", func(t *testing.T) {
		srv := &amqp.Server{
			AuthenticatePlain: func(ctx context.Context, authzid, authcid, password string) (any, error) {
				return nil, errors.New("denied")
			},
			Handler: &customHandler{},
		}
		pc := newPipeClient(t, srv)
		pc.writeRaw(frames.ProtocolHeaderSASL[:])
		pc.readHeader()
		pc.readFrame() // SASLMechanisms
		pc.writeFrame(frames.TypeSASL, 0, &frames.SASLInit{
			Mechanism:       "PLAIN",
			InitialResponse: []byte("\x00user\x00wrong"),
		}, nil)
		out, ok := pc.readFrame().Body.(*frames.SASLOutcome)
		if !ok || out.Code != frames.SASLCodeAuth {
			t.Fatalf("SASLOutcome = %+v, want SASLCodeAuth", out)
		}
	})
}

func TestCompatSessionWindowAndDynamicTarget(t *testing.T) {
	senders := make(chan *amqp.SenderLink, 1)
	srv := &amqp.Server{
		Handler: &customHandler{
			attachSender: func(ctx context.Context, l *amqp.SenderLink) error {
				senders <- l
				return nil
			},
		},
	}
	pc := newPipeClient(t, srv)
	// MaxFrameSize=512 and IncomingWindow=2 force a 2000B message (>2 frames)
	// to pause strictly at window boundaries (Compat P1 #15).
	pc.openAMQP(512)
	pc.begin(2)

	// Request a dynamic target with empty address (Compat P1 #15).
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Attach{
		Name:   "reply",
		Handle: 0,
		Role:   frames.RoleReceiver,
		Source: &frames.Source{Address: "$management"},
		Target: &frames.Target{Dynamic: true},
	}, nil)
	att, ok := pc.readFrame().Body.(*frames.Attach)
	if !ok {
		t.Fatal("expected Attach reply")
	}
	if att.Target == nil || att.Target.Address == "" {
		t.Fatalf("dynamic target was not assigned a server address: %+v", att.Target)
	}
	link := <-senders
	if link.Target().Address != att.Target.Address {
		t.Fatalf("SenderLink.Target().Address = %q, wire = %q", link.Target().Address, att.Target.Address)
	}
	if link.Session().ReplyLink(att.Target.Address) != link {
		t.Fatalf("Session.ReplyLink(%q) did not find dynamic reply link", att.Target.Address)
	}

	// Grant 1 link credit while session IncomingWindow is 2.
	h0, dc, cr := uint32(0), uint32(0), uint32(1)
	nextIn := uint32(0)
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Flow{
		NextIncomingID: &nextIn, IncomingWindow: 2, OutgoingWindow: 5000,
		Handle: &h0, DeliveryCount: &dc, LinkCredit: &cr,
	}, nil)

	wantBody := bytes.Repeat([]byte("W"), 2000)
	payload, _ := frames.MarshalMessage(&frames.Message{Data: [][]byte{wantBody}})
	sendErr := make(chan error, 1)
	go func() {
		sendErr <- link.Send(context.Background(), payload, amqp.SendOptions{Settled: true})
	}()

	var assembled []byte
	framesRead := 0
	for {
		f := pc.readFrame()
		tr, ok := f.Body.(*frames.Transfer)
		if !ok {
			t.Fatalf("expected Transfer, got %T", f.Body)
		}
		assembled = append(assembled, tr.Payload...)
		framesRead++
		if !tr.More {
			break
		}
		// After every 2 frames the server MUST have exhausted window=2; verify
		// Send has not yet completed before we send Flow.
		if framesRead%2 == 0 {
			select {
			case err := <-sendErr:
				t.Fatalf("Send finished early after %d frames (window violation): %v", framesRead, err)
			default:
			}
			nextIn = uint32(framesRead)
			pc.writeFrame(frames.TypeAMQP, 0, &frames.Flow{
				NextIncomingID: &nextIn, IncomingWindow: 2, OutgoingWindow: 5000,
			}, nil)
		}
	}
	if err := <-sendErr; err != nil {
		t.Fatalf("Send() error: %v", err)
	}
	if framesRead < 4 {
		t.Fatalf("expected >= 4 frames for 2000B payload at MaxFrameSize=512, got %d", framesRead)
	}
	m, err := frames.UnmarshalMessage(assembled)
	if err != nil {
		t.Fatalf("UnmarshalMessage() error: %v", err)
	}
	if !bytes.Equal(m.Data[0], wantBody) {
		t.Fatalf("reassembled multi-frame body corrupted (len %d vs %d)", len(m.Data[0]), len(wantBody))
	}
}

func BenchmarkTransportBatchPipeline(b *testing.B) {
	bh := &batchHandler{}
	srv := &amqp.Server{
		Handler: &customHandler{
			attachReceiver: func(ctx context.Context, l *amqp.ReceiverLink) (amqp.MessageHandler, error) {
				return bh, nil
			},
		},
		ReceiverCredit: 500,
	}
	pc := newPipeClient(b, srv)
	pc.openAMQP(65536)
	pc.begin(5000)

	zero := uint32(0)
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Attach{
		Name: "tx", Handle: 0, Role: frames.RoleSender,
		Target: &frames.Target{Address: "q"}, InitialDeliveryCount: &zero,
	}, nil)
	pc.readFrame() // Attach
	pc.readFrame() // Flow

	payload, _ := frames.MarshalMessage(&frames.Message{Data: [][]byte{make([]byte, 256)}})
	const batchSize = 32
	var nextID uint32
	var readScratch []byte

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		for range batchSize {
			id := nextID
			nextID++
			pc.queueFrame(frames.TypeAMQP, 0, &frames.Transfer{
				Handle: 0, DeliveryID: &id, DeliveryTag: []byte{byte(id)}, MessageFormat: &zero,
			}, payload)
		}
		pc.flush()
		acked := 0
		for acked < batchSize {
			f, err := frames.ReadFrameReuse(pc.br, 1<<20, &readScratch)
			if err != nil {
				b.Fatal(err)
			}
			if d, ok := f.Body.(*frames.Disposition); ok {
				last := d.First
				if d.Last != nil {
					last = *d.Last
				}
				acked += int(last-d.First) + 1
			}
		}
	}
}
