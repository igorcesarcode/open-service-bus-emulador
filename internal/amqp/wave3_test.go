package amqp

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
)

type w3Handler struct {
	attachReceiver func(ctx context.Context, l *ReceiverLink) (MessageHandler, error)
	attachSender   func(ctx context.Context, l *SenderLink) error
}

func (h *w3Handler) AttachReceiver(ctx context.Context, l *ReceiverLink) (MessageHandler, error) {
	if h.attachReceiver != nil {
		return h.attachReceiver(ctx, l)
	}
	return nil, NewError(CondNotFound, "no receiver")
}

func (h *w3Handler) AttachSender(ctx context.Context, l *SenderLink) error {
	if h.attachSender != nil {
		return h.attachSender(ctx, l)
	}
	return NewError(CondNotFound, "no sender")
}

type w3Pipe struct {
	t       testing.TB
	conn    net.Conn
	br      *bufio.Reader
	bw      *bufio.Writer
	scratch []byte
	done    chan struct{}
	srv     *Server
}

func newW3Pipe(t testing.TB, srv *Server) *w3Pipe {
	t.Helper()
	cConn, sConn := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.ServeConn(sConn)
	}()
	p := &w3Pipe{
		t:    t,
		conn: cConn,
		br:   bufio.NewReaderSize(cConn, 64*1024),
		bw:   bufio.NewWriterSize(cConn, 64*1024),
		done: done,
		srv:  srv,
	}
	t.Cleanup(func() {
		cConn.Close()
		srv.Close()
		<-done
	})
	return p
}

func (p *w3Pipe) writeFrame(ch uint16, body frames.Body, payload []byte) {
	p.t.Helper()
	var err error
	p.scratch, err = frames.WriteFrame(p.bw, p.scratch, frames.TypeAMQP, ch, body, payload)
	if err != nil {
		p.t.Fatalf("WriteFrame(%T): %v", body, err)
	}
	if err := p.bw.Flush(); err != nil {
		p.t.Fatalf("Flush(%T): %v", body, err)
	}
}

func (p *w3Pipe) readFrame() frames.Frame {
	p.t.Helper()
	f, err := frames.ReadFrame(p.br, 1<<20)
	if err != nil {
		p.t.Fatalf("ReadFrame: %v", err)
	}
	return f
}

func (p *w3Pipe) openAndBegin(maxFrame, inWin uint32) {
	p.t.Helper()
	if _, err := p.bw.Write(frames.ProtocolHeaderAMQP[:]); err != nil {
		p.t.Fatal(err)
	}
	if err := p.bw.Flush(); err != nil {
		p.t.Fatal(err)
	}
	var hdr [8]byte
	if _, err := io.ReadFull(p.br, hdr[:]); err != nil {
		p.t.Fatal(err)
	}
	open := &frames.Open{ContainerID: "w3"}
	if maxFrame > 0 {
		open.MaxFrameSize = &maxFrame
	}
	p.writeFrame(0, open, nil)
	if _, ok := p.readFrame().Body.(*frames.Open); !ok {
		p.t.Fatal("want Open")
	}
	p.writeFrame(0, &frames.Begin{NextOutgoingID: 0, IncomingWindow: inWin, OutgoingWindow: 5000}, nil)
	if _, ok := p.readFrame().Body.(*frames.Begin); !ok {
		p.t.Fatal("want Begin")
	}
}

// halfCloseConn delivers pre-buffered client bytes followed by io.EOF while
// allowing the server to write responses to respBuf.
type halfCloseConn struct {
	mu      sync.Mutex
	in      *bytes.Reader
	out     bytes.Buffer
	closed  bool
	writeCh chan struct{}
}

func (c *halfCloseConn) Read(p []byte) (int, error) {
	n, err := c.in.Read(p)
	if err == io.EOF {
		return n, io.EOF
	}
	return n, err
}
func (c *halfCloseConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0, net.ErrClosed
	}
	return c.out.Write(p)
}
func (c *halfCloseConn) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	return nil
}
func (c *halfCloseConn) LocalAddr() net.Addr                { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1} }
func (c *halfCloseConn) RemoteAddr() net.Addr               { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 2} }
func (c *halfCloseConn) SetDeadline(t time.Time) error      { return nil }
func (c *halfCloseConn) SetReadDeadline(t time.Time) error  { return nil }
func (c *halfCloseConn) SetWriteDeadline(t time.Time) error { return nil }

// P0 #9: buffered incoming frames (e.g., Begin + Attach + Detach + Close) must
// all be processed and their replies flushed even when readLoop hits io.EOF
// immediately after buffering them.
func TestWave3BufferedIncomingDrainedOnPeerEOF(t *testing.T) {
	for iter := range 30 {
		var attached atomic.Int32
		srv := &Server{
			Handler: &w3Handler{
				attachSender: func(ctx context.Context, l *SenderLink) error {
					attached.Add(1)
					return nil
				},
			},
		}
		var wire bytes.Buffer
		wire.Write(frames.ProtocolHeaderAMQP[:])
		var sc []byte
		sc, _ = frames.WriteFrame(&wire, sc, frames.TypeAMQP, 0, &frames.Open{ContainerID: "eof-test"}, nil)
		sc, _ = frames.WriteFrame(&wire, sc, frames.TypeAMQP, 0, &frames.Begin{IncomingWindow: 100, OutgoingWindow: 100}, nil)
		sc, _ = frames.WriteFrame(&wire, sc, frames.TypeAMQP, 0, &frames.Attach{
			Name: "rx", Handle: 0, Role: frames.RoleReceiver, Source: &frames.Source{Address: "q"},
		}, nil)
		sc, _ = frames.WriteFrame(&wire, sc, frames.TypeAMQP, 0, &frames.Close{}, nil)

		hc := &halfCloseConn{in: bytes.NewReader(wire.Bytes())}
		srv.ServeConn(hc)

		if attached.Load() != 1 {
			t.Fatalf("iter %d: buffered Attach was dropped before EOF (attached=%d)", iter, attached.Load())
		}
		// Server output must contain ProtocolHeader + Open + Begin + Attach + Close reply!
		r := bufio.NewReader(bytes.NewReader(hc.out.Bytes()))
		var hdr [8]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil || hdr != frames.ProtocolHeaderAMQP {
			t.Fatalf("iter %d: bad server header %x, err=%v", iter, hdr, err)
		}
		var gotClose bool
		for {
			f, err := frames.ReadFrame(r, 1<<20)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("iter %d: ReadFrame(server out): %v", iter, err)
			}
			if _, ok := f.Body.(*frames.Close); ok {
				gotClose = true
			}
		}
		if !gotClose {
			t.Fatalf("iter %d: server failed to drain and flush Close reply on peer EOF", iter)
		}
	}
}

// P0 #10: ReplyDispositions and settleOutgoingSingle must not emit Disposition
// frames onto ended or reused session channels.
func TestWave3DispositionGuardOnEndedOrReusedSession(t *testing.T) {
	senders := make(chan *SenderLink, 4)
	var oldSettleFn func(frames.DeliveryState)
	settleReady := make(chan struct{})

	srv := &Server{
		Handler: &w3Handler{
			attachSender: func(ctx context.Context, l *SenderLink) error {
				senders <- l
				return nil
			},
		},
	}
	p := newW3Pipe(t, srv)
	p.openAndBegin(0, 5000)

	rsm := uint8(frames.ReceiverSettleModeSecond)
	p.writeFrame(0, &frames.Attach{
		Name: "s1", Handle: 0, Role: frames.RoleReceiver, ReceiverSettleMode: &rsm,
		Source: &frames.Source{Address: "q"},
	}, nil)
	p.readFrame() // Attach
	link1 := <-senders
	oldSess := link1.Session()

	h0, dc, cr := uint32(0), uint32(0), uint32(5)
	p.writeFrame(0, &frames.Flow{IncomingWindow: 5000, OutgoingWindow: 5000, Handle: &h0, DeliveryCount: &dc, LinkCredit: &cr}, nil)

	payload, _ := frames.MarshalMessage(&frames.Message{Data: [][]byte{[]byte("hi")}})
	go func() {
		_ = link1.Send(context.Background(), payload, SendOptions{
			OnSettle: func(st frames.DeliveryState, settle func(frames.DeliveryState)) {
				oldSettleFn = settle
				close(settleReady)
			},
		})
	}()
	p.readFrame() // Transfer 0
	p.writeFrame(0, &frames.Disposition{Role: frames.RoleReceiver, First: 0, Settled: false, State: &frames.Accepted{}}, nil)
	<-settleReady

	// End session 0 and immediately open a NEW session reusing channel 0.
	p.writeFrame(0, &frames.End{}, nil)
	if _, ok := p.readFrame().Body.(*frames.End); !ok {
		t.Fatal("expected End reply")
	}
	p.writeFrame(0, &frames.Begin{NextOutgoingID: 0, IncomingWindow: 5000, OutgoingWindow: 5000}, nil)
	if _, ok := p.readFrame().Body.(*frames.Begin); !ok {
		t.Fatal("expected Begin reply on reused channel 0")
	}

	// Now fire BOTH stale callbacks from the ended session!
	oldSettleFn(&frames.Accepted{})
	oldSess.ReplyDispositions([]SettlementReply{{DeliveryID: 0, State: &frames.Accepted{}}})

	// Send Echo Flow on the new session and verify the VERY NEXT frame is Flow (no stray Disposition!).
	p.writeFrame(0, &frames.Flow{IncomingWindow: 5000, OutgoingWindow: 5000, Echo: true}, nil)
	f := p.readFrame()
	if _, ok := f.Body.(*frames.Flow); !ok {
		t.Fatalf("got %T on reused session channel 0, want Flow (stale Disposition leaked!)", f.Body)
	}
}

// P0 #11: SendBatch must never report (0, ErrConnClosed) when some messages
// were already written to the wire before connection close.
func TestWave3SendBatchPartialSentOnConnClose(t *testing.T) {
	payload, _ := frames.MarshalMessage(&frames.Message{Data: [][]byte{[]byte("m")}})
	for iter := range 40 {
		senders := make(chan *SenderLink, 1)
		srv := &Server{
			Handler: &w3Handler{
				attachSender: func(ctx context.Context, l *SenderLink) error {
					senders <- l
					return nil
				},
			},
		}
		p := newW3Pipe(t, srv)
		p.openAndBegin(0, 5000)

		p.writeFrame(0, &frames.Attach{
			Name: "rx", Handle: 0, Role: frames.RoleReceiver, Source: &frames.Source{Address: "q"},
		}, nil)
		p.readFrame() // Attach
		link := <-senders

		// Grant exactly 2 credits for a 5-message batch.
		h0, dc, cr := uint32(0), uint32(0), uint32(2)
		p.writeFrame(0, &frames.Flow{
			IncomingWindow: 5000, OutgoingWindow: 5000,
			Handle: &h0, DeliveryCount: &dc, LinkCredit: &cr,
		}, nil)

		msgs := make([]OutboundMessage, 5)
		for i := range msgs {
			msgs[i] = OutboundMessage{Payload: payload, Opts: SendOptions{Settled: true}}
		}
		type resT struct {
			sent int
			err  error
		}
		resCh := make(chan resT, 1)
		go func() {
			sent, err := link.SendBatch(context.Background(), msgs)
			resCh <- resT{sent, err}
		}()

		// Read the 2 written Transfers, then abruptly close peer connection!
		for range 2 {
			if _, ok := p.readFrame().Body.(*frames.Transfer); !ok {
				t.Fatalf("iter %d: expected Transfer", iter)
			}
		}
		p.conn.Close()

		res := <-resCh
		if res.sent != 2 || !errors.Is(res.err, ErrConnClosed) {
			t.Fatalf("iter %d: SendBatch() = (%d, %v), want (2, ErrConnClosed)", iter, res.sent, res.err)
		}
	}
}

// P0 #12: uint32 link-credit and session-window underflow must clamp to 0 and
// never wrap to ~4.29B or roll deliveryCount backwards in finishDrain.
func TestWave3CreditAndWindowUnderflowAndWrap(t *testing.T) {
	// Unit tests for remainingCredit (including uint32 wrap and MaxUint32 window).
	cases := []struct {
		peer, grant, local, want uint32
	}{
		{0, 10, 0, 10},
		{2, 10, 5, 7},
		{2, 0, 5, 0},                        // revoked credit while 3 in flight
		{2, 2, 5, 0},                        // reduced below in-flight
		{0xFFFFFFFE, 10, 1, 7},              // uint32 wraparound
		{0xFFFFFFFE, 2, 1, 0},               // wraparound underflow
		{0, math.MaxUint32, 0, math.MaxUint32},
		{0, math.MaxUint32, 3, math.MaxUint32 - 3},
	}
	for _, tc := range cases {
		if got := remainingCredit(tc.peer, tc.grant, tc.local); got != tc.want {
			t.Errorf("remainingCredit(%d, %d, %d) = %d, want %d", tc.peer, tc.grant, tc.local, got, tc.want)
		}
	}

	// Wire test: server sends 3 deliveries (deliveryCount=3), peer sends lagging
	// Flow(DeliveryCount=1, LinkCredit=0, Drain=true, IncomingWindow=0, NextIncomingID=1).
	senders := make(chan *SenderLink, 1)
	srv := &Server{
		Handler: &w3Handler{
			attachSender: func(ctx context.Context, l *SenderLink) error {
				senders <- l
				return nil
			},
		},
	}
	p := newW3Pipe(t, srv)
	p.openAndBegin(0, 5000)
	p.writeFrame(0, &frames.Attach{
		Name: "rx", Handle: 0, Role: frames.RoleReceiver, Source: &frames.Source{Address: "q"},
	}, nil)
	p.readFrame() // Attach
	link := <-senders

	h0, dc, cr := uint32(0), uint32(0), uint32(3)
	p.writeFrame(0, &frames.Flow{
		IncomingWindow: 5000, OutgoingWindow: 5000,
		Handle: &h0, DeliveryCount: &dc, LinkCredit: &cr,
	}, nil)

	payload, _ := frames.MarshalMessage(&frames.Message{Data: [][]byte{[]byte("x")}})
	for range 3 {
		if err := link.Send(context.Background(), payload, SendOptions{Settled: true}); err != nil {
			t.Fatalf("Send: %v", err)
		}
		p.readFrame()
	}

	// Now send lagging Flow with LinkCredit=0, Drain=true, NextIncomingID=1, IncomingWindow=0.
	lagDC := uint32(1)
	zero := uint32(0)
	lagIn := uint32(1)
	p.writeFrame(0, &frames.Flow{
		NextIncomingID: &lagIn, IncomingWindow: 0, OutgoingWindow: 5000,
		Handle: &h0, DeliveryCount: &lagDC, LinkCredit: &zero, Drain: true,
	}, nil)

	// finishDrain replies with Flow: DeliveryCount must stay 3 (NOT roll back!) and LinkCredit must be 0.
	f := p.readFrame()
	fl, ok := f.Body.(*frames.Flow)
	if !ok {
		t.Fatalf("expected drain Flow reply, got %T", f.Body)
	}
	if fl.DeliveryCount == nil || *fl.DeliveryCount != 3 {
		t.Fatalf("drain reply DeliveryCount = %v, want 3", fl.DeliveryCount)
	}
	if fl.LinkCredit == nil || *fl.LinkCredit != 0 {
		t.Fatalf("drain reply LinkCredit = %v, want 0", fl.LinkCredit)
	}
	credit, drain, err := link.Credit()
	if err != nil || credit != 0 || drain {
		t.Fatalf("Credit() after drain = (%d, %v, %v), want (0, false, nil)", credit, drain, err)
	}
	// Verify remoteIncomingWindow clamped to 0 (not ~4.29B).
	doneCheck := make(chan uint32, 1)
	link.Session().conn.post(func() { doneCheck <- link.Session().remoteIncomingWindow })
	if win := <-doneCheck; win != 0 {
		t.Fatalf("remoteIncomingWindow = %d, want 0 (underflowed!)", win)
	}
}

// P0 #13: Session.unregister must delete s.byName[sl.name] even when sl.target == nil.
func TestWave3UnregisterDeletesByNameWithoutTarget(t *testing.T) {
	senders := make(chan *SenderLink, 1)
	srv := &Server{
		Handler: &w3Handler{
			attachSender: func(ctx context.Context, l *SenderLink) error {
				senders <- l
				return nil
			},
		},
	}
	p := newW3Pipe(t, srv)
	p.openAndBegin(0, 5000)

	p.writeFrame(0, &frames.Attach{
		Name:   "no-target-link",
		Handle: 0,
		Role:   frames.RoleReceiver,
		Source: &frames.Source{Address: "q"},
		Target: nil,
	}, nil)
	p.readFrame() // Attach
	link := <-senders

	if got := link.Session().ReplyLink("no-target-link"); got != link {
		t.Fatalf("ReplyLink before detach = %v, want %v", got, link)
	}

	p.writeFrame(0, &frames.Detach{Handle: 0, Closed: true}, nil)
	if _, ok := p.readFrame().Body.(*frames.Detach); !ok {
		t.Fatal("expected Detach reply")
	}

	if got := link.Session().ReplyLink("no-target-link"); got != nil {
		t.Fatalf("ReplyLink after detach = %v, want nil (leaked in byName!)", got)
	}
}

// P1 #4 & P1 #5: unsettledOut clears wire payload/tail/done/batch refs and does
// not leak entries across transactional dispositions when OnSettleBatch == nil.
func TestWave3UnsettledOutClearsRefsAndDoesNotLeakOnLegacyTxn(t *testing.T) {
	senders := make(chan *SenderLink, 1)
	srv := &Server{
		Handler: &w3Handler{
			attachSender: func(ctx context.Context, l *SenderLink) error {
				senders <- l
				return nil
			},
		},
	}
	p := newW3Pipe(t, srv)
	p.openAndBegin(0, 5000)
	rsm := uint8(frames.ReceiverSettleModeSecond)
	p.writeFrame(0, &frames.Attach{
		Name: "rx", Handle: 0, Role: frames.RoleReceiver, ReceiverSettleMode: &rsm,
		Source: &frames.Source{Address: "q"},
	}, nil)
	p.readFrame()
	link := <-senders

	h0, dc, cr := uint32(0), uint32(0), uint32(10)
	p.writeFrame(0, &frames.Flow{IncomingWindow: 5000, OutgoingWindow: 5000, Handle: &h0, DeliveryCount: &dc, LinkCredit: &cr}, nil)

	prefix := []byte("prefix-bytes")
	tail := bytes.Repeat([]byte("T"), 4096)
	sent, err := link.SendBatch(context.Background(), []OutboundMessage{{
		Payload: prefix,
		Tail:    tail,
		Opts: SendOptions{
			Settled: false,
			OnSettle: func(st frames.DeliveryState, settle func(frames.DeliveryState)) {
				settle(st)
			},
		},
	}})
	if err != nil || sent != 1 {
		t.Fatalf("SendBatch = (%d, %v), want (1, nil)", sent, err)
	}
	tr := p.readFrame().Body.(*frames.Transfer)
	if !bytes.Equal(tr.Payload, append(prefix, tail...)) {
		t.Fatal("2-piece payload mismatch")
	}

	// Verify unsettledOut[0] cleared payload, tail, done, batch!
	checkCh := make(chan string, 1)
	link.Session().conn.post(func() {
		o := link.Session().unsettledOut[0]
		switch {
		case o == nil:
			checkCh <- "missing unsettledOut[0]"
		case o.payload != nil || o.tail != nil || o.done != nil || o.batch != nil:
			checkCh <- "wire refs not nilled"
		default:
			checkCh <- ""
		}
	})
	if msg := <-checkCh; msg != "" {
		t.Fatal(msg)
	}

	// Send TransactionalState on legacy OnSettle link (OnSettleBatch == nil) -> must NOT leak unsettledOut[0].
	p.writeFrame(0, &frames.Disposition{
		Role: frames.RoleReceiver, First: 0, Settled: false,
		State: &frames.TransactionalState{TxnID: []byte("tx"), Outcome: &frames.Accepted{}},
	}, nil)
	p.readFrame() // Disposition reply

	lenCh := make(chan int, 1)
	link.Session().conn.post(func() { lenCh <- len(link.Session().unsettledOut) })
	if n := <-lenCh; n != 0 {
		t.Fatalf("len(unsettledOut) = %d after legacy txn disposition, want 0", n)
	}
}

// P1 #6: postNonBlocking preserves exact FIFO order under burst load with zero
// goroutine spawns, and handshake shutdown does not wait 30s.
func TestWave3PostNonBlockingFIFOAndHandshakeShutdown(t *testing.T) {
	t.Run("fifo_burst_zero_goroutines", func(t *testing.T) {
		senders := make(chan *SenderLink, 1)
		srv := &Server{
			Handler: &w3Handler{
				attachSender: func(ctx context.Context, l *SenderLink) error {
					senders <- l
					return nil
				},
			},
		}
		p := newW3Pipe(t, srv)
		p.openAndBegin(0, 5000)
		p.writeFrame(0, &frames.Attach{
			Name: "rx", Handle: 0, Role: frames.RoleReceiver, Source: &frames.Source{Address: "q"},
		}, nil)
		p.readFrame()
		link := <-senders
		c := link.Session().conn

		const burst = 500
		var order []int
		done := make(chan struct{})
		gBefore := runtime.NumGoroutine()
		// Post burst from inside the frame loop itself so reqQ exceeds 128 before draining.
		c.post(func() {
			for i := range burst {
				idx := i
				c.postNonBlocking(func() {
					order = append(order, idx)
					if idx == burst-1 {
						close(done)
					}
				})
			}
		})
		<-done
		gAfter := runtime.NumGoroutine()
		if len(order) != burst {
			t.Fatalf("ran %d callbacks, want %d", len(order), burst)
		}
		for i, got := range order {
			if got != i {
				t.Fatalf("FIFO order broken at %d: got %d", i, got)
			}
		}
		if gAfter > gBefore+5 {
			t.Errorf("goroutine count jumped from %d to %d during postNonBlocking burst", gBefore, gAfter)
		}
	})

	t.Run("handshake_shutdown_unblocks_immediately", func(t *testing.T) {
		srv := &Server{Handler: &w3Handler{}}
		cConn, sConn := net.Pipe()
		defer cConn.Close()
		done := make(chan struct{})
		go func() {
			defer close(done)
			srv.ServeConn(sConn)
		}()
		// Give ServeConn a moment to enter handshake(), then close immediately.
		time.Sleep(15 * time.Millisecond)
		start := time.Now()
		srv.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("ServeConn hung in handshake after Server.Close()")
		}
		if d := time.Since(start); d > time.Second {
			t.Errorf("shutdown took %v, want <1s", d)
		}
	})
}

// Hotspot #4: 2-piece scatter SendBatch across single-frame and multi-frame splits.
func TestWave3SendBatchScatterMultiFrame(t *testing.T) {
	senders := make(chan *SenderLink, 1)
	srv := &Server{
		Handler: &w3Handler{
			attachSender: func(ctx context.Context, l *SenderLink) error {
				senders <- l
				return nil
			},
		},
	}
	p := newW3Pipe(t, srv)
	// Small max-frame-size (512B) forces multi-frame splits across Payload and Tail.
	p.openAndBegin(512, 5000)
	p.writeFrame(0, &frames.Attach{
		Name: "rx", Handle: 0, Role: frames.RoleReceiver, Source: &frames.Source{Address: "q"},
	}, nil)
	p.readFrame()
	link := <-senders

	h0, dc, cr := uint32(0), uint32(0), uint32(10)
	p.writeFrame(0, &frames.Flow{
		IncomingWindow: 5000, OutgoingWindow: 5000,
		Handle: &h0, DeliveryCount: &dc, LinkCredit: &cr,
	}, nil)

	msgs := []OutboundMessage{
		// Single-frame 2-piece.
		{Payload: []byte("prefix-"), Tail: []byte("small-tail"), Opts: SendOptions{Settled: true}},
		// Multi-frame splitting across Payload -> Tail boundary.
		{Payload: bytes.Repeat([]byte("A"), 300), Tail: bytes.Repeat([]byte("B"), 900), Opts: SendOptions{Settled: true}},
		// Multi-frame splitting inside Payload and again inside Tail.
		{Payload: bytes.Repeat([]byte("C"), 700), Tail: bytes.Repeat([]byte("D"), 700), Opts: SendOptions{Settled: true}},
		// Empty Payload, non-empty Tail.
		{Payload: nil, Tail: bytes.Repeat([]byte("E"), 600), Opts: SendOptions{Settled: true}},
		// Empty Tail, non-empty Payload.
		{Payload: bytes.Repeat([]byte("F"), 600), Tail: nil, Opts: SendOptions{Settled: true}},
	}
	errCh := make(chan error, 1)
	go func() {
		n, err := link.SendBatch(context.Background(), msgs)
		if err != nil {
			errCh <- err
			return
		}
		if n != len(msgs) {
			errCh <- errors.New("short send")
			return
		}
		errCh <- nil
	}()

	for i, wantMsg := range msgs {
		var got []byte
		for {
			tr, ok := p.readFrame().Body.(*frames.Transfer)
			if !ok {
				t.Fatalf("msg %d: expected Transfer", i)
			}
			got = append(got, tr.Payload...)
			if !tr.More {
				break
			}
		}
		want := append(append([]byte(nil), wantMsg.Payload...), wantMsg.Tail...)
		if !bytes.Equal(got, want) {
			t.Fatalf("msg %d: got len %d, want len %d (content mismatch)", i, len(got), len(want))
		}
	}
	if err := <-errCh; err != nil {
		t.Fatalf("SendBatch error: %v", err)
	}
}

// Hotspot #3: multi-frame receiver assembly avoids 128KB over-allocation for
// small 2-frame messages and safely handles concurrent multi-frame transfers.
func TestWave3MultiFrameReceiveCapacityAndIntegrity(t *testing.T) {
	gotCh := make(chan *Delivery, 4)
	srv := &Server{
		Handler: &w3Handler{
			attachReceiver: func(ctx context.Context, l *ReceiverLink) (MessageHandler, error) {
				return MessageHandlerFunc(func(ctx context.Context, d *Delivery) frames.DeliveryState {
					d.DetachPayload()
					gotCh <- d
					return &frames.Accepted{}
				}), nil
			},
		},
	}
	p := newW3Pipe(t, srv)
	p.openAndBegin(65536, 5000)

	zero := uint32(0)
	p.writeFrame(0, &frames.Attach{
		Name: "tx", Handle: 0, Role: frames.RoleSender,
		Target: &frames.Target{Address: "q"}, InitialDeliveryCount: &zero,
	}, nil)
	p.readFrame() // Attach
	p.readFrame() // Flow

	// Send a 2-frame 8KB message (4KB + 4KB): cap(d.Payload) should be ~8KB, NOT 128KB!
	id0 := uint32(0)
	c1 := bytes.Repeat([]byte("X"), 4096)
	c2 := bytes.Repeat([]byte("Y"), 4096)
	p.writeFrame(0, &frames.Transfer{Handle: 0, DeliveryID: &id0, DeliveryTag: []byte("t0"), MessageFormat: &zero, More: true}, c1)
	p.writeFrame(0, &frames.Transfer{Handle: 0, More: false}, c2)

	d := <-gotCh
	if len(d.Payload) != 8192 || !bytes.Equal(d.Payload[:4096], c1) || !bytes.Equal(d.Payload[4096:], c2) {
		t.Fatalf("reassembled payload mismatch (len=%d)", len(d.Payload))
	}
	if cap(d.Payload) > 16384 {
		t.Errorf("multi-frame 8KB message over-allocated cap=%d, want <= 16384", cap(d.Payload))
	}
	if _, ok := p.readFrame().Body.(*frames.Disposition); !ok {
		t.Fatal("expected Disposition")
	}
}

// Wave 4: pooled single-frame & multi-frame assembly buffers release cleanly on
// handler return, detach safely when retained, grow across pool classes, and
// clean up on abort/oversize without aliasing or races.
func TestWave4PooledDeliveryReleaseDetachAndGrowth(t *testing.T) {
	var (
		mu       sync.Mutex
		detached [][]byte
		seen     int
	)
	doneCh := make(chan struct{}, 16)
	srv := &Server{
		MaxMessageSize: 32 * 1024,
		Handler: &w3Handler{
			attachReceiver: func(ctx context.Context, l *ReceiverLink) (MessageHandler, error) {
				return MessageHandlerFunc(func(ctx context.Context, d *Delivery) frames.DeliveryState {
					mu.Lock()
					seen++
					// Detach even-numbered deliveries to retain their payloads;
					// leave odd-numbered deliveries attached so ReceiverLink
					// releases their pooled buffers immediately after return.
					if d.ID%2 == 0 {
						d.DetachPayload()
						detached = append(detached, d.Payload)
					} else {
						// Verify content inside handler before automatic release.
						if len(d.Payload) == 0 {
							t.Errorf("delivery %d empty payload", d.ID)
						}
					}
					mu.Unlock()
					doneCh <- struct{}{}
					return &frames.Accepted{}
				}), nil
			},
		},
	}
	p := newW3Pipe(t, srv)
	p.openAndBegin(65536, 5000)

	zero := uint32(0)
	p.writeFrame(0, &frames.Attach{
		Name: "tx", Handle: 0, Role: frames.RoleSender,
		Target: &frames.Target{Address: "q"}, InitialDeliveryCount: &zero,
	}, nil)
	p.readFrame() // Attach
	p.readFrame() // Flow

	// 1. Multi-frame delivery growing across 3 pool classes (3KB + 3KB + 6KB + 6KB = 18KB),
	//    detached by handler (ID 0).
	id0 := uint32(0)
	p0a := bytes.Repeat([]byte("A"), 3072)
	p0b := bytes.Repeat([]byte("B"), 3072)
	p0c := bytes.Repeat([]byte("C"), 6144)
	p0d := bytes.Repeat([]byte("D"), 6144)
	want0 := bytes.Join([][]byte{p0a, p0b, p0c, p0d}, nil)
	p.writeFrame(0, &frames.Transfer{Handle: 0, DeliveryID: &id0, DeliveryTag: []byte("t0"), MessageFormat: &zero, More: true}, p0a)
	p.writeFrame(0, &frames.Transfer{Handle: 0, More: true}, p0b)
	p.writeFrame(0, &frames.Transfer{Handle: 0, More: true}, p0c)
	p.writeFrame(0, &frames.Transfer{Handle: 0, More: false}, p0d)
	<-doneCh
	if _, ok := p.readFrame().Body.(*frames.Disposition); !ok {
		t.Fatal("expected Disposition for ID 0")
	}

	// 2. Aborted multi-frame delivery (must release partial buffer and not deliver).
	idAbort := uint32(99)
	p.writeFrame(0, &frames.Transfer{Handle: 0, DeliveryID: &idAbort, DeliveryTag: []byte("ta"), MessageFormat: &zero, More: true}, bytes.Repeat([]byte("X"), 4096))
	p.writeFrame(0, &frames.Transfer{Handle: 0, Aborted: true}, nil)

	// 3. Oversized multi-frame delivery (> 32KB MaxMessageSize -> rejected, buffer released).
	idOver := uint32(1)
	p.writeFrame(0, &frames.Transfer{Handle: 0, DeliveryID: &idOver, DeliveryTag: []byte("to"), MessageFormat: &zero, More: true}, bytes.Repeat([]byte("O"), 20*1024))
	p.writeFrame(0, &frames.Transfer{Handle: 0, More: false}, bytes.Repeat([]byte("O"), 20*1024))
	fOver := p.readFrame()
	if disp, ok := fOver.Body.(*frames.Disposition); !ok {
		t.Fatalf("expected Disposition for oversized delivery, got %T", fOver.Body)
	} else if _, isRej := disp.State.(*frames.Rejected); !isRej {
		t.Fatalf("expected Rejected for oversized delivery, got %T", disp.State)
	}

	// 4. Subsequent single-frame (ID 2 detached, ID 3 released) and multi-frame (ID 4 detached, ID 5 released)
	//    deliveries reuse released pooled buffers without corrupting earlier detached payloads.
	want2 := bytes.Repeat([]byte("2"), 1500)
	id2 := uint32(2)
	p.writeFrame(0, &frames.Transfer{Handle: 0, DeliveryID: &id2, DeliveryTag: []byte("t2"), MessageFormat: &zero}, want2)
	<-doneCh
	p.readFrame()

	id3 := uint32(3)
	p.writeFrame(0, &frames.Transfer{Handle: 0, DeliveryID: &id3, DeliveryTag: []byte("t3"), MessageFormat: &zero}, bytes.Repeat([]byte("3"), 1500))
	<-doneCh
	p.readFrame()

	want4 := bytes.Join([][]byte{bytes.Repeat([]byte("4"), 5000), bytes.Repeat([]byte("5"), 5000)}, nil)
	id4 := uint32(4)
	p.writeFrame(0, &frames.Transfer{Handle: 0, DeliveryID: &id4, DeliveryTag: []byte("t4"), MessageFormat: &zero, More: true}, want4[:5000])
	p.writeFrame(0, &frames.Transfer{Handle: 0, More: false}, want4[5000:])
	<-doneCh
	p.readFrame()

	id5 := uint32(5)
	p.writeFrame(0, &frames.Transfer{Handle: 0, DeliveryID: &id5, DeliveryTag: []byte("t5"), MessageFormat: &zero, More: true}, bytes.Repeat([]byte("6"), 5000))
	p.writeFrame(0, &frames.Transfer{Handle: 0, More: false}, bytes.Repeat([]byte("7"), 5000))
	<-doneCh
	p.readFrame()

	// Verify all detached payloads remained completely intact after pool reuse!
	mu.Lock()
	defer mu.Unlock()
	if seen != 5 || len(detached) != 3 {
		t.Fatalf("seen=%d detached=%d, want 5 and 3", seen, len(detached))
	}
	if !bytes.Equal(detached[0], want0) {
		t.Errorf("detached multi-frame ID 0 corrupted (len=%d)", len(detached[0]))
	}
	if !bytes.Equal(detached[1], want2) {
		t.Errorf("detached single-frame ID 2 corrupted (len=%d)", len(detached[1]))
	}
	if !bytes.Equal(detached[2], want4) {
		t.Errorf("detached multi-frame ID 4 corrupted (len=%d)", len(detached[2]))
	}
}
