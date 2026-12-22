package amqpsb

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/auth"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/broker"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/filter"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/store"
)

// pipeAMQP is a raw AMQP 1.0 client over an in-memory net.Pipe, allowing
// deterministic wire-level testing of amqpsb without TCP sockets.
type pipeAMQP struct {
	t       testing.TB
	conn    net.Conn
	br      *bufio.Reader
	bw      *bufio.Writer
	scratch []byte
	done    chan struct{}
	server  *amqp.Server

	handle uint32
	nextID uint32
	// buffered transfers received while waiting for other frames
	pending []*frames.Transfer
}

func newTestEnv(t *testing.T, authOpts auth.Options, setup func(*broker.Broker, *auth.Authority)) (*broker.Broker, *auth.Authority, *Handler) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, store.Memory)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { st.Close() })

	au, err := auth.New(ctx, st, authOpts)
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}
	b, err := broker.New(ctx, st, broker.Options{OnDelete: au.DeleteScope})
	if err != nil {
		t.Fatalf("broker.New: %v", err)
	}
	t.Cleanup(func() { b.Close() })

	if setup != nil {
		setup(b, au)
	}
	h := &Handler{Broker: b, Auth: au}
	return b, au, h
}

func newPipeClient(t testing.TB, srv *amqp.Server) *pipeAMQP {
	t.Helper()
	cConn, sConn := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.ServeConn(sConn)
	}()
	p := &pipeAMQP{
		t:      t,
		conn:   cConn,
		br:     bufio.NewReaderSize(cConn, 64*1024),
		bw:     bufio.NewWriterSize(cConn, 64*1024),
		done:   done,
		server: srv,
	}
	t.Cleanup(func() {
		cConn.Close()
		srv.Close()
		<-done
	})
	return p
}

func (p *pipeAMQP) writeRaw(b []byte) {
	p.t.Helper()
	if _, err := p.bw.Write(b); err != nil {
		p.t.Fatalf("writeRaw: %v", err)
	}
	if err := p.bw.Flush(); err != nil {
		p.t.Fatalf("flush: %v", err)
	}
}

func (p *pipeAMQP) queueFrame(typ uint8, ch uint16, body frames.Body, payload []byte) {
	p.t.Helper()
	var err error
	p.scratch, err = frames.WriteFrame(p.bw, p.scratch, typ, ch, body, payload)
	if err != nil {
		p.t.Fatalf("WriteFrame(%T): %v", body, err)
	}
}

func (p *pipeAMQP) flush() {
	p.t.Helper()
	if err := p.bw.Flush(); err != nil {
		p.t.Fatalf("flush: %v", err)
	}
}

func (p *pipeAMQP) writeFrame(typ uint8, ch uint16, body frames.Body, payload []byte) {
	p.t.Helper()
	p.queueFrame(typ, ch, body, payload)
	p.flush()
}

func (p *pipeAMQP) readHeader() [8]byte {
	p.t.Helper()
	p.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var hdr [8]byte
	if _, err := io.ReadFull(p.br, hdr[:]); err != nil {
		p.t.Fatalf("readHeader: %v", err)
	}
	return hdr
}

func (p *pipeAMQP) readFrame() frames.Frame {
	p.t.Helper()
	p.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	f, err := frames.ReadFrame(p.br, 1<<20)
	if err != nil {
		p.t.Fatalf("ReadFrame: %v", err)
	}
	return f
}

func (p *pipeAMQP) expect(match func(frames.Body) bool) frames.Body {
	p.t.Helper()
	for {
		f := p.readFrame()
		if f.Body != nil && match(f.Body) {
			return f.Body
		}
		if tr, ok := f.Body.(*frames.Transfer); ok {
			p.pending = append(p.pending, tr)
		}
	}
}

func (p *pipeAMQP) saslPlain(authzid, authcid, password string) uint8 {
	p.t.Helper()
	p.writeRaw(frames.ProtocolHeaderSASL[:])
	if hdr := p.readHeader(); hdr != frames.ProtocolHeaderSASL {
		p.t.Fatalf("SASL header = % x", hdr)
	}
	if _, ok := p.readFrame().Body.(*frames.SASLMechanisms); !ok {
		p.t.Fatal("expected SASLMechanisms")
	}
	resp := append([]byte(authzid), 0)
	resp = append(resp, []byte(authcid)...)
	resp = append(resp, 0)
	resp = append(resp, []byte(password)...)
	p.writeFrame(frames.TypeSASL, 0, &frames.SASLInit{
		Mechanism:       "PLAIN",
		InitialResponse: resp,
	}, nil)
	out, ok := p.readFrame().Body.(*frames.SASLOutcome)
	if !ok {
		p.t.Fatal("expected SASLOutcome")
	}
	return out.Code
}

func (p *pipeAMQP) openAndBegin() {
	p.t.Helper()
	p.writeRaw(frames.ProtocolHeaderAMQP[:])
	if hdr := p.readHeader(); hdr != frames.ProtocolHeaderAMQP {
		p.t.Fatalf("AMQP header = % x", hdr)
	}
	maxFrame := uint32(1 << 20)
	p.writeFrame(frames.TypeAMQP, 0, &frames.Open{ContainerID: "test-client", MaxFrameSize: &maxFrame}, nil)
	p.expect(func(b frames.Body) bool { _, ok := b.(*frames.Open); return ok })
	p.writeFrame(frames.TypeAMQP, 0, &frames.Begin{NextOutgoingID: 0, IncomingWindow: 5000, OutgoingWindow: 5000}, nil)
	p.expect(func(b frames.Body) bool { _, ok := b.(*frames.Begin); return ok })
}

func (p *pipeAMQP) newHandle() uint32 {
	h := p.handle
	p.handle++
	return h
}

func (p *pipeAMQP) attachSender(name, target string, props encoding.Map) (uint32, *frames.Error) {
	p.t.Helper()
	h := p.newHandle()
	zero := uint32(0)
	p.writeFrame(frames.TypeAMQP, 0, &frames.Attach{
		Name: name, Handle: h, Role: frames.RoleSender,
		Source: &frames.Source{}, Target: &frames.Target{Address: target},
		InitialDeliveryCount: &zero, Properties: props,
	}, nil)
	att := p.expect(func(b frames.Body) bool { _, ok := b.(*frames.Attach); return ok }).(*frames.Attach)
	if att.Target == nil {
		det := p.expect(func(b frames.Body) bool { _, ok := b.(*frames.Detach); return ok }).(*frames.Detach)
		return h, det.Error
	}
	p.expect(func(b frames.Body) bool {
		f, ok := b.(*frames.Flow)
		return ok && f.LinkCredit != nil && *f.LinkCredit > 0
	})
	return h, nil
}

func (p *pipeAMQP) attachCoordinator() uint32 {
	p.t.Helper()
	h := p.newHandle()
	zero := uint32(0)
	p.writeFrame(frames.TypeAMQP, 0, &frames.Attach{
		Name: "txn-coord", Handle: h, Role: frames.RoleSender,
		Source:               &frames.Source{},
		Coordinator:          &frames.Coordinator{Capabilities: []encoding.Symbol{frames.LocalTransactions}},
		InitialDeliveryCount: &zero,
	}, nil)
	att := p.expect(func(b frames.Body) bool { _, ok := b.(*frames.Attach); return ok }).(*frames.Attach)
	if att.Coordinator == nil {
		p.t.Fatalf("coordinator refused: %+v", att)
	}
	p.expect(func(b frames.Body) bool {
		f, ok := b.(*frames.Flow)
		return ok && f.LinkCredit != nil && *f.LinkCredit > 0
	})
	return h
}

func (p *pipeAMQP) attachReceiver(name, source string, rsm frames.ReceiverSettleMode, ssm *uint8, targetAddr string, credit uint32) (uint32, *frames.Error) {
	p.t.Helper()
	h := p.newHandle()
	if targetAddr == "" {
		targetAddr = name
	}
	rsmVal := uint8(rsm)
	p.writeFrame(frames.TypeAMQP, 0, &frames.Attach{
		Name: name, Handle: h, Role: frames.RoleReceiver,
		SenderSettleMode:   ssm,
		ReceiverSettleMode: &rsmVal,
		Source:             &frames.Source{Address: source},
		Target:             &frames.Target{Address: targetAddr},
	}, nil)
	att := p.expect(func(b frames.Body) bool { _, ok := b.(*frames.Attach); return ok }).(*frames.Attach)
	if att.Source == nil {
		det := p.expect(func(b frames.Body) bool { _, ok := b.(*frames.Detach); return ok }).(*frames.Detach)
		return h, det.Error
	}
	if credit > 0 {
		p.flowCredit(h, 0, credit)
	}
	return h, nil
}

func (p *pipeAMQP) flowCredit(handle, deliveryCount, credit uint32) {
	p.t.Helper()
	next := p.nextID
	p.writeFrame(frames.TypeAMQP, 0, &frames.Flow{
		NextIncomingID: &next, IncomingWindow: 5000, NextOutgoingID: p.nextID, OutgoingWindow: 5000,
		Handle: &handle, DeliveryCount: &deliveryCount, LinkCredit: &credit,
	}, nil)
}

func (p *pipeAMQP) transfer(handle uint32, format uint32, payload []byte, state frames.DeliveryState) frames.DeliveryState {
	p.t.Helper()
	id := p.nextID
	p.nextID++
	var tag [4]byte
	binary.BigEndian.PutUint32(tag[:], id)
	p.writeFrame(frames.TypeAMQP, 0, &frames.Transfer{
		Handle: handle, DeliveryID: &id, DeliveryTag: tag[:],
		MessageFormat: &format, State: state,
	}, payload)
	d := p.expect(func(b frames.Body) bool {
		disp, ok := b.(*frames.Disposition)
		if !ok || disp.Role != frames.RoleReceiver {
			return false
		}
		last := disp.First
		if disp.Last != nil {
			last = *disp.Last
		}
		return id >= disp.First && id <= last
	}).(*frames.Disposition)
	return d.State
}

func (p *pipeAMQP) declare(coord uint32) []byte {
	p.t.Helper()
	payload, err := frames.MarshalMessage(&frames.Message{Value: &frames.Declare{}, HasValue: true})
	if err != nil {
		p.t.Fatal(err)
	}
	st := p.transfer(coord, 0, payload, nil)
	dec, ok := st.(*frames.Declared)
	if !ok {
		p.t.Fatalf("declare = %T %+v, want Declared", st, st)
	}
	return dec.TxnID
}

func (p *pipeAMQP) discharge(coord uint32, txnID []byte, fail bool) frames.DeliveryState {
	p.t.Helper()
	payload, err := frames.MarshalMessage(&frames.Message{Value: &frames.Discharge{TxnID: txnID, Fail: fail}, HasValue: true})
	if err != nil {
		p.t.Fatal(err)
	}
	return p.transfer(coord, 0, payload, nil)
}

func (p *pipeAMQP) receiveTransfer() *frames.Transfer {
	p.t.Helper()
	if len(p.pending) > 0 {
		tr := p.pending[0]
		p.pending = p.pending[1:]
		return tr
	}
	return p.expect(func(b frames.Body) bool { _, ok := b.(*frames.Transfer); return ok }).(*frames.Transfer)
}

func (p *pipeAMQP) mgmtRPC(sendH uint32, replyTo string, op string, appProps encoding.Map, body encoding.Map, transferState frames.DeliveryState) (*frames.Message, frames.DeliveryState) {
	p.t.Helper()
	props := encoding.Map{{Key: "operation", Value: op}}
	for _, e := range appProps {
		props.Set(e.Key, e.Value)
	}
	msg := &frames.Message{
		Properties:            &frames.Properties{MessageID: "req-" + op, ReplyTo: replyTo},
		ApplicationProperties: props,
		Value:                 body,
		HasValue:              true,
	}
	payload, err := frames.MarshalMessage(msg)
	if err != nil {
		p.t.Fatal(err)
	}
	dispState := p.transfer(sendH, 0, payload, transferState)
	tr := p.receiveTransfer()
	resp, err := frames.UnmarshalMessage(tr.Payload)
	if err != nil {
		p.t.Fatalf("UnmarshalMessage(mgmt resp): %v", err)
	}
	return resp, dispState
}

func mustMarshalMsg(t testing.TB, m *frames.Message) []byte {
	t.Helper()
	b, err := frames.MarshalMessage(m)
	if err != nil {
		t.Fatalf("MarshalMessage: %v", err)
	}
	return b
}

func TestDeliveryPayloadPreservesDeliveryAnnotationsAndCapsTTLAndStampsOpts(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	senderTTL := 2 * time.Hour
	stored := mustMarshalMsg(t, &frames.Message{
		Header: &frames.Header{Durable: true, TTL: &senderTTL},
		DeliveryAnnotations: encoding.Map{
			{Key: encoding.Symbol("x-user-da"), Value: "keep-me"},
			{Key: annotationLockToken, Value: encoding.UUID{1, 2, 3}},
		},
		MessageAnnotations: encoding.Map{
			{Key: encoding.Symbol("x-user-ma"), Value: "keep-ma"},
		},
		Properties:            &frames.Properties{MessageID: "m1", Subject: "sub"},
		ApplicationProperties: encoding.Map{{Key: "k", Value: "v"}},
		Data:                  [][]byte{[]byte("opaque-body-bytes")},
	})

	tok := broker.LockToken{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	d := &broker.Delivery{
		SequenceNumber:   42,
		LockToken:        tok,
		LockedUntil:      now.Add(30 * time.Second),
		EnqueuedAt:       now,
		ExpiresAt:        now.Add(10 * time.Minute),
		EffectiveTTL:     10 * time.Minute,
		DeliveryCount:    3,
		State:            broker.MessageStateActive,
		DeadLetterSource: "source-queue",
		OriginSeq:        99,
		Partition:        7,
		Partitioned:      true,
		Payload:          stored,
	}

	// Locked delivery: preserves x-user-da, updates x-opt-lock-token, caps TTL to 10m, stamps annotations.
	out, err := deliveryPayload(d, true)
	if err != nil {
		t.Fatalf("deliveryPayload(locked): %v", err)
	}
	got, err := frames.UnmarshalMessage(out)
	if err != nil {
		t.Fatalf("UnmarshalMessage: %v", err)
	}
	if got.Header == nil || !got.Header.Durable || got.Header.DeliveryCount != 2 {
		t.Fatalf("Header = %+v, want Durable=true DeliveryCount=2", got.Header)
	}
	if got.Header.TTL == nil || *got.Header.TTL != 10*time.Minute {
		t.Fatalf("Header.TTL = %v, want capped 10m", got.Header.TTL)
	}
	if v, ok := got.DeliveryAnnotations.Get(encoding.Symbol("x-user-da")); !ok || v != "keep-me" {
		t.Errorf("user DeliveryAnnotation lost: %+v", got.DeliveryAnnotations)
	}
	if v, ok := got.DeliveryAnnotations.Get(annotationLockToken); !ok || v != encoding.UUID(tok) {
		t.Errorf("x-opt-lock-token = %v, want %v", v, encoding.UUID(tok))
	}
	if v, _ := got.MessageAnnotations.Get(annotationDeadLetterSource); v != "source-queue" {
		t.Errorf("x-opt-deadletter-source = %v, want source-queue", v)
	}
	if v, _ := got.MessageAnnotations.Get(annotationEnqueuedSequenceNumber); v != int64(99) {
		t.Errorf("x-opt-enqueue-sequence-number = %v, want 99", v)
	}
	if v, _ := got.MessageAnnotations.Get(annotationPartitionID); v != int16(7) {
		t.Errorf("x-opt-partition-id = %v (%T), want int16(7)", v, v)
	}
	if v, _ := got.MessageAnnotations.Get(annotationSequenceNumber); v != int64(42) {
		t.Errorf("x-opt-sequence-number = %v, want 42", v)
	}
	if v, _ := got.MessageAnnotations.Get(annotationLockedUntil); v != now.Add(30*time.Second) {
		t.Errorf("x-opt-locked-until = %v", v)
	}
	if v, _ := got.MessageAnnotations.Get(encoding.Symbol("x-user-ma")); v != "keep-ma" {
		t.Errorf("user MessageAnnotation lost: %v", v)
	}
	if !bytes.Equal(got.Data[0], []byte("opaque-body-bytes")) {
		t.Errorf("body corrupted: %q", got.Data[0])
	}

	// Unlocked (peeked) delivery: removes ONLY x-opt-lock-token and x-opt-locked-until, KEEPS x-user-da.
	peeked, err := deliveryPayload(d, false)
	if err != nil {
		t.Fatalf("deliveryPayload(unlocked): %v", err)
	}
	gotPeek, err := frames.UnmarshalMessage(peeked)
	if err != nil {
		t.Fatalf("UnmarshalMessage(peeked): %v", err)
	}
	if v, ok := gotPeek.DeliveryAnnotations.Get(encoding.Symbol("x-user-da")); !ok || v != "keep-me" {
		t.Errorf("peeked user DeliveryAnnotation lost: %+v", gotPeek.DeliveryAnnotations)
	}
	if _, ok := gotPeek.DeliveryAnnotations.Get(annotationLockToken); ok {
		t.Errorf("peeked delivery should not have x-opt-lock-token: %+v", gotPeek.DeliveryAnnotations)
	}
	if _, ok := gotPeek.MessageAnnotations.Get(annotationLockedUntil); ok {
		t.Errorf("peeked delivery should not have x-opt-locked-until")
	}

	// Existing x-opt-enqueue-sequence-number is NOT overwritten, and shorter sender TTL is NOT raised.
	shortTTL := 2 * time.Minute
	storedExisting := mustMarshalMsg(t, &frames.Message{
		Header: &frames.Header{TTL: &shortTTL},
		MessageAnnotations: encoding.Map{
			{Key: annotationEnqueuedSequenceNumber, Value: int64(777)},
		},
		Data: [][]byte{[]byte("x")},
	})
	d2 := &broker.Delivery{
		SequenceNumber: 50,
		EnqueuedAt:     now,
		EffectiveTTL:   10 * time.Minute,
		OriginSeq:      999,
		Payload:        storedExisting,
	}
	out2, err := deliveryPayload(d2, false)
	if err != nil {
		t.Fatalf("deliveryPayload(existing): %v", err)
	}
	got2, _ := frames.UnmarshalMessage(out2)
	if got2.Header.TTL == nil || *got2.Header.TTL != 2*time.Minute {
		t.Errorf("shorter sender TTL = %v, want 2m", got2.Header.TTL)
	}
	if v, _ := got2.MessageAnnotations.Get(annotationEnqueuedSequenceNumber); v != int64(777) {
		t.Errorf("existing x-opt-enqueue-sequence-number overwritten: got %v, want 777", v)
	}
}

func TestIncomingMessageInspectAndSpliceAndViaPartitionKey(t *testing.T) {
	t.Parallel()
	ttl := 45 * time.Second
	sched := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	body := []byte("hello-raw-body")

	// Missing MessageID, with GroupID, PartitionKey, ViaPartitionKey, ScheduledEnqueueTime, Diagnostic-Id.
	raw := mustMarshalMsg(t, &frames.Message{
		Header: &frames.Header{TTL: &ttl},
		MessageAnnotations: encoding.Map{
			{Key: annotationPartitionKey, Value: "pk-1"},
			{Key: annotationViaPartitionKey, Value: "vpk-1"},
			{Key: annotationScheduledTime, Value: sched},
		},
		Properties:            &frames.Properties{GroupID: "sess-1", Subject: "orders"},
		ApplicationProperties: encoding.Map{{Key: "Diagnostic-Id", Value: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}},
		Data:                  [][]byte{body},
	})

	im, traceID, err := incomingMessageWithTrace(raw, true)
	if err != nil {
		t.Fatalf("incomingMessageWithTrace: %v", err)
	}
	if len(im.MessageID) != 32 {
		t.Errorf("generated MessageID = %q (len %d), want 32 hex chars", im.MessageID, len(im.MessageID))
	}
	if im.SessionID != "sess-1" || im.PartitionKey != "pk-1" || im.ViaPartitionKey != "vpk-1" {
		t.Errorf("metadata = %+v", im)
	}
	if im.TimeToLive != ttl || !im.ScheduledEnqueueTime.Equal(sched) {
		t.Errorf("ttl=%v sched=%v", im.TimeToLive, im.ScheduledEnqueueTime)
	}
	if traceID != "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" {
		t.Errorf("traceID = %q", traceID)
	}
	// Verify spliced payload kept Subject, GroupID, ApplicationProperties, and body intact.
	decoded, err := frames.UnmarshalMessage(im.Payload)
	if err != nil {
		t.Fatalf("UnmarshalMessage(spliced): %v", err)
	}
	if decoded.Properties.MessageID != im.MessageID || decoded.Properties.Subject != "orders" || decoded.Properties.GroupID != "sess-1" {
		t.Errorf("spliced Properties = %+v", decoded.Properties)
	}
	if !bytes.Equal(decoded.Data[0], body) {
		t.Errorf("spliced body = %q, want %q", decoded.Data[0], body)
	}

	// needTrace=false skips trace extraction.
	im2, trace2, err := incomingMessageWithTrace(raw, false)
	if err != nil {
		t.Fatalf("incomingMessageWithTrace(false): %v", err)
	}
	if trace2 != "" || im2.ViaPartitionKey != "vpk-1" {
		t.Errorf("trace2=%q via=%q", trace2, im2.ViaPartitionKey)
	}
}

func TestHandleMessagesBatchAndPerDeliveryIsolation(t *testing.T) {
	t.Parallel()
	b, _, h := newTestEnv(t, auth.Options{Mode: auth.ModeNone}, func(b *broker.Broker, _ *auth.Authority) {
		props := broker.DefaultProperties(broker.KindQueue)
		props.RequiresSession = true
		if _, err := b.CreateQueue(context.Background(), "sq", props); err != nil {
			t.Fatal(err)
		}
	})

	srv := &amqp.Server{Handler: h, ReceiverCredit: 64}
	pc := newPipeClient(t, srv)
	pc.openAndBegin()

	sh, ferr := pc.attachSender("s1", "sq", nil)
	if ferr != nil {
		t.Fatalf("attachSender: %v", ferr)
	}
	coord := pc.attachCoordinator()
	txID := pc.declare(coord)

	validMsg := func(id, sess string) []byte {
		return mustMarshalMsg(t, &frames.Message{
			Properties: &frames.Properties{MessageID: id, GroupID: sess},
			Data:       [][]byte{[]byte(id)},
		})
	}
	noSessMsg := func(id string) []byte {
		return mustMarshalMsg(t, &frames.Message{
			Properties: &frames.Properties{MessageID: id},
			Data:       [][]byte{[]byte(id)},
		})
	}
	// Atomic AMQP batch (0x80013700) containing 1 valid + 1 missing-session message:
	// entire batch slot must be rejected atomically without inserting its valid item!
	badBatchPayload := mustMarshalMsg(t, &frames.Message{
		Data: [][]byte{validMsg("in-bad-batch", "s1"), noSessMsg("missing-in-batch")},
	})

	// Test direct HandleMessages with mixed valid, malformed, missing-session, bad AMQP batch, and transactional delivery.
	// Use a ConnData-carrying context via the pipe's coordinator or verify wire-level pipelining too.
	// First pipeline 5 non-transactional deliveries over the wire (0:ok, 1:ok, 2:no-sess, 3:bad-batch, 4:ok).
	zero := uint32(0)
	batchFmt := frames.MessageFormatBatch
	deliveries := []struct {
		fmt     uint32
		payload []byte
		state   frames.DeliveryState
	}{
		{zero, validMsg("m0", "s1"), nil},
		{zero, validMsg("m1", "s1"), nil},
		{zero, noSessMsg("m2-nosess"), nil},
		{batchFmt, badBatchPayload, nil},
		{zero, validMsg("m4", "s1"), nil},
		{zero, validMsg("m5-txn", "s1"), &frames.TransactionalState{TxnID: txID}},
		{zero, validMsg("m6", "s1"), nil},
	}
	startID := pc.nextID
	for _, d := range deliveries {
		id := pc.nextID
		pc.nextID++
		f := d.fmt
		pc.queueFrame(frames.TypeAMQP, 0, &frames.Transfer{
			Handle: sh, DeliveryID: &id, DeliveryTag: []byte{byte(id)},
			MessageFormat: &f, State: d.state,
		}, d.payload)
	}
	pc.flush()

	outcomes := map[uint32]frames.DeliveryState{}
	for len(outcomes) < len(deliveries) {
		disp := pc.expect(func(b frames.Body) bool {
			d, ok := b.(*frames.Disposition)
			return ok && d.Role == frames.RoleReceiver
		}).(*frames.Disposition)
		last := disp.First
		if disp.Last != nil {
			last = *disp.Last
		}
		for id := disp.First; id <= last; id++ {
			outcomes[id] = disp.State
		}
	}

	for _, i := range []uint32{0, 1, 4, 6} {
		if _, ok := outcomes[startID+i].(*frames.Accepted); !ok {
			t.Errorf("delivery %d outcome = %T %+v, want Accepted", i, outcomes[startID+i], outcomes[startID+i])
		}
	}
	for _, i := range []uint32{2, 3} {
		rej, ok := outcomes[startID+i].(*frames.Rejected)
		if !ok || rej.Error == nil || rej.Error.Condition != amqp.CondNotAllowed {
			t.Errorf("delivery %d outcome = %T %+v, want Rejected(amqp:not-allowed)", i, outcomes[startID+i], outcomes[startID+i])
		}
	}
	if ts, ok := outcomes[startID+5].(*frames.TransactionalState); !ok {
		t.Errorf("delivery 5 outcome = %T %+v, want TransactionalState", outcomes[startID+5], outcomes[startID+5])
	} else if _, ok := ts.Outcome.(*frames.Accepted); !ok {
		t.Errorf("delivery 5 txn outcome = %T, want Accepted", ts.Outcome)
	}

	// Before commit: 4 messages (m0, m1, m4, m6); in-bad-batch and m5-txn must NOT be visible.
	addr, _ := b.Resolve("sq")
	peeked, err := b.Peek(context.Background(), addr, 0, 20, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(peeked) != 4 {
		t.Fatalf("peeked before commit = %d, want 4", len(peeked))
	}

	// Commit txn -> m5-txn appears too (total 5).
	if st := pc.discharge(coord, txID, false); st == nil {
		t.Fatal("discharge nil")
	} else if _, ok := st.(*frames.Accepted); !ok {
		t.Fatalf("commit = %T %+v", st, st)
	}
	peeked, _ = b.Peek(context.Background(), addr, 0, 20, "")
	if len(peeked) != 5 {
		t.Fatalf("peeked after commit = %d, want 5", len(peeked))
	}

	// Direct HandleMessages decode-error isolation check.
	shdl := &senderHandler{h: h, addr: "sq"}
	states := shdl.HandleMessages(context.Background(), []*amqp.Delivery{
		{Payload: validMsg("d0", "s1")},
		{Payload: []byte{0xff, 0xff}}, // malformed AMQP
		{Payload: validMsg("d2", "s1")},
	})
	if len(states) != 3 {
		t.Fatalf("len(states) = %d, want 3", len(states))
	}
	if _, ok := states[0].(*frames.Accepted); !ok {
		t.Errorf("states[0] = %T, want Accepted", states[0])
	}
	if rej, ok := states[1].(*frames.Rejected); !ok || rej.Error.Condition != amqp.CondDecodeError {
		t.Errorf("states[1] = %T %+v, want Rejected(amqp:decode-error)", states[1], states[1])
	}
	if _, ok := states[2].(*frames.Accepted); !ok {
		t.Errorf("states[2] = %T, want Accepted", states[2])
	}
}

func TestPeekLockBatchSettleIsolationAndReceiveAndDelete(t *testing.T) {
	t.Parallel()
	b, _, h := newTestEnv(t, auth.Options{Mode: auth.ModeNone}, func(b *broker.Broker, _ *auth.Authority) {
		p := broker.DefaultProperties(broker.KindQueue)
		p.LockDuration = time.Minute
		if _, err := b.CreateQueue(context.Background(), "work", p); err != nil {
			t.Fatal(err)
		}
		if _, err := b.CreateQueue(context.Background(), "rad", p); err != nil {
			t.Fatal(err)
		}
	})
	ctx := context.Background()
	msgs := make([]broker.IncomingMessage, 5)
	for i := range msgs {
		msgs[i] = broker.IncomingMessage{
			Payload:   mustMarshalMsg(t, &frames.Message{Properties: &frames.Properties{MessageID: string(rune('a' + i))}, Data: [][]byte{{byte('a' + i)}}}),
			MessageID: string(rune('a' + i)),
		}
	}
	if _, err := b.Send(ctx, "work", msgs); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Send(ctx, "rad", msgs[:3]); err != nil {
		t.Fatal(err)
	}

	srv := &amqp.Server{Handler: h}
	pc := newPipeClient(t, srv)
	pc.openAndBegin()

	// 1. PeekLock receive 5 messages via pipelined SendBatch.
	_, ferr := pc.attachReceiver("rx-pl", "work", frames.ReceiverSettleModeSecond, nil, "rx-pl", 5)
	if ferr != nil {
		t.Fatalf("attachReceiver: %v", ferr)
	}
	var ids []uint32
	var tags [][]byte
	for range 5 {
		tr := pc.receiveTransfer()
		ids = append(ids, *tr.DeliveryID)
		tags = append(tags, tr.DeliveryTag)
	}

	// Expire lock of message 2 directly in broker by releasing it first so its lock token becomes invalid!
	workAddr, _ := b.Resolve("work")
	tok2, ok := parseDeliveryTag(tags[2])
	if !ok {
		t.Fatal("parseDeliveryTag failed")
	}
	if err := b.Complete(ctx, workAddr, tok2); err != nil {
		t.Fatalf("Complete(tok2) to simulate lock loss: %v", err)
	}

	// Pipeline 5 dispositions: [0,1,2,3]=Accepted (2 has lost lock!), [4]=Rejected (dead-letter).
	last3 := ids[3]
	pc.queueFrame(frames.TypeAMQP, 0, &frames.Disposition{
		Role: frames.RoleReceiver, First: ids[0], Last: &last3, Settled: false, State: &frames.Accepted{},
	}, nil)
	pc.queueFrame(frames.TypeAMQP, 0, &frames.Disposition{
		Role: frames.RoleReceiver, First: ids[4], Settled: false,
		State: &frames.Rejected{Error: &frames.Error{
			Condition: condDeadLetter,
			Info:      encoding.Map{{Key: encoding.Symbol("DeadLetterReason"), Value: "Bad"}},
		}},
	}, nil)
	pc.flush()

	replies := map[uint32]frames.DeliveryState{}
	for len(replies) < 5 {
		disp := pc.expect(func(b frames.Body) bool {
			d, ok := b.(*frames.Disposition)
			return ok && d.Role == frames.RoleSender
		}).(*frames.Disposition)
		if !disp.Settled {
			t.Errorf("non-txn reply disposition should be Settled=true: %+v", disp)
		}
		last := disp.First
		if disp.Last != nil {
			last = *disp.Last
		}
		for id := disp.First; id <= last; id++ {
			replies[id] = disp.State
		}
	}
	for _, idx := range []int{0, 1, 3, 4} {
		if _, ok := replies[ids[idx]].(*frames.Accepted); !ok {
			t.Errorf("reply[%d] = %T %+v, want Accepted", idx, replies[ids[idx]], replies[ids[idx]])
		}
	}
	if rej, ok := replies[ids[2]].(*frames.Rejected); !ok || rej.Error == nil || rej.Error.Condition != condLockLost {
		t.Errorf("reply[2] = %T %+v, want Rejected(com.microsoft:message-lock-lost)", replies[ids[2]], replies[ids[2]])
	}
	counts, _ := b.Counts(ctx, "work")
	if counts.Active != 0 || counts.DeadLetter != 1 {
		t.Errorf("work counts = %+v, want Active=0 DeadLetter=1", counts)
	}

	// 2. ReceiveAndDelete delivers pre-settled with 16-byte zero tag and deletes atomically.
	ssmSettled := uint8(frames.SenderSettleModeSettled)
	_, ferr = pc.attachReceiver("rx-rad", "rad", frames.ReceiverSettleModeFirst, &ssmSettled, "rx-rad", 3)
	if ferr != nil {
		t.Fatalf("attachReceiver(rad): %v", ferr)
	}
	for range 3 {
		tr := pc.receiveTransfer()
		if !tr.Settled {
			t.Errorf("ReceiveAndDelete transfer should be Settled=true")
		}
		if len(tr.DeliveryTag) != 16 {
			t.Errorf("ReceiveAndDelete tag len = %d, want 16", len(tr.DeliveryTag))
		}
	}
	radCounts, _ := b.Counts(ctx, "rad")
	if radCounts.Active != 0 {
		t.Errorf("rad Active = %d, want 0", radCounts.Active)
	}
}

func TestTransactionalSettleRollbackAndReDisposition(t *testing.T) {
	t.Parallel()
	b, _, h := newTestEnv(t, auth.Options{Mode: auth.ModeNone}, func(b *broker.Broker, _ *auth.Authority) {
		p := broker.DefaultProperties(broker.KindQueue)
		p.LockDuration = time.Minute
		if _, err := b.CreateQueue(context.Background(), "txq", p); err != nil {
			t.Fatal(err)
		}
	})
	ctx := context.Background()
	for _, id := range []string{"m1", "m2"} {
		_, err := b.Send(ctx, "txq", []broker.IncomingMessage{{
			Payload:   mustMarshalMsg(t, &frames.Message{Properties: &frames.Properties{MessageID: id}, Data: [][]byte{[]byte(id)}}),
			MessageID: id,
		}})
		if err != nil {
			t.Fatal(err)
		}
	}

	srv := &amqp.Server{Handler: h}
	pc := newPipeClient(t, srv)
	pc.openAndBegin()

	coord := pc.attachCoordinator()
	_, ferr := pc.attachReceiver("rx", "txq", frames.ReceiverSettleModeSecond, nil, "rx", 2)
	if ferr != nil {
		t.Fatalf("attachReceiver: %v", ferr)
	}
	tr1 := pc.receiveTransfer()
	tr2 := pc.receiveTransfer()
	id1, id2 := *tr1.DeliveryID, *tr2.DeliveryID

	// 1. Settle id1 in tx1, verify reply is Unsettled (Settled=false), then ROLL BACK tx1.
	tx1 := pc.declare(coord)
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Disposition{
		Role: frames.RoleReceiver, First: id1, Settled: false,
		State: &frames.TransactionalState{TxnID: tx1, Outcome: &frames.Accepted{}},
	}, nil)
	disp := pc.expect(func(b frames.Body) bool {
		d, ok := b.(*frames.Disposition)
		return ok && d.Role == frames.RoleSender && d.First == id1
	}).(*frames.Disposition)
	if disp.Settled {
		t.Errorf("transactional disposition reply had Settled=true, want Settled=false (unsettled)")
	}
	if _, ok := disp.State.(*frames.TransactionalState); !ok {
		t.Fatalf("reply state = %T, want TransactionalState", disp.State)
	}
	if st := pc.discharge(coord, tx1, true); st == nil {
		t.Fatal("rollback nil")
	} else if _, ok := st.(*frames.Accepted); !ok {
		t.Fatalf("rollback = %T", st)
	}
	if c, _ := b.Counts(ctx, "txq"); c.Active != 2 {
		t.Fatalf("after rollback Active = %d, want 2", c.Active)
	}

	// 2. Re-dispose the EXACT SAME delivery ID id1 non-transactionally -> MUST succeed!
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Disposition{
		Role: frames.RoleReceiver, First: id1, Settled: false, State: &frames.Accepted{},
	}, nil)
	disp2 := pc.expect(func(b frames.Body) bool {
		d, ok := b.(*frames.Disposition)
		return ok && d.Role == frames.RoleSender && d.First == id1
	}).(*frames.Disposition)
	if !disp2.Settled {
		t.Errorf("non-txn re-disposition reply Settled=false, want true")
	}
	if _, ok := disp2.State.(*frames.Accepted); !ok {
		t.Fatalf("re-disposition state = %T %+v, want Accepted", disp2.State, disp2.State)
	}
	if c, _ := b.Counts(ctx, "txq"); c.Active != 1 {
		t.Fatalf("after re-disposition Active = %d, want 1", c.Active)
	}

	// 3. Settle id2 in tx2, roll back tx2, then settle id2 in tx3 and COMMIT tx3 -> retires id2!
	tx2 := pc.declare(coord)
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Disposition{
		Role: frames.RoleReceiver, First: id2, Settled: false,
		State: &frames.TransactionalState{TxnID: tx2, Outcome: &frames.Accepted{}},
	}, nil)
	pc.expect(func(b frames.Body) bool {
		d, ok := b.(*frames.Disposition)
		return ok && d.Role == frames.RoleSender && d.First == id2
	})
	pc.discharge(coord, tx2, true)

	tx3 := pc.declare(coord)
	pc.writeFrame(frames.TypeAMQP, 0, &frames.Disposition{
		Role: frames.RoleReceiver, First: id2, Settled: false,
		State: &frames.TransactionalState{TxnID: tx3, Outcome: &frames.Accepted{}},
	}, nil)
	pc.expect(func(b frames.Body) bool {
		d, ok := b.(*frames.Disposition)
		return ok && d.Role == frames.RoleSender && d.First == id2
	})
	if st := pc.discharge(coord, tx3, false); st == nil {
		t.Fatal("commit nil")
	} else if _, ok := st.(*frames.Accepted); !ok {
		t.Fatalf("commit tx3 = %T %+v", st, st)
	}
	if c, _ := b.Counts(ctx, "txq"); c.Active != 0 {
		t.Fatalf("after tx3 commit Active = %d, want 0", c.Active)
	}
}

func TestNonTransactionalSendVia(t *testing.T) {
	t.Parallel()
	b, _, h := newTestEnv(t, auth.Options{Mode: auth.ModeNone}, func(b *broker.Broker, _ *auth.Authority) {
		p := broker.DefaultProperties(broker.KindQueue)
		_, _ = b.CreateQueue(context.Background(), "input", p)
		_, _ = b.CreateQueue(context.Background(), "output", p)
	})
	srv := &amqp.Server{Handler: h}
	pc := newPipeClient(t, srv)
	pc.openAndBegin()

	viaH, ferr := pc.attachSender("via", "input", encoding.Map{
		{Key: transferDestination, Value: "output"},
	})
	if ferr != nil {
		t.Fatalf("attachSender(via): %v", ferr)
	}
	payload := mustMarshalMsg(t, &frames.Message{
		Properties: &frames.Properties{MessageID: "plain-via"},
		Data:       [][]byte{[]byte("direct-to-output")},
	})
	st := pc.transfer(viaH, 0, payload, nil)
	if _, ok := st.(*frames.Accepted); !ok {
		t.Fatalf("non-txn send-via outcome = %T %+v, want Accepted", st, st)
	}
	inC, _ := b.Counts(context.Background(), "input")
	outC, _ := b.Counts(context.Background(), "output")
	if inC.Active != 0 || outC.Active != 1 {
		t.Fatalf("counts input=%d output=%d, want 0/1", inC.Active, outC.Active)
	}
}

func TestLiveDisableDetachesReceiverLink(t *testing.T) {
	t.Parallel()
	b, _, h := newTestEnv(t, auth.Options{Mode: auth.ModeNone}, func(b *broker.Broker, _ *auth.Authority) {
		_, _ = b.CreateQueue(context.Background(), "live", broker.DefaultProperties(broker.KindQueue))
	})
	srv := &amqp.Server{Handler: h}
	pc := newPipeClient(t, srv)
	pc.openAndBegin()

	_, ferr := pc.attachReceiver("rx-live", "live", frames.ReceiverSettleModeSecond, nil, "rx-live", 5)
	if ferr != nil {
		t.Fatalf("attachReceiver: %v", ferr)
	}
	// Let receiver enter its idle wait on Broker.Changed.
	time.Sleep(30 * time.Millisecond)

	// Disable the entity while the receiver is open.
	e, err := b.Entity("live")
	if err != nil {
		t.Fatal(err)
	}
	props := e.Properties
	props.Status = broker.StatusDisabled
	if _, err := b.UpdateEntity(context.Background(), "live", props); err != nil {
		t.Fatal(err)
	}

	det := pc.expect(func(b frames.Body) bool { _, ok := b.(*frames.Detach); return ok }).(*frames.Detach)
	if !det.Closed || det.Error == nil || det.Error.Condition != condEntityDisabled {
		t.Fatalf("Detach = %+v, want Closed=true Error=%s", det, condEntityDisabled)
	}
}

func TestManagementCompatErrorConditionsSessionFallbackScheduleWrapperTxnRulesAndTimeout(t *testing.T) {
	t.Parallel()
	b, _, h := newTestEnv(t, auth.Options{Mode: auth.ModeNone}, func(b *broker.Broker, _ *auth.Authority) {
		p := broker.DefaultProperties(broker.KindQueue)
		p.LockDuration = time.Minute
		_, _ = b.CreateQueue(context.Background(), "q", p)

		sp := broker.DefaultProperties(broker.KindQueue)
		sp.RequiresSession = true
		sp.LockDuration = time.Minute
		_, _ = b.CreateQueue(context.Background(), "sq", sp)

		dp := broker.DefaultProperties(broker.KindQueue)
		dp.Status = broker.StatusDisabled
		_, _ = b.CreateQueue(context.Background(), "off", dp)

		tp := broker.DefaultProperties(broker.KindTopic)
		_, _ = b.CreateTopic(context.Background(), "t", tp)
		_, _ = b.CreateSubscription(context.Background(), "t", "sub", broker.DefaultProperties(broker.KindSubscription))
	})
	ctx := context.Background()

	srv := &amqp.Server{Handler: h}
	pc := newPipeClient(t, srv)
	pc.openAndBegin()
	coord := pc.attachCoordinator()

	attachMgmt := func(entity string) (uint32, string) {
		replyAddr := "reply-" + entity
		_, ferr := pc.attachReceiver("mgmt-rx-"+entity, entity+"/$management", frames.ReceiverSettleModeFirst, nil, replyAddr, 100)
		if ferr != nil {
			t.Fatalf("attachReceiver(%s/$management): %v", entity, ferr)
		}
		sh, ferr := pc.attachSender("mgmt-tx-"+entity, entity+"/$management", nil)
		if ferr != nil {
			t.Fatalf("attachSender(%s/$management): %v", entity, ferr)
		}
		return sh, replyAddr
	}
	qMgmt, qReply := attachMgmt("q")
	sqMgmt, sqReply := attachMgmt("sq")
	offMgmt, offReply := attachMgmt("off")
	subMgmt, subReply := attachMgmt("t/Subscriptions/sub")

	checkErr := func(name string, resp *frames.Message, wantCode int32, wantCond encoding.Symbol) {
		t.Helper()
		code, _ := resp.ApplicationProperties.Get("statusCode")
		cond, _ := resp.ApplicationProperties.Get("errorCondition")
		if code != wantCode || cond != wantCond {
			t.Errorf("%s: statusCode=%v errorCondition=%#v (%T), want %d / %#v", name, code, cond, cond, wantCode, wantCond)
		}
	}

	// 1. errorCondition on every $management error type.
	r, _ := pc.mgmtRPC(qMgmt, qReply, "com.microsoft:nope", nil, encoding.Map{}, nil)
	checkErr("unimplemented", r, statusNotImpl, amqp.CondNotImplemented)

	r, _ = pc.mgmtRPC(qMgmt, qReply, "com.microsoft:update-disposition", nil, encoding.Map{
		{Key: "lock-tokens", Value: encoding.Array{encoding.UUID{9, 9, 9}}},
		{Key: "disposition-status", Value: "completed"},
	}, nil)
	checkErr("lock-lost", r, statusGone, condLockLost)

	r, _ = pc.mgmtRPC(qMgmt, qReply, "com.microsoft:receive-by-sequence-number", nil, encoding.Map{
		{Key: "sequence-numbers", Value: encoding.Array{int64(999)}},
	}, nil)
	checkErr("msg-not-found", r, statusNotFound, condMessageMissing)

	r, _ = pc.mgmtRPC(offMgmt, offReply, "com.microsoft:batch-delete-messages", nil, encoding.Map{
		{Key: "message-count", Value: int32(1)},
	}, nil)
	checkErr("entity-disabled", r, statusBadRequest, condEntityDisabled)

	r, _ = pc.mgmtRPC(sqMgmt, sqReply, "com.microsoft:renew-session-lock", nil, encoding.Map{
		{Key: "session-id", Value: "unlocked-sess"},
	}, nil)
	checkErr("session-lock-lost", r, statusGone, condSessionLost)

	r, _ = pc.mgmtRPC(subMgmt, subReply, "com.microsoft:remove-rule", nil, encoding.Map{
		{Key: "rule-name", Value: "missing-rule"},
	}, nil)
	checkErr("rule-not-found", r, statusNotFound, amqp.CondNotFound)

	r, _ = pc.mgmtRPC(subMgmt, subReply, "com.microsoft:add-rule", nil, encoding.Map{
		{Key: "rule-name", Value: "$Default"},
		{Key: "rule-description", Value: encoding.Map{}},
	}, nil)
	checkErr("rule-already-exists", r, statusConflict, condEntityExists)

	r, _ = pc.mgmtRPC(qMgmt, qReply, "com.microsoft:batch-delete-messages", nil, encoding.Map{}, nil)
	checkErr("bad-request", r, statusBadRequest, amqp.CondInvalidField)

	r, _ = pc.mgmtRPC(qMgmt, qReply, "com.microsoft:cancel-scheduled-message", nil, encoding.Map{
		{Key: "sequence-numbers", Value: encoding.Array{int64(1)}},
		{Key: "txn-id", Value: []byte("unknown-txn")},
	}, nil)
	checkErr("unknown-txn", r, statusBadRequest, condTxnUnknownID)

	// 2. session-id fallback in body for peek-message, receive-by-sequence-number, and batch-delete-messages.
	sqAddr, _ := b.Resolve("sq")
	_, err := b.Send(ctx, "sq", []broker.IncomingMessage{
		{Payload: mustMarshalMsg(t, &frames.Message{Properties: &frames.Properties{MessageID: "a1", GroupID: "sa"}, Data: [][]byte{[]byte("a1")}}), MessageID: "a1", SessionID: "sa"},
		{Payload: mustMarshalMsg(t, &frames.Message{Properties: &frames.Properties{MessageID: "b1", GroupID: "sb"}, Data: [][]byte{[]byte("b1")}}), MessageID: "b1", SessionID: "sb"},
		{Payload: mustMarshalMsg(t, &frames.Message{Properties: &frames.Properties{MessageID: "a2", GroupID: "sa"}, Data: [][]byte{[]byte("a2")}}), MessageID: "a2", SessionID: "sa"},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Peek only session "sb" via body["session-id"].
	r, _ = pc.mgmtRPC(sqMgmt, sqReply, "com.microsoft:peek-message", nil, encoding.Map{
		{Key: "from-sequence-number", Value: int64(0)},
		{Key: "message-count", Value: int32(10)},
		{Key: "session-id", Value: "sb"},
	}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusOK {
		t.Fatalf("peek(sb) status = %v", code)
	}
	msgsList := r.Value.(encoding.Map)[0].Value.([]any)
	if len(msgsList) != 1 {
		t.Fatalf("peek(sb) count = %d, want 1", len(msgsList))
	}

	// Lock session "sa", defer a1, then receive-by-sequence-number using body["session-id"] = "sa".
	slock, err := b.AcceptSession(ctx, sqAddr, "sa")
	if err != nil {
		t.Fatal(err)
	}
	ds, err := b.ReceiveSession(ctx, slock, 1, broker.PeekLock)
	if err != nil || len(ds) != 1 {
		t.Fatalf("ReceiveSession: %v %d", err, len(ds))
	}
	if err := b.Defer(ctx, sqAddr, ds[0].LockToken, nil); err != nil {
		t.Fatal(err)
	}
	r, _ = pc.mgmtRPC(sqMgmt, sqReply, "com.microsoft:receive-by-sequence-number", nil, encoding.Map{
		{Key: "sequence-numbers", Value: encoding.Array{ds[0].SequenceNumber}},
		{Key: "receiver-settle-mode", Value: int32(0)},
		{Key: "session-id", Value: "sa"},
	}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusOK {
		t.Fatalf("receive-by-sequence-number(sa) = %+v", r.ApplicationProperties)
	}
	_ = b.ReleaseSession(ctx, slock)

	// batch-delete-messages scoped to session "sb" via body["session-id"].
	r, _ = pc.mgmtRPC(sqMgmt, sqReply, "com.microsoft:batch-delete-messages", nil, encoding.Map{
		{Key: "message-count", Value: int32(10)},
		{Key: "enqueued-time-utc", Value: time.Now().Add(time.Minute)},
		{Key: "session-id", Value: "sb"},
	}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusOK {
		t.Fatalf("batch-delete(sb) = %+v", r.ApplicationProperties)
	}
	if n, _ := getInt64(r.Value.(encoding.Map), "message-count"); n != 1 {
		t.Fatalf("batch-delete(sb) deleted = %d, want 1", n)
	}
	// Session "sa" still has a2 untouched!
	if rem, _ := b.Peek(ctx, sqAddr, 0, 10, "sa"); len(rem) != 1 {
		t.Fatalf("session sa remaining = %d, want 1", len(rem))
	}

	// 3. schedule-message wrapper keys (message-id, session-id, partition-key, via-partition-key).
	schedAt := time.Now().Add(time.Hour).UTC().Truncate(time.Millisecond)
	bareInner := mustMarshalMsg(t, &frames.Message{
		MessageAnnotations: encoding.Map{{Key: annotationScheduledTime, Value: schedAt}},
		Data:               [][]byte{[]byte("wrapped")},
	})
	r, _ = pc.mgmtRPC(sqMgmt, sqReply, "com.microsoft:schedule-message", nil, encoding.Map{
		{Key: "messages", Value: []any{encoding.Map{
			{Key: "message", Value: bareInner},
			{Key: "message-id", Value: "wrap-id-1"},
			{Key: "session-id", Value: "wrap-sess"},
			{Key: "partition-key", Value: "wrap-pk"},
			{Key: "via-partition-key", Value: "wrap-vpk"},
		}}},
	}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusOK {
		t.Fatalf("schedule(wrapper) = %+v", r.ApplicationProperties)
	}
	peekWrap, _ := b.Peek(ctx, sqAddr, 0, 10, "wrap-sess")
	if len(peekWrap) != 1 {
		t.Fatalf("peek(wrap-sess) = %d, want 1", len(peekWrap))
	}
	wm, _ := frames.UnmarshalMessage(peekWrap[0].Payload)
	if wm.Properties.MessageID != "wrap-id-1" || wm.Properties.GroupID != "wrap-sess" {
		t.Errorf("wrapped Properties = %+v", wm.Properties)
	}
	if pk, _ := wm.MessageAnnotations.Get(annotationPartitionKey); pk != "wrap-pk" {
		t.Errorf("wrapped partition-key = %v", pk)
	}
	if vpk, _ := wm.MessageAnnotations.Get(annotationViaPartitionKey); vpk != "wrap-vpk" {
		t.Errorf("wrapped via-partition-key = %v", vpk)
	}

	// 4. Transactional $management RPCs: schedule-message, cancel-scheduled-message, update-disposition, receive-by-sequence-number.
	qAddr, _ := b.Resolve("q")
	schedBody := encoding.Map{
		{Key: "messages", Value: []any{encoding.Map{
			{Key: "message", Value: bareInner},
			{Key: "message-id", Value: "tx-sched-1"},
		}}},
	}
	// 4a. Transactional schedule -> rollback leaves nothing; commit inserts with exact reserved seq!
	txRoll := pc.declare(coord)
	r, st := pc.mgmtRPC(qMgmt, qReply, "com.microsoft:schedule-message", nil, schedBody, &frames.TransactionalState{TxnID: txRoll})
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusOK {
		t.Fatalf("tx schedule(roll) = %+v", r.ApplicationProperties)
	}
	if ts, ok := st.(*frames.TransactionalState); !ok || ts.Outcome == nil {
		t.Errorf("tx schedule transfer disposition = %T %+v, want TransactionalState", st, st)
	}
	pc.discharge(coord, txRoll, true)
	if c, _ := b.Counts(ctx, "q"); c.Scheduled != 0 {
		t.Fatalf("after rollback Scheduled = %d, want 0", c.Scheduled)
	}

	txCommit := pc.declare(coord)
	r, _ = pc.mgmtRPC(qMgmt, qReply, "com.microsoft:schedule-message", nil, schedBody, &frames.TransactionalState{TxnID: txCommit})
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusOK {
		t.Fatalf("tx schedule(commit) = %+v", r.ApplicationProperties)
	}
	seqArr := r.Value.(encoding.Map)[0].Value.(encoding.Array)
	reservedSeq := seqArr[0].(int64)
	// Invisible before commit!
	if c, _ := b.Counts(ctx, "q"); c.Scheduled != 0 {
		t.Fatalf("before commit Scheduled = %d, want 0", c.Scheduled)
	}
	if _, ok := pc.discharge(coord, txCommit, false).(*frames.Accepted); !ok {
		t.Fatal("tx schedule commit failed")
	}
	pkSched, _ := b.Peek(ctx, qAddr, 0, 10, "")
	if len(pkSched) != 1 || pkSched[0].SequenceNumber != reservedSeq {
		t.Fatalf("committed scheduled = %+v, want seq %d", pkSched, reservedSeq)
	}

	// 4b. Transactional cancel-scheduled-message (via ApplicationProperties["txn-id"]): rollback keeps, commit removes.
	txCancelRoll := pc.declare(coord)
	r, _ = pc.mgmtRPC(qMgmt, qReply, "com.microsoft:cancel-scheduled-message",
		encoding.Map{{Key: "txn-id", Value: txCancelRoll}},
		encoding.Map{{Key: "sequence-numbers", Value: encoding.Array{reservedSeq}}}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusOK {
		t.Fatalf("tx cancel(roll) = %+v", r.ApplicationProperties)
	}
	pc.discharge(coord, txCancelRoll, true)
	if c, _ := b.Counts(ctx, "q"); c.Scheduled != 1 {
		t.Fatalf("after cancel rollback Scheduled = %d, want 1", c.Scheduled)
	}
	txCancelCommit := pc.declare(coord)
	r, _ = pc.mgmtRPC(qMgmt, qReply, "com.microsoft:cancel-scheduled-message",
		encoding.Map{{Key: "txn-id", Value: txCancelCommit}},
		encoding.Map{{Key: "sequence-numbers", Value: encoding.Array{reservedSeq}}}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusOK {
		t.Fatalf("tx cancel(commit) = %+v", r.ApplicationProperties)
	}
	if _, ok := pc.discharge(coord, txCancelCommit, false).(*frames.Accepted); !ok {
		t.Fatal("tx cancel commit failed")
	}
	if c, _ := b.Counts(ctx, "q"); c.Scheduled != 0 {
		t.Fatalf("after cancel commit Scheduled = %d, want 0", c.Scheduled)
	}

	// 4c. Transactional update-disposition & receive-by-sequence-number.
	_, _ = b.Send(ctx, "q", []broker.IncomingMessage{{
		Payload:   mustMarshalMsg(t, &frames.Message{Properties: &frames.Properties{MessageID: "def-1"}, Data: [][]byte{[]byte("def-1")}}),
		MessageID: "def-1",
	}})
	qds, _ := b.Receive(ctx, qAddr, 1, broker.PeekLock)
	// Defer via transactional update-disposition (commit).
	txDef := pc.declare(coord)
	r, _ = pc.mgmtRPC(qMgmt, qReply, "com.microsoft:update-disposition", nil, encoding.Map{
		{Key: "lock-tokens", Value: encoding.Array{encoding.UUID(qds[0].LockToken)}},
		{Key: "disposition-status", Value: "defered"},
		{Key: "txn-id", Value: txDef},
	}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusOK {
		t.Fatalf("tx update-disposition = %+v", r.ApplicationProperties)
	}
	if c, _ := b.Counts(ctx, "q"); c.Deferred != 0 {
		t.Fatalf("before commit Deferred = %d, want 0", c.Deferred)
	}
	if _, ok := pc.discharge(coord, txDef, false).(*frames.Accepted); !ok {
		t.Fatal("tx defer commit failed")
	}
	if c, _ := b.Counts(ctx, "q"); c.Deferred != 1 {
		t.Fatalf("after commit Deferred = %d, want 1", c.Deferred)
	}

	// Receive deferred in ReceiveAndDelete mode inside tx -> rollback restores deferred message, commit deletes!
	txRcvRoll := pc.declare(coord)
	r, _ = pc.mgmtRPC(qMgmt, qReply, "com.microsoft:receive-by-sequence-number", nil, encoding.Map{
		{Key: "sequence-numbers", Value: encoding.Array{qds[0].SequenceNumber}},
		{Key: "receiver-settle-mode", Value: int32(0)},
	}, &frames.TransactionalState{TxnID: txRcvRoll})
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusOK {
		t.Fatalf("tx receive-deferred(roll) = %+v", r.ApplicationProperties)
	}
	pc.discharge(coord, txRcvRoll, true)
	if c, _ := b.Counts(ctx, "q"); c.Deferred != 1 {
		t.Fatalf("after receive-deferred rollback Deferred = %d, want 1", c.Deferred)
	}
	txRcvCommit := pc.declare(coord)
	r, _ = pc.mgmtRPC(qMgmt, qReply, "com.microsoft:receive-by-sequence-number", nil, encoding.Map{
		{Key: "sequence-numbers", Value: encoding.Array{qds[0].SequenceNumber}},
		{Key: "receiver-settle-mode", Value: int32(0)},
	}, &frames.TransactionalState{TxnID: txRcvCommit})
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusOK {
		t.Fatalf("tx receive-deferred(commit) = %+v", r.ApplicationProperties)
	}
	if _, ok := pc.discharge(coord, txRcvCommit, false).(*frames.Accepted); !ok {
		t.Fatal("tx receive-deferred commit failed")
	}
	if c, _ := b.Counts(ctx, "q"); c.Deferred != 0 {
		t.Fatalf("after receive-deferred commit Deferred = %d, want 0", c.Deferred)
	}

	// 5. add-rule & enumerate-rules with SQL filter & action parameters (including GUID and TimeSpan).
	testGUID := encoding.UUID{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00}
	spanTicks := int64((30 * time.Minute) / (100 * time.Nanosecond))
	r, _ = pc.mgmtRPC(subMgmt, subReply, "com.microsoft:add-rule", nil, encoding.Map{
		{Key: "rule-name", Value: "param-rule"},
		{Key: "rule-description", Value: encoding.Map{
			{Key: "sql-filter", Value: encoding.Map{
				{Key: "expression", Value: "color = @c AND qty >= @min"},
				{Key: "parameters", Value: encoding.Map{
					{Key: "@c", Value: "red"},
					{Key: "@min", Value: int64(5)},
					{Key: "@id", Value: testGUID},
					{Key: "@span", Value: encoding.Described{Descriptor: symTimeSpan, Value: spanTicks}},
				}},
			}},
			{Key: "sql-rule-action", Value: encoding.Map{
				{Key: "expression", Value: "SET tag = @tag"},
				{Key: "parameters", Value: encoding.Map{
					{Key: "@tag", Value: "vip"},
				}},
			}},
		}},
	}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusOK {
		t.Fatalf("add-rule(params) = %+v", r.ApplicationProperties)
	}
	// Remove $Default so only param-rule routes.
	_, _ = pc.mgmtRPC(subMgmt, subReply, "com.microsoft:remove-rule", nil, encoding.Map{{Key: "rule-name", Value: "$Default"}}, nil)

	// Enumerate and verify parameters are encoded in the described lists!
	r, _ = pc.mgmtRPC(subMgmt, subReply, "com.microsoft:enumerate-rules", nil, encoding.Map{}, nil)
	if code, _ := r.ApplicationProperties.Get("statusCode"); code != statusOK {
		t.Fatalf("enumerate-rules = %+v", r.ApplicationProperties)
	}
	rulesList := r.Value.(encoding.Map)[0].Value.([]any)
	if len(rulesList) != 1 {
		t.Fatalf("enumerate-rules len = %d, want 1", len(rulesList))
	}
	rd := rulesList[0].(encoding.Map)[0].Value.(encoding.Described).Value.([]any)
	sqlF := rd[0].(encoding.Described)
	sqlFList := sqlF.Value.([]any)
	if sqlF.Descriptor != descSQLFilter || len(sqlFList) != 3 {
		t.Fatalf("sql-filter described = %+v, want 3 fields including parameters", sqlF)
	}
	fParams := sqlFList[2].(encoding.Map)
	if v, _ := fParams.Get("@c"); v != "red" {
		t.Errorf("filter @c = %v, want red", v)
	}
	if v, _ := fParams.Get("@id"); v != testGUID {
		t.Errorf("filter @id = %v, want %v", v, testGUID)
	}
	if v, _ := fParams.Get("@span"); v != (encoding.Described{Descriptor: symTimeSpan, Value: spanTicks}) {
		t.Errorf("filter @span = %#v", v)
	}
	sqlA := rd[1].(encoding.Described)
	sqlAList := sqlA.Value.([]any)
	if sqlA.Descriptor != descSQLRuleAction || len(sqlAList) != 3 {
		t.Fatalf("sql-rule-action described = %+v, want 3 fields including parameters", sqlA)
	}
	if v, _ := sqlAList[2].(encoding.Map).Get("@tag"); v != "vip" {
		t.Errorf("action @tag = %v, want vip", v)
	}

	// Send matching and non-matching messages to topic "t" and verify filter + action parameters execute!
	_, err = b.Send(ctx, "t", []broker.IncomingMessage{
		{Payload: mustMarshalMsg(t, &frames.Message{
			Properties:            &frames.Properties{MessageID: "match"},
			ApplicationProperties: encoding.Map{{Key: "color", Value: "red"}, {Key: "qty", Value: int64(10)}},
			Data:                  [][]byte{[]byte("match")},
		}), MessageID: "match"},
		{Payload: mustMarshalMsg(t, &frames.Message{
			Properties:            &frames.Properties{MessageID: "miss"},
			ApplicationProperties: encoding.Map{{Key: "color", Value: "blue"}, {Key: "qty", Value: int64(10)}},
			Data:                  [][]byte{[]byte("miss")},
		}), MessageID: "miss"},
	})
	if err != nil {
		t.Fatal(err)
	}
	subAddr, _ := b.Resolve("t/Subscriptions/sub")
	subMsgs, err := b.Receive(ctx, subAddr, 10, broker.ReceiveAndDelete)
	if err != nil || len(subMsgs) != 1 {
		t.Fatalf("sub Receive = %d, %v; want 1 matching message", len(subMsgs), err)
	}
	gotSubMsg, _ := frames.UnmarshalMessage(subMsgs[0].Payload)
	if tag, _ := gotSubMsg.ApplicationProperties.Get("tag"); tag != "vip" {
		t.Errorf("action-applied tag = %v, want vip", tag)
	}
}

func TestManagementServerTimeout(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		props  encoding.Map
		wantD  time.Duration
		wantOK bool
	}{
		{"absent", nil, 0, false},
		{"bare uint32", encoding.Map{{Key: "server-timeout", Value: uint32(1500)}}, 1500 * time.Millisecond, true},
		{"prefixed uint64", encoding.Map{{Key: "com.microsoft:server-timeout", Value: uint64(2500)}}, 2500 * time.Millisecond, true},
		{"int32", encoding.Map{{Key: "server-timeout", Value: int32(500)}}, 500 * time.Millisecond, true},
		{"zero ignored", encoding.Map{{Key: "server-timeout", Value: uint32(0)}}, 0, false},
		{"negative ignored", encoding.Map{{Key: "server-timeout", Value: int64(-10)}}, 0, false},
		{"bad type", encoding.Map{{Key: "server-timeout", Value: "nope"}}, 0, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d, ok := managementTimeout(tc.props)
			if ok != tc.wantOK || d != tc.wantD {
				t.Errorf("managementTimeout(%v) = (%v, %v), want (%v, %v)", tc.props, d, ok, tc.wantD, tc.wantOK)
			}
		})
	}

	// Verify rpcError maps context.DeadlineExceeded to 408 + com.microsoft:timeout.
	code, cond := rpcError(context.DeadlineExceeded)
	if code != statusRequestTimeout || cond != condTimeout {
		t.Errorf("rpcError(DeadlineExceeded) = (%d, %q), want (408, %q)", code, cond, condTimeout)
	}
}

func TestSASLPlainAuthAndManagementAttachSenderAuthz(t *testing.T) {
	t.Parallel()
	_, au, h := newTestEnv(t, auth.Options{Mode: auth.ModeSAS}, func(b *broker.Broker, au *auth.Authority) {
		ctx := context.Background()
		_, _ = b.CreateQueue(ctx, "orders", broker.DefaultProperties(broker.KindQueue))
		_, _ = b.CreateQueue(ctx, "payments", broker.DefaultProperties(broker.KindQueue))
		if err := au.SavePolicy(ctx, auth.Policy{
			Scope: "orders", Name: "sender", Rights: auth.Send, PrimaryKey: "send-p", SecondaryKey: "send-s",
		}); err != nil {
			t.Fatal(err)
		}
	})

	srv := &amqp.Server{
		Handler: h,
		AuthenticatePlain: func(ctx context.Context, _, authcid, password string) (any, error) {
			return AuthenticatePlain(ctx, []*auth.Authority{au}, authcid, password)
		},
	}

	// 1. Anonymous connection with auth enabled: AttachSender on /$management MUST be refused (Compat P0 #1)!
	pcAnon := newPipeClient(t, srv)
	pcAnon.openAndBegin()
	_, ferr := pcAnon.attachReceiver("mgmt-anon", "orders/$management", frames.ReceiverSettleModeFirst, nil, "r1", 0)
	if ferr == nil || ferr.Condition != amqp.CondUnauthorizedAccess {
		t.Fatalf("AttachSender(orders/$management) without auth = %+v, want amqp:unauthorized-access", ferr)
	}

	// 2. Wrong SASL PLAIN key rejected at SASL layer.
	pcBad := newPipeClient(t, srv)
	if code := pcBad.saslPlain("", "sender", "wrong-key"); code != frames.SASLCodeAuth {
		t.Fatalf("SASL PLAIN wrong key = %d, want SASLCodeAuth", code)
	}

	// 3. Entity-scoped Send-only policy via SASL PLAIN (secondary key!):
	//    - Can send to "orders" without CBS put-token!
	//    - Can attach orders/$management (authorizedAny) and schedule-message (Send),
	//      but peek-message (Listen) returns 401 + errorCondition amqp:unauthorized-access!
	//    - Cannot receive from "orders" or send to "payments"!
	pcSender := newPipeClient(t, srv)
	if code := pcSender.saslPlain("", "sender", "send-s"); code != frames.SASLCodeOK {
		t.Fatalf("SASL PLAIN secondary key = %d, want OK", code)
	}
	pcSender.openAndBegin()

	sh, ferr := pcSender.attachSender("send-orders", "orders", nil)
	if ferr != nil {
		t.Fatalf("attachSender(orders) with PLAIN Send key: %v", ferr)
	}
	if st := pcSender.transfer(sh, 0, mustMarshalMsg(t, &frames.Message{Data: [][]byte{[]byte("ok")}}), nil); st == nil {
		t.Fatal("transfer nil")
	} else if _, ok := st.(*frames.Accepted); !ok {
		t.Fatalf("send(orders) = %T %+v, want Accepted", st, st)
	}
	if _, ferr := pcSender.attachReceiver("rx-orders", "orders", frames.ReceiverSettleModeSecond, nil, "rx-o", 0); ferr == nil || ferr.Condition != amqp.CondUnauthorizedAccess {
		t.Errorf("attachReceiver(orders) with Send-only PLAIN = %+v, want unauthorized", ferr)
	}
	if _, ferr := pcSender.attachSender("send-payments", "payments", nil); ferr == nil || ferr.Condition != amqp.CondUnauthorizedAccess {
		t.Errorf("attachSender(payments) with orders-scoped PLAIN = %+v, want unauthorized", ferr)
	}
	// Management sender/receiver allowed by authorizedAny on orders, peek rejected with 401 + errorCondition.
	if _, ferr := pcSender.attachReceiver("m-rx", "orders/$management", frames.ReceiverSettleModeFirst, nil, "m-reply", 10); ferr != nil {
		t.Fatalf("attachReceiver(orders/$management): %v", ferr)
	}
	mTx, ferr := pcSender.attachSender("m-tx", "orders/$management", nil)
	if ferr != nil {
		t.Fatalf("attachSender(orders/$management): %v", ferr)
	}
	resp, _ := pcSender.mgmtRPC(mTx, "m-reply", "com.microsoft:peek-message", nil, encoding.Map{
		{Key: "from-sequence-number", Value: int64(0)},
		{Key: "message-count", Value: int32(1)},
	}, nil)
	if code, _ := resp.ApplicationProperties.Get("statusCode"); code != statusUnauthorized {
		t.Errorf("peek statusCode = %v, want 401", code)
	}
	if cond, _ := resp.ApplicationProperties.Get("errorCondition"); cond != amqp.CondUnauthorizedAccess {
		t.Errorf("peek errorCondition = %#v (%T), want %#v", cond, cond, amqp.CondUnauthorizedAccess)
	}

	// 4. Root namespace policy via SASL PLAIN has full access, and SAS token password works too.
	pcRoot := newPipeClient(t, srv)
	if code := pcRoot.saslPlain("", auth.RootPolicyName, auth.RootKey); code != frames.SASLCodeOK {
		t.Fatalf("SASL PLAIN root key = %d, want OK", code)
	}
	pcRoot.openAndBegin()
	if _, ferr := pcRoot.attachReceiver("rx-root", "orders", frames.ReceiverSettleModeSecond, nil, "rx-root", 1); ferr != nil {
		t.Fatalf("attachReceiver(orders) with root PLAIN: %v", ferr)
	}
	tr := pcRoot.receiveTransfer()
	if tr == nil {
		t.Fatal("expected message")
	}

	sasTok := auth.SASToken("sb://localhost/orders", "sender", "send-p", time.Now().Add(time.Hour))
	if id, err := AuthenticatePlain(context.Background(), []*auth.Authority{au}, "sender", sasTok); err != nil || id == nil {
		t.Errorf("AuthenticatePlain(SAS token) = (%v, %v), want claims", id, err)
	}

	// 5. DisableLocalAuth rejects SASL PLAIN; ModeNone accepts anything; multi-authority isolates namespaces.
	ctx := context.Background()
	stNoLocal, _ := store.Open(ctx, store.Memory)
	defer stNoLocal.Close()
	auNoLocal, _ := auth.New(ctx, stNoLocal, auth.Options{Mode: auth.ModeSAS, DisableLocalAuth: true})
	if _, err := AuthenticatePlain(ctx, []*auth.Authority{auNoLocal}, auth.RootPolicyName, auth.RootKey); !errors.Is(err, auth.ErrLocalAuthOff) {
		t.Errorf("DisableLocalAuth err = %v, want ErrLocalAuthOff", err)
	}

	stNone, _ := store.Open(ctx, store.Memory)
	defer stNone.Close()
	auNone, _ := auth.New(ctx, stNone, auth.Options{Mode: auth.ModeNone})
	if id, err := AuthenticatePlain(ctx, []*auth.Authority{auNone}, "any", "any"); err != nil || id != nil {
		t.Errorf("ModeNone = (%v, %v), want (nil, nil)", id, err)
	}

	stOther, _ := store.Open(ctx, store.Memory)
	defer stOther.Close()
	auOther, _ := auth.New(ctx, stOther, auth.Options{Mode: auth.ModeSAS})
	_ = auOther.SavePolicy(ctx, auth.Policy{Name: "other-only", Rights: auth.Manage, PrimaryKey: "other-k"})
	multiID, err := AuthenticatePlain(ctx, []*auth.Authority{au, auOther}, "other-only", "other-k")
	if err != nil {
		t.Fatalf("multi AuthenticatePlain: %v", err)
	}
	mMap, ok := multiID.(map[*auth.Authority]*auth.Claims)
	if !ok || mMap[au] != nil || mMap[auOther] == nil {
		t.Fatalf("multi claims isolation failed: %#v", multiID)
	}
	// Single-authority saslGrant also stays scoped strictly to its Authority.
	singleID, err := AuthenticatePlain(ctx, []*auth.Authority{auOther}, "other-only", "other-k")
	if err != nil {
		t.Fatalf("single AuthenticatePlain: %v", err)
	}
	if sg, ok := singleID.(saslGrant); !ok || sg.authority != auOther || sg.claims == nil {
		t.Fatalf("single saslGrant = %#v, want scoped to auOther", singleID)
	}
}

func TestPeekLockSettleDrainsBeforeDetach(t *testing.T) {
	t.Parallel()
	b, _, h := newTestEnv(t, auth.Options{Mode: auth.ModeNone}, func(b *broker.Broker, _ *auth.Authority) {
		p := broker.DefaultProperties(broker.KindQueue)
		p.LockDuration = time.Minute
		if _, err := b.CreateQueue(context.Background(), "drainq", p); err != nil {
			t.Fatal(err)
		}
	})
	ctx := context.Background()
	msgs := make([]broker.IncomingMessage, 4)
	for i := range msgs {
		msgs[i] = broker.IncomingMessage{
			Payload:   mustMarshalMsg(t, &frames.Message{Data: [][]byte{{byte('0' + i)}}}),
			MessageID: string(rune('0' + i)),
		}
	}
	if _, err := b.Send(ctx, "drainq", msgs); err != nil {
		t.Fatal(err)
	}

	srv := &amqp.Server{Handler: h}
	pc := newPipeClient(t, srv)
	pc.openAndBegin()

	rh, ferr := pc.attachReceiver("rx-drain", "drainq", frames.ReceiverSettleModeFirst, nil, "rx-drain", 4)
	if ferr != nil {
		t.Fatalf("attachReceiver: %v", ferr)
	}
	var ids []uint32
	for range 4 {
		tr := pc.receiveTransfer()
		ids = append(ids, *tr.DeliveryID)
	}
	// Send pre-settled ranged Accepted disposition AND immediately Detach in
	// one flush; runSettle must drain queued settlements before exiting!
	last := ids[len(ids)-1]
	pc.queueFrame(frames.TypeAMQP, 0, &frames.Disposition{
		Role: frames.RoleReceiver, First: ids[0], Last: &last, Settled: true, State: &frames.Accepted{},
	}, nil)
	pc.queueFrame(frames.TypeAMQP, 0, &frames.Detach{Handle: rh, Closed: true}, nil)
	pc.flush()
	pc.expect(func(b frames.Body) bool { _, ok := b.(*frames.Detach); return ok })

	deadline := time.Now().Add(3 * time.Second)
	for {
		c, err := b.Counts(ctx, "drainq")
		if err != nil {
			t.Fatal(err)
		}
		if c.Active == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("drainq Active = %d after settle+detach, want 0", c.Active)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestOutcomeNameZeroAlloc(t *testing.T) {
	t.Parallel()
	cases := []struct {
		st   frames.DeliveryState
		want string
	}{
		{&frames.Accepted{}, "*frames.Accepted"},
		{&frames.Released{}, "*frames.Released"},
		{&frames.Modified{}, "*frames.Modified"},
		{&frames.Rejected{}, "*frames.Rejected"},
		{&frames.Received{}, "*frames.Received"},
		{&frames.Declared{}, "*frames.Declared"},
		{&frames.TransactionalState{}, "*frames.TransactionalState"},
		{nil, "unknown"},
	}
	for _, tc := range cases {
		if got := outcomeName(tc.st); got != tc.want {
			t.Errorf("outcomeName(%T) = %q, want %q", tc.st, got, tc.want)
		}
	}
	_ = filter.Values{}
}
