package frames

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
)

func ptr[T any](v T) *T { return &v }

func TestFrameRoundTrip(t *testing.T) {
	tests := []struct {
		name    string
		typ     uint8
		body    Body
		payload []byte
	}{
		{name: "open", body: &Open{
			ContainerID:         "container",
			Hostname:            "localhost",
			MaxFrameSize:        ptr(uint32(65536)),
			ChannelMax:          ptr(uint16(10)),
			IdleTimeout:         30 * time.Second,
			OfferedCapabilities: []encoding.Symbol{"cap"},
			Properties:          encoding.Map{{Key: encoding.Symbol("product"), Value: "osb"}},
		}},
		{name: "begin", body: &Begin{
			RemoteChannel:  ptr(uint16(3)),
			NextOutgoingID: 1,
			IncomingWindow: 5000,
			OutgoingWindow: 5000,
			HandleMax:      ptr(uint32(255)),
		}},
		{name: "attach", body: &Attach{
			Name:               "link",
			Handle:             0,
			Role:               RoleReceiver,
			SenderSettleMode:   ptr(uint8(SenderSettleModeMixed)),
			ReceiverSettleMode: ptr(uint8(ReceiverSettleModeFirst)),
			Source: &Source{
				Address: "queue",
				Filter: encoding.Map{{
					Key:   encoding.Symbol("com.microsoft:session-filter"),
					Value: encoding.Described{Descriptor: uint64(0x00000137000000C), Value: "s1"},
				}},
				Outcomes: []encoding.Symbol{"amqp:accepted:list"},
			},
			Target:               &Target{Address: "client"},
			InitialDeliveryCount: ptr(uint32(0)),
			MaxMessageSize:       1 << 20,
			Properties:           encoding.Map{{Key: encoding.Symbol("k"), Value: int64(1)}},
		}},
		{name: "flow", body: &Flow{
			NextIncomingID: ptr(uint32(0)),
			IncomingWindow: 100,
			NextOutgoingID: 2,
			OutgoingWindow: 100,
			Handle:         ptr(uint32(0)),
			DeliveryCount:  ptr(uint32(0)),
			LinkCredit:     ptr(uint32(10)),
			Drain:          true,
			Echo:           true,
		}},
		{name: "transfer", body: &Transfer{
			Handle:        1,
			DeliveryID:    ptr(uint32(7)),
			DeliveryTag:   []byte{1, 2, 3},
			MessageFormat: ptr(uint32(0)),
			Settled:       true,
			More:          true,
			State:         &Accepted{},
		}, payload: []byte{0x00, 0x53, 0x75, 0xa0, 1, 'x'}},
		{name: "disposition rejected", body: &Disposition{
			Role:    RoleReceiver,
			First:   1,
			Last:    ptr(uint32(4)),
			Settled: true,
			State: &Rejected{Error: &Error{
				Condition:   "com.microsoft:dead-letter",
				Description: "bad",
				Info:        encoding.Map{{Key: encoding.Symbol("DeadLetterReason"), Value: "r"}},
			}},
		}},
		{name: "disposition modified", body: &Disposition{
			Role:  RoleReceiver,
			First: 1,
			State: &Modified{UndeliverableHere: true, MessageAnnotations: encoding.Map{{Key: "a", Value: "b"}}},
		}},
		{name: "disposition released", body: &Disposition{First: 2, State: &Released{}}},
		{name: "disposition received", body: &Disposition{First: 2, State: &Received{SectionNumber: 1, SectionOffset: 9}}},
		{name: "detach", body: &Detach{Handle: 2, Closed: true, Error: &Error{Condition: "amqp:not-found"}}},
		{name: "end", body: &End{}},
		{name: "end with error", body: &End{Error: &Error{Condition: "amqp:internal-error"}}},
		{name: "close", body: &Close{}},
		{name: "sasl mechanisms", typ: TypeSASL, body: &SASLMechanisms{Mechanisms: []encoding.Symbol{"ANONYMOUS", "PLAIN"}}},
		{name: "sasl init", typ: TypeSASL, body: &SASLInit{Mechanism: "ANONYMOUS", InitialResponse: []byte("x"), Hostname: "h"}},
		{name: "sasl response", typ: TypeSASL, body: &SASLResponse{Response: []byte("r")}},
		{name: "sasl outcome", typ: TypeSASL, body: &SASLOutcome{Code: SASLCodeOK}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			buf, err := AppendFrame(nil, tc.typ, 5, tc.body, tc.payload)
			if err != nil {
				t.Fatalf("AppendFrame() error: %v", err)
			}
			got, err := ReadFrame(bytes.NewReader(buf), 1<<20)
			if err != nil {
				t.Fatalf("ReadFrame(% x) error: %v", buf, err)
			}
			if got.Type != tc.typ || got.Channel != 5 {
				t.Errorf("ReadFrame() type/channel = %d/%d, want %d/5", got.Type, got.Channel, tc.typ)
			}
			if tr, ok := tc.body.(*Transfer); ok {
				tr.Payload = tc.payload
			}
			if diff := cmp.Diff(tc.body, got.Body, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("round trip mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestReadFrameEmpty(t *testing.T) {
	buf, err := AppendFrame(nil, TypeAMQP, 0, nil, nil)
	if err != nil {
		t.Fatalf("AppendFrame() error: %v", err)
	}
	if want := []byte{0, 0, 0, 8, 2, 0, 0, 0}; !bytes.Equal(buf, want) {
		t.Errorf("empty frame = % x, want % x", buf, want)
	}
	f, err := ReadFrame(bytes.NewReader(buf), 512)
	if err != nil {
		t.Fatalf("ReadFrame() error: %v", err)
	}
	if f.Body != nil {
		t.Errorf("ReadFrame() body = %v, want nil", f.Body)
	}
}

func TestReadFrameErrors(t *testing.T) {
	big, err := AppendFrame(nil, TypeAMQP, 0, &Transfer{}, make([]byte, 1000))
	if err != nil {
		t.Fatalf("AppendFrame() error: %v", err)
	}
	if _, err := ReadFrame(bytes.NewReader(big), 512); !errors.Is(err, ErrFrameTooLarge) {
		t.Errorf("ReadFrame(oversized) error = %v, want ErrFrameTooLarge", err)
	}
	malformed := [][]byte{
		{0, 0, 0, 4, 2, 0, 0, 0},
		{0, 0, 0, 8, 1, 0, 0, 0},
		{0, 0, 0, 8, 3, 0, 0, 0},
		{0, 0, 0, 9, 2, 0, 0, 0, 0x40},
	}
	for _, b := range malformed {
		if _, err := ReadFrame(bytes.NewReader(b), 512); err == nil {
			t.Errorf("ReadFrame(% x) succeeded, want error", b)
		}
	}
}

func TestDecodeSymbolicDescriptor(t *testing.T) {
	body, err := encoding.Marshal(encoding.Described{
		Descriptor: encoding.Symbol("amqp:close:list"),
		Value:      []any{},
	})
	if err != nil {
		t.Fatalf("Marshal() error: %v", err)
	}
	got, err := Decode(body)
	if err != nil {
		t.Fatalf("Decode() error: %v", err)
	}
	if _, ok := got.(*Close); !ok {
		t.Errorf("Decode() = %T, want *Close", got)
	}
}

func TestMessageRoundTrip(t *testing.T) {
	ttl := 90 * time.Second
	created := time.UnixMilli(1735689600000).UTC()
	tests := []struct {
		name string
		msg  *Message
	}{
		{"data", &Message{Data: [][]byte{[]byte("hello")}}},
		{"value", &Message{Value: "token", HasValue: true}},
		{"null value", &Message{HasValue: true}},
		{"sequence", &Message{Sequence: [][]any{{int32(1), "a"}}}},
		{"full", &Message{
			Header:              &Header{Durable: true, Priority: ptr(uint8(4)), TTL: &ttl, DeliveryCount: 2},
			DeliveryAnnotations: encoding.Map{{Key: encoding.Symbol("x-da"), Value: "d"}},
			MessageAnnotations: encoding.Map{
				{Key: encoding.Symbol("x-opt-sequence-number"), Value: int64(42)},
			},
			Properties: &Properties{
				MessageID:     "id-1",
				To:            "queue",
				Subject:       "label",
				ReplyTo:       "reply",
				CorrelationID: encoding.UUID{1},
				ContentType:   "application/json",
				CreationTime:  created,
				GroupID:       "session",
				GroupSequence: ptr(uint32(3)),
			},
			ApplicationProperties: encoding.Map{{Key: "event", Value: "created"}, {Key: "n", Value: int32(1)}},
			Data:                  [][]byte{[]byte("a"), []byte("b")},
			Footer:                encoding.Map{{Key: encoding.Symbol("f"), Value: true}},
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b, err := MarshalMessage(tc.msg)
			if err != nil {
				t.Fatalf("MarshalMessage() error: %v", err)
			}
			got, err := UnmarshalMessage(b)
			if err != nil {
				t.Fatalf("UnmarshalMessage(% x) error: %v", b, err)
			}
			if diff := cmp.Diff(tc.msg, got); diff != "" {
				t.Errorf("round trip mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestRewriteMessageKeepsBareMessage(t *testing.T) {
	orig := &Message{
		Header:             &Header{Durable: true},
		MessageAnnotations: encoding.Map{{Key: encoding.Symbol("x-sender"), Value: "kept"}},
		Properties: &Properties{
			MessageID: "id",
			// Empty strings must survive: a full decode and re-encode would
			// turn them into nulls.
			Subject: "",
			To:      "dest",
		},
		ApplicationProperties: encoding.Map{{Key: "a", Value: int32(1)}},
		Data:                  [][]byte{[]byte("body")},
		Footer:                encoding.Map{{Key: encoding.Symbol("f"), Value: true}},
	}
	payload, err := MarshalMessage(orig)
	if err != nil {
		t.Fatalf("MarshalMessage() error: %v", err)
	}
	bare, err := sectionBytes(payload, codeProperties)
	if err != nil {
		t.Fatalf("sectionBytes() error: %v", err)
	}

	got, err := RewriteMessage(payload, func(env *Envelope) error {
		env.Header.DeliveryCount = 3
		env.MessageAnnotations.Set(encoding.Symbol("x-opt-sequence-number"), int64(9))
		env.DeliveryAnnotations = encoding.Map{{Key: encoding.Symbol("x-opt-lock-token"), Value: encoding.UUID{1}}}
		return nil
	})
	if err != nil {
		t.Fatalf("RewriteMessage() error: %v", err)
	}
	if !bytes.Contains(got, bare) {
		t.Errorf("rewritten message does not contain the original properties section")
	}
	m, err := UnmarshalMessage(got)
	if err != nil {
		t.Fatalf("UnmarshalMessage() error: %v", err)
	}
	if m.Header.DeliveryCount != 3 || !m.Header.Durable {
		t.Errorf("header = %+v, want durable with delivery count 3", m.Header)
	}
	if v, _ := m.MessageAnnotations.Get(encoding.Symbol("x-sender")); v != "kept" {
		t.Errorf("sender annotation lost")
	}
	if v, _ := m.MessageAnnotations.Get(encoding.Symbol("x-opt-sequence-number")); v != int64(9) {
		t.Errorf("x-opt-sequence-number = %v, want 9", v)
	}
	if len(m.DeliveryAnnotations) != 1 {
		t.Errorf("delivery annotations = %v, want the lock token", m.DeliveryAnnotations)
	}
	if diff := cmp.Diff(orig.Footer, m.Footer); diff != "" {
		t.Errorf("footer mismatch (-want +got):\n%s", diff)
	}
}

func TestRewriteMessageApplicationProperties(t *testing.T) {
	tests := []struct {
		name string
		msg  *Message
	}{
		{"existing section", &Message{
			Properties:            &Properties{MessageID: "id"},
			ApplicationProperties: encoding.Map{{Key: "a", Value: "1"}},
			Data:                  [][]byte{[]byte("x")},
		}},
		{"no section, with properties", &Message{Properties: &Properties{MessageID: "id"}, Data: [][]byte{[]byte("x")}}},
		{"no section, no properties", &Message{Data: [][]byte{[]byte("x")}}},
		{"body only value", &Message{Value: "v", HasValue: true}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			payload, err := MarshalMessage(tc.msg)
			if err != nil {
				t.Fatalf("MarshalMessage() error: %v", err)
			}
			got, err := RewriteMessage(payload, func(env *Envelope) error {
				env.ApplicationProperties.Set("DeadLetterReason", "r")
				env.ApplicationPropertiesModified = true
				return nil
			})
			if err != nil {
				t.Fatalf("RewriteMessage() error: %v", err)
			}
			m, err := UnmarshalMessage(got)
			if err != nil {
				t.Fatalf("UnmarshalMessage() of rewritten message error: %v", err)
			}
			if v, _ := m.ApplicationProperties.Get("DeadLetterReason"); v != "r" {
				t.Errorf("DeadLetterReason = %v, want r", v)
			}
			if diff := cmp.Diff(tc.msg.Data, m.Data, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("body changed (-want +got):\n%s", diff)
			}
			// Sections must stay in spec order: properties before
			// application-properties before the body.
			if _, err := UnmarshalMessage(got); err != nil {
				t.Errorf("rewritten message invalid: %v", err)
			}
		})
	}
}

// sectionBytes returns the encoded bytes of the first section with code.
func sectionBytes(payload []byte, code uint64) ([]byte, error) {
	r := encoding.NewReader(payload)
	for r.Len() > 0 {
		start := r.Offset()
		v, err := r.Read()
		if err != nil {
			return nil, err
		}
		if d, ok := v.(encoding.Described); ok {
			if c, _ := DescriptorCode(d.Descriptor); c == code {
				return payload[start:r.Offset()], nil
			}
		}
	}
	return nil, nil
}

func TestTransactionFramesRoundTrip(t *testing.T) {
	id := []byte{1, 2, 3, 4}
	tests := []struct {
		name string
		body Body
	}{
		{"attach to a coordinator", &Attach{
			Name: "txn-ctl", Handle: 1, Role: RoleSender,
			Coordinator: &Coordinator{Capabilities: []encoding.Symbol{LocalTransactions}},
		}},
		{"transfer in a transaction", &Transfer{
			Handle: 1, DeliveryID: ptr(uint32(3)), DeliveryTag: []byte{9},
			State: &TransactionalState{TxnID: id},
		}},
		{"disposition declared", &Disposition{First: 0, Settled: true, State: &Declared{TxnID: id}}},
		{"disposition transactional outcome", &Disposition{First: 4, State: &TransactionalState{TxnID: id, Outcome: &Accepted{}}}},
		{"disposition transactional rejected", &Disposition{First: 4, State: &TransactionalState{TxnID: id, Outcome: &Rejected{Error: &Error{Condition: "amqp:x"}}}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			buf, err := AppendFrame(nil, TypeAMQP, 0, tc.body, nil)
			if err != nil {
				t.Fatal(err)
			}
			got, err := ReadFrame(bytes.NewReader(buf), 1<<20)
			if err != nil {
				t.Fatalf("ReadFrame() error: %v", err)
			}
			if diff := cmp.Diff(tc.body, got.Body, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("round trip mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTransactionBodies(t *testing.T) {
	roundTrip := func(v encoding.Marshaler) any {
		t.Helper()
		var w encoding.Writer
		if err := w.Write(v); err != nil {
			t.Fatal(err)
		}
		got, err := encoding.NewReader(w.Bytes()).Read()
		if err != nil {
			t.Fatal(err)
		}
		body, err := DecodeTransactionBody(got)
		if err != nil {
			t.Fatalf("DecodeTransactionBody() error: %v", err)
		}
		return body
	}
	if got := roundTrip(&Declare{}); !cmp.Equal(got, &Declare{}, cmpopts.EquateEmpty()) {
		t.Errorf("declare = %#v", got)
	}
	want := &Discharge{TxnID: []byte{7, 7}, Fail: true}
	if diff := cmp.Diff(want, roundTrip(want)); diff != "" {
		t.Errorf("discharge mismatch (-want +got):\n%s", diff)
	}
	if _, err := DecodeTransactionBody("hello"); err == nil {
		t.Error("a string body was accepted")
	}
}

func TestSymbolicMessageSectionDescriptors(t *testing.T) {
	// Build a message where EVERY section uses its AMQP 1.0 Part 3 symbolic
	// descriptor instead of numeric ulong codes.
	buildSymbolic := func(bodySection encoding.Described) []byte {
		var w encoding.Writer
		sections := []encoding.Described{
			{Descriptor: encoding.Symbol("amqp:header:list"), Value: []any{true, uint8(4), uint32(5000), false, uint32(2)}},
			{Descriptor: encoding.Symbol("amqp:delivery-annotations:map"), Value: encoding.Map{{Key: encoding.Symbol("x-da"), Value: "d1"}}},
			{Descriptor: encoding.Symbol("amqp:message-annotations:map"), Value: encoding.Map{{Key: encoding.Symbol("x-ma"), Value: int64(7)}}},
			{Descriptor: encoding.Symbol("amqp:properties:list"), Value: []any{"mid-1", nil, "dest", "subj"}},
			{Descriptor: encoding.Symbol("amqp:application-properties:map"), Value: encoding.Map{{Key: "k", Value: "v"}}},
			bodySection,
			{Descriptor: encoding.Symbol("amqp:footer:map"), Value: encoding.Map{{Key: encoding.Symbol("sig"), Value: "ok"}}},
		}
		for _, s := range sections {
			if err := w.Write(s); err != nil {
				t.Fatalf("Write(%v) error: %v", s.Descriptor, err)
			}
		}
		return w.Bytes()
	}

	t.Run("data body", func(t *testing.T) {
		raw := buildSymbolic(encoding.Described{Descriptor: encoding.Symbol("amqp:data:binary"), Value: []byte("hello")})
		msg, err := UnmarshalMessage(raw)
		if err != nil {
			t.Fatalf("UnmarshalMessage() error: %v", err)
		}
		if msg.Header == nil || !msg.Header.Durable || msg.Header.DeliveryCount != 2 {
			t.Fatalf("Header = %+v", msg.Header)
		}
		if v, _ := msg.DeliveryAnnotations.Get(encoding.Symbol("x-da")); v != "d1" {
			t.Fatalf("DeliveryAnnotations x-da = %v", v)
		}
		if v, _ := msg.MessageAnnotations.Get(encoding.Symbol("x-ma")); v != int64(7) {
			t.Fatalf("MessageAnnotations x-ma = %v", v)
		}
		if msg.Properties == nil || msg.Properties.MessageID != "mid-1" || msg.Properties.To != "dest" || msg.Properties.Subject != "subj" {
			t.Fatalf("Properties = %+v", msg.Properties)
		}
		if v, _ := msg.ApplicationProperties.Get("k"); v != "v" {
			t.Fatalf("ApplicationProperties k = %v", v)
		}
		if len(msg.Data) != 1 || string(msg.Data[0]) != "hello" {
			t.Fatalf("Data = %q", msg.Data)
		}
		if v, _ := msg.Footer.Get(encoding.Symbol("sig")); v != "ok" {
			t.Fatalf("Footer sig = %v", v)
		}

		// DecodeEnvelope, InspectIncoming, RewriteHeaderAnnotations must all
		// recognize symbolic descriptors too.
		env, err := DecodeEnvelope(raw)
		if err != nil {
			t.Fatalf("DecodeEnvelope() error: %v", err)
		}
		if env.Properties.MessageID != "mid-1" || len(env.ApplicationProperties) != 1 {
			t.Fatalf("DecodeEnvelope() = %+v", env)
		}

		info, err := InspectIncoming(raw, true)
		if err != nil {
			t.Fatalf("InspectIncoming() error: %v", err)
		}
		if info.Properties.MessageID != "mid-1" || len(info.ApplicationProperties) != 1 {
			t.Fatalf("InspectIncoming() = %+v", info)
		}

		rewritten, err := RewriteHeaderAnnotations(raw, func(h *Header, da, ma *encoding.Map) bool {
			h.DeliveryCount = 5
			da.Set(encoding.Symbol("x-opt-lock-token"), encoding.UUID{9})
			return true
		})
		if err != nil {
			t.Fatalf("RewriteHeaderAnnotations() error: %v", err)
		}
		msg2, err := UnmarshalMessage(rewritten)
		if err != nil {
			t.Fatalf("UnmarshalMessage(rewritten) error: %v", err)
		}
		if msg2.Header.DeliveryCount != 5 || len(msg2.DeliveryAnnotations) != 2 || string(msg2.Data[0]) != "hello" {
			t.Fatalf("rewritten msg = %+v", msg2)
		}
	})

	t.Run("sequence body", func(t *testing.T) {
		raw := buildSymbolic(encoding.Described{Descriptor: encoding.Symbol("amqp:amqp-sequence:list"), Value: []any{int32(1), "two"}})
		msg, err := UnmarshalMessage(raw)
		if err != nil {
			t.Fatalf("UnmarshalMessage(sequence) error: %v", err)
		}
		if diff := cmp.Diff([][]any{{int32(1), "two"}}, msg.Sequence); diff != "" {
			t.Fatalf("Sequence mismatch:\n%s", diff)
		}
	})

	t.Run("value body", func(t *testing.T) {
		raw := buildSymbolic(encoding.Described{Descriptor: encoding.Symbol("amqp:amqp-value:*"), Value: "val"})
		msg, err := UnmarshalMessage(raw)
		if err != nil {
			t.Fatalf("UnmarshalMessage(value) error: %v", err)
		}
		if !msg.HasValue || msg.Value != "val" {
			t.Fatalf("Value = %v (HasValue=%v)", msg.Value, msg.HasValue)
		}
	})
}

func TestRewriteHeaderAnnotations(t *testing.T) {
	orig := &Message{
		Header:              &Header{Durable: true, DeliveryCount: 1},
		DeliveryAnnotations: encoding.Map{{Key: encoding.Symbol("x-user-da"), Value: "keep-me"}},
		MessageAnnotations:  encoding.Map{{Key: encoding.Symbol("x-sender"), Value: "s"}},
		Properties:          &Properties{MessageID: "id-1", Subject: ""},
		ApplicationProperties: encoding.Map{
			{Key: "env", Value: "prod"},
		},
		Data:   [][]byte{bytes.Repeat([]byte("payload"), 64)},
		Footer: encoding.Map{{Key: encoding.Symbol("f"), Value: true}},
	}
	raw, err := MarshalMessage(orig)
	if err != nil {
		t.Fatalf("MarshalMessage() error: %v", err)
	}

	// Returning false from edit must return the original slice unchanged.
	unchanged, err := RewriteHeaderAnnotations(raw, func(h *Header, da, ma *encoding.Map) bool {
		return false
	})
	if err != nil {
		t.Fatalf("RewriteHeaderAnnotations(no-op) error: %v", err)
	}
	if &unchanged[0] != &raw[0] || len(unchanged) != len(raw) {
		t.Errorf("no-op RewriteHeaderAnnotations allocated a new slice")
	}

	// Modifying Header, DeliveryAnnotations, and MessageAnnotations preserves
	// existing user DeliveryAnnotations AND keeps Properties+AppProps+Data+Footer byte-for-byte.
	propsBytes, err := sectionBytes(raw, codeProperties)
	if err != nil {
		t.Fatal(err)
	}
	lock := encoding.UUID{1, 2, 3, 4}
	rewritten, err := RewriteHeaderAnnotations(raw, func(h *Header, da, ma *encoding.Map) bool {
		h.DeliveryCount = 4
		da.Set(encoding.Symbol("x-opt-lock-token"), lock)
		ma.Set(encoding.Symbol("x-opt-sequence-number"), int64(99))
		return true
	})
	if err != nil {
		t.Fatalf("RewriteHeaderAnnotations() error: %v", err)
	}
	if !bytes.Contains(rewritten, propsBytes) {
		t.Errorf("properties bytes were not preserved verbatim")
	}
	m, err := UnmarshalMessage(rewritten)
	if err != nil {
		t.Fatalf("UnmarshalMessage() error: %v", err)
	}
	if m.Header.DeliveryCount != 4 || !m.Header.Durable {
		t.Errorf("Header = %+v", m.Header)
	}
	if v, _ := m.DeliveryAnnotations.Get(encoding.Symbol("x-user-da")); v != "keep-me" {
		t.Errorf("user delivery annotation lost: %v", m.DeliveryAnnotations)
	}
	if v, _ := m.DeliveryAnnotations.Get(encoding.Symbol("x-opt-lock-token")); v != lock {
		t.Errorf("lock token = %v, want %v", v, lock)
	}
	if v, _ := m.MessageAnnotations.Get(encoding.Symbol("x-sender")); v != "s" {
		t.Errorf("sender annotation lost")
	}
	if v, _ := m.MessageAnnotations.Get(encoding.Symbol("x-opt-sequence-number")); v != int64(99) {
		t.Errorf("sequence number = %v", v)
	}
	if diff := cmp.Diff(orig.Data, m.Data); diff != "" {
		t.Errorf("body mismatch:\n%s", diff)
	}
	if diff := cmp.Diff(orig.Footer, m.Footer); diff != "" {
		t.Errorf("footer mismatch:\n%s", diff)
	}

	// Body-only message (no header/annotations/properties).
	bodyOnly, err := MarshalMessage(&Message{Data: [][]byte{[]byte("bare")}})
	if err != nil {
		t.Fatal(err)
	}
	out, err := RewriteHeaderAnnotations(bodyOnly, func(h *Header, da, ma *encoding.Map) bool {
		h.DeliveryCount = 1
		ma.Set(encoding.Symbol("x-opt-sequence-number"), int64(1))
		return true
	})
	if err != nil {
		t.Fatalf("RewriteHeaderAnnotations(bodyOnly) error: %v", err)
	}
	m2, err := UnmarshalMessage(out)
	if err != nil {
		t.Fatalf("UnmarshalMessage(bodyOnly) error: %v", err)
	}
	if m2.Header.DeliveryCount != 1 || string(m2.Data[0]) != "bare" {
		t.Errorf("bodyOnly rewritten = %+v", m2)
	}
}

func TestInspectIncomingAndSpliceMessageID(t *testing.T) {
	cases := []struct {
		name string
		msg  *Message
	}{
		{"properties without id", &Message{
			Header:                &Header{Durable: true},
			DeliveryAnnotations:   encoding.Map{{Key: encoding.Symbol("x-da"), Value: "skip"}},
			MessageAnnotations:    encoding.Map{{Key: encoding.Symbol("x-ma"), Value: int64(1)}},
			Properties:            &Properties{To: "q", Subject: "s"},
			ApplicationProperties: encoding.Map{{Key: "k", Value: "v"}},
			Data:                  [][]byte{[]byte("body1")},
		}},
		{"no properties with app props", &Message{
			MessageAnnotations:    encoding.Map{{Key: encoding.Symbol("x-ma"), Value: "m"}},
			ApplicationProperties: encoding.Map{{Key: "k", Value: "v"}},
			Data:                  [][]byte{[]byte("body2")},
		}},
		{"body only", &Message{
			Data: [][]byte{[]byte("body3")},
		}},
		{"existing message id", &Message{
			Properties:            &Properties{MessageID: "already"},
			ApplicationProperties: encoding.Map{{Key: "a", Value: int32(5)}},
			Data:                  [][]byte{[]byte("body4")},
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := MarshalMessage(tc.msg)
			if err != nil {
				t.Fatal(err)
			}
			// Without needAppProps, ApplicationProperties must not be decoded.
			infoNoApp, err := InspectIncoming(raw, false)
			if err != nil {
				t.Fatalf("InspectIncoming(false) error: %v", err)
			}
			if len(infoNoApp.ApplicationProperties) != 0 {
				t.Errorf("InspectIncoming(false) unexpectedly decoded ApplicationProperties: %v", infoNoApp.ApplicationProperties)
			}

			// With needAppProps, ApplicationProperties matches original.
			info, err := InspectIncoming(raw, true)
			if err != nil {
				t.Fatalf("InspectIncoming(true) error: %v", err)
			}
			if diff := cmp.Diff(tc.msg.ApplicationProperties, info.ApplicationProperties, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("ApplicationProperties mismatch:\n%s", diff)
			}

			spliced, err := infoNoApp.SpliceMessageID(raw, "gen-123")
			if err != nil {
				t.Fatalf("SpliceMessageID() error: %v", err)
			}
			m, err := UnmarshalMessage(spliced)
			if err != nil {
				t.Fatalf("UnmarshalMessage(spliced) error: %v", err)
			}
			if m.Properties == nil || m.Properties.MessageID != "gen-123" {
				t.Errorf("MessageID = %+v, want gen-123", m.Properties)
			}
			if diff := cmp.Diff(tc.msg.Data, m.Data); diff != "" {
				t.Errorf("Data changed:\n%s", diff)
			}
			if diff := cmp.Diff(tc.msg.ApplicationProperties, m.ApplicationProperties, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("ApplicationProperties changed:\n%s", diff)
			}
			if diff := cmp.Diff(tc.msg.DeliveryAnnotations, m.DeliveryAnnotations, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("DeliveryAnnotations changed:\n%s", diff)
			}
		})
	}
}

func TestReadFrameReuseOwnership(t *testing.T) {
	// Stream multiple small frames (<= controlScratchLimit) and a large frame
	// sharing one scratch buffer; verify no earlier decoded slice is corrupted
	// by later reads.
	txn1 := []byte("tx-alpha-1111")
	txn2 := []byte("tx-bravo-2222")
	tag1 := []byte("tag-one")
	pay1 := []byte("small-payload-one")
	bigPay := bytes.Repeat([]byte("L"), 512)
	errVal := []byte("err-binary-detail")

	var stream bytes.Buffer
	var scratch []byte
	framesToWrite := []struct {
		body    Body
		payload []byte
	}{
		{&Transfer{Handle: 0, DeliveryID: ptr(uint32(1)), DeliveryTag: tag1, State: &TransactionalState{TxnID: txn1}}, pay1},
		{&Disposition{Role: RoleReceiver, First: 1, State: &TransactionalState{TxnID: txn2, Outcome: &Accepted{}}}, nil},
		{&Disposition{Role: RoleReceiver, First: 2, State: &Rejected{Error: &Error{Condition: "amqp:x", Info: encoding.Map{{Key: encoding.Symbol("bin"), Value: errVal}}}}}, nil},
		{&Flow{IncomingWindow: 100, OutgoingWindow: 100}, nil},
		{&Transfer{Handle: 0, DeliveryID: ptr(uint32(2)), DeliveryTag: []byte("tag-two")}, bigPay},
	}
	for _, fw := range framesToWrite {
		var err error
		scratch, err = WriteFrame(&stream, scratch, TypeAMQP, 0, fw.body, fw.payload)
		if err != nil {
			t.Fatalf("WriteFrame(%T) error: %v", fw.body, err)
		}
	}

	var readScratch []byte
	var got []Frame
	for range framesToWrite {
		f, err := ReadFrameReuse(&stream, 1<<20, &readScratch)
		if err != nil {
			t.Fatalf("ReadFrameReuse() error: %v", err)
		}
		got = append(got, f)
	}
	// Clobber readScratch completely to prove no decoded frame aliases it.
	for i := range readScratch {
		readScratch[i] = 0xff
	}

	tr1 := got[0].Body.(*Transfer)
	if !bytes.Equal(tr1.Payload, pay1) || !bytes.Equal(tr1.DeliveryTag, tag1) {
		t.Errorf("tr1 payload/tag corrupted: %q / %q", tr1.Payload, tr1.DeliveryTag)
	}
	if !bytes.Equal(tr1.State.(*TransactionalState).TxnID, txn1) {
		t.Errorf("tr1 txnID corrupted: %q", tr1.State.(*TransactionalState).TxnID)
	}
	disp1 := got[1].Body.(*Disposition)
	if !bytes.Equal(disp1.State.(*TransactionalState).TxnID, txn2) {
		t.Errorf("disp1 txnID corrupted: %q", disp1.State.(*TransactionalState).TxnID)
	}
	disp2 := got[2].Body.(*Disposition)
	if v, _ := disp2.State.(*Rejected).Error.Info.Get(encoding.Symbol("bin")); !bytes.Equal(v.([]byte), errVal) {
		t.Errorf("disp2 error info binary corrupted: %v", v)
	}
	tr2 := got[4].Body.(*Transfer)
	if !bytes.Equal(tr2.Payload, bigPay) {
		t.Errorf("tr2 big payload corrupted")
	}
}

func BenchmarkWriteFrameTransfer(b *testing.B) {
	id := uint32(1)
	fmt0 := uint32(0)
	tr := &Transfer{Handle: 0, DeliveryID: &id, DeliveryTag: []byte{0, 0, 0, 0, 0, 0, 0, 1}, MessageFormat: &fmt0}
	payload := make([]byte, 1024)
	var scratch []byte
	var dst bytes.Buffer
	dst.Grow(2048)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		dst.Reset()
		var err error
		scratch, err = WriteFrame(&dst, scratch, TypeAMQP, 0, tr, payload)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeTransferFrame(b *testing.B) {
	id := uint32(1)
	fmt0 := uint32(0)
	tr := &Transfer{Handle: 0, DeliveryID: &id, DeliveryTag: []byte{0, 0, 0, 0, 0, 0, 0, 1}, MessageFormat: &fmt0}
	buf, err := AppendFrame(nil, TypeAMQP, 0, tr, make([]byte, 1024))
	if err != nil {
		b.Fatal(err)
	}
	body := buf[HeaderSize:]
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := Decode(body); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRewriteHeaderAnnotations(b *testing.B) {
	raw, err := MarshalMessage(&Message{
		Header:                &Header{Durable: true},
		MessageAnnotations:    encoding.Map{{Key: encoding.Symbol("x-opt-sequence-number"), Value: int64(1)}},
		Properties:            &Properties{MessageID: "mid-12345", ContentType: "application/json"},
		ApplicationProperties: encoding.Map{{Key: "k1", Value: "v1"}, {Key: "k2", Value: int64(2)}},
		Data:                  [][]byte{make([]byte, 2048)},
	})
	if err != nil {
		b.Fatal(err)
	}
	lock := encoding.UUID{1, 2, 3, 4}
	ts := time.UnixMilli(1735689660000).UTC()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_, err := RewriteHeaderAnnotations(raw, func(h *Header, da, ma *encoding.Map) bool {
			h.DeliveryCount = 1
			da.Set(encoding.Symbol("x-opt-lock-token"), lock)
			ma.Set(encoding.Symbol("x-opt-locked-until"), ts)
			return true
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkInspectIncoming(b *testing.B) {
	raw, err := MarshalMessage(&Message{
		Header:                &Header{Durable: true},
		Properties:            &Properties{MessageID: "mid-12345", ContentType: "application/json"},
		ApplicationProperties: encoding.Map{{Key: "k1", Value: "v1"}, {Key: "k2", Value: int64(2)}},
		Data:                  [][]byte{make([]byte, 2048)},
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Run("no_app_props", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := InspectIncoming(raw, false); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("with_app_props", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := InspectIncoming(raw, true); err != nil {
				b.Fatal(err)
			}
		}
	})
}
