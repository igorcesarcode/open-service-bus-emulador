package frames

import (
	"bytes"
	"encoding/binary"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
)

func writeSymbolicSection(w *encoding.Writer, sym encoding.Symbol, body func(*encoding.Writer)) {
	w.WriteRaw([]byte{0x00})
	w.WriteSymbol(sym)
	body(w)
}

func TestMarshalHeaderClampsTTL(t *testing.T) {
	// 60 days exceeds MaxUint32 milliseconds (~49.71 days) and must clamp, not wrap.
	ttl60d := 60 * 24 * time.Hour
	raw, err := MarshalMessage(&Message{
		Header: &Header{TTL: &ttl60d},
		Data:   [][]byte{[]byte("hi")},
	})
	if err != nil {
		t.Fatalf("MarshalMessage(60d) error: %v", err)
	}
	got, err := UnmarshalMessage(raw)
	if err != nil {
		t.Fatalf("UnmarshalMessage(60d) error: %v", err)
	}
	wantMax := time.Duration(math.MaxUint32) * time.Millisecond
	if got.Header == nil || got.Header.TTL == nil || *got.Header.TTL != wantMax {
		t.Fatalf("60d TTL = %v, want %v", got.Header, wantMax)
	}

	// Negative TTL must clamp to 0 rather than wrapping to ~49.7 days.
	neg := -5 * time.Second
	rawNeg, err := MarshalMessage(&Message{
		Header: &Header{TTL: &neg},
		Data:   [][]byte{[]byte("hi")},
	})
	if err != nil {
		t.Fatalf("MarshalMessage(-5s) error: %v", err)
	}
	gotNeg, err := UnmarshalMessage(rawNeg)
	if err != nil {
		t.Fatalf("UnmarshalMessage(-5s) error: %v", err)
	}
	if gotNeg.Header == nil || gotNeg.Header.TTL == nil || *gotNeg.Header.TTL != 0 {
		t.Fatalf("negative TTL = %v, want 0", gotNeg.Header)
	}
}

func TestNestedTransactionalStateRejected(t *testing.T) {
	// Craft Disposition containing TransactionalState{Outcome: TransactionalState{Outcome: Accepted}}.
	var w encoding.Writer
	w.WriteDescriptorCode(codeDisposition)
	pos := w.BeginList()
	w.WriteBool(true)  // role = receiver
	w.WriteUint32(0)   // first = 0
	w.WriteNull()      // last
	w.WriteBool(false) // settled
	// Outer TransactionalState
	w.WriteDescriptorCode(codeTransactionalState)
	p1 := w.BeginList()
	w.WriteBinary([]byte("tx1"))
	// Inner TransactionalState
	w.WriteDescriptorCode(codeTransactionalState)
	p2 := w.BeginList()
	w.WriteBinary([]byte("tx2"))
	(&Accepted{}).MarshalAMQP(&w)
	w.EndList(p2, 2)
	w.EndList(p1, 2)
	w.EndList(pos, 5)

	_, err := Decode(w.Bytes())
	if err == nil || !strings.Contains(err.Error(), "nested transactional-state") {
		t.Fatalf("Decode(nested TransactionalState) = %v, want nested transactional-state error", err)
	}
}

func TestNormalizeSymbolicDescriptorsAndInspect(t *testing.T) {
	// 1. Numeric-only message: 0 allocations, returns exact same slice, HasSymbolicDescriptors == false.
	numeric, err := MarshalMessage(&Message{
		Header:                &Header{Durable: true},
		DeliveryAnnotations:   encoding.Map{{Key: encoding.Symbol("x-da"), Value: "v"}},
		MessageAnnotations:    encoding.Map{{Key: encoding.Symbol("x-ma"), Value: "v"}},
		Properties:            &Properties{MessageID: "id-1", Subject: "sub"},
		ApplicationProperties: encoding.Map{{Key: "k", Value: "v"}},
		Data:                  [][]byte{[]byte("hello")},
		Footer:                encoding.Map{{Key: encoding.Symbol("x-f"), Value: "v"}},
	})
	if err != nil {
		t.Fatalf("MarshalMessage() error: %v", err)
	}
	norm, err := NormalizeSymbolicDescriptors(numeric)
	if err != nil {
		t.Fatalf("NormalizeSymbolicDescriptors(numeric) error: %v", err)
	}
	if &norm[0] != &numeric[0] {
		t.Error("NormalizeSymbolicDescriptors allocated for numeric-only message")
	}
	if allocs := testing.AllocsPerRun(50, func() {
		_, _ = NormalizeSymbolicDescriptors(numeric)
	}); allocs != 0 {
		t.Errorf("NormalizeSymbolicDescriptors(numeric) allocs = %v, want 0", allocs)
	}
	info, err := InspectIncoming(numeric, false)
	if err != nil {
		t.Fatalf("InspectIncoming(numeric) error: %v", err)
	}
	if info.HasSymbolicDescriptors {
		t.Error("InspectIncoming(numeric).HasSymbolicDescriptors = true, want false")
	}

	// 2. All-symbolic message with all Part 3 section descriptors.
	var sw encoding.Writer
	writeSymbolicSection(&sw, "amqp:header:list", func(w *encoding.Writer) {
		m := w.BeginList()
		w.WriteBool(true)
		w.WriteNull()
		w.WriteUint32(60000)
		w.WriteBool(false)
		w.WriteUint32(1)
		w.EndList(m, 5)
	})
	writeSymbolicSection(&sw, "amqp:delivery-annotations:map", func(w *encoding.Writer) {
		_ = w.WriteMap(encoding.Map{{Key: encoding.Symbol("x-da"), Value: "da"}})
	})
	writeSymbolicSection(&sw, "amqp:message-annotations:map", func(w *encoding.Writer) {
		_ = w.WriteMap(encoding.Map{{Key: encoding.Symbol("x-ma"), Value: "ma"}})
	})
	writeSymbolicSection(&sw, "amqp:properties:list", func(w *encoding.Writer) {
		m := w.BeginList()
		_ = w.WriteString("sym-id")
		w.EndList(m, 1)
	})
	writeSymbolicSection(&sw, "amqp:application-properties:map", func(w *encoding.Writer) {
		_ = w.WriteMap(encoding.Map{{Key: "color", Value: "green"}})
	})
	writeSymbolicSection(&sw, "amqp:data:binary", func(w *encoding.Writer) {
		w.WriteBinary([]byte("body-bytes"))
	})
	writeSymbolicSection(&sw, "amqp:footer:map", func(w *encoding.Writer) {
		_ = w.WriteMap(encoding.Map{{Key: encoding.Symbol("x-foot"), Value: "foot"}})
	})
	symRaw := sw.Bytes()

	symInfo, err := InspectIncoming(symRaw, false)
	if err != nil {
		t.Fatalf("InspectIncoming(sym) error: %v", err)
	}
	if !symInfo.HasSymbolicDescriptors {
		t.Error("InspectIncoming(sym).HasSymbolicDescriptors = false, want true")
	}

	normalized, err := NormalizeSymbolicDescriptors(symRaw)
	if err != nil {
		t.Fatalf("NormalizeSymbolicDescriptors(sym) error: %v", err)
	}
	// Every section descriptor in normalized must now be numeric (0x00 0x53 <code>).
	r := encoding.NewReader(normalized)
	var codes []uint64
	for r.Len() > 0 {
		code, _, isSym, err := r.ReadDescriptor()
		if err != nil {
			t.Fatalf("ReadDescriptor on normalized: %v", err)
		}
		if isSym {
			t.Fatalf("normalized message still contains symbolic descriptor")
		}
		codes = append(codes, code)
		if err := r.Skip(); err != nil {
			t.Fatalf("Skip on normalized: %v", err)
		}
	}
	wantCodes := []uint64{codeHeader, codeDeliveryAnnotations, codeMessageAnnotations, codeProperties, codeApplicationProperties, codeData, codeFooter}
	if len(codes) != len(wantCodes) {
		t.Fatalf("normalized section codes = %#x, want %#x", codes, wantCodes)
	}
	for i := range wantCodes {
		if codes[i] != wantCodes[i] {
			t.Errorf("section %d code = 0x%x, want 0x%x", i, codes[i], wantCodes[i])
		}
	}
	dec, err := UnmarshalMessage(normalized)
	if err != nil {
		t.Fatalf("UnmarshalMessage(normalized) error: %v", err)
	}
	if dec.Properties.MessageID != "sym-id" || string(dec.Data[0]) != "body-bytes" {
		t.Fatalf("decoded normalized = %+v", dec)
	}
	if v, _ := dec.Footer.Get(encoding.Symbol("x-foot")); v != "foot" {
		t.Fatalf("decoded normalized footer = %+v", dec.Footer)
	}

	// 3. Numeric Properties + symbolic Data/Footer -> InspectIncoming (even with needAppProps=false) detects it!
	var mixed encoding.Writer
	_ = marshalProperties(&mixed, &Properties{MessageID: "m1"})
	writeSymbolicSection(&mixed, "amqp:data:binary", func(w *encoding.Writer) {
		w.WriteBinary([]byte("mixed-body"))
	})
	writeSymbolicSection(&mixed, "amqp:footer:map", func(w *encoding.Writer) {
		_ = w.WriteMap(encoding.Map{{Key: encoding.Symbol("f"), Value: "1"}})
	})
	mixedInfo, err := InspectIncoming(mixed.Bytes(), false)
	if err != nil {
		t.Fatalf("InspectIncoming(mixed) error: %v", err)
	}
	if !mixedInfo.HasSymbolicDescriptors {
		t.Error("InspectIncoming(mixed).HasSymbolicDescriptors = false, want true when body is symbolic")
	}

	// 4. RewriteHeaderAnnotations & RewriteHeaderAnnotationsSplit also normalize symbolic tail automatically.
	pfx, tail, err := RewriteHeaderAnnotationsSplit(mixed.Bytes(), func(h *Header, da, ma *encoding.Map) bool {
		h.DeliveryCount = 2
		ma.Set(encoding.Symbol("x-opt-sequence-number"), int64(7))
		return true
	})
	if err != nil {
		t.Fatalf("RewriteHeaderAnnotationsSplit(mixed) error: %v", err)
	}
	if hasSymbolicTail(tail) {
		t.Error("RewriteHeaderAnnotationsSplit left symbolic descriptors in tail")
	}
	combined := append(append([]byte(nil), pfx...), tail...)
	reDec, err := UnmarshalMessage(combined)
	if err != nil {
		t.Fatalf("UnmarshalMessage(split combined) error: %v", err)
	}
	if reDec.Header.DeliveryCount != 2 || reDec.Properties.MessageID != "m1" || string(reDec.Data[0]) != "mixed-body" {
		t.Fatalf("unexpected decoded split message: %+v", reDec)
	}
}

func TestRewriteHeaderAnnotationsSplitZeroCopyTail(t *testing.T) {
	body := bytes.Repeat([]byte("A"), 4096)
	ttl := 5 * time.Minute
	raw, err := MarshalMessage(&Message{
		Header:             &Header{Durable: true, TTL: &ttl},
		MessageAnnotations: encoding.Map{{Key: encoding.Symbol("x-user"), Value: "keep"}},
		Properties:         &Properties{MessageID: "mid-1", Subject: "s"},
		Data:               [][]byte{body},
	})
	if err != nil {
		t.Fatalf("MarshalMessage() error: %v", err)
	}

	// No-op returns (raw, nil, nil) with zero allocs.
	p, tail, err := RewriteHeaderAnnotationsSplit(raw, func(*Header, *encoding.Map, *encoding.Map) bool { return false })
	if err != nil {
		t.Fatalf("RewriteHeaderAnnotationsSplit(noop) error: %v", err)
	}
	if tail != nil || &p[0] != &raw[0] {
		t.Fatalf("no-op should return (raw, nil, nil)")
	}

	editFn := func(h *Header, da, ma *encoding.Map) bool {
		h.DeliveryCount = 3
		da.Set(encoding.Symbol("x-opt-lock-token"), encoding.UUID{1, 2, 3, 4})
		ma.Set(encoding.Symbol("x-opt-sequence-number"), int64(99))
		return true
	}
	single, err := RewriteHeaderAnnotations(raw, editFn)
	if err != nil {
		t.Fatalf("RewriteHeaderAnnotations() error: %v", err)
	}
	pfx, tail, err := RewriteHeaderAnnotationsSplit(raw, editFn)
	if err != nil {
		t.Fatalf("RewriteHeaderAnnotationsSplit() error: %v", err)
	}
	if len(tail) == 0 {
		t.Fatal("expected non-empty tail")
	}
	// tail must alias raw without copying the 4KB body.
	rawStart := len(raw) - len(tail)
	if &tail[0] != &raw[rawStart] {
		t.Error("RewriteHeaderAnnotationsSplit copied tail instead of aliasing payload[tailStart:]")
	}
	joined := append(append([]byte(nil), pfx...), tail...)
	if !bytes.Equal(joined, single) {
		t.Fatalf("joined prefix+tail (%d bytes) != RewriteHeaderAnnotations (%d bytes)", len(joined), len(single))
	}
}

func TestReadFrameReusePooledMultiFrameTransfer(t *testing.T) {
	// Build a 2-frame transfer larger than controlScratchLimit (256B), read via
	// ReadFrameReuse + Release, and verify payloads decode cleanly and do not alias
	// single-frame transfers.
	id := uint32(7)
	fmt0 := uint32(0)
	part1 := bytes.Repeat([]byte("P"), 1024)
	part2 := bytes.Repeat([]byte("Q"), 1024)
	singlePay := bytes.Repeat([]byte("S"), 1024)

	var wire bytes.Buffer
	var wScratch []byte
	var err error
	wScratch, err = WriteFrame(&wire, wScratch, TypeAMQP, 0, &Transfer{
		Handle: 0, DeliveryID: &id, DeliveryTag: []byte("tag-1"), MessageFormat: &fmt0, More: true,
	}, part1)
	if err != nil {
		t.Fatal(err)
	}
	wScratch, err = WriteFrame(&wire, wScratch, TypeAMQP, 0, &Transfer{
		Handle: 0, More: false,
	}, part2)
	if err != nil {
		t.Fatal(err)
	}
	id2 := uint32(8)
	_, err = WriteFrame(&wire, wScratch, TypeAMQP, 0, &Transfer{
		Handle: 0, DeliveryID: &id2, DeliveryTag: []byte("tag-2"), MessageFormat: &fmt0,
	}, singlePay)
	if err != nil {
		t.Fatal(err)
	}

	var rScratch []byte
	f1, err := ReadFrameReuse(&wire, 1<<20, &rScratch)
	if err != nil {
		t.Fatalf("ReadFrameReuse(f1) error: %v", err)
	}
	if f1.pooled == nil {
		t.Error("expected f1 (multi-frame More=true) to use pooled buffer")
	}
	t1 := f1.Body.(*Transfer)
	if !bytes.Equal(t1.Payload, part1) || string(t1.DeliveryTag) != "tag-1" {
		t.Fatalf("f1 mismatch: tag=%q len=%d", t1.DeliveryTag, len(t1.Payload))
	}
	f1.Release()

	f2, err := ReadFrameReuse(&wire, 1<<20, &rScratch)
	if err != nil {
		t.Fatalf("ReadFrameReuse(f2) error: %v", err)
	}
	if f2.pooled == nil {
		t.Error("expected f2 (continuation DeliveryID=nil) to use pooled buffer")
	}
	t2 := f2.Body.(*Transfer)
	if !bytes.Equal(t2.Payload, part2) {
		t.Fatalf("f2 payload mismatch")
	}
	f2.Release()

	f3, err := ReadFrameReuse(&wire, 1<<20, &rScratch)
	if err != nil {
		t.Fatalf("ReadFrameReuse(f3) error: %v", err)
	}
	if f3.pooled == nil {
		t.Error("expected single-frame Transfer f3 (State==nil) to use pooled buffer")
	}
	t3 := f3.Body.(*Transfer)
	if !bytes.Equal(t3.Payload, singlePay) || string(t3.DeliveryTag) != "tag-2" {
		t.Fatalf("f3 mismatch: tag=%q len=%d", t3.DeliveryTag, len(t3.Payload))
	}
	if cap(t3.DeliveryTag) != len(t3.DeliveryTag) {
		t.Errorf("cap(t3.DeliveryTag) = %d, want %d", cap(t3.DeliveryTag), len(t3.DeliveryTag))
	}
	pb3 := f3.TakePooled()
	if pb3 == nil || f3.pooled != nil {
		t.Fatal("TakePooled() did not detach pooled buffer from Frame")
	}
	f3.Release() // must be a no-op after TakePooled
	pb3.Release()
}

// buildTransferFrameList32 encodes an AMQP Transfer frame whose performative
// uses a list32 (0xd0) header, matching Azure/go-amqp, Azure.Amqp (.NET),
// rhea (JS), and Python SDKs.
func buildTransferFrameList32(t *testing.T, tr *Transfer, payload []byte) []byte {
	t.Helper()
	// Marshal normally (list8) then re-wrap the list elements as list32 (0xd0).
	perf8, err := EncodeBody(nil, tr)
	if err != nil {
		t.Fatalf("EncodeBody(Transfer): %v", err)
	}
	if len(perf8) < 6 || perf8[0] != 0x00 || perf8[1] != 0x53 || perf8[2] != codeTransfer || perf8[3] != 0xc0 {
		t.Fatalf("unexpected list8 transfer prefix: % x", perf8[:min(8, len(perf8))])
	}
	count := uint32(perf8[5])
	elems := perf8[6:]
	listSize := uint32(4 + len(elems))

	perf32 := make([]byte, 0, 8+int(listSize))
	perf32 = append(perf32, 0x00, 0x53, codeTransfer, 0xd0)
	perf32 = binary.BigEndian.AppendUint32(perf32, listSize)
	perf32 = binary.BigEndian.AppendUint32(perf32, count)
	perf32 = append(perf32, elems...)

	var buf bytes.Buffer
	if err := WriteEncodedFrame(&buf, TypeAMQP, 0, perf32, payload); err != nil {
		t.Fatalf("WriteEncodedFrame(list32): %v", err)
	}
	return buf.Bytes()
}

func TestReadFrameReuseList8AndList32Pooled(t *testing.T) {
	id1, id2, id3 := uint32(10), uint32(11), uint32(12)
	fmt0 := uint32(0)

	cases := []struct {
		name   string
		encode func(t *testing.T, tr *Transfer, payload []byte) []byte
	}{
		{
			name: "list8_0xc0",
			encode: func(t *testing.T, tr *Transfer, payload []byte) []byte {
				var buf bytes.Buffer
				if _, err := WriteFrame(&buf, nil, TypeAMQP, 0, tr, payload); err != nil {
					t.Fatal(err)
				}
				return buf.Bytes()
			},
		},
		{
			name:   "list32_0xd0",
			encode: buildTransferFrameList32,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			singlePay := bytes.Repeat([]byte("A"), 1024)
			part1 := bytes.Repeat([]byte("B"), 1024)
			part2 := bytes.Repeat([]byte("C"), 1024)
			txnPay := bytes.Repeat([]byte("T"), 1024)
			nextPay := bytes.Repeat([]byte("Z"), 1024)

			var wire bytes.Buffer
			// 1. Single-frame non-txn Transfer (> controlScratchLimit).
			wire.Write(tc.encode(t, &Transfer{
				Handle: 0, DeliveryID: &id1, DeliveryTag: []byte("tag-single"), MessageFormat: &fmt0,
			}, singlePay))
			// 2. Multi-frame Transfer (first + continuation).
			wire.Write(tc.encode(t, &Transfer{
				Handle: 0, DeliveryID: &id2, DeliveryTag: []byte("tag-multi"), MessageFormat: &fmt0, More: true,
			}, part1))
			wire.Write(tc.encode(t, &Transfer{
				Handle: 0, More: false,
			}, part2))
			// 3. Single-frame transactional Transfer (State != nil -> unpooled).
			wire.Write(tc.encode(t, &Transfer{
				Handle: 0, DeliveryID: &id3, DeliveryTag: []byte("tag-txn"), MessageFormat: &fmt0,
				State: &TransactionalState{TxnID: []byte("tx-1")},
			}, txnPay))
			// 4. Subsequent single-frame Transfer read after releasing #1/#2 to verify no aliasing.
			id4 := uint32(13)
			wire.Write(tc.encode(t, &Transfer{
				Handle: 0, DeliveryID: &id4, DeliveryTag: []byte("tag-next"), MessageFormat: &fmt0,
			}, nextPay))

			var rScratch []byte

			// Frame 1: single-frame pooled, detached via TakePooled -> retained copy unaffected by subsequent reads.
			f1, err := ReadFrameReuse(&wire, 1<<20, &rScratch)
			if err != nil {
				t.Fatalf("ReadFrameReuse(single): %v", err)
			}
			if f1.pooled == nil {
				t.Fatalf("%s single-frame Transfer missed pooled path", tc.name)
			}
			tr1 := f1.Body.(*Transfer)
			if !bytes.Equal(tr1.Payload, singlePay) || string(tr1.DeliveryTag) != "tag-single" {
				t.Fatalf("single mismatch: tag=%q len=%d", tr1.DeliveryTag, len(tr1.Payload))
			}
			if cap(tr1.DeliveryTag) != len(tr1.DeliveryTag) {
				t.Errorf("single cap(DeliveryTag)=%d, want %d (3-index slice)", cap(tr1.DeliveryTag), len(tr1.DeliveryTag))
			}
			if cap(tr1.Payload) != len(tr1.Payload) {
				t.Errorf("single cap(Payload)=%d, want %d (3-index slice)", cap(tr1.Payload), len(tr1.Payload))
			}
			// Detach f1 from Frame so f1.Release() does NOT recycle it; we keep tr1 live!
			pb1 := f1.TakePooled()
			f1.Release()

			// Frame 2a & 2b: multi-frame pooled, copied and released immediately.
			f2a, err := ReadFrameReuse(&wire, 1<<20, &rScratch)
			if err != nil {
				t.Fatalf("ReadFrameReuse(multi-1): %v", err)
			}
			if f2a.pooled == nil {
				t.Fatalf("%s multi-frame part 1 missed pooled path", tc.name)
			}
			tr2a := f2a.Body.(*Transfer)
			if !bytes.Equal(tr2a.Payload, part1) || string(tr2a.DeliveryTag) != "tag-multi" || !tr2a.More {
				t.Fatalf("multi-1 mismatch: tag=%q more=%v len=%d", tr2a.DeliveryTag, tr2a.More, len(tr2a.Payload))
			}
			assembled := append([]byte(nil), tr2a.Payload...)
			f2a.Release()

			f2b, err := ReadFrameReuse(&wire, 1<<20, &rScratch)
			if err != nil {
				t.Fatalf("ReadFrameReuse(multi-2): %v", err)
			}
			if f2b.pooled == nil {
				t.Fatalf("%s multi-frame part 2 missed pooled path", tc.name)
			}
			tr2b := f2b.Body.(*Transfer)
			if !bytes.Equal(tr2b.Payload, part2) || tr2b.More || tr2b.DeliveryID != nil {
				t.Fatalf("multi-2 mismatch: more=%v id=%v len=%d", tr2b.More, tr2b.DeliveryID, len(tr2b.Payload))
			}
			assembled = append(assembled, tr2b.Payload...)
			f2b.Release()

			// Frame 3: transactional single-frame Transfer stays unpooled.
			f3, err := ReadFrameReuse(&wire, 1<<20, &rScratch)
			if err != nil {
				t.Fatalf("ReadFrameReuse(txn): %v", err)
			}
			if f3.pooled != nil {
				t.Errorf("%s transactional single-frame Transfer unexpectedly pooled", tc.name)
			}
			tr3 := f3.Body.(*Transfer)
			if !bytes.Equal(tr3.Payload, txnPay) || string(tr3.DeliveryTag) != "tag-txn" {
				t.Fatalf("txn mismatch: tag=%q len=%d", tr3.DeliveryTag, len(tr3.Payload))
			}
			if ts, ok := tr3.State.(*TransactionalState); !ok || string(ts.TxnID) != "tx-1" {
				t.Fatalf("txn state mismatch: %#v", tr3.State)
			}

			// Frame 4: read into pool after releasing f2a/f2b.
			f4, err := ReadFrameReuse(&wire, 1<<20, &rScratch)
			if err != nil {
				t.Fatalf("ReadFrameReuse(next): %v", err)
			}
			if f4.pooled == nil {
				t.Fatalf("%s next single-frame Transfer missed pooled path", tc.name)
			}
			tr4 := f4.Body.(*Transfer)
			if !bytes.Equal(tr4.Payload, nextPay) || string(tr4.DeliveryTag) != "tag-next" {
				t.Fatalf("next mismatch: tag=%q len=%d", tr4.DeliveryTag, len(tr4.Payload))
			}

			// Clobber rScratch and verify neither tr1 (detached), assembled, tr3, nor tr4 was corrupted!
			for i := range rScratch {
				rScratch[i] = 0xfe
			}
			if !bytes.Equal(tr1.Payload, singlePay) || string(tr1.DeliveryTag) != "tag-single" {
				t.Errorf("tr1 aliased after subsequent reads/release")
			}
			if !bytes.Equal(assembled[:1024], part1) || !bytes.Equal(assembled[1024:], part2) {
				t.Errorf("assembled multi-frame payload corrupted")
			}
			if !bytes.Equal(tr3.Payload, txnPay) || string(tr3.State.(*TransactionalState).TxnID) != "tx-1" {
				t.Errorf("tr3 transactional frame aliased scratch or pool")
			}
			if !bytes.Equal(tr4.Payload, nextPay) || string(tr4.DeliveryTag) != "tag-next" {
				t.Errorf("tr4 corrupted after clobbering scratch")
			}
			f4.Release()
			pb1.Release()
		})
	}

	// Verify malformed list32 Transfer (listSize < 4) falls back cleanly and returns decode error.
	t.Run("malformed_list32_fallback", func(t *testing.T) {
		body := make([]byte, 300)
		body[0], body[1], body[2], body[3] = 0x00, 0x53, codeTransfer, 0xd0
		binary.BigEndian.PutUint32(body[4:8], 2) // invalid list32 size < 4
		var wire bytes.Buffer
		if err := WriteEncodedFrame(&wire, TypeAMQP, 0, body, nil); err != nil {
			t.Fatal(err)
		}
		var rScratch []byte
		if _, err := ReadFrameReuse(&wire, 1<<20, &rScratch); err == nil {
			t.Fatal("expected decode error for malformed list32 size < 4")
		}
	})
}

func BenchmarkRewriteHeaderAnnotationsSplit(b *testing.B) {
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
		_, _, err := RewriteHeaderAnnotationsSplit(raw, func(h *Header, da, ma *encoding.Map) bool {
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
