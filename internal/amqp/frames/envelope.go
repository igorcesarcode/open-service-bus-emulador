package frames

import (
	"fmt"
	"sync"
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
)

// Envelope is the editable part of an encoded message: the header, the
// annotation sections and the application properties. Every other section
// is kept byte for byte by RewriteMessage.
type Envelope struct {
	Header                *Header
	DeliveryAnnotations   encoding.Map
	MessageAnnotations    encoding.Map
	ApplicationProperties encoding.Map
	// ApplicationPropertiesModified must be set when ApplicationProperties
	// was changed; otherwise the original encoding is kept.
	ApplicationPropertiesModified bool
	// Properties is the properties section, nil if absent. Set
	// PropertiesModified after changing it; otherwise the original
	// encoding is kept.
	Properties         *Properties
	PropertiesModified bool
}

type envelopeSlices struct {
	propsRaw    []byte
	hasProps    bool
	appPropsRaw []byte
	hasAppProps bool
	tailRaw     []byte
}

// RewriteMessage decodes the envelope of payload (stopping before the body
// sections), lets edit change it, and returns the re-encoded message.
// Sections outside the modified envelope sections are copied unchanged, so
// the bare message keeps its exact original encoding without decoding the body.
func RewriteMessage(payload []byte, edit func(*Envelope) error) ([]byte, error) {
	env, slices, err := decodeEnvelopeForRewrite(payload)
	if err != nil {
		return nil, err
	}
	if err := edit(&env); err != nil {
		return nil, err
	}
	return encodeEnvelope(&env, &slices, len(payload))
}

type rewriteScratch struct {
	hdr         Header
	prioBuf     uint8
	ttlBuf      time.Duration
	deliveryAnn encoding.Map
	msgAnn      encoding.Map
	daBacking   [4]encoding.MapEntry
	maBacking   [12]encoding.MapEntry
}

var rewriteScratchPool = sync.Pool{
	New: func() any { return &rewriteScratch{} },
}

func getRewriteScratch() *rewriteScratch {
	st := rewriteScratchPool.Get().(*rewriteScratch)
	st.hdr = Header{}
	st.deliveryAnn = st.daBacking[:0]
	st.msgAnn = st.maBacking[:0]
	return st
}

func putRewriteScratch(st *rewriteScratch) {
	st.hdr = Header{}
	st.deliveryAnn = nil
	st.msgAnn = nil
	clear(st.daBacking[:])
	clear(st.maBacking[:])
	rewriteScratchPool.Put(st)
}

func isMessageSectionCode(code uint64) bool {
	return code >= codeHeader && code <= codeFooter
}

// hasSymbolicTail reports whether any AMQP message section in b uses a
// symbolic descriptor (sym8 or sym32). On normal numeric messages it scans
// only section headers with zero allocations.
func hasSymbolicTail(b []byte) bool {
	r := encoding.NewReader(b)
	for r.Len() > 0 {
		_, _, isSym, err := r.ReadDescriptor()
		if err != nil {
			return false
		}
		if isSym {
			return true
		}
		if err := r.Skip(); err != nil {
			return false
		}
	}
	return false
}

// NormalizeSymbolicDescriptors rewrites any AMQP 1.0 Part 3 symbolic
// message-section descriptors (such as "amqp:properties:list",
// "amqp:data:binary", "amqp:footer:map") in payload to their canonical
// numeric descriptor codes (0x70..0x78), copying each section body
// byte-for-byte. When all sections already use numeric descriptors, payload is
// returned unchanged with zero allocations.
func NormalizeSymbolicDescriptors(payload []byte) ([]byte, error) {
	if len(payload) == 0 {
		return payload, nil
	}
	r := encoding.NewReader(payload)
	firstSym := -1
	for r.Len() > 0 {
		secStart := r.Offset()
		rawCode, sym, isSym, err := r.ReadDescriptor()
		if err != nil {
			return nil, fmt.Errorf("message: %w", err)
		}
		code, ok := resolveDescriptor(rawCode, sym, isSym)
		if !ok || !isMessageSectionCode(code) {
			if isSym {
				return nil, fmt.Errorf("message: unknown section descriptor %v", sym)
			}
			return nil, fmt.Errorf("message: unknown section descriptor 0x%x", code)
		}
		if isSym {
			firstSym = secStart
			break
		}
		if err := r.Skip(); err != nil {
			return nil, fmt.Errorf("message: %w", err)
		}
	}
	if firstSym < 0 {
		return payload, nil
	}
	out := make([]byte, 0, len(payload))
	out = append(out, payload[:firstSym]...)
	r = encoding.NewReader(payload[firstSym:])
	for r.Len() > 0 {
		secStart := r.Offset()
		rawCode, sym, isSym, err := r.ReadDescriptor()
		if err != nil {
			return nil, fmt.Errorf("message: %w", err)
		}
		code, ok := resolveDescriptor(rawCode, sym, isSym)
		if !ok || !isMessageSectionCode(code) {
			if isSym {
				return nil, fmt.Errorf("message: unknown section descriptor %v", sym)
			}
			return nil, fmt.Errorf("message: unknown section descriptor 0x%x", code)
		}
		valStart := r.Offset()
		if err := r.Skip(); err != nil {
			return nil, fmt.Errorf("message: %w", err)
		}
		valEnd := r.Offset()
		if isSym {
			out = append(out, 0x00, 0x53, byte(code))
			out = append(out, payload[firstSym+valStart:firstSym+valEnd]...)
		} else {
			out = append(out, payload[firstSym+secStart:firstSym+valEnd]...)
		}
	}
	return out, nil
}

func scanHeaderAnnotations(payload []byte, st *rewriteScratch) (tailStart int, err error) {
	tailStart = len(payload)
	r := encoding.NewReader(payload)
	for r.Len() > 0 {
		start := r.Offset()
		rawCode, sym, isSym, err := r.ReadDescriptor()
		if err != nil {
			return 0, fmt.Errorf("message: %w", err)
		}
		code, ok := resolveDescriptor(rawCode, sym, isSym)
		if !ok {
			tailStart = start
			break
		}
		switch code {
		case codeHeader:
			if err := decodeHeaderReaderInto(r, &st.hdr, &st.prioBuf, &st.ttlBuf); err != nil {
				return 0, fmt.Errorf("message: %w", err)
			}
		case codeDeliveryAnnotations:
			st.deliveryAnn, err = r.ReadMapSectionInto(st.deliveryAnn)
			if err != nil {
				return 0, fmt.Errorf("message: %w", err)
			}
		case codeMessageAnnotations:
			st.msgAnn, err = r.ReadMapSectionInto(st.msgAnn)
			if err != nil {
				return 0, fmt.Errorf("message: %w", err)
			}
		default:
			tailStart = start
			return tailStart, nil
		}
	}
	return tailStart, nil
}

// RewriteHeaderAnnotations decodes only the transport prefix sections of
// payload (Header 0x70, DeliveryAnnotations 0x71, MessageAnnotations 0x72),
// stopping immediately at the first section >= 0x73 (Properties,
// ApplicationProperties, body, Footer). Existing user DeliveryAnnotations and
// MessageAnnotations are preserved and passed to edit.
//
// If edit returns false, payload is returned unchanged with zero allocations.
// Otherwise, Header (always written so DeliveryCount is explicit),
// non-empty DeliveryAnnotations, non-empty MessageAnnotations, and the raw
// unmodified suffix payload[tailStart:] (normalized if any section used a
// symbolic descriptor) are assembled into a single pre-sized buffer.
func RewriteHeaderAnnotations(payload []byte, edit func(h *Header, deliveryAnn, msgAnn *encoding.Map) bool) ([]byte, error) {
	st := getRewriteScratch()
	tailStart, err := scanHeaderAnnotations(payload, st)
	if err != nil {
		putRewriteScratch(st)
		return nil, err
	}
	if !edit(&st.hdr, &st.deliveryAnn, &st.msgAnn) {
		putRewriteScratch(st)
		return payload, nil
	}
	tail := payload[tailStart:]
	if hasSymbolicTail(tail) {
		tail, err = NormalizeSymbolicDescriptors(tail)
		if err != nil {
			putRewriteScratch(st)
			return nil, err
		}
	}
	w := encoding.NewWriter(make([]byte, 0, 160+len(tail)))
	marshalHeader(&w, &st.hdr)
	if len(st.deliveryAnn) > 0 {
		if err := writeMapSection(&w, codeDeliveryAnnotations, st.deliveryAnn); err != nil {
			putRewriteScratch(st)
			return nil, err
		}
	}
	if len(st.msgAnn) > 0 {
		if err := writeMapSection(&w, codeMessageAnnotations, st.msgAnn); err != nil {
			putRewriteScratch(st)
			return nil, err
		}
	}
	putRewriteScratch(st)
	w.WriteRaw(tail)
	return w.Bytes(), nil
}

// RewriteHeaderAnnotationsSplit is like RewriteHeaderAnnotations, but returns
// the newly encoded transport prefix (Header, DeliveryAnnotations,
// MessageAnnotations) and the unmodified tail slice payload[tailStart:]
// separately without allocating or copying the message body.
//
// If edit returns false, returns (payload, nil, nil) with zero allocations.
// If any section in the tail uses a symbolic descriptor, tail is normalized to
// numeric descriptors so downstream AMQP clients (such as go-amqp) accept it.
func RewriteHeaderAnnotationsSplit(payload []byte, edit func(h *Header, deliveryAnn, msgAnn *encoding.Map) bool) (prefix, tail []byte, err error) {
	st := getRewriteScratch()
	tailStart, err := scanHeaderAnnotations(payload, st)
	if err != nil {
		putRewriteScratch(st)
		return nil, nil, err
	}
	if !edit(&st.hdr, &st.deliveryAnn, &st.msgAnn) {
		putRewriteScratch(st)
		return payload, nil, nil
	}
	tail = payload[tailStart:]
	if hasSymbolicTail(tail) {
		tail, err = NormalizeSymbolicDescriptors(tail)
		if err != nil {
			putRewriteScratch(st)
			return nil, nil, err
		}
	}
	w := encoding.NewWriter(make([]byte, 0, 160))
	marshalHeader(&w, &st.hdr)
	if len(st.deliveryAnn) > 0 {
		if err := writeMapSection(&w, codeDeliveryAnnotations, st.deliveryAnn); err != nil {
			putRewriteScratch(st)
			return nil, nil, err
		}
	}
	if len(st.msgAnn) > 0 {
		if err := writeMapSection(&w, codeMessageAnnotations, st.msgAnn); err != nil {
			putRewriteScratch(st)
			return nil, nil, err
		}
	}
	putRewriteScratch(st)
	return w.Bytes(), tail, nil
}

// IncomingInfo holds the system-relevant envelope sections extracted in a
// single pass over an incoming message, along with byte offsets allowing a
// generated MessageID to be spliced without re-decoding or touching the body.
type IncomingInfo struct {
	Header                *Header
	MessageAnnotations    encoding.Map
	Properties            *Properties
	ApplicationProperties encoding.Map
	// HasSymbolicDescriptors reports whether any section in the inspected
	// payload used an AMQP symbolic descriptor instead of a numeric code.
	HasSymbolicDescriptors bool

	propsStart int
	propsEnd   int
}

// InspectIncoming scans only sections 0x70..0x73 (plus 0x74 when needAppProps
// is true) of an incoming AMQP message, skipping DeliveryAnnotations and
// stopping before any body section.
func InspectIncoming(payload []byte, needAppProps bool) (*IncomingInfo, error) {
	info := &IncomingInfo{propsStart: -1, propsEnd: -1}
	r := encoding.NewReader(payload)
	for r.Len() > 0 {
		start := r.Offset()
		rawCode, sym, isSym, err := r.ReadDescriptor()
		if err != nil {
			return nil, fmt.Errorf("message: %w", err)
		}
		if isSym {
			info.HasSymbolicDescriptors = true
		}
		code, ok := resolveDescriptor(rawCode, sym, isSym)
		if !ok {
			return nil, fmt.Errorf("message: unknown section descriptor %v", sym)
		}
		switch code {
		case codeHeader:
			info.Header, err = decodeHeaderReader(r)
		case codeDeliveryAnnotations:
			err = r.Skip()
		case codeMessageAnnotations:
			info.MessageAnnotations, err = r.ReadMapSection()
		case codeProperties:
			info.propsStart = start
			info.Properties, err = decodePropertiesReader(r)
			info.propsEnd = r.Offset()
			if err == nil && !needAppProps {
				if !info.HasSymbolicDescriptors && hasSymbolicTail(payload[r.Offset():]) {
					info.HasSymbolicDescriptors = true
				}
				return info, nil
			}
		case codeApplicationProperties:
			if info.propsStart < 0 {
				info.propsStart = start
				info.propsEnd = start
			}
			if !needAppProps {
				if !info.HasSymbolicDescriptors {
					if r.Skip() == nil && hasSymbolicTail(payload[r.Offset():]) {
						info.HasSymbolicDescriptors = true
					}
				}
				return info, nil
			}
			info.ApplicationProperties, err = r.ReadMapSection()
			if err == nil {
				if !info.HasSymbolicDescriptors && hasSymbolicTail(payload[r.Offset():]) {
					info.HasSymbolicDescriptors = true
				}
				return info, nil
			}
		case codeData, codeAMQPSequence, codeAMQPValue, codeFooter:
			if info.propsStart < 0 {
				info.propsStart = start
				info.propsEnd = start
			}
			if !info.HasSymbolicDescriptors {
				if r.Skip() == nil && hasSymbolicTail(payload[r.Offset():]) {
					info.HasSymbolicDescriptors = true
				}
			}
			return info, nil
		default:
			return nil, fmt.Errorf("message: unknown section descriptor 0x%x", code)
		}
		if err != nil {
			return nil, fmt.Errorf("message: %w", err)
		}
	}
	if info.propsStart < 0 {
		info.propsStart = len(payload)
		info.propsEnd = len(payload)
	}
	return info, nil
}

// SpliceMessageID returns a copy of payload with Properties.MessageID set to
// id, splicing the updated Properties section at the byte range recorded by
// InspectIncoming without re-decoding or touching any other section.
func (info *IncomingInfo) SpliceMessageID(payload []byte, id string) ([]byte, error) {
	p := info.Properties
	if p == nil {
		p = &Properties{}
		info.Properties = p
	}
	p.MessageID = id
	w := encoding.NewWriter(make([]byte, 0, len(payload)+len(id)+32))
	w.WriteRaw(payload[:info.propsStart])
	if err := marshalProperties(&w, p); err != nil {
		return nil, err
	}
	w.WriteRaw(payload[info.propsEnd:])
	return w.Bytes(), nil
}

// DecodeEnvelope decodes the envelope of payload without decoding the body
// sections (stopping immediately after ApplicationProperties 0x74).
func DecodeEnvelope(payload []byte) (*Envelope, error) {
	var env Envelope
	r := encoding.NewReader(payload)
	for r.Len() > 0 {
		rawCode, sym, isSym, err := r.ReadDescriptor()
		if err != nil {
			return nil, fmt.Errorf("message: %w", err)
		}
		code, ok := resolveDescriptor(rawCode, sym, isSym)
		if !ok {
			if err := r.Skip(); err != nil {
				return nil, fmt.Errorf("message: %w", err)
			}
			continue
		}
		switch code {
		case codeHeader:
			env.Header, err = decodeHeaderReader(r)
		case codeDeliveryAnnotations:
			env.DeliveryAnnotations, err = r.ReadMapSection()
		case codeMessageAnnotations:
			env.MessageAnnotations, err = r.ReadMapSection()
		case codeProperties:
			env.Properties, err = decodePropertiesReader(r)
		case codeApplicationProperties:
			env.ApplicationProperties, err = r.ReadMapSection()
			if err == nil {
				return &env, nil
			}
		case codeData, codeAMQPSequence, codeAMQPValue, codeFooter:
			return &env, nil
		default:
			err = r.Skip()
		}
		if err != nil {
			return nil, fmt.Errorf("message: %w", err)
		}
	}
	return &env, nil
}

func decodeEnvelopeForRewrite(payload []byte) (Envelope, envelopeSlices, error) {
	var (
		env Envelope
		sl  envelopeSlices
	)
	r := encoding.NewReader(payload)
	for r.Len() > 0 {
		start := r.Offset()
		rawCode, sym, isSym, err := r.ReadDescriptor()
		if err != nil {
			return env, sl, fmt.Errorf("message: %w", err)
		}
		code, ok := resolveDescriptor(rawCode, sym, isSym)
		if !ok {
			sl.tailRaw = payload[start:]
			return env, sl, nil
		}
		switch code {
		case codeHeader:
			env.Header, err = decodeHeaderReader(r)
		case codeDeliveryAnnotations:
			env.DeliveryAnnotations, err = r.ReadMapSection()
		case codeMessageAnnotations:
			env.MessageAnnotations, err = r.ReadMapSection()
		case codeProperties:
			env.Properties, err = decodePropertiesReader(r)
			sl.propsRaw = payload[start:r.Offset()]
			sl.hasProps = true
		case codeApplicationProperties:
			env.ApplicationProperties, err = r.ReadMapSection()
			sl.appPropsRaw = payload[start:r.Offset()]
			sl.hasAppProps = true
		default:
			sl.tailRaw = payload[start:]
			return env, sl, nil
		}
		if err != nil {
			return env, sl, fmt.Errorf("message: %w", err)
		}
	}
	return env, sl, nil
}

func encodeEnvelope(env *Envelope, sl *envelopeSlices, origLen int) ([]byte, error) {
	w := encoding.NewWriter(make([]byte, 0, origLen+128))
	if env.Header != nil {
		marshalHeader(&w, env.Header)
	}
	if len(env.DeliveryAnnotations) > 0 {
		if err := writeMapSection(&w, codeDeliveryAnnotations, env.DeliveryAnnotations); err != nil {
			return nil, err
		}
	}
	if len(env.MessageAnnotations) > 0 {
		if err := writeMapSection(&w, codeMessageAnnotations, env.MessageAnnotations); err != nil {
			return nil, err
		}
	}
	if env.PropertiesModified {
		if env.Properties != nil {
			if err := marshalProperties(&w, env.Properties); err != nil {
				return nil, err
			}
		}
	} else if sl.hasProps {
		w.WriteRaw(sl.propsRaw)
	}
	if env.ApplicationPropertiesModified {
		if err := writeMapSection(&w, codeApplicationProperties, env.ApplicationProperties); err != nil {
			return nil, err
		}
	} else if sl.hasAppProps {
		w.WriteRaw(sl.appPropsRaw)
	}
	w.WriteRaw(sl.tailRaw)
	return w.Bytes(), nil
}
