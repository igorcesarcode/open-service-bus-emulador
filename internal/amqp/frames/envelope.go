package frames

import (
	"fmt"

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

// RewriteHeaderAnnotations decodes only the transport prefix sections of
// payload (Header 0x70, DeliveryAnnotations 0x71, MessageAnnotations 0x72),
// stopping immediately at the first section >= 0x73 (Properties,
// ApplicationProperties, body, Footer). Existing user DeliveryAnnotations and
// MessageAnnotations are preserved and passed to edit.
//
// If edit returns false, payload is returned unchanged with zero allocations.
// Otherwise, Header (always written so DeliveryCount is explicit),
// non-empty DeliveryAnnotations, non-empty MessageAnnotations, and the raw
// unmodified suffix payload[tailStart:] are assembled into a single pre-sized
// buffer.
func RewriteHeaderAnnotations(payload []byte, edit func(h *Header, deliveryAnn, msgAnn *encoding.Map) bool) ([]byte, error) {
	var (
		hdr         Header
		deliveryAnn encoding.Map
		msgAnn      encoding.Map
		tailStart   = len(payload)
	)
	r := encoding.NewReader(payload)
	for r.Len() > 0 {
		start := r.Offset()
		rawCode, sym, isSym, err := r.ReadDescriptor()
		if err != nil {
			return nil, fmt.Errorf("message: %w", err)
		}
		code, ok := resolveDescriptor(rawCode, sym, isSym)
		if !ok {
			tailStart = start
			break
		}
		switch code {
		case codeHeader:
			h, err := decodeHeaderReader(r)
			if err != nil {
				return nil, fmt.Errorf("message: %w", err)
			}
			hdr = *h
		case codeDeliveryAnnotations:
			deliveryAnn, err = r.ReadMapSection()
			if err != nil {
				return nil, fmt.Errorf("message: %w", err)
			}
		case codeMessageAnnotations:
			msgAnn, err = r.ReadMapSection()
			if err != nil {
				return nil, fmt.Errorf("message: %w", err)
			}
		default:
			tailStart = start
			goto doneScan
		}
	}
doneScan:
	if !edit(&hdr, &deliveryAnn, &msgAnn) {
		return payload, nil
	}
	tail := payload[tailStart:]
	w := encoding.NewWriter(make([]byte, 0, 160+len(tail)))
	marshalHeader(&w, &hdr)
	if len(deliveryAnn) > 0 {
		if err := writeMapSection(&w, codeDeliveryAnnotations, deliveryAnn); err != nil {
			return nil, err
		}
	}
	if len(msgAnn) > 0 {
		if err := writeMapSection(&w, codeMessageAnnotations, msgAnn); err != nil {
			return nil, err
		}
	}
	w.WriteRaw(tail)
	return w.Bytes(), nil
}

// IncomingInfo holds the system-relevant envelope sections extracted in a
// single pass over an incoming message, along with byte offsets allowing a
// generated MessageID to be spliced without re-decoding or touching the body.
type IncomingInfo struct {
	Header                *Header
	MessageAnnotations    encoding.Map
	Properties            *Properties
	ApplicationProperties encoding.Map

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
				return info, nil
			}
		case codeApplicationProperties:
			if info.propsStart < 0 {
				info.propsStart = start
				info.propsEnd = start
			}
			if !needAppProps {
				return info, nil
			}
			info.ApplicationProperties, err = r.ReadMapSection()
			if err == nil {
				return info, nil
			}
		case codeData, codeAMQPSequence, codeAMQPValue, codeFooter:
			if info.propsStart < 0 {
				info.propsStart = start
				info.propsEnd = start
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
