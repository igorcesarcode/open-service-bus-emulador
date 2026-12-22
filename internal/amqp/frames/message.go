package frames

import (
	"fmt"
	"math"
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
)

// Message section descriptor codes (AMQP 1.0, part 3).
const (
	codeHeader                = 0x70
	codeDeliveryAnnotations   = 0x71
	codeMessageAnnotations    = 0x72
	codeProperties            = 0x73
	codeApplicationProperties = 0x74
	codeData                  = 0x75
	codeAMQPSequence          = 0x76
	codeAMQPValue             = 0x77
	codeFooter                = 0x78
)

// MessageFormatBatch is the message format Service Bus uses for batches:
// each data section holds one complete encoded message.
const MessageFormatBatch uint32 = 0x80013700

// Message is an annotated AMQP message. Exactly one of Data, Sequence or
// Value (with HasValue) holds the body.
type Message struct {
	Header                *Header
	DeliveryAnnotations   encoding.Map
	MessageAnnotations    encoding.Map
	Properties            *Properties
	ApplicationProperties encoding.Map
	Data                  [][]byte
	Sequence              [][]any
	Value                 any
	HasValue              bool
	Footer                encoding.Map
}

// Header carries transport headers for a message.
type Header struct {
	Durable       bool
	Priority      *uint8
	TTL           *time.Duration
	FirstAcquirer bool
	DeliveryCount uint32
}

// Properties holds the immutable bare message properties.
type Properties struct {
	MessageID          any
	UserID             []byte
	To                 string
	Subject            string
	ReplyTo            string
	CorrelationID      any
	ContentType        encoding.Symbol
	ContentEncoding    encoding.Symbol
	AbsoluteExpiryTime time.Time
	CreationTime       time.Time
	GroupID            string
	GroupSequence      *uint32
	ReplyToGroupID     string
}

// MarshalMessage encodes m as the payload of a transfer.
func MarshalMessage(m *Message) ([]byte, error) {
	var w encoding.Writer
	if err := m.MarshalAMQP(&w); err != nil {
		return nil, err
	}
	return w.Bytes(), nil
}

func marshalHeader(w *encoding.Writer, h *Header) {
	w.WriteDescriptorCode(codeHeader)
	m := w.BeginList()
	writeOptBool(w, h.Durable)
	if h.Priority != nil {
		w.WriteUbyte(*h.Priority)
	} else {
		w.WriteNull()
	}
	if h.TTL != nil {
		ms := *h.TTL / time.Millisecond
		if ms < 0 {
			ms = 0
		} else if ms > math.MaxUint32 {
			ms = math.MaxUint32
		}
		w.WriteUint32(uint32(ms))
	} else {
		w.WriteNull()
	}
	writeOptBool(w, h.FirstAcquirer)
	// delivery-count is always written: some clients read it without
	// applying the default of 0.
	w.WriteUint32(h.DeliveryCount)
	w.EndList(m, 5)
}

func marshalProperties(w *encoding.Writer, p *Properties) error {
	n := 0
	switch {
	case p.ReplyToGroupID != "":
		n = 13
	case p.GroupSequence != nil:
		n = 12
	case p.GroupID != "":
		n = 11
	case !p.CreationTime.IsZero():
		n = 10
	case !p.AbsoluteExpiryTime.IsZero():
		n = 9
	case p.ContentEncoding != "":
		n = 8
	case p.ContentType != "":
		n = 7
	case p.CorrelationID != nil:
		n = 6
	case p.ReplyTo != "":
		n = 5
	case p.Subject != "":
		n = 4
	case p.To != "":
		n = 3
	case p.UserID != nil:
		n = 2
	case p.MessageID != nil:
		n = 1
	}
	w.WriteDescriptorCode(codeProperties)
	m := w.BeginList()
	if n > 0 {
		if err := w.Write(p.MessageID); err != nil {
			return err
		}
	}
	if n > 1 {
		if p.UserID != nil {
			w.WriteBinary(p.UserID)
		} else {
			w.WriteNull()
		}
	}
	if n > 2 {
		if err := writeOptString(w, p.To); err != nil {
			return err
		}
	}
	if n > 3 {
		if err := writeOptString(w, p.Subject); err != nil {
			return err
		}
	}
	if n > 4 {
		if err := writeOptString(w, p.ReplyTo); err != nil {
			return err
		}
	}
	if n > 5 {
		if err := w.Write(p.CorrelationID); err != nil {
			return err
		}
	}
	if n > 6 {
		writeOptSymbol(w, p.ContentType)
	}
	if n > 7 {
		writeOptSymbol(w, p.ContentEncoding)
	}
	if n > 8 {
		writeOptTime(w, p.AbsoluteExpiryTime)
	}
	if n > 9 {
		writeOptTime(w, p.CreationTime)
	}
	if n > 10 {
		if err := writeOptString(w, p.GroupID); err != nil {
			return err
		}
	}
	if n > 11 {
		writeOptUint32(w, p.GroupSequence)
	}
	if n > 12 {
		if err := writeOptString(w, p.ReplyToGroupID); err != nil {
			return err
		}
	}
	w.EndList(m, n)
	return nil
}

func writeOptString(w *encoding.Writer, s string) error {
	if s == "" {
		w.WriteNull()
		return nil
	}
	return w.WriteString(s)
}

func writeOptSymbol(w *encoding.Writer, s encoding.Symbol) {
	if s == "" {
		w.WriteNull()
		return
	}
	w.WriteSymbol(s)
}

func writeOptTime(w *encoding.Writer, t time.Time) {
	if t.IsZero() {
		w.WriteNull()
		return
	}
	w.WriteTimestamp(t)
}

// MarshalAMQP implements encoding.Marshaler.
func (m *Message) MarshalAMQP(w *encoding.Writer) error {
	if h := m.Header; h != nil {
		marshalHeader(w, h)
	}
	if err := writeMapSection(w, codeDeliveryAnnotations, m.DeliveryAnnotations); err != nil {
		return err
	}
	if err := writeMapSection(w, codeMessageAnnotations, m.MessageAnnotations); err != nil {
		return err
	}
	if p := m.Properties; p != nil {
		if err := marshalProperties(w, p); err != nil {
			return err
		}
	}
	if err := writeMapSection(w, codeApplicationProperties, m.ApplicationProperties); err != nil {
		return err
	}
	for _, d := range m.Data {
		w.WriteDescriptorCode(codeData)
		w.WriteBinary(d)
	}
	for _, s := range m.Sequence {
		if s == nil {
			s = []any{}
		}
		w.WriteDescriptorCode(codeAMQPSequence)
		if err := w.Write(s); err != nil {
			return err
		}
	}
	if m.HasValue {
		w.WriteDescriptorCode(codeAMQPValue)
		if err := w.Write(m.Value); err != nil {
			return err
		}
	}
	return writeMapSection(w, codeFooter, m.Footer)
}

func writeMapSection(w *encoding.Writer, code uint64, m encoding.Map) error {
	if m == nil {
		return nil
	}
	w.WriteDescriptorCode(code)
	return w.WriteMap(m)
}

// UnmarshalMessage decodes a message from a complete transfer payload.
func UnmarshalMessage(data []byte) (*Message, error) {
	m := &Message{}
	r := encoding.NewReader(data)
	for r.Len() > 0 {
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
			m.Header, err = decodeHeaderReader(r)
		case codeDeliveryAnnotations:
			m.DeliveryAnnotations, err = r.ReadMapSection()
		case codeMessageAnnotations:
			m.MessageAnnotations, err = r.ReadMapSection()
		case codeProperties:
			m.Properties, err = decodePropertiesReader(r)
		case codeApplicationProperties:
			m.ApplicationProperties, err = r.ReadMapSection()
		case codeData:
			var b []byte
			b, err = r.ReadBinary()
			if err == nil {
				m.Data = append(m.Data, b)
			}
		case codeAMQPSequence:
			var v any
			v, err = r.Read()
			if err == nil {
				l, ok := v.([]any)
				if !ok {
					return nil, fmt.Errorf("message: amqp-sequence section is %T, want list", v)
				}
				m.Sequence = append(m.Sequence, l)
			}
		case codeAMQPValue:
			var v any
			v, err = r.Read()
			if err == nil {
				m.Value, m.HasValue = v, true
			}
		case codeFooter:
			m.Footer, err = r.ReadMapSection()
		default:
			return nil, fmt.Errorf("message: unknown section descriptor 0x%x", code)
		}
		if err != nil {
			return nil, fmt.Errorf("message: %w", err)
		}
	}
	return m, nil
}

func decodeHeaderReader(r *encoding.Reader) (*Header, error) {
	h := &Header{}
	if err := decodeHeaderReaderInto(r, h, nil, nil); err != nil {
		return nil, err
	}
	return h, nil
}

func decodeHeaderReaderInto(r *encoding.Reader, h *Header, prioBuf *uint8, ttlBuf *time.Duration) error {
	sub, count, err := r.ReadListHeader()
	if err != nil {
		return fmt.Errorf("header: %w", err)
	}
	*h = Header{}
	for i := range count {
		switch i {
		case 0:
			if v, _, err := sub.ReadOptionalBool(); err != nil {
				return fmt.Errorf("header: field 0: %w", err)
			} else {
				h.Durable = v
			}
		case 1:
			if v, ok, err := sub.ReadOptionalUint8(); err != nil {
				return fmt.Errorf("header: field 1: %w", err)
			} else if ok {
				if prioBuf != nil {
					*prioBuf = v
					h.Priority = prioBuf
				} else {
					p := v
					h.Priority = &p
				}
			}
		case 2:
			if ms, ok, err := sub.ReadOptionalUint32(); err != nil {
				return fmt.Errorf("header: field 2: %w", err)
			} else if ok {
				ttl := time.Duration(ms) * time.Millisecond
				if ttlBuf != nil {
					*ttlBuf = ttl
					h.TTL = ttlBuf
				} else {
					h.TTL = &ttl
				}
			}
		case 3:
			if v, _, err := sub.ReadOptionalBool(); err != nil {
				return fmt.Errorf("header: field 3: %w", err)
			} else {
				h.FirstAcquirer = v
			}
		case 4:
			if v, _, err := sub.ReadOptionalUint32(); err != nil {
				return fmt.Errorf("header: field 4: %w", err)
			} else {
				h.DeliveryCount = v
			}
		default:
			if err := sub.Skip(); err != nil {
				return fmt.Errorf("header: field %d: %w", i, err)
			}
		}
	}
	if sub.Len() != 0 {
		return fmt.Errorf("header: %d unread bytes in list", sub.Len())
	}
	return nil
}

func decodePropertiesReader(r *encoding.Reader) (*Properties, error) {
	sub, count, err := r.ReadListHeader()
	if err != nil {
		return nil, fmt.Errorf("properties: %w", err)
	}
	p := &Properties{}
	for i := range count {
		switch i {
		case 0:
			if !sub.PeekNull() {
				v, err := sub.Read()
				if err != nil {
					return nil, fmt.Errorf("properties: field 0: %w", err)
				}
				p.MessageID = v
			}
		case 1:
			if b, _, err := sub.ReadOptionalBinary(); err != nil {
				return nil, fmt.Errorf("properties: field 1: %w", err)
			} else {
				p.UserID = b
			}
		case 2:
			if s, _, err := sub.ReadOptionalString(); err != nil {
				return nil, fmt.Errorf("properties: field 2: %w", err)
			} else {
				p.To = s
			}
		case 3:
			if s, _, err := sub.ReadOptionalString(); err != nil {
				return nil, fmt.Errorf("properties: field 3: %w", err)
			} else {
				p.Subject = s
			}
		case 4:
			if s, _, err := sub.ReadOptionalString(); err != nil {
				return nil, fmt.Errorf("properties: field 4: %w", err)
			} else {
				p.ReplyTo = s
			}
		case 5:
			if !sub.PeekNull() {
				v, err := sub.Read()
				if err != nil {
					return nil, fmt.Errorf("properties: field 5: %w", err)
				}
				p.CorrelationID = v
			}
		case 6:
			if s, _, err := sub.ReadOptionalSymbol(); err != nil {
				return nil, fmt.Errorf("properties: field 6: %w", err)
			} else {
				p.ContentType = s
			}
		case 7:
			if s, _, err := sub.ReadOptionalSymbol(); err != nil {
				return nil, fmt.Errorf("properties: field 7: %w", err)
			} else {
				p.ContentEncoding = s
			}
		case 8:
			if t, _, err := sub.ReadOptionalTimestamp(); err != nil {
				return nil, fmt.Errorf("properties: field 8: %w", err)
			} else {
				p.AbsoluteExpiryTime = t
			}
		case 9:
			if t, _, err := sub.ReadOptionalTimestamp(); err != nil {
				return nil, fmt.Errorf("properties: field 9: %w", err)
			} else {
				p.CreationTime = t
			}
		case 10:
			if s, _, err := sub.ReadOptionalString(); err != nil {
				return nil, fmt.Errorf("properties: field 10: %w", err)
			} else {
				p.GroupID = s
			}
		case 11:
			if v, ok, err := sub.ReadOptionalUint32(); err != nil {
				return nil, fmt.Errorf("properties: field 11: %w", err)
			} else if ok {
				p.GroupSequence = &v
			}
		case 12:
			if s, _, err := sub.ReadOptionalString(); err != nil {
				return nil, fmt.Errorf("properties: field 12: %w", err)
			} else {
				p.ReplyToGroupID = s
			}
		default:
			if err := sub.Skip(); err != nil {
				return nil, fmt.Errorf("properties: field %d: %w", i, err)
			}
		}
	}
	if sub.Len() != 0 {
		return nil, fmt.Errorf("properties: %d unread bytes in list", sub.Len())
	}
	return p, nil
}
