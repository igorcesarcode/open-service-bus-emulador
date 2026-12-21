package frames

import (
	"fmt"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
)

// Source is the source terminus of a link.
type Source struct {
	Address               string
	Durable               uint32
	ExpiryPolicy          encoding.Symbol
	Timeout               uint32
	Dynamic               bool
	DynamicNodeProperties encoding.Map
	DistributionMode      encoding.Symbol
	// Filter maps filter names to described filter values, such as
	// com.microsoft:session-filter.
	Filter         encoding.Map
	DefaultOutcome any
	Outcomes       []encoding.Symbol
	Capabilities   []encoding.Symbol
}

// MarshalAMQP implements encoding.Marshaler.
func (s *Source) MarshalAMQP(w *encoding.Writer) error {
	return w.Write(composite(codeSource,
		s.Address, zeroAsNull(s.Durable), s.ExpiryPolicy, zeroAsNull(s.Timeout),
		falseAsNull(s.Dynamic), s.DynamicNodeProperties, s.DistributionMode,
		s.Filter, s.DefaultOutcome, s.Outcomes, s.Capabilities))
}

func decodeSource(v any) (*Source, error) {
	d, ok := v.(encoding.Described)
	if !ok {
		return nil, fmt.Errorf("source: value is %T, want described list", v)
	}
	if code, _ := DescriptorCode(d.Descriptor); code != codeSource {
		return nil, fmt.Errorf("source: unexpected descriptor %v", d.Descriptor)
	}
	f, err := newFields("source", d.Value)
	if err != nil {
		return nil, err
	}
	return &Source{
		Address:               f.string(0),
		Durable:               f.uint32(1),
		ExpiryPolicy:          f.symbol(2),
		Timeout:               f.uint32(3),
		Dynamic:               f.bool(4),
		DynamicNodeProperties: f.fieldsMap(5),
		DistributionMode:      f.symbol(6),
		Filter:                f.fieldsMap(7),
		DefaultOutcome:        f.at(8),
		Outcomes:              f.symbols(9),
		Capabilities:          f.symbols(10),
	}, f.err
}

// Target is the target terminus of a link.
type Target struct {
	Address               string
	Durable               uint32
	ExpiryPolicy          encoding.Symbol
	Timeout               uint32
	Dynamic               bool
	DynamicNodeProperties encoding.Map
	Capabilities          []encoding.Symbol
}

// MarshalAMQP implements encoding.Marshaler.
func (t *Target) MarshalAMQP(w *encoding.Writer) error {
	return w.Write(composite(codeTarget,
		t.Address, zeroAsNull(t.Durable), t.ExpiryPolicy, zeroAsNull(t.Timeout),
		falseAsNull(t.Dynamic), t.DynamicNodeProperties, t.Capabilities))
}

func decodeTarget(v any) (*Target, error) {
	d, ok := v.(encoding.Described)
	if !ok {
		return nil, fmt.Errorf("target: value is %T, want described list", v)
	}
	if code, _ := DescriptorCode(d.Descriptor); code != codeTarget {
		return nil, fmt.Errorf("target: unexpected descriptor %v", d.Descriptor)
	}
	f, err := newFields("target", d.Value)
	if err != nil {
		return nil, err
	}
	return &Target{
		Address:               f.string(0),
		Durable:               f.uint32(1),
		ExpiryPolicy:          f.symbol(2),
		Timeout:               f.uint32(3),
		Dynamic:               f.bool(4),
		DynamicNodeProperties: f.fieldsMap(5),
		Capabilities:          f.symbols(6),
	}, f.err
}

func zeroAsNull(v uint32) any {
	if v == 0 {
		return nil
	}
	return v
}

// DeliveryState is the state of a delivery: one of *Received, *Accepted,
// *Rejected, *Released or *Modified.
type DeliveryState interface {
	encoding.Marshaler
	isDeliveryState()
}

// Received reports partial receipt of a delivery.
type Received struct {
	SectionNumber uint32
	SectionOffset uint64
}

// Accepted is the terminal outcome for a successfully processed delivery.
type Accepted struct{}

// Rejected is the terminal outcome for an invalid delivery.
type Rejected struct {
	Error *Error
}

// Released is the terminal outcome for a delivery that was not processed.
type Released struct{}

// Modified is the terminal outcome for a delivery that was not processed
// and whose annotations may have changed.
type Modified struct {
	DeliveryFailed     bool
	UndeliverableHere  bool
	MessageAnnotations encoding.Map
}

func (*Received) isDeliveryState() {}
func (*Accepted) isDeliveryState() {}
func (*Rejected) isDeliveryState() {}
func (*Released) isDeliveryState() {}
func (*Modified) isDeliveryState() {}

var (
	encodedAccepted = []byte{0x00, 0x53, codeAccepted, 0x45}
	encodedReleased = []byte{0x00, 0x53, codeReleased, 0x45}
)

// MarshalAMQP implements encoding.Marshaler.
func (s *Received) MarshalAMQP(w *encoding.Writer) error {
	w.WriteDescriptorCode(codeReceived)
	m := w.BeginList()
	w.WriteUint32(s.SectionNumber)
	w.WriteUint64(s.SectionOffset)
	w.EndList(m, 2)
	return nil
}

// MarshalAMQP implements encoding.Marshaler.
func (*Accepted) MarshalAMQP(w *encoding.Writer) error {
	w.WriteRaw(encodedAccepted)
	return nil
}

// MarshalAMQP implements encoding.Marshaler.
func (s *Rejected) MarshalAMQP(w *encoding.Writer) error {
	w.WriteDescriptorCode(codeRejected)
	m := w.BeginList()
	if s.Error != nil {
		if err := s.Error.MarshalAMQP(w); err != nil {
			return err
		}
		w.EndList(m, 1)
	} else {
		w.EndList(m, 0)
	}
	return nil
}

// MarshalAMQP implements encoding.Marshaler.
func (*Released) MarshalAMQP(w *encoding.Writer) error {
	w.WriteRaw(encodedReleased)
	return nil
}

// MarshalAMQP implements encoding.Marshaler.
func (s *Modified) MarshalAMQP(w *encoding.Writer) error {
	n := 0
	switch {
	case s.MessageAnnotations != nil:
		n = 3
	case s.UndeliverableHere:
		n = 2
	case s.DeliveryFailed:
		n = 1
	}
	w.WriteDescriptorCode(codeModified)
	m := w.BeginList()
	if n > 0 {
		writeOptBool(w, s.DeliveryFailed)
	}
	if n > 1 {
		writeOptBool(w, s.UndeliverableHere)
	}
	if n > 2 {
		if err := w.WriteMap(s.MessageAnnotations); err != nil {
			return err
		}
	}
	w.EndList(m, n)
	return nil
}

// stateValue returns s as an encodable value, or nil for no state.
func stateValue(s DeliveryState) any {
	if s == nil {
		return nil
	}
	return s
}

func decodeDeliveryStateReader(r *encoding.Reader) (DeliveryState, error) {
	rawCode, sym, isSym, err := r.ReadDescriptor()
	if err != nil {
		return nil, fmt.Errorf("delivery state: %w", err)
	}
	code, ok := resolveDescriptor(rawCode, sym, isSym)
	if !ok {
		return nil, fmt.Errorf("unknown delivery state descriptor %v", sym)
	}
	sub, count, err := r.ReadListHeader()
	if err != nil {
		return nil, fmt.Errorf("delivery state: %w", err)
	}
	var res DeliveryState
	switch code {
	case codeAccepted:
		res = &Accepted{}
		for range count {
			if err := sub.Skip(); err != nil {
				return nil, err
			}
		}
	case codeReleased:
		res = &Released{}
		for range count {
			if err := sub.Skip(); err != nil {
				return nil, err
			}
		}
	case codeReceived:
		st := &Received{}
		for i := range count {
			switch i {
			case 0:
				if v, _, err := sub.ReadOptionalUint32(); err != nil {
					return nil, err
				} else {
					st.SectionNumber = v
				}
			case 1:
				if v, _, err := sub.ReadOptionalUint64(); err != nil {
					return nil, err
				} else {
					st.SectionOffset = v
				}
			default:
				if err := sub.Skip(); err != nil {
					return nil, err
				}
			}
		}
		res = st
	case codeRejected:
		st := &Rejected{}
		for i := range count {
			if i == 0 && !sub.PeekNull() {
				e, err := decodeErrorReader(&sub)
				if err != nil {
					return nil, err
				}
				st.Error = e
			} else if i > 0 {
				if err := sub.Skip(); err != nil {
					return nil, err
				}
			}
		}
		res = st
	case codeModified:
		st := &Modified{}
		for i := range count {
			switch i {
			case 0:
				if v, _, err := sub.ReadOptionalBool(); err != nil {
					return nil, err
				} else {
					st.DeliveryFailed = v
				}
			case 1:
				if v, _, err := sub.ReadOptionalBool(); err != nil {
					return nil, err
				} else {
					st.UndeliverableHere = v
				}
			case 2:
				if m, err := sub.ReadOptionalMap(); err != nil {
					return nil, err
				} else {
					st.MessageAnnotations = m
				}
			default:
				if err := sub.Skip(); err != nil {
					return nil, err
				}
			}
		}
		res = st
	case codeDeclared:
		st := &Declared{}
		for i := range count {
			if i == 0 {
				if b, _, err := sub.ReadOptionalBinary(); err != nil {
					return nil, err
				} else {
					st.TxnID = b
				}
			} else {
				if err := sub.Skip(); err != nil {
					return nil, err
				}
			}
		}
		res = st
	case codeTransactionalState:
		st := &TransactionalState{}
		for i := range count {
			switch i {
			case 0:
				if b, _, err := sub.ReadOptionalBinary(); err != nil {
					return nil, err
				} else {
					st.TxnID = b
				}
			case 1:
				if !sub.PeekNull() {
					out, err := decodeDeliveryStateReader(&sub)
					if err != nil {
						return nil, err
					}
					st.Outcome = out
				}
			default:
				if err := sub.Skip(); err != nil {
					return nil, err
				}
			}
		}
		res = st
	default:
		return nil, fmt.Errorf("unknown delivery state descriptor 0x%x", code)
	}
	if sub.Len() != 0 {
		return nil, fmt.Errorf("delivery state: %d unread bytes in list", sub.Len())
	}
	return res, nil
}

// DecodeDeliveryState decodes a described delivery state.
func DecodeDeliveryState(v any) (DeliveryState, error) {
	d, ok := v.(encoding.Described)
	if !ok {
		return nil, fmt.Errorf("delivery state: value is %T, want described list", v)
	}
	code, _ := DescriptorCode(d.Descriptor)
	f, err := newFields("delivery state", d.Value)
	if err != nil {
		return nil, err
	}
	switch code {
	case codeReceived:
		return &Received{SectionNumber: f.uint32(0), SectionOffset: f.uint64(1)}, f.err
	case codeAccepted:
		return &Accepted{}, nil
	case codeRejected:
		s := &Rejected{}
		if f.present(0) {
			if s.Error, err = decodeError(f.at(0)); err != nil {
				return nil, err
			}
		}
		return s, nil
	case codeReleased:
		return &Released{}, nil
	case codeModified:
		return &Modified{
			DeliveryFailed:     f.bool(0),
			UndeliverableHere:  f.bool(1),
			MessageAnnotations: f.fieldsMap(2),
		}, f.err
	case codeDeclared:
		id, _ := f.at(0).([]byte)
		return &Declared{TxnID: id}, f.err
	case codeTransactionalState:
		return decodeTransactionalState(f)
	}
	return nil, fmt.Errorf("unknown delivery state descriptor %v", d.Descriptor)
}
