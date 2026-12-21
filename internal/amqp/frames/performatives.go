// Package frames defines the AMQP 1.0 frame layout, the transport
// performatives, delivery states, terminus types and the SASL frames.
package frames

import (
	"fmt"
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
)

// Descriptor codes of the composite types in AMQP 1.0, part 2 and 3.
const (
	codeOpen        = 0x10
	codeBegin       = 0x11
	codeAttach      = 0x12
	codeFlow        = 0x13
	codeTransfer    = 0x14
	codeDisposition = 0x15
	codeDetach      = 0x16
	codeEnd         = 0x17
	codeClose       = 0x18
	codeError       = 0x1d
	codeReceived    = 0x23
	codeAccepted    = 0x24
	codeRejected    = 0x25
	codeReleased    = 0x26
	codeModified    = 0x27
	codeSource      = 0x28
	codeTarget      = 0x29

	codeSASLMechanisms = 0x40
	codeSASLInit       = 0x41
	codeSASLChallenge  = 0x42
	codeSASLResponse   = 0x43
	codeSASLOutcome    = 0x44
)

// symbolicCodes maps descriptor names to their numeric codes, for peers
// that use symbolic descriptors.
var symbolicCodes = map[encoding.Symbol]uint64{
	"amqp:open:list":            codeOpen,
	"amqp:begin:list":           codeBegin,
	"amqp:attach:list":          codeAttach,
	"amqp:flow:list":            codeFlow,
	"amqp:transfer:list":        codeTransfer,
	"amqp:disposition:list":     codeDisposition,
	"amqp:detach:list":          codeDetach,
	"amqp:end:list":             codeEnd,
	"amqp:close:list":           codeClose,
	"amqp:error:list":           codeError,
	"amqp:received:list":        codeReceived,
	"amqp:accepted:list":        codeAccepted,
	"amqp:rejected:list":        codeRejected,
	"amqp:released:list":        codeReleased,
	"amqp:modified:list":        codeModified,
	"amqp:source:list":          codeSource,
	"amqp:target:list":          codeTarget,
	"amqp:sasl-mechanisms:list": codeSASLMechanisms,
	"amqp:sasl-init:list":       codeSASLInit,
	"amqp:sasl-challenge:list":  codeSASLChallenge,
	"amqp:sasl-response:list":   codeSASLResponse,
	"amqp:sasl-outcome:list":    codeSASLOutcome,

	// Part 3: message section symbolic descriptors.
	"amqp:header:list":                codeHeader,
	"amqp:delivery-annotations:map":   codeDeliveryAnnotations,
	"amqp:message-annotations:map":    codeMessageAnnotations,
	"amqp:properties:list":            codeProperties,
	"amqp:application-properties:map": codeApplicationProperties,
	"amqp:data:binary":                codeData,
	"amqp:amqp-sequence:list":         codeAMQPSequence,
	"amqp:amqp-value:*":               codeAMQPValue,
	"amqp:footer:map":                 codeFooter,
}

func resolveDescriptor(code uint64, sym encoding.Symbol, isSym bool) (uint64, bool) {
	if !isSym {
		return code, true
	}
	c, ok := symbolicCodes[sym]
	return c, ok
}

// DescriptorCode returns the numeric code of a descriptor, resolving
// symbolic descriptors.
func DescriptorCode(d any) (uint64, bool) {
	switch d := d.(type) {
	case uint64:
		return d, true
	case encoding.Symbol:
		c, ok := symbolicCodes[d]
		return c, ok
	}
	return 0, false
}

// Role identifies the side of a link.
type Role bool

const (
	// RoleSender is the side that sends messages.
	RoleSender Role = false
	// RoleReceiver is the side that receives messages.
	RoleReceiver Role = true
)

func (r Role) String() string {
	if r == RoleReceiver {
		return "receiver"
	}
	return "sender"
}

// SenderSettleMode is the settlement policy of a sender.
type SenderSettleMode uint8

const (
	// SenderSettleModeUnsettled sends all deliveries unsettled.
	SenderSettleModeUnsettled SenderSettleMode = 0
	// SenderSettleModeSettled sends all deliveries settled.
	SenderSettleModeSettled SenderSettleMode = 1
	// SenderSettleModeMixed lets the sender choose per delivery.
	SenderSettleModeMixed SenderSettleMode = 2
)

// ReceiverSettleMode is the settlement policy of a receiver.
type ReceiverSettleMode uint8

const (
	// ReceiverSettleModeFirst settles spontaneously on receipt.
	ReceiverSettleModeFirst ReceiverSettleMode = 0
	// ReceiverSettleModeSecond settles only after the sender settles.
	ReceiverSettleModeSecond ReceiverSettleMode = 1
)

// Body is a performative or SASL frame body.
type Body interface {
	encoding.Marshaler
	isBody()
}

// Open negotiates connection parameters.
type Open struct {
	ContainerID         string
	Hostname            string
	MaxFrameSize        *uint32
	ChannelMax          *uint16
	IdleTimeout         time.Duration
	OutgoingLocales     []encoding.Symbol
	IncomingLocales     []encoding.Symbol
	OfferedCapabilities []encoding.Symbol
	DesiredCapabilities []encoding.Symbol
	Properties          encoding.Map
}

func (*Open) isBody() {}

// MarshalAMQP implements encoding.Marshaler.
func (o *Open) MarshalAMQP(w *encoding.Writer) error {
	var idle *uint32
	if o.IdleTimeout > 0 {
		ms := uint32(o.IdleTimeout / time.Millisecond)
		idle = &ms
	}
	return w.Write(composite(codeOpen,
		o.ContainerID, o.Hostname, o.MaxFrameSize, o.ChannelMax, idle,
		o.OutgoingLocales, o.IncomingLocales, o.OfferedCapabilities,
		o.DesiredCapabilities, o.Properties))
}

func decodeOpen(v any) (*Open, error) {
	f, err := newFields("open", v)
	if err != nil {
		return nil, err
	}
	o := &Open{
		ContainerID:         f.string(0),
		Hostname:            f.string(1),
		MaxFrameSize:        f.uint32Ptr(2),
		ChannelMax:          f.uint16Ptr(3),
		OutgoingLocales:     f.symbols(5),
		IncomingLocales:     f.symbols(6),
		OfferedCapabilities: f.symbols(7),
		DesiredCapabilities: f.symbols(8),
		Properties:          f.fieldsMap(9),
	}
	if ms := f.uint32Ptr(4); ms != nil {
		o.IdleTimeout = time.Duration(*ms) * time.Millisecond
	}
	return o, f.err
}

// Begin starts a session.
type Begin struct {
	RemoteChannel       *uint16
	NextOutgoingID      uint32
	IncomingWindow      uint32
	OutgoingWindow      uint32
	HandleMax           *uint32
	OfferedCapabilities []encoding.Symbol
	DesiredCapabilities []encoding.Symbol
	Properties          encoding.Map
}

func (*Begin) isBody() {}

// MarshalAMQP implements encoding.Marshaler.
func (b *Begin) MarshalAMQP(w *encoding.Writer) error {
	return w.Write(composite(codeBegin,
		b.RemoteChannel, b.NextOutgoingID, b.IncomingWindow, b.OutgoingWindow,
		b.HandleMax, b.OfferedCapabilities, b.DesiredCapabilities, b.Properties))
}

func decodeBegin(v any) (*Begin, error) {
	f, err := newFields("begin", v)
	if err != nil {
		return nil, err
	}
	return &Begin{
		RemoteChannel:       f.uint16Ptr(0),
		NextOutgoingID:      f.uint32(1),
		IncomingWindow:      f.uint32(2),
		OutgoingWindow:      f.uint32(3),
		HandleMax:           f.uint32Ptr(4),
		OfferedCapabilities: f.symbols(5),
		DesiredCapabilities: f.symbols(6),
		Properties:          f.fieldsMap(7),
	}, f.err
}

// Attach attaches a link to a session.
type Attach struct {
	Name               string
	Handle             uint32
	Role               Role
	SenderSettleMode   *uint8
	ReceiverSettleMode *uint8
	Source             *Source
	Target             *Target
	// Coordinator replaces Target on a link to a transaction coordinator.
	Coordinator          *Coordinator
	Unsettled            encoding.Map
	IncompleteUnsettled  bool
	InitialDeliveryCount *uint32
	MaxMessageSize       uint64
	OfferedCapabilities  []encoding.Symbol
	DesiredCapabilities  []encoding.Symbol
	Properties           encoding.Map
}

func (*Attach) isBody() {}

// SenderSettle returns the sender settle mode, applying the spec default.
func (a *Attach) SenderSettle() SenderSettleMode {
	if a.SenderSettleMode == nil {
		return SenderSettleModeMixed
	}
	return SenderSettleMode(*a.SenderSettleMode)
}

// ReceiverSettle returns the receiver settle mode, applying the spec default.
func (a *Attach) ReceiverSettle() ReceiverSettleMode {
	if a.ReceiverSettleMode == nil {
		return ReceiverSettleModeFirst
	}
	return ReceiverSettleMode(*a.ReceiverSettleMode)
}

// MarshalAMQP implements encoding.Marshaler.
func (a *Attach) MarshalAMQP(w *encoding.Writer) error {
	var maxSize any
	if a.MaxMessageSize > 0 {
		maxSize = a.MaxMessageSize
	}
	var incomplete any
	if a.IncompleteUnsettled {
		incomplete = true
	}
	var target any
	switch {
	case a.Coordinator != nil:
		target = a.Coordinator
	case a.Target != nil:
		target = a.Target
	}
	return w.Write(composite(codeAttach,
		a.Name, a.Handle, bool(a.Role), a.SenderSettleMode, a.ReceiverSettleMode,
		a.Source, target, a.Unsettled, incomplete, a.InitialDeliveryCount,
		maxSize, a.OfferedCapabilities, a.DesiredCapabilities, a.Properties))
}

func decodeAttach(v any) (*Attach, error) {
	f, err := newFields("attach", v)
	if err != nil {
		return nil, err
	}
	a := &Attach{
		Name:                 f.string(0),
		Handle:               f.uint32(1),
		Role:                 Role(f.bool(2)),
		SenderSettleMode:     f.uint8Ptr(3),
		ReceiverSettleMode:   f.uint8Ptr(4),
		Unsettled:            f.fieldsMap(7),
		IncompleteUnsettled:  f.bool(8),
		InitialDeliveryCount: f.uint32Ptr(9),
		MaxMessageSize:       f.uint64(10),
		OfferedCapabilities:  f.symbols(11),
		DesiredCapabilities:  f.symbols(12),
		Properties:           f.fieldsMap(13),
	}
	if f.err != nil {
		return nil, f.err
	}
	if f.present(5) {
		if a.Source, err = decodeSource(f.at(5)); err != nil {
			return nil, err
		}
	}
	if f.present(6) {
		if d, ok := isCoordinator(f.at(6)); ok {
			if a.Coordinator, err = decodeCoordinator(d); err != nil {
				return nil, err
			}
		} else if a.Target, err = decodeTarget(f.at(6)); err != nil {
			return nil, err
		}
	}
	return a, nil
}

// Flow updates session and link flow state.
type Flow struct {
	NextIncomingID *uint32
	IncomingWindow uint32
	NextOutgoingID uint32
	OutgoingWindow uint32
	Handle         *uint32
	DeliveryCount  *uint32
	LinkCredit     *uint32
	Available      *uint32
	Drain          bool
	Echo           bool
	Properties     encoding.Map
}

func (*Flow) isBody() {}

// MarshalAMQP implements encoding.Marshaler.
func (fl *Flow) MarshalAMQP(w *encoding.Writer) error {
	n := 4
	switch {
	case fl.Properties != nil:
		n = 11
	case fl.Echo:
		n = 10
	case fl.Drain:
		n = 9
	case fl.Available != nil:
		n = 8
	case fl.LinkCredit != nil:
		n = 7
	case fl.DeliveryCount != nil:
		n = 6
	case fl.Handle != nil:
		n = 5
	}
	w.WriteDescriptorCode(codeFlow)
	m := w.BeginList()
	if fl.NextIncomingID != nil {
		w.WriteUint32(*fl.NextIncomingID)
	} else {
		w.WriteNull()
	}
	w.WriteUint32(fl.IncomingWindow)
	w.WriteUint32(fl.NextOutgoingID)
	w.WriteUint32(fl.OutgoingWindow)
	if n > 4 {
		writeOptUint32(w, fl.Handle)
	}
	if n > 5 {
		writeOptUint32(w, fl.DeliveryCount)
	}
	if n > 6 {
		writeOptUint32(w, fl.LinkCredit)
	}
	if n > 7 {
		writeOptUint32(w, fl.Available)
	}
	if n > 8 {
		writeOptBool(w, fl.Drain)
	}
	if n > 9 {
		writeOptBool(w, fl.Echo)
	}
	if n > 10 {
		if err := w.WriteMap(fl.Properties); err != nil {
			return err
		}
	}
	w.EndList(m, n)
	return nil
}

func decodeFlowReader(r *encoding.Reader) (*Flow, error) {
	sub, count, err := r.ReadListHeader()
	if err != nil {
		return nil, fmt.Errorf("flow: %w", err)
	}
	fl := &Flow{}
	for i := range count {
		switch i {
		case 0:
			if v, ok, err := sub.ReadOptionalUint32(); err != nil {
				return nil, fmt.Errorf("flow: field 0: %w", err)
			} else if ok {
				fl.NextIncomingID = &v
			}
		case 1:
			if v, _, err := sub.ReadOptionalUint32(); err != nil {
				return nil, fmt.Errorf("flow: field 1: %w", err)
			} else {
				fl.IncomingWindow = v
			}
		case 2:
			if v, _, err := sub.ReadOptionalUint32(); err != nil {
				return nil, fmt.Errorf("flow: field 2: %w", err)
			} else {
				fl.NextOutgoingID = v
			}
		case 3:
			if v, _, err := sub.ReadOptionalUint32(); err != nil {
				return nil, fmt.Errorf("flow: field 3: %w", err)
			} else {
				fl.OutgoingWindow = v
			}
		case 4:
			if v, ok, err := sub.ReadOptionalUint32(); err != nil {
				return nil, fmt.Errorf("flow: field 4: %w", err)
			} else if ok {
				fl.Handle = &v
			}
		case 5:
			if v, ok, err := sub.ReadOptionalUint32(); err != nil {
				return nil, fmt.Errorf("flow: field 5: %w", err)
			} else if ok {
				fl.DeliveryCount = &v
			}
		case 6:
			if v, ok, err := sub.ReadOptionalUint32(); err != nil {
				return nil, fmt.Errorf("flow: field 6: %w", err)
			} else if ok {
				fl.LinkCredit = &v
			}
		case 7:
			if v, ok, err := sub.ReadOptionalUint32(); err != nil {
				return nil, fmt.Errorf("flow: field 7: %w", err)
			} else if ok {
				fl.Available = &v
			}
		case 8:
			if v, _, err := sub.ReadOptionalBool(); err != nil {
				return nil, fmt.Errorf("flow: field 8: %w", err)
			} else {
				fl.Drain = v
			}
		case 9:
			if v, _, err := sub.ReadOptionalBool(); err != nil {
				return nil, fmt.Errorf("flow: field 9: %w", err)
			} else {
				fl.Echo = v
			}
		case 10:
			if m, err := sub.ReadOptionalMap(); err != nil {
				return nil, fmt.Errorf("flow: field 10: %w", err)
			} else {
				fl.Properties = m
			}
		default:
			if err := sub.Skip(); err != nil {
				return nil, fmt.Errorf("flow: field %d: %w", i, err)
			}
		}
	}
	if sub.Len() != 0 {
		return nil, fmt.Errorf("flow: %d unread bytes in list", sub.Len())
	}
	return fl, nil
}

// Transfer carries one frame of a message over a link. Payload holds the
// message bytes that follow the performative in the same frame.
type Transfer struct {
	Handle             uint32
	DeliveryID         *uint32
	DeliveryTag        []byte
	MessageFormat      *uint32
	Settled            bool
	More               bool
	ReceiverSettleMode *uint8
	State              DeliveryState
	Resume             bool
	Aborted            bool
	Batchable          bool

	Payload []byte
}

func (*Transfer) isBody() {}

// MarshalAMQP implements encoding.Marshaler. The payload is not included.
func (t *Transfer) MarshalAMQP(w *encoding.Writer) error {
	n := 1
	switch {
	case t.Batchable:
		n = 11
	case t.Aborted:
		n = 10
	case t.Resume:
		n = 9
	case t.State != nil:
		n = 8
	case t.ReceiverSettleMode != nil:
		n = 7
	case t.More:
		n = 6
	case t.Settled:
		n = 5
	case t.MessageFormat != nil:
		n = 4
	case t.DeliveryTag != nil:
		n = 3
	case t.DeliveryID != nil:
		n = 2
	}
	w.WriteDescriptorCode(codeTransfer)
	m := w.BeginList()
	w.WriteUint32(t.Handle)
	if n > 1 {
		writeOptUint32(w, t.DeliveryID)
	}
	if n > 2 {
		if t.DeliveryTag != nil {
			w.WriteBinary(t.DeliveryTag)
		} else {
			w.WriteNull()
		}
	}
	if n > 3 {
		writeOptUint32(w, t.MessageFormat)
	}
	if n > 4 {
		writeOptBool(w, t.Settled)
	}
	if n > 5 {
		writeOptBool(w, t.More)
	}
	if n > 6 {
		if t.ReceiverSettleMode != nil {
			w.WriteUbyte(*t.ReceiverSettleMode)
		} else {
			w.WriteNull()
		}
	}
	if n > 7 {
		if t.State != nil {
			if err := t.State.MarshalAMQP(w); err != nil {
				return err
			}
		} else {
			w.WriteNull()
		}
	}
	if n > 8 {
		writeOptBool(w, t.Resume)
	}
	if n > 9 {
		writeOptBool(w, t.Aborted)
	}
	if n > 10 {
		writeOptBool(w, t.Batchable)
	}
	w.EndList(m, n)
	return nil
}

func decodeTransferReader(r *encoding.Reader) (*Transfer, error) {
	sub, count, err := r.ReadListHeader()
	if err != nil {
		return nil, fmt.Errorf("transfer: %w", err)
	}
	t := &Transfer{}
	for i := range count {
		switch i {
		case 0:
			if v, _, err := sub.ReadOptionalUint32(); err != nil {
				return nil, fmt.Errorf("transfer: field 0: %w", err)
			} else {
				t.Handle = v
			}
		case 1:
			if v, ok, err := sub.ReadOptionalUint32(); err != nil {
				return nil, fmt.Errorf("transfer: field 1: %w", err)
			} else if ok {
				t.DeliveryID = &v
			}
		case 2:
			if b, _, err := sub.ReadOptionalBinary(); err != nil {
				return nil, fmt.Errorf("transfer: field 2: %w", err)
			} else {
				t.DeliveryTag = b
			}
		case 3:
			if v, ok, err := sub.ReadOptionalUint32(); err != nil {
				return nil, fmt.Errorf("transfer: field 3: %w", err)
			} else if ok {
				t.MessageFormat = &v
			}
		case 4:
			if v, _, err := sub.ReadOptionalBool(); err != nil {
				return nil, fmt.Errorf("transfer: field 4: %w", err)
			} else {
				t.Settled = v
			}
		case 5:
			if v, _, err := sub.ReadOptionalBool(); err != nil {
				return nil, fmt.Errorf("transfer: field 5: %w", err)
			} else {
				t.More = v
			}
		case 6:
			if v, ok, err := sub.ReadOptionalUint8(); err != nil {
				return nil, fmt.Errorf("transfer: field 6: %w", err)
			} else if ok {
				t.ReceiverSettleMode = &v
			}
		case 7:
			if !sub.PeekNull() {
				st, err := decodeDeliveryStateReader(&sub)
				if err != nil {
					return nil, err
				}
				t.State = st
			}
		case 8:
			if v, _, err := sub.ReadOptionalBool(); err != nil {
				return nil, fmt.Errorf("transfer: field 8: %w", err)
			} else {
				t.Resume = v
			}
		case 9:
			if v, _, err := sub.ReadOptionalBool(); err != nil {
				return nil, fmt.Errorf("transfer: field 9: %w", err)
			} else {
				t.Aborted = v
			}
		case 10:
			if v, _, err := sub.ReadOptionalBool(); err != nil {
				return nil, fmt.Errorf("transfer: field 10: %w", err)
			} else {
				t.Batchable = v
			}
		default:
			if err := sub.Skip(); err != nil {
				return nil, fmt.Errorf("transfer: field %d: %w", i, err)
			}
		}
	}
	if sub.Len() != 0 {
		return nil, fmt.Errorf("transfer: %d unread bytes in list", sub.Len())
	}
	return t, nil
}

// Disposition informs the peer of delivery state changes.
type Disposition struct {
	Role      Role
	First     uint32
	Last      *uint32
	Settled   bool
	State     DeliveryState
	Batchable bool
}

func (*Disposition) isBody() {}

// MarshalAMQP implements encoding.Marshaler.
func (d *Disposition) MarshalAMQP(w *encoding.Writer) error {
	n := 2
	switch {
	case d.Batchable:
		n = 6
	case d.State != nil:
		n = 5
	case d.Settled:
		n = 4
	case d.Last != nil:
		n = 3
	}
	w.WriteDescriptorCode(codeDisposition)
	m := w.BeginList()
	w.WriteBool(bool(d.Role))
	w.WriteUint32(d.First)
	if n > 2 {
		writeOptUint32(w, d.Last)
	}
	if n > 3 {
		writeOptBool(w, d.Settled)
	}
	if n > 4 {
		if d.State != nil {
			if err := d.State.MarshalAMQP(w); err != nil {
				return err
			}
		} else {
			w.WriteNull()
		}
	}
	if n > 5 {
		writeOptBool(w, d.Batchable)
	}
	w.EndList(m, n)
	return nil
}

func decodeDispositionReader(r *encoding.Reader) (*Disposition, error) {
	sub, count, err := r.ReadListHeader()
	if err != nil {
		return nil, fmt.Errorf("disposition: %w", err)
	}
	d := &Disposition{}
	for i := range count {
		switch i {
		case 0:
			if v, _, err := sub.ReadOptionalBool(); err != nil {
				return nil, fmt.Errorf("disposition: field 0: %w", err)
			} else {
				d.Role = Role(v)
			}
		case 1:
			if v, _, err := sub.ReadOptionalUint32(); err != nil {
				return nil, fmt.Errorf("disposition: field 1: %w", err)
			} else {
				d.First = v
			}
		case 2:
			if v, ok, err := sub.ReadOptionalUint32(); err != nil {
				return nil, fmt.Errorf("disposition: field 2: %w", err)
			} else if ok {
				d.Last = &v
			}
		case 3:
			if v, _, err := sub.ReadOptionalBool(); err != nil {
				return nil, fmt.Errorf("disposition: field 3: %w", err)
			} else {
				d.Settled = v
			}
		case 4:
			if !sub.PeekNull() {
				st, err := decodeDeliveryStateReader(&sub)
				if err != nil {
					return nil, err
				}
				d.State = st
			}
		case 5:
			if v, _, err := sub.ReadOptionalBool(); err != nil {
				return nil, fmt.Errorf("disposition: field 5: %w", err)
			} else {
				d.Batchable = v
			}
		default:
			if err := sub.Skip(); err != nil {
				return nil, fmt.Errorf("disposition: field %d: %w", i, err)
			}
		}
	}
	if sub.Len() != 0 {
		return nil, fmt.Errorf("disposition: %d unread bytes in list", sub.Len())
	}
	return d, nil
}

// Detach detaches a link endpoint from a session.
type Detach struct {
	Handle uint32
	Closed bool
	Error  *Error
}

func (*Detach) isBody() {}

// MarshalAMQP implements encoding.Marshaler.
func (d *Detach) MarshalAMQP(w *encoding.Writer) error {
	return w.Write(composite(codeDetach, d.Handle, falseAsNull(d.Closed), d.Error))
}

func decodeDetach(v any) (*Detach, error) {
	f, err := newFields("detach", v)
	if err != nil {
		return nil, err
	}
	d := &Detach{Handle: f.uint32(0), Closed: f.bool(1)}
	if f.err != nil {
		return nil, f.err
	}
	if f.present(2) {
		if d.Error, err = decodeError(f.at(2)); err != nil {
			return nil, err
		}
	}
	return d, nil
}

// End ends a session.
type End struct {
	Error *Error
}

func (*End) isBody() {}

// MarshalAMQP implements encoding.Marshaler.
func (e *End) MarshalAMQP(w *encoding.Writer) error {
	return w.Write(composite(codeEnd, e.Error))
}

// Close closes the connection.
type Close struct {
	Error *Error
}

func (*Close) isBody() {}

// MarshalAMQP implements encoding.Marshaler.
func (c *Close) MarshalAMQP(w *encoding.Writer) error {
	return w.Write(composite(codeClose, c.Error))
}

func decodeErrorOnly(name string, v any) (*Error, error) {
	f, err := newFields(name, v)
	if err != nil {
		return nil, err
	}
	if !f.present(0) {
		return nil, nil
	}
	return decodeError(f.at(0))
}

// Error describes a link, session or connection error.
type Error struct {
	Condition   encoding.Symbol
	Description string
	Info        encoding.Map
}

// Error implements the error interface.
func (e *Error) Error() string {
	if e.Description == "" {
		return string(e.Condition)
	}
	return fmt.Sprintf("%s: %s", e.Condition, e.Description)
}

// MarshalAMQP implements encoding.Marshaler.
func (e *Error) MarshalAMQP(w *encoding.Writer) error {
	n := 0
	switch {
	case e.Info != nil:
		n = 3
	case e.Description != "":
		n = 2
	case e.Condition != "":
		n = 1
	}
	w.WriteDescriptorCode(codeError)
	m := w.BeginList()
	if n > 0 {
		if e.Condition != "" {
			w.WriteSymbol(e.Condition)
		} else {
			w.WriteNull()
		}
	}
	if n > 1 {
		if e.Description != "" {
			if err := w.WriteString(e.Description); err != nil {
				return err
			}
		} else {
			w.WriteNull()
		}
	}
	if n > 2 {
		if err := w.WriteMap(e.Info); err != nil {
			return err
		}
	}
	w.EndList(m, n)
	return nil
}

func decodeErrorReader(r *encoding.Reader) (*Error, error) {
	code, sym, isSym, err := r.ReadDescriptor()
	if err != nil {
		return nil, fmt.Errorf("error: %w", err)
	}
	if dc, ok := resolveDescriptor(code, sym, isSym); !ok || dc != codeError {
		return nil, fmt.Errorf("error: unexpected descriptor %v", code)
	}
	sub, count, err := r.ReadListHeader()
	if err != nil {
		return nil, fmt.Errorf("error: %w", err)
	}
	e := &Error{}
	for i := range count {
		switch i {
		case 0:
			if v, _, err := sub.ReadOptionalSymbol(); err != nil {
				return nil, fmt.Errorf("error: field 0: %w", err)
			} else {
				e.Condition = v
			}
		case 1:
			if v, _, err := sub.ReadOptionalString(); err != nil {
				return nil, fmt.Errorf("error: field 1: %w", err)
			} else {
				e.Description = v
			}
		case 2:
			if m, err := sub.ReadOptionalMap(); err != nil {
				return nil, fmt.Errorf("error: field 2: %w", err)
			} else {
				e.Info = m
			}
		default:
			if err := sub.Skip(); err != nil {
				return nil, fmt.Errorf("error: field %d: %w", i, err)
			}
		}
	}
	if sub.Len() != 0 {
		return nil, fmt.Errorf("error: %d unread bytes in list", sub.Len())
	}
	return e, nil
}

func writeOptUint32(w *encoding.Writer, p *uint32) {
	if p != nil {
		w.WriteUint32(*p)
	} else {
		w.WriteNull()
	}
}

func writeOptBool(w *encoding.Writer, v bool) {
	if v {
		w.WriteBool(true)
	} else {
		w.WriteNull()
	}
}

func decodeError(v any) (*Error, error) {
	d, ok := v.(encoding.Described)
	if !ok {
		return nil, fmt.Errorf("error: value is %T, want described list", v)
	}
	if code, _ := DescriptorCode(d.Descriptor); code != codeError {
		return nil, fmt.Errorf("error: unexpected descriptor %v", d.Descriptor)
	}
	f, err := newFields("error", d.Value)
	if err != nil {
		return nil, err
	}
	return &Error{
		Condition:   f.symbol(0),
		Description: f.string(1),
		Info:        f.fieldsMap(2),
	}, f.err
}

func falseAsNull(b bool) any {
	if b {
		return true
	}
	return nil
}

// Decode decodes the body of a frame: a described performative followed,
// for transfers, by the message payload.
func Decode(body []byte) (Body, error) {
	r := encoding.NewReader(body)
	rawCode, sym, isSym, err := r.ReadDescriptor()
	if err != nil {
		return nil, err
	}
	code, ok := resolveDescriptor(rawCode, sym, isSym)
	if !ok {
		return nil, fmt.Errorf("unknown frame descriptor %v", sym)
	}
	var b Body
	switch code {
	case codeTransfer:
		var t *Transfer
		if t, err = decodeTransferReader(r); err == nil {
			t.Payload = r.Remaining()
			return t, nil
		}
		return nil, err
	case codeDisposition:
		b, err = decodeDispositionReader(r)
	case codeFlow:
		b, err = decodeFlowReader(r)
	default:
		val, rerr := r.Read()
		if rerr != nil {
			return nil, rerr
		}
		switch code {
		case codeOpen:
			b, err = decodeOpen(val)
		case codeBegin:
			b, err = decodeBegin(val)
		case codeAttach:
			b, err = decodeAttach(val)
		case codeDetach:
			b, err = decodeDetach(val)
		case codeEnd:
			var e *Error
			if e, err = decodeErrorOnly("end", val); err == nil {
				b = &End{Error: e}
			}
		case codeClose:
			var e *Error
			if e, err = decodeErrorOnly("close", val); err == nil {
				b = &Close{Error: e}
			}
		case codeSASLMechanisms:
			b, err = decodeSASLMechanisms(val)
		case codeSASLInit:
			b, err = decodeSASLInit(val)
		case codeSASLResponse:
			b, err = decodeSASLResponse(val)
		case codeSASLOutcome:
			b, err = decodeSASLOutcome(val)
		default:
			return nil, fmt.Errorf("unexpected frame descriptor 0x%x", code)
		}
	}
	if err != nil {
		return nil, err
	}
	if r.Len() != 0 {
		return nil, fmt.Errorf("%d trailing bytes after performative", r.Len())
	}
	return b, nil
}
