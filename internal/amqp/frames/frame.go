package frames

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
)

// Frame types.
const (
	TypeAMQP uint8 = 0
	TypeSASL uint8 = 1
)

// HeaderSize is the size of the fixed frame header.
const HeaderSize = 8

// MinMaxFrameSize is the smallest max-frame-size a peer may negotiate.
const MinMaxFrameSize = 512

// Protocol headers exchanged before any frame.
var (
	ProtocolHeaderAMQP = [8]byte{'A', 'M', 'Q', 'P', 0, 1, 0, 0}
	ProtocolHeaderSASL = [8]byte{'A', 'M', 'Q', 'P', 3, 1, 0, 0}
)

// Frame is a decoded frame. A nil Body is an empty (heartbeat) frame.
type Frame struct {
	Type    uint8
	Channel uint16
	Body    Body
}

// ErrFrameTooLarge reports a frame larger than the negotiated maximum.
var ErrFrameTooLarge = errors.New("amqp: frame exceeds max-frame-size")

// ReadFrame reads one frame from r. maxSize bounds the total frame size.
func ReadFrame(r io.Reader, maxSize uint32) (Frame, error) {
	return ReadFrameReuse(r, maxSize, nil)
}

// controlScratchLimit is the largest frame body read into a reusable scratch
// buffer. Control frames (Flow, Disposition, Detach, etc.) stay well below
// this limit and allocate nothing; larger frames (message Transfers) allocate
// an exact buffer once so Transfer.Payload aliases it with zero copy.
const controlScratchLimit = 256

// ReadFrameReuse reads one frame from r, reusing *scratch for small control
// frames when scratch is non-nil. Decoded Transfer.Payload slices never alias
// *scratch, so callers may retain them across subsequent reads.
func ReadFrameReuse(r io.Reader, maxSize uint32, scratch *[]byte) (Frame, error) {
	var hdr [HeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return Frame{}, err
	}
	size := binary.BigEndian.Uint32(hdr[0:4])
	doff := hdr[4]
	f := Frame{Type: hdr[5], Channel: binary.BigEndian.Uint16(hdr[6:8])}
	if size < HeaderSize || doff < 2 || uint32(doff)*4 > size {
		return Frame{}, fmt.Errorf("amqp: malformed frame header % x", hdr)
	}
	if size > maxSize {
		return Frame{}, fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, size, maxSize)
	}
	n := int(size) - HeaderSize
	if n == 0 {
		return f, nil
	}
	var buf []byte
	usedScratch := false
	if scratch != nil && n <= controlScratchLimit {
		if cap(*scratch) < n {
			*scratch = make([]byte, controlScratchLimit)
		}
		buf = (*scratch)[:n]
		usedScratch = true
	} else {
		buf = make([]byte, n)
	}
	if _, err := io.ReadFull(r, buf); err != nil {
		return Frame{}, err
	}
	// Skip the extended header, which no current frame type defines.
	body := buf[int(doff)*4-HeaderSize:]
	if len(body) == 0 {
		return f, nil
	}
	b, err := Decode(body)
	if err != nil {
		return Frame{}, fmt.Errorf("amqp: decoding frame on channel %d: %w", f.Channel, err)
	}
	if usedScratch {
		needsCopy := false
		switch v := b.(type) {
		case *Flow:
			needsCopy = len(v.Properties) > 0
		case *Disposition:
			needsCopy = !detachDeliveryState(v.State)
		case *Transfer:
			v.Payload = cloneBytes(v.Payload)
			v.DeliveryTag = cloneBytes(v.DeliveryTag)
			needsCopy = !detachDeliveryState(v.State)
		case *End:
			needsCopy = v.Error != nil && len(v.Error.Info) > 0
		case *Close:
			needsCopy = v.Error != nil && len(v.Error.Info) > 0
		case *Detach:
			needsCopy = v.Error != nil && len(v.Error.Info) > 0
		case *Begin:
			needsCopy = len(v.Properties) > 0
		default:
			// Attach, Open, SASL*, etc.: decode from an owned copy so no
			// nested Map or []byte aliases *scratch.
			needsCopy = true
		}
		if needsCopy {
			owned := make([]byte, len(body))
			copy(owned, body)
			b, err = Decode(owned)
			if err != nil {
				return Frame{}, fmt.Errorf("amqp: decoding frame on channel %d: %w", f.Channel, err)
			}
		}
	}
	f.Body = b
	return f, nil
}

func cloneBytes(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}

// detachDeliveryState detaches any []byte fields inside st from a reused
// scratch buffer, returning false if st contains a nested encoding.Map that
// could hold aliased binary values.
func detachDeliveryState(st DeliveryState) bool {
	switch s := st.(type) {
	case nil, *Accepted, *Released, *Received:
		return true
	case *Declared:
		s.TxnID = cloneBytes(s.TxnID)
		return true
	case *TransactionalState:
		s.TxnID = cloneBytes(s.TxnID)
		return detachDeliveryState(s.Outcome)
	case *Rejected:
		return s.Error == nil || len(s.Error.Info) == 0
	case *Modified:
		return len(s.MessageAnnotations) == 0
	default:
		return false
	}
}

// AppendFrame appends the encoding of a frame with the given body and
// payload to buf. A nil body produces an empty frame.
func AppendFrame(buf []byte, typ uint8, channel uint16, body Body, payload []byte) ([]byte, error) {
	start := len(buf)
	buf = append(buf, 0, 0, 0, 0, 2, typ, byte(channel>>8), byte(channel))
	if body != nil {
		w := encoding.NewWriter(buf)
		if err := body.MarshalAMQP(&w); err != nil {
			return nil, err
		}
		buf = w.Bytes()
		buf = append(buf, payload...)
	}
	size := len(buf) - start
	if size > 1<<32-1 {
		return nil, ErrFrameTooLarge
	}
	binary.BigEndian.PutUint32(buf[start:], uint32(size))
	return buf, nil
}

// EncodeBody encodes body into scratch[:0] and returns the resulting slice
// (which may reallocate scratch if needed).
func EncodeBody(scratch []byte, body Body) ([]byte, error) {
	w := encoding.NewWriter(scratch[:0])
	if err := body.MarshalAMQP(&w); err != nil {
		return scratch[:0], err
	}
	return w.Bytes(), nil
}

// WriteEncodedFrame writes a frame with pre-encoded performative bytes and an
// optional payload directly to w without copying payload.
func WriteEncodedFrame(w io.Writer, typ uint8, channel uint16, perf, payload []byte) error {
	size := HeaderSize + len(perf) + len(payload)
	if size > 1<<32-1 {
		return ErrFrameTooLarge
	}
	var hdr [HeaderSize]byte
	binary.BigEndian.PutUint32(hdr[0:4], uint32(size))
	hdr[4] = 2
	hdr[5] = typ
	binary.BigEndian.PutUint16(hdr[6:8], channel)
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(perf) > 0 {
		if _, err := w.Write(perf); err != nil {
			return err
		}
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

// WriteFrame encodes body into scratch[:0] and writes the frame (header +
// performative + payload) directly to w without copying payload. It returns
// the updated scratch buffer for reuse.
func WriteFrame(w io.Writer, scratch []byte, typ uint8, channel uint16, body Body, payload []byte) ([]byte, error) {
	if body == nil {
		return scratch, WriteEncodedFrame(w, typ, channel, nil, nil)
	}
	perf, err := EncodeBody(scratch, body)
	if err != nil {
		return perf, err
	}
	return perf, WriteEncodedFrame(w, typ, channel, perf, payload)
}

// PerformativeSize returns the encoded size of body, used to compute how
// much payload fits in a frame.
func PerformativeSize(body Body) (int, error) {
	var w encoding.Writer
	if err := body.MarshalAMQP(&w); err != nil {
		return 0, err
	}
	return w.Len(), nil
}
