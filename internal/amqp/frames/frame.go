package frames

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"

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

	// pooled holds a temporary read buffer for Transfer frames whose payload
	// comes from transferBufPools. Callers either release it via Release() or
	// transfer ownership to a higher layer via TakePooled().
	pooled *PooledBuf
}

// Release returns any pooled read buffer held by f to the pool. It is safe
// to call multiple times or on frames without a pooled buffer.
func (f *Frame) Release() {
	if f.pooled != nil {
		putTransferBuf(f.pooled)
		f.pooled = nil
	}
}

// TakePooled detaches and returns the pooled buffer backing f's payload,
// transferring release responsibility to the caller. Subsequent calls to
// f.Release become no-ops.
func (f *Frame) TakePooled() *PooledBuf {
	pb := f.pooled
	f.pooled = nil
	return pb
}

// PooledBuf is an opaque handle to a buffer checked out of the transfer buffer
// pool. Call Release once no slice aliases the backing buffer.
type PooledBuf struct {
	b     []byte
	class int
}

// Release returns pb to the transfer buffer pool. It is safe to call on nil.
func (pb *PooledBuf) Release() {
	putTransferBuf(pb)
}

var transferBufClasses = [...]int{
	2 << 10,
	4 << 10,
	8 << 10,
	16 << 10,
	32 << 10,
	64 << 10,
	128 << 10,
	256 << 10,
	512 << 10,
	1 << 20,
	2 << 20,
}

var transferBufPools [len(transferBufClasses)]sync.Pool

// GetBuffer returns a zero-length byte slice with capacity at least minCap
// backed by a pooled buffer, or a freshly allocated slice with a nil handle
// when minCap exceeds the largest pool class.
func GetBuffer(minCap int) ([]byte, *PooledBuf) {
	for i, sz := range transferBufClasses {
		if minCap <= sz {
			if v := transferBufPools[i].Get(); v != nil {
				pb := v.(*PooledBuf)
				return pb.b[:0:sz], pb
			}
			pb := &PooledBuf{b: make([]byte, sz), class: i}
			return pb.b[:0:sz], pb
		}
	}
	return make([]byte, 0, minCap), nil
}

func getTransferBuf(n int) ([]byte, *PooledBuf) {
	buf, pb := GetBuffer(n)
	return buf[:n], pb
}

func putTransferBuf(pb *PooledBuf) {
	if pb == nil || pb.class < 0 || pb.class >= len(transferBufPools) {
		return
	}
	transferBufPools[pb.class].Put(pb)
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

// maxTransferPerfScratch bounds the performative size decoded via *scratch so
// a pathological Transfer performative never permanently inflates the per-conn
// scratch buffer.
const maxTransferPerfScratch = 4096

// ReadFrameReuse reads one frame from r, reusing *scratch for small control
// frames when scratch is non-nil. Decoded Transfer.Payload slices never alias
// *scratch, so callers may retain them across subsequent reads (or transfer/
// release pooled Transfer buffers via Frame.TakePooled / Frame.Release).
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
	ext := int(doff)*4 - HeaderSize
	bodyLen := n - ext
	if bodyLen == 0 {
		if _, err := io.CopyN(io.Discard, r, int64(n)); err != nil {
			return Frame{}, err
		}
		return f, nil
	}

	// Fast path for AMQP Transfer frames larger than controlScratchLimit:
	// peek the performative prefix to decode list8 (0xc0) and list32 (0xd0)
	// Transfer performatives in scratch, then read the payload directly into a
	// pooled buffer (released via Frame.Release or transferred via
	// Frame.TakePooled).
	if scratch != nil && n > controlScratchLimit && f.Type == TypeAMQP && ext == 0 {
		var pfx [8]byte
		if _, err := io.ReadFull(r, pfx[:5]); err != nil {
			return Frame{}, err
		}
		readLen := 5
		perfLen := 0
		// 0x00 (described) 0x53 (smallulong) codeTransfer (0x14)
		if pfx[0] == 0x00 && pfx[1] == 0x53 && pfx[2] == codeTransfer {
			switch pfx[3] {
			case 0xc0: // list8: <uint8 size>
				if pfx[4] >= 1 {
					perfLen = 5 + int(pfx[4])
				}
			case 0xd0: // list32: <uint32 size>
				if _, err := io.ReadFull(r, pfx[5:8]); err != nil {
					return Frame{}, err
				}
				readLen = 8
				listSize := binary.BigEndian.Uint32(pfx[4:8])
				if listSize >= 4 && uint64(listSize) <= uint64(bodyLen-8) {
					perfLen = 8 + int(listSize)
				}
			}
		}
		if perfLen > 0 && perfLen <= bodyLen && perfLen <= maxTransferPerfScratch {
			if cap(*scratch) < perfLen {
				*scratch = make([]byte, max(controlScratchLimit, perfLen))
			}
			perf := (*scratch)[:perfLen]
			copy(perf[:readLen], pfx[:readLen])
			if perfLen > readLen {
				if _, err := io.ReadFull(r, perf[readLen:]); err != nil {
					return Frame{}, err
				}
			}
			b, err := Decode(perf)
			if err != nil {
				return Frame{}, fmt.Errorf("amqp: decoding frame on channel %d: %w", f.Channel, err)
			}
			t, ok := b.(*Transfer)
			if !ok {
				return Frame{}, fmt.Errorf("amqp: decoding frame on channel %d: unexpected %T", f.Channel, b)
			}
			payloadLen := bodyLen - perfLen
			if t.More || t.DeliveryID == nil {
				// Multi-frame transfer: handleTransfer copies t.Payload into an
				// assembly buffer before defer f.Release() runs.
				if !detachDeliveryState(t.State) {
					owned := make([]byte, perfLen)
					copy(owned, perf)
					b, err = Decode(owned)
					if err != nil {
						return Frame{}, fmt.Errorf("amqp: decoding frame on channel %d: %w", f.Channel, err)
					}
					t = b.(*Transfer)
				} else {
					t.DeliveryTag = cloneBytes(t.DeliveryTag)
				}
				if payloadLen > 0 {
					pbuf, pb := getTransferBuf(payloadLen)
					if _, err := io.ReadFull(r, pbuf); err != nil {
						putTransferBuf(pb)
						return Frame{}, err
					}
					t.Payload = pbuf[:payloadLen:payloadLen]
					f.pooled = pb
				}
				f.Body = t
				return f, nil
			}
			// Single-frame transfer: when t.State == nil, pack DeliveryTag and
			// Payload into one pooled buffer (detached via Frame.TakePooled).
			if t.State == nil {
				tagLen := len(t.DeliveryTag)
				total := tagLen + payloadLen
				if total > 0 {
					owned, pb := getTransferBuf(total)
					if tagLen > 0 {
						copy(owned[:tagLen], t.DeliveryTag)
						t.DeliveryTag = owned[:tagLen:tagLen]
					} else {
						t.DeliveryTag = nil
					}
					if payloadLen > 0 {
						if _, err := io.ReadFull(r, owned[tagLen:total]); err != nil {
							putTransferBuf(pb)
							return Frame{}, err
						}
						t.Payload = owned[tagLen:total:total]
					}
					f.pooled = pb
				} else {
					t.DeliveryTag = nil
				}
			} else {
				if !detachDeliveryState(t.State) {
					owned := make([]byte, perfLen)
					copy(owned, perf)
					b, err = Decode(owned)
					if err != nil {
						return Frame{}, fmt.Errorf("amqp: decoding frame on channel %d: %w", f.Channel, err)
					}
					t = b.(*Transfer)
				} else {
					t.DeliveryTag = cloneBytes(t.DeliveryTag)
				}
				if payloadLen > 0 {
					p := make([]byte, payloadLen)
					if _, err := io.ReadFull(r, p); err != nil {
						return Frame{}, err
					}
					t.Payload = p
				}
			}
			f.Body = t
			return f, nil
		}
		// Non-Transfer or non-fast-path large frame: read remaining bytes into exact buffer.
		buf := make([]byte, n)
		copy(buf[:readLen], pfx[:readLen])
		if _, err := io.ReadFull(r, buf[readLen:]); err != nil {
			return Frame{}, err
		}
		b, err := Decode(buf)
		if err != nil {
			return Frame{}, fmt.Errorf("amqp: decoding frame on channel %d: %w", f.Channel, err)
		}
		f.Body = b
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
	body := buf[ext:]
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
			if !detachDeliveryState(v.State) {
				needsCopy = true
			} else {
				v.Payload = cloneBytes(v.Payload)
				v.DeliveryTag = cloneBytes(v.DeliveryTag)
			}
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
	return WriteEncodedFrame2(w, typ, channel, perf, payload, nil)
}

// WriteEncodedFrame2 writes a frame with pre-encoded performative bytes
// followed by two payload pieces (payload, then tail) directly to w without
// copying either slice.
func WriteEncodedFrame2(w io.Writer, typ uint8, channel uint16, perf, payload, tail []byte) error {
	size := HeaderSize + len(perf) + len(payload) + len(tail)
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
	if len(tail) > 0 {
		if _, err := w.Write(tail); err != nil {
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
