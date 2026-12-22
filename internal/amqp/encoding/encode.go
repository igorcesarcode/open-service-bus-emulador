package encoding

import (
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"slices"
	"time"
	"unicode/utf8"
)

// Marshal encodes v using the most compact AMQP encoding for its type.
func Marshal(v any) ([]byte, error) {
	var w Writer
	if err := w.Write(v); err != nil {
		return nil, err
	}
	return w.Bytes(), nil
}

// Writer accumulates AMQP-encoded values.
// The zero value is an empty writer ready to use.
type Writer struct {
	buf []byte
}

// NewWriter returns a Writer appending to buf.
func NewWriter(buf []byte) Writer { return Writer{buf: buf} }

// Bytes returns the encoded data. The slice aliases the writer's buffer.
func (w *Writer) Bytes() []byte { return w.buf }

// Len returns the number of encoded bytes.
func (w *Writer) Len() int { return len(w.buf) }

// Reset discards all encoded data while keeping the allocated buffer.
func (w *Writer) Reset() { w.buf = w.buf[:0] }

// SetBuf replaces the writer's underlying buffer.
func (w *Writer) SetBuf(buf []byte) { w.buf = buf }

// Grow ensures capacity for at least n additional bytes.
func (w *Writer) Grow(n int) { w.buf = slices.Grow(w.buf, n) }

// WriteRaw appends already encoded bytes.
func (w *Writer) WriteRaw(b []byte) { w.buf = append(w.buf, b...) }

// CompoundMark records the start offset of an in-place AMQP list, map, or array.
type CompoundMark struct {
	start int
}

// WriteDescriptorCode writes a numeric AMQP descriptor prefix (0x00 + compact ulong).
func (w *Writer) WriteDescriptorCode(code uint64) {
	w.buf = append(w.buf, codeDescribed)
	w.WriteUint64(code)
}

// WriteNull appends an AMQP null.
func (w *Writer) WriteNull() { w.buf = append(w.buf, codeNull) }

// WriteBool appends a compact AMQP boolean.
func (w *Writer) WriteBool(v bool) {
	if v {
		w.buf = append(w.buf, codeBoolTrue)
	} else {
		w.buf = append(w.buf, codeBoolFalse)
	}
}

// WriteUbyte appends an AMQP ubyte.
func (w *Writer) WriteUbyte(v uint8) { w.buf = append(w.buf, codeUbyte, v) }

// WriteUshort appends an AMQP ushort.
func (w *Writer) WriteUshort(v uint16) {
	w.buf = append(w.buf, codeUshort)
	w.buf = binary.BigEndian.AppendUint16(w.buf, v)
}

// WriteUint32 appends a compact AMQP uint.
func (w *Writer) WriteUint32(v uint32) {
	switch {
	case v == 0:
		w.buf = append(w.buf, codeUint0)
	case v <= math.MaxUint8:
		w.buf = append(w.buf, codeSmallUint, byte(v))
	default:
		w.buf = append(w.buf, codeUint)
		w.buf = binary.BigEndian.AppendUint32(w.buf, v)
	}
}

// WriteUint64 appends a compact AMQP ulong.
func (w *Writer) WriteUint64(v uint64) {
	switch {
	case v == 0:
		w.buf = append(w.buf, codeUlong0)
	case v <= math.MaxUint8:
		w.buf = append(w.buf, codeSmallUlong, byte(v))
	default:
		w.buf = append(w.buf, codeUlong)
		w.buf = binary.BigEndian.AppendUint64(w.buf, v)
	}
}

// WriteInt32 appends a compact AMQP int.
func (w *Writer) WriteInt32(v int32) {
	if v >= math.MinInt8 && v <= math.MaxInt8 {
		w.buf = append(w.buf, codeSmallInt, byte(int8(v)))
		return
	}
	w.buf = append(w.buf, codeInt)
	w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(v))
}

// WriteInt64 appends a compact AMQP long.
func (w *Writer) WriteInt64(v int64) {
	if v >= math.MinInt8 && v <= math.MaxInt8 {
		w.buf = append(w.buf, codeSmallLong, byte(int8(v)))
		return
	}
	w.buf = append(w.buf, codeLong)
	w.buf = binary.BigEndian.AppendUint64(w.buf, uint64(v))
}

// WriteTimestamp appends an AMQP timestamp (UTC Unix milliseconds).
func (w *Writer) WriteTimestamp(t time.Time) {
	w.buf = append(w.buf, codeTimestamp)
	w.buf = binary.BigEndian.AppendUint64(w.buf, uint64(t.UnixMilli()))
}

// WriteUUID appends an AMQP UUID.
func (w *Writer) WriteUUID(u UUID) {
	w.buf = append(w.buf, codeUUID)
	w.buf = append(w.buf, u[:]...)
}

// WriteBinary appends an AMQP binary value.
func (w *Writer) WriteBinary(b []byte) {
	w.writeVariable(codeVbin8, codeVbin32, b)
}

// WriteString appends an AMQP UTF-8 string without copying it to []byte.
func (w *Writer) WriteString(s string) error {
	if !utf8.ValidString(s) {
		return fmt.Errorf("amqp encoding: string is not valid UTF-8")
	}
	w.writeStringVariable(codeStr8, codeStr32, s)
	return nil
}

// WriteSymbol appends an AMQP symbol without copying it to []byte.
func (w *Writer) WriteSymbol(s Symbol) {
	w.writeStringVariable(codeSym8, codeSym32, string(s))
}

// WriteSymbols appends a homogeneous AMQP array of symbols in place.
func (w *Writer) WriteSymbols(ss []Symbol) {
	if len(ss) == 0 {
		w.buf = append(w.buf, codeArray8, 2, 0, codeNull)
		return
	}
	maxLen := 0
	for _, s := range ss {
		if len(s) > maxLen {
			maxLen = len(s)
		}
	}
	m := w.beginCompound()
	if maxLen <= math.MaxUint8 {
		w.buf = append(w.buf, codeSym8)
		for _, s := range ss {
			w.buf = append(w.buf, byte(len(s)))
			w.buf = append(w.buf, s...)
		}
	} else {
		w.buf = append(w.buf, codeSym32)
		for _, s := range ss {
			w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(len(s)))
			w.buf = append(w.buf, s...)
		}
	}
	w.endCompound(m, codeArray8, codeArray32, len(ss))
}

// BeginList starts an in-place AMQP list. Pair with EndList.
func (w *Writer) BeginList() CompoundMark {
	return w.beginCompound()
}

// EndList finalizes a list started with BeginList, patching its compact or
// 32-bit header in place with zero secondary allocations.
func (w *Writer) EndList(m CompoundMark, count int) {
	if count == 0 {
		w.buf[m.start] = codeList0
		w.buf = w.buf[:m.start+1]
		return
	}
	w.endCompound(m, codeList8, codeList32, count)
}

// BeginMap starts an in-place AMQP map. Pair with EndMap.
func (w *Writer) BeginMap() CompoundMark {
	return w.beginCompound()
}

// EndMap finalizes a map started with BeginMap, where entries is the number
// of key/value pairs written.
func (w *Writer) EndMap(m CompoundMark, entries int) {
	w.endCompound(m, codeMap8, codeMap32, 2*entries)
}

// WriteMap encodes m in place.
func (w *Writer) WriteMap(m Map) error {
	mark := w.BeginMap()
	for _, e := range m {
		if err := w.Write(e.Key); err != nil {
			return err
		}
		if err := w.Write(e.Value); err != nil {
			return err
		}
	}
	w.EndMap(mark, len(m))
	return nil
}

func (w *Writer) beginCompound() CompoundMark {
	start := len(w.buf)
	w.buf = append(w.buf, 0, 0, 0)
	return CompoundMark{start: start}
}

// endCompound writes the 8-bit header in place if count and size fit, or
// shifts the body right by 6 bytes to install the 32-bit header.
func (w *Writer) endCompound(m CompoundMark, code8, code32 byte, count int) {
	bodyStart := m.start + 3
	bodyLen := len(w.buf) - bodyStart
	if count <= math.MaxUint8 && bodyLen+1 <= math.MaxUint8 {
		w.buf[m.start] = code8
		w.buf[m.start+1] = byte(bodyLen + 1)
		w.buf[m.start+2] = byte(count)
		return
	}
	w.buf = append(w.buf, 0, 0, 0, 0, 0, 0)
	copy(w.buf[m.start+9:], w.buf[bodyStart:bodyStart+bodyLen])
	w.buf[m.start] = code32
	binary.BigEndian.PutUint32(w.buf[m.start+1:], uint32(bodyLen+4))
	binary.BigEndian.PutUint32(w.buf[m.start+5:], uint32(count))
}

// Write appends the encoding of v.
func (w *Writer) Write(v any) error {
	switch v := v.(type) {
	case nil:
		w.buf = append(w.buf, codeNull)
	case bool:
		w.WriteBool(v)
	case uint8:
		w.buf = append(w.buf, codeUbyte, v)
	case uint16:
		w.WriteUshort(v)
	case uint32:
		w.WriteUint32(v)
	case uint64:
		w.WriteUint64(v)
	case uint:
		w.WriteUint64(uint64(v))
	case int8:
		w.buf = append(w.buf, codeByte, byte(v))
	case int16:
		w.buf = append(w.buf, codeShort)
		w.buf = binary.BigEndian.AppendUint16(w.buf, uint16(v))
	case int32:
		w.WriteInt32(v)
	case int64:
		w.WriteInt64(v)
	case int:
		w.WriteInt64(int64(v))
	case float32:
		w.buf = append(w.buf, codeFloat)
		w.buf = binary.BigEndian.AppendUint32(w.buf, math.Float32bits(v))
	case float64:
		w.buf = append(w.buf, codeDouble)
		w.buf = binary.BigEndian.AppendUint64(w.buf, math.Float64bits(v))
	case Decimal32:
		w.buf = append(w.buf, codeDecimal32)
		w.buf = append(w.buf, v[:]...)
	case Decimal64:
		w.buf = append(w.buf, codeDecimal64)
		w.buf = append(w.buf, v[:]...)
	case Decimal128:
		w.buf = append(w.buf, codeDecimal128)
		w.buf = append(w.buf, v[:]...)
	case Char:
		w.buf = append(w.buf, codeChar)
		w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(v))
	case time.Time:
		w.WriteTimestamp(v)
	case UUID:
		w.WriteUUID(v)
	case []byte:
		w.writeVariable(codeVbin8, codeVbin32, v)
	case string:
		return w.WriteString(v)
	case Symbol:
		w.WriteSymbol(v)
	case []any:
		return w.writeList(v)
	case Map:
		return w.WriteMap(v)
	case Array:
		return w.writeArray(v)
	case []Symbol:
		w.WriteSymbols(v)
	case Described:
		w.buf = append(w.buf, codeDescribed)
		if err := w.Write(v.Descriptor); err != nil {
			return err
		}
		return w.Write(v.Value)
	case *Described:
		if v == nil {
			w.buf = append(w.buf, codeNull)
			return nil
		}
		return w.Write(*v)
	case Marshaler:
		return v.MarshalAMQP(w)
	default:
		return fmt.Errorf("amqp encoding: unsupported type %T", v)
	}
	return nil
}

// Marshaler is implemented by types that encode themselves, such as
// composite types with a fixed descriptor.
type Marshaler interface {
	MarshalAMQP(w *Writer) error
}

func (w *Writer) writeVariable(code8, code32 byte, b []byte) {
	if len(b) <= math.MaxUint8 {
		w.buf = append(w.buf, code8, byte(len(b)))
	} else {
		w.buf = append(w.buf, code32)
		w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(len(b)))
	}
	w.buf = append(w.buf, b...)
}

func (w *Writer) writeStringVariable(code8, code32 byte, s string) {
	if len(s) <= math.MaxUint8 {
		w.buf = append(w.buf, code8, byte(len(s)))
	} else {
		w.buf = append(w.buf, code32)
		w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(len(s)))
	}
	w.buf = append(w.buf, s...)
}

// writeList encodes elems as an AMQP list in place.
func (w *Writer) writeList(elems []any) error {
	if len(elems) == 0 {
		w.buf = append(w.buf, codeList0)
		return nil
	}
	mark := w.BeginList()
	for _, e := range elems {
		if err := w.Write(e); err != nil {
			return err
		}
	}
	w.EndList(mark, len(elems))
	return nil
}

// writeArray encodes a homogeneous array in place. The element constructor
// is derived from the first element; an empty array uses the null constructor.
func (w *Writer) writeArray(a Array) error {
	mark := w.beginCompound()
	if len(a) == 0 {
		w.buf = append(w.buf, codeNull)
	} else {
		code, err := arrayConstructor(a)
		if err != nil {
			return err
		}
		w.buf = append(w.buf, code)
		for _, e := range a {
			if err := w.writeArrayElement(code, e); err != nil {
				return err
			}
		}
	}
	w.endCompound(mark, codeArray8, codeArray32, len(a))
	return nil
}

// arrayConstructor picks one fixed-width constructor that can hold every
// element of a. Variable-width types use the 8-bit form when all elements
// fit, and the 32-bit form otherwise.
func arrayConstructor(a Array) (byte, error) {
	first := a[0]
	firstType := reflect.TypeOf(first)
	for _, e := range a[1:] {
		if reflect.TypeOf(e) != firstType {
			return 0, fmt.Errorf("amqp encoding: array mixes %T and %T", first, e)
		}
	}
	maxLen := 0
	for _, e := range a {
		switch e := e.(type) {
		case []byte:
			maxLen = max(maxLen, len(e))
		case string:
			maxLen = max(maxLen, len(e))
		case Symbol:
			maxLen = max(maxLen, len(e))
		}
	}
	pick := func(code8, code32 byte) byte {
		if maxLen <= math.MaxUint8 {
			return code8
		}
		return code32
	}
	switch first.(type) {
	case bool:
		return codeBool, nil
	case uint8:
		return codeUbyte, nil
	case uint16:
		return codeUshort, nil
	case uint32:
		return codeUint, nil
	case uint64, uint:
		return codeUlong, nil
	case int8:
		return codeByte, nil
	case int16:
		return codeShort, nil
	case int32:
		return codeInt, nil
	case int64, int:
		return codeLong, nil
	case float32:
		return codeFloat, nil
	case float64:
		return codeDouble, nil
	case Char:
		return codeChar, nil
	case time.Time:
		return codeTimestamp, nil
	case UUID:
		return codeUUID, nil
	case []byte:
		return pick(codeVbin8, codeVbin32), nil
	case string:
		return pick(codeStr8, codeStr32), nil
	case Symbol:
		return pick(codeSym8, codeSym32), nil
	case []any:
		return codeList32, nil
	case Map:
		return codeMap32, nil
	default:
		return 0, fmt.Errorf("amqp encoding: unsupported array element type %T", first)
	}
}

// writeArrayElement writes e without its constructor, using the given code.
func (w *Writer) writeArrayElement(code byte, e any) error {
	switch code {
	case codeBool:
		if e.(bool) {
			w.buf = append(w.buf, 1)
		} else {
			w.buf = append(w.buf, 0)
		}
		return nil
	case codeUbyte:
		w.buf = append(w.buf, e.(uint8))
		return nil
	case codeByte:
		w.buf = append(w.buf, byte(e.(int8)))
		return nil
	case codeUshort:
		w.buf = binary.BigEndian.AppendUint16(w.buf, e.(uint16))
		return nil
	case codeShort:
		w.buf = binary.BigEndian.AppendUint16(w.buf, uint16(e.(int16)))
		return nil
	case codeUint:
		w.buf = binary.BigEndian.AppendUint32(w.buf, e.(uint32))
		return nil
	case codeUlong:
		switch e := e.(type) {
		case uint64:
			w.buf = binary.BigEndian.AppendUint64(w.buf, e)
		case uint:
			w.buf = binary.BigEndian.AppendUint64(w.buf, uint64(e))
		}
		return nil
	case codeInt:
		w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(e.(int32)))
		return nil
	case codeLong:
		switch e := e.(type) {
		case int64:
			w.buf = binary.BigEndian.AppendUint64(w.buf, uint64(e))
		case int:
			w.buf = binary.BigEndian.AppendUint64(w.buf, uint64(e))
		}
		return nil
	case codeFloat:
		w.buf = binary.BigEndian.AppendUint32(w.buf, math.Float32bits(e.(float32)))
		return nil
	case codeDouble:
		w.buf = binary.BigEndian.AppendUint64(w.buf, math.Float64bits(e.(float64)))
		return nil
	case codeChar:
		w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(e.(Char)))
		return nil
	case codeTimestamp:
		w.buf = binary.BigEndian.AppendUint64(w.buf, uint64(e.(time.Time).UnixMilli()))
		return nil
	case codeUUID:
		u := e.(UUID)
		w.buf = append(w.buf, u[:]...)
		return nil
	case codeVbin8:
		b := e.([]byte)
		w.buf = append(w.buf, byte(len(b)))
		w.buf = append(w.buf, b...)
		return nil
	case codeStr8:
		s := e.(string)
		if !utf8.ValidString(s) {
			return fmt.Errorf("amqp encoding: string is not valid UTF-8")
		}
		w.buf = append(w.buf, byte(len(s)))
		w.buf = append(w.buf, s...)
		return nil
	case codeSym8:
		s := e.(Symbol)
		w.buf = append(w.buf, byte(len(s)))
		w.buf = append(w.buf, s...)
		return nil
	case codeVbin32:
		b := e.([]byte)
		w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(len(b)))
		w.buf = append(w.buf, b...)
		return nil
	case codeStr32:
		s := e.(string)
		if !utf8.ValidString(s) {
			return fmt.Errorf("amqp encoding: string is not valid UTF-8")
		}
		w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(len(s)))
		w.buf = append(w.buf, s...)
		return nil
	case codeSym32:
		s := e.(Symbol)
		w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(len(s)))
		w.buf = append(w.buf, s...)
		return nil
	case codeList32:
		elems := e.([]any)
		hdr := len(w.buf)
		w.buf = append(w.buf, 0, 0, 0, 0, 0, 0, 0, 0)
		for _, x := range elems {
			if err := w.Write(x); err != nil {
				return err
			}
		}
		bodyLen := len(w.buf) - (hdr + 8)
		binary.BigEndian.PutUint32(w.buf[hdr:], uint32(bodyLen+4))
		binary.BigEndian.PutUint32(w.buf[hdr+4:], uint32(len(elems)))
		return nil
	case codeMap32:
		m := e.(Map)
		hdr := len(w.buf)
		w.buf = append(w.buf, 0, 0, 0, 0, 0, 0, 0, 0)
		for _, x := range m {
			if err := w.Write(x.Key); err != nil {
				return err
			}
			if err := w.Write(x.Value); err != nil {
				return err
			}
		}
		bodyLen := len(w.buf) - (hdr + 8)
		binary.BigEndian.PutUint32(w.buf[hdr:], uint32(bodyLen+4))
		binary.BigEndian.PutUint32(w.buf[hdr+4:], uint32(2*len(m)))
		return nil
	}
	return fmt.Errorf("amqp encoding: unsupported array element code 0x%02x", code)
}
