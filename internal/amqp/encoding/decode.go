package encoding

import (
	"encoding/binary"
	"fmt"
	"math"
	"time"
	"unicode/utf8"
)

// Unmarshal decodes a single value that must span all of data.
func Unmarshal(data []byte) (any, error) {
	r := Reader{buf: data}
	v, err := r.Read()
	if err != nil {
		return nil, err
	}
	if r.Len() != 0 {
		return nil, r.errorf("%d trailing bytes", r.Len())
	}
	return v, nil
}

// maxDecodeDepth bounds recursive decoding of described types, lists, maps, and
// arrays so crafted payloads cannot trigger a stack overflow.
const maxDecodeDepth = 64

// Reader decodes consecutive AMQP values from a byte slice.
// Decoded []byte values alias the input.
type Reader struct {
	buf   []byte
	off   int
	depth int
}

// NewReader returns a Reader that decodes data.
func NewReader(data []byte) *Reader {
	return &Reader{buf: data}
}

// Len returns the number of unread bytes.
func (r *Reader) Len() int { return len(r.buf) - r.off }

// Offset returns the number of bytes consumed so far.
func (r *Reader) Offset() int { return r.off }

// Remaining returns the unread bytes without consuming them.
func (r *Reader) Remaining() []byte { return r.buf[r.off:] }

func (r *Reader) errorf(format string, args ...any) error {
	return &Error{Offset: r.off, Msg: fmt.Sprintf(format, args...)}
}

func (r *Reader) next(n int) ([]byte, error) {
	if n < 0 || r.Len() < n {
		return nil, r.errorf("need %d bytes, have %d", n, r.Len())
	}
	b := r.buf[r.off : r.off+n]
	r.off += n
	return b, nil
}

func (r *Reader) byte() (byte, error) {
	if r.off >= len(r.buf) {
		return 0, r.errorf("need 1 bytes, have 0")
	}
	b := r.buf[r.off]
	r.off++
	return b, nil
}

func (r *Reader) uint32() (uint32, error) {
	b, err := r.next(4)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(b), nil
}

// Skip advances past one complete AMQP value (including described, variable,
// and compound values) without allocating or decoding its contents.
func (r *Reader) Skip() error {
	code, err := r.byte()
	if err != nil {
		return err
	}
	if code == codeDescribed {
		if r.depth >= maxDecodeDepth {
			return r.errorf("maximum nesting depth %d exceeded", maxDecodeDepth)
		}
		r.depth++
		err = r.Skip()
		if err == nil {
			err = r.Skip()
		}
		r.depth--
		return err
	}
	return r.skipValue(code)
}

func (r *Reader) skipValue(code byte) error {
	switch code {
	case codeNull, codeBoolTrue, codeBoolFalse, codeUint0, codeUlong0, codeList0:
		return nil
	case codeUbyte, codeByte, codeSmallUint, codeSmallUlong, codeSmallInt, codeSmallLong, codeBool:
		_, err := r.next(1)
		return err
	case codeUshort, codeShort:
		_, err := r.next(2)
		return err
	case codeUint, codeInt, codeFloat, codeChar, codeDecimal32:
		_, err := r.next(4)
		return err
	case codeUlong, codeLong, codeDouble, codeTimestamp, codeDecimal64:
		_, err := r.next(8)
		return err
	case codeDecimal128, codeUUID:
		_, err := r.next(16)
		return err
	case codeVbin8, codeStr8, codeSym8:
		n, err := r.byte()
		if err != nil {
			return err
		}
		_, err = r.next(int(n))
		return err
	case codeVbin32, codeStr32, codeSym32:
		n, err := r.uint32()
		if err != nil {
			return err
		}
		_, err = r.next(int(n))
		return err
	case codeList8, codeMap8, codeArray8:
		s, err := r.byte()
		if err != nil {
			return err
		}
		if s < 1 {
			return r.errorf("compound size %d too small", s)
		}
		_, err = r.next(int(s))
		return err
	case codeList32, codeMap32, codeArray32:
		s, err := r.uint32()
		if err != nil {
			return err
		}
		if s < 4 {
			return r.errorf("compound size %d too small", s)
		}
		_, err = r.next(int(s))
		return err
	}
	return r.errorf("unknown format code 0x%02x", code)
}

// ReadDescriptor reads the 0x00 described-type constructor and its descriptor,
// returning either a numeric ulong code (isSym == false) or a symbolic
// descriptor (isSym == true), without boxing into any.
func (r *Reader) ReadDescriptor() (code uint64, sym Symbol, isSym bool, err error) {
	c, err := r.byte()
	if err != nil {
		return 0, "", false, err
	}
	if c != codeDescribed {
		return 0, "", false, r.errorf("expected described type (0x00), got 0x%02x", c)
	}
	dc, err := r.byte()
	if err != nil {
		return 0, "", false, err
	}
	switch dc {
	case codeUlong0:
		return 0, "", false, nil
	case codeSmallUlong:
		b, err := r.byte()
		return uint64(b), "", false, err
	case codeUlong:
		b, err := r.next(8)
		if err != nil {
			return 0, "", false, err
		}
		return binary.BigEndian.Uint64(b), "", false, nil
	case codeSym8:
		n, err := r.byte()
		if err != nil {
			return 0, "", false, err
		}
		b, err := r.next(int(n))
		if err != nil {
			return 0, "", false, err
		}
		return 0, Symbol(b), true, nil
	case codeSym32:
		n, err := r.uint32()
		if err != nil {
			return 0, "", false, err
		}
		b, err := r.next(int(n))
		if err != nil {
			return 0, "", false, err
		}
		return 0, Symbol(b), true, nil
	default:
		return 0, "", false, r.errorf("unexpected descriptor format code 0x%02x", dc)
	}
}

// ReadListHeader reads a list constructor and returns a sub-Reader bounded
// to the list's elements along with the element count.
func (r *Reader) ReadListHeader() (Reader, int, error) {
	code, err := r.byte()
	if err != nil {
		return Reader{}, 0, err
	}
	switch code {
	case codeList0:
		return Reader{}, 0, nil
	case codeList8, codeList32:
		size, count, err := r.compoundHeader(code == codeList8, true)
		if err != nil {
			return Reader{}, 0, err
		}
		sub, err := r.sub(size)
		return sub, count, err
	default:
		return Reader{}, 0, r.errorf("expected list, got format code 0x%02x", code)
	}
}

// ReadMapSection reads a map section body, accepting AMQP null as an empty
// Map (as AMQP 1.0 section definitions allow).
func (r *Reader) ReadMapSection() (Map, error) {
	code, err := r.byte()
	if err != nil {
		return nil, err
	}
	switch code {
	case codeNull:
		return Map{}, nil
	case codeMap8, codeMap32:
		size, count, err := r.compoundHeader(code == codeMap8, true)
		if err != nil {
			return nil, err
		}
		return r.readMap(size, count)
	default:
		return nil, r.errorf("expected map or null, got format code 0x%02x", code)
	}
}

// ReadMapSectionInto reads a map section body into dst[:0], reusing dst's
// backing array when its capacity suffices. AMQP null returns dst[:0].
func (r *Reader) ReadMapSectionInto(dst Map) (Map, error) {
	code, err := r.byte()
	if err != nil {
		return nil, err
	}
	switch code {
	case codeNull:
		return dst[:0], nil
	case codeMap8, codeMap32:
		size, count, err := r.compoundHeader(code == codeMap8, true)
		if err != nil {
			return nil, err
		}
		return r.readMapInto(dst[:0], size, count)
	default:
		return nil, r.errorf("expected map or null, got format code 0x%02x", code)
	}
}

// ReadOptionalMap reads an optional map field, returning nil for AMQP null.
func (r *Reader) ReadOptionalMap() (Map, error) {
	code, err := r.byte()
	if err != nil {
		return nil, err
	}
	switch code {
	case codeNull:
		return nil, nil
	case codeMap8, codeMap32:
		size, count, err := r.compoundHeader(code == codeMap8, true)
		if err != nil {
			return nil, err
		}
		return r.readMap(size, count)
	default:
		return nil, r.errorf("expected map or null, got format code 0x%02x", code)
	}
}

// ReadBinary reads a binary value directly without boxing.
func (r *Reader) ReadBinary() ([]byte, error) {
	code, err := r.byte()
	if err != nil {
		return nil, err
	}
	switch code {
	case codeVbin8:
		n, err := r.byte()
		if err != nil {
			return nil, err
		}
		return r.next(int(n))
	case codeVbin32:
		n, err := r.uint32()
		if err != nil {
			return nil, err
		}
		return r.next(int(n))
	default:
		return nil, r.errorf("expected binary, got format code 0x%02x", code)
	}
}

// PeekNull consumes an AMQP null byte and returns true if present.
func (r *Reader) PeekNull() bool {
	if r.off < len(r.buf) && r.buf[r.off] == codeNull {
		r.off++
		return true
	}
	return false
}

// ReadOptionalBool reads a boolean or null.
func (r *Reader) ReadOptionalBool() (bool, bool, error) {
	code, err := r.byte()
	if err != nil {
		return false, false, err
	}
	switch code {
	case codeNull:
		return false, false, nil
	case codeBoolTrue:
		return true, true, nil
	case codeBoolFalse:
		return false, true, nil
	case codeBool:
		b, err := r.byte()
		if err != nil {
			return false, false, err
		}
		if b == 0 {
			return false, true, nil
		}
		if b == 1 {
			return true, true, nil
		}
		return false, false, r.errorf("invalid boolean byte 0x%02x", b)
	default:
		return false, false, r.errorf("expected boolean, got format code 0x%02x", code)
	}
}

// ReadOptionalUint64 reads any unsigned integer or null.
func (r *Reader) ReadOptionalUint64() (uint64, bool, error) {
	code, err := r.byte()
	if err != nil {
		return 0, false, err
	}
	switch code {
	case codeNull:
		return 0, false, nil
	case codeUint0, codeUlong0:
		return 0, true, nil
	case codeUbyte, codeSmallUint, codeSmallUlong:
		b, err := r.byte()
		return uint64(b), true, err
	case codeUshort:
		b, err := r.next(2)
		if err != nil {
			return 0, false, err
		}
		return uint64(binary.BigEndian.Uint16(b)), true, nil
	case codeUint:
		v, err := r.uint32()
		return uint64(v), true, err
	case codeUlong:
		b, err := r.next(8)
		if err != nil {
			return 0, false, err
		}
		return binary.BigEndian.Uint64(b), true, nil
	default:
		return 0, false, r.errorf("expected unsigned integer, got format code 0x%02x", code)
	}
}

// ReadOptionalUint32 reads a uint (<= MaxUint32) or null.
func (r *Reader) ReadOptionalUint32() (uint32, bool, error) {
	v, ok, err := r.ReadOptionalUint64()
	if err != nil || !ok {
		return 0, ok, err
	}
	if v > math.MaxUint32 {
		return 0, false, r.errorf("unsigned integer %d exceeds uint32", v)
	}
	return uint32(v), true, nil
}

// ReadOptionalUint8 reads a ubyte (<= MaxUint8) or null.
func (r *Reader) ReadOptionalUint8() (uint8, bool, error) {
	v, ok, err := r.ReadOptionalUint64()
	if err != nil || !ok {
		return 0, ok, err
	}
	if v > math.MaxUint8 {
		return 0, false, r.errorf("unsigned integer %d exceeds uint8", v)
	}
	return uint8(v), true, nil
}

// ReadOptionalBinary reads binary or null.
func (r *Reader) ReadOptionalBinary() ([]byte, bool, error) {
	if r.PeekNull() {
		return nil, false, nil
	}
	b, err := r.ReadBinary()
	return b, err == nil, err
}

// ReadOptionalString reads a string, symbol, or null.
func (r *Reader) ReadOptionalString() (string, bool, error) {
	code, err := r.byte()
	if err != nil {
		return "", false, err
	}
	switch code {
	case codeNull:
		return "", false, nil
	case codeStr8:
		n, err := r.byte()
		if err != nil {
			return "", false, err
		}
		b, err := r.next(int(n))
		if err != nil {
			return "", false, err
		}
		if !utf8.Valid(b) {
			return "", false, r.errorf("string is not valid UTF-8")
		}
		return string(b), true, nil
	case codeStr32:
		n, err := r.uint32()
		if err != nil {
			return "", false, err
		}
		b, err := r.next(int(n))
		if err != nil {
			return "", false, err
		}
		if !utf8.Valid(b) {
			return "", false, r.errorf("string is not valid UTF-8")
		}
		return string(b), true, nil
	case codeSym8:
		n, err := r.byte()
		if err != nil {
			return "", false, err
		}
		b, err := r.next(int(n))
		if err != nil {
			return "", false, err
		}
		return string(b), true, nil
	case codeSym32:
		n, err := r.uint32()
		if err != nil {
			return "", false, err
		}
		b, err := r.next(int(n))
		if err != nil {
			return "", false, err
		}
		return string(b), true, nil
	default:
		return "", false, r.errorf("expected string, got format code 0x%02x", code)
	}
}

// ReadOptionalSymbol reads a symbol, string, or null.
func (r *Reader) ReadOptionalSymbol() (Symbol, bool, error) {
	s, ok, err := r.ReadOptionalString()
	return Symbol(s), ok, err
}

// ReadOptionalTimestamp reads a timestamp or null.
func (r *Reader) ReadOptionalTimestamp() (time.Time, bool, error) {
	code, err := r.byte()
	if err != nil {
		return time.Time{}, false, err
	}
	switch code {
	case codeNull:
		return time.Time{}, false, nil
	case codeTimestamp:
		b, err := r.next(8)
		if err != nil {
			return time.Time{}, false, err
		}
		return time.UnixMilli(int64(binary.BigEndian.Uint64(b))).UTC(), true, nil
	default:
		return time.Time{}, false, r.errorf("expected timestamp, got format code 0x%02x", code)
	}
}

// Read decodes the next value.
func (r *Reader) Read() (any, error) {
	code, err := r.byte()
	if err != nil {
		return nil, err
	}
	if code == codeDescribed {
		if r.depth >= maxDecodeDepth {
			return nil, r.errorf("maximum nesting depth %d exceeded", maxDecodeDepth)
		}
		r.depth++
		desc, err := r.Read()
		if err != nil {
			r.depth--
			return nil, err
		}
		val, err := r.Read()
		r.depth--
		if err != nil {
			return nil, err
		}
		return Described{Descriptor: desc, Value: val}, nil
	}
	return r.readValue(code)
}

// readValue decodes the value that follows the format code.
func (r *Reader) readValue(code byte) (any, error) {
	switch code {
	case codeNull:
		return nil, nil
	case codeBoolTrue:
		return true, nil
	case codeBoolFalse:
		return false, nil
	case codeBool:
		b, err := r.byte()
		if err != nil {
			return nil, err
		}
		switch b {
		case 0:
			return false, nil
		case 1:
			return true, nil
		}
		return nil, r.errorf("invalid boolean byte 0x%02x", b)
	case codeUint0:
		return uint32(0), nil
	case codeUlong0:
		return uint64(0), nil
	case codeList0:
		return []any{}, nil
	case codeUbyte:
		return r.byte()
	case codeByte:
		b, err := r.byte()
		return int8(b), err
	case codeSmallUint:
		b, err := r.byte()
		return uint32(b), err
	case codeSmallUlong:
		b, err := r.byte()
		return uint64(b), err
	case codeSmallInt:
		b, err := r.byte()
		return int32(int8(b)), err
	case codeSmallLong:
		b, err := r.byte()
		return int64(int8(b)), err
	case codeUshort:
		b, err := r.next(2)
		if err != nil {
			return nil, err
		}
		return binary.BigEndian.Uint16(b), nil
	case codeShort:
		b, err := r.next(2)
		if err != nil {
			return nil, err
		}
		return int16(binary.BigEndian.Uint16(b)), nil
	case codeUint:
		return r.uint32()
	case codeInt:
		v, err := r.uint32()
		return int32(v), err
	case codeFloat:
		v, err := r.uint32()
		return math.Float32frombits(v), err
	case codeChar:
		v, err := r.uint32()
		return Char(v), err
	case codeDecimal32:
		b, err := r.next(4)
		if err != nil {
			return nil, err
		}
		return Decimal32(b), nil
	case codeUlong, codeLong, codeDouble, codeTimestamp:
		b, err := r.next(8)
		if err != nil {
			return nil, err
		}
		v := binary.BigEndian.Uint64(b)
		switch code {
		case codeUlong:
			return v, nil
		case codeLong:
			return int64(v), nil
		case codeDouble:
			return math.Float64frombits(v), nil
		default:
			return time.UnixMilli(int64(v)).UTC(), nil
		}
	case codeDecimal64:
		b, err := r.next(8)
		if err != nil {
			return nil, err
		}
		return Decimal64(b), nil
	case codeDecimal128:
		b, err := r.next(16)
		if err != nil {
			return nil, err
		}
		return Decimal128(b), nil
	case codeUUID:
		b, err := r.next(16)
		if err != nil {
			return nil, err
		}
		return UUID(b), nil
	case codeVbin8, codeStr8, codeSym8:
		n, err := r.byte()
		if err != nil {
			return nil, err
		}
		return r.variable(code, int(n))
	case codeVbin32, codeStr32, codeSym32:
		n, err := r.uint32()
		if err != nil {
			return nil, err
		}
		return r.variable(code, int(n))
	case codeList8, codeList32:
		size, count, err := r.compoundHeader(code == codeList8, true)
		if err != nil {
			return nil, err
		}
		return r.readList(size, count)
	case codeMap8, codeMap32:
		size, count, err := r.compoundHeader(code == codeMap8, true)
		if err != nil {
			return nil, err
		}
		return r.readMap(size, count)
	case codeArray8, codeArray32:
		size, count, err := r.compoundHeader(code == codeArray8, false)
		if err != nil {
			return nil, err
		}
		return r.readArray(size, count)
	}
	return nil, r.errorf("unknown format code 0x%02x", code)
}

func (r *Reader) variable(code byte, n int) (any, error) {
	b, err := r.next(n)
	if err != nil {
		return nil, err
	}
	switch code {
	case codeVbin8, codeVbin32:
		return b, nil
	case codeStr8, codeStr32:
		if !utf8.Valid(b) {
			return nil, r.errorf("string is not valid UTF-8")
		}
		return string(b), nil
	default:
		return Symbol(b), nil
	}
}

// compoundHeader reads the size and count fields of a list, map or array.
// The returned size excludes the count field. When boundCount is set, the
// count is checked against the size, since every list or map element takes
// at least one byte.
func (r *Reader) compoundHeader(small, boundCount bool) (size, count int, err error) {
	if small {
		s, err := r.byte()
		if err != nil {
			return 0, 0, err
		}
		if s < 1 {
			return 0, 0, r.errorf("compound size %d too small", s)
		}
		c, err := r.byte()
		if err != nil {
			return 0, 0, err
		}
		size, count = int(s)-1, int(c)
	} else {
		s, err := r.uint32()
		if err != nil {
			return 0, 0, err
		}
		if s < 4 {
			return 0, 0, r.errorf("compound size %d too small", s)
		}
		c, err := r.uint32()
		if err != nil {
			return 0, 0, err
		}
		size, count = int(s)-4, int(c)
	}
	if size > r.Len() {
		return 0, 0, r.errorf("compound size %d exceeds %d remaining bytes", size, r.Len())
	}
	if boundCount && count > size {
		return 0, 0, r.errorf("compound count %d exceeds size %d", count, size)
	}
	return size, count, nil
}

// sub returns a value Reader over the next size bytes and advances past them.
func (r *Reader) sub(size int) (Reader, error) {
	if r.depth >= maxDecodeDepth {
		return Reader{}, r.errorf("maximum nesting depth %d exceeded", maxDecodeDepth)
	}
	b, err := r.next(size)
	if err != nil {
		return Reader{}, err
	}
	return Reader{buf: r.buf[:r.off], off: r.off - len(b), depth: r.depth + 1}, nil
}

func (r *Reader) readList(size, count int) ([]any, error) {
	s, err := r.sub(size)
	if err != nil {
		return nil, err
	}
	list := make([]any, 0, count)
	for range count {
		v, err := s.Read()
		if err != nil {
			return nil, err
		}
		list = append(list, v)
	}
	if s.Len() != 0 {
		return nil, s.errorf("%d unread bytes in list", s.Len())
	}
	return list, nil
}

func (r *Reader) readMap(size, count int) (Map, error) {
	return r.readMapInto(nil, size, count)
}

func (r *Reader) readMapInto(dst Map, size, count int) (Map, error) {
	if count%2 != 0 {
		return nil, r.errorf("map has odd element count %d", count)
	}
	s, err := r.sub(size)
	if err != nil {
		return nil, err
	}
	pairs := count / 2
	var m Map
	if dst != nil && cap(dst) >= pairs {
		m = dst[:0]
	} else {
		m = make(Map, 0, pairs)
	}
	for range pairs {
		k, err := s.Read()
		if err != nil {
			return nil, err
		}
		v, err := s.Read()
		if err != nil {
			return nil, err
		}
		m = append(m, MapEntry{Key: k, Value: v})
	}
	if s.Len() != 0 {
		return nil, s.errorf("%d unread bytes in map", s.Len())
	}
	return m, nil
}

func (r *Reader) readArray(size, count int) (Array, error) {
	s, err := r.sub(size)
	if err != nil {
		return nil, err
	}
	code, err := s.byte()
	if err != nil {
		return nil, err
	}
	var descriptor any
	described := code == codeDescribed
	if described {
		if descriptor, err = s.Read(); err != nil {
			return nil, err
		}
		if code, err = s.byte(); err != nil {
			return nil, err
		}
	}
	if zeroWidth(code) && count > maxZeroWidthArray || !zeroWidth(code) && count > s.Len() {
		return nil, s.errorf("array count %d exceeds size %d", count, size)
	}
	a := make(Array, 0, min(count, s.Len()+1))
	for range count {
		v, err := s.readValue(code)
		if err != nil {
			return nil, err
		}
		if described {
			v = Described{Descriptor: descriptor, Value: v}
		}
		a = append(a, v)
	}
	if s.Len() != 0 {
		return nil, s.errorf("%d unread bytes in array", s.Len())
	}
	return a, nil
}

// maxZeroWidthArray bounds arrays whose elements take no bytes, such as an
// array of nulls, so a tiny frame cannot request a huge allocation.
const maxZeroWidthArray = 1 << 16

func zeroWidth(code byte) bool {
	switch code {
	case codeNull, codeBoolTrue, codeBoolFalse, codeUint0, codeUlong0, codeList0:
		return true
	}
	return false
}
