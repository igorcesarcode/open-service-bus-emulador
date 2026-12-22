package encoding

import (
	"bytes"
	"strings"
	"testing"
)

func TestReaderMaxDepthProtectsAgainstStackOverflow(t *testing.T) {
	t.Run("described_chain_read_and_skip", func(t *testing.T) {
		// 200 consecutive 0x00 described-type constructors exceed maxDecodeDepth (64).
		raw := bytes.Repeat([]byte{codeDescribed}, 200)
		raw = append(raw, codeNull)

		if _, err := Unmarshal(raw); err == nil || !strings.Contains(err.Error(), "nesting depth") {
			t.Fatalf("Unmarshal(deep described) = %v, want nesting depth error", err)
		}
		r := NewReader(raw)
		if err := r.Skip(); err == nil || !strings.Contains(err.Error(), "nesting depth") {
			t.Fatalf("Skip(deep described) = %v, want nesting depth error", err)
		}
	})

	t.Run("nested_lists", func(t *testing.T) {
		// Build a 100-level nested list8: each level wraps the previous in 0xc0 <size> <count=1> <inner>.
		cur := []byte{codeList0}
		for range 100 {
			var w Writer
			pos := w.BeginList()
			w.WriteRaw(cur)
			w.EndList(pos, 1)
			cur = w.Bytes()
		}
		if _, err := Unmarshal(cur); err == nil || !strings.Contains(err.Error(), "nesting depth") {
			t.Fatalf("Unmarshal(nested lists) = %v, want nesting depth error", err)
		}
	})

	t.Run("nested_maps", func(t *testing.T) {
		cur := []byte{codeNull}
		for range 100 {
			var w Writer
			// Encode map32 with 1 pair: key=null, value=cur
			innerLen := 1 + len(cur)
			var hdr [9]byte
			hdr[0] = codeMap32
			size := uint32(4 + innerLen)
			hdr[1] = byte(size >> 24)
			hdr[2] = byte(size >> 16)
			hdr[3] = byte(size >> 8)
			hdr[4] = byte(size)
			hdr[8] = 2 // count = 2 (1 key/value pair)
			w.WriteRaw(hdr[:])
			w.WriteNull()
			w.WriteRaw(cur)
			cur = w.Bytes()
		}
		if _, err := Unmarshal(cur); err == nil || !strings.Contains(err.Error(), "nesting depth") {
			t.Fatalf("Unmarshal(nested maps) = %v, want nesting depth error", err)
		}
	})

	t.Run("within_limit_succeeds", func(t *testing.T) {
		cur := []byte{codeNull}
		for range 32 {
			var w Writer
			pos := w.BeginList()
			w.WriteRaw(cur)
			w.EndList(pos, 1)
			cur = w.Bytes()
		}
		if _, err := Unmarshal(cur); err != nil {
			t.Fatalf("Unmarshal(depth 32) error: %v", err)
		}
	})
}
