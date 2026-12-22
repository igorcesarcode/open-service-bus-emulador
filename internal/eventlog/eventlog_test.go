package eventlog

import (
	"bytes"
	"strings"
	"testing"
)

func TestEventLogFormattingAndInjectionSanitization(t *testing.T) {
	var buf bytes.Buffer
	log := New(&buf)

	log.Info("send", "entity", "orders", "seq", 12, "id", "abc-1", "bytes", 42)
	line := buf.String()
	if strings.Count(line, "\n") != 1 {
		t.Fatalf("expected 1 line, got %q", line)
	}
	if !strings.Contains(line, "send         orders seq=12 id=abc-1 bytes=42\n") {
		t.Errorf("unexpected normal log line: %q", line)
	}

	// Client-supplied metadata containing newlines, CR, ANSI escapes, DEL, and
	// Unicode line separators must be quoted so they can never forge log lines.
	buf.Reset()
	log.Info("dead-letter",
		"entity", "orders\nforged",
		"id", "m1\r\n12:00:00.000 send fake",
		"session", "s\x1b[31mred\x7f",
		"reason", "bad\u2028line\u2029sep",
		"empty", "",
	)
	out := buf.String()
	if strings.Count(out, "\n") != 1 {
		t.Fatalf("log injection created multiple lines: %q", out)
	}
	if strings.ContainsAny(strings.TrimSuffix(out, "\n"), "\r\n\x1b\x7f") {
		t.Errorf("raw control characters leaked into log line: %q", out)
	}
	if strings.Contains(out, "\u2028") || strings.Contains(out, "\u2029") {
		t.Errorf("raw unicode line separator leaked into log line: %q", out)
	}
	for _, want := range []string{`id="m1\r\n12:00:00.000 send fake"`, `empty=""`, `"orders\nforged"`} {
		if !strings.Contains(out, want) {
			t.Errorf("log line missing %s: %q", want, out)
		}
	}
}
