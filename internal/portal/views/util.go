package views

import (
	"encoding/json"
	"net/url"
	"unicode"
	"unicode/utf8"
)

func queryEscape(s string) string { return url.QueryEscape(s) }

// Capitalize uppercases the first rune of s.
func Capitalize(s string) string {
	if s == "" {
		return ""
	}
	r, sz := utf8.DecodeRuneInString(s)
	return string(unicode.ToUpper(r)) + s[sz:]
}

// hxVals encodes key/value pairs as a JSON object for HTMX hx-vals attributes.
func hxVals(kv ...any) string {
	m := make(map[string]any, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		m[kv[i].(string)] = kv[i+1]
	}
	b, _ := json.Marshal(m)
	return string(b)
}
