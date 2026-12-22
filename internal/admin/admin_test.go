package admin

import (
	"context"
	"crypto/tls"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/auth"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/broker"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/filter"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/store"
)

func newTestHandler(t *testing.T, authMode auth.Mode) (*Handler, *broker.Broker, *auth.Authority) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, store.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	b, err := broker.New(ctx, st, broker.Options{Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	var a *auth.Authority
	if authMode != "" {
		a, err = auth.New(ctx, st, auth.Options{Mode: authMode})
		if err != nil {
			t.Fatal(err)
		}
	}
	h := NewHandler(b, slog.New(slog.DiscardHandler))
	h.Auth = a
	return h, b, a
}

func doReq(h http.Handler, method, target, body string, headers map[string]string, withTLS bool) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	if withTLS {
		req.TLS = &tls.ConnectionState{}
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestXSDValueAndNilRoundTrip(t *testing.T) {
	values := filter.Values{
		"small_i64": int64(42),
		"big_pos":   int64(math.MaxInt32) + 1,
		"big_neg":   int64(math.MinInt32) - 1,
		"u32_small": uint32(math.MaxInt32),
		"u32_big":   uint32(math.MaxInt32) + 1,
		"u64_big":   uint64(1) << 40,
		"u64_huge":  uint64(math.MaxInt64) + 100,
		"empty":     nil,
		"label":     "ok",
	}
	var w xmlWriter
	writeRule(&w, broker.Rule{
		Name: "r1",
		Filter: broker.RuleFilter{
			Kind:       broker.FilterSQL,
			SQL:        "a = @small_i64",
			Parameters: values,
		},
	})
	xmlStr := w.b.String()
	for _, want := range []string{
		`<Key>small_i64</Key><Value i:type="d6p1:int"`,
		`<Key>big_pos</Key><Value i:type="d6p1:long"`,
		`<Key>big_neg</Key><Value i:type="d6p1:long"`,
		`<Key>u32_small</Key><Value i:type="d6p1:int"`,
		`<Key>u32_big</Key><Value i:type="d6p1:long"`,
		`<Key>u64_big</Key><Value i:type="d6p1:long"`,
		`<Key>u64_huge</Key><Value i:type="d6p1:double"`,
		`<Key>empty</Key><Value i:nil="true"/>`,
	} {
		if !strings.Contains(xmlStr, want) {
			t.Errorf("writeRule XML missing %q:\n%s", want, xmlStr)
		}
	}

	// Verify the written XML decodes back preserving long values and nil.
	entryXML := `<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">` + xmlStr + `</content></entry>`
	entry, err := decodeEntry(strings.NewReader(entryXML))
	if err != nil {
		t.Fatalf("decodeEntry error: %v", err)
	}
	rule, err := entry.Content.Rule.rule("r1")
	if err != nil {
		t.Fatalf("rule() error: %v", err)
	}
	if v, ok := rule.Filter.Parameters["empty"]; !ok || v != nil {
		t.Errorf("round-tripped nil param = (%v, %v), want (nil, true)", v, ok)
	}
	if got := rule.Filter.Parameters["big_pos"]; got != int64(math.MaxInt32)+1 {
		t.Errorf("round-tripped big_pos = %v (%T), want %d", got, got, int64(math.MaxInt32)+1)
	}
	if got := rule.Filter.Parameters["big_neg"]; got != int64(math.MinInt32)-1 {
		t.Errorf("round-tripped big_neg = %v (%T), want %d", got, got, int64(math.MinInt32)-1)
	}
}

func TestCountDetailsIncludesDeferredInActive(t *testing.T) {
	h, b, _ := newTestHandler(t, "")
	ctx := context.Background()
	if _, err := b.CreateQueue(ctx, "q", broker.DefaultProperties(broker.KindQueue)); err != nil {
		t.Fatal(err)
	}
	payload, err := frames.MarshalMessage(&frames.Message{Data: [][]byte{[]byte("hi")}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Send(ctx, "q", []broker.IncomingMessage{
		{MessageID: "m1", Payload: payload},
		{MessageID: "m2", Payload: payload},
		{MessageID: "m3", Payload: payload},
		{MessageID: "m4", Payload: payload, ScheduledEnqueueTime: time.Now().Add(time.Hour)},
	}); err != nil {
		t.Fatal(err)
	}
	addr, err := b.Resolve("q")
	if err != nil {
		t.Fatal(err)
	}
	ds, err := b.Receive(ctx, addr, 2, broker.PeekLock)
	if err != nil || len(ds) != 2 {
		t.Fatalf("Receive = %d, %v", len(ds), err)
	}
	// Defer 1, dead-letter 1 -> 1 active + 1 deferred + 1 dead-letter + 1 scheduled = 4 total.
	if err := b.Defer(ctx, addr, ds[0].LockToken, nil); err != nil {
		t.Fatal(err)
	}
	if err := b.DeadLetter(ctx, addr, ds[1].LockToken, "r", "d", nil); err != nil {
		t.Fatal(err)
	}

	rec := doReq(h, http.MethodGet, "http://127.0.0.1:5672/q?api-version=2024-05", "", nil, false)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /q = %d: %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{
		"<MessageCount>4</MessageCount>",
		"<d2p1:ActiveMessageCount>2</d2p1:ActiveMessageCount>",
		"<d2p1:DeadLetterMessageCount>1</d2p1:DeadLetterMessageCount>",
		"<d2p1:ScheduledMessageCount>1</d2p1:ScheduledMessageCount>",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("GET /q missing %q:\n%s", want, body)
		}
	}
}

func TestRequestSchemeAndPaginationLinks(t *testing.T) {
	h, b, _ := newTestHandler(t, "")
	ctx := context.Background()
	for _, name := range []string{"q1", "q2", "q3"} {
		if _, err := b.CreateQueue(ctx, name, broker.DefaultProperties(broker.KindQueue)); err != nil {
			t.Fatal(err)
		}
	}

	httpRec := doReq(h, http.MethodGet, "http://127.0.0.1:5672/$Resources/Queues?$top=1&api-version=2024-05", "", nil, false)
	if httpRec.Code != http.StatusOK {
		t.Fatalf("HTTP list = %d: %s", httpRec.Code, httpRec.Body.String())
	}
	if !strings.Contains(httpRec.Body.String(), `<link rel="next" href="http://127.0.0.1:5672/$Resources/Queues?api-version=2024-05&amp;$skip=1&amp;$top=1"/>`) {
		t.Errorf("plain HTTP response did not use http:// next link:\n%s", httpRec.Body.String())
	}

	httpsRec := doReq(h, http.MethodGet, "https://127.0.0.1:5672/$Resources/Queues?$top=1&api-version=2024-05", "", nil, true)
	if httpsRec.Code != http.StatusOK {
		t.Fatalf("HTTPS list = %d: %s", httpsRec.Code, httpsRec.Body.String())
	}
	if !strings.Contains(httpsRec.Body.String(), `<link rel="next" href="https://127.0.0.1:5672/$Resources/Queues?api-version=2024-05&amp;$skip=1&amp;$top=1"/>`) {
		t.Errorf("HTTPS response did not use https:// next link:\n%s", httpsRec.Body.String())
	}

	fwdRec := doReq(h, http.MethodGet, "http://proxy.local/$Resources/Queues?$top=1&api-version=2024-05", "", map[string]string{
		"X-Forwarded-Proto": "https, http",
	}, false)
	if !strings.Contains(fwdRec.Body.String(), `<id>https://proxy.local/$Resources/Queues?api-version=2024-05</id>`) {
		t.Errorf("X-Forwarded-Proto https was not honored:\n%s", fwdRec.Body.String())
	}
}

func TestNamespaceInfoAndTrailingSlashes(t *testing.T) {
	h, b, _ := newTestHandler(t, "")
	ctx := context.Background()
	if _, err := b.CreateQueue(ctx, "q1", broker.DefaultProperties(broker.KindQueue)); err != nil {
		t.Fatal(err)
	}
	if _, err := b.CreateTopic(ctx, "t1", broker.DefaultProperties(broker.KindTopic)); err != nil {
		t.Fatal(err)
	}

	// Default fallback uses host without port.
	rec := doReq(h, http.MethodGet, "http://127.0.0.1:5672/$namespaceinfo?api-version=2024-05", "", nil, false)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<Name>127.0.0.1</Name>") {
		t.Errorf("fallback $namespaceinfo = %d %s", rec.Code, rec.Body.String())
	}

	// Configured Namespace name takes precedence over r.Host.
	h.Namespace = "orders-ns"
	for _, path := range []string{"/$namespaceinfo?api-version=2024-05", "/$namespaceinfo/?api-version=2024-05"} {
		rec = doReq(h, http.MethodGet, "http://127.0.0.1:5672"+path, "", nil, false)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "<Name>orders-ns</Name>") {
			t.Errorf("GET %s = %d %s", path, rec.Code, rec.Body.String())
		}
	}

	// Trailing slashes on $Resources/Queues/ and $Resources/Topics/.
	for _, tc := range []struct{ path, want string }{
		{"/$Resources/Queues/?api-version=2024-05", "<title type=\"text\">q1</title>"},
		{"/$Resources/Topics/?api-version=2024-05", "<title type=\"text\">t1</title>"},
	} {
		rec = doReq(h, http.MethodGet, "http://127.0.0.1:5672"+tc.path, "", nil, false)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), tc.want) {
			t.Errorf("GET %s = %d, want %q in:\n%s", tc.path, rec.Code, tc.want, rec.Body.String())
		}
	}
}

func TestAuthScopePreservesRulesInEntityName(t *testing.T) {
	cases := map[string]string{
		"/$Resources/Queues":                            "",
		"/$namespaceinfo":                               "",
		"/orders":                                       "orders",
		"/foo/rules":                                    "foo/rules",
		"/foo/rules-engine":                             "foo/rules-engine",
		"/events/Subscriptions":                         "events",
		"/events/Subscriptions/audit":                   "events/subscriptions/audit",
		"/events/Subscriptions/audit/Rules":             "events/subscriptions/audit",
		"/events/Subscriptions/audit/Rules/my-rule":     "events/subscriptions/audit",
		"/my/topic/Subscriptions/audit/Rules/my-rule":   "my/topic/subscriptions/audit",
	}
	for in, want := range cases {
		if got := authScope(in); got != want {
			t.Errorf("authScope(%q) = %q, want %q", in, got, want)
		}
	}

	// End-to-end check: a policy scoped specifically to "foo/rules" can GET /foo/rules.
	h, b, a := newTestHandler(t, auth.ModeSAS)
	ctx := context.Background()
	if _, err := b.CreateQueue(ctx, "foo/rules", broker.DefaultProperties(broker.KindQueue)); err != nil {
		t.Fatal(err)
	}
	if err := a.SavePolicy(ctx, auth.Policy{Scope: "foo/rules", Name: "mgr", Rights: auth.Manage, PrimaryKey: "k"}); err != nil {
		t.Fatal(err)
	}
	tok := auth.SASToken("http://127.0.0.1:5672/foo/rules", "mgr", "k", time.Now().Add(time.Hour))
	rec := doReq(h, http.MethodGet, "http://127.0.0.1:5672/foo/rules?api-version=2024-05", "", map[string]string{"Authorization": tok}, false)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /foo/rules with foo/rules policy = %d: %s", rec.Code, rec.Body.String())
	}
}

func TestSupplementaryAuthorizationForForwarding(t *testing.T) {
	h, b, a := newTestHandler(t, auth.ModeSAS)
	ctx := context.Background()
	for _, name := range []string{"dst", "dlqdst"} {
		if _, err := b.CreateQueue(ctx, name, broker.DefaultProperties(broker.KindQueue)); err != nil {
			t.Fatal(err)
		}
	}
	exp := time.Now().Add(time.Hour)
	for _, p := range []auth.Policy{
		{Scope: "src", Name: "src-mgr", Rights: auth.Manage, PrimaryKey: "src-k"},
		{Scope: "dst", Name: "dst-send", Rights: auth.Send, PrimaryKey: "dst-k"},
		{Scope: "dst", Name: "dst-listen", Rights: auth.Listen, PrimaryKey: "dst-listen-k"},
		{Scope: "dlqdst", Name: "dlq-send", Rights: auth.Send, PrimaryKey: "dlq-k"},
	} {
		if err := a.SavePolicy(ctx, p); err != nil {
			t.Fatal(err)
		}
	}

	srcAuth := auth.SASToken("http://127.0.0.1:5672/src", "src-mgr", "src-k", exp)
	dstSendAuth := auth.SASToken("dst", "dst-send", "dst-k", exp)
	dstListenAuth := auth.SASToken("dst", "dst-listen", "dst-listen-k", exp)
	dlqSendAuth := auth.SASToken("sb://127.0.0.1:5672/dlqdst", "dlq-send", "dlq-k", exp)
	rootAuth := auth.SASToken("http://127.0.0.1:5672/src2", auth.RootPolicyName, auth.RootKey, exp)
	rootJSSupp := auth.SASToken("127.0.0.1:5672", auth.RootPolicyName, auth.RootKey, exp)

	queueBody := func(fwd, dlqFwd string) string {
		var sb strings.Builder
		sb.WriteString(`<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml"><QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">`)
		if fwd != "" {
			sb.WriteString(`<ForwardTo>` + fwd + `</ForwardTo>`)
		}
		if dlqFwd != "" {
			sb.WriteString(`<ForwardDeadLetteredMessagesTo>` + dlqFwd + `</ForwardDeadLetteredMessagesTo>`)
		}
		sb.WriteString(`</QueueDescription></content></entry>`)
		return sb.String()
	}

	// 1. Entity-scoped Manage without supplementary auth -> 401.
	rec := doReq(h, http.MethodPut, "http://127.0.0.1:5672/src?api-version=2024-05", queueBody("dst", ""), map[string]string{
		"Authorization": srcAuth,
	}, false)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("PUT ForwardTo without supplementary auth = %d, want 401: %s", rec.Code, rec.Body.String())
	}

	// 2. Listen-only supplementary auth -> 401.
	rec = doReq(h, http.MethodPut, "http://127.0.0.1:5672/src?api-version=2024-05", queueBody("dst", ""), map[string]string{
		"Authorization":           srcAuth,
		headerSupplementaryAuth:   dstListenAuth,
	}, false)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("PUT ForwardTo with Listen supplementary auth = %d, want 401: %s", rec.Code, rec.Body.String())
	}

	// 3. Invalid supplementary auth -> 401.
	rec = doReq(h, http.MethodPut, "http://127.0.0.1:5672/src?api-version=2024-05", queueBody("dst", ""), map[string]string{
		"Authorization":         srcAuth,
		headerSupplementaryAuth: "SharedAccessSignature bogus",
	}, false)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("PUT ForwardTo with invalid supplementary auth = %d, want 401", rec.Code)
	}

	// 4. Valid ForwardTo supplementary auth, missing DLQ supplementary auth -> 401.
	rec = doReq(h, http.MethodPut, "http://127.0.0.1:5672/src?api-version=2024-05", queueBody("dst", "sb://127.0.0.1:5672/dlqdst"), map[string]string{
		"Authorization":         srcAuth,
		headerSupplementaryAuth: dstSendAuth,
	}, false)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("PUT ForwardDeadLetteredMessagesTo without DLQ supplementary auth = %d, want 401", rec.Code)
	}

	// 5. Valid supplementary auth for BOTH ForwardTo and ForwardDeadLetteredMessagesTo -> 201.
	rec = doReq(h, http.MethodPut, "http://127.0.0.1:5672/src?api-version=2024-05", queueBody("dst", "sb://127.0.0.1:5672/dlqdst"), map[string]string{
		"Authorization":            srcAuth,
		headerSupplementaryAuth:    dstSendAuth,
		headerDLQSupplementaryAuth: dlqSendAuth,
	}, false)
	if rec.Code != http.StatusCreated {
		t.Fatalf("PUT with valid supplementary auth = %d, want 201: %s", rec.Code, rec.Body.String())
	}

	// 6. Namespace root auth with JS-style host:port supplementary auth -> 201.
	rec = doReq(h, http.MethodPut, "http://127.0.0.1:5672/src2?api-version=2024-05", queueBody("sb://127.0.0.1:5672/dst", ""), map[string]string{
		"Authorization":         rootAuth,
		headerSupplementaryAuth: rootJSSupp,
	}, false)
	if rec.Code != http.StatusCreated {
		t.Fatalf("PUT with JS host:port supplementary auth = %d, want 201: %s", rec.Code, rec.Body.String())
	}

	// 7. Namespace root auth without supplementary header -> 201 (primary covers target).
	rootNS := auth.SASToken("http://127.0.0.1:5672/", auth.RootPolicyName, auth.RootKey, exp)
	rec = doReq(h, http.MethodPut, "http://127.0.0.1:5672/src3?api-version=2024-05", queueBody("dst", ""), map[string]string{
		"Authorization": rootNS,
	}, false)
	if rec.Code != http.StatusCreated {
		t.Fatalf("PUT with namespace root auth = %d, want 201: %s", rec.Code, rec.Body.String())
	}

	// Check stored ForwardTo matches verbatim.
	e, err := b.Entity("src")
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff([2]string{"dst", "sb://127.0.0.1:5672/dlqdst"}, [2]string{e.Properties.ForwardTo, e.Properties.ForwardDeadLetteredMessagesTo}); diff != "" {
		t.Errorf("stored forward targets (-want +got):\n%s", diff)
	}
}

func TestNamespaceInfoIPv6Host(t *testing.T) {
	h, _, _ := newTestHandler(t, auth.ModeNone)
	h.Namespace = "" // exercise fallback to req.r.Host

	for _, tc := range []struct {
		host string
		want string
	}{
		{"[::1]:5672", "<Name>::1</Name>"},
		{"[::1]", "<Name>::1</Name>"},
		{"localhost:5672", "<Name>localhost</Name>"},
	} {
		req := httptest.NewRequest(http.MethodGet, "http://"+tc.host+"/$namespaceinfo?api-version=2024-05", nil)
		req.Host = tc.host
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), tc.want) {
			t.Errorf("Host=%q: status=%d body=%s (want %s)", tc.host, rec.Code, rec.Body.String(), tc.want)
		}
	}
}
