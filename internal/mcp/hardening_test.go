package mcp

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/auth"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/broker"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/export"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/message"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/server"
)

func newTestMCP(t *testing.T, opts server.Options) (*server.Server, *Server) {
	t.Helper()
	if opts.Export == nil {
		opts.Export = export.Files
	}
	srv, err := server.New(context.Background(), opts)
	if err != nil {
		t.Fatalf("server.New() error: %v", err)
	}
	t.Cleanup(func() { srv.Close() })
	m := New(Options{Emulator: srv, AllowData: true})
	return srv, m
}

func callToolJSON(t *testing.T, m *Server, name string, args map[string]any) (map[string]any, bool) {
	t.Helper()
	rawArgs, _ := json.Marshal(args)
	params, _ := json.Marshal(map[string]any{"name": name, "arguments": json.RawMessage(rawArgs)})
	reqBody, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": json.RawMessage(params)})
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/mcp", strings.NewReader(string(reqBody)))
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Result struct {
			IsError           bool            `json:"isError"`
			StructuredContent json.RawMessage `json:"structuredContent"`
			Content           []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
		Error *rpcError `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response: %v\n%s", err, rec.Body.String())
	}
	if resp.Error != nil {
		t.Fatalf("rpc error: %+v", resp.Error)
	}
	if resp.Result.IsError {
		msg := ""
		if len(resp.Result.Content) > 0 {
			msg = resp.Result.Content[0].Text
		}
		return map[string]any{"error": msg}, true
	}
	var out map[string]any
	if len(resp.Result.StructuredContent) > 0 {
		json.Unmarshal(resp.Result.StructuredContent, &out)
	}
	return out, false
}

func TestBodyViewUTF8Truncation(t *testing.T) {
	// Split right inside multi-byte UTF-8 runes when len(b) >= max + 4.
	for _, tc := range []struct {
		name     string
		body     []byte
		max      int
		wantEnc  string
		wantText string
	}{
		{"2-byte rune split", []byte("helloéworld12345"), 6, "utf8", "hello"},
		{"3-byte rune split", []byte("ab€cdefgh"), 4, "utf8", "ab"},
		{"4-byte rune split", []byte("x😀yz123456"), 3, "utf8", "x"},
		{"4-byte at start", []byte("😀abcdef"), 2, "utf8", ""},
		{"invalid binary stays base64", []byte{0xff, 0xfe, 0xfd, 0xfc, 0xfb, 0xfa}, 4, "base64", "//79/A=="},
		{"binary after ascii stays base64", []byte{'a', 'b', 'c', 0xff, 'd', 'e', 'f', 'g'}, 5, "base64", "YWJj/2Q="},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := bodyView(tc.body, tc.max)
			if got["encoding"] != tc.wantEnc || got["text"] != tc.wantText {
				t.Errorf("bodyView(%q, %d) = %v, want encoding=%q text=%q", tc.body, tc.max, got, tc.wantEnc, tc.wantText)
			}
		})
	}
}

func TestDurationArgAndPropsHardening(t *testing.T) {
	if got, err := durationArg("0", time.Hour); err != nil || got != 0 {
		t.Errorf("durationArg(0) = %v, %v; want 0, nil", got, err)
	}
	for _, bad := range []Duration{"200ms", "5m", "-1", "NaN", "Inf", "-Inf", "1e20"} {
		if got, err := durationArg(bad, time.Hour); err == nil {
			t.Errorf("durationArg(%q) = %v, want error", bad, got)
		}
	}
	for _, tc := range []struct {
		name string
		in   map[string]any
	}{
		{"int64 +2^63 overflow", map[string]any{"maxSizeInMegabytes": math.Ldexp(1, 63)}},
		{"int64 -2^64 overflow", map[string]any{"maxSizeInMegabytes": -math.Ldexp(1, 64)}},
		{"int64 NaN", map[string]any{"maxSizeInMegabytes": math.NaN()}},
		{"int64 Inf", map[string]any{"maxSizeInMegabytes": math.Inf(1)}},
		{"duration negative", map[string]any{"lockDuration": float64(-5)}},
		{"duration overflow", map[string]any{"lockDuration": float64(1e20)}},
		{"duration NaN", map[string]any{"lockDuration": math.NaN()}},
	} {
		p := broker.DefaultProperties(broker.KindQueue)
		if err := applyProps(&p, tc.in); err == nil {
			t.Errorf("%s: applyProps succeeded, want error", tc.name)
		}
	}
}

func TestWithSessionRejectsEmptyID(t *testing.T) {
	sessProps := broker.DefaultProperties(broker.KindQueue)
	sessProps.RequiresSession = true
	srv, m := newTestMCP(t, server.Options{
		Queues: []server.Queue{{Name: "sess", Properties: sessProps}},
	})
	ctx := context.Background()
	im, err := (message.Spec{Body: "hi", SessionID: "s1"}).Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Broker().Send(ctx, "sess", []broker.IncomingMessage{im}); err != nil {
		t.Fatal(err)
	}

	res, isErr := callToolJSON(t, m, "get_session_state", map[string]any{"path": "sess", "session_id": ""})
	if !isErr || !strings.Contains(res["error"].(string), "session_id") {
		t.Fatalf("get_session_state('') = %v (isErr=%v), want error", res, isErr)
	}

	// Ensure the live session s1 was not locked or disrupted.
	addr, _ := srv.Broker().Resolve("sess")
	lock, err := srv.Broker().AcceptSession(ctx, addr, "s1")
	if err != nil {
		t.Fatalf("AcceptSession(s1) failed after empty session_id call: %v", err)
	}
	srv.Broker().ReleaseSession(ctx, lock)
}

func TestGetNamespaceInfoHTTPConnectionString(t *testing.T) {
	srv, m := newTestMCP(t, server.Options{
		Addr:       "127.0.0.1:0",
		HTTPAddr:   "127.0.0.1:0",
		Namespace:  "primary",
		Namespaces: []server.NamespaceOptions{{Name: "orders"}},
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start() error: %v", err)
	}
	out, isErr := callToolJSON(t, m, "get_namespace_info", map[string]any{"namespace": "orders"})
	if isErr {
		t.Fatalf("get_namespace_info error: %v", out)
	}
	got, _ := out["httpConnectionString"].(string)
	if !strings.Contains(got, "orders.localhost:") {
		t.Errorf("httpConnectionString = %q, want orders.localhost:<port>", got)
	}
}

func TestOverviewDisabledTopicsAndTransferDLQ(t *testing.T) {
	disabledTopic := broker.DefaultProperties(broker.KindTopic)
	disabledTopic.Status = broker.StatusDisabled
	_, m := newTestMCP(t, server.Options{
		Topics: []server.Topic{{Name: "paused", Properties: disabledTopic}},
	})
	out, isErr := callToolJSON(t, m, "get_overview", nil)
	if isErr {
		t.Fatalf("get_overview error: %v", out)
	}
	notActive, _ := out["notActive"].([]any)
	if len(notActive) != 1 || !strings.Contains(notActive[0].(string), "paused") {
		t.Errorf("notActive = %v, want paused topic included", notActive)
	}
}

func TestSlashEntityResources(t *testing.T) {
	_, m := newTestMCP(t, server.Options{
		Namespace: "ns",
		Queues:    []server.Queue{{Name: "team/orders"}},
		Topics:    []server.Topic{{Name: "team/events", Subscriptions: []server.Subscription{{Name: "audit"}}}},
	})
	for _, uri := range []string{
		"osb://ns/queues/team/orders",
		"osb://ns/topics/team/events",
		"osb://ns/topics/team/events/subscriptions/audit",
	} {
		params, _ := json.Marshal(map[string]any{"uri": uri})
		body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "resources/read", "params": json.RawMessage(params)})
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/mcp", strings.NewReader(string(body)))
		rec := httptest.NewRecorder()
		m.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), `"error"`) {
			t.Errorf("readResource(%q) = %d %s", uri, rec.Code, rec.Body.String())
		}
	}
}

func TestProtocolBatchCapAndCanceledContext(t *testing.T) {
	_, m := newTestMCP(t, server.Options{})
	batch := make([]map[string]any, maxBatchSize+1)
	for i := range batch {
		batch[i] = map[string]any{"jsonrpc": "2.0", "id": i + 1, "method": "ping"}
	}
	raw, _ := json.Marshal(batch)
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/mcp", strings.NewReader(string(raw)))
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, req)
	if !strings.Contains(rec.Body.String(), "batch exceeds maximum") {
		t.Errorf("oversized batch = %s, want batch cap error", rec.Body.String())
	}

	// Canceled context must stop batch processing without returning replies.
	small, _ := json.Marshal([]map[string]any{{"jsonrpc": "2.0", "id": 1, "method": "ping"}})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req = httptest.NewRequest(http.MethodPost, "http://127.0.0.1/mcp", strings.NewReader(string(small))).WithContext(ctx)
	rec = httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, req)
	if rec.Body.Len() != 0 {
		t.Errorf("canceled batch produced body %q, want empty", rec.Body.String())
	}
}

func TestConfigValidationAndEmptyRuleTestAndSASAudit(t *testing.T) {
	srv, m := newTestMCP(t, server.Options{
		Auth:   auth.ModeSAS,
		Queues: []server.Queue{{Name: "q"}},
		Topics: []server.Topic{{Name: "t", Subscriptions: []server.Subscription{{Name: "s", Rules: []broker.Rule{}}}}},
	})

	// Unknown export format rejected.
	if res, isErr := callToolJSON(t, m, "export_config", map[string]any{"format": "yaml"}); !isErr || !strings.Contains(res["error"].(string), "unknown format") {
		t.Errorf("export_config(yaml) = %v (isErr=%v)", res, isErr)
	}
	// Ambiguous content + files rejected.
	if res, isErr := callToolJSON(t, m, "diff_config", map[string]any{
		"format":  "terraform",
		"content": `resource "azurerm_servicebus_queue" "a" { name = "a" }`,
		"files":   map[string]string{"main.tf": `resource "azurerm_servicebus_queue" "b" { name = "b" }`},
	}); !isErr || !strings.Contains(res["error"].(string), "not both") {
		t.Errorf("diff_config(content+files) = %v (isErr=%v)", res, isErr)
	}
	// test_rule with 0 rules returns [] (not null).
	out, isErr := callToolJSON(t, m, "test_rule", map[string]any{"path": "t/Subscriptions/s"})
	if isErr {
		t.Fatalf("test_rule error: %v", out)
	}
	raw, _ := json.Marshal(out)
	if !strings.Contains(string(raw), `"results":[]`) {
		t.Errorf("empty test_rule JSON = %s, want results:[]", raw)
	}
	// list_sessions rejects negative skip.
	if _, isErr := callToolJSON(t, m, "list_sessions", map[string]any{"path": "q", "skip": -1}); !isErr {
		t.Error("list_sessions(skip=-1) succeeded, want error")
	}
	// create_sas_policy and delete_sas_policy record activity log entries without keys.
	polOut, isErr := callToolJSON(t, m, "create_sas_policy", map[string]any{"name": "app", "rights": []string{"Send"}})
	if isErr {
		t.Fatalf("create_sas_policy error: %v", polOut)
	}
	if _, isErr := callToolJSON(t, m, "delete_sas_policy", map[string]any{"name": "app"}); isErr {
		t.Fatal("delete_sas_policy failed")
	}
	entries, err := srv.Broker().Activity(context.Background(), broker.ActivityQuery{Actor: Actor})
	if err != nil {
		t.Fatal(err)
	}
	ops := map[string]int{}
	for _, e := range entries {
		ops[e.Operation]++
		if pk, _ := polOut["primaryKey"].(string); pk != "" && strings.Contains(e.Detail, pk) {
			t.Error("policy primary key leaked into activity log")
		}
	}
	if ops["CreatePolicy"] == 0 || ops["DeletePolicy"] == 0 {
		t.Errorf("activity ops = %v, want CreatePolicy and DeletePolicy", ops)
	}
}

func TestRequeueDeadLettersBatch(t *testing.T) {
	srv, m := newTestMCP(t, server.Options{
		Queues: []server.Queue{{Name: "q"}},
	})
	ctx := context.Background()
	var batch []broker.IncomingMessage
	for _, body := range []string{"m1", "m2", "m3"} {
		im, err := (message.Spec{Body: body}).Build()
		if err != nil {
			t.Fatal(err)
		}
		batch = append(batch, im)
	}
	if _, err := srv.Broker().Send(ctx, "q", batch); err != nil {
		t.Fatal(err)
	}
	addr, _ := srv.Broker().Resolve("q")
	ds, err := srv.Broker().Receive(ctx, addr, 3, broker.PeekLock)
	if err != nil || len(ds) != 3 {
		t.Fatalf("Receive() = %d, %v", len(ds), err)
	}
	for _, d := range ds {
		if err := srv.Broker().DeadLetter(ctx, addr, d.LockToken, "bad", "desc", nil); err != nil {
			t.Fatal(err)
		}
	}

	out, isErr := callToolJSON(t, m, "requeue_dead_letters", map[string]any{"path": "q", "confirm": true})
	if isErr {
		t.Fatalf("requeue_dead_letters error: %v", out)
	}
	if got := int(out["moved"].(float64)); got != 3 {
		t.Errorf("moved = %d, want 3", got)
	}
	c, _ := srv.Broker().Counts(ctx, "q")
	if c.Active != 3 || c.DeadLetter != 0 {
		t.Errorf("counts = %+v, want active=3 dlq=0", c)
	}
}

func TestCreateQueueIfNotExistsConcurrent(t *testing.T) {
	_, m := newTestMCP(t, server.Options{})
	errs := make(chan bool, 8)
	for range 8 {
		go func() {
			_, isErr := callToolJSON(t, m, "create_queue", map[string]any{"name": "race-q", "if_not_exists": true})
			errs <- isErr
		}()
	}
	for range 8 {
		if <-errs {
			t.Error("concurrent create_queue(if_not_exists=true) returned error")
		}
	}
}
