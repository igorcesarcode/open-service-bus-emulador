package portal_test

import (
	"context"
	"encoding/json"
	"html"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/auth"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/broker"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/filter"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/message"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/portal"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/portal/views"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/store"
)

func newRecorderPortal(t *testing.T, custom func(*portal.Options)) (*broker.Broker, *portal.Handler) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, store.Memory)
	if err != nil {
		t.Fatal(err)
	}
	b, err := broker.New(ctx, st, broker.Options{})
	if err != nil {
		t.Fatal(err)
	}
	opts := portal.Options{
		Broker: b,
		Info: func() views.Info {
			return views.Info{
				Name:          "test-ns",
				Version:       "v9",
				ConnectionStr: "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true",
			}
		},
		Started:  time.Now().Add(-time.Minute),
		Location: time.UTC,
	}
	if custom != nil {
		custom(&opts)
	}
	h := portal.NewHandler(opts)
	t.Cleanup(func() {
		b.Close()
		st.Close()
	})
	return b, h
}

func doReq(h http.Handler, method, target string, form url.Values, hdr map[string]string) *httptest.ResponseRecorder {
	var body string
	if form != nil {
		body = form.Encode()
	}
	req := httptest.NewRequest(method, "http://localhost"+target, strings.NewReader(body))
	if form != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestSettingsRemoveEncryptionAndExportUTF8(t *testing.T) {
	// Export preview containing multi-byte UTF-8 right across byte 8000.
	bigUTF8 := strings.Repeat("a", 7999) + "é" + strings.Repeat("b", 20)
	b, h := newRecorderPortal(t, func(o *portal.Options) {
		o.Export = func(context.Context) ([]portal.ExportFile, error) {
			return []portal.ExportFile{{Name: "main.tf", Data: []byte(bigUTF8)}}, nil
		}
	})
	if err := b.SetEncryption(context.Background(), &broker.Encryption{KeyVaultKeyIDs: []string{"https://vault/keys/k1"}}); err != nil {
		t.Fatal(err)
	}

	rec := doReq(h, http.MethodGet, "/$portal/properties", nil, nil)
	body := rec.Body.String()
	if strings.Contains(body, `<input type="hidden" name="action" value="set-encryption"`) {
		t.Error("hidden action=set-encryption input must be removed so clear-encryption works")
	}
	wantContains(t, "encryption buttons", body, `name="action" value="set-encryption"`, `name="action" value="clear-encryption"`)

	rec = doReq(h, http.MethodPost, "/$portal/properties/action", url.Values{"action": {"clear-encryption"}}, hx(nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("clear-encryption status = %d", rec.Code)
	}
	if b.Meta().Encryption != nil {
		t.Errorf("encryption still set after clear-encryption: %+v", b.Meta().Encryption)
	}

	rec = doReq(h, http.MethodGet, "/$portal/export", nil, nil)
	if rec.Code != http.StatusOK || !utf8.ValidString(rec.Body.String()) {
		t.Errorf("export preview is not valid UTF-8 (status=%d)", rec.Code)
	}
}

func TestExplorerHardening(t *testing.T) {
	fixedNow := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	b, h := newRecorderPortal(t, func(o *portal.Options) {
		o.Now = func() time.Time { return fixedNow }
	})
	ctx := context.Background()
	b.CreateQueue(ctx, "q", broker.DefaultProperties(broker.KindQueue))

	// 1. Form must not have blocking onsubmit="return false", and layout has 422 HTMX config.
	rec := doReq(h, http.MethodGet, "/$portal/explorer?path=q", nil, nil)
	body := rec.Body.String()
	if strings.Contains(body, `onsubmit="return false"`) {
		t.Error("explorer form still has onsubmit=\"return false\"")
	}
	wantContains(t, "htmx-config 422", body, `name="htmx-config"`, `"422"`)

	// 2. Send interval int64 overflow must be rejected with 422 (never sleep!).
	rec = doReq(h, http.MethodPost, "/$portal/explorer/send", url.Values{
		"path": {"q"}, "contentType": {"text/plain"}, "body": {"x"}, "repeat": {"1000"}, "interval": {"10000000000"},
	}, hx(nil))
	if rec.Code != http.StatusUnprocessableEntity {
		t.Errorf("overflow interval status = %d, want 422", rec.Code)
	}

	// 3. Send 2 messages (batched), then ReceiveAndDelete must show updated 0 tab count and no broken empty lock checkboxes/detail links.
	rec = doReq(h, http.MethodPost, "/$portal/explorer/send", url.Values{
		"path": {"q"}, "contentType": {"text/plain"}, "body": {"hello"}, "repeat": {"2"}, "interval": {"0"},
	}, hx(nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("send status = %d %s", rec.Code, rec.Body.String())
	}
	rec = doReq(h, http.MethodPost, "/$portal/explorer/view", url.Values{
		"path": {"q"}, "mode": {"receive"}, "op": {"receive"}, "settle": {"delete"}, "count": {"10"},
	}, hx(nil))
	rdBody := rec.Body.String()
	wantContains(t, "receive-and-delete counts", rdBody, "Queue (0)", "Received and deleted 2 messages")
	if strings.Contains(rdBody, `name="token" value=""`) {
		t.Error("ReceiveAndDelete row rendered empty lock-token checkbox")
	}
	if strings.Contains(rdBody, `hx-get="/$portal/explorer/detail"`) {
		t.Error("ReceiveAndDelete row rendered clickable 404 detail link")
	}

	// 4. Same-millisecond purge deletes message enqueued at fixedNow.
	im, _ := (message.Spec{Body: "now"}).Build()
	b.Send(ctx, "q", []broker.IncomingMessage{im})
	// Align fixedNow with message's EnqueuedAt millisecond.
	addr, _ := b.Resolve("q")
	ds, _ := b.Peek(ctx, addr, 0, 1, "")
	fixedNow = ds[0].EnqueuedAt
	rec = doReq(h, http.MethodPost, "/$portal/explorer/purge", url.Values{"path": {"q"}}, hx(nil))
	wantContains(t, "same-ms purge", rec.Body.String(), "Purged 1 messages")

	// 5. explorerBody without seq returns 400.
	rec = doReq(h, http.MethodGet, "/$portal/explorer/body?path=q", nil, nil)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("explorerBody without seq = %d, want 400", rec.Code)
	}

	// 6. Expired held lock entries are filtered out and SettleBatch settles multiple tokens.
	for _, m := range []string{"a", "b"} {
		im, _ := (message.Spec{Body: m}).Build()
		b.Send(ctx, "q", []broker.IncomingMessage{im})
	}
	rec = doReq(h, http.MethodPost, "/$portal/explorer/view", url.Values{
		"path": {"q"}, "mode": {"receive"}, "op": {"receive"}, "count": {"2"},
	}, hx(nil))
	tokens := regexpAll(`name="token" value="([0-9a-f-]+)"`, rec.Body.String())
	if len(tokens) != 2 {
		t.Fatalf("expected 2 tokens, got %v", tokens)
	}
	// Fake an already-expired held value (lockedUntil = 1ms epoch < fixedNow).
	expiredHeld := "1:" + tokens[0] + ":1"
	rec = doReq(h, http.MethodGet, "/$portal/explorer/view?path=q&mode=receive&held="+url.QueryEscape(expiredHeld), nil, nil)
	if strings.Contains(rec.Body.String(), tokens[0]) {
		t.Errorf("expired held token %s was not filtered out", tokens[0])
	}
	// Batch settle both tokens in one call.
	rec = doReq(h, http.MethodPost, "/$portal/explorer/settle", url.Values{
		"path": {"q"}, "mode": {"receive"}, "action": {"complete"}, "token": tokens,
	}, hx(nil))
	wantContains(t, "batch complete", rec.Body.String(), "Complete: 2 messages", "Queue (0)")
}

func TestExplorerRequiresSessionSemantics(t *testing.T) {
	b, h := newRecorderPortal(t, nil)
	ctx := context.Background()
	p := broker.DefaultProperties(broker.KindQueue)
	p.RequiresSession = true
	b.CreateQueue(ctx, "sess", p)
	im, _ := (message.Spec{Body: "s1-msg", SessionID: "s1"}).Build()
	b.Send(ctx, "sess", []broker.IncomingMessage{im})

	// Missing sessionId is refused without touching the message.
	rec := doReq(h, http.MethodPost, "/$portal/explorer/view", url.Values{
		"path": {"sess"}, "mode": {"receive"}, "op": {"receive"},
	}, hx(nil))
	wantContains(t, "missing sessionId", rec.Body.String(), "require a session ID")
	if c, _ := b.Counts(ctx, "sess"); c.Active != 1 {
		t.Fatalf("message count = %d, want 1", c.Active)
	}

	// While an AMQP receiver holds the session, Explorer cannot steal it.
	addr, _ := b.Resolve("sess")
	lock, err := b.AcceptSession(ctx, addr, "s1")
	if err != nil {
		t.Fatal(err)
	}
	rec = doReq(h, http.MethodPost, "/$portal/explorer/view", url.Values{
		"path": {"sess"}, "mode": {"receive"}, "op": {"receive"}, "sessionId": {"s1"},
	}, hx(nil))
	wantContains(t, "locked session", rec.Body.String(), "locked by another receiver")
	b.ReleaseSession(ctx, lock)

	// Once released, ReceiveAndDelete with sessionId succeeds and releases session.
	rec = doReq(h, http.MethodPost, "/$portal/explorer/view", url.Values{
		"path": {"sess"}, "mode": {"receive"}, "op": {"receive"}, "settle": {"delete"}, "sessionId": {"s1"},
	}, hx(nil))
	wantContains(t, "session receive delete", rec.Body.String(), "Received and deleted 1 messages", "Queue (0)")
}

func TestLoginNilAuthAndRulesActionParamsAndAccessEntityPath(t *testing.T) {
	b, h := newRecorderPortal(t, nil)
	// POST /$portal/login with Auth == nil must not panic.
	rec := doReq(h, http.MethodPost, "/$portal/login", url.Values{"name": {"a"}, "key": {"b"}}, hx(nil))
	if rec.Code != http.StatusSeeOther {
		t.Errorf("login with nil Auth = %d, want 303", rec.Code)
	}

	// Rules edit preserves ActionParameters even when omitted from POST, and rules/test 422 renders HTML alert.
	ctx := context.Background()
	b.CreateTopic(ctx, "events", broker.DefaultProperties(broker.KindTopic))
	b.CreateSubscription(ctx, "events", "audit", broker.DefaultProperties(broker.KindSubscription))
	const sub = "events/subscriptions/audit"
	err := b.AddRule(ctx, sub, broker.Rule{
		Name:             "paramrule",
		Filter:           broker.RuleFilter{Kind: broker.FilterSQL, SQL: "1=1"},
		Action:           "SET tier = @t",
		ActionParameters: filter.Values{"t": "gold"},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Direct POST edit omitting actionParameters preserves existing ActionParameters.
	rec = doReq(h, http.MethodPost, "/$portal/rules/save", url.Values{
		"path": {sub}, "edit": {"1"}, "name": {"paramrule"}, "kind": {"Sql"}, "sql": {"quantity > 5"}, "action": {"SET tier = @t"},
	}, hx(nil))
	if rec.Code != http.StatusSeeOther {
		t.Fatalf("saveRule edit = %d %s", rec.Code, rec.Body.String())
	}
	rules, _ := b.Rules(sub)
	found := false
	for _, r := range rules {
		if r.Name == "paramrule" {
			found = true
			if r.ActionParameters["t"] != "gold" {
				t.Errorf("ActionParameters wiped: %+v", r.ActionParameters)
			}
		}
	}
	if !found {
		t.Fatal("paramrule not found")
	}

	// Bad sample on rules/test renders HTML alert with 422.
	rec = doReq(h, http.MethodPost, "/$portal/rules/test", url.Values{"path": {sub}, "sample": {"bad line"}}, hx(nil))
	if rec.Code != http.StatusUnprocessableEntity || !strings.Contains(rec.Body.String(), `role="alert"`) {
		t.Errorf("rules/test 422 = %d %s", rec.Code, rec.Body.String())
	}

	// Access policies: entity-scoped SAS connection string includes ;EntityPath=<scope> and valid JSON hx-vals.
	st, _ := store.Open(ctx, store.Memory)
	defer st.Close()
	a, _ := auth.New(ctx, st, auth.Options{Mode: auth.ModeSAS})
	a.SavePolicy(ctx, auth.Policy{Scope: "orders", Name: `weird"name`, Rights: auth.Send})
	_, ah := newRecorderPortal(t, func(o *portal.Options) { o.Auth = a })
	rec = doReq(ah, http.MethodGet, "/$portal/policies", nil, nil)
	polBody := rec.Body.String()
	// Logged-out redirects because Auth mode is SAS; let's test ModeNone so page renders directly.
	aNone, _ := auth.New(ctx, st, auth.Options{Mode: auth.ModeNone})
	_, ahNone := newRecorderPortal(t, func(o *portal.Options) { o.Auth = aNone })
	rec = doReq(ahNone, http.MethodGet, "/$portal/policies", nil, nil)
	polBody = rec.Body.String()
	wantContains(t, "entity path in connection string", polBody, ";EntityPath=orders")
	for _, val := range regexpAll(`hx-vals="([^"]+)"`, polBody) {
		var parsed map[string]any
		if err := json.Unmarshal([]byte(html.UnescapeString(val)), &parsed); err != nil {
			t.Errorf("hx-vals is not valid JSON: %q (%v)", val, err)
		}
	}
}

type fakeGeo struct {
	lastCfg portal.GeoReplicationConfig
}

func (f *fakeGeo) Namespaces() []string                                        { return []string{"ns"} }
func (f *fakeGeo) Current() string                                             { return "ns" }
func (f *fakeGeo) GeoDRAliases() []portal.GeoDRAlias                           { return nil }
func (f *fakeGeo) PairGeoDR(context.Context, string, string, string) error     { return nil }
func (f *fakeGeo) FailoverGeoDR(context.Context, string, bool) error           { return nil }
func (f *fakeGeo) BreakGeoDR(context.Context, string) error                    { return nil }
func (f *fakeGeo) DeleteGeoDRAlias(context.Context, string) error              { return nil }
func (f *fakeGeo) GeoReplication() portal.GeoReplicationInfo                   { return portal.GeoReplicationInfo{} }
func (f *fakeGeo) DisableGeoReplication() error                                { return nil }
func (f *fakeGeo) PromoteGeoReplication(context.Context, bool) error           { return nil }
func (f *fakeGeo) EnableGeoReplication(_ context.Context, cfg portal.GeoReplicationConfig) error {
	f.lastCfg = cfg
	return nil
}

func TestGeoAPIDelayMillisecondsAndValidation(t *testing.T) {
	geo := &fakeGeo{}
	_, h := newRecorderPortal(t, func(o *portal.Options) { o.Geo = geo })

	req := httptest.NewRequest(http.MethodPost, "http://localhost/$portal/api/geo-replication",
		strings.NewReader(`{"action":"enable","delayMilliseconds":250,"maxLagSeconds":30}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("api/geo-replication = %d %s", rec.Code, rec.Body.String())
	}
	if geo.lastCfg.Delay != 250*time.Millisecond || geo.lastCfg.MaxLag != 30*time.Second {
		t.Errorf("geo cfg = %+v, want delay=250ms maxLag=30s", geo.lastCfg)
	}

	// Negative delayMilliseconds is rejected.
	req = httptest.NewRequest(http.MethodPost, "http://localhost/$portal/api/geo-replication",
		strings.NewReader(`{"action":"enable","delayMilliseconds":-10}`))
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("negative delay status = %d, want 400", rec.Code)
	}
}

func TestEntityDeferredCountAndTimezone(t *testing.T) {
	loc := time.FixedZone("TEST", 3*3600)
	b, h := newRecorderPortal(t, func(o *portal.Options) { o.Location = loc })
	ctx := context.Background()
	b.CreateQueue(ctx, "q", broker.DefaultProperties(broker.KindQueue))
	im, _ := (message.Spec{Body: "m"}).Build()
	b.Send(ctx, "q", []broker.IncomingMessage{im})
	addr, _ := b.Resolve("q")
	ds, _ := b.Receive(ctx, addr, 1, broker.PeekLock)
	b.Defer(ctx, addr, ds[0].LockToken, nil)

	rec := doReq(h, http.MethodGet, "/$portal/entity?path=q", nil, nil)
	wantContains(t, "entity deferred and tz", rec.Body.String(), "Deferred", "TEST")

	// Subscription message count on topic page must include Deferred messages.
	b.CreateTopic(ctx, "ev", broker.DefaultProperties(broker.KindTopic))
	b.CreateSubscription(ctx, "ev", "s1", broker.DefaultProperties(broker.KindSubscription))
	b.Send(ctx, "ev", []broker.IncomingMessage{im})
	subAddr, _ := b.Resolve("ev/subscriptions/s1")
	sds, _ := b.Receive(ctx, subAddr, 1, broker.PeekLock)
	b.Defer(ctx, subAddr, sds[0].LockToken, nil)
	rec = doReq(h, http.MethodGet, "/$portal/entity/subscriptions?path=ev", nil, nil)
	wantContains(t, "sub deferred total", rec.Body.String(), `<td class="num">1</td>`)
}
