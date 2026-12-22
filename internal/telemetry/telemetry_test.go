package telemetry

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestParseSignals(t *testing.T) {
	got, err := ParseSignals("traces, Metrics")
	if err != nil || !got.Traces || !got.Metrics || got.Logs {
		t.Errorf("ParseSignals() = %+v, %v; want traces and metrics", got, err)
	}
	if _, err := ParseSignals("traces,spans"); err == nil {
		t.Error("ParseSignals() accepted an unknown signal")
	}
}

func TestOffDoesNothing(t *testing.T) {
	tel, err := Setup(context.Background(), Config{})
	if err != nil {
		t.Fatal(err)
	}
	if Enabled() {
		t.Error("Enabled() is true without an endpoint")
	}
	ctx, done := Operation(context.Background(), "broker.send")
	var opErr error
	done(&opErr)
	if SpanFromContext(ctx).SpanContext().IsValid() {
		t.Error("Operation started a span while telemetry is off")
	}
	if err := tel.Shutdown(context.Background()); err != nil {
		t.Errorf("Shutdown() error: %v", err)
	}
}

// recording installs an in-memory tracer and turns telemetry on for the test.
func recording(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	otel.SetTracerProvider(tp)
	enabled.Store(true)
	old := classifiers
	classifiers = []func(error) string{func(err error) string {
		if errors.Is(err, errUser) {
			return "user_error"
		}
		return ""
	}}
	t.Cleanup(func() {
		enabled.Store(false)
		classifiers = old
		tp.Shutdown(context.Background())
	})
	return rec
}

var errUser = errors.New("the caller was wrong")

func TestOperationSpans(t *testing.T) {
	rec := recording(t)

	_, done := Operation(context.Background(), "broker.send", Entity("orders"), attribute.Int("osb.count", 3))
	var err error
	done(&err)

	_, done = Operation(context.Background(), "broker.complete")
	err = errUser
	done(&err)

	_, done = Operation(context.Background(), "broker.receive")
	err = errors.New("disk is gone")
	done(&err)

	spans := rec.Ended()
	if len(spans) != 3 {
		t.Fatalf("%d spans ended, want 3", len(spans))
	}
	send := spans[0]
	if send.Name() != "broker.send" || send.Status().Code != codes.Unset {
		t.Errorf("send span = %q, status %v", send.Name(), send.Status())
	}
	if !slices.Contains(send.Attributes(), Entity("orders")) || !slices.Contains(send.Attributes(), attribute.String("osb.outcome", "ok")) {
		t.Errorf("send attributes = %v", send.Attributes())
	}
	// A mistake of the caller is an event, not an error status.
	if user := spans[1]; user.Status().Code != codes.Unset || len(user.Events()) != 1 || user.Events()[0].Name != "failed" {
		t.Errorf("user error span: status %v, events %v", user.Status(), user.Events())
	}
	if server := spans[2]; server.Status().Code != codes.Error {
		t.Errorf("server error span status = %v, want Error", server.Status())
	}
}

func TestExportsOverHTTP(t *testing.T) {
	var mu sync.Mutex
	paths := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths[r.URL.Path]++
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	tel, err := Setup(context.Background(), Config{
		Endpoint: srv.URL, Signals: Signals{Traces: true, Metrics: true, Logs: true},
		MetricInterval: time.Hour, ServiceName: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { enabled.Store(false) }()
	if !Enabled() {
		t.Fatal("Enabled() is false after Setup with an endpoint")
	}
	_, done := Operation(context.Background(), "broker.send", Entity("orders"))
	var opErr error
	done(&opErr)
	Add(context.Background(), MessagesSent, 2, Entity("orders"))
	if err := tel.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() error: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	for _, p := range []string{"/v1/traces", "/v1/metrics"} {
		if paths[p] == 0 {
			t.Errorf("nothing was posted to %s; got %v", p, paths)
		}
	}
}

func TestHTTPMiddlewareRouteAnd5xxStatus(t *testing.T) {
	rec := recording(t)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("id") == "boom" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	h := HTTP(mux, "admin")

	wOK := httptest.NewRecorder()
	h.ServeHTTP(wOK, httptest.NewRequest(http.MethodGet, "/items/42", nil))

	wErr := httptest.NewRecorder()
	h.ServeHTTP(wErr, httptest.NewRequest(http.MethodGet, "/items/boom", nil))

	spans := rec.Ended()
	if len(spans) != 2 {
		t.Fatalf("got %d spans, want 2", len(spans))
	}

	okSpan := spans[0]
	if okSpan.Name() != "http.server GET GET /items/{id}" {
		t.Errorf("ok span name = %q, want route pattern included", okSpan.Name())
	}
	if !slices.Contains(okSpan.Attributes(), attribute.String("http.route", "GET /items/{id}")) {
		t.Errorf("ok span attributes = %v, want http.route=GET /items/{id}", okSpan.Attributes())
	}
	if okSpan.Status().Code != codes.Unset {
		t.Errorf("ok span status = %v, want Unset", okSpan.Status())
	}

	errSpan := spans[1]
	if !slices.Contains(errSpan.Attributes(), attribute.String("http.route", "GET /items/{id}")) {
		t.Errorf("5xx span attributes = %v, want http.route=GET /items/{id}", errSpan.Attributes())
	}
	if errSpan.Status().Code != codes.Error {
		t.Errorf("5xx span status code = %v, want codes.Error (%d)", errSpan.Status().Code, codes.Error)
	}
	if errSpan.Status().Description != "HTTP 503" {
		t.Errorf("5xx span status description = %q, want HTTP 503", errSpan.Status().Description)
	}
}

func TestGaugeReturnsUnregisterableRegistration(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	defer func() {
		otel.SetMeterProvider(prev)
		_ = mp.Shutdown(context.Background())
	}()

	calls := 0
	reg := Gauge("osb.unit.test_gauge", "{item}", "test gauge", func(_ context.Context, observe func(int64, ...attribute.KeyValue)) {
		calls++
		observe(7)
	})
	if reg == nil {
		t.Fatal("Gauge() returned nil registration")
	}
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("calls before Unregister = %d, want 1", calls)
	}
	if err := reg.Unregister(); err != nil {
		t.Fatalf("Unregister() error: %v", err)
	}
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("calls after Unregister = %d, want 1", calls)
	}
}
