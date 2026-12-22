package server

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	goamqp "github.com/Azure/go-amqp"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/broker"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/store"
)

func TestPeekedConnBypassesBufferOnceDrained(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	go func() {
		_, _ = c1.Write([]byte("AMQP"))
		_, _ = c1.Write([]byte("rest-payload"))
	}()

	wrapped, proto, err := sniff(c2)
	if err != nil {
		t.Fatalf("sniff() error: %v", err)
	}
	if proto != protoAMQP {
		t.Fatalf("proto = %v, want protoAMQP", proto)
	}
	pc, ok := wrapped.(*peekedConn)
	if !ok {
		t.Fatalf("wrapped type = %T, want *peekedConn", wrapped)
	}
	if _, isTLS := wrapped.(tlsConnectionStater); isTLS {
		t.Fatal("plain peekedConn unexpectedly implements tlsConnectionStater")
	}

	buf := make([]byte, 4)
	if _, err := io.ReadFull(pc, buf); err != nil {
		t.Fatalf("ReadFull(first) error: %v", err)
	}
	if string(buf) != "AMQP" {
		t.Fatalf("first read = %q, want AMQP", buf)
	}
	if pc.peekOff != pc.peekLen || pc.peekErr != nil {
		t.Errorf("peekedConn buffer not drained: off=%d len=%d err=%v", pc.peekOff, pc.peekLen, pc.peekErr)
	}

	rest := make([]byte, len("rest-payload"))
	if _, err := io.ReadFull(pc, rest); err != nil {
		t.Fatalf("ReadFull(rest) error: %v", err)
	}
	if string(rest) != "rest-payload" {
		t.Fatalf("rest read = %q, want rest-payload", rest)
	}
}

type fakeTLSConn struct {
	net.Conn
	state tls.ConnectionState
}

func (f *fakeTLSConn) ConnectionState() tls.ConnectionState { return f.state }

func TestPeekedTLSConnExposesConnectionState(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	go func() {
		_, _ = c1.Write([]byte("GET / HTTP/1.1\r\n\r\n"))
	}()

	wantState := tls.ConnectionState{Version: tls.VersionTLS13, ServerName: "orders.localhost"}
	wrapped, proto, err := sniff(&fakeTLSConn{Conn: c2, state: wantState})
	if err != nil {
		t.Fatalf("sniff() error: %v", err)
	}
	if proto != protoHTTP {
		t.Fatalf("proto = %v, want protoHTTP", proto)
	}
	stater, ok := wrapped.(tlsConnectionStater)
	if !ok {
		t.Fatalf("wrapped type = %T, want tlsConnectionStater", wrapped)
	}
	if got := stater.ConnectionState(); got.Version != wantState.Version || got.ServerName != wantState.ServerName {
		t.Errorf("ConnectionState() = %+v, want %+v", got, wantState)
	}
}

func TestWebSocketPathRouting(t *testing.T) {
	srv, err := New(context.Background(), Options{Namespace: "primary"})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	h := srv.httpHandler()
	for _, tc := range []struct {
		path   string
		wantWS bool
	}{
		{"/$servicebus/websocket", true},
		{"/$servicebus/websocket/", true},
		{"/$servicebus/websocket/extra", false},
		{"/orders", false},
	} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		h.ServeHTTP(rec, req)
		// Plain HTTP GET without Upgrade header hits serveWebSocket and gets
		// 426 Upgrade Required; non-WebSocket paths route to the namespace mux
		// (404 for unknown entities, never 426 or 301).
		gotWS := rec.Code == http.StatusUpgradeRequired
		if gotWS != tc.wantWS {
			t.Errorf("GET %q: status=%d (routed to websocket=%v), want websocket=%v", tc.path, rec.Code, gotWS, tc.wantWS)
		}
	}
}

func TestGeoReplicationApplyEmptyStmtsAndClearsPending(t *testing.T) {
	ctx := context.Background()
	srv, err := New(ctx, Options{
		Namespace: "primary",
		GeoReplication: &GeoReplication{
			Synchronous: false,
			Delay:       5 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	g := srv.def.geoRep
	// Manually enqueue an empty statement batch and verify apply does not panic and clears pending.
	if err := g.replicate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := g.replicate(ctx, []store.Stmt{}); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		if st := srv.def.GeoReplicationStatus(); st.LagCount == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("pending changes did not drain: %+v", srv.def.GeoReplicationStatus())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestGeoAliasDebounceReplicates(t *testing.T) {
	ctx := context.Background()
	srv, err := New(ctx, Options{
		Namespace:  "primary",
		Namespaces: []NamespaceOptions{{Name: "secondary"}},
		GeoDR:      []GeoDRConfig{{Alias: "bus", Primary: "primary", Secondary: "secondary"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	// Trigger multiple rapid metadata changes to exercise the reusable debounce timer.
	for _, name := range []string{"q1", "q2", "q3"} {
		if _, err := srv.Broker().CreateQueue(ctx, name, broker.DefaultProperties(broker.KindQueue)); err != nil {
			t.Fatal(err)
		}
	}
	sec, ok := srv.Namespace("secondary")
	if !ok {
		t.Fatal("missing secondary namespace")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		if len(sec.Broker().Entities(broker.KindQueue, "")) == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("secondary queues = %d, want 3", len(sec.Broker().Entities(broker.KindQueue, "")))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRouterTargetUsesCachedNamespace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv, err := New(ctx, Options{
		Namespace:  "primary",
		Queues:     []Queue{{Name: "p-q"}},
		Namespaces: []NamespaceOptions{{Name: "orders", Queues: []Queue{{Name: "o-q"}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	c1, c2 := net.Pipe()
	go srv.serveAMQP(c2)

	conn, err := goamqp.NewConn(ctx, c1, &goamqp.ConnOptions{
		HostName: "orders.localhost",
		SASLType: goamqp.SASLTypeAnonymous(),
	})
	if err != nil {
		t.Fatalf("goamqp.NewConn error: %v", err)
	}
	defer conn.Close()

	sess, err := conn.NewSession(ctx, nil)
	if err != nil {
		t.Fatalf("NewSession error: %v", err)
	}
	sender, err := sess.NewSender(ctx, "o-q", nil)
	if err != nil {
		t.Fatalf("NewSender(o-q) error: %v", err)
	}
	if err := sender.Send(ctx, goamqp.NewMessage([]byte("hello")), nil); err != nil {
		t.Fatalf("Send error: %v", err)
	}
	ordersNS, _ := srv.Namespace("orders")
	counts, err := ordersNS.Broker().Counts(ctx, "o-q")
	if err != nil || counts.Active != 1 {
		t.Fatalf("orders/o-q counts = %+v, %v; want Active=1", counts, err)
	}
}
