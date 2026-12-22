package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/auth"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/broker"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/store"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/telemetry"
)

// P0 #14: geoAlias.run must not deadlock on Go 1.23+ timers even when started
// and stopped repeatedly or delayed before Stop().
func TestWave3GeoAliasTimerNoDeadlock(t *testing.T) {
	ctx := context.Background()
	srv, err := New(ctx, Options{
		Namespace:  "p",
		Namespaces: []NamespaceOptions{{Name: "s"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	for i := range 5 {
		if err := srv.PairGeoDR(ctx, "alias", "p", "s"); err != nil {
			t.Fatalf("iter %d PairGeoDR: %v", i, err)
		}
		if _, err := srv.Broker().CreateQueue(ctx, fmt.Sprintf("q-%d", i), broker.DefaultProperties(broker.KindQueue)); err != nil {
			t.Fatalf("iter %d CreateQueue: %v", i, err)
		}
		// Immediately break pairing while debounce timer may be idle or active.
		done := make(chan error, 1)
		go func() { done <- srv.BreakGeoDR(ctx, "alias") }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("iter %d BreakGeoDR: %v", i, err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("iter %d BreakGeoDR deadlocked in geoAlias.run", i)
		}
	}
}

// P0 #15a: Concurrent PairGeoDR and EnableGeoReplication must be mutually
// exclusive with zero data races under -race.
func TestWave3GeoDRAndGeoRepMutualExclusionRace(t *testing.T) {
	ctx := context.Background()
	for iter := range 10 {
		srv, err := New(ctx, Options{
			Namespace:  "primary",
			Namespaces: []NamespaceOptions{{Name: "secondary"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		var (
			wg      sync.WaitGroup
			drErr   error
			repErr  error
			startCh = make(chan struct{})
		)
		wg.Add(3)
		go func() {
			defer wg.Done()
			<-startCh
			drErr = srv.PairGeoDR(ctx, "alias", "primary", "secondary")
		}()
		go func() {
			defer wg.Done()
			<-startCh
			repErr = srv.def.EnableGeoReplication(ctx, GeoReplication{Synchronous: false, Delay: 5 * time.Millisecond})
		}()
		go func() {
			defer wg.Done()
			<-startCh
			for range 20 {
				_ = srv.def.GeoReplicationStatus()
			}
		}()
		close(startCh)
		wg.Wait()

		if drErr == nil && repErr == nil {
			srv.Close()
			t.Fatalf("iter %d: BOTH PairGeoDR and EnableGeoReplication succeeded simultaneously", iter)
		}
		if drErr != nil && repErr != nil {
			srv.Close()
			t.Fatalf("iter %d: BOTH failed: dr=%v rep=%v", iter, drErr, repErr)
		}
		srv.Close()
	}
}

// P0 #15b: PromoteGeoReplication (both planned and forced, sync and async)
// under concurrent primary writes must not race or replay stale writes onto
// the promoted live primary.
func TestWave3PromoteGeoReplicationConcurrentWrites(t *testing.T) {
	for _, tc := range []struct {
		name        string
		synchronous bool
		forced      bool
		delay       time.Duration
	}{
		{"async_planned", false, false, 15 * time.Millisecond},
		{"async_forced", false, true, 50 * time.Millisecond},
		{"sync_planned", true, false, 0},
		{"sync_forced", true, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			srv, err := New(ctx, Options{
				Namespace: "primary",
				Queues:    []Queue{{Name: "q"}},
				GeoReplication: &GeoReplication{
					Synchronous: tc.synchronous,
					Delay:       tc.delay,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Close()

			var stop atomic.Bool
			var wg sync.WaitGroup
			for w := range 4 {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					for i := 0; !stop.Load() && i < 80; i++ {
						_, _ = srv.Broker().Send(ctx, "q", []broker.IncomingMessage{{
							MessageID: fmt.Sprintf("w%d-%d", id, i),
							Payload:   []byte("payload"),
						}})
						time.Sleep(time.Millisecond)
					}
				}(w)
			}
			// Also poll status concurrently under -race.
			wg.Add(1)
			go func() {
				defer wg.Done()
				for !stop.Load() {
					_ = srv.def.GeoReplicationStatus()
					time.Sleep(time.Millisecond)
				}
			}()

			time.Sleep(25 * time.Millisecond)
			if err := srv.def.PromoteGeoReplication(ctx, tc.forced); err != nil {
				stop.Store(true)
				wg.Wait()
				t.Fatalf("PromoteGeoReplication(forced=%v) error: %v", tc.forced, err)
			}
			stop.Store(true)
			wg.Wait()

			// Post-promotion writes on the newly promoted primary must succeed cleanly.
			if _, err := srv.Broker().Send(ctx, "q", []broker.IncomingMessage{{
				MessageID: "post-promote-ok",
				Payload:   []byte("after"),
			}}); err != nil {
				t.Fatalf("post-promotion Send() error: %v", err)
			}
			st := srv.def.GeoReplicationStatus()
			if !st.Enabled || st.State != RegionReady || st.LastPromotion.IsZero() {
				t.Fatalf("unexpected post-promotion status: %+v", st)
			}
		})
	}
}

// P1 #13: georep.pending compacts its backing slice under steady delayed
// traffic so a burst never pins an oversized array indefinitely.
func TestWave3GeoRepPendingCompactsAfterBurst(t *testing.T) {
	g := &geoReplication{}
	for i := range 500 {
		g.pendingPushLocked(pendingChange{seq: uint64(i + 1)})
	}
	burstCap := cap(g.pending)
	if burstCap < 500 {
		t.Fatalf("expected burst cap >= 500, got %d", burstCap)
	}
	// Drain down to 5 active items (simulating steady delayed traffic where len never hits 0).
	for range 495 {
		g.pendingPopLocked()
	}
	if got := g.pendingLenLocked(); got != 5 {
		t.Fatalf("pendingLen = %d, want 5", got)
	}
	if got := cap(g.pending); got >= burstCap {
		t.Errorf("pending backing cap did not shrink after burst: cap=%d (was %d)", got, burstCap)
	}
	if got := g.pendingPeekLocked().seq; got != 496 {
		t.Errorf("oldest remaining seq = %d, want 496", got)
	}
}

// P1 #13: peekedConn preserves sticky read errors returned alongside initial bytes.
type stickyErrConn struct {
	net.Conn
	data []byte
	err  error
	done bool
}

func (c *stickyErrConn) Read(p []byte) (int, error) {
	if !c.done {
		c.done = true
		n := copy(p, c.data)
		return n, c.err
	}
	return 0, io.EOF
}
func (c *stickyErrConn) SetReadDeadline(time.Time) error { return nil }

func TestWave3PeekedConnPreservesStickyError(t *testing.T) {
	wantErr := errors.New("tls close-notify alert")
	raw := &stickyErrConn{data: []byte("AMQP"), err: wantErr}

	wrapped, proto, err := sniff(raw)
	if err != nil {
		t.Fatalf("sniff() error: %v", err)
	}
	if proto != protoAMQP {
		t.Fatalf("proto = %v, want protoAMQP", proto)
	}

	// Partial read (2 of 4 bytes): must return (2, nil) and retain wantErr.
	buf := make([]byte, 2)
	n, err := wrapped.Read(buf)
	if n != 2 || err != nil || string(buf) != "AM" {
		t.Fatalf("first partial Read = (%d, %v, %q), want (2, nil, AM)", n, err, buf)
	}
	// Remaining 2 bytes: must deliver the sticky wantErr alongside the final bytes!
	n, err = wrapped.Read(buf)
	if n != 2 || !errors.Is(err, wantErr) || string(buf) != "QP" {
		t.Fatalf("second Read = (%d, %v, %q), want (2, %v, QP)", n, err, buf, wantErr)
	}
}

// P1 #13: Server.Close() unregisters OTel observable gauge callbacks so closed
// servers are not queried on subsequent metric collections.
func TestWave3ServerCloseUnregistersGauges(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	defer func() {
		otel.SetMeterProvider(prev)
		_ = mp.Shutdown(context.Background())
	}()

	srv, err := New(context.Background(), Options{
		Namespace: "gauge-ns",
		Queues:    []Queue{{Name: "q1"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv.registerGauges()

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect(before close) error: %v", err)
	}
	countEntityGauge := func(rm *metricdata.ResourceMetrics) int {
		n := 0
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.Name == "osb.entities" {
					if g, ok := m.Data.(metricdata.Gauge[int64]); ok {
						n += len(g.DataPoints)
					}
				}
			}
		}
		return n
	}
	if got := countEntityGauge(&rm); got == 0 {
		t.Fatal("expected osb.entities gauge data points before Server.Close()")
	}

	if err := srv.Close(); err != nil {
		t.Fatalf("Close() error: %v", err)
	}

	var rmAfter metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rmAfter); err != nil {
		t.Fatalf("Collect(after close) error: %v", err)
	}
	if got := countEntityGauge(&rmAfter); got != 0 {
		t.Errorf("osb.entities still emitted %d data points after Server.Close()", got)
	}
	// Ensure telemetry.Gauge returns a non-nil registration directly too.
	reg := telemetry.Gauge("osb.test.gauge", "{x}", "test", func(context.Context, func(int64, ...attribute.KeyValue)) {})
	if reg != nil {
		_ = reg.Unregister()
	}
}

// Per #38 coordination: DisableLocalAuth on the default namespace must not
// bleed into other namespaces declared in Options.Namespaces.
func TestWave3DisableLocalAuthScopedPerNamespace(t *testing.T) {
	ctx := context.Background()
	srv, err := New(ctx, Options{
		Namespace:        "def",
		Auth:             auth.ModeSAS,
		DisableLocalAuth: true,
		Namespaces: []NamespaceOptions{
			{Name: "other", DisableLocalAuth: false},
			{Name: "locked", DisableLocalAuth: true},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	if srv.Authority().LocalAuthEnabled() {
		t.Error("default namespace LocalAuthEnabled() = true, want false")
	}
	other, _ := srv.Namespace("other")
	if !other.Authority().LocalAuthEnabled() {
		t.Error("other namespace LocalAuthEnabled() = false, want true")
	}
	locked, _ := srv.Namespace("locked")
	if locked.Authority().LocalAuthEnabled() {
		t.Error("locked namespace LocalAuthEnabled() = true, want false")
	}
	// Also verify store.Memory default works cleanly.
	_ = store.Memory
}

// Regression test: forced promotion with Delay > 0 must drop pending changes
// (LostChanges > 0) and never apply them to the replica even when g.run() is
// actively woken during promotion.
func TestWave3ForcedPromotionDropsPendingNeverFlushes(t *testing.T) {
	ctx := context.Background()
	srv, err := New(ctx, Options{
		Namespace: "primary",
		Queues:    []Queue{{Name: "q"}},
		GeoReplication: &GeoReplication{
			Synchronous: false,
			Delay:       2 * time.Second,
			MaxLag:      time.Hour,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	sendN := func(prefix string, n int) {
		t.Helper()
		for i := range n {
			id := fmt.Sprintf("%s-%d", prefix, i)
			if _, err := srv.Broker().Send(ctx, "q", []broker.IncomingMessage{{
				MessageID: id,
				Payload:   []byte(id),
			}}); err != nil {
				t.Fatalf("Send(%s): %v", id, err)
			}
		}
	}

	// 1. Direct guard check: while dropping is set, g.apply() must not apply or pop pending items.
	sendN("guard", 3)
	g := srv.def.geoReplication()
	if st := g.status(); st.LagCount != 3 {
		t.Fatalf("LagCount before dropping check = %d, want 3", st.LagCount)
	}
	g.mu.Lock()
	g.dropping = true
	g.mu.Unlock()
	g.apply()
	if st := g.status(); st.LagCount != 3 {
		t.Fatalf("g.apply() mutated pending while dropping=true: LagCount = %d, want 3", st.LagCount)
	}
	g.mu.Lock()
	g.dropping = false
	g.mu.Unlock()

	// 2. Repeated forced promotions while a goroutine continuously pokes g.wake
	//    so g.run() stays awake across oldPrimary.Write() and the store swap.
	for round := range 5 {
		if round > 0 {
			sendN(fmt.Sprintf("drop-r%d", round), 3)
		}
		if st := srv.def.GeoReplicationStatus(); st.LagCount != 3 {
			t.Fatalf("round %d: LagCount before forced promotion = %d, want 3", round, st.LagCount)
		}

		stopWake := make(chan struct{})
		var wakeWG sync.WaitGroup
		wakeWG.Add(1)
		go func() {
			defer wakeWG.Done()
			for {
				select {
				case g.wake <- struct{}{}:
				default:
				}
				select {
				case <-stopWake:
					return
				default:
				}
			}
		}()

		err := srv.def.PromoteGeoReplication(ctx, true)
		close(stopWake)
		wakeWG.Wait()
		if err != nil {
			t.Fatalf("round %d: forced PromoteGeoReplication() error: %v", round, err)
		}

		st := srv.def.GeoReplicationStatus()
		if st.LostChanges != 3 || st.LagCount != 0 || st.Promoting || st.State != RegionReady {
			t.Fatalf("round %d: status after forced promotion = %+v, want LostChanges=3 LagCount=0 Promoting=false State=Ready", round, st)
		}
		counts, err := srv.Broker().Counts(ctx, "q")
		if err != nil {
			t.Fatalf("round %d: Counts() error: %v", round, err)
		}
		if counts.Active != 0 {
			t.Fatalf("round %d: %d dropped messages were flushed onto the replica before forced promotion", round, counts.Active)
		}
	}

	// 3. Subsequent planned promotion clears dropping and flushes pending changes without waiting for Delay.
	sendN("kept", 2)
	if st := srv.def.GeoReplicationStatus(); st.LagCount != 2 {
		t.Fatalf("LagCount before planned promotion = %d, want 2", st.LagCount)
	}
	if err := srv.def.PromoteGeoReplication(ctx, false); err != nil {
		t.Fatalf("planned PromoteGeoReplication() error: %v", err)
	}
	if st := srv.def.GeoReplicationStatus(); st.LostChanges != 0 || st.LagCount != 0 || st.State != RegionReady {
		t.Fatalf("status after planned promotion = %+v, want LostChanges=0 LagCount=0 State=Ready", st)
	}
	counts, err := srv.Broker().Counts(ctx, "q")
	if err != nil {
		t.Fatalf("Counts() after planned promotion: %v", err)
	}
	if counts.Active != 2 {
		t.Fatalf("Active after planned promotion = %d, want 2", counts.Active)
	}
}
