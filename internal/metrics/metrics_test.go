package metrics

import (
	"bytes"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var t0 = time.Date(2026, 1, 1, 10, 0, 30, 0, time.UTC)

func TestRecorderAddsToNamespaceOnce(t *testing.T) {
	r := NewRecorder()
	r.Add(t0, IncomingMessages, 3, "orders")
	r.Add(t0, IncomingMessages, 2, "events", "events/subscriptions/a")
	r.Add(t0, IncomingMessages, 1)
	got := map[string]int64{}
	for _, s := range r.Pending(Namespace) {
		got[s.Entity+"/"+string(s.Name)] += s.Value
	}
	if got["/IncomingMessages"] != 6 {
		t.Errorf("namespace = %d, want 6 (no double counting of subscription and topic)", got["/IncomingMessages"])
	}
	if p := r.Pending("events/subscriptions/a"); len(p) != 1 || p[0].Value != 2 {
		t.Errorf("subscription pending = %v", p)
	}
}

func TestDrainKeepsOpenMinute(t *testing.T) {
	r := NewRecorder()
	r.Add(t0, OutgoingMessages, 1, "q")
	r.Add(t0.Add(time.Minute), OutgoingMessages, 4, "q")
	closed := r.Drain(t0.Add(time.Minute), false)
	if len(closed) != 2 { // q and the namespace
		t.Fatalf("closed = %v, want the minute of t0 only", closed)
	}
	for _, s := range closed {
		if s.Minute != Minute(t0) || s.Value != 1 {
			t.Errorf("sample %v", s)
		}
	}
	if rest := r.Drain(t0, true); len(rest) != 2 {
		t.Errorf("rest = %v, want the open minute", rest)
	}
	if rest := r.Drain(t0, true); len(rest) != 0 {
		t.Errorf("drained twice: %v", rest)
	}
	// Totals are cumulative and survive draining.
	for _, tot := range r.Totals() {
		if tot.Entity == "q" && tot.Value != 5 {
			t.Errorf("total = %d, want 5", tot.Value)
		}
	}
}

func TestAggregateCounter(t *testing.T) {
	base := Minute(time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC))
	samples := []Sample{
		{"q", base, IncomingMessages, 1},
		{"q", base + 1, IncomingMessages, 2},
		{"q", base + 5, IncomingMessages, 4},
		{"q", base + 5, OutgoingMessages, 99},
	}
	from := MinuteTime(base)
	to := MinuteTime(base + 9)
	got := Aggregate(samples, IncomingMessages, from, to, 5*time.Minute)
	if len(got) != 2 || got[0].Value != 3 || got[1].Value != 4 {
		t.Errorf("5m = %v, want [3 4]", got)
	}
	got = Aggregate(samples, IncomingMessages, from, to, time.Minute)
	if len(got) != 10 || got[1].Value != 2 || got[3].Value != 0 {
		t.Errorf("1m = %v", got)
	}
	if got := Aggregate(samples, IncomingMessages, to, from, time.Minute); got != nil {
		t.Errorf("reversed range = %v, want nil", got)
	}
}

func TestAggregateGaugeCarriesForward(t *testing.T) {
	base := Minute(time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC))
	samples := []Sample{
		{"q", base, ActiveMessages, 5},
		{"q", base + 2, ActiveMessages, 8},
		{"q", base + 2, ActiveMessages, 7}, // later in the slice wins
		{"q", base + 1, ActiveMessages, 6},
	}
	got := Aggregate(samples, ActiveMessages, MinuteTime(base), MinuteTime(base+4), time.Minute)
	want := []int64{5, 6, 7, 7, 7}
	for i, w := range want {
		if got[i].Value != w {
			t.Errorf("point %d = %d, want %d (%v)", i, got[i].Value, w, got)
		}
	}
	got = Aggregate(samples, ActiveMessages, MinuteTime(base), MinuteTime(base+4), 5*time.Minute)
	if len(got) != 1 || got[0].Value != 7 {
		t.Errorf("one interval = %v, want the latest minute", got)
	}
}

func TestWritePrometheus(t *testing.T) {
	var buf bytes.Buffer
	err := WritePrometheus(&buf,
		[]Total{{Namespace, IncomingMessages, 7}, {"orders", IncomingMessages, 7}},
		[]Total{{"orders", ActiveMessages, 3}})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"# TYPE servicebus_incoming_messages_total counter\n",
		"servicebus_incoming_messages_total 7\n",
		`servicebus_incoming_messages_total{entity="orders"} 7` + "\n",
		"# TYPE servicebus_active_messages gauge\n",
		`servicebus_active_messages{entity="orders"} 3` + "\n",
	} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("missing %q in\n%s", want, buf.String())
		}
	}
}

func TestEntityCountersAndRecordRequest(t *testing.T) {
	r := NewRecorder()
	topic := r.Entity("events")
	sub := r.Entity("events/subscriptions/s1")
	queue := r.Entity("orders")

	queue.RecordRequest(t0, SuccessfulRequests, IncomingMessages, 5, nil)
	sub.RecordRequest(t0, SuccessfulRequests, OutgoingMessages, 3, topic)
	r.Entity(Namespace).RecordRequest(t0, UserErrors, "", 0, nil)

	drained := r.Drain(t0, true)
	got := map[string]int64{}
	for _, s := range drained {
		got[s.Entity+"|"+string(s.Name)] += s.Value
	}
	want := map[string]int64{
		"|IncomingRequests":                         3,
		"|SuccessfulRequests":                       2,
		"|UserErrors":                               1,
		"|IncomingMessages":                         5,
		"|OutgoingMessages":                         3,
		"orders|IncomingRequests":                   1,
		"orders|SuccessfulRequests":                 1,
		"orders|IncomingMessages":                   5,
		"events|IncomingRequests":                   1,
		"events|SuccessfulRequests":                 1,
		"events|OutgoingMessages":                   3,
		"events/subscriptions/s1|IncomingRequests":  1,
		"events/subscriptions/s1|SuccessfulRequests": 1,
		"events/subscriptions/s1|OutgoingMessages":  3,
	}
	for k, w := range want {
		if got[k] != w {
			t.Errorf("drained[%q] = %d, want %d", k, got[k], w)
		}
	}
	if len(got) != len(want) {
		t.Errorf("drained keys = %v, want %v", got, want)
	}
}

func TestRestorePreservesBucketsWithoutDoubleTotals(t *testing.T) {
	r := NewRecorder()
	r.Add(t0, IncomingMessages, 7, "q")
	samples := r.Drain(t0, true)
	r.Restore(samples)
	got := r.Drain(t0, true)
	var sum int64
	for _, s := range got {
		if s.Entity == "q" && s.Name == IncomingMessages {
			sum += s.Value
		}
	}
	if sum != 7 {
		t.Fatalf("restored drain = %d, want 7", sum)
	}
	for _, tot := range r.Totals() {
		if tot.Entity == "q" && tot.Name == IncomingMessages && tot.Value != 7 {
			t.Errorf("total after Restore = %d, want 7", tot.Value)
		}
	}
}

func TestRecorderConcurrentAddAndDrainExact(t *testing.T) {
	r := NewRecorder()
	const (
		workers   = 16
		perWorker = 5000
	)
	var (
		wg          sync.WaitGroup
		drainedNS   atomic.Int64
		drainedQ    atomic.Int64
		stopDrainer = make(chan struct{})
	)
	ec := r.Entity("orders")

	// Continuous concurrent drainer across rolling minutes.
	var drainWG sync.WaitGroup
	drainWG.Add(1)
	go func() {
		defer drainWG.Done()
		for i := 0; ; i++ {
			select {
			case <-stopDrainer:
				return
			default:
			}
			at := t0.Add(time.Duration(i%4) * time.Minute)
			for _, s := range r.Drain(at, i%7 == 0) {
				if s.Name == IncomingMessages {
					if s.Entity == Namespace {
						drainedNS.Add(s.Value)
					} else if s.Entity == "orders" {
						drainedQ.Add(s.Value)
					}
				}
			}
			_ = r.Pending("orders")
			_ = r.Totals()
		}
	}()

	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range perWorker {
				at := t0.Add(time.Duration((i/500)%4) * time.Minute)
				if id%2 == 0 {
					ec.Add(at, IncomingMessages, 1, nil)
				} else {
					r.Add(at, IncomingMessages, 1, "orders")
				}
			}
		}(w)
	}
	wg.Wait()
	close(stopDrainer)
	drainWG.Wait()

	for _, s := range r.Drain(t0.Add(10*time.Minute), true) {
		if s.Name == IncomingMessages {
			if s.Entity == Namespace {
				drainedNS.Add(s.Value)
			} else if s.Entity == "orders" {
				drainedQ.Add(s.Value)
			}
		}
	}

	const want = int64(workers * perWorker)
	if got := drainedNS.Load(); got != want {
		t.Errorf("total drained namespace IncomingMessages = %d, want %d", got, want)
	}
	if got := drainedQ.Load(); got != want {
		t.Errorf("total drained orders IncomingMessages = %d, want %d", got, want)
	}
	for _, tot := range r.Totals() {
		if tot.Name == IncomingMessages && tot.Value != want {
			t.Errorf("Totals[%q] = %d, want %d", tot.Entity, tot.Value, want)
		}
	}
}

func BenchmarkRecorderAddParallel(b *testing.B) {
	r := NewRecorder()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			r.Add(t0, IncomingRequests, 1, "orders")
			r.Add(t0, SuccessfulRequests, 1, "orders")
			r.Add(t0, IncomingMessages, 1, "orders")
		}
	})
}

func BenchmarkEntityCountersRecordRequestParallel(b *testing.B) {
	r := NewRecorder()
	ec := r.Entity("orders")
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			ec.RecordRequest(t0, SuccessfulRequests, IncomingMessages, 1, nil)
		}
	})
}

func TestNegativeDeltaPreservesSiblingCountersAndNoDoubleCount(t *testing.T) {
	r := NewRecorder()
	ec := r.Entity("orders")

	// Set a sibling counter in minute t0 and a newer minute t1 so t0 parks in closed.
	ec.Add(t0, IncomingRequests, 10, nil)
	ec.Add(t0, OutgoingMessages, 5, nil)
	ec.Add(t0.Add(time.Minute), IncomingRequests, 1, nil)

	// Apply negative then positive deltas to both open (t1) and closed (t0) minutes.
	ec.Add(t0, OutgoingMessages, -8, nil) // net -3 in closed[t0]
	ec.Add(t0, OutgoingMessages, 4, nil)  // net +1 in closed[t0]; must NOT wipe IncomingRequests=10!
	ec.Add(t0.Add(time.Minute), OutgoingMessages, -5, nil)
	ec.Add(t0.Add(time.Minute), OutgoingMessages, 2, nil) // net -3 in cur[t1]; must NOT double count!

	samples := r.Drain(t0.Add(2*time.Minute), true)
	got := map[string]int64{}
	for _, s := range samples {
		if s.Entity == "orders" {
			got[string(s.Name)+"@"+time.Unix(s.Minute*60, 0).UTC().Format("15:04")] += s.Value
		}
	}
	if got["IncomingRequests@10:00"] != 10 {
		t.Errorf("sibling IncomingRequests@10:00 = %d, want 10 (was wiped!)", got["IncomingRequests@10:00"])
	}
	if got["OutgoingMessages@10:00"] != 1 {
		t.Errorf("OutgoingMessages@10:00 = %d, want 1", got["OutgoingMessages@10:00"])
	}
	if got["IncomingRequests@10:01"] != 1 {
		t.Errorf("IncomingRequests@10:01 = %d, want 1", got["IncomingRequests@10:01"])
	}
	if got["OutgoingMessages@10:01"] != -3 {
		t.Errorf("OutgoingMessages@10:01 = %d, want -3", got["OutgoingMessages@10:01"])
	}

	// Nil EntityCounters must not panic.
	var nilEC *EntityCounters
	nilEC.Add(t0, IncomingMessages, 1, nil)
	nilEC.RecordRequest(t0, SuccessfulRequests, IncomingMessages, 1, nil)
}

func TestForgetDrainsThenPrunesSafely(t *testing.T) {
	r := NewRecorder()
	ec := r.Entity("ephemeral")
	ec.Add(t0, IncomingMessages, 7, nil)

	// Forget must NOT drop undrained buckets.
	r.Forget("ephemeral")
	if p := r.Pending("ephemeral"); len(p) != 1 || p[0].Value != 7 {
		t.Fatalf("Pending after Forget = %v, want 7", p)
	}
	// Draining older minutes keeps open minute t0 (so entity stays until drained).
	_ = r.Drain(t0, false)
	if _, ok := (*r.entMap.Load())["ephemeral"]; !ok {
		t.Fatal("ephemeral was pruned while open minute bucket remained")
	}
	// Draining all collects the 7 messages AND prunes ephemeral from entMap.
	samples := r.Drain(t0.Add(time.Minute), true)
	var sum int64
	for _, s := range samples {
		if s.Entity == "ephemeral" && s.Name == IncomingMessages {
			sum += s.Value
		}
	}
	if sum != 7 {
		t.Fatalf("drained sum = %d, want 7", sum)
	}
	if _, ok := (*r.entMap.Load())["ephemeral"]; ok {
		t.Error("ephemeral was not pruned from entMap after Drain")
	}
	// Recreating the same entity name works cleanly.
	r.Entity("ephemeral").Add(t0, IncomingMessages, 2, nil)
	if p := r.Pending("ephemeral"); len(p) != 1 || p[0].Value != 2 {
		t.Fatalf("recreated Pending = %v, want 2", p)
	}
}
