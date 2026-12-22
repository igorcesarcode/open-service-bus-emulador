// Package metrics records the numbers the Azure portal shows for a
// namespace and its entities: requests, messages, sizes and connections.
//
// Counters accumulate in memory in one-minute buckets, which the broker
// writes to the database as the minutes close. Gauges, such as the number of
// active messages, are sampled by the broker. This package holds neither the
// clock nor the storage, so it needs neither to be tested.
package metrics

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Name identifies a metric. The values follow the metric names of Azure
// Monitor for Service Bus.
type Name string

// Counters add up over time.
const (
	IncomingRequests   Name = "IncomingRequests"
	SuccessfulRequests Name = "SuccessfulRequests"
	ServerErrors       Name = "ServerErrors"
	UserErrors         Name = "UserErrors"
	ThrottledRequests  Name = "ThrottledRequests"
	IncomingMessages   Name = "IncomingMessages"
	OutgoingMessages   Name = "OutgoingMessages"
	ConnectionsOpened  Name = "ConnectionsOpened"
	ConnectionsClosed  Name = "ConnectionsClosed"
)

// Gauges are values at an instant.
const (
	ActiveMessages               Name = "ActiveMessages"
	DeadletteredMessages         Name = "DeadletteredMessages"
	ScheduledMessages            Name = "ScheduledMessages"
	TransferDeadletteredMessages Name = "TransferDeadletteredMessages"
	Size                         Name = "Size"
	ActiveConnections            Name = "ActiveConnections"
)

// Counters and Gauges list every metric of each kind.
var (
	Counters = []Name{IncomingRequests, SuccessfulRequests, ServerErrors, UserErrors, ThrottledRequests,
		IncomingMessages, OutgoingMessages, ConnectionsOpened, ConnectionsClosed}
	Gauges = []Name{ActiveMessages, DeadletteredMessages, ScheduledMessages, TransferDeadletteredMessages,
		Size, ActiveConnections}
)

const numCounters = 9

// counterNames maps dense counter indices 0..numCounters-1 to Name.
var counterNames = [numCounters]Name{
	IncomingRequests,
	SuccessfulRequests,
	ServerErrors,
	UserErrors,
	ThrottledRequests,
	IncomingMessages,
	OutgoingMessages,
	ConnectionsOpened,
	ConnectionsClosed,
}

func counterIndex(n Name) int {
	switch n {
	case IncomingRequests:
		return 0
	case SuccessfulRequests:
		return 1
	case ServerErrors:
		return 2
	case UserErrors:
		return 3
	case ThrottledRequests:
		return 4
	case IncomingMessages:
		return 5
	case OutgoingMessages:
		return 6
	case ConnectionsOpened:
		return 7
	case ConnectionsClosed:
		return 8
	default:
		return -1
	}
}

// Gauge reports whether n is sampled instead of added up.
func (n Name) Gauge() bool {
	switch n {
	case ActiveMessages, DeadletteredMessages, ScheduledMessages, TransferDeadletteredMessages, Size, ActiveConnections:
		return true
	}
	return false
}

// Namespace is the entity of the metrics of the whole namespace.
const Namespace = ""

// Minute returns the bucket of t.
func Minute(t time.Time) int64 { return t.Unix() / 60 }

// MinuteTime is the start of a bucket.
func MinuteTime(m int64) time.Time { return time.Unix(m*60, 0).UTC() }

// Sample is the value of one metric of one entity in one minute.
type Sample struct {
	Entity string
	Minute int64
	Name   Name
	Value  int64
}

type key struct {
	entity string
	minute int64
	name   Name
}

type total struct {
	entity string
	name   Name
}

// sealedVal marks a minuteSlot counter that Drain has collected. Choosing
// -(1<<62) with sealedThreshold = -(1<<61) keeps both positive and negative
// counter deltas safely above sealedThreshold while any racing Add(+/-n) on a
// sealed counter stays below sealedThreshold without int64 underflow.
const (
	sealedVal       = -(1 << 62)
	sealedThreshold = -(1 << 61)
)

type minuteSlot struct {
	minute int64
	vals   [numCounters]atomic.Int64
}

// EntityCounters holds lock-free atomic counters for a single entity (or
// Namespace). Callers on hot paths may cache the handle returned by
// Recorder.Entity to record metrics with zero map lookups and zero mutexes.
type EntityCounters struct {
	entity string
	rec    *Recorder

	totals [numCounters]atomic.Int64
	cur    atomic.Pointer[minuteSlot]

	// coldMu only serializes minute rollovers, Drain, Pending, Restore, and
	// out-of-order minute writes. Normal same-minute increments never lock it.
	coldMu    sync.Mutex
	closed    map[int64]*minuteSlot
	forgotten atomic.Bool
}

func newEntityCounters(rec *Recorder, entity string) *EntityCounters {
	return &EntityCounters{
		entity: entity,
		rec:    rec,
	}
}

// addIndex records n for counter idx in minute m on this entity alone.
func (ec *EntityCounters) addIndex(m int64, idx int, n int64) {
	ec.totals[idx].Add(n)
	if slot := ec.cur.Load(); slot != nil && slot.minute == m {
		if slot.vals[idx].Add(n) > sealedThreshold {
			return
		}
	}
	ec.addBucketSlow(m, idx, n)
}

// addBucketSlow updates the minute bucket under coldMu (does not touch totals).
// Because drain removes slots from cur and closed under coldMu before sealing
// them, every slot reachable via cur or closed under coldMu is unsealed.
func (ec *EntityCounters) addBucketSlow(m int64, idx int, n int64) {
	ec.coldMu.Lock()
	defer ec.coldMu.Unlock()
	slot := ec.cur.Load()
	if slot != nil && slot.minute == m {
		slot.vals[idx].Add(n)
		return
	}
	if slot == nil || m > slot.minute {
		if existing, ok := ec.closed[m]; ok {
			delete(ec.closed, m)
			existing.vals[idx].Add(n)
			ec.cur.Store(existing)
			if slot != nil {
				ec.parkClosedLocked(slot)
			}
			return
		}
		ns := &minuteSlot{minute: m}
		ns.vals[idx].Store(n)
		ec.cur.Store(ns)
		if slot != nil {
			ec.parkClosedLocked(slot)
		}
		return
	}
	if ec.closed == nil {
		ec.closed = make(map[int64]*minuteSlot)
	}
	old := ec.closed[m]
	if old == nil {
		old = &minuteSlot{minute: m}
		ec.closed[m] = old
	}
	old.vals[idx].Add(n)
}

func (ec *EntityCounters) parkClosedLocked(slot *minuteSlot) {
	if ec.closed == nil {
		ec.closed = make(map[int64]*minuteSlot)
	}
	if existing, ok := ec.closed[slot.minute]; ok {
		for i := range numCounters {
			if v := slot.vals[i].Swap(sealedVal); v != 0 && v > sealedThreshold {
				existing.vals[i].Add(v)
			}
		}
		return
	}
	ec.closed[slot.minute] = slot
}

func (ec *EntityCounters) restoreBucket(m int64, idx int, n int64) {
	if n == 0 {
		return
	}
	ec.addBucketSlow(m, idx, n)
}

func (ec *EntityCounters) drain(curMinute int64, all bool, out []Sample) []Sample {
	var toSeal []*minuteSlot

	ec.coldMu.Lock()
	if slot := ec.cur.Load(); slot != nil && (all || slot.minute < curMinute) {
		ec.cur.Store(nil)
		toSeal = append(toSeal, slot)
	}
	for m, slot := range ec.closed {
		if all || m < curMinute {
			delete(ec.closed, m)
			toSeal = append(toSeal, slot)
		}
	}
	ec.coldMu.Unlock()

	for _, slot := range toSeal {
		for i := range numCounters {
			if v := slot.vals[i].Swap(sealedVal); v != 0 && v > sealedThreshold {
				out = append(out, Sample{Entity: ec.entity, Minute: slot.minute, Name: counterNames[i], Value: v})
			}
		}
	}
	return out
}

func (ec *EntityCounters) hasNoBuckets() bool {
	ec.coldMu.Lock()
	empty := ec.cur.Load() == nil && len(ec.closed) == 0
	ec.coldMu.Unlock()
	return empty
}

func (ec *EntityCounters) pending(out []Sample) []Sample {
	ec.coldMu.Lock()
	defer ec.coldMu.Unlock()
	if slot := ec.cur.Load(); slot != nil {
		for i := range numCounters {
			if v := slot.vals[i].Load(); v != 0 && v > sealedThreshold {
				out = append(out, Sample{Entity: ec.entity, Minute: slot.minute, Name: counterNames[i], Value: v})
			}
		}
	}
	for _, slot := range ec.closed {
		for i := range numCounters {
			if v := slot.vals[i].Load(); v != 0 && v > sealedThreshold {
				out = append(out, Sample{Entity: ec.entity, Minute: slot.minute, Name: counterNames[i], Value: v})
			}
		}
	}
	return out
}

func (ec *EntityCounters) appendTotals(out []Total) []Total {
	for i := range numCounters {
		if v := ec.totals[i].Load(); v != 0 {
			out = append(out, Total{Entity: ec.entity, Name: counterNames[i], Value: v})
		}
	}
	return out
}

// Add records n for counter name on this entity, optionally its parent (e.g.
// topic of a subscription), and once on the namespace. Zero allocations,
// zero map lookups, and lock-free on the hot path.
func (ec *EntityCounters) Add(at time.Time, name Name, n int64, parent *EntityCounters) {
	if ec == nil || n == 0 {
		return
	}
	m := Minute(at)
	idx := counterIndex(name)
	if idx < 0 {
		if parent != nil && parent.entity != Namespace {
			ec.rec.Add(at, name, n, ec.entity, parent.entity)
		} else {
			ec.rec.Add(at, name, n, ec.entity)
		}
		return
	}
	ec.rec.ns.addIndex(m, idx, n)
	if ec != ec.rec.ns {
		ec.addIndex(m, idx, n)
	}
	if parent != nil && parent != ec.rec.ns && parent != ec {
		parent.addIndex(m, idx, n)
	}
}

// RecordRequest records one incoming request, its outcome counter (e.g.
// SuccessfulRequests, UserErrors, ThrottledRequests, ServerErrors), and an
// optional message counter (e.g. IncomingMessages or OutgoingMessages when
// msgCount > 0) for this entity, an optional parent entity (topic), and the
// namespace — all with a single Minute calculation and zero locks/allocs.
func (ec *EntityCounters) RecordRequest(at time.Time, outcome Name, msgName Name, msgCount int64, parent *EntityCounters) {
	if ec == nil {
		return
	}
	m := Minute(at)
	outIdx := counterIndex(outcome)
	msgIdx := -1
	if msgCount != 0 && msgName != "" {
		msgIdx = counterIndex(msgName)
	}
	recordTarget := func(target *EntityCounters) {
		target.addIndex(m, 0, 1) // IncomingRequests
		if outIdx >= 0 {
			target.addIndex(m, outIdx, 1)
		}
		if msgIdx >= 0 {
			target.addIndex(m, msgIdx, msgCount)
		}
	}
	recordTarget(ec.rec.ns)
	if ec != ec.rec.ns {
		recordTarget(ec)
	}
	if parent != nil && parent != ec.rec.ns && parent != ec {
		recordTarget(parent)
	}
}

// Recorder accumulates counters. It is safe for concurrent use; hot-path
// increments are lock-free atomics with copy-on-write entity registration.
type Recorder struct {
	ns     *EntityCounters
	entMap atomic.Pointer[map[string]*EntityCounters]

	// mu guards entity registration (copy-on-write updates to entMap) and
	// the rare fallback maps for non-standard counter names.
	mu           sync.Mutex
	extraBuckets map[key]int64
	extraTotals  map[total]int64
}

// NewRecorder returns an empty Recorder.
func NewRecorder() *Recorder {
	r := &Recorder{}
	r.ns = newEntityCounters(r, Namespace)
	m := map[string]*EntityCounters{Namespace: r.ns}
	r.entMap.Store(&m)
	return r
}

// Entity returns the lock-free counter handle for entity (or Namespace for "").
// It creates the handle on first sight via copy-on-write.
func (r *Recorder) Entity(entity string) *EntityCounters {
	if entity == Namespace {
		return r.ns
	}
	m := *r.entMap.Load()
	if ec, ok := m[entity]; ok && !ec.forgotten.Load() {
		return ec
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	cur := *r.entMap.Load()
	if ec, ok := cur[entity]; ok {
		ec.forgotten.Store(false)
		return ec
	}
	ec := newEntityCounters(r, entity)
	next := make(map[string]*EntityCounters, len(cur)+1)
	for k, v := range cur {
		next[k] = v
	}
	next[entity] = ec
	r.entMap.Store(&next)
	return ec
}

// Forget marks a deleted entity for safe pruning once Drain has collected all
// of its pending minute buckets, preventing unbounded entMap growth without
// dropping undrained samples.
func (r *Recorder) Forget(entity string) {
	if entity == Namespace {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	cur := *r.entMap.Load()
	if ec, ok := cur[entity]; ok {
		ec.forgotten.Store(true)
	}
}

// Add adds n to the counter name of each entity, and once to the namespace.
func (r *Recorder) Add(at time.Time, name Name, n int64, entities ...string) {
	if n == 0 {
		return
	}
	m := Minute(at)
	idx := counterIndex(name)
	if idx < 0 {
		r.addExtra(m, name, n, entities)
		return
	}
	r.ns.addIndex(m, idx, n)
	for _, e := range entities {
		if e != Namespace {
			r.Entity(e).addIndex(m, idx, n)
		}
	}
}

func (r *Recorder) addExtra(minute int64, name Name, n int64, entities []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.extraBuckets == nil {
		r.extraBuckets = make(map[key]int64)
		r.extraTotals = make(map[total]int64)
	}
	r.extraBuckets[key{Namespace, minute, name}] += n
	r.extraTotals[total{Namespace, name}] += n
	for _, e := range entities {
		if e != Namespace {
			r.extraBuckets[key{e, minute, name}] += n
			r.extraTotals[total{e, name}] += n
		}
	}
}

// Drain removes and returns the buckets of minutes before the minute of
// at, which are complete. With all, it returns the open ones too. Any entity
// marked via Forget whose buckets are now completely drained is pruned from
// entMap.
func (r *Recorder) Drain(at time.Time, all bool) []Sample {
	cur := Minute(at)
	m := *r.entMap.Load()
	var (
		out     []Sample
		toPrune []string
	)
	for name, ec := range m {
		out = ec.drain(cur, all, out)
		if name != Namespace && ec.forgotten.Load() && ec.hasNoBuckets() {
			toPrune = append(toPrune, name)
		}
	}
	r.mu.Lock()
	for k, v := range r.extraBuckets {
		if all || k.minute < cur {
			out = append(out, Sample{k.entity, k.minute, k.name, v})
			delete(r.extraBuckets, k)
		}
	}
	if len(toPrune) > 0 {
		curMap := *r.entMap.Load()
		var drop map[string]struct{}
		for _, name := range toPrune {
			if ec, ok := curMap[name]; ok && ec.forgotten.Load() && ec.hasNoBuckets() {
				if drop == nil {
					drop = make(map[string]struct{}, len(toPrune))
				}
				drop[name] = struct{}{}
			}
		}
		if len(drop) > 0 {
			next := make(map[string]*EntityCounters, len(curMap)-len(drop))
			for k, v := range curMap {
				if _, skip := drop[k]; !skip {
					next[k] = v
				}
			}
			r.entMap.Store(&next)
		}
	}
	r.mu.Unlock()
	return out
}

// Pending returns the buckets not drained yet for entity.
func (r *Recorder) Pending(entity string) []Sample {
	m := *r.entMap.Load()
	var out []Sample
	if ec, ok := m[entity]; ok {
		out = ec.pending(out)
	}
	r.mu.Lock()
	for k, v := range r.extraBuckets {
		if k.entity == entity {
			out = append(out, Sample{k.entity, k.minute, k.name, v})
		}
	}
	r.mu.Unlock()
	return out
}

// Total is the sum of a counter since the Recorder started.
type Total struct {
	Entity string
	Name   Name
	Value  int64
}

// Totals returns every counter since the Recorder started, sorted by
// entity and name.
func (r *Recorder) Totals() []Total {
	m := *r.entMap.Load()
	var out []Total
	for _, ec := range m {
		out = ec.appendTotals(out)
	}
	r.mu.Lock()
	for k, v := range r.extraTotals {
		out = append(out, Total{k.entity, k.name, v})
	}
	r.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].Entity != out[j].Entity {
			return out[i].Entity < out[j].Entity
		}
		return out[i].Name < out[j].Name
	})
	return out
}

// Point is the value of a metric in the interval starting at Time.
type Point struct {
	Time  time.Time
	Value int64
}

// Aggregate groups samples of the metric name into intervals of step,
// covering from to to. A counter adds up the minutes in an interval and is
// zero where there are none; a gauge takes the latest minute in the
// interval, and keeps its previous value where there is none. Where two
// samples share a minute, the later one in the slice wins for gauges.
func Aggregate(samples []Sample, name Name, from, to time.Time, step time.Duration) []Point {
	step = max(step, time.Minute)
	stepSec := int64(step / time.Second)
	first := from.Unix() / stepSec * stepSec
	last := to.Unix() / stepSec * stepSec
	if last < first {
		return nil
	}
	n := (last-first)/stepSec + 1
	points := make([]Point, n)
	latest := make([]int64, n) // minute of the gauge value held in each point
	for i := range points {
		points[i].Time = time.Unix(first+int64(i)*stepSec, 0).UTC()
		latest[i] = -1
	}
	isGauge := name.Gauge()
	for _, s := range samples {
		if s.Name != name {
			continue
		}
		i := (s.Minute*60 - first) / stepSec
		if s.Minute*60 < first || i >= n {
			continue
		}
		if !isGauge {
			points[i].Value += s.Value
		} else if s.Minute >= latest[i] {
			points[i].Value, latest[i] = s.Value, s.Minute
		}
	}
	if isGauge {
		var prev int64
		for i := range points {
			if latest[i] < 0 {
				points[i].Value = prev
			}
			prev = points[i].Value
		}
	}
	return points
}

// prometheusName converts a metric name such as IncomingMessages into
// servicebus_incoming_messages.
func prometheusName(n Name) string {
	var b strings.Builder
	b.WriteString("servicebus_")
	for i, r := range string(n) {
		if r >= 'A' && r <= 'Z' {
			if i > 0 {
				b.WriteByte('_')
			}
			r += 'a' - 'A'
		}
		b.WriteRune(r)
	}
	return b.String()
}

// WritePrometheus writes counters and gauges in the Prometheus text
// format. Metrics of the namespace carry no entity label.
func WritePrometheus(w io.Writer, counters []Total, gauges []Total) error {
	write := func(kind string, list []Total) error {
		byName := map[Name][]Total{}
		for _, t := range list {
			byName[t.Name] = append(byName[t.Name], t)
		}
		names := make([]Name, 0, len(byName))
		for n := range byName {
			names = append(names, n)
		}
		sort.Slice(names, func(i, j int) bool { return names[i] < names[j] })
		for _, n := range names {
			pn := prometheusName(n)
			if kind == "counter" {
				pn += "_total"
			}
			if _, err := fmt.Fprintf(w, "# TYPE %s %s\n", pn, kind); err != nil {
				return err
			}
			for _, t := range byName[n] {
				label := ""
				if t.Entity != Namespace {
					label = fmt.Sprintf("{entity=%q}", t.Entity)
				}
				if _, err := fmt.Fprintf(w, "%s%s %d\n", pn, label, t.Value); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := write("counter", counters); err != nil {
		return err
	}
	return write("gauge", gauges)
}

// Restore puts drained samples back, for a flush that failed.
func (r *Recorder) Restore(samples []Sample) {
	for _, s := range samples {
		idx := counterIndex(s.Name)
		if idx < 0 {
			r.mu.Lock()
			if r.extraBuckets == nil {
				r.extraBuckets = make(map[key]int64)
			}
			r.extraBuckets[key{s.Entity, s.Minute, s.Name}] += s.Value
			r.mu.Unlock()
			continue
		}
		r.Entity(s.Entity).restoreBucket(s.Minute, idx, s.Value)
	}
}
