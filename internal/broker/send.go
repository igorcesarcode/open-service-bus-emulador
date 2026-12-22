package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/filter"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/metrics"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/store"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/telemetry"
)

// IncomingMessage is a message to enqueue. Payload is the encoded AMQP
// message; the other fields are the system properties the broker needs,
// extracted by the protocol layer.
type IncomingMessage struct {
	Payload   []byte
	MessageID string
	SessionID string
	// PartitionKey is the PartitionKey property, which pins the message to
	// a partition of a partitioned entity.
	PartitionKey string
	// ViaPartitionKey is the ViaPartitionKey annotation used for send-via
	// transfers on partitioned entities.
	ViaPartitionKey string
	// TimeToLive is the message's own time to live; zero means unset, so
	// the entity default applies.
	TimeToLive time.Duration
	// ScheduledEnqueueTime delays the message when it is in the future.
	ScheduledEnqueueTime time.Time
}

// SendResult is the outcome of one independent delivery batch in SendMany.
type SendResult struct {
	Seqs []int64
	Err  error
}

// MaxForwardHops is how many times a message can be auto-forwarded before
// it is dead-lettered, as in Service Bus.
const MaxForwardHops = 4

// Dead-letter reasons for messages the broker cannot route.
const (
	ReasonForwardFailed          = "MessageForwardingFailed"
	ReasonFilterEvaluation       = "FilterEvaluationException"
	ReasonRuleAction             = "RuleActionException"
	ReasonMaxTransferHopExceeded = "MaxTransferHopCountExceeded"
	// ReasonSessionIDNull is the reason of a message without a session id
	// that a session-enabled entity refuses.
	ReasonSessionIDNull = "Session ID is null"
)

// routes is an immutable snapshot of the entities and rules, published
// after every change. Code on the data path and inside store transactions
// reads it lock-free instead of taking mu.
type routes struct {
	byPath map[string]*Entity
	byID   map[int64]*Entity
	// subs lists the subscriptions of each topic, by topic id.
	subs map[int64][]*subRoute
	// Precomputed lists for sweepIdle so it is zero-alloc/zero-lock when unused.
	autoDelete []*Entity
	dedup      []*Entity
}

type subRoute struct {
	e     *Entity
	rules []*compiledRule
	// all reports whether the rules select every message unchanged, so
	// the message need not be decoded.
	all bool
	// extraSeq reports whether routing a message to this subscription may
	// allocate extra topic-sequenced rows (multiple action copies or local DLQ
	// rows on filter/action/forward exceptions), which forbids contiguous
	// topic sequence pre-allocation for multi-message batches.
	extraSeq bool
}

// publishLocked publishes a new routing snapshot. The caller holds mu for
// writing.
func (b *Broker) publishLocked() {
	rt := &routes{
		byPath: make(map[string]*Entity, len(b.entities)),
		byID:   make(map[int64]*Entity, len(b.byID)),
		subs:   make(map[int64][]*subRoute),
	}
	for p, e := range b.entities {
		rt.byPath[p] = e
		rt.byID[e.id] = e
		if autoDeletes(e) {
			rt.autoDelete = append(rt.autoDelete, e)
		}
		if e.Properties.RequiresDuplicateDetection && e.Kind != KindSubscription {
			rt.dedup = append(rt.dedup, e)
		}
		if e.Kind != KindSubscription {
			continue
		}
		sr := &subRoute{e: e, rules: b.rules[e.id]}
		for _, r := range sr.rules {
			if r.matchesAll() {
				sr.all = true
			}
		}
		// A copy per action rule is still needed when another rule
		// matches everything.
		sr.extraSeq = e.Properties.ForwardTo != "" || e.Properties.DeadLetteringOnFilterEvaluationExceptions
		for _, r := range sr.rules {
			if r.action != nil {
				sr.all = false
				sr.extraSeq = true
			}
		}
		rt.subs[e.Topic.id] = append(rt.subs[e.Topic.id], sr)
	}
	for _, s := range rt.subs {
		sort.Slice(s, func(i, j int) bool { return s[i].e.id < s[j].e.id })
	}
	b.routes.Store(rt)
}

// Send enqueues messages on a queue or topic and returns their sequence
// numbers. On a topic, the subscriptions whose rules select a message get a
// copy; queues and subscriptions with ForwardTo pass messages on.
func (b *Broker) Send(ctx context.Context, address string, msgs []IncomingMessage) (seqs []int64, err error) {
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.send", telemetry.Entity(address))
		defer done(&err)
	}
	var e *Entity
	defer func() {
		msgCount := 0
		if err == nil {
			msgCount = len(msgs)
		}
		b.recordRequest(e, err, metrics.IncomingMessages, msgCount)
	}()
	if e, err = b.sendTarget(address, msgs); err != nil {
		return nil, err
	}
	var ec *enqueueCtx
	err = b.store.Write(b.batching(ctx, e), func(tx *store.Tx) error {
		ec = b.newEnqueueCtx(tx)
		var err error
		seqs, err = b.enqueueAll(ec, e, msgs)
		if err != nil {
			return err
		}
		if err := ec.flush(); err != nil {
			return err
		}
		if b.eventsOn() {
			b.sentEvents(tx, e, msgs, seqs)
			ec.registerEvents()
		}
		return nil
	})
	if err != nil {
		return nil, entityGone(err, e)
	}
	b.touch(e, ec.now.UnixMilli())
	ec.finish()
	if telemetry.Enabled() {
		b.recordSendTelemetry(ctx, e, msgs, ec)
	}
	return seqs, nil
}

// SendMany enqueues a slice of independent message batches on address in a
// single database write transaction, isolating per-batch errors so one invalid
// or over-quota delivery never drops valid sibling deliveries. Each element of
// batches represents one atomic delivery (1 message for a plain send, or N
// messages for an AMQP batch) and produces one corresponding SendResult.
func (b *Broker) SendMany(ctx context.Context, address string, batches [][]IncomingMessage) []SendResult {
	if len(batches) == 0 {
		return nil
	}
	var spanErr error
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.send_many", telemetry.Entity(address))
		defer done(&spanErr)
	}
	results := make([]SendResult, len(batches))
	e, err := b.resolveSendEntity(b.routes.Load(), address)
	if err != nil {
		spanErr = err
		for i := range results {
			results[i].Err = err
		}
		b.recordBatchError(e, len(batches), err)
		return results
	}

	// Pre-validate each batch outside the write transaction.
	validCount := 0
	for i, batch := range batches {
		if verr := validateSendBatch(e, batch); verr != nil {
			results[i].Err = verr
			continue
		}
		validCount++
	}
	if validCount == 0 {
		b.recordSendManyMetrics(e, batches, results)
		return results
	}

	var (
		ec              *enqueueCtx
		werr            error
		committed       bool
		lastNowMs       int64
		totalDuplicates int
		dirtyRetries    int
	)
	const maxBatchedDedupRetries = 2
	for {
		remainingMsgs := 0
		for i, batch := range batches {
			if results[i].Err == nil {
				results[i].Seqs = nil
				remainingMsgs += len(batch)
			}
		}
		if remainingMsgs == 0 {
			break
		}
		werr = b.store.Write(b.batching(ctx, e), func(tx *store.Tx) error {
			ec = b.newEnqueueCtx(tx)
			// Pre-allocate one sequence range for the entire write when safe.
			if remainingMsgs > 1 && canPreallocSeq(ec.rt, e) {
				first, err := tx.AllocSequence(e.id, remainingMsgs)
				if err != nil {
					return err
				}
				ec.seqs = map[int64]*seqRange{e.id: {next: first, left: int64(remainingMsgs)}}
			}
			for i, batch := range batches {
				if results[i].Err != nil {
					continue
				}
				if len(batch) == 0 {
					continue
				}
				// Pre-check batch-level constraints before any dedup record is written.
				if perr := ec.precheckBatch(e, batch); perr != nil {
					results[i].Err = perr
					continue
				}
				snap := ec.snapshot()
				seqs := make([]int64, len(batch))
				var berr error
				for j, m := range batch {
					seqs[j], berr = b.enqueue(ec, e, &outgoing{IncomingMessage: m}, 0)
					if berr != nil {
						break
					}
				}
				if berr != nil {
					if !isIsolatedSendError(berr) {
						return berr
					}
					if ec.dedupWrites > snap.dedupWrites {
						// This batch wrote to SQLite duplicates before failing;
						// roll back the write tx so rejected MessageIDs never leak.
						results[i].Err = berr
						return errRetrySendMany
					}
					ec.rollbackTo(snap)
					results[i].Err = berr
					continue
				}
				results[i].Seqs = seqs
			}
			if err := ec.flush(); err != nil {
				return err
			}
			if b.eventsOn() {
				now := b.now()
				tx.AfterCommitFirst(func() {
					for i, batch := range batches {
						if results[i].Err != nil || len(batch) == 0 {
							continue
						}
						seqs := results[i].Seqs
						for j, m := range batch {
							a := []any{slog.String("entity", e.DisplayPath()), slog.Int64("seq", seqs[j]), slog.Int("bytes", len(m.Payload))}
							if m.MessageID != "" {
								a = append(a, slog.String("id", m.MessageID))
							}
							if m.SessionID != "" {
								a = append(a, slog.String("session", m.SessionID))
							}
							if m.ScheduledEnqueueTime.After(now) {
								a = append(a, slog.Time("scheduled", m.ScheduledEnqueueTime.UTC()))
							}
							b.events.Info("send", a...)
						}
					}
				})
				ec.registerEvents()
			}
			return nil
		})
		if errors.Is(werr, errRetrySendMany) {
			werr = nil
			dirtyRetries++
			if dirtyRetries <= maxBatchedDedupRetries {
				continue
			}
			// Multiple batches failed after writing dedup records: finish
			// remaining batches individually so each gets its own SQLite
			// rollback boundary in O(N) instead of O(N^2) retries.
			for i, batch := range batches {
				if results[i].Err != nil {
					continue
				}
				results[i].Seqs = nil
				if len(batch) == 0 {
					continue
				}
				var bec *enqueueCtx
				var seqs []int64
				berr := b.store.Write(b.batching(ctx, e), func(tx *store.Tx) error {
					bec = b.newEnqueueCtx(tx)
					var err error
					seqs, err = b.enqueueAll(bec, e, batch)
					if err != nil {
						return err
					}
					if err := bec.flush(); err != nil {
						return err
					}
					if b.eventsOn() {
						b.sentEvents(tx, e, batch, seqs)
						bec.registerEvents()
					}
					return nil
				})
				if berr != nil {
					if isIsolatedSendError(berr) {
						results[i].Err = berr
						continue
					}
					mapped := entityGone(berr, e)
					spanErr = mapped
					for k := i; k < len(results); k++ {
						if results[k].Err == nil {
							results[k].Seqs = nil
							results[k].Err = mapped
						}
					}
					break
				}
				results[i].Seqs = seqs
				committed = true
				lastNowMs = bec.now.UnixMilli()
				totalDuplicates += bec.duplicates
				bec.finish()
			}
			break
		}
		if werr != nil {
			mapped := entityGone(werr, e)
			spanErr = mapped
			for i := range results {
				if results[i].Err == nil {
					results[i].Seqs = nil
					results[i].Err = mapped
				}
			}
			b.recordSendManyMetrics(e, batches, results)
			return results
		}
		committed = true
		lastNowMs = ec.now.UnixMilli()
		totalDuplicates += ec.duplicates
		ec.finish()
		break
	}
	if committed {
		b.touch(e, lastNowMs)
	}
	b.recordSendManyMetrics(e, batches, results)
	if telemetry.Enabled() {
		totalMsgs := 0
		size := 0
		for i, batch := range batches {
			if results[i].Err != nil {
				continue
			}
			totalMsgs += len(batch)
			for _, m := range batch {
				size += len(m.Payload)
				telemetry.Record(ctx, telemetry.MessageSize, float64(len(m.Payload)))
			}
		}
		span := trace.SpanFromContext(ctx)
		span.SetAttributes(attribute.Int("osb.count", totalMsgs), attribute.Int("osb.bytes", size))
		if totalDuplicates > 0 {
			span.SetAttributes(attribute.Int("osb.duplicates", totalDuplicates))
			telemetry.Add(ctx, telemetry.DuplicatesDropped, int64(totalDuplicates), telemetry.Entity(e.DisplayPath()))
		}
	}
	return results
}

func (b *Broker) recordBatchError(e *Entity, count int, err error) {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return
	}
	var throttled, userErr, srvErr int
	switch {
	case errors.Is(err, ErrQuotaExceeded):
		throttled = count
	case isUserError(err):
		userErr = count
	default:
		srvErr = count
	}
	b.recordBatchRequests(e, 0, throttled, userErr, srvErr, "", 0)
}

func (b *Broker) recordSendManyMetrics(e *Entity, batches [][]IncomingMessage, results []SendResult) {
	var okN, throttledN, userErrN, serverErrN, sentMsgs int
	for i, r := range results {
		switch {
		case r.Err == nil:
			okN++
			sentMsgs += len(batches[i])
		case errors.Is(r.Err, context.Canceled) || errors.Is(r.Err, context.DeadlineExceeded):
		case errors.Is(r.Err, ErrQuotaExceeded):
			throttledN++
		case isUserError(r.Err):
			userErrN++
		default:
			serverErrN++
		}
	}
	b.recordBatchRequests(e, okN, throttledN, userErrN, serverErrN, metrics.IncomingMessages, sentMsgs)
}

// errRetrySendMany triggers a clean SQLite transaction rollback in SendMany
// when a batch fails with an isolated error after writing to duplicates.
var errRetrySendMany = errors.New("broker: retry send_many after dedup rollback")

// canPreallocSeq reports whether reserving one contiguous sequence block of
// len(msgs) on e ahead of time preserves monotonic sequence ordering.
func canPreallocSeq(rt *routes, e *Entity) bool {
	if e.Properties.ForwardTo != "" || e.Properties.RequiresDuplicateDetection {
		return false
	}
	if e.Kind != KindTopic {
		return true
	}
	if rt == nil {
		return false
	}
	for _, sr := range rt.subs[e.id] {
		if sr.extraSeq {
			return false
		}
	}
	return true
}

// isIsolatedSendError reports whether err is a per-delivery validation/quota
// failure rather than a store/entity failure that must abort the transaction.
func isIsolatedSendError(err error) bool {
	return errors.Is(err, ErrQuotaExceeded) ||
		errors.Is(err, ErrSessionRequired) ||
		errors.Is(err, ErrInvalidOperation) ||
		errors.Is(err, ErrMessageTooLarge)
}

func (b *Broker) recordSendTelemetry(ctx context.Context, e *Entity, msgs []IncomingMessage, ec *enqueueCtx) {
	span := trace.SpanFromContext(ctx)
	size := 0
	for _, m := range msgs {
		size += len(m.Payload)
		telemetry.Record(ctx, telemetry.MessageSize, float64(len(m.Payload)))
	}
	span.SetAttributes(attribute.Int("osb.count", len(msgs)), attribute.Int("osb.bytes", size))
	if e.Kind == KindTopic {
		span.SetAttributes(
			attribute.Int("osb.route.subscriptions", ec.subsEvaluated), attribute.Int("osb.route.matched", ec.subsMatched),
			attribute.Int("osb.route.filter_errors", ec.filterErrors))
	}
	if ec.duplicates > 0 {
		span.SetAttributes(attribute.Int("osb.duplicates", ec.duplicates))
		telemetry.Add(ctx, telemetry.DuplicatesDropped, int64(ec.duplicates), telemetry.Entity(e.DisplayPath()))
	}
	now := time.Now()
	for _, m := range msgs {
		if m.ScheduledEnqueueTime.After(now) {
			telemetry.Add(ctx, telemetry.MessagesScheduled, 1, attribute.String("event", "sent"))
		}
	}
}

func (b *Broker) resolveSendEntity(rt *routes, address string) (*Entity, error) {
	p, sq := splitAddress(address)
	var e *Entity
	if rt != nil {
		e = rt.byPath[p]
	}
	if e == nil {
		return nil, fmt.Errorf("%w: %s", ErrEntityNotFound, address)
	}
	if sq != SubqueueActive || e.Kind == KindSubscription {
		return e, fmt.Errorf("%w: cannot send to %s", ErrInvalidOperation, Address{Entity: e, Subqueue: sq})
	}
	if err := checkStatus(e, true); err != nil {
		return e, err
	}
	return e, nil
}

func validateSendBatch(e *Entity, msgs []IncomingMessage) error {
	if err := validatePartitioned(e, msgs); err != nil {
		return err
	}
	if limit := e.Properties.MaxMessageSizeInKilobytes * 1024; limit > 0 {
		for _, m := range msgs {
			if int64(len(m.Payload)) > limit {
				return fmt.Errorf("%w: the message is %d bytes; %s accepts up to %d KB", ErrMessageTooLarge, len(m.Payload), e.DisplayPath(), e.Properties.MaxMessageSizeInKilobytes)
			}
		}
	}
	return nil
}

// sendTarget resolves the queue or topic that address names and checks that
// it accepts msgs.
func (b *Broker) sendTarget(address string, msgs []IncomingMessage) (*Entity, error) {
	return b.sendTargetFrom(b.routes.Load(), address, msgs)
}

func (b *Broker) sendTargetFrom(rt *routes, address string, msgs []IncomingMessage) (*Entity, error) {
	e, err := b.resolveSendEntity(rt, address)
	if err != nil {
		return e, err
	}
	if err := validateSendBatch(e, msgs); err != nil {
		return e, err
	}
	return e, nil
}

// enqueueAll enqueues msgs on e inside the transaction of ec and returns
// their sequence numbers.
func (b *Broker) enqueueAll(ec *enqueueCtx, e *Entity, msgs []IncomingMessage) ([]int64, error) {
	seqs := make([]int64, len(msgs))
	if len(msgs) > 1 && canPreallocSeq(ec.rt, e) {
		// One sequence reservation for the whole batch (queues and topics
		// whose subscriptions cannot allocate extra topic sequence numbers).
		first, err := ec.tx.AllocSequence(e.id, len(msgs))
		if err != nil {
			return nil, err
		}
		ec.seqs = map[int64]*seqRange{e.id: {next: first, left: int64(len(msgs))}}
	}
	for i, m := range msgs {
		seq, err := b.enqueue(ec, e, &outgoing{IncomingMessage: m}, 0)
		if err != nil {
			return nil, err
		}
		seqs[i] = seq
	}
	return seqs, nil
}

// enqueueCtx collects the effects of enqueuing inside one transaction.
type enqueueCtx struct {
	b       *Broker
	tx      *store.Tx
	rt      *routes
	now     time.Time
	changed []int64
	// seqs are sequence numbers reserved ahead for a batch.
	seqs map[int64]*seqRange
	// pending buffers inserted messages so flush writes them via multi-row
	// tx.InsertMessages (64/16/4/1).
	pending []*store.Message
	// pendingBytes tracks payload bytes currently buffered in pending per entity,
	// added on top of O(1) tx.EntitySize for exact quota checks.
	pendingBytes map[int64]int64
	// minTimerAt is the earliest Unix ms deadline (scheduled or TTL) added in
	// this transaction, or 0 if none.
	minTimerAt int64
	// dlqDepth guards against cycles between ForwardDeadLetteredMessagesTo and ForwardTo.
	dlqDepth int
	// forcedSeq, when > 0, is consumed by the next destination enqueue (for TxSchedule).
	forcedSeq int64
	// events buffers event-log callbacks when b.eventsOn() so SendMany batch
	// rollbacks never emit events for rejected deliveries.
	events []func()
	// dedupWrites counts RecordMessageID calls that mutated SQLite duplicates.
	dedupWrites int
	// filterView is reused across top-level (hops == 0) topic messages in a
	// batch so envMessage and its >16-property index maps are not re-allocated.
	filterView envMessage
	// subsEvaluated, subsMatched, duplicates and filterErrors describe the
	// routing of the send, for telemetry.
	subsEvaluated, subsMatched, duplicates, filterErrors int
}

type enqueueSnapshot struct {
	pendingLen    int
	changedLen    int
	eventsLen     int
	minTimerAt    int64
	dedupWrites   int
	subsEvaluated int
	subsMatched   int
	duplicates    int
	filterErrors  int
}

func (c *enqueueCtx) snapshot() enqueueSnapshot {
	return enqueueSnapshot{
		pendingLen:    len(c.pending),
		changedLen:    len(c.changed),
		eventsLen:     len(c.events),
		minTimerAt:    c.minTimerAt,
		dedupWrites:   c.dedupWrites,
		subsEvaluated: c.subsEvaluated,
		subsMatched:   c.subsMatched,
		duplicates:    c.duplicates,
		filterErrors:  c.filterErrors,
	}
}

func (c *enqueueCtx) rollbackTo(s enqueueSnapshot) {
	for _, row := range c.pending[s.pendingLen:] {
		c.pendingBytes[row.EntityID] -= int64(len(row.Payload))
	}
	c.pending = c.pending[:s.pendingLen]
	c.changed = c.changed[:s.changedLen]
	c.events = c.events[:s.eventsLen]
	c.minTimerAt = s.minTimerAt
	c.subsEvaluated = s.subsEvaluated
	c.subsMatched = s.subsMatched
	c.duplicates = s.duplicates
	c.filterErrors = s.filterErrors
}

type seqRange struct{ next, left int64 }

// allocSequence returns the next sequence number of entity id, from the
// range reserved for the batch if there is one.
func (c *enqueueCtx) allocSequence(id int64) (int64, error) {
	if r := c.seqs[id]; r != nil && r.left > 0 {
		seq := r.next
		r.next++
		r.left--
		return seq, nil
	}
	return c.tx.AllocSequence(id, 1)
}

func (c *enqueueCtx) recordTimer(at int64) {
	if at > 0 && (c.minTimerAt == 0 || at < c.minTimerAt) {
		c.minTimerAt = at
	}
}

func (c *enqueueCtx) markChanged(id int64) {
	c.changed = appendUniqueID(c.changed, id)
}

func (c *enqueueCtx) emit(name string, attrs ...any) {
	if c.b.eventsOn() {
		ev := c.b.events
		c.events = append(c.events, func() { ev.Info(name, attrs...) })
	}
}

func (c *enqueueCtx) registerEvents() {
	if len(c.events) == 0 {
		return
	}
	fns := c.events
	c.events = nil
	c.tx.AfterCommit(func() {
		for _, fn := range fns {
			fn()
		}
	})
}

func (c *enqueueCtx) addRow(row *store.Message) {
	c.pending = append(c.pending, row)
	if c.pendingBytes == nil {
		c.pendingBytes = make(map[int64]int64, 4)
	}
	c.pendingBytes[row.EntityID] += int64(len(row.Payload))
	if row.State == store.StateScheduled && row.VisibleAt > 0 {
		c.recordTimer(row.VisibleAt)
	}
	if row.ExpiresAt > 0 {
		c.recordTimer(row.ExpiresAt)
	}
	c.markChanged(row.EntityID)
}

// flush writes all buffered messages using chunked multi-row INSERTs.
func (c *enqueueCtx) flush() error {
	if len(c.pending) == 0 {
		return nil
	}
	if err := c.tx.InsertMessages(c.pending); err != nil {
		return err
	}
	c.pending = c.pending[:0]
	clear(c.pendingBytes)
	return nil
}

// size returns the bytes entity id holds, including rows buffered in pending.
func (c *enqueueCtx) size(id int64) (int64, error) {
	n, err := c.tx.EntitySize(id)
	if err != nil {
		return 0, err
	}
	return n + c.pendingBytes[id], nil
}

// precheckBatch catches per-batch errors (missing SessionID, queue quota) before
// any RecordMessageID write can occur for a multi-message batch in SendMany.
func (c *enqueueCtx) precheckBatch(e *Entity, batch []IncomingMessage) error {
	if e.Kind == KindQueue && e.Properties.ForwardTo == "" {
		if e.Properties.RequiresSession {
			for _, m := range batch {
				if m.SessionID == "" {
					return fmt.Errorf("%w: %s requires sessions; the message has no session id", ErrSessionRequired, e.DisplayPath())
				}
			}
		}
		if !e.Properties.RequiresDuplicateDetection {
			total := 0
			for _, m := range batch {
				total += len(m.Payload)
			}
			if full, err := c.overQuota(e, total); err != nil {
				return err
			} else if full {
				return fmt.Errorf("%w: %s is at its maximum size of %d MB", ErrQuotaExceeded, e.DisplayPath(), e.Properties.MaxSizeInMegabytes)
			}
		}
		return nil
	}
	if e.Kind == KindTopic && len(batch) > 0 {
		for _, sr := range c.rt.subs[e.id] {
			if sr.e.Properties.ForwardTo == "" && sr.e.Properties.RequiresSession && sr.all {
				for _, m := range batch {
					if m.SessionID == "" {
						return fmt.Errorf("%w: %s requires sessions; the message has no session id", ErrSessionRequired, sr.e.DisplayPath())
					}
				}
			}
		}
	}
	return nil
}

func (b *Broker) newEnqueueCtx(tx *store.Tx) *enqueueCtx {
	return &enqueueCtx{b: b, tx: tx, rt: b.routes.Load(), now: b.now()}
}

// finish wakes receivers and timers after the transaction commits.
func (c *enqueueCtx) finish() {
	c.b.notify(c.changed...)
	if c.minTimerAt > 0 {
		c.b.wakeIfBefore(c.minTimerAt)
	}
}

// outgoing is a message being routed, with its envelope decoded on demand
// for filters.
type outgoing struct {
	IncomingMessage
	env *frames.Envelope
	// origin is the internal sequence number the message had on the topic, set
	// on copies made by rule actions, for CancelScheduled.
	origin int64
	// originSeq is the public sequence number assigned at the original source
	// before forwarding / rule-action copying (for x-opt-enqueue-sequence-number).
	originSeq int64
	// deadLetterSource is set when forwarding a dead-lettered message via
	// ForwardDeadLetteredMessagesTo.
	deadLetterSource string
}

func (m *outgoing) envelope() (*frames.Envelope, error) {
	if m.env == nil {
		env, err := frames.DecodeEnvelope(m.Payload)
		if err != nil {
			return nil, err
		}
		m.env = env
	}
	return m.env, nil
}

// enqueue puts m on queue or topic e and returns its sequence number
// there, or 0 for a dropped duplicate. hops counts the forwards m went
// through.
func (b *Broker) enqueue(c *enqueueCtx, e *Entity, m *outgoing, hops int) (int64, error) {
	if e.Kind == KindQueue && e.Properties.ForwardTo == "" && e.Properties.RequiresSession && m.SessionID == "" {
		return 0, fmt.Errorf("%w: %s requires sessions; the message has no session id", ErrSessionRequired, e.DisplayPath())
	}
	if full, err := c.overQuota(e, len(m.Payload)); err != nil {
		return 0, err
	} else if full {
		return 0, fmt.Errorf("%w: %s is at its maximum size of %d MB", ErrQuotaExceeded, e.DisplayPath(), e.Properties.MaxSizeInMegabytes)
	}
	if dup, err := c.duplicate(e, m); err != nil || dup {
		if dup {
			c.duplicates++
			if b.eventsOn() {
				c.emit("duplicate", slog.String("entity", e.DisplayPath()), slog.String("id", m.MessageID))
			}
		}
		return 0, err
	}
	if e.Kind == KindQueue {
		if e.Properties.ForwardTo != "" {
			return b.forward(c, e, m, hops)
		}
		var (
			seq int64
			err error
		)
		if c.forcedSeq > 0 {
			seq, c.forcedSeq = c.forcedSeq, 0
		} else if seq, err = c.allocSequence(e.id); err != nil {
			return 0, err
		}
		return b.publicSeq(b.partitionFor(e, m, seq), seq), b.insert(c, e, e, m, seq)
	}

	var (
		seq int64
		err error
	)
	if c.forcedSeq > 0 {
		seq, c.forcedSeq = c.forcedSeq, 0
	} else if seq, err = c.allocSequence(e.id); err != nil {
		return 0, err
	}
	part := b.partitionFor(e, m, seq)
	pubSeq := b.publicSeq(part, seq)

	subs := c.rt.subs[e.id]
	visible := c.now
	state := store.StateActive
	if m.ScheduledEnqueueTime.After(c.now) {
		visible = m.ScheduledEnqueueTime
		state = store.StateScheduled
	}
	// Reuse one envMessage across all non-trivial subscriptions on this topic.
	var view *envMessage
	for _, sr := range subs {
		c.subsEvaluated++
		if sr.all {
			c.subsMatched++
			if err := b.deliverCopy(c, e, sr.e, m, seq, pubSeq, hops); err != nil {
				return 0, err
			}
			continue
		}
		if view == nil {
			env, err := m.envelope()
			if err != nil {
				return 0, err
			}
			if hops == 0 {
				view = &c.filterView
			} else {
				view = &envMessage{}
			}
			view.env = env
			view.seq = pubSeq
			view.originSeq = m.originSeq
			view.enqueued = visible.UTC()
			view.scheduled = m.ScheduledEnqueueTime.UTC()
			view.partitionKey = m.PartitionKey
			view.viaPartitionKey = m.ViaPartitionKey
			view.deadLetterSource = m.deadLetterSource
			view.state = state
			view.size = len(m.Payload)
			view.indexed = false
		}
		if expMs := expiry(visible, effectiveTTL(m.TimeToLive, e, sr.e)); expMs > 0 {
			view.expiresAt = time.UnixMilli(expMs).UTC()
		} else {
			view.expiresAt = time.Time{}
		}
		copies, err := b.route(c, sr, m, view, pubSeq, visible, state)
		if err != nil {
			return 0, err
		}
		if len(copies) > 0 {
			c.subsMatched++
		}
		for i, cp := range copies {
			cseq := seq
			if i > 0 {
				// Each copy has its own sequence number.
				if cseq, err = c.tx.AllocSequence(e.id, 1); err != nil {
					return 0, err
				}
				cp.origin = seq
			}
			if err := b.deliverCopy(c, e, sr.e, cp, cseq, pubSeq, hops); err != nil {
				return 0, err
			}
		}
	}
	return pubSeq, nil
}

// deliverCopy stores a copy routed to subscription sub, or forwards it.
func (b *Broker) deliverCopy(c *enqueueCtx, topic, sub *Entity, m *outgoing, seq, topicPubSeq int64, hops int) error {
	if sub.Properties.ForwardTo != "" {
		fm := *m
		if fm.originSeq == 0 {
			fm.originSeq = topicPubSeq
		}
		_, err := b.forward(c, sub, &fm, hops)
		return err
	}
	if sub.Properties.RequiresSession && m.SessionID == "" {
		if hops == 0 {
			return fmt.Errorf("%w: %s requires sessions; the message has no session id", ErrSessionRequired, sub.DisplayPath())
		}
		return b.deadLetterNew(c, sub, m, ReasonSessionIDNull, "Session enabled entity doesn't allow a message whose session identifier is null.")
	}
	return b.insert(c, topic, sub, m, seq)
}

// route evaluates the rules of a subscription and returns the copies it
// gets: one for the rules without actions, if any matches, and one per
// matching rule with an action. Messages whose rules fail to evaluate are
// dead-lettered.
func (b *Broker) route(c *enqueueCtx, sr *subRoute, m *outgoing, view *envMessage, pubSeq int64, visible time.Time, state int) ([]*outgoing, error) {
	var (
		plain   bool
		actions []*outgoing
		evalErr error
	)
	for _, r := range sr.rules {
		ok, err := r.match(view)
		if b.eventsOn() {
			a := []any{slog.String("entity", sr.e.DisplayPath()), slog.String("rule", r.Name), slog.Bool("matched", ok && err == nil)}
			if m.MessageID != "" {
				a = append(a, slog.String("id", m.MessageID))
			}
			if r.Filter.Kind == FilterSQL {
				a = append(a, slog.String("filter", r.Filter.SQL))
			}
			if err != nil {
				a = append(a, slog.String("error", err.Error()))
			}
			c.emit("filter", a...)
		}
		if err != nil {
			evalErr = err
			continue
		}
		if !ok {
			continue
		}
		if r.action == nil {
			plain = true
			continue
		}
		cp, err := applyAction(m, r, pubSeq, visible.UTC(), view.expiresAt, state)
		if err != nil {
			if filter.IsEvalError(err) {
				if err := b.deadLetterNew(c, sr.e, m, ReasonRuleAction, err.Error()); err != nil {
					return nil, err
				}
				continue
			}
			return nil, err
		}
		actions = append(actions, cp)
	}
	if evalErr != nil {
		c.filterErrors++
	}
	if evalErr != nil && sr.e.Properties.DeadLetteringOnFilterEvaluationExceptions {
		if err := b.deadLetterNew(c, sr.e, m, ReasonFilterEvaluation, evalErr.Error()); err != nil {
			return nil, err
		}
	}
	if plain {
		if len(actions) == 0 {
			return []*outgoing{m}, nil
		}
		out := make([]*outgoing, 1+len(actions))
		out[0] = m
		copy(out[1:], actions)
		return out, nil
	}
	return actions, nil
}

// applyAction returns a copy of m changed by the action of r, with a
// RuleName property naming the rule.
func applyAction(m *outgoing, r *compiledRule, pubSeq int64, enqueued, expiresAt time.Time, state int) (*outgoing, error) {
	var props *frames.Properties
	payload, err := frames.RewriteMessage(m.Payload, func(env *frames.Envelope) error {
		view := &envMessage{
			env:              env,
			seq:              pubSeq,
			originSeq:        m.originSeq,
			enqueued:         enqueued,
			expiresAt:        expiresAt,
			scheduled:        m.ScheduledEnqueueTime.UTC(),
			partitionKey:     m.PartitionKey,
			viaPartitionKey:  m.ViaPartitionKey,
			deadLetterSource: m.deadLetterSource,
			state:            state,
			size:             len(m.Payload),
		}
		if err := r.action.Apply(view); err != nil {
			return err
		}
		view.SetProperty(filter.User, "RuleName", r.Name)
		if _, has := env.MessageAnnotations.Get(annEnqueuedSeq); !has {
			orig := m.originSeq
			if orig == 0 {
				orig = pubSeq
			}
			env.MessageAnnotations.Set(annEnqueuedSeq, orig)
		}
		props = env.Properties
		return nil
	})
	if err != nil {
		return nil, err
	}
	cp := &outgoing{
		IncomingMessage:  m.IncomingMessage,
		originSeq:        m.originSeq,
		deadLetterSource: m.deadLetterSource,
	}
	cp.Payload = payload
	if props != nil {
		cp.MessageID = MessageIDString(props.MessageID)
		cp.SessionID = props.GroupID
	}
	return cp, nil
}

// stampAnnotations ensures x-opt-via-partition-key / x-opt-enqueue-sequence-number
// are persisted in MessageAnnotations without touching the message body.
func stampAnnotations(payload []byte, viaPartitionKey string, enqueuedSeq int64, clearTTL bool) ([]byte, error) {
	if viaPartitionKey == "" && enqueuedSeq == 0 && !clearTTL {
		return payload, nil
	}
	return frames.RewriteHeaderAnnotations(payload, func(h *frames.Header, _, msgAnn *encoding.Map) bool {
		changed := false
		if clearTTL && h.TTL != nil {
			h.TTL = nil
			changed = true
		}
		if viaPartitionKey != "" {
			if _, ok := msgAnn.Get(annViaPartitionKey); !ok {
				msgAnn.Set(annViaPartitionKey, viaPartitionKey)
				changed = true
			}
		}
		if enqueuedSeq != 0 {
			if _, ok := msgAnn.Get(annEnqueuedSeq); !ok {
				msgAnn.Set(annEnqueuedSeq, enqueuedSeq)
				changed = true
			}
		}
		return changed
	})
}

// insert stores m on target, which is the queue or a subscription of the
// topic via.
func (b *Broker) insert(c *enqueueCtx, via, target *Entity, m *outgoing, seq int64) error {
	visible := c.now
	state := store.StateActive
	if m.ScheduledEnqueueTime.After(c.now) {
		visible = m.ScheduledEnqueueTime
		state = store.StateScheduled
	}
	payload := m.Payload
	if m.ViaPartitionKey != "" {
		var err error
		payload, err = stampAnnotations(payload, m.ViaPartitionKey, 0, false)
		if err != nil {
			return err
		}
	}
	row := &store.Message{
		EntityID:         target.id,
		Seq:              seq,
		State:            state,
		SessionID:        m.SessionID,
		MessageID:        m.MessageID,
		EnqueuedAt:       visible.UnixMilli(),
		VisibleAt:        visible.UnixMilli(),
		ExpiresAt:        expiry(visible, effectiveTTL(m.TimeToLive, via, target)),
		DeadLetterSource: m.deadLetterSource,
		Payload:          payload,
		OriginSeq:        m.origin,
		Partition:        b.partitionFor(via, m, seq),
	}
	c.addRow(row)
	if b.eventsOn() && target != via {
		a := []any{slog.String("entity", target.DisplayPath()), slog.Int64("seq", b.publicSeq(row.Partition, seq)), slog.Int("bytes", len(payload))}
		if m.MessageID != "" {
			a = append(a, slog.String("id", m.MessageID))
		}
		if state == store.StateScheduled {
			a = append(a, slog.Time("scheduled", visible.UTC()))
		}
		c.emit("enqueue", a...)
	}
	return nil
}

// forward passes m from src to the entity in its ForwardTo and returns its
// sequence number there, which is what a sender to src is told: it is the
// number CancelScheduled takes. Messages that cannot be forwarded go to the
// dead-letter queue of src, as the documentation says, and get no number.
func (b *Broker) forward(c *enqueueCtx, src *Entity, m *outgoing, hops int) (int64, error) {
	target, code, desc := c.forwardTarget(src.Properties.ForwardTo, m, hops)
	if target != nil {
		full, err := c.overQuota(target, len(m.Payload))
		if err != nil {
			return 0, err
		}
		if full {
			target, code, desc = nil, ReasonForwardFailed, fmt.Sprintf("The forwarding destination %s is at its maximum size.", target.DisplayPath())
		}
	}
	if target == nil {
		return 0, b.deadLetterNew(c, src, m, code, desc)
	}
	fm := *m
	if fm.originSeq == 0 {
		srcSeq, err := c.allocSequence(src.id)
		if err != nil {
			return 0, err
		}
		fm.originSeq = b.publicSeq(b.partitionFor(src, m, srcSeq), srcSeq)
	}
	var err error
	fm.Payload, err = stampAnnotations(fm.Payload, fm.ViaPartitionKey, fm.originSeq, false)
	if err != nil {
		return 0, err
	}
	fm.env = nil
	if b.eventsOn() {
		c.emit("forward", slog.String("entity", src.DisplayPath()), slog.String("to", target.DisplayPath()), slog.String("id", m.MessageID))
	}
	return b.enqueue(c, target, &fm, hops+1)
}

// forwardTarget resolves a forwarding destination. When m cannot be
// forwarded there it returns nil with the dead-letter reason and
// description. Too many hops and a missing session id have the reasons the
// documentation lists; the other failures use ReasonForwardFailed.
func (c *enqueueCtx) forwardTarget(path string, m *outgoing, hops int) (*Entity, string, string) {
	if hops >= MaxForwardHops {
		return nil, ReasonMaxTransferHopExceeded, fmt.Sprintf("The maximum number of allowed hops when forwarding between queues exceeded the limit. This value is set to %d.", MaxForwardHops)
	}
	target := c.rt.byPath[NormalizePath(ForwardPath(path))]
	switch {
	case target == nil || target.Kind == KindSubscription:
		return nil, ReasonForwardFailed, fmt.Sprintf("The forwarding destination %s does not exist.", path)
	case checkStatus(target, true) != nil:
		return nil, ReasonForwardFailed, fmt.Sprintf("The forwarding destination %s is disabled.", target.DisplayPath())
	case target.Kind == KindQueue && target.Properties.RequiresSession && target.Properties.ForwardTo == "" && m.SessionID == "":
		return nil, ReasonSessionIDNull, "Session enabled entity doesn't allow a message whose session identifier is null."
	}
	return target, "", ""
}

// duplicate reports whether m repeats a message id that queue or topic e
// recorded within its duplicate detection window, and records the id
// otherwise. A duplicate is dropped and does not extend the window.
func (c *enqueueCtx) duplicate(e *Entity, m *outgoing) (bool, error) {
	if !e.Properties.RequiresDuplicateDetection || m.MessageID == "" {
		return false, nil
	}
	now := c.now.UnixMilli()
	since := now - e.Properties.DuplicateDetectionHistoryTimeWindow.Milliseconds()
	dup, err := c.tx.RecordMessageID(e.id, m.MessageID, now, since)
	if err == nil && !dup {
		c.dedupWrites++
	}
	return dup, err
}

// overQuota reports whether adding size bytes takes queue or topic e past
// its MaxSizeInMegabytes. A topic holds what its subscriptions hold.
func (c *enqueueCtx) overQuota(e *Entity, size int) (bool, error) {
	limit := c.b.MaxSizeBytes(e)
	if limit <= 0 {
		return false, nil
	}
	if e.Kind != KindTopic {
		n, err := c.size(e.id)
		if err != nil {
			return false, err
		}
		return n+int64(size) > limit, nil
	}
	total := int64(size)
	for _, sr := range c.rt.subs[e.id] {
		n, err := c.size(sr.e.id)
		if err != nil {
			return false, err
		}
		total += n
	}
	return total > limit, nil
}

// ForwardPath returns the entity path of a ForwardTo value, which may be a
// name or an absolute URL such as "sb://host:port/queue".
func ForwardPath(s string) string {
	_, rest, ok := strings.Cut(s, "://")
	if !ok {
		return strings.TrimPrefix(s, "/")
	}
	_, path, _ := strings.Cut(rest, "/")
	return path
}

// deadLetterNew dead-letters a message that failed routing/action/forwarding,
// honoring ForwardDeadLetteredMessagesTo before falling back to e's local DLQ.
func (b *Broker) deadLetterNew(c *enqueueCtx, e *Entity, m *outgoing, reason, desc string) error {
	c.forcedSeq = 0
	if b.eventsOn() {
		c.emit("dead-letter", slog.String("entity", e.DisplayPath()), slog.String("id", m.MessageID), slog.String("reason", reason))
	}
	if telemetry.Enabled() {
		telemetry.Add(context.Background(), telemetry.MessagesDeadLettered, 1, telemetry.Entity(e.DisplayPath()), attribute.String("reason", reason))
	}
	payload, err := frames.RewriteMessage(m.Payload, func(env *frames.Envelope) error {
		env.ApplicationProperties.Set("DeadLetterReason", reason)
		env.ApplicationProperties.Set("DeadLetterErrorDescription", desc)
		env.ApplicationPropertiesModified = true
		return nil
	})
	if err != nil {
		return err
	}
	if path := e.Properties.ForwardDeadLetteredMessagesTo; path != "" && c.dlqDepth < MaxForwardHops {
		out := &outgoing{
			IncomingMessage: IncomingMessage{
				Payload:         payload,
				MessageID:       m.MessageID,
				SessionID:       m.SessionID,
				PartitionKey:    m.PartitionKey,
				ViaPartitionKey: m.ViaPartitionKey,
			},
			originSeq:        m.originSeq,
			deadLetterSource: e.DisplayPath(),
		}
		target, _, fwdReason := c.forwardTarget(path, out, 0)
		if target != nil {
			full, err := c.overQuota(target, len(payload))
			if err != nil {
				return err
			}
			if full {
				target, fwdReason = nil, fmt.Sprintf("the destination %s is at its maximum size", target.DisplayPath())
			}
		}
		if target != nil {
			out.Payload, err = stampAnnotations(out.Payload, out.ViaPartitionKey, out.originSeq, true)
			if err != nil {
				return err
			}
			c.dlqDepth++
			_, err = b.enqueue(c, target, out, 1)
			c.dlqDepth--
			return err
		}
		b.log.Warn("keeping dead-lettered message", "entity", e.DisplayPath(), "id", m.MessageID, "reason", fwdReason)
	}
	_, err = b.parkPayload(c, e, m, payload, store.SubqueueDeadLetter)
	return err
}

// parkNew stores m directly in a dead-letter sub-queue of e, with the reason
// and description in its application properties.
func (b *Broker) parkNew(c *enqueueCtx, e *Entity, m *outgoing, subqueue int, reason, desc string) (int64, error) {
	if subqueue == store.SubqueueDeadLetter {
		if b.eventsOn() {
			c.emit("dead-letter", slog.String("entity", e.DisplayPath()), slog.String("id", m.MessageID), slog.String("reason", reason))
		}
		if telemetry.Enabled() {
			telemetry.Add(context.Background(), telemetry.MessagesDeadLettered, 1, telemetry.Entity(e.DisplayPath()), attribute.String("reason", reason))
		}
	}
	payload, err := frames.RewriteMessage(m.Payload, func(env *frames.Envelope) error {
		env.ApplicationProperties.Set("DeadLetterReason", reason)
		env.ApplicationProperties.Set("DeadLetterErrorDescription", desc)
		env.ApplicationPropertiesModified = true
		return nil
	})
	if err != nil {
		return 0, err
	}
	return b.parkPayload(c, e, m, payload, subqueue)
}

func (b *Broker) parkPayload(c *enqueueCtx, e *Entity, m *outgoing, payload []byte, subqueue int) (int64, error) {
	seqEntity := e
	if e.Kind == KindSubscription {
		// Subscriptions share the sequence of their topic.
		seqEntity = e.Topic
	}
	seq, err := c.tx.AllocSequence(seqEntity.id, 1)
	if err != nil {
		return 0, err
	}
	now := c.now.UnixMilli()
	part := b.partitionFor(seqEntity, m, seq)
	c.addRow(&store.Message{
		Partition:  part,
		EntityID:   e.id,
		Subqueue:   subqueue,
		Seq:        seq,
		SessionID:  m.SessionID,
		MessageID:  m.MessageID,
		EnqueuedAt: now,
		VisibleAt:  now,
		Payload:    payload,
	})
	return b.publicSeq(part, seq), nil
}

// forwardDeadLetter passes a message being dead-lettered on e to the
// entity in its ForwardDeadLetteredMessagesTo. It reports false, leaving
// m alone, when there is no valid destination.
func (b *Broker) forwardDeadLetter(c *enqueueCtx, e *Entity, m *store.Message, payload []byte) (bool, error) {
	path := e.Properties.ForwardDeadLetteredMessagesTo
	if path == "" || c.dlqDepth >= MaxForwardHops {
		return false, nil
	}
	out := &outgoing{
		IncomingMessage: IncomingMessage{
			Payload:   payload,
			MessageID: m.MessageID,
			SessionID: m.SessionID,
			// TimeToLive is intentionally 0 so destination DefaultMessageTimeToLive applies
			// and expired messages do not immediately re-expire in the DLQ target.
		},
		originSeq:        publicSeqOf(m.Partition, m.Seq),
		deadLetterSource: e.DisplayPath(),
	}
	// Preserve PartitionKey and ViaPartitionKey from stored MessageAnnotations.
	if env, err := out.envelope(); err == nil {
		if v, ok := env.MessageAnnotations.Get(annPartitionKey); ok {
			out.PartitionKey, _ = v.(string)
		}
		if v, ok := env.MessageAnnotations.Get(annViaPartitionKey); ok {
			out.ViaPartitionKey, _ = v.(string)
		}
	}
	target, _, reason := c.forwardTarget(path, out, 0)
	if target != nil {
		full, err := c.overQuota(target, len(payload))
		if err != nil {
			return false, err
		}
		if full {
			target, reason = nil, fmt.Sprintf("the destination %s is at its maximum size", target.DisplayPath())
		}
	}
	if target == nil {
		b.log.Warn("keeping dead-lettered message", "entity", e.DisplayPath(), "seq", m.Seq, "reason", reason)
		return false, nil
	}
	// Clear any expired/original Header.TTL and record x-opt-enqueue-sequence-number.
	var err error
	out.Payload, err = stampAnnotations(out.Payload, out.ViaPartitionKey, out.originSeq, true)
	if err != nil {
		return false, err
	}
	out.env = nil
	if err := c.tx.DeleteMessage(m.ID); err != nil {
		return false, err
	}
	c.dlqDepth++
	_, err = b.enqueue(c, target, out, 1)
	c.dlqDepth--
	if err != nil {
		return false, err
	}
	if err := c.flush(); err != nil {
		return false, err
	}
	return true, nil
}

// MessageIDString formats any AMQP message-id type as text, the form
// Service Bus uses for duplicate detection and filters.
func MessageIDString(id any) string {
	switch id := id.(type) {
	case nil:
		return ""
	case string:
		return id
	case encoding.UUID:
		return filter.GUID(id).String()
	case uint64:
		return fmt.Sprint(id)
	case []byte:
		return fmt.Sprintf("%x", id)
	}
	return fmt.Sprint(id)
}

// effectiveTTL applies the entity defaults: a message lives no longer than
// the default time to live of its topic and subscription (or queue).
func effectiveTTL(msgTTL time.Duration, sendEntity, target *Entity) time.Duration {
	ttl := Infinite
	if msgTTL > 0 {
		ttl = msgTTL
	}
	ttl = min(ttl, sendEntity.Properties.DefaultMessageTimeToLive)
	if target != sendEntity {
		ttl = min(ttl, target.Properties.DefaultMessageTimeToLive)
	}
	return ttl
}

// expiry returns the Unix millisecond expiry time, or 0 for never.
func expiry(from time.Time, ttl time.Duration) int64 {
	if ttl >= Infinite {
		return 0
	}
	const maxMillis = 1<<62 - 1
	ms := from.UnixMilli()
	ttlMs := ttl.Milliseconds()
	if ttlMs > maxMillis-ms {
		return 0
	}
	return ms + ttlMs
}

// TransferDeadLetter stores messages in the transfer dead-letter queue of
// the queue or subscription at path, with the reason and description in
// their application properties, and returns their sequence numbers. The
// messaging engine puts a message there when it cannot transfer it to
// another entity in a send-via transaction; this exposes the sub-queue to
// tests and to those transactions.
func (b *Broker) TransferDeadLetter(ctx context.Context, path string, msgs []IncomingMessage, reason, desc string) (_ []int64, err error) {
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.transfer_dead_letter", telemetry.Entity(path))
		defer done(&err)
	}
	rt := b.routes.Load()
	var e *Entity
	if rt != nil {
		e = rt.byPath[NormalizePath(path)]
	}
	if e == nil || e.Kind == KindTopic {
		return nil, fmt.Errorf("%w: %s is not a queue or subscription", ErrEntityNotFound, path)
	}
	seqs := make([]int64, len(msgs))
	var ec *enqueueCtx
	err = b.store.Write(ctx, func(tx *store.Tx) error {
		ec = b.newEnqueueCtx(tx)
		for i, m := range msgs {
			seq, err := b.parkNew(ec, e, &outgoing{IncomingMessage: m}, store.SubqueueTransferDLQ, reason, desc)
			if err != nil {
				return err
			}
			seqs[i] = seq
		}
		if err := ec.flush(); err != nil {
			return err
		}
		if b.eventsOn() {
			ec.registerEvents()
		}
		return nil
	})
	if err != nil {
		return nil, entityGone(err, e)
	}
	ec.finish()
	return seqs, nil
}
