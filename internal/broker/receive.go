package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/metrics"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/store"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/telemetry"
)

// ReceiveMode selects how received messages are settled.
type ReceiveMode int

const (
	// PeekLock locks messages until they are settled or the lock expires.
	PeekLock ReceiveMode = iota
	// ReceiveAndDelete removes messages atomically inside Receive before
	// returning them (at-most-once delivery).
	ReceiveAndDelete
)

// Message state values reported to clients.
const (
	MessageStateActive    = store.StateActive
	MessageStateDeferred  = store.StateDeferred
	MessageStateScheduled = store.StateScheduled
)

// Dead-letter reasons set by the broker.
const (
	ReasonMaxDeliveryCount = "MaxDeliveryCountExceeded"
	ReasonTTLExpired       = "TTLExpiredException"
)

// Delivery is a message handed to a receiver, or returned by a peek.
type Delivery struct {
	Address        Address
	SequenceNumber int64
	// LockToken is zero for peeked and receive-and-delete messages.
	LockToken   LockToken
	LockedUntil time.Time
	EnqueuedAt  time.Time
	// ExpiresAt is zero when the message never expires.
	ExpiresAt time.Time
	// EffectiveTTL is the effective time to live (ExpiresAt - EnqueuedAt), or
	// zero when the message never expires.
	EffectiveTTL time.Duration
	// DeliveryCount counts deliveries including this one.
	DeliveryCount    int
	State            int
	SessionID        string
	DeadLetterSource string
	// OriginSeq is the original sequence number on a topic/forwarding source
	// when known (for x-opt-enqueue-sequence-number).
	OriginSeq int64
	// Partition is the message's partition id (0 on non-partitioned entities).
	Partition int
	// Partitioned reports whether the delivering entity is partitioned.
	Partitioned bool
	// Payload is the stored encoded message.
	Payload []byte
}

func newDelivery(addr Address, m *store.Message) *Delivery {
	seq := publicSeqOf(m.Partition, m.Seq)
	d := &Delivery{
		Address:          addr,
		SequenceNumber:   seq,
		EnqueuedAt:       time.UnixMilli(m.EnqueuedAt).UTC(),
		DeliveryCount:    m.DeliveryCount,
		State:            m.State,
		SessionID:        m.SessionID,
		DeadLetterSource: m.DeadLetterSource,
		Partition:        m.Partition,
		Partitioned:      addr.Entity.isPartitioned(),
		Payload:          m.Payload,
	}
	if m.OriginSeq != 0 {
		d.OriginSeq = publicSeqOf(m.Partition, m.OriginSeq)
	} else if addr.Entity != nil && addr.Entity.Kind == KindSubscription && addr.Subqueue == SubqueueActive {
		d.OriginSeq = seq
	}
	if m.ExpiresAt != 0 {
		d.ExpiresAt = time.UnixMilli(m.ExpiresAt).UTC()
		if m.ExpiresAt > m.EnqueuedAt {
			d.EffectiveTTL = time.Duration(m.ExpiresAt-m.EnqueuedAt) * time.Millisecond
		}
	}
	if m.LockToken != nil {
		copy(d.LockToken[:], m.LockToken)
		d.LockedUntil = time.UnixMilli(m.LockedUntil).UTC()
	}
	return d
}

// Receive locks and returns up to max available messages of addr in
// sequence order. In ReceiveAndDelete mode, messages are deleted directly
// inside the receive transaction before being returned. It does not wait;
// use Changed to wait for messages. Messages found expired, or past their
// max delivery count, are expired or dead-lettered on the way.
func (b *Broker) Receive(ctx context.Context, addr Address, max int, mode ReceiveMode) (_ []*Delivery, err error) {
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.receive", telemetry.Entity(addr.String()))
		defer done(&err)
	}
	return b.receive(ctx, addr, max, mode, nil)
}

// receive implements Receive and ReceiveSession. With a session lock, only
// messages of that session are delivered, and their locks expire with the
// session lock.
func (b *Broker) receive(ctx context.Context, addr Address, max int, mode ReceiveMode, session *SessionLock) ([]*Delivery, error) {
	out, err := b.doReceive(ctx, addr, max, mode, session)
	b.recordRequest(addr.Entity, err, metrics.OutgoingMessages, len(out))
	if telemetry.Enabled() {
		trace.SpanFromContext(ctx).SetAttributes(attribute.Int("osb.count", len(out)))
		now := time.Now()
		for _, d := range out {
			if d.DeliveryCount <= 1 {
				telemetry.Seconds(ctx, telemetry.TimeInQueue, now.Sub(d.EnqueuedAt))
			}
		}
	}
	return out, err
}

func (b *Broker) doReceive(ctx context.Context, addr Address, max int, mode ReceiveMode, session *SessionLock) ([]*Delivery, error) {
	e := b.current(addr.Entity)
	if e == nil {
		return nil, fmt.Errorf("%w: %s", ErrEntityNotFound, addr)
	}
	if e.Kind == KindTopic {
		return nil, fmt.Errorf("%w: cannot receive from topic %s", ErrInvalidOperation, e.DisplayPath())
	}
	if err := checkStatus(e, false); err != nil {
		return nil, err
	}
	if addr.Subqueue == SubqueueActive && e.Properties.ForwardTo != "" {
		return nil, fmt.Errorf("%w: cannot receive from %s, which forwards its messages to %s", ErrInvalidOperation, e.DisplayPath(), e.Properties.ForwardTo)
	}
	addr.Entity = e
	// A receive is activity even when it returns nothing. It is kept in
	// memory: a write for it would send every empty receive through the
	// single writer.
	nowCheck := b.nowMillis()
	b.touch(e, nowCheck)
	drained := &e.state.drained[addr.Subqueue]
	if session == nil && drained.Load() {
		// The last receive found nothing: use HasAvailable (O(1) in-memory
		// empty fast path + payload-free SQL fallback) to avoid taking the writer.
		any, err := b.store.HasAvailable(ctx, store.AvailableQuery{
			EntityID: e.id, Subqueue: int(addr.Subqueue), Now: nowCheck,
		})
		if err != nil {
			return nil, err
		}
		if !any {
			return nil, nil
		}
	}
	var (
		out        []*Delivery
		changed    []int64
		minTimerAt int64
	)
	err := b.store.Write(b.batching(ctx, e), func(tx *store.Tx) error {
		now := b.nowMillis()
		q := store.AvailableQuery{EntityID: e.id, Subqueue: int(addr.Subqueue), Now: now}
		lockUntil := now + e.Properties.LockDuration.Milliseconds()
		if session != nil {
			row, err := b.heldSession(tx, session, now)
			if err != nil {
				return err
			}
			q.Session, q.HasSession = session.SessionID, true
			lockUntil = row.LockedUntil
		}
		var (
			deleteIDs     []int64
			finalTrack    []trackedFinal
			finalUntrack  []int64
		)
		for len(out) < max {
			q.Limit = max - len(out)
			cands, err := tx.Available(q)
			if err != nil {
				return err
			}
			if len(cands) == 0 {
				break
			}
			for _, m := range cands {
				ok, err := b.prepareDelivery(tx, e, addr.Subqueue, m, now, &changed, &minTimerAt)
				if err != nil {
					return err
				}
				if !ok {
					if e.state.hasFinalLocks.Load() {
						finalUntrack = append(finalUntrack, m.Seq)
					}
					continue
				}
				m.DeliveryCount++
				if mode == ReceiveAndDelete {
					m.LockToken = nil
					m.LockedUntil = 0
					deleteIDs = append(deleteIDs, m.ID)
					if e.state.hasFinalLocks.Load() {
						finalUntrack = append(finalUntrack, m.Seq)
					}
					if b.eventsOn() {
						b.emit(tx, "receive", append(storedAttrs(e, m),
							slog.Int("delivery", m.DeliveryCount), slog.String("mode", modeName(mode)), slog.String("subqueue", subqueueName(addr.Subqueue)))...)
					}
					out = append(out, newDelivery(addr, m))
					continue
				}
				token := newLockToken()
				m.LockToken = token[:]
				m.LockedUntil = lockUntil
				if err := tx.LockMessage(m); err != nil {
					return err
				}
				if addr.Subqueue == SubqueueActive && int32(m.DeliveryCount) >= e.Properties.MaxDeliveryCount {
					finalTrack = append(finalTrack, trackedFinal{seq: m.Seq, sessionID: m.SessionID, token: token})
				}
				if b.eventsOn() {
					b.emit(tx, "receive", append(storedAttrs(e, m), lockAttr(token[:]),
						slog.Int("delivery", m.DeliveryCount), slog.String("mode", modeName(mode)), slog.String("subqueue", subqueueName(addr.Subqueue)))...)
				}
				out = append(out, newDelivery(addr, m))
			}
			if len(deleteIDs) > 0 {
				if err := tx.DeleteMessages(deleteIDs); err != nil {
					return err
				}
				deleteIDs = deleteIDs[:0]
			}
			// Fewer rows than requested means no more candidates exist.
			if len(cands) < q.Limit {
				break
			}
		}
		if len(finalTrack) > 0 || len(finalUntrack) > 0 {
			st := e.state
			tx.AfterCommit(func() {
				if len(finalUntrack) > 0 {
					st.untrackFinalSeqs(finalUntrack)
				}
				for _, f := range finalTrack {
					st.trackFinalLock(f.seq, f.sessionID, f.token)
				}
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	drained.Store(len(out) == 0)
	b.notify(changed...)
	if minTimerAt > 0 {
		b.wakeIfBefore(minTimerAt)
	}
	if mode == PeekLock && len(out) > 0 {
		b.wakeForLocks(out)
	}
	return out, nil
}

type trackedFinal struct {
	seq       int64
	sessionID string
	token     LockToken
}

func recordMinTimer(cur *int64, at int64) {
	if at > 0 && (*cur == 0 || at < *cur) {
		*cur = at
	}
}

// prepareDelivery expires or dead-letters a candidate that must not be
// delivered. It reports whether m can be delivered.
func (b *Broker) prepareDelivery(tx *store.Tx, e *Entity, sq Subqueue, m *store.Message, now int64, changed *[]int64, minTimerAt *int64) (bool, error) {
	if sq == SubqueueActive && m.ExpiresAt != 0 && m.ExpiresAt <= now {
		return false, b.expire(tx, e, m, changed, minTimerAt)
	}
	// A message whose last lock lapsed has used up a delivery attempt.
	if sq == SubqueueActive && int32(m.DeliveryCount) >= e.Properties.MaxDeliveryCount {
		desc := fmt.Sprintf("Message could not be consumed after %d delivery attempts.", e.Properties.MaxDeliveryCount)
		return false, b.deadLetter(tx, e, m, ReasonMaxDeliveryCount, desc, nil, changed, minTimerAt)
	}
	return true, nil
}

// expire removes a message whose time to live has passed, dead-lettering
// it when the entity asks for that.
func (b *Broker) expire(tx *store.Tx, e *Entity, m *store.Message, changed *[]int64, minTimerAt *int64) error {
	if b.eventsOn() {
		b.emit(tx, "expire", storedAttrs(e, m)...)
	}
	if telemetry.Enabled() {
		telemetry.Add(context.Background(), telemetry.MessagesExpired, 1, telemetry.Entity(e.DisplayPath()))
	}
	if e.Properties.DeadLetteringOnMessageExpiration {
		return b.deadLetter(tx, e, m, ReasonTTLExpired, "The message expired and was dead lettered.", nil, changed, minTimerAt)
	}
	return tx.DeleteMessage(m.ID)
}

// deadLetter moves m to the dead-letter queue of e, recording the reason
// in the message's application properties as Service Bus does.
func (b *Broker) deadLetter(tx *store.Tx, e *Entity, m *store.Message, reason, desc string, props encoding.Map, changed *[]int64, minTimerAt *int64) error {
	if b.eventsOn() {
		b.emit(tx, "dead-letter", append(storedAttrs(e, m), slog.String("reason", reason), slog.Int("delivery", m.DeliveryCount))...)
	}
	if telemetry.Enabled() {
		telemetry.Add(context.Background(), telemetry.MessagesDeadLettered, 1, telemetry.Entity(e.DisplayPath()), attribute.String("reason", reason))
	}
	payload, err := frames.RewriteMessage(m.Payload, func(env *frames.Envelope) error {
		applyProperties(env, props)
		if reason != "" {
			env.ApplicationProperties.Set("DeadLetterReason", reason)
		}
		if desc != "" {
			env.ApplicationProperties.Set("DeadLetterErrorDescription", desc)
		}
		env.ApplicationPropertiesModified = true
		return nil
	})
	if err != nil {
		return fmt.Errorf("broker: dead-lettering message %d: %w", m.Seq, err)
	}
	ec := b.newEnqueueCtx(tx)
	forwarded, err := b.forwardDeadLetter(ec, e, m, payload)
	if err != nil {
		return err
	}
	if forwarded {
		for _, id := range ec.changed {
			*changed = appendUniqueID(*changed, id)
		}
		if ec.minTimerAt > 0 {
			recordMinTimer(minTimerAt, ec.minTimerAt)
		}
		if b.eventsOn() {
			ec.registerEvents()
		}
		return nil
	}
	m.Payload = payload
	m.Subqueue = store.SubqueueDeadLetter
	m.State = store.StateActive
	m.LockToken = nil
	m.LockedUntil = 0
	// Dead-lettered messages in the local DLQ do not expire and carry no DeadLetterSource.
	m.ExpiresAt = 0
	m.DeadLetterSource = ""
	*changed = appendUniqueID(*changed, e.id)
	return tx.UpdateMessage(m)
}

// deadLetterLapsedMaxDelivery dead-letters any unlocked active-subqueue messages
// on entityID that have already reached MaxDeliveryCount after their locks lapsed.
func (b *Broker) deadLetterLapsedMaxDelivery(tx *store.Tx, rt *routes, entityID int64, now int64, changed *[]int64, minTimerAt *int64) error {
	if rt == nil {
		return nil
	}
	e := rt.byID[entityID]
	if e == nil || e.state == nil {
		return nil
	}
	st := e.state
	if st.needsDLQScan.Load() {
		return b.scanEntityMaxDelivery(tx, e, now, changed, minTimerAt)
	}
	seqs := st.finalLockSeqs("", false)
	if len(seqs) == 0 {
		return nil
	}
	return b.checkSeqsMaxDelivery(tx, e, seqs, "", false, now, changed, minTimerAt)
}

// deadLetterSessionMaxDelivery dead-letters any unlocked active-subqueue
// messages in sessionID that have reached MaxDeliveryCount after the session's
// message locks were released.
func (b *Broker) deadLetterSessionMaxDelivery(tx *store.Tx, e *Entity, sessionID string, now int64, changed *[]int64, minTimerAt *int64) error {
	if e == nil || e.state == nil {
		return nil
	}
	st := e.state
	if st.needsDLQScan.Load() {
		// Scan the whole entity once so pre-existing locks in every session
		// are tracked into finalLocks and needsDLQScan can be cleared cleanly.
		return b.scanEntityMaxDelivery(tx, e, now, changed, minTimerAt)
	}
	seqs := st.finalLockSeqs(sessionID, true)
	if len(seqs) == 0 {
		return nil
	}
	return b.checkSeqsMaxDelivery(tx, e, seqs, sessionID, true, now, changed, minTimerAt)
}

func (b *Broker) checkSeqsMaxDelivery(tx *store.Tx, e *Entity, seqs []int64, sessionID string, hasSession bool, now int64, changed *[]int64, minTimerAt *int64) error {
	var stillLocked map[int64]bool
	for start := 0; start < len(seqs); start += timerBatch {
		end := min(start+timerBatch, len(seqs))
		rows, err := tx.MessagesBySeq(e.id, store.SubqueueActive, seqs[start:end])
		if err != nil {
			return err
		}
		for _, m := range rows {
			if hasSession && m.SessionID != sessionID {
				continue
			}
			// Keep every still-locked row tracked regardless of LockedUntil:
			// when >timerBatch locks lapse together, rows 501..N still carry a
			// non-nil LockToken with LockedUntil <= now until batch 2 runs.
			if m.LockToken != nil {
				if stillLocked == nil {
					stillLocked = make(map[int64]bool, len(rows))
				}
				stillLocked[m.Seq] = true
				continue
			}
			if m.State == store.StateScheduled {
				continue
			}
			if m.ExpiresAt != 0 && m.ExpiresAt <= now {
				if err := b.expire(tx, e, m, changed, minTimerAt); err != nil {
					return err
				}
				continue
			}
			if int32(m.DeliveryCount) >= e.Properties.MaxDeliveryCount {
				desc := fmt.Sprintf("Message could not be consumed after %d delivery attempts.", e.Properties.MaxDeliveryCount)
				if err := b.deadLetter(tx, e, m, ReasonMaxDeliveryCount, desc, nil, changed, minTimerAt); err != nil {
					return err
				}
			}
		}
	}
	var toUntrack []int64
	for _, seq := range seqs {
		if !stillLocked[seq] {
			toUntrack = append(toUntrack, seq)
		}
	}
	if len(toUntrack) > 0 {
		st := e.state
		tx.AfterCommit(func() { st.untrackFinalSeqs(toUntrack) })
	}
	return nil
}

func (b *Broker) scanEntityMaxDelivery(tx *store.Tx, e *Entity, now int64, changed *[]int64, minTimerAt *int64) error {
	st := e.state
	gen := st.dlqScanGeneration()
	var (
		fromSeq int64
		retrack []trackedFinal
	)
	for {
		rows, err := tx.Peek(store.PeekQuery{
			EntityID: e.id, Subqueue: store.SubqueueActive,
			FromSeq: fromSeq, Limit: timerBatch,
		})
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			break
		}
		for _, m := range rows {
			if m.State == store.StateScheduled {
				continue
			}
			if m.LockToken != nil {
				if int32(m.DeliveryCount) >= e.Properties.MaxDeliveryCount {
					var tok LockToken
					copy(tok[:], m.LockToken)
					retrack = append(retrack, trackedFinal{seq: m.Seq, sessionID: m.SessionID, token: tok})
				}
				continue
			}
			if int32(m.DeliveryCount) >= e.Properties.MaxDeliveryCount {
				if m.ExpiresAt != 0 && m.ExpiresAt <= now {
					if err := b.expire(tx, e, m, changed, minTimerAt); err != nil {
						return err
					}
					continue
				}
				desc := fmt.Sprintf("Message could not be consumed after %d delivery attempts.", e.Properties.MaxDeliveryCount)
				if err := b.deadLetter(tx, e, m, ReasonMaxDeliveryCount, desc, nil, changed, minTimerAt); err != nil {
					return err
				}
			}
		}
		if len(rows) < timerBatch {
			break
		}
		fromSeq = rows[len(rows)-1].Seq + 1
	}
	tx.AfterCommit(func() { st.completeDLQScan(gen, retrack) })
	return nil
}

// applyProperties merges props into the application properties.
func applyProperties(env *frames.Envelope, props encoding.Map) {
	for _, p := range props {
		env.ApplicationProperties.Set(p.Key, p.Value)
		env.ApplicationPropertiesModified = true
	}
}

// lockedMessageWith returns the message locked with token on addr, failing
// with ErrLockLost if the lock is unknown or has expired. When payload is
// false, the header is served from the in-memory lock cache without SQL.
func (b *Broker) lockedMessageWith(tx *store.Tx, addr Address, token LockToken, now int64, payload bool) (*store.Message, error) {
	byLock := tx.MessageHeaderByLock
	if payload {
		byLock = tx.MessageByLock
	}
	m, err := byLock(token[:])
	if errors.Is(err, store.ErrNotFound) || err == nil && (m.EntityID != addr.Entity.id || m.Subqueue != int(addr.Subqueue)) {
		return nil, fmt.Errorf("%w: lock %s is not held on %s", ErrLockLost, token, addr)
	}
	if err != nil {
		return nil, err
	}
	if m.LockedUntil <= now {
		return nil, fmt.Errorf("%w: lock %s on %s expired", ErrLockLost, token, addr)
	}
	return m, nil
}

// settleWith runs fn on the message locked with token, optionally loading the payload.
func (b *Broker) settleWith(ctx context.Context, addr Address, token LockToken, payload bool, s Settlement) (err error) {
	defer func() { b.request(addr.Entity, err) }()
	e := b.current(addr.Entity)
	if e == nil {
		return fmt.Errorf("%w: %s", ErrEntityNotFound, addr)
	}
	addr.Entity = e
	var (
		changed    []int64
		minTimerAt int64
	)
	err = b.store.Write(b.batching(ctx, e), func(tx *store.Tx) error {
		now := b.nowMillis()
		m, err := b.lockedMessageWith(tx, addr, token, now, payload)
		if err != nil {
			return err
		}
		if err := b.applySettlement(tx, e, addr.Subqueue, m, s, now, &changed, &minTimerAt); err != nil {
			return err
		}
		if e.state != nil && e.state.hasFinalLocks.Load() {
			st, seq := e.state, m.Seq
			tx.AfterCommit(func() { st.untrackFinalLock(seq, token) })
		}
		return nil
	})
	if err != nil {
		return err
	}
	b.notify(changed...)
	if minTimerAt > 0 {
		b.wakeIfBefore(minTimerAt)
	}
	return nil
}

// SettleKind is how a received message is settled.
type SettleKind int

// Ways to settle a locked message.
const (
	SettleComplete SettleKind = iota
	SettleAbandon
	SettleRelease
	SettleDefer
	SettleDeadLetter
)

// Settlement describes the settlement of one locked message.
type Settlement struct {
	Kind SettleKind
	// Props are applied to the message's application properties by Abandon,
	// Defer and DeadLetter.
	Props encoding.Map
	// Reason and Description go with a dead-lettered message.
	Reason, Description string
}

// BatchSettlement pairs a lock token with the settlement to apply to it.
type BatchSettlement struct {
	Token      LockToken
	Settlement Settlement
}

func settlementNeedsPayload(s Settlement) bool {
	return s.Kind == SettleDeadLetter || len(s.Props) > 0
}

// applySettlement performs s on locked message m inside tx. When m was loaded
// header-only (m.Payload == nil), payload is fetched on demand only if needed.
func (b *Broker) applySettlement(tx *store.Tx, e *Entity, sq Subqueue, m *store.Message, s Settlement, now int64, changed *[]int64, minTimerAt *int64) error {
	if telemetry.Enabled() && s.Kind != SettleRelease {
		ctx := context.Background()
		telemetry.Record(ctx, telemetry.DeliveryCount, float64(m.DeliveryCount), attribute.Int("kind", int(s.Kind)))
		if m.LockedUntil > 0 && e.Properties.LockDuration > 0 {
			held := time.Duration(now-(m.LockedUntil-e.Properties.LockDuration.Milliseconds())) * time.Millisecond
			telemetry.Seconds(ctx, telemetry.LockHeld, held)
		}
	}
	if b.eventsOn() && s.Kind != SettleDeadLetter {
		b.emit(tx, settleName(s.Kind), append(storedAttrs(e, m), slog.Int("delivery", m.DeliveryCount))...)
	}
	switch s.Kind {
	case SettleComplete:
		return tx.DeleteMessage(m.ID)
	case SettleAbandon:
		needDLQ := sq == SubqueueActive && int32(m.DeliveryCount) >= e.Properties.MaxDeliveryCount
		if len(s.Props) > 0 || needDLQ {
			if m.Payload == nil {
				var err error
				m.Payload, err = tx.MessagePayload(m.ID)
				if err != nil {
					return err
				}
			}
		}
		if err := rewriteProperties(m, s.Props); err != nil {
			return err
		}
		if needDLQ {
			desc := fmt.Sprintf("Message could not be consumed after %d delivery attempts.", e.Properties.MaxDeliveryCount)
			return b.deadLetter(tx, e, m, ReasonMaxDeliveryCount, desc, nil, changed, minTimerAt)
		}
		m.LockToken = nil
		m.LockedUntil = 0
		*changed = appendUniqueID(*changed, e.id)
		if len(s.Props) > 0 {
			return tx.UpdateMessage(m)
		}
		return tx.UnlockMessage(m)
	case SettleRelease:
		m.LockToken = nil
		m.LockedUntil = 0
		m.DeliveryCount = max(0, m.DeliveryCount-1)
		*changed = appendUniqueID(*changed, e.id)
		return tx.UnlockMessage(m)
	case SettleDefer:
		if len(s.Props) == 0 {
			return tx.DeferMessage(m.ID)
		}
		if m.Payload == nil {
			var err error
			m.Payload, err = tx.MessagePayload(m.ID)
			if err != nil {
				return err
			}
		}
		if err := rewriteProperties(m, s.Props); err != nil {
			return err
		}
		m.State = store.StateDeferred
		m.LockToken = nil
		m.LockedUntil = 0
		return tx.UpdateMessage(m)
	case SettleDeadLetter:
		if m.Payload == nil {
			var err error
			m.Payload, err = tx.MessagePayload(m.ID)
			if err != nil {
				return err
			}
		}
		return b.deadLetter(tx, e, m, s.Reason, s.Description, s.Props, changed, minTimerAt)
	}
	return fmt.Errorf("%w: unknown settlement %d", ErrInvalidOperation, s.Kind)
}

// SettleBatch applies settlements on addr in a single database write
// transaction with per-item error isolation: an invalid or expired lock token
// (ErrLockLost) fails only its own slot and never prevents valid siblings from
// settling. Contiguous SettleComplete runs use chunked CompleteBatch deletes.
// Returns a per-item error slice matching items in length/order, or a non-nil
// batch error if the entity does not exist or the transaction failed.
func (b *Broker) SettleBatch(ctx context.Context, addr Address, items []BatchSettlement) (errs []error, batchErr error) {
	if len(items) == 0 {
		return nil, nil
	}
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.settle_batch", telemetry.Entity(addr.String()))
		defer done(&batchErr)
	}
	e := b.current(addr.Entity)
	if e == nil {
		batchErr = fmt.Errorf("%w: %s", ErrEntityNotFound, addr)
		b.recordBatchError(addr.Entity, len(items), batchErr)
		return nil, batchErr
	}
	addr.Entity = e
	errs = make([]error, len(items))
	var (
		changed    []int64
		minTimerAt int64
		completedN int64
		abandonedN int64
		deferredN  int64
	)
	batchErr = b.store.Write(b.batching(ctx, e), func(tx *store.Tx) error {
		now := b.nowMillis()
		changed = changed[:0]
		minTimerAt = 0
		completedN, abandonedN, deferredN = 0, 0, 0
		var finalUntrack []int64
		trackFinal := e.state != nil && e.state.hasFinalLocks.Load()

		for i := 0; i < len(items); {
			// Batch contiguous SettleComplete runs through CompleteBatch.
			if items[i].Settlement.Kind == SettleComplete {
				start := i
				for i < len(items) && items[i].Settlement.Kind == SettleComplete {
					i++
				}
				n := i - start
				var tokBuf [64][]byte
				var tokens [][]byte
				if n <= len(tokBuf) {
					tokens = tokBuf[:n]
				} else {
					tokens = make([][]byte, n)
				}
				for j := range n {
					tokens[j] = items[start+j].Token[:]
				}
				res, err := tx.CompleteBatch(e.id, int(addr.Subqueue), tokens, now)
				if err != nil {
					return err
				}
				for j, r := range res {
					idx := start + j
					if r.Err != nil {
						if r.Expired {
							errs[idx] = fmt.Errorf("%w: lock %s on %s expired", ErrLockLost, items[idx].Token, addr)
						} else {
							errs[idx] = fmt.Errorf("%w: lock %s is not held on %s", ErrLockLost, items[idx].Token, addr)
						}
						continue
					}
					completedN++
					if trackFinal && r.Message != nil {
						finalUntrack = append(finalUntrack, r.Message.Seq)
					}
					if b.eventsOn() && r.Message != nil {
						b.emit(tx, "complete", append(storedAttrs(e, r.Message), slog.Int("delivery", r.Message.DeliveryCount))...)
					}
					if telemetry.Enabled() && r.Message != nil {
						tctx := context.Background()
						telemetry.Record(tctx, telemetry.DeliveryCount, float64(r.Message.DeliveryCount), attribute.Int("kind", int(SettleComplete)))
						if r.Message.LockedUntil > 0 && e.Properties.LockDuration > 0 {
							held := time.Duration(now-(r.Message.LockedUntil-e.Properties.LockDuration.Milliseconds())) * time.Millisecond
							telemetry.Seconds(tctx, telemetry.LockHeld, held)
						}
					}
				}
				continue
			}

			item := items[i]
			m, err := b.lockedMessageWith(tx, addr, item.Token, now, settlementNeedsPayload(item.Settlement))
			if err != nil {
				if errors.Is(err, ErrLockLost) {
					errs[i] = err
					i++
					continue
				}
				return err
			}
			if err := b.applySettlement(tx, e, addr.Subqueue, m, item.Settlement, now, &changed, &minTimerAt); err != nil {
				if errors.Is(err, ErrInvalidOperation) {
					errs[i] = err
					i++
					continue
				}
				return err
			}
			if trackFinal {
				finalUntrack = append(finalUntrack, m.Seq)
			}
			switch item.Settlement.Kind {
			case SettleAbandon:
				abandonedN++
			case SettleDefer:
				deferredN++
			}
			i++
		}

		if len(finalUntrack) > 0 {
			st := e.state
			tx.AfterCommit(func() { st.untrackFinalSeqs(finalUntrack) })
		}
		return nil
	})
	if batchErr != nil {
		b.recordBatchError(e, len(items), batchErr)
		return nil, batchErr
	}
	b.notify(changed...)
	if minTimerAt > 0 {
		b.wakeIfBefore(minTimerAt)
	}
	var okN, throttledN, userErrN, serverErrN int
	for _, err := range errs {
		switch {
		case err == nil:
			okN++
		case errors.Is(err, ErrQuotaExceeded):
			throttledN++
		case isUserError(err):
			userErrN++
		default:
			serverErrN++
		}
	}
	b.recordBatchRequests(e, okN, throttledN, userErrN, serverErrN, "", 0)
	if telemetry.Enabled() {
		entAttr := telemetry.Entity(addr.String())
		if completedN > 0 {
			telemetry.Add(ctx, telemetry.MessagesCompleted, completedN, entAttr)
		}
		if abandonedN > 0 {
			telemetry.Add(ctx, telemetry.MessagesAbandoned, abandonedN, entAttr)
		}
		if deferredN > 0 {
			telemetry.Add(ctx, telemetry.MessagesDeferred, deferredN, entAttr)
		}
	}
	return errs, nil
}

// SettleAll applies s to every lock token in tokens atomically in a single
// database write transaction: either every token settles, or none do and the
// first error (such as ErrLockLost) is returned. Used by $management
// com.microsoft:update-disposition, which reports one status for all tokens.
func (b *Broker) SettleAll(ctx context.Context, addr Address, tokens []LockToken, s Settlement) (err error) {
	if len(tokens) == 0 {
		return nil
	}
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.settle_all", telemetry.Entity(addr.String()))
		defer done(&err)
	}
	defer func() { b.request(addr.Entity, err) }()
	e := b.current(addr.Entity)
	if e == nil {
		return fmt.Errorf("%w: %s", ErrEntityNotFound, addr)
	}
	addr.Entity = e
	var (
		changed    []int64
		minTimerAt int64
	)
	err = b.store.Write(b.batching(ctx, e), func(tx *store.Tx) error {
		now := b.nowMillis()
		changed = changed[:0]
		minTimerAt = 0
		var finalUntrack []int64
		trackFinal := e.state != nil && e.state.hasFinalLocks.Load()

		if s.Kind == SettleComplete {
			deleteIDs := make([]int64, 0, len(tokens))
			var seen map[LockToken]struct{}
			if len(tokens) > 16 {
				seen = make(map[LockToken]struct{}, len(tokens))
			}
			for i, tok := range tokens {
				if seen != nil {
					if _, dup := seen[tok]; dup {
						return fmt.Errorf("%w: lock %s is not held on %s", ErrLockLost, tok, addr)
					}
					seen[tok] = struct{}{}
				} else {
					for j := range i {
						if tokens[j] == tok {
							return fmt.Errorf("%w: lock %s is not held on %s", ErrLockLost, tok, addr)
						}
					}
				}
				m, err := b.lockedMessageWith(tx, addr, tok, now, false)
				if err != nil {
					return err
				}
				deleteIDs = append(deleteIDs, m.ID)
				if trackFinal {
					finalUntrack = append(finalUntrack, m.Seq)
				}
				if b.eventsOn() {
					b.emit(tx, "complete", append(storedAttrs(e, m), slog.Int("delivery", m.DeliveryCount))...)
				}
				if telemetry.Enabled() {
					tctx := context.Background()
					telemetry.Record(tctx, telemetry.DeliveryCount, float64(m.DeliveryCount), attribute.Int("kind", int(SettleComplete)))
					if m.LockedUntil > 0 && e.Properties.LockDuration > 0 {
						held := time.Duration(now-(m.LockedUntil-e.Properties.LockDuration.Milliseconds())) * time.Millisecond
						telemetry.Seconds(tctx, telemetry.LockHeld, held)
					}
				}
			}
			if err := tx.DeleteMessages(deleteIDs); err != nil {
				return err
			}
		} else {
			needPayload := settlementNeedsPayload(s)
			for _, tok := range tokens {
				m, err := b.lockedMessageWith(tx, addr, tok, now, needPayload)
				if err != nil {
					return err
				}
				if err := b.applySettlement(tx, e, addr.Subqueue, m, s, now, &changed, &minTimerAt); err != nil {
					return err
				}
				if trackFinal {
					finalUntrack = append(finalUntrack, m.Seq)
				}
			}
		}
		if len(finalUntrack) > 0 {
			st := e.state
			tx.AfterCommit(func() { st.untrackFinalSeqs(finalUntrack) })
		}
		return nil
	})
	if err != nil {
		return err
	}
	b.notify(changed...)
	if minTimerAt > 0 {
		b.wakeIfBefore(minTimerAt)
	}
	if telemetry.Enabled() {
		entAttr := telemetry.Entity(addr.String())
		n := int64(len(tokens))
		switch s.Kind {
		case SettleComplete:
			telemetry.Add(ctx, telemetry.MessagesCompleted, n, entAttr)
		case SettleAbandon:
			telemetry.Add(ctx, telemetry.MessagesAbandoned, n, entAttr)
		case SettleDefer:
			telemetry.Add(ctx, telemetry.MessagesDeferred, n, entAttr)
		}
	}
	return nil
}

// Complete removes a locked message.
func (b *Broker) Complete(ctx context.Context, addr Address, token LockToken) (err error) {
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.complete", telemetry.Entity(addr.String()))
		defer done(&err)
	}
	err = b.settleWith(ctx, addr, token, false, Settlement{Kind: SettleComplete})
	if err == nil && telemetry.Enabled() {
		telemetry.Add(ctx, telemetry.MessagesCompleted, 1, telemetry.Entity(addr.String()))
	}
	return err
}

// Abandon unlocks a message so it can be delivered again, applying props
// to its application properties. A message that reached its max delivery
// count is dead-lettered instead.
func (b *Broker) Abandon(ctx context.Context, addr Address, token LockToken, props encoding.Map) (err error) {
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.abandon", telemetry.Entity(addr.String()))
		defer done(&err)
	}
	err = b.settleWith(ctx, addr, token, len(props) > 0, Settlement{Kind: SettleAbandon, Props: props})
	if err == nil && telemetry.Enabled() {
		telemetry.Add(ctx, telemetry.MessagesAbandoned, 1, telemetry.Entity(addr.String()))
	}
	return err
}

// Release unlocks a message without counting the delivery, for messages
// the client received but never handed to the application.
func (b *Broker) Release(ctx context.Context, addr Address, token LockToken) (err error) {
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.release", telemetry.Entity(addr.String()))
		defer done(&err)
	}
	return b.settleWith(ctx, addr, token, false, Settlement{Kind: SettleRelease})
}

// Defer sets a message aside; it can then only be received by sequence
// number.
func (b *Broker) Defer(ctx context.Context, addr Address, token LockToken, props encoding.Map) (err error) {
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.defer", telemetry.Entity(addr.String()))
		defer done(&err)
	}
	err = b.settleWith(ctx, addr, token, len(props) > 0, Settlement{Kind: SettleDefer, Props: props})
	if err == nil && telemetry.Enabled() {
		telemetry.Add(ctx, telemetry.MessagesDeferred, 1, telemetry.Entity(addr.String()))
	}
	return err
}

// DeadLetter moves a locked message to the dead-letter queue.
func (b *Broker) DeadLetter(ctx context.Context, addr Address, token LockToken, reason, description string, props encoding.Map) (err error) {
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.dead_letter", telemetry.Entity(addr.String()))
		defer done(&err)
	}
	return b.settleWith(ctx, addr, token, true, Settlement{Kind: SettleDeadLetter, Reason: reason, Description: description, Props: props})
}

func rewriteProperties(m *store.Message, props encoding.Map) error {
	if len(props) == 0 {
		return nil
	}
	payload, err := frames.RewriteMessage(m.Payload, func(env *frames.Envelope) error {
		applyProperties(env, props)
		return nil
	})
	if err != nil {
		return fmt.Errorf("broker: modifying message %d: %w", m.Seq, err)
	}
	m.Payload = payload
	return nil
}

// RenewLocks extends message locks by the entity's lock duration and
// returns the new expiry times.
func (b *Broker) RenewLocks(ctx context.Context, addr Address, tokens []LockToken) (_ []time.Time, err error) {
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.renew_locks", telemetry.Entity(addr.String()))
		defer done(&err)
	}
	out, err := b.renewLocks(ctx, addr, tokens)
	b.request(addr.Entity, err)
	return out, err
}

func (b *Broker) renewLocks(ctx context.Context, addr Address, tokens []LockToken) ([]time.Time, error) {
	e := b.current(addr.Entity)
	if e == nil {
		return nil, fmt.Errorf("%w: %s", ErrEntityNotFound, addr)
	}
	addr.Entity = e
	out := make([]time.Time, len(tokens))
	err := b.store.Write(ctx, func(tx *store.Tx) error {
		now := b.nowMillis()
		for i, tok := range tokens {
			m, err := b.lockedMessageWith(tx, addr, tok, now, false)
			if err != nil {
				return err
			}
			m.LockedUntil = now + e.Properties.LockDuration.Milliseconds()
			if err := tx.RenewMessageLock(m); err != nil {
				return err
			}
			out[i] = time.UnixMilli(m.LockedUntil).UTC()
		}
		if b.eventsOn() {
			b.emit(tx, "renew-lock", slog.String("entity", e.DisplayPath()), slog.Int("count", len(tokens)))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	// A renewed lock expires later than the deadline the timer loop waits
	// for, so there is nothing to recompute.
	return out, nil
}

func modeName(m ReceiveMode) string {
	if m == ReceiveAndDelete {
		return "receive-and-delete"
	}
	return "peek-lock"
}

func subqueueName(sq Subqueue) string {
	switch sq {
	case SubqueueDeadLetter:
		return "dead-letter"
	case SubqueueTransferDLQ:
		return "transfer-dead-letter"
	}
	return "active"
}

// settleName is the event for a settlement.
func settleName(k SettleKind) string {
	switch k {
	case SettleComplete:
		return "complete"
	case SettleAbandon:
		return "abandon"
	case SettleRelease:
		return "release"
	case SettleDefer:
		return "defer"
	}
	return "dead-letter"
}
