package amqpsb

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/broker"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/telemetry"
)

// settleTimeout bounds a settlement started by a peer disposition. It does
// not depend on the link, which may detach right after settling.
const settleTimeout = 30 * time.Second

// maxFetchBatch caps a single Receive fetch so a huge client credit grant
// streams smoothly instead of locking thousands of rows in one transaction.
const maxFetchBatch = 256

// receiver moves messages from the broker to a client's receiving link
// whenever the client has credit, and processes peer settlements via a single
// per-link worker goroutine.
type receiver struct {
	h    *Handler
	link *amqp.SenderLink
	addr broker.Address
	mode broker.ReceiveMode
	// session is the held session lock of a session receiver.
	session *broker.SessionLock

	// Non-blocking coalescing queue fed by link.OnSettleBatch on the frame
	// loop and drained by runSettle. Transactional dispositions are enlisted
	// synchronously in onSettleBatch and only their replies are queued here.
	settleMu      sync.Mutex
	settleQueue   []amqp.SettlementEvent
	txnReplyQueue []amqp.SettlementReply
	settleSig     chan struct{}

	// Reusable settlement buffers owned exclusively by runSettle.
	settleItems   []broker.BatchSettlement
	settleIdx     []int
	settleReplies []amqp.SettlementReply
}

// maxRetainedSettleCap bounds reusable settlement slice capacities retained on
// a receiver across calls so a burst never pins oversized backing arrays.
const maxRetainedSettleCap = 1024

// startSettle wires OnSettleBatch on a PeekLock link and starts its single
// settlement worker goroutine (zero goroutines/timers spawned per message).
func (r *receiver) startSettle() {
	r.settleSig = make(chan struct{}, 1)
	r.link.OnSettleBatch = r.onSettleBatch
	go r.runSettle()
}

func (r *receiver) onSettleBatch(events []amqp.SettlementEvent) {
	if len(events) == 0 {
		return
	}
	hasTxn := false
	for i := range events {
		if _, ok := events[i].State.(*frames.TransactionalState); ok {
			hasTxn = true
			break
		}
	}
	if !hasTxn {
		r.settleMu.Lock()
		r.settleQueue = append(r.settleQueue, events...)
		r.settleMu.Unlock()
		select {
		case r.settleSig <- struct{}{}:
		default:
		}
		return
	}

	// Enlist transactional dispositions synchronously on the frame loop
	// (pure in-memory tx.mu append) before returning so a pipelined Discharge
	// on $coordinator can never race ahead of a prior transactional Disposition.
	var (
		txnReplies []amqp.SettlementReply
		nonTxn     []amqp.SettlementEvent
	)
	ctx := r.link.Context()
	sess := r.link.Session()
	for _, ev := range events {
		ts, isTxn := ev.State.(*frames.TransactionalState)
		if !isTxn {
			nonTxn = append(nonTxn, ev)
			continue
		}
		tok, ok := parseDeliveryTag(ev.Tag)
		var replyState frames.DeliveryState
		if !ok {
			replyState = &frames.Rejected{Error: amqp.NewError(amqp.CondInvalidField, "invalid delivery tag")}
		} else {
			replyState = r.h.enlistSettle(ctx, sess, ev.DeliveryID, r.addr, tok, ts)
		}
		if !ev.Settled {
			// Leave delivery unsettled on the wire while the transaction is
			// open so rollback permits a subsequent AMQP disposition.
			txnReplies = append(txnReplies, amqp.SettlementReply{
				DeliveryID: ev.DeliveryID,
				State:      replyState,
				Unsettled:  true,
			})
		}
	}
	if len(txnReplies) == 0 && len(nonTxn) == 0 {
		return
	}
	r.settleMu.Lock()
	if len(txnReplies) > 0 {
		r.txnReplyQueue = append(r.txnReplyQueue, txnReplies...)
	}
	if len(nonTxn) > 0 {
		r.settleQueue = append(r.settleQueue, nonTxn...)
	}
	r.settleMu.Unlock()
	select {
	case r.settleSig <- struct{}{}:
	default:
	}
}

func (r *receiver) runSettle() {
	var (
		scratch    []amqp.SettlementEvent
		txnScratch []amqp.SettlementReply
	)
	done := r.link.Context().Done()
	for {
		select {
		case <-r.settleSig:
		case <-done:
			// Drain any dispositions queued immediately before detach/close.
			r.drainSettle(&scratch, &txnScratch)
			return
		}
		r.drainSettle(&scratch, &txnScratch)
	}
}

func (r *receiver) drainSettle(buf *[]amqp.SettlementEvent, txnBuf *[]amqp.SettlementReply) {
	for {
		r.settleMu.Lock()
		if len(r.txnReplyQueue) == 0 && len(r.settleQueue) == 0 {
			r.settleMu.Unlock()
			return
		}
		var txnReplies []amqp.SettlementReply
		if len(r.txnReplyQueue) > 0 {
			txnReplies = r.txnReplyQueue
			*txnBuf = (*txnBuf)[:0]
			r.txnReplyQueue = *txnBuf
		}
		var batch []amqp.SettlementEvent
		if len(r.settleQueue) > 0 {
			batch = r.settleQueue
			*buf = (*buf)[:0]
			r.settleQueue = *buf
		}
		r.settleMu.Unlock()

		if len(txnReplies) > 0 {
			r.link.ReplyDispositions(txnReplies)
			clear(txnReplies)
			if cap(txnReplies) <= maxRetainedSettleCap {
				*txnBuf = txnReplies[:0]
			} else {
				*txnBuf = nil
			}
		}
		if len(batch) > 0 {
			r.processSettleBatch(batch)
			clear(batch)
			if cap(batch) <= maxRetainedSettleCap {
				*buf = batch[:0]
			} else {
				*buf = nil
			}
		}
	}
}

func (r *receiver) processSettleBatch(events []amqp.SettlementEvent) {
	if len(events) == 0 {
		return
	}
	replies := r.settleReplies[:0]
	defer func() {
		clear(replies)
		if cap(replies) <= maxRetainedSettleCap {
			r.settleReplies = replies[:0]
		} else {
			r.settleReplies = nil
		}
	}()

	var (
		sctx   context.Context
		cancel context.CancelFunc
	)
	defer func() {
		if cancel != nil {
			cancel()
		}
	}()
	getSettleCtx := func() context.Context {
		if sctx == nil {
			sctx, cancel = context.WithTimeout(context.Background(), settleTimeout)
		}
		return sctx
	}

	replies = r.settleNonTxnRun(getSettleCtx, events, replies)
	if len(replies) > 0 {
		r.link.ReplyDispositions(replies)
	}
}

func (r *receiver) settleNonTxnRun(getCtx func() context.Context, run []amqp.SettlementEvent, replies []amqp.SettlementReply) []amqp.SettlementReply {
	// Fast path for a single disposition: skip batch slice setup entirely.
	if len(run) == 1 {
		ev := run[0]
		tok, ok := parseDeliveryTag(ev.Tag)
		if !ok {
			if !ev.Settled {
				replies = append(replies, amqp.SettlementReply{
					DeliveryID: ev.DeliveryID,
					State:      &frames.Rejected{Error: amqp.NewError(amqp.CondInvalidField, "invalid delivery tag")},
				})
			}
			return replies
		}
		s, terminal := settlementOf(ev.State)
		if !terminal {
			if !ev.Settled {
				replies = append(replies, amqp.SettlementReply{
					DeliveryID: ev.DeliveryID,
					State:      ev.State,
					Unsettled:  true,
				})
			}
			return replies
		}
		ctx := getCtx()
		var err error
		if telemetry.Enabled() {
			var terr error
			var done func(*error)
			ctx, done = telemetry.Operation(ctx, "amqp.disposition", telemetry.Entity(r.addr.String()),
				attribute.String("amqp.outcome", outcomeName(ev.State)))
			terr = r.h.settleSingle(ctx, r.addr, broker.BatchSettlement{Token: tok, Settlement: s})
			done(&terr)
			err = terr
		} else {
			err = r.h.settleSingle(ctx, r.addr, broker.BatchSettlement{Token: tok, Settlement: s})
		}
		if !ev.Settled {
			var state frames.DeliveryState
			switch {
			case err != nil:
				state = &frames.Rejected{Error: amqpError(err)}
			case isRejectedState(ev.State):
				state = acceptedState
			default:
				state = ev.State
			}
			replies = append(replies, amqp.SettlementReply{
				DeliveryID: ev.DeliveryID,
				State:      state,
			})
		}
		return replies
	}

	items := r.settleItems[:0]
	itemIdx := r.settleIdx[:0]
	defer func() {
		clear(items)
		if cap(items) <= maxRetainedSettleCap {
			r.settleItems = items[:0]
		} else {
			r.settleItems = nil
		}
		if cap(itemIdx) <= maxRetainedSettleCap {
			r.settleIdx = itemIdx[:0]
		} else {
			r.settleIdx = nil
		}
	}()

	var preReplies []amqp.SettlementReply
	var preReplyAt []int
	for j, ev := range run {
		tok, ok := parseDeliveryTag(ev.Tag)
		if !ok {
			if !ev.Settled {
				preReplies = append(preReplies, amqp.SettlementReply{
					DeliveryID: ev.DeliveryID,
					State:      &frames.Rejected{Error: amqp.NewError(amqp.CondInvalidField, "invalid delivery tag")},
				})
				preReplyAt = append(preReplyAt, j)
			}
			continue
		}
		s, terminal := settlementOf(ev.State)
		if !terminal {
			if !ev.Settled {
				preReplies = append(preReplies, amqp.SettlementReply{
					DeliveryID: ev.DeliveryID,
					State:      ev.State,
					Unsettled:  true,
				})
				preReplyAt = append(preReplyAt, j)
			}
			continue
		}
		items = append(items, broker.BatchSettlement{Token: tok, Settlement: s})
		itemIdx = append(itemIdx, j)
	}

	var (
		errs      []error
		singleErr error
		batchErr  error
	)
	if len(items) == 1 {
		ctx := getCtx()
		if telemetry.Enabled() {
			var terr error
			var done func(*error)
			ctx, done = telemetry.Operation(ctx, "amqp.disposition", telemetry.Entity(r.addr.String()),
				attribute.String("amqp.outcome", outcomeName(run[itemIdx[0]].State)))
			terr = r.h.settleSingle(ctx, r.addr, items[0])
			done(&terr)
			singleErr = terr
		} else {
			singleErr = r.h.settleSingle(ctx, r.addr, items[0])
		}
	} else if len(items) > 1 {
		ctx := getCtx()
		if telemetry.Enabled() {
			var terr error
			var done func(*error)
			ctx, done = telemetry.Operation(ctx, "amqp.disposition", telemetry.Entity(r.addr.String()),
				attribute.String("amqp.outcome", outcomeName(run[itemIdx[0]].State)),
				attribute.Int("osb.count", len(items)))
			errs, terr = r.h.Broker.SettleBatch(ctx, r.addr, items)
			done(&terr)
			batchErr = terr
		} else {
			errs, batchErr = r.h.Broker.SettleBatch(ctx, r.addr, items)
		}
	}

	// Emit replies in original event order so contiguous simple outcomes coalesce.
	p, k := 0, 0
	for j := range run {
		if p < len(preReplyAt) && preReplyAt[p] == j {
			replies = append(replies, preReplies[p])
			p++
			continue
		}
		if k < len(itemIdx) && itemIdx[k] == j {
			ev := run[j]
			if !ev.Settled {
				err := batchErr
				if err == nil {
					if len(items) == 1 {
						err = singleErr
					} else {
						err = errs[k]
					}
				}
				var state frames.DeliveryState
				switch {
				case err != nil:
					state = &frames.Rejected{Error: amqpError(err)}
				case isRejectedState(ev.State):
					// A rejected outcome reports failure to clients, so a
					// successful dead-letter settles as accepted.
					state = acceptedState
				default:
					state = ev.State
				}
				replies = append(replies, amqp.SettlementReply{
					DeliveryID: ev.DeliveryID,
					State:      state,
				})
			}
			k++
		}
	}
	return replies
}

func (h *Handler) settleSingle(ctx context.Context, addr broker.Address, item broker.BatchSettlement) error {
	s := item.Settlement
	switch s.Kind {
	case broker.SettleComplete:
		return h.Broker.Complete(ctx, addr, item.Token)
	case broker.SettleAbandon:
		return h.Broker.Abandon(ctx, addr, item.Token, s.Props)
	case broker.SettleRelease:
		return h.Broker.Release(ctx, addr, item.Token)
	case broker.SettleDefer:
		return h.Broker.Defer(ctx, addr, item.Token, s.Props)
	case broker.SettleDeadLetter:
		return h.Broker.DeadLetter(ctx, addr, item.Token, s.Reason, s.Description, s.Props)
	}
	return nil
}

func isRejectedState(st frames.DeliveryState) bool {
	_, ok := st.(*frames.Rejected)
	return ok
}

func outcomeName(state frames.DeliveryState) string {
	switch state.(type) {
	case *frames.Accepted:
		return "*frames.Accepted"
	case *frames.Released:
		return "*frames.Released"
	case *frames.Modified:
		return "*frames.Modified"
	case *frames.Rejected:
		return "*frames.Rejected"
	case *frames.Received:
		return "*frames.Received"
	case *frames.Declared:
		return "*frames.Declared"
	case *frames.TransactionalState:
		return "*frames.TransactionalState"
	default:
		return "unknown"
	}
}

// epochTicks is the Unix epoch in .NET ticks (100ns since 0001-01-01).
const epochTicks = 621355968000000000

func dotnetTicks(t time.Time) int64 {
	return epochTicks + t.UnixMilli()*10000
}

// acceptSession locks the requested session, or waits up to timeout for
// any session to become available, then completes the pending attach.
func (r *receiver) acceptSession(sessionID string, timeout time.Duration) {
	ctx := r.link.Context()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	var (
		lock *broker.SessionLock
		err  error
	)
	for {
		changed := r.h.Broker.Changed(r.addr.Entity)
		if sessionID != "" {
			lock, err = r.h.Broker.AcceptSession(ctx, r.addr, sessionID)
		} else {
			lock, err = r.h.Broker.AcceptNextSession(ctx, r.addr)
		}
		if !errors.Is(err, broker.ErrNoSessionAvailable) {
			break
		}
		select {
		case <-changed:
			continue
		case <-deadline.C:
		case <-ctx.Done():
			return
		}
		break
	}
	if err != nil {
		r.link.CompleteAttach(amqpError(err))
		return
	}
	setSessionFilter(r.link.Source(), lock.SessionID)
	r.link.Properties = encoding.Map{
		{Key: encoding.Symbol("com.microsoft:locked-until-utc"), Value: dotnetTicks(lock.LockedUntil)},
	}
	if err := r.link.CompleteAttach(nil); err != nil {
		// The client gave up waiting.
		r.releaseSession(lock)
		return
	}
	r.session = lock
	r.h.linkSessions.Store(r.link.Name(), lock.SessionID)
	defer r.h.linkSessions.Delete(r.link.Name())
	r.run(ctx)
}

func (r *receiver) releaseSession(lock *broker.SessionLock) {
	ctx, cancel := context.WithTimeout(context.Background(), settleTimeout)
	defer cancel()
	if err := r.h.Broker.ReleaseSession(ctx, lock); err != nil {
		r.h.logger().Error("releasing session", "entity", r.addr.String(), "session", lock.SessionID, "err", err)
	}
}

func (r *receiver) fetch(ctx context.Context, max int) ([]*broker.Delivery, error) {
	if r.session != nil {
		return r.h.Broker.ReceiveSession(ctx, r.session, max, r.mode)
	}
	return r.h.Broker.Receive(ctx, r.addr, max, r.mode)
}

func (r *receiver) run(ctx context.Context) {
	log := r.h.logger().With("link", r.link.Name(), "entity", r.addr.String())
	if r.session != nil {
		defer r.releaseSession(r.session)
	}
	locked := r.mode == broker.PeekLock
	var (
		outbound       []amqp.OutboundMessage
		sentDeliveries []*broker.Delivery
	)
	for {
		flow := r.link.FlowChanged()
		credit, drain, err := r.link.Credit()
		if err != nil {
			return
		}
		if credit == 0 {
			if drain {
				if err := r.link.CompleteDrain(); err != nil {
					return
				}
			}
			select {
			case <-flow:
				continue
			case <-ctx.Done():
				return
			}
		}
		changed := r.h.Broker.Changed(r.addr.Entity)
		limit := int(min(credit, maxFetchBatch))
		ds, err := r.fetch(ctx, limit)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if errors.Is(err, broker.ErrEntityNotFound) || errors.Is(err, broker.ErrSessionLockLost) || errors.Is(err, broker.ErrEntityDisabled) {
				// Detach immediately with the Service Bus condition so clients
				// see entity-disabled, not-found, or session-lock-lost cleanly.
				log.Debug("stopping receiver", "err", err)
				r.link.Detach(amqpError(err))
				return
			}
			log.Error("receiving messages", "err", err)
			select {
			case <-time.After(time.Second):
			case <-ctx.Done():
				return
			}
			continue
		}
		if len(ds) == 0 {
			if drain {
				if err := r.link.CompleteDrain(); err != nil {
					return
				}
			}
			select {
			case <-changed:
			case <-flow:
			case <-ctx.Done():
				return
			}
			continue
		}
		if err := r.deliverBatch(ctx, ds, locked, &outbound, &sentDeliveries); err != nil {
			return
		}
	}
}

func (r *receiver) deliverBatch(ctx context.Context, ds []*broker.Delivery, locked bool, outbound *[]amqp.OutboundMessage, sentDeliveries *[]*broker.Delivery) (err error) {
	out := (*outbound)[:0]
	dels := (*sentDeliveries)[:0]
	totalBytes := 0
	for _, d := range ds {
		prefix, tail, perr := deliveryPayloadSplit(d, locked)
		if perr != nil {
			r.h.logger().Error("encoding delivery", "entity", r.addr.String(), "seq", d.SequenceNumber, "err", perr)
			if locked {
				// A stored message that cannot be re-encoded would fail forever.
				dctx, cancel := context.WithTimeout(context.Background(), settleTimeout)
				_ = r.h.Broker.DeadLetter(dctx, r.addr, d.LockToken, "MessageEncodingError", perr.Error(), nil)
				cancel()
			}
			continue
		}
		totalBytes += len(prefix) + len(tail)
		tag := zeroDeliveryTag
		if locked {
			tag = deliveryTag(d.LockToken)
		}
		out = append(out, amqp.OutboundMessage{
			Payload: prefix,
			Tail:    tail,
			Opts:    amqp.SendOptions{Tag: tag, Settled: !locked},
		})
		dels = append(dels, d)
	}
	defer func() {
		clear(out)
		*outbound = out[:0]
		clear(dels)
		*sentDeliveries = dels[:0]
	}()
	if len(out) == 0 {
		return nil
	}
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "amqp.deliver", telemetry.Entity(r.addr.String()),
			attribute.Int("osb.count", len(out)), attribute.Int("osb.bytes", totalBytes), attribute.Bool("osb.peek_lock", locked))
		defer done(&err)
	}
	sent, err := r.link.SendBatch(ctx, out)
	if err != nil {
		if locked && sent < len(dels) {
			// The link went away: release the undelivered messages in one batch.
			r.releaseAll(dels[sent:])
		}
		return err
	}
	return nil
}

func (r *receiver) releaseAll(ds []*broker.Delivery) {
	if len(ds) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), settleTimeout)
	defer cancel()
	var err error
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "amqp.release_undelivered", telemetry.Entity(r.addr.String()),
			attribute.Int("osb.count", len(ds)))
		defer done(&err)
	}
	items := make([]broker.BatchSettlement, len(ds))
	for i, d := range ds {
		items[i] = broker.BatchSettlement{
			Token:      d.LockToken,
			Settlement: broker.Settlement{Kind: broker.SettleRelease},
		}
	}
	errs, batchErr := r.h.Broker.SettleBatch(ctx, r.addr, items)
	if batchErr != nil {
		err = batchErr
		r.h.logger().Error("releasing messages", "entity", r.addr.String(), "count", len(ds), "err", batchErr)
		return
	}
	for i, e := range errs {
		if e != nil && !errors.Is(e, broker.ErrLockLost) {
			err = e
			r.h.logger().Error("releasing message", "entity", r.addr.String(), "seq", ds[i].SequenceNumber, "err", e)
		}
	}
}

// deadLetterInfo splits the info of a dead-letter rejection into the
// reason, the description and the properties to modify.
func deadLetterInfo(e *frames.Error) (reason, desc string, props encoding.Map) {
	if e == nil {
		return "", "", nil
	}
	for _, entry := range stringKeyed(e.Info) {
		switch entry.Key {
		case "DeadLetterReason":
			reason, _ = entry.Value.(string)
		case "DeadLetterErrorDescription":
			desc, _ = entry.Value.(string)
		default:
			props = append(props, entry)
		}
	}
	if reason == "" && e.Condition != condDeadLetter {
		reason = string(e.Condition)
		desc = e.Description
	}
	return reason, desc, props
}
