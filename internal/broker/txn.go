package broker

import (
	"context"
	"errors"
	"fmt"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/metrics"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/store"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/telemetry"
)

// ReasonTransferFailed is the dead-letter reason of a message that a
// send-via transaction could not transfer to its destination.
const ReasonTransferFailed = "TransferFailed"

type txOpKind int

const (
	txOpSend txOpKind = iota
	txOpSettle
	txOpCancelScheduled
)

// TxOp is an operation of a transaction: sends, schedules, cancellations, and
// settlements that take effect together when the transaction commits.
type TxOp struct {
	kind txOpKind

	// Send / Schedule.
	to   string
	via  string
	msgs []IncomingMessage
	seqs []int64 // optional pre-reserved public sequence numbers for TxSchedule

	// Settle / CancelScheduled.
	addr  Address
	token LockToken
	s     Settlement
}

// TxSend sends msgs to the queue or topic at to. With a non-empty via, which
// is the entity the transaction received from, the send is a transfer: a
// destination that is disabled or full does not fail the commit, and the
// messages go to the transfer dead-letter queue of via instead.
func TxSend(to, via string, msgs []IncomingMessage) TxOp {
	return TxOp{kind: txOpSend, to: to, via: via, msgs: msgs}
}

// TxSchedule enqueues scheduled msgs to to (optionally via another entity)
// using public sequence numbers previously reserved by ReserveScheduled.
func TxSchedule(to, via string, msgs []IncomingMessage, seqs []int64) TxOp {
	return TxOp{kind: txOpSend, to: to, via: via, msgs: msgs, seqs: seqs}
}

// TxSettle settles the message locked with token on addr.
func TxSettle(addr Address, token LockToken, s Settlement) TxOp {
	return TxOp{kind: txOpSettle, addr: addr, token: token, s: s}
}

// TxCancelScheduled cancels scheduled messages on addr by sequence number when
// the transaction commits.
func TxCancelScheduled(addr Address, seqs []int64) TxOp {
	return TxOp{kind: txOpCancelScheduled, addr: addr, seqs: seqs}
}

// ReserveScheduled validates msgs for address (following ForwardTo chains to
// the destination queue or topic, just as Send does) and reserves the public
// sequence numbers that a later TxSchedule op will insert them with. If the
// enclosing transaction rolls back, the reserved numbers simply remain unused.
func (b *Broker) ReserveScheduled(ctx context.Context, address string, msgs []IncomingMessage) (_ []int64, err error) {
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.reserve_scheduled", telemetry.Entity(address))
		defer done(&err)
	}
	rt := b.routes.Load()
	e, err := b.sendTargetFrom(rt, address, msgs)
	if err != nil {
		return nil, err
	}
	if len(msgs) == 0 {
		return nil, nil
	}
	dest := e
	for hops := 0; dest.Kind == KindQueue && dest.Properties.ForwardTo != "" && hops < MaxForwardHops; hops++ {
		next := rt.byPath[NormalizePath(ForwardPath(dest.Properties.ForwardTo))]
		if next == nil || next.Kind == KindSubscription {
			break
		}
		dest = next
	}
	var first int64
	err = b.store.Write(ctx, func(tx *store.Tx) error {
		var err error
		first, err = tx.AllocSequence(dest.id, len(msgs))
		return err
	})
	if err != nil {
		return nil, entityGone(err, dest)
	}
	seqs := make([]int64, len(msgs))
	for i, m := range msgs {
		seq := first + int64(i)
		seqs[i] = b.publicSeq(b.partitionFor(dest, &outgoing{IncomingMessage: m}, seq), seq)
	}
	return seqs, nil
}

// Commit applies ops in order in one database transaction: either all take
// effect, or none do and the error says why. A settlement fails when its
// lock is lost, and a send when its destination refuses the messages, except
// for the transfers TxSend describes.
func (b *Broker) Commit(ctx context.Context, ops []TxOp) (err error) {
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "broker.commit")
		defer done(&err)
	}
	if len(ops) == 0 {
		return nil
	}
	var (
		ec         *enqueueCtx
		changed    []int64
		minTimerAt int64
		sent       = map[*Entity]int{}
		settled    = map[*Entity]int{}
	)
	err = b.store.Write(ctx, func(tx *store.Tx) error {
		ec = b.newEnqueueCtx(tx)
		changed = changed[:0]
		minTimerAt = 0
		clear(sent)
		clear(settled)
		for _, op := range ops {
			var err error
			switch op.kind {
			case txOpSettle:
				err = b.commitSettle(ec, op, &changed, &minTimerAt, settled)
			case txOpCancelScheduled:
				err = b.commitCancelScheduled(ec, op)
			default:
				err = b.commitSend(ec, op, sent)
			}
			if err != nil {
				return err
			}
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
		return err
	}
	nowMs := ec.now.UnixMilli()
	for e := range sent {
		b.touch(e, nowMs)
	}
	b.notify(changed...)
	ec.finish()
	if minTimerAt > 0 {
		b.wakeIfBefore(minTimerAt)
	}
	for e, n := range settled {
		b.recordBatchRequests(e, n, 0, 0, 0, "", 0)
	}
	for e, n := range sent {
		b.recordRequest(e, nil, metrics.IncomingMessages, n)
	}
	return nil
}

func (b *Broker) commitSettle(ec *enqueueCtx, op TxOp, changed *[]int64, minTimerAt *int64, settled map[*Entity]int) error {
	var e *Entity
	if ec.rt != nil && op.addr.Entity != nil {
		e = ec.rt.byID[op.addr.Entity.id]
	}
	if e == nil {
		return fmt.Errorf("%w: %s", ErrEntityNotFound, op.addr)
	}
	addr := op.addr
	addr.Entity = e
	now := ec.now.UnixMilli()
	m, err := b.lockedMessageWith(ec.tx, addr, op.token, now, settlementNeedsPayload(op.s))
	if err != nil {
		return err
	}
	if err := b.applySettlement(ec.tx, e, addr.Subqueue, m, op.s, now, changed, minTimerAt); err != nil {
		return err
	}
	if e.state != nil && e.state.hasFinalLocks.Load() {
		st, seq, tok := e.state, m.Seq, op.token
		ec.tx.AfterCommit(func() { st.untrackFinalLock(seq, tok) })
	}
	settled[e]++
	return nil
}

func (b *Broker) commitCancelScheduled(ec *enqueueCtx, op TxOp) error {
	var e *Entity
	if ec.rt != nil && op.addr.Entity != nil {
		e = ec.rt.byID[op.addr.Entity.id]
	}
	if e == nil {
		return fmt.Errorf("%w: %s", ErrEntityNotFound, op.addr)
	}
	// Flush any scheduled messages enqueued earlier in the same transaction.
	if err := ec.flush(); err != nil {
		return err
	}
	return b.cancelScheduledTx(ec.tx, ec.rt, e, internalSeqs(op.seqs))
}

func (b *Broker) commitSend(ec *enqueueCtx, op TxOp, sent map[*Entity]int) error {
	e, err := b.sendTargetFrom(ec.rt, op.to, op.msgs)
	if err != nil {
		if op.via == "" || !transferFailure(err) {
			return err
		}
		return b.parkTransfers(ec, op, err)
	}
	for i, m := range op.msgs {
		if i < len(op.seqs) && op.seqs[i] > 0 {
			ec.forcedSeq = internalSeq(op.seqs[i])
		} else {
			ec.forcedSeq = 0
		}
		_, err := b.enqueue(ec, e, &outgoing{IncomingMessage: m}, 0)
		ec.forcedSeq = 0
		if err != nil {
			if op.via != "" && transferFailure(err) {
				if perr := b.parkTransfers(ec, TxOp{via: op.via, msgs: []IncomingMessage{m}}, err); perr != nil {
					return perr
				}
				continue
			}
			return err
		}
		sent[e]++
	}
	return nil
}

// transferFailure reports whether err is a refusal by the destination of a
// transfer, which the transfer dead-letter queue absorbs: the destination is
// disabled, full or does not take the message.
func transferFailure(err error) bool {
	return errors.Is(err, ErrEntityDisabled) || errors.Is(err, ErrQuotaExceeded) ||
		errors.Is(err, ErrMessageTooLarge) || errors.Is(err, ErrEntityNotFound) || errors.Is(err, ErrSessionRequired)
}

// parkTransfers puts the messages of op in the transfer dead-letter queue
// of its via entity, using the lock-free routing snapshot.
func (b *Broker) parkTransfers(ec *enqueueCtx, op TxOp, cause error) error {
	var via *Entity
	if ec.rt != nil {
		via = ec.rt.byPath[NormalizePath(op.via)]
	}
	if via == nil {
		return fmt.Errorf("%w: %s", ErrEntityNotFound, op.via)
	}
	for _, m := range op.msgs {
		if _, err := b.parkNew(ec, via, &outgoing{IncomingMessage: m}, store.SubqueueTransferDLQ, ReasonTransferFailed, cause.Error()); err != nil {
			return err
		}
	}
	return nil
}
