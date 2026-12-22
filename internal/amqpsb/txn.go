package amqpsb

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/broker"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/message"
)

// DefaultTxnTimeout is how long a transaction may stay open, as in Service
// Bus.
const DefaultTxnTimeout = 2 * time.Minute

// Error conditions of AMQP transactions (part 4 of the specification).
const (
	condTxnUnknownID = encoding.Symbol("amqp:transaction:unknown-id")
	condTxnRollback  = encoding.Symbol("amqp:transaction:rollback")
	condTxnTimeout   = encoding.Symbol("amqp:transaction:timeout")
)

// transferDestination is the link property of a send-via link that names
// the entity the messages are meant for. The link's own address is the
// entity the transaction receives from, the via entity.
const transferDestination = encoding.Symbol("com.microsoft:transfer-destination-address")

// txnKey is where a connection keeps its transactions in amqp.ConnData.
type txnKey struct{}

// settledDelivery identifies an unsettled AMQP outgoing delivery whose
// retirement is tied to a transaction commit.
type settledDelivery struct {
	session    *amqp.Session
	deliveryID uint32
}

// rollbackLock is a broker lock acquired on behalf of a transactional
// ReceiveAndDelete operation (such as receive-by-sequence-number) that must be
// released if the transaction rolls back or fails to commit.
type rollbackLock struct {
	addr  broker.Address
	token broker.LockToken
}

// txn is a transaction in progress: the operations wait here until the
// coordinator commits them together.
type txn struct {
	id       []byte
	deadline time.Time

	mu            sync.Mutex
	discharged    bool
	ops           []broker.TxOp
	deliveries    []settledDelivery
	rollbackLocks []rollbackLock
	// scope is the entity the transaction is bound to, as in Service Bus:
	// the entity it received from or, when it only sends, the one it sends
	// to. A transaction cannot span entities except by sending via the one
	// it received from.
	scope string
	// received reports that scope was set by a receive, which makes it the
	// via entity of sends to other entities.
	received bool
	// partKey is the partition key the messages sent to partitioned
	// entities share.
	partKey string
}

// txnTable holds the open transactions of a connection.
type txnTable struct {
	mu   sync.Mutex
	txns map[string]*txn
}

func (h *Handler) txnTable(ctx context.Context) *txnTable {
	data := amqp.ConnData(ctx)
	if data == nil {
		return &txnTable{}
	}
	v, _ := data.LoadOrStore(txnKey{}, &txnTable{})
	return v.(*txnTable)
}

func (h *Handler) txnTimeout() time.Duration {
	if h.TxnTimeout > 0 {
		return h.TxnTimeout
	}
	return DefaultTxnTimeout
}

func (t *txnTable) declare(timeout time.Duration) (*txn, []*txn) {
	u := message.NewUUID()
	id := make([]byte, len(u))
	copy(id, u[:])
	now := time.Now()
	tx := &txn{id: id, deadline: now.Add(timeout)}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.txns == nil {
		t.txns = map[string]*txn{}
	}
	// Forget the transactions nobody discharged and return them so the
	// caller can release any deferred rollback locks outside t.mu.
	var evicted []*txn
	for k, old := range t.txns {
		if now.After(old.deadline.Add(timeout)) {
			delete(t.txns, k)
			evicted = append(evicted, old)
		}
	}
	t.txns[string(id)] = tx
	return tx, evicted
}

func (t *txnTable) get(id []byte) *txn {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.txns[string(id)]
}

func (t *txnTable) take(id []byte) *txn {
	t.mu.Lock()
	defer t.mu.Unlock()
	tx := t.txns[string(id)]
	delete(t.txns, string(id))
	return tx
}

func txnError(cond encoding.Symbol, format string, args ...any) *frames.Rejected {
	return &frames.Rejected{Error: amqp.NewError(cond, fmt.Sprintf(format, args...))}
}

// coordinator serves a link to the transaction coordinator.
type coordinator struct {
	h *Handler
}

// HandleMessage implements amqp.MessageHandler: it declares and discharges
// transactions.
func (c *coordinator) HandleMessage(ctx context.Context, d *amqp.Delivery) frames.DeliveryState {
	d.DetachPayload()
	msg, err := d.Message()
	if err != nil {
		return &frames.Rejected{Error: amqp.NewError(amqp.CondDecodeError, err.Error())}
	}
	body, err := frames.DecodeTransactionBody(msg.Value)
	if err != nil {
		return &frames.Rejected{Error: amqp.NewError(amqp.CondDecodeError, err.Error())}
	}
	table := c.h.txnTable(ctx)
	switch b := body.(type) {
	case *frames.Declare:
		tx, evicted := table.declare(c.h.txnTimeout())
		c.h.releaseEvictedTxns(evicted)
		return &frames.Declared{TxnID: tx.id}
	case *frames.Discharge:
		tx := table.take(b.TxnID)
		if tx == nil {
			return txnError(condTxnUnknownID, "the transaction is unknown or already discharged")
		}
		tx.mu.Lock()
		tx.discharged = true
		ops := tx.ops
		deliveries := tx.deliveries
		rollbackLocks := tx.rollbackLocks
		tx.ops = nil
		tx.deliveries = nil
		tx.rollbackLocks = nil
		tx.mu.Unlock()

		if b.Fail {
			c.h.releaseRollbackLocks(rollbackLocks)
			// Rolled back: unsettled deliveries stay unsettled on their
			// sessions so subsequent AMQP dispositions still succeed.
			return acceptedState
		}
		if time.Now().After(tx.deadline) {
			c.h.releaseRollbackLocks(rollbackLocks)
			return txnError(condTxnTimeout, "the transaction was open for more than %v", c.h.txnTimeout())
		}
		if err := c.h.Broker.Commit(ctx, ops); err != nil {
			c.h.releaseRollbackLocks(rollbackLocks)
			c.h.logger().Debug("transaction rolled back", "err", err)
			return txnError(condTxnRollback, "%s", err.Error())
		}
		retireTxnDeliveries(deliveries)
		return acceptedState
	}
	return &frames.Rejected{Error: amqp.NewError(amqp.CondNotImplemented, "unsupported coordinator message")}
}

func retireTxnDeliveries(deliveries []settledDelivery) {
	if len(deliveries) == 0 {
		return
	}
	if len(deliveries) == 1 {
		if deliveries[0].session != nil {
			deliveries[0].session.RetireDelivery(deliveries[0].deliveryID)
		}
		return
	}
	bySess := make(map[*amqp.Session][]uint32, 1)
	for _, sd := range deliveries {
		if sd.session != nil {
			bySess[sd.session] = append(bySess[sd.session], sd.deliveryID)
		}
	}
	for sess, ids := range bySess {
		sess.RetireDeliveries(ids)
	}
}

func (h *Handler) releaseEvictedTxns(evicted []*txn) {
	if len(evicted) == 0 {
		return
	}
	var locks []rollbackLock
	for _, old := range evicted {
		old.mu.Lock()
		old.discharged = true
		locks = append(locks, old.rollbackLocks...)
		old.ops = nil
		old.deliveries = nil
		old.rollbackLocks = nil
		old.mu.Unlock()
	}
	h.releaseRollbackLocks(locks)
}

func (h *Handler) releaseDeliveries(addr broker.Address, ds []*broker.Delivery) {
	if len(ds) == 0 {
		return
	}
	locks := make([]rollbackLock, len(ds))
	for i, d := range ds {
		locks[i] = rollbackLock{addr: addr, token: d.LockToken}
	}
	h.releaseRollbackLocks(locks)
}

func (h *Handler) releaseRollbackLocks(locks []rollbackLock) {
	if len(locks) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), settleTimeout)
	defer cancel()
	byAddr := make(map[broker.Address][]broker.BatchSettlement, 1)
	for _, rl := range locks {
		byAddr[rl.addr] = append(byAddr[rl.addr], broker.BatchSettlement{
			Token:      rl.token,
			Settlement: broker.Settlement{Kind: broker.SettleRelease},
		})
	}
	for addr, items := range byAddr {
		_, _ = h.Broker.SettleBatch(ctx, addr, items)
	}
}

// canBind checks whether entity can bind to t without mutating t.
func (t *txn) canBind(entity string, receive bool) (via string, err error) {
	switch {
	case t.scope == "":
		return "", nil
	case t.scope == entity:
		return "", nil
	case !receive && t.received:
		return t.scope, nil
	}
	return "", fmt.Errorf("a transaction cannot span %s and %s: operations on another entity are allowed only as sends via the entity it received from", t.scope, entity)
}

// bind records the entity an operation touches and checks the transaction
// stays within one entity. A send to another entity is allowed after a
// receive, and goes via the entity the transaction received from.
func (t *txn) bind(entity string, receive bool) (via string, err error) {
	switch {
	case t.scope == "":
		t.scope, t.received = entity, receive
		return "", nil
	case t.scope == entity:
		t.received = t.received || receive
		return "", nil
	case !receive && t.received:
		return t.scope, nil
	}
	return "", fmt.Errorf("a transaction cannot span %s and %s: operations on another entity are allowed only as sends via the entity it received from", t.scope, entity)
}

// enlistSend adds a send to the transaction of the delivery's state.
// target is the entity the messages are for and via, when not empty, the
// entity a send-via link goes through.
func (h *Handler) enlistSend(ctx context.Context, state *frames.TransactionalState, entity *broker.Entity, via string, msgs []broker.IncomingMessage) frames.DeliveryState {
	target := entity.Path
	tx := h.txnTable(ctx).get(state.TxnID)
	if tx == nil {
		return txnError(condTxnUnknownID, "the transaction is unknown or already discharged")
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.discharged {
		return txnError(condTxnUnknownID, "the transaction is unknown or already discharged")
	}
	if via != "" {
		if _, err := tx.bind(via, true); err != nil || tx.scope != via {
			return &frames.Rejected{Error: amqp.NewError(amqp.CondNotAllowed, fmt.Sprintf("send via %s: the transaction is bound to %s", via, tx.scope))}
		}
	} else {
		implied, err := tx.bind(target, false)
		if err != nil {
			return &frames.Rejected{Error: amqp.NewError(amqp.CondNotAllowed, err.Error())}
		}
		via = implied
	}
	key, err := broker.ValidateTransactionSend(entity, msgs, tx.partKey)
	if err != nil {
		return &frames.Rejected{Error: amqpError(err)}
	}
	tx.partKey = key
	tx.ops = append(tx.ops, broker.TxSend(target, via, msgs))
	return &frames.TransactionalState{TxnID: state.TxnID, Outcome: acceptedState}
}

// enlistSettle adds the settlement of a received message to the transaction
// of state, which is the disposition the client sent, and records the
// delivery ID + session so commit retires it from unsettled tracking.
func (h *Handler) enlistSettle(ctx context.Context, sess *amqp.Session, deliveryID uint32, addr broker.Address, token broker.LockToken, state *frames.TransactionalState) frames.DeliveryState {
	tx := h.txnTable(ctx).get(state.TxnID)
	if tx == nil {
		return txnError(condTxnUnknownID, "the transaction is unknown or already discharged")
	}
	s, ok := settlementOf(state.Outcome)
	if !ok {
		return state // Not terminal, such as received: nothing to do yet.
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.discharged {
		return txnError(condTxnUnknownID, "the transaction is unknown or already discharged")
	}
	if _, err := tx.bind(addr.Entity.Path, true); err != nil || tx.scope != addr.Entity.Path {
		return &frames.Rejected{Error: amqp.NewError(amqp.CondNotAllowed, fmt.Sprintf("the transaction is bound to %s, not %s", tx.scope, addr.Entity.DisplayPath()))}
	}
	tx.ops = append(tx.ops, broker.TxSettle(addr, token, s))
	tx.deliveries = append(tx.deliveries, settledDelivery{session: sess, deliveryID: deliveryID})
	return state
}

// enlistManagementSettle enlists a $management update-disposition batch in txnID.
func (h *Handler) enlistManagementSettle(ctx context.Context, txnID []byte, addr broker.Address, tokens []broker.LockToken, s broker.Settlement) error {
	tx := h.txnTable(ctx).get(txnID)
	if tx == nil {
		return amqp.NewError(condTxnUnknownID, "the transaction is unknown or already discharged")
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.discharged {
		return amqp.NewError(condTxnUnknownID, "the transaction is unknown or already discharged")
	}
	if _, err := tx.bind(addr.Entity.Path, true); err != nil || tx.scope != addr.Entity.Path {
		return amqp.NewError(amqp.CondNotAllowed, fmt.Sprintf("the transaction is bound to %s, not %s", tx.scope, addr.Entity.DisplayPath()))
	}
	for _, tok := range tokens {
		tx.ops = append(tx.ops, broker.TxSettle(addr, tok, s))
	}
	return nil
}

// enlistSchedule reserves sequence numbers and enlists scheduled messages in
// txnID via Broker.ReserveScheduled + broker.TxSchedule.
func (h *Handler) enlistSchedule(ctx context.Context, txnID []byte, addr broker.Address, msgs []broker.IncomingMessage) ([]int64, error) {
	tx := h.txnTable(ctx).get(txnID)
	if tx == nil {
		return nil, amqp.NewError(condTxnUnknownID, "the transaction is unknown or already discharged")
	}
	tx.mu.Lock()
	if tx.discharged {
		tx.mu.Unlock()
		return nil, amqp.NewError(condTxnUnknownID, "the transaction is unknown or already discharged")
	}
	if _, err := tx.canBind(addr.Entity.Path, false); err != nil {
		tx.mu.Unlock()
		return nil, amqp.NewError(amqp.CondNotAllowed, err.Error())
	}
	if _, err := broker.ValidateTransactionSend(addr.Entity, msgs, tx.partKey); err != nil {
		tx.mu.Unlock()
		return nil, err
	}
	tx.mu.Unlock()

	seqs, err := h.Broker.ReserveScheduled(ctx, addr.String(), msgs)
	if err != nil {
		return nil, err
	}

	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.discharged {
		return nil, amqp.NewError(condTxnUnknownID, "the transaction is unknown or already discharged")
	}
	via, err := tx.bind(addr.Entity.Path, false)
	if err != nil {
		return nil, amqp.NewError(amqp.CondNotAllowed, err.Error())
	}
	key, err := broker.ValidateTransactionSend(addr.Entity, msgs, tx.partKey)
	if err != nil {
		return nil, err
	}
	tx.partKey = key
	tx.ops = append(tx.ops, broker.TxSchedule(addr.Entity.Path, via, msgs, seqs))
	return seqs, nil
}

// enlistCancelScheduled enlists scheduled message cancellation in txnID.
func (h *Handler) enlistCancelScheduled(ctx context.Context, txnID []byte, addr broker.Address, seqs []int64) error {
	tx := h.txnTable(ctx).get(txnID)
	if tx == nil {
		return amqp.NewError(condTxnUnknownID, "the transaction is unknown or already discharged")
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.discharged {
		return amqp.NewError(condTxnUnknownID, "the transaction is unknown or already discharged")
	}
	// Cancelling scheduled messages must target the transaction's bound entity
	// (never cross-entity, even after a receive on another entity).
	if tx.scope == "" {
		tx.scope = addr.Entity.Path
	} else if tx.scope != addr.Entity.Path {
		return amqp.NewError(amqp.CondNotAllowed, fmt.Sprintf("the transaction is bound to %s, not %s", tx.scope, addr.Entity.DisplayPath()))
	}
	tx.ops = append(tx.ops, broker.TxCancelScheduled(addr, seqs))
	return nil
}

// enlistReceiveDeferred performs receive-by-sequence-number inside txnID. In
// ReceiveAndDelete mode, messages are locked now and completed atomically on
// commit (or released back to deferred on rollback).
func (h *Handler) enlistReceiveDeferred(ctx context.Context, txnID []byte, addr broker.Address, seqs []int64, mode broker.ReceiveMode, session string) ([]*broker.Delivery, error) {
	tx := h.txnTable(ctx).get(txnID)
	if tx == nil {
		return nil, amqp.NewError(condTxnUnknownID, "the transaction is unknown or already discharged")
	}
	tx.mu.Lock()
	if tx.discharged {
		tx.mu.Unlock()
		return nil, amqp.NewError(condTxnUnknownID, "the transaction is unknown or already discharged")
	}
	if _, err := tx.canBind(addr.Entity.Path, true); err != nil || (tx.scope != "" && tx.scope != addr.Entity.Path) {
		scope := tx.scope
		tx.mu.Unlock()
		return nil, amqp.NewError(amqp.CondNotAllowed, fmt.Sprintf("the transaction is bound to %s, not %s", scope, addr.Entity.DisplayPath()))
	}
	tx.mu.Unlock()

	// Always acquire PeekLock first so ReceiveAndDelete deletions only take
	// effect when the transaction commits.
	ds, err := h.Broker.ReceiveDeferred(ctx, addr, seqs, broker.PeekLock, session)
	if err != nil || len(ds) == 0 {
		return ds, err
	}

	tx.mu.Lock()
	if tx.discharged {
		tx.mu.Unlock()
		h.releaseDeliveries(addr, ds)
		return nil, amqp.NewError(condTxnUnknownID, "the transaction is unknown or already discharged")
	}
	if _, err := tx.bind(addr.Entity.Path, true); err != nil || tx.scope != addr.Entity.Path {
		scope := tx.scope
		tx.mu.Unlock()
		h.releaseDeliveries(addr, ds)
		return nil, amqp.NewError(amqp.CondNotAllowed, fmt.Sprintf("the transaction is bound to %s, not %s", scope, addr.Entity.DisplayPath()))
	}
	if mode == broker.ReceiveAndDelete {
		for _, d := range ds {
			tx.ops = append(tx.ops, broker.TxSettle(addr, d.LockToken, broker.Settlement{Kind: broker.SettleComplete}))
			tx.rollbackLocks = append(tx.rollbackLocks, rollbackLock{addr: addr, token: d.LockToken})
		}
	}
	tx.mu.Unlock()
	return ds, nil
}

// settlementOf maps a terminal delivery outcome to a broker settlement; false
// means the outcome is not terminal.
func settlementOf(outcome frames.DeliveryState) (broker.Settlement, bool) {
	switch s := outcome.(type) {
	case *frames.Accepted:
		return broker.Settlement{Kind: broker.SettleComplete}, true
	case *frames.Released:
		return broker.Settlement{Kind: broker.SettleRelease}, true
	case *frames.Modified:
		props := stringKeyed(s.MessageAnnotations)
		if s.UndeliverableHere {
			return broker.Settlement{Kind: broker.SettleDefer, Props: props}, true
		}
		return broker.Settlement{Kind: broker.SettleAbandon, Props: props}, true
	case *frames.Rejected:
		reason, desc, props := deadLetterInfo(s.Error)
		return broker.Settlement{Kind: broker.SettleDeadLetter, Reason: reason, Description: desc, Props: props}, true
	}
	return broker.Settlement{}, false
}
