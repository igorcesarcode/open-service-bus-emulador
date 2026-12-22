package amqp

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
)

// link holds the state shared by both link directions.
type link struct {
	session      *Session
	name         string
	handle       uint32 // ours
	remoteHandle uint32
	remote       *frames.Attach

	// Properties are sent in the attach reply. Handlers may set them.
	Properties encoding.Map

	ctx    context.Context
	cancel context.CancelFunc
}

func newLink(s *Session, a *frames.Attach) *link {
	ctx, cancel := context.WithCancel(s.conn.ctx)
	return &link{
		session:      s,
		name:         a.Name,
		handle:       s.freeHandle(),
		remoteHandle: a.Handle,
		remote:       a,
		ctx:          ctx,
		cancel:       cancel,
	}
}

func (l *link) base() *link { return l }

// Name returns the link name chosen by the peer.
func (l *link) Name() string { return l.name }

// RemoteAttach returns the attach frame the peer sent.
func (l *link) RemoteAttach() *frames.Attach { return l.remote }

// Session returns the session the link belongs to.
func (l *link) Session() *Session { return l.session }

// Context returns a context that is canceled when the link detaches or
// the connection closes.
func (l *link) Context() context.Context { return l.ctx }

// ReceiverLink is a link on which the peer sends messages to this server.
type ReceiverLink struct {
	*link

	// MaxMessageSize, when set by the handler before the attach completes,
	// replaces the server's limit for this link: it is advertised to the
	// peer and enforced.
	MaxMessageSize uint64

	handler MessageHandler

	// Flow control state, owned by the frame loop.
	maxCredit     uint32
	peerCredit    uint32
	deliveryCount uint32
	outstanding   uint32
	partial       *Delivery

	deliveries chan *Delivery
}

func (r *ReceiverLink) maxMessageSize() uint64 {
	if r.MaxMessageSize > 0 {
		return r.MaxMessageSize
	}
	return r.session.conn.server.MaxMessageSize
}

// Address returns the target address the peer sends to.
func (r *ReceiverLink) Address() string {
	if r.remote.Target == nil {
		return ""
	}
	return r.remote.Target.Address
}

// Coordinator returns the coordinator terminus of a link to a transaction
// coordinator, or nil for other links.
func (r *ReceiverLink) Coordinator() *frames.Coordinator { return r.remote.Coordinator }

// Source returns the peer's source terminus.
func (r *ReceiverLink) Source() *frames.Source { return r.remote.Source }

// Target returns the peer's target terminus.
func (r *ReceiverLink) Target() *frames.Target { return r.remote.Target }

const maxReceiverBatch = 64

// start launches the goroutine that hands deliveries to the handler.
func (r *ReceiverLink) start() {
	r.deliveries = make(chan *Delivery, r.maxCredit)
	if bh, ok := r.handler.(BatchMessageHandler); ok {
		go r.runBatch(bh)
		return
	}
	go func() {
		for {
			select {
			case d := <-r.deliveries:
				state := r.handler.HandleMessage(r.ctx, d)
				d.Release()
				if state == nil {
					state = &frames.Accepted{}
				}
				r.session.conn.post(func() { r.complete(d, state) })
			case <-r.ctx.Done():
				return
			}
		}
	}()
}

func (r *ReceiverLink) runBatch(bh BatchMessageHandler) {
	limit := min(maxReceiverBatch, int(r.maxCredit))
	if limit < 1 {
		limit = 1
	}
	for {
		var first *Delivery
		select {
		case first = <-r.deliveries:
		case <-r.ctx.Done():
			return
		}
		ds := make([]*Delivery, 1, min(limit, len(r.deliveries)+1))
		ds[0] = first
		for len(ds) < limit {
			select {
			case next := <-r.deliveries:
				ds = append(ds, next)
			default:
				goto process
			}
		}
	process:
		states := bh.HandleMessages(r.ctx, ds)
		for _, d := range ds {
			d.Release()
		}
		r.session.conn.post(func() { r.completeBatch(ds, states) })
	}
}

// grantCredit tops up the peer's credit so that outstanding plus credit
// equals maxCredit.
func (r *ReceiverLink) grantCredit() error {
	r.peerCredit = r.maxCredit - r.outstanding
	return r.sendFlow()
}

func (r *ReceiverLink) sendFlow() error {
	s := r.session
	next := s.nextIncomingID
	handle := r.handle
	count := r.deliveryCount
	credit := r.peerCredit
	return s.write(&frames.Flow{
		NextIncomingID: &next,
		IncomingWindow: s.incomingWindow,
		NextOutgoingID: s.nextOutgoingID,
		OutgoingWindow: DefaultSessionWindow,
		Handle:         &handle,
		DeliveryCount:  &count,
		LinkCredit:     &credit,
	}, nil)
}

func (r *ReceiverLink) handleTransfer(t *frames.Transfer, f *frames.Frame) error {
	if r.partial == nil {
		if r.peerCredit == 0 {
			return r.session.detachLink(r, NewError(CondTransferLimitExceeded, "transfer without credit"))
		}
		if t.DeliveryID == nil {
			return &sessionError{NewError(CondInvalidField, "first transfer of a delivery has no delivery-id")}
		}
		d := &Delivery{ID: *t.DeliveryID, Tag: t.DeliveryTag, State: t.State, link: r}
		if t.MessageFormat != nil {
			d.Format = *t.MessageFormat
		}
		r.partial = d
	}
	d := r.partial
	if t.Aborted {
		d.Release()
		r.partial = nil
		return nil
	}
	d.Settled = d.Settled || t.Settled
	if !d.oversized {
		limit := r.maxMessageSize()
		if d.Payload == nil {
			if limit > 0 && uint64(len(t.Payload)) > limit {
				d.oversized = true
				d.Payload = nil
			} else if !t.More {
				// Single-frame delivery: adopt the frame's buffer (and pool
				// ownership, if any) directly with zero copy.
				d.Payload = t.Payload
				if f != nil {
					d.pooled = f.TakePooled()
				}
			} else {
				// Multi-frame delivery: assemble into a pooled buffer pre-sized
				// to 2x the first chunk so 2-frame messages assemble without
				// reallocation and without over-allocating for small messages.
				preCap := len(t.Payload) * 2
				if limit > 0 && uint64(preCap) > limit {
					preCap = int(limit)
				}
				if preCap < len(t.Payload) {
					preCap = len(t.Payload)
				}
				buf, pb := frames.GetBuffer(preCap)
				buf = append(buf, t.Payload...)
				d.Payload = buf
				d.pooled = pb
			}
		} else {
			need := len(d.Payload) + len(t.Payload)
			if limit > 0 && uint64(need) > limit {
				// The rest of the delivery is read and dropped; the delivery is
				// rejected once complete, and the link stays usable.
				d.Release()
				d.oversized = true
				d.Payload = nil
			} else if need <= cap(d.Payload) {
				d.Payload = append(d.Payload, t.Payload...)
			} else {
				newCap := max(need, cap(d.Payload)*2)
				if limit > 0 && uint64(newCap) > limit {
					newCap = int(limit)
				}
				next, pb := frames.GetBuffer(newCap)
				next = append(next, d.Payload...)
				next = append(next, t.Payload...)
				oldTag := d.Tag
				d.Release()
				d.Tag = oldTag
				d.Payload = next
				d.pooled = pb
			}
		}
	}
	if t.More {
		return nil
	}
	r.partial = nil
	r.peerCredit--
	r.deliveryCount++
	r.outstanding++
	if d.oversized {
		r.complete(d, &frames.Rejected{Error: NewError(CondMessageSizeExceeded,
			fmt.Sprintf("message exceeds %d bytes", r.maxMessageSize()))})
		return nil
	}
	// Capacity equals maxCredit and outstanding never exceeds it, so this
	// send does not block.
	r.deliveries <- d
	return nil
}

// complete reports the outcome of d and replenishes credit. It runs on the
// frame loop.
func (r *ReceiverLink) complete(d *Delivery, state frames.DeliveryState) {
	s := r.session
	if s.conn.sessionsOut[s.outChannel] != s {
		return
	}
	if _, attached := s.linksOut[r.handle]; !attached || s.linksOut[r.handle] != linkEndpoint(r) {
		return
	}
	r.outstanding--
	if !d.Settled {
		settled := r.remote.ReceiverSettle() == frames.ReceiverSettleModeFirst
		if err := s.write(&frames.Disposition{
			Role:    frames.RoleReceiver,
			First:   d.ID,
			Settled: settled,
			State:   state,
		}, nil); err != nil {
			s.conn.shutdown(NewError(CondInternalError, err.Error()))
			return
		}
	}
	if r.peerCredit <= r.maxCredit/2 {
		if err := r.grantCredit(); err != nil {
			s.conn.shutdown(NewError(CondInternalError, err.Error()))
		}
	}
}

// completeBatch reports outcomes for a batch of deliveries in strict delivery
// order, coalescing contiguous identical simple outcomes into ranged
// Disposition frames and replenishing credit once. Runs on the frame loop.
func (r *ReceiverLink) completeBatch(ds []*Delivery, states []frames.DeliveryState) {
	s := r.session
	if s.conn.sessionsOut[s.outChannel] != s {
		return
	}
	if _, attached := s.linksOut[r.handle]; !attached || s.linksOut[r.handle] != linkEndpoint(r) {
		return
	}
	r.outstanding -= uint32(len(ds))
	settled := r.remote.ReceiverSettle() == frames.ReceiverSettleModeFirst

	stateAt := func(i int) frames.DeliveryState {
		if i < len(states) && states[i] != nil {
			return states[i]
		}
		return &frames.Accepted{}
	}

	for i := 0; i < len(ds); {
		if ds[i].Settled {
			i++
			continue
		}
		first := ds[i].ID
		last := first
		st := stateAt(i)
		if isSimpleCoalesceableState(st) {
			j := i + 1
			for j < len(ds) && !ds[j].Settled && ds[j].ID == last+1 && sameSimpleState(st, stateAt(j)) {
				last = ds[j].ID
				j++
			}
			i = j
		} else {
			i++
		}
		var lastPtr *uint32
		if last != first {
			lastPtr = &last
		}
		if err := s.write(&frames.Disposition{
			Role:    frames.RoleReceiver,
			First:   first,
			Last:    lastPtr,
			Settled: settled,
			State:   st,
		}, nil); err != nil {
			s.conn.shutdown(NewError(CondInternalError, err.Error()))
			return
		}
	}
	if r.peerCredit <= r.maxCredit/2 {
		if err := r.grantCredit(); err != nil {
			s.conn.shutdown(NewError(CondInternalError, err.Error()))
		}
	}
}

// SenderLink is a link on which this server sends messages to the peer.
type SenderLink struct {
	*link

	source *frames.Source
	target *frames.Target

	// ManualDrain, when set during AttachSender, leaves drain requests
	// pending until CompleteDrain is called, so the handler can deliver
	// available messages first. Otherwise a drain completes as soon as no
	// message is queued.
	ManualDrain bool

	// OnSettleBatch, when set during AttachSender, receives batched terminal
	// peer dispositions for deliveries sent on this link (replacing the
	// per-delivery SendOptions.OnSettle callback). It runs on the frame loop
	// and must not block; handlers should enqueue events onto a worker
	// channel and answer unsettled ones via ReplyDispositions.
	OnSettleBatch func(events []SettlementEvent)

	// Flow control state, owned by the frame loop.
	credit        uint32
	deliveryCount uint32
	drain         bool
	pending       []*outgoing
	nextTag       uint64
	// attachPending is set while the handler has not completed the attach.
	attachPending bool

	// Atomic snapshot updated on the frame loop before signalFlow, packing
	// available credit in the low 32 bits and drain in bit 32 so Credit()
	// reads a consistent (credit, drain) pair without a frame-loop roundtrip.
	flowStateAtomic atomic.Uint64
	detachedAtomic  atomic.Bool

	flowMu      sync.Mutex
	flowChanged chan struct{}
}

type batchResult struct {
	sent int
	err  error
}

type sendBatchState struct {
	remaining int
	sent      int
	done      chan batchResult
	finished  bool
}

// outgoing is a message waiting for credit or for its outcome.
type outgoing struct {
	link     *SenderLink
	payload  []byte
	tail     []byte
	opts     SendOptions
	done     chan error
	batch    *sendBatchState
	onSettle SettleFunc

	// Multi-frame continuation state, owned by the frame loop.
	started    bool
	aborted    bool
	offset     int
	deliveryID uint32
	tag        []byte
	settled    bool
}

// clearWireRefs releases payload and completion references once o has been
// written to the wire so unsettledOut does not pin message buffers in memory.
func (o *outgoing) clearWireRefs() {
	o.payload = nil
	o.tail = nil
	o.done = nil
	o.batch = nil
	o.opts = SendOptions{}
}

func (o *outgoing) finish(err error) {
	if o.batch != nil {
		bs := o.batch
		if err == nil {
			bs.sent++
		}
		bs.remaining--
		if !bs.finished && (err != nil || bs.remaining == 0) {
			bs.finished = true
			bs.done <- batchResult{sent: bs.sent, err: err}
		}
		return
	}
	if o.done != nil {
		o.done <- err
	}
}

// SettleFunc receives the outcome the peer reported for an unsettled
// delivery. When the peer left the delivery unsettled (receiver settle
// mode second), the delivery stays open until settle is called with the
// final outcome, which is sent to the peer; settle may be called from any
// goroutine. When the peer already settled, settle does nothing.
type SettleFunc func(state frames.DeliveryState, settle func(final frames.DeliveryState))

// SendOptions configures SenderLink.Send.
type SendOptions struct {
	// Tag is the delivery tag. If empty, a unique tag is generated.
	Tag []byte
	// Settled sends the delivery pre-settled. It is forced on when the
	// peer requested sender-settle-mode settled.
	Settled bool
	// MessageFormat is the transfer message-format.
	MessageFormat uint32
	// OnSettle, if set, is called on the frame loop with the outcome the
	// peer reports for an unsettled delivery. It must not block. Without
	// it, the peer's outcome is accepted as final.
	OnSettle SettleFunc
}

// Address returns the source address the peer receives from.
func (l *SenderLink) Address() string {
	if l.source == nil {
		return ""
	}
	return l.source.Address
}

// Source returns the source terminus echoed to the peer. AttachSender may
// modify it, for example to report the value of a filter.
func (l *SenderLink) Source() *frames.Source { return l.source }

// Target returns the peer's target terminus (including any server-assigned
// dynamic address).
func (l *SenderLink) Target() *frames.Target { return l.target }

// ReplyDispositions sends final settled dispositions for unsettled events
// received by OnSettleBatch, coalescing contiguous identical simple outcomes.
func (l *SenderLink) ReplyDispositions(replies []SettlementReply) {
	l.session.ReplyDispositions(replies)
}

func (l *SenderLink) syncFlowAtomics() {
	var avail uint32
	if q := uint32(len(l.pending)); l.credit > q {
		avail = l.credit - q
	}
	state := uint64(avail)
	if l.drain {
		state |= 1 << 32
	}
	l.flowStateAtomic.Store(state)
}

// Send transfers an encoded message to the peer. It blocks until the peer
// grants credit and the transfer is written, ctx is done or the link
// detaches. Send does not wait for the delivery outcome.
func (l *SenderLink) Send(ctx context.Context, payload []byte, opts SendOptions) error {
	done := make(chan error, 1)
	o := &outgoing{link: l, payload: payload, opts: opts, done: done, onSettle: opts.OnSettle}
	if !l.session.conn.post(func() { l.enqueue(o) }) {
		return ErrConnClosed
	}
	select {
	case err := <-done:
		return err
	case <-l.session.conn.done:
		select {
		case err := <-done:
			return err
		default:
			return ErrConnClosed
		}
	case <-ctx.Done():
		// Withdraw the message unless it was written in the meantime.
		if !l.session.conn.post(func() { l.withdraw(o, ctx.Err()) }) {
			select {
			case err := <-done:
				return err
			default:
				return ErrConnClosed
			}
		}
		select {
		case err := <-done:
			return err
		case <-l.session.conn.done:
			select {
			case err := <-done:
				return err
			default:
				return ErrConnClosed
			}
		}
	}
}

// SendBatch transfers a slice of encoded messages in one frame-loop turn and
// one coalesced socket flush. It returns how many messages were completely
// written before returning (on error or cancellation, messages[sent:] were
// not delivered to the peer).
func (l *SenderLink) SendBatch(ctx context.Context, msgs []OutboundMessage) (int, error) {
	if len(msgs) == 0 {
		return 0, nil
	}
	bs := &sendBatchState{
		remaining: len(msgs),
		done:      make(chan batchResult, 1),
	}
	items := make([]*outgoing, len(msgs))
	for i, m := range msgs {
		items[i] = &outgoing{
			link:     l,
			payload:  m.Payload,
			tail:     m.Tail,
			opts:     m.Opts,
			batch:    bs,
			onSettle: m.Opts.OnSettle,
		}
	}
	if !l.session.conn.post(func() { l.enqueueBatch(items) }) {
		return 0, ErrConnClosed
	}
	select {
	case res := <-bs.done:
		return res.sent, res.err
	case <-l.session.conn.done:
		select {
		case res := <-bs.done:
			return res.sent, res.err
		default:
			return 0, ErrConnClosed
		}
	case <-ctx.Done():
		if !l.session.conn.post(func() { l.withdrawBatch(items, bs, ctx.Err()) }) {
			select {
			case res := <-bs.done:
				return res.sent, res.err
			default:
				return 0, ErrConnClosed
			}
		}
		select {
		case res := <-bs.done:
			return res.sent, res.err
		case <-l.session.conn.done:
			select {
			case res := <-bs.done:
				return res.sent, res.err
			default:
				return 0, ErrConnClosed
			}
		}
	}
}

func (l *SenderLink) enqueue(o *outgoing) {
	if l.ctx.Err() != nil {
		o.finish(ErrLinkDetached)
		return
	}
	l.pending = append(l.pending, o)
	l.syncFlowAtomics()
	if err := l.flush(); err != nil {
		l.session.conn.shutdown(NewError(CondInternalError, err.Error()))
	}
}

func (l *SenderLink) enqueueBatch(items []*outgoing) {
	if l.ctx.Err() != nil {
		items[0].finish(ErrLinkDetached)
		return
	}
	l.pending = append(l.pending, items...)
	l.syncFlowAtomics()
	if err := l.flush(); err != nil {
		l.session.conn.shutdown(NewError(CondInternalError, err.Error()))
	}
}

func (l *SenderLink) withdraw(o *outgoing, err error) {
	for i, p := range l.pending {
		if p == o {
			if o.started {
				// Delivery already started on the wire: mark aborted so next
				// flush sends an AMQP abort transfer, and unblock Send now.
				o.aborted = true
				o.finish(err)
				return
			}
			copy(l.pending[i:], l.pending[i+1:])
			l.pending[len(l.pending)-1] = nil
			l.pending = l.pending[:len(l.pending)-1]
			l.syncFlowAtomics()
			o.finish(err)
			return
		}
	}
}

func (l *SenderLink) withdrawBatch(items []*outgoing, bs *sendBatchState, err error) {
	if bs.finished {
		return
	}
	set := make(map[*outgoing]struct{}, len(items))
	for _, it := range items {
		set[it] = struct{}{}
	}
	dst := l.pending[:0]
	for _, p := range l.pending {
		if _, match := set[p]; match {
			if p.started {
				p.aborted = true
				dst = append(dst, p)
			}
			continue
		}
		dst = append(dst, p)
	}
	for i := len(dst); i < len(l.pending); i++ {
		l.pending[i] = nil
	}
	l.pending = dst
	l.syncFlowAtomics()
	bs.finished = true
	bs.done <- batchResult{sent: bs.sent, err: err}
}

func (l *SenderLink) failPending(err error) {
	for i, o := range l.pending {
		if !o.aborted {
			o.finish(err)
		}
		l.pending[i] = nil
	}
	l.pending = nil
	l.syncFlowAtomics()
}

func (l *SenderLink) handleFlow(f *frames.Flow) error {
	// The receiver's view of delivery-count may lag ours; credit is
	// relative to it (2.6.7).
	count := l.deliveryCount
	if f.DeliveryCount != nil {
		count = *f.DeliveryCount
	}
	if f.LinkCredit != nil {
		l.credit = remainingCredit(count, *f.LinkCredit, l.deliveryCount)
	}
	l.drain = f.Drain
	l.syncFlowAtomics()
	l.signalFlow()
	if err := l.flush(); err != nil {
		return err
	}
	if f.Echo {
		return l.sendFlow()
	}
	return nil
}

// signalFlow wakes goroutines waiting in FlowChanged.
func (l *SenderLink) signalFlow() {
	l.flowMu.Lock()
	defer l.flowMu.Unlock()
	if l.flowChanged != nil {
		close(l.flowChanged)
		l.flowChanged = nil
	}
}

// CompleteAttach finishes an attach that AttachSender left pending by
// returning ErrAttachPending. A nil err accepts the link, echoing the
// current Source and Properties; otherwise the link is refused with err.
// It must be called from a goroutine other than the AttachSender call, and
// does nothing if the peer already detached.
func (l *SenderLink) CompleteAttach(err error) error {
	errc := make(chan error, 1)
	if !l.session.conn.post(func() {
		if !l.attachPending || l.ctx.Err() != nil {
			errc <- ErrLinkDetached
			return
		}
		l.attachPending = false
		s := l.session
		if err != nil {
			s.unregister(l)
			errc <- s.refuse(l.link, frames.RoleSender, err)
			return
		}
		if werr := s.acceptSender(l); werr != nil {
			errc <- werr
			return
		}
		errc <- l.flush()
	}) {
		return ErrConnClosed
	}
	select {
	case err := <-errc:
		return err
	case <-l.session.conn.done:
		return ErrConnClosed
	}
}

// Detach closes the link from the server side, reporting err to the peer.
// Pending sends fail with ErrLinkDetached.
func (l *SenderLink) Detach(err *frames.Error) error {
	errc := make(chan error, 1)
	if !l.session.conn.post(func() {
		s := l.session
		if l.ctx.Err() != nil {
			errc <- nil
			return
		}
		if l.attachPending {
			l.attachPending = false
			s.unregister(l)
			errc <- s.refuse(l.link, frames.RoleSender, err)
			return
		}
		errc <- s.detachLink(l, err)
	}) {
		return ErrConnClosed
	}
	select {
	case err := <-errc:
		return err
	case <-l.session.conn.done:
		return ErrConnClosed
	}
}

// FlowChanged returns a channel that is closed the next time the peer
// changes the link's credit or drain state. Obtain it before calling
// Credit so no change is missed.
func (l *SenderLink) FlowChanged() <-chan struct{} {
	l.flowMu.Lock()
	defer l.flowMu.Unlock()
	if l.flowChanged == nil {
		l.flowChanged = make(chan struct{})
	}
	return l.flowChanged
}

// Credit returns the credit available for messages not yet queued by Send
// and whether the peer requested a drain. Reads lock-free atomics without a
// frame-loop roundtrip.
func (l *SenderLink) Credit() (credit uint32, drain bool, err error) {
	if l.session.conn.closed.Load() {
		return 0, false, ErrConnClosed
	}
	if l.detachedAtomic.Load() || l.ctx.Err() != nil {
		return 0, false, ErrLinkDetached
	}
	state := l.flowStateAtomic.Load()
	return uint32(state), (state & (1 << 32)) != 0, nil
}

// CompleteDrain ends a pending drain request once every queued message was
// sent: the remaining credit is consumed and the peer is told the drain is
// done. It does nothing if no drain is pending.
func (l *SenderLink) CompleteDrain() error {
	errc := make(chan error, 1)
	if !l.session.conn.post(func() {
		if l.ctx.Err() != nil || !l.drain || len(l.pending) > 0 {
			errc <- nil
			return
		}
		errc <- l.finishDrain()
	}) {
		return ErrConnClosed
	}
	select {
	case err := <-errc:
		return err
	case <-l.session.conn.done:
		return ErrConnClosed
	}
}

// finishDrain consumes the remaining credit and tells the receiver the
// drain is complete, even if no credit was left (2.6.7).
func (l *SenderLink) finishDrain() error {
	l.deliveryCount += l.credit
	l.credit = 0
	err := l.sendFlow()
	l.drain = false
	l.syncFlowAtomics()
	return err
}

func (l *SenderLink) sendFlow() error {
	s := l.session
	next := s.nextIncomingID
	handle := l.handle
	count := l.deliveryCount
	credit := l.credit
	available := uint32(len(l.pending))
	return s.write(&frames.Flow{
		NextIncomingID: &next,
		IncomingWindow: s.incomingWindow,
		NextOutgoingID: s.nextOutgoingID,
		OutgoingWindow: DefaultSessionWindow,
		Handle:         &handle,
		DeliveryCount:  &count,
		LinkCredit:     &credit,
		Available:      &available,
		Drain:          l.drain,
	}, nil)
}

// flush sends pending messages while credit and session window allow, then
// completes a requested drain.
func (l *SenderLink) flush() error {
	if l.ctx.Err() != nil || l.attachPending {
		return nil
	}
	for len(l.pending) > 0 && (l.credit > 0 || l.pending[0].aborted) {
		o := l.pending[0]
		sent, err := l.transfer(o)
		if err != nil {
			return err
		}
		if !sent {
			break
		}
		l.pending[0] = nil
		l.pending = l.pending[1:]
		if len(l.pending) == 0 {
			l.pending = l.pending[:0]
		}
	}
	l.syncFlowAtomics()
	if l.drain && len(l.pending) == 0 && !l.ManualDrain {
		return l.finishDrain()
	}
	return nil
}

// sliceTwo returns the sub-range [off : off+n] across the logical
// concatenation of a followed by b without allocating.
func sliceTwo(a, b []byte, off, n int) ([]byte, []byte) {
	if n <= 0 {
		return nil, nil
	}
	la := len(a)
	if off >= la {
		start := off - la
		return b[start : start+n], nil
	}
	if off+n <= la {
		return a[off : off+n], nil
	}
	first := a[off:]
	return first, b[:n-len(first)]
}

// transfer writes o as one or more transfer frames while strictly respecting
// the peer's session incoming window (AMQP 1.0 §2.5.6). It reports false when
// the session window runs out before the delivery finishes; subsequent calls
// resume from o.offset.
func (l *SenderLink) transfer(o *outgoing) (bool, error) {
	s := l.session
	c := s.conn

	if s.remoteIncomingWindow == 0 {
		return false, nil
	}
	if o.started && o.aborted {
		if err := s.write(&frames.Transfer{Handle: l.handle, Aborted: true, Settled: true}, nil); err != nil {
			return false, err
		}
		o.clearWireRefs()
		s.nextOutgoingID++
		s.remoteIncomingWindow--
		return true, nil
	}

	maxFrame := int(min(c.maxFrameOut, 1<<24))
	totalLen := len(o.payload) + len(o.tail)

	if !o.started {
		settled := o.opts.Settled || l.remote.SenderSettle() == frames.SenderSettleModeSettled
		tag := o.opts.Tag
		if len(tag) == 0 {
			tag = binary.BigEndian.AppendUint64(nil, l.nextTag)
			l.nextTag++
		}
		deliveryID := s.nextDeliveryID
		format := o.opts.MessageFormat
		o.deliveryID = deliveryID
		o.tag = tag
		o.settled = settled

		// Fast path: single-frame delivery encoded once directly into scratch.
		if totalLen <= maxFrame-frames.HeaderSize-64 {
			first := &frames.Transfer{
				Handle:        l.handle,
				DeliveryID:    &deliveryID,
				DeliveryTag:   tag,
				MessageFormat: &format,
				Settled:       settled,
			}
			perf, err := frames.EncodeBody(c.writeScratch, first)
			if err != nil {
				return false, err
			}
			c.writeScratch = perf
			if frames.HeaderSize+len(perf)+totalLen <= maxFrame {
				if err := c.writeEncodedFrame2(frames.TypeAMQP, s.outChannel, perf, o.payload, o.tail); err != nil {
					return false, err
				}
				s.nextDeliveryID++
				s.nextOutgoingID++
				s.remoteIncomingWindow--
				l.credit--
				l.deliveryCount++
				o.finish(nil)
				o.clearWireRefs()
				if !settled {
					s.unsettledOut[deliveryID] = o
				}
				return true, nil
			}
		}

		// Multi-frame or large-header path.
		first := &frames.Transfer{
			Handle:        l.handle,
			DeliveryID:    &deliveryID,
			DeliveryTag:   tag,
			MessageFormat: &format,
			Settled:       settled,
			More:          true,
		}
		perf, err := frames.EncodeBody(c.writeScratch, first)
		if err != nil {
			return false, err
		}
		c.writeScratch = perf
		chunk := maxFrame - frames.HeaderSize - len(perf)
		if chunk <= 0 {
			return false, fmt.Errorf("max-frame-size %d too small for transfer", c.maxFrameOut)
		}
		if totalLen <= chunk {
			first.More = false
			perf, err = frames.EncodeBody(c.writeScratch, first)
			if err != nil {
				return false, err
			}
			c.writeScratch = perf
			if err := c.writeEncodedFrame2(frames.TypeAMQP, s.outChannel, perf, o.payload, o.tail); err != nil {
				return false, err
			}
			s.nextDeliveryID++
			s.nextOutgoingID++
			s.remoteIncomingWindow--
			l.credit--
			l.deliveryCount++
			o.finish(nil)
			o.clearWireRefs()
			if !settled {
				s.unsettledOut[deliveryID] = o
			}
			return true, nil
		}

		s.nextDeliveryID++
		o.started = true
		o.offset = chunk
		p1, p2 := sliceTwo(o.payload, o.tail, 0, chunk)
		if err := c.writeEncodedFrame2(frames.TypeAMQP, s.outChannel, perf, p1, p2); err != nil {
			return false, err
		}
		s.nextOutgoingID++
		s.remoteIncomingWindow--
	}

	// Continuation frames while session window permits.
	for o.offset < totalLen {
		if s.remoteIncomingWindow == 0 {
			return false, nil
		}
		ct := &frames.Transfer{Handle: l.handle, More: true}
		perf, err := frames.EncodeBody(c.writeScratch, ct)
		if err != nil {
			return false, err
		}
		c.writeScratch = perf
		chunk := maxFrame - frames.HeaderSize - len(perf)
		if chunk <= 0 {
			return false, fmt.Errorf("max-frame-size %d too small for transfer", c.maxFrameOut)
		}
		rem := totalLen - o.offset
		n := min(chunk, rem)
		if n == rem {
			ct.More = false
			perf, err = frames.EncodeBody(c.writeScratch, ct)
			if err != nil {
				return false, err
			}
			c.writeScratch = perf
		}
		p1, p2 := sliceTwo(o.payload, o.tail, o.offset, n)
		if err := c.writeEncodedFrame2(frames.TypeAMQP, s.outChannel, perf, p1, p2); err != nil {
			return false, err
		}
		o.offset += n
		s.nextOutgoingID++
		s.remoteIncomingWindow--
	}

	l.credit--
	l.deliveryCount++
	o.finish(nil)
	o.clearWireRefs()
	if !o.settled {
		s.unsettledOut[o.deliveryID] = o
	}
	return true, nil
}
