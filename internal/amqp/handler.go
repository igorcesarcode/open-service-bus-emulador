package amqp

import (
	"context"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
)

// Handler decides how links attached by peers behave.
//
// Both methods run on the connection's frame loop, so they must not block
// for long; slow work belongs in the returned MessageHandler or in
// goroutines that call SenderLink.Send.
type Handler interface {
	// AttachReceiver is called when the peer attaches a link to send
	// messages to this server. Returning an error refuses the link; a
	// *frames.Error controls the condition reported to the peer.
	AttachReceiver(ctx context.Context, l *ReceiverLink) (MessageHandler, error)

	// AttachSender is called when the peer attaches a link to receive
	// messages from this server. The handler may adjust l.Source before
	// returning; the adjusted terminus is echoed to the peer. Returning an
	// error refuses the link. Returning ErrAttachPending defers the answer:
	// the handler later calls l.CompleteAttach from another goroutine,
	// while the connection keeps serving other links.
	AttachSender(ctx context.Context, l *SenderLink) error
}

// MessageHandler processes the deliveries of one receiving link. Calls for
// a link are sequential and in delivery order. The returned state is sent
// to the peer as the delivery outcome unless the peer settled it already.
//
// Delivery.Payload may be backed by a pooled buffer that ReceiverLink releases
// once HandleMessage returns; handlers that retain slices referencing
// Delivery.Payload after returning must call Delivery.DetachPayload first.
type MessageHandler interface {
	HandleMessage(ctx context.Context, d *Delivery) frames.DeliveryState
}

// BatchMessageHandler is an optional interface a MessageHandler may implement
// to process multiple buffered deliveries on a receiving link in strict
// delivery order in a single call. The returned slice must have the same
// length as ds; nil entries default to *frames.Accepted.
//
// Like HandleMessage, handlers that retain slices referencing any delivery's
// Payload past HandleMessages returning must call Delivery.DetachPayload first.
type BatchMessageHandler interface {
	MessageHandler
	HandleMessages(ctx context.Context, ds []*Delivery) []frames.DeliveryState
}

// MessageHandlerFunc adapts a function to MessageHandler.
type MessageHandlerFunc func(ctx context.Context, d *Delivery) frames.DeliveryState

// HandleMessage calls f(ctx, d).
func (f MessageHandlerFunc) HandleMessage(ctx context.Context, d *Delivery) frames.DeliveryState {
	return f(ctx, d)
}

// Delivery is a complete message received on a link.
type Delivery struct {
	ID      uint32
	Tag     []byte
	Format  uint32
	Settled bool
	// State is the delivery state the peer sent with the transfer: a
	// *frames.TransactionalState for a delivery that belongs to a
	// transaction, or nil.
	State frames.DeliveryState
	// Payload holds the encoded message: the concatenation of the payloads
	// of every transfer frame of the delivery.
	Payload []byte

	link *ReceiverLink
	// pooled holds a transfer/assembly buffer released when the handler returns
	// unless ownership was detached via DetachPayload.
	pooled *frames.PooledBuf
	// oversized marks a delivery past the link's maximum message size,
	// whose payload is dropped.
	oversized bool
}

// Link returns the link the delivery arrived on.
func (d *Delivery) Link() *ReceiverLink { return d.link }

// DetachPayload transfers ownership of d.Payload (and d.Tag) to the caller so
// Delivery.Release will not recycle the backing buffer. Call this before
// returning from HandleMessage or HandleMessages whenever any slice aliasing
// d.Payload may outlive the handler call.
func (d *Delivery) DetachPayload() {
	if d != nil {
		d.pooled = nil
	}
}

// Release returns any pooled buffer backing d.Payload to the pool. It is safe
// to call multiple times, on nil, or after DetachPayload.
func (d *Delivery) Release() {
	if d == nil || d.pooled == nil {
		return
	}
	pb := d.pooled
	d.pooled = nil
	d.Payload = nil
	d.Tag = nil
	pb.Release()
}

// Message decodes the payload.
func (d *Delivery) Message() (*frames.Message, error) {
	return frames.UnmarshalMessage(d.Payload)
}

// OutboundMessage is one message submitted to SenderLink.SendBatch.
// When Tail is non-empty, the wire payload is Payload followed by Tail,
// written directly to the transport buffer without copying them into a
// single contiguous slice.
type OutboundMessage struct {
	Payload []byte
	Tail    []byte
	Opts    SendOptions
}

// SettlementEvent is one terminal delivery outcome reported by the peer on a
// SenderLink and passed to SenderLink.OnSettleBatch.
type SettlementEvent struct {
	DeliveryID uint32
	Tag        []byte
	State      frames.DeliveryState
	// Settled reports whether the peer already settled the delivery
	// (receiver-settle-mode first). When false, the handler must answer
	// via SenderLink.ReplyDispositions or Session.ReplyDispositions.
	Settled bool
}

// SettlementReply is the final outcome sent back to the peer for an
// unsettled SettlementEvent.
type SettlementReply struct {
	DeliveryID uint32
	State      frames.DeliveryState
	// Unsettled, when true, sends Settled=false instead of Settled=true.
	Unsettled bool
}
