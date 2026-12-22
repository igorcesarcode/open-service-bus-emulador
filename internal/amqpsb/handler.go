// Package amqpsb maps AMQP links onto Service Bus: entity links go to the
// broker, and the $cbs and $management request/response nodes are served
// here.
package amqpsb

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/auth"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/broker"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/store"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/telemetry"
)

const (
	cbsAddress       = "$cbs"
	managementSuffix = "/$management"
)

// acceptedState is an immutable shared *frames.Accepted outcome.
var acceptedState = &frames.Accepted{}

// Service Bus specific error conditions.
const (
	condEntityDisabled = encoding.Symbol("com.microsoft:entity-disabled")
	condLockLost       = encoding.Symbol("com.microsoft:message-lock-lost")
	condMessageMissing = encoding.Symbol("com.microsoft:message-not-found")
	condDeadLetter     = encoding.Symbol("com.microsoft:dead-letter")
	condSessionLocked  = encoding.Symbol("com.microsoft:session-cannot-be-locked")
	condSessionLost    = encoding.Symbol("com.microsoft:session-lock-lost")
	condTimeout        = encoding.Symbol("com.microsoft:timeout")
	condServerBusy     = encoding.Symbol("com.microsoft:server-busy")
	condEntityExists   = encoding.Symbol("com.microsoft:entity-already-exists")
)

// Handler implements amqp.Handler for a Service Bus namespace.
type Handler struct {
	Broker *broker.Broker
	// MaxBatchSize is advertised to senders as
	// com.microsoft:max-message-batch-size. Zero omits the property.
	MaxBatchSize uint64
	// Auth checks CBS tokens and what they allow. Nil, or an authority
	// whose mode is none, accepts every client.
	Auth *auth.Authority
	// TxnTimeout is how long a transaction may stay open. Zero means
	// DefaultTxnTimeout.
	TxnTimeout time.Duration
	// Logger receives diagnostics. Nil disables logging.
	Logger *slog.Logger

	// linkSessions maps the names of session receiver links to their
	// session id. Management requests name the receiver link they act for
	// in associated-link-name.
	linkSessions sync.Map
}

var _ amqp.Handler = (*Handler)(nil)

func (h *Handler) logger() *slog.Logger {
	if h.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return h.Logger
}

// senderHandler implements amqp.BatchMessageHandler for client sender links so
// ReceiverLink drains ready deliveries in batches through Broker.SendMany.
type senderHandler struct {
	h    *Handler
	addr string
	via  string
}

var _ amqp.BatchMessageHandler = (*senderHandler)(nil)

func (s *senderHandler) HandleMessage(ctx context.Context, d *amqp.Delivery) frames.DeliveryState {
	return s.h.enqueue(ctx, s.addr, s.via, d)
}

func (s *senderHandler) HandleMessages(ctx context.Context, ds []*amqp.Delivery) []frames.DeliveryState {
	return s.h.enqueueBatch(ctx, s.addr, s.via, ds)
}

// AttachReceiver implements amqp.Handler for links on which clients send.
func (h *Handler) AttachReceiver(ctx context.Context, l *amqp.ReceiverLink) (_ amqp.MessageHandler, err error) {
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "amqp.attach", attribute.String("osb.link.role", "sender-to-broker"), telemetry.Entity(l.Address()))
		defer func() { done(attachErr(err)) }()
	}
	if l.Coordinator() != nil {
		return &coordinator{h: h}, nil
	}
	addr := l.Address()
	switch {
	case addr == cbsAddress:
		return &rpcNode{name: cbsAddress, handle: func(ctx context.Context, req *frames.Message, _ *amqp.SenderLink, _ []byte) *frames.Message {
			return h.handleCBS(ctx, req)
		}, log: h.logger()}, nil
	case strings.HasSuffix(addr, managementSuffix):
		target, err := h.Broker.Resolve(strings.TrimSuffix(addr, managementSuffix))
		if err != nil {
			return nil, amqpError(err)
		}
		if !h.authorizedAny(ctx, target.Entity.Path) {
			return nil, unauthorized(target.Entity.DisplayPath(), "Listen, Send or Manage")
		}
		m := &management{h: h, addr: target}
		return &rpcNode{name: addr, handle: m.handle, log: h.logger()}, nil
	}
	target, err := h.Broker.Resolve(addr)
	if err != nil {
		return nil, amqpError(err)
	}
	if !h.authorized(ctx, target.Entity.Path, auth.Send) {
		return nil, unauthorized(target.Entity.DisplayPath(), "Send")
	}
	if target.Subqueue != broker.SubqueueActive || target.Entity.Kind == broker.KindSubscription {
		return nil, amqp.NewError(amqp.CondNotAllowed, fmt.Sprintf("cannot send to %s", target))
	}
	// The SDKs size messages and batches from these limits, so they follow
	// the entity's MaxMessageSizeInKilobytes when it is lower.
	batch := h.MaxBatchSize
	if kb := target.Entity.Properties.MaxMessageSizeInKilobytes; kb > 0 {
		if entityLimit := uint64(kb) * 1024; batch == 0 || entityLimit < batch {
			batch = entityLimit
			l.MaxMessageSize = entityLimit
		}
	}
	if batch > 0 {
		l.Properties = encoding.Map{{Key: encoding.Symbol("com.microsoft:max-message-batch-size"), Value: batch}}
	}
	// A send-via link: the messages are for the destination the link names,
	// and go through the entity the link is attached to.
	via := ""
	if v, ok := l.RemoteAttach().Properties.Get(transferDestination); ok {
		if dest, _ := v.(string); dest != "" {
			via, addr = target.Entity.Path, dest
			if !h.authorized(ctx, auth.EntityFromResource(dest), auth.Send) {
				return nil, unauthorized(dest, "Send")
			}
		}
	}
	return &senderHandler{h: h, addr: addr, via: via}, nil
}

// AttachSender implements amqp.Handler for links on which clients receive.
func (h *Handler) AttachSender(ctx context.Context, l *amqp.SenderLink) (err error) {
	if telemetry.Enabled() {
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "amqp.attach", attribute.String("osb.link.role", "receiver-from-broker"), telemetry.Entity(l.Address()))
		defer func() { done(attachErr(err)) }()
	}
	addr := l.Address()
	switch {
	case addr == cbsAddress:
		return nil
	case strings.HasSuffix(addr, managementSuffix):
		target, err := h.Broker.Resolve(strings.TrimSuffix(addr, managementSuffix))
		if err != nil {
			return amqpError(err)
		}
		if !h.authorizedAny(ctx, target.Entity.Path) {
			return unauthorized(target.Entity.DisplayPath(), "Listen, Send or Manage")
		}
		return nil
	}
	target, err := h.Broker.Resolve(addr)
	if err != nil {
		return amqpError(err)
	}
	if !h.authorized(ctx, target.Entity.Path, auth.Listen) {
		return unauthorized(target.Entity.DisplayPath(), "Listen")
	}
	if target.Entity.Kind == broker.KindTopic {
		return amqp.NewError(amqp.CondNotAllowed, fmt.Sprintf("cannot receive from topic %s; receive from a subscription", target))
	}
	if fwd := target.Entity.Properties.ForwardTo; fwd != "" && target.Subqueue == broker.SubqueueActive {
		return amqp.NewError(amqp.CondNotAllowed, fmt.Sprintf(
			"cannot receive from %s, which forwards its messages to %s", target, fwd))
	}
	mode := broker.PeekLock
	remote := l.RemoteAttach()
	if remote.ReceiverSettle() == frames.ReceiverSettleModeFirst && remote.SenderSettle() == frames.SenderSettleModeSettled {
		mode = broker.ReceiveAndDelete
	}
	l.ManualDrain = true
	r := &receiver{h: h, link: l, addr: target, mode: mode}

	sessionID, sessionful := sessionFilter(l.Source())
	sessionEntity := target.Entity.Properties.RequiresSession && target.Subqueue == broker.SubqueueActive
	switch {
	case sessionful && !sessionEntity:
		return amqp.NewError(amqp.CondNotAllowed, fmt.Sprintf(
			"It is not possible for an entity that does not require sessions to create a sessionful message receiver. Entity: %s", target))
	case !sessionful && sessionEntity:
		return amqp.NewError(amqp.CondNotAllowed, fmt.Sprintf(
			"It is not possible for an entity that requires sessions to create a non-sessionful message receiver. Entity: %s", target))
	case sessionful:
		if mode == broker.PeekLock {
			r.startSettle()
		}
		// Locking a session may have to wait for one to become available,
		// so the attach completes in the background.
		go r.acceptSession(sessionID, acceptTimeout(remote))
		return amqp.ErrAttachPending
	}
	if mode == broker.PeekLock {
		r.startSettle()
	}
	go r.run(l.Context())
	return nil
}

const (
	sessionFilterName = encoding.Symbol("com.microsoft:session-filter")
	sessionFilterCode = uint64(0x00000137000000C)
)

// sessionFilter reports whether src requests a session receiver and which
// session; an empty id asks for the next available session.
func sessionFilter(src *frames.Source) (string, bool) {
	if src == nil {
		return "", false
	}
	v, ok := src.Filter.Get(sessionFilterName)
	if !ok {
		return "", false
	}
	if d, ok := v.(encoding.Described); ok {
		v = d.Value
	}
	id, _ := v.(string)
	return id, true
}

// setSessionFilter reports the locked session in src, in the encoding the
// client used: the Go SDK sends a described value and requires one back,
// while the JavaScript SDK sends and compares a plain string.
func setSessionFilter(src *frames.Source, id string) {
	v, _ := src.Filter.Get(sessionFilterName)
	if _, described := v.(encoding.Described); described {
		src.Filter.Set(sessionFilterName, encoding.Described{Descriptor: sessionFilterCode, Value: id})
		return
	}
	src.Filter.Set(sessionFilterName, id)
}

// defaultAcceptTimeout is how long AcceptNextSession waits when the client
// sets no timeout, matching Service Bus.
const defaultAcceptTimeout = time.Minute

// acceptTimeout returns how long to wait for a session, from the
// com.microsoft:timeout link property. Clients derive that property from
// their own deadline, so the server answers a little earlier: a reply
// arriving after the deadline would be lost.
func acceptTimeout(a *frames.Attach) time.Duration {
	v, ok := a.Properties.Get(encoding.Symbol("com.microsoft:timeout"))
	if !ok {
		return defaultAcceptTimeout
	}
	var ms int64
	switch v := v.(type) {
	case uint32:
		ms = int64(v)
	case uint64:
		ms = int64(min(v, 1<<40))
	case int32:
		ms = int64(v)
	case int64:
		ms = v
	default:
		return defaultAcceptTimeout
	}
	d := time.Duration(ms) * time.Millisecond
	return d - min(d/10, time.Second)
}

func decodeDelivery(d *amqp.Delivery, needTrace bool) ([]broker.IncomingMessage, string, error) {
	if d.Format != frames.MessageFormatBatch {
		im, traceID, err := incomingMessageWithTrace(d.Payload, needTrace)
		if err != nil {
			return nil, "", err
		}
		return []broker.IncomingMessage{im}, traceID, nil
	}
	// Each data section of a batch holds one complete encoded message.
	batch, err := frames.UnmarshalMessage(d.Payload)
	if err != nil {
		return nil, "", err
	}
	msgs := make([]broker.IncomingMessage, 0, len(batch.Data))
	var traceID string
	for _, p := range batch.Data {
		im, tid, err := incomingMessageWithTrace(p, needTrace && traceID == "")
		if err != nil {
			return nil, "", err
		}
		if tid != "" && traceID == "" {
			traceID = tid
		}
		msgs = append(msgs, im)
	}
	return msgs, traceID, nil
}

// enqueue is the transfer of a single delivery (one message or an AMQP batch)
// from a client.
func (h *Handler) enqueue(ctx context.Context, addr, via string, d *amqp.Delivery) (state frames.DeliveryState) {
	needTrace := telemetry.Enabled()
	msgs, traceID, err := decodeDelivery(d, needTrace)
	if needTrace {
		if traceID != "" {
			ctx = telemetry.ExtractTraceparent(ctx, traceID)
		}
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "amqp.transfer", telemetry.Entity(addr),
			attribute.Int("osb.bytes", len(d.Payload)), attribute.Bool("osb.batch", d.Format == frames.MessageFormatBatch))
		var terr error
		defer func() {
			if r, ok := state.(*frames.Rejected); ok && r.Error != nil {
				terr = r.Error
			}
			done(&terr)
		}()
	}
	if err != nil {
		return &frames.Rejected{Error: amqp.NewError(amqp.CondDecodeError, err.Error())}
	}
	if ts, ok := d.State.(*frames.TransactionalState); ok {
		// The messages wait in the transaction until it commits, so detach the
		// delivery buffer before ReceiverLink releases it on return.
		d.DetachPayload()
		target, err := h.Broker.Resolve(addr)
		if err != nil {
			return &frames.Rejected{Error: amqpError(err)}
		}
		return h.enlistSend(ctx, ts, target.Entity, via, msgs)
	}
	if _, err := h.Broker.Send(ctx, addr, msgs); err != nil {
		return &frames.Rejected{Error: amqpError(err)}
	}
	return acceptedState
}

// enqueueBatch processes a slice of deliveries in strict delivery order,
// batching contiguous non-transactional deliveries through Broker.SendMany
// while preserving per-delivery error isolation and atomic AMQP batch slots.
func (h *Handler) enqueueBatch(ctx context.Context, addr, via string, ds []*amqp.Delivery) []frames.DeliveryState {
	if len(ds) == 0 {
		return nil
	}
	if len(ds) == 1 {
		return []frames.DeliveryState{h.enqueue(ctx, addr, via, ds[0])}
	}
	out := make([]frames.DeliveryState, len(ds))
	needTrace := telemetry.Enabled()

	for i := 0; i < len(ds); {
		if _, isTxn := ds[i].State.(*frames.TransactionalState); isTxn {
			out[i] = h.enqueue(ctx, addr, via, ds[i])
			i++
			continue
		}
		start := i
		for i < len(ds) {
			if _, isTxn := ds[i].State.(*frames.TransactionalState); isTxn {
				break
			}
			i++
		}
		if i-start == 1 {
			out[start] = h.enqueue(ctx, addr, via, ds[start])
			continue
		}
		h.enqueueNonTxnRun(ctx, addr, ds[start:i], out[start:i], needTrace)
	}
	return out
}

func (h *Handler) enqueueNonTxnRun(ctx context.Context, addr string, run []*amqp.Delivery, out []frames.DeliveryState, needTrace bool) {
	batches := make([][]broker.IncomingMessage, 0, len(run))
	slotIdx := make([]int, 0, len(run))
	var (
		traceID    string
		totalBytes int
	)
	for j, d := range run {
		totalBytes += len(d.Payload)
		msgs, tid, err := decodeDelivery(d, needTrace && traceID == "")
		if err != nil {
			out[j] = &frames.Rejected{Error: amqp.NewError(amqp.CondDecodeError, err.Error())}
			continue
		}
		if tid != "" && traceID == "" {
			traceID = tid
		}
		batches = append(batches, msgs)
		slotIdx = append(slotIdx, j)
	}
	if len(batches) == 0 {
		return
	}
	var terr error
	if needTrace {
		if traceID != "" {
			ctx = telemetry.ExtractTraceparent(ctx, traceID)
		}
		var done func(*error)
		ctx, done = telemetry.Operation(ctx, "amqp.transfer", telemetry.Entity(addr),
			attribute.Int("osb.bytes", totalBytes), attribute.Int("osb.count", len(batches)))
		defer done(&terr)
	}
	results := h.Broker.SendMany(ctx, addr, batches)
	for k, res := range results {
		j := slotIdx[k]
		if res.Err != nil {
			if terr == nil {
				terr = res.Err
			}
			out[j] = &frames.Rejected{Error: amqpError(res.Err)}
		} else {
			out[j] = acceptedState
		}
	}
}

// amqpError maps broker errors to AMQP error conditions.
func amqpError(err error) *frames.Error {
	var fe *frames.Error
	if errors.As(err, &fe) {
		return fe
	}
	cond := amqp.CondInternalError
	switch {
	case errors.Is(err, broker.ErrEntityNotFound), errors.Is(err, broker.ErrRuleNotFound):
		cond = amqp.CondNotFound
	case errors.Is(err, broker.ErrEntityExists):
		cond = condEntityExists
	case errors.Is(err, broker.ErrEntityDisabled):
		cond = condEntityDisabled
	case errors.Is(err, broker.ErrLockLost):
		cond = condLockLost
	case errors.Is(err, broker.ErrMessageNotFound):
		cond = condMessageMissing
	case errors.Is(err, broker.ErrSessionCannotBeLocked):
		cond = condSessionLocked
	case errors.Is(err, broker.ErrSessionLockLost):
		cond = condSessionLost
	case errors.Is(err, broker.ErrNoSessionAvailable), errors.Is(err, context.DeadlineExceeded):
		cond = condTimeout
	case errors.Is(err, broker.ErrSessionRequired), errors.Is(err, broker.ErrInvalidOperation), errors.Is(err, broker.ErrReadOnly):
		cond = amqp.CondNotAllowed
	case errors.Is(err, broker.ErrQuotaExceeded):
		cond = amqp.CondResourceLimitExceeded
	case errors.Is(err, broker.ErrMessageTooLarge):
		cond = amqp.CondMessageSizeExceeded
	case errors.Is(err, store.ErrThrottled):
		cond = condServerBusy
	case errors.Is(err, errBadRequest):
		cond = amqp.CondInvalidField
	}
	return amqp.NewError(cond, err.Error())
}

// Status codes used in request/response replies.
const (
	statusOK             int32 = 200
	statusAccepted       int32 = 202
	statusNoContent      int32 = 204
	statusBadRequest     int32 = 400
	statusUnauthorized   int32 = 401
	statusForbidden      int32 = 403
	statusNotFound       int32 = 404
	statusRequestTimeout int32 = 408
	statusConflict       int32 = 409
	statusGone           int32 = 410
	statusTooLarge       int32 = 413
	statusInternal       int32 = 500
	statusNotImpl        int32 = 501
	statusServerBusy     int32 = 503
)

// rpcError maps a broker, validation, or AMQP error to a $management status
// code and Service Bus errorCondition symbol.
func rpcError(err error) (int32, encoding.Symbol) {
	var fe *frames.Error
	if errors.As(err, &fe) {
		return statusForCondition(fe.Condition), fe.Condition
	}
	switch {
	case errors.Is(err, broker.ErrLockLost):
		return statusGone, condLockLost
	case errors.Is(err, broker.ErrSessionLockLost):
		return statusGone, condSessionLost
	case errors.Is(err, broker.ErrSessionCannotBeLocked):
		return statusGone, condSessionLocked
	case errors.Is(err, broker.ErrMessageNotFound):
		return statusNotFound, condMessageMissing
	case errors.Is(err, broker.ErrEntityNotFound), errors.Is(err, broker.ErrRuleNotFound):
		return statusNotFound, amqp.CondNotFound
	case errors.Is(err, broker.ErrEntityExists):
		return statusConflict, condEntityExists
	case errors.Is(err, broker.ErrQuotaExceeded):
		return statusForbidden, amqp.CondResourceLimitExceeded
	case errors.Is(err, broker.ErrReadOnly):
		return statusForbidden, amqp.CondNotAllowed
	case errors.Is(err, broker.ErrMessageTooLarge):
		return statusTooLarge, amqp.CondMessageSizeExceeded
	case errors.Is(err, store.ErrThrottled):
		return statusServerBusy, condServerBusy
	case errors.Is(err, broker.ErrEntityDisabled):
		return statusBadRequest, condEntityDisabled
	case errors.Is(err, broker.ErrInvalidOperation), errors.Is(err, broker.ErrSessionRequired):
		return statusBadRequest, amqp.CondNotAllowed
	case errors.Is(err, errBadRequest):
		return statusBadRequest, amqp.CondInvalidField
	case errors.Is(err, context.DeadlineExceeded):
		return statusRequestTimeout, condTimeout
	}
	return statusInternal, amqp.CondInternalError
}

func statusForCondition(cond encoding.Symbol) int32 {
	switch cond {
	case condLockLost, condSessionLost, condSessionLocked:
		return statusGone
	case condMessageMissing, amqp.CondNotFound:
		return statusNotFound
	case condEntityExists:
		return statusConflict
	case amqp.CondUnauthorizedAccess:
		return statusUnauthorized
	case amqp.CondResourceLimitExceeded:
		return statusForbidden
	case amqp.CondMessageSizeExceeded:
		return statusTooLarge
	case condTimeout:
		return statusRequestTimeout
	case condServerBusy:
		return statusServerBusy
	case amqp.CondNotImplemented:
		return statusNotImpl
	case condEntityDisabled, amqp.CondNotAllowed, amqp.CondInvalidField, amqp.CondDecodeError,
		condTxnUnknownID, condTxnRollback, condTxnTimeout:
		return statusBadRequest
	}
	return statusInternal
}

// handleCBS serves the claims-based security node.
func (h *Handler) handleCBS(ctx context.Context, req *frames.Message) *frames.Message {
	op, _ := appProperty(req, "operation")
	if op != "put-token" {
		return statusReply(statusBadRequest, fmt.Sprintf("unsupported $cbs operation %q", op))
	}
	tokenType, _ := appProperty(req, "type")
	audience, _ := appProperty(req, "name")
	// Like Service Bus, reject tokens for entities that do not exist; this is
	// how clients learn that a queue or topic is missing.
	if entity := audienceEntity(audience); entity != "" && !h.Broker.Exists(entity) {
		return statusReply(statusNotFound, fmt.Sprintf("The messaging entity '%s' could not be found.", entity))
	}
	if h.Auth.Enabled() {
		claims, err := h.Auth.Authenticate(ctx, tokenType, audience, req.Value)
		if err != nil {
			return statusReply(statusUnauthorized, err.Error())
		}
		h.claimsOf(ctx).put(audience, claims)
	}
	h.logger().Debug("cbs token accepted", "audience", audience, "type", tokenType)
	return statusReply(statusAccepted, "Accepted")
}

// audienceEntity extracts the entity path from a CBS audience such as
// "amqp://host/queue" or "sb://host/topic/$management". It returns "" for
// namespace-wide audiences.
func audienceEntity(audience string) string {
	path := audience
	if i := strings.Index(path, "://"); i >= 0 {
		path = path[i+3:]
		if j := strings.IndexByte(path, '/'); j >= 0 {
			path = path[j+1:]
		} else {
			path = ""
		}
	}
	if i := strings.IndexAny(path, "?#"); i >= 0 {
		path = path[:i]
	}
	path = strings.TrimSuffix(strings.Trim(path, "/"), managementSuffix)
	return strings.Trim(path, "/")
}

func appProperty(m *frames.Message, name string) (string, bool) {
	v, ok := m.ApplicationProperties.Get(name)
	if !ok {
		return "", false
	}
	switch v := v.(type) {
	case string:
		return v, true
	case encoding.Symbol:
		return string(v), true
	}
	return "", false
}

// statusReply is a $cbs response.
func statusReply(code int32, description string) *frames.Message {
	return &frames.Message{
		ApplicationProperties: encoding.Map{
			{Key: "status-code", Value: code},
			{Key: "status-description", Value: description},
		},
	}
}

// managementReply is a $management response. Service Bus names its status
// properties in camel case there, and the JavaScript SDK reads them by that
// name to recognize a 204 with no body.
func managementReply(code int32, description string) *frames.Message {
	return &frames.Message{
		ApplicationProperties: encoding.Map{
			{Key: "statusCode", Value: code},
			{Key: "statusDescription", Value: description},
		},
	}
}

// managementErrorReply is a $management error response including errorCondition
// (encoded as an AMQP symbol to match Service Bus and the .NET SDK) alongside
// statusCode and statusDescription.
func managementErrorReply(code int32, cond encoding.Symbol, description string) *frames.Message {
	props := encoding.Map{
		{Key: "statusCode", Value: code},
		{Key: "statusDescription", Value: description},
	}
	if cond != "" {
		props = append(props, encoding.MapEntry{Key: "errorCondition", Value: cond})
	}
	return &frames.Message{ApplicationProperties: props}
}

// attachErr is the error to report for an attach: a pending attach, which
// completes in the background, is not a failure.
func attachErr(err error) *error {
	if errors.Is(err, amqp.ErrAttachPending) {
		err = nil
	}
	return &err
}

func init() {
	// A peer that went away is not a failure of the emulator.
	telemetry.AddClassifier(func(err error) string {
		if errors.Is(err, amqp.ErrLinkDetached) || errors.Is(err, amqp.ErrConnClosed) || errors.Is(err, amqp.ErrServerClosed) {
			return "canceled"
		}
		return ""
	})
}
