package amqpsb

import (
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/encoding"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/amqp/frames"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/broker"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/message"
)

// Message annotations Service Bus uses for system properties.
const (
	annotationSequenceNumber         = encoding.Symbol("x-opt-sequence-number")
	annotationEnqueuedTime           = encoding.Symbol("x-opt-enqueued-time")
	annotationEnqueuedSequenceNumber = encoding.Symbol("x-opt-enqueue-sequence-number")
	annotationLockedUntil            = encoding.Symbol("x-opt-locked-until")
	annotationMessageState           = encoding.Symbol("x-opt-message-state")
	annotationScheduledTime          = encoding.Symbol("x-opt-scheduled-enqueue-time")
	annotationPartitionKey           = encoding.Symbol("x-opt-partition-key")
	annotationViaPartitionKey        = encoding.Symbol("x-opt-via-partition-key")
	annotationPartitionID            = encoding.Symbol("x-opt-partition-id")
	annotationDeadLetterSource       = encoding.Symbol("x-opt-deadletter-source")
	annotationLockToken              = encoding.Symbol("x-opt-lock-token")
)

// zeroDeliveryTag is a shared 16-byte zero tag used for pre-settled
// ReceiveAndDelete deliveries (avoids a per-message tag allocation while
// keeping the 16-byte Guid length expected by Azure SDKs).
var zeroDeliveryTag = make([]byte, 16)

// incomingMessageWithTrace extracts the system properties the broker needs
// from an encoded message in a single prefix pass (never decoding the body),
// assigning a message id if absent, and additionally extracting Diagnostic-Id
// or traceparent from ApplicationProperties in the same pass when needTrace is
// true.
func incomingMessageWithTrace(payload []byte, needTrace bool) (broker.IncomingMessage, string, error) {
	info, err := frames.InspectIncoming(payload, needTrace)
	if err != nil {
		return broker.IncomingMessage{}, "", err
	}
	if info.Properties == nil || info.Properties.MessageID == nil {
		payload, err = info.SpliceMessageID(payload, message.NewID())
		if err != nil {
			return broker.IncomingMessage{}, "", err
		}
	}
	if info.HasSymbolicDescriptors {
		payload, err = frames.NormalizeSymbolicDescriptors(payload)
		if err != nil {
			return broker.IncomingMessage{}, "", err
		}
	}
	im := broker.IncomingMessage{Payload: payload}
	if p := info.Properties; p != nil {
		im.MessageID = broker.MessageIDString(p.MessageID)
		im.SessionID = p.GroupID
	}
	if h := info.Header; h != nil && h.TTL != nil && *h.TTL > 0 {
		im.TimeToLive = *h.TTL
	}
	if v, ok := info.MessageAnnotations.Get(annotationPartitionKey); ok {
		im.PartitionKey, _ = v.(string)
	}
	if v, ok := info.MessageAnnotations.Get(annotationViaPartitionKey); ok {
		im.ViaPartitionKey, _ = v.(string)
	}
	if v, ok := info.MessageAnnotations.Get(annotationScheduledTime); ok {
		if t, ok := v.(time.Time); ok {
			im.ScheduledEnqueueTime = t
		}
	}
	var traceID string
	if needTrace && len(info.ApplicationProperties) > 0 {
		for _, name := range [2]string{"Diagnostic-Id", "traceparent"} {
			if v, ok := info.ApplicationProperties.Get(name); ok {
				switch s := v.(type) {
				case string:
					traceID = s
				case encoding.Symbol:
					traceID = string(s)
				}
				if traceID != "" {
					break
				}
			}
		}
	}
	return im, traceID, nil
}

func applyDeliveryAnnotations(d *broker.Delivery, locked bool, h *frames.Header, deliveryAnn, msgAnn *encoding.Map) bool {
	// The header counts earlier deliveries; clients add one.
	h.DeliveryCount = uint32(max(0, d.DeliveryCount-1))

	effTTL := d.EffectiveTTL
	if effTTL == 0 && !d.ExpiresAt.IsZero() && !d.EnqueuedAt.IsZero() {
		effTTL = d.ExpiresAt.Sub(d.EnqueuedAt)
	}
	if effTTL > 0 && effTTL.Milliseconds() < 1<<32 {
		if h.TTL == nil || *h.TTL > effTTL {
			ttl := effTTL
			h.TTL = &ttl
		}
	}

	msgAnn.Set(annotationSequenceNumber, d.SequenceNumber)
	msgAnn.Set(annotationEnqueuedTime, d.EnqueuedAt)
	msgAnn.Set(annotationMessageState, int32(d.State))
	if d.DeadLetterSource != "" {
		msgAnn.Set(annotationDeadLetterSource, d.DeadLetterSource)
	}
	if d.OriginSeq > 0 {
		if _, exists := msgAnn.Get(annotationEnqueuedSequenceNumber); !exists {
			msgAnn.Set(annotationEnqueuedSequenceNumber, d.OriginSeq)
		}
	}
	if d.Partitioned {
		if _, exists := msgAnn.Get(annotationPartitionID); !exists {
			msgAnn.Set(annotationPartitionID, int16(d.Partition))
		}
	}

	if locked {
		msgAnn.Set(annotationLockedUntil, d.LockedUntil)
		deliveryAnn.Set(annotationLockToken, encoding.UUID(d.LockToken))
	} else {
		msgAnn.Delete(annotationLockedUntil)
		deliveryAnn.Delete(annotationLockToken)
	}
	return true
}

// deliveryPayload adds the system annotations of d to its stored message by
// rewriting only the transport prefix (Header, DeliveryAnnotations,
// MessageAnnotations). Properties, ApplicationProperties, and the body are
// copied byte for byte without decoding, and user DeliveryAnnotations are
// preserved.
func deliveryPayload(d *broker.Delivery, locked bool) ([]byte, error) {
	return frames.RewriteHeaderAnnotations(d.Payload, func(h *frames.Header, deliveryAnn, msgAnn *encoding.Map) bool {
		return applyDeliveryAnnotations(d, locked, h, deliveryAnn, msgAnn)
	})
}

// deliveryPayloadSplit is like deliveryPayload but returns the rewritten
// transport prefix and a zero-copy tail slice aliasing d.Payload separately
// for scatter delivery via amqp.OutboundMessage.
func deliveryPayloadSplit(d *broker.Delivery, locked bool) (prefix, tail []byte, err error) {
	return frames.RewriteHeaderAnnotationsSplit(d.Payload, func(h *frames.Header, deliveryAnn, msgAnn *encoding.Map) bool {
		return applyDeliveryAnnotations(d, locked, h, deliveryAnn, msgAnn)
	})
}

// deliveryTag encodes a lock token as a delivery tag. Service Bus uses the
// .NET Guid byte layout, whose first three fields are little-endian.
func deliveryTag(t broker.LockToken) []byte {
	b := t
	b[0], b[1], b[2], b[3] = b[3], b[2], b[1], b[0]
	b[4], b[5] = b[5], b[4]
	b[6], b[7] = b[7], b[6]
	return b[:]
}

// parseDeliveryTag decodes a 16-byte .NET Guid delivery tag back into a
// broker.LockToken without allocating.
func parseDeliveryTag(tag []byte) (broker.LockToken, bool) {
	var t broker.LockToken
	if len(tag) != len(t) {
		return t, false
	}
	t[0], t[1], t[2], t[3] = tag[3], tag[2], tag[1], tag[0]
	t[4], t[5] = tag[5], tag[4]
	t[6], t[7] = tag[7], tag[6]
	copy(t[8:], tag[8:])
	return t, true
}

// stringKeyed converts a map with string or symbol keys into application
// property entries, which must have string keys.
func stringKeyed(m encoding.Map) encoding.Map {
	if len(m) == 0 {
		return nil
	}
	out := make(encoding.Map, 0, len(m))
	for _, e := range m {
		switch k := e.Key.(type) {
		case string:
			out = append(out, e)
		case encoding.Symbol:
			out = append(out, encoding.MapEntry{Key: string(k), Value: e.Value})
		}
	}
	return out
}
