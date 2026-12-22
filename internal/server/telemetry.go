package server

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/broker"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/telemetry"
)

// maxGaugeEntities bounds how many entities the message gauge reads at each
// export, since each read is a query.
const maxGaugeEntities = 200

var (
	attrStateActive     = attribute.String("state", "active")
	attrStateDeadLetter = attribute.String("state", "dead_letter")
	attrStateDeferred   = attribute.String("state", "deferred")
	attrStateScheduled  = attribute.String("state", "scheduled")
	attrStateSizeBytes  = attribute.String("state", "size_bytes")
)

// registerGauges makes the gauges that read the state of the emulator at each
// export: how many entities there are, and how many messages each queue and
// subscription holds, by state.
func (s *Server) registerGauges() {
	r1 := telemetry.Gauge("osb.entities", "{entity}", "Queues, topics and subscriptions", func(ctx context.Context, observe func(int64, ...attribute.KeyValue)) {
		for _, n := range s.Namespaces() {
			nsAttr := attribute.String("osb.namespace", n.Name())
			for _, kind := range []broker.EntityKind{broker.KindQueue, broker.KindTopic, broker.KindSubscription} {
				observe(int64(len(n.Broker().Entities(kind, ""))),
					nsAttr, attribute.String("osb.entity.kind", string(kind)))
			}
		}
	})
	r2 := telemetry.Gauge("osb.entity.messages", "{message}", "Messages held by a queue or subscription, by state", func(ctx context.Context, observe func(int64, ...attribute.KeyValue)) {
		seen := 0
		for _, n := range s.Namespaces() {
			b := n.Broker()
			nsAttr := attribute.String("osb.namespace", n.Name())
			for _, kind := range []broker.EntityKind{broker.KindQueue, broker.KindSubscription} {
				for _, e := range b.Entities(kind, "") {
					if seen++; seen > maxGaugeEntities {
						return
					}
					c, err := b.Counts(ctx, e.Path)
					if err != nil {
						continue
					}
					entityAttr := attribute.String("osb.entity", e.DisplayPath())
					observe(c.Active, nsAttr, entityAttr, attrStateActive)
					observe(c.DeadLetter, nsAttr, entityAttr, attrStateDeadLetter)
					observe(c.Deferred, nsAttr, entityAttr, attrStateDeferred)
					observe(c.Scheduled, nsAttr, entityAttr, attrStateScheduled)
					observe(c.SizeBytes, nsAttr, entityAttr, attrStateSizeBytes)
				}
			}
		}
	})
	s.mu.Lock()
	for _, r := range []metric.Registration{r1, r2} {
		if r != nil {
			s.gaugeRegs = append(s.gaugeRegs, r)
		}
	}
	s.mu.Unlock()
}

func (s *Server) unregisterGauges() {
	s.mu.Lock()
	regs := s.gaugeRegs
	s.gaugeRegs = nil
	s.mu.Unlock()
	for _, r := range regs {
		_ = r.Unregister()
	}
}
