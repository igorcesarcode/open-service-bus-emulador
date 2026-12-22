package broker

import (
	"context"
	"log/slog"
	"math"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/store"
	"github.com/igorcesarcode/open-service-bus-emulador/internal/telemetry"
)

// maxTimerSleep bounds how long the timer loop sleeps without checking, as
// a safety net against missed wakeups.
const maxTimerSleep = 5 * time.Second

// timerBatch bounds the work done per transaction so that the writer is
// not held for long.
const timerBatch = 500

// runTimers activates scheduled messages, expires messages whose time to
// live passed and wakes receivers when locks lapse.
func (b *Broker) runTimers(ctx context.Context) {
	defer close(b.done)
	last := b.nowMillis()
	timer := time.NewTimer(maxTimerSleep)
	defer timer.Stop()
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	for {
		now := b.nowMillis()
		// Never zero nextWake while sweeping: after this pass the loop sleeps
		// no later than now+maxTimerSleep, so concurrent sends/receives with
		// distant TTLs or locks do not re-poke the loop.
		b.nextWake.Store(now + maxTimerSleep.Milliseconds())
		b.forceSweep.Store(false)

		next, err := b.processTimers(ctx, last, now)
		if err != nil && ctx.Err() == nil {
			b.log.Error("processing message timers", "err", err)
		}
		idle, err := b.sweepIdle(ctx, now)
		if err != nil && ctx.Err() == nil {
			b.log.Error("deleting idle entities", "err", err)
		}
		if err := b.flushMetrics(ctx, b.now(), false); err != nil && ctx.Err() == nil {
			b.log.Error("writing metrics", "err", err)
		}
		if idle > 0 && (next == 0 || idle < next) {
			next = idle
		}
		last = now

		now2 := b.nowMillis()
		sleepUntil := now2 + maxTimerSleep.Milliseconds()
		if next > 0 && next < sleepUntil {
			sleepUntil = next
		}
		// Fold in any earlier deadline poked while sweeping.
		if want := b.wantWake.Swap(math.MaxInt64); want > 0 && want < sleepUntil {
			sleepUntil = want
		}
		b.nextWake.Store(sleepUntil)

		// Wait until sleepUntil, forced sweep, or cancellation. Pokes for a
		// future deadline (> now) simply shorten the timer without running DB sweeps.
		for {
			if b.forceSweep.Swap(false) {
				break
			}
			nowWait := b.nowMillis()
			if sleepUntil <= nowWait {
				break
			}
			wait := max(time.Duration(sleepUntil-nowWait)*time.Millisecond, time.Millisecond)
			timer.Reset(wait)
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				goto doSweep
			case <-b.poke:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				if b.forceSweep.Swap(false) {
					goto doSweep
				}
				if want := b.wantWake.Swap(math.MaxInt64); want > 0 && want < sleepUntil {
					sleepUntil = want
					b.nextWake.Store(sleepUntil)
				}
			}
		}
	doSweep:
	}
}

// processTimers handles every timer due at now and returns the next
// deadline (0 if none). Locks that lapsed after last wake their entity's
// receivers.
func (b *Broker) processTimers(ctx context.Context, last, now int64) (int64, error) {
	// Most wakes find nothing due: single payload-free, non-transactional probe.
	probe, err := b.store.TimerProbe(ctx, now, last)
	if err != nil {
		return 0, err
	}
	if !probe.HasDueScheduled && !probe.HasExpired && !probe.HasLapsedLocks {
		b.notify(probe.LapsedEntities...)
		return probe.NextTimer, nil
	}

	var (
		nDue, nExpired, nUnlocked int
		sweepErr                  error
	)
	if telemetry.Enabled() {
		var finish func(*error)
		ctx, finish = telemetry.Operation(ctx, "broker.timers.sweep")
		defer func() {
			telemetry.SpanFromContext(ctx).SetAttributes(
				attribute.Int("osb.timers.activated", nDue),
				attribute.Int("osb.timers.expired", nExpired),
				attribute.Int("osb.timers.locks_released", nUnlocked))
			telemetry.Add(ctx, telemetry.MessagesScheduled, int64(nDue), attribute.String("event", "activated"))
			telemetry.Add(ctx, telemetry.LocksExpired, int64(nUnlocked))
			finish(&sweepErr)
		}()
	}

	var (
		changed    []int64
		next       int64
		minTimerAt int64
	)
	for {
		more := false
		rt := b.routes.Load()
		err := b.store.Write(ctx, func(tx *store.Tx) error {
			// 1. Activate due scheduled messages (header-only + chunked UPDATE).
			due, err := tx.DueScheduledHeaders(now, timerBatch)
			if err != nil {
				return err
			}
			if len(due) > 0 {
				ids := make([]int64, len(due))
				for i, m := range due {
					ids[i] = m.ID
					if b.eventsOn() && rt != nil {
						if e := rt.byID[m.EntityID]; e != nil {
							b.emit(tx, "activate", storedAttrs(e, m)...)
						}
					}
					changed = appendUniqueID(changed, m.EntityID)
				}
				if err := tx.ActivateMessages(ids); err != nil {
					return err
				}
			}

			// 2. Release lapsed locks and dead-letter any that reached MaxDeliveryCount.
			lapsed, err := tx.LockLapsedEntities(last, now)
			if err != nil {
				return err
			}
			for _, id := range lapsed {
				changed = appendUniqueID(changed, id)
			}
			// After LockLapsedEntities, which looks at the locks this clears.
			released, n, err := tx.ReleaseLapsedLocks(now, timerBatch)
			if err != nil {
				return err
			}
			for _, id := range released {
				changed = appendUniqueID(changed, id)
				if err := b.deadLetterLapsedMaxDelivery(tx, rt, id, now, &changed, &minTimerAt); err != nil {
					return err
				}
			}
			if n > 0 && b.eventsOn() {
				b.emit(tx, "lock-expired", slog.Int("count", n))
			}

			// 3. Expire unlocked messages past TTL (header-only + chunked DELETE;
			// fetch payload on demand ONLY for entities with DeadLetteringOnMessageExpiration).
			expired, err := tx.ExpiredHeaders(now, timerBatch)
			if err != nil {
				return err
			}
			if len(expired) > 0 {
				var deleteIDs []int64
				for _, m := range expired {
					var e *Entity
					if rt != nil {
						e = rt.byID[m.EntityID]
					}
					if e == nil {
						deleteIDs = append(deleteIDs, m.ID)
						continue
					}
					if !e.Properties.DeadLetteringOnMessageExpiration {
						if b.eventsOn() {
							b.emit(tx, "expire", storedAttrs(e, m)...)
						}
						if telemetry.Enabled() {
							telemetry.Add(context.Background(), telemetry.MessagesExpired, 1, telemetry.Entity(e.DisplayPath()))
						}
						deleteIDs = append(deleteIDs, m.ID)
						continue
					}
					m.Payload, err = tx.MessagePayload(m.ID)
					if err != nil {
						return err
					}
					if err := b.expire(tx, e, m, &changed, &minTimerAt); err != nil {
						return err
					}
				}
				if len(deleteIDs) > 0 {
					if err := tx.DeleteMessages(deleteIDs); err != nil {
						return err
					}
				}
			}

			nDue += len(due)
			nExpired += len(expired)
			nUnlocked += n
			more = len(due) == timerBatch || len(expired) == timerBatch || n == timerBatch
			if !more {
				next, err = tx.NextTimer(now)
			}
			return err
		})
		if err != nil {
			sweepErr = err
			return 0, err
		}
		b.notify(changed...)
		changed = changed[:0]
		if !more {
			if minTimerAt > 0 && (next == 0 || minTimerAt < next) {
				next = minTimerAt
			}
			return next, nil
		}
	}
}
