package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/store"
)

// GeoReplication configures the replication of a namespace's data and
// metadata to a secondary region.
type GeoReplication struct {
	// Synchronous commits every change in both regions before it is
	// acknowledged. Otherwise the secondary follows asynchronously.
	Synchronous bool
	// MaxLag is how far behind the secondary may fall, in the asynchronous
	// mode, before the primary throttles. Zero means one minute.
	MaxLag time.Duration
	// Delay simulates the distance between the regions: a change reaches
	// the secondary this long after it commits, in the asynchronous mode.
	Delay time.Duration
	// PrimaryRegion and SecondaryRegion name the regions; they only label.
	PrimaryRegion, SecondaryRegion string
}

// DefaultMaxReplicationLag is the lag at which an asynchronous primary
// throttles when the configuration says none.
const DefaultMaxReplicationLag = time.Minute

// Secondary region states, as the Azure portal shows them.
const (
	// RegionInBuild is a secondary being filled: it holds no complete copy
	// yet and is not part of the quorum.
	RegionInBuild = "InBuild"
	// RegionReady is a secondary that follows the primary.
	RegionReady = "Ready"
)

// GeoReplicationStatus describes the replication of a namespace.
type GeoReplicationStatus struct {
	Enabled                        bool
	Synchronous                    bool
	MaxLag, Delay                  time.Duration
	PrimaryRegion, SecondaryRegion string
	// State is the secondary's: InBuild or Ready.
	State string
	// LagDuration is the age of the oldest change the secondary has not
	// applied, and LagCount how many such changes there are.
	LagDuration time.Duration
	LagCount    int
	// Promoting is set while a planned promotion waits for the secondary to
	// catch up: the namespace refuses changes meanwhile.
	Promoting     bool
	LastPromotion time.Time
	// LostChanges is how many changes the last forced promotion dropped.
	LostChanges int
}

// ErrGeoReplication wraps the errors of Geo-Replication operations that the
// caller caused.
var ErrGeoReplication = errors.New("geo-replication")

func georepErr(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrGeoReplication, fmt.Sprintf(format, args...))
}

// pendingChange is a committed change the secondary has not applied.
type pendingChange struct {
	seq   uint64
	stmts []store.Stmt
	at    time.Time
}

// geoReplication keeps a hot standby copy of a namespace's database. The
// primary's statements are replayed on it, at once in the synchronous mode
// and after the configured delay in the asynchronous one. It is a standby:
// no client reaches it, until a promotion makes it the namespace's store.
type geoReplication struct {
	n *Namespace

	// applyMu serializes all ApplyBatch calls on replica with promotion
	// store swaps so stale pre-failover statements can never run on a newly
	// promoted live primary.
	applyMu sync.Mutex

	mu          sync.Mutex
	cfg         GeoReplication
	replica     *store.Store
	path        string
	state       string
	nextSeq     uint64
	pending     []pendingChange
	pendingHead int
	// flush makes the worker apply changes without waiting for their
	// delay, for a planned promotion.
	flush bool
	// dropping pauses the worker during a forced promotion so pending
	// changes are dropped rather than applied before the store swap.
	dropping      bool
	promoting     bool
	lastPromotion time.Time
	lost          int
	closed        bool

	promoWG sync.WaitGroup
	wake    chan struct{}
	done    chan struct{}
	wg      sync.WaitGroup
}

func (n *Namespace) geoReplication() *geoReplication {
	n.geoRepMu.Lock()
	defer n.geoRepMu.Unlock()
	return n.geoRep
}

func (n *Namespace) hasGeoReplication() bool {
	return n.geoReplication() != nil
}

func (g *geoReplication) pendingLenLocked() int {
	return len(g.pending) - g.pendingHead
}

func (g *geoReplication) pendingPeekLocked() pendingChange {
	return g.pending[g.pendingHead]
}

func (g *geoReplication) pendingPushLocked(ch pendingChange) {
	g.pending = append(g.pending, ch)
}

func (g *geoReplication) pendingPopLocked() {
	g.pending[g.pendingHead] = pendingChange{}
	g.pendingHead++
	rem := len(g.pending) - g.pendingHead
	if rem == 0 {
		if cap(g.pending) > 64 {
			g.pending = nil
		} else {
			g.pending = g.pending[:0]
		}
		g.pendingHead = 0
		return
	}
	if g.pendingHead >= 64 && g.pendingHead*2 >= len(g.pending) {
		if cap(g.pending) > 128 && rem*4 <= cap(g.pending) {
			next := make([]pendingChange, rem, max(rem*2, 64))
			copy(next, g.pending[g.pendingHead:])
			g.pending = next
		} else {
			copy(g.pending, g.pending[g.pendingHead:])
			clear(g.pending[rem:])
			g.pending = g.pending[:rem]
		}
		g.pendingHead = 0
	}
}

func (g *geoReplication) clearPendingLocked() {
	clear(g.pending[g.pendingHead:])
	g.pending = nil
	g.pendingHead = 0
}

// EnableGeoReplication starts replicating the namespace's data to a
// secondary region: it copies the database to a standby and keeps the copy
// up to date. It cannot be combined with Geo-DR.
func (n *Namespace) EnableGeoReplication(ctx context.Context, cfg GeoReplication) error {
	n.geoOpMu.Lock()
	defer n.geoOpMu.Unlock()
	if cfg.PrimaryRegion == "" {
		cfg.PrimaryRegion = "primary"
	}
	if cfg.SecondaryRegion == "" {
		cfg.SecondaryRegion = "secondary"
	}
	path := store.Memory
	if n.dbPath != store.Memory {
		path = strings.TrimSuffix(n.dbPath, ".db") + ".replica.db"
	}
	g := &geoReplication{
		n: n, cfg: cfg, path: path, state: RegionInBuild,
		wake: make(chan struct{}, 1), done: make(chan struct{}),
	}
	// Serialize Geo-DR and Geo-Replication mutual exclusion under s.mu.
	s := n.server
	s.mu.Lock()
	if _, paired := s.pairedLocked(n); paired {
		s.mu.Unlock()
		return georepErr("namespace %s is in a Geo-DR pairing, which cannot be combined with Geo-Replication", n.name)
	}
	n.geoRepMu.Lock()
	if n.geoRep != nil {
		n.geoRepMu.Unlock()
		s.mu.Unlock()
		return georepErr("namespace %s already replicates its data", n.name)
	}
	n.geoRep = g
	n.geoRepMu.Unlock()
	s.mu.Unlock()

	return n.finishEnableGeoReplication(ctx, g)
}

func (n *Namespace) enableGeoReplication(ctx context.Context, cfg GeoReplication) error {
	n.geoOpMu.Lock()
	defer n.geoOpMu.Unlock()
	if cfg.PrimaryRegion == "" {
		cfg.PrimaryRegion = "primary"
	}
	if cfg.SecondaryRegion == "" {
		cfg.SecondaryRegion = "secondary"
	}
	path := store.Memory
	if n.dbPath != store.Memory {
		path = strings.TrimSuffix(n.dbPath, ".db") + ".replica.db"
	}
	g := &geoReplication{
		n: n, cfg: cfg, path: path, state: RegionInBuild,
		wake: make(chan struct{}, 1), done: make(chan struct{}),
	}
	n.geoRepMu.Lock()
	if n.geoRep != nil {
		n.geoRepMu.Unlock()
		return georepErr("namespace %s already replicates its data", n.name)
	}
	n.geoRep = g
	n.geoRepMu.Unlock()

	return n.finishEnableGeoReplication(ctx, g)
}

func (n *Namespace) finishEnableGeoReplication(ctx context.Context, g *geoReplication) error {
	rollback := func() {
		n.geoRepMu.Lock()
		if n.geoRep == g {
			n.geoRep = nil
		}
		n.geoRepMu.Unlock()
	}
	replica, err := store.Open(ctx, g.path)
	if err != nil {
		rollback()
		return err
	}
	g.mu.Lock()
	g.replica = replica
	g.mu.Unlock()
	if err := g.build(ctx, n.store.Get()); err != nil {
		rollback()
		replica.Close()
		return err
	}
	g.wg.Add(1)
	go g.run()
	return nil
}

// DisableGeoReplication removes the secondary region: its data is deleted.
func (n *Namespace) DisableGeoReplication() error {
	n.geoOpMu.Lock()
	defer n.geoOpMu.Unlock()
	n.geoRepMu.Lock()
	g := n.geoRep
	if g == nil {
		n.geoRepMu.Unlock()
		return georepErr("namespace %s does not replicate its data", n.name)
	}
	n.geoRep = nil
	n.geoRepMu.Unlock()
	return g.close()
}

// build copies primary to the replica and, in the same instant, starts the
// replication of what primary commits next.
func (g *geoReplication) build(ctx context.Context, primary *store.Store) error {
	g.mu.Lock()
	g.state = RegionInBuild
	replica := g.replica
	g.mu.Unlock()
	err := primary.CopyTo(ctx, replica, func() {
		primary.SetReplicator(g.replicate)
		primary.SetGate(g.throttle)
	})
	if err != nil {
		return err
	}
	g.mu.Lock()
	g.state = RegionReady
	g.mu.Unlock()
	return nil
}

// replicate receives the statements of a committed write on the primary.
func (g *geoReplication) replicate(ctx context.Context, stmts []store.Stmt) error {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return nil
	}
	if !g.cfg.Synchronous {
		g.nextSeq++
		g.pendingPushLocked(pendingChange{seq: g.nextSeq, stmts: stmts, at: time.Now()})
		g.mu.Unlock()
		select {
		case g.wake <- struct{}{}:
		default:
		}
		return nil
	}
	g.mu.Unlock()
	// Committed in both regions before the writer is answered.
	g.applyMu.Lock()
	defer g.applyMu.Unlock()
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return nil
	}
	replica := g.replica
	g.mu.Unlock()
	return replica.ApplyBatch(ctx, stmts)
}

// throttle refuses writes while a planned promotion waits, and in the
// asynchronous mode when the secondary lags more than allowed.
func (g *geoReplication) throttle() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.promoting {
		return fmt.Errorf("%w: the namespace is being promoted", store.ErrThrottled)
	}
	if lag := g.lagLocked(); !g.cfg.Synchronous && lag > g.maxLagLocked() {
		return fmt.Errorf("%w: the secondary region lags by %v, more than %v", store.ErrThrottled, lag.Round(time.Millisecond), g.maxLagLocked())
	}
	return nil
}

func (g *geoReplication) maxLagLocked() time.Duration {
	if g.cfg.MaxLag > 0 {
		return g.cfg.MaxLag
	}
	return DefaultMaxReplicationLag
}

func (g *geoReplication) lagLocked() time.Duration {
	if g.pendingLenLocked() == 0 {
		return 0
	}
	return time.Since(g.pendingPeekLocked().at)
}

// run applies the pending changes in order, each after the delay.
func (g *geoReplication) run() {
	defer g.wg.Done()
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		g.mu.Lock()
		var (
			hasNext bool
			wait    time.Duration
		)
		if !g.dropping && g.pendingLenLocked() > 0 {
			hasNext = true
			if !g.flush {
				wait = time.Until(g.pendingPeekLocked().at.Add(g.cfg.Delay))
			}
		}
		g.mu.Unlock()
		if hasNext && wait <= 0 {
			g.apply()
			continue
		}
		var timerC <-chan time.Time
		if hasNext {
			if timer == nil {
				timer = time.NewTimer(wait)
			} else {
				timer.Reset(wait)
			}
			timerC = timer.C
		} else if timer != nil {
			timer.Stop()
		}
		select {
		case <-g.done:
			return
		case <-g.wake:
		case <-timerC:
		}
	}
}

// apply replays the oldest pending change on the replica.
func (g *geoReplication) apply() {
	g.applyMu.Lock()
	defer g.applyMu.Unlock()
	g.mu.Lock()
	if g.closed || g.dropping || g.pendingLenLocked() == 0 {
		g.mu.Unlock()
		return
	}
	ch := g.pendingPeekLocked()
	replica := g.replica
	g.mu.Unlock()
	if len(ch.stmts) > 0 {
		if err := replica.ApplyBatch(context.Background(), ch.stmts); err != nil {
			g.n.server.logger().Error("replicating to the secondary region", "namespace", g.n.name, "err", err)
		}
	}
	g.mu.Lock()
	// A promotion may have cleared the queue meanwhile.
	if g.pendingLenLocked() > 0 && g.pendingPeekLocked().seq == ch.seq {
		g.pendingPopLocked()
	}
	g.mu.Unlock()
}

// status reports the replication.
func (g *geoReplication) status() GeoReplicationStatus {
	g.mu.Lock()
	defer g.mu.Unlock()
	return GeoReplicationStatus{
		Enabled: true, Synchronous: g.cfg.Synchronous, MaxLag: g.cfg.MaxLag, Delay: g.cfg.Delay,
		PrimaryRegion: g.cfg.PrimaryRegion, SecondaryRegion: g.cfg.SecondaryRegion, State: g.state,
		LagDuration: g.lagLocked(), LagCount: g.pendingLenLocked(), Promoting: g.promoting,
		LastPromotion: g.lastPromotion, LostChanges: g.lost,
	}
}

func (g *geoReplication) close() error {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return nil
	}
	g.closed = true
	g.mu.Unlock()
	// Wait for any active promotion before detaching hooks and closing replica.
	g.promoWG.Wait()
	primary := g.n.store.Get()
	primary.SetReplicator(nil)
	primary.SetGate(nil)
	// Drain any in-flight write on primary that already captured g.replicate.
	_ = primary.Write(context.Background(), func(*store.Tx) error { return nil })
	close(g.done)
	g.wg.Wait()
	g.mu.Lock()
	replica := g.replica
	g.mu.Unlock()
	if replica == nil {
		return nil
	}
	return replica.Close()
}

// GeoReplicationStatus describes the namespace's replication; Enabled is
// false when it has none.
func (n *Namespace) GeoReplicationStatus() GeoReplicationStatus {
	if g := n.geoReplication(); g != nil {
		return g.status()
	}
	return GeoReplicationStatus{}
}

// PromoteGeoReplication makes the secondary region the primary, and the old
// primary a secondary that is rebuilt from it. A planned promotion puts the
// namespace in read-only mode until the secondary has applied every change,
// so none is lost; a forced one switches at once and drops the changes the
// secondary had not applied. Either way the entities' auto-delete timers
// start over.
func (n *Namespace) PromoteGeoReplication(ctx context.Context, forced bool) error {
	g := n.geoReplication()
	if g == nil {
		return georepErr("namespace %s does not replicate its data", n.name)
	}
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return georepErr("namespace %s does not replicate its data", n.name)
	}
	if g.promoting || g.state != RegionReady {
		busy := g.promoting
		state := g.state
		g.mu.Unlock()
		if busy {
			return georepErr("a promotion is already running")
		}
		return georepErr("the secondary region is %s, not Ready", state)
	}
	g.promoting = true
	g.flush = !forced
	g.dropping = forced
	g.promoWG.Add(1)
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		g.promoting, g.flush, g.dropping = false, false, false
		shouldWake := !g.closed && g.pendingLenLocked() > 0
		g.mu.Unlock()
		if shouldWake {
			select {
			case g.wake <- struct{}{}:
			default:
			}
		}
		g.promoWG.Done()
	}()
	if !forced {
		select {
		case g.wake <- struct{}{}:
		default:
		}
	}

	oldPrimary := n.store.Get()
	if forced {
		// Stop future writes from invoking g.replicate, then drain any active
		// write on oldPrimary before locking applyMu and swapping stores.
		oldPrimary.SetReplicator(nil)
		_ = oldPrimary.Write(context.Background(), func(*store.Tx) error { return nil })
	} else {
		// Drain any in-flight primary write that passed throttle() before
		// g.promoting became true so its changes enter g.pending before we
		// check whether the secondary has caught up.
		_ = oldPrimary.Write(context.Background(), func(*store.Tx) error { return nil })
		deadline := time.Now().Add(30 * time.Second)
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			g.mu.Lock()
			left := g.pendingLenLocked()
			closed := g.closed
			g.mu.Unlock()
			if closed {
				return georepErr("namespace %s replication was disabled during promotion", n.name)
			}
			if left == 0 {
				break
			}
			if time.Now().After(deadline) {
				return georepErr("the secondary region did not catch up in 30s; try a forced promotion")
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-ticker.C:
			}
		}
		oldPrimary.SetReplicator(nil)
		_ = oldPrimary.Write(context.Background(), func(*store.Tx) error { return nil })
	}

	// Switch: serialize with any in-flight ApplyBatch on replica via applyMu
	// so no pre-failover statement can ever execute against newPrimary after
	// SwapStore.
	newPrimary, err := func() (*store.Store, error) {
		g.applyMu.Lock()
		defer g.applyMu.Unlock()
		g.mu.Lock()
		if g.closed {
			g.mu.Unlock()
			return nil, georepErr("namespace %s replication was disabled during promotion", n.name)
		}
		if forced {
			g.lost = g.pendingLenLocked()
			g.clearPendingLocked()
		} else {
			g.lost = 0
		}
		newPrimary := g.replica
		g.mu.Unlock()

		oldPrimary.SetGate(nil)
		n.store.Set(newPrimary)
		if err := n.broker.SwapStore(ctx, newPrimary); err != nil {
			return nil, err
		}
		if err := n.auth.SwapStore(ctx, newPrimary); err != nil {
			return nil, err
		}
		if err := n.broker.RestartIdleTimers(ctx); err != nil {
			return nil, err
		}
		g.mu.Lock()
		g.replica = oldPrimary
		g.cfg.PrimaryRegion, g.cfg.SecondaryRegion = g.cfg.SecondaryRegion, g.cfg.PrimaryRegion
		g.lastPromotion = time.Now()
		g.promoting, g.flush, g.dropping = false, false, false
		g.mu.Unlock()
		return newPrimary, nil
	}()
	if err != nil {
		return err
	}
	if err := g.build(ctx, newPrimary); err != nil {
		return georepErr("rebuilding the old primary as the secondary: %v", err)
	}
	return nil
}

// ---- Server-level access ----

// GeoReplicationOf returns the replication status of the named namespace.
func (s *Server) GeoReplicationOf(name string) (GeoReplicationStatus, bool) {
	ns, ok := s.Namespace(name)
	if !ok {
		return GeoReplicationStatus{}, false
	}
	return ns.GeoReplicationStatus(), true
}
