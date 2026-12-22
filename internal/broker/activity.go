package broker

import (
	"sync"
	"sync/atomic"

	"github.com/igorcesarcode/open-service-bus-emulador/internal/metrics"
)

type finalLockInfo struct {
	sessionID string
	token     LockToken
}

// entityState holds the per-entity mutable runtime state shared across all
// cloned/updated versions of an entity with the same ID.
//
// Nothing here is persisted. A restart counts every entity as used (see
// New), and a Geo-Replication promotion does the same, so the database
// accessed_at only has to be at least as old as the real one: readers take
// the later of the two.
type entityState struct {
	lastUsed atomic.Int64
	// drained says whether the last receive on each sub-queue found
	// nothing, which is when looking before writing pays.
	drained [3]atomic.Bool

	waitMu sync.Mutex
	waitCh chan struct{}

	counters       *metrics.EntityCounters
	parentCounters *metrics.EntityCounters

	// finalLocks tracks active-subqueue messages currently locked at or
	// above MaxDeliveryCount so lapsed/released locks can dead-letter them
	// in O(k) without scanning unlocked backlogs.
	finalMu       sync.Mutex
	finalLocks    map[int64]finalLockInfo // internal seq -> lock info
	hasFinalLocks atomic.Bool
	// needsDLQScan is set on load/SwapStore or when MaxDeliveryCount is
	// lowered, forcing a one-time full-entity scan on the next lapsed-lock or
	// session unlock sweep. dlqScanGen (guarded by finalMu) prevents a
	// concurrent UpdateEntity from having its scan request cleared by an
	// older scan's AfterCommit.
	needsDLQScan atomic.Bool
	dlqScanGen   uint64
}

func (b *Broker) newEntityState(e *Entity) *entityState {
	st := &entityState{
		counters: b.rec.Entity(e.Path),
	}
	if e.Topic != nil {
		if e.Topic.state != nil {
			st.parentCounters = e.Topic.state.counters
		} else {
			st.parentCounters = b.rec.Entity(e.Topic.Path)
		}
	}
	if !e.AccessedAt.IsZero() {
		st.lastUsed.Store(e.AccessedAt.UnixMilli())
	}
	return st
}

// touch advances lastUsed to at if at is later.
func (s *entityState) touch(at int64) {
	for {
		cur := s.lastUsed.Load()
		if cur >= at || s.lastUsed.CompareAndSwap(cur, at) {
			return
		}
	}
}

// latest returns the later of stored and lastUsed.
func (s *entityState) latest(stored int64) int64 {
	return max(stored, s.lastUsed.Load())
}

func (s *entityState) changed() <-chan struct{} {
	s.waitMu.Lock()
	ch := s.waitCh
	if ch == nil {
		ch = make(chan struct{})
		s.waitCh = ch
	}
	s.waitMu.Unlock()
	return ch
}

func (s *entityState) notify() {
	s.waitMu.Lock()
	ch := s.waitCh
	s.waitCh = nil
	s.waitMu.Unlock()
	if ch != nil {
		close(ch)
	}
}

func (s *entityState) trackFinalLock(seq int64, sessionID string, token LockToken) {
	s.finalMu.Lock()
	if s.finalLocks == nil {
		s.finalLocks = make(map[int64]finalLockInfo, 8)
	}
	s.finalLocks[seq] = finalLockInfo{sessionID: sessionID, token: token}
	s.hasFinalLocks.Store(true)
	s.finalMu.Unlock()
}

func (s *entityState) untrackFinalLock(seq int64, token LockToken) {
	if !s.hasFinalLocks.Load() {
		return
	}
	s.finalMu.Lock()
	if info, ok := s.finalLocks[seq]; ok && (token == (LockToken{}) || info.token == token) {
		delete(s.finalLocks, seq)
		if len(s.finalLocks) == 0 {
			s.hasFinalLocks.Store(false)
		}
	}
	s.finalMu.Unlock()
}

func (s *entityState) untrackFinalSeqs(seqs []int64) {
	if len(seqs) == 0 || !s.hasFinalLocks.Load() {
		return
	}
	s.finalMu.Lock()
	for _, seq := range seqs {
		delete(s.finalLocks, seq)
	}
	if len(s.finalLocks) == 0 {
		s.hasFinalLocks.Store(false)
	}
	s.finalMu.Unlock()
}

func (s *entityState) markNeedsDLQScan() {
	s.finalMu.Lock()
	s.dlqScanGen++
	s.needsDLQScan.Store(true)
	s.finalMu.Unlock()
}

func (s *entityState) dlqScanGeneration() uint64 {
	s.finalMu.Lock()
	gen := s.dlqScanGen
	s.finalMu.Unlock()
	return gen
}

func (s *entityState) completeDLQScan(gen uint64, retrack []trackedFinal) {
	s.finalMu.Lock()
	if len(retrack) > 0 {
		if s.finalLocks == nil {
			s.finalLocks = make(map[int64]finalLockInfo, len(retrack))
		}
		for _, f := range retrack {
			s.finalLocks[f.seq] = finalLockInfo{sessionID: f.sessionID, token: f.token}
		}
		s.hasFinalLocks.Store(true)
	}
	if s.dlqScanGen == gen {
		s.needsDLQScan.Store(false)
	}
	s.finalMu.Unlock()
}

// finalLockSeqs returns tracked internal sequence numbers for this entity.
// When hasSession is true, only sequences matching sessionID are returned.
func (s *entityState) finalLockSeqs(sessionID string, hasSession bool) []int64 {
	if !s.hasFinalLocks.Load() {
		return nil
	}
	s.finalMu.Lock()
	defer s.finalMu.Unlock()
	if len(s.finalLocks) == 0 {
		return nil
	}
	out := make([]int64, 0, len(s.finalLocks))
	for seq, info := range s.finalLocks {
		if !hasSession || info.sessionID == sessionID {
			out = append(out, seq)
		}
	}
	return out
}

// touch records use of e at the given Unix millisecond time and, for a
// subscription, of its topic: operations on a subscription keep the topic
// alive too.
func (b *Broker) touch(e *Entity, at int64) {
	if e == nil {
		return
	}
	if e.state != nil {
		e.state.touch(at)
	}
	if e.Topic != nil && e.Topic.state != nil {
		e.Topic.state.touch(at)
	}
}

func appendUniqueID(ids []int64, id int64) []int64 {
	for _, x := range ids {
		if x == id {
			return ids
		}
	}
	return append(ids, id)
}
