package sokv

import (
	"sync"
	"sync/atomic"
)

// bufferPoolManager owns the instance-wide frame budget and replacement indexes. Each frame retains
// its file owner; page IDs and recLSNs are meaningful only within that owner.
// Resident reads keep the per-file immutable-view fast path. Misses and eviction share mu; no page latch or I/O is acquired while holding it.
// The replacement indexes and per-file directories refer to the same frames; the manager
// does not maintain a separate copy of cached pages.
type bufferPoolManager struct {
	mu             sync.Mutex
	capacity       int
	frames         []*frame
	lfu            lfuIndex
	policy         BufferPoolPolicy
	hand           int
	smallPages     int
	selectionSteps int
	ghost          ghostFIFO
	waiting        atomic.Bool
	released       atomic.Uint64
	pools          map[*bufferPool]struct{}
	available      chan struct{}
	dirtyCount     atomic.Int64
	wake           chan struct{}
	stop, done     chan struct{}
}

func newBufferPoolManager(capacity int) *bufferPoolManager {
	m := &bufferPoolManager{capacity: capacity, pools: make(map[*bufferPool]struct{}), wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{})}
	go m.scheduleCleaning()
	return m
}

func (m *bufferPoolManager) requestClean() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

// Coordinate pressure across files, but let each file force/write independently.
// A slow WAL force must not stall every other file's dirty-page reclamation.
func (m *bufferPoolManager) scheduleCleaning() {
	defer close(m.done)
	for {
		select {
		case <-m.stop:
			return
		case <-m.wake:
			m.mu.Lock()
			for p := range m.pools {
				if !p.stopping && p.cleanErr == nil && p.dirtyCount.Load() != 0 {
					select {
					case p.cleanWake <- struct{}{}:
					default:
					}
				}
			}
			m.mu.Unlock()
		}
	}
}

func (m *bufferPoolManager) close() { close(m.stop); <-m.done }

func (m *bufferPoolManager) waitLocked() <-chan struct{} {
	if m.available == nil {
		m.available = make(chan struct{})
		m.waiting.Store(true)
	}
	return m.available
}

func (m *bufferPoolManager) notifyLocked() {
	if m.available != nil {
		m.waiting.Store(false)
		close(m.available)
		m.available = nil
	}
}

// removeLocked uses the frame's registry slot so eviction does not scan the entire
// shared pool just to unlink one victim. Published views remain immutable.
func (m *bufferPoolManager) removeLocked(f *frame) {
	p := f.owner
	m.removeCandidateLocked(f)
	if m.policy.fifo() && f.queue == 0 {
		m.smallPages--
		p.smallPages--
	}
	f.pins.Store(-1)
	p.resident.Delete(f.id)
	delete(p.frames, f.id)
	last := len(m.frames) - 1
	m.frames[f.slot] = m.frames[last]
	m.frames[f.slot].slot = f.slot
	m.frames[last] = nil
	m.frames = m.frames[:last]
	if len(m.frames) != 0 {
		m.hand %= len(m.frames)
	} else {
		m.hand = 0
	}
}

// detach runs after the file's transactions, cleaner and final flush have drained.
// A failed file close still releases its budget; it does not contaminate peers.
func (p *bufferPool) detach() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, f := range p.frames {
		p.bufferPoolManager.removeLocked(f)
	}
	p.bufferPoolManager.dirtyCount.Add(-p.dirtyCount.Swap(0))
	delete(p.bufferPoolManager.pools, p)
	p.ghost.detach(p)
	p.notifyLocked()
}
