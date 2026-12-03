package sokv

import (
	"sync"
	"sync/atomic"
)

// pageCache owns the instance-wide frame budget and CLOCK. Each frame retains
// its file owner; page IDs and recLSNs are meaningful only within that owner.
// Resident reads keep the per-file immutable-view fast path. Misses, pins and
// eviction share mu; no page latch or I/O is acquired while holding it.
type pageCache struct {
	mu         sync.Mutex
	capacity   int
	clock      []*frame
	hand       int
	pools      map[*bufferPool]struct{}
	available  chan struct{}
	dirtyCount atomic.Int64
	wake       chan struct{}
	stop, done chan struct{}
}

func newPageCache(capacity int) *pageCache {
	c := &pageCache{capacity: capacity, pools: make(map[*bufferPool]struct{}), wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{})}
	go c.scheduleCleaning()
	return c
}

func (c *pageCache) requestClean() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// Coordinate pressure across files, but let each file force/write independently.
// A slow WAL force must not stall every other file's dirty-page reclamation.
func (c *pageCache) scheduleCleaning() {
	defer close(c.done)
	for {
		select {
		case <-c.stop:
			return
		case <-c.wake:
			c.mu.Lock()
			for p := range c.pools {
				if !p.stopping && p.cleanErr == nil && p.dirtyCount.Load() != 0 {
					select {
					case p.cleanWake <- struct{}{}:
					default:
					}
				}
			}
			c.mu.Unlock()
		}
	}
}

func (c *pageCache) close() { close(c.stop); <-c.done }

func (c *pageCache) waitLocked() <-chan struct{} {
	if c.available == nil {
		c.available = make(chan struct{})
	}
	return c.available
}

func (c *pageCache) notifyLocked() {
	if c.available != nil {
		close(c.available)
		c.available = nil
	}
}

// removeLocked uses the frame's CLOCK slot so eviction does not scan the entire
// shared pool just to unlink one victim. Published views remain immutable.
func (c *pageCache) removeLocked(f *frame) {
	p := f.owner
	p.resident.Delete(f.id)
	delete(p.frames, f.id)
	last := len(c.clock) - 1
	c.clock[f.clockSlot] = c.clock[last]
	c.clock[f.clockSlot].clockSlot = f.clockSlot
	c.clock[last] = nil
	c.clock = c.clock[:last]
	if last == 0 {
		c.hand = 0
	} else {
		c.hand %= last
	}
}

// detach runs after the file's transactions, cleaner and final flush have drained.
// A failed file close still releases its budget; it does not contaminate peers.
func (p *bufferPool) detach() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, f := range p.frames {
		p.pageCache.removeLocked(f)
	}
	p.pageCache.dirtyCount.Add(-p.dirtyCount.Swap(0))
	delete(p.pageCache.pools, p)
	p.notifyLocked()
}
