package sokv

// BufferPoolPolicy selects replacement within an Instance's existing budget.
// Policies never change pinning, transaction isolation, or WAL-before-data.
type BufferPoolPolicy string

const (
	BufferCLOCK  BufferPoolPolicy = "clock"
	BufferS3FIFO BufferPoolPolicy = "s3-fifo"
)

func (p BufferPoolPolicy) valid() bool { return p == BufferCLOCK || p == BufferS3FIFO }
func (p BufferPoolPolicy) fifo() bool  { return p == BufferS3FIFO }

func (m *bufferPoolManager) initPolicyLocked(f *frame, create bool) {
	if m.policy == BufferCLOCK {
		f.frequency.Store(1)
		return
	}
	_, hit := m.ghost.take(ghostKey{f.owner, f.id})
	if !create && hit {
		f.queue = 1
	} else {
		m.smallPages++
		f.owner.smallPages++
	}
}

// CLOCK keeps the original array/hand ordering, including its progress fallback,
// but uses the same atomic pin retirement as the other policies.
func (m *bufferPoolManager) clockVictimLocked(local *bufferPool) (*frame, bool) {
	var fallback *frame
	for range 2 * len(m.frames) {
		f := m.frames[m.hand]
		m.hand = (m.hand + 1) % len(m.frames)
		if (local != nil && f.owner != local) || f.loading != nil || f.pins.Load() != 0 || f.dirty.Load() {
			continue
		}
		fallback = f
		if f.frequency.Swap(0) == 0 && f.tryRetireClean() {
			return f, false
		}
	}
	if fallback != nil && fallback.tryRetireClean() {
		return fallback, false
	}
	// A concurrent writer invalidated the fallback. Other clean frames may
	// still exist: rescan rather than sleep or report a false buffer-full error.
	return nil, fallback != nil
}

func (m *bufferPoolManager) moveFIFO(f *frame, queue uint32) {
	m.removeCandidateLocked(f)
	if f.queue != queue {
		m.smallPages--
		f.owner.smallPages--
		f.queue = queue
	}
	m.addCandidateLocked(f)
}

// S3-FIFO, SOSP 2023, Algorithm 1. Dirty/pinned frames temporarily leave the
// eligible queues; their class survives until cleaner/unpin restores them.
// Both indexes reference the same frames, preserving local and global caps.
func (m *bufferPoolManager) fifoVictimLocked(local *bufferPool) (*frame, bool) {
	index, small, capacity := &m.lfu, m.smallPages, m.capacity
	if local != nil {
		index, small, capacity = &local.lfu, local.smallPages, local.capacity
	}
	for range lfuSelectionBatch {
		n := index.buckets[1].first
		if (small >= max(1, capacity/10) || n == nil) && index.buckets[0].first != nil {
			n = index.buckets[0].first
		}
		if n == nil {
			return nil, false
		}
		f := n.f
		if f.pins.Load() != 0 || f.dirty.Load() {
			m.removeCandidateLocked(f)
			m.addCandidateLocked(f) // closes the concurrent final-unpin race
			continue
		}
		if f.queue == 0 && f.frequency.Load() > 1 {
			f.frequency.Store(0)
			m.moveFIFO(f, 1)
			small--
			continue
		}
		if f.queue == 1 {
			freq := f.frequency.Load()
			if freq > 0 && m.selectionSteps < 4*max(1, len(m.frames)) {
				// A racing hit can win the CAS; requeue anyway, preserving it.
				f.frequency.CompareAndSwap(freq, freq-1)
				m.moveFIFO(f, 1)
				m.selectionSteps++
				continue
			}
		}
		if f.tryRetireClean() {
			m.selectionSteps = 0
			return f, false
		}
	}
	return nil, true
}

func (m *bufferPoolManager) recordEvictionLocked(f *frame, local *bufferPool) {
	if !m.policy.fifo() || f.queue != 0 {
		return
	}
	// One instance-wide metadata ring, bounded by the main queue capacity.
	// Entries contain file/page identities, never page bytes or frame pointers.
	m.ghost.put(ghostKey{f.owner, f.id}, 0, max(1, m.capacity-m.capacity/10))
}

type ghostKey struct {
	owner *bufferPool
	id    uint64
}

type ghostEntry struct {
	key   ghostKey
	stamp uint64
}

// Bounded metadata only. The ring never retains frame pointers or page bytes.
type ghostFIFO struct {
	entries []ghostEntry
	lookup  map[ghostKey]int
	next    int
}

func (g *ghostFIFO) take(key ghostKey) (uint64, bool) {
	slot, ok := g.lookup[key]
	if !ok {
		return 0, false
	}
	e := g.entries[slot]
	delete(g.lookup, key)
	g.entries[slot] = ghostEntry{}
	return e.stamp, true
}

func (g *ghostFIFO) put(key ghostKey, stamp uint64, capacity int) {
	if g.lookup == nil {
		g.lookup = make(map[ghostKey]int)
		g.entries = make([]ghostEntry, capacity)
	}
	g.take(key)
	delete(g.lookup, g.entries[g.next].key)
	g.entries[g.next] = ghostEntry{key, stamp}
	g.lookup[key] = g.next
	g.next = (g.next + 1) % len(g.entries)
}

func (g *ghostFIFO) detach(p *bufferPool) {
	for n, e := range g.entries {
		if e.key.owner == p {
			delete(g.lookup, e.key)
			g.entries[n] = ghostEntry{}
		}
	}
}
