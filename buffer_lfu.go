package sokv

// Intrusive FIFO queues retain the O(1) membership operations from the earlier
// LFU experiment. Only the small/main queues (0/1) remain in production.
const maxPageFrequency = 1
const lfuSelectionBatch = 32

type lfuNode struct {
	f          *frame
	prev, next *lfuNode
	frequency  uint32
}

type lfuBucket struct{ first, last *lfuNode }

type lfuIndex struct{ buckets [2]lfuBucket }

func (l *lfuIndex) add(n *lfuNode, frequency uint32) {
	b := &l.buckets[frequency]
	n.frequency, n.prev, n.next = frequency, b.last, nil
	if b.last == nil {
		b.first = n
	} else {
		b.last.next = n
	}
	b.last = n
}

func (l *lfuIndex) remove(n *lfuNode) {
	b := &l.buckets[n.frequency]
	if n.prev == nil {
		b.first = n.next
	} else {
		n.prev.next = n.next
	}
	if n.next == nil {
		b.last = n.prev
	} else {
		n.next.prev = n.prev
	}
	n.prev, n.next = nil, nil
}

func (f *frame) touch() {
	if f.owner.policy == BufferCLOCK {
		if f.frequency.Load() == 0 {
			f.frequency.Store(1)
		}
		return
	}
	for n := f.frequency.Load(); n < 3; n = f.frequency.Load() {
		if f.frequency.CompareAndSwap(n, n+1) {
			return
		}
	}
}

// A negative count excludes pins during retirement. Once unlinked, a frame is
// permanently retired. Claiming 0 -> -1 closes the lookup/eviction race.
func (f *frame) tryPin() bool {
	for n := f.pins.Load(); n >= 0; n = f.pins.Load() {
		if f.pins.CompareAndSwap(n, n+1) {
			return true
		}
	}
	return false
}

// The manager mutex is held. A writer may pin, dirty and unpin after the first
// eligibility check but before our CAS (pin-count ABA). Recheck cleanliness
// after excluding all writers. A rejected retirement leaves the same frame and
// bytes mapped; slow pin/cleaner paths cannot enter until the manager unlocks.
func (f *frame) tryRetireClean() bool {
	if !f.pins.CompareAndSwap(0, -1) {
		return false
	}
	if f.dirty.Load() {
		f.pins.Store(0)
		return false
	}
	return true
}

// All list operations require the shared manager mutex. Atomic indexed is
// only a hint allowing unpin to skip that mutex when membership is unchanged.
func (m *bufferPoolManager) addCandidateLocked(f *frame) {
	if f.indexed.Load() || f.pins.Load() != 0 || f.loading != nil || f.dirty.Load() || f.owner.frames[f.id] != f {
		return
	}
	f.globalNode.f, f.localNode.f = f, f
	if m.policy == BufferCLOCK {
		f.indexed.Store(true)
		return
	}
	freq := f.frequency.Load()
	if m.policy.fifo() {
		freq = f.queue
	}
	m.lfu.add(&f.globalNode, freq)
	f.owner.lfu.add(&f.localNode, freq)
	f.indexed.Store(true)
}

func (m *bufferPoolManager) removeCandidateLocked(f *frame) {
	if !f.indexed.Load() {
		return
	}
	f.indexed.Store(false)
	if m.policy == BufferCLOCK {
		return
	}
	m.lfu.remove(&f.globalNode)
	f.owner.lfu.remove(&f.localNode)
}

// local selects only the requesting file's candidates when its cap is reached.
// Otherwise all files compete for the shared budget. retry bounds lock hold
// time when many hot pages need promotion or pinned/dirty nodes need removal.
func (m *bufferPoolManager) victimLocked(local *bufferPool) (victim *frame, retry bool) {
	if m.policy == BufferCLOCK {
		return m.clockVictimLocked(local)
	}
	return m.fifoVictimLocked(local)
}

// Only the no-candidate path scans frames to distinguish reclaimable dirt from
// pinned allocation cycles and failed cleaners. Normal eviction uses the index.
func (m *bufferPoolManager) pressureLocked(local *bufferPool) (dirty, failed bool) {
	visit := func(f *frame) {
		if f.pins.Load() == 0 && f.loading == nil && f.dirty.Load() {
			if f.owner.cleanErr != nil {
				failed = true
			} else {
				dirty = true
			}
		}
	}
	if local != nil {
		for _, f := range local.frames {
			visit(f)
		}
	} else {
		for _, f := range m.frames {
			visit(f)
		}
	}
	return
}
