//go:build ignore

// Historical per-Bucket buffer pool experiment; excluded from the build.
// See benchmarks/bucket-pools/rejected-source.tar.gz and its performance report.

package sokv

// retireBucketPool is called after the tree becomes unreachable to snapshots.
// Shared version pages can still be live in other trees, so retire cache frames
// only through the usual clean/unpinned protocol. Their next loader picks a
// live bucket pool. Owners are never changed underneath resident readers.
func (p *bufferPool) retireBucketPool() {
	p.group.mu.Lock()
	p.retired.Store(true)
	p.group.retired.Store(true)
	p.group.mu.Unlock()
	p.group.reapRetired()
	p.requestClean()
}

func (f *bufferFile) reapRetired() {
	if !f.retired.Load() {
		return
	}
	for _, p := range f.snapshot() {
		if !p.retired.Load() {
			continue
		}
		p.mu.Lock()
		for _, frame := range p.frames {
			if frame.loading == nil && frame.tryRetireClean() {
				p.removeLocked(frame)
				p.evictions++
				f.used.Add(-1)
				f.budget.used.Add(-1)
			}
		}
		if len(p.frames) == 0 {
			// f.mu serializes list removal and the transfer of cumulative counters.
			f.mu.Lock()
			for n, q := range f.pools {
				if q == p {
					f.oldHits += p.hits + p.readHits.Load() + p.pinHits.Load()
					f.oldMisses += p.misses
					f.oldEvictions += p.evictions
					f.oldWaits += p.dirtyWaits
					copy(f.pools[n:], f.pools[n+1:])
					f.pools[len(f.pools)-1] = nil
					f.pools = f.pools[:len(f.pools)-1]
					f.publishPoolsLocked()
					f.budget.poolCount.Add(-1)
					p.frames = nil
					p.ghost = ghostFIFO{}
					break
				}
			}
			f.mu.Unlock()
		}
		p.mu.Unlock()
	}
	f.mu.Lock()
	pending := false
	for _, p := range f.pools {
		pending = pending || p.retired.Load()
	}
	f.retired.Store(pending)
	f.mu.Unlock()
	f.budget.notify()
}

func (f *bufferFile) retiredStats() (hits, misses, evictions, waits uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.oldHits, f.oldMisses, f.oldEvictions, f.oldWaits
}
