//go:build ignore

// Historical per-Bucket buffer pool experiment; excluded from the build.
// See benchmarks/bucket-pools/rejected-source.tar.gz and its performance report.

package sokv

import (
	"runtime"
	"sync"
	"sync/atomic"
)

// bufferBudget coordinates capacity, not replacement. Hits and local eviction
// never take its registry lock. Reservations include frames being loaded.
type bufferBudget struct {
	mu         sync.Mutex
	capacity   int
	policy     BufferPoolPolicy
	used       atomic.Int64
	poolCount  atomic.Int64
	files      map[*bufferFile]struct{}
	wake       chan struct{}
	stop, done chan struct{}
	waitMu     sync.Mutex
	available  chan struct{}
	waiting    atomic.Bool
}

// bufferFile is the identity directory shared by all buckets in one file.
// Entries exist only for resident/loading pages, not every page on disk.
// A load placeholder deduplicates recovery, vacuum and ordinary bucket access.
type bufferFile struct {
	budget                                     *bufferBudget
	root                                       *bufferPool
	directory                                  sync.Map // physical page ID -> *frame
	mu                                         sync.Mutex
	registry                                   atomic.Pointer[bufferPoolList]
	peerCursor                                 atomic.Uint64
	pools                                      []*bufferPool
	used                                       atomic.Int64
	dirty                                      atomic.Int64
	cleaning                                   atomic.Bool
	retired                                    atomic.Bool
	oldHits, oldMisses, oldEvictions, oldWaits uint64 // protected by mu
	failure                                    atomic.Pointer[bufferPoolError]
}

func newBufferBudget(capacity int, policy BufferPoolPolicy) *bufferBudget {
	b := &bufferBudget{capacity: capacity, policy: policy, files: make(map[*bufferFile]struct{}), wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(b.done)
		for {
			select {
			case <-b.stop:
				return
			case <-b.wake:
				for _, f := range b.snapshot(nil) {
					if f.dirty.Load() != 0 {
						f.root.requestClean()
					}
				}
			}
		}
	}()
	return b
}
func (b *bufferBudget) close() { close(b.stop); <-b.done }
func (b *bufferBudget) requestClean() {
	select {
	case b.wake <- struct{}{}:
	default:
	}
}
func (b *bufferBudget) snapshot(only *bufferFile) []*bufferFile {
	if only != nil {
		return []*bufferFile{only}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	files := make([]*bufferFile, 0, len(b.files))
	for f := range b.files {
		files = append(files, f)
	}
	return files
}

type bufferPoolList struct{ pools []*bufferPool }

// Readers borrow an immutable registry snapshot. Registration/retirement copy
// it once; replacement and cleaner scans do not allocate a 1,000-pool slice.
func (f *bufferFile) snapshot() []*bufferPool {
	if list := f.registry.Load(); list != nil {
		return list.pools
	}
	return nil
}
func (f *bufferFile) publishPoolsLocked() {
	f.registry.Store(&bufferPoolList{pools: append([]*bufferPool(nil), f.pools...)})
}
func (f *bufferFile) fairShare() int {
	return max(1, min(f.root.capacity/max(1, len(f.snapshot())), f.budget.capacity/int(max(1, f.budget.poolCount.Load()))))
}

func reserve(counter *atomic.Int64, capacity int) bool {
	for n := counter.Load(); n < int64(capacity); n = counter.Load() {
		if counter.CompareAndSwap(n, n+1) {
			return true
		}
	}
	return false
}
func (b *bufferBudget) tryReserve(f *bufferFile) bool {
	if !reserve(&f.used, f.root.capacity) {
		return false
	}
	if reserve(&b.used, b.capacity) {
		return true
	}
	f.used.Add(-1)
	return false
}
func (b *bufferBudget) notify() {
	if !b.waiting.Load() {
		return
	}
	b.waitMu.Lock()
	if b.available != nil {
		close(b.available)
		b.available = nil
		b.waiting.Store(false)
	}
	b.waitMu.Unlock()
}

// Register before the final capacity/candidate scan. Releases that happened
// earlier are seen by that scan; later releases close this channel. Resident
// unpins therefore need no globally contended fetch-add when nobody waits.
func (b *bufferBudget) watch() <-chan struct{} {
	b.waitMu.Lock()
	defer b.waitMu.Unlock()
	if b.available == nil {
		b.available = make(chan struct{})
		b.waiting.Store(true)
	}
	return b.available
}

// reclaim returns bytes with their budget reservation still held. The caller
// either reuses that reservation locally or releases it before trying anew.
func (p *bufferPool) reclaim() ([]byte, bool, bool) { return p.reclaimAbove(0) }
func (p *bufferPool) reclaimAbove(floor int) ([]byte, bool, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.frames) <= floor {
		return nil, false, false
	}
	victim, retry := p.victimLocked(nil)
	if victim == nil {
		dirty, _ := p.pressureLocked(nil)
		return nil, retry, dirty
	}
	p.recordEvictionLocked(victim, nil)
	p.removeLocked(victim)
	p.evictions++
	return victim.data, false, false
}

// Occasionally borrow from a pool with no accesses since its previous probe.
// This lets a newly hot bucket grow into idle capacity without consulting the
// global registry on every replacement or fixing a quota per bucket.
func (p *bufferPool) borrowIdle() []byte {
	b, f := p.group.budget, p.group
	var only *bufferFile
	if f.used.Load() >= int64(f.root.capacity) {
		only = f
	}
	for _, otherFile := range b.snapshot(only) {
		peers := otherFile.snapshot()
		if len(peers) == 0 {
			continue
		}
		start := int(otherFile.peerCursor.Add(1) % uint64(len(peers)))
		for offset := range len(peers) {
			q := peers[(start+offset)%len(peers)]
			if q == p {
				continue
			}
			q.mu.Lock()
			hits := q.readHits.Load() + q.pinHits.Load() + q.misses
			idle := hits == q.idleProbeHits
			q.idleProbeHits = hits
			var data []byte
			if idle {
				victim, _ := q.victimLocked(nil)
				if victim != nil {
					q.recordEvictionLocked(victim, nil)
					q.removeLocked(victim)
					q.evictions++
					data = victim.data
				}
			}
			q.mu.Unlock()
			if data != nil {
				if otherFile == f {
					return data
				}
				otherFile.used.Add(-1)
				b.used.Add(-1)
				b.notify()
				if b.tryReserve(f) {
					return data
				}
				return nil
			}
		}
	}
	return nil
}

func (p *bufferPool) acquire(create bool) ([]byte, error) {
	b, f := p.group.budget, p.group
	for {
		if failure := f.failure.Load(); failure != nil {
			return nil, failure.err
		}
		if b.tryReserve(f) {
			return nil, nil
		}
		if p.pressureProbes.Add(1)%32 == 0 {
			if data := p.borrowIdle(); data != nil {
				return data, nil
			}
		}
		// Full pools recycle within the requesting bucket first. No global mutex,
		// no quota transfer and no other bucket's replacement lock on this path.
		data, retry, dirty := p.reclaimAbove(f.fairShare() - 1)
		if data != nil {
			return data, nil
		}
		if retry {
			runtime.Gosched()
			continue
		}
		ch := b.watch()
		if b.tryReserve(f) {
			return nil, nil
		}
		var only *bufferFile
		if f.used.Load() >= int64(f.root.capacity) {
			only = f
		}
		progress, failed := false, false
		// Prefer donors above their current fair share. This is an eviction
		// preference, not a reservation or hard per-bucket cap. A second pass may
		// reclaim below it when pins/dirty pages otherwise prevent progress.
		for pass := range 2 {
			for _, otherFile := range b.snapshot(only) {
				peers := otherFile.snapshot()
				if len(peers) == 0 {
					continue
				}
				start := int(otherFile.peerCursor.Add(1) % uint64(len(peers)))
				floor := 0
				if pass == 0 {
					floor = otherFile.fairShare()
				}
				for offset := range len(peers) {
					other := peers[(start+offset)%len(peers)]
					data, again, dirt := other.reclaimAbove(floor)
					retry = retry || again
					failed = failed || (dirt && otherFile.failure.Load() != nil)
					dirty = dirty || ((dirt || otherFile.cleaning.Load()) && otherFile.failure.Load() == nil)
					if data != nil {
						if otherFile == f {
							return data, nil
						}
						otherFile.used.Add(-1)
						b.used.Add(-1)
						b.notify()
						progress = true
						break
					}
				}
				if progress {
					break
				}
			}
			if progress || retry {
				break
			}
		}
		if progress || retry {
			runtime.Gosched()
			continue
		}
		if dirty || f.cleaning.Load() {
			p.mu.Lock()
			p.dirtyWaits++
			p.mu.Unlock()
			b.requestClean()
		} else if failed || (create && (len(f.snapshot()) > 1 || len(b.snapshot(nil)) > 1)) {
			// A split can hold a page latch while allocating. Waiting when every
			// frame is pinned would create a cycle between independent writers.
			return nil, ErrBufferFull
		}
		<-ch
	}
}

func (p *bufferPool) bucketPool() *bufferPool {
	f := p.group
	m := &bufferPoolManager{capacity: p.capacity, policy: f.budget.policy}
	q := &bufferPool{bufferPoolManager: m, group: f, file: p.file, wal: p.wal, capacity: p.capacity, frames: make(map[uint64]*frame)}
	q.clockPolicy.Store(m.policy == BufferCLOCK)
	f.mu.Lock()
	f.pools = append(f.pools, q)
	f.publishPoolsLocked()
	f.budget.poolCount.Add(1)
	f.mu.Unlock()
	return q
}
