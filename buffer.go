package sokv

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/nyan233/sokv/internal/directio"
)

var ErrBufferFull = errors.New("sokv: no reclaimable buffer frames; retry the transaction")

type frame struct {
	owner                 *bufferPool
	slot                  int
	mu                    sync.RWMutex
	id                    uint64
	data                  []byte
	decoded               atomic.Pointer[diskPage]
	pins                  atomic.Int64
	frequency             atomic.Uint32
	queue                 uint32 // 0 = probation, 1 = protected; manager mutex
	indexed               atomic.Bool
	globalNode, localNode lfuNode
	dirty                 atomic.Bool
	recLSN                uint64 // full-image anchor for this dirty epoch, protected by mu
	loading               chan struct{}
	loadErr               error
}

type bufferPoolError struct{ err error }

// bufferPool holds one file's frame directories, WAL and cleaner. All file
// pools in an Instance share the same bufferPoolManager budget and policy.
type bufferPool struct {
	*bufferPoolManager
	flushMu                         sync.Mutex
	file                            *directio.File
	wal                             *wal
	frames                          map[uint64]*frame
	resident                        sync.Map // page ID -> initialized frame; immutable read views
	readHits                        atomic.Uint64
	pinHits                         atomic.Uint64
	lfu                             lfuIndex
	smallPages                      int
	cleanFailure                    atomic.Pointer[bufferPoolError]
	dirtyCount                      atomic.Int64
	cleanWake, cleanStop, cleanDone chan struct{}
	cleanErr                        error // protected by mu
	demandFlushes                   atomic.Uint64
	dirtyWaits                      uint64
	capacity                        int
	stopping                        bool
	hits, misses, evictions         uint64
}

func newBufferPool(f *directio.File, w *wal, capacity int, manager *bufferPoolManager) *bufferPool {
	p := &bufferPool{bufferPoolManager: manager, file: f, wal: w, frames: make(map[uint64]*frame), capacity: capacity,
		cleanWake: make(chan struct{}, 1), cleanStop: make(chan struct{}), cleanDone: make(chan struct{})}
	manager.mu.Lock()
	manager.pools[p] = struct{}{}
	manager.mu.Unlock()
	go p.cleaner()
	return p
}

func (p *bufferPool) cleaner() {
	defer close(p.cleanDone)
	for {
		select {
		case <-p.cleanStop:
			return
		case <-p.cleanWake:
			p.demandFlushes.Add(1)
			if err := p.flush(); err != nil {
				p.mu.Lock()
				p.cleanErr = err
				p.cleanFailure.Store(&bufferPoolError{err: err})
				p.notifyLocked()
				p.mu.Unlock()
				return
			}
		}
	}
}
func (p *bufferPool) stopCleaner() {
	p.mu.Lock()
	p.stopping = true
	p.mu.Unlock()
	close(p.cleanStop)
	<-p.cleanDone
}

// view returns an immutable Go-owned page image without pinning a resident frame.
// Eviction never mutates that image, and transaction/maintenance epochs prevent
// logical page ID reuse while a caller can still follow its references. Loading
// the directory entry linearizes a concurrent eviction; a frame is never reused
// for another page ID. Writers still pin and latch the current mapped frame.
func (p *bufferPool) view(id uint64) (*diskPage, error) {
	if value, ok := p.resident.Load(id); ok {
		f := value.(*frame)
		pg := f.decoded.Load()
		f.touch()
		p.readHits.Add(1)
		return pg, nil
	}
	f, err := p.pin(id, false)
	if err != nil {
		return nil, err
	}
	pg := f.decoded.Load()
	p.unpin(f)
	if pg == nil {
		return nil, ErrCorrupt
	}
	return pg, nil
}
func (p *bufferPool) pin(id uint64, create bool) (*frame, error) {
	if id > uint64((1<<63-1)/PageSize) {
		return nil, ErrCorrupt
	}
	for {
		if failure := p.cleanFailure.Load(); failure != nil {
			return nil, failure.err
		}
		if value, ok := p.resident.Load(id); ok {
			f := value.(*frame)
			if f.tryPin() {
				f.touch()
				p.pinHits.Add(1)
				return f, nil
			}
		}
		var data []byte
		p.mu.Lock()
		released := p.released.Load()
		if p.cleanErr != nil {
			err := p.cleanErr
			p.mu.Unlock()
			return nil, err
		}
		if f := p.frames[id]; f != nil {
			if f.loading != nil {
				ch := f.loading
				p.mu.Unlock()
				<-ch
				if f.loadErr != nil {
					return nil, f.loadErr
				}
				continue
			}
			f.pins.Add(1)
			f.touch()
			p.hits++
			p.mu.Unlock()
			return f, nil
		}
		localFull := len(p.frames) >= p.capacity
		if localFull || len(p.bufferPoolManager.frames) >= p.bufferPoolManager.capacity {
			var local *bufferPool
			if localFull {
				local = p
			}
			victim, retry := p.victimLocked(local)
			if retry {
				p.mu.Unlock()
				runtime.Gosched()
				continue
			}
			dirty, failed := false, false
			if victim == nil {
				dirty, failed = p.pressureLocked(local)
			}
			if victim == nil {
				// Allocating while holding a page latch must not deadlock against
				// another database doing the same with a fully pinned shared pool.
				if !dirty && (failed || (create && len(p.bufferPoolManager.pools) > 1)) {
					p.mu.Unlock()
					return nil, ErrBufferFull
				}
				if dirty {
					p.dirtyWaits++
					p.requestClean()
				}
				ch := p.waitLocked()
				// Register before checking the epoch. An atomic unpin that
				// preceded registration must not leave this waiter asleep.
				if p.released.Load() != released {
					p.notifyLocked()
					p.mu.Unlock()
					continue
				}
				p.mu.Unlock()
				<-ch
				continue
			}
			// Only durably clean frames are removed. Dirty frames stay mapped
			// while their owning file's cleaner writes a batch and forces once.
			p.recordEvictionLocked(victim, local)
			p.removeLocked(victim)
			// No pins/loading/dirty work can still use the raw bytes. Readers
			// retain separately owned immutable decoded images, never this buffer.
			data = victim.data
			victim.owner.evictions++
			p.notifyLocked()
		}
		p.misses++
		ready := make(chan struct{})
		f := &frame{owner: p, slot: len(p.bufferPoolManager.frames), id: id, loading: ready}
		f.pins.Store(1)
		p.initPolicyLocked(f, create)
		p.frames[id] = f
		p.bufferPoolManager.frames = append(p.bufferPoolManager.frames, f)
		p.mu.Unlock()
		// Reserve the frame first, then allocate outside the instance manager lock.
		// Other pins wait on ready; cleaners skip loading frames. Reused buffers
		// are overwritten by the complete ReadAt or logPage image before use.
		if data == nil {
			data = directio.Aligned(PageSize)
		}
		f.data = data
		var err error
		if !create {
			var n int
			n, err = p.file.ReadAt(f.data, int64(id)*PageSize).Wait()
			if err == nil {
				if n == 0 {
					err = errMissingPage
				} else if n != PageSize {
					err = ErrCorrupt
				} else {
					var decoded *diskPage
					if p.wal.cipher != nil {
						err = p.wal.cipher.openPage(f.data, id)
					}
					if err == nil {
						decoded, err = decodePage(f.data, id)
					}
					f.decoded.Store(decoded)
				}
			}
		}
		p.mu.Lock()
		f.loadErr = err
		f.loading = nil
		if err != nil {
			p.removeLocked(f)
		} else if f.decoded.Load() != nil {
			p.resident.Store(id, f)
		}
		close(ready)
		p.notifyLocked()
		p.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return f, nil
	}
}
func (p *bufferPool) unpin(f *frame) {
	n := f.pins.Add(-1)
	if n < 0 {
		panic("negative pin count")
	}
	if n != 0 {
		return
	}
	p.released.Add(1)
	if (!f.indexed.Load() && !f.dirty.Load()) || p.waiting.Load() {
		p.mu.Lock()
		p.addCandidateLocked(f)
		p.notifyLocked()
		p.mu.Unlock()
	}
}

// flush batches independent dirty pages; concurrent newer versions stay dirty.
func (p *bufferPool) flush() error { return p.flushPages(32) }

// Bulk maintenance shares aligned snapshots across adjacent-page requests.
// Frequent background flushing passes 1 to retain its original I/O cadence.
func (p *bufferPool) flushPages(batchPages int) error {
	p.flushMu.Lock()
	defer p.flushMu.Unlock()
	p.mu.Lock()
	if p.cleanErr != nil {
		err := p.cleanErr
		p.mu.Unlock()
		return err
	}
	frames := make([]*frame, 0, len(p.frames))
	for _, f := range p.frames {
		if f.loading != nil || !f.dirty.Load() {
			continue
		}
		f.pins.Add(1)
		frames = append(frames, f)
	}
	p.mu.Unlock()
	defer func() {
		for _, f := range frames {
			p.unpin(f)
		}
	}()
	images := make([]flushImage, 0, len(frames))
	var arena []byte
	if batchPages > 1 && len(frames) != 0 {
		slices.SortFunc(frames, func(a, b *frame) int { return cmp.Compare(a.id, b.id) })
		arena = directio.Aligned(len(frames) * PageSize)
	}
	var high uint64
	for _, f := range frames {
		// A splitter may hold this page while allocating its sibling. Waiting for
		// its latch with the entire pool pinned would deadlock that allocation.
		if !f.mu.TryRLock() {
			continue
		}
		if f.dirty.Load() {
			pg := f.decoded.Load()
			if pg == nil {
				f.mu.RUnlock()
				return ErrCorrupt
			}
			var b []byte
			if arena != nil {
				at := len(images) * PageSize
				b = arena[at : at+PageSize]
			} else {
				b = directio.Aligned(PageSize)
			}
			copy(b, f.data)
			images = append(images, flushImage{f: f, data: b, lsn: pg.lsn, file: p.file, offset: int64(f.id) * PageSize})
			high = max(high, pg.lsn)
		}
		f.mu.RUnlock()
	}
	if len(images) == 0 {
		return nil
	}
	if err := p.wal.flush(high); err != nil {
		return err
	}
	if p.wal.cipher != nil {
		for _, image := range images {
			if err := p.wal.cipher.sealPage(image.data, image.f.id); err != nil {
				return err
			}
		}
	}
	if _, err := writePageImages(images, batchPages); err != nil {
		return err
	}
	if err := p.file.Sync(); err != nil {
		return err
	}
	for _, im := range images {
		// Do not wait here either: a writer can acquire the latch after the
		// snapshot and need another frame for a split. Leaving it dirty is safe.
		if !im.f.mu.TryLock() {
			continue
		}
		pg := im.f.decoded.Load()
		if pg != nil && pg.lsn == im.lsn {
			im.f.dirty.Store(false)
			p.dirtyCount.Add(-1)
			p.bufferPoolManager.dirtyCount.Add(-1)
			im.f.recLSN = 0
		}
		im.f.mu.Unlock()
	}
	return nil
}
func (p *bufferPool) dirtyTable() map[uint64]uint64 {
	p.mu.Lock()
	frames := make([]*frame, 0, len(p.frames))
	for _, f := range p.frames {
		if f.loading != nil {
			continue
		}
		f.pins.Add(1)
		frames = append(frames, f)
	}
	p.mu.Unlock()
	out := make(map[uint64]uint64)
	for _, f := range frames {
		f.mu.RLock()
		if f.dirty.Load() {
			out[f.id] = f.recLSN
		}
		f.mu.RUnlock()
		p.unpin(f)
	}
	return out
}
func (p *bufferPool) logPage(f *frame, pg *diskPage, r logRecord) (uint64, error) {
	// A successful, unchanged flush ends an epoch. Its first subsequent write
	// must log a full image, even if a previous epoch's base remains in WAL.
	old := f.decoded.Load()
	if !f.dirty.Load() || old == nil {
		r.Delta = 0
	}
	size := PageSize
	if r.Delta != 0 {
		if f.recLSN == 0 || old.lsn < f.recLSN {
			return 0, ErrCorrupt
		}
		size = deltaHeaderSize + len(r.Data)
	}
	var b []byte
	lsn, err := p.wal.append(logHeaderSize+size+len(r.Key), func(lsn uint64) (logRecord, error) {
		pg.lsn = lsn
		var err error
		b, err = encodePage(pg)
		if err != nil {
			return r, err
		}
		r.Page = pg.id
		if r.Delta == 0 {
			r.Data = b
		} else {
			r.Data = encodePageDelta(f.recLSN, old.lsn, binary.LittleEndian.Uint32(b[8:]), r.Data)
		}
		return r, nil
	})
	if err != nil {
		return 0, fmt.Errorf("log page %d: %w", pg.id, err)
	}
	copy(f.data, b)
	f.decoded.Store(clonePage(pg))
	p.resident.Store(f.id, f)
	if !f.dirty.Load() {
		f.recLSN = lsn
		p.dirtyCount.Add(1)
		p.bufferPoolManager.dirtyCount.Add(1)
	}
	f.dirty.Store(true)
	if p.dirtyCount.Load() >= int64(p.capacity*3/4) || p.bufferPoolManager.dirtyCount.Load() >= int64(p.bufferPoolManager.capacity*3/4) {
		p.requestClean()
	}
	return lsn, nil
}
