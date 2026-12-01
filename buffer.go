package sokv

import (
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"github.com/nyan233/sokv/internal/directio"
)

var ErrBufferFull = errors.New("sokv: all buffer frames pinned; retry the transaction")

type frame struct {
	mu         sync.RWMutex
	id         uint64
	data       []byte
	decoded    atomic.Pointer[diskPage]
	pins       int
	referenced bool
	dirty      bool
	recLSN     uint64
	loading    chan struct{}
	loadErr    error
	evicting   bool
}
type bufferPool struct {
	mu                      sync.Mutex
	flushMu                 sync.Mutex
	available               chan struct{}
	file                    *directio.File
	wal                     *wal
	frames                  map[uint64]*frame
	clock                   []*frame
	hand, capacity          int
	hits, misses, evictions uint64
}

func newBufferPool(f *directio.File, w *wal, capacity int) *bufferPool {
	return &bufferPool{file: f, wal: w, frames: make(map[uint64]*frame), capacity: capacity, available: make(chan struct{})}
}
func (p *bufferPool) notifyLocked() { close(p.available); p.available = make(chan struct{}) }
func (p *bufferPool) removeLocked(f *frame) {
	delete(p.frames, f.id)
	for i, item := range p.clock {
		if item == f {
			p.clock = append(p.clock[:i], p.clock[i+1:]...)
			break
		}
	}
	if len(p.clock) > 0 {
		p.hand %= len(p.clock)
	} else {
		p.hand = 0
	}
}
func (p *bufferPool) pin(id uint64, create bool) (*frame, error) {
	if id > uint64((1<<63-1)/PageSize) {
		return nil, ErrCorrupt
	}
	for {
		p.mu.Lock()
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
			if f.evicting {
				ch := p.available
				p.mu.Unlock()
				<-ch
				continue
			}
			f.pins++
			f.referenced = true
			p.hits++
			p.mu.Unlock()
			return f, nil
		}
		if len(p.frames) >= p.capacity {
			var victim *frame
			for range 2 * len(p.clock) {
				f := p.clock[p.hand]
				p.hand = (p.hand + 1) % len(p.clock)
				if f.pins != 0 || f.loading != nil || f.evicting {
					continue
				}
				if f.referenced {
					f.referenced = false
					continue
				}
				victim = f
				break
			}
			if victim == nil {
				ch := p.available
				p.mu.Unlock()
				<-ch
				continue
			}
			// Keep the old mapping until the write completes, preventing stale reloads.
			victim.evicting = true
			victim.pins = 1
			p.mu.Unlock()
			err := p.flushFrame(victim)
			p.mu.Lock()
			if err != nil {
				victim.evicting = false
				victim.pins = 0
				p.notifyLocked()
				p.mu.Unlock()
				return nil, err
			}
			p.removeLocked(victim)
			p.evictions++
			p.notifyLocked()
			// Another loader may have inserted this page while the victim was flushing.
			if p.frames[id] != nil {
				p.mu.Unlock()
				continue
			}
		}
		p.misses++
		ready := make(chan struct{})
		f := &frame{id: id, data: directio.Aligned(PageSize), pins: 1, referenced: true, loading: ready}
		p.frames[id] = f
		p.clock = append(p.clock, f)
		p.mu.Unlock()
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
					decoded, err = decodePage(f.data, id)
					f.decoded.Store(decoded)
				}
			}
		}
		p.mu.Lock()
		f.loadErr = err
		f.loading = nil
		if err != nil {
			p.removeLocked(f)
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
	p.mu.Lock()
	defer p.mu.Unlock()
	f.pins--
	if f.pins < 0 {
		panic("negative pin count")
	}
	close(p.available)
	p.available = make(chan struct{})
}
func (p *bufferPool) flushFrame(f *frame) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.dirty {
		return nil
	}
	page := f.decoded.Load()
	if page == nil {
		return ErrCorrupt
	}
	if err := p.wal.flush(page.lsn); err != nil {
		return err
	} // WAL-before-data invariant
	n, err := p.file.WriteAt(f.data, int64(f.id)*PageSize).Wait()
	if err != nil {
		return err
	}
	if n != PageSize {
		return io.ErrShortWrite
	}
	// Keep recLSN until a data-file barrier; completion alone does not imply durability.
	if err = p.file.Sync(); err != nil {
		return err
	}
	f.dirty = false
	f.recLSN = 0
	return nil
}

// flush batches independent dirty pages; concurrent newer versions stay dirty.
func (p *bufferPool) flush() error {
	p.flushMu.Lock()
	defer p.flushMu.Unlock()
	p.mu.Lock()
	frames := make([]*frame, 0, len(p.frames))
	for _, f := range p.frames {
		if f.loading != nil || f.evicting {
			continue
		}
		f.pins++
		frames = append(frames, f)
	}
	p.mu.Unlock()
	defer func() {
		for _, f := range frames {
			p.unpin(f)
		}
	}()
	type image struct {
		f      *frame
		data   []byte
		lsn    uint64
		future directio.Future
	}
	images := make([]image, 0, len(frames))
	var high uint64
	for _, f := range frames {
		// A splitter may hold this page while allocating its sibling. Waiting for
		// its latch with the entire pool pinned would deadlock that allocation.
		if !f.mu.TryRLock() {
			continue
		}
		if f.dirty {
			pg := f.decoded.Load()
			if pg == nil {
				f.mu.RUnlock()
				return ErrCorrupt
			}
			b := directio.Aligned(PageSize)
			copy(b, f.data)
			images = append(images, image{f: f, data: b, lsn: pg.lsn})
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
	for i := range images {
		im := &images[i]
		im.future = p.file.WriteAt(im.data, int64(im.f.id)*PageSize)
	}
	var errs []error
	for _, im := range images {
		n, e := im.future.Wait()
		if e != nil {
			errs = append(errs, e)
		} else if n != PageSize {
			errs = append(errs, io.ErrShortWrite)
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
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
			im.f.dirty = false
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
		f.pins++
		frames = append(frames, f)
	}
	p.mu.Unlock()
	out := make(map[uint64]uint64)
	for _, f := range frames {
		f.mu.RLock()
		if f.dirty {
			out[f.id] = f.recLSN
		}
		f.mu.RUnlock()
		p.unpin(f)
	}
	return out
}
func (p *bufferPool) logPage(f *frame, pg *diskPage, r logRecord) (uint64, error) {
	var b []byte
	lsn, err := p.wal.append(func(lsn uint64) (logRecord, error) {
		pg.lsn = lsn
		var err error
		b, err = encodePage(pg)
		r.Page = pg.id
		r.Data = b
		return r, err
	})
	if err != nil {
		return 0, fmt.Errorf("log page %d: %w", pg.id, err)
	}
	copy(f.data, b)
	f.decoded.Store(clonePage(pg))
	if !f.dirty {
		f.recLSN = lsn
	}
	f.dirty = true
	return lsn, nil
}
