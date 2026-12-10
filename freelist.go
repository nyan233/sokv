package sokv

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
)

// pageFreelist is an unordered LIFO of reusable physical page IDs. Taking a
// page is O(1); returning a page is amortized O(1). The caller must establish
// reader quiescence and durable reclamation before publishing IDs here.
type pageFreelist struct {
	freeMu sync.Mutex
	free   []uint64
}

func (f *pageFreelist) take() (uint64, bool) {
	f.freeMu.Lock()
	defer f.freeMu.Unlock()
	if len(f.free) == 0 {
		return 0, false
	}
	n := len(f.free) - 1
	id := f.free[n]
	f.free = f.free[:n]
	return id, true
}

func (f *pageFreelist) release(pages []uint64) {
	f.freeMu.Lock()
	f.free = append(f.free, pages...)
	f.freeMu.Unlock()
}

func (f *pageFreelist) count() int {
	f.freeMu.Lock()
	defer f.freeMu.Unlock()
	return len(f.free)
}

func (f *pageFreelist) snapshot() []uint64 {
	f.freeMu.Lock()
	defer f.freeMu.Unlock()
	return slices.Clone(f.free)
}

// A checkpoint publishes a chain of bounded binary WAL records, not an
// unbounded JSON page-ID array. The enclosing checkpoint is the commit point:
// incomplete chains without that record are ignored during recovery. WAL bank
// rotation must retain First as well as the checkpoint itself.
type freelistCheckpoint struct {
	First, Last, Count uint64
}

const freelistChunkPages = 8192 // 64 KiB payload per record

func (f *pageFreelist) checkpoint(w *wal) (*freelistCheckpoint, error) {
	f.freeMu.Lock()
	defer f.freeMu.Unlock()
	c := &freelistCheckpoint{Count: uint64(len(f.free))}
	for offset := 0; offset < len(f.free); offset += freelistChunkPages {
		pages := f.free[offset:min(offset+freelistChunkPages, len(f.free))]
		data := encodeFreePages(pages)
		lsn, err := w.add(logRecord{Kind: logFreelist, Prev: c.Last, Data: data})
		if err != nil {
			return nil, err
		}
		if c.First == 0 {
			c.First = lsn
		}
		c.Last = lsn
	}
	return c, nil
}

func encodeFreePages(pages []uint64) []byte {
	b := make([]byte, len(pages)*8)
	for i, id := range pages {
		binary.LittleEndian.PutUint64(b[i*8:], id)
	}
	return b
}

func (w *wal) checkpointFreePages(c checkpoint, checkpointLSN uint64) ([]uint64, error) {
	if c.Freelist == nil {
		return c.FreePages, nil // Existing v07 JSON checkpoints remain readable.
	}
	f := c.Freelist
	bad := func() error { return fmt.Errorf("%w: freelist checkpoint", ErrCorrupt) }
	if len(c.FreePages) != 0 {
		return nil, bad()
	}
	if f.Count == 0 {
		if f.First != 0 || f.Last != 0 {
			return nil, bad()
		}
		return nil, nil
	}
	// Check sizes against both the address space and the retained record range
	// before allocating. Every full chunk except the last has exactly 8192 IDs.
	chunks := (f.Count-1)/freelistChunkPages + 1
	if f.Count >= c.NextPage || c.NextPage > uint64((1<<63-1)/PageSize) ||
		f.Count > uint64(int(^uint(0)>>1))/8 ||
		f.First < w.base || f.First > f.Last || f.Last >= checkpointLSN ||
		f.Last-f.First+1 < chunks {
		return nil, bad()
	}
	pages := make([]uint64, int(f.Count))
	end, lsn := len(pages), f.Last
	for end != 0 {
		r, err := w.record(lsn)
		if err != nil {
			return nil, err
		}
		n := (end-1)%freelistChunkPages + 1
		if r.Kind != logFreelist || r.Tx != 0 || r.Delta != 0 || len(r.Data) != n*8 ||
			(end == n && (r.Prev != 0 || lsn != f.First)) ||
			(end != n && (r.Prev < f.First || r.Prev >= lsn)) {
			return nil, bad()
		}
		for i := range n {
			pages[end-n+i] = binary.LittleEndian.Uint64(r.Data[i*8:])
		}
		end, lsn = end-n, r.Prev
	}
	return pages, nil
}

// appendCheckpoint runs under the checkpoint operation barrier. It does not
// force WAL; the caller forces the final checkpoint LSN, making the complete
// freelist chain durable with the same synchronization operation.
func (db *DB) appendCheckpoint(c checkpoint) (lsn, keep uint64, err error) {
	c.FreePages = nil
	c.Freelist, err = db.tree.pageFreelist.checkpoint(db.wal)
	if err != nil {
		return 0, 0, err
	}
	data, err := json.Marshal(c)
	if err != nil {
		return 0, 0, err
	}
	lsn, err = db.wal.add(logRecord{Kind: logCheckpoint, Data: data})
	if err != nil {
		return 0, 0, err
	}
	keep = lsn
	if c.Freelist.First != 0 {
		keep = c.Freelist.First
	}
	return lsn, keep, nil
}
