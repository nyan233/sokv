package sokv

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
)

// blinkTree uses short page latches and right links on every level. Structural
// modifications are redo-only system actions; record locks never latch a page.
type blinkTree struct {
	*treeStorage
	meta uint64
	root atomic.Uint64
	// Guard epochs only cover transactions in this open DB. After recovery every
	// new snapshot includes all recovered commits, so these need no disk format.
	lastWrite     atomic.Uint64
	lastExclusive atomic.Uint64
	splits        sync.Mutex // structural changes only; ordinary readers/writers remain concurrent
	compare       func([]byte, []byte) int
}

// Trees within one database share physical pages and the packed-version allocator.
type treeStorage struct {
	pool       *bufferPool
	next       atomic.Uint64
	freeMu     sync.Mutex
	free       []uint64
	splitCount atomic.Uint64
	versions   [16]versionShard
}

func (t *blinkTree) search(p *diskPage, key []byte) (int, bool) {
	return slices.BinarySearchFunc(p.keys, key, t.compare)
}
func (t *blinkTree) alloc() (uint64, error) {
	t.freeMu.Lock()
	if n := len(t.free); n != 0 {
		id := t.free[n-1]
		t.free = t.free[:n-1]
		t.freeMu.Unlock()
		return id, nil
	}
	t.freeMu.Unlock()
	id := t.next.Add(1) - 1
	if id > uint64((1<<63-1)/PageSize) {
		return 0, fmt.Errorf("page address overflow")
	}
	return id, nil
}
func (t *blinkTree) newPage(p *diskPage) error {
	f, e := t.pool.pin(p.id, true)
	if e != nil {
		return e
	}
	defer t.pool.unpin(f)
	f.mu.Lock()
	defer f.mu.Unlock()
	_, e = t.pool.logPage(f, p, logRecord{Kind: logSystem})
	return e
}
func (t *blinkTree) setRoot(id uint64) error {
	f, e := t.pool.pin(t.meta, true)
	if e != nil {
		return e
	}
	defer t.pool.unpin(f)
	f.mu.Lock()
	defer f.mu.Unlock()
	b := binary.LittleEndian.AppendUint64(nil, id)
	_, e = t.pool.logPage(f, &diskPage{kind: pageMeta, id: t.meta, payload: b}, logRecord{Kind: logSystem})
	if e == nil {
		t.root.Store(id)
	}
	return e
}

// atLevel returns a pinned, exclusively latched page. A stale parent is repaired
// by following exclusive high keys and right links before descending further.
func (t *blinkTree) atLevel(key []byte, level uint16) (*frame, *diskPage, error) {
	id := t.root.Load()
	for {
		f, e := t.pool.pin(id, false)
		if e != nil {
			return nil, nil, e
		}
		p := f.decoded.Load()
		if p == nil {
			t.pool.unpin(f)
			return nil, nil, ErrCorrupt
		}
		// Traverse immutable parent views without taking their writer latches.
		if p.level == level {
			f.mu.Lock()
			p = f.decoded.Load()
			if p.high == nil || t.compare(key, p.high) < 0 {
				return f, clonePage(p), nil
			}
			f.mu.Unlock()
		}
		t.pool.unpin(f)
		if p.high != nil && t.compare(key, p.high) >= 0 {
			id = p.right
			if id == 0 {
				return nil, nil, ErrCorrupt
			}
			continue
		}
		if p.kind != pageBranch || p.level < level {
			return nil, nil, ErrCorrupt
		}
		idx, found := t.search(p, key)
		if found {
			idx++
		}
		id = p.refs[idx]
	}
}
func (t *blinkTree) release(f *frame) { f.mu.Unlock(); t.pool.unpin(f) }

// seek reads atomically published, immutable page views. A writer can hold a
// page latch while a reader continues using the previous complete view.
func (t *blinkTree) seek(key []byte) (*diskPage, error) {
	id := t.root.Load()
	for {
		p, err := t.loadPage(id)
		if err != nil {
			return nil, err
		}
		if p.high != nil && t.compare(key, p.high) >= 0 {
			id = p.right
			if id == 0 {
				return nil, ErrCorrupt
			}
			continue
		}
		if p.kind == pageLeaf {
			return p, nil
		}
		if p.kind != pageBranch {
			return nil, ErrCorrupt
		}
		i, found := t.search(p, key)
		if found {
			i++
		}
		id = p.refs[i]
	}
}
func (t *blinkTree) head(key []byte) (uint64, error) {
	p, err := t.seek(key)
	if err != nil {
		return 0, err
	}
	i, found := t.search(p, key)
	if !found {
		return 0, nil
	}
	return p.refs[i], nil
}
func (t *blinkTree) change(key []byte, head uint64, r logRecord) (uint64, uint64, error) {
	for {
		f, p, e := t.atLevel(key, 0)
		if e != nil {
			return 0, 0, e
		}
		idx, found := t.search(p, key)
		var old uint64
		if found {
			old = p.refs[idx]
		}
		if !found && head != 0 && p.encodedSize()+10+len(key) > PageSize {
			t.release(f)
			if e = t.splitFor(key, 0); e != nil {
				return 0, 0, e
			}
			continue
		}
		if found {
			if head == 0 {
				p.keys = slices.Delete(p.keys, idx, idx+1)
				p.refs = slices.Delete(p.refs, idx, idx+1)
			} else {
				p.refs[idx] = head
			}
		} else if head != 0 {
			p.keys = slices.Insert(p.keys, idx, bytes.Clone(key))
			p.refs = slices.Insert(p.refs, idx, head)
		}
		r.Key = key
		r.Tree = t.meta
		r.Before = old
		r.After = head
		r.Delta = deltaLeafHead
		lsn, e := t.pool.logPage(f, p, r)
		t.release(f)
		return lsn, old, e
	}
}
func (t *blinkTree) splitFor(key []byte, level uint16) error {
	t.splits.Lock()
	defer t.splits.Unlock()
	f, p, e := t.atLevel(key, level)
	if e != nil {
		return e
	}
	// Another splitter may already have made room.
	if p.encodedSize()+10+len(key) <= PageSize {
		t.release(f)
		return nil
	}
	return t.splitLocked(f, p)
}

// splitLocked consumes f's latch/pin; caller holds the structural latch.
func (t *blinkTree) splitLocked(f *frame, p *diskPage) error {
	if len(p.keys) < 2 {
		t.release(f)
		return fmt.Errorf("key cannot fit in a tree page")
	}
	// Balance by encoded bytes, not key count: variable-sized keys otherwise
	// produce an oversized sibling/high-key combination.
	mid, weight, total := 1, 0, 0
	for _, key := range p.keys {
		total += 10 + len(key)
	}
	for i, key := range p.keys {
		weight += 10 + len(key)
		if weight >= total/2 {
			mid = min(i+1, len(p.keys)-1)
			break
		}
	}
	id, e := t.alloc()
	if e != nil {
		t.release(f)
		return e
	}
	sep := bytes.Clone(p.keys[mid])
	right := &diskPage{kind: p.kind, level: p.level, id: id, high: bytes.Clone(p.high), right: p.right}
	if p.kind == pageLeaf {
		right.keys = p.keys[mid:]
		right.refs = p.refs[mid:]
		p.keys = p.keys[:mid]
		p.refs = p.refs[:mid]
	} else {
		right.keys = p.keys[mid+1:]
		right.refs = p.refs[mid+1:]
		p.keys = p.keys[:mid]
		p.refs = p.refs[:mid+1]
	}
	p.high = sep
	p.right = id
	if e = t.newPage(right); e != nil {
		t.release(f)
		return e
	}
	if _, e = t.pool.logPage(f, p, logRecord{Kind: logSystem}); e != nil {
		t.release(f)
		return e
	}
	leftID, level := p.id, p.level
	t.release(f)
	t.splitCount.Add(1)
	return t.installParent(leftID, id, sep, level)
}
func (t *blinkTree) installParent(left, right uint64, sep []byte, level uint16) error {
	if t.root.Load() == left {
		id, e := t.alloc()
		if e != nil {
			return e
		}
		p := &diskPage{kind: pageBranch, id: id, level: level + 1, keys: [][]byte{bytes.Clone(sep)}, refs: []uint64{left, right}}
		if e = t.newPage(p); e != nil {
			return e
		}
		return t.setRoot(id)
	}
	f, p, e := t.atLevel(sep, level+1)
	if e != nil {
		return e
	}
	idx, found := t.search(p, sep)
	if found {
		t.release(f)
		return nil
	}
	// Make room BEFORE insertion, so no unencodable page can enter the WAL.
	if p.encodedSize()+10+len(sep) > PageSize {
		if e = t.splitLocked(f, p); e != nil {
			return e
		}
		return t.installParent(left, right, sep, level)
	}
	p.keys = slices.Insert(p.keys, idx, bytes.Clone(sep))
	p.refs = slices.Insert(p.refs, idx+1, right)
	_, e = t.pool.logPage(f, p, logRecord{Kind: logSystem})
	t.release(f)
	return e
}

type keyHead struct {
	key  []byte
	head uint64
}

func (t *blinkTree) scan(start, end []byte) ([]keyHead, error) { return t.scanLimit(start, end, 0) }

func (t *blinkTree) scanLimit(start, end []byte, limit int) ([]keyHead, error) {
	p, err := t.seek(start)
	if err != nil {
		return nil, err
	}
	var out []keyHead
	var previous []byte
	for {
		for i, key := range p.keys {
			if t.compare(key, start) < 0 || (previous != nil && t.compare(key, previous) <= 0) {
				continue
			}
			if end != nil && t.compare(key, end) >= 0 {
				return out, nil
			}
			out = append(out, keyHead{bytes.Clone(key), p.refs[i]})
			if limit > 0 && len(out) >= limit {
				return out, nil
			}
			previous = key
		}
		if p.right == 0 {
			return out, nil
		}
		p, err = t.loadPage(p.right)
		if err != nil {
			return nil, err
		}
	}
}

func (t *blinkTree) writeVersion(tx, previous uint64, value []byte, kind entryKind, deleted bool) (uint64, error) {
	const meta = 32
	if len(value) <= smallVersionLimit {
		payload := make([]byte, meta, meta+len(value))
		binary.LittleEndian.PutUint64(payload, tx)
		binary.LittleEndian.PutUint64(payload[8:], previous)
		binary.LittleEndian.PutUint64(payload[16:], uint64(len(value)))
		if deleted {
			payload[24] = 1
		}
		payload[26] = byte(kind)
		return t.writeSmallVersion(tx, append(payload, value...))
	}
	capacity := PageSize - pageHeaderSize - meta
	count := max(1, (len(value)+capacity-1)/capacity)
	ids := make([]uint64, count)
	for i := range ids {
		var err error
		ids[i], err = t.alloc()
		if err != nil {
			return 0, err
		}
	}
	for i, id := range ids {
		payload := make([]byte, meta)
		binary.LittleEndian.PutUint64(payload, tx)
		binary.LittleEndian.PutUint64(payload[8:], previous)
		binary.LittleEndian.PutUint64(payload[16:], uint64(len(value)))
		if deleted {
			payload[24] = 1
		}
		payload[26] = byte(kind)
		lo := min(i*capacity, len(value))
		hi := min(lo+capacity, len(value))
		payload = append(payload, value[lo:hi]...)
		p := &diskPage{kind: pageVersion, id: id, payload: payload}
		if i > 0 {
			p.kind = pageOverflow
		}
		if i+1 < count {
			p.right = ids[i+1]
		}
		if err := t.newPage(p); err != nil {
			return 0, err
		}
	}
	return ids[0] << versionSlotBits, nil
}
func (t *blinkTree) loadPage(id uint64) (*diskPage, error) {
	return t.pool.view(id)
}

// Recovery finishes parent propagation interrupted between a sibling-link WAL
// record and its parent record. Existing separators make this idempotent.
func (t *blinkTree) repairSplits() error {
	t.splits.Lock()
	defer t.splits.Unlock()
	for level := uint16(0); ; level++ {
		p, e := t.loadPage(t.root.Load())
		if e != nil {
			return e
		}
		if level > p.level {
			return nil
		}
		for p.level > level {
			if len(p.refs) == 0 {
				return ErrCorrupt
			}
			p, e = t.loadPage(p.refs[0])
			if e != nil {
				return e
			}
		}
		seen := make(map[uint64]bool)
		for p.right != 0 {
			if p.high == nil || seen[p.id] {
				return ErrCorrupt
			}
			seen[p.id] = true
			next := p.right
			if e = t.installParent(p.id, next, p.high, p.level); e != nil {
				return e
			}
			p, e = t.loadPage(next)
			if e != nil {
				return e
			}
		}
	}
}
