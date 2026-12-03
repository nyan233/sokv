package sokv

import (
	"encoding/binary"
	"sync"
)

const versionSlotBits = 8
const versionSlotMask = 1<<versionSlotBits - 1
const smallVersionLimit = 2048

// The low byte of a version reference is its stable, one-based slot. Zero means
// a dedicated version/overflow page. Slot reuse waits for the same epoch grace
// period as page reuse; compaction preserves slot numbers and all references.
type versionShard struct {
	mu   sync.Mutex
	free map[uint64]int
	bins [128]map[uint64]struct{} // 64-byte free-space classes; bounded lookup
}
type versionView struct {
	payload []byte
	right   uint64 // physical overflow page, not an encoded version reference
}

func (t *blinkTree) loadVersion(ref uint64) (versionView, error) {
	p, err := t.loadPage(ref >> versionSlotBits)
	if err != nil {
		return versionView{}, err
	}
	slot := int(ref & versionSlotMask)
	if slot == 0 {
		if p.kind != pageVersion || len(p.payload) < 32 {
			return versionView{}, ErrCorrupt
		}
		return checkedVersion(p.payload, p.right)
	}
	if p.kind != pageVersions || len(p.payload) < 2 {
		return versionView{}, ErrCorrupt
	}
	count := int(binary.LittleEndian.Uint16(p.payload))
	if count > versionSlotMask || slot > count || 2+4*count > len(p.payload) {
		return versionView{}, ErrCorrupt
	}
	dir := 2 + (slot-1)*4
	off, size := int(binary.LittleEndian.Uint16(p.payload[dir:])), int(binary.LittleEndian.Uint16(p.payload[dir+2:]))
	if off < 2+4*count || size < 32 || off > len(p.payload) || size > len(p.payload)-off {
		return versionView{}, ErrCorrupt
	}
	return checkedVersion(p.payload[off:off+size], 0)
}

func checkedVersion(payload []byte, right uint64) (versionView, error) {
	switch entryKind(payload[26]) {
	case entryValue:
	case entryBucket:
		if !validBucketVersion(payload, right) {
			return versionView{}, ErrCorrupt
		}
	default:
		return versionView{}, ErrCorrupt
	}
	return versionView{payload: payload, right: right}, nil
}

func validBucketVersion(payload []byte, right uint64) bool {
	if right != 0 {
		return false
	}
	length := binary.LittleEndian.Uint64(payload[16:])
	if payload[24] == 1 {
		return length == 0 && len(payload) == 32
	}
	return payload[24] == 0 && length == 8 && len(payload) == 40 && binary.LittleEndian.Uint64(payload[32:]) != 0
}

func versionSlots(p *diskPage) ([][]byte, error) {
	if p.kind != pageVersions || len(p.payload) < 2 {
		return nil, ErrCorrupt
	}
	count := int(binary.LittleEndian.Uint16(p.payload))
	if count > versionSlotMask || 2+4*count > len(p.payload) {
		return nil, ErrCorrupt
	}
	slots := make([][]byte, count)
	end := 2 + count*4
	for i := range slots {
		dir := 2 + i*4
		off, size := int(binary.LittleEndian.Uint16(p.payload[dir:])), int(binary.LittleEndian.Uint16(p.payload[dir+2:]))
		if size == 0 && off == 0 {
			continue
		}
		if off != end || size < 32 || size > len(p.payload)-off {
			return nil, ErrCorrupt
		}
		slots[i] = p.payload[off : off+size]
		end += size
	}
	if end != len(p.payload) {
		return nil, ErrCorrupt
	}
	return slots, nil
}

func packVersions(slots [][]byte) []byte {
	size := 2 + len(slots)*4
	for _, record := range slots {
		size += len(record)
	}
	data := make([]byte, 2+len(slots)*4, size)
	binary.LittleEndian.PutUint16(data, uint16(len(slots)))
	for i, record := range slots {
		if len(record) == 0 {
			continue
		}
		binary.LittleEndian.PutUint16(data[2+i*4:], uint16(len(data)))
		binary.LittleEndian.PutUint16(data[4+i*4:], uint16(len(record)))
		data = append(data, record...)
	}
	return data
}

func (s *versionShard) remember(p *diskPage) {
	if s.free == nil {
		s.free = make(map[uint64]int)
	}
	free := PageSize - p.encodedSize()
	if old, ok := s.free[p.id]; ok {
		delete(s.bins[old/64], p.id)
	}
	if free < 64 {
		delete(s.free, p.id)
	} else {
		s.free[p.id] = free
		if s.bins[free/64] == nil {
			s.bins[free/64] = make(map[uint64]struct{})
		}
		s.bins[free/64][p.id] = struct{}{}
	}
}

func (t *blinkTree) writeSmallVersion(tx uint64, record []byte) (uint64, error) {
	owner := tx % uint64(len(t.versions))
	s := &t.versions[owner]
	s.mu.Lock()
	defer s.mu.Unlock()
	var id uint64
	for bucket := (len(record) + 4 + 63) / 64; bucket < len(s.bins); bucket++ {
		for candidate := range s.bins[bucket] {
			id = candidate
			break
		}
		if id != 0 {
			break
		}
	}
	fresh := id == 0
	if fresh {
		var err error
		id, err = t.alloc()
		if err != nil {
			return 0, err
		}
	}
	f, err := t.pool.pin(id, fresh)
	if err != nil {
		return 0, err
	}
	defer t.pool.unpin(f)
	f.mu.Lock()
	defer f.mu.Unlock()
	p := &diskPage{kind: pageVersions, id: id, level: uint16(owner)}
	var slots [][]byte
	if !fresh {
		p = clonePage(f.decoded.Load())
		slots, err = versionSlots(p)
		if err != nil {
			return 0, err
		}
	}
	slot := len(slots)
	for i, v := range slots {
		if len(v) == 0 {
			slot = i
			break
		}
	}
	if slot == len(slots) {
		if slot >= versionSlotMask {
			return 0, ErrCorrupt // 32-byte minimum tuples exhaust bytes first.
		}
		slots = append(slots, record)
	} else {
		slots[slot] = record
	}
	p.payload = packVersions(slots)
	r := logRecord{Kind: logSystem}
	if !fresh {
		r.Delta = deltaVersionSlot
		r.Data = binary.LittleEndian.AppendUint16(nil, uint16(slot))
		r.Data = append(r.Data, record...)
	}
	if _, err = t.pool.logPage(f, p, r); err != nil {
		return 0, err
	}
	s.remember(p)
	return id<<versionSlotBits | uint64(slot+1), nil
}

// releaseVersionSlots is called only after all readers of the detached versions
// have left. The allocator shard prevents append/reclaim races on the same page.
func (t *blinkTree) releaseVersionSlots(id uint64, retired []int) (bool, error) {
	p, err := t.loadPage(id)
	if err != nil {
		return false, err
	}
	if p.kind != pageVersions || int(p.level) >= len(t.versions) {
		return false, ErrCorrupt
	}
	s := &t.versions[p.level]
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := t.pool.pin(id, false)
	if err != nil {
		return false, err
	}
	defer t.pool.unpin(f)
	f.mu.Lock()
	defer f.mu.Unlock()
	p = clonePage(f.decoded.Load())
	slots, err := versionSlots(p)
	if err != nil {
		return false, err
	}
	for _, slot := range retired {
		if slot < 1 || slot > len(slots) || len(slots[slot-1]) == 0 {
			return false, ErrCorrupt
		}
		slots[slot-1] = nil
	}
	empty := true
	for _, record := range slots {
		empty = empty && len(record) == 0
	}
	p.payload = packVersions(slots)
	if _, err = t.pool.logPage(f, p, logRecord{Kind: logSystem}); err != nil {
		return false, err
	}
	if empty {
		if old, ok := s.free[id]; ok {
			delete(s.bins[old/64], id)
		}
		delete(s.free, id)
	} else {
		s.remember(p)
	}
	return empty, nil
}
