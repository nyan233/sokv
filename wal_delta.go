package sokv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
)

const (
	deltaLeafHead uint8 = iota + 1
	deltaVersionSlot
	deltaHeaderSize = 24 // base FPI LSN, preceding page LSN, result CRC, reserved
)

func pageLog(r logRecord) bool {
	return r.Kind == logSystem || r.Kind == logUpdate || r.Kind == logCLR
}

func encodePageDelta(base, previous uint64, crc uint32, operation []byte) []byte {
	b := make([]byte, deltaHeaderSize+len(operation))
	binary.LittleEndian.PutUint64(b, base)
	binary.LittleEndian.PutUint64(b[8:], previous)
	binary.LittleEndian.PutUint32(b[16:], crc)
	copy(b[deltaHeaderSize:], operation)
	return b
}

// A delta is meaningful only on its exact predecessor. A full image at base
// protects that chain from torn data writes and must survive WAL recycling.
func readPageDelta(r logRecord) (base, previous uint64, err error) {
	if !pageLog(r) || len(r.Data) < deltaHeaderSize || binary.LittleEndian.Uint32(r.Data[20:]) != 0 {
		return 0, 0, ErrCorrupt
	}
	base, previous = binary.LittleEndian.Uint64(r.Data), binary.LittleEndian.Uint64(r.Data[8:])
	if base == 0 || base > previous || previous >= r.LSN {
		return 0, 0, ErrCorrupt
	}
	switch r.Delta {
	case deltaLeafHead:
		if len(r.Data) != deltaHeaderSize || len(r.Key) == 0 || len(r.Key) > MaxKeySize {
			return 0, 0, ErrCorrupt
		}
	case deltaVersionSlot:
		if r.Kind != logSystem || len(r.Key) != 0 || len(r.Data) < deltaHeaderSize+2+32 || len(r.Data) > deltaHeaderSize+2+32+smallVersionLimit || binary.LittleEndian.Uint16(r.Data[deltaHeaderSize:]) >= versionSlotMask {
			return 0, 0, ErrCorrupt
		}
	default:
		return 0, 0, ErrCorrupt
	}
	return base, previous, nil
}

func applyPageDelta(old *diskPage, r logRecord) (*diskPage, []byte, error) {
	_, previous, err := readPageDelta(r)
	if err != nil || old == nil || old.id != r.Page || old.lsn != previous {
		return nil, nil, ErrCorrupt
	}
	p := clonePage(old)
	switch r.Delta {
	case deltaLeafHead:
		if p.kind != pageLeaf || p.level != 0 || len(p.keys) != len(p.refs) {
			return nil, nil, ErrCorrupt
		}
		i, found := slices.BinarySearchFunc(p.keys, r.Key, bytes.Compare)
		var before uint64
		if found {
			before = p.refs[i]
		}
		if before != r.Before {
			return nil, nil, ErrCorrupt
		}
		if found {
			if r.After == 0 {
				p.keys = slices.Delete(p.keys, i, i+1)
				p.refs = slices.Delete(p.refs, i, i+1)
			} else {
				p.refs[i] = r.After
			}
		} else if r.After != 0 {
			p.keys = slices.Insert(p.keys, i, bytes.Clone(r.Key))
			p.refs = slices.Insert(p.refs, i, r.After)
		}
	case deltaVersionSlot:
		slots, err := versionSlots(p)
		if err != nil {
			return nil, nil, err
		}
		slot := int(binary.LittleEndian.Uint16(r.Data[deltaHeaderSize:]))
		value := r.Data[deltaHeaderSize+2:]
		if slot > len(slots) || (slot < len(slots) && len(slots[slot]) != 0) {
			return nil, nil, ErrCorrupt
		}
		if slot == len(slots) {
			slots = append(slots, value)
		} else {
			slots[slot] = value
		}
		p.payload = packVersions(slots)
	}
	p.lsn = r.LSN
	b, err := encodePage(p)
	if err != nil || binary.LittleEndian.Uint32(b[8:]) != binary.LittleEndian.Uint32(r.Data[16:]) {
		return nil, nil, ErrCorrupt
	}
	return p, b, nil
}

// The metadata index is a contiguous retained LSN range. Logical undo may keep
// old deltas whose bases have gone; validate bases only for the redo interval.
func validatePageBase(records []logRecord, page, base uint64) error {
	if len(records) == 0 || base < records[0].LSN || base-records[0].LSN >= uint64(len(records)) {
		return fmt.Errorf("%w: page %d missing WAL base %d", ErrCorrupt, page, base)
	}
	r := records[base-records[0].LSN]
	if r.LSN != base || r.Page != page || !pageLog(r) || r.Delta != 0 {
		return fmt.Errorf("%w: page %d invalid WAL base %d", ErrCorrupt, page, base)
	}
	return nil
}

func (p *bufferPool) redoPage(r logRecord, records []logRecord) error {
	base := r.LSN
	var pg *diskPage
	var err error
	if r.Delta == 0 {
		pg, err = decodePage(r.Data, r.Page)
		if err != nil || pg.lsn != r.LSN {
			return ErrCorrupt
		}
	} else {
		base, _, err = readPageDelta(r)
		if err != nil {
			return err
		}
		if err = validatePageBase(records, r.Page, base); err != nil {
			return err
		}
	}
	f, err := p.pin(r.Page, false)
	if r.Delta == 0 && (errors.Is(err, errMissingPage) || errors.Is(err, ErrCorrupt)) {
		f, err = p.pin(r.Page, true)
	}
	if err != nil {
		return err
	}
	defer p.unpin(f)
	f.mu.Lock()
	defer f.mu.Unlock()
	old := f.decoded.Load()
	if old != nil && old.lsn >= r.LSN {
		return nil
	}
	image := r.Data
	if r.Delta != 0 {
		pg, image, err = applyPageDelta(old, r)
		if err != nil {
			return fmt.Errorf("%w: page %d delta at LSN %d", err, r.Page, r.LSN)
		}
	}
	copy(f.data, image)
	f.decoded.Store(pg)
	p.resident.Store(f.id, f)
	if !f.dirty.Load() {
		// Recovery may flush/evict an intermediate image under cache pressure.
		// A following delta must restore its full-image base, not its own LSN.
		f.recLSN = base
		p.dirtyCount.Add(1)
		p.bufferPoolManager.dirtyCount.Add(1)
	} else {
		f.recLSN = min(f.recLSN, base)
	}
	f.dirty.Store(true)
	return nil
}
