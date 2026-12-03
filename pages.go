package sokv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"slices"
)

const PageSize = 8 * 1024
const MaxKeySize = 1024
const MaxValueSize = 64 * 1024 * 1024
const pageHeaderSize = 64
const (
	pageMeta uint16 = iota + 1
	pageLeaf
	pageBranch
	pageVersion
	pageOverflow
	pageVersions // stable slots containing multiple small MVCC versions
)

var pageMagic = []byte("SOKVPG06")
var checksumTable = crc32.MakeTable(crc32.Castagnoli)
var ErrCorrupt = errors.New("sokv: corrupt storage")
var errMissingPage = errors.New("sokv: missing page")

type diskPage struct {
	kind, level    uint16
	id, lsn, right uint64
	high           []byte // exclusive high key; nil means +infinity
	keys           [][]byte
	refs           []uint64 // leaf version heads, or branch children (one more than keys)
	payload        []byte
}

// Published page views are immutable. Writers copy the slot/reference arrays;
// key bytes and version payloads never change in place.
func clonePage(p *diskPage) *diskPage {
	v := *p
	v.keys = slices.Clone(p.keys)
	v.refs = slices.Clone(p.refs)
	return &v
}

func (p *diskPage) encodedSize() int {
	n := pageHeaderSize + len(p.high) + len(p.payload)
	if p.kind == pageBranch {
		n += 8
	}
	for _, key := range p.keys {
		n += 10 + len(key)
	}
	return n
}
func encodePage(p *diskPage) ([]byte, error) {
	if p.encodedSize() > PageSize {
		return nil, errors.New("sokv: page full")
	}
	if (p.kind == pageLeaf && len(p.refs) != len(p.keys)) || (p.kind == pageBranch && len(p.refs) != len(p.keys)+1) {
		return nil, fmt.Errorf("%w: invalid references", ErrCorrupt)
	}
	b := make([]byte, PageSize)
	copy(b, pageMagic)
	binary.LittleEndian.PutUint16(b[16:], p.kind)
	binary.LittleEndian.PutUint16(b[18:], p.level)
	binary.LittleEndian.PutUint64(b[24:], p.id)
	binary.LittleEndian.PutUint64(b[32:], p.lsn)
	binary.LittleEndian.PutUint64(b[40:], p.right)
	binary.LittleEndian.PutUint16(b[48:], uint16(len(p.high)))
	binary.LittleEndian.PutUint16(b[50:], uint16(len(p.keys)))
	binary.LittleEndian.PutUint32(b[52:], uint32(len(p.payload)))
	off := pageHeaderSize
	copy(b[off:], p.high)
	off += len(p.high)
	if p.kind == pageBranch {
		binary.LittleEndian.PutUint64(b[off:], p.refs[0])
		off += 8
	}
	for i, key := range p.keys {
		binary.LittleEndian.PutUint16(b[off:], uint16(len(key)))
		off += 2
		copy(b[off:], key)
		off += len(key)
		r := i
		if p.kind == pageBranch {
			r++
		}
		binary.LittleEndian.PutUint64(b[off:], p.refs[r])
		off += 8
	}
	copy(b[off:], p.payload)
	binary.LittleEndian.PutUint32(b[8:], crc32.Checksum(b[12:], checksumTable))
	return b, nil
}
func decodePage(b []byte, id uint64) (*diskPage, error) {
	if len(b) != PageSize || !bytes.Equal(b[:8], pageMagic) || binary.LittleEndian.Uint32(b[8:]) != crc32.Checksum(b[12:], checksumTable) {
		return nil, fmt.Errorf("%w: page %d checksum/header", ErrCorrupt, id)
	}
	p := &diskPage{kind: binary.LittleEndian.Uint16(b[16:]), level: binary.LittleEndian.Uint16(b[18:]), id: binary.LittleEndian.Uint64(b[24:]), lsn: binary.LittleEndian.Uint64(b[32:]), right: binary.LittleEndian.Uint64(b[40:])}
	if p.id != id || p.kind < pageMeta || p.kind > pageVersions {
		return nil, fmt.Errorf("%w: page identity/type", ErrCorrupt)
	}
	highLen := int(binary.LittleEndian.Uint16(b[48:]))
	count := int(binary.LittleEndian.Uint16(b[50:]))
	dataLen := int(binary.LittleEndian.Uint32(b[52:]))
	off := pageHeaderSize
	take := func(n int) ([]byte, error) {
		if n < 0 || n > len(b)-off {
			return nil, ErrCorrupt
		}
		v := b[off : off+n]
		off += n
		return v, nil
	}
	high, err := take(highLen)
	if err != nil {
		return nil, err
	}
	if highLen > 0 {
		p.high = bytes.Clone(high)
	}
	if p.kind == pageBranch {
		v, e := take(8)
		if e != nil {
			return nil, e
		}
		p.refs = append(p.refs, binary.LittleEndian.Uint64(v))
	}
	for range count {
		v, e := take(2)
		if e != nil {
			return nil, e
		}
		k, e := take(int(binary.LittleEndian.Uint16(v)))
		if e != nil {
			return nil, e
		}
		r, e := take(8)
		if e != nil {
			return nil, e
		}
		p.keys = append(p.keys, bytes.Clone(k))
		p.refs = append(p.refs, binary.LittleEndian.Uint64(r))
	}
	v, err := take(dataLen)
	if err != nil {
		return nil, err
	}
	p.payload = bytes.Clone(v)
	return p, nil
}
