package sokv

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"

	"github.com/nyan233/sokv/internal/directio"
)

const logBlockHeaderSize = 32
const targetLogBlockSize = 64 * 1024
const maxLogBlockSize = 128 * 1024 * 1024

var walBlockMagic = []byte("SOKVWB07")

// Blocks become immutable when the log writer takes its pending batch. A later
// force never rewrites padding in an already durable block, so a torn append
// cannot destroy an earlier acknowledged commit in that block.
type logBlock struct {
	overhead int // encrypted framing; zero preserves the plaintext format
	offset   int64
	first    uint64
	count    uint32
	used     int
	parts    [][]byte // immutable encoded records, copied only by the I/O writer
}

func (b *logBlock) append(record []byte) {
	b.parts = append(b.parts, record)
	b.used += len(record)
	b.count++
}

func alignLog(n int) int {
	return (n + directio.Alignment - 1) / directio.Alignment * directio.Alignment
}
func (b *logBlock) size() int { return alignLog(logBlockHeaderSize + b.used + b.overhead) }
func (b *logBlock) encode(dst []byte) {
	copy(dst, walBlockMagic)
	binary.LittleEndian.PutUint32(dst[12:], uint32(len(dst)))
	binary.LittleEndian.PutUint32(dst[16:], uint32(b.used))
	binary.LittleEndian.PutUint32(dst[20:], b.count)
	binary.LittleEndian.PutUint64(dst[24:], b.first)
	pos := logBlockHeaderSize
	for _, part := range b.parts {
		pos += copy(dst[pos:], part)
	}
	binary.LittleEndian.PutUint32(dst[8:], crc32.Checksum(dst[12:], checksumTable))
}

func decodeLogBlock(b []byte) ([]logRecord, []int, error) {
	if len(b) < directio.Alignment || len(b)%directio.Alignment != 0 || len(b) > maxLogBlockSize ||
		!bytes.Equal(b[:8], walBlockMagic) || int(binary.LittleEndian.Uint32(b[12:])) != len(b) ||
		binary.LittleEndian.Uint32(b[8:]) != crc32.Checksum(b[12:], checksumTable) {
		return nil, nil, ErrCorrupt
	}
	used, count := int(binary.LittleEndian.Uint32(b[16:])), int(binary.LittleEndian.Uint32(b[20:]))
	if used > len(b)-logBlockHeaderSize || count == 0 || count > used/logHeaderSize {
		return nil, nil, ErrCorrupt
	}
	end, pos := logBlockHeaderSize+used, logBlockHeaderSize
	first := binary.LittleEndian.Uint64(b[24:])
	var records []logRecord
	var positions []int
	for i := range count {
		if end-pos < logHeaderSize {
			return nil, nil, ErrCorrupt
		}
		n := int(binary.LittleEndian.Uint32(b[pos+12:]))
		if n < logHeaderSize || n > end-pos {
			return nil, nil, ErrCorrupt
		}
		r, err := decodeRecord(b[pos : pos+n])
		if err != nil || r.LSN != first+uint64(i) {
			return nil, nil, ErrCorrupt
		}
		records = append(records, r)
		positions = append(positions, pos)
		pos += n
	}
	if pos != end {
		return nil, nil, ErrCorrupt
	}
	return records, positions, nil
}

// Single-record framing is also used by recovery fixtures and offline tools.
func encodeLog(r logRecord) []byte {
	b := logBlock{first: r.LSN}
	b.append(encodeRecord(r))
	data := directio.Aligned(b.size())
	b.encode(data)
	return data
}
func decodeLog(b []byte) (logRecord, error) {
	records, _, err := decodeLogBlock(b)
	if err != nil || len(records) != 1 {
		return logRecord{}, ErrCorrupt
	}
	return records[0], nil
}
