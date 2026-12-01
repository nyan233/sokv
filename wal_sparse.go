package sokv

import "encoding/binary"

// Packed-page after-images contain value bytes interspersed with zero-filled
// MVCC metadata and unused space. Encoding byte runs avoids repeated Huffman
// construction for increasingly full shared pages. This still reconstructs the
// exact full page, including its pageLSN and checksum; it is not delta redo.
func encodePageRuns(data []byte) []byte {
	out := make([]byte, 0, len(data))
	start := 0
	for pos := 0; pos < len(data); {
		run, value := pos, data[pos]
		pos++
		for pos < len(data) && data[pos] == value {
			pos++
		}
		if pos-run < 8 {
			continue
		}
		out = binary.LittleEndian.AppendUint16(out, uint16(run-start))
		out = binary.LittleEndian.AppendUint16(out, uint16(pos-run))
		out = append(out, value)
		out = append(out, data[start:run]...)
		start = pos
	}
	if start < len(data) {
		out = binary.LittleEndian.AppendUint16(out, uint16(len(data)-start))
		out = binary.LittleEndian.AppendUint16(out, 0)
		out = append(out, data[start:]...)
	}
	return out
}

func decodePageRuns(data []byte, length int) ([]byte, error) {
	if length != PageSize {
		return nil, ErrCorrupt
	}
	out := make([]byte, length)
	pos := 0
	for len(data) != 0 {
		if len(data) < 4 {
			return nil, ErrCorrupt
		}
		literal, run := int(binary.LittleEndian.Uint16(data)), int(binary.LittleEndian.Uint16(data[2:]))
		data = data[4:]
		var value byte
		if run != 0 {
			if len(data) == 0 {
				return nil, ErrCorrupt
			}
			value, data = data[0], data[1:]
		}
		if literal+run == 0 || literal > len(data) || literal+run > len(out)-pos {
			return nil, ErrCorrupt
		}
		copy(out[pos:], data[:literal])
		pos += literal
		if value != 0 {
			for i := range run {
				out[pos+i] = value
			}
		}
		pos += run
		data = data[literal:]
	}
	if pos != len(out) {
		return nil, ErrCorrupt
	}
	return out, nil
}
