package sql

import (
	"database/sql/driver"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/nyan233/sokv"
)

func (s *schema) layout() {
	if len(s.Physical) != 0 {
		return
	}
	s.MinWidth = len(s.Columns)
	s.Physical = make([]column, len(s.Columns))
	s.Slots = make([]int, len(s.Columns))
	for i, c := range s.Columns {
		s.Physical[i] = column{Kind: c.Kind}
		s.Slots[i] = i
	}
}

func encodeRow(s *schema, values []driver.Value) ([]byte, error) {
	if len(s.Physical) == 0 {
		return encodePhysicalRow(s, values)
	}
	if len(values) != len(s.Columns) {
		return nil, fmt.Errorf("%w: invalid row width", ErrConstraint)
	}
	physical := make([]driver.Value, len(s.Physical))
	for i, c := range s.Columns {
		value, err := normalize(c, values[i])
		if err != nil {
			return nil, err
		}
		values[i] = value
		physical[s.Slots[i]] = value
	}
	return encodePhysicalRow(&schema{Columns: s.Physical}, physical)
}

func decodeRow(s *schema, data []byte) ([]driver.Value, error) {
	if len(s.Physical) == 0 {
		return decodePhysicalRow(s, data)
	}
	if err := checkHeader(data, "SKR", rowHeaderSize, rowStorageVersion); err != nil {
		return nil, err
	}
	n := int(binary.LittleEndian.Uint16(data[4:]))
	if n < s.MinWidth || n > len(s.Physical) {
		return nil, fmt.Errorf("%w: SQL physical row width", sokv.ErrCorrupt)
	}
	values, err := decodePhysicalRow(&schema{Columns: s.Physical[:n]}, data)
	if err != nil {
		return nil, err
	}
	row := make([]driver.Value, len(s.Columns))
	for i, c := range s.Columns {
		slot := s.Slots[i]
		value := s.Physical[slot].Default
		if slot < n {
			value = values[slot]
		}
		row[i], err = normalize(c, value)
		if err != nil {
			return nil, fmt.Errorf("%w: SQL column %s: %v", sokv.ErrCorrupt, c.Name, err)
		}
	}
	return row, nil
}

func cloneSchema(s *schema) *schema {
	copy := *s
	copy.Columns = slices.Clone(s.Columns)
	copy.Slots = slices.Clone(s.Slots)
	copy.Physical = slices.Clone(s.Physical)
	copy.Indexes = slices.Clone(s.Indexes)
	for i := range copy.Indexes {
		copy.Indexes[i].columns = slices.Clone(copy.Indexes[i].columns)
	}
	return &copy
}

func validateLayout(s *schema) error {
	bad := func() error { return fmt.Errorf("%w: invalid SQL physical layout", ErrConstraint) }
	if s.Bucket != "" && !validName(s.Bucket) {
		return bad()
	}
	if len(s.Physical) == 0 {
		if len(s.Slots) != 0 || s.MinWidth != 0 {
			return bad()
		}
		return nil
	}
	if len(s.Physical) > 65535 || len(s.Slots) != len(s.Columns) || s.MinWidth < 1 || s.MinWidth > len(s.Physical) {
		return bad()
	}
	seen := make(map[int]bool, len(s.Slots))
	for i, slot := range s.Slots {
		if slot < 0 || slot >= len(s.Physical) || seen[slot] || s.Physical[slot].Kind != s.Columns[i].Kind {
			return bad()
		}
		seen[slot] = true
	}
	for _, c := range s.Physical {
		if kindTag(c.Kind) == 0 {
			return bad()
		}
		if _, err := normalize(column{Kind: c.Kind}, c.Default); err != nil {
			return bad()
		}
	}
	return nil
}

func appendLayout(dst []byte, s *schema) []byte {
	dst = append(dst, byte(len(s.Bucket)))
	dst = append(dst, s.Bucket...)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(len(s.Physical)))
	if len(s.Physical) == 0 {
		return dst
	}
	dst = binary.LittleEndian.AppendUint16(dst, uint16(s.MinWidth))
	for _, slot := range s.Slots {
		dst = binary.LittleEndian.AppendUint16(dst, uint16(slot))
	}
	for _, c := range s.Physical {
		tag := kindTag(c.Kind)
		if c.Default != nil {
			tag |= 128
		}
		dst = append(dst, tag)
		if c.Default != nil {
			dst = appendScalar(dst, c, c.Default)
		}
	}
	return dst
}

func readLayout(r *recordReader, s *schema) error {
	b := r.take(1)
	if r.err != nil {
		return r.err
	}
	s.Bucket = string(r.take(int(b[0])))
	b = r.take(2)
	if r.err != nil {
		return r.err
	}
	n := int(binary.LittleEndian.Uint16(b))
	if n == 0 {
		return nil
	}
	b = r.take(2)
	if r.err != nil {
		return r.err
	}
	s.MinWidth = int(binary.LittleEndian.Uint16(b))
	s.Slots = make([]int, len(s.Columns))
	for i := range s.Slots {
		b = r.take(2)
		if r.err != nil {
			return r.err
		}
		s.Slots[i] = int(binary.LittleEndian.Uint16(b))
	}
	if n > len(r.data)-r.at {
		return fmt.Errorf("%w: truncated SQL layout", sokv.ErrCorrupt)
	}
	s.Physical = make([]column, n)
	for i := range s.Physical {
		b = r.take(1)
		if r.err != nil {
			return r.err
		}
		c := column{Kind: tagKind(b[0] & 127)}
		if c.Kind == "" {
			return fmt.Errorf("%w: invalid SQL layout type", sokv.ErrCorrupt)
		}
		if b[0]&128 != 0 {
			c.Default = r.scalar(c)
		}
		if r.err != nil {
			return r.err
		}
		s.Physical[i] = c
	}
	return nil
}
