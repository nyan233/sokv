package sql

import (
	"bytes"
	"database/sql/driver"
	"encoding/binary"
	"fmt"
	"math"
	"time"
	"unicode/utf8"

	"github.com/nyan233/sokv"
)

// Catalog v5 adds stable physical layouts and optional table bucket identity.
// Readers accept v3/v4; row v2 gains time scalar encodings. KV/WAL are unchanged.
const sqlStorageVersion = 5
const rowStorageVersion = 2
const rowHeaderSize = 6    // SKR, version, uint16 column count
const schemaHeaderSize = 8 // SKS, version, uint16 column count, uint16 primary index

func kindTag(kind string) byte {
	switch kind {
	case "INTEGER":
		return 1
	case "REAL":
		return 2
	case "TEXT":
		return 3
	case "BOOLEAN":
		return 4
	case "BLOB":
		return 5
	case "TIMESTAMP":
		return 6
	case "DATE":
		return 7
	}
	return 0
}
func tagKind(tag byte) string {
	switch tag {
	case 1:
		return "INTEGER"
	case 2:
		return "REAL"
	case 3:
		return "TEXT"
	case 4:
		return "BOOLEAN"
	case 5:
		return "BLOB"
	case 6:
		return "TIMESTAMP"
	case 7:
		return "DATE"
	}
	return ""
}

func scalarSize(c column, v driver.Value) int {
	if v == nil {
		return 0
	}
	switch c.Kind {
	case "INTEGER", "REAL":
		return 8
	case "TIMESTAMP", "DATE":
		return 12
	case "BOOLEAN":
		return 1
	case "TEXT":
		return 4 + len(v.(string))
	case "BLOB":
		return 4 + len(v.([]byte))
	}
	return 0
}

// appendScalar requires a normalized non-NULL value; types come from the schema.
func appendScalar(dst []byte, c column, v driver.Value) []byte {
	switch c.Kind {
	case "TIMESTAMP", "DATE":
		t := v.(time.Time)
		dst = binary.LittleEndian.AppendUint64(dst, uint64(t.Unix()))
		return binary.LittleEndian.AppendUint32(dst, uint32(t.Nanosecond()))
	case "INTEGER":
		return binary.LittleEndian.AppendUint64(dst, uint64(v.(int64)))
	case "REAL":
		return binary.LittleEndian.AppendUint64(dst, math.Float64bits(v.(float64)))
	case "BOOLEAN":
		if v.(bool) {
			return append(dst, 1)
		}
		return append(dst, 0)
	case "TEXT":
		s := v.(string)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(s)))
		return append(dst, s...)
	case "BLOB":
		b := v.([]byte)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(b)))
		return append(dst, b...)
	}
	panic("validated SQL type missing binary encoding")
}

func encodePhysicalRow(s *schema, values []driver.Value) ([]byte, error) {
	n := len(s.Columns)
	if n == 0 || n > 65535 || len(values) != n {
		return nil, fmt.Errorf("%w: invalid row width", ErrConstraint)
	}
	size := rowHeaderSize + (n+7)/8
	for i, c := range s.Columns {
		v, err := normalize(c, values[i])
		if err != nil {
			return nil, err
		}
		values[i] = v
		fieldSize := scalarSize(c, v)
		if fieldSize > sokv.MaxValueSize-size {
			return nil, fmt.Errorf("%w: encoded row exceeds %d bytes", ErrConstraint, sokv.MaxValueSize)
		}
		size += fieldSize
	}
	data := make([]byte, rowHeaderSize+(n+7)/8, size)
	copy(data, "SKR")
	data[3] = rowStorageVersion
	binary.LittleEndian.PutUint16(data[4:], uint16(n))
	for i, c := range s.Columns {
		if values[i] == nil {
			data[rowHeaderSize+i/8] |= 1 << uint(i%8)
		} else {
			data = appendScalar(data, c, values[i])
		}
	}
	return data, nil
}

func checkHeader(data []byte, magic string, size int, version byte) error {
	if len(data) > 0 && (data[0] == '{' || data[0] == '[') {
		return fmt.Errorf("%w: JSON SQL v1; use a new database or export with the old version", ErrStorageFormat)
	}
	if len(data) < size || len(data) > sokv.MaxValueSize || string(data[:3]) != magic {
		return fmt.Errorf("%w: SQL record header", sokv.ErrCorrupt)
	}
	if data[3] != version {
		return fmt.Errorf("%w: SQL version %d", ErrStorageFormat, data[3])
	}
	return nil
}

type recordReader struct {
	data []byte
	at   int
	err  error
}

func (r *recordReader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if n < 0 || n > len(r.data)-r.at {
		r.err = fmt.Errorf("%w: truncated SQL record", sokv.ErrCorrupt)
		return nil
	}
	data := r.data[r.at : r.at+n]
	r.at += n
	return data
}
func (r *recordReader) scalar(c column) driver.Value {
	switch c.Kind {
	case "TIMESTAMP", "DATE":
		b := r.take(12)
		if r.err != nil {
			return nil
		}
		sec, nano := int64(binary.LittleEndian.Uint64(b)), binary.LittleEndian.Uint32(b[8:])
		if nano >= 1e9 || sec < -62135596800 || sec > 253402300799 {
			r.err = fmt.Errorf("%w: invalid SQL timestamp", sokv.ErrCorrupt)
			return nil
		}
		t := time.Unix(sec, int64(nano)).UTC()
		if c.Kind == "DATE" && (t.Hour() != 0 || t.Minute() != 0 || t.Second() != 0 || nano != 0) {
			r.err = fmt.Errorf("%w: invalid SQL date", sokv.ErrCorrupt)
			return nil
		}
		return t

	case "INTEGER", "REAL":
		b := r.take(8)
		if r.err != nil {
			return nil
		}
		bits := binary.LittleEndian.Uint64(b)
		if c.Kind == "INTEGER" {
			return int64(bits)
		}
		v := math.Float64frombits(bits)
		if math.IsNaN(v) || math.IsInf(v, 0) {
			r.err = fmt.Errorf("%w: non-finite SQL REAL", sokv.ErrCorrupt)
			return nil
		}
		return v
	case "BOOLEAN":
		b := r.take(1)
		if r.err != nil {
			return nil
		}
		if b[0] > 1 {
			r.err = fmt.Errorf("%w: invalid SQL BOOLEAN", sokv.ErrCorrupt)
			return nil
		}
		return b[0] == 1
	case "TEXT", "BLOB":
		b := r.take(4)
		if r.err != nil {
			return nil
		}
		length := binary.LittleEndian.Uint32(b)
		if uint64(length) > uint64(len(r.data)-r.at) {
			r.err = fmt.Errorf("%w: SQL field length out of bounds", sokv.ErrCorrupt)
			return nil
		}
		b = r.take(int(length))
		if c.Kind == "BLOB" {
			return bytes.Clone(b)
		} // Do not expose aliases into the input record.
		if !utf8.Valid(b) {
			r.err = fmt.Errorf("%w: invalid SQL TEXT UTF-8", sokv.ErrCorrupt)
			return nil
		}
		return string(b)
	default:
		r.err = fmt.Errorf("%w: unknown SQL column type", sokv.ErrCorrupt)
		return nil
	}
}
func (r *recordReader) finish() error {
	if r.err != nil {
		return r.err
	}
	if r.at != len(r.data) {
		return fmt.Errorf("%w: trailing SQL record bytes", sokv.ErrCorrupt)
	}
	return nil
}

func decodePhysicalRow(s *schema, data []byte) ([]driver.Value, error) {
	if err := checkHeader(data, "SKR", rowHeaderSize, rowStorageVersion); err != nil {
		return nil, err
	}
	n := int(binary.LittleEndian.Uint16(data[4:]))
	if n == 0 || n > 65535 || n != len(s.Columns) {
		return nil, fmt.Errorf("%w: SQL row width", sokv.ErrCorrupt)
	}
	r := recordReader{data: data, at: rowHeaderSize}
	nulls := r.take((n + 7) / 8)
	if r.err != nil {
		return nil, r.err
	}
	if n%8 != 0 && nulls[len(nulls)-1] & ^byte((1<<uint(n%8))-1) != 0 {
		return nil, fmt.Errorf("%w: SQL NULL bitmap padding", sokv.ErrCorrupt)
	}
	row := make([]driver.Value, n)
	for i, c := range s.Columns {
		if nulls[i/8]&(1<<uint(i%8)) != 0 {
			if c.NotNull {
				return nil, fmt.Errorf("%w: NULL in required SQL column", sokv.ErrCorrupt)
			}
		} else {
			row[i] = r.scalar(c)
			if r.err != nil {
				return nil, r.err
			}
		}
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return row, nil
}

func validateSchema(s *schema) error {
	if s.Version != sqlStorageVersion || len(s.Columns) == 0 || len(s.Columns) > 256 || s.Primary < 0 || s.Primary >= len(s.Columns) {
		return fmt.Errorf("%w: invalid SQL schema header", ErrConstraint)
	}
	seen := make(map[string]bool, len(s.Columns))
	for i, c := range s.Columns {
		if !validName(c.Name) || seen[c.Name] || kindTag(c.Kind) == 0 {
			return fmt.Errorf("%w: invalid or duplicate SQL column", ErrConstraint)
		}
		seen[c.Name] = true
		if c.AutoIncrement && (i != s.Primary || c.Kind != "INTEGER" || c.HasDefault) {
			return fmt.Errorf("%w: AUTO_INCREMENT requires an INTEGER PRIMARY KEY without a DEFAULT", ErrConstraint)
		}
		if !c.HasDefault && c.Default != nil {
			return fmt.Errorf("%w: default without presence flag", ErrConstraint)
		}
		if c.HasDefault {
			if _, err := normalize(c, c.Default); err != nil {
				return err
			}
		}
	}
	pk := s.Columns[s.Primary]
	if !pk.NotNull || pk.Kind != "INTEGER" && pk.Kind != "TEXT" {
		return fmt.Errorf("%w: invalid SQL primary key", ErrConstraint)
	}
	if len(s.Indexes) > maxIndexes {
		return fmt.Errorf("%w: at most %d indexes per table", ErrConstraint, maxIndexes)
	}
	names := make(map[string]bool, len(s.Indexes))
	for _, index := range s.Indexes {
		if !validIndexName(index.name) || names[index.name] || len(index.columns) == 0 || len(index.columns) > len(s.Columns) {
			return fmt.Errorf("%w: invalid or duplicate SQL index %q", ErrConstraint, index.name)
		}
		names[index.name] = true
		var used [256]bool
		for _, ordinal := range index.columns {
			if ordinal < 0 || ordinal >= len(s.Columns) || used[ordinal] {
				return fmt.Errorf("%w: invalid or duplicate index column in %q", ErrConstraint, index.name)
			}
			used[ordinal] = true
		}
	}
	return validateLayout(s)
}

func encodeSchema(s *schema) ([]byte, error) {
	if err := validateSchema(s); err != nil {
		return nil, err
	}
	size := schemaHeaderSize + 2 // Trailing index count.
	for _, index := range s.Indexes {
		size += 4 + len(index.name) + 2*len(index.columns)
	}
	for i, c := range s.Columns {
		if c.HasDefault {
			v, err := normalize(c, c.Default)
			if err != nil {
				return nil, err
			}
			s.Columns[i].Default = v
			c.Default = v
		}
		fieldSize := 3 + len(c.Name) + scalarSize(c, c.Default)
		if fieldSize > sokv.MaxValueSize-size {
			return nil, fmt.Errorf("%w: SQL catalog entry too large", ErrConstraint)
		}
		size += fieldSize
	}
	data := make([]byte, schemaHeaderSize, size)
	copy(data, "SKS")
	data[3] = sqlStorageVersion
	binary.LittleEndian.PutUint16(data[4:], uint16(len(s.Columns)))
	binary.LittleEndian.PutUint16(data[6:], uint16(s.Primary))
	for _, c := range s.Columns {
		data = append(data, byte(len(c.Name)))
		data = append(data, c.Name...)
		var flags byte
		if c.NotNull {
			flags |= 1
		}
		if c.AutoIncrement {
			flags |= 8
		}
		if c.HasDefault {
			flags |= 2
			if c.Default == nil {
				flags |= 4
			}
		}
		data = append(data, kindTag(c.Kind), flags)
		if c.HasDefault && c.Default != nil {
			data = appendScalar(data, c, c.Default)
		}
	}
	data = appendLayout(data, s)
	data = binary.LittleEndian.AppendUint16(data, uint16(len(s.Indexes)))
	for _, index := range s.Indexes {
		data = append(data, byte(len(index.name)))
		data = append(data, index.name...)
		var flags byte
		if index.unique {
			flags = 1
		}
		data = append(data, flags)
		data = binary.LittleEndian.AppendUint16(data, uint16(len(index.columns)))
		for _, ordinal := range index.columns {
			data = binary.LittleEndian.AppendUint16(data, uint16(ordinal))
		}
	}
	if len(data) > sokv.MaxValueSize {
		return nil, fmt.Errorf("%w: SQL catalog entry too large", ErrConstraint)
	}
	return data, nil
}

func decodeSchema(data []byte) (*schema, error) {
	version := byte(sqlStorageVersion)
	if len(data) >= schemaHeaderSize && (data[3] == 3 || data[3] == 4) {
		version = data[3]
	}
	if err := checkHeader(data, "SKS", schemaHeaderSize, version); err != nil {
		return nil, err
	}
	n, primary := int(binary.LittleEndian.Uint16(data[4:])), int(binary.LittleEndian.Uint16(data[6:]))
	if n == 0 || n > 256 || primary >= n {
		return nil, fmt.Errorf("%w: invalid SQL schema dimensions", sokv.ErrCorrupt)
	}
	s := &schema{Version: sqlStorageVersion, Primary: primary, Columns: make([]column, n)}
	r := recordReader{data: data, at: schemaHeaderSize}
	for i := range s.Columns {
		length := r.take(1)
		if r.err != nil {
			return nil, r.err
		}
		name := r.take(int(length[0]))
		if r.err != nil {
			return nil, r.err
		}
		info := r.take(2)
		if r.err != nil {
			return nil, r.err
		}
		kind, flags := tagKind(info[0]), info[1]
		allowed := byte(15)
		if version == 3 {
			allowed = 7
		}
		if kind == "" || flags & ^allowed != 0 || flags&4 != 0 && flags&2 == 0 {
			return nil, fmt.Errorf("%w: invalid SQL column descriptor", sokv.ErrCorrupt)
		}
		c := column{Name: string(name), Kind: kind, NotNull: flags&1 != 0, HasDefault: flags&2 != 0, AutoIncrement: flags&8 != 0}
		if c.HasDefault && flags&4 == 0 {
			c.Default = r.scalar(c)
			if r.err != nil {
				return nil, r.err
			}
		}
		s.Columns[i] = c
	}
	if version >= 5 {
		if err := readLayout(&r, s); err != nil {
			return nil, err
		}
	}
	count := r.take(2)
	if r.err != nil {
		return nil, r.err
	}
	indexes := int(binary.LittleEndian.Uint16(count))
	if indexes > maxIndexes {
		return nil, fmt.Errorf("%w: too many SQL indexes", sokv.ErrCorrupt)
	}
	for range indexes {
		length := r.take(1)
		if r.err != nil {
			return nil, r.err
		}
		name := r.take(int(length[0]))
		info := r.take(3)
		if r.err != nil {
			return nil, r.err
		}
		width := int(binary.LittleEndian.Uint16(info[1:]))
		if info[0] > 1 || width == 0 || width > n {
			return nil, fmt.Errorf("%w: invalid SQL index descriptor", sokv.ErrCorrupt)
		}
		ordinals := r.take(2 * width)
		if r.err != nil {
			return nil, r.err
		}
		index := indexSchema{name: string(name), unique: info[0] == 1, columns: make([]int, width)}
		for i := range index.columns {
			index.columns[i] = int(binary.LittleEndian.Uint16(ordinals[2*i:]))
		}
		s.Indexes = append(s.Indexes, index)
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	if err := validateSchema(s); err != nil {
		return nil, fmt.Errorf("%w: %v", sokv.ErrCorrupt, err)
	}
	return s, nil
}
