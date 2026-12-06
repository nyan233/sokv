package sql

import (
	"bytes"
	"database/sql/driver"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/nyan233/sokv"
)

const maxIndexes = 256

type indexSchema struct {
	name    string
	columns []int
	unique  bool
}

func validIndexName(name string) bool {
	return validName(name) && !strings.EqualFold(name, "PRIMARY")
}

func bindIndex(s *schema, definition indexDefinition) (indexSchema, error) {
	index := indexSchema{name: definition.name, unique: definition.unique, columns: make([]int, 0, len(definition.columns))}
	for _, name := range definition.columns {
		ordinal, err := s.index(name)
		if err != nil {
			return indexSchema{}, err
		}
		index.columns = append(index.columns, ordinal)
	}
	return index, nil
}

func (s *schema) findIndex(name string) int {
	return slices.IndexFunc(s.Indexes, func(index indexSchema) bool { return index.name == name })
}

// Row keys begin with a type tag of 1 or 2. The 0 tag reserves a separate
// namespace inside each table bucket for its child index buckets.
func indexBucketName(name string) []byte { return append([]byte{0}, name...) }

type secondaryIndex struct {
	indexSchema
	bucket *sokv.Bucket
}

func openIndex(table *sokv.Bucket, index indexSchema) (secondaryIndex, error) {
	bucket, err := table.Bucket(indexBucketName(index.name))
	if err != nil {
		return secondaryIndex{}, err
	}
	if bucket == nil {
		return secondaryIndex{}, fmt.Errorf("%w: SQL index %q is missing its bucket", sokv.ErrCorrupt, index.name)
	}
	return secondaryIndex{index, bucket}, nil
}

func openIndexes(table *sokv.Bucket, s *schema) ([]secondaryIndex, error) {
	indexes := make([]secondaryIndex, 0, len(s.Indexes))
	for _, definition := range s.Indexes {
		index, err := openIndex(table, definition)
		if err != nil {
			return nil, err
		}
		indexes = append(indexes, index)
	}
	return indexes, nil
}

// The column type is fixed by the index schema. Non-NULL values sort after
// NULL. Escape zero bytes, then add a distinct terminator so a trailing index
// component or primary key cannot be mistaken for part of a TEXT or BLOB value.
func appendIndexValue(key []byte, value driver.Value) []byte {
	if value == nil {
		return append(key, 0)
	}
	key = append(key, 1)
	switch v := value.(type) {
	case int64:
		return appendOrderedInt(key, v)
	case float64:
		bits := math.Float64bits(v)
		if v == 0 {
			bits = 0 // SQL compares both IEEE representations of zero as equal.
		}
		if bits>>63 != 0 {
			bits = ^bits
		} else {
			bits ^= uint64(1) << 63
		}
		return binary.BigEndian.AppendUint64(key, bits)
	case time.Time:
		key = appendOrderedInt(key, v.Unix())
		return binary.BigEndian.AppendUint32(key, uint32(v.Nanosecond()))
	case bool:
		if v {
			return append(key, 1)
		}
		return append(key, 0)
	case string:
		key = appendIndexBytes(key, v)
	case []byte:
		key = appendIndexBytes(key, v)
	}
	return key
}

func appendIndexBytes[T string | []byte](key []byte, value T) []byte {
	for i := range len(value) {
		b := value[i]
		key = append(key, b)
		if b == 0 {
			key = append(key, 255)
		}
	}
	return append(key, 0, 0)
}

func (index indexSchema) key(primary []byte, row []driver.Value) ([]byte, bool, error) {
	var key []byte
	distinct := index.unique
	for _, ordinal := range index.columns {
		value := row[ordinal]
		if value == nil {
			distinct = false
		}
		// Check the unescaped size to avoid allocating a row-sized temporary
		// buffer for a value that cannot fit in the index.
		switch v := value.(type) {
		case string:
			if len(v) > sokv.MaxKeySize {
				return nil, false, index.keyTooLarge()
			}
		case []byte:
			if len(v) > sokv.MaxKeySize {
				return nil, false, index.keyTooLarge()
			}
		}
		key = appendIndexValue(key, value)
		if len(key) > sokv.MaxKeySize {
			return nil, false, index.keyTooLarge()
		}
	}
	if !distinct {
		if len(primary) > sokv.MaxKeySize-len(key) {
			return nil, false, index.keyTooLarge()
		}
		key = append(key, primary...)
	}
	return key, distinct, nil
}

func (index indexSchema) keyTooLarge() error {
	return fmt.Errorf("%w: index %q key exceeds %d encoded bytes", ErrConstraint, index.name, sokv.MaxKeySize)
}

func (index secondaryIndex) add(key, primary []byte, distinct bool) error {
	if distinct {
		_, exists, err := index.bucket.Get(key)
		if err != nil {
			return err
		}
		if exists {
			return fmt.Errorf("%w: duplicate key for unique index %q", ErrConstraint, index.name)
		}
	}
	replaced, err := index.bucket.Put(key, primary)
	if err == nil && replaced {
		return fmt.Errorf("%w: SQL index %q already contains row", sokv.ErrCorrupt, index.name)
	}
	return err
}

// changeIndexes covers INSERT, UPDATE and DELETE. A non-key UPDATE can leave
// existing index records untouched, and a primary key change updates row refs.
func changeIndexes(indexes []secondaryIndex, previous, next storedRow) error {
	for _, index := range indexes {
		var oldKey, newKey []byte
		var distinct bool
		var err error
		if previous.key != nil {
			oldKey, _, err = index.key(previous.key, previous.values)
			if err != nil {
				return err
			}
		}
		if next.key != nil {
			newKey, distinct, err = index.key(next.key, next.values)
			if err != nil {
				return err
			}
		}
		if bytes.Equal(oldKey, newKey) && bytes.Equal(previous.key, next.key) {
			continue
		}
		if oldKey != nil {
			value, found, err := index.bucket.Delete(oldKey)
			if err != nil {
				return err
			}
			if !found || !bytes.Equal(value, previous.key) {
				return fmt.Errorf("%w: SQL index %q row reference mismatch", sokv.ErrCorrupt, index.name)
			}
		}
		if newKey != nil {
			if err := index.add(newKey, next.key, distinct); err != nil {
				return err
			}
		}
	}
	return nil
}
