package sql

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"unicode/utf8"

	"github.com/nyan233/sokv"
)

// Errors returned by the SQL layer. Storage errors retain their sokv identity.
var (
	ErrSyntax         = errors.New("sokv/sql: invalid SQL")
	ErrConstraint     = errors.New("sokv/sql: constraint violation")
	ErrTableNotFound  = errors.New("sokv/sql: table not found")
	ErrTableExists    = errors.New("sokv/sql: table already exists")
	ErrIndexNotFound  = errors.New("sokv/sql: index not found")
	ErrIndexExists    = errors.New("sokv/sql: index already exists")
	ErrColumnNotFound = errors.New("sokv/sql: column not found")
	ErrUnsupported    = errors.New("sokv/sql: unsupported operation")
	ErrStorageFormat  = errors.New("sokv/sql: unsupported table storage format")
	ErrTxAborted      = errors.New("sokv/sql: transaction aborted; rollback required")
)

const namespace = "\x00sokv.sql/v1/"

type column struct {
	Name          string
	Kind          string
	NotNull       bool
	AutoIncrement bool
	HasDefault    bool
	Default       driver.Value
}

type schema struct {
	Version int
	Columns []column
	Primary int
	Indexes []indexSchema
	// A layout is created on first ALTER. Slots map logical columns to stable
	// physical positions; Physical.Default is the immutable missing-row value.
	Physical []column
	Slots    []int
	MinWidth int
	Bucket   string
}

func catalogKey(table string) []byte { return []byte(namespace + "m/" + table) }
func tableBucketName(table string) []byte {
	return []byte(namespace + "t/" + table)
}

func (s *schema) index(name string) (int, error) {
	for i, c := range s.Columns {
		if c.Name == name {
			return i, nil
		}
	}
	return 0, fmt.Errorf("%w: %s", ErrColumnNotFound, name)
}

func normalize(c column, value driver.Value) (driver.Value, error) {
	if value == nil {
		if c.NotNull {
			return nil, fmt.Errorf("%w: %s is NOT NULL", ErrConstraint, c.Name)
		}
		return nil, nil
	}
	ok := false
	switch c.Kind {
	case "INTEGER":
		_, ok = value.(int64)
	case "REAL":
		if n, yes := value.(int64); yes {
			value = float64(n)
		}
		v, yes := value.(float64)
		ok = yes && !math.IsNaN(v) && !math.IsInf(v, 0)
	case "BOOLEAN":
		_, ok = value.(bool)
	case "TEXT":
		v, yes := value.(string)
		ok = yes && utf8.ValidString(v)
	case "TIMESTAMP", "DATE":
		return normalizeTime(value, c.Kind == "DATE")
	case "BLOB":
		v, yes := value.([]byte)
		if yes && v == nil {
			return normalize(c, nil)
		}
		ok = yes
	}
	if !ok {
		return nil, fmt.Errorf("%w: %s expects %s, got %T", ErrConstraint, c.Name, c.Kind, value)
	}
	return value, nil
}

func rowKey(value driver.Value) ([]byte, error) {
	var key []byte
	switch v := value.(type) {
	case int64:
		key = appendOrderedInt([]byte{1}, v)
	case string:
		if len(v) >= sokv.MaxKeySize {
			return nil, fmt.Errorf("%w: primary key exceeds %d encoded bytes", ErrConstraint, sokv.MaxKeySize)
		}
		key = append([]byte{2}, v...)
	default:
		return nil, fmt.Errorf("%w: primary key must be INTEGER or TEXT", ErrConstraint)
	}
	return key, nil
}

func appendOrderedInt(key []byte, value int64) []byte {
	return binary.BigEndian.AppendUint64(key, uint64(value)^(uint64(1)<<63))
}

// DML shares a bucket guard; only DDL takes the exclusive guard. Its commit epoch
// rejects stale schemas without rewriting/locking the catalog on every row write.
func loadTable(tx *sokv.Transaction, table string, write bool) (*schema, *sokv.Bucket, error) {
	key := catalogKey(table)
	data, found, err := tx.Get(key)
	if err != nil {
		return nil, nil, err
	}
	if !found {
		return nil, nil, fmt.Errorf("%w: %s", ErrTableNotFound, table)
	}
	s, err := decodeSchema(data)
	if err != nil {
		return nil, nil, err
	}
	bucketName := table
	if s.Bucket != "" {
		bucketName = s.Bucket
	}
	bucket, err := tx.Bucket(tableBucketName(bucketName))
	if err != nil {
		return nil, nil, err
	}
	if bucket == nil {
		return nil, nil, fmt.Errorf("%w: SQL table %q is missing its bucket", sokv.ErrCorrupt, table)
	}
	if write {
		if err := bucket.Protect(); err != nil {
			return nil, nil, err
		}
	}
	return s, bucket, nil
}

type storedRow struct {
	key    []byte
	values []driver.Value
}

func decodeStoredRow(s *schema, key, data []byte) (storedRow, error) {
	values, err := decodeRow(s, data)
	if err != nil {
		return storedRow{}, err
	}
	expected, err := rowKey(values[s.Primary])
	if err != nil || !bytes.Equal(expected, key) {
		return storedRow{}, fmt.Errorf("%w: SQL row key mismatch", sokv.ErrCorrupt)
	}
	return storedRow{key, values}, nil
}

func scanTable(ctx context.Context, bucket *sokv.Bucket, s *schema, start, end []byte) ([]storedRow, error) {
	pairs, err := bucket.Scan(start, end)
	if err != nil {
		return nil, err
	}
	rows := make([]storedRow, 0, len(pairs))
	for _, pair := range pairs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		row, err := decodeStoredRow(s, pair.Key, pair.Value)
		if err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}
