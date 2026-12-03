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
	ErrColumnNotFound = errors.New("sokv/sql: column not found")
	ErrUnsupported    = errors.New("sokv/sql: unsupported operation")
	ErrStorageFormat  = errors.New("sokv/sql: unsupported table storage format")
	ErrTxAborted      = errors.New("sokv/sql: transaction aborted; rollback required")
)

const namespace = "\x00sokv.sql/v1/"

type column struct {
	Name       string
	Kind       string
	NotNull    bool
	HasDefault bool
	Default    driver.Value
}

type schema struct {
	Version int
	Columns []column
	Primary int
}

func catalogKey(table string) []byte { return []byte(namespace + "m/" + table) }
func rowPrefix(table string) []byte  { return []byte(namespace + "r/" + table + "\x00") }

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

func rowKey(table string, value driver.Value) ([]byte, error) {
	key := rowPrefix(table)
	switch v := value.(type) {
	case int64:
		key = append(key, 1)
		key = binary.BigEndian.AppendUint64(key, uint64(v)^(uint64(1)<<63))
	case string:
		key = append(key, 2)
		key = append(key, v...)
	default:
		return nil, fmt.Errorf("%w: primary key must be INTEGER or TEXT", ErrConstraint)
	}
	if len(key) > sokv.MaxKeySize {
		return nil, fmt.Errorf("%w: primary key exceeds %d encoded bytes", ErrConstraint, sokv.MaxKeySize)
	}
	return key, nil
}

// Every writer locks AND versions the catalog entry. The version change rejects
// stale snapshots before a range mutation (including DROP) can miss newer rows.
func loadTable(tx *sokv.Transaction, table string, write bool) (*schema, error) {
	key := catalogKey(table)
	var data []byte
	var found bool
	var err error
	if write {
		data, found, err = tx.GetForUpdate(key)
	} else {
		data, found, err = tx.Get(key)
	}
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("%w: %s", ErrTableNotFound, table)
	}
	s, err := decodeSchema(data)
	if err != nil {
		return nil, err
	}
	if write {
		if _, err = tx.Put(key, data); err != nil {
			return nil, err
		}
	}
	return s, nil
}

type storedRow struct {
	key    []byte
	values []driver.Value
}

func scanTable(ctx context.Context, tx *sokv.Transaction, table string, s *schema) ([]storedRow, error) {
	start := rowPrefix(table)
	end := bytes.Clone(start)
	end[len(end)-1]++
	pairs, err := tx.Scan(start, end)
	if err != nil {
		return nil, err
	}
	rows := make([]storedRow, 0, len(pairs))
	for _, pair := range pairs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		values, err := decodeRow(s, pair.Value)
		if err != nil {
			return nil, err
		}
		key, err := rowKey(table, values[s.Primary])
		if err != nil || !bytes.Equal(key, pair.Key) {
			return nil, fmt.Errorf("%w: SQL row key mismatch", sokv.ErrCorrupt)
		}
		rows = append(rows, storedRow{pair.Key, values})
	}
	return rows, nil
}
