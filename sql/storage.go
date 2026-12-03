package sql

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/binary"
	"encoding/json"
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
	ErrTxAborted      = errors.New("sokv/sql: transaction aborted; rollback required")
)

const namespace = "\x00sokv.sql/v1/"

type column struct {
	Name    string
	Kind    string
	NotNull bool
	Default json.RawMessage `json:",omitempty"`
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
		_, ok = value.([]byte)
	}
	if !ok {
		return nil, fmt.Errorf("%w: %s expects %s, got %T", ErrConstraint, c.Name, c.Kind, value)
	}
	return value, nil
}

func decodeValue(c column, raw json.RawMessage) (driver.Value, error) {
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return normalize(c, nil)
	}
	var value driver.Value
	var err error
	switch c.Kind {
	case "INTEGER":
		var v int64
		err = json.Unmarshal(raw, &v)
		value = v
	case "REAL":
		var v float64
		err = json.Unmarshal(raw, &v)
		value = v
	case "BOOLEAN":
		var v bool
		err = json.Unmarshal(raw, &v)
		value = v
	case "TEXT":
		var v string
		err = json.Unmarshal(raw, &v)
		value = v
	case "BLOB":
		var v []byte
		err = json.Unmarshal(raw, &v)
		value = v
	default:
		return nil, fmt.Errorf("unknown type %q", c.Kind)
	}
	if err != nil {
		return nil, err
	}
	return normalize(c, value)
}

func decodeSchema(data []byte) (*schema, error) {
	var s schema
	if err := json.Unmarshal(data, &s); err != nil {
		return nil, fmt.Errorf("%w: SQL catalog: %v", sokv.ErrCorrupt, err)
	}
	bad := func() (*schema, error) { return nil, fmt.Errorf("%w: invalid SQL schema", sokv.ErrCorrupt) }
	if s.Version != 1 || len(s.Columns) == 0 || len(s.Columns) > 256 || s.Primary < 0 || s.Primary >= len(s.Columns) {
		return bad()
	}
	seen := make(map[string]bool)
	for _, c := range s.Columns {
		if !validName(c.Name) || seen[c.Name] {
			return bad()
		}
		seen[c.Name] = true
		switch c.Kind {
		case "INTEGER", "REAL", "BOOLEAN", "TEXT", "BLOB":
		default:
			return bad()
		}
		if c.Default != nil {
			if _, err := decodeValue(c, c.Default); err != nil {
				return bad()
			}
		}
	}
	pk := s.Columns[s.Primary]
	if !pk.NotNull || pk.Kind != "INTEGER" && pk.Kind != "TEXT" {
		return bad()
	}
	return &s, nil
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

func encodeRow(s *schema, values []driver.Value) ([]byte, error) {
	for i, c := range s.Columns {
		v, err := normalize(c, values[i])
		if err != nil {
			return nil, err
		}
		values[i] = v
	}
	data, err := json.Marshal(values)
	if err != nil {
		return nil, err
	}
	if len(data) > sokv.MaxValueSize {
		return nil, fmt.Errorf("%w: encoded row exceeds %d bytes", ErrConstraint, sokv.MaxValueSize)
	}
	return data, nil
}

func decodeRow(s *schema, data []byte) ([]driver.Value, error) {
	var raw []json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil || len(raw) != len(s.Columns) {
		return nil, fmt.Errorf("%w: invalid SQL row", sokv.ErrCorrupt)
	}
	row := make([]driver.Value, len(raw))
	for i := range raw {
		v, err := decodeValue(s.Columns[i], raw[i])
		if err != nil {
			return nil, fmt.Errorf("%w: SQL column %s: %v", sokv.ErrCorrupt, s.Columns[i].Name, err)
		}
		row[i] = v
	}
	return row, nil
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
