// Package bindings supplies comparable single-record bindings for go-ycsb.
package bindings

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync/atomic"

	"github.com/magiconair/properties"
	"github.com/pingcap/go-ycsb/pkg/ycsb"
)

var ErrNotFound = errors.New("record not found")

type store interface {
	get(context.Context, []byte) ([]byte, error)
	mutate(context.Context, []byte, func([]byte) ([]byte, error)) error
	scan(context.Context, []byte, []byte, int) ([][]byte, error)
	close() error
}

type DB struct {
	store   store
	Retries atomic.Uint64
}

var _ ycsb.DB = (*DB)(nil)

// Open uses durable writes for every engine. No adapter deletes a database or
// suppresses errors; the engines retain their normal internal file reclamation.
func Open(name string, p *properties.Properties) (*DB, error) {
	d := &DB{}
	var err error
	switch name {
	case "sokv":
		d.store, err = openSOKV(p, &d.Retries)
	case "bbolt":
		d.store, err = openBolt(p)
	case "badger":
		d.store, err = openBadger(p, &d.Retries)
	case "pebble":
		d.store, err = openPebble(p)
	default:
		return nil, fmt.Errorf("unknown embedded KV %q", name)
	}
	if err != nil {
		return nil, err
	}
	return d, nil
}
func (d *DB) Close() error                                             { return d.store.close() }
func (d *DB) InitThread(ctx context.Context, _, _ int) context.Context { return ctx }
func (d *DB) CleanupThread(context.Context)                            {}

// A length-prefixed table namespace prevents table/key concatenation collisions.
func recordKey(table, key string) []byte {
	b := binary.BigEndian.AppendUint32(nil, uint32(len(table)))
	b = append(b, table...)
	return append(b, key...)
}
func prefixEnd(prefix []byte) []byte {
	end := bytes.Clone(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] != 255 {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

// Canonical binary rows give every engine identical keys and value bytes.
func encodeRow(fields map[string][]byte) []byte {
	out := binary.AppendUvarint(nil, uint64(len(fields)))
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		out = binary.AppendUvarint(out, uint64(len(name)))
		out = append(out, name...)
		value := fields[name]
		out = binary.AppendUvarint(out, uint64(len(value)))
		out = append(out, value...)
	}
	return out
}
func decodeRow(data []byte, fields []string) (map[string][]byte, error) {
	n, k := binary.Uvarint(data)
	if k <= 0 || n > uint64(len(data)) {
		return nil, errors.New("invalid row header")
	}
	data = data[k:]
	out := make(map[string][]byte)
	take := func() ([]byte, error) {
		size, k := binary.Uvarint(data)
		if k <= 0 || size > uint64(len(data)-k) {
			return nil, errors.New("invalid row field")
		}
		value := data[k : k+int(size)]
		data = data[k+int(size):]
		return value, nil
	}
	for range n {
		key, err := take()
		if err != nil {
			return nil, err
		}
		value, err := take()
		if err != nil {
			return nil, err
		}
		name := string(key)
		if len(fields) == 0 || slices.Contains(fields, name) {
			out[name] = bytes.Clone(value)
		}
	}
	if len(data) != 0 {
		return nil, errors.New("trailing row bytes")
	}
	return out, nil
}
func (d *DB) Read(ctx context.Context, table, key string, fields []string) (map[string][]byte, error) {
	data, err := d.store.get(ctx, recordKey(table, key))
	if err != nil {
		return nil, err
	}
	row, err := decodeRow(data, fields)
	if err == nil && len(fields) > 0 && len(row) != len(fields) {
		return nil, errors.New("missing requested field")
	}
	return row, err
}
func (d *DB) Insert(ctx context.Context, table, key string, values map[string][]byte) error {
	data := encodeRow(values)
	return d.store.mutate(ctx, recordKey(table, key), func([]byte) ([]byte, error) { return data, nil })
}
func (d *DB) Update(ctx context.Context, table, key string, values map[string][]byte) error {
	return d.store.mutate(ctx, recordKey(table, key), func(old []byte) ([]byte, error) {
		if old == nil {
			return nil, ErrNotFound
		}
		row, err := decodeRow(old, nil)
		if err != nil {
			return nil, err
		}
		maps.Copy(row, values)
		return encodeRow(row), nil
	})
}
func (d *DB) Delete(ctx context.Context, table, key string) error {
	return d.store.mutate(ctx, recordKey(table, key), func([]byte) ([]byte, error) { return nil, nil })
}
func (d *DB) Scan(ctx context.Context, table, start string, count int, fields []string) ([]map[string][]byte, error) {
	if count < 0 {
		return nil, errors.New("negative scan count")
	}
	if count == 0 {
		return nil, nil
	}
	data, err := d.store.scan(ctx, recordKey(table, start), prefixEnd(recordKey(table, "")), count)
	if err != nil {
		return nil, err
	}
	out := make([]map[string][]byte, 0, len(data))
	for _, value := range data {
		row, err := decodeRow(value, fields)
		if err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, nil
}
