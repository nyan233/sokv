package sql

import (
	"bytes"
	"database/sql/driver"
	"fmt"
	"slices"

	"github.com/nyan233/sokv"
)

// Protect all candidate unique keys before choosing the existing row. Conflicts
// with newer committed versions propagate as ErrConflict under snapshot isolation.
func conflictingRow(table *sokv.Bucket, s *schema, indexes []secondaryIndex, key []byte, values []driver.Value, ignore bool) (storedRow, error) {
	var conflict []byte
	if _, found, err := table.GetForUpdate(key); err != nil {
		return storedRow{}, err
	} else if found {
		conflict = key
	}
	for _, index := range indexes {
		if !index.unique {
			continue
		}
		candidate, distinct, err := index.key(key, values)
		if err != nil {
			return storedRow{}, err
		}
		if !distinct {
			continue
		}
		primary, found, err := index.bucket.GetForUpdate(candidate)
		if err != nil {
			return storedRow{}, err
		}
		if !found {
			continue
		}
		if conflict != nil && !bytes.Equal(conflict, primary) && !ignore {
			return storedRow{}, fmt.Errorf("%w: UPSERT conflicts with different rows", ErrConstraint)
		}
		conflict = primary
	}
	if conflict == nil {
		return storedRow{}, nil
	}
	data, found, err := table.GetForUpdate(conflict)
	if err != nil {
		return storedRow{}, err
	}
	if !found {
		return storedRow{}, fmt.Errorf("%w: dangling unique index", sokv.ErrCorrupt)
	}
	return decodeStoredRow(s, conflict, data)
}

func upsertRow(table *sokv.Bucket, s *schema, indexes []secondaryIndex, previous storedRow, incoming []driver.Value, assignments []assignment, args []driver.Value) ([]driver.Value, error) {
	updated := slices.Clone(previous.values)
	for _, a := range assignments {
		i, err := s.index(a.name)
		if err != nil {
			return nil, err
		}
		updated[i], err = (evaluation{schema: s, row: previous.values, args: args, inserted: incoming}).eval(a.expr)
		if err != nil {
			return nil, err
		}
	}
	data, err := encodeRow(s, updated)
	if err != nil {
		return nil, err
	}
	key, err := rowKey(updated[s.Primary])
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(key, previous.key) {
		if _, found, err := table.GetForUpdate(key); err != nil {
			return nil, err
		} else if found {
			return nil, fmt.Errorf("%w: duplicate primary key", ErrConstraint)
		}
		if _, _, err = table.Delete(previous.key); err != nil {
			return nil, err
		}
	}
	if err = changeIndexes(indexes, previous, storedRow{key, updated}); err != nil {
		return nil, err
	}
	if _, err = table.Put(key, data); err != nil {
		return nil, err
	}
	return updated, nil
}
