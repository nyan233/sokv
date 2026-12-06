package sql

import (
	"database/sql/driver"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/nyan233/sokv"
)

// Each row in this internal table stores one table's committed high-water mark.
// Its key lock belongs to the user's transaction, just like row/index locks.
const sequenceBucketName = namespace + "sequences"

type sequence struct {
	bucket          *sokv.Bucket
	key             []byte
	value, original int64
}

func createSequence(tx *sokv.Transaction, table string) error {
	bucket, err := tx.Bucket([]byte(sequenceBucketName))
	if err != nil {
		return err
	}
	if bucket == nil {
		bucket, err = tx.CreateBucket([]byte(sequenceBucketName))
		if err != nil {
			return err
		}
	}
	key := []byte(table)
	if _, found, err := bucket.GetForUpdate(key); err != nil {
		return err
	} else if found {
		return fmt.Errorf("%w: unexpected sequence for table %q", sokv.ErrCorrupt, table)
	}
	_, err = bucket.Put(key, binary.LittleEndian.AppendUint64(nil, 0))
	return err
}

func openSequence(tx *sokv.Transaction, table string, s *schema) (*sequence, error) {
	if !s.Columns[s.Primary].AutoIncrement {
		return nil, nil
	}
	bucket, err := tx.Bucket([]byte(sequenceBucketName))
	if err != nil {
		return nil, err
	}
	if bucket == nil {
		return nil, fmt.Errorf("%w: missing SQL sequence table", sokv.ErrCorrupt)
	}
	key := []byte(table)
	data, found, err := bucket.GetForUpdate(key)
	if err != nil {
		return nil, err
	}
	if !found || len(data) != 8 || binary.LittleEndian.Uint64(data) > math.MaxInt64 {
		return nil, fmt.Errorf("%w: invalid sequence for table %q", sokv.ErrCorrupt, table)
	}
	value := int64(binary.LittleEndian.Uint64(data))
	return &sequence{bucket: bucket, key: key, value: value, original: value}, nil
}

// insert generates positive IDs for omitted/NULL/zero values. Explicit integer
// keys can raise, but never lower, the high-water mark within the transaction.
func (s *sequence) insert(value driver.Value) (id int64, generated bool, err error) {
	if value != nil {
		var ok bool
		id, ok = value.(int64)
		if !ok {
			return 0, false, fmt.Errorf("%w: AUTO_INCREMENT expects an INTEGER", ErrConstraint)
		}
	}
	if id == 0 {
		if s.value == math.MaxInt64 {
			return 0, false, fmt.Errorf("%w: AUTO_INCREMENT exhausted", ErrConstraint)
		}
		s.value++
		return s.value, true, nil
	}
	s.value = max(s.value, id)
	return id, false, nil
}

// A statement can generate many IDs while holding one counter key lock. Persist
// its final value once; the surrounding transaction commits or undoes all rows.
func (s *sequence) flush() error {
	if s == nil || s.value == s.original {
		return nil
	}
	_, err := s.bucket.Put(s.key, binary.LittleEndian.AppendUint64(nil, uint64(s.value)))
	return err
}
