package sokv

import (
	"bytes"
	"slices"
)

// ScanPage reads at most limit values from [start,end) in the transaction's
// snapshot, including its own writes. Pass next as the next call's start; nil
// next means completion. A page can be empty with non-nil next when its physical
// keys have no visible values. Limit must be in 1..65536. Scans are not range locks.
func (b *Bucket) ScanPage(start, end []byte, limit int) (rows []KeyValue, next []byte, err error) {
	return b.tx.scanPage(b, start, end, limit, false)
}

// ScanPage reads a page of ordinary values from the root tree; see Bucket.ScanPage.
func (tx *Transaction) ScanPage(start, end []byte, limit int) ([]KeyValue, []byte, error) {
	return tx.scanPage(nil, start, end, limit, false)
}

// ScanPageReverse reads at most limit values from [start,end) in descending key
// order. Pass next as the next call's end (exclusive); nil next means completion.
// Like ScanPage, a page can be empty with non-nil next, includes own writes, and
// does not acquire range locks. nil end starts at the largest key.
func (b *Bucket) ScanPageReverse(start, end []byte, limit int) ([]KeyValue, []byte, error) {
	return b.tx.scanPage(b, start, end, limit, true)
}

// ScanPageReverse is the descending root-tree counterpart of Bucket.ScanPageReverse.
func (tx *Transaction) ScanPageReverse(start, end []byte, limit int) ([]KeyValue, []byte, error) {
	return tx.scanPage(nil, start, end, limit, true)
}

func (tx *Transaction) scanPage(bucket *Bucket, start, end []byte, limit int, reverse bool) (rows []KeyValue, next []byte, err error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err = tx.check(); err != nil {
		return nil, nil, err
	}
	if limit < 1 || limit > 65536 || len(start) > MaxKeySize || len(end) > MaxKeySize {
		return nil, nil, ErrInvalidKey
	}
	tree, err := tx.bucketTree(bucket)
	if err != nil {
		return nil, nil, err
	}
	if end != nil && bytes.Compare(start, end) >= 0 {
		return nil, nil, nil
	}
	var heads []keyHead
	if reverse {
		heads, err = tree.scanReverseLimit(start, end, limit+1)
	} else {
		heads, err = tree.scanLimit(start, end, limit+1)
	}
	if err != nil {
		return nil, nil, err
	}
	lower, upper := start, end
	if len(heads) > limit {
		if reverse {
			// The last consumed key becomes the next exclusive upper bound.
			next = bytes.Clone(heads[limit-1].key)
			lower = next
		} else {
			next = bytes.Clone(heads[limit].key)
			upper = next
		}
		heads = heads[:limit]
	}
	rows = make([]KeyValue, 0, len(heads))
	for _, head := range heads {
		if err = tx.check(); err != nil {
			return nil, nil, err
		}
		value, e := tx.visible(head.head, tx.snapshot)
		if e != nil {
			return nil, nil, e
		}
		if value.kind == entryValue {
			rows = append(rows, KeyValue{head.key, value.data})
		}
	}
	if reverse {
		slices.Reverse(rows)
	}
	rows = tx.overlay(tree.meta, rows, lower, upper, entryValue)
	if reverse {
		slices.Reverse(rows)
	}
	if len(rows) > limit {
		if reverse {
			next = bytes.Clone(rows[limit-1].Key)
		} else {
			next = bytes.Clone(rows[limit].Key)
		}
		rows = rows[:limit]
	}
	return rows, next, nil
}
