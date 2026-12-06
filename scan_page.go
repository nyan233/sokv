package sokv

import "bytes"

// ScanPage reads at most limit values from [start,end) in the transaction's
// snapshot, including its own writes. Pass next as the next call's start; nil
// next means completion. A page can be empty with non-nil next when its physical
// keys have no visible values. Limit must be in 1..65536. Scans are not range locks.
func (b *Bucket) ScanPage(start, end []byte, limit int) (rows []KeyValue, next []byte, err error) {
	tx := b.tx
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err = tx.check(); err != nil {
		return nil, nil, err
	}
	if limit < 1 || limit > 65536 || len(start) > MaxKeySize || len(end) > MaxKeySize {
		return nil, nil, ErrInvalidKey
	}
	tree, err := tx.bucketTree(b)
	if err != nil {
		return nil, nil, err
	}
	heads, err := tree.scanLimit(start, end, limit+1)
	if err != nil {
		return nil, nil, err
	}
	upper := end
	if len(heads) > limit {
		next = bytes.Clone(heads[limit].key)
		upper = next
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
	rows = tx.overlay(tree.meta, rows, start, upper, entryValue)
	if len(rows) > limit {
		next = bytes.Clone(rows[limit].Key)
		rows = rows[:limit]
	}
	return rows, next, nil
}
