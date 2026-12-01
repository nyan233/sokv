package sokv

import (
	"bytes"
	"maps"
	"slices"
)

type pendingWrite struct {
	value   []byte
	deleted bool
}

// overlay merges the sorted snapshot with private writes. It also includes keys
// absent from the shared tree; all returned bytes belong to the caller.
func (tx *Transaction) overlay(rows []KeyValue, start, end []byte) []KeyValue {
	if len(tx.pending) == 0 {
		return rows
	}
	out := make([]KeyValue, 0, len(rows))
	i := 0
	for _, key := range slices.Sorted(maps.Keys(tx.pending)) {
		k := []byte(key)
		if bytes.Compare(k, start) < 0 || (end != nil && bytes.Compare(k, end) >= 0) {
			continue
		}
		for i < len(rows) && bytes.Compare(rows[i].Key, k) < 0 {
			out = append(out, rows[i])
			i++
		}
		if i < len(rows) && bytes.Equal(rows[i].Key, k) {
			i++
		}
		if write := tx.pending[key]; !write.deleted {
			out = append(out, KeyValue{k, bytes.Clone(write.value)})
		}
	}
	return append(out, rows[i:]...)
}

// prepareOptimistic runs with tx.mu held. All protected/written keys are locked
// before validation and remain locked through durable commit or completed undo.
// The shared lock manager coordinates both modes and vacuum, closing the race
// between checking a dependency and publishing the transaction's commit clock.
func (tx *Transaction) prepareOptimistic() error {
	keys := make(map[string]struct{}, len(tx.protected)+len(tx.pending))
	maps.Copy(keys, tx.protected)
	for key := range tx.pending {
		keys[key] = struct{}{}
	}
	ordered := slices.Sorted(maps.Keys(keys))
	for _, key := range ordered {
		if err := tx.lock([]byte(key)); err != nil {
			return err
		}
	}
	for _, key := range ordered {
		if err := tx.check(); err != nil {
			return err
		}
		if _, err := tx.validatedHead([]byte(key)); err != nil {
			return tx.fail(err)
		}
	}
	if tx.commitHook != nil {
		tx.commitHook("validated")
	}
	if len(tx.pending) == 0 {
		return tx.check()
	}
	if err := tx.startLog(); err != nil {
		return err
	}
	for _, key := range ordered {
		write, ok := tx.pending[key]
		if !ok {
			continue
		}
		if _, _, err := tx.apply([]byte(key), write.value, write.deleted); err != nil {
			return err
		}
		if tx.commitHook != nil {
			tx.commitHook("applied")
		}
	}
	return nil
}

// A private write set has nothing to undo and need not pin WAL. Start the ARIES
// chain only after validation, before any shared version can be materialized.
func (tx *Transaction) startLog() error {
	tx.db.checkpointMu.RLock()
	defer tx.db.checkpointMu.RUnlock()
	if err := tx.check(); err != nil {
		return err
	}
	lsn, err := tx.db.wal.add(logRecord{Kind: logBegin, Tx: tx.id})
	if err != nil {
		return tx.fail(err)
	}
	tx.last = lsn
	tx.db.setLast(tx.id, lsn)
	return nil
}
