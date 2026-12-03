package sokv

import (
	"bytes"
	"cmp"
	"maps"
	"slices"
)

type pendingWrite struct {
	value   []byte
	kind    entryKind
	deleted bool
}

// overlay merges the sorted snapshot with private writes. It also includes keys
// absent from the shared tree; all returned bytes belong to the caller.
func (tx *Transaction) overlay(tree uint64, rows []KeyValue, start, end []byte, kind entryKind) []KeyValue {
	if len(tx.pending) == 0 {
		return rows
	}
	out := make([]KeyValue, 0, len(rows))
	i := 0
	var keys []string
	for key := range tx.pending {
		if key.tree == tree {
			keys = append(keys, key.key)
		}
	}
	slices.Sort(keys)
	for _, key := range keys {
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
		if write := tx.pending[recordKey{tree, key}]; !write.deleted && write.kind == kind {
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
	keys := make(map[recordKey]struct{}, len(tx.protected)+len(tx.pending))
	maps.Copy(keys, tx.protected)
	for key := range tx.pending {
		keys[key] = struct{}{}
	}
	ordered := slices.SortedFunc(maps.Keys(keys), func(a, b recordKey) int {
		if order := cmp.Compare(a.tree, b.tree); order != 0 {
			return order
		}
		return cmp.Compare(a.key, b.key)
	})
	for _, key := range ordered {
		if err := tx.lock(key); err != nil {
			return err
		}
	}
	for _, key := range ordered {
		if err := tx.check(); err != nil {
			return err
		}
		tree, err := tx.db.treeFor(key.tree)
		if err != nil {
			return tx.fail(err)
		}
		if _, err := tx.validatedHead(tree, []byte(key.key)); err != nil {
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
		tree, err := tx.db.treeFor(key.tree)
		if err != nil {
			return tx.fail(err)
		}
		if _, err := tx.apply(tree, []byte(key.key), write, false); err != nil {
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
