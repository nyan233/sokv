package sokv

import (
	"encoding/binary"
	"slices"
)

type bucketLock uint8

const (
	bucketShared bucketLock = iota + 1
	bucketExclusive
)

type bucketWriters struct {
	writers  map[uint64]struct{}
	dropping uint64
}

// Writers pin their bucket's lifetime and its ancestors until transaction end.
// Readers use MVCC. A drop conflicts with other writers anywhere below it.
func (tx *Transaction) guardBucket(b *Bucket, mode bucketLock) error {
	if b == nil || tx.bucketLocks[b.tree.meta] >= mode {
		return nil
	}
	var path []*Bucket
	for parent := b; parent != nil && tx.bucketLocks[parent.tree.meta] < bucketShared; parent = parent.parent {
		path = append(path, parent)
	}
	if len(path) == 0 {
		path = append(path, b) // upgrade this transaction's shared guard
	}
	for _, child := range slices.Backward(path) {
		lock := bucketShared
		if child == b {
			lock = mode
		}
		if !tx.acquireBucket(child.tree.meta, lock) {
			return tx.fail(ErrConflict)
		}
		parent := tx.db.tree
		if child.parent != nil {
			parent = child.parent.tree
		}
		value, err := tx.readEntry(parent, []byte(child.name), ^uint64(0))
		if err != nil {
			return tx.fail(err)
		}
		if value.kind != entryBucket || binary.LittleEndian.Uint64(value.data) != child.tree.meta {
			return tx.fail(ErrConflict)
		}
	}
	return nil
}

func (tx *Transaction) acquireBucket(id uint64, mode bucketLock) bool {
	db := tx.db
	db.bucketsMu.Lock()
	defer db.bucketsMu.Unlock()
	if db.bucketWriters == nil {
		db.bucketWriters = make(map[uint64]*bucketWriters)
	}
	state := db.bucketWriters[id]
	if state == nil {
		state = &bucketWriters{writers: make(map[uint64]struct{})}
		db.bucketWriters[id] = state
	}
	if state.dropping != 0 && state.dropping != tx.id {
		return false
	}
	if mode == bucketExclusive {
		_, alreadyHeld := state.writers[tx.id]
		if len(state.writers) != 0 && (!alreadyHeld || len(state.writers) != 1) {
			return false
		}
		state.dropping = tx.id
	}
	state.writers[tx.id] = struct{}{}
	if tx.bucketLocks == nil {
		tx.bucketLocks = make(map[uint64]bucketLock)
	}
	tx.bucketLocks[id] = mode
	return true
}

func (tx *Transaction) releaseBucketLocks() {
	if len(tx.bucketLocks) == 0 {
		return
	}
	db := tx.db
	db.bucketsMu.Lock()
	defer db.bucketsMu.Unlock()
	for id, lock := range tx.bucketLocks {
		state := db.bucketWriters[id]
		if lock == bucketExclusive {
			state.dropping = 0
		}
		delete(state.writers, tx.id)
		if len(state.writers) == 0 {
			delete(db.bucketWriters, id)
		}
	}
	tx.bucketLocks = nil
}
