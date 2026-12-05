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

type bucketGuard struct {
	mode bucketLock
	tree *blinkTree
}

// Protect shares a transaction-scoped guard with other writers. It rejects
// exclusive changes committed since Begin (for example a schema change), and any
// active exclusive guard. Ordinary Get/Scan readers never acquire these guards.
// Guards are immediate even in optimistic transactions; a conflict dooms the tx.
func (b *Bucket) Protect() error { return b.protect(bucketShared) }

// ProtectExclusive excludes all other writers in this bucket and descendants
// until transaction end. It rejects writers committed since Begin, so a protected
// snapshot scan can safely build an index. Snapshot readers continue unchanged.
// Concurrent writers/upgrades return ErrConflict rather than waiting or retrying.
func (b *Bucket) ProtectExclusive() error { return b.protect(bucketExclusive) }

func (b *Bucket) protect(mode bucketLock) error {
	tx := b.tx
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.check(); err != nil {
		return err
	}
	if tx.readOnly {
		return ErrReadOnly
	}
	if _, err := tx.bucketTree(b); err != nil {
		return err
	}
	return tx.guardBucket(b, mode)
}

// Writers pin their bucket's lifetime and its ancestors until transaction end.
// Readers use MVCC. A drop conflicts with other writers anywhere below it.
func (tx *Transaction) guardBucket(b *Bucket, mode bucketLock) error {
	if b == nil || tx.bucketLocks[b.tree.meta].mode >= mode {
		return nil
	}
	var path []*Bucket
	for parent := b; parent != nil && tx.bucketLocks[parent.tree.meta].mode < bucketShared; parent = parent.parent {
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
		if !tx.acquireBucket(child.tree, lock) {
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

func (tx *Transaction) acquireBucket(tree *blinkTree, mode bucketLock) bool {
	db := tx.db
	db.bucketsMu.Lock()
	defer db.bucketsMu.Unlock()
	if tree.lastExclusive.Load() > tx.snapshot || (mode == bucketExclusive && tree.lastWrite.Load() > tx.snapshot) {
		return false
	}
	id := tree.meta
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
		tx.bucketLocks = make(map[uint64]bucketGuard)
	}
	tx.bucketLocks[id] = bucketGuard{mode: mode, tree: tree}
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
		if lock.mode == bucketExclusive {
			state.dropping = 0
		}
		delete(state.writers, tx.id)
		if len(state.writers) == 0 {
			delete(db.bucketWriters, id)
		}
	}
	tx.bucketLocks = nil
}
