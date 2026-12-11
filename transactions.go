package sokv

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
)

// ErrCommitUnknown means a durability barrier failed after the commit record was
// submitted. Reopen/recover before deciding whether application work may be retried.
var ErrCommitUnknown = errors.New("sokv: commit outcome unknown; reopen and recover")

// ConcurrencyMode selects when a writable transaction protects its keys.
// Both modes retain the Begin snapshot and read their own uncommitted writes.
type ConcurrencyMode uint8

const (
	// Pessimistic locks Put/Delete/GetForUpdate keys until the transaction ends.
	Pessimistic ConcurrencyMode = iota
	// Optimistic buffers writes privately and validates written/GetForUpdate keys
	// at Commit. Ordinary Get/Scan calls do not register dependencies.
	Optimistic
)

// TransactionOptions controls transaction access and conflict handling.
// The zero value starts a writable pessimistic transaction.
type TransactionOptions struct {
	ReadOnly    bool
	Concurrency ConcurrencyMode
}

// Transaction is serialized internally. Multiple distinct transactions execute
// concurrently. A conflict dooms the transaction; Commit rolls it back and closes
// it. Call Close when abandoning a transaction. User code is never retried.
type Transaction struct {
	mu               sync.Mutex
	db               *DB
	id, last         uint64
	ctx              context.Context
	snapshot, epoch  uint64
	readOnly, closed bool
	doomed           error
	concurrency      ConcurrencyMode
	pending          map[recordKey]pendingWrite
	protected        map[recordKey]struct{}
	bucketLocks      map[uint64]bucketGuard
	deletedTrees     map[uint64]bool
	// commitHook is a test seam installed before the transaction is used.
	commitHook func(string)
}

func (tx *Transaction) check() error {
	if tx.closed {
		return ErrTxClosed
	}
	if tx.doomed != nil {
		return tx.doomed
	}
	if e := tx.ctx.Err(); e != nil {
		return e
	}
	tx.db.stateMu.Lock()
	defer tx.db.stateMu.Unlock()
	return tx.db.fatal
}
func (tx *Transaction) lock(key recordKey) error {
	e := tx.db.locks.acquire(tx.ctx, tx.id, key)
	if e != nil {
		tx.doomed = e
	}
	return e
}
func validKey(key []byte) error {
	if len(key) == 0 || len(key) > MaxKeySize {
		return ErrInvalidKey
	}
	return nil
}

func (tx *Transaction) Get(key []byte) ([]byte, bool, error) {
	return tx.getValue(nil, key, false)
}

// GetForUpdate protects a point-read dependency, including an absent key.
// Pessimistic transactions lock and validate now; optimistic transactions register
// the key for Commit validation. This method requires a writable transaction.
func (tx *Transaction) GetForUpdate(key []byte) ([]byte, bool, error) {
	return tx.getValue(nil, key, true)
}

func (tx *Transaction) getValue(bucket *Bucket, key []byte, protect bool) ([]byte, bool, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.check(); err != nil {
		return nil, false, err
	}
	if protect && tx.readOnly {
		return nil, false, ErrReadOnly
	}
	if err := validKey(key); err != nil {
		return nil, false, err
	}
	tree, err := tx.bucketTree(bucket)
	if err != nil {
		return nil, false, err
	}
	var value treeEntry
	if protect {
		if err := tx.guardBucket(bucket, bucketShared); err != nil {
			return nil, false, err
		}
		k := recordKey{tree.meta, string(key)}
		if tx.concurrency == Optimistic {
			if tx.protected == nil {
				tx.protected = make(map[recordKey]struct{})
			}
			tx.protected[k] = struct{}{}
		} else {
			if err := tx.lock(k); err != nil {
				return nil, false, err
			}
			if err := tx.check(); err != nil {
				return nil, false, err
			}
			head, err := tx.validatedHead(tree, key)
			if err != nil {
				return nil, false, tx.fail(err)
			}
			value, err = tx.visible(head, tx.snapshot)
			return value.ordinary(err)
		}
	}
	value, err = tx.readEntry(tree, key, tx.snapshot)
	return value.ordinary(err)
}

type entryKind uint8

const (
	entryValue entryKind = iota
	entryBucket
	entryMissing
)

type treeEntry struct {
	data []byte
	kind entryKind
}

func (e treeEntry) ordinary(err error) ([]byte, bool, error) {
	if err != nil {
		return nil, false, err
	}
	if e.kind == entryBucket {
		return nil, false, ErrIncompatibleValue
	}
	return e.data, e.kind == entryValue, nil
}

// readEntry is called with tx.mu held. Returned bytes never alias private writes.
func (tx *Transaction) readEntry(tree *blinkTree, key []byte, snapshot uint64) (treeEntry, error) {
	if write, ok := tx.pending[recordKey{tree.meta, string(key)}]; ok {
		if write.deleted {
			return treeEntry{kind: entryMissing}, nil
		}
		return treeEntry{data: bytes.Clone(write.value), kind: write.kind}, nil
	}
	head, err := tree.head(key)
	if err != nil {
		return treeEntry{}, err
	}
	return tx.visible(head, snapshot)
}
func (tx *Transaction) visible(head, snapshot uint64) (treeEntry, error) {
	seen := make(map[uint64]bool)
	for head != 0 {
		if seen[head] {
			return treeEntry{}, fmt.Errorf("%w: version chain cycle at %d", ErrCorrupt, head)
		}
		seen[head] = true
		p, e := tx.db.tree.loadVersion(head)
		if e != nil {
			return treeEntry{}, e
		}
		creator := binary.LittleEndian.Uint64(p.payload)
		previous := binary.LittleEndian.Uint64(p.payload[8:])
		state := tx.db.status(creator)
		if p.payload[25] == 1 || creator == tx.id || (state.State == "committed" && state.Commit <= snapshot) {
			if p.payload[24] != 0 {
				return treeEntry{kind: entryMissing}, nil
			}
			total := binary.LittleEndian.Uint64(p.payload[16:])
			if total > MaxValueSize {
				return treeEntry{}, fmt.Errorf("%w: version %d value length %d", ErrCorrupt, head, total)
			}
			result := bytes.Clone(p.payload[32:])
			next := p.right
			for next != 0 {
				if seen[next<<versionSlotBits] {
					return treeEntry{}, ErrCorrupt
				}
				seen[next<<versionSlotBits] = true
				part, e := tx.db.tree.loadPage(next)
				if e != nil {
					return treeEntry{}, e
				}
				if part.kind != pageOverflow || len(part.payload) < 32 || binary.LittleEndian.Uint64(part.payload) != creator {
					return treeEntry{}, ErrCorrupt
				}
				result = append(result, part.payload[32:]...)
				if uint64(len(result)) > total {
					return treeEntry{}, ErrCorrupt
				}
				next = part.right
			}
			if uint64(len(result)) != total {
				return treeEntry{}, fmt.Errorf("%w: version %d decoded %d expected %d", ErrCorrupt, head, len(result), total)
			}
			return treeEntry{data: result, kind: entryKind(p.payload[26])}, nil
		}
		head = previous
	}
	return treeEntry{kind: entryMissing}, nil
}
func (tx *Transaction) Put(key, value []byte) (bool, error) {
	_, found, err := tx.writeValue(nil, key, value, false)
	return found, err
}

func (tx *Transaction) Delete(key []byte) ([]byte, bool, error) {
	return tx.writeValue(nil, key, nil, true)
}

func (tx *Transaction) writeValue(bucket *Bucket, key, value []byte, deleted bool) ([]byte, bool, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	tree, err := tx.writableTree(bucket, key)
	if err != nil {
		return nil, false, err
	}
	if len(value) > MaxValueSize {
		return nil, false, errors.New("sokv: value exceeds 64 MiB")
	}
	old, err := tx.writeEntry(tree, key, pendingWrite{value: value, kind: entryValue, deleted: deleted})
	return old.ordinary(err)
}

func (tx *Transaction) writableTree(bucket *Bucket, key []byte) (*blinkTree, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	if tx.readOnly {
		return nil, ErrReadOnly
	}
	if err := validKey(key); err != nil {
		return nil, err
	}
	tree, err := tx.bucketTree(bucket)
	if err != nil {
		return nil, err
	}
	if err := tx.guardBucket(bucket, bucketShared); err != nil {
		return nil, err
	}
	return tree, nil
}

func (tx *Transaction) writeEntry(tree *blinkTree, key []byte, write pendingWrite) (treeEntry, error) {
	k := recordKey{tree.meta, string(key)}
	if tx.concurrency == Optimistic {
		old, err := tx.readEntry(tree, key, tx.snapshot)
		if err != nil {
			return treeEntry{}, tx.fail(err)
		}
		if old.kind != entryMissing && old.kind != write.kind {
			return treeEntry{}, ErrIncompatibleValue
		}
		if tx.pending == nil {
			tx.pending = make(map[recordKey]pendingWrite)
		}
		write.value = bytes.Clone(write.value)
		tx.pending[k] = write
		return old, nil
	}
	if err := tx.lock(k); err != nil {
		return treeEntry{}, err
	}
	return tx.apply(tree, key, write, true)
}

// apply materializes one update while its key lock is held. The operation-sized
// checkpoint barrier allows checkpoints between updates of a large Commit.
func (tx *Transaction) apply(tree *blinkTree, key []byte, write pendingWrite, checkKind bool) (treeEntry, error) {
	tx.db.checkpointMu.RLock()
	defer tx.db.checkpointMu.RUnlock()
	if err := tx.check(); err != nil {
		return treeEntry{}, err
	}
	head, err := tx.validatedHead(tree, key)
	if err != nil {
		return treeEntry{}, tx.fail(err)
	}
	old, err := tx.visible(head, tx.snapshot)
	if err != nil {
		return treeEntry{}, tx.fail(err)
	}
	if checkKind && old.kind != entryMissing && old.kind != write.kind {
		return treeEntry{}, ErrIncompatibleValue
	}
	if write.deleted && old.kind == entryMissing {
		return old, nil
	}
	if err := tx.startLog(); err != nil {
		return treeEntry{}, err
	}
	next, err := tree.writeVersion(tx.id, head, write.value, write.kind, write.deleted)
	if err != nil {
		return treeEntry{}, tx.fail(err)
	}
	lsn, _, err := tree.change(key, next, logRecord{Kind: logUpdate, Tx: tx.id, Prev: tx.last})
	if err != nil {
		return treeEntry{}, tx.fail(err)
	}
	tx.last = lsn
	tx.db.setLast(tx.id, lsn)
	return old, nil
}

// validatedHead requires the key lock. A transaction's registered Begin snapshot
// prevents vacuum from removing/freeze-marking a newer committed version, even
// when the key was inserted and deleted again before validation.
func (tx *Transaction) validatedHead(tree *blinkTree, key []byte) (uint64, error) {
	head, err := tree.head(key)
	if err != nil {
		return 0, err
	}
	if head != 0 {
		p, err := tree.loadVersion(head)
		if err != nil {
			return 0, err
		}
		creator := binary.LittleEndian.Uint64(p.payload)
		state := tx.db.status(creator)
		if creator != tx.id && p.payload[25] != 1 && state.State == "committed" && state.Commit > tx.snapshot {
			return 0, ErrConflict
		}
	}
	return head, nil
}
func (tx *Transaction) fail(err error) error {
	tx.doomed = err
	if !errors.Is(err, ErrBufferFull) && !errors.Is(err, ErrConflict) {
		tx.db.poison(err)
	}
	return err
}

type KeyValue struct{ Key, Value []byte }

// Scan returns the Begin snapshot plus own writes in [start,end). nil end is unbounded.
func (tx *Transaction) Scan(start, end []byte) ([]KeyValue, error) {
	return tx.scanValues(nil, start, end, entryValue)
}

func (tx *Transaction) scanValues(bucket *Bucket, start, end []byte, kind entryKind) ([]KeyValue, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.check(); err != nil {
		return nil, err
	}
	if len(start) > MaxKeySize || len(end) > MaxKeySize {
		return nil, ErrInvalidKey
	}
	tree, err := tx.bucketTree(bucket)
	if err != nil {
		return nil, err
	}
	heads, err := tree.scan(start, end)
	if err != nil {
		return nil, err
	}
	out := make([]KeyValue, 0, len(heads))
	for _, h := range heads {
		value, err := tx.visible(h.head, tx.snapshot)
		if err != nil {
			return nil, err
		}
		if value.kind == kind {
			out = append(out, KeyValue{h.key, value.data})
		}
	}
	return tx.overlay(tree.meta, out, start, end, kind), nil
}

// startLog is called with tx.mu and the operation checkpoint barrier held,
// after validation and before writing any version carrying this transaction ID.
// Publishing First under the same barrier prevents WAL recycling from losing
// the beginning of the undo chain. Unmodified transactions need no such chain.
func (tx *Transaction) startLog() error {
	if tx.last != 0 {
		return nil
	}
	lsn, err := tx.db.wal.add(logRecord{Kind: logBegin, Tx: tx.id})
	if err != nil {
		return tx.fail(err)
	}
	tx.last = lsn
	tx.db.setLast(tx.id, lsn)
	tx.db.wal.writers.Add(1)
	return nil
}

func (tx *Transaction) Commit() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxClosed
	}
	if e := tx.check(); e != nil {
		return errors.Join(e, tx.rollback())
	}
	if tx.readOnly {
		tx.finish("committed", 0)
		return nil
	}
	if tx.concurrency == Optimistic {
		if err := tx.prepareOptimistic(); err != nil {
			return errors.Join(err, tx.rollback())
		}
	}
	if tx.last == 0 {
		tx.finish("committed", 0)
		return nil
	}
	tx.db.checkpointMu.RLock()
	if e := tx.check(); e != nil {
		tx.db.checkpointMu.RUnlock()
		return errors.Join(e, tx.rollback())
	}
	defer tx.db.checkpointMu.RUnlock()
	if !tx.readOnly {
		lsn, e := tx.db.wal.add(logRecord{Kind: logCommit, Tx: tx.id, Prev: tx.last})
		if e != nil {
			tx.db.poison(e)
			tx.finish("aborted", 0)
			return e
		}
		tx.last = lsn
		if e = tx.db.wal.flush(lsn); e != nil {
			tx.db.poison(e)
			tx.finish("uncertain", 0)
			return errors.Join(ErrCommitUnknown, e)
		} // failure outcome can be indeterminate
	}
	tx.finish("committed", 0)
	return nil
}
func (tx *Transaction) finish(state string, stamp uint64) {
	tx.db.stateMu.Lock()
	if state == "committed" && !tx.readOnly && tx.last != 0 {
		tx.db.clock++
		stamp = tx.db.clock
		// Publish before the new snapshot clock becomes observable and before
		// releasing guards. Keeping this under stateMu also orders concurrent stamps.
		for _, guard := range tx.bucketLocks {
			guard.tree.lastWrite.Store(stamp)
			if guard.mode == bucketExclusive {
				guard.tree.lastExclusive.Store(stamp)
			}
		}
	}
	if tx.readOnly || tx.last == 0 {
		delete(tx.db.states, tx.id)
	} else {
		tx.db.states[tx.id] = txState{State: state, Last: tx.last, Commit: stamp}
	}
	delete(tx.db.readers, tx.epoch)
	tx.db.stateMu.Unlock()
	if !tx.readOnly && tx.last != 0 {
		tx.db.wal.writers.Add(-1)
	}
	tx.closed = true
	tx.pending = nil
	tx.protected = nil
	tx.deletedTrees = nil
	if !tx.readOnly {
		tx.releaseBucketLocks()
		tx.db.locks.release(tx.id)
	}
	tx.db.active.Done()
}
func (tx *Transaction) Rollback() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxClosed
	}
	return tx.rollback()
}
func (tx *Transaction) rollback() error {
	if tx.readOnly || tx.last == 0 {
		tx.finish("aborted", 0)
		return nil
	}
	tx.db.checkpointMu.RLock()
	defer tx.db.checkpointMu.RUnlock()
	// A failed bank publication may already be durable. Only restart can choose
	// the authoritative WAL; never append rollback/commit records to either bank.
	tx.db.stateMu.Lock()
	fatal := tx.db.fatal
	tx.db.stateMu.Unlock()
	if fatal != nil {
		tx.finish("aborted", 0)
		return fatal
	}
	var retired []uint64
	undo := tx.last
	abort, e := tx.db.wal.add(logRecord{Kind: logAbort, Tx: tx.id, Prev: tx.last})
	if e != nil {
		tx.finish("aborted", 0)
		tx.db.poison(e)
		return e
	}
	tx.last = abort
	for undo != 0 {
		r, err := tx.db.wal.record(undo)
		if err != nil {
			e = err
			break
		}
		if r.Kind == logCLR {
			undo = r.UndoNext
			continue
		}
		if r.Kind == logUpdate {
			pages, err := tx.db.versionPages(r.After, false)
			if err != nil {
				e = err
				break
			}
			retired = append(retired, pages...)
			tree, err := tx.db.treeFor(r.Tree)
			if err != nil {
				e = err
				break
			}
			clr, _, err := tree.change(r.Key, r.Before, logRecord{Kind: logCLR, Tx: tx.id, Prev: tx.last, UndoNext: r.Prev})
			if err != nil {
				e = err
				break
			}
			tx.last = clr
		}
		undo = r.Prev
	}
	if e == nil {
		tx.last, e = tx.db.wal.add(logRecord{Kind: logEnd, Tx: tx.id, Prev: tx.last})
	}
	if e == nil {
		e = tx.db.wal.flush(tx.last)
	}
	if e != nil {
		tx.db.poison(e)
	}
	if e == nil {
		tx.db.retire(retired)
	}
	tx.finish("aborted", 0)
	return e
}
func (tx *Transaction) Close() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return nil
	}
	return tx.rollback()
}
