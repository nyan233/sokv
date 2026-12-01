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
	pending          map[string]pendingWrite
	protected        map[string]struct{}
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
func (tx *Transaction) lock(key []byte) error {
	e := tx.db.locks.acquire(tx.ctx, tx.id, string(key))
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
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if e := tx.check(); e != nil {
		return nil, false, e
	}
	if e := validKey(key); e != nil {
		return nil, false, e
	}
	return tx.get(key)
}

// GetForUpdate protects a point-read dependency, including an absent key.
// Pessimistic transactions lock and validate now; optimistic transactions register
// the key for Commit validation. Both return the Begin snapshot plus own writes.
// This method requires a writable transaction and does not protect key ranges.
func (tx *Transaction) GetForUpdate(key []byte) ([]byte, bool, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if err := tx.check(); err != nil {
		return nil, false, err
	}
	if tx.readOnly {
		return nil, false, ErrReadOnly
	}
	if err := validKey(key); err != nil {
		return nil, false, err
	}
	if tx.concurrency == Optimistic {
		if tx.protected == nil {
			tx.protected = make(map[string]struct{})
		}
		tx.protected[string(key)] = struct{}{}
		return tx.get(key)
	}
	if err := tx.lock(key); err != nil {
		return nil, false, err
	}
	if err := tx.check(); err != nil {
		return nil, false, err
	}
	head, err := tx.validatedHead(key)
	if err != nil {
		return nil, false, tx.fail(err)
	}
	return tx.visible(head, tx.snapshot)
}

// get is called with tx.mu held. Returned values never alias private writes.
func (tx *Transaction) get(key []byte) ([]byte, bool, error) {
	if write, ok := tx.pending[string(key)]; ok {
		return bytes.Clone(write.value), !write.deleted, nil
	}
	head, e := tx.db.tree.head(key)
	if e != nil {
		return nil, false, e
	}
	return tx.visible(head, tx.snapshot)
}
func (tx *Transaction) visible(head, snapshot uint64) ([]byte, bool, error) {
	seen := make(map[uint64]bool)
	for head != 0 {
		if seen[head] {
			return nil, false, fmt.Errorf("%w: version chain cycle at %d", ErrCorrupt, head)
		}
		seen[head] = true
		p, e := tx.db.tree.loadPage(head)
		if e != nil {
			return nil, false, e
		}
		if p.kind != pageVersion || len(p.payload) < 32 {
			return nil, false, fmt.Errorf("%w: version page %d kind %d payload %d", ErrCorrupt, head, p.kind, len(p.payload))
		}
		creator := binary.LittleEndian.Uint64(p.payload)
		previous := binary.LittleEndian.Uint64(p.payload[8:])
		state := tx.db.status(creator)
		if p.payload[25] == 1 || creator == tx.id || (state.State == "committed" && state.Commit <= snapshot) {
			if p.payload[24] != 0 {
				return nil, false, nil
			}
			total := binary.LittleEndian.Uint64(p.payload[16:])
			if total > MaxValueSize {
				return nil, false, fmt.Errorf("%w: version %d value length %d", ErrCorrupt, head, total)
			}
			result := bytes.Clone(p.payload[32:])
			next := p.right
			for next != 0 {
				if seen[next] {
					return nil, false, ErrCorrupt
				}
				seen[next] = true
				part, e := tx.db.tree.loadPage(next)
				if e != nil {
					return nil, false, e
				}
				if part.kind != pageOverflow || len(part.payload) < 32 || binary.LittleEndian.Uint64(part.payload) != creator {
					return nil, false, ErrCorrupt
				}
				result = append(result, part.payload[32:]...)
				if uint64(len(result)) > total {
					return nil, false, ErrCorrupt
				}
				next = part.right
			}
			if uint64(len(result)) != total {
				return nil, false, fmt.Errorf("%w: version %d decoded %d expected %d", ErrCorrupt, head, len(result), total)
			}
			return result, true, nil
		}
		head = previous
	}
	return nil, false, nil
}
func (tx *Transaction) Put(key, value []byte) (bool, error) {
	_, found, e := tx.write(key, value, false)
	return found, e
}
func (tx *Transaction) Delete(key []byte) ([]byte, bool, error) { return tx.write(key, nil, true) }
func (tx *Transaction) write(key, value []byte, deleted bool) ([]byte, bool, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if e := tx.check(); e != nil {
		return nil, false, e
	}
	if tx.readOnly {
		return nil, false, ErrReadOnly
	}
	if e := validKey(key); e != nil {
		return nil, false, e
	}
	if len(value) > MaxValueSize {
		return nil, false, errors.New("sokv: value exceeds 64 MiB")
	}
	if tx.concurrency == Optimistic {
		old, found, err := tx.get(key)
		if err != nil {
			return nil, false, tx.fail(err)
		}
		if tx.pending == nil {
			tx.pending = make(map[string]pendingWrite)
		}
		tx.pending[string(key)] = pendingWrite{value: bytes.Clone(value), deleted: deleted}
		return old, found, nil
	}
	if e := tx.lock(key); e != nil {
		return nil, false, e
	}
	return tx.apply(key, value, deleted)
}

// apply materializes one update while its key lock is held. The operation-sized
// checkpoint barrier allows checkpoints between updates of a large Commit.
func (tx *Transaction) apply(key, value []byte, deleted bool) ([]byte, bool, error) {
	tx.db.checkpointMu.RLock()
	defer tx.db.checkpointMu.RUnlock()
	if e := tx.check(); e != nil {
		return nil, false, e
	}
	head, e := tx.validatedHead(key)
	if e != nil {
		return nil, false, tx.fail(e)
	}
	old, found, e := tx.visible(head, tx.snapshot)
	if e != nil {
		return nil, false, tx.fail(e)
	}
	if deleted && !found {
		return nil, false, nil
	}
	next, e := tx.db.tree.writeVersion(tx.id, head, value, deleted)
	if e != nil {
		return nil, false, tx.fail(e)
	}
	lsn, _, e := tx.db.tree.change(key, next, logRecord{Kind: logUpdate, Tx: tx.id, Prev: tx.last})
	if e != nil {
		return nil, false, tx.fail(e)
	}
	tx.last = lsn
	tx.db.setLast(tx.id, lsn)
	return old, found, nil
}

// validatedHead requires the key lock. A transaction's registered Begin snapshot
// prevents vacuum from removing/freeze-marking a newer committed version, even
// when the key was inserted and deleted again before validation.
func (tx *Transaction) validatedHead(key []byte) (uint64, error) {
	head, e := tx.db.tree.head(key)
	if e != nil {
		return 0, e
	}
	if head != 0 {
		p, err := tx.db.tree.loadPage(head)
		if err != nil {
			return 0, err
		}
		if p.kind != pageVersion || len(p.payload) < 32 {
			return 0, ErrCorrupt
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
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if e := tx.check(); e != nil {
		return nil, e
	}
	if len(start) > MaxKeySize || len(end) > MaxKeySize {
		return nil, ErrInvalidKey
	}
	snapshot := tx.snapshot
	if e := tx.check(); e != nil {
		return nil, e
	}
	heads, e := tx.db.tree.scan(start, end)
	if e != nil {
		return nil, e
	}
	out := make([]KeyValue, 0, len(heads))
	for _, h := range heads {
		v, ok, e := tx.visible(h.head, snapshot)
		if e != nil {
			return nil, e
		}
		if ok {
			out = append(out, KeyValue{h.key, v})
		}
	}
	return tx.overlay(out, start, end), nil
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
		if tx.last == 0 {
			tx.finish("committed", 0)
			return nil
		}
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
	}
	if tx.readOnly || tx.last == 0 {
		delete(tx.db.states, tx.id)
	} else {
		tx.db.states[tx.id] = txState{State: state, Last: tx.last, Commit: stamp}
	}
	delete(tx.db.readers, tx.epoch)
	tx.db.stateMu.Unlock()
	tx.closed = true
	tx.pending = nil
	tx.protected = nil
	if !tx.readOnly {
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
			clr, _, err := tx.db.tree.change(r.Key, r.Before, logRecord{Kind: logCLR, Tx: tx.id, Prev: tx.last, UndoNext: r.Prev})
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
