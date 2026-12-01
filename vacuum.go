package sokv

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
)

type VacuumStats struct {
	FrozenVersions, RemovedKeys, ReclaimedPages, FreePages, RemovedTransactions int
	ReclaimedSlots                                                              int
	WALBytesBefore, WALBytesAfter                                               int64
	FirstRetainedLSN                                                            uint64
}

// Vacuum prunes version chains online. Reader epochs delay page reuse; active
// writers and versions newer than the oldest snapshot are skipped. Only the
// checkpoint capture and final WAL bank publication require a writer barrier.
func (db *DB) Vacuum() (stats VacuumStats, err error) {
	db.maintenanceMu.Lock()
	defer db.maintenanceMu.Unlock()
	db.stateMu.Lock()
	if db.closing {
		db.stateMu.Unlock()
		return stats, ErrClosed
	}
	if db.fatal != nil {
		err = db.fatal
		db.stateMu.Unlock()
		return stats, err
	}
	candidates := maps.Clone(db.states)
	db.stateMu.Unlock()
	defer func() {
		if err != nil && !errors.Is(err, ErrClosed) {
			db.poison(err)
		}
	}()
	hook := db.vacuumHook
	if hook == nil {
		hook = func(string) {}
	}
	db.wal.mu.Lock()
	stats.WALBytesBefore = db.wal.nextOffset
	db.wal.mu.Unlock()
	if err = db.pruneVersions(candidates, &stats); err != nil {
		return stats, fmt.Errorf("vacuum prune: %w", err)
	}
	hook("frozen")
	if err = db.reclaimRetired(&stats); err != nil {
		return stats, err
	}
	// Flush concurrently with transactions. The checkpoint's dirty-page table
	// retains redo for pages modified after the flush snapshot.
	if err = db.pool.flush(); err != nil {
		return stats, err
	}
	hook("data-synced")
	keep, err := db.vacuumCheckpoint()
	if err != nil {
		return stats, fmt.Errorf("vacuum checkpoint: %w", err)
	}
	hook("checkpoint-synced")
	if err = db.rotateOnline(keep, hook); err != nil {
		return stats, fmt.Errorf("vacuum rotate: %w", err)
	}
	db.tree.freeMu.Lock()
	stats.FreePages = len(db.tree.free)
	db.tree.freeMu.Unlock()
	db.wal.mu.Lock()
	stats.WALBytesAfter = db.wal.nextOffset
	stats.FirstRetainedLSN = db.wal.base
	db.wal.mu.Unlock()
	return stats, nil
}

func (db *DB) pruneVersions(candidates map[uint64]txState, stats *VacuumStats) error {
	epoch, _ := db.enterRead()
	defer db.leaveRead(epoch)
	horizon := db.horizon()
	rows, err := db.tree.scan(nil, nil)
	if err != nil {
		return err
	}
	creators := make(map[uint64]bool)
	for _, row := range rows {
		db.checkpointMu.RLock()
		if db.locks.tryVacuum(string(row.key)) {
			err = db.pruneKey(row.key, horizon, stats)
			db.locks.releaseVacuum(string(row.key))
		}
		db.checkpointMu.RUnlock()
		if err != nil {
			return err
		}
		head, e := db.tree.head(row.key)
		if e != nil {
			return e
		}
		for head != 0 {
			p, e := db.tree.loadVersion(head)
			if e != nil {
				return e
			}
			if p.payload[25] != 1 {
				creators[binary.LittleEndian.Uint64(p.payload)] = true
			}
			head = binary.LittleEndian.Uint64(p.payload[8:])
		}
	}
	db.stateMu.Lock()
	defer db.stateMu.Unlock()
	for id, s := range candidates {
		if (s.State == "committed" || s.State == "aborted") && !creators[id] {
			db.retiredStates = append(db.retiredStates, retiredState{id, db.readEpoch})
		}
	}
	return nil
}
func (db *DB) pruneKey(key []byte, horizon uint64, stats *VacuumStats) error {
	head, err := db.tree.head(key)
	if err != nil || head == 0 {
		return err
	}
	p, err := db.tree.loadVersion(head)
	if err != nil {
		return err
	}
	state := db.status(binary.LittleEndian.Uint64(p.payload))
	if p.payload[25] != 1 && (state.State != "committed" || state.Commit > horizon) {
		return nil
	}
	old := binary.LittleEndian.Uint64(p.payload[8:])
	if p.payload[24] != 0 {
		old = head
	}
	pages, err := db.versionPages(old, true)
	if err != nil {
		return err
	}
	if p.payload[24] != 0 {
		if _, _, err = db.tree.change(key, 0, logRecord{Kind: logSystem}); err != nil {
			return err
		}
		stats.RemovedKeys++
	} else if p.payload[25] != 1 || old != 0 {
		frozen := bytes.Clone(p.payload)
		frozen[25] = 1
		binary.LittleEndian.PutUint64(frozen[8:], 0)
		if err = db.freezeVersion(head, frozen); err != nil {
			return err
		}
		stats.FrozenVersions++
	}
	db.retire(pages)
	return nil
}

func (db *DB) freezeVersion(ref uint64, payload []byte) error {
	if db.vacuumHook != nil {
		db.vacuumHook("freeze-prepare")
	}
	// This page is already reachable: a cache miss must load its old view,
	// never publish an empty frame as if it were a fresh allocation.
	f, err := db.pool.pin(ref>>versionSlotBits, false)
	if err != nil {
		return err
	}
	defer db.pool.unpin(f)
	if db.vacuumHook != nil {
		db.vacuumHook("freeze-pinned")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	p := clonePage(f.decoded.Load())
	if slot := int(ref & versionSlotMask); slot != 0 {
		slots, err := versionSlots(p)
		if err != nil || slot > len(slots) || len(slots[slot-1]) != len(payload) {
			return ErrCorrupt
		}
		slots[slot-1] = payload
		p.payload = packVersions(slots)
	} else {
		p.payload = payload
	}
	_, err = db.pool.logPage(f, p, logRecord{Kind: logSystem})
	return err
}

// versionPages returns encoded allocation references, including overflow pages
// (slot zero). Packed versions share pages but have distinct retirement epochs.
func (db *DB) versionPages(head uint64, history bool) ([]uint64, error) {
	var pages []uint64
	seen := make(map[uint64]bool)
	for head != 0 {
		p, err := db.tree.loadVersion(head)
		if err != nil {
			return nil, err
		}
		if seen[head] {
			return nil, ErrCorrupt
		}
		seen[head] = true
		pages = append(pages, head)
		previous := binary.LittleEndian.Uint64(p.payload[8:])
		next := p.right
		for next != 0 {
			ref := next << versionSlotBits
			if seen[ref] {
				return nil, ErrCorrupt
			}
			seen[ref] = true
			pages = append(pages, ref)
			part, err := db.tree.loadPage(next)
			if err != nil {
				return nil, err
			}
			if part.kind != pageOverflow {
				return nil, ErrCorrupt
			}
			next = part.right
		}
		if !history {
			break
		}
		head = previous
	}
	return pages, nil
}
func (db *DB) reclaimRetired(stats *VacuumStats) error {
	// This gate orders free-list publication with checkpoints and allocations;
	// readers never take it, and writers can continue on unrelated keys/pages.
	db.checkpointMu.RLock()
	defer db.checkpointMu.RUnlock()
	db.stateMu.Lock()
	oldest := db.readEpoch + 1
	for id := range db.readers {
		oldest = min(oldest, id)
	}
	var ready []uint64
	slots := make(map[uint64][]int)
	pending := db.retired[:0]
	for _, r := range db.retired {
		if r.epoch < oldest {
			if slot := int(r.id & versionSlotMask); slot != 0 {
				page := r.id >> versionSlotBits
				slots[page] = append(slots[page], slot)
			} else {
				ready = append(ready, r.id>>versionSlotBits)
			}
		} else {
			pending = append(pending, r)
		}
	}
	db.retired = pending
	states := db.retiredStates[:0]
	for _, r := range db.retiredStates {
		if r.epoch < oldest {
			if s, ok := db.states[r.id]; ok && (s.State == "committed" || s.State == "aborted") {
				delete(db.states, r.id)
				stats.RemovedTransactions++
			}
		} else {
			states = append(states, r)
		}
	}
	db.retiredStates = states
	db.stateMu.Unlock()
	for page, retired := range slots {
		empty, err := db.tree.releaseVersionSlots(page, retired)
		if err != nil {
			return err
		}
		if empty {
			ready = append(ready, page)
		}
		stats.ReclaimedSlots += len(retired)
	}
	// Bound each reclamation log frame; no page becomes allocatable before force.
	for len(ready) > 0 {
		n := min(len(ready), 256)
		batch := ready[:n]
		ready = ready[n:]
		var b []byte
		for _, id := range batch {
			b = binary.LittleEndian.AppendUint64(b, id)
		}
		lsn, err := db.wal.add(logRecord{Kind: logReclaim, Data: b})
		if err != nil {
			return err
		}
		if err = db.wal.flush(lsn); err != nil {
			return err
		}
		db.tree.freeMu.Lock()
		db.tree.free = append(db.tree.free, batch...)
		db.tree.freeMu.Unlock()
		stats.ReclaimedPages += len(batch)
	}
	return nil
}
func (db *DB) vacuumCheckpoint() (uint64, error) {
	db.checkpointMu.Lock()
	defer db.checkpointMu.Unlock()
	db.stateMu.Lock()
	c := checkpoint{Transactions: maps.Clone(db.states), NextTx: db.nextTx, Clock: db.clock, NextPage: db.tree.next.Load()}
	db.stateMu.Unlock()
	c.Dirty = db.pool.dirtyTable()
	db.tree.freeMu.Lock()
	c.FreePages = slices.Clone(db.tree.free)
	db.tree.freeMu.Unlock()
	b, err := json.Marshal(c)
	if err != nil {
		return 0, err
	}
	lsn, err := db.wal.add(logRecord{Kind: logCheckpoint, Data: b})
	if err != nil {
		return 0, err
	}
	if err = db.wal.flush(lsn); err != nil {
		return 0, err
	}
	keep := lsn
	for _, rec := range c.Dirty {
		keep = min(keep, rec)
	}
	for _, s := range c.Transactions {
		if s.State != "active" && s.State != "aborting" {
			continue
		}
		if s.Last == 0 {
			continue
		} // Read-only or still-private optimistic transaction: no undo chain.
		if s.First == 0 || s.First > s.Last {
			return 0, ErrCorrupt
		}
		keep = min(keep, s.First)
	}
	return keep, nil
}

// reachablePages is the offline restart sweep, before any transaction is
// admitted. It follows tree/sibling edges and retained version/overflow chains.
func (db *DB) reachablePages() (map[uint64]bool, map[uint64]bool, error) {
	marked, creators := make(map[uint64]bool), make(map[uint64]bool)
	stack := []uint64{0}
	var versions []uint64
	for len(stack) != 0 {
		id := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if marked[id] {
			continue
		}
		if id >= db.tree.next.Load() {
			return nil, nil, ErrCorrupt
		}
		p, err := db.tree.loadPage(id)
		if err != nil {
			return nil, nil, err
		}
		marked[id] = true
		if p.right != 0 {
			stack = append(stack, p.right)
		}
		switch p.kind {
		case pageMeta:
			if id != 0 || len(p.payload) != 8 {
				return nil, nil, ErrCorrupt
			}
			stack = append(stack, binary.LittleEndian.Uint64(p.payload))
		case pageBranch:
			stack = append(stack, p.refs...)
		case pageLeaf:
			versions = append(versions, p.refs...)
		default:
			return nil, nil, ErrCorrupt
		}
	}
	live := make(map[uint64]bool)
	packed := make(map[uint64]bool)
	for len(versions) != 0 {
		ref := versions[len(versions)-1]
		versions = versions[:len(versions)-1]
		if ref == 0 || live[ref] {
			continue
		}
		live[ref] = true
		p, err := db.tree.loadVersion(ref)
		if err != nil {
			return nil, nil, err
		}
		id := ref >> versionSlotBits
		marked[id] = true
		if ref&versionSlotMask != 0 {
			packed[id] = true
		}
		if p.payload[25] != 1 {
			creators[binary.LittleEndian.Uint64(p.payload)] = true
		}
		versions = append(versions, binary.LittleEndian.Uint64(p.payload[8:]))
		next := p.right
		for next != 0 {
			if marked[next] {
				return nil, nil, ErrCorrupt
			}
			marked[next] = true
			part, err := db.tree.loadPage(next)
			if err != nil || part.kind != pageOverflow {
				return nil, nil, ErrCorrupt
			}
			next = part.right
		}
	}
	// Rebuild packed-page allocation metadata and remove orphan slots from
	// interrupted writes/undo. Restart has no readers; stable live slots survive.
	for id := range packed {
		p, err := db.tree.loadPage(id)
		if err != nil || int(p.level) >= len(db.tree.versions) {
			return nil, nil, ErrCorrupt
		}
		slots, err := versionSlots(p)
		if err != nil {
			return nil, nil, err
		}
		var orphan []int
		for i, slot := range slots {
			if len(slot) != 0 && !live[id<<versionSlotBits|uint64(i+1)] {
				orphan = append(orphan, i+1)
			}
		}
		if len(orphan) != 0 {
			if _, err := db.tree.releaseVersionSlots(id, orphan); err != nil {
				return nil, nil, err
			}
		} else {
			db.tree.versions[p.level].remember(p)
		}
	}
	return marked, creators, nil
}
