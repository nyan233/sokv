package sokv

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
)

// A restart snapshot is an optional extension of the v07 checkpoint. Older
// readers ignore it and do their usual full recovery. It is usable only as the
// last valid WAL record, after all data writes and their device sync completed.
// No tree traversal is needed to capture this already-maintained metadata.
type restartState struct {
	Version       int
	DataBytes     int64
	Trees         []uint64
	VersionSpace  [16]map[uint64]int
	Retired       []uint64
	RetiredStates []uint64
	BucketSweep   bool
}

func (db *DB) sealRestart() error {
	db.checkpointMu.Lock()
	keep, err := db.restartCheckpoint()
	db.checkpointMu.Unlock()
	if err != nil || keep == 0 {
		return err
	}
	return db.rotateWAL(keep, db.restartPhase, true)
}

func (db *DB) restartPhase(phase string) {
	if db.restartHook != nil {
		db.restartHook(phase)
	}
}

// The caller has stopped all producers and holds the operation barrier. A
// poisoned handle must never publish a clean snapshot or discard recovery WAL.
func (db *DB) restartCheckpoint() (uint64, error) {
	db.stateMu.Lock()
	fatal := db.fatal
	db.stateMu.Unlock()
	if fatal != nil {
		return 0, fatal
	}
	db.restartPhase("before-data-sync")
	if err := db.pool.flush(); err != nil {
		return 0, err
	}
	db.restartPhase("data-synced")
	size, err := db.pool.file.Size()
	if err != nil {
		return 0, err
	}
	r := &restartState{Version: 1, DataBytes: size, BucketSweep: db.bucketSweep.Load()}
	c := checkpoint{NextTx: db.nextTx, Clock: db.clock, NextPage: db.tree.next.Load(), Restart: r}
	c.Transactions = maps.Clone(db.states)
	r.Trees = slices.Sorted(maps.Keys(db.trees))
	for i := range db.tree.versions {
		r.VersionSpace[i] = maps.Clone(db.tree.versions[i].free)
	}
	for _, retired := range db.retired {
		r.Retired = append(r.Retired, retired.id)
	}
	for _, retired := range db.retiredStates {
		if _, exists := c.Transactions[retired.id]; exists {
			r.RetiredStates = append(r.RetiredStates, retired.id)
		}
	}
	data, err := json.Marshal(c)
	if err != nil {
		return 0, err
	}
	// Other restart metadata (transaction and packed-space tables) can still
	// exceed the record limit. The freelist itself is written in bounded chunks.
	if len(data) > maxLogBlockSize/2 {
		return 0, nil
	}
	lsn, keep, err := db.appendCheckpoint(c)
	if err != nil {
		return 0, err
	}
	if err := db.wal.flush(lsn); err != nil {
		return 0, err
	}
	db.restartPhase("checkpoint-synced")
	return keep, nil
}

func (db *DB) restoreRestart() (bool, error) {
	records := db.wal.metadata()
	if len(records) == 0 || records[len(records)-1].Kind != logCheckpoint {
		return false, nil
	}
	record, err := db.wal.record(records[len(records)-1].LSN)
	if err != nil {
		return false, err
	}
	var c checkpoint
	if err := json.Unmarshal(record.Data, &c); err != nil {
		return false, fmt.Errorf("%w: restart checkpoint", ErrCorrupt)
	}
	if c.Restart == nil {
		return false, nil
	}
	c.FreePages, err = db.wal.checkpointFreePages(c, record.LSN)
	if err != nil {
		return false, err
	}
	if err := db.validateRestart(c); err != nil {
		return false, err
	}
	r := c.Restart
	db.nextTx, db.clock, db.states = c.NextTx, c.Clock, c.Transactions
	if db.states == nil {
		db.states = make(map[uint64]txState)
	}
	db.tree.next.Store(c.NextPage)
	db.tree.free = c.FreePages
	meta, err := db.tree.loadPage(0)
	if err != nil {
		return false, err
	}
	root, err := treeRoot(meta, c.NextPage)
	if err != nil {
		return false, err
	}
	db.tree.root.Store(root)
	for _, id := range r.Trees {
		if _, err := db.treeFor(id); err != nil {
			return false, err
		}
	}
	for i, space := range r.VersionSpace {
		s := &db.tree.versions[i]
		s.free = space
		for id, available := range space {
			bin := available / 64
			if s.bins[bin] == nil {
				s.bins[bin] = make(map[uint64]struct{})
			}
			s.bins[bin][id] = struct{}{}
		}
	}
	for _, id := range r.Retired {
		db.retired = append(db.retired, retiredPage{id: id})
	}
	for _, id := range r.RetiredStates {
		db.retiredStates = append(db.retiredStates, retiredState{id: id})
	}
	db.bucketSweep.Store(r.BucketSweep)
	// Durably invalidate the clean marker BEFORE admitting any operation. A
	// subsequent torn append cannot expose an older clean snapshot after data
	// changes: this checkpoint has its own immutable, already-forced WAL block.
	_, err = db.vacuumCheckpoint()
	return true, err
}

func (db *DB) validateRestart(c checkpoint) error {
	r := c.Restart
	size, err := db.pool.file.Size()
	if err != nil {
		return err
	}
	bad := func() error { return fmt.Errorf("%w: restart metadata", ErrCorrupt) }
	if r.Version != 1 || size != r.DataBytes || size%PageSize != 0 ||
		c.NextPage < 2 || c.NextPage > uint64((1<<63-1)/PageSize) ||
		uint64(size/PageSize) > c.NextPage || len(c.Dirty) != 0 {
		return bad()
	}
	for id, state := range c.Transactions {
		if id == 0 || id > c.NextTx || (state.State != "committed" && state.State != "aborted") || state.Commit > c.Clock {
			return bad()
		}
	}
	seen := make(map[uint64]bool)
	claim := func(id uint64) bool {
		if id == 0 || id >= c.NextPage || seen[id] {
			return false
		}
		seen[id] = true
		return true
	}
	for _, id := range c.FreePages {
		if !claim(id) {
			return bad()
		}
	}
	for _, id := range r.Trees {
		if !claim(id) {
			return bad()
		}
	}
	for _, space := range r.VersionSpace {
		for id, available := range space {
			if available < 64 || available > PageSize-pageHeaderSize-2 || !claim(id) {
				return bad()
			}
		}
	}
	free := make(map[uint64]bool, len(c.FreePages))
	for _, id := range c.FreePages {
		free[id] = true
	}
	retired := make(map[uint64]bool)
	for _, ref := range r.Retired {
		id := ref >> versionSlotBits
		if id == 0 || id >= c.NextPage || free[id] || retired[ref] {
			return bad()
		}
		retired[ref] = true
	}
	for _, id := range r.RetiredStates {
		if _, ok := c.Transactions[id]; !ok {
			return bad()
		}
	}
	return nil
}
