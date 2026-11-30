package sokv

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"maps"
)

// VacuumStats describes one completed reclamation. ReclaimedPages counts pages
// newly added to the reusable set, not bytes returned to the filesystem.
type VacuumStats struct {
	FrozenVersions, RemovedKeys, ReclaimedPages, FreePages, RemovedTransactions int
	WALBytesBefore, WALBytesAfter                                               int64
	FirstRetainedLSN                                                            uint64
}

// Vacuum waits for executing statements, freezes committed version heads, and
// recycles unreachable pages and the WAL prefix. Idle transactions may remain
// open. An active writer's entire undo chain and version history are retained.
// Reclamation pauses statements for its duration; it never waits for key locks.
func (db *DB) Vacuum() (stats VacuumStats, err error) {
	db.checkpointMu.Lock()
	defer db.checkpointMu.Unlock()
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
	states := maps.Clone(db.states)
	c := checkpoint{NextTx: db.nextTx, Clock: db.clock}
	db.stateMu.Unlock()
	defer func() {
		if err != nil {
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
	db.tree.freeMu.Lock()
	oldFree := len(db.tree.free)
	db.tree.freeMu.Unlock()

	rows, err := db.tree.scan(nil, nil)
	if err != nil {
		return stats, err
	}
	for _, row := range rows {
		p, e := db.tree.loadPage(row.head)
		if e != nil {
			return stats, e
		}
		if p.kind != pageVersion || len(p.payload) < 32 {
			return stats, ErrCorrupt
		}
		creator := binary.LittleEndian.Uint64(p.payload)
		if p.payload[25] != 1 && states[creator].State != "committed" {
			if states[creator].State != "active" && states[creator].State != "aborting" {
				return stats, fmt.Errorf("%w: version creator %d", ErrCorrupt, creator)
			}
			continue
		}
		if p.payload[24] != 0 {
			if _, _, e = db.tree.change(row.key, 0, logRecord{Kind: logSystem}); e != nil {
				return stats, e
			}
			stats.RemovedKeys++
		} else if p.payload[25] != 1 || binary.LittleEndian.Uint64(p.payload[8:]) != 0 {
			frozen := clonePage(p)
			frozen.payload = bytes.Clone(p.payload)
			frozen.payload[25] = 1
			binary.LittleEndian.PutUint64(frozen.payload[8:], 0)
			if e = db.tree.newPage(frozen); e != nil {
				return stats, e
			}
			stats.FrozenVersions++
		}
	}
	hook("frozen")
	marked, creators, err := db.reachablePages()
	if err != nil {
		return stats, err
	}
	c.NextPage = db.tree.next.Load()
	for id := uint64(1); id < c.NextPage; id++ {
		if !marked[id] {
			c.FreePages = append(c.FreePages, id)
		}
	}
	for id, s := range states {
		if (s.State == "committed" || s.State == "aborted") && !creators[id] {
			delete(states, id)
			stats.RemovedTransactions++
		}
	}
	c.Transactions = states
	// A forced checkpoint makes every pre-checkpoint page image dispensable for
	// redo. Active transactions can still require those records for logical undo.
	if err = db.pool.flush(); err != nil {
		return stats, err
	}
	if len(db.pool.dirtyTable()) != 0 {
		return stats, fmt.Errorf("%w: dirty page at vacuum barrier", ErrCorrupt)
	}
	hook("data-synced")
	b, err := json.Marshal(c)
	if err != nil {
		return stats, err
	}
	lsn, err := db.wal.add(logRecord{Kind: logCheckpoint, Data: b})
	if err != nil {
		return stats, err
	}
	if err = db.wal.flush(lsn); err != nil {
		return stats, err
	}
	hook("checkpoint-synced")
	keep := lsn
	for _, s := range states {
		if s.State != "active" && s.State != "aborting" {
			continue
		}
		for at := s.Last; at != 0; {
			r, e := db.wal.record(at)
			if e != nil {
				return stats, e
			}
			keep = min(keep, at)
			if r.Prev >= at {
				return stats, ErrCorrupt
			}
			at = r.Prev
		}
	}
	if err = db.wal.rotate(db.walFiles, keep, hook); err != nil {
		return stats, err
	}
	db.stateMu.Lock()
	db.states = states
	db.stateMu.Unlock()
	db.tree.freeMu.Lock()
	db.tree.free = c.FreePages
	db.tree.freeMu.Unlock()
	stats.FreePages = len(c.FreePages)
	stats.ReclaimedPages = stats.FreePages - oldFree
	stats.FirstRetainedLSN = keep
	db.wal.mu.Lock()
	stats.WALBytesAfter = db.wal.nextOffset
	db.wal.mu.Unlock()
	return stats, nil
}

// reachablePages traverses both tree edges and B-link sibling links, then all
// retained version/overflow chains. The maintenance barrier excludes readers
// holding a statement snapshot or writers holding a private allocation.
func (db *DB) reachablePages() (map[uint64]bool, map[uint64]bool, error) {
	marked, creators := make(map[uint64]bool), make(map[uint64]bool)
	stack := []uint64{0}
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
		case pageLeaf, pageBranch:
			stack = append(stack, p.refs...)
		case pageVersion:
			if len(p.payload) < 32 {
				return nil, nil, ErrCorrupt
			}
			if p.payload[25] != 1 {
				creators[binary.LittleEndian.Uint64(p.payload)] = true
			}
			if prev := binary.LittleEndian.Uint64(p.payload[8:]); prev != 0 {
				stack = append(stack, prev)
			}
		case pageOverflow:
		default:
			return nil, nil, ErrCorrupt
		}
	}
	return marked, creators, nil
}
