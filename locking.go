package sokv

import (
	"context"
	"errors"
	"sync"
)

var ErrConflict = errors.New("sokv: transaction conflict; roll back and retry")

type keyLock struct {
	writer  uint64
	readers map[uint64]bool
}
type lockManager struct {
	mu      sync.Mutex
	keys    map[string]*keyLock
	ranges  map[uint64]bool
	changed chan struct{}
}

func newLockManager() *lockManager {
	return &lockManager{keys: make(map[string]*keyLock), ranges: make(map[uint64]bool), changed: make(chan struct{})}
}

// Wait-die: an older transaction may wait, a younger one aborts. This prevents
// deadlock including S->X upgrades and range/point lock cycles.
func (m *lockManager) acquire(ctx context.Context, id uint64, key string, write, scan bool) error {
	for {
		m.mu.Lock()
		conflicts := make(map[uint64]bool)
		if scan {
			for _, l := range m.keys {
				if l.writer != 0 && l.writer != id {
					conflicts[l.writer] = true
				}
			}
		} else {
			l := m.keys[key]
			if l != nil {
				if l.writer != 0 && l.writer != id {
					conflicts[l.writer] = true
				}
				if write {
					for owner := range l.readers {
						if owner != id {
							conflicts[owner] = true
						}
					}
				}
			}
			if write {
				for owner := range m.ranges {
					if owner != id {
						conflicts[owner] = true
					}
				}
			}
		}
		if len(conflicts) == 0 {
			if scan {
				m.ranges[id] = true
			} else {
				l := m.keys[key]
				if l == nil {
					l = &keyLock{readers: make(map[uint64]bool)}
					m.keys[key] = l
				}
				if write {
					l.writer = id
				} else {
					l.readers[id] = true
				}
			}
			m.mu.Unlock()
			return nil
		}
		for owner := range conflicts {
			if id > owner {
				m.mu.Unlock()
				return ErrConflict
			}
		}
		ch := m.changed
		m.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
func (m *lockManager) release(id uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.ranges, id)
	for key, l := range m.keys {
		if l.writer == id {
			l.writer = 0
		}
		delete(l.readers, id)
		if l.writer == 0 && len(l.readers) == 0 {
			delete(m.keys, key)
		}
	}
	close(m.changed)
	m.changed = make(chan struct{})
}
