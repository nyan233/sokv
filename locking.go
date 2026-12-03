package sokv

import (
	"context"
	"errors"
	"sync"
)

var ErrConflict = errors.New("sokv: transaction conflict; roll back and retry")

const vacuumOwner = ^uint64(0)
const lockShards = 64

type recordKey struct {
	tree uint64
	key  string
}

type keyShard struct {
	mu      sync.Mutex
	owners  map[recordKey]uint64
	held    map[uint64]map[recordKey]bool
	changed chan struct{}
}
type lockManager struct{ shards [lockShards]keyShard }

func newLockManager() *lockManager {
	m := new(lockManager)
	for i := range m.shards {
		m.shards[i].owners = make(map[recordKey]uint64)
		m.shards[i].held = make(map[uint64]map[recordKey]bool)
		m.shards[i].changed = make(chan struct{})
	}
	return m
}
func (m *lockManager) shard(key recordKey) *keyShard {
	h := uint64(14695981039346656037) ^ key.tree
	for i := range len(key.key) {
		h = (h ^ uint64(key.key[i])) * 1099511628211
	}
	return &m.shards[h%lockShards]
}

// Writers hold exclusive key locks until commit/rollback. Readers take no record
// locks. Wait-die breaks multi-key writer cycles; independent shards proceed.
func (m *lockManager) acquire(ctx context.Context, id uint64, key recordKey) error {
	s := m.shard(key)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.mu.Lock()
		owner := s.owners[key]
		if owner == 0 || owner == id {
			s.owners[key] = id
			if s.held[id] == nil {
				s.held[id] = make(map[recordKey]bool)
			}
			s.held[id][key] = true
			s.mu.Unlock()
			return nil
		}
		if id > owner {
			s.mu.Unlock()
			return ErrConflict
		}
		ch := s.changed
		s.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
func (m *lockManager) release(id uint64) {
	for i := range m.shards {
		s := &m.shards[i]
		s.mu.Lock()
		if len(s.held[id]) != 0 {
			for key := range s.held[id] {
				delete(s.owners, key)
			}
			delete(s.held, id)
			close(s.changed)
			s.changed = make(chan struct{})
		}
		s.mu.Unlock()
	}
}
func (m *lockManager) tryVacuum(key recordKey) bool {
	s := m.shard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.owners[key] != 0 {
		return false
	}
	s.owners[key] = vacuumOwner
	return true
}
func (m *lockManager) releaseVacuum(key recordKey) {
	s := m.shard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.owners, key)
	close(s.changed)
	s.changed = make(chan struct{})
}
