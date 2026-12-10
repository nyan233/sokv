package sokv

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
)

var bufferPolicies = []BufferPoolPolicy{BufferCLOCK, BufferS3FIFO}

func TestRetirementRejectsWriterBetweenEligibilityAndClaim(t *testing.T) {
	m := &bufferPoolManager{capacity: 16, policy: BufferS3FIFO}
	p := &bufferPool{bufferPoolManager: m, capacity: 16, frames: make(map[uint64]*frame)}
	f := policyTestFrame(m, p, 1)
	m.mu.Lock()
	defer m.mu.Unlock()
	if f.pins.Load() != 0 || f.dirty.Load() {
		t.Fatal("initial eligibility check failed")
	}
	// Reproduce the precise interleaving: the resident writer needs no manager
	// lock, changes the page, then returns the pin count to zero before the CAS.
	if !f.tryPin() {
		t.Fatal("resident writer could not pin")
	}
	f.dirty.Store(true)
	p.unpin(f)
	if f.tryRetireClean() || f.pins.Load() != 0 || p.frames[f.id] != f {
		t.Fatal("dirty page was reclaimed after pin-count ABA")
	}
	if !f.tryPin() {
		t.Fatal("rejected retirement prevented further use of the same frame")
	}
	p.unpin(f)
	// Once durable cleaning completes, the same frame becomes reclaimable.
	f.dirty.Store(false)
	if !f.tryRetireClean() {
		t.Fatal("clean unpinned frame could not retire")
	}
	m.removeLocked(f)
	if f.tryPin() {
		t.Fatal("removed frame became pinnable again")
	}
}

func TestPolicyRejectsUnknownConfiguration(t *testing.T) {
	if _, err := NewInstance(InstanceConfig{BufferPoolPolicy: "unknown"}); err == nil {
		t.Fatal("unknown replacement policy was accepted")
	}
}

func TestPoliciesNeverEvictBusyPages(t *testing.T) {
	for _, policy := range bufferPolicies {
		t.Run(string(policy), func(t *testing.T) {
			m := &bufferPoolManager{capacity: 16, policy: policy}
			p := &bufferPool{bufferPoolManager: m, capacity: 16, frames: make(map[uint64]*frame)}
			for n := range 16 {
				f := policyTestFrame(m, p, uint64(n))
				if n < 8 {
					f.pins.Store(1)
				} else if n < 15 {
					f.dirty.Store(true)
				}
			}
			for range 64 {
				p.frames[15].touch()
			}
			f := policyTestVictim(t, m, p)
			if f == nil || f.id != 15 {
				t.Fatal("replacement failed to select the only eligible page")
			}
			m.recordEvictionLocked(f, p)
			m.removeLocked(f)
			if f := policyTestVictim(t, m, p); f != nil {
				t.Fatal("selected a busy page when none are reclaimable")
			}
		})
	}
}

func policyTestFrame(m *bufferPoolManager, p *bufferPool, id uint64) *frame {
	f := &frame{owner: p, id: id, slot: len(m.frames)}
	m.initPolicyLocked(f, false)
	p.frames[id] = f
	m.frames = append(m.frames, f)
	m.addCandidateLocked(f)
	return f
}

func policyTestVictim(t *testing.T, m *bufferPoolManager, p *bufferPool) *frame {
	t.Helper()
	for range 1000 {
		f, retry := m.victimLocked(p)
		if !retry {
			return f
		}
	}
	t.Fatal("replacement failed to make progress")
	return nil
}

func TestFIFOAdmissionAndGhostIdentity(t *testing.T) {
	for _, policy := range []BufferPoolPolicy{BufferS3FIFO} {
		t.Run(string(policy), func(t *testing.T) {
			m := &bufferPoolManager{capacity: 16, policy: policy}
			p := &bufferPool{bufferPoolManager: m, capacity: 16, frames: make(map[uint64]*frame)}
			q := &bufferPool{bufferPoolManager: m, capacity: 16, frames: make(map[uint64]*frame)}
			f := policyTestFrame(m, p, 7)
			f.touch()
			f.touch()
			cold := policyTestFrame(m, p, 8)
			victim := policyTestVictim(t, m, nil)
			if victim != cold || f.queue != 1 {
				t.Fatal("reused page did not survive probation")
			}
			m.recordEvictionLocked(victim, nil)
			m.removeLocked(victim)
			// Ghost identity includes file; page reuse explicitly consumes history.
			m.ghost.put(ghostKey{p, 99}, 1000, 16)
			other := policyTestFrame(m, q, 99)
			if other.queue != 0 {
				t.Fatal("ghost crossed file boundary")
			}
			created := &frame{owner: p, id: 99}
			m.initPolicyLocked(created, true)
			if created.queue != 0 {
				t.Fatal("reused physical page inherited ghost protection")
			}
			m.ghost.put(ghostKey{p, 42}, 1000, 16)
			loaded := policyTestFrame(m, p, 42)
			if loaded.queue != 1 {
				t.Fatal("recent ghost was not admitted to protected queue")
			}
			m.ghost.detach(p)
			for key := range m.ghost.lookup {
				if key.owner == p {
					t.Fatal("detached file retained ghost history")
				}
			}
		})
	}
}

func TestPolicyCapacityEligibilityAndIndexMembership(t *testing.T) {
	for _, policy := range bufferPolicies {
		t.Run(string(policy), func(t *testing.T) {
			m := &bufferPoolManager{capacity: 32, policy: policy}
			pools := []*bufferPool{{bufferPoolManager: m, capacity: 16, frames: make(map[uint64]*frame)}, {bufferPoolManager: m, capacity: 16, frames: make(map[uint64]*frame)}}
			rng := rand.New(rand.NewPCG(19, 7))
			for step := range 4000 {
				p := pools[step%2]
				id := uint64(rng.IntN(64))
				if f := p.frames[id]; f != nil {
					f.touch()
				} else {
					var local *bufferPool
					if len(p.frames) == p.capacity {
						local = p
					}
					if local != nil || len(m.frames) == m.capacity {
						f := policyTestVictim(t, m, local)
						if f == nil || f.dirty.Load() || f.pins.Load() != -1 || (local != nil && f.owner != local) {
							t.Fatal("ineligible victim or wrong file")
						}
						m.recordEvictionLocked(f, local)
						m.removeLocked(f)
					}
					policyTestFrame(m, p, id)
				}
				// Exercise temporarily busy pages and subsequent restoration.
				f := m.frames[rng.IntN(len(m.frames))]
				f.dirty.Store(true)
				f.pins.Store(1)
				m.removeCandidateLocked(f)
				m.addCandidateLocked(f)
				if f.indexed.Load() {
					t.Fatal("busy page added to eligible index")
				}
				f.dirty.Store(false)
				f.pins.Store(0)
				m.addCandidateLocked(f)
				if len(m.frames) > m.capacity || len(p.frames) > p.capacity || len(m.ghost.lookup) > m.capacity {
					t.Fatal("budget exceeded")
				}
				if policy == BufferCLOCK {
					continue
				}
				seen := make(map[*frame]bool)
				for _, bucket := range m.lfu.buckets {
					for n := bucket.first; n != nil; n = n.next {
						if seen[n.f] || !n.f.indexed.Load() || n.f.owner.frames[n.f.id] != n.f {
							t.Fatal("duplicate or stale index membership")
						}
						seen[n.f] = true
					}
				}
				if len(seen) != len(m.frames) {
					t.Fatal("clean unpinned frame missing from index")
				}
			}
		})
	}
}

func TestPoliciesConcurrentIOAndReopen(t *testing.T) {
	for _, policy := range bufferPolicies {
		t.Run(string(policy), func(t *testing.T) {
			i, err := NewInstance(InstanceConfig{BufferPoolPages: 32, BufferPoolPolicy: policy, IOWorkers: 2})
			must(t, err)
			defer func() { must(t, i.Close()) }()
			c := testConfig(artifactDir(t))
			c.BufferPoolPages = 16
			db, err := i.Open(c)
			must(t, err)
			var wg sync.WaitGroup
			for worker := range 4 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for n := range 64 {
						key := []byte(fmt.Sprintf("%02d/%04d", worker, n))
						value := bytes.Repeat([]byte{byte(n)}, 2048)
						tx, err := db.Begin(context.Background(), false)
						if err == nil {
							_, err = tx.Put(key, value)
							if err == nil {
								var got []byte
								got, _, err = tx.Get(key)
								if err == nil && !bytes.Equal(got, value) {
									err = fmt.Errorf("read-your-writes failed")
								}
							}
							if err == nil {
								err = tx.Commit()
							}
							_ = tx.Close()
						}
						if err != nil {
							t.Error(err)
							return
						}
					}
				}()
			}
			wg.Wait()
			must(t, db.Close())
			db, err = i.Open(c)
			must(t, err)
			tx := beginTest(t, db, true)
			for worker := range 4 {
				for n := range 64 {
					value, found, err := tx.Get([]byte(fmt.Sprintf("%02d/%04d", worker, n)))
					must(t, err)
					if !found || !bytes.Equal(value, bytes.Repeat([]byte{byte(n)}, 2048)) {
						t.Fatal("committed value missing after reopen")
					}
				}
			}
			must(t, tx.Close())
		})
	}
}
