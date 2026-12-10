package sokv

import (
	"bytes"
	"math/rand/v2"
	"sync"
	"testing"
	"time"
)

func TestResidentPinBypassesBufferMetadataLock(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	defer func() { must(t, db.Close()) }()
	must(t, db.pool.flush())
	f, err := db.pool.pin(1, false)
	must(t, err)
	db.pool.unpin(f)
	if !f.indexed.Load() {
		t.Fatal("clean frame was not indexed")
	}
	db.pool.mu.Lock()
	done := make(chan error, 1)
	go func() {
		pinned, err := db.pool.pin(1, false)
		if err == nil {
			db.pool.unpin(pinned)
		}
		done <- err
	}()
	select {
	case err := <-done:
		db.pool.mu.Unlock()
		must(t, err)
	case <-time.After(time.Second):
		db.pool.mu.Unlock()
		<-done
		t.Fatal("resident pin/unpin waited for the metadata lock")
	}
}

func TestPoliciesConcurrentPinsProtectRawBuffers(t *testing.T) {
	for _, policy := range bufferPolicies {
		t.Run(string(policy), func(t *testing.T) { testPolicyRawPins(t, policy) })
	}
}

func testPolicyRawPins(t *testing.T, policy BufferPoolPolicy) {
	i, err := NewInstance(InstanceConfig{BufferPoolPages: 16, BufferPoolPolicy: policy, IOWorkers: 2})
	must(t, err)
	t.Cleanup(func() { must(t, i.Close()) })
	db := instanceFile(t, i, instanceConfig(t, "pin-eviction"))
	ids := make([]uint64, 64)
	for n := range ids {
		id, err := db.tree.alloc()
		must(t, err)
		ids[n] = id
		must(t, db.tree.newPage(&diskPage{kind: pageVersion, id: id, payload: bytes.Repeat([]byte{byte(n)}, 7000)}))
		if n%8 == 7 {
			must(t, db.pool.flush())
		}
	}
	must(t, db.pool.flush())
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(worker), 73))
			for range 400 {
				n := rng.IntN(len(ids))
				f, err := db.pool.pin(ids[n], false)
				if err != nil {
					t.Error(err)
					return
				}
				// A broken pin/evict handshake would reuse these raw bytes while
				// decoding, even though the separately owned view remained valid.
				pg, err := decodePage(f.data, ids[n])
				valid := err == nil && len(pg.payload) == 7000 && pg.payload[0] == byte(n)
				db.pool.unpin(f)
				if !valid {
					t.Errorf("raw pinned page %d was reused: %v", ids[n], err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if i.Stats().CachedPages > 16 {
		t.Fatal("shared capacity exceeded")
	}
}

func TestFIFOPinnedCandidateReturnsAfterRelease(t *testing.T) {
	m := &bufferPoolManager{capacity: 16, policy: BufferS3FIFO}
	p := &bufferPool{bufferPoolManager: m, frames: make(map[uint64]*frame)}
	f := &frame{owner: p, id: 1}
	f.frequency.Store(1)
	p.frames[1], m.frames = f, []*frame{f}
	m.addCandidateLocked(f)
	if !f.tryPin() {
		t.Fatal("initial pin failed")
	}
	m.mu.Lock()
	victim, retry := m.victimLocked(nil)
	if victim != nil || retry || f.indexed.Load() {
		t.Fatal("pinned candidate was not removed")
	}
	wake := m.waitLocked()
	m.mu.Unlock()
	p.unpin(f)
	select {
	case <-wake:
	case <-time.After(time.Second):
		t.Fatal("release did not notify allocation waiter")
	}
	m.mu.Lock()
	victim, retry = m.victimLocked(nil)
	m.mu.Unlock()
	if victim != f || retry {
		t.Fatal("released candidate was not restored")
	}
}
