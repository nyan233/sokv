//go:build research

package sokv

import (
	"bytes"
	"context"
	"encoding/binary"
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// This fixture deliberately uses only APIs present in the CLOCK baseline so
// the same source file can be copied unchanged to both experimental worktrees.
func bufferPolicyDB(b *testing.B, capacity int) *DB {
	b.Helper()
	i, err := NewInstance(InstanceConfig{BufferPoolPages: capacity, BufferPoolPolicy: BufferPoolPolicy(os.Getenv("SOKV_BUFFER_POLICY")), IOWorkers: 4, QueueDepth: 256})
	must(b, err)
	c := testConfig(artifactDir(b))
	c.BufferPoolPages = capacity
	c.MaxWALBytes = 1 << 60
	db, err := i.Open(c)
	must(b, err)
	b.Cleanup(func() { must(b, i.Close()) })
	return db
}

type bufferPolicySamples struct {
	mu sync.Mutex
	ns []int64
}

func (s *bufferPolicySamples) add(samples []int64) {
	s.mu.Lock()
	s.ns = append(s.ns, samples...)
	s.mu.Unlock()
}

func (s *bufferPolicySamples) report(b *testing.B, before, after Stats) {
	slices.Sort(s.ns)
	if len(s.ns) != 0 {
		b.ReportMetric(float64(s.ns[(len(s.ns)-1)*50/100]), "p50-ns")
		b.ReportMetric(float64(s.ns[(len(s.ns)-1)*99/100]), "p99-ns")
	}
	b.ReportMetric(float64(after.CacheMisses-before.CacheMisses)/float64(b.N), "misses/op")
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
}

func BenchmarkBufferPolicy(b *testing.B) {
	for _, workload := range []string{"ResidentRead", "ResidentPin", "HotScan", "HotShift", "ColdRandom"} {
		b.Run(workload, func(b *testing.B) {
			const capacity = 128
			pages := 1024
			if workload == "ResidentRead" || workload == "ResidentPin" {
				pages = 64
			}
			db := bufferPolicyDB(b, capacity)
			ids := make([]uint64, pages)
			for n := range ids {
				id, err := db.tree.alloc()
				must(b, err)
				ids[n] = id
				must(b, db.tree.newPage(&diskPage{kind: pageVersion, id: id, payload: bytes.Repeat([]byte{byte(n)}, 7000)}))
				if n%32 == 31 {
					must(b, db.pool.flush())
				}
			}
			must(b, db.pool.flush())
			// Identical warming in both builds, including frequency bookkeeping.
			for range 64 {
				for _, id := range ids[:min(pages, 96)] {
					_, err := db.pool.view(id)
					must(b, err)
				}
			}
			var worker atomic.Uint64
			var latency bufferPolicySamples
			before := db.Stats()
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				rng := rand.New(rand.NewPCG(worker.Add(1), 117))
				var samples []int64
				for n := 0; pb.Next(); n++ {
					key := rng.IntN(pages)
					if workload == "HotScan" || workload == "HotShift" {
						if n%10 != 0 {
							key = rng.IntN(96)
							if workload == "HotShift" && (n/4096)%2 == 1 {
								key += 512
							}
						} else {
							key = 96 + (n/10)%(pages-96)
						}
					}
					var start time.Time
					if n%256 == 0 {
						start = time.Now()
					}
					var pg *diskPage
					var err error
					if workload == "ResidentPin" {
						var f *frame
						f, err = db.pool.pin(ids[key], false)
						if err == nil {
							pg = f.decoded.Load()
							db.pool.unpin(f)
						}
					} else {
						pg, err = db.pool.view(ids[key])
					}
					if err != nil || pg == nil || pg.id != ids[key] || pg.payload[0] != byte(key) {
						b.Errorf("invalid page %d: %v", key, err)
						return
					}
					if !start.IsZero() {
						samples = append(samples, time.Since(start).Nanoseconds())
					}
				}
				latency.add(samples)
			})
			b.StopTimer()
			latency.report(b, before, db.Stats())
		})
	}
}

func BenchmarkBufferPolicyKV(b *testing.B) {
	for _, workload := range []string{"Read", "Mixed"} {
		b.Run(workload, func(b *testing.B) {
			const count = 8192
			db := bufferPolicyDB(b, 256)
			keys, values := make([][]byte, count), make([][]byte, count)
			for n := range count {
				keys[n] = binary.BigEndian.AppendUint64(nil, uint64(n))
				values[n] = bytes.Repeat([]byte{byte(n)}, 256)
			}
			for offset := 0; offset < count; offset += 128 {
				tx := beginTest(b, db, false)
				for n := offset; n < offset+128; n++ {
					putTest(b, tx, keys[n], values[n])
				}
				must(b, tx.Commit())
			}
			must(b, db.pool.flush())
			var worker atomic.Uint64
			var latency bufferPolicySamples
			before := db.Stats()
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				own := int(worker.Add(1) - 1)
				workers := runtime.GOMAXPROCS(0)
				rng := rand.New(rand.NewPCG(uint64(own), 211))
				var samples []int64
				for n := 0; pb.Next(); n++ {
					key := rng.IntN(count/workers)*workers + own
					write := workload == "Mixed" && n%10 == 0
					// Sample every 127 operations to cover all positions in the
					// read/write cycle. Latency includes Begin and durable Commit.
					var start time.Time
					if n%127 == 0 {
						start = time.Now()
					}
					tx, err := db.Begin(context.Background(), !write)
					if err != nil {
						b.Error(err)
						return
					}
					if write {
						_, err = tx.Put(keys[key], values[key])
						if err == nil {
							err = tx.Commit()
						}
					} else {
						var value []byte
						var found bool
						value, found, err = tx.Get(keys[key])
						if err == nil && (!found || !bytes.Equal(value, values[key])) {
							b.Errorf("invalid KV value %d", key)
						}
					}
					closeErr := tx.Close()
					if err != nil || closeErr != nil {
						b.Errorf("transaction: %v; close: %v", err, closeErr)
						return
					}
					if !start.IsZero() {
						samples = append(samples, time.Since(start).Nanoseconds())
					}
				}
				latency.add(samples)
			})
			b.StopTimer()
			latency.report(b, before, db.Stats())
		})
	}
}
