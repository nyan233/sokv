//go:build research

package sokv

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Each worker updates its own pre-existing leaf. This separates shared WAL
// contention from rightmost-leaf contention in the ascending-insert benchmark.
// b.N counts durable transactions, each with batch Puts. Setup is untimed;
// latency covers Begin, all Puts and durable Commit, without conflict retries.
func BenchmarkWALDisjointLeaves(b *testing.B) {
	for _, workers := range []int{1, 8, 32} {
		for _, batch := range []int{1, 32} {
			b.Run(fmt.Sprintf("writers=%d/batch=%d", workers, batch), func(b *testing.B) {
				if workers > 1 && workers%runtime.GOMAXPROCS(0) != 0 {
					b.Skip("use -cpu=8 (or a divisor of 8) for exact worker counts")
				}
				c := testConfig(artifactDir(b))
				c.BufferPoolPages = 4096
				c.GroupCommitDelay = 200 * time.Microsecond
				c.MaxWALBytes = 1 << 60
				db := openIOBenchDB(b, c, ioBenchOptions{workers: 4, depth: 256})
				b.Cleanup(func() { must(b, db.Close()) })
				value := make([]byte, 100)
				rng := rand.New(rand.NewPCG(23, 41))
				for i := range value {
					value[i] = byte(rng.Uint32())
				}
				key := make([]byte, 16)
				seed := beginTest(b, db, false)
				for i := range 8192 {
					binary.BigEndian.PutUint64(key[8:], uint64(i))
					putTest(b, seed, key, value)
				}
				must(b, seed.Commit())
				must(b, db.pool.flush())
				keys := make([][][]byte, workers)
				leaves := make(map[uint64]bool)
				for i := range workers {
					binary.BigEndian.PutUint64(key[8:], uint64((2*i+1)*8192/(2*workers)))
					leaf, err := db.tree.seek(key)
					must(b, err)
					if leaves[leaf.id] || len(leaf.keys) < batch {
						b.Fatal("fixture does not provide a distinct sufficiently full leaf per worker")
					}
					leaves[leaf.id] = true
					keys[i] = leaf.keys[:batch]
				}
				var worker atomic.Uint64
				var latencyMu sync.Mutex
				latencies := make([]int64, 0, b.N)
				run := func(next func() bool) {
					ownKeys := keys[worker.Add(1)-1]
					samples := make([]int64, 0, b.N/workers+1)
					for next() {
						start := time.Now()
						tx := beginTest(b, db, false)
						for _, key := range ownKeys {
							if _, err := tx.Put(key, value); err != nil {
								_ = tx.Close()
								b.Error(err)
								return
							}
						}
						if err := tx.Commit(); err != nil {
							b.Error(err)
							return
						}
						samples = append(samples, time.Since(start).Nanoseconds())
					}
					latencyMu.Lock()
					latencies = append(latencies, samples...)
					latencyMu.Unlock()
				}
				before := db.Stats()
				b.ReportAllocs()
				b.ResetTimer()
				if workers == 1 {
					i := 0
					run(func() bool { i++; return i <= b.N })
				} else {
					b.SetParallelism(workers / runtime.GOMAXPROCS(0))
					b.RunParallel(func(pb *testing.PB) { run(pb.Next) })
				}
				b.StopTimer()
				if b.Failed() {
					return
				}
				slices.Sort(latencies)
				after := db.Stats()
				b.ReportMetric(float64(b.N*batch)/b.Elapsed().Seconds(), "Put/s")
				b.ReportMetric(float64(after.WALBytes-before.WALBytes)/float64(b.N*batch), "wal-B/Put")
				b.ReportMetric(float64(after.LogSyncs-before.LogSyncs)/float64(b.N), "wal-sync/tx")
				b.ReportMetric(float64(latencies[(len(latencies)-1)*50/100])/1000, "p50-us/tx")
				b.ReportMetric(float64(latencies[(len(latencies)-1)*99/100])/1000, "p99-us/tx")
			})
		}
	}
}
