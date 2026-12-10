//go:build research

package sokv

import (
	"bytes"
	"context"
	"encoding/binary"
	"math/rand/v2"
	"runtime"
	"sync"
	"testing"
	"time"
)

// Fixed per-worker operation counts/seeds. Phase barriers make synchronous hot
// shifts explicit; StaggeredShift offsets each worker's switch by 509 accesses.
// OS interleaving is intentionally free, so physical I/O is measured separately
// from the identical sequential policy replay in TestBufferPolicyTrace.
func fixedPageKey(workload string, own, n, pages int, rng *rand.Rand) int {
	key := rng.IntN(pages)
	if workload == "HotScan" || workload == "HotShift" || workload == "IndependentScan" || workload == "StaggeredShift" {
		if n%10 != 0 {
			key = rng.IntN(96)
			phase := n / 4096
			if workload == "StaggeredShift" {
				phase = (n + own*509) / 4096
			}
			if (workload == "HotShift" || workload == "StaggeredShift") && phase%2 == 1 {
				key += 512
			}
		} else {
			offset := 0
			if workload == "IndependentScan" {
				offset = (own + 1) * 113
			}
			key = 96 + (offset+n/10)%(pages-96)
		}
	}
	return key
}

func fixedWorkerCount(total, own, workers int) int {
	n := total / workers
	if own < total%workers {
		n++
	}
	return n
}

func BenchmarkBufferFixed(b *testing.B) {
	for _, workload := range []string{"ResidentRead", "ResidentPin", "HotScan", "HotShift", "IndependentScan", "StaggeredShift", "ColdRandom"} {
		b.Run(workload, func(b *testing.B) {
			pages := 1024
			if workload == "ResidentRead" || workload == "ResidentPin" {
				pages = 64
			}
			db := bufferPolicyDB(b, 128)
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
			for range 64 {
				for _, id := range ids[:min(pages, 96)] {
					_, err := db.pool.view(id)
					must(b, err)
				}
			}
			workers := runtime.GOMAXPROCS(0)
			keys := make([][]int, workers)
			for own := range workers {
				rng := rand.New(rand.NewPCG(uint64(own+1), 117))
				keys[own] = make([]int, fixedWorkerCount(b.N, own, workers))
				for n := range keys[own] {
					keys[own][n] = fixedPageKey(workload, own, n, pages, rng)
				}
			}
			phaseSize := 4096
			if pages == 64 {
				phaseSize = max(1, b.N)
			}
			var latency bufferPolicySamples
			before := db.Stats()
			b.ReportAllocs()
			b.ResetTimer()
			for from := 0; from < len(keys[0]); from += phaseSize {
				var wg sync.WaitGroup
				for own := range workers {
					wg.Add(1)
					go func() {
						defer wg.Done()
						var samples []int64
						for n := from; n < min(from+phaseSize, len(keys[own])); n++ {
							key := keys[own][n]
							var start time.Time
							if (n+own*17)%127 == 0 {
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
								b.Errorf("page %d: %v", key, err)
								return
							}
							if !start.IsZero() {
								samples = append(samples, time.Since(start).Nanoseconds())
							}
						}
						latency.add(samples)
					}()
				}
				wg.Wait()
			}
			b.StopTimer()
			latency.report(b, before, db.Stats())
		})
	}
}

func BenchmarkBufferFixedKV(b *testing.B) {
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
			workers := runtime.GOMAXPROCS(0)
			var latency bufferPolicySamples
			before := db.Stats()
			b.ReportAllocs()
			b.ResetTimer()
			var wg sync.WaitGroup
			for own := range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					rng := rand.New(rand.NewPCG(uint64(own), 211))
					var samples []int64
					for n := range fixedWorkerCount(b.N, own, workers) {
						key := rng.IntN(count/workers)*workers + own
						write := workload == "Mixed" && n%10 == 0
						var start time.Time
						if (n+own*17)%127 == 0 {
							start = time.Now()
						}
						tx, err := db.Begin(context.Background(), !write)
						if err == nil {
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
							if err == nil {
								err = closeErr
							}
						}
						if err != nil {
							b.Error(err)
							return
						}
						if !start.IsZero() {
							samples = append(samples, time.Since(start).Nanoseconds())
						}
					}
					latency.add(samples)
				}()
			}
			wg.Wait()
			b.StopTimer()
			latency.report(b, before, db.Stats())
		})
	}
}
