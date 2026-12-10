//go:build research

package sokv

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
	"sync"
	"testing"
)

// Identical fixture is run against the saved pre-sharding source and this build.
// One file, eight callers, independent keys; each op is a committed transaction.
func BenchmarkBucketWrites(b *testing.B) {
	for _, pages := range []int{128, 4096} {
		for _, tables := range []int{1, 8, 32} {
			for _, batch := range []int{1, 64} {
				b.Run(fmt.Sprintf("pages=%d/buckets=%d/batch=%d", pages, tables, batch), func(b *testing.B) {
					db := bufferPolicyDB(b, pages)
					names := make([][]byte, tables)
					tx, err := db.Begin(context.Background(), false)
					must(b, err)
					for n := range names {
						names[n] = []byte(fmt.Sprintf("table_%03d", n))
						_, err = tx.CreateBucket(names[n])
						must(b, err)
					}
					must(b, tx.Commit())
					must(b, db.pool.flush())
					workers := runtime.GOMAXPROCS(0)
					value := bytes.Repeat([]byte("v"), 256)
					before := db.Stats()
					profile := os.Getenv("SOKV_BUCKET_MUTEX")
					if profile != "" {
						runtime.SetMutexProfileFraction(1)
					}
					b.ReportAllocs()
					b.ResetTimer()
					var wg sync.WaitGroup
					for w := range workers {
						wg.Add(1)
						go func() {
							defer wg.Done()
							var serial uint64
							for iteration := w; iteration < b.N; iteration += workers {
								tx, err := db.Begin(context.Background(), false)
								if err != nil {
									b.Error(err)
									return
								}
								bucket, err := tx.Bucket(names[(w+int(serial)*workers)%tables])
								if err == nil {
									for n := range batch {
										key := binary.BigEndian.AppendUint64(nil, uint64(w))
										key = binary.BigEndian.AppendUint64(key, serial*uint64(batch)+uint64(n))
										if _, err = bucket.Put(key, value); err != nil {
											break
										}
									}
								}
								if err == nil {
									err = tx.Commit()
								}
								_ = tx.Close()
								if err != nil {
									b.Error(err)
									return
								}
								serial++
							}
						}()
					}
					wg.Wait()
					b.StopTimer()
					b.ReportMetric(float64(b.N*batch)/b.Elapsed().Seconds(), "rows/s")
					after := db.Stats()
					b.ReportMetric(float64(after.CacheMisses-before.CacheMisses)/float64(b.N*batch), "misses/row")
					if profile != "" {
						runtime.SetMutexProfileFraction(0)
						file, err := os.Create(profile)
						must(b, err)
						must(b, pprof.Lookup("mutex").WriteTo(file, 0))
						must(b, file.Close())
					}
					if after.CachedPages > pages {
						b.Fatal("page budget exceeded")
					}
					// Verify every committed row before closing. No setup/verification in timing.
					read, err := db.Begin(context.Background(), true)
					must(b, err)
					count := 0
					for _, name := range names {
						bucket, err := read.Bucket(name)
						must(b, err)
						rows, err := bucket.Scan(nil, nil)
						must(b, err)
						count += len(rows)
					}
					must(b, read.Close())
					if count != b.N*batch {
						b.Fatalf("committed rows=%d, want %d", count, b.N*batch)
					}
				})
			}
		}
	}
}
