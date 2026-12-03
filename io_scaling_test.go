//go:build research

package sokv

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nyan233/sokv/internal/directio"
)

type ioBenchOptions struct{ workers, depth int }

var ioBenchMatrix = []ioBenchOptions{{1, 64}, {1, 256}, {4, 64}, {4, 256}}

func (o ioBenchOptions) name() string { return fmt.Sprintf("workers=%d/qd=%d", o.workers, o.depth) }
func ioBenchOpen(path string, o ioBenchOptions) (*directio.File, error) {
	return directio.OpenWithOptions(path, directio.Options{Workers: o.workers, QueueDepth: o.depth})
}
func openIOBenchDB(b *testing.B, c Config, o ioBenchOptions) *DB {
	b.Helper()
	instance, err := NewInstance(InstanceConfig{IOWorkers: o.workers, QueueDepth: o.depth})
	must(b, err)
	b.Cleanup(func() { must(b, instance.Close()) })
	db, err := instance.Open(c)
	must(b, err)
	return db
}

// Each workload mixes foreground reads and writeback through one native
// engine. Reads target an immutable region so data verification is independent
// of concurrent writes. Initialization and the final durability fence are untimed.
func BenchmarkSharedNativeIO(b *testing.B) {
	for _, files := range []int{1, 4} {
		for _, workers := range []struct {
			name  string
			count int
		}{{"4", 4}, {"auto", 0}} {
			b.Run(fmt.Sprintf("files=%d/workers=%s", files, workers.name), func(b *testing.B) {
				benchmarkSharedNativeIO(b, files, workers.count)
			})
		}
	}
}

func benchmarkSharedNativeIO(b *testing.B, count, workers int) {
	const pagesPerRegion = 128
	engine, err := directio.NewEngine(directio.Options{Workers: workers})
	must(b, err)
	b.Cleanup(func() { must(b, engine.Close()) })
	dir := artifactDir(b)
	files := make([]*directio.File, count)
	seed := directio.Aligned(2 * pagesPerRegion * PageSize)
	for page := range pagesPerRegion {
		seed[page*PageSize] = byte(page + 1)
	}
	for i := range files {
		files[i], err = engine.Open(filepath.Join(dir, fmt.Sprintf("%d.data", i)))
		must(b, err)
		must(b, writeAligned(files[i], seed, 0))
		must(b, files[i].Sync())
	}
	var client atomic.Uint64
	var latenciesMu sync.Mutex
	var foregroundLatencies []int64
	b.SetBytes(PageSize)
	b.SetParallelism(16)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		rng := rand.New(rand.NewPCG(client.Add(1), 17))
		buf := directio.Aligned(PageSize)
		var latencies []int64
		for pb.Next() {
			x := rng.Uint64()
			file := files[(x>>3)%uint64(count)]
			page := (x >> 8) % pagesPerRegion
			if x&7 == 0 {
				start := time.Now()
				n, err := file.ReadAt(buf, int64(page*PageSize)).Wait()
				latencies = append(latencies, time.Since(start).Nanoseconds())
				if n != PageSize || err != nil || buf[0] != byte(page+1) {
					b.Errorf("foreground read: n=%d err=%v", n, err)
					return
				}
				continue
			}
			if n, err := file.BulkWriteAt(buf, int64((pagesPerRegion+page)*PageSize)).Wait(); n != PageSize || err != nil {
				b.Errorf("bulk write: n=%d err=%v", n, err)
				return
			}
		}
		latenciesMu.Lock()
		foregroundLatencies = append(foregroundLatencies, latencies...)
		latenciesMu.Unlock()
	})
	b.StopTimer()
	for _, f := range files {
		must(b, f.Sync())
	}
	if reads := len(foregroundLatencies); reads != 0 {
		slices.Sort(foregroundLatencies)
		b.ReportMetric(float64(foregroundLatencies[(reads-1)*99/100])/1000, "p99-us/foreground-read")
	}
}

// Fixed 256 MiB file, 8 KiB operations and 1024 caller goroutines at -cpu=8.
// The requested Linux windows are 64,256,256,1024; Darwin caps each at 16.
// Initialization is excluded; the write variant includes its final Sync.
func BenchmarkIOScalingRaw(b *testing.B) {
	const fileBytes = 256 * 1024 * 1024
	path := os.Getenv("SOKV_IO_RAW_FIXTURE")
	seed := path == ""
	if seed {
		path = filepath.Join(artifactDir(b), "raw.data")
	}
	block := directio.Aligned(1024 * 1024)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < len(block); i += 8 {
		binary.LittleEndian.PutUint64(block[i:], rng.Uint64())
	}
	if seed {
		f, err := directio.Open(path, 64)
		must(b, err)
		for off := 0; off < fileBytes; off += len(block) {
			n, err := f.WriteAt(block, int64(off)).Wait()
			must(b, err)
			if n != len(block) {
				b.Fatal("short seed write")
			}
		}
		must(b, f.Sync())
		must(b, f.Close())
	}
	for _, write := range []bool{false, true} {
		kind := "read"
		if write {
			kind = "write"
		}
		b.Run(kind, func(b *testing.B) {
			for _, o := range ioBenchMatrix {
				b.Run(o.name(), func(b *testing.B) {
					f, err := ioBenchOpen(path, o)
					must(b, err)
					defer func() { must(b, f.Close()) }()
					var worker atomic.Uint64
					b.SetParallelism(128)
					b.SetBytes(PageSize)
					b.ResetTimer()
					b.RunParallel(func(pb *testing.PB) {
						buf := directio.Aligned(PageSize)
						rng := rand.New(rand.NewPCG(worker.Add(1), 17))
						for pb.Next() {
							page := rng.Uint64() % (fileBytes / PageSize)
							from := int(page%(uint64(len(block))/PageSize)) * PageSize
							var future directio.Future
							if write {
								copy(buf, block[from:from+PageSize])
								future = f.WriteAt(buf, int64(page)*PageSize)
							} else {
								future = f.ReadAt(buf, int64(page)*PageSize)
							}
							n, err := future.Wait()
							if err != nil || n != PageSize || !bytes.Equal(buf[:8], block[from:from+8]) {
								b.Errorf("I/O n=%d err=%v", n, err)
								return
							}
						}
					})
					if write {
						must(b, f.Sync())
					}
					b.StopTimer()
					b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "IOPS")
				})
			}
		})
	}
}

// Point reads from a fixed 32 MiB value-page working set with a 2 MiB cache.
// 128 clients at -cpu=8; each owns one Begin snapshot. Seeding/open excluded.
func BenchmarkIOScalingKVRead(b *testing.B) {
	const count = 4096
	dir := os.Getenv("SOKV_IO_READ_FIXTURE")
	if dir == "" {
		dir = artifactDir(b)
		c := testConfig(dir)
		c.GroupCommitDelay = 200 * time.Microsecond
		c.BufferPoolPages = 8192
		db := openIOBenchDB(b, c, ioBenchOptions{1, 64})
		tx := beginTest(b, db, false)
		value := make([]byte, 4096)
		rng := rand.New(rand.NewPCG(1, 2))
		for i := range value {
			value[i] = byte(rng.Uint32())
		}
		for i := range count {
			binary.BigEndian.PutUint64(value, uint64(i))
			putTest(b, tx, binary.BigEndian.AppendUint64(nil, uint64(i)), value)
		}
		must(b, tx.Commit())
		_, err := db.Vacuum()
		must(b, err)
		must(b, db.Close())
	}
	for _, o := range ioBenchMatrix {
		b.Run(o.name(), func(b *testing.B) {
			c := testConfig(dir)
			c.GroupCommitDelay = 200 * time.Microsecond
			c.BufferPoolPages = 256
			db := openIOBenchDB(b, c, o)
			defer func() { must(b, db.Close()) }()
			before := db.Stats()
			var worker atomic.Uint64
			b.SetParallelism(16)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				tx := beginTest(b, db, true)
				defer func() { must(b, tx.Close()) }()
				rng := rand.New(rand.NewPCG(worker.Add(1), 19))
				key := make([]byte, 8)
				for pb.Next() {
					i := rng.Uint64() % count
					binary.BigEndian.PutUint64(key, i)
					value, ok, err := tx.Get(key)
					if err != nil || !ok || len(value) != 4096 || binary.BigEndian.Uint64(value) != i {
						b.Errorf("Get found=%v err=%v", ok, err)
						return
					}
				}
			})
			b.StopTimer()
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "Get/s")
			b.ReportMetric(float64(db.Stats().CacheMisses-before.CacheMisses)/float64(b.N), "miss/op")
		})
	}
}

// Fixed operation count (use -benchtime=4096x): 32 concurrent durable single-key
// transactions, disjoint keys, 4 KiB values, 256 frames and no conflict retries.
func BenchmarkIOScalingKVWrite(b *testing.B) {
	for _, o := range ioBenchMatrix {
		b.Run(o.name(), func(b *testing.B) {
			c := testConfig(artifactDir(b))
			c.GroupCommitDelay = 200 * time.Microsecond
			c.BufferPoolPages = 256
			db := openIOBenchDB(b, c, o)
			defer func() { must(b, db.Close()) }()
			value := make([]byte, 4096)
			rng := rand.New(rand.NewPCG(3, 7))
			for i := range value {
				value[i] = byte(rng.Uint32())
			}
			var next atomic.Uint64
			before := db.Stats()
			b.SetParallelism(4)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					tx := beginTest(b, db, false)
					_, err := tx.Put(binary.BigEndian.AppendUint64(nil, next.Add(1)), value)
					if err != nil {
						tx.Close()
						b.Error(err)
						return
					}
					if err := tx.Commit(); err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.StopTimer()
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "commit/s")
			b.ReportMetric(float64(db.Stats().LogSyncs-before.LogSyncs)/float64(b.N), "wal-sync/op")
		})
	}
}
