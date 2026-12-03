//go:build research

package directio

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

const (
	sharedReadFiles    = 4
	sharedReadFileSize = 16 << 20
	sharedReadSize     = 8 << 10
)

// Run with -cpu=8 for 64 concurrent readers. Each reader has one outstanding
// request. Shared and separate engines get four native workers in total.
func BenchmarkSharedMultiFileRead(b *testing.B) {
	paths := seedSharedReadFiles(b)
	for _, load := range []struct {
		name string
		hot  bool
	}{
		{name: "uniform"},
		{name: "hot_file", hot: true},
	} {
		b.Run(load.name, func(b *testing.B) {
			for _, config := range []struct {
				name             string
				engines, workers int
			}{
				{name: "shared_4", engines: 1, workers: 4},
				{name: "separate_4x1", engines: sharedReadFiles, workers: 1},
				{name: "shared_auto", engines: 1},
			} {
				b.Run(config.name, func(b *testing.B) {
					engines := make([]*Engine, config.engines)
					for i := range engines {
						engines[i] = openSharedReadEngine(b, config.workers)
					}
					var files [sharedReadFiles]*File
					for i, path := range paths {
						f, err := engines[i%len(engines)].Open(path)
						if err != nil {
							b.Fatal(err)
						}
						files[i] = f
					}
					runSharedReads(b, files, load.hot)
					b.ReportMetric(float64(config.engines*cmp.Or(config.workers, DefaultWorkers())), "native-workers")
				})
			}
		})
	}
}

func runSharedReads(b *testing.B, files [sharedReadFiles]*File, hot bool) {
	type read struct{ file, page int }
	rng := rand.New(rand.NewPCG(29, 57))
	reads := make([]read, b.N)
	for i := range reads {
		file := rng.IntN(sharedReadFiles)
		if hot {
			file = 0
			if rng.IntN(5) == 0 {
				file = 1 + rng.IntN(sharedReadFiles-1)
			}
		}
		reads[i] = read{file: file, page: rng.IntN(sharedReadFileSize / sharedReadSize)}
	}
	latencies := make([]time.Duration, len(reads))
	var next atomic.Uint64
	b.SetBytes(sharedReadSize)
	b.ReportAllocs()
	b.SetParallelism(8)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		buf := Aligned(sharedReadSize)
		for pb.Next() {
			i := next.Add(1) - 1
			r := reads[i]
			start := time.Now()
			n, err := files[r.file].ReadAt(buf, int64(r.page)*sharedReadSize).Wait()
			latencies[i] = time.Since(start)
			if n != sharedReadSize || err != nil || binary.LittleEndian.Uint64(buf) != sharedReadSignature(r.file, r.page) {
				b.Errorf("read file %d page %d: n=%d err=%v signature=%#x", r.file, r.page, n, err, binary.LittleEndian.Uint64(buf))
				return
			}
		}
	})
	b.StopTimer()
	if b.Failed() {
		return
	}
	slices.Sort(latencies)
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "IOPS")
	b.ReportMetric(float64(latencies[(len(latencies)-1)*95/100])/float64(time.Microsecond), "p95-us/op")
	b.ReportMetric(float64(latencies[(len(latencies)-1)*99/100])/float64(time.Microsecond), "p99-us/op")
}

func seedSharedReadFiles(b *testing.B) [sharedReadFiles]string {
	b.Helper()
	dir, err := os.MkdirTemp("", "sokv-shared-read-")
	if err != nil {
		b.Fatal(err)
	}
	b.Logf("artifacts: %s", dir)
	e := openSharedReadEngine(b, 1)
	rng := rand.NewChaCha8([32]byte{37, 103, 11})
	buf := Aligned(1 << 20)
	pagesPerBlock := len(buf) / sharedReadSize
	var paths [sharedReadFiles]string
	for file := range paths {
		paths[file] = filepath.Join(dir, fmt.Sprintf("file-%d.data", file))
		f, err := e.Open(paths[file])
		if err != nil {
			b.Fatal(err)
		}
		for block := range sharedReadFileSize / len(buf) {
			rng.Read(buf)
			for page := range pagesPerBlock {
				binary.LittleEndian.PutUint64(buf[page*sharedReadSize:], sharedReadSignature(file, block*pagesPerBlock+page))
			}
			n, err := f.WriteAt(buf, int64(block*len(buf))).Wait()
			if n != len(buf) || err != nil {
				b.Fatalf("seed file %d block %d: n=%d err=%v", file, block, n, err)
			}
		}
		if err := f.Sync(); err != nil {
			b.Fatal(err)
		}
	}
	if err := e.Close(); err != nil {
		b.Fatal(err)
	}
	return paths
}

func sharedReadSignature(file, page int) uint64 {
	return uint64(file+1)<<32 | uint64(page)
}

func openSharedReadEngine(b *testing.B, workers int) *Engine {
	b.Helper()
	e, err := NewEngine(Options{Workers: workers, QueueDepth: 256})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := e.Close(); err != nil {
			b.Error(err)
		}
	})
	return e
}
