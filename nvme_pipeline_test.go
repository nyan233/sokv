//go:build research

package sokv

import (
	"encoding/binary"
	"math/rand/v2"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/nyan233/sokv/internal/directio"
)

// Use -benchtime=1000x for fixed work. Values exceed the packed-version cutoff,
// isolating dirty-cache pressure from small-version page density improvements.
func BenchmarkResearchDirtyEviction(b *testing.B) {
	c := testConfig(artifactDir(b))
	c.BufferPoolPages = 32
	db := openTest(b, c)
	b.Cleanup(func() { must(b, db.Close()) })
	value := make([]byte, 4096)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range value {
		value[i] = byte(rng.Uint32())
	}
	before := db.Stats()
	b.ResetTimer()
	tx := beginTest(b, db, false)
	for i := range b.N {
		key := binary.BigEndian.AppendUint64(nil, uint64(i))
		putTest(b, tx, key, value)
	}
	must(b, tx.Commit())
	b.StopTimer()
	b.ReportMetric(float64(db.Stats().Evictions-before.Evictions)/float64(b.N), "evict/op")
	b.ReportMetric(float64(db.Stats().LogSyncs-before.LogSyncs)/float64(b.N), "wal-sync/op")
}

// Fixed 8 MiB data set across formats. With -cpu=1 this is a continuous stream
// of 32 outstanding readers, independent of version-page density and BufferPool.
func BenchmarkResearchStreamPages(b *testing.B) {
	const pages = 1024
	f, err := directio.Open(filepath.Join(artifactDir(b), "stream.data"), 32)
	must(b, err)
	b.Cleanup(func() { must(b, f.Close()) })
	buf := directio.Aligned(PageSize)
	for i := range pages {
		_, err := f.WriteAt(buf, int64(i)*PageSize).Wait()
		must(b, err)
	}
	must(b, f.Sync())
	var workers atomic.Uint64
	b.SetParallelism(32)
	b.SetBytes(PageSize)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		buf := directio.Aligned(PageSize)
		page := workers.Add(1)
		for pb.Next() {
			page = (page + 97) % pages
			n, err := f.ReadAt(buf, int64(page)*PageSize).Wait()
			if err != nil || n != PageSize {
				b.Errorf("read n=%d err=%v", n, err)
				return
			}
		}
	})
	b.StopTimer()
}

// Use -benchtime=1024x. This complements the space probe with durable transaction
// time, including the CPU cost of repeatedly logging shared packed-page images.
func BenchmarkResearchSmallRecordWrites(b *testing.B) {
	c := testConfig(artifactDir(b))
	c.BufferPoolPages = 2048
	db := openTest(b, c)
	b.Cleanup(func() { must(b, db.Close()) })
	rng := rand.New(rand.NewPCG(1, 2))
	before := db.Stats()
	b.ReportAllocs()
	b.ResetTimer()
	tx := beginTest(b, db, false)
	for i := range b.N {
		key := make([]byte, 16)
		binary.BigEndian.PutUint64(key[8:], uint64(i))
		value := make([]byte, 100)
		for j := range value {
			value[j] = byte(rng.Uint32())
		}
		putTest(b, tx, key, value)
	}
	must(b, tx.Commit())
	b.StopTimer()
	b.ReportMetric(float64(db.Stats().LogSyncs-before.LogSyncs)/float64(b.N), "wal-sync/op")
}
