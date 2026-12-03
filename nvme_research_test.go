//go:build research

package sokv

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"testing"

	"github.com/nyan233/sokv/internal/directio"
)

// These opt-in measurements diagnose the current engine; they do not implement
// a paper's design or claim NVMe throughput on platforms other than the host.
// Artifacts are retained under the same no-deletion policy as the engine tests.
func TestResearchSmallRecordFootprint(t *testing.T) {
	const count, keySize, valueSize = 1024, 16, 100
	c := testConfig(artifactDir(t))
	c.BufferPoolPages = 2048
	db := openTest(t, c)
	defer func() { must(t, db.Close()) }()
	before, firstPage := db.Stats(), db.tree.next.Load()
	tx := beginTest(t, db, false)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range count {
		key := make([]byte, keySize)
		binary.BigEndian.PutUint64(key[8:], uint64(i))
		value := make([]byte, valueSize)
		for j := range value {
			value[j] = byte(rng.Uint32())
		}
		putTest(t, tx, key, value)
	}
	must(t, tx.Commit())
	must(t, db.pool.flush())
	after := db.Stats()
	allocated := (db.tree.next.Load() - firstPage) * PageSize
	walBytes := after.WALBytes - before.WALBytes
	logical := count * (keySize + valueSize)
	t.Logf("records=%d key_B=%d value_B=%d logical_B=%d allocated_data_B=%d data_B_per_record=%.2f allocation_ratio=%.2f WAL_B=%d WAL_B_per_record=%.2f WAL_ratio=%.2f splits=%d",
		count, keySize, valueSize, logical, allocated, float64(allocated)/count, float64(allocated)/float64(logical),
		walBytes, float64(walBytes)/count, float64(walBytes)/float64(logical), after.TreeSplits-before.TreeSplits)
}

func researchSeed(b *testing.B) (*DB, [][]byte) {
	b.Helper()
	c := testConfig(artifactDir(b))
	c.BufferPoolPages = 2048
	db := openIOBenchDB(b, c, ioBenchOptions{depth: 128})
	b.Cleanup(func() { must(b, db.Close()) })
	keys := make([][]byte, 1024)
	tx := beginTest(b, db, false)
	for i := range keys {
		keys[i] = make([]byte, 16)
		binary.BigEndian.PutUint64(keys[i][8:], uint64(i))
		putTest(b, tx, keys[i], bytes.Repeat([]byte{byte(i)}, 100))
	}
	must(b, tx.Commit())
	must(b, db.pool.flush())
	return db, keys
}

func BenchmarkResearchResidentGet(b *testing.B) {
	db, keys := researchSeed(b)
	before := db.Stats()
	var worker atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		tx := beginTest(b, db, true)
		defer func() { must(b, tx.Close()) }()
		i := int(worker.Add(1))
		for pb.Next() {
			i = (i + 97) % len(keys)
			v, found, err := tx.Get(keys[i])
			if err != nil || !found || len(v) != 100 || v[0] != byte(i) {
				b.Errorf("Get: found=%v length=%d err=%v", found, len(v), err)
				return
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(db.Stats().CacheMisses-before.CacheMisses)/float64(b.N), "miss/op")
}

func BenchmarkResearchAsyncPages(b *testing.B) {
	db, _ := researchSeed(b)
	pages := db.tree.next.Load()
	for _, depth := range []int{1, 8, 32} {
		b.Run(fmt.Sprintf("outstanding=%d", depth), func(b *testing.B) {
			buffers := make([][]byte, depth)
			futures := make([]directio.Future, depth)
			for i := range buffers {
				buffers[i] = directio.Aligned(PageSize)
			}
			var page uint64
			b.SetBytes(int64(depth * PageSize))
			b.ResetTimer()
			for range b.N {
				for i := range buffers {
					page = (page + 97) % pages
					futures[i] = db.pool.file.ReadAt(buffers[i], int64(page)*PageSize)
				}
				for _, future := range futures {
					n, err := future.Wait()
					if err != nil || n != PageSize {
						b.Fatalf("read: n=%d err=%v", n, err)
					}
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(b.N)*float64(depth)/b.Elapsed().Seconds(), "reads/s")
		})
	}
}
