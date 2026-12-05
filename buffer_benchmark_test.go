package sokv

import (
	"bytes"
	"sync/atomic"
	"testing"
)

// A working set larger than the cache isolates the cost of cold-page refill.
// It keeps real aligned I/O and decoding, but excludes SQL and write conflicts.
func BenchmarkBufferColdMiss(b *testing.B) {
	c := testConfig(artifactDir(b))
	c.BufferPoolPages = 16
	db := openTest(b, c)
	defer func() { must(b, db.Close()) }()
	ids := make([]uint64, 512)
	for i := range ids {
		id, err := db.tree.alloc()
		must(b, err)
		ids[i] = id
		must(b, db.tree.newPage(&diskPage{kind: pageVersion, id: id, payload: bytes.Repeat([]byte{byte(i)}, 7000)}))
		if i%8 == 7 {
			must(b, db.pool.flush())
		}
	}
	var sequence atomic.Uint64
	before := db.Stats().CacheMisses
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			i := sequence.Add(1) % uint64(len(ids))
			pg, err := db.pool.view(ids[i])
			if err != nil || pg.id != ids[i] || len(pg.payload) != 7000 || pg.payload[0] != byte(i) {
				b.Errorf("invalid refill at %d: %v", i, err)
				return
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(db.Stats().CacheMisses-before)/float64(b.N), "misses/op")
}
