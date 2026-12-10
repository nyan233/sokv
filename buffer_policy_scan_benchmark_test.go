//go:build research

package sokv

import (
	"bytes"
	"math/rand/v2"
	"sync/atomic"
	"testing"
	"time"
)

// Unlike HotScan, each caller's cold stream starts at a different offset.
// Keeping both fixtures exposes the effect of cross-caller scan overlap.
func BenchmarkBufferIndependentScan(b *testing.B) {
	const pages = 1024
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
		for _, id := range ids[:96] {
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
		own := worker.Add(1)
		rng := rand.New(rand.NewPCG(own, 117))
		var samples []int64
		for n := 0; pb.Next(); n++ {
			key := rng.IntN(96)
			if n%10 == 0 {
				key = 96 + (int(own)*113+n/10)%(pages-96)
			}
			var start time.Time
			if n%127 == 0 {
				start = time.Now()
			}
			pg, err := db.pool.view(ids[key])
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
}
