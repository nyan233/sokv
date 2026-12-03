//go:build research

package sokv

import (
	"bytes"
	"encoding/binary"
	"testing"
)

// Compare sharing versus fixed partitioning at the SAME total page budget.
// The hot file has 96 dedicated value pages; the cold file has only one key.
// This measures the benefit of lending unused capacity, not a universal speedup.
func BenchmarkInstanceHotFileBudget(b *testing.B) {
	for _, shared := range []bool{false, true} {
		name := "separate_64_plus_64"
		if shared {
			name = "shared_128"
		}
		b.Run(name, func(b *testing.B) {
			pages := 64
			if shared {
				pages = 128
			}
			hotInstance := testInstance(b, pages)
			coldInstance := hotInstance
			if !shared {
				coldInstance = testInstance(b, pages)
			}
			hot := instanceFile(b, hotInstance, instanceConfig(b, "hot"))
			cold := instanceFile(b, coldInstance, instanceConfig(b, "cold"))
			keys := make([][]byte, 96)
			value := bytes.Repeat([]byte{17}, 4096)
			seed := beginTest(b, hot, false)
			for n := range keys {
				keys[n] = binary.BigEndian.AppendUint64(nil, uint64(n))
				putTest(b, seed, keys[n], value)
			}
			must(b, seed.Commit())
			seed = beginTest(b, cold, false)
			putTest(b, seed, []byte("cold"), value)
			must(b, seed.Commit())
			must(b, hot.pool.flush())
			must(b, cold.pool.flush())
			reader := beginTest(b, hot, true)
			b.Cleanup(func() { must(b, reader.Close()) })
			before := hot.Stats()
			b.ReportAllocs()
			b.ResetTimer()
			for n := range b.N {
				got, found, err := reader.Get(keys[(n*37)%len(keys)])
				if err != nil || !found || len(got) != len(value) || got[0] != 17 {
					b.Fatalf("Get: found=%t length=%d error=%v", found, len(got), err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(hot.Stats().CacheMisses-before.CacheMisses)/float64(b.N), "miss/Get")
		})
	}
}
