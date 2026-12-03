//go:build research

package sokv

import (
	"context"
	"encoding/binary"
	"math/rand/v2"
	"testing"
)

// Uses only the pre-Instance public API so the identical fixture runs on the
// parent revision. Four file caps of 512 pages bound both cases to 2048 pages.
// Use fixed work: -benchtime=8192x -cpu=8. Timing includes one commit per file.
func BenchmarkInstanceParallelFileWrites(b *testing.B) {
	const files = 4
	dbs := make([]*DB, files)
	for n := range files {
		c := testConfig(artifactDir(b))
		c.BufferPoolPages = 512
		dbs[n] = openTest(b, c)
		b.Cleanup(func() { must(b, dbs[n].Close()) })
	}
	start, done := make(chan struct{}), make(chan error, files)
	for n, db := range dbs {
		go func() {
			rng := rand.New(rand.NewPCG(uint64(n), 2))
			<-start
			done <- func() error {
				tx, err := db.Begin(context.Background(), false)
				if err != nil {
					return err
				}
				defer tx.Close()
				for key := n; key < b.N; key += files {
					value := make([]byte, 100)
					for j := range value {
						value[j] = byte(rng.Uint32())
					}
					if _, err = tx.Put(binary.BigEndian.AppendUint64(nil, uint64(key)), value); err != nil {
						return err
					}
				}
				return tx.Commit()
			}()
		}()
	}
	b.ReportAllocs()
	b.ResetTimer()
	close(start)
	var first error
	for range files {
		if err := <-done; err != nil && first == nil {
			first = err
		}
	}
	b.StopTimer()
	must(b, first)
}
