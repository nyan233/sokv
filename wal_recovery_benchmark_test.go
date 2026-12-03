//go:build research

package sokv

import (
	"encoding/binary"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

// 8192 committed 16-byte keys/100-byte values; WAL is forced but data pages
// have not been flushed. Fixture generation/copy and Close are untimed. Open
// includes analysis, redo, data Sync, allocator reconstruction and orphan sweep.
// This benchmark also compiles against the full-image WAL baseline.
func BenchmarkWALRecovery(b *testing.B) {
	b.StopTimer()
	c := testConfig(artifactDir(b))
	c.BufferPoolPages = 2048
	c.MaxWALBytes = 1 << 60
	db := openTest(b, c)
	tx := beginTest(b, db, false)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range 8192 {
		key := make([]byte, 16)
		binary.BigEndian.PutUint64(key[8:], uint64(i))
		value := make([]byte, 100)
		for j := range value {
			value[j] = byte(rng.Uint32())
		}
		putTest(b, tx, key, value)
	}
	must(b, tx.Commit())
	files := make(map[string][]byte)
	for _, suffix := range []string{"data", "wal", "wal.alt", "control"} {
		data, err := os.ReadFile(filepath.Join(c.RootDir, c.Name+"."+suffix))
		must(b, err)
		files[suffix] = data
	}
	must(b, db.Close())
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		c.RootDir = artifactDir(b)
		for suffix, data := range files {
			must(b, os.WriteFile(filepath.Join(c.RootDir, c.Name+"."+suffix), data, 0600))
		}
		b.StartTimer()
		db = openTest(b, c)
		b.StopTimer()
		reader := beginTest(b, db, true)
		rows, err := reader.Scan(nil, nil)
		must(b, err)
		if len(rows) != 8192 {
			b.Fatalf("recovered %d rows", len(rows))
		}
		must(b, reader.Close())
		must(b, db.Close())
	}
}
