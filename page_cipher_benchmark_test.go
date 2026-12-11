package sokv

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func BenchmarkPageCipher(b *testing.B) {
	c, err := newPageCipher(cipherTestKey(), [32]byte{7})
	must(b, err)
	plain, err := encodePage(&diskPage{kind: pageOverflow, id: 3, payload: bytes.Repeat([]byte{19}, PageSize-pageHeaderSize)})
	must(b, err)
	sealed := bytes.Clone(plain)
	must(b, c.sealPage(sealed, 3))
	for _, op := range []string{"seal", "open"} {
		b.Run(op, func(b *testing.B) {
			buf := make([]byte, PageSize)
			b.SetBytes(PageSize)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if op == "seal" {
					copy(buf, plain)
					err = c.sealPage(buf, 3)
				} else {
					copy(buf, sealed)
					err = c.openPage(buf, 3)
				}
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Fixed 256-byte values, 16 rows/commit; reads cover both resident and evicted
// pages. Each sub-benchmark gets its own retained DB and preserves real syncs.
func BenchmarkEncryption(b *testing.B) {
	for _, mode := range []string{"plain", "aes256gcm"} {
		for _, workload := range []string{"write16", "read-miss", "read-hit"} {
			b.Run(mode+"/"+workload, func(b *testing.B) {
				cfg := testConfig(artifactDir(b))
				if mode == "aes256gcm" {
					cfg.EncryptionKey = cipherTestKey()
				}
				cfg.BufferPoolPages = 32
				db := openTest(b, cfg)
				b.Cleanup(func() { must(b, db.Close()) })
				value := bytes.Repeat([]byte{31}, 256)
				key := make([]byte, 8)
				for start := 0; start < 4096; start += 128 {
					tx := beginTest(b, db, false)
					for i := start; i < start+128; i++ {
						binary.BigEndian.PutUint64(key, uint64(i))
						putTest(b, tx, key, value)
					}
					must(b, tx.Commit())
				}
				_, err := db.Vacuum()
				must(b, err)
				var reader *Transaction
				if workload != "write16" {
					reader = beginTest(b, db, true)
					b.Cleanup(func() { must(b, reader.Close()) })
					getTest(b, reader, make([]byte, 8), value)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if workload == "write16" {
						tx := beginTest(b, db, false)
						for j := range 16 {
							binary.BigEndian.PutUint64(key, uint64((i*16+j)%4096))
							putTest(b, tx, key, value)
						}
						must(b, tx.Commit())
					} else {
						id := uint64(0)
						if workload == "read-miss" {
							id = (uint64(i) * 0x9e3779b97f4a7c15) >> 52
						}
						binary.BigEndian.PutUint64(key, id)
						getTest(b, reader, key, value)
					}
				}
				b.StopTimer()
			})
		}
	}
}
