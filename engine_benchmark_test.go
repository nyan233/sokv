package sokv

import (
	"context"
	"encoding/binary"
	"sync/atomic"
	"testing"
)

func BenchmarkBLinkReadCommitted(b *testing.B) {
	db := openTest(b, testConfig(artifactDir(b)))
	b.Cleanup(func() {
		if e := db.Close(); e != nil {
			b.Error(e)
		}
	})
	seed := beginTest(b, db, ReadCommitted, false)
	for i := uint64(0); i < 512; i++ {
		putTest(b, seed, binary.BigEndian.AppendUint64(nil, i), []byte("value"))
	}
	must(b, seed.Commit())
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		tx, e := db.Begin(context.Background(), ReadCommitted, true)
		if e != nil {
			b.Error(e)
			return
		}
		defer tx.Close()
		var i uint64
		for pb.Next() {
			i++
			_, ok, e := tx.Get(binary.BigEndian.AppendUint64(nil, i%512))
			if e != nil || !ok {
				b.Errorf("Get: found=%v err=%v", ok, e)
				return
			}
		}
	})
}

func BenchmarkBLinkGroupCommit(b *testing.B) {
	db := openTest(b, testConfig(artifactDir(b)))
	b.Cleanup(func() {
		if e := db.Close(); e != nil {
			b.Error(e)
		}
	})
	var next atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			tx, e := db.Begin(context.Background(), ReadCommitted, false)
			if e != nil {
				b.Error(e)
				return
			}
			_, e = tx.Put(binary.BigEndian.AppendUint64(nil, next.Add(1)), []byte("value"))
			if e != nil {
				tx.Close()
				b.Error(e)
				return
			}
			if e = tx.Commit(); e != nil {
				b.Error(e)
				return
			}
		}
	})
}
