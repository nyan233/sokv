package sokv

import (
	"bytes"
	"testing"
)

func TestWALIndexAppendAfterRepeatedRotation(t *testing.T) {
	c := testConfig(artifactDir(t))
	c.MaxWALBytes = 1 << 60
	db := openTest(t, c)
	w := db.wal
	for round := range 3 {
		var start, last uint64
		for n := range 2500 {
			lsn, err := w.add(logRecord{Kind: logEnd, Tx: uint64(round*2500 + n + 1)})
			must(t, err)
			if n == 0 {
				start = lsn
			}
			last = lsn
		}
		must(t, w.flush(last))
		must(t, db.Checkpoint())
		must(t, db.rotateOnline(start+1200, func(string) {}))
		metadata := w.metadata()
		if len(metadata) == 0 || metadata[0].LSN > start+1200 {
			t.Fatal("rotation discarded required records")
		}
		for n, expected := range metadata {
			if expected.LSN != metadata[0].LSN+uint64(n) {
				t.Fatal("retained metadata is not contiguous")
			}
			got, err := w.record(expected.LSN)
			must(t, err)
			if logMetadata(got).LSN != expected.LSN || got.Tx != expected.Tx || got.Kind != expected.Kind {
				t.Fatalf("record %d changed during rotation", expected.LSN)
			}
		}
	}
	// Normal transaction recovery and checkpoint lookup must also work after
	// multiple partial-head removals followed by further index growth.
	tx := beginTest(t, db, false)
	putTest(t, tx, []byte("after-rotation"), bytes.Repeat([]byte("x"), 1000))
	must(t, tx.Commit())
	must(t, db.Close())
	db = openTest(t, c)
	read := beginTest(t, db, true)
	getTest(t, read, []byte("after-rotation"), bytes.Repeat([]byte("x"), 1000))
	must(t, read.Close())
	must(t, db.Close())
}
