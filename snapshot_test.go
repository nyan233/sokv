package sokv

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/nyan233/sokv/internal/directio"
)

func TestVacuumColdPagePublication(t *testing.T) {
	c := testConfig(artifactDir(t))
	c.BufferPoolPages = 16
	db := openTest(t, c)
	seed := beginTest(t, db, false)
	value := bytes.Repeat([]byte("v"), smallVersionLimit+1)
	for i := range 40 {
		putTest(t, seed, []byte(fmt.Sprintf("%04d", i)), value)
	}
	must(t, seed.Commit())
	reader := beginTest(t, db, true)
	rows, err := db.tree.scan(nil, nil)
	must(t, err)
	victim := rows[0].head >> versionSlotBits
	ready, resume := make(chan struct{}), make(chan struct{})
	first := true
	db.vacuumHook = func(phase string) {
		if !first {
			return
		}
		if phase == "freeze-prepare" {
			for range 2 {
				for _, row := range rows[1:] {
					_, e := db.tree.loadVersion(row.head)
					if e != nil {
						t.Error(e)
					}
				}
			}
			db.pool.mu.Lock()
			cached := db.pool.frames[victim] != nil
			db.pool.mu.Unlock()
			if cached {
				t.Error("fixture did not evict the version page")
			}
		}
		if phase == "freeze-pinned" {
			first = false
			close(ready)
			<-resume
		}
	}
	done := make(chan error, 1)
	go func() { _, e := db.Vacuum(); done <- e }()
	<-ready
	got, ok, readErr := reader.Get([]byte("0000"))
	close(resume)
	must(t, <-done)
	must(t, readErr)
	if !ok || !bytes.Equal(got, value) {
		t.Fatal("cold version disappeared during publication")
	}
	must(t, reader.Close())
	must(t, db.Close())
}

func TestSnapshotOwnWritesAndStaleWriterConflict(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	seed := beginTest(t, db, false)
	putTest(t, seed, []byte("key"), []byte("old"))
	must(t, seed.Commit())
	old := beginTest(t, db, false)
	writer := beginTest(t, db, false)
	putTest(t, writer, []byte("key"), []byte("new"))
	putTest(t, writer, []byte("insert"), []byte("own"))
	getTest(t, writer, []byte("insert"), []byte("own"))
	_, _, err := writer.Delete([]byte("key"))
	must(t, err)
	_, ok, err := writer.Get([]byte("key"))
	must(t, err)
	if ok {
		t.Fatal("own tombstone invisible")
	}
	getTest(t, old, []byte("key"), []byte("old"))
	_, ok, err = old.Get([]byte("insert"))
	must(t, err)
	if ok {
		t.Fatal("uncommitted insert visible")
	}
	must(t, writer.Commit())
	getTest(t, old, []byte("key"), []byte("old"))
	_, err = old.Put([]byte("key"), []byte("overwrite"))
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("stale snapshot overwrote a later commit: %v", err)
	}
	must(t, old.Rollback())
	must(t, db.Close())
}

func TestReadersBypassPageWriterAndCheckpointLatches(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	seed := beginTest(t, db, false)
	putTest(t, seed, []byte("key"), []byte("old"))
	must(t, seed.Commit())
	reader := beginTest(t, db, true)
	writer := beginTest(t, db, false)
	putTest(t, writer, []byte("key"), []byte("new"))
	leaf, err := db.tree.seek([]byte("key"))
	must(t, err)
	f, err := db.pool.pin(leaf.id, false)
	must(t, err)
	f.mu.Lock()
	db.checkpointMu.Lock()
	done := make(chan error, 1)
	go func() {
		v, ok, e := reader.Get([]byte("key"))
		if e == nil && (!ok || string(v) != "old") {
			e = errors.New("wrong snapshot")
		}
		done <- e
	}()
	var readErr error
	select {
	case readErr = <-done:
	case <-time.After(2 * time.Second):
		readErr = errors.New("reader waited on a writer latch")
	}
	db.checkpointMu.Unlock()
	f.mu.Unlock()
	db.pool.unpin(f)
	must(t, readErr)
	must(t, writer.Commit())
	getTest(t, reader, []byte("key"), []byte("old"))
	must(t, reader.Close())
	must(t, db.Close())
}

func TestDifferentLeafWritersProceedIndependently(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	seed := beginTest(t, db, false)
	for i := range 50 {
		putTest(t, seed, longKey(i), []byte("seed"))
	}
	must(t, seed.Commit())
	a := beginTest(t, db, false)
	b := beginTest(t, db, false)
	f, _, err := db.tree.atLevel(longKey(0), 0)
	must(t, err)
	done := make(chan error, 1)
	go func() { _, e := b.Put(longKey(49), []byte("independent")); done <- e }()
	var writeErr error
	select {
	case writeErr = <-done:
	case <-time.After(2 * time.Second):
		writeErr = errors.New("different-leaf writer was serialized")
	}
	db.tree.release(f)
	must(t, writeErr)
	putTest(t, a, longKey(0), []byte("own"))
	must(t, a.Commit())
	must(t, b.Commit())
	must(t, db.Close())
}

func TestCompressedPageRedoPreservesImages(t *testing.T) {
	if PageSize != 8192 {
		t.Fatalf("page size=%d", PageSize)
	}
	for _, random := range []bool{false, true} {
		payload := make([]byte, PageSize-pageHeaderSize-32)
		if random {
			_, err := rand.Read(payload)
			must(t, err)
		} else {
			copy(payload, []byte("small value"))
		}
		p := &diskPage{kind: pageVersion, id: 7, lsn: 9, payload: payload}
		data, err := encodePage(p)
		must(t, err)
		encoded := encodeLog(logRecord{Kind: logSystem, LSN: 9, Page: 7, Data: data})
		if len(encoded)%directio.Alignment != 0 {
			t.Fatal("unaligned WAL")
		}
		if !random && len(encoded) != directio.Alignment {
			t.Fatalf("small image occupies %d bytes", len(encoded))
		}
		decoded, err := decodeLog(encoded)
		must(t, err)
		if !bytes.Equal(decoded.Data, data) {
			t.Fatal("redo image changed after compression")
		}
	}
}

func TestWritersContinueDuringWALCopy(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	seed := beginTest(t, db, false)
	putTest(t, seed, []byte("key"), []byte("value"))
	must(t, seed.Commit())
	copied, resume := make(chan struct{}), make(chan struct{})
	db.vacuumHook = func(phase string) {
		if phase == "copy" {
			select {
			case <-copied:
			default:
				close(copied)
				<-resume
			}
		}
	}
	vacuumDone := make(chan error, 1)
	go func() { _, e := db.Vacuum(); vacuumDone <- e }()
	<-copied
	writerDone := make(chan error, 1)
	go func() {
		tx, e := db.Begin(nil, false)
		if e == nil {
			_, e = tx.Put([]byte("concurrent"), []byte("ok"))
			if e == nil {
				e = tx.Commit()
			} else {
				tx.Close()
			}
		}
		writerDone <- e
	}()
	var err error
	select {
	case err = <-writerDone:
	case <-time.After(2 * time.Second):
		err = errors.New("writer waited for bulk WAL copying")
	}
	close(resume)
	must(t, <-vacuumDone)
	must(t, err)
	must(t, db.Close())
	db = openTest(t, db.config)
	reader := beginTest(t, db, true)
	getTest(t, reader, []byte("concurrent"), []byte("ok"))
	must(t, reader.Close())
	must(t, db.Close())
}
