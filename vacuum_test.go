package sokv

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/nyan233/sokv/internal/directio"
)

func TestVacuumReusesPagesAndRecyclesWAL(t *testing.T) {
	c := testConfig(artifactDir(t))
	c.BufferPoolPages = 16
	db := openTest(t, c)
	value := bytes.Repeat([]byte("v"), 2*PageSize)
	for range 20 {
		tx := beginTest(t, db, false)
		putTest(t, tx, []byte("live"), value)
		putTest(t, tx, []byte("deleted"), value)
		must(t, tx.Commit())
	}
	tx := beginTest(t, db, false)
	_, _, e := tx.Delete([]byte("deleted"))
	must(t, e)
	must(t, tx.Commit())
	// Closing the reader releases its Begin snapshot before reclaiming pages.
	reader := beginTest(t, db, true)
	getTest(t, reader, []byte("live"), value)
	must(t, reader.Close())
	before := db.Stats()
	next := db.tree.next.Load()
	v, e := db.Vacuum()
	must(t, e)
	if v.ReclaimedPages < 100 || v.RemovedKeys != 1 || v.FrozenVersions != 1 || v.RemovedTransactions != 21 {
		t.Fatalf("unexpected reclamation: %+v", v)
	}
	stats := db.Stats()
	if stats.LogRecords != checkpointRecordCount(db) || stats.FirstLSN <= before.LastLSN || stats.WALBytes >= before.WALBytes/10 {
		t.Fatalf("WAL did not shrink: before=%+v after=%+v", before, stats)
	}
	assertInactiveEmpty(t, db)
	must(t, db.Close())
	db = openTest(t, c)
	if db.Stats().FreePages != v.FreePages {
		t.Fatal("free list did not survive restart")
	}
	for round := range 5 {
		value[0] = byte(round)
		for range 8 {
			tx = beginTest(t, db, false)
			putTest(t, tx, []byte("live"), value)
			must(t, tx.Commit())
		}
		// A fuzzy checkpoint must also preserve the *remaining* free set.
		must(t, db.Checkpoint())
		must(t, db.Close())
		db = openTest(t, c)
		reader = beginTest(t, db, true)
		getTest(t, reader, []byte("live"), value)
		_, ok, err := reader.Get([]byte("deleted"))
		must(t, err)
		if ok {
			t.Fatal("tombstone resurrected")
		}
		must(t, reader.Close())
		v, e = db.Vacuum()
		must(t, e)
		if db.tree.next.Load() != next {
			t.Fatal("reusable pages were not allocated")
		}
		if db.Stats().LogRecords != checkpointRecordCount(db) {
			t.Fatal("unnecessary WAL retained")
		}
		assertInactiveEmpty(t, db)
	}
	must(t, db.Close())
}

func assertInactiveEmpty(t *testing.T, db *DB) {
	t.Helper()
	n, e := db.walFiles.banks[1-db.walFiles.anchor.Bank].Size()
	must(t, e)
	if n != 0 {
		t.Fatalf("retired WAL still occupies %d bytes", n)
	}
}

func TestVacuumRetainsActiveUndoAndCommittedPredecessor(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	tx := beginTest(t, db, false)
	putTest(t, tx, []byte("key"), []byte("committed"))
	must(t, tx.Commit())
	reader := beginTest(t, db, true)
	writer := beginTest(t, db, false)
	for i := range 5 {
		putTest(t, writer, []byte("key"), []byte(fmt.Sprint(i)))
	}
	// BEGIN is now emitted by the first materialized update, not Begin().
	begin := db.status(writer.id).First
	if begin == 0 {
		t.Fatal("materialized writer has no undo-chain start")
	}
	_, _, e := writer.Delete([]byte("key"))
	must(t, e)
	putTest(t, writer, []byte("new"), []byte("uncommitted"))
	v, e := db.Vacuum()
	must(t, e)
	if v.FirstRetainedLSN > begin {
		t.Fatalf("undo chain lost: %+v", v)
	}
	getTest(t, reader, []byte("key"), []byte("committed"))
	getTest(t, writer, []byte("new"), []byte("uncommitted"))
	must(t, writer.Rollback())
	getTest(t, reader, []byte("key"), []byte("committed"))
	_, ok, e := reader.Get([]byte("new"))
	must(t, e)
	if ok {
		t.Fatal("rollback lost after recycling")
	}
	must(t, reader.Close())
	v, e = db.Vacuum()
	must(t, e)
	if db.Stats().LogRecords != checkpointRecordCount(db) || v.ReclaimedSlots < 7 {
		t.Fatalf("undo history not released: %+v", v)
	}
	reader = beginTest(t, db, true)
	getTest(t, reader, []byte("key"), []byte("committed"))
	must(t, reader.Close())
	must(t, db.Close())
}

func TestVacuumPreservesBeginSnapshotWithoutWaiting(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	seed := beginTest(t, db, false)
	putTest(t, seed, []byte("key"), []byte("old"))
	must(t, seed.Commit())
	reader := beginTest(t, db, true)
	for range 10 {
		w := beginTest(t, db, false)
		putTest(t, w, []byte("key"), []byte("new"))
		must(t, w.Commit())
	}
	done := make(chan error, 1)
	go func() { _, err := db.Vacuum(); done <- err }()
	select {
	case err := <-done:
		must(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("vacuum waited for an idle reader")
	}
	getTest(t, reader, []byte("key"), []byte("old"))
	if db.Stats().FreePages != 0 {
		t.Fatal("old snapshot's history recycled")
	}
	must(t, reader.Close())
	v, err := db.Vacuum()
	must(t, err)
	if v.ReclaimedPages < 10 {
		t.Fatalf("snapshot history retained after close: %+v", v)
	}
	must(t, db.Close())
}

func TestVacuumConcurrentSnapshotsAndWriters(t *testing.T) {
	c := testConfig(artifactDir(t))
	c.FlushInterval = time.Millisecond
	c.BufferPoolPages = 16
	db := openTest(t, c)
	seed := beginTest(t, db, false)
	for i := range 48 {
		putTest(t, seed, longKey(i), []byte("0"))
	}
	must(t, seed.Commit())
	var wg sync.WaitGroup
	errs := make(chan error, 5)
	wg.Add(5)
	for worker := range 2 {
		go func() {
			defer wg.Done()
			for n := range 20 {
				mode := ConcurrencyMode((worker + n) % 2)
				tx, e := db.BeginWithOptions(context.Background(), TransactionOptions{Concurrency: mode})
				if e != nil {
					errs <- fmt.Errorf("writer: %w", e)
					return
				}
				for i := range 24 {
					_, e = tx.Put(longKey(worker*24+i), []byte(fmt.Sprint(n)))
					if e != nil {
						tx.Close()
						errs <- fmt.Errorf("writer: %w", e)
						return
					}
				}
				if e = tx.Commit(); e != nil {
					errs <- fmt.Errorf("writer: %w", e)
					return
				}
			}
		}()
	}
	for range 2 {
		go func() {
			defer wg.Done()
			for range 35 {
				tx, e := db.Begin(context.Background(), true)
				if e != nil {
					errs <- fmt.Errorf("reader: %w", e)
					return
				}
				rows, e := tx.Scan(nil, nil)
				tx.Close()
				if e != nil {
					errs <- fmt.Errorf("reader: %w", e)
					return
				}
				if len(rows) != 48 {
					errs <- fmt.Errorf("lost rows: %d", len(rows))
					return
				}
				for i, row := range rows {
					if !bytes.Equal(row.Value, rows[(i/24)*24].Value) {
						errs <- errors.New("mixed statement snapshots")
						return
					}
				}
			}
		}()
	}
	go func() {
		defer wg.Done()
		for range 20 {
			if _, e := db.Vacuum(); e != nil {
				errs <- fmt.Errorf("maintenance: %w", e)
				return
			}
		}
	}()
	wg.Wait()
	close(errs)
	for e := range errs {
		must(t, e)
	}
	_, e := db.Vacuum()
	must(t, e)
	must(t, db.Close())
	db = openTest(t, c)
	read := beginTest(t, db, true)
	rows, e := read.Scan(nil, nil)
	must(t, e)
	if len(rows) != 48 {
		t.Fatal("rows lost after restart")
	}
	for _, row := range rows {
		if string(row.Value) != "19" {
			t.Fatal("commit lost after restart")
		}
	}
	must(t, read.Close())
	must(t, db.Close())
}

func TestAutomaticVacuum(t *testing.T) {
	for _, trigger := range []string{"interval", "size"} {
		t.Run(trigger, func(t *testing.T) {
			c := testConfig(artifactDir(t))
			c.FlushInterval = 5 * time.Millisecond
			c.VacuumInterval = 15 * time.Millisecond
			if trigger == "size" {
				c.VacuumInterval = time.Hour
				c.MaxWALBytes = 8192
			}
			db := openTest(t, c)
			tx := beginTest(t, db, false)
			for range 8 {
				putTest(t, tx, []byte("key"), []byte("value"))
			}
			must(t, tx.Commit())
			deadline := time.Now().Add(5 * time.Second)
			for {
				head, err := db.tree.head([]byte("key"))
				must(t, err)
				page, err := db.tree.loadPage(head >> versionSlotBits)
				must(t, err)
				slots, err := versionSlots(page)
				must(t, err)
				live := 0
				for _, slot := range slots {
					if len(slot) != 0 {
						live++
					}
				}
				if live == 1 && db.Stats().WALGeneration > 1 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("automatic reclamation did not run")
				}
				time.Sleep(5 * time.Millisecond)
			}
			must(t, db.Close())
		})
	}
}

func TestVacuumCrashHelper(t *testing.T) {
	dir, phase := os.Getenv("SOKV_VACUUM_DIR"), os.Getenv("SOKV_VACUUM_PHASE")
	if dir == "" {
		return
	}
	db := openTest(t, testConfig(dir))
	for n := range 4 {
		tx := beginTest(t, db, false)
		for _, key := range []string{"safe", "undo", "deleted"} {
			putTest(t, tx, []byte(key), []byte(fmt.Sprint(n)))
		}
		must(t, tx.Commit())
	}
	_, e := db.Vacuum()
	must(t, e) // Exercise a noninitial generation and recycled pages.
	tx := beginTest(t, db, false)
	putTest(t, tx, []byte("safe"), []byte("4"))
	_, _, e = tx.Delete([]byte("deleted"))
	must(t, e)
	must(t, tx.Commit())
	loser := beginTest(t, db, false)
	for range 3 {
		putTest(t, loser, []byte("undo"), []byte("loser"))
	}
	putTest(t, loser, []byte("new"), []byte("loser"))
	if phase == "copy" {
		// Force multiple copy chunks, then crash after the first incomplete chunk.
		payload := make([]byte, 2*PageSize)
		_, e = rand.Read(payload)
		must(t, e)
		for range 60 {
			putTest(t, loser, []byte("undo"), payload)
		}
	}
	db.vacuumHook = func(at string) {
		if at == phase {
			os.Exit(24)
		}
	}
	_, e = db.Vacuum()
	must(t, e)
	if phase == "reused" {
		winner := beginTest(t, db, false)
		putTest(t, winner, []byte("safe"), []byte("5"))
		must(t, winner.Commit())
		putTest(t, loser, []byte("newer"), []byte("loser"))
		must(t, db.pool.flush())
		os.Exit(24)
	}
	t.Fatal("crash phase not exercised")
}

func runVacuumCrash(t *testing.T, dir, phase string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestVacuumCrashHelper$")
	cmd.Env = append(os.Environ(), "SOKV_VACUUM_DIR="+dir, "SOKV_VACUUM_PHASE="+phase)
	out, e := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(e, &exit) || exit.ExitCode() != 24 {
		t.Fatalf("crash helper: %v\n%s", e, out)
	}
}

func verifyVacuumRecovery(t *testing.T, dir, expected string) {
	t.Helper()
	for range 2 {
		db := openTest(t, testConfig(dir))
		reader := beginTest(t, db, true)
		getTest(t, reader, []byte("safe"), []byte(expected))
		getTest(t, reader, []byte("undo"), []byte("3"))
		for _, key := range []string{"deleted", "new", "newer"} {
			_, ok, e := reader.Get([]byte(key))
			must(t, e)
			if ok {
				t.Fatalf("resurrected %s", key)
			}
		}
		must(t, reader.Close())
		_, e := db.Vacuum()
		must(t, e)
		assertInactiveEmpty(t, db)
		must(t, db.Close())
	}
}

func TestVacuumCrashBoundaries(t *testing.T) {
	for _, phase := range []string{"frozen", "data-synced", "checkpoint-synced", "copy", "bank-synced", "published", "reused"} {
		t.Run(phase, func(t *testing.T) {
			dir := artifactDir(t)
			runVacuumCrash(t, dir, phase)
			expected := "4"
			if phase == "reused" {
				expected = "5"
			}
			verifyVacuumRecovery(t, dir, expected)
		})
	}
}

func TestVacuumTornControlAndMissingPublishedCheckpoint(t *testing.T) {
	t.Run("torn-publication", func(t *testing.T) {
		dir := artifactDir(t)
		runVacuumCrash(t, dir, "bank-synced")
		// Third generation targets slot zero; corrupting that stale slot simulates
		// a torn control write. The second generation still owns the live WAL.
		f, e := directio.Open(filepath.Join(dir, "db.control"), 32)
		must(t, e)
		must(t, writeAligned(f, directio.Aligned(4096), 0))
		must(t, f.Sync())
		must(t, f.Close())
		verifyVacuumRecovery(t, dir, "4")
	})
	t.Run("published-checkpoint", func(t *testing.T) {
		c := testConfig(artifactDir(t))
		db := openTest(t, c)
		tx := beginTest(t, db, false)
		putTest(t, tx, []byte("key"), []byte("value"))
		must(t, tx.Commit())
		_, e := db.Vacuum()
		must(t, e)
		must(t, db.Close())
		bank := db.walFiles.anchor.Bank // Close may publish a restart checkpoint.
		name := "db.wal"
		if bank == 1 {
			name += ".alt"
		}
		f, e := directio.Open(filepath.Join(c.RootDir, name), 32)
		must(t, e)
		b := directio.Aligned(4096)
		_, e = f.ReadAt(b, walBankHeaderSize).Wait()
		must(t, e)
		b[100] ^= 0xff
		must(t, writeAligned(f, b, walBankHeaderSize))
		must(t, f.Sync())
		must(t, f.Close())
		reopened, e := Open(c)
		if reopened != nil {
			reopened.Close()
		}
		if !errors.Is(e, ErrCorrupt) {
			t.Fatalf("lost published checkpoint accepted: %v", e)
		}
	})
	t.Run("bank-generation", func(t *testing.T) {
		c := testConfig(artifactDir(t))
		db := openTest(t, c)
		_, e := db.Vacuum()
		must(t, e)
		must(t, db.Close())
		a := db.walFiles.anchor
		name := "db.wal"
		if a.Bank == 1 {
			name += ".alt"
		}
		f, e := directio.Open(filepath.Join(c.RootDir, name), 32)
		must(t, e)
		a.Generation++ // Valid checksum but wrong generation must not be accepted.
		must(t, writeAligned(f, storageHeader(bankMagic, a), 0))
		must(t, f.Sync())
		must(t, f.Close())
		reopened, e := Open(c)
		if reopened != nil {
			reopened.Close()
		}
		if !errors.Is(e, ErrCorrupt) {
			t.Fatalf("mismatched bank accepted: %v", e)
		}
	})
}

func TestFailedWALPublicationRejectsWaitingCommit(t *testing.T) {
	c := testConfig(artifactDir(t))
	db := openTest(t, c)
	seed := beginTest(t, db, false)
	putTest(t, seed, []byte("key"), []byte("committed"))
	must(t, seed.Commit())
	writer := beginTest(t, db, false)
	putTest(t, writer, []byte("key"), []byte("pending"))
	committed := make(chan error, 1)
	db.vacuumHook = func(phase string) {
		if phase != "bank-synced" {
			return
		}
		go func() { committed <- writer.Commit() }()
		// Commit owns its transaction mutex while waiting at the statement barrier.
		deadline := time.Now().Add(time.Second)
		for writer.mu.TryLock() {
			writer.mu.Unlock()
			if time.Now().After(deadline) {
				t.Fatal("commit did not start")
			}
			time.Sleep(time.Millisecond)
		}
		must(t, db.walFiles.control.Close()) // Inject publication failure without deleting files.
	}
	_, e := db.Vacuum()
	if e == nil {
		t.Fatal("publication failure ignored")
	}
	select {
	case e = <-committed:
		if e == nil {
			t.Fatal("acknowledged commit after failed publication")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("commit stuck behind failed maintenance")
	}
	if db.Close() == nil {
		t.Fatal("close hid the storage failure")
	}
	db = openTest(t, c)
	read := beginTest(t, db, true)
	getTest(t, read, []byte("key"), []byte("committed"))
	must(t, read.Close())
	must(t, db.Close())
}
