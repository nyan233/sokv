package sokv

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// Reopening a quiescent database must not read every overflow payload merely
// to rebuild allocation metadata. Count real cache misses instead of imposing
// a machine-dependent wall-clock threshold.
func TestQuiescentOpenDoesNotScanPayload(t *testing.T) {
	c := testConfig(artifactDir(t))
	db := openTest(t, c)
	value := bytes.Repeat([]byte("payload!"), 2048)
	for batch := range 8 {
		tx := beginTest(t, db, false)
		for row := range 64 {
			putTest(t, tx, []byte(fmt.Sprintf("%08d", batch*64+row)), value)
		}
		must(t, tx.Commit())
	}
	_, err := db.Vacuum()
	must(t, err)
	must(t, db.Close())
	start := time.Now()
	db = openTest(t, c)
	defer func() { must(t, db.Close()) }()
	stats := db.Stats()
	t.Logf("open=%s cache_misses=%d pages=%d", time.Since(start), stats.CacheMisses, db.tree.next.Load())
	if stats.CacheMisses > 32 {
		t.Errorf("quiescent Open read %d pages; want <=32 metadata pages, independent of payload size", stats.CacheMisses)
	}
	tx := beginTest(t, db, true)
	getTest(t, tx, []byte("00000511"), value)
	must(t, tx.Close())
}

func TestRestartPreservesBucketsAllocatorAndRetirement(t *testing.T) {
	c := testConfig(artifactDir(t))
	db := openTest(t, c)
	for group := range 4 {
		tx := beginTest(t, db, false)
		bucket, err := tx.CreateBucket([]byte(fmt.Sprint(group)))
		must(t, err)
		for row := range 100 {
			_, err := bucket.Put(longKey(row), []byte("kept"))
			must(t, err)
		}
		must(t, tx.Commit())
	}
	// Retired versions and a detached bucket must remain unavailable for reuse
	// until Vacuum, even though there are no longer readers at the restart.
	loser := beginTest(t, db, false)
	_, err := loser.CreateBucket([]byte("orphan"))
	must(t, err)
	putTest(t, loser, []byte("rolled-back"), []byte("uncommitted"))
	must(t, loser.Rollback())
	retired := len(db.retired)
	beforeNext := db.tree.next.Load()
	must(t, db.Close())
	db = openTest(t, c)
	defer func() { must(t, db.Close()) }()
	if db.Stats().CacheMisses > 8 || len(db.retired) != retired || !db.bucketSweep.Load() {
		t.Fatalf("restart lost allocator/retirement state: misses=%d retired=%d sweep=%v", db.Stats().CacheMisses, len(db.retired), db.bucketSweep.Load())
	}
	reader := beginTest(t, db, true)
	for group := range 4 {
		b, err := reader.Bucket([]byte(fmt.Sprint(group)))
		must(t, err)
		if b == nil {
			t.Fatal("bucket missing after restart")
		}
		rows, err := b.Scan(nil, nil)
		must(t, err)
		if len(rows) != 100 {
			t.Fatalf("bucket row count %d", len(rows))
		}
	}
	missing, err := reader.Bucket([]byte("orphan"))
	must(t, err)
	if missing != nil {
		t.Fatal("rolled-back bucket became visible")
	}
	must(t, reader.Close())
	// Force the next writer into a known restored packed-page shard.
	for db.nextTx%16 != 0 {
		r := beginTest(t, db, true)
		must(t, r.Close())
	}
	writer := beginTest(t, db, false)
	putTest(t, writer, []byte("packed-reuse"), []byte("new"))
	must(t, writer.Commit())
	if db.tree.next.Load() != beforeNext {
		t.Fatal("restart discarded packed-page free-space information")
	}
	stats, err := db.Vacuum()
	must(t, err)
	if stats.ReclaimedPages < 2 || stats.ReclaimedSlots < 1 {
		t.Fatalf("pending reclamation was lost: %+v", stats)
	}
}

func TestRestartCrashBoundaries(t *testing.T) {
	const marker = "SOKV_RESTART_CRASH_DIR"
	if dir := os.Getenv(marker); dir != "" {
		c := testConfig(dir)
		db := openTest(t, c)
		seed := beginTest(t, db, false)
		putTest(t, seed, []byte("winner"), []byte("committed"))
		bucket, err := seed.CreateBucket([]byte("table"))
		must(t, err)
		_, err = bucket.Put([]byte("row"), []byte("value"))
		must(t, err)
		must(t, seed.Commit())
		phase := os.Getenv("SOKV_RESTART_CRASH_PHASE")
		if phase == "reopen-idle" || phase == "reopen-write" {
			must(t, db.Close())
			db = openTest(t, c)
			last := walRecords(t, db.wal)
			var checkpoint checkpoint
			must(t, json.Unmarshal(last[len(last)-1].Data, &checkpoint))
			if checkpoint.Restart != nil {
				t.Fatal("Open did not durably invalidate clean snapshot")
			}
			if phase == "reopen-write" {
				writer := beginTest(t, db, false)
				putTest(t, writer, []byte("later"), []byte("committed"))
				must(t, writer.Commit())
				loser := beginTest(t, db, false)
				putTest(t, loser, []byte("winner"), []byte("uncommitted"))
				must(t, db.pool.flush())
			}
			os.Exit(73)
		}
		db.restartHook = func(got string) {
			if got == phase {
				os.Exit(73)
			}
		}
		must(t, db.Close())
		t.Fatal("crash boundary not reached")
	}
	for _, phase := range []string{"before-data-sync", "data-synced", "checkpoint-synced", "bank-synced", "published", "reopen-idle", "reopen-write"} {
		t.Run(phase, func(t *testing.T) {
			c := testConfig(artifactDir(t))
			cmd := exec.Command(os.Args[0], "-test.run=^TestRestartCrashBoundaries$")
			cmd.Env = append(os.Environ(), marker+"="+c.RootDir, "SOKV_RESTART_CRASH_PHASE="+phase)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 73 {
				t.Fatalf("crash helper: %v\n%s", err, out)
			}
			for range 2 {
				db := openTest(t, c)
				reader := beginTest(t, db, true)
				getTest(t, reader, []byte("winner"), []byte("committed"))
				b, err := reader.Bucket([]byte("table"))
				must(t, err)
				if b == nil {
					t.Fatal("bucket lost across close crash")
				}
				value, found, err := b.Get([]byte("row"))
				must(t, err)
				if !found || string(value) != "value" {
					t.Fatal("bucket row lost across close crash")
				}
				if phase == "reopen-write" {
					getTest(t, reader, []byte("later"), []byte("committed"))
				}
				must(t, reader.Close())
				must(t, db.Close())
			}
		})
	}
}

func TestPoisonedCloseCannotSealRestart(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	failure := errors.New("injected storage failure")
	db.poison(failure)
	if err := db.Close(); !errors.Is(err, failure) {
		t.Fatalf("Close lost fatal error: %v", err)
	}
	for _, r := range db.wal.metadata() {
		if r.Kind == logCheckpoint {
			t.Fatal("poisoned Close published a checkpoint")
		}
	}
}

func TestRestartRejectsTruncatedData(t *testing.T) {
	c := testConfig(artifactDir(t))
	db := openTest(t, c)
	tx := beginTest(t, db, false)
	putTest(t, tx, []byte("large"), bytes.Repeat([]byte("x"), 4*PageSize))
	must(t, tx.Commit())
	must(t, db.Close())
	path := filepath.Join(c.RootDir, c.Name+".data")
	stat, err := os.Stat(path)
	must(t, err)
	must(t, os.Truncate(path, stat.Size()-PageSize))
	reopened, err := Open(c)
	if reopened != nil {
		must(t, reopened.Close())
	}
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("clean marker accepted truncated data: %v", err)
	}
}
