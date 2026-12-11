package sokv

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
)

func TestUnmodifiedTransactionsDoNotLog(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	defer func() { must(t, db.Close()) }()
	owner := beginTest(t, db, false)
	defer owner.Close()
	_, _, err := owner.GetForUpdate([]byte("held"))
	must(t, err)
	for _, operation := range []string{"commit", "rollback", "read", "protect", "delete-absent", "conflict-close", "conflict-commit", "cancel"} {
		t.Run(operation, func(t *testing.T) {
			before := db.Stats()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			tx, err := db.Begin(ctx, false)
			must(t, err)
			defer tx.Close()
			switch operation {
			case "read":
				_, _, err = tx.Get([]byte("missing"))
			case "protect":
				_, _, err = tx.GetForUpdate([]byte("missing"))
			case "delete-absent":
				_, _, err = tx.Delete([]byte("missing"))
			case "conflict-close", "conflict-commit":
				_, _, err = tx.GetForUpdate([]byte("held"))
				if !errors.Is(err, ErrConflict) {
					t.Fatalf("expected conflict, got %v", err)
				}
				err = nil
			case "cancel":
				cancel()
			}
			must(t, err)
			if operation == "conflict-close" || operation == "rollback" {
				must(t, tx.Close())
			} else {
				err = tx.Commit()
				switch operation {
				case "conflict-commit":
					if !errors.Is(err, ErrConflict) {
						t.Fatalf("expected doomed commit, got %v", err)
					}
				case "cancel":
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("expected cancellation, got %v", err)
					}
				default:
					must(t, err)
				}
			}
			after := db.Stats()
			if after.LastLSN != before.LastLSN || after.LogSyncs != before.LogSyncs {
				t.Fatalf("unmodified transaction emitted %d records and %d syncs", after.LastLSN-before.LastLSN, after.LogSyncs-before.LogSyncs)
			}
			if _, ok := db.states[tx.id]; ok {
				t.Fatal("unmodified transaction retained a durable state")
			}
		})
	}
}

func TestLazyWALBeginPrecedesMaterialization(t *testing.T) {
	for _, mode := range []ConcurrencyMode{Pessimistic, Optimistic} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			db := openTest(t, testConfig(artifactDir(t)))
			defer func() { must(t, db.Close()) }()
			before := db.Stats().LastLSN
			tx, err := db.BeginWithOptions(context.Background(), TransactionOptions{Concurrency: mode})
			must(t, err)
			defer tx.Close()
			if db.Stats().LastLSN != before || tx.last != 0 {
				t.Fatal("Begin wrote WAL before materializing data")
			}
			putTest(t, tx, []byte("a"), []byte("one"))
			putTest(t, tx, []byte("b"), []byte("two"))
			must(t, tx.Commit())
			var begins, updates int
			for _, record := range db.wal.metadata() {
				if record.LSN == before+1 && (record.Kind != logBegin || record.Tx != tx.id) {
					t.Fatal("version materialization preceded BEGIN")
				}
				if record.Tx == tx.id {
					if record.Kind == logBegin {
						begins++
					}
					if record.Kind == logUpdate {
						updates++
					}
				}
			}
			if begins != 1 || updates != 2 {
				t.Fatalf("BEGIN=%d UPDATE=%d; want one chain for both writes", begins, updates)
			}
		})
	}
}

func TestLazyWALAcrossCheckpointAndCrash(t *testing.T) {
	const marker = "SOKV_LAZY_WAL_CRASH_DIR"
	if dir := os.Getenv(marker); dir != "" {
		db := openTest(t, testConfig(dir))
		seed := beginTest(t, db, false)
		putTest(t, seed, []byte("retained"), []byte("old"))
		must(t, seed.Commit())
		tx := beginTest(t, db, false)
		_, _, err := tx.GetForUpdate([]byte("retained"))
		must(t, err)
		must(t, os.WriteFile(filepath.Join(dir, "transaction-id"), []byte(strconv.FormatUint(tx.id, 10)), 0600))
		must(t, db.Checkpoint())
		generation := db.Stats().WALGeneration
		_, err = db.Vacuum()
		must(t, err)
		if tx.last != 0 || db.Stats().WALGeneration <= generation {
			t.Fatal("unmodified writer pinned WAL or acquired a log chain")
		}
		phase := os.Getenv("SOKV_LAZY_WAL_CRASH_PHASE")
		if phase != "empty" {
			putTest(t, tx, []byte("retained"), []byte("new"))
			bucket, err := tx.CreateBucket([]byte("created"))
			must(t, err)
			_, err = bucket.Put([]byte("key"), []byte("value"))
			must(t, err)
			must(t, db.pool.flush()) // STEAL includes versions with the new creator ID.
			must(t, db.Checkpoint())
			if phase == "commit" {
				must(t, tx.Commit())
			}
		}
		os.Exit(23)
	}
	for _, phase := range []string{"empty", "commit", "undo"} {
		t.Run(phase, func(t *testing.T) {
			dir := artifactDir(t)
			cmd := exec.Command(os.Args[0], "-test.run=^TestLazyWALAcrossCheckpointAndCrash$")
			cmd.Env = append(os.Environ(), marker+"="+dir, "SOKV_LAZY_WAL_CRASH_PHASE="+phase)
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 23 {
				t.Fatalf("crash helper: %v\n%s", err, output)
			}
			encoded, err := os.ReadFile(filepath.Join(dir, "transaction-id"))
			must(t, err)
			previousID, err := strconv.ParseUint(string(encoded), 10, 64)
			must(t, err)
			for range 2 {
				db := openTest(t, testConfig(dir))
				tx := beginTest(t, db, true)
				if tx.id <= previousID {
					t.Fatal("recovery reused an ID retained by checkpoint or WAL")
				}
				want := "old"
				if phase == "commit" {
					want = "new"
				}
				getTest(t, tx, []byte("retained"), []byte(want))
				bucket, err := tx.Bucket([]byte("created"))
				must(t, err)
				if phase == "commit" {
					if bucket == nil {
						t.Fatal("committed bucket was lost")
					}
					expectBucketValue(t, bucket, "key", "value")
				} else if bucket != nil {
					t.Fatal("uncommitted bucket survived recovery")
				}
				must(t, tx.Close())
				must(t, db.Close())
			}
		})
	}
}
