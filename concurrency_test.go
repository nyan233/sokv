package sokv

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"sync"
	"testing"
	"time"
)

func beginMode(t testing.TB, db *DB, mode ConcurrencyMode) *Transaction {
	t.Helper()
	tx, err := db.BeginWithOptions(context.Background(), TransactionOptions{Concurrency: mode})
	must(t, err)
	t.Cleanup(func() { must(t, tx.Close()) })
	return tx
}

func expectMissing(t testing.TB, tx *Transaction, key string) {
	t.Helper()
	_, found, err := tx.Get([]byte(key))
	must(t, err)
	if found {
		t.Fatalf("unexpected key %q", key)
	}
}

func TestTransactionModesOwnWritesAndReopen(t *testing.T) {
	for _, mode := range []ConcurrencyMode{Pessimistic, Optimistic} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			c := testConfig(artifactDir(t))
			db := openTest(t, c)
			seed := beginTest(t, db, false)
			for _, key := range []string{"a", "c", "e"} {
				putTest(t, seed, []byte(key), []byte("old"))
			}
			must(t, seed.Commit())
			reader := beginTest(t, db, true)
			tx := beginMode(t, db, mode)
			key, value := []byte("b"), []byte("new")
			found, err := tx.Put(key, value)
			must(t, err)
			if found {
				t.Fatal("new key reported existing")
			}
			key[0], value[0] = 'x', 'x'
			got, found, err := tx.GetForUpdate([]byte("b"))
			must(t, err)
			if !found || string(got) != "new" {
				t.Fatalf("own value: %q %v", got, found)
			}
			got[0] = 'x'
			getTest(t, tx, []byte("b"), []byte("new"))
			old, found, err := tx.Delete([]byte("a"))
			must(t, err)
			if !found || string(old) != "old" {
				t.Fatal("delete did not return previous value")
			}
			expectMissing(t, tx, "a")
			putTest(t, tx, []byte("c"), []byte("updated"))
			putTest(t, tx, []byte("d"), nil)
			rows, err := tx.Scan([]byte("b"), []byte("e"))
			must(t, err)
			var keys []string
			for _, row := range rows {
				keys = append(keys, string(row.Key))
			}
			if !slices.Equal(keys, []string{"b", "c", "d"}) {
				t.Fatalf("merged range: %v", keys)
			}
			rows[0].Value[0] = 'x'
			getTest(t, tx, []byte("b"), []byte("new"))
			putTest(t, tx, []byte("transient"), []byte("value"))
			_, _, err = tx.Delete([]byte("transient"))
			must(t, err)
			payload := bytes.Repeat([]byte("overflow"), 3000)
			putTest(t, tx, []byte("z"), payload)
			getTest(t, tx, []byte("z"), payload)
			expectMissing(t, reader, "b")
			must(t, tx.Commit())
			getTest(t, reader, []byte("a"), []byte("old"))
			expectMissing(t, reader, "b")
			must(t, reader.Close())
			must(t, db.Close())
			db = openTest(t, c)
			check := beginTest(t, db, true)
			getTest(t, check, []byte("b"), []byte("new"))
			getTest(t, check, []byte("c"), []byte("updated"))
			getTest(t, check, []byte("d"), nil)
			getTest(t, check, []byte("z"), payload)
			expectMissing(t, check, "a")
			expectMissing(t, check, "transient")
			must(t, check.Close())
			must(t, db.Close())
		})
	}
}

func TestGetForUpdateConflictTiming(t *testing.T) {
	for _, mode := range []ConcurrencyMode{Pessimistic, Optimistic} {
		for _, absent := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d/absent=%v", mode, absent), func(t *testing.T) {
				db := openTest(t, testConfig(artifactDir(t)))
				if !absent {
					seed := beginTest(t, db, false)
					putTest(t, seed, []byte("guard"), []byte("old"))
					must(t, seed.Commit())
				}
				tx := beginMode(t, db, mode)
				_, found, err := tx.GetForUpdate([]byte("guard"))
				must(t, err)
				if found == absent {
					t.Fatal("wrong dependency value")
				}
				writer := beginTest(t, db, false)
				_, err = writer.Put([]byte("guard"), []byte("changed"))
				if mode == Pessimistic {
					if !errors.Is(err, ErrConflict) {
						t.Fatalf("dependency not locked: %v", err)
					}
					must(t, writer.Close())
					must(t, tx.Commit())
				} else {
					must(t, err)
					must(t, writer.Commit())
					putTest(t, tx, []byte("effect"), []byte("must not publish"))
					if err = tx.Commit(); !errors.Is(err, ErrConflict) {
						t.Fatalf("dependency not validated: %v", err)
					}
					if _, _, err = tx.Get([]byte("effect")); !errors.Is(err, ErrTxClosed) {
						t.Fatalf("failed commit left transaction open: %v", err)
					}
				}
				reader := beginTest(t, db, true)
				expectMissing(t, reader, "effect")
				must(t, reader.Close())
				must(t, db.Close())
			})
		}
	}
}

func TestMixedModesWriteSkewProtection(t *testing.T) {
	for _, first := range []ConcurrencyMode{Pessimistic, Optimistic} {
		for _, second := range []ConcurrencyMode{Pessimistic, Optimistic} {
			for _, protect := range []bool{false, true} {
				t.Run(fmt.Sprintf("%d/%d/protect=%v", first, second, protect), func(t *testing.T) {
					db := openTest(t, testConfig(artifactDir(t)))
					seed := beginTest(t, db, false)
					putTest(t, seed, []byte("a"), []byte("1"))
					putTest(t, seed, []byte("b"), []byte("1"))
					must(t, seed.Commit())
					a, b := beginMode(t, db, first), beginMode(t, db, second)
					for _, item := range []struct {
						tx  *Transaction
						key string
					}{{a, "b"}, {b, "a"}} {
						read := item.tx.Get
						if protect {
							read = item.tx.GetForUpdate
						}
						value, found, err := read([]byte(item.key))
						must(t, err)
						if !found || string(value) != "1" {
							t.Fatal("wrong initial read")
						}
					}
					_, bErr := b.Put([]byte("b"), []byte("0"))
					commitErr := b.Commit() // A doomed transaction must clean itself up.
					if bErr == nil {
						bErr = commitErr
					}
					_, aErr := a.Put([]byte("a"), []byte("0"))
					commitErr = a.Commit()
					if aErr == nil {
						aErr = commitErr
					}
					if protect {
						if (aErr == nil) == (bErr == nil) || (aErr != nil && !errors.Is(aErr, ErrConflict)) || (bErr != nil && !errors.Is(bErr, ErrConflict)) {
							t.Fatalf("expected one conflict: a=%v b=%v", aErr, bErr)
						}
					} else {
						must(t, aErr)
						must(t, bErr)
					}
					must(t, db.Close())
				})
			}
		}
	}
}

func TestOptimisticPrivateWritesAndVacuum(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	seed := beginTest(t, db, false)
	putTest(t, seed, []byte("guard"), []byte("old"))
	must(t, seed.Commit())
	before := db.Stats()
	tx := beginMode(t, db, Optimistic)
	_, _, err := tx.GetForUpdate([]byte("guard"))
	must(t, err)
	for i := range 200 {
		putTest(t, tx, []byte(fmt.Sprintf("private/%04d", i)), []byte("pending"))
	}
	if after := db.Stats(); after.LastLSN != before.LastLSN {
		t.Fatal("optimistic preparation appended WAL")
	}
	writer := beginTest(t, db, false)
	putTest(t, writer, []byte("guard"), []byte("new"))
	putTest(t, writer, []byte("private/0000"), []byte("other"))
	must(t, writer.Commit())
	_, err = db.Vacuum()
	must(t, err)
	if db.Stats().FirstLSN <= before.LastLSN {
		t.Fatal("private writer pinned old WAL")
	}
	getTest(t, tx, []byte("guard"), []byte("old"))
	getTest(t, tx, []byte("private/0000"), []byte("pending"))
	if err = tx.Commit(); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected validation conflict: %v", err)
	}
	reader := beginTest(t, db, true)
	getTest(t, reader, []byte("private/0000"), []byte("other"))
	expectMissing(t, reader, "private/0001")
	must(t, reader.Close())
	must(t, db.Close())
}

func TestOptimisticBlindWriteConflict(t *testing.T) {
	for _, deleteMissing := range []bool{false, true} {
		t.Run(fmt.Sprint(deleteMissing), func(t *testing.T) {
			db := openTest(t, testConfig(artifactDir(t)))
			tx := beginMode(t, db, Optimistic)
			if deleteMissing {
				_, _, err := tx.Delete([]byte("key"))
				must(t, err)
			} else {
				putTest(t, tx, []byte("key"), []byte("stale"))
			}
			winner := beginMode(t, db, Optimistic)
			putTest(t, winner, []byte("key"), []byte("winner"))
			must(t, winner.Commit())
			if err := tx.Commit(); !errors.Is(err, ErrConflict) {
				t.Fatalf("write-only transaction missed conflict: %v", err)
			}
			reader := beginTest(t, db, true)
			getTest(t, reader, []byte("key"), []byte("winner"))
			must(t, reader.Close())
			must(t, db.Close())
		})
	}
}

func TestOptimisticScanDoesNotProtectRange(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	a, b := beginMode(t, db, Optimistic), beginMode(t, db, Optimistic)
	for _, tx := range []*Transaction{a, b} {
		rows, err := tx.Scan([]byte("p/"), []byte("q/"))
		must(t, err)
		if len(rows) != 0 {
			t.Fatal("expected empty range")
		}
	}
	putTest(t, a, []byte("p/a"), []byte("a"))
	putTest(t, b, []byte("p/b"), []byte("b"))
	must(t, a.Commit())
	rows, err := b.Scan([]byte("p/"), []byte("q/"))
	must(t, err)
	if len(rows) != 1 || string(rows[0].Key) != "p/b" {
		t.Fatalf("scan lost Begin snapshot or own write: %v", rows)
	}
	must(t, b.Commit()) // No implicit range dependency was registered.
	must(t, db.Close())
}

func TestValidationDetectsABAAndAbsentInsertDelete(t *testing.T) {
	for _, absent := range []bool{false, true} {
		t.Run(fmt.Sprint(absent), func(t *testing.T) {
			db := openTest(t, testConfig(artifactDir(t)))
			if !absent {
				seed := beginTest(t, db, false)
				putTest(t, seed, []byte("guard"), []byte("old"))
				must(t, seed.Commit())
			}
			tx := beginMode(t, db, Optimistic)
			stale := beginMode(t, db, Pessimistic)
			_, _, err := tx.GetForUpdate([]byte("guard"))
			must(t, err)
			for i := range 2 {
				writer := beginTest(t, db, false)
				if i == 0 {
					putTest(t, writer, []byte("guard"), []byte("changed"))
				} else if absent {
					_, _, err = writer.Delete([]byte("guard"))
					must(t, err)
				} else {
					putTest(t, writer, []byte("guard"), []byte("old"))
				}
				must(t, writer.Commit())
			}
			_, err = db.Vacuum()
			must(t, err)
			// Protected reads are validated even without pending writes.
			if err = tx.Commit(); !errors.Is(err, ErrConflict) {
				t.Fatalf("ABA dependency escaped validation: %v", err)
			}
			if _, _, err = stale.GetForUpdate([]byte("guard")); !errors.Is(err, ErrConflict) {
				t.Fatalf("pessimistic dependency ignored stale snapshot: %v", err)
			}
			must(t, stale.Close())
			must(t, db.Close())
		})
	}
}

func TestOptimisticValidationHeldThroughPublication(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	tx := beginMode(t, db, Optimistic)
	_, _, err := tx.GetForUpdate([]byte("guard"))
	must(t, err)
	putTest(t, tx, []byte("a"), []byte("new"))
	putTest(t, tx, []byte("b"), []byte("new"))
	ready, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(resume) }) })
	tx.commitHook = func(phase string) {
		if phase == "validated" {
			close(ready)
			<-resume
		}
	}
	done := make(chan error, 1)
	go func() { done <- tx.Commit() }()
	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("commit did not reach validation")
	}
	writer := beginTest(t, db, false)
	_, err = writer.Put([]byte("guard"), []byte("must not interleave"))
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("validation/publish gap: %v", err)
	}
	must(t, writer.Close())
	reader := beginTest(t, db, true)
	expectMissing(t, reader, "a")
	expectMissing(t, reader, "b")
	independent := beginMode(t, db, Optimistic)
	putTest(t, independent, []byte("independent"), []byte("progress"))
	must(t, independent.Commit())
	once.Do(func() { close(resume) })
	must(t, <-done)
	expectMissing(t, reader, "a")
	must(t, reader.Close())
	check := beginTest(t, db, true)
	getTest(t, check, []byte("a"), []byte("new"))
	getTest(t, check, []byte("b"), []byte("new"))
	must(t, check.Close())
	must(t, db.Close())
}

func TestOptimisticCanceledApplyRollsBack(t *testing.T) {
	c := testConfig(artifactDir(t))
	db := openTest(t, c)
	seed := beginTest(t, db, false)
	putTest(t, seed, []byte("a"), []byte("old"))
	must(t, seed.Commit())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tx, err := db.BeginWithOptions(ctx, TransactionOptions{Concurrency: Optimistic})
	must(t, err)
	putTest(t, tx, []byte("a"), []byte("new"))
	putTest(t, tx, []byte("b"), []byte("new"))
	tx.commitHook = func(phase string) {
		if phase != "applied" {
			return
		}
		reader := beginTest(t, db, true)
		getTest(t, reader, []byte("a"), []byte("old"))
		expectMissing(t, reader, "b")
		must(t, reader.Close())
		must(t, db.pool.flush()) // STEAL the first materialized update.
		must(t, db.Checkpoint()) // Large commits permit checkpoints between updates.
		cancel()
	}
	if err = tx.Commit(); !errors.Is(err, context.Canceled) {
		t.Fatalf("partial commit was not canceled: %v", err)
	}
	must(t, tx.Close())
	writer := beginTest(t, db, false)
	getTest(t, writer, []byte("a"), []byte("old"))
	expectMissing(t, writer, "b")
	putTest(t, writer, []byte("b"), []byte("after rollback"))
	must(t, writer.Commit())
	must(t, db.Close())
	db = openTest(t, c)
	reader := beginTest(t, db, true)
	getTest(t, reader, []byte("a"), []byte("old"))
	getTest(t, reader, []byte("b"), []byte("after rollback"))
	must(t, reader.Close())
	must(t, db.Close())
}

func TestOptimisticCommitWaitCancellation(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tx, err := db.BeginWithOptions(ctx, TransactionOptions{Concurrency: Optimistic})
	must(t, err)
	putTest(t, tx, []byte("a-free"), []byte("private"))
	putTest(t, tx, []byte("z-held"), []byte("private"))
	holder := beginTest(t, db, false)
	putTest(t, holder, []byte("z-held"), []byte("uncommitted"))
	done := make(chan error, 1)
	go func() { done <- tx.Commit() }()
	// Observe that Commit acquired its first key before canceling the later wait.
	// A setup-time deadline would not prove partial lock acquisition was unwound.
	deadline := time.After(3 * time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	key := recordKey{key: "a-free"}
	shard := db.locks.shard(key)
	for {
		shard.mu.Lock()
		owner := shard.owners[key]
		shard.mu.Unlock()
		if owner == tx.id {
			break
		}
		select {
		case <-tick.C:
		case <-deadline:
			t.Fatal("commit did not acquire first key")
		}
	}
	cancel()
	if err = <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("commit lock wait: %v", err)
	}
	must(t, holder.Close())
	check := beginTest(t, db, false)
	expectMissing(t, check, "a-free")
	expectMissing(t, check, "z-held")
	putTest(t, check, []byte("a-free"), []byte("released"))
	must(t, check.Commit())
	must(t, db.Close())
}

func TestTypedOptimisticConflictDoesNotRetryCallback(t *testing.T) {
	tree := NewBTreeDisk[uint64, string](testConfig(artifactDir(t)), Uint64Codec{}, JsonTypeCodec[string]{})
	must(t, tree.Init())
	calls := 0
	err := tree.BeginTx(func(tx *Tx[uint64, string]) error {
		calls++
		if _, _, err := tx.GetForUpdate(1); err != nil {
			return err
		}
		if err := tree.BeginWriteTx(func(other *Tx[uint64, string]) error {
			_, err := other.Put(1, "concurrent")
			return err
		}); err != nil {
			return err
		}
		_, err := tx.Put(2, "must not publish")
		return err
	}, &TxOption{IsWriteTx: true, Concurrency: Optimistic})
	if !errors.Is(err, ErrConflict) || calls != 1 {
		t.Fatalf("callback calls=%d error=%v", calls, err)
	}
	must(t, tree.BeginOnlyReadTx(func(tx *Tx[uint64, string]) error {
		v, found, err := tx.Get(1)
		if err != nil {
			return err
		}
		if !found || v != "concurrent" {
			return errors.New("winner missing")
		}
		_, found, err = tx.Get(2)
		if found {
			return errors.New("failed transaction published")
		}
		return err
	}))
	must(t, tree.Close())
}

func TestConcurrencyOptionsAndReadonly(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	if _, err := db.BeginWithOptions(nil, TransactionOptions{Concurrency: 99}); err == nil {
		t.Fatal("invalid mode accepted")
	}
	for _, mode := range []ConcurrencyMode{Pessimistic, Optimistic} {
		tx, err := db.BeginWithOptions(nil, TransactionOptions{ReadOnly: true, Concurrency: mode})
		must(t, err)
		if _, _, err = tx.GetForUpdate([]byte("key")); !errors.Is(err, ErrReadOnly) {
			t.Fatalf("read-only protected read: %v", err)
		}
		if _, err = tx.Put([]byte("key"), nil); !errors.Is(err, ErrReadOnly) {
			t.Fatal(err)
		}
		must(t, tx.Commit())
	}
	must(t, db.Close())
}

func TestOptimisticCrashHelper(t *testing.T) {
	dir := os.Getenv("SOKV_OPT_CRASH_DIR")
	if dir == "" {
		return
	}
	db := openTest(t, testConfig(dir))
	seed := beginTest(t, db, false)
	putTest(t, seed, []byte("a"), []byte("old"))
	must(t, seed.Commit())
	tx := beginMode(t, db, Optimistic)
	putTest(t, tx, []byte("a"), []byte("new"))
	putTest(t, tx, []byte("b"), []byte("new"))
	crash := func() {
		must(t, db.pool.flush())
		must(t, db.Checkpoint())
		os.Exit(23)
	}
	switch os.Getenv("SOKV_OPT_CRASH_PHASE") {
	case "pending":
		crash()
	case "applied":
		tx.commitHook = func(phase string) {
			if phase == "applied" {
				crash()
			}
		}
	}
	must(t, tx.Commit())
	crash()
}

func TestOptimisticCrashRecovery(t *testing.T) {
	for _, phase := range []string{"pending", "applied", "committed"} {
		t.Run(phase, func(t *testing.T) {
			dir := artifactDir(t)
			cmd := exec.Command(os.Args[0], "-test.run=^TestOptimisticCrashHelper$")
			cmd.Env = append(os.Environ(), "SOKV_OPT_CRASH_DIR="+dir, "SOKV_OPT_CRASH_PHASE="+phase)
			output, err := cmd.CombinedOutput()
			var exited *exec.ExitError
			if !errors.As(err, &exited) || exited.ExitCode() != 23 {
				t.Fatalf("crash helper: %v\n%s", err, output)
			}
			for range 2 {
				db := openTest(t, testConfig(dir))
				tx := beginTest(t, db, true)
				if phase == "committed" {
					getTest(t, tx, []byte("a"), []byte("new"))
					getTest(t, tx, []byte("b"), []byte("new"))
				} else {
					getTest(t, tx, []byte("a"), []byte("old"))
					expectMissing(t, tx, "b")
				}
				must(t, tx.Close())
				must(t, db.Close())
			}
		})
	}
}
