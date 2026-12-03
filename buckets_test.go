package sokv

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/nyan233/sokv/internal/directio"
)

func requireBucket(t *testing.T, directory interface {
	Bucket([]byte) (*Bucket, error)
}, name string) *Bucket {
	t.Helper()
	bucket, err := directory.Bucket([]byte(name))
	must(t, err)
	if bucket == nil {
		t.Fatalf("bucket %q missing", name)
	}
	return bucket
}

func expectBucketValue(t *testing.T, b *Bucket, key, want string) {
	t.Helper()
	value, found, err := b.Get([]byte(key))
	if err != nil || !found || string(value) != want {
		t.Fatalf("%q: got %q, found=%v, err=%v, want %q", key, value, found, err, want)
	}
}

func TestBucketSnapshotsAndTypedNamespace(t *testing.T) {
	for _, mode := range []ConcurrencyMode{Pessimistic, Optimistic} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			db := openTest(t, testConfig(artifactDir(t)))
			defer func() { must(t, db.Close()) }()
			before := beginTest(t, db, true)
			defer before.Close()
			tx, err := db.BeginWithOptions(context.Background(), TransactionOptions{Concurrency: mode})
			must(t, err)
			defer tx.Close()
			left, err := tx.CreateBucket([]byte("left\x00"))
			must(t, err)
			right, err := tx.CreateBucketIfNotExists([]byte("right"))
			must(t, err)
			child, err := left.CreateBucket([]byte("nested"))
			must(t, err)
			if _, err := tx.CreateBucket([]byte("left\x00")); !errors.Is(err, ErrBucketExists) {
				t.Fatalf("duplicate create: %v", err)
			}
			same, err := tx.CreateBucketIfNotExists([]byte("left\x00"))
			must(t, err)
			if same.tree != left.tree || left.tree.meta == right.tree.meta || right.tree.root.Load() == child.tree.root.Load() {
				t.Fatal("bucket handles did not preserve distinct physical trees")
			}
			putTest(t, tx, []byte("key"), []byte("root"))
			for _, item := range []struct {
				bucket *Bucket
				value  string
			}{{left, "left"}, {right, "right"}, {child, "child"}} {
				_, err := item.bucket.Put([]byte("key"), []byte(item.value))
				must(t, err)
				expectBucketValue(t, item.bucket, "key", item.value)
			}
			if _, _, err := left.Get([]byte("nested")); !errors.Is(err, ErrIncompatibleValue) {
				t.Fatalf("read child as a value: %v", err)
			}
			if _, err := tx.Bucket([]byte("key")); !errors.Is(err, ErrIncompatibleValue) {
				t.Fatalf("lookup ordinary value as a bucket: %v", err)
			}
			if _, err := left.Put([]byte("nested"), []byte("ordinary")); !errors.Is(err, ErrIncompatibleValue) {
				t.Fatalf("write over a bucket: %v", err)
			}
			names, err := tx.BucketNames()
			must(t, err)
			if !slices.EqualFunc(names, [][]byte{[]byte("left\x00"), []byte("right")}, bytes.Equal) {
				t.Fatalf("top-level bucket names: %q", names)
			}
			rows, err := left.Scan(nil, nil)
			must(t, err)
			if len(rows) != 1 || string(rows[0].Key) != "key" || string(rows[0].Value) != "left" {
				t.Fatalf("left scan: %v", rows)
			}
			must(t, tx.Commit())
			if _, _, err := left.Get([]byte("key")); !errors.Is(err, ErrTxClosed) {
				t.Fatalf("usable bucket after transaction closed: %v", err)
			}
			missing, err := before.Bucket([]byte("left\x00"))
			must(t, err)
			if missing != nil {
				t.Fatal("pre-create snapshot saw a new bucket")
			}
			must(t, before.Close())
			read := beginTest(t, db, true)
			defer read.Close()
			getTest(t, read, []byte("key"), []byte("root"))
			expectBucketValue(t, requireBucket(t, read, "right"), "key", "right")
			expectBucketValue(t, requireBucket(t, requireBucket(t, read, "left\x00"), "nested"), "key", "child")
		})
	}
}

func TestBucketDropRecreateAndVacuum(t *testing.T) {
	config := testConfig(artifactDir(t))
	db := openTest(t, config)
	defer func() { must(t, db.Close()) }()
	seed := beginTest(t, db, false)
	defer seed.Close()
	old, err := seed.CreateBucket([]byte("b"))
	must(t, err)
	child, err := old.CreateBucket([]byte("c"))
	must(t, err)
	_, err = child.Put([]byte("k"), []byte("old"))
	must(t, err)
	putTest(t, seed, []byte("root"), []byte("retained"))
	must(t, seed.Commit())
	reader := beginTest(t, db, true)
	defer reader.Close()
	oldView := requireBucket(t, requireBucket(t, reader, "b"), "c")
	stale, err := db.BeginWithOptions(context.Background(), TransactionOptions{Concurrency: Optimistic})
	must(t, err)
	defer stale.Close()
	staleView := requireBucket(t, requireBucket(t, stale, "b"), "c")

	drop := beginTest(t, db, false)
	defer drop.Close()
	droppedView := requireBucket(t, requireBucket(t, drop, "b"), "c")
	must(t, drop.DeleteBucket([]byte("b")))
	if _, _, err := droppedView.Get([]byte("k")); !errors.Is(err, ErrBucketNotFound) {
		t.Fatalf("local handle after ancestor drop: %v", err)
	}
	replacement, err := drop.CreateBucket([]byte("b"))
	must(t, err)
	if replacement.tree.meta == old.tree.meta {
		t.Fatal("drop and recreate reused a live identity")
	}
	_, err = replacement.Put([]byte("k"), []byte("new"))
	must(t, err)
	must(t, drop.Commit())
	if _, err := staleView.Put([]byte("k"), []byte("stale")); !errors.Is(err, ErrConflict) {
		t.Fatalf("older writer reached detached tree: %v", err)
	}
	must(t, stale.Close())
	_, err = db.Vacuum()
	must(t, err)
	expectBucketValue(t, oldView, "k", "old")
	must(t, reader.Close())
	stats, err := db.Vacuum()
	must(t, err)
	if stats.ReclaimedPages < 4 || !slices.Contains(db.tree.free, old.tree.meta) || !slices.Contains(db.tree.free, child.tree.meta) {
		t.Fatalf("detached subtree was not reclaimed: %+v, free=%v", stats, db.tree.free)
	}
	if db.trees[old.tree.meta] != nil || db.trees[child.tree.meta] != nil {
		t.Fatal("reclaimed trees still had live directory objects")
	}
	// Force the reclaimed descriptor to be the next allocation. Otherwise the
	// same page could first be reused as a leaf or a packed version page.
	index := slices.Index(db.tree.free, old.tree.meta)
	last := len(db.tree.free) - 1
	db.tree.free[index], db.tree.free[last] = db.tree.free[last], db.tree.free[index]
	reuse := beginTest(t, db, false)
	defer reuse.Close()
	for i := range 3 {
		name := fmt.Sprintf("reuse-%d", i)
		created, err := reuse.CreateBucket([]byte(name))
		must(t, err)
		if i == 0 && (created.tree.meta != old.tree.meta || created.tree == old.tree) {
			t.Fatal("recycled descriptor reused the old tree object")
		}
		_, err = created.Put([]byte("own"), []byte(name))
		must(t, err)
	}
	must(t, reuse.Commit())
	must(t, db.Close())
	db = openTest(t, config)
	read := beginTest(t, db, true)
	defer read.Close()
	getTest(t, read, []byte("root"), []byte("retained"))
	expectBucketValue(t, requireBucket(t, read, "b"), "k", "new")
	expectBucketValue(t, requireBucket(t, read, "reuse-0"), "own", "reuse-0")
}

func TestBucketWritersShareOneLifetime(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	defer func() { must(t, db.Close()) }()
	seed := beginTest(t, db, false)
	defer seed.Close()
	_, err := seed.CreateBucket([]byte("shared"))
	must(t, err)
	must(t, seed.Commit())
	first := beginTest(t, db, false)
	defer first.Close()
	_, err = requireBucket(t, first, "shared").Put([]byte("first"), []byte("pessimistic"))
	must(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	second, err := db.BeginWithOptions(ctx, TransactionOptions{Concurrency: Optimistic})
	must(t, err)
	defer second.Close()
	_, err = requireBucket(t, second, "shared").Put([]byte("second"), []byte("optimistic"))
	must(t, err)
	must(t, second.Commit()) // Must finish while the first transaction still holds its guard.
	must(t, first.Commit())
	read := beginTest(t, db, true)
	defer read.Close()
	b := requireBucket(t, read, "shared")
	expectBucketValue(t, b, "first", "pessimistic")
	expectBucketValue(t, b, "second", "optimistic")
}

func TestBucketConcurrentWritersAndMaintenance(t *testing.T) {
	const rounds = 6
	db := openTest(t, testConfig(artifactDir(t)))
	defer func() { must(t, db.Close()) }()
	seed := beginTest(t, db, false)
	defer seed.Close()
	for _, name := range []string{"pessimistic", "optimistic"} {
		_, err := seed.CreateBucket([]byte(name))
		must(t, err)
	}
	must(t, seed.Commit())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ready, done, resume := make(chan error, 2), make(chan error, 2), make(chan struct{})
	for mode, name := range []string{"pessimistic", "optimistic"} {
		go func() {
			for i := range rounds {
				tx, err := db.BeginWithOptions(ctx, TransactionOptions{Concurrency: ConcurrencyMode(mode)})
				if err == nil {
					var b *Bucket
					b, err = tx.Bucket([]byte(name))
					if err == nil && b == nil {
						err = ErrBucketNotFound
					}
					if err == nil {
						_, err = b.Put([]byte(fmt.Sprint(i)), []byte(name))
					}
				}
				if i == 0 {
					ready <- err
					select {
					case <-resume:
					case <-ctx.Done():
						err = errors.Join(err, ctx.Err())
					}
				}
				if err == nil {
					err = tx.Commit()
				}
				if tx != nil {
					err = errors.Join(err, tx.Close())
				}
				if err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()
	}
	for range 2 {
		select {
		case err := <-ready:
			must(t, err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	// Run both maintenance paths while a pessimistic update and optimistic write
	// set are outstanding, then continue as both goroutines commit and begin.
	must(t, db.Checkpoint())
	_, err := db.Vacuum()
	must(t, err)
	close(resume)
	for range rounds {
		must(t, db.Checkpoint())
		_, err := db.Vacuum()
		must(t, err)
	}
	for range 2 {
		select {
		case err := <-done:
			must(t, err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	read := beginTest(t, db, true)
	defer read.Close()
	for _, name := range []string{"pessimistic", "optimistic"} {
		b := requireBucket(t, read, name)
		for i := range rounds {
			expectBucketValue(t, b, fmt.Sprint(i), name)
		}
	}
}

func TestBucketWritersOnlyConflictWithinTreeOrAncestor(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	defer func() { must(t, db.Close()) }()
	seed := beginTest(t, db, false)
	defer seed.Close()
	parent, err := seed.CreateBucket([]byte("parent"))
	must(t, err)
	_, err = parent.CreateBucket([]byte("x"))
	must(t, err)
	_, err = parent.CreateBucket([]byte("y"))
	must(t, err)
	must(t, seed.Commit())
	left := beginTest(t, db, false)
	defer left.Close()
	_, err = requireBucket(t, requireBucket(t, left, "parent"), "x").Put([]byte("same"), []byte("x"))
	must(t, err)
	right := beginTest(t, db, false)
	defer right.Close()
	_, err = requireBucket(t, requireBucket(t, right, "parent"), "y").Put([]byte("same"), []byte("y"))
	must(t, err)
	putTest(t, right, []byte("same"), []byte("root"))
	must(t, right.Commit())
	drop := beginTest(t, db, false)
	defer drop.Close()
	if err := drop.DeleteBucket([]byte("parent")); !errors.Is(err, ErrConflict) {
		t.Fatalf("ancestor drop did not conflict with descendant writer: %v", err)
	}
	must(t, drop.Close())
	must(t, left.Commit())
}

func TestBucketOptimisticCreateAcrossWALRecycle(t *testing.T) {
	for _, commit := range []bool{true, false} {
		name := "rollback"
		if commit {
			name = "commit"
		}
		t.Run(name, func(t *testing.T) {
			config := testConfig(artifactDir(t))
			db := openTest(t, config)
			defer func() { must(t, db.Close()) }()
			seed := beginTest(t, db, false)
			defer seed.Close()
			retained, err := seed.CreateBucket([]byte("retained"))
			must(t, err)
			_, err = retained.Put([]byte("key"), []byte("packed value"))
			must(t, err)
			must(t, seed.Commit())
			head, err := retained.tree.head([]byte("key"))
			must(t, err)
			if head&versionSlotMask == 0 {
				t.Fatal("retained fixture did not use a packed version")
			}

			tx, err := db.BeginWithOptions(context.Background(), TransactionOptions{Concurrency: Optimistic})
			must(t, err)
			defer tx.Close()
			parent, err := tx.CreateBucket([]byte("private"))
			must(t, err)
			child, err := parent.CreateBucket([]byte("nested"))
			must(t, err)
			_, err = child.Put([]byte("key"), []byte("own value"))
			must(t, err)
			allocated := []uint64{parent.tree.meta, parent.tree.root.Load(), child.tree.meta, child.tree.root.Load()}
			generation := db.Stats().WALGeneration
			must(t, db.Checkpoint())
			_, err = db.Vacuum()
			must(t, err)
			if db.Stats().WALGeneration <= generation || tx.last != 0 {
				t.Fatal("WAL did not rotate while the create was still private")
			}
			for _, id := range allocated {
				if slices.Contains(db.tree.free, id) {
					t.Fatalf("private tree page %d was freed while its transaction was active", id)
				}
			}
			expectBucketValue(t, requireBucket(t, requireBucket(t, tx, "private"), "nested"), "key", "own value")
			outside := beginTest(t, db, true)
			defer outside.Close()
			missing, err := outside.Bucket([]byte("private"))
			must(t, err)
			if missing != nil {
				t.Fatal("private tree became visible during maintenance")
			}
			must(t, outside.Close())
			if commit {
				must(t, tx.Commit())
			} else {
				must(t, tx.Rollback())
				_, err = db.Vacuum()
				must(t, err)
				for _, id := range allocated {
					if !slices.Contains(db.tree.free, id) {
						t.Fatalf("orphan page %d was not reclaimed", id)
					}
				}
			}
			must(t, db.Close())
			db = openTest(t, config)
			read := beginTest(t, db, true)
			defer read.Close()
			expectBucketValue(t, requireBucket(t, read, "retained"), "key", "packed value")
			if commit {
				expectBucketValue(t, requireBucket(t, requireBucket(t, read, "private"), "nested"), "key", "own value")
			} else {
				missing, err := read.Bucket([]byte("private"))
				must(t, err)
				if missing != nil {
					t.Fatal("rolled-back private tree became visible after reopen")
				}
			}
		})
	}
}

func TestBucketCrashRecoveryRoutesLogicalUndo(t *testing.T) {
	const marker = "SOKV_BUCKET_CRASH_DIR"
	if dir := os.Getenv(marker); dir != "" {
		db := openTest(t, testConfig(dir))
		seed := beginTest(t, db, false)
		child, err := seed.CreateBucket([]byte("b"))
		must(t, err)
		largeKey := func(i int) []byte { return []byte(fmt.Sprintf("%04d-%0850d", i, i)) }
		for i := range 100 {
			_, err := child.Put(largeKey(i), []byte("winner"))
			must(t, err)
		}
		putTest(t, seed, largeKey(10), []byte("default"))
		must(t, seed.Commit())
		if child.tree.root.Load() == child.tree.meta+1 || db.Stats().TreeSplits == 0 {
			t.Fatal("bucket did not split")
		}
		loser := beginTest(t, db, false)
		child = requireBucket(t, loser, "b")
		_, err = child.Put(largeKey(10), []byte("loser"))
		must(t, err)
		orphan, err := child.CreateBucket([]byte("orphan"))
		must(t, err)
		_, err = orphan.Put(largeKey(10), bytes.Repeat([]byte{'x'}, 10000))
		must(t, err)
		must(t, db.Checkpoint())
		must(t, db.pool.flush())
		os.Exit(0)
	}
	dir := artifactDir(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestBucketCrashRecoveryRoutesLogicalUndo$")
	cmd.Env = append(os.Environ(), marker+"="+dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("bucket crash helper: %v\n%s", err, out)
	}
	key := fmt.Sprintf("%04d-%0850d", 10, 10)
	for range 2 {
		db := openTest(t, testConfig(dir))
		read := beginTest(t, db, true)
		child := requireBucket(t, read, "b")
		expectBucketValue(t, child, key, "winner")
		getTest(t, read, []byte(key), []byte("default"))
		orphan, err := child.Bucket([]byte("orphan"))
		must(t, err)
		if orphan != nil {
			t.Fatal("loser bucket survived recovery")
		}
		must(t, read.Close())
		must(t, db.Close())
	}
}

func TestBucketRecoveryRepairsInterruptedRootSplit(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	defer func() { must(t, db.Close()) }()
	key := func(i int) []byte { return []byte(fmt.Sprintf("%04d-%0850d", i, i)) }
	seed := beginTest(t, db, false)
	defer seed.Close()
	b, err := seed.CreateBucket([]byte("split"))
	must(t, err)
	for i := range 4 {
		_, err := b.Put(key(i), []byte("persisted"))
		must(t, err)
	}
	must(t, seed.Commit())
	uncommitted := beginTest(t, db, false)
	defer uncommitted.Close()
	b = requireBucket(t, uncommitted, "split")
	originalRoot := b.tree.root.Load()
	for i := 4; i < 12; i++ {
		_, err := b.Put(key(i), []byte("loser"))
		must(t, err)
	}
	records := walRecords(t, db.wal)
	cut := 0
	for i, r := range records {
		if r.LSN <= seed.last || r.Kind != logSystem || r.Page != originalRoot || len(r.Data) != PageSize {
			continue
		}
		p, err := decodePage(r.Data, r.Page)
		must(t, err)
		if p.kind == pageLeaf && p.right != 0 {
			cut = i + 1
			break
		}
	}
	if cut == 0 {
		t.Fatal("fixture did not exercise an interrupted root split")
	}
	config := testConfig(artifactDir(t))
	writeDeltaFixture(t, config, records[:cut], nil)
	recovered := openTest(t, config)
	defer func() { must(t, recovered.Close()) }()
	read := beginTest(t, recovered, true)
	defer read.Close()
	b = requireBucket(t, read, "split")
	p, err := b.tree.loadPage(b.tree.root.Load())
	must(t, err)
	if p.kind != pageBranch {
		t.Fatalf("interrupted child root split was not repaired: kind=%d", p.kind)
	}
	for i := range 4 {
		expectBucketValue(t, b, string(key(i)), "persisted")
	}
	rows, err := b.Scan(nil, nil)
	must(t, err)
	if len(rows) != 4 {
		t.Fatalf("loser keys after split recovery: %d", len(rows))
	}
}

func TestV06BootstrapIsRejectedWithoutRewriting(t *testing.T) {
	config := testConfig(artifactDir(t))
	path := filepath.Join(config.RootDir, config.Name+".control")
	legacy := storageHeader([]byte("SOKVCT06"), walAnchor{Generation: 1, Base: 1})
	file, err := directio.Open(path, 4)
	must(t, err)
	must(t, writeAligned(file, legacy, 0))
	must(t, file.Sync())
	must(t, file.Close())
	if db, err := Open(config); !errors.Is(err, ErrFormat) {
		if db != nil {
			must(t, db.Close())
		}
		t.Fatalf("legacy bootstrap format: %v", err)
	}
	file, err = directio.Open(path, 4)
	must(t, err)
	defer func() { must(t, file.Close()) }()
	got := directio.Aligned(len(legacy))
	n, err := file.ReadAt(got, 0).Wait()
	if err != nil || n != len(legacy) || !bytes.Equal(got, legacy) {
		t.Fatalf("legacy control was modified: n=%d, err=%v", n, err)
	}
	for _, legacy := range []struct {
		suffix string
		magic  string
	}{{".control", "SOKVCT06"}, {".wal", "SOKVBK06"}} {
		t.Run(legacy.suffix, func(t *testing.T) {
			config := testConfig(artifactDir(t))
			path := filepath.Join(config.RootDir, config.Name+legacy.suffix)
			short := make([]byte, 512)
			copy(short, legacy.magic)
			must(t, os.WriteFile(path, short, 0600))
			if db, err := Open(config); !errors.Is(err, ErrFormat) {
				if db != nil {
					must(t, db.Close())
				}
				t.Fatalf("short legacy bootstrap: %v", err)
			}
			got, err := os.ReadFile(path)
			must(t, err)
			if !bytes.Equal(got, short) {
				t.Fatalf("short legacy file was modified: len=%d", len(got))
			}
		})
	}
}
