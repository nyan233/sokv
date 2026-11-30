package sokv

import (
	"bytes"
	"context"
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

// Keep artifacts for inspection: the repository owner's policy requires approval
// for file deletion, so these tests deliberately do not call TempDir/RemoveAll.
func artifactDir(t testing.TB) string {
	t.Helper()
	p, e := os.MkdirTemp("", "sokv-test-")
	if e != nil {
		t.Fatal(e)
	}
	t.Logf("artifacts: %s", p)
	return p
}
func testConfig(dir string) Config {
	return Config{RootDir: dir, Name: "db", BufferPoolPages: 64, QueueDepth: 32, GroupCommitDelay: time.Microsecond, FlushInterval: time.Hour, VacuumInterval: -1}
}
func openTest(t testing.TB, c Config) *DB {
	t.Helper()
	db, e := Open(c)
	if e != nil {
		t.Fatal(e)
	}
	return db
}
func beginTest(t testing.TB, db *DB, iso Isolation, ro bool) *Transaction {
	t.Helper()
	tx, e := db.Begin(context.Background(), iso, ro)
	if e != nil {
		t.Fatal(e)
	}
	return tx
}
func must(t testing.TB, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}
func putTest(t testing.TB, tx *Transaction, k, v []byte) {
	t.Helper()
	_, e := tx.Put(k, v)
	must(t, e)
}
func getTest(t testing.TB, tx *Transaction, k, v []byte) {
	t.Helper()
	got, ok, e := tx.Get(k)
	must(t, e)
	if !ok || !bytes.Equal(got, v) {
		t.Fatalf("Get(%q): found=%v got=%q want=%q", k, ok, got, v)
	}
}

func TestMVCCRollbackReopenAndOverflow(t *testing.T) {
	c := testConfig(artifactDir(t))
	db := openTest(t, c)
	seed := beginTest(t, db, ReadCommitted, false)
	putTest(t, seed, []byte("a"), []byte("old"))
	must(t, seed.Commit())
	reader := beginTest(t, db, ReadCommitted, true)
	writer := beginTest(t, db, ReadCommitted, false)
	putTest(t, writer, []byte("a"), []byte("new"))
	getTest(t, reader, []byte("a"), []byte("old"))
	getTest(t, writer, []byte("a"), []byte("new"))
	must(t, writer.Commit())
	getTest(t, reader, []byte("a"), []byte("new"))
	must(t, reader.Close())
	rollback := beginTest(t, db, ReadCommitted, false)
	putTest(t, rollback, []byte("a"), []byte("bad1"))
	putTest(t, rollback, []byte("a"), []byte("bad2"))
	putTest(t, rollback, []byte("absent"), []byte("bad"))
	must(t, db.pool.flush()) // STEAL: even uncommitted pages may reach storage
	must(t, rollback.Rollback())
	payload := bytes.Repeat([]byte("overflow-data!"), 6000)
	tx := beginTest(t, db, ReadCommitted, false)
	getTest(t, tx, []byte("a"), []byte("new"))
	putTest(t, tx, []byte("large"), payload)
	_, ok, e := tx.Get([]byte("absent"))
	must(t, e)
	if ok {
		t.Fatal("rolled-back insert visible")
	}
	_, ok, e = tx.Delete([]byte("missing"))
	must(t, e)
	if ok {
		t.Fatal("missing delete found")
	}
	must(t, tx.Commit())
	must(t, db.Checkpoint())
	must(t, db.Close())
	db = openTest(t, c)
	tx = beginTest(t, db, ReadCommitted, false)
	getTest(t, tx, []byte("large"), payload)
	getTest(t, tx, []byte("a"), []byte("new"))
	old, ok, e := tx.Delete([]byte("a"))
	must(t, e)
	if !ok || string(old) != "new" {
		t.Fatal("delete wrong value")
	}
	must(t, tx.Commit())
	must(t, db.Close())
	db = openTest(t, c)
	tx = beginTest(t, db, ReadCommitted, true)
	_, ok, e = tx.Get([]byte("a"))
	must(t, e)
	if ok {
		t.Fatal("deleted key visible")
	}
	must(t, tx.Close())
	must(t, db.Close())
}

func longKey(i int) []byte { return []byte(fmt.Sprintf("%08d-%0500d", i, i)) }
func TestConcurrentWritersSplitAndScan(t *testing.T) {
	c := testConfig(artifactDir(t))
	c.VacuumInterval = 20 * time.Millisecond
	c.BufferPoolPages = 128
	c.FlushInterval = time.Millisecond
	db := openTest(t, c)
	const workers = 8
	const count = 80
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for worker := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tx, e := db.Begin(context.Background(), ReadCommitted, false)
			if e != nil {
				errs <- e
				return
			}
			defer tx.Close()
			for i := range count {
				n := worker*count + i
				if _, e = tx.Put(longKey(n), []byte(fmt.Sprint(n))); e != nil {
					errs <- e
					return
				}
			}
			if e = tx.Commit(); e != nil {
				errs <- e
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		must(t, e)
	}
	root, e := db.tree.loadPage(db.tree.root.Load())
	must(t, e)
	if root.level < 2 {
		t.Fatalf("expected internal-node splits, root level=%d", root.level)
	}
	tx := beginTest(t, db, Serializable, true)
	rows, e := tx.Scan(nil, nil)
	must(t, e)
	if len(rows) != workers*count {
		t.Fatalf("rows=%d", len(rows))
	}
	for i, row := range rows {
		if !bytes.Equal(row.Key, longKey(i)) || string(row.Value) != fmt.Sprint(i) {
			t.Fatalf("row %d mismatch", i)
		}
	}
	must(t, tx.Close())
	s := db.Stats()
	if s.CachedPages > c.BufferPoolPages || s.Evictions == 0 {
		t.Fatalf("buffer pool not bounded/evicting: %+v", s)
	}
	must(t, db.Close())
	db = openTest(t, c)
	tx = beginTest(t, db, ReadCommitted, true)
	rows, e = tx.Scan(nil, nil)
	must(t, e)
	if len(rows) != workers*count {
		t.Fatalf("reopen rows=%d", len(rows))
	}
	must(t, tx.Close())
	must(t, db.Close())
}

func TestSerializablePointRangeAndDeadlockPrevention(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	seed := beginTest(t, db, ReadCommitted, false)
	putTest(t, seed, []byte("a"), []byte("1"))
	putTest(t, seed, []byte("b"), []byte("1"))
	must(t, seed.Commit())
	a := beginTest(t, db, Serializable, false)
	b := beginTest(t, db, Serializable, false)
	getTest(t, a, []byte("a"), []byte("1"))
	getTest(t, b, []byte("b"), []byte("1"))
	done := make(chan error, 1)
	go func() { _, e := a.Put([]byte("b"), []byte("0")); done <- e }()
	_, e := b.Put([]byte("a"), []byte("0"))
	if !errors.Is(e, ErrConflict) {
		t.Fatalf("wanted wait-die conflict: %v", e)
	}
	must(t, b.Rollback())
	select {
	case e = <-done:
		must(t, e)
	case <-time.After(5 * time.Second):
		t.Fatal("older writer did not wake")
	}
	must(t, a.Commit())
	scanner := beginTest(t, db, Serializable, true)
	_, e = scanner.Scan([]byte("a"), []byte("z"))
	must(t, e)
	writer := beginTest(t, db, ReadCommitted, false)
	_, e = writer.Put([]byte("phantom"), []byte("x"))
	if !errors.Is(e, ErrConflict) {
		t.Fatalf("phantom allowed: %v", e)
	}
	must(t, writer.Rollback())
	must(t, scanner.Close())
	must(t, db.Close())
}

func TestGroupCommit(t *testing.T) {
	c := testConfig(artifactDir(t))
	c.GroupCommitDelay = 10 * time.Millisecond
	db := openTest(t, c)
	txs := make([]*Transaction, 8)
	for i := range txs {
		txs[i] = beginTest(t, db, ReadCommitted, false)
		putTest(t, txs[i], []byte(fmt.Sprint(i)), []byte("v"))
	}
	before := db.Stats().LogSyncs
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, len(txs))
	for _, tx := range txs {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; errs <- tx.Commit() }()
	}
	close(start)
	wg.Wait()
	close(errs)
	for e := range errs {
		must(t, e)
	}
	after := db.Stats().LogSyncs
	if after-before >= uint64(len(txs)) {
		t.Fatalf("no grouping: %d syncs for %d commits", after-before, len(txs))
	}
	must(t, db.Close())
}

func TestCrashHelper(t *testing.T) {
	dir := os.Getenv("SOKV_CRASH_DIR")
	if dir == "" {
		return
	}
	db := openTest(t, testConfig(dir))
	tx := beginTest(t, db, ReadCommitted, false)
	putTest(t, tx, []byte("a"), []byte("good"))
	putTest(t, tx, []byte("b"), []byte("good"))
	must(t, tx.Commit())
	loser := beginTest(t, db, ReadCommitted, false)
	putTest(t, loser, []byte("a"), []byte("bad"))
	putTest(t, loser, []byte("b"), []byte("bad"))
	putTest(t, loser, []byte("new"), []byte("bad"))
	must(t, db.pool.flush())
	must(t, db.Checkpoint())
	if os.Getenv("SOKV_PARTIAL_UNDO") == "1" {
		r, e := db.wal.record(loser.last)
		must(t, e)
		clr, _, e := db.tree.change(r.Key, r.Before, logRecord{Kind: logCLR, Tx: loser.id, Prev: loser.last, UndoNext: r.Prev})
		must(t, e)
		must(t, db.wal.flush(clr))
		must(t, db.pool.flush())
	}
	os.Exit(23) // crash: no DB.Close, transaction rollback, or deferred cleanup
}
func TestARIESCrashAndRepeatedUndo(t *testing.T) {
	for _, partial := range []string{"0", "1"} {
		t.Run("partial-undo-"+partial, func(t *testing.T) {
			dir := artifactDir(t)
			cmd := exec.Command(os.Args[0], "-test.run=^TestCrashHelper$")
			cmd.Env = append(os.Environ(), "SOKV_CRASH_DIR="+dir, "SOKV_PARTIAL_UNDO="+partial)
			out, e := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(e, &exit) || exit.ExitCode() != 23 {
				t.Fatalf("crash helper: %v\n%s", e, out)
			}
			db := openTest(t, testConfig(dir))
			tx := beginTest(t, db, ReadCommitted, true)
			getTest(t, tx, []byte("a"), []byte("good"))
			getTest(t, tx, []byte("b"), []byte("good"))
			_, ok, e := tx.Get([]byte("new"))
			must(t, e)
			if ok {
				t.Fatal("loser insert survived")
			}
			must(t, tx.Close())
			clrs := 0
			for _, r := range walRecords(t, db.wal) {
				if r.Kind == logCLR {
					clrs++
				}
			}
			if clrs != 3 {
				t.Fatalf("expected exactly 3 CLRs, got %d", clrs)
			}
			must(t, db.Close())
			db = openTest(t, testConfig(dir))
			must(t, db.Close())
		})
	}
}

func TestRecoverInterruptedBLinkSplit(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	seed := beginTest(t, db, ReadCommitted, false)
	for i := range 28 {
		putTest(t, seed, longKey(i), []byte("committed"))
	}
	must(t, seed.Commit())
	loser := beginTest(t, db, ReadCommitted, false)
	for i := 28; i < 65; i++ {
		putTest(t, loser, longKey(i), []byte("loser"))
	}
	records := walRecords(t, db.wal)
	var cuts []int
	for i, r := range records {
		if r.Kind == logSystem && len(r.Data) == PageSize {
			p, e := decodePage(r.Data, r.Page)
			must(t, e)
			if p.kind == pageLeaf && p.right != 0 {
				cuts = append(cuts, i+1)
			}
		}
	}
	must(t, loser.Rollback())
	must(t, db.Close())
	if len(cuts) == 0 {
		t.Fatal("no splits exercised")
	}
	for _, cut := range cuts {
		t.Run(fmt.Sprint(cut), func(t *testing.T) {
			c := testConfig(artifactDir(t))
			files, e := openWALFiles(filepath.Join(c.RootDir, "db"), 32, true)
			must(t, e)
			f := files.banks[0]
			off := int64(walBankHeaderSize)
			for _, r := range records[:cut] {
				b := encodeLog(r)
				n, e := f.WriteAt(b, off).Wait()
				must(t, e)
				if n != len(b) {
					t.Fatal("short fixture write")
				}
				off += int64(n)
			}
			must(t, f.Sync())
			must(t, files.close())
			recovered := openTest(t, c)
			tx := beginTest(t, recovered, ReadCommitted, false)
			for i := range 28 {
				getTest(t, tx, longKey(i), []byte("committed"))
			}
			for i := 65; i < 100; i++ {
				putTest(t, tx, longKey(i), []byte("after restart"))
			}
			must(t, tx.Commit())
			must(t, recovered.Close())
		})
	}
}

func TestTypedFacadePanicRollback(t *testing.T) {
	c := testConfig(artifactDir(t))
	tree := NewBTreeDisk[uint64, string](c, Uint64Codec{}, JsonTypeCodec[string]{})
	must(t, tree.Init())
	func() {
		defer func() {
			if recover() == nil {
				t.Error("panic was swallowed")
			}
		}()
		_ = tree.BeginWriteTx(func(tx *Tx[uint64, string]) error { _, e := tx.Put(42, "bad"); must(t, e); panic("rollback") })
	}()
	must(t, tree.BeginWriteTx(func(tx *Tx[uint64, string]) error { _, e := tx.Put(42, "good"); return e }))
	must(t, tree.BeginOnlyReadTx(func(tx *Tx[uint64, string]) error {
		v, ok, e := tx.Get(42)
		if e != nil || !ok || v != "good" {
			t.Fatalf("typed read: %v %v %v", v, ok, e)
		}
		k, e := tx.MinKey()
		if e != nil || k != 42 {
			t.Fatalf("min key: %v %v", k, e)
		}
		return nil
	}))
	must(t, tree.Close())
}

func TestExclusiveDatabaseOpen(t *testing.T) {
	c := testConfig(artifactDir(t))
	db := openTest(t, c)
	other, e := Open(c)
	if e == nil {
		other.Close()
		t.Fatal("second open accepted")
	}
	must(t, db.Close())
}

func TestBackgroundFlushCheckpointAndStatementSnapshots(t *testing.T) {
	c := testConfig(artifactDir(t))
	c.FlushInterval = time.Millisecond
	c.BufferPoolPages = 32
	db := openTest(t, c)
	seed := beginTest(t, db, ReadCommitted, false)
	for i := range 10 {
		putTest(t, seed, []byte(fmt.Sprintf("key%02d", i)), []byte("0"))
	}
	must(t, seed.Commit())
	done := make(chan struct{})
	errs := make(chan error, 4)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(done)
		for version := 1; version <= 30; version++ {
			tx, e := db.Begin(context.Background(), ReadCommitted, false)
			if e != nil {
				errs <- e
				return
			}
			for i := range 10 {
				if _, e = tx.Put([]byte(fmt.Sprintf("key%02d", i)), []byte(fmt.Sprint(version))); e != nil {
					tx.Close()
					errs <- e
					return
				}
			}
			if e = tx.Commit(); e != nil {
				errs <- e
				return
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			tx, e := db.Begin(context.Background(), ReadCommitted, true)
			if e != nil {
				errs <- e
				return
			}
			rows, e := tx.Scan(nil, nil)
			tx.Close()
			if e != nil {
				errs <- e
				return
			}
			if len(rows) != 10 {
				errs <- fmt.Errorf("partial statement: %d rows", len(rows))
				return
			}
			for _, row := range rows {
				if !bytes.Equal(row.Value, rows[0].Value) {
					errs <- errors.New("mixed commit timestamps in one statement")
					return
				}
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			if e := db.Checkpoint(); e != nil {
				errs <- e
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	wg.Wait()
	close(errs)
	for e := range errs {
		must(t, e)
	}
	must(t, db.Close())
	db = openTest(t, c)
	tx := beginTest(t, db, ReadCommitted, true)
	rows, e := tx.Scan(nil, nil)
	must(t, e)
	if len(rows) != 10 {
		t.Fatal("reopen row count")
	}
	for _, r := range rows {
		if string(r.Value) != "30" {
			t.Fatalf("recovered stale version %q", r.Value)
		}
	}
	must(t, tx.Close())
	must(t, db.Close())
}

func TestLockWaitCancellation(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	ctx, cancel := context.WithCancel(context.Background())
	old, e := db.Begin(ctx, Serializable, false)
	must(t, e)
	young := beginTest(t, db, ReadCommitted, false)
	putTest(t, young, []byte("x"), []byte("v"))
	done := make(chan error, 1)
	go func() { _, _, e := old.Get([]byte("x")); done <- e }()
	cancel()
	select {
	case e := <-done:
		if !errors.Is(e, context.Canceled) {
			t.Fatalf("cancel: %v", e)
		}
	case <-time.After(time.Second):
		t.Fatal("lock wait ignored context")
	}
	must(t, old.Rollback())
	must(t, young.Rollback())
	must(t, db.Close())
}

func TestTornTailAndInteriorCorruption(t *testing.T) {
	for _, interior := range []bool{false, true} {
		t.Run(fmt.Sprint(interior), func(t *testing.T) {
			c := testConfig(artifactDir(t))
			db := openTest(t, c)
			tx := beginTest(t, db, ReadCommitted, false)
			putTest(t, tx, []byte("safe"), []byte("value"))
			must(t, tx.Commit())
			must(t, db.Close())
			f, e := directio.Open(filepath.Join(c.RootDir, "db.wal"), 32)
			must(t, e)
			if interior {
				b := directio.Aligned(4096)
				_, e = f.ReadAt(b, walBankHeaderSize).Wait()
				must(t, e)
				b[100] ^= 0xff
				_, e = f.WriteAt(b, walBankHeaderSize).Wait()
				must(t, e)
			} else {
				size, e := f.Size()
				must(t, e)
				b := encodeLog(logRecord{Kind: logSystem, LSN: 999, Data: make([]byte, PageSize)})
				_, e = f.WriteAt(b[:4096], size).Wait()
				must(t, e)
			}
			must(t, f.Sync())
			must(t, f.Close())
			reopened, e := Open(c)
			if interior {
				if !errors.Is(e, ErrCorrupt) {
					if reopened != nil {
						reopened.Close()
					}
					t.Fatalf("interior corruption accepted: %v", e)
				}
				return
			}
			must(t, e)
			tx = beginTest(t, reopened, ReadCommitted, true)
			getTest(t, tx, []byte("safe"), []byte("value"))
			must(t, tx.Close())
			must(t, reopened.Close())
		})
	}
}

func TestVariableKeySizesAndRollbackAfterSplit(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	tx := beginTest(t, db, ReadCommitted, false)
	for i := range 100 {
		key := []byte(fmt.Sprintf("%04d", i))
		if i%2 == 0 {
			key = append(key, bytes.Repeat([]byte("x"), 1020)...)
		}
		putTest(t, tx, key, []byte("ok"))
	}
	must(t, tx.Commit())
	loser := beginTest(t, db, ReadCommitted, false)
	putTest(t, loser, []byte("0000"), []byte("bad"))
	other := beginTest(t, db, ReadCommitted, false)
	for i := range 100 {
		putTest(t, other, []byte(fmt.Sprintf("0000-%04d-%0900d", i, i)), []byte("split"))
	}
	must(t, other.Commit())
	must(t, loser.Rollback())
	read := beginTest(t, db, ReadCommitted, true)
	_, ok, e := read.Get([]byte("0000"))
	must(t, e)
	if ok {
		t.Fatal("logical undo missed relocated key")
	}
	rows, e := read.Scan(nil, nil)
	must(t, e)
	if len(rows) != 200 {
		t.Fatalf("rows=%d", len(rows))
	}
	must(t, read.Close())
	must(t, db.Close())
}

func TestRecoverInterruptedInitialization(t *testing.T) {
	c := testConfig(artifactDir(t))
	files, e := openWALFiles(filepath.Join(c.RootDir, "db"), 32, true)
	f := files.banks[0]
	must(t, e)
	page, e := encodePage(&diskPage{kind: pageLeaf, id: 1, lsn: 1})
	must(t, e)
	b := encodeLog(logRecord{Kind: logSystem, LSN: 1, Page: 1, Data: page})
	_, e = f.WriteAt(b, walBankHeaderSize).Wait()
	must(t, e)
	must(t, f.Sync())
	must(t, files.close())
	db := openTest(t, c)
	tx := beginTest(t, db, ReadCommitted, false)
	putTest(t, tx, []byte("initialized"), []byte("ok"))
	must(t, tx.Commit())
	must(t, db.Close())
	db = openTest(t, c)
	read := beginTest(t, db, ReadCommitted, true)
	getTest(t, read, []byte("initialized"), []byte("ok"))
	must(t, read.Close())
	must(t, db.Close())
}

func walRecords(t testing.TB, w *wal) []logRecord {
	t.Helper()
	records := w.metadata()
	for i, r := range records {
		v, e := w.record(r.LSN)
		must(t, e)
		records[i] = v
	}
	return records
}
