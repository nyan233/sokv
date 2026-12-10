package sokv

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"
)

func testInstance(t testing.TB, pages int) *Instance {
	t.Helper()
	i, err := NewInstance(InstanceConfig{BufferPoolPages: pages})
	must(t, err)
	t.Cleanup(func() { must(t, i.Close()) })
	return i
}

func instanceFile(t testing.TB, i *Instance, c Config) *DB {
	t.Helper()
	db, err := i.Open(c)
	must(t, err)
	return db
}

func instanceConfig(t testing.TB, name string) Config {
	t.Helper()
	c := testConfig(artifactDir(t))
	c.Name, c.BufferPoolPages = name, 0
	return c
}

func TestInstanceSharesCapacityAndSeparatesPageIDs(t *testing.T) {
	i := testInstance(t, 64)
	ca, cb := instanceConfig(t, "a"), instanceConfig(t, "b")
	a, b := instanceFile(t, i, ca), instanceFile(t, i, cb)
	for _, item := range []struct {
		db    *DB
		value byte
	}{{a, 'a'}, {b, 'b'}} {
		tx := beginTest(t, item.db, false)
		for n := range 80 {
			putTest(t, tx, binary.BigEndian.AppendUint64(nil, uint64(n)), bytes.Repeat([]byte{item.value}, 4096))
			if stats := i.Stats(); stats.CachedPages > 64 {
				t.Fatalf("shared budget exceeded: %+v", stats)
			}
		}
		must(t, tx.Commit())
		if item.db.Stats().CachedPages <= 32 {
			t.Fatal("hot database could not borrow more than half the shared budget")
		}
	}
	if a.Stats().Evictions == 0 || i.Stats().OpenDatabases != 2 {
		t.Fatal("cross-file eviction or registration was not exercised")
	}
	for _, item := range []struct {
		db    *DB
		value byte
	}{{a, 'a'}, {b, 'b'}} {
		tx := beginTest(t, item.db, true)
		for n := range 80 {
			getTest(t, tx, binary.BigEndian.AppendUint64(nil, uint64(n)), bytes.Repeat([]byte{item.value}, 4096))
		}
		must(t, tx.Close())
	}
	must(t, a.Close())
	if stats := i.Stats(); stats.OpenDatabases != 1 || stats.CachedPages != b.Stats().CachedPages {
		t.Fatalf("closed database still owns shared frames: %+v", stats)
	}
	a = instanceFile(t, i, ca)
	tx := beginTest(t, a, true)
	getTest(t, tx, binary.BigEndian.AppendUint64(nil, 79), bytes.Repeat([]byte{'a'}, 4096))
	must(t, tx.Close())
	must(t, i.Close())
	if stats := i.Stats(); stats.OpenDatabases != 0 || stats.CachedPages != 0 || stats.DirtyPages != 0 {
		t.Fatalf("instance did not release its shared resources: %+v", stats)
	}
}

func TestInstanceFileCapsDefaultsAndIsolation(t *testing.T) {
	if DefaultInstance() != DefaultInstance() || DefaultInstance().Stats().BufferCapacity != 16384 {
		t.Fatal("default instance is not stable or does not have the requested budget")
	}
	c := instanceConfig(t, "default")
	db := openTest(t, c)
	if db.instance != DefaultInstance() {
		t.Fatal("package Open bypassed the default instance")
	}
	defer func() { must(t, db.Close()) }()
	i, other := testInstance(t, 48), testInstance(t, 32)
	c = instanceConfig(t, "capped")
	c.BufferPoolPages = 16
	capped := instanceFile(t, i, c)
	separate := instanceFile(t, other, instanceConfig(t, "separate"))
	tx := beginTest(t, capped, false)
	for n := range 40 {
		putTest(t, tx, []byte(fmt.Sprint(n)), bytes.Repeat([]byte{1}, 4096))
	}
	must(t, tx.Commit())
	if stats := capped.Stats(); stats.BufferCapacity != 16 || stats.CachedPages > 16 {
		t.Fatalf("per-file cap was ignored: %+v", stats)
	}
	if other.Stats().BufferCapacity != 32 || i.Stats().BufferCapacity != 48 {
		t.Fatal("independent instances share capacity configuration")
	}
	if _, err := i.Open(c); !errors.Is(err, ErrAlreadyOpen) {
		t.Fatalf("duplicate path: %v", err)
	}
	c.BufferPoolPages = 49
	if _, err := i.Open(c); err == nil {
		t.Fatal("accepted a per-file cap larger than the shared budget")
	}
	must(t, i.Close())
	for _, live := range []*DB{db, separate} {
		tx := beginTest(t, live, false)
		putTest(t, tx, []byte("still-open"), []byte("yes"))
		must(t, tx.Commit())
	}
	if _, err := NewInstance(InstanceConfig{BufferPoolPages: 15}); err == nil {
		t.Fatal("accepted insufficient shared capacity")
	}
}

func waitInstanceClosed(t *testing.T, i *Instance) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		i.mu.Lock()
		closed := i.closed
		i.mu.Unlock()
		if closed {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("instance did not start closing")
}

func TestInstanceCloseDrainsAllFilesAndRejectsAdmission(t *testing.T) {
	i := testInstance(t, 32)
	a := instanceFile(t, i, instanceConfig(t, "a"))
	b := instanceFile(t, i, instanceConfig(t, "b"))
	active := beginTest(t, a, false)
	t.Cleanup(func() { must(t, active.Close()) })
	putTest(t, active, []byte("key"), []byte("value"))
	closed := make(chan error, 1)
	go func() { closed <- i.Close() }()
	waitInstanceClosed(t, i)
	for _, db := range []*DB{a, b} {
		if tx, err := db.Begin(context.Background(), true); !errors.Is(err, ErrClosed) {
			if tx != nil {
				must(t, tx.Close())
			}
			t.Fatalf("new transaction during instance close: %v", err)
		}
	}
	if _, err := i.Open(instanceConfig(t, "new")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Open during close: %v", err)
	}
	select {
	case err := <-closed:
		t.Fatalf("Close passed an active transaction: %v", err)
	default:
	}
	getTest(t, active, []byte("key"), []byte("value"))
	must(t, active.Commit())
	must(t, awaitWAL(t, closed))
	must(t, i.Close())
}

func TestInstanceCloseWaitsForOpeningDatabase(t *testing.T) {
	i := testInstance(t, 32)
	c := instanceConfig(t, "opening")
	i.bufferPoolManager.mu.Lock() // pause Open when it attaches its buffer pool
	unblock := sync.OnceFunc(i.bufferPoolManager.mu.Unlock)
	defer unblock()
	opened, closed := make(chan error, 1), make(chan error, 1)
	go func() { _, err := i.Open(c); opened <- err }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		i.mu.Lock()
		pending := len(i.databases) == 1
		i.mu.Unlock()
		if pending {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Open did not reserve its path")
		}
		time.Sleep(time.Millisecond)
	}
	go func() { closed <- i.Close() }()
	waitInstanceClosed(t, i)
	unblock()
	if err := awaitWAL(t, opened); !errors.Is(err, ErrClosed) {
		t.Fatalf("Open escaped instance Close: %v", err)
	}
	must(t, awaitWAL(t, closed))
	if stats := i.Stats(); stats.CachedPages != 0 || stats.OpenDatabases != 0 {
		t.Fatalf("overlapping Open leaked resources: %+v", stats)
	}
}

func TestInstanceFailedRecoveryReleasesBudget(t *testing.T) {
	i := testInstance(t, 16)
	c := instanceConfig(t, "bad")
	leaf, err := encodePage(&diskPage{kind: pageLeaf, id: 1, lsn: 1})
	must(t, err)
	badMeta, err := encodePage(&diskPage{kind: pageMeta, id: 0, lsn: 99, payload: binary.LittleEndian.AppendUint64(nil, 1)})
	must(t, err)
	writeDeltaFixture(t, c, []logRecord{{Kind: logSystem, LSN: 1, Page: 1, Data: leaf}, {Kind: logSystem, LSN: 2, Page: 0, Data: badMeta}}, nil)
	for range 2 {
		if _, err := i.Open(c); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("corrupt Open or stale path reservation: %v", err)
		}
		if stats := i.Stats(); stats.CachedPages != 0 || stats.DirtyPages != 0 || stats.OpenDatabases != 0 {
			t.Fatalf("failed recovery pinned shared resources: %+v", stats)
		}
	}
	db := instanceFile(t, i, instanceConfig(t, "good"))
	tx := beginTest(t, db, false)
	putTest(t, tx, []byte("good"), []byte("value"))
	must(t, tx.Commit())
}

func TestInstanceCrashHelper(t *testing.T) {
	dir := os.Getenv("SOKV_INSTANCE_CRASH")
	if dir == "" {
		return
	}
	i, err := NewInstance(InstanceConfig{BufferPoolPages: 16})
	must(t, err)
	for _, name := range []string{"a", "b"} {
		c := testConfig(dir)
		c.Name, c.BufferPoolPages = name, 0
		db := instanceFile(t, i, c)
		winner := beginTest(t, db, false)
		for n := range 50 {
			putTest(t, winner, []byte(fmt.Sprint(n)), bytes.Repeat([]byte(name), 4096))
		}
		must(t, winner.Commit())
		loser := beginTest(t, db, false)
		putTest(t, loser, []byte("0"), []byte("uncommitted"))
		putTest(t, loser, []byte("new"), []byte("uncommitted"))
		must(t, db.pool.flush())
		must(t, db.Checkpoint())
	}
	os.Exit(47)
}

func TestInstanceCrashRecoversEachFileIndependently(t *testing.T) {
	dir := artifactDir(t)
	cmd := exec.Command(os.Args[0], "-test.run=^TestInstanceCrashHelper$")
	cmd.Env = append(os.Environ(), "SOKV_INSTANCE_CRASH="+dir)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 47 {
		t.Fatalf("crash helper: %v\n%s", err, out)
	}
	for _, order := range [][]string{{"b", "a"}, {"a", "b"}} {
		i := testInstance(t, 16)
		for _, name := range order {
			c := testConfig(dir)
			c.Name, c.BufferPoolPages = name, 0
			db := instanceFile(t, i, c)
			reader := beginTest(t, db, true)
			for n := range 50 {
				getTest(t, reader, []byte(fmt.Sprint(n)), bytes.Repeat([]byte(name), 4096))
			}
			_, found, err := reader.Get([]byte("new"))
			must(t, err)
			if found {
				t.Fatal("loser insert survived")
			}
			must(t, reader.Close())
		}
		must(t, i.Close())
	}
}

func TestInstanceConcurrentFilesWithVacuumAndSnapshots(t *testing.T) {
	i := testInstance(t, 32)
	dbs := []*DB{instanceFile(t, i, instanceConfig(t, "a")), instanceFile(t, i, instanceConfig(t, "b"))}
	readers := make([]*Transaction, len(dbs))
	for n, db := range dbs {
		seed := beginTest(t, db, false)
		putTest(t, seed, []byte("anchor"), []byte{byte(n)})
		must(t, seed.Commit())
		readers[n] = beginTest(t, db, true)
		t.Cleanup(func() { must(t, readers[n].Close()) })
	}
	start := make(chan struct{})
	done := make(chan error, len(dbs))
	for n, db := range dbs {
		go func() {
			<-start
			done <- func() error {
				for batch := range 20 {
					tx, err := db.Begin(context.Background(), false)
					if err != nil {
						return err
					}
					for key := range 4 {
						_, err = tx.Put(longKey(batch*4+key), bytes.Repeat([]byte{byte(n)}, 4096))
						if err != nil {
							_ = tx.Close()
							return err
						}
					}
					if _, err = tx.Put([]byte("anchor"), []byte("updated")); err != nil {
						_ = tx.Close()
						return err
					}
					if err = tx.Commit(); err != nil {
						return err
					}
					if _, err = db.Vacuum(); err != nil {
						return err
					}
					value, found, err := readers[n].Get([]byte("anchor"))
					if err != nil || !found || !bytes.Equal(value, []byte{byte(n)}) {
						return fmt.Errorf("snapshot changed: value=%v found=%t error=%v", value, found, err)
					}
					if stats := i.Stats(); stats.CachedPages > 32 || stats.DirtyPages < 0 {
						return fmt.Errorf("invalid shared accounting: %+v", stats)
					}
				}
				return nil
			}()
		}()
	}
	close(start)
	for range dbs {
		must(t, awaitWAL(t, done))
	}
	for n, db := range dbs {
		must(t, readers[n].Close())
		reader := beginTest(t, db, true)
		for key := range 80 {
			getTest(t, reader, longKey(key), bytes.Repeat([]byte{byte(n)}, 4096))
		}
		getTest(t, reader, []byte("anchor"), []byte("updated"))
		must(t, reader.Close())
	}
}

func TestInstancePinnedBudgetDoesNotDeadlockAllocation(t *testing.T) {
	i := testInstance(t, 16)
	a := instanceFile(t, i, instanceConfig(t, "a"))
	b := instanceFile(t, i, instanceConfig(t, "b"))
	// Fill and pin the whole budget across two file owners. An allocation can
	// occur while a splitter holds another frame; it must unwind, not wait forever.
	var pinned []*frame
	defer func() {
		for _, f := range pinned {
			f.owner.unpin(f)
		}
	}()
	for _, db := range []*DB{a, b} {
		for _, id := range []uint64{0, 1} {
			f, err := db.pool.pin(id, false)
			must(t, err)
			pinned = append(pinned, f)
		}
	}
	for len(pinned) < 16 {
		id, err := a.tree.alloc()
		must(t, err)
		f, err := a.pool.pin(id, true)
		must(t, err)
		pinned = append(pinned, f)
	}
	done := make(chan error, 1)
	go func() { _, err := b.pool.pin(100, true); done <- err }()
	if err := awaitWAL(t, done); !errors.Is(err, ErrBufferFull) {
		t.Fatalf("saturated allocator: %v", err)
	}
	if i.Stats().CachedPages != 16 {
		t.Fatal("failed allocation consumed an extra frame")
	}
}

func TestByteFacadeUsesExplicitInstance(t *testing.T) {
	i := testInstance(t, 32)
	c := instanceConfig(t, "bytes")
	tree := NewBTreeDiskWithInstance(i, c)
	must(t, tree.Init())
	if i.Stats().OpenDatabases != 1 {
		t.Fatal("byte facade bypassed its instance")
	}
	must(t, tree.Close())
	if i.Stats().OpenDatabases != 0 {
		t.Fatal("byte facade retained its file")
	}
	_ = instanceFile(t, i, c) // closing the facade did not close its instance
}

func TestInstanceCleanerProgressWhilePeerFlushIsBlocked(t *testing.T) {
	i := testInstance(t, 64)
	a := instanceFile(t, i, instanceConfig(t, "slow"))
	b := instanceFile(t, i, instanceConfig(t, "fast"))
	for _, db := range []*DB{a, b} {
		tx := beginTest(t, db, false)
		putTest(t, tx, []byte("key"), []byte("committed"))
		must(t, tx.Commit())
	}
	a.pool.flushMu.Lock()
	unblock := sync.OnceFunc(a.pool.flushMu.Unlock)
	defer unblock()
	i.bufferPoolManager.requestClean()
	deadline := time.Now().Add(5 * time.Second)
	for a.pool.demandFlushes.Load() == 0 || b.pool.dirtyCount.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("one file's paused flush prevented peer cleaning")
		}
		time.Sleep(time.Millisecond)
	}
	if a.pool.dirtyCount.Load() == 0 {
		t.Fatal("slow file's flush was not held")
	}
	tx := beginTest(t, b, true)
	getTest(t, tx, []byte("key"), []byte("committed"))
	must(t, tx.Close())
	unblock()
}
