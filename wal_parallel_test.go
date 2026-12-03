package sokv

import (
	"bytes"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nyan233/sokv/internal/directio"
)

func awaitWAL[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(5 * time.Second):
		t.Fatal("WAL operation did not finish")
		var zero T
		return zero
	}
}

func awaitWALState(t *testing.T, w *wal, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		w.mu.Lock()
		ok := ready()
		w.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("WAL did not reach the expected state")
}

func openParallelWAL(t *testing.T) (*wal, string, walAnchor) {
	t.Helper()
	path := filepath.Join(artifactDir(t), "parallel.wal")
	f, err := directio.Open(path, 8)
	must(t, err)
	anchor := walAnchor{Base: 1, Generation: 1}
	must(t, writeAligned(f, storageHeader(bankMagic, anchor), 0))
	w, err := openWAL(f, anchor, 0)
	must(t, err)
	return w, path, anchor
}

func TestWALBuildersRunConcurrently(t *testing.T) {
	w, _, _ := openParallelWAL(t)
	defer func() { must(t, w.close()) }()
	first, second := make(chan struct{}), make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 2)
	go func() {
		_, err := w.append(logHeaderSize, func(lsn uint64) (logRecord, error) {
			close(first)
			<-release
			return logRecord{Kind: logBegin, Tx: 1}, nil
		})
		done <- err
	}()
	<-first
	go func() {
		_, err := w.append(logHeaderSize, func(lsn uint64) (logRecord, error) {
			close(second)
			return logRecord{Kind: logBegin, Tx: 2}, nil
		})
		done <- err
	}()
	concurrent := false
	select {
	case <-second:
		concurrent = true
	case <-time.After(time.Second):
	}
	close(release)
	for range 2 {
		must(t, <-done)
	}
	if !concurrent {
		t.Fatal("second builder could not run until the first builder released the WAL latch")
	}
}

func TestWALPublishesOnlyContiguousBuilds(t *testing.T) {
	w, path, anchor := openParallelWAL(t)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	entered := make(chan uint64, 16)
	appended := make(chan error, 16)
	appendPage := func(first bool) {
		_, err := w.append(logHeaderSize+PageSize, func(lsn uint64) (logRecord, error) {
			entered <- lsn
			if first {
				<-release
			}
			data, err := encodePage(&diskPage{kind: pageLeaf, id: lsn, lsn: lsn, keys: [][]byte{[]byte("key")}, refs: []uint64{lsn * 10}})
			return logRecord{Kind: logSystem, Page: lsn, Data: data}, err
		})
		appended <- err
	}
	go appendPage(true)
	if lsn := awaitWAL(t, entered); lsn != 1 {
		t.Fatalf("first reservation: %d", lsn)
	}
	for range 15 {
		go appendPage(false)
	}
	for range 15 {
		awaitWAL(t, entered)
	}
	awaitWALState(t, w, func() bool {
		ready := 0
		for b := w.buildHead; b != nil; b = b.next {
			if b.data != nil {
				ready++
			}
		}
		return ready == 15
	})
	for range 15 {
		must(t, awaitWAL(t, appended))
	}
	// Ready records are usable for logical undo even behind an unrelated slow
	// builder. Neither the disk prefix nor a force may cross that builder.
	readyRecord, err := w.record(16)
	must(t, err)
	if readyRecord.LSN != 16 {
		t.Fatal("ready record unavailable for undo")
	}
	flushed := make(chan error, 1)
	go func() { flushed <- w.flush(16) }()
	awaitWALState(t, w, func() bool { return w.forceThrough == 16 })
	w.mu.Lock()
	last, durable, pending := w.last, w.durable, len(w.pending)
	w.mu.Unlock()
	if last != 0 || durable != 0 || pending != 0 || len(w.metadata()) != 0 {
		t.Fatalf("published across a hole: last=%d durable=%d pending=%d", last, durable, pending)
	}
	select {
	case err := <-flushed:
		t.Fatalf("force crossed an unfinished builder: %v", err)
	default:
	}
	unblock()
	must(t, awaitWAL(t, appended))
	must(t, awaitWAL(t, flushed))
	must(t, w.close())

	f, err := directio.Open(path, 8)
	must(t, err)
	w, err = openWAL(f, anchor, 0)
	must(t, err)
	defer func() { must(t, w.close()) }()
	if w.last != 16 {
		t.Fatalf("recovered through %d, want 16", w.last)
	}
	for lsn := uint64(1); lsn <= 16; lsn++ {
		r, err := w.record(lsn)
		must(t, err)
		p, err := decodePage(r.Data, lsn)
		must(t, err)
		if r.LSN != lsn || p.lsn != lsn || len(p.keys) != 1 || !bytes.Equal(p.keys[0], []byte("key")) || p.refs[0] != lsn*10 {
			t.Fatalf("record/page LSN or contents changed: record=%+v page=%+v", r, p)
		}
	}
}

func TestWALBuildFailureWakesAllWaiters(t *testing.T) {
	w, path, anchor := openParallelWAL(t)
	seed, err := w.add(logRecord{Kind: logEnd, Tx: 99})
	must(t, err)
	must(t, w.flush(seed))
	release, entered := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	failure := errors.New("injected page encoding failure")
	appended := make(chan error, 3)
	go func() {
		_, err := w.append(logHeaderSize, func(uint64) (logRecord, error) {
			close(entered)
			<-release
			return logRecord{}, failure
		})
		appended <- err
	}()
	awaitWAL(t, entered)
	// An overestimated bound lets us fill admission without a large allocation.
	go func() {
		_, err := w.append(logBufferLimit, func(uint64) (logRecord, error) {
			return logRecord{Kind: logEnd}, nil
		})
		appended <- err
	}()
	must(t, awaitWAL(t, appended))
	awaitWALState(t, w, func() bool { return w.buildHead.next != nil && w.buildHead.next.data != nil })
	var called atomic.Bool
	go func() {
		_, err := w.append(logHeaderSize, func(uint64) (logRecord, error) {
			called.Store(true)
			return logRecord{Kind: logEnd}, nil
		})
		appended <- err
	}()
	awaitWALState(t, w, func() bool { return w.spaceChanged != nil })
	flushed := make(chan error, 1)
	go func() { flushed <- w.flush(seed + 2) }()
	awaitWALState(t, w, func() bool { return w.forceThrough == seed+2 })
	unblock()
	for range 2 {
		if err := awaitWAL(t, appended); !errors.Is(err, failure) {
			t.Fatalf("append error: %v", err)
		}
	}
	if err := awaitWAL(t, flushed); !errors.Is(err, failure) {
		t.Fatalf("flush error: %v", err)
	}
	if called.Load() {
		t.Fatal("admitted another builder beyond the memory bound")
	}
	if err := w.close(); !errors.Is(err, failure) {
		t.Fatalf("close error: %v", err)
	}
	f, err := directio.Open(path, 8)
	must(t, err)
	w, err = openWAL(f, anchor, 0)
	must(t, err)
	defer func() { must(t, w.close()) }()
	if w.last != seed {
		t.Fatalf("failure damaged durable prefix or persisted a hole: %d", w.last)
	}
	r, err := w.record(seed)
	must(t, err)
	if r.Tx != 99 {
		t.Fatal("previously durable record changed")
	}
}

func TestWALCloseDrainsReservedBuilders(t *testing.T) {
	w, path, anchor := openParallelWAL(t)
	release, entered := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	appended := make(chan error, 1)
	go func() {
		_, err := w.append(logHeaderSize, func(uint64) (logRecord, error) {
			close(entered)
			<-release
			return logRecord{Kind: logEnd, Tx: 7}, nil
		})
		appended <- err
	}()
	awaitWAL(t, entered)
	closed := make(chan error, 1)
	go func() { closed <- w.close() }()
	awaitWALState(t, w, func() bool { return w.closing && w.forceThrough == 1 })
	if _, err := w.add(logRecord{Kind: logEnd}); !errors.Is(err, ErrClosed) {
		t.Fatalf("append after closing: %v", err)
	}
	select {
	case err := <-closed:
		t.Fatalf("close skipped a reserved builder: %v", err)
	default:
	}
	unblock()
	must(t, awaitWAL(t, appended))
	must(t, awaitWAL(t, closed))
	f, err := directio.Open(path, 8)
	must(t, err)
	w, err = openWAL(f, anchor, 0)
	must(t, err)
	defer func() { must(t, w.close()) }()
	if w.last != 1 {
		t.Fatalf("close lost the accepted record: %d", w.last)
	}
}

func TestWALPreparationDuringForceDoesNotRequestAnother(t *testing.T) {
	w, _, _ := openParallelWAL(t)
	// Pause the physical writer to hold a requested force in flight. Consuming
	// its wake models the writer taking the first batch before I/O completes.
	close(w.stop)
	<-w.done
	w.stop, w.done = make(chan struct{}), make(chan struct{})
	lsn, err := w.add(logRecord{Kind: logBegin, Tx: 1})
	must(t, err)
	flushed := make(chan error, 1)
	go func() { flushed <- w.flush(lsn) }()
	awaitWAL(t, w.wake)
	_, err = w.add(logRecord{Kind: logBegin, Tx: 2})
	must(t, err)
	extra := false
	select {
	case <-w.wake:
		extra = true
	default:
	}
	go w.run()
	w.mu.Lock()
	w.requestFlushLocked()
	w.mu.Unlock()
	must(t, awaitWAL(t, flushed))
	must(t, w.close())
	if extra {
		t.Fatal("unrelated transaction preparation requested another force")
	}
}

func TestWALReadyUpdatesRemainVisibleAndUndoableBehindGap(t *testing.T) {
	c := testConfig(artifactDir(t))
	db := openTest(t, c)
	seed := beginTest(t, db, false)
	putTest(t, seed, []byte("key"), []byte("old"))
	must(t, seed.Commit())
	before, err := db.tree.head([]byte("key"))
	must(t, err)
	reader := beginTest(t, db, true)
	release, entered := make(chan struct{}), make(chan uint64, 1)
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	gapDone := make(chan error, 1)
	go func() {
		db.checkpointMu.RLock()
		_, err := db.wal.append(logHeaderSize, func(lsn uint64) (logRecord, error) {
			entered <- lsn
			<-release
			return logRecord{Kind: logEnd}, nil
		})
		db.checkpointMu.RUnlock()
		gapDone <- err
	}()
	gap := awaitWAL(t, entered)
	prepared := make(chan *Transaction, 1)
	go func() {
		tx := beginTest(t, db, false)
		putTest(t, tx, []byte("key"), []byte("new"))
		prepared <- tx
	}()
	writer := awaitWAL(t, prepared)
	getTest(t, writer, []byte("key"), []byte("new"))
	getTest(t, reader, []byte("key"), []byte("old"))
	rolledBack := make(chan error, 1)
	go func() { rolledBack <- writer.Rollback() }()
	awaitWALState(t, db.wal, func() bool { return db.wal.forceThrough > gap })
	head, err := db.tree.head([]byte("key"))
	must(t, err)
	if head != before {
		t.Fatal("logical undo could not use ready records behind the WAL gap")
	}
	select {
	case err := <-rolledBack:
		t.Fatalf("rollback force crossed a WAL gap: %v", err)
	default:
	}
	unblock()
	must(t, awaitWAL(t, gapDone))
	must(t, awaitWAL(t, rolledBack))
	must(t, reader.Close())
	must(t, db.Close())
	db = openTest(t, c)
	reader = beginTest(t, db, true)
	getTest(t, reader, []byte("key"), []byte("old"))
	must(t, reader.Close())
	must(t, db.Close())
}
