package directio

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type queueProbe struct {
	workers int
	process func(*request)
	force   func() error
	resize  func(int64) error
}

func (b *queueProbe) run(s *scheduler) {
	var wg sync.WaitGroup
	wg.Add(b.workers)
	for range b.workers {
		go func() {
			defer wg.Done()
			for r := s.next(true); r != nil; r = s.next(true) {
				b.process(r)
			}
		}()
	}
	wg.Wait()
}

func (b *queueProbe) openFile(string) (fileHandle, error) { return b, nil }
func (b *queueProbe) sync() error                         { return b.force() }
func (*queueProbe) size() (int64, error)                  { return 0, nil }
func (b *queueProbe) truncate(n int64) error              { return b.resize(n) }
func (*queueProbe) close() error                          { return nil }
func probeFile(b *queueProbe, workers int) *File {
	b.workers = workers
	e := startEngine(b, Options{Workers: workers, QueueDepth: 2})
	f, _ := e.open("", true)
	return f
}
func awaitQueueSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("queue stalled")
	}
}

func TestSharedQueueDispatchesByClassAndFile(t *testing.T) {
	s := newScheduler(Options{Workers: 2, QueueDepth: 8})
	a, b := new(File), new(File)
	requests := []*request{
		{owner: a, off: Alignment}, {owner: a, off: 2 * Alignment}, {owner: a, off: 3 * Alignment},
		{owner: b, off: Alignment}, {owner: b, off: 2 * Alignment}, {owner: b, off: 3 * Alignment},
		{owner: a, class: bulk}, {owner: a, class: bulk}, {owner: b, class: bulk},
	}
	for _, r := range requests {
		r.done = make(chan Result, 1)
		if available, err := s.submit(r); err != nil || available != nil {
			t.Fatalf("admission failed: %v", err)
		}
	}
	for _, index := range []int{0, 3, 1, 4, 6, 2, 5, 8, 7} {
		r := s.next(false)
		if r != requests[index] {
			t.Fatalf("dispatch got %p, want request %d (%p)", r, index, requests[index])
		}
		r.complete(Result{})
	}
}

func TestSharedQueueReservesAdmissionForBothClasses(t *testing.T) {
	for _, class := range []requestClass{foreground, bulk} {
		s := newScheduler(Options{Workers: 1, QueueDepth: 1})
		a, b := new(File), new(File)
		first := &request{owner: a, class: class, done: make(chan Result, 1)}
		second := &request{owner: b, class: 1 - class, done: make(chan Result, 1)}
		if available, err := s.submit(first); err != nil || available != nil {
			t.Fatalf("first admission: %v", err)
		}
		available, err := s.submit(&request{owner: a, class: class})
		if err != nil || available == nil {
			t.Fatal("full class must wait for admission")
		}
		if wait, err := s.submit(second); err != nil || wait != nil {
			t.Fatalf("other class could not use its reserved space: %v", err)
		}
		for range 2 {
			s.next(false).complete(Result{})
		}
		awaitQueueSignal(t, available)
	}
}

func TestFileFencesIgnoreOtherFilesAndUnadmittedWork(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var unblock sync.Once
	defer unblock.Do(func() { close(release) })
	probe := &queueProbe{
		workers: 1,
		process: func(r *request) {
			if r.off == 0 {
				close(started)
				<-release
			}
			r.complete(Result{N: len(r.buf)})
		},
		force:  func() error { return nil },
		resize: func(int64) error { return nil },
	}
	e := startEngine(probe, Options{Workers: 1, QueueDepth: 1})
	a, _ := e.Open("a")
	b, _ := e.Open("b")
	first := a.WriteAt(Aligned(Alignment), 0)
	awaitQueueSignal(t, started)
	second := a.WriteAt(Aligned(Alignment), Alignment) // occupies the only foreground queue slot
	waiting := make(chan Future, 1)
	go func() { waiting <- b.ReadAt(Aligned(Alignment), Alignment) }()
	deadline := time.Now().Add(time.Second)
	for {
		e.scheduler.mu.Lock()
		blocked := e.scheduler.space[foreground] != nil
		e.scheduler.mu.Unlock()
		if blocked {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("foreground admission never waited")
		}
		runtime.Gosched()
	}
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		if err := errors.Join(b.Sync(), b.Truncate(0), b.Close(), b.Close()); err != nil {
			t.Error(err)
		}
	}()
	awaitQueueSignal(t, closed)
	select {
	case future := <-waiting:
		if _, err := future.Wait(); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("unadmitted request returned %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("closing the file did not wake its blocked submission")
	}
	unblock.Do(func() { close(release) })
	for _, future := range []Future{first, second, a.ReadAt(Aligned(Alignment), Alignment)} {
		if n, err := future.Wait(); n != Alignment || err != nil {
			t.Fatalf("other file I/O: %d %v", n, err)
		}
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSharedQueueFailureReturnsQueuedBuffersBeforeInFlight(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var unblock sync.Once
	defer unblock.Do(func() { close(release) })
	probe := &queueProbe{workers: 1, process: func(r *request) {
		close(started)
		<-release
		r.complete(Result{N: len(r.buf)})
	}}
	e := startEngine(probe, Options{Workers: 1, QueueDepth: 2})
	a, _ := e.Open("a")
	b, _ := e.Open("b")
	first := a.ReadAt(Aligned(Alignment), 0)
	awaitQueueSignal(t, started)
	queued := b.ReadAt(Aligned(Alignment), 0)
	queuedBulk := a.BulkWriteAt(Aligned(Alignment), Alignment)
	want := errors.New("native queue failed")
	e.scheduler.fail(want)
	for _, future := range []Future{queued, queuedBulk, b.ReadAt(Aligned(Alignment), 0)} {
		select {
		case result := <-future.done:
			if !errors.Is(result.Err, want) {
				t.Fatalf("request error: %v", result.Err)
			}
		case <-time.After(time.Second):
			t.Fatal("failed scheduler retained queued or newly submitted I/O")
		}
	}
	if _, err := e.Open("c"); !errors.Is(err, want) {
		t.Fatalf("failed engine open: %v", err)
	}
	select {
	case <-first.done:
		t.Fatal("scheduler returned a buffer still owned by the driver")
	default:
	}
	unblock.Do(func() { close(release) })
	if err := e.Close(); !errors.Is(err, want) {
		t.Fatalf("engine close: %v", err)
	}
	if n, err := first.Wait(); err != nil || n != Alignment {
		t.Fatalf("dispatched request: %d %v", n, err)
	}
}

func TestMultipleWorkersAndFileWideBarrier(t *testing.T) {
	for _, operation := range []string{"sync", "truncate"} {
		t.Run(operation, func(t *testing.T) {
			slow, release, barrier, forceDone := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
			var forced atomic.Bool
			probe := &queueProbe{process: func(r *request) {
				if r.off == 0 {
					close(slow)
					<-release
				}
				if r.off == 2*Alignment && !forced.Load() {
					t.Error("post-barrier I/O was submitted early")
				}
				r.complete(Result{N: len(r.buf)})
			}}
			apply := func() error { close(barrier); <-forceDone; forced.Store(true); return nil }
			probe.force = apply
			probe.resize = func(n int64) error {
				if n != Alignment {
					t.Error("wrong truncate size")
				}
				return apply()
			}
			f := probeFile(probe, 4)
			first := f.WriteAt(Aligned(Alignment), 0)
			awaitQueueSignal(t, slow)
			// A second worker must make progress while the first is held.
			second := f.ReadAt(Aligned(Alignment), Alignment)
			select {
			case r := <-second.done:
				if r.Err != nil {
					t.Fatal(r.Err)
				}
			case <-time.After(time.Second):
				t.Fatal("workers serialized independent requests")
			}
			completed := make(chan error, 1)
			go func() {
				if operation == "sync" {
					completed <- f.Sync()
				} else {
					completed <- f.Truncate(Alignment)
				}
			}()
			// Wait for the admission gate, while the earlier request remains held.
			deadline := time.Now().Add(time.Second)
			for f.mu.TryRLock() {
				f.mu.RUnlock()
				if time.Now().After(deadline) {
					t.Fatal("barrier did not acquire gate")
				}
				runtime.Gosched()
			}
			select {
			case <-barrier:
				t.Fatal("file operation passed unfinished I/O")
			default:
			}
			later := make(chan Future, 1)
			go func() { later <- f.WriteAt(Aligned(Alignment), 2*Alignment) }()
			close(release)
			awaitQueueSignal(t, barrier)
			select {
			case <-later:
				t.Fatal("new admission crossed force")
			default:
			}
			close(forceDone)
			if err := <-completed; err != nil {
				t.Fatal(err)
			}
			if _, err := first.Wait(); err != nil {
				t.Fatal(err)
			}
			if _, err := (<-later).Wait(); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestBarrierErrorReleasesAdmissionGate(t *testing.T) {
	want := errors.New("force failed")
	f := probeFile(&queueProbe{process: func(r *request) { r.complete(Result{N: len(r.buf)}) }, force: func() error { return want }}, 4)
	if err := f.Sync(); !errors.Is(err, want) {
		t.Fatalf("force error: %v", err)
	}
	future := f.ReadAt(Aligned(Alignment), 0)
	select {
	case <-future.done:
	case <-time.After(time.Second):
		t.Fatal("failed force retained admission gate")
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestNativeMultipleWorkersDrainAndReopen(t *testing.T) {
	dir, err := os.MkdirTemp("", "sokv-io-multi-")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("artifacts: %s", dir)
	path := filepath.Join(dir, "drain.data")
	f, err := OpenWithOptions(path, Options{Workers: 4, QueueDepth: 256})
	if err != nil {
		t.Fatal(err)
	}
	var futures []Future
	for i := range 512 {
		buf := Aligned(Alignment)
		buf[0], buf[len(buf)-1] = byte(i), byte(i>>8)
		futures = append(futures, f.WriteAt(buf, int64(i)*Alignment))
	}
	// Sync alone must wait across every queue, even before the Futures are read.
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	for _, future := range futures {
		if n, err := future.Wait(); n != Alignment || err != nil {
			t.Fatalf("write: %d %v", n, err)
		}
	}
	f, err = OpenWithOptions(path, Options{Workers: 4, QueueDepth: 256})
	if err != nil {
		t.Fatal(err)
	}
	buffers := make([][]byte, 512)
	for i := range buffers {
		buffers[i] = Aligned(Alignment)
		futures[i] = f.ReadAt(buffers[i], int64(i)*Alignment)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	for i, future := range futures {
		n, err := future.Wait()
		if n != Alignment || err != nil || buffers[i][0] != byte(i) || buffers[i][Alignment-1] != byte(i>>8) {
			t.Fatalf("read %d: %d %v", i, n, err)
		}
	}
}

func TestNativeSharedEngineRoutesFileRequests(t *testing.T) {
	dir, err := os.MkdirTemp("", "sokv-io-shared-")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("artifacts: %s", dir)
	engine, err := NewEngine(Options{Workers: 2, QueueDepth: 4})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := engine.Close(); err != nil {
			t.Error(err)
		}
	})
	var files [4]*File
	var writes [32]Future
	for i := range files {
		files[i], err = engine.Open(filepath.Join(dir, fmt.Sprintf("%d.data", i)))
		if err != nil {
			t.Fatal(err)
		}
	}
	for i := range writes {
		b := Aligned(Alignment)
		b[0] = byte(i + 1)
		writes[i] = files[i%len(files)].BulkWriteAt(b, int64(i/len(files))*Alignment)
	}
	if err := files[0].Close(); err != nil {
		t.Fatal(err)
	}
	files[0], err = engine.Open(filepath.Join(dir, "0.data"))
	if err != nil {
		t.Fatal(err)
	}
	for i, write := range writes {
		if n, err := write.Wait(); err != nil || n != Alignment {
			t.Fatalf("write %d: %d %v", i, n, err)
		}
		b := Aligned(Alignment)
		if n, err := files[i%len(files)].ReadAt(b, int64(i/len(files))*Alignment).Wait(); err != nil || n != Alignment || b[0] != byte(i+1) {
			t.Fatalf("read %d: length=%d value=%d err=%v", i, n, b[0], err)
		}
	}
}

func TestInvalidQueueOptions(t *testing.T) {
	for _, o := range []Options{{Workers: -1, QueueDepth: 256}, {Workers: max(64, runtime.NumCPU()) + 1, QueueDepth: 256}, {Workers: 4, QueueDepth: -1}, {Workers: 4, QueueDepth: 1025}} {
		if _, err := OpenWithOptions("must-not-be-created", o); err == nil {
			t.Fatalf("accepted %+v", o)
		}
	}
}
