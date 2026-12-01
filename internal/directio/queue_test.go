package directio

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

type queueProbe struct {
	process func(*request)
	force   func() error
	resize  func(int64) error
}

func (b *queueProbe) run(depth int, next func() *request) {
	for r := next(); r != nil; r = next() {
		b.process(r)
	}
}
func (b *queueProbe) runWorkers(depth, workers int, input <-chan *request) {
	qs := make([]nativeQueue, workers)
	for i := range qs {
		qs[i] = b
	}
	runQueues(qs, depth, input)
}
func (b *queueProbe) sync() error            { return b.force() }
func (*queueProbe) size() (int64, error)     { return 0, nil }
func (b *queueProbe) truncate(n int64) error { return b.resize(n) }
func (*queueProbe) close() error             { return nil }
func probeFile(b backend, workers int) *File {
	f := &File{b: b, queue: make(chan *request, 8), stopped: make(chan struct{})}
	go func() { defer close(f.stopped); b.runWorkers(2, workers, f.queue); f.closeErr = b.close() }()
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

func TestInvalidQueueOptions(t *testing.T) {
	for _, o := range []Options{{Workers: -1, QueueDepth: 256}, {Workers: 65, QueueDepth: 256}, {Workers: 4, QueueDepth: -1}, {Workers: 4, QueueDepth: 1025}} {
		if _, err := OpenWithOptions("must-not-be-created", o); err == nil {
			t.Fatalf("accepted %+v", o)
		}
	}
}
