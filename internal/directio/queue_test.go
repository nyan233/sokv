package directio

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type queueProbe struct {
	pump  func(int, func() *request)
	force func() error
}

func (b *queueProbe) run(depth int, next func() *request) { b.pump(depth, next) }
func (b *queueProbe) sync() error                         { return b.force() }
func (*queueProbe) size() (int64, error)                  { return 0, nil }
func (*queueProbe) truncate(int64) error                  { return nil }
func (*queueProbe) close() error                          { return nil }

func TestQueueRefillsBeforeSlowRequestAndHonorsSync(t *testing.T) {
	fast, queued, refilled, release := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	events := make(chan error, 8)
	calls, synced := 0, false // only accessed by File.run
	probe := &queueProbe{force: func() error { synced = true; return nil }}
	probe.pump = func(depth int, next func() *request) {
		calls++
		if calls == 1 {
			first, second := next(), next()
			if depth != 2 || first == nil || second == nil {
				events <- fmt.Errorf("missing initial I/O window")
				return
			}
			second.done <- Result{N: len(second.buf)}
			close(fast)
			<-queued
			third := next()
			if third == nil || third.off != 2*Alignment {
				events <- fmt.Errorf("queue did not refill while first request remained in flight")
			} else {
				third.done <- Result{N: len(third.buf)}
			}
			if next() != nil || next() != nil || synced {
				events <- fmt.Errorf("request or Sync crossed a pending barrier")
			}
			close(refilled)
			<-release
			first.done <- Result{N: len(first.buf)}
		} else {
			r := next()
			if !synced || r == nil || r.off != 3*Alignment {
				events <- fmt.Errorf("post-barrier request ran before force")
			}
			if r != nil {
				r.done <- Result{N: len(r.buf)}
			}
		}
	}
	f := &File{b: probe, queue: make(chan *request, 8), stopped: make(chan struct{})}
	first := f.WriteAt(Aligned(Alignment), 0)
	second := f.WriteAt(Aligned(Alignment), Alignment)
	go f.run(2)
	awaitQueueSignal(t, fast)
	third := f.WriteAt(Aligned(Alignment), 2*Alignment)
	barrier := f.submit(&request{barrier: true})
	fourth := f.WriteAt(Aligned(Alignment), 3*Alignment)
	close(queued)
	awaitQueueSignal(t, refilled)
	close(release)
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	for _, future := range []Future{first, second, third, barrier, fourth} {
		if _, err := future.Wait(); err != nil {
			t.Fatal(err)
		}
	}
	close(events)
	for err := range events {
		t.Error(err)
	}
}

func awaitQueueSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("queue stalled")
	}
}

func TestNativeCloseDrainsRefilledQueue(t *testing.T) {
	dir, err := os.MkdirTemp("", "sokv-io-drain-")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("artifacts: %s", dir)
	f, err := Open(filepath.Join(dir, "drain.data"), 4)
	if err != nil {
		t.Fatal(err)
	}
	var futures []Future
	for i := range 128 {
		buf := Aligned(Alignment)
		buf[0] = byte(i)
		futures = append(futures, f.WriteAt(buf, int64(i)*Alignment))
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	for _, future := range futures {
		if n, err := future.Wait(); n != Alignment || err != nil {
			t.Fatalf("Close returned before write drained: n=%d err=%v", n, err)
		}
	}
}
