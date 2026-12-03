//go:build linux && (amd64 || arm64)

package directio

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestLinuxRingsSharedByExclusiveFiles(t *testing.T) {
	dir, err := os.MkdirTemp("", "sokv-rings-")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("artifacts: %s", dir)
	const workers, depth = 4, 256
	e, err := NewEngine(Options{Workers: workers, QueueDepth: depth})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	paths := []string{
		filepath.Join(dir, "a.data"),
		filepath.Join(dir, "b.data"),
		filepath.Join(dir, "c.data"),
	}
	files := make([]*File, len(paths))
	for i, path := range paths {
		f, err := e.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		files[i] = f
		flags, err := unix.FcntlInt(f.handle.(*linuxFile).file.Fd(), unix.F_GETFL, 0)
		if err != nil {
			t.Fatal(err)
		}
		if flags&(unix.O_DIRECT|unix.O_SYNC) != unix.O_DIRECT|unix.O_SYNC {
			t.Fatalf("file flags %#x do not enable both O_DIRECT and full O_SYNC", flags)
		}
		duplicate, err := e.Open(path)
		if err == nil {
			duplicate.Close()
			t.Fatalf("duplicate open acquired the exclusive file lock for %s", path)
		}
		if !errors.Is(err, unix.EWOULDBLOCK) {
			t.Fatalf("duplicate open: %v", err)
		}
	}
	rings := e.driver.(*linuxEngine).queues
	if len(rings) != workers {
		t.Fatalf("%d files share %d rings, want %d", len(files), len(rings), workers)
	}
	seen := make(map[int]bool)
	for _, q := range rings {
		if seen[q.ring] || q.p.sqEntries < depth {
			t.Fatal("invalid native ring")
		}
		seen[q.ring] = true
	}

	write := func(f *File, value byte) Future {
		buf := Aligned(Alignment)
		copy(buf, bytes.Repeat([]byte{value}, Alignment))
		return f.WriteAt(buf, 0)
	}
	want := []byte{'a', 'b', 'c'}
	writes := make([]Future, len(files))
	for i, f := range files {
		writes[i] = write(f, want[i])
	}
	// Close A before waiting for its write, then keep using B and reopen A.
	if err := files[0].Close(); err != nil {
		t.Fatal(err)
	}
	for i, future := range writes {
		if n, err := future.Wait(); n != Alignment || err != nil {
			t.Fatalf("write %d: %d %v", i, n, err)
		}
	}
	want[1] = 'B'
	if n, err := write(files[1], want[1]).Wait(); n != Alignment || err != nil {
		t.Fatalf("write after closing peer: %d %v", n, err)
	}
	files[0], err = e.Open(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	for i, f := range files {
		buf := Aligned(Alignment)
		n, err := f.ReadAt(buf, 0).Wait()
		if n != Alignment || err != nil || !bytes.Equal(buf, bytes.Repeat([]byte{want[i]}, Alignment)) {
			t.Fatalf("read %d: %d %v (first byte %q, want %q)", i, n, err, buf[0], want[i])
		}
	}
}

func TestLinuxRingFillsEmptySlotBeforeEarlierCompletion(t *testing.T) {
	e, err := NewEngine(Options{Workers: 1, QueueDepth: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	dir, err := os.MkdirTemp("", "sokv-rings-window-")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("artifacts: %s", dir)
	target, err := e.Open(filepath.Join(dir, "target.data"))
	if err != nil {
		t.Fatal(err)
	}

	// An internal pipe request keeps the first native operation in flight
	// until the writer closes. The ordinary file write must use the other slot.
	var fds [2]int
	if err := unix.Pipe2(fds[:], unix.O_CLOEXEC); err != nil {
		t.Fatal(err)
	}
	reader := &File{
		engine:  e,
		handle:  &linuxFile{file: os.NewFile(uintptr(fds[0]), "window-pipe")},
		closing: make(chan struct{}),
	}
	defer reader.Close()
	defer unix.Close(fds[1])

	first := &request{owner: reader, buf: Aligned(Alignment), off: -1, done: make(chan Result, 1)}
	if space, err := e.scheduler.submit(first); space != nil || err != nil {
		t.Fatalf("pipe request was not admitted: %v", err)
	}
	q := e.driver.(*linuxEngine).queues[0]
	deadline := time.Now().Add(5 * time.Second)
	for atomic.LoadUint32(u32(q.sq, q.p.sq.head)) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("pipe request did not reach the kernel")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case res := <-first.done:
		t.Fatalf("pipe request completed early: %+v", res)
	default:
	}
	second := target.WriteAt(Aligned(Alignment), 0)
	select {
	case res := <-second.done:
		if res.N != Alignment || res.Err != nil {
			t.Fatalf("write: %+v", res)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("write waited for the earlier pipe request")
	}
	select {
	case res := <-first.done:
		t.Fatalf("pipe request completed early: %+v", res)
	default:
	}
}
