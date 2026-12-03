//go:build windows

package directio

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"golang.org/x/sys/windows"
)

func windowsTestPaths(t *testing.T) (string, string) {
	t.Helper()
	dir, err := os.MkdirTemp("", "sokv-windows-iocp-")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("artifacts: %s", dir)
	return filepath.Join(dir, "a.data"), filepath.Join(dir, "b.data")
}

func TestWindowsFilesShareCompletionPort(t *testing.T) {
	pathA, pathB := windowsTestPaths(t)
	opts := Options{Workers: 2, QueueDepth: 2}
	e, err := NewEngine(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	open := func(path string) *File {
		t.Helper()
		f, err := e.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	a, b := open(pathA), open(pathB)
	driver := e.driver.(*windowsEngine)
	ha, hb := a.handle.(*windowsFile), b.handle.(*windowsFile)
	if ha.engine != driver || hb.engine != driver || ha.handle == hb.handle || cap(driver.slots) != opts.Workers*opts.QueueDepth {
		t.Fatal("files do not have distinct handles on the same bounded completion port")
	}
	if duplicate, err := e.Open(pathA); !errors.Is(err, windows.ERROR_SHARING_VIOLATION) {
		if duplicate != nil {
			_ = duplicate.Close()
		}
		t.Fatalf("open live path: %v, want sharing violation", err)
	}

	const blocks = 8
	var writes [2 * blocks]Future
	for i := range blocks {
		for j, file := range []*File{a, b} {
			buf := Aligned(Alignment)
			copy(buf, bytes.Repeat([]byte{byte(2*i + j + 1)}, len(buf)))
			writes[2*i+j] = file.WriteAt(buf, int64(i)*Alignment)
		}
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	for i, future := range writes {
		if n, err := future.Wait(); n != Alignment || err != nil {
			t.Fatalf("write %d: n=%d err=%v", i, n, err)
		}
	}

	a = open(pathA)
	for i := range blocks {
		for j, file := range []*File{a, b} {
			buf := Aligned(Alignment)
			n, err := file.ReadAt(buf, int64(i)*Alignment).Wait()
			if n != Alignment || err != nil || !bytes.Equal(buf, bytes.Repeat([]byte{byte(2*i + j + 1)}, Alignment)) {
				t.Fatalf("read file %d block %d: n=%d err=%v", j, i, n, err)
			}
		}
	}
}

func TestWindowsRequestErrorLeavesPeerAvailable(t *testing.T) {
	_, path := windowsTestPaths(t)
	e, err := NewEngine(Options{Workers: 2, QueueDepth: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	f, err := e.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	invalid := &File{
		engine:  e,
		handle:  &windowsFile{handle: windows.InvalidHandle},
		closing: make(chan struct{}),
	}
	if _, err := invalid.WriteAt(Aligned(Alignment), 0).Wait(); !errors.Is(err, windows.ERROR_INVALID_HANDLE) {
		t.Fatalf("invalid handle write: %v", err)
	}
	if n, err := f.WriteAt(Aligned(Alignment), 0).Wait(); n != Alignment || err != nil {
		t.Fatalf("peer write: n=%d err=%v", n, err)
	}
	if err := f.Sync(); err != nil {
		t.Fatalf("peer Sync: %v", err)
	}
}

func TestWindowsFailureDrainsWithoutCompletionThread(t *testing.T) {
	pathA, pathB := windowsTestPaths(t)
	opts := Options{Workers: 1, QueueDepth: 4}
	native, err := newNativeEngine(opts)
	if err != nil {
		t.Fatal(err)
	}
	driver := native.(*windowsEngine)
	failure := errors.New("completion port failure")
	t.Cleanup(func() {
		if err := driver.close(); err != nil && !errors.Is(err, failure) {
			t.Error(err)
		}
	})
	s := newScheduler(opts)
	var files []*File
	for _, path := range []string{pathA, pathB} {
		h, err := driver.openFile(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := h.close(); err != nil {
				t.Error(err)
			}
		})
		files = append(files, &File{handle: h})
	}

	// Queue the stop packet first, so the only consumer exits without dequeuing
	// any I/O packets. The real port still has operations on both files to drain.
	if err := windows.PostQueuedCompletionStatus(driver.port, 0, windowsStopKey, nil); err != nil {
		t.Fatal(err)
	}
	var requests []*request
	for _, f := range files {
		for i := range 2 {
			r := &request{owner: f, write: true, buf: Aligned(Alignment), off: int64(i) * Alignment, done: make(chan Result, 1)}
			f.pending.Add(1)
			driver.slots <- struct{}{}
			driver.submitRequest(r)
			requests = append(requests, r)
		}
	}
	pending := len(driver.pending)
	driver.consume(s)
	driver.fail(s, failure)
	driver.shutdown(s, new(sync.WaitGroup))
	if pending != len(requests) || len(driver.events) != len(requests) || len(driver.slots) != 0 {
		t.Fatalf("pending before failure=%d events after drain=%d occupied slots=%d", pending, len(driver.events), len(driver.slots))
	}
	for i, r := range requests {
		select {
		case result := <-r.done:
			if result.N != 0 || !errors.Is(result.Err, failure) {
				t.Errorf("operation %d after failure: %+v", i, result)
			}
		default:
			t.Errorf("operation %d did not complete", i)
		}
	}
}
