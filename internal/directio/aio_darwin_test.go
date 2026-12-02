//go:build darwin && (amd64 || arm64)

package directio

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"unsafe"

	"golang.org/x/sys/unix"
)

func TestDarwinAIOABI(t *testing.T) {
	// Checked against the arm64 and x86_64 SDK <sys/aio.h>/<sys/signal.h>.
	var cb darwinAIOCB
	var event darwinSigevent
	for name, layout := range map[string][2]uintptr{
		"aiocb size": {unsafe.Sizeof(cb), 80}, "aiocb alignment": {unsafe.Alignof(cb), 8},
		"fd": {unsafe.Offsetof(cb.fd), 0}, "offset": {unsafe.Offsetof(cb.offset), 8},
		"buffer": {unsafe.Offsetof(cb.buf), 16}, "length": {unsafe.Offsetof(cb.nbytes), 24},
		"priority": {unsafe.Offsetof(cb.priority), 32}, "event": {unsafe.Offsetof(cb.event), 40},
		"opcode": {unsafe.Offsetof(cb.opcode), 72}, "sigevent size": {unsafe.Sizeof(event), 32},
		"notify": {unsafe.Offsetof(event.notify), 0}, "signo": {unsafe.Offsetof(event.signo), 4},
		"value": {unsafe.Offsetof(event.value), 8}, "function": {unsafe.Offsetof(event.function), 16},
		"attributes": {unsafe.Offsetof(event.attributes), 24},
	} {
		if layout[0] != layout[1] {
			t.Errorf("%s: got %d, want %d", name, layout[0], layout[1])
		}
	}
}

func darwinTestFile(t *testing.T) *File {
	t.Helper()
	dir, err := os.MkdirTemp("", "sokv-darwin-aio-")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("artifacts: %s", dir)
	f, err := OpenWithOptions(filepath.Join(dir, "aio.data"), Options{Workers: 4, QueueDepth: 256})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	})
	return f
}

func TestDarwinAIOReapAfterGC(t *testing.T) {
	f := darwinTestFile(t)
	backend := f.b.(*darwinFile)
	buf := Aligned(Alignment)
	for i := range buf {
		buf[i] = byte(i % 251)
	}
	cb := &darwinAIOCB{fd: int32(backend.file.Fd()), offset: 3 * Alignment, buf: &buf[0], nbytes: uint64(len(buf))}
	var pin runtime.Pinner
	pin.Pin(cb)
	pin.Pin(cb.buf)
	if err := darwinAIOSubmit(cb, true); err != 0 {
		pin.Unpin()
		t.Fatal(err)
	}
	// Keep the request registered across GC, even if the I/O has already
	// finished. Its identity must stay stable until aio_return removes it.
	runtime.GC()
	index, status := backend.ready([]*darwinAIOCB{nil, cb, nil})
	n, err := darwinAIOReturn(cb)
	if err == syscall.EINPROGRESS {
		t.Fatal("ready returned a request still owned by the kernel")
	}
	pin.Unpin()
	if index != 1 || status != 0 || err != 0 || n != len(buf) {
		t.Fatalf("completion: index=%d status=%v n=%d err=%v", index, status, n, err)
	}
	if _, err := darwinAIOReturn(cb); err != syscall.EINVAL {
		t.Fatalf("second reap: %v, want EINVAL", err)
	}
	if err := darwinAIOError(cb); err != syscall.EINVAL {
		t.Fatalf("status of reaped request: %v, want EINVAL", err)
	}
	got := Aligned(len(buf))
	if n, err := f.ReadAt(got, 3*Alignment).Wait(); err != nil || n != len(got) || !bytes.Equal(got, buf) {
		t.Fatalf("read after GC/reap: n=%d err=%v", n, err)
	}
	if n, err := f.ReadAt(got, 4*Alignment).Wait(); err != nil || n != 0 {
		t.Fatalf("EOF: n=%d err=%v", n, err)
	}
}

func TestDarwinAIORejectedSubmission(t *testing.T) {
	buf := Aligned(Alignment)
	cb := &darwinAIOCB{fd: -1, buf: &buf[0], nbytes: uint64(len(buf))}
	var pin runtime.Pinner
	pin.Pin(cb)
	pin.Pin(cb.buf)
	defer pin.Unpin()
	for _, write := range []bool{false, true} {
		if err := darwinAIOSubmit(cb, write); err == 0 {
			t.Fatal("accepted invalid descriptor")
		}
		if err := darwinAIOError(cb); err != syscall.EINVAL {
			t.Fatalf("rejected request was registered: %v", err)
		}
		if _, err := darwinAIOReturn(cb); err != syscall.EINVAL {
			t.Fatalf("rejected request was reapable: %v", err)
		}
	}
}

func TestDarwinAIOReportsCompletionError(t *testing.T) {
	f := darwinTestFile(t)
	seed := Aligned(Alignment)
	seed[0], seed[len(seed)-1] = 17, 93
	if n, err := f.WriteAt(seed, 0).Wait(); err != nil || n != len(seed) {
		t.Fatalf("seed: n=%d err=%v", n, err)
	}
	// A non-null but inaccessible buffer passes AIO submission validation.
	// The kernel's eventual copyout fails with EFAULT, reported as aio_error's
	// return value while the aio_error syscall itself succeeds.
	guard, err := unix.Mmap(-1, 0, Alignment, unix.PROT_NONE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		t.Fatal(err)
	}
	n, readErr := f.ReadAt(guard, 0).Wait()
	if err := unix.Munmap(guard); err != nil {
		t.Fatal(err)
	}
	if n != 0 || !errors.Is(readErr, syscall.EFAULT) {
		t.Fatalf("completion error: n=%d err=%v, want EFAULT", n, readErr)
	}
	got := Aligned(Alignment)
	if n, err := f.ReadAt(got, 0).Wait(); err != nil || n != len(got) || !bytes.Equal(got, seed) {
		t.Fatalf("read after failed operation: n=%d err=%v", n, err)
	}
}
