//go:build darwin && (amd64 || arm64)

package directio

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"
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
	handle := f.handle.(*darwinFile)
	buf := Aligned(Alignment)
	for i := range buf {
		buf[i] = byte(i % 251)
	}
	cb := &darwinAIOCB{fd: int32(handle.file.Fd()), offset: 3 * Alignment, buf: &buf[0], nbytes: uint64(len(buf))}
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
	index, status := awaitDarwinReady(t, []*darwinAIOCB{nil, cb, nil})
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

func awaitDarwinReady(t *testing.T, cbs []*darwinAIOCB) (int, syscall.Errno) {
	t.Helper()
	timeout := unix.NsecToTimespec(int64(5 * time.Second))
	for {
		err := darwinAIOSuspend(cbs, &timeout)
		if err == syscall.EINTR {
			continue
		}
		if err != 0 {
			t.Fatal(err)
		}
		break
	}
	return darwinReady(cbs, 0)
}

func TestDarwinReadyRotatesCompletedSlots(t *testing.T) {
	f := darwinTestFile(t)
	fd := int32(f.handle.(*darwinFile).file.Fd())
	var cbs [3]*darwinAIOCB
	for _, index := range []int{0, 1} {
		buf := Aligned(Alignment)
		cb := &darwinAIOCB{fd: fd, buf: &buf[0], nbytes: uint64(len(buf))}
		var pin runtime.Pinner
		pin.Pin(cb)
		pin.Pin(cb.buf)
		if err := darwinAIOSubmit(cb, false); err != 0 {
			pin.Unpin()
			t.Fatal(err)
		}
		defer func() {
			awaitDarwinReady(t, []*darwinAIOCB{cb})
			if _, err := darwinAIOReturn(cb); err != 0 {
				t.Error(err)
			}
			pin.Unpin()
		}()
		awaitDarwinReady(t, []*darwinAIOCB{cb})
		cbs[index] = cb
	}
	if index, status := darwinReady(cbs[:], 1); index != 1 || status != 0 {
		t.Fatalf("scan from slot 1: index=%d status=%v", index, status)
	}
	if index, status := darwinReady(cbs[:], 2); index != 0 || status != 0 {
		t.Fatalf("scan wrapping to slot 0: index=%d status=%v", index, status)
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

func TestDarwinAIOQueuePressure(t *testing.T) {
	for _, available := range []int{0, 2} {
		t.Run(fmt.Sprintf("available_%d", available), func(t *testing.T) {
			dir, err := os.MkdirTemp("", "sokv-aio-pressure-")
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("artifacts: %s", dir)
			f, err := Open(filepath.Join(dir, "pressure.data"), 16)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := f.Close(); err != nil {
					t.Error(err)
				}
			})
			handle := f.handle.(*darwinFile)
			limit, err := unix.SysctlUint32("kern.aioprocmax")
			if err != nil {
				t.Fatal(err)
			}
			// Read EOF and deliberately retain completed requests until aio_return.
			// This consumes the real process quota, without changing any sysctl.
			var blockers []*darwinAIOCB
			pins := make([]runtime.Pinner, int(limit)+1)
			released := 0
			release := func(count int) {
				for range count {
					cb := blockers[released]
					awaitDarwinReady(t, []*darwinAIOCB{cb})
					if _, err := darwinAIOReturn(cb); err != 0 {
						t.Errorf("release quota: %v", err)
					}
					pins[released].Unpin()
					released++
				}
			}
			t.Cleanup(func() { release(len(blockers) - released) })
			for i := range pins {
				buf := Aligned(Alignment)
				cb := &darwinAIOCB{fd: int32(handle.file.Fd()), buf: &buf[0], nbytes: Alignment}
				pins[i].Pin(cb)
				pins[i].Pin(cb.buf)
				err := darwinAIOSubmit(cb, false)
				if err != 0 {
					pins[i].Unpin()
					if err != syscall.EAGAIN {
						t.Fatalf("fill quota: %v", err)
					}
					break
				}
				blockers = append(blockers, cb)
			}
			if len(blockers) > int(limit) || len(blockers) <= available {
				t.Fatalf("could not fill AIO quota: limit=%d accepted=%d", limit, len(blockers))
			}
			release(available)
			count := 32
			if available == 0 {
				count = 1
			}
			futures := make([]Future, count)
			for i := range futures {
				buf := Aligned(Alignment)
				buf[0], buf[len(buf)-1] = byte(i+1), 91
				futures[i] = f.WriteAt(buf, int64(i)*Alignment)
			}
			if available == 0 {
				select {
				case result := <-futures[0].done:
					t.Fatalf("request completed before quota released: %+v", result)
				case <-time.After(100 * time.Millisecond):
				}
				release(len(blockers) - released)
			}
			for i, future := range futures {
				select {
				case result := <-future.done:
					if result.Err != nil || result.N != Alignment {
						t.Fatalf("write %d under pressure: %+v", i, result)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("worker did not reap and retry after EAGAIN")
				}
			}
			release(len(blockers) - released)
			if err := f.Sync(); err != nil {
				t.Fatal(err)
			}
			for i := range futures {
				buf := Aligned(Alignment)
				if n, err := f.ReadAt(buf, int64(i)*Alignment).Wait(); err != nil || n != Alignment || buf[0] != byte(i+1) || buf[len(buf)-1] != 91 {
					t.Fatalf("read %d after pressure: n=%d err=%v", i, n, err)
				}
			}
		})
	}
}
