//go:build darwin && (amd64 || arm64)

package directio

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Darwin's 64-bit aiocb/sigevent ABI from XNU bsd/sys/{aio,signal}.h.
// SIGEV_NONE is zero. The kernel copies the control block on submission but
// retains its address as the request identity until aio_return reaps it.
type darwinSigevent struct {
	notify, signo               int32
	value, function, attributes uintptr
}
type darwinAIOCB struct {
	fd       int32
	_        uint32
	offset   int64
	buf      *byte
	nbytes   uint64
	priority int32
	_        uint32
	event    darwinSigevent
	opcode   int32
	_        uint32
}

func darwinAIOSubmit(cb *darwinAIOCB, write bool) syscall.Errno {
	trap := uintptr(syscall.SYS_AIO_READ)
	if write {
		trap = syscall.SYS_AIO_WRITE
	}
	_, _, err := syscall.Syscall(trap, uintptr(unsafe.Pointer(cb)), 0, 0)
	return err
}
func darwinAIOError(cb *darwinAIOCB) syscall.Errno {
	status, _, err := syscall.Syscall(syscall.SYS_AIO_ERROR, uintptr(unsafe.Pointer(cb)), 0, 0)
	if err != 0 {
		return err // EINVAL means this address is not registered with the kernel.
	}
	// An operation's error (including EINPROGRESS) is the return value, not the
	// syscall errno. Successful aio_error calls can report failed I/O.
	return syscall.Errno(status)
}
func darwinAIOReturn(cb *darwinAIOCB) (int, syscall.Errno) {
	n, _, err := syscall.Syscall(syscall.SYS_AIO_RETURN, uintptr(unsafe.Pointer(cb)), 0, 0)
	return int(n), err
}
func darwinAIOSuspend(cbs []*darwinAIOCB, timeout *unix.Timespec) syscall.Errno {
	// Syscall, rather than RawSyscall, lets the Go scheduler reclaim the execution
	// slot while blocked. The kernel only copies this list during the call.
	_, _, err := syscall.Syscall(syscall.SYS_AIO_SUSPEND, uintptr(unsafe.Pointer(&cbs[0])), uintptr(len(cbs)), uintptr(unsafe.Pointer(timeout)))
	runtime.KeepAlive(cbs)
	return err
}

type darwinFile struct {
	file *os.File
}

type darwinEngine struct{ opts Options }

func newNativeEngine(opts Options) (nativeEngine, error) {
	return &darwinEngine{opts: opts}, nil
}

func (e *darwinEngine) openFile(path string) (fileHandle, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (fileHandle, error) { return nil, errors.Join(err, f.Close()) }
	if err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return fail(fmt.Errorf("database file already in use: %w", err))
	}
	if _, err = unix.FcntlInt(f.Fd(), unix.F_NOCACHE, 1); err != nil {
		return fail(fmt.Errorf("F_NOCACHE: %w", err))
	}
	return &darwinFile{file: f}, nil
}
func (e *darwinEngine) run(s *scheduler) {
	var workers sync.WaitGroup
	workers.Add(e.opts.Workers)
	for range e.opts.Workers {
		go func() {
			defer workers.Done()
			runDarwinQueue(e.opts.QueueDepth, s)
		}()
	}
	workers.Wait()
}

func (*darwinEngine) close() error { return nil }

func runDarwinQueue(depth int, s *scheduler) {
	// Darwin has a low per-process AIO limit. Keep a bounded native window,
	// and refill after any completion rather than waiting in submission order.
	depth = min(depth, 16)
	reqs := make([]*request, depth)
	pins := make([]runtime.Pinner, depth)
	cbs := make([]*darwinAIOCB, depth)
	remaining := 0
	scan := 0
	var retry *request
	var failed error
	suspendTimeout := unix.NsecToTimespec(int64(time.Millisecond))
	for {
		if retry != nil {
			if err := s.failure(); err != nil {
				retry.complete(Result{Err: err})
				retry = nil
			}
		}
	fill:
		for i := range reqs {
			if reqs[i] != nil || failed != nil {
				continue
			}
			for {
				r := retry
				if r == nil {
					r = s.next(remaining == 0)
				}
				retry = nil
				if r == nil {
					break fill
				}
				f := r.owner.handle.(*darwinFile)
				cb := &darwinAIOCB{fd: int32(f.file.Fd()), offset: r.off, buf: &r.buf[0], nbytes: uint64(len(r.buf))}
				pins[i].Pin(cb)
				pins[i].Pin(cb.buf)
				if err := darwinAIOSubmit(cb, r.write); err != 0 {
					pins[i].Unpin()
					if err == syscall.EAGAIN {
						// The request was not queued. Keep ownership and reap
						// accepted I/O before retrying, freeing process/global
						// AIO capacity shared by all files and workers.
						retry = r
						break fill
					}
					r.complete(Result{Err: err})
					continue
				}
				cbs[i] = cb
				reqs[i] = r
				remaining++
				break
			}
		}
		if remaining == 0 {
			if retry != nil {
				// Another worker/process owns the quota; there is no
				// local completion to wait on. Avoid a busy retry loop.
				time.Sleep(time.Millisecond)
				continue
			}
			return
		}
		i, status := darwinReady(cbs, scan)
		if i == -1 {
			if failed != nil {
				// A failed wait does not return ownership of submitted I/O.
				time.Sleep(time.Millisecond)
				continue
			}
			var timeout *unix.Timespec
			if remaining < depth {
				// AIO can only wake for the submitted operations in cbs.
				// Recheck the pending queue periodically if there is space.
				timeout = &suspendTimeout
			}
			if err := darwinAIOSuspend(cbs, timeout); err != 0 && err != syscall.EINTR && err != syscall.EAGAIN {
				failed = fmt.Errorf("aio_suspend: %w", err)
				s.fail(failed)
			}
			continue
		}
		n, err := darwinAIOReturn(cbs[i])
		if err == syscall.EINPROGRESS {
			continue // The kernel still owns the request and its buffer.
		}
		pins[i].Unpin()
		result := Result{N: n, Err: failed}
		if status != 0 {
			result.Err = errors.Join(result.Err, status)
		}
		if err != 0 {
			result.Err = errors.Join(result.Err, err)
		}
		if result.Err != nil {
			result.N = 0
		}
		reqs[i].complete(result)
		reqs[i], cbs[i] = nil, nil
		remaining--
		// The refill may immediately reuse this slot. Continue past it so a
		// stream of quick operations cannot delay ready requests in later slots.
		scan = (i + 1) % depth
	}
}

func darwinReady(cbs []*darwinAIOCB, start int) (int, syscall.Errno) {
	for step := range len(cbs) {
		i := (start + step) % len(cbs)
		cb := cbs[i]
		if cb != nil {
			if status := darwinAIOError(cb); status != syscall.EINPROGRESS {
				return i, status
			}
		}
	}
	return -1, 0
}
func (f *darwinFile) sync() error {
	_, err := unix.FcntlInt(f.file.Fd(), unix.F_FULLFSYNC, 0)
	return err
}
func (f *darwinFile) size() (int64, error) {
	s, e := f.file.Stat()
	if e != nil {
		return 0, e
	}
	return s.Size(), nil
}
func (f *darwinFile) truncate(n int64) error { return f.file.Truncate(n) }
func (f *darwinFile) close() error           { return f.file.Close() }
