//go:build windows

package directio

import (
	"errors"
	"os"
	"runtime"
	"sync"

	"golang.org/x/sys/windows"
)

type windowsOperation struct {
	ov        windows.Overlapped
	pin       runtime.Pinner
	r         *request
	submitted uint32
}

type windowsFile struct {
	file     *os.File
	port     windows.Handle
	mu       sync.Mutex
	pending  map[*windows.Overlapped]*windowsOperation
	failed   error
	portOnce sync.Once
	portErr  error
}

func openBackend(path string, depth, workers int) (backend, error) {
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	h, err := windows.CreateFile(p, windows.GENERIC_READ|windows.GENERIC_WRITE, 0, nil, windows.OPEN_ALWAYS, windows.FILE_FLAG_NO_BUFFERING|windows.FILE_FLAG_WRITE_THROUGH|windows.FILE_FLAG_OVERLAPPED, 0)
	if err != nil {
		return nil, err
	}
	port, err := windows.CreateIoCompletionPort(h, 0, 0, uint32(workers))
	if err != nil {
		windows.CloseHandle(h)
		return nil, err
	}
	return &windowsFile{file: os.NewFile(uintptr(h), path), port: port, pending: make(map[*windows.Overlapped]*windowsOperation)}, nil
}

// Windows associates a file handle with one IOCP. A submission driver feeds a
// shared bounded window; Workers dedicated completion threads service that port.
// Linux instead gives each submission/completion worker its own io_uring.
func (f *windowsFile) runWorkers(depth, workers int, input <-chan *request) {
	slots := make(chan struct{}, depth*workers)
	var active, consumers sync.WaitGroup
	finish := func(op *windowsOperation, result Result) {
		op.pin.Unpin()
		op.r.complete(result)
		<-slots
		active.Done()
	}
	h := windows.Handle(f.file.Fd())
	fail := func(err error) {
		f.mu.Lock()
		if f.failed != nil {
			f.mu.Unlock()
			return
		}
		f.failed = err
		pending := f.pending
		f.pending = make(map[*windows.Overlapped]*windowsOperation)
		f.mu.Unlock()
		_ = windows.CancelIoEx(h, nil)
		// A failed port does not return ownership of in-flight buffers. Cancel
		// and observe each operation's terminal status before releasing it.
		for ov, op := range pending {
			var n uint32
			for {
				e := windows.GetOverlappedResult(h, ov, &n, true)
				if !errors.Is(e, windows.ERROR_IO_INCOMPLETE) && !errors.Is(e, windows.ERROR_IO_PENDING) {
					break
				}
			}
			finish(op, Result{Err: err})
		}
		f.closePort() // also releases the other blocked completion consumers
	}
	consumers.Add(workers)
	for range workers {
		go func() {
			defer consumers.Done()
			runtime.LockOSThread()
			defer runtime.UnlockOSThread()
			for {
				var n uint32
				var key uintptr
				var ov *windows.Overlapped
				err := windows.GetQueuedCompletionStatus(f.port, &n, &key, &ov, windows.INFINITE)
				if ov == nil {
					if err != nil {
						fail(err)
						return
					}
					if key == 1 {
						return
					}
					continue
				}
				f.mu.Lock()
				op := f.pending[ov]
				delete(f.pending, ov)
				f.mu.Unlock()
				if op == nil {
					continue
				} // already drained by failure handling
				if errors.Is(err, windows.ERROR_HANDLE_EOF) {
					err = nil
				}
				finish(op, Result{N: int(n), Err: err})
			}
		}()
	}
	for r := range input {
		slots <- struct{}{}
		f.mu.Lock()
		if f.failed != nil {
			err := f.failed
			f.mu.Unlock()
			<-slots
			r.complete(Result{Err: err})
			continue
		}
		op := &windowsOperation{r: r, ov: windows.Overlapped{Offset: uint32(r.off), OffsetHigh: uint32(uint64(r.off) >> 32)}}
		op.pin.Pin(&op.ov)
		op.pin.Pin(&r.buf[0])
		active.Add(1)
		// Publish before issuing I/O; another thread can receive an immediate
		// completion as soon as the system call starts.
		f.pending[&op.ov] = op
		// x/sys's race wrappers dereference the byte-count pointer even for
		// OVERLAPPED I/O. Keep non-nil storage with the pinned operation; only
		// the IOCP completion count is authoritative for the Future's result.
		var err error
		if r.write {
			err = windows.WriteFile(h, r.buf, &op.submitted, &op.ov)
		} else {
			err = windows.ReadFile(h, r.buf, &op.submitted, &op.ov)
		}
		if err != nil && !errors.Is(err, windows.ERROR_IO_PENDING) {
			delete(f.pending, &op.ov)
			if errors.Is(err, windows.ERROR_HANDLE_EOF) {
				err = nil
			}
			finish(op, Result{Err: err})
		}
		f.mu.Unlock()
	}
	active.Wait()
	f.mu.Lock()
	failed := f.failed != nil
	f.mu.Unlock()
	if !failed {
		for range workers {
			if err := windows.PostQueuedCompletionStatus(f.port, 0, 1, nil); err != nil {
				fail(err)
				break
			}
		}
	}
	consumers.Wait()
}
func (f *windowsFile) sync() error {
	// File.Sync drains all completions first. NO_BUFFERING | WRITE_THROUGH
	// persists each write without a subsequent FlushFileBuffers call.
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.failed
}
func (f *windowsFile) size() (int64, error) {
	s, e := f.file.Stat()
	if e != nil {
		return 0, e
	}
	return s.Size(), nil
}
func (f *windowsFile) truncate(n int64) error { return f.file.Truncate(n) }
func (f *windowsFile) closePort()             { f.portOnce.Do(func() { f.portErr = windows.CloseHandle(f.port) }) }
func (f *windowsFile) close() error           { f.closePort(); return errors.Join(f.file.Close(), f.portErr) }
