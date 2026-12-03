//go:build windows

package directio

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"runtime"
	"sync"
	"time"

	"golang.org/x/sys/windows"
)

const windowsStopKey = 1

type windowsOperation struct {
	ov        windows.Overlapped
	pin       runtime.Pinner
	request   *request
	handle    windows.Handle
	submitted uint32
}

type windowsEngine struct {
	port    windows.Handle
	workers int
	slots   chan struct{}
	failure chan struct{}

	mu      sync.Mutex
	pending map[*windows.Overlapped]*windowsOperation
	events  []windows.Handle
	failed  error

	portOnce sync.Once
	portErr  error
}

type windowsFile struct {
	engine *windowsEngine
	handle windows.Handle
	path   string
}

func newNativeEngine(opts Options) (nativeEngine, error) {
	port, err := windows.CreateIoCompletionPort(windows.InvalidHandle, 0, 0, uint32(opts.Workers))
	if err != nil {
		return nil, fmt.Errorf("create directio completion port: %w", err)
	}
	return &windowsEngine{
		port:    port,
		workers: opts.Workers,
		slots:   make(chan struct{}, opts.Workers*opts.QueueDepth),
		failure: make(chan struct{}),
		pending: make(map[*windows.Overlapped]*windowsOperation),
	}, nil
}

func (e *windowsEngine) openFile(path string) (fileHandle, error) {
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.failed != nil {
		return nil, e.failed
	}
	h, err := windows.CreateFile(p, windows.GENERIC_READ|windows.GENERIC_WRITE, 0, nil, windows.OPEN_ALWAYS, windows.FILE_FLAG_NO_BUFFERING|windows.FILE_FLAG_WRITE_THROUGH|windows.FILE_FLAG_OVERLAPPED, 0)
	if err != nil {
		return nil, err
	}
	if _, err := windows.CreateIoCompletionPort(h, e.port, 0, 0); err != nil {
		return nil, errors.Join(err, windows.CloseHandle(h))
	}
	return &windowsFile{engine: e, handle: h, path: path}, nil
}

// A submission loop feeds the bounded window shared by all files, and the
// completion port coordinates the dedicated completion threads.
func (e *windowsEngine) run(s *scheduler) {
	var consumers sync.WaitGroup
	consumers.Add(e.workers)
	for range e.workers {
		go func() {
			defer consumers.Done()
			e.consume(s)
		}()
	}
	e.submit(s)
	e.shutdown(s, &consumers)
}

func (e *windowsEngine) shutdown(s *scheduler, consumers *sync.WaitGroup) {
	// On normal shutdown the engine has already drained every file. A port
	// failure can stop submission earlier, while the kernel still owns buffers.
	e.mu.Lock()
	pending := e.pending
	e.pending = nil
	e.mu.Unlock()
	for op := range maps.Values(pending) {
		_ = windows.CancelIoEx(op.handle, &op.ov)
	}
	for op := range maps.Values(pending) {
		// The operation's event is signaled at I/O completion. The status in
		// OVERLAPPED can depend on dequeuing its completion packet.
		for {
			status, _ := windows.WaitForSingleObject(op.ov.HEvent, windows.INFINITE)
			if status == windows.WAIT_OBJECT_0 {
				break
			}
			// A failed wait gives us no evidence that the buffer can be reused.
			time.Sleep(time.Millisecond)
		}
	}
	for range e.workers {
		if err := windows.PostQueuedCompletionStatus(e.port, 0, windowsStopKey, nil); err != nil {
			e.fail(s, fmt.Errorf("wake directio completion thread: %w", err))
			e.closePort()
			break
		}
	}
	consumers.Wait()

	// Keep the drained OVERLAPPED addresses pinned until consumers can no
	// longer receive their completion packets.
	e.mu.Lock()
	if e.failed != nil {
		e.closePort()
	}
	for op := range maps.Values(pending) {
		e.finish(op, Result{Err: e.failed})
	}
	e.mu.Unlock()
}

func (e *windowsEngine) fail(s *scheduler, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.failed == nil {
		e.failed = err
		s.fail(err)
		close(e.failure)
	}
}

func (e *windowsEngine) consume(s *scheduler) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	for {
		var n uint32
		var key uintptr
		var ov *windows.Overlapped
		err := windows.GetQueuedCompletionStatus(e.port, &n, &key, &ov, windows.INFINITE)
		if ov == nil {
			if err != nil {
				e.fail(s, fmt.Errorf("dequeue directio completion: %w", err))
				return
			}
			if key == windowsStopKey {
				return
			}
			continue
		}
		if errors.Is(err, windows.ERROR_HANDLE_EOF) {
			err = nil
		}
		e.mu.Lock()
		if op := e.pending[ov]; op != nil && e.failed == nil {
			delete(e.pending, ov)
			e.finish(op, Result{N: int(n), Err: err})
		}
		e.mu.Unlock()
	}
}

func (e *windowsEngine) submit(s *scheduler) {
	for {
		select {
		case e.slots <- struct{}{}:
		case <-e.failure:
			return
		}
		r := s.next(true)
		if r == nil {
			<-e.slots
			return
		}
		e.submitRequest(r)
	}
}

func (e *windowsEngine) submitRequest(r *request) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.failed != nil {
		r.complete(Result{Err: e.failed})
		<-e.slots
		return
	}
	event, err := e.event()
	if err != nil {
		r.complete(Result{Err: err})
		<-e.slots
		return
	}
	op := &windowsOperation{
		request: r,
		handle:  r.owner.handle.(*windowsFile).handle,
		ov: windows.Overlapped{
			Offset:     uint32(r.off),
			OffsetHigh: uint32(uint64(r.off) >> 32),
			HEvent:     event,
		},
	}
	op.pin.Pin(&op.ov)
	op.pin.Pin(&r.buf[0])
	e.pending[&op.ov] = op
	// A completion can arrive before submission returns. The lock also keeps
	// the pinned byte-count storage live through the x/sys race wrappers.
	if r.write {
		err = windows.WriteFile(op.handle, r.buf, &op.submitted, &op.ov)
	} else {
		err = windows.ReadFile(op.handle, r.buf, &op.submitted, &op.ov)
	}
	if err != nil && !errors.Is(err, windows.ERROR_IO_PENDING) {
		delete(e.pending, &op.ov)
		if errors.Is(err, windows.ERROR_HANDLE_EOF) {
			err = nil
		}
		e.finish(op, Result{Err: err})
	}
}

// Each active operation needs its own event to wait for cancellation, since
// several operations may share the same file handle. Reuse idle events rather
// than creating one per submission, with e.mu held throughout.
func (e *windowsEngine) event() (windows.Handle, error) {
	n := len(e.events)
	if n == 0 {
		return windows.CreateEvent(nil, 1, 0, nil)
	}
	event := e.events[n-1]
	e.events = e.events[:n-1]
	return event, nil
}

// finish is called with e.mu held and after the kernel has returned ownership.
func (e *windowsEngine) finish(op *windowsOperation, result Result) {
	e.events = append(e.events, op.ov.HEvent)
	op.pin.Unpin()
	op.request.complete(result)
	<-e.slots
}

func (e *windowsEngine) closePort() {
	e.portOnce.Do(func() { e.portErr = windows.CloseHandle(e.port) })
}

func (e *windowsEngine) close() error {
	e.closePort()
	errs := []error{e.failed, e.portErr}
	for _, event := range e.events {
		if err := windows.CloseHandle(event); err != nil {
			errs = append(errs, err)
		}
	}
	e.events = nil
	return errors.Join(errs...)
}

func (f *windowsFile) sync() error {
	// File.Sync drains its own completions first. NO_BUFFERING | WRITE_THROUGH
	// persists each write without a subsequent FlushFileBuffers call.
	f.engine.mu.Lock()
	defer f.engine.mu.Unlock()
	return f.engine.failed
}

func (f *windowsFile) size() (int64, error) {
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(f.handle, &info); err != nil {
		return 0, &os.PathError{Op: "GetFileInformationByHandle", Path: f.path, Err: err}
	}
	return int64(info.FileSizeHigh)<<32 | int64(info.FileSizeLow), nil
}

func (f *windowsFile) truncate(n int64) error {
	if err := windows.Ftruncate(f.handle, n); err != nil {
		return &os.PathError{Op: "truncate", Path: f.path, Err: err}
	}
	return nil
}

func (f *windowsFile) close() error {
	if err := windows.CloseHandle(f.handle); err != nil {
		return &os.PathError{Op: "close", Path: f.path, Err: err}
	}
	return nil
}
