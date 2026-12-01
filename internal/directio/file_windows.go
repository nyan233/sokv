//go:build windows

package directio

import (
	"errors"
	"os"
	"runtime"

	"golang.org/x/sys/windows"
)

type windowsFile struct {
	file   *os.File
	port   windows.Handle
	failed error
}

func openBackend(path string, depth int) (backend, error) {
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	h, err := windows.CreateFile(p, windows.GENERIC_READ|windows.GENERIC_WRITE, 0, nil, windows.OPEN_ALWAYS, windows.FILE_FLAG_NO_BUFFERING|windows.FILE_FLAG_OVERLAPPED, 0)
	if err != nil {
		return nil, err
	}
	port, err := windows.CreateIoCompletionPort(h, 0, 0, 1)
	if err != nil {
		windows.CloseHandle(h)
		return nil, err
	}
	return &windowsFile{file: os.NewFile(uintptr(h), path), port: port}, nil
}
func (f *windowsFile) run(depth int, next func() *request) {
	if f.failed != nil {
		failRequests(next, f.failed)
		return
	}
	reqs := make([]*request, depth)
	pins := make([]runtime.Pinner, depth)
	ovs := make([]windows.Overlapped, depth)
	pending := make(map[*windows.Overlapped]int, depth)
	h := windows.Handle(f.file.Fd())
	for {
		for i := range reqs {
			if reqs[i] != nil {
				continue
			}
			for {
				r := next()
				if r == nil {
					break
				}
				ov := &ovs[i]
				*ov = windows.Overlapped{Offset: uint32(r.off), OffsetHigh: uint32(uint64(r.off) >> 32)}
				pins[i].Pin(ov)
				pins[i].Pin(&r.buf[0])
				var err error
				if r.write {
					err = windows.WriteFile(h, r.buf, nil, ov)
				} else {
					err = windows.ReadFile(h, r.buf, nil, ov)
				}
				if err != nil && !errors.Is(err, windows.ERROR_IO_PENDING) {
					pins[i].Unpin()
					if errors.Is(err, windows.ERROR_HANDLE_EOF) {
						err = nil
					}
					r.done <- Result{Err: err}
					continue
				}
				pending[ov] = i
				reqs[i] = r
				break
			}
		}
		if len(pending) == 0 {
			return
		}
		var n uint32
		var key uintptr
		var ov *windows.Overlapped
		err := windows.GetQueuedCompletionStatus(f.port, &n, &key, &ov, windows.INFINITE)
		if ov == nil {
			if err != nil {
				f.failed = err
				_ = windows.CancelIoEx(h, nil)
				// A failed completion port does not authorize freeing buffers:
				// wait for each canceled OVERLAPPED before returning ownership.
				for pendingOV, i := range pending {
					var done uint32
					for {
						e := windows.GetOverlappedResult(h, pendingOV, &done, true)
						if !errors.Is(e, windows.ERROR_IO_INCOMPLETE) && !errors.Is(e, windows.ERROR_IO_PENDING) {
							break
						}
					}
					pins[i].Unpin()
					reqs[i].done <- Result{Err: err}
				}
				failRequests(next, err)
				return
			}
			continue
		}
		i := pending[ov]
		delete(pending, ov)
		pins[i].Unpin()
		if errors.Is(err, windows.ERROR_HANDLE_EOF) {
			err = nil
		}
		reqs[i].done <- Result{N: int(n), Err: err}
		reqs[i] = nil
	}
}
func (f *windowsFile) sync() error { return windows.FlushFileBuffers(windows.Handle(f.file.Fd())) }
func (f *windowsFile) size() (int64, error) {
	s, e := f.file.Stat()
	if e != nil {
		return 0, e
	}
	return s.Size(), nil
}
func (f *windowsFile) truncate(n int64) error { return f.file.Truncate(n) }
func (f *windowsFile) close() error           { return errors.Join(f.file.Close(), windows.CloseHandle(f.port)) }
