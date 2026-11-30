// Package directio provides aligned, uncached, native asynchronous file I/O.
// Buffers belong to the caller and must remain untouched until Future.Wait returns.
package directio

import (
	"errors"
	"fmt"
	"io"
	"sync"
	"unsafe"
)

const Alignment = 4096

var ErrUnavailable = errors.New("native uncached asynchronous I/O unavailable")

type Result struct {
	N   int
	Err error
}
type Future struct{ done chan Result }

func (f Future) Wait() (int, error) { r := <-f.done; return r.N, r.Err }

type request struct {
	write   bool
	buf     []byte
	off     int64
	done    chan Result
	barrier bool
}
type backend interface {
	batch([]*request)
	sync() error
	size() (int64, error)
	truncate(int64) error
	close() error
}

// File owns a bounded native submission queue. Close drains all submitted I/O.
type File struct {
	mu       sync.RWMutex
	closed   bool
	queue    chan *request
	stopped  chan struct{}
	b        backend
	closeErr error
}

func Aligned(size int) []byte {
	if size <= 0 {
		panic("directio: non-positive buffer size")
	}
	raw := make([]byte, size+Alignment-1)
	offset := int((-uintptr(unsafe.Pointer(&raw[0]))) & (Alignment - 1))
	return raw[offset : offset+size : offset+size]
}

func Open(path string, depth int) (*File, error) {
	if depth < 1 || depth > 1024 {
		return nil, fmt.Errorf("queue depth must be in [1,1024]")
	}
	b, err := openBackend(path, depth)
	if err != nil {
		return nil, err
	}
	f := &File{b: b, queue: make(chan *request, depth), stopped: make(chan struct{})}
	go f.run(depth)
	return f, nil
}

func (f *File) ReadAt(b []byte, off int64) Future { return f.submit(&request{buf: b, off: off}) }
func (f *File) WriteAt(b []byte, off int64) Future {
	return f.submit(&request{write: true, buf: b, off: off})
}
func (f *File) submit(r *request) Future {
	r.done = make(chan Result, 1)
	future := Future{r.done}
	if !r.barrier && (len(r.buf) == 0 || len(r.buf)%Alignment != 0 || r.off < 0 || r.off%Alignment != 0 || uintptr(unsafe.Pointer(&r.buf[0]))%Alignment != 0) {
		r.done <- Result{Err: errors.New("directio: buffer, length and offset must be 4096-byte aligned")}
		return future
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed {
		r.done <- Result{Err: io.ErrClosedPipe}
		return future
	}
	f.queue <- r
	return future
}
func (f *File) Sync() error { _, err := f.submit(&request{barrier: true}).Wait(); return err }
func (f *File) Size() (int64, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed {
		return 0, io.ErrClosedPipe
	}
	return f.b.size()
}

// Truncate is only valid during exclusive initialization/recovery, before submissions.
func (f *File) Truncate(n int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return io.ErrClosedPipe
	}
	return f.b.truncate(n)
}
func (f *File) Close() error {
	f.mu.Lock()
	if !f.closed {
		f.closed = true
		close(f.queue)
	}
	f.mu.Unlock()
	<-f.stopped
	return f.closeErr
}
func (f *File) run(depth int) {
	defer close(f.stopped)
	batch := make([]*request, 0, depth)
	flush := func() {
		if len(batch) > 0 {
			f.b.batch(batch)
			batch = batch[:0]
		}
	}
	for r := range f.queue {
		if r.barrier {
			flush()
			r.done <- Result{Err: f.b.sync()}
			continue
		}
		batch = append(batch, r)
	drain:
		for len(batch) < depth {
			select {
			case next, ok := <-f.queue:
				if !ok {
					break drain
				}
				if next.barrier {
					flush()
					next.done <- Result{Err: f.b.sync()}
					break drain
				}
				batch = append(batch, next)
			default:
				break drain
			}
		}
		flush()
	}
	f.closeErr = f.b.close()
}
