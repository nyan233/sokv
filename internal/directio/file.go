// Package directio provides aligned, uncached, native asynchronous file I/O.
// Buffers belong to the caller and must remain untouched until Future.Wait returns.
package directio

import (
	"errors"
	"fmt"
	"io"
	"runtime"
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
	write bool
	buf   []byte
	off   int64
	done  chan Result
	owner *File
	class requestClass
	next  *request
}

const DefaultQueueDepth = 256

func DefaultWorkers() int { return runtime.NumCPU() }

// Options controls native queue concurrency and the shared admission budget.
// QueueDepth is per worker. The admission queue holds Workers*QueueDepth
// pending requests, with a minimum of two so both request classes can fit.
type Options struct{ QueueDepth, Workers int }

func (o Options) Validate() error {
	if o.QueueDepth < 1 || o.QueueDepth > 1024 {
		return errors.New("queue depth must be in [1,1024]")
	}
	if limit := max(64, DefaultWorkers()); o.Workers < 1 || o.Workers > limit {
		return fmt.Errorf("I/O workers must be in [1,%d]", limit)
	}
	return nil
}

// File shares an Engine with other files and fences its own accepted requests.
// Close drains accepted I/O without adding a durability barrier.
// Linux/Windows writes themselves use synchronous durability.
type File struct {
	mu         sync.RWMutex
	closed     bool
	closing    chan struct{}
	engine     *Engine
	handle     fileHandle
	ownsEngine bool
	closeOnce  sync.Once
	closeErr   error
	pending    sync.WaitGroup
	queues     [requestClasses]fileQueue // guarded by the engine scheduler's mutex
}

func Aligned(size int) []byte {
	if size <= 0 {
		panic("directio: non-positive buffer size")
	}
	raw := make([]byte, size+Alignment-1)
	offset := int((-uintptr(unsafe.Pointer(&raw[0]))) & (Alignment - 1))
	return raw[offset : offset+size : offset+size]
}

// Open retains the single-worker entry point for callers that need one queue.
func Open(path string, depth int) (*File, error) {
	if err := (Options{QueueDepth: depth, Workers: 1}).Validate(); err != nil {
		return nil, err
	}
	return OpenWithOptions(path, Options{QueueDepth: depth, Workers: 1})
}

func OpenWithOptions(path string, opts Options) (*File, error) {
	e, err := NewEngine(opts)
	if err != nil {
		return nil, err
	}
	f, err := e.open(path, true)
	if err != nil {
		return nil, errors.Join(err, e.Close())
	}
	return f, nil
}

func (f *File) ReadAt(b []byte, off int64) Future { return f.submit(&request{buf: b, off: off}) }
func (f *File) WriteAt(b []byte, off int64) Future {
	return f.submit(&request{write: true, buf: b, off: off})
}

// BulkWriteAt uses the queue for writeback work and preserves admission space
// for foreground requests. Its completion has the same semantics as WriteAt.
func (f *File) BulkWriteAt(b []byte, off int64) Future {
	return f.submit(&request{write: true, buf: b, off: off, class: bulk})
}

func (f *File) submit(r *request) Future {
	r.done = make(chan Result, 1)
	future := Future{r.done}
	if len(r.buf) == 0 || len(r.buf)%Alignment != 0 || r.off < 0 || r.off%Alignment != 0 || uintptr(unsafe.Pointer(&r.buf[0]))%Alignment != 0 {
		r.done <- Result{Err: errors.New("directio: buffer, length and offset must be 4096-byte aligned")}
		return future
	}
	r.owner = f
	for {
		f.mu.RLock()
		if f.closed {
			f.mu.RUnlock()
			r.done <- Result{Err: io.ErrClosedPipe}
			return future
		}
		available, err := f.engine.scheduler.submit(r)
		f.mu.RUnlock()
		if available == nil {
			if err != nil {
				r.done <- Result{Err: err}
			}
			return future
		}
		// This request has not been accepted. Let file fences and Close
		// proceed while another file is using the admission budget.
		select {
		case <-available:
		case <-f.closing:
		}
	}
}

// Sync waits for all accepted I/O and ensures successful writes are durable.
// Linux/Windows complete write durability in the write itself; Darwin needs an
// additional device-cache flush. Callers must still check every Future for errors.
// Sync does not promise durability of standalone Truncate or directory changes.
// The write gate excludes new admissions before waiting, making Add/Wait safe.
// Workers never acquire this gate, so a full queue can still drain.
func (f *File) Sync() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return io.ErrClosedPipe
	}
	f.pending.Wait()
	return f.handle.sync()
}
func (f *File) Size() (int64, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed {
		return 0, io.ErrClosedPipe
	}
	return f.handle.size()
}

// Truncate drains accepted I/O and excludes new admissions until it returns.
// Its metadata change is not forced; write a new durable file image before
// publishing a replacement file's contents. Retirement-only truncation is safe
// only once no durable reference depends on the retired contents.
func (f *File) Truncate(n int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return io.ErrClosedPipe
	}
	f.pending.Wait()
	return f.handle.truncate(n)
}
func (f *File) Close() error {
	err := f.close()
	if f.ownsEngine {
		return errors.Join(err, f.engine.Close())
	}
	return err
}

func (f *File) beginClose() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.closed {
		f.closed = true
		close(f.closing)
	}
}

func (f *File) close() error {
	f.closeOnce.Do(func() {
		f.beginClose()
		f.pending.Wait()
		f.closeErr = f.handle.close()
		f.engine.mu.Lock()
		delete(f.engine.files, f)
		f.engine.mu.Unlock()
	})
	return f.closeErr
}

// complete runs only after the native backend has returned buffer ownership.
func (r *request) complete(result Result) {
	r.done <- result
	if r.owner != nil {
		r.owner.pending.Done()
	}
}
