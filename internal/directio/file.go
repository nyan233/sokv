// Package directio provides aligned, uncached, native asynchronous file I/O.
// Buffers belong to the caller and must remain untouched until Future.Wait returns.
package directio

import (
	"errors"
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
	write bool
	buf   []byte
	off   int64
	done  chan Result
	owner *File
}
type backend interface {
	runWorkers(depth, workers int, queue <-chan *request)
	sync() error
	size() (int64, error)
	truncate(int64) error
	close() error
}

const DefaultQueueDepth = 256
const DefaultWorkers = 4

// Options controls native queue concurrency, not the number of kernel I/O threads.
// QueueDepth is per worker; the common admission queue holds Workers*QueueDepth.
type Options struct{ QueueDepth, Workers int }

func (o Options) Validate() error {
	if o.QueueDepth < 1 || o.QueueDepth > 1024 {
		return errors.New("queue depth must be in [1,1024]")
	}
	if o.Workers < 1 || o.Workers > 64 {
		return errors.New("I/O workers must be in [1,64]")
	}
	return nil
}

// File owns a bounded admission queue and multiple native I/O workers.
// Sync/Truncate fence all workers; Close drains accepted I/O without adding a
// durability barrier. Linux/Windows writes themselves use synchronous durability.
type File struct {
	mu       sync.RWMutex
	closed   bool
	queue    chan *request
	stopped  chan struct{}
	b        backend
	closeErr error
	pending  sync.WaitGroup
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
	if opts.QueueDepth == 0 {
		opts.QueueDepth = DefaultQueueDepth
	}
	if opts.Workers == 0 {
		opts.Workers = DefaultWorkers
	}
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	b, err := openBackend(path, opts.QueueDepth, opts.Workers)
	if err != nil {
		return nil, err
	}
	f := &File{b: b, queue: make(chan *request, opts.QueueDepth*opts.Workers), stopped: make(chan struct{})}
	go func() {
		defer close(f.stopped)
		b.runWorkers(opts.QueueDepth, opts.Workers, f.queue)
		f.closeErr = b.close()
	}()
	return f, nil
}

func (f *File) ReadAt(b []byte, off int64) Future { return f.submit(&request{buf: b, off: off}) }
func (f *File) WriteAt(b []byte, off int64) Future {
	return f.submit(&request{write: true, buf: b, off: off})
}
func (f *File) submit(r *request) Future {
	r.done = make(chan Result, 1)
	future := Future{r.done}
	if len(r.buf) == 0 || len(r.buf)%Alignment != 0 || r.off < 0 || r.off%Alignment != 0 || uintptr(unsafe.Pointer(&r.buf[0]))%Alignment != 0 {
		r.done <- Result{Err: errors.New("directio: buffer, length and offset must be 4096-byte aligned")}
		return future
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed {
		r.done <- Result{Err: io.ErrClosedPipe}
		return future
	}
	r.owner = f
	f.pending.Add(1)
	f.queue <- r
	return future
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
	return f.b.sync()
}
func (f *File) Size() (int64, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed {
		return 0, io.ErrClosedPipe
	}
	return f.b.size()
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

// complete runs only after the native backend has returned buffer ownership.
func (r *request) complete(result Result) {
	r.done <- result
	if r.owner != nil {
		r.owner.pending.Done()
	}
}

type nativeQueue interface {
	run(depth int, next func() *request)
}

func runQueues(queues []nativeQueue, depth int, input <-chan *request) {
	var workers sync.WaitGroup
	workers.Add(len(queues))
	for _, q := range queues {
		go func() {
			defer workers.Done()
			for first := range input {
				next := func() *request {
					if first != nil {
						r := first
						first = nil
						return r
					}
					select {
					case r := <-input:
						return r
					default:
						return nil
					}
				}
				q.run(depth, next)
			}
		}()
	}
	workers.Wait()
}

func failRequests(next func() *request, err error) {
	for r := next(); r != nil; r = next() {
		r.complete(Result{Err: err})
	}
}
