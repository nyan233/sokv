package directio

import (
	"cmp"
	"errors"
	"io"
	"sync"
)

type nativeEngine interface {
	openFile(path string) (fileHandle, error)
	run(*scheduler)
	close() error
}

type fileHandle interface {
	sync() error
	size() (int64, error)
	truncate(int64) error
	close() error
}

// Engine owns the native async I/O workers and queue shared by its files.
// Close releases those resources and drains and closes any remaining files.
type Engine struct {
	mu        sync.Mutex
	driver    nativeEngine
	scheduler *scheduler
	files     map[*File]struct{}
	stopped   chan struct{}
	closed    bool
	closeOnce sync.Once
	closeErr  error
}

func NewEngine(opts Options) (*Engine, error) {
	opts.QueueDepth = cmp.Or(opts.QueueDepth, DefaultQueueDepth)
	opts.Workers = cmp.Or(opts.Workers, DefaultWorkers())
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	driver, err := newNativeEngine(opts)
	if err != nil {
		return nil, err
	}
	return startEngine(driver, opts), nil
}

func startEngine(driver nativeEngine, opts Options) *Engine {
	e := &Engine{
		driver:    driver,
		scheduler: newScheduler(opts),
		files:     make(map[*File]struct{}),
		stopped:   make(chan struct{}),
	}
	go func() {
		defer close(e.stopped)
		driver.run(e.scheduler)
	}()
	return e
}

func (e *Engine) Open(path string) (*File, error) {
	return e.open(path, false)
}

func (e *Engine) open(path string, ownsEngine bool) (*File, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil, io.ErrClosedPipe
	}
	if err := e.scheduler.failure(); err != nil {
		return nil, err
	}
	h, err := e.driver.openFile(path)
	if err != nil {
		return nil, err
	}
	f := &File{engine: e, handle: h, ownsEngine: ownsEngine, closing: make(chan struct{})}
	e.files[f] = struct{}{}
	return f, nil
}

func (e *Engine) Close() error {
	e.closeOnce.Do(func() {
		e.mu.Lock()
		e.closed = true
		files := make([]*File, 0, len(e.files))
		for f := range e.files {
			files = append(files, f)
		}
		e.mu.Unlock()
		for _, f := range files {
			f.beginClose()
		}
		for _, f := range files {
			e.closeErr = errors.Join(e.closeErr, f.close())
		}
		e.scheduler.stop()
		<-e.stopped
		e.closeErr = errors.Join(e.closeErr, e.scheduler.failure(), e.driver.close())
	})
	return e.closeErr
}
