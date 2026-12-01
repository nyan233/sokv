//go:build darwin && cgo

package directio

/*
#include <aio.h>
#include <errno.h>
#include <stdlib.h>
#include <signal.h>

static struct aiocb *sokv_aio(int fd, void *buf, size_t n, long long off, int wr, int *err) {
 struct aiocb *cb = calloc(1, sizeof(struct aiocb));
 if (!cb) { *err=ENOMEM; return NULL; }
 cb->aio_fildes=fd; cb->aio_buf=buf; cb->aio_nbytes=n; cb->aio_offset=off;
 cb->aio_sigevent.sigev_notify=SIGEV_NONE;
 int rc = wr ? aio_write(cb) : aio_read(cb);
 if(rc<0) { *err=errno; free(cb); return NULL; }
 return cb;
}
static int sokv_ready(struct aiocb **list, int count) {
 for (;;) {
  for (int i=0; i<count; i++) {
   if (list[i] && aio_error(list[i])!=EINPROGRESS) return i;
  }
  aio_suspend((const struct aiocb *const *)list,count,NULL);
 }
}
static long long sokv_await(struct aiocb *cb, int *err) {
 const struct aiocb *list[1]={cb};
 int e;
 while ((e=aio_error(cb))==EINPROGRESS) { aio_suspend(list,1,NULL); }
 long long n=aio_return(cb);
 *err=e;
 free(cb);
 return n;
}
*/
import "C"

import (
	"fmt"
	"os"
	"runtime"
	"unsafe"

	"golang.org/x/sys/unix"
)

type darwinFile struct{ file *os.File }

func openBackend(path string, depth, workers int) (backend, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	fail := func(e error) (backend, error) { f.Close(); return nil, e }
	if err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return fail(fmt.Errorf("database file already in use: %w", err))
	}
	if _, err = unix.FcntlInt(f.Fd(), unix.F_NOCACHE, 1); err != nil {
		return fail(fmt.Errorf("F_NOCACHE: %w", err))
	}
	return &darwinFile{f}, nil
}
func (f *darwinFile) runWorkers(depth, workers int, input <-chan *request) {
	queues := make([]nativeQueue, workers)
	for i := range queues {
		queues[i] = &darwinFile{file: f.file}
	}
	runQueues(queues, depth, input)
}
func (f *darwinFile) run(depth int, next func() *request) {
	// Darwin has a low per-process AIO limit. Keep a bounded native window,
	// and refill after any completion rather than waiting in submission order.
	depth = min(depth, 16)
	reqs := make([]*request, depth)
	pins := make([]runtime.Pinner, depth)
	cbs := make([]*C.struct_aiocb, depth)
	remaining := 0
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
				pins[i].Pin(&r.buf[0])
				var err C.int
				wr := C.int(0)
				if r.write {
					wr = 1
				}
				cbs[i] = C.sokv_aio(C.int(f.file.Fd()), unsafe.Pointer(&r.buf[0]), C.size_t(len(r.buf)), C.longlong(r.off), wr, &err)
				if cbs[i] == nil {
					pins[i].Unpin()
					r.complete(Result{Err: unix.Errno(err)})
					continue
				}
				reqs[i] = r
				remaining++
				break
			}
		}
		if remaining == 0 {
			return
		}
		i := int(C.sokv_ready(&cbs[0], C.int(depth)))
		var err C.int
		n := C.sokv_await(cbs[i], &err)
		pins[i].Unpin()
		result := Result{N: int(n)}
		if err != 0 {
			result = Result{Err: unix.Errno(err)}
		}
		reqs[i].complete(result)
		reqs[i], cbs[i] = nil, nil
		remaining--
	}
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
