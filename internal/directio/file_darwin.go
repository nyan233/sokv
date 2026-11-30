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

func openBackend(path string, depth int) (backend, error) {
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
func (f *darwinFile) batch(reqs []*request) {
	// Darwin limits outstanding AIO per process; drain a bounded native batch.
	for base := 0; base < len(reqs); base += 16 {
		batch := reqs[base:min(base+16, len(reqs))]
		pins := make([]runtime.Pinner, len(batch))
		cbs := make([]*C.struct_aiocb, len(batch))
		for i, r := range batch {
			pins[i].Pin(&r.buf[0])
			var err C.int
			wr := C.int(0)
			if r.write {
				wr = 1
			}
			cbs[i] = C.sokv_aio(C.int(f.file.Fd()), unsafe.Pointer(&r.buf[0]), C.size_t(len(r.buf)), C.longlong(r.off), wr, &err)
			if cbs[i] == nil {
				pins[i].Unpin()
				r.done <- Result{Err: unix.Errno(err)}
			}
		}
		for i, cb := range cbs {
			if cb != nil {
				var err C.int
				n := C.sokv_await(cb, &err)
				pins[i].Unpin()
				r := Result{N: int(n)}
				if err != 0 {
					r.Err = unix.Errno(err)
					r.N = 0
				}
				batch[i].done <- r
			}
		}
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
