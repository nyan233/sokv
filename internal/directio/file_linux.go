//go:build linux && (amd64 || arm64)

package directio

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/unix"
)

// UAPI layouts from linux/io_uring.h. Only the stable 64-byte SQE ABI is used.
type ringOffsets struct {
	head, tail, mask, entries, flags, dropped, array, resv uint32
	userAddr                                               uint64
}
type cqOffsets struct {
	head, tail, mask, entries, overflow, cqes, flags, resv uint32
	userAddr                                               uint64
}
type ringParams struct {
	sqEntries, cqEntries, flags, sqCPU, sqIdle, features, wqFD uint32
	resv                                                       [3]uint32
	sq                                                         ringOffsets
	cq                                                         cqOffsets
}
type sqEntry struct {
	opcode, flags         uint8
	priority              uint16
	fd                    int32
	off, addr             uint64
	length, rwFlags       uint32
	userData              uint64
	bufIndex, personality uint16
	splice                int32
	extra                 [2]uint64
}
type cqEntry struct {
	userData uint64
	result   int32
	flags    uint32
}
type linuxFile struct {
	file            *os.File
	ring            int
	sq, cq, entries []byte
	p               ringParams
	failed          error
}

func openBackend(path string, depth int) (backend, error) {
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_CREAT|unix.O_CLOEXEC|unix.O_DIRECT, 0600)
	if err != nil {
		return nil, fmt.Errorf("O_DIRECT open: %w", err)
	}
	if err = unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		unix.Close(fd)
		return nil, fmt.Errorf("database file already in use: %w", err)
	}
	f := &linuxFile{file: os.NewFile(uintptr(fd), path), ring: -1}
	r, _, errno := unix.Syscall(unix.SYS_IO_URING_SETUP, uintptr(depth), uintptr(unsafe.Pointer(&f.p)), 0)
	if errno != 0 {
		f.file.Close()
		return nil, fmt.Errorf("%w: io_uring_setup: %v", ErrUnavailable, errno)
	}
	f.ring = int(r)
	sqSize := int(f.p.sq.array + 4*f.p.sqEntries)
	cqSize := int(f.p.cq.cqes + 16*f.p.cqEntries)
	if f.p.features&1 != 0 {
		sqSize = max(sqSize, cqSize)
	} // IORING_FEAT_SINGLE_MMAP
	f.sq, err = unix.Mmap(f.ring, 0, sqSize, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err == nil {
		if f.p.features&1 != 0 {
			f.cq = f.sq
		} else {
			f.cq, err = unix.Mmap(f.ring, 0x8000000, cqSize, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
		}
	}
	if err == nil {
		f.entries, err = unix.Mmap(f.ring, 0x10000000, int(f.p.sqEntries)*64, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	}
	if err != nil {
		f.close()
		return nil, err
	}
	return f, nil
}
func u32(b []byte, off uint32) *uint32 { return (*uint32)(unsafe.Pointer(&b[off])) }
func (f *linuxFile) batch(reqs []*request) {
	if f.failed != nil {
		for _, r := range reqs {
			r.done <- Result{Err: f.failed}
		}
		return
	}
	pins := make([]runtime.Pinner, len(reqs))
	tail := atomic.LoadUint32(u32(f.sq, f.p.sq.tail))
	mask := *u32(f.sq, f.p.sq.mask)
	for i, r := range reqs {
		pins[i].Pin(&r.buf[0])
		index := (tail + uint32(i)) & mask
		e := (*sqEntry)(unsafe.Pointer(&f.entries[index*64]))
		*e = sqEntry{opcode: 22, fd: int32(f.file.Fd()), off: uint64(r.off), addr: uint64(uintptr(unsafe.Pointer(&r.buf[0]))), length: uint32(len(r.buf)), userData: uint64(i + 1)} // IORING_OP_READ
		if r.write {
			e.opcode = 23
		} // IORING_OP_WRITE
		*u32(f.sq, f.p.sq.array+index*4) = index
	}
	atomic.StoreUint32(u32(f.sq, f.p.sq.tail), tail+uint32(len(reqs)))
	remaining := len(reqs)
	toSubmit := len(reqs)
	var failure error
	for remaining > 0 {
		n, _, errno := unix.Syscall6(unix.SYS_IO_URING_ENTER, uintptr(f.ring), uintptr(toSubmit), 1, 1, 0, 0)
		if errno == unix.EINTR {
			continue
		}
		if errno != 0 {
			if failure == nil {
				failure = errno
				f.failed = errno
				// SQPOLL is not enabled: after enter returns, SQ head tells us
				// exactly which buffers the kernel consumed. Discard only the
				// unsubmitted tail; drain every submitted CQE before unpinning.
				head := atomic.LoadUint32(u32(f.sq, f.p.sq.head))
				consumed := min(int(head-tail), len(reqs))
				atomic.StoreUint32(u32(f.sq, f.p.sq.tail), head)
				for i := consumed; i < len(reqs); i++ {
					if reqs[i] != nil {
						pins[i].Unpin()
						reqs[i].done <- Result{Err: failure}
						reqs[i] = nil
						remaining--
					}
				}
			}
			toSubmit = 0
			runtime.Gosched()
		} else {
			toSubmit -= int(n)
		}
		head := atomic.LoadUint32(u32(f.cq, f.p.cq.head))
		end := atomic.LoadUint32(u32(f.cq, f.p.cq.tail))
		cmask := *u32(f.cq, f.p.cq.mask)
		for head != end {
			c := *(*cqEntry)(unsafe.Pointer(&f.cq[f.p.cq.cqes+(head&cmask)*16]))
			i := int(c.userData) - 1
			r := reqs[i]
			result := Result{N: int(c.result)}
			if c.result < 0 {
				result.N = 0
				result.Err = unix.Errno(-c.result)
			}
			if failure != nil {
				result.N = 0
				result.Err = failure
			}
			pins[i].Unpin()
			r.done <- result
			reqs[i] = nil
			head++
			remaining--
		}
		atomic.StoreUint32(u32(f.cq, f.p.cq.head), head)
	}
}
func (f *linuxFile) sync() error { return unix.Fdatasync(int(f.file.Fd())) }
func (f *linuxFile) size() (int64, error) {
	s, e := f.file.Stat()
	if e != nil {
		return 0, e
	}
	return s.Size(), nil
}
func (f *linuxFile) truncate(n int64) error { return f.file.Truncate(n) }
func (f *linuxFile) close() error {
	var errs []error
	if f.ring >= 0 {
		errs = append(errs, unix.Close(f.ring))
	}
	if f.entries != nil {
		errs = append(errs, unix.Munmap(f.entries))
	}
	if f.cq != nil && f.p.features&1 == 0 {
		errs = append(errs, unix.Munmap(f.cq))
	}
	if f.sq != nil {
		errs = append(errs, unix.Munmap(f.sq))
	}
	return errors.Join(append(errs, f.file.Close())...)
}
