//go:build linux && (amd64 || arm64)

package directio

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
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

const (
	ringSingleMmap     = 1
	ringEnterGetEvents = 1
	ringPartialPollMS  = 1
)

type linuxEngine struct {
	depth  int
	queues []*linuxQueue
}

type linuxFile struct {
	file *os.File
}

type linuxQueue struct {
	ring            int
	sq, cq, entries []byte
	p               ringParams
}

func newNativeEngine(opts Options) (nativeEngine, error) {
	e := &linuxEngine{depth: opts.QueueDepth, queues: make([]*linuxQueue, 0, opts.Workers)}
	for range opts.Workers {
		q, err := newLinuxQueue(opts.QueueDepth)
		if err != nil {
			return nil, errors.Join(err, e.close())
		}
		e.queues = append(e.queues, q)
	}
	return e, nil
}

func (e *linuxEngine) openFile(path string) (fileHandle, error) {
	fd, err := unix.Open(path, unix.O_RDWR|unix.O_CREAT|unix.O_CLOEXEC|unix.O_DIRECT|unix.O_SYNC, 0600)
	if err != nil {
		return nil, fmt.Errorf("O_DIRECT | O_SYNC open: %w", err)
	}
	if err = unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		unix.Close(fd)
		return nil, fmt.Errorf("database file already in use: %w", err)
	}
	return &linuxFile{file: os.NewFile(uintptr(fd), path)}, nil
}

func (e *linuxEngine) run(s *scheduler) {
	var workers sync.WaitGroup
	workers.Add(len(e.queues))
	for _, q := range e.queues {
		go func() {
			defer workers.Done()
			q.run(e.depth, s)
		}()
	}
	workers.Wait()
}

func (e *linuxEngine) close() error {
	errs := make([]error, 0, len(e.queues))
	for _, q := range e.queues {
		errs = append(errs, q.close())
	}
	return errors.Join(errs...)
}

func newLinuxQueue(depth int) (*linuxQueue, error) {
	q := &linuxQueue{}
	var err error
	r, _, errno := unix.Syscall(unix.SYS_IO_URING_SETUP, uintptr(depth), uintptr(unsafe.Pointer(&q.p)), 0)
	if errno != 0 {
		return nil, fmt.Errorf("%w: io_uring_setup: %v", ErrUnavailable, errno)
	}
	q.ring = int(r)
	sqSize := int(q.p.sq.array + 4*q.p.sqEntries)
	cqSize := int(q.p.cq.cqes + 16*q.p.cqEntries)
	if q.p.features&ringSingleMmap != 0 {
		sqSize = max(sqSize, cqSize)
	}
	q.sq, err = unix.Mmap(q.ring, 0, sqSize, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err == nil {
		if q.p.features&ringSingleMmap != 0 {
			q.cq = q.sq
		} else {
			q.cq, err = unix.Mmap(q.ring, 0x8000000, cqSize, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
		}
	}
	if err == nil {
		q.entries, err = unix.Mmap(q.ring, 0x10000000, int(q.p.sqEntries)*64, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	}
	if err != nil {
		return nil, errors.Join(err, q.close())
	}
	return q, nil
}

func u32(b []byte, off uint32) *uint32 { return (*uint32)(unsafe.Pointer(&b[off])) }

type linuxSlot struct {
	req *request
	pin runtime.Pinner
}

func (s *linuxSlot) complete(result Result) {
	s.pin.Unpin()
	s.req.complete(result)
	s.req = nil
}

func (q *linuxQueue) run(depth int, s *scheduler) {
	slots := make([]linuxSlot, depth)
	sqHead, sqTail := u32(q.sq, q.p.sq.head), u32(q.sq, q.p.sq.tail)
	cqHead, cqTail := u32(q.cq, q.p.cq.head), u32(q.cq, q.p.cq.tail)
	sqMask, cqMask := *u32(q.sq, q.p.sq.mask), *u32(q.cq, q.p.cq.mask)
	pollFD := []unix.PollFd{{Fd: int32(q.ring), Events: unix.POLLIN}}
	remaining := 0
	var failed error

	discardUnsubmitted := func() {
		// SQPOLL is disabled. After enter returns, only entries before the
		// current SQ head may still belong to the kernel.
		head := atomic.LoadUint32(sqHead)
		tail := atomic.LoadUint32(sqTail)
		for at := head; at != tail; at++ {
			e := (*sqEntry)(unsafe.Pointer(&q.entries[(at&sqMask)*64]))
			slots[e.userData-1].complete(Result{Err: failed})
			remaining--
		}
		atomic.StoreUint32(sqTail, head)
	}

	for {
		head := atomic.LoadUint32(cqHead)
		end := atomic.LoadUint32(cqTail)
		for head != end {
			c := *(*cqEntry)(unsafe.Pointer(&q.cq[q.p.cq.cqes+(head&cqMask)*16]))
			result := Result{N: int(c.result)}
			if c.result < 0 {
				result = Result{Err: unix.Errno(-c.result)}
			}
			if failed != nil {
				result = Result{Err: failed}
			}
			slots[c.userData-1].complete(result)
			head++
			remaining--
		}
		atomic.StoreUint32(cqHead, head)

		tail := atomic.LoadUint32(sqTail)
		if failed == nil && remaining < depth {
			for i := range slots {
				slot := &slots[i]
				if slot.req != nil {
					continue
				}
				r := s.next(remaining == 0)
				if r == nil {
					break
				}
				slot.req = r
				slot.pin.Pin(&r.buf[0])
				index := tail & sqMask
				e := (*sqEntry)(unsafe.Pointer(&q.entries[index*64]))
				*e = sqEntry{
					opcode:   22, // IORING_OP_READ
					fd:       int32(r.owner.handle.(*linuxFile).file.Fd()),
					off:      uint64(r.off),
					addr:     uint64(uintptr(unsafe.Pointer(&r.buf[0]))),
					length:   uint32(len(r.buf)),
					userData: uint64(i + 1),
				}
				if r.write {
					e.opcode = 23 // IORING_OP_WRITE
				}
				*u32(q.sq, q.p.sq.array+index*4) = index
				tail++
				remaining++
			}
			atomic.StoreUint32(sqTail, tail)
		}
		if remaining == 0 {
			return
		}

		toSubmit := tail - atomic.LoadUint32(sqHead)
		if toSubmit != 0 {
			if failed = s.failure(); failed != nil {
				discardUnsubmitted()
				continue
			}
		}

		// A full ring can wait in enter. With space left, bound the wait
		// so the worker can admit requests even before a CQE arrives.
		wait := remaining == depth || failed != nil
		var minComplete, flags uintptr
		if wait {
			minComplete, flags = 1, ringEnterGetEvents
		}
		if toSubmit != 0 || wait {
			_, _, errno := unix.Syscall6(unix.SYS_IO_URING_ENTER, uintptr(q.ring), uintptr(toSubmit), minComplete, flags, 0, 0)
			switch errno {
			case 0:
				if wait || atomic.LoadUint32(sqHead) != tail {
					continue
				}
			case unix.EINTR:
				continue
			default:
				if failed == nil {
					failed = fmt.Errorf("io_uring_enter: %w", errno)
					s.fail(failed)
					discardUnsubmitted()
					continue
				}
				// If enter is still failing, check the CQ after a bounded poll.
			}
		}

		if head != atomic.LoadUint32(cqTail) {
			continue
		}
		_, err := unix.Poll(pollFD, ringPartialPollMS)
		if err == nil && pollFD[0].Revents&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 {
			err = fmt.Errorf("ring poll events %#x", pollFD[0].Revents)
		}
		if err != nil && !errors.Is(err, unix.EINTR) {
			if failed == nil {
				failed = fmt.Errorf("io_uring poll: %w", err)
				s.fail(failed)
			} else {
				runtime.Gosched()
			}
		}
	}
}

// File.Sync has already drained every queue. O_SYNC makes each successful write
// CQE a durability completion; no separate fsync/fdatasync syscall is needed.
func (f *linuxFile) sync() error { return nil }
func (f *linuxFile) size() (int64, error) {
	s, e := f.file.Stat()
	if e != nil {
		return 0, e
	}
	return s.Size(), nil
}
func (f *linuxFile) truncate(n int64) error { return f.file.Truncate(n) }
func (f *linuxFile) close() error           { return f.file.Close() }

func (q *linuxQueue) close() error {
	errs := []error{unix.Close(q.ring)}
	if q.entries != nil {
		errs = append(errs, unix.Munmap(q.entries))
	}
	if q.cq != nil && q.p.features&ringSingleMmap == 0 {
		errs = append(errs, unix.Munmap(q.cq))
	}
	if q.sq != nil {
		errs = append(errs, unix.Munmap(q.sq))
	}
	return errors.Join(errs...)
}
