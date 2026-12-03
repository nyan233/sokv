package directio

import (
	"io"
	"sync"
)

type requestClass int

const (
	foreground requestClass = iota
	bulk
	requestClasses
)

const foregroundBurst = 4

// Each file forms a FIFO within each class. The scheduler rotates the active
// files after dispatching one request so queued work from a file cannot block
// all later work from its peers.
type fileQueue struct {
	head, tail *request
	next       *fileQueue
}

type readyQueue struct {
	head, tail *fileQueue
	length     int
}

func (q *readyQueue) push(f *fileQueue) {
	if q.tail == nil {
		q.head = f
	} else {
		q.tail.next = f
	}
	q.tail = f
}

func (q *readyQueue) take() *request {
	f := q.head
	q.head, f.next = f.next, nil
	if q.head == nil {
		q.tail = nil
	}
	r := f.head
	f.head, r.next = r.next, nil
	if f.head == nil {
		f.tail = nil
	} else {
		q.push(f)
	}
	q.length--
	return r
}

type scheduler struct {
	mu              sync.Mutex
	ready           *sync.Cond
	capacity        int
	limits          [requestClasses]int
	queues          [requestClasses]readyQueue
	space           [requestClasses]chan struct{}
	foregroundCount int
	stopped         bool
	err             error
}

func newScheduler(opts Options) *scheduler {
	// Even the smallest window can hold one request of each class while its
	// single native slot is busy. Reserve one quarter of queue space for
	// foreground I/O and one slot for background writeback so neither
	// class can monopolize admission.
	capacity := max(2, opts.Workers*opts.QueueDepth)
	s := &scheduler{
		capacity: capacity,
		limits:   [requestClasses]int{foreground: capacity - 1, bulk: capacity - max(1, capacity/4)},
	}
	s.ready = sync.NewCond(&s.mu)
	return s
}

func (s *scheduler) hasSpace(class requestClass) bool {
	return s.queues[foreground].length+s.queues[bulk].length < s.capacity &&
		s.queues[class].length < s.limits[class]
}

// submit is called under the file's read gate. A non-nil channel means the
// request has not been accepted and the caller can retry when space opens.
func (s *scheduler) submit(r *request) (<-chan struct{}, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	if s.stopped {
		return nil, io.ErrClosedPipe
	}
	if !s.hasSpace(r.class) {
		if s.space[r.class] == nil {
			s.space[r.class] = make(chan struct{})
		}
		return s.space[r.class], nil
	}
	f, q := &r.owner.queues[r.class], &s.queues[r.class]
	r.owner.pending.Add(1)
	if f.tail == nil {
		f.head = r
		q.push(f)
	} else {
		f.tail.next = r
	}
	f.tail = r
	q.length++
	s.ready.Signal()
	return nil, nil
}

// next dispatches one request. With wait=false a nil result can also mean no
// pending work. A dispatched request belongs to the backend until completion.
func (s *scheduler) next(wait bool) *request {
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.queues[foreground].length+s.queues[bulk].length == 0 {
		if !wait || s.stopped || s.err != nil {
			return nil
		}
		s.ready.Wait()
	}
	class := foreground
	if s.queues[bulk].length != 0 && (s.queues[foreground].length == 0 || s.foregroundCount == foregroundBurst) {
		class = bulk
		s.foregroundCount = 0
	} else {
		s.foregroundCount = min(s.foregroundCount+1, foregroundBurst)
	}
	r := s.queues[class].take()
	s.notifySpace()
	return r
}

func (s *scheduler) notifySpace() {
	for class, changed := range s.space {
		if changed != nil && (s.stopped || s.err != nil || s.hasSpace(requestClass(class))) {
			close(changed)
			s.space[class] = nil
		}
	}
}

// fail rejects new requests and returns queued buffers to their owners.
// Backends must still drain requests that have already been dispatched.
func (s *scheduler) fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return
	}
	s.err = err
	for class := range s.queues {
		q := &s.queues[class]
		for q.length != 0 {
			q.take().complete(Result{Err: err})
		}
	}
	s.notifySpace()
	s.ready.Broadcast()
}

func (s *scheduler) failure() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *scheduler) stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopped = true
	s.notifySpace()
	s.ready.Broadcast()
}
