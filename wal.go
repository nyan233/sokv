package sokv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/nyan233/sokv/internal/directio"
)

const (
	logBegin  uint8 = iota + 1
	logSystem       // redo-only page image: allocation or B-link structural action
	logUpdate       // physiological redo with key-based logical undo
	logCommit
	logAbort
	logCLR
	logEnd
	logCheckpoint
)
const logHeaderSize = 96

var walMagic = []byte("SOKVWAL3")

type logRecord struct {
	Kind                                         uint8
	LSN, Tx, Prev, UndoNext, Page, Before, After uint64
	Key, Data                                    []byte
}

func encodeLog(r logRecord) []byte {
	size := ((logHeaderSize + len(r.Key) + len(r.Data) + directio.Alignment - 1) / directio.Alignment) * directio.Alignment
	b := directio.Aligned(size)
	copy(b, walMagic)
	binary.LittleEndian.PutUint32(b[12:], uint32(size))
	binary.LittleEndian.PutUint32(b[16:], uint32(len(r.Data)))
	binary.LittleEndian.PutUint32(b[20:], uint32(len(r.Key)))
	b[24] = r.Kind
	for i, v := range []uint64{r.Page, r.Tx, r.Prev, r.UndoNext, r.Before, r.After, r.LSN} {
		binary.LittleEndian.PutUint64(b[32+i*8:], v)
	}
	copy(b[logHeaderSize:], r.Data)
	copy(b[logHeaderSize+len(r.Data):], r.Key)
	binary.LittleEndian.PutUint32(b[8:], crc32.Checksum(b[12:], checksumTable))
	return b
}
func decodeLog(b []byte) (logRecord, error) {
	var r logRecord
	if len(b) < logHeaderSize || !bytes.Equal(b[:8], walMagic) || binary.LittleEndian.Uint32(b[8:]) != crc32.Checksum(b[12:], checksumTable) {
		return r, ErrCorrupt
	}
	n, k := int(binary.LittleEndian.Uint32(b[16:])), int(binary.LittleEndian.Uint32(b[20:]))
	if n > len(b)-logHeaderSize || k > len(b)-logHeaderSize-n {
		return r, ErrCorrupt
	}
	r.Kind = b[24]
	if r.Kind < logBegin || r.Kind > logCheckpoint {
		return r, ErrCorrupt
	}
	v := []*uint64{&r.Page, &r.Tx, &r.Prev, &r.UndoNext, &r.Before, &r.After, &r.LSN}
	for i, p := range v {
		*p = binary.LittleEndian.Uint64(b[32+i*8:])
	}
	r.Data = bytes.Clone(b[logHeaderSize : logHeaderSize+n])
	r.Key = bytes.Clone(b[logHeaderSize+n : logHeaderSize+n+k])
	return r, nil
}

type wal struct {
	ioMu          sync.RWMutex // record reads versus bank rotation
	mu            sync.Mutex
	base          uint64
	file          *directio.File
	records       []logRecord
	locations     []logLocation
	unflushed     map[uint64][]byte
	nextOffset    int64
	pending       [][]byte
	last, durable uint64
	offset        int64
	err           error
	changed       chan struct{}
	wake          chan struct{}
	stop          chan struct{}
	done          chan struct{}
	delay         time.Duration
	syncs         uint64
}

type logLocation struct {
	offset int64
	length int
}

func logMetadata(r logRecord) logRecord { r.Key = nil; r.Data = nil; return r }

func openWAL(f *directio.File, anchor walAnchor, delay time.Duration) (*wal, error) {
	base := anchor.Base
	w := &wal{file: f, base: base, last: base - 1, offset: walBankHeaderSize, changed: make(chan struct{}), wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{}), delay: delay, unflushed: make(map[uint64][]byte)}
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	for w.offset < size {
		h := directio.Aligned(directio.Alignment)
		n, e := f.ReadAt(h, w.offset).Wait()
		if e != nil {
			return nil, e
		}
		if n < directio.Alignment {
			break
		} // incomplete final direct-I/O block
		if !bytes.Equal(h[:8], walMagic) {
			return nil, fmt.Errorf("%w: WAL header at %d", ErrCorrupt, w.offset)
		}
		length := int(binary.LittleEndian.Uint32(h[12:]))
		if length < directio.Alignment || length%directio.Alignment != 0 || length > 128*1024*1024 {
			return nil, fmt.Errorf("%w: WAL frame length", ErrCorrupt)
		}
		if w.offset+int64(length) > size {
			break
		}
		b := h
		if length > len(h) {
			b = directio.Aligned(length)
			n, e = f.ReadAt(b, w.offset).Wait()
			if e != nil {
				return nil, e
			}
			if n != length {
				break
			}
		}
		r, e := decodeLog(b)
		if e != nil {
			if w.offset+int64(length) == size {
				break
			}
			return nil, fmt.Errorf("%w: interior WAL frame at %d", e, w.offset)
		}
		if r.LSN != w.last+1 {
			return nil, fmt.Errorf("%w: WAL sequence", ErrCorrupt)
		}
		w.records = append(w.records, logMetadata(r))
		w.locations = append(w.locations, logLocation{w.offset, length})
		w.last = r.LSN
		w.offset += int64(length)
	}
	if w.last < anchor.Checkpoint {
		return nil, fmt.Errorf("%w: published WAL checkpoint is missing", ErrCorrupt)
	}
	if size != w.offset {
		if err = f.Truncate(w.offset); err != nil {
			return nil, err
		}
	}
	w.durable = w.last
	w.nextOffset = w.offset
	go w.run()
	return w, nil
}

// append's builder runs under the log latch; its page image receives the assigned LSN.
func (w *wal) append(build func(uint64) (logRecord, error)) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	// Backpressure includes the in-flight batch. The log writer needs no page
	// latch, so callers can safely wait here while holding their page latch.
	for w.nextOffset-w.offset >= 8*1024*1024 && w.err == nil {
		ch := w.changed
		w.mu.Unlock()
		<-ch
		w.mu.Lock()
	}
	if w.err != nil {
		return 0, w.err
	}
	r, err := build(w.last + 1)
	if err != nil {
		return 0, err
	}
	r.LSN = w.last + 1
	b := encodeLog(r)
	w.records = append(w.records, logMetadata(r))
	w.locations = append(w.locations, logLocation{w.nextOffset, len(b)})
	w.nextOffset += int64(len(b))
	w.unflushed[r.LSN] = b
	w.pending = append(w.pending, b)
	w.last = r.LSN
	select {
	case w.wake <- struct{}{}:
	default:
	}
	return r.LSN, nil
}
func (w *wal) add(r logRecord) (uint64, error) {
	return w.append(func(uint64) (logRecord, error) { return r, nil })
}
func (w *wal) flush(lsn uint64) error {
	for {
		w.mu.Lock()
		if w.err != nil {
			e := w.err
			w.mu.Unlock()
			return e
		}
		if w.durable >= lsn {
			w.mu.Unlock()
			return nil
		}
		ch := w.changed
		w.mu.Unlock()
		<-ch
	}
}
func (w *wal) record(lsn uint64) (logRecord, error) {
	w.ioMu.RLock()
	defer w.ioMu.RUnlock()
	w.mu.Lock()
	if lsn < w.base || lsn > w.last {
		w.mu.Unlock()
		return logRecord{}, ErrCorrupt
	}
	b := w.unflushed[lsn]
	loc := w.locations[lsn-w.base]
	w.mu.Unlock()
	if b == nil {
		b = directio.Aligned(loc.length)
		n, e := w.file.ReadAt(b, loc.offset).Wait()
		if e != nil {
			return logRecord{}, e
		}
		if n != len(b) {
			return logRecord{}, ErrCorrupt
		}
	}
	return decodeLog(b)
}
func (w *wal) metadata() []logRecord {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.records)
}

// rotate runs at the exclusive maintenance barrier after all log records and
// data pages have been forced. LSNs never change when the physical prefix moves.
func (w *wal) rotate(files *walFiles, keep uint64, hook func(string)) error {
	w.ioMu.Lock()
	defer w.ioMu.Unlock()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return w.err
	}
	if keep < w.base || keep > w.last || w.last != w.durable || len(w.pending) != 0 {
		return fmt.Errorf("%w: unsafe WAL rotation", ErrCorrupt)
	}
	a := walAnchor{Generation: files.anchor.Generation + 1, Base: keep, Bank: 1 - files.anchor.Bank, Checkpoint: w.last}
	if a.Generation == 0 {
		return errors.New("WAL generation exhausted")
	}
	dest := files.banks[a.Bank]
	if err := dest.Truncate(0); err != nil {
		return err
	}
	if err := writeAligned(dest, storageHeader(bankMagic, a), 0); err != nil {
		return err
	}
	cut := int(keep - w.base)
	from := w.locations[cut].offset
	size := w.offset - from
	for copied := int64(0); copied < size; {
		b := directio.Aligned(int(min(int64(1024*1024), size-copied)))
		n, err := w.file.ReadAt(b, from+copied).Wait()
		if err != nil {
			return err
		}
		if n != len(b) {
			return io.ErrUnexpectedEOF
		}
		if err = writeAligned(dest, b, walBankHeaderSize+copied); err != nil {
			return err
		}
		copied += int64(n)
		hook("copy")
	}
	if err := dest.Sync(); err != nil {
		return err
	}
	hook("bank-synced")
	if err := files.publish(a); err != nil {
		return err
	}
	hook("published")
	w.records = slices.Clone(w.records[cut:])
	w.locations = slices.Clone(w.locations[cut:])
	for i := range w.locations {
		w.locations[i].offset += walBankHeaderSize - from
	}
	w.base, w.file = keep, dest
	w.offset, w.nextOffset = walBankHeaderSize+size, walBankHeaderSize+size
	return files.reclaimInactive()
}
func (w *wal) run() {
	defer close(w.done)
	for {
		select {
		case <-w.stop:
			return
		case <-w.wake:
		}
		if w.delay > 0 {
			timer := time.NewTimer(w.delay)
			select {
			case <-timer.C:
			case <-w.stop:
				timer.Stop()
				return
			}
		}
		w.mu.Lock()
		pending := w.pending
		w.pending = nil
		target := w.last
		offset := w.offset
		w.mu.Unlock()
		if len(pending) == 0 {
			continue
		}
		size := 0
		for _, b := range pending {
			size += len(b)
		}
		b := directio.Aligned(size)
		pos := 0
		for _, p := range pending {
			pos += copy(b[pos:], p)
		}
		n, err := w.file.WriteAt(b, offset).Wait()
		if err == nil && n != len(b) {
			err = io.ErrShortWrite
		}
		if err == nil {
			err = w.file.Sync()
		}
		w.mu.Lock()
		if err != nil {
			w.err = err
		} else {
			w.offset += int64(size)
			for lsn := w.durable + 1; lsn <= target; lsn++ {
				delete(w.unflushed, lsn)
			}
			w.durable = target
			w.syncs++
		}
		close(w.changed)
		w.changed = make(chan struct{})
		w.mu.Unlock()
	}
}
func (w *wal) close() error {
	w.mu.Lock()
	last := w.last
	w.mu.Unlock()
	err := w.flush(last)
	close(w.stop)
	<-w.done
	return errors.Join(err, w.file.Close())
}
