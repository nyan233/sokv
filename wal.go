package sokv

import (
	"bytes"
	"compress/flate"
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
	logReclaim // durable reusable page IDs, published only after reader quiescence
)
const logHeaderSize = 96

var walMagic = []byte("SOKVLG05")

type logRecord struct {
	Kind                                         uint8
	LSN, Tx, Prev, UndoNext, Page, Before, After uint64
	Key, Data                                    []byte
}

func encodeRecord(r logRecord) []byte {
	data := r.Data
	codec := byte(0)
	versionImage := false
	if len(data) == PageSize && bytes.Equal(data[:8], pageMagic) {
		kind := binary.LittleEndian.Uint16(data[16:])
		versionImage = kind == pageVersions
	}
	if versionImage {
		packed := encodePageRuns(data)
		if len(packed) < len(data) {
			data, codec = packed, 2
		}
	} else if len(data) >= 256 {
		var dst bytes.Buffer
		writer := logCompressors.Get().(*flate.Writer)
		writer.Reset(&dst)
		_, _ = writer.Write(data)
		_ = writer.Close()
		logCompressors.Put(writer)
		if dst.Len() < len(data) {
			data = dst.Bytes()
			codec = 1
		}
	}
	size := logHeaderSize + len(r.Key) + len(data)
	b := make([]byte, size)
	copy(b, walMagic)
	binary.LittleEndian.PutUint32(b[12:], uint32(size))
	binary.LittleEndian.PutUint32(b[16:], uint32(len(data)))
	binary.LittleEndian.PutUint32(b[20:], uint32(len(r.Key)))
	b[24] = r.Kind
	if codec != 0 {
		b[25] = codec
		binary.LittleEndian.PutUint32(b[28:], uint32(len(r.Data)))
	}
	for i, v := range []uint64{r.Page, r.Tx, r.Prev, r.UndoNext, r.Before, r.After, r.LSN} {
		binary.LittleEndian.PutUint64(b[32+i*8:], v)
	}
	copy(b[logHeaderSize:], data)
	copy(b[logHeaderSize+len(data):], r.Key)
	binary.LittleEndian.PutUint32(b[8:], crc32.Checksum(b[12:], checksumTable))
	return b
}

var logCompressors = sync.Pool{New: func() any { w, _ := flate.NewWriter(io.Discard, flate.BestSpeed); return w }}

func decodeRecord(b []byte) (logRecord, error) {
	var r logRecord
	if len(b) < logHeaderSize || !bytes.Equal(b[:8], walMagic) || int(binary.LittleEndian.Uint32(b[12:])) != len(b) || binary.LittleEndian.Uint32(b[8:]) != crc32.Checksum(b[12:], checksumTable) {
		return r, ErrCorrupt
	}
	n, k := int(binary.LittleEndian.Uint32(b[16:])), int(binary.LittleEndian.Uint32(b[20:]))
	if n > len(b)-logHeaderSize || k > len(b)-logHeaderSize-n {
		return r, ErrCorrupt
	}
	r.Kind = b[24]
	if r.Kind < logBegin || r.Kind > logReclaim || b[25] > 2 {
		return r, ErrCorrupt
	}
	v := []*uint64{&r.Page, &r.Tx, &r.Prev, &r.UndoNext, &r.Before, &r.After, &r.LSN}
	for i, p := range v {
		*p = binary.LittleEndian.Uint64(b[32+i*8:])
	}
	r.Data = bytes.Clone(b[logHeaderSize : logHeaderSize+n])
	if b[25] == 1 {
		length := binary.LittleEndian.Uint32(b[28:])
		if length > 128*1024*1024 {
			return r, ErrCorrupt
		}
		reader := flate.NewReader(bytes.NewReader(r.Data))
		data, err := io.ReadAll(io.LimitReader(reader, int64(length)+1))
		_ = reader.Close()
		if err != nil || len(data) != int(length) {
			return r, ErrCorrupt
		}
		r.Data = data
	} else if b[25] == 2 {
		var err error
		r.Data, err = decodePageRuns(r.Data, int(binary.LittleEndian.Uint32(b[28:])))
		if err != nil {
			return r, err
		}
	}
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
	pending       []*logBlock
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
	within int // logical record position inside its immutable aligned block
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
		if !bytes.Equal(h[:8], walBlockMagic) {
			return nil, fmt.Errorf("%w: WAL header at %d", ErrCorrupt, w.offset)
		}
		length := int(binary.LittleEndian.Uint32(h[12:]))
		if length < directio.Alignment || length%directio.Alignment != 0 || length > maxLogBlockSize {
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
		records, positions, e := decodeLogBlock(b)
		if e != nil {
			if w.offset+int64(length) == size {
				break
			}
			return nil, fmt.Errorf("%w: interior WAL frame at %d", e, w.offset)
		}
		for i, r := range records {
			if r.LSN != w.last+1 {
				return nil, fmt.Errorf("%w: WAL sequence", ErrCorrupt)
			}
			w.records = append(w.records, logMetadata(r))
			w.locations = append(w.locations, logLocation{offset: w.offset, length: int(binary.LittleEndian.Uint32(b[positions[i]+12:])), within: positions[i]})
			w.last = r.LSN
		}
		w.offset += int64(length)
	}
	if w.last < anchor.Checkpoint {
		return nil, fmt.Errorf("%w: published WAL checkpoint is missing", ErrCorrupt)
	}
	if size != w.offset {
		// No new state is published by discarding this incomplete tail. A crash
		// before the next durable append may expose the same tail for repair again;
		// that append persists its own contents and the resulting file length.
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
		w.requestFlushLocked()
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
	if len(r.Data) > maxLogBlockSize || len(r.Key) > maxLogBlockSize {
		return 0, fmt.Errorf("WAL record exceeds maximum size")
	}
	b := encodeRecord(r)
	if alignLog(logBlockHeaderSize+len(b)) > maxLogBlockSize {
		return 0, fmt.Errorf("WAL block exceeds maximum size")
	}
	var block *logBlock
	if n := len(w.pending); n != 0 && logBlockHeaderSize+len(w.pending[n-1].data)+len(b) <= targetLogBlockSize {
		block = w.pending[n-1]
		w.nextOffset -= int64(block.size())
	} else {
		block = &logBlock{offset: w.nextOffset, first: r.LSN}
		w.pending = append(w.pending, block)
	}
	w.records = append(w.records, logMetadata(r))
	w.locations = append(w.locations, logLocation{offset: block.offset, length: len(b), within: logBlockHeaderSize + len(block.data)})
	block.data = append(block.data, b...)
	block.count++
	w.nextOffset += int64(block.size())
	w.unflushed[r.LSN] = b
	w.last = r.LSN
	// Preparation needs no durability barrier. Commit, data-page writeback or
	// bounded log-buffer pressure requests a force and enables group commit.
	if w.nextOffset-w.offset >= 8*1024*1024 {
		w.requestFlushLocked()
	}
	return r.LSN, nil
}
func (w *wal) requestFlushLocked() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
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
		w.requestFlushLocked()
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
		base, last := w.base, w.last
		w.mu.Unlock()
		return logRecord{}, fmt.Errorf("%w: log lookup %d outside [%d,%d]", ErrCorrupt, lsn, base, last)
	}
	b := w.unflushed[lsn]
	loc := w.locations[lsn-w.base]
	w.mu.Unlock()
	if b == nil {
		start := loc.within / directio.Alignment * directio.Alignment
		skip := loc.within - start
		b = directio.Aligned(alignLog(skip + loc.length))
		n, e := w.file.ReadAt(b, loc.offset+int64(start)).Wait()
		if e != nil {
			return logRecord{}, e
		}
		if n != len(b) {
			return logRecord{}, ErrCorrupt
		}
		b = b[skip : skip+loc.length]
	}
	return decodeRecord(b)
}
func (w *wal) metadata() []logRecord {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.records)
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
			size += b.size()
		}
		b := directio.Aligned(size)
		pos := 0
		for _, p := range pending {
			p.encode(b[pos : pos+p.size()])
			pos += p.size()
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
