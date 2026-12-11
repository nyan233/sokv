package sokv

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nyan233/sokv/internal/directio"
)

const (
	logBegin  uint8 = iota + 1
	logSystem       // redo-only page operation: allocation, version or structure
	logUpdate       // physiological redo with key-based logical undo
	logCommit
	logAbort
	logCLR
	logEnd
	logCheckpoint
	logReclaim  // durable reusable page IDs, published only after reader quiescence
	logFreelist // binary checkpoint chunk; Prev links the preceding chunk
)
const logHeaderSize = 96

var walMagic = []byte("SOKVLG07")

type logRecord struct {
	Kind, Delta                                  uint8
	LSN, Tx, Prev, UndoNext, Page, Before, After uint64
	Tree                                         uint64 // stable metadata page for logical undo
	Key, Data                                    []byte
}

func encodeRecord(r logRecord) []byte {
	data := r.Data
	codec := byte(0)
	versionImage := false
	if r.Delta == 0 && len(data) == PageSize && bytes.Equal(data[:8], pageMagic) {
		kind := binary.LittleEndian.Uint16(data[16:])
		versionImage = kind == pageVersions
	}
	if versionImage {
		packed := encodePageRuns(data)
		if len(packed) < len(data) {
			data, codec = packed, 2
		}
	} else if r.Delta == 0 && len(data) >= 256 {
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
	b[26] = r.Delta
	if codec != 0 {
		b[25] = codec
		binary.LittleEndian.PutUint32(b[28:], uint32(len(r.Data)))
	}
	for i, v := range []uint64{r.Page, r.Tx, r.Prev, r.UndoNext, r.Before, r.After, r.LSN, r.Tree} {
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
	r.Kind, r.Delta = b[24], b[26]
	if r.Kind < logBegin || r.Kind > logFreelist || b[25] > 2 || b[27] != 0 || (r.Delta != 0 && b[25] != 0) {
		return r, ErrCorrupt
	}
	v := []*uint64{&r.Page, &r.Tx, &r.Prev, &r.UndoNext, &r.Before, &r.After, &r.LSN, &r.Tree}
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
	if r.Delta != 0 {
		if _, _, err := readPageDelta(r); err != nil {
			return r, err
		}
	}
	return r, nil
}

type wal struct {
	cipher        *pageCipher
	ioMu          sync.RWMutex // record reads versus bank rotation
	mu            sync.Mutex
	base          uint64
	file          *directio.File
	index         logIndex
	unflushed     map[uint64][]byte
	nextOffset    int64
	pending       []*logBlock
	last, durable uint64
	reserved      uint64 // includes builders not yet in the published prefix
	buildingBytes int64  // worst-case aligned bytes until publication
	buildHead     *logBuild
	buildTail     *logBuild
	spaceChanged  chan struct{} // allocated only while admission is blocked
	forceThrough  uint64
	closing       bool
	offset        int64
	err           error
	changed       chan struct{}
	wake          chan struct{}
	stop          chan struct{}
	done          chan struct{}
	delay         time.Duration
	writers       atomic.Int64 // transactions with materialized undo chains
	syncs         uint64
}

const logBufferLimit = 8 * 1024 * 1024

// Builders own their input and encoded bytes. Queue/publication fields are
// protected by wal.mu; a ready record stays charged until it joins the prefix.
type logBuild struct {
	next   *logBuild
	record logRecord
	data   []byte
	budget int64
}

type logLocation struct {
	offset int64
	length int
	within int // logical record position inside its immutable aligned block
}

func logMetadata(r logRecord) logRecord { r.Key = nil; r.Data = nil; return r }

func openWAL(f *directio.File, anchor walAnchor, delay time.Duration, ciphers ...*pageCipher) (*wal, error) {
	base := anchor.Base
	w := &wal{file: f, base: base, last: base - 1, offset: walBankHeaderSize, changed: make(chan struct{}), wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{}), delay: delay, unflushed: make(map[uint64][]byte)}
	if len(ciphers) != 0 {
		w.cipher = ciphers[0]
	}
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
		length, e := w.blockLength(h)
		if e != nil {
			return nil, fmt.Errorf("%w: WAL header at %d", e, w.offset)
		}
		if length < directio.Alignment || length%directio.Alignment != 0 || length > maxLogBlockSize {
			return nil, fmt.Errorf("%w: WAL frame length", ErrCorrupt)
		}
		if w.offset+int64(length) > size {
			if w.cipher != nil {
				// The length is authenticated only with the whole block. Do not
				// let a damaged length turn a durable block into a discarded tail.
				return nil, encryptionAuthError("incomplete WAL block")
			}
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
		if w.cipher != nil {
			if e := w.cipher.openWALBlock(b); e != nil {
				return nil, e
			}
		}
		records, positions, e := decodeLogBlock(b)
		if e != nil {
			if w.cipher == nil && w.offset+int64(length) == size {
				break
			}
			return nil, fmt.Errorf("%w: interior WAL frame at %d", e, w.offset)
		}
		for i, r := range records {
			if r.LSN != w.last+1 {
				return nil, fmt.Errorf("%w: WAL sequence", ErrCorrupt)
			}
			w.index.append(r, logLocation{offset: w.offset, length: int(binary.LittleEndian.Uint32(b[positions[i]+12:])), within: positions[i]})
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
	w.reserved = w.last
	w.nextOffset = w.offset
	go w.run()
	return w, nil
}

// append reserves a logical LSN and builds privately. It returns when its own
// record is readable for undo; only a contiguous prefix is eligible for I/O.
// size bounds the uncompressed record including its header. Builders must not
// acquire other page latches or call into WAL: earlier builders must be able to
// finish while later callers wait holding their own page latches.
func (w *wal) append(size int, build func(uint64) (logRecord, error)) (uint64, error) {
	if size < logHeaderSize || size > logHeaderSize+2*maxLogBlockSize {
		return 0, fmt.Errorf("WAL record exceeds maximum size")
	}
	w.mu.Lock()
	// Count both unpublished builders and the pending/in-flight disk batch.
	// Like the old buffer limit, one record may cross the bound, allowing large
	// checkpoints; subsequent reservations wait until space becomes available.
	for w.nextOffset-w.offset+w.buildingBytes >= logBufferLimit && w.err == nil && !w.closing {
		w.requestFlushLocked()
		if w.spaceChanged == nil {
			w.spaceChanged = make(chan struct{})
		}
		ch := w.spaceChanged
		w.mu.Unlock()
		<-ch
		w.mu.Lock()
	}
	if w.err != nil {
		err := w.err
		w.mu.Unlock()
		return 0, err
	}
	if w.closing {
		w.mu.Unlock()
		return 0, ErrClosed
	}
	if w.reserved == ^uint64(0) {
		w.mu.Unlock()
		return 0, fmt.Errorf("WAL sequence exhausted")
	}
	w.reserved++
	lsn := w.reserved
	entry := &logBuild{budget: int64(alignLog(logBlockHeaderSize + size + w.cipherOverhead()))}
	if w.buildTail == nil {
		w.buildHead = entry
	} else {
		w.buildTail.next = entry
	}
	w.buildTail = entry
	w.buildingBytes += entry.budget
	w.mu.Unlock()

	r, err := build(lsn)
	var b []byte
	if err == nil {
		r.LSN = lsn
		if len(r.Data) > maxLogBlockSize || len(r.Key) > maxLogBlockSize || logHeaderSize+len(r.Data)+len(r.Key) > size {
			err = fmt.Errorf("WAL record exceeds reserved size")
		} else {
			b = encodeRecord(r)
			if alignLog(logBlockHeaderSize+len(b)+w.cipherOverhead()) > maxLogBlockSize {
				err = fmt.Errorf("WAL block exceeds maximum size")
			}
		}
	}
	w.mu.Lock()
	if err != nil {
		// An assigned LSN cannot be skipped or reused: a later builder may have
		// embedded its own LSN into a page. Poison the log and wake every waiter.
		w.failLocked(fmt.Errorf("build WAL record %d: %w", lsn, err))
	}
	if w.err != nil {
		err = w.err
		w.mu.Unlock()
		return 0, err
	}
	entry.record, entry.data = logMetadata(r), b
	w.unflushed[lsn] = b
	previous := w.last
	for w.buildHead != nil && w.buildHead.data != nil {
		head := w.buildHead
		w.publishLocked(head.record, head.data)
		w.buildHead = head.next
		w.buildingBytes -= head.budget
		head.next, head.data = nil, nil
	}
	if w.buildHead == nil {
		w.buildTail = nil
	}
	if w.nextOffset-w.offset+w.buildingBytes >= logBufferLimit || (w.forceThrough > previous && w.last > previous) {
		// A force requested before its record was published must be retriggered
		// as that prefix becomes ready. Ordinary Commit already requests its
		// force after append returns; later unrelated builders must not enqueue
		// extra forces while that earlier I/O is still in flight.
		w.requestFlushLocked()
	}
	if w.nextOffset-w.offset+w.buildingBytes < logBufferLimit {
		w.wakeSpaceLocked()
	}
	w.mu.Unlock()
	return lsn, nil
}

// publishLocked appends only a completed contiguous prefix. The on-disk format
// and random-access metadata never contain reservations or holes.
func (w *wal) publishLocked(r logRecord, b []byte) {
	var block *logBlock
	if n := len(w.pending); n != 0 && logBlockHeaderSize+w.pending[n-1].used+len(b)+w.cipherOverhead() <= targetLogBlockSize {
		block = w.pending[n-1]
		w.nextOffset -= int64(block.size())
	} else {
		block = &logBlock{offset: w.nextOffset, first: r.LSN, overhead: w.cipherOverhead()}
		w.pending = append(w.pending, block)
	}
	w.index.append(r, logLocation{offset: block.offset, length: len(b), within: logBlockHeaderSize + block.used})
	block.append(b)
	w.nextOffset += int64(block.size())
	w.last = r.LSN
}

func (w *wal) wakeSpaceLocked() {
	if w.spaceChanged != nil {
		close(w.spaceChanged)
		w.spaceChanged = nil
	}
}

func (w *wal) failLocked(err error) {
	if w.err == nil {
		w.err = err
	}
	for head := w.buildHead; head != nil; {
		next := head.next
		head.next, head.data = nil, nil
		head = next
	}
	w.buildHead, w.buildTail, w.buildingBytes = nil, nil, 0
	w.wakeSpaceLocked()
	close(w.changed)
	w.changed = make(chan struct{})
}
func (w *wal) requestFlushLocked() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}
func (w *wal) add(r logRecord) (uint64, error) {
	return w.append(logHeaderSize+len(r.Data)+len(r.Key), func(uint64) (logRecord, error) { return r, nil })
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
		w.forceThrough = max(w.forceThrough, lsn)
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
	// An operation can need its own undo before an unrelated earlier builder
	// has completed. Its private encoded bytes are already immutable/readable;
	// the location index still describes only the ordered published prefix.
	if b := w.unflushed[lsn]; b != nil {
		w.mu.Unlock()
		return decodeRecord(b)
	}
	if lsn < w.base || lsn > w.last {
		base, last := w.base, w.last
		w.mu.Unlock()
		return logRecord{}, fmt.Errorf("%w: log lookup %d outside [%d,%d]", ErrCorrupt, lsn, base, last)
	}
	loc := w.index.at(int(lsn - w.base)).location
	w.mu.Unlock()
	if w.cipher != nil {
		return w.encryptedRecord(lsn, loc)
	}
	start := loc.within / directio.Alignment * directio.Alignment
	skip := loc.within - start
	b := directio.Aligned(alignLog(skip + loc.length))
	n, e := w.file.ReadAt(b, loc.offset+int64(start)).Wait()
	if e != nil {
		return logRecord{}, e
	}
	if n != len(b) {
		return logRecord{}, ErrCorrupt
	}
	return decodeRecord(b[skip : skip+loc.length])
}
func (w *wal) metadata() []logRecord {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.index.metadata()
}

func (w *wal) run() {
	defer close(w.done)
	for {
		select {
		case <-w.stop:
			return
		case <-w.wake:
		}
		// A lone materialized writer has no peer commit to collect. Requests
		// arriving during I/O still join the following force without a timer.
		if w.delay > 0 && w.writers.Load() > 1 {
			timer := time.NewTimer(w.delay)
			select {
			case <-timer.C:
			case <-w.stop:
				timer.Stop()
				return
			}
		}
		w.mu.Lock()
		if w.err != nil {
			w.mu.Unlock()
			continue
		}
		// A wake can have been queued while the preceding force was in flight.
		// Recheck demand after acquiring the latch; that force may already cover
		// every requester. Do not flush later transaction preparation on its own.
		if (w.forceThrough <= w.durable || w.forceThrough > w.last) && w.nextOffset-w.offset+w.buildingBytes < logBufferLimit {
			// A requested record may still be behind a builder. Unless buffer
			// pressure needs a partial drain, wait for its publication instead
			// of issuing an I/O that cannot satisfy that force. Publication wakes
			// the writer again; no page latch is needed to finish a builder.
			w.mu.Unlock()
			continue
		}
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
		var err error
		for _, p := range pending {
			block := b[pos : pos+p.size()]
			p.encode(block)
			if w.cipher != nil {
				err = w.cipher.sealWAL(block)
				if err != nil {
					break
				}
			}
			pos += p.size()
		}
		var n int
		if err == nil {
			n, err = w.file.WriteAt(b, offset).Wait()
		}
		if err == nil && n != len(b) {
			err = io.ErrShortWrite
		}
		if err == nil {
			err = w.file.Sync()
		}
		w.mu.Lock()
		if err != nil {
			w.failLocked(err)
		} else {
			w.offset += int64(size)
			for lsn := w.durable + 1; lsn <= target; lsn++ {
				delete(w.unflushed, lsn)
			}
			w.durable = target
			w.syncs++
		}
		w.wakeSpaceLocked()
		close(w.changed)
		w.changed = make(chan struct{})
		w.mu.Unlock()
	}
}
func (w *wal) close() error {
	w.mu.Lock()
	w.closing = true
	w.wakeSpaceLocked()
	last := w.reserved
	w.mu.Unlock()
	err := w.flush(last)
	close(w.stop)
	<-w.done
	return errors.Join(err, w.file.Close())
}
