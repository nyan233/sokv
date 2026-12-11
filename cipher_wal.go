package sokv

import "github.com/nyan233/sokv/internal/directio"

// The caller holds ioMu against bank rotation. Authentication covers the entire
// immutable block, so encrypted undo reads cannot use plaintext partial reads.
func (w *wal) encryptedRecord(lsn uint64, loc logLocation) (logRecord, error) {
	b := directio.Aligned(directio.Alignment)
	n, err := w.file.ReadAt(b, loc.offset).Wait()
	if err != nil {
		return logRecord{}, err
	}
	if n != len(b) {
		return logRecord{}, ErrCorrupt
	}
	length, err := w.blockLength(b)
	if err != nil {
		return logRecord{}, err
	}
	if length < directio.Alignment || length%directio.Alignment != 0 || length > maxLogBlockSize ||
		loc.within < logBlockHeaderSize || loc.length < logHeaderSize || loc.within > length-encryptedWALOverhead-loc.length {
		return logRecord{}, ErrCorrupt
	}
	if length > len(b) {
		b = directio.Aligned(length)
		n, err = w.file.ReadAt(b, loc.offset).Wait()
		if err != nil {
			return logRecord{}, err
		}
		if n != len(b) {
			return logRecord{}, ErrCorrupt
		}
	}
	if err := w.cipher.openWALBlock(b); err != nil {
		return logRecord{}, err
	}
	r, err := decodeRecord(b[loc.within : loc.within+loc.length])
	if err != nil {
		return logRecord{}, err
	}
	if r.LSN != lsn {
		return logRecord{}, ErrCorrupt
	}
	return r, nil
}
