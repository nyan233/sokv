package sokv

import (
	"fmt"
	"io"

	"github.com/nyan233/sokv/internal/directio"
)

// rotateOnline copies the immutable durable prefix while normal appends run.
// At most 256 KiB is copied under the final writer barrier. Readers do not take
// that barrier. The maintenance mutex excludes a second rotation/close.
func (db *DB) rotateOnline(keep uint64, hook func(string)) error {
	return db.rotateWAL(keep, hook, false)
}

// During shutdown all transactions, background maintenance and the cleaner have
// stopped. Close still uses the same bank-before-control publication protocol.
func (db *DB) rotateWAL(keep uint64, hook func(string), shutdown bool) error {
	w, files := db.wal, db.walFiles
	w.mu.Lock()
	if keep == w.base {
		w.mu.Unlock()
		return nil
	} // A long writer pins the prefix: avoid recopying it.
	if keep < w.base || keep > w.durable {
		base, durable := w.base, w.durable
		w.mu.Unlock()
		return fmt.Errorf("%w: retain %d outside [%d,%d]", ErrCorrupt, keep, base, durable)
	}
	cut := int(keep - w.base)
	from := w.index.at(cut).location.offset
	// Retain the complete block containing keep; records sharing an aligned
	// block cannot be independently copied or discarded.
	for cut > 0 && w.index.at(cut-1).location.offset == from {
		cut--
	}
	keep = w.index.at(cut).record.LSN
	if keep == w.base {
		w.mu.Unlock()
		return nil
	}
	checkpointLSN := uint64(0)
	for i := w.index.length - 1; i >= 0; i-- {
		if r := w.index.at(i).record; r.Kind == logCheckpoint {
			checkpointLSN = r.LSN
			break
		}
	}
	source := w.file
	w.mu.Unlock()
	a := walAnchor{Generation: files.anchor.Generation + 1, Base: keep, Bank: 1 - files.anchor.Bank, Checkpoint: checkpointLSN}
	if a.Generation == 0 {
		return fmt.Errorf("WAL generation exhausted")
	}
	dest := files.banks[a.Bank]
	if err := dest.Truncate(0); err != nil {
		return err
	}
	header, err := files.header(bankMagic, a)
	if err != nil {
		return err
	}
	if err := writeAligned(dest, header, 0); err != nil {
		return err
	}
	copied := int64(0)
	copyThrough := func(end int64) error {
		for from+copied < end {
			b := directio.Aligned(int(min(int64(1024*1024), end-from-copied)))
			n, err := source.ReadAt(b, from+copied).Wait()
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
		return nil
	}
	for {
		db.stateMu.Lock()
		closing, fatal := db.closing, db.fatal
		db.stateMu.Unlock()
		if closing && !shutdown {
			return ErrClosed
		}
		if fatal != nil {
			return fatal
		}
		w.mu.Lock()
		end := w.offset
		w.mu.Unlock()
		if err := copyThrough(end); err != nil {
			return err
		}
		db.checkpointMu.Lock()
		w.mu.Lock()
		last, tail := w.last, w.nextOffset-from-copied
		w.mu.Unlock()
		if tail > 256*1024 {
			db.checkpointMu.Unlock()
			if err := w.flush(last); err != nil {
				return err
			}
			continue
		}
		err := func() (err error) {
			defer db.checkpointMu.Unlock()
			defer func() {
				if err != nil {
					db.poison(err)
				}
			}()
			if err := w.flush(last); err != nil {
				return err
			}
			w.ioMu.Lock()
			defer w.ioMu.Unlock()
			w.mu.Lock()
			defer w.mu.Unlock()
			if err := copyThrough(w.offset); err != nil {
				return err
			}
			if err := dest.Sync(); err != nil {
				return err
			}
			hook("bank-synced")
			if err := files.publish(a); err != nil {
				return err
			}
			hook("published")
			w.index.retain(cut, walBankHeaderSize-from)
			w.base, w.file = keep, dest
			w.offset, w.nextOffset = walBankHeaderSize+copied, walBankHeaderSize+copied
			return nil
		}()
		if err != nil {
			return err
		}
		// Once publication succeeds, all future record reads use the new bank.
		return files.reclaimInactive()
	}
}
