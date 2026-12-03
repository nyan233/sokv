package sokv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/nyan233/sokv/internal/directio"
)

const walBankHeaderSize = directio.Alignment

var controlMagic = []byte("SOKVCT07")
var bankMagic = []byte("SOKVBK07")
var ErrFormat = errors.New("sokv: unsupported database format; create a new database")

type walAnchor struct {
	Generation, Base uint64
	Bank             uint64
	Checkpoint       uint64 // this record must survive; a torn tail cannot erase it
}
type walFiles struct {
	control *directio.File
	banks   [2]*directio.File
	anchor  walAnchor // protected by the DB maintenance barrier
}

func storageHeader(magic []byte, a walAnchor) []byte {
	b := directio.Aligned(directio.Alignment)
	copy(b, magic)
	binary.LittleEndian.PutUint64(b[16:], a.Generation)
	binary.LittleEndian.PutUint64(b[24:], a.Base)
	binary.LittleEndian.PutUint64(b[32:], a.Bank)
	binary.LittleEndian.PutUint64(b[40:], a.Checkpoint)
	binary.LittleEndian.PutUint32(b[8:], crc32.Checksum(b[12:], checksumTable))
	return b
}
func readStorageHeader(b, magic []byte) (walAnchor, error) {
	if len(b) != directio.Alignment || !bytes.Equal(b[:8], magic) || binary.LittleEndian.Uint32(b[8:]) != crc32.Checksum(b[12:], checksumTable) {
		return walAnchor{}, ErrCorrupt
	}
	a := walAnchor{Generation: binary.LittleEndian.Uint64(b[16:]), Base: binary.LittleEndian.Uint64(b[24:]), Bank: binary.LittleEndian.Uint64(b[32:]), Checkpoint: binary.LittleEndian.Uint64(b[40:])}
	if a.Generation == 0 || a.Base == 0 || a.Bank > 1 {
		return walAnchor{}, ErrCorrupt
	}
	if (a.Generation == 1 && (a.Base != 1 || a.Checkpoint != 0)) || (a.Generation > 1 && a.Checkpoint < a.Base) {
		return walAnchor{}, ErrCorrupt
	}
	return a, nil
}
func writeAligned(f *directio.File, b []byte, off int64) error {
	n, e := f.WriteAt(b, off).Wait()
	if e != nil {
		return e
	}
	if n != len(b) {
		return io.ErrShortWrite
	}
	return nil
}

func openWALFiles(engine *directio.Engine, path string, emptyData bool) (*walFiles, error) {
	s := new(walFiles)
	var err error
	s.control, err = engine.Open(path + ".control")
	if err != nil {
		return nil, err
	}
	fail := func(e error) (*walFiles, error) { return nil, errors.Join(e, s.close()) }
	for i, suffix := range []string{".wal", ".wal.alt"} {
		s.banks[i], err = engine.Open(path + suffix)
		if err != nil {
			return fail(err)
		}
	}
	for slot := range 2 {
		b := directio.Aligned(directio.Alignment)
		n, e := s.control.ReadAt(b, int64(slot*directio.Alignment)).Wait()
		if e != nil {
			return fail(e)
		}
		if bytes.HasPrefix(b[:n], []byte("SOKVCT06")) {
			return fail(ErrFormat)
		}
		if n != len(b) {
			continue
		}
		a, e := readStorageHeader(b, controlMagic)
		if e == nil && a.Generation > s.anchor.Generation {
			s.anchor = a
		}
	}
	if s.anchor.Generation == 0 {
		// Bootstrap can be retried only before the first data/log record exists.
		n0, e := s.banks[0].Size()
		if e != nil {
			return fail(e)
		}
		n1, e := s.banks[1].Size()
		if e != nil {
			return fail(e)
		}
		if !emptyData || n0 > walBankHeaderSize || n1 != 0 {
			return fail(fmt.Errorf("%w: missing WAL control record", ErrFormat))
		}
		if n0 != 0 {
			b := directio.Aligned(walBankHeaderSize)
			n, err := s.banks[0].ReadAt(b, 0).Wait()
			if err != nil {
				return fail(err)
			}
			if bytes.HasPrefix(b[:n], []byte("SOKVBK06")) {
				return fail(ErrFormat)
			}
		}
		a := walAnchor{Generation: 1, Base: 1, Bank: 0}
		if err = writeAligned(s.banks[0], storageHeader(bankMagic, a), 0); err != nil {
			return fail(err)
		}
		if err = s.banks[0].Sync(); err != nil {
			return fail(err)
		}
		if err = s.publish(a); err != nil {
			return fail(err)
		}
	}
	b := directio.Aligned(directio.Alignment)
	n, e := s.banks[s.anchor.Bank].ReadAt(b, 0).Wait()
	if e != nil {
		return fail(e)
	}
	if n != len(b) {
		return fail(ErrCorrupt)
	}
	a, e := readStorageHeader(b, bankMagic)
	if e != nil || a != s.anchor {
		return fail(fmt.Errorf("%w: WAL bank does not match control generation", ErrCorrupt))
	}
	return s, nil
}
func (s *walFiles) publish(a walAnchor) error {
	slot := (a.Generation - 1) % 2
	if err := writeAligned(s.control, storageHeader(controlMagic, a), int64(slot)*directio.Alignment); err != nil {
		return err
	}
	if err := s.control.Sync(); err != nil {
		return err
	}
	s.anchor = a
	return nil
}
func (s *walFiles) reclaimInactive() error {
	// The durable control record already selects the other bank. This is only
	// space reclamation: a crash may leave the old length/content, which recovery
	// ignores. Reuse truncates again and durably writes the new bank before publish.
	return s.banks[1-s.anchor.Bank].Truncate(0)
}
func (s *walFiles) close() error {
	var errs []error
	for _, f := range []*directio.File{s.banks[0], s.banks[1], s.control} {
		if f != nil {
			errs = append(errs, f.Close())
		}
	}
	return errors.Join(errs...)
}
