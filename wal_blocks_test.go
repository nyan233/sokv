package sokv

import (
	"bytes"
	"encoding/binary"
	"math/rand/v2"
	"path/filepath"
	"testing"

	"github.com/nyan233/sokv/internal/directio"
)

func TestPackedWALRandomAccessAndTornSuccessor(t *testing.T) {
	path := filepath.Join(artifactDir(t), "packed.wal")
	f, err := directio.Open(path, 8)
	must(t, err)
	anchor := walAnchor{Base: 1, Generation: 1}
	must(t, writeAligned(f, storageHeader(bankMagic, anchor), 0))
	block := logBlock{first: 1, count: 40}
	for i := range 40 {
		r := logRecord{Kind: logUpdate, LSN: uint64(i + 1), Tx: 7, Key: bytes.Repeat([]byte{byte(i)}, 173), Data: []byte{byte(i + 1)}}
		block.data = append(block.data, encodeRecord(r)...)
	}
	encoded := directio.Aligned(block.size())
	block.encode(encoded)
	records, positions, err := decodeLogBlock(encoded)
	must(t, err)
	if len(records) != 40 || positions[16] <= directio.Alignment || len(encoded) >= 40*directio.Alignment {
		t.Fatal("logical records were not packed across aligned boundaries")
	}
	must(t, writeAligned(f, encoded, walBankHeaderSize))
	must(t, f.Sync())
	// A subsequent force uses a new block. Damage its payload as a torn append;
	// recovery must retain every earlier acknowledged record in the first block.
	tail := make([]byte, 2*directio.Alignment)
	rng := rand.New(rand.NewPCG(5, 19))
	for i := 0; i < len(tail); i += 8 {
		binary.LittleEndian.PutUint64(tail[i:], rng.Uint64())
	}
	torn := encodeLog(logRecord{Kind: logCommit, LSN: 41, Tx: 7, Data: tail})
	if len(torn) <= directio.Alignment {
		t.Fatal("torn tail must exceed the replacement append")
	}
	torn[logBlockHeaderSize+32] ^= 1
	must(t, writeAligned(f, torn, walBankHeaderSize+int64(len(encoded))))
	must(t, f.Sync())
	must(t, f.Close())
	f, err = directio.Open(path, 8)
	must(t, err)
	w, err := openWAL(f, anchor, 0)
	must(t, err)
	if w.last != 40 {
		t.Fatalf("recovered through LSN %d, want 40", w.last)
	}
	for i := range 40 {
		r, e := w.record(uint64(i + 1))
		must(t, e)
		if !bytes.Equal(r.Key, bytes.Repeat([]byte{byte(i)}, 173)) || !bytes.Equal(r.Data, []byte{byte(i + 1)}) {
			t.Fatalf("incorrect random-access record %d", i+1)
		}
	}
	lsn, err := w.add(logRecord{Kind: logAbort, Tx: 7})
	must(t, err)
	must(t, w.flush(lsn))
	preserved := directio.Aligned(len(encoded))
	_, err = f.ReadAt(preserved, walBankHeaderSize).Wait()
	must(t, err)
	if !bytes.Equal(preserved, encoded) {
		t.Fatal("append rewrote a previously durable block")
	}
	must(t, w.close())
	// The replacement is shorter than the discarded tail. Reopen must use its
	// new file length and record, without finding stale blocks from the old tail.
	f, err = directio.Open(path, 8)
	must(t, err)
	w, err = openWAL(f, anchor, 0)
	must(t, err)
	if w.last != lsn {
		t.Fatalf("recovered replacement LSN %d, want %d", w.last, lsn)
	}
	r, err := w.record(lsn)
	must(t, err)
	if r.Kind != logAbort || r.Tx != 7 {
		t.Fatalf("recovered stale tail instead of replacement: %+v", r)
	}
	size, err := f.Size()
	must(t, err)
	if want := int64(walBankHeaderSize + len(encoded) + directio.Alignment); size != want {
		t.Fatalf("replacement file size %d, want %d", size, want)
	}
	must(t, w.close())
}

func TestWALRetentionRoundsToPackedBlock(t *testing.T) {
	c := testConfig(artifactDir(t))
	db := openTest(t, c)
	// Stop only the writer goroutine while preparing a deterministic packed
	// block; no transaction or cleaner is active. Restart it before any force.
	w := db.wal
	close(w.stop)
	<-w.done
	w.stop, w.done = make(chan struct{}), make(chan struct{})
	var first uint64
	for i := range 20 {
		lsn, err := w.add(logRecord{Kind: logEnd})
		must(t, err)
		if i == 0 {
			first = lsn
		}
	}
	go w.run()
	must(t, w.flush(first+19))
	must(t, db.Checkpoint())
	must(t, db.rotateOnline(first+7, func(string) {}))
	if db.Stats().FirstLSN != first {
		t.Fatalf("retention cut through a packed block: got %d want %d", db.Stats().FirstLSN, first)
	}
	for i := range 20 {
		r, err := w.record(first + uint64(i))
		must(t, err)
		if r.Kind != logEnd {
			t.Fatal("wrong record after bank rotation")
		}
	}
	must(t, db.Close())
	db = openTest(t, c)
	must(t, db.Close())
}

// An uncommitted large transaction must not deadlock at the log-buffer bound
// while holding page latches; pressure alone is sufficient to request a force.
func TestWALPressureForcesWithoutCommit(t *testing.T) {
	f, err := directio.Open(filepath.Join(artifactDir(t), "pressure.wal"), 8)
	must(t, err)
	anchor := walAnchor{Base: 1, Generation: 1}
	must(t, writeAligned(f, storageHeader(bankMagic, anchor), 0))
	w, err := openWAL(f, anchor, 0)
	must(t, err)
	data := make([]byte, 2*1024*1024)
	rng := rand.New(rand.NewPCG(3, 17))
	for i := 0; i < len(data); i += 8 {
		binary.LittleEndian.PutUint64(data[i:], rng.Uint64())
	}
	for range 5 {
		_, err = w.add(logRecord{Kind: logEnd, Data: data})
		must(t, err)
	}
	w.mu.Lock()
	durable, pending := w.durable, w.nextOffset-w.offset
	w.mu.Unlock()
	if durable == 0 || pending >= 8*1024*1024 {
		t.Fatalf("pressure did not drain bounded buffer: durable=%d pending=%d", durable, pending)
	}
	must(t, w.close())
}
