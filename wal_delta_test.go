package sokv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/nyan233/sokv/internal/directio"
)

func deltaRecord(t testing.TB, old, next *diskPage, r logRecord, operation []byte) logRecord {
	t.Helper()
	b, err := encodePage(next)
	must(t, err)
	r.Page, r.LSN = next.id, next.lsn
	r.Data = encodePageDelta(old.lsn, old.lsn, binary.LittleEndian.Uint32(b[8:]), operation)
	return r
}

func TestPageDeltaOperationsAndCorruption(t *testing.T) {
	old := &diskPage{kind: pageLeaf, id: 7, lsn: 10, right: 9, high: []byte("z"), keys: [][]byte{[]byte("a"), []byte("c")}, refs: []uint64{21, 23}}
	for _, operation := range []string{"insert", "replace", "delete", "clr"} {
		t.Run(operation, func(t *testing.T) {
			next := clonePage(old)
			next.lsn = 12
			r := logRecord{Kind: logUpdate, Delta: deltaLeafHead, Key: []byte("a"), Before: 21, After: 30, Prev: 8}
			switch operation {
			case "insert":
				r.Key, r.Before = []byte("b"), 0
				next.keys = slices.Insert(next.keys, 1, r.Key)
				next.refs = slices.Insert(next.refs, 1, r.After)
			case "replace", "clr":
				next.refs[0] = r.After
				if operation == "clr" {
					r.Kind, r.UndoNext = logCLR, 5
				}
			case "delete":
				r.After = 0
				next.keys, next.refs = next.keys[1:], next.refs[1:]
			}
			r = deltaRecord(t, old, next, r, nil)
			decoded, err := decodeRecord(encodeRecord(r))
			must(t, err)
			_, image, err := applyPageDelta(old, decoded)
			must(t, err)
			want, err := encodePage(next)
			must(t, err)
			if !bytes.Equal(image, want) || decoded.UndoNext != r.UndoNext || decoded.Prev != r.Prev {
				t.Fatal("delta changed page structure or undo chain")
			}
			for _, bad := range []string{"base", "previous", "crc", "kind", "before", "reserved", "short"} {
				t.Run(bad, func(t *testing.T) {
					broken := r
					broken.Data = bytes.Clone(r.Data)
					switch bad {
					case "base":
						clear(broken.Data[:8])
					case "previous":
						binary.LittleEndian.PutUint64(broken.Data[8:], 11)
					case "crc":
						broken.Data[16] ^= 1
					case "kind":
						broken.Delta = 255
					case "before":
						broken.Before++
					case "reserved":
						broken.Data[20] = 1
					case "short":
						broken.Data = broken.Data[:8]
					}
					if _, _, err := applyPageDelta(old, broken); !errors.Is(err, ErrCorrupt) {
						t.Fatalf("accepted invalid %s: %v", bad, err)
					}
					if bad == "base" || bad == "kind" || bad == "reserved" || bad == "short" {
						if _, err := decodeRecord(encodeRecord(broken)); !errors.Is(err, ErrCorrupt) {
							t.Fatalf("record codec accepted invalid %s: %v", bad, err)
						}
					}
				})
			}
		})
	}
	for _, reuse := range []bool{false, true} {
		t.Run(fmt.Sprintf("slot-reuse=%t", reuse), func(t *testing.T) {
			slots := [][]byte{bytes.Repeat([]byte{1}, 32)}
			if reuse {
				slots = append(slots, nil, bytes.Repeat([]byte{2}, 32))
			}
			old := &diskPage{kind: pageVersions, id: 3, lsn: 10, level: 5, payload: packVersions(slots)}
			record := bytes.Repeat([]byte{3}, 32+smallVersionLimit)
			if reuse {
				slots[1] = record
			} else {
				slots = append(slots, record)
			}
			next := clonePage(old)
			next.lsn, next.payload = 12, packVersions(slots)
			op := binary.LittleEndian.AppendUint16(nil, 1)
			op = append(op, record...)
			r := deltaRecord(t, old, next, logRecord{Kind: logSystem, Delta: deltaVersionSlot}, op)
			decoded, err := decodeRecord(encodeRecord(r))
			must(t, err)
			_, image, err := applyPageDelta(old, decoded)
			must(t, err)
			want, err := encodePage(next)
			must(t, err)
			if !bytes.Equal(image, want) {
				t.Fatal("slot delta failed to preserve existing records and owner")
			}
			for _, slot := range []uint16{0, 4, 255} {
				binary.LittleEndian.PutUint16(r.Data[deltaHeaderSize:], slot)
				if _, _, err := applyPageDelta(old, r); !errors.Is(err, ErrCorrupt) {
					t.Fatalf("accepted occupied/out-of-range slot %d: %v", slot, err)
				}
			}
		})
	}
}

func TestDeltaDirtyEpochAndConcurrentFlush(t *testing.T) {
	c := testConfig(artifactDir(t))
	c.BufferPoolPages = 2048
	db := openTest(t, c)
	defer func() { must(t, db.Close()) }()
	tx := beginTest(t, db, false)
	defer func() { must(t, tx.Rollback()) }()
	putTest(t, tx, []byte("key"), []byte("one"))
	base := tx.last
	putTest(t, tx, []byte("key"), []byte("two"))
	r, err := db.wal.record(tx.last)
	must(t, err)
	anchor, _, err := readPageDelta(r)
	must(t, err)
	if anchor != base || db.pool.dirtyTable()[r.Page] != base {
		t.Fatal("dirty update did not retain its first full image")
	}
	baseRecord, err := db.wal.record(base)
	must(t, err)
	if baseRecord.Delta != 0 || len(baseRecord.Data) != PageSize {
		t.Fatal("clean-to-dirty update was not a full image")
	}

	// Pause an earlier WAL builder. Flush captures the page then waits for that
	// gap; a later update runs while the captured data write is outstanding.
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	appended := make(chan error, 1)
	go func() {
		_, err := db.wal.append(logHeaderSize, func(uint64) (logRecord, error) {
			close(entered)
			<-release
			return logRecord{Kind: logEnd}, nil
		})
		appended <- err
	}()
	awaitWAL(t, entered)
	putTest(t, tx, []byte("key"), []byte("three"))
	captured := tx.last
	flushed := make(chan error, 1)
	go func() { flushed <- db.pool.flush() }()
	awaitWALState(t, db.wal, func() bool { return db.wal.forceThrough >= captured })
	putTest(t, tx, []byte("key"), []byte("four"))
	unblock()
	must(t, awaitWAL(t, appended))
	must(t, awaitWAL(t, flushed))
	if db.pool.dirtyTable()[r.Page] != base {
		t.Fatal("in-flight writeback discarded the base of a concurrent update")
	}
	must(t, db.pool.flush())
	if _, dirty := db.pool.dirtyTable()[r.Page]; dirty {
		t.Fatal("unchanged durable writeback did not clean the page")
	}
	putTest(t, tx, []byte("key"), []byte("five"))
	r, err = db.wal.record(tx.last)
	must(t, err)
	if r.Delta != 0 || db.pool.dirtyTable()[r.Page] != r.LSN {
		t.Fatal("new dirty epoch reused an earlier base")
	}
	versionImages, slotDeltas := 0, 0
	for _, r := range walRecords(t, db.wal) {
		if r.Delta == deltaVersionSlot {
			slotDeltas++
		} else if pageLog(r) && binary.LittleEndian.Uint16(r.Data[16:]) == pageVersions {
			versionImages++
		}
	}
	if versionImages != 2 || slotDeltas != 3 {
		t.Fatalf("version dirty epochs: full=%d delta=%d", versionImages, slotDeltas)
	}
}

// Fixtures keep the real WAL packing and control protocol; data images can be
// missing, torn, or at arbitrary durable LSNs. Files are retained for inspection.
func writeDeltaFixture(t testing.TB, c Config, records []logRecord, pages map[uint64][]byte) {
	t.Helper()
	engine := fixtureIOEngine(t)
	files, err := openWALFiles(engine, filepath.Join(c.RootDir, c.Name), true)
	must(t, err)
	w, err := openWAL(files.banks[0], files.anchor, 0)
	must(t, err)
	for _, r := range records {
		lsn, err := w.add(r)
		must(t, err)
		if lsn != r.LSN {
			t.Fatal("fixture LSN changed")
		}
	}
	must(t, w.close())
	must(t, files.close())
	f, err := engine.Open(filepath.Join(c.RootDir, c.Name+".data"))
	must(t, err)
	for id, image := range pages {
		b := directio.Aligned(PageSize)
		copy(b, image)
		must(t, writeAligned(f, b, int64(id)*PageSize))
	}
	must(t, f.Sync())
	must(t, f.Close())
}

func TestDeltaRecoveryTornPagesCheckpointAndCLR(t *testing.T) {
	c := testConfig(artifactDir(t))
	c.BufferPoolPages = 2048
	db := openTest(t, c)
	seed := beginTest(t, db, false)
	for i := range 400 {
		putTest(t, seed, longKey(i), bytes.Repeat([]byte{byte(i)}, 100))
	}
	must(t, seed.Commit())
	loser := beginTest(t, db, false)
	for i := range 12 {
		putTest(t, loser, longKey(i), []byte("loser"))
	}
	putTest(t, loser, []byte("new"), []byte("loser"))
	must(t, db.Checkpoint())
	// Two durable CLRs, with another crash before completing rollback. The
	// second CLR is a delta and must be redone without undoing it a second time.
	undo, last := loser.last, loser.last
	for range 2 {
		r, err := db.wal.record(undo)
		must(t, err)
		last, _, err = db.tree.change(r.Key, r.Before, logRecord{Kind: logCLR, Tx: loser.id, Prev: last, UndoNext: r.Prev})
		must(t, err)
		undo = r.Prev
	}
	must(t, db.wal.flush(last))
	records := walRecords(t, db.wal)
	dirty := db.pool.dirtyTable()
	must(t, loser.Rollback())
	must(t, db.Close())
	for _, mode := range []string{"missing", "torn", "intermediate"} {
		t.Run(mode, func(t *testing.T) {
			c := testConfig(artifactDir(t))
			c.BufferPoolPages = 16 // redo must flush/evict intermediate images
			images := make(map[uint64][]byte)
			for _, r := range records {
				if !pageLog(r) {
					continue
				}
				_, isDirty := dirty[r.Page]
				if !isDirty || mode == "intermediate" {
					if r.Delta == 0 {
						images[r.Page] = bytes.Clone(r.Data)
					}
				} else if mode == "torn" && r.Delta == 0 {
					images[r.Page] = bytes.Clone(r.Data)
					images[r.Page][PageSize/2] ^= 1
				}
			}
			writeDeltaFixture(t, c, records, images)
			for reopen := range 2 {
				db := openTest(t, c)
				reader := beginTest(t, db, true)
				for i := range 400 {
					getTest(t, reader, longKey(i), bytes.Repeat([]byte{byte(i)}, 100))
				}
				_, found, err := reader.Get([]byte("new"))
				must(t, err)
				if found {
					t.Fatal("uncommitted insertion survived recovery")
				}
				must(t, reader.Close())
				clrs, deltaCLRs := 0, 0
				for _, r := range walRecords(t, db.wal) {
					if r.Kind == logCLR {
						clrs++
						if r.Delta != 0 {
							deltaCLRs++
						}
					}
				}
				if reopen == 0 && (clrs != 13 || deltaCLRs == 0) {
					t.Fatalf("CLR count=%d delta=%d", clrs, deltaCLRs)
				}
				if reopen == 1 && clrs != 0 {
					t.Fatal("clean restart repeated undo after retiring the CLR history")
				}
				must(t, db.Close())
			}
		})
	}
}

func TestDeltaRetentionCrashHelper(t *testing.T) {
	dir := os.Getenv("SOKV_DELTA_DIR")
	if dir == "" {
		return
	}
	db := openTest(t, testConfig(dir))
	// Establish a reclaimable prefix before the new dirty epoch.
	seed := beginTest(t, db, false)
	putTest(t, seed, []byte("key"), []byte("old"))
	must(t, seed.Commit())
	must(t, db.pool.flush())
	must(t, db.Checkpoint())
	tx := beginTest(t, db, false)
	putTest(t, tx, []byte("key"), []byte("first"))
	base := tx.last
	putTest(t, tx, []byte("key"), []byte("new"))
	must(t, tx.Commit())
	keep, err := db.vacuumCheckpoint() // fuzzy: do not preflush the dirty pages
	must(t, err)
	if keep > base {
		t.Fatal("checkpoint discarded a needed full-image base")
	}
	must(t, db.rotateOnline(keep, func(string) {}))
	if db.wal.base <= 1 {
		t.Fatal("fixture did not recycle its prefix")
	}
	for page, anchor := range db.pool.dirtyTable() {
		must(t, validatePageBase(db.wal.metadata(), page, anchor))
		// Crash during data writeback: both the leaf and packed-version pages
		// may be torn after the checkpoint/bank publication has become durable.
		must(t, writeAligned(db.pool.file, directio.Aligned(PageSize), int64(page)*PageSize))
	}
	must(t, db.pool.file.Sync())
	os.Exit(27)
}

func TestDeltaRetentionAndTornWriteAfterRotation(t *testing.T) {
	c := testConfig(artifactDir(t))
	cmd := exec.Command(os.Args[0], "-test.run=^TestDeltaRetentionCrashHelper$")
	cmd.Env = append(os.Environ(), "SOKV_DELTA_DIR="+c.RootDir)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 27 {
		t.Fatalf("crash helper: %v\n%s", err, out)
	}
	db := openTest(t, c)
	reader := beginTest(t, db, true)
	getTest(t, reader, []byte("key"), []byte("new"))
	must(t, reader.Close())
	oldBase := db.Stats().FirstLSN
	_, err = db.Vacuum()
	must(t, err)
	if db.Stats().FirstLSN <= oldBase {
		t.Fatal("durable clean pages still pin the old base")
	}
	must(t, db.Close())
	db = openTest(t, c)
	reader = beginTest(t, db, true)
	getTest(t, reader, []byte("key"), []byte("new"))
	must(t, reader.Close())
	must(t, db.Close())
}

func TestDeltaRecoveryRejectsMissingBase(t *testing.T) {
	c := testConfig(artifactDir(t))
	db := openTest(t, c)
	tx := beginTest(t, db, false)
	putTest(t, tx, []byte("key"), []byte("first"))
	base := tx.last
	putTest(t, tx, []byte("key"), []byte("second"))
	must(t, tx.Commit())
	must(t, db.Checkpoint())
	records := walRecords(t, db.wal)
	must(t, db.Close())
	for _, kind := range []string{"non-page", "wrong-page", "delta"} {
		t.Run(kind, func(t *testing.T) {
			broken := slices.Clone(records)
			r := &broken[base-1]
			switch kind {
			case "non-page":
				r.Kind = logEnd
			case "wrong-page":
				r.Page++
			case "delta":
				r.Delta = deltaLeafHead
				r.Data = encodePageDelta(1, 1, 0, nil)
			}
			c := testConfig(artifactDir(t))
			// Metadata is clean at the checkpoint and need not be in its DPT.
			writeDeltaFixture(t, c, broken, map[uint64][]byte{0: records[1].Data})
			if db, err := Open(c); !errors.Is(err, ErrCorrupt) {
				if db != nil {
					must(t, db.Close())
				}
				t.Fatalf("accepted invalid recovery base: %v", err)
			}
		})
	}
}

func TestDeltaRedoRestoresBaseAfterIntermediateFlush(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	defer func() { must(t, db.Close()) }()
	tx := beginTest(t, db, false)
	putTest(t, tx, []byte("key"), []byte("first"))
	base, err := db.wal.record(tx.last)
	must(t, err)
	putTest(t, tx, []byte("key"), []byte("second"))
	delta, err := db.wal.record(tx.last)
	must(t, err)
	must(t, tx.Commit())
	must(t, db.pool.flush())
	// Model recovery having flushed the base before it reaches the next delta.
	f, err := db.pool.pin(base.Page, false)
	must(t, err)
	old, err := decodePage(base.Data, base.Page)
	must(t, err)
	f.mu.Lock()
	copy(f.data, base.Data)
	f.decoded.Store(old)
	f.mu.Unlock()
	db.pool.unpin(f)
	metadata := db.wal.metadata()
	must(t, db.pool.redoPage(delta, metadata))
	if db.pool.dirtyTable()[delta.Page] != base.LSN {
		t.Fatal("redo used a delta LSN as its dirty-page recovery base")
	}
	must(t, db.pool.redoPage(delta, metadata))
	must(t, db.pool.flush())
	must(t, db.pool.redoPage(delta, metadata))
	if _, dirty := db.pool.dirtyTable()[delta.Page]; dirty {
		t.Fatal("repeated redo dirtied a page already at the target LSN")
	}
}

func TestDeltaRejectsV05Format(t *testing.T) {
	c := testConfig(artifactDir(t))
	db := openTest(t, c)
	anchor := db.walFiles.anchor
	must(t, db.Close())
	f, err := directio.Open(filepath.Join(c.RootDir, "db.control"), 8)
	must(t, err)
	must(t, writeAligned(f, storageHeader([]byte("SOKVCT05"), anchor), 0))
	must(t, writeAligned(f, storageHeader([]byte("SOKVCT05"), anchor), directio.Alignment))
	must(t, f.Sync())
	must(t, f.Close())
	if db, err := Open(c); !errors.Is(err, ErrFormat) {
		if db != nil {
			must(t, db.Close())
		}
		t.Fatalf("v05 format was not explicitly rejected: %v", err)
	}
}
