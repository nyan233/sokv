package sokv

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
)

func TestFreelistConcurrentReuse(t *testing.T) {
	var f pageFreelist
	for i := range 64 {
		f.release([]uint64{uint64(i + 1)})
	}
	var active [65]atomic.Bool
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 1000 {
				id, ok := f.take()
				if !ok || id == 0 || id > 64 || !active[id].CompareAndSwap(false, true) {
					t.Error("missing or concurrently allocated page", id)
					return
				}
				active[id].Store(false)
				f.release([]uint64{id})
			}
		}()
	}
	wg.Wait()
	pages := f.snapshot()
	slices.Sort(pages)
	if len(pages) != 64 {
		t.Fatal("lost free pages")
	}
	for i, id := range pages {
		if id != uint64(i+1) {
			t.Fatal("duplicate free page", id)
		}
	}
}

// Extend only the logical high-water mark. These free tail pages need not have
// physical contents; initialization on reuse logs a new complete page image.
func seedFreePages(db *DB, n int) []uint64 {
	first := db.tree.next.Load()
	pages := make([]uint64, n)
	for i := range pages {
		pages[i] = first + uint64(i)
	}
	rng := rand.New(rand.NewPCG(31, 17))
	rng.Shuffle(n, func(i, j int) { pages[i], pages[j] = pages[j], pages[i] })
	db.tree.next.Store(first + uint64(n))
	db.tree.pageFreelist.release(pages)
	return pages
}

func lastCheckpoint(t testing.TB, db *DB) (checkpoint, uint64) {
	t.Helper()
	records := db.wal.metadata()
	for i := len(records) - 1; i >= 0; i-- {
		if records[i].Kind != logCheckpoint {
			continue
		}
		r, err := db.wal.record(records[i].LSN)
		must(t, err)
		var c checkpoint
		must(t, json.Unmarshal(r.Data, &c))
		return c, r.LSN
	}
	t.Fatal("no checkpoint")
	return checkpoint{}, 0
}

func checkpointRecordCount(db *DB) uint64 {
	return 1 + uint64((db.tree.pageFreelist.count()+freelistChunkPages-1)/freelistChunkPages)
}

func TestFreelistCheckpointChunksAndReuse(t *testing.T) {
	c := testConfig(artifactDir(t))
	db := openTest(t, c)
	w := beginTest(t, db, false)
	putTest(t, w, []byte("keep"), []byte("original"))
	must(t, w.Commit())
	pages := seedFreePages(db, 2*freelistChunkPages+17)
	next := db.tree.next.Load()
	must(t, db.pool.flush())
	keep, err := db.vacuumCheckpoint()
	must(t, err)
	snapshot, lsn := lastCheckpoint(t, db)
	if len(snapshot.FreePages) != 0 || snapshot.Freelist == nil || snapshot.Freelist.Count != uint64(len(pages)) {
		t.Fatal("freelist still inlined in JSON checkpoint")
	}
	if keep != snapshot.Freelist.First || keep >= lsn {
		t.Fatal("retention lost binary chunks")
	}
	must(t, db.rotateOnline(keep, func(string) {}))
	if db.Stats().LogRecords != 4 {
		t.Fatalf("want three freelist chunks and checkpoint: %+v", db.Stats())
	}
	restored, err := db.wal.checkpointFreePages(snapshot, lsn)
	must(t, err)
	if !slices.Equal(restored, pages) {
		t.Fatal("rotation changed freelist order or contents")
	}
	must(t, db.Close())
	db = openTest(t, c)
	defer func() { must(t, db.Close()) }()
	if !slices.Equal(db.tree.pageFreelist.snapshot(), pages) || db.Stats().CacheMisses > 4 {
		t.Fatal("clean reopen scanned data or lost the freelist")
	}
	w = beginTest(t, db, false)
	value := bytes.Repeat([]byte("v"), 3*PageSize)
	putTest(t, w, []byte("new"), value)
	must(t, w.Commit())
	if db.tree.next.Load() != next || db.tree.pageFreelist.count() >= len(pages) {
		t.Fatal("write extended high-water mark instead of reusing pages")
	}
	head, err := db.tree.head([]byte("new"))
	must(t, err)
	if head>>versionSlotBits != pages[len(pages)-1] {
		t.Fatal("allocation did not pop the most recently returned page")
	}
	r := beginTest(t, db, true)
	getTest(t, r, []byte("keep"), []byte("original"))
	getTest(t, r, []byte("new"), value)
	must(t, r.Close())
}

func TestFreelistRejectsDamagedCheckpointChain(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	defer func() { must(t, db.Close()) }()
	f := pageFreelist{free: []uint64{7, 3, 9}}
	valid, err := f.checkpoint(db.wal)
	must(t, err)
	for _, tc := range []struct {
		name string
		edit func(*freelistCheckpoint)
	}{
		{"empty-with-records", func(c *freelistCheckpoint) { c.Count = 0 }},
		{"wrong-size", func(c *freelistCheckpoint) { c.Count++ }},
		{"outside-address-space", func(c *freelistCheckpoint) { c.Count = 100 }},
		{"missing-first", func(c *freelistCheckpoint) { c.First = 0 }},
		{"future-last", func(c *freelistCheckpoint) { c.Last += 100 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			broken := *valid
			tc.edit(&broken)
			_, err := db.wal.checkpointFreePages(checkpoint{NextPage: 100, Freelist: &broken}, valid.Last+1)
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("accepted damaged chain: %v", err)
			}
		})
	}
	for _, kind := range []uint8{logEnd, logFreelist} {
		lsn, err := db.wal.add(logRecord{Kind: kind, Prev: valid.Last, Data: encodeFreePages([]uint64{2})})
		must(t, err)
		broken := &freelistCheckpoint{First: lsn, Last: lsn, Count: 1}
		_, err = db.wal.checkpointFreePages(checkpoint{NextPage: 100, Freelist: broken}, lsn+1)
		if !errors.Is(err, ErrCorrupt) {
			t.Fatal("accepted wrong record kind or extra chain link", err)
		}
	}
}

func TestFreelistCrashRecovery(t *testing.T) {
	const marker = "SOKV_FREELIST_CRASH_DIR"
	if dir := os.Getenv(marker); dir != "" {
		db := openTest(t, testConfig(dir))
		w := beginTest(t, db, false)
		putTest(t, w, []byte("keep"), []byte("original"))
		must(t, w.Commit())
		seedFreePages(db, freelistChunkPages+17)
		must(t, db.pool.flush())
		phase := os.Getenv("SOKV_FREELIST_CRASH_PHASE")
		if phase == "legacy" {
			c := checkpoint{NextTx: db.nextTx, Clock: db.clock, NextPage: db.tree.next.Load(), Transactions: maps.Clone(db.states), FreePages: db.tree.pageFreelist.snapshot()}
			data, err := json.Marshal(c)
			must(t, err)
			lsn, err := db.wal.add(logRecord{Kind: logCheckpoint, Data: data})
			must(t, err)
			must(t, db.wal.flush(lsn))
			os.Exit(79)
		}
		keep, err := db.vacuumCheckpoint()
		must(t, err)
		must(t, db.rotateOnline(keep, func(string) {}))
		switch phase {
		case "chunks":
			// Only the first chunk of a replacement snapshot reaches disk; no
			// checkpoint references it, so the previous snapshot remains valid.
			lsn, err := db.wal.add(logRecord{Kind: logFreelist, Data: encodeFreePages(db.tree.free[:freelistChunkPages])})
			must(t, err)
			must(t, db.wal.flush(lsn))
		case "checkpoint":
			must(t, db.Checkpoint())
		case "bank-synced", "published":
			db.restartHook = func(got string) {
				if got == phase {
					os.Exit(79)
				}
			}
			must(t, db.Close())
			t.Fatal("bank publication boundary not reached")
		case "reused", "loser", "reclaim":
			w := beginTest(t, db, false)
			putTest(t, w, []byte("new"), bytes.Repeat([]byte("n"), 2*PageSize))
			if phase != "loser" {
				must(t, w.Commit())
			}
			must(t, db.pool.flush())
			if phase == "reclaim" {
				w = beginTest(t, db, false)
				_, _, err := w.Delete([]byte("new"))
				must(t, err)
				must(t, w.Commit())
				db.vacuumHook = func(got string) {
					if got == "reclaim-synced" {
						os.Exit(79)
					}
				}
				_, err = db.Vacuum()
				must(t, err)
				t.Fatal("reclamation boundary not reached")
			}
		default:
			t.Fatal("unknown crash phase")
		}
		os.Exit(79)
	}
	for _, phase := range []string{"legacy", "chunks", "checkpoint", "bank-synced", "published", "reused", "loser", "reclaim"} {
		t.Run(phase, func(t *testing.T) {
			c := testConfig(artifactDir(t))
			cmd := exec.Command(os.Args[0], "-test.run=^TestFreelistCrashRecovery$")
			cmd.Env = append(os.Environ(), marker+"="+c.RootDir, "SOKV_FREELIST_CRASH_PHASE="+phase)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 79 {
				t.Fatalf("crash helper: %v\n%s", err, out)
			}
			for round := range 2 {
				db := openTest(t, c)
				r := beginTest(t, db, true)
				getTest(t, r, []byte("keep"), []byte("original"))
				value, found, err := r.Get([]byte("new"))
				must(t, err)
				if found != (phase == "reused") || (found && !bytes.Equal(value, bytes.Repeat([]byte("n"), 2*PageSize))) {
					t.Fatal("committed data lost or loser/delete resurrected")
				}
				must(t, r.Close())
				next := db.tree.next.Load()
				w := beginTest(t, db, false)
				putTest(t, w, []byte(fmt.Sprintf("reuse-%d", round)), bytes.Repeat([]byte("r"), 3*PageSize))
				must(t, w.Commit())
				if db.tree.next.Load() != next {
					t.Fatal("recovery lost reusable pages")
				}
				must(t, db.Close())
			}
		})
	}
}

var freelistEncodingResult []byte

func BenchmarkFreelistEncoding(b *testing.B) {
	for _, count := range []int{1024, 1_000_000} {
		pages := make([]uint64, count)
		rng := rand.New(rand.NewPCG(31, 17))
		for i := range pages {
			pages[i] = 26_214_400 - uint64(i)
		}
		rng.Shuffle(count, func(i, j int) { pages[i], pages[j] = pages[j], pages[i] })
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			for _, format := range []string{"json", "binary"} {
				b.Run(format, func(b *testing.B) {
					b.ReportAllocs()
					for range b.N {
						if format == "json" {
							var err error
							freelistEncodingResult, err = json.Marshal(pages)
							must(b, err)
						} else {
							freelistEncodingResult = encodeFreePages(pages)
						}
					}
				})
			}
		})
	}
}
