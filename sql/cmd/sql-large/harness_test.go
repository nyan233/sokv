package main

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func harnessDir(t *testing.T) string {
	t.Helper()
	path, err := os.MkdirTemp(os.Getenv("SOKV_LARGE_TEST_ROOT"), "harness-")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("retained artifact %s", path)
	return path
}

func harnessMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestLoadJournalRecoversTornCommit(t *testing.T) {
	path := filepath.Join(harnessDir(t), "fixture.load-journal")
	j, err := openJournal(path, true)
	harnessMust(t, err)
	layout := Layout{PayloadBytes: 4096, Seed: 7}
	harnessMust(t, j.write(journalRecord{Event: "fixture", Name: "fixture", Layout: &layout}))
	harnessMust(t, j.write(journalRecord{Event: "schema"}))
	b := batchIntent{Table: 3, First: 1, Count: 16}
	harnessMust(t, j.write(journalRecord{Event: "intent", Batch: &b}))
	_, err = j.file.WriteAt(journalMagic, j.offset)
	harnessMust(t, err)
	harnessMust(t, j.file.Close())

	j, err = openJournal(path, true)
	harnessMust(t, err)
	if j.pending == nil || *j.pending != b || j.fixture.Rows[b.Table] != 0 {
		t.Fatalf("incomplete commit did not leave a pending batch: %+v", j.pending)
	}
	harnessMust(t, j.write(journalRecord{Event: "commit"}))
	if id, err := j.allocateRunID(0); id != 1 || err != nil {
		t.Fatalf("allocate run: %d %v", id, err)
	}
	harnessMust(t, j.file.Close())

	j, err = openJournal(path, true)
	harnessMust(t, err)
	defer func() { harnessMust(t, j.file.Close()) }()
	if j.pending != nil || j.fixture.Rows[b.Table] != int64(b.Count) {
		t.Fatal("committed batch was not reconstructed")
	}
	if _, err := j.allocateRunID(1); err == nil {
		t.Fatal("reused a persistent request namespace")
	}
}

func TestBudgetIncludesEveryArtifactAndConcurrentReservations(t *testing.T) {
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skip("the benchmark filesystem budget supports macOS and Linux")
	}
	root := harnessDir(t)
	data := filepath.Join(root, "data")
	harnessMust(t, os.Mkdir(data, 0700))
	harnessMust(t, os.WriteFile(filepath.Join(data, "large.data"), make([]byte, 4096), 0600))
	harnessMust(t, os.WriteFile(filepath.Join(root, "progress.jsonl"), make([]byte, 4096), 0600))
	g := &budgetGuard{root: root, dir: data, name: "large", cap: hardCapBytes, shutdownReserve: 4096}
	usage, err := g.snapshot()
	harnessMust(t, err)
	if usage.DataBytes != 4096 || usage.LogicalBytes != 8192 || usage.TotalBytes < 8192 {
		t.Fatalf("artifact usage %+v", usage)
	}
	g.cap = usage.TotalBytes + 4*4096
	_, release, err := g.reserve(2 * 4096)
	harnessMust(t, err)
	if _, _, err := g.reserveCached(2 * 4096); !errors.Is(err, errBudget) {
		t.Fatalf("overlapping reservation should be refused, got %v", err)
	}
	release()
	_, release, err = g.reserve(2 * 4096)
	harnessMust(t, err)
	release()
}

func TestRequestLocalitiesAndSequenceNamespaces(t *testing.T) {
	var fixture Fixture
	for i := range fixture.Rows {
		fixture.Rows[i] = 10000
	}
	hot, uniform := runOptions{id: 1, locality: "hot"}, runOptions{id: 2, locality: "uniform"}
	hotRand, uniformRand := workerRNG(113, 0, false), workerRNG(113, 0, false)
	warmRand := workerRNG(113, 0, true)
	seen := make(map[uint64]bool)
	var hotHits, uniformHits int
	for i := uint64(1); i <= 10000; i++ {
		h := nextRequest(hotRand, fixture, hot, 0, i, false)
		u := nextRequest(uniformRand, fixture, uniform, 0, i, false)
		w := nextRequest(warmRand, fixture, hot, 0, i, true)
		for _, q := range []Request{h, u, w} {
			if q.Key < 1 || q.Key > fixture.Rows[q.Table] || seen[q.Sequence] {
				t.Fatalf("invalid request or reused sequence: %+v", q)
			}
			seen[q.Sequence] = true
		}
		if h.Key <= 100 {
			hotHits++
		}
		if u.Key <= 100 {
			uniformHits++
		}
	}
	if hotHits < 7800 || hotHits > 8300 || uniformHits < 70 || uniformHits > 140 {
		t.Fatalf("out-of-range hot/uniform low-prefix frequencies: %d/%d", hotHits, uniformHits)
	}
}
