package sokv

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"slices"
	"testing"
)

func TestBucketScanPageSnapshotAndPrivateWrites(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	defer db.Close()
	seed := beginTest(t, db, false)
	b, err := seed.CreateBucket([]byte("pages"))
	must(t, err)
	for i := range 20 {
		_, err = b.Put([]byte(fmt.Sprintf("%02d", i)), []byte{byte(i)})
		must(t, err)
	}
	must(t, seed.Commit())
	old := beginTest(t, db, true)
	defer old.Close()
	writer := beginTest(t, db, false)
	b = requireBucket(t, writer, "pages")
	for i := 0; i < 20; i += 2 {
		_, _, err = b.Delete([]byte(fmt.Sprintf("%02d", i)))
		must(t, err)
	}
	must(t, writer.Commit())
	for _, mode := range []ConcurrencyMode{Pessimistic, Optimistic} {
		tx, err := db.BeginWithOptions(context.Background(), TransactionOptions{Concurrency: mode})
		must(t, err)
		b = requireBucket(t, tx, "pages")
		for _, key := range []string{"00a", "04a", "12a", "zz"} {
			_, err = b.Put([]byte(key), []byte(key))
			must(t, err)
		}
		_, _, err = b.Delete([]byte("11"))
		must(t, err)
		for _, bounds := range [][2][]byte{{nil, nil}, {[]byte("04"), []byte("15")}} {
			want, err := b.Scan(bounds[0], bounds[1])
			must(t, err)
			for _, limit := range []int{1, 3, 100} {
				var got []KeyValue
				start := bounds[0]
				for pages := 0; ; pages++ {
					if pages > 100 {
						t.Fatal("scan did not advance")
					}
					rows, next, err := b.ScanPage(start, bounds[1], limit)
					must(t, err)
					if len(rows) > limit {
						t.Fatal("page exceeds limit")
					}
					got = append(got, rows...)
					if next == nil {
						break
					}
					if bytes.Compare(next, start) <= 0 {
						t.Fatal("non-advancing continuation")
					}
					start = next
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("mode=%v limit=%d got=%v want=%v", mode, limit, got, want)
				}
				reversed := slices.Clone(want)
				slices.Reverse(reversed)
				var backwards []KeyValue
				end := bounds[1]
				for pages := 0; ; pages++ {
					if pages > 100 {
						t.Fatal("reverse scan did not advance")
					}
					rows, next, err := b.ScanPageReverse(bounds[0], end, limit)
					must(t, err)
					if len(rows) > limit {
						t.Fatal("reverse page exceeds limit")
					}
					backwards = append(backwards, rows...)
					if next == nil {
						break
					}
					if end != nil && bytes.Compare(next, end) >= 0 {
						t.Fatal("non-descending continuation")
					}
					end = next
				}
				if !reflect.DeepEqual(backwards, reversed) {
					t.Fatalf("reverse mode=%v limit=%d got=%v want=%v", mode, limit, backwards, reversed)
				}
			}
		}
		must(t, tx.Rollback())
	}
	b = requireBucket(t, old, "pages")
	var total int
	var start []byte
	for {
		rows, next, err := b.ScanPage(start, nil, 2)
		must(t, err)
		total += len(rows)
		if next == nil {
			break
		}
		start = next
	}
	if total != 20 {
		t.Fatal(total)
	}
	if _, _, err = b.ScanPage(nil, nil, 0); err == nil {
		t.Fatal("accepted zero page size")
	}
}

func TestReverseScanAcrossLevelsAndConcurrentSplits(t *testing.T) {
	db := openTest(t, testConfig(artifactDir(t)))
	defer db.Close()
	originalRoot := db.tree.root.Load()
	key := func(i int) []byte { return fmt.Appendf(nil, "%06d/%0256d", i, i) }
	seed := beginTest(t, db, false)
	for i := range 1024 {
		_, err := seed.Put(key(i*2), []byte("old"))
		must(t, err)
	}
	must(t, seed.Commit())
	p, err := db.tree.loadPage(db.tree.root.Load())
	must(t, err)
	if p.level < 2 {
		t.Fatal("test must cross several branch levels", p.level)
	}
	reader := beginTest(t, db, true)
	defer reader.Close()
	want, err := reader.Scan(nil, nil)
	must(t, err)
	slices.Reverse(want)
	done := make(chan error, 1)
	go func() {
		tx, err := db.Begin(context.Background(), false)
		if err != nil {
			done <- err
			return
		}
		defer tx.Close()
		for i := range 1024 {
			if _, err = tx.Put(key(i*2+1), []byte("new")); err != nil {
				done <- err
				return
			}
		}
		done <- tx.Commit()
	}()
	var got []KeyValue
	var end []byte
	for page := 0; ; page++ {
		if page > 4096 {
			t.Fatal("reverse scan stuck")
		}
		rows, next, err := reader.ScanPageReverse(nil, end, 17)
		must(t, err)
		got = append(got, rows...)
		if next == nil {
			break
		}
		end = next
	}
	must(t, <-done)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("concurrent splits changed snapshot: got %d want %d", len(got), len(want))
	}
	// Model the interval between publishing split right links and installing
	// the new root/parent separators. The old root still reaches every leaf.
	stale := &blinkTree{treeStorage: db.tree.treeStorage, compare: db.tree.compare}
	stale.root.Store(originalRoot)
	heads, err := stale.scanReverseLimit(nil, nil, 2048)
	must(t, err)
	if len(heads) != 2048 {
		t.Fatal("stale parent lost keys", len(heads))
	}
	for i, head := range heads {
		if !bytes.Equal(head.key, key(2047-i)) {
			t.Fatal("stale parent traversal order", i, head.key)
		}
	}
	for _, bounds := range [][2][]byte{{key(80), key(82)}, {key(81), key(82)}, {key(82), key(80)}, {nil, []byte{}}, {key(2050), nil}} {
		want, err := reader.Scan(bounds[0], bounds[1])
		must(t, err)
		slices.Reverse(want)
		rows, next, err := reader.ScanPageReverse(bounds[0], bounds[1], 100)
		must(t, err)
		if !slices.EqualFunc(rows, want, func(a, b KeyValue) bool { return bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Value, b.Value) }) || next != nil {
			t.Fatal("reverse range boundary", bounds, rows, next)
		}
	}
}
