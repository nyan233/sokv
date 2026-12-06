package sokv

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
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
