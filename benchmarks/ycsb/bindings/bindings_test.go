package bindings

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/magiconair/properties"
)

func TestBindingsRecordSemantics(t *testing.T) {
	for _, engine := range []string{"sokv", "bbolt", "badger", "pebble"} {
		t.Run(engine, func(t *testing.T) {
			root, err := os.MkdirTemp("", "sokv-ycsb-binding-")
			if err != nil {
				t.Fatal(err)
			}
			t.Log("retained", root)
			p := properties.NewProperties()
			p.MustSet("dir", filepath.Join(root, engine))
			p.MustSet("cache_mib", "8")
			if engine == "sokv" {
				// The benchmark owns an instance, so configurations larger than
				// the process default must also work through close and reopen.
				p.MustSet("cache_mib", "256")
			}
			db, err := Open(engine, p)
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			value := []byte("initial")
			if err = db.Insert(ctx, "a", "b", map[string][]byte{"field0": value, "field1": []byte("preserved")}); err != nil {
				t.Fatal(err)
			}
			value[0] = 'X'
			got, err := db.Read(ctx, "a", "b", nil)
			if err != nil || string(got["field0"]) != "initial" {
				t.Fatalf("ownership: %v %v", got, err)
			}
			got["field0"][0] = 'Y'
			if err = db.Update(ctx, "a", "b", map[string][]byte{"field0": []byte("updated")}); err != nil {
				t.Fatal(err)
			}
			got, err = db.Read(ctx, "a", "b", []string{"field1"})
			if err != nil || len(got) != 1 || string(got["field1"]) != "preserved" {
				t.Fatalf("merge/projection: %v %v", got, err)
			}
			if _, err = db.Read(ctx, "a", "b", []string{"absent"}); err == nil {
				t.Fatal("missing field accepted")
			}
			var wg sync.WaitGroup
			for i := range 8 {
				wg.Go(func() {
					if err := db.Update(ctx, "a", "b", map[string][]byte{fmt.Sprintf("extra%d", i): []byte(fmt.Sprint(i))}); err != nil {
						t.Error(err)
					}
				})
			}
			wg.Wait()
			for _, key := range []string{"a", "c"} {
				if err = db.Insert(ctx, "a", key, map[string][]byte{"field0": []byte(key)}); err != nil {
					t.Fatal(err)
				}
			}
			if err = db.Insert(ctx, "ab", "", map[string][]byte{"field0": []byte("other table")}); err != nil {
				t.Fatal(err)
			}
			rows, err := db.Scan(ctx, "a", "b", 2, []string{"field0"})
			if err != nil || len(rows) != 2 || string(rows[0]["field0"]) != "updated" || string(rows[1]["field0"]) != "c" {
				t.Fatalf("scan: %v %v", rows, err)
			}
			rows, err = db.Scan(ctx, "a", "c", 10, nil)
			if err != nil || len(rows) != 1 {
				t.Fatalf("scan namespace: %v %v", rows, err)
			}
			if err = db.Delete(ctx, "a", "a"); err != nil {
				t.Fatal(err)
			}
			if err = db.Close(); err != nil {
				t.Fatal(err)
			}
			db, err = Open(engine, p)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			got, err = db.Read(ctx, "a", "b", nil)
			if err != nil || len(got) != 10 {
				t.Fatalf("concurrent merge/reopen: %v %v", got, err)
			}
			for i := range 8 {
				if !bytes.Equal(got[fmt.Sprintf("extra%d", i)], []byte(fmt.Sprint(i))) {
					t.Fatal("lost concurrent field")
				}
			}
			if _, err = db.Read(ctx, "a", "a", nil); !errors.Is(err, ErrNotFound) {
				t.Fatalf("deleted row: %v", err)
			}
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			if _, err = db.Read(canceled, "a", "b", nil); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancellation: %v", err)
			}
		})
	}
}

func TestRowCodecRejectsTruncatedData(t *testing.T) {
	encoded := encodeRow(map[string][]byte{"field0": {}, "field1": []byte{1, 2, 3}})
	for n := range len(encoded) {
		if _, err := decodeRow(encoded[:n], nil); err == nil {
			t.Fatalf("accepted truncated row at %d", n)
		}
	}
	row, err := decodeRow(encoded, nil)
	if err != nil || len(row) != 2 || len(row["field0"]) != 0 {
		t.Fatalf("empty field: %v %v", row, err)
	}
}
