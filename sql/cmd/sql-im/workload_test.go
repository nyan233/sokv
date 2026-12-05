package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/nyan233/sokv"
	sokvsql "github.com/nyan233/sokv/sql"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestIMConcurrentReadersAndWriters(t *testing.T) {
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skip("the benchmark filesystem budget supports macOS and Linux")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	root, err := os.MkdirTemp(os.Getenv("SOKV_IM_TEST_ROOT"), "fixture-")
	must(t, err)
	t.Log(root)
	c := config{root: root, dir: root, layout: layout{Owners: 4, Contacts: 12, Conversations: 2, Messages: 50}, batch: 32, vacuumRows: 1000, retries: 16, locality: "hot"}
	// The tiny correctness fixture does not need the large run's 32 GiB reserve.
	g := &budgetGuard{root: root, dir: root, name: "im", cap: hardCapBytes, shutdownReserve: 64 * MiB}
	e := &events{encoder: json.NewEncoder(io.Discard)}
	instance, err := sokv.NewInstance(sokv.InstanceConfig{BufferPoolPages: 256, IOWorkers: 2})
	must(t, err)
	defer instance.Close()
	cfg := sokv.Config{RootDir: root, Name: "im", VacuumInterval: -1}
	kv, err := instance.Open(cfg)
	must(t, err)
	db := sql.OpenDB(sokvsql.NewConnector(kv))
	must(t, load(ctx, db, kv, c, g, e))
	must(t, db.Close())
	w, err := prepare(ctx, kv, c.layout, 4, 2)
	must(t, err)
	defer w.close()
	_, err = w.plans(ctx)
	must(t, err)
	for kind := range operations {
		_, err = w.execute(ctx, request{kind: kind, owner: 1, conv: 1, seq: 25, contact: 1})
		must(t, err)
	}
	// Hold an uncommitted message-table writer and prove existing reads finish,
	// with no need to release the writer's locks or consume its connection.
	tx, err := w.write.BeginTx(ctx, nil)
	must(t, err)
	id := messageID(c.layout, 2, 51)
	_, err = tx.ExecContext(ctx, sendSQL, messageArgs(c.layout, id)...)
	must(t, err)
	_, err = tx.ExecContext(ctx, `UPDATE messages SET checksum = 0 WHERE id = ?`, messageID(c.layout, 2, 1))
	must(t, err)
	readCtx, readCancel := context.WithTimeout(ctx, time.Second)
	// The same key has an uncommitted checksum change. Its reader must see the
	// earlier committed value, and finish while the writer still holds its lock.
	_, readErr := w.execute(readCtx, request{kind: 2, owner: 1, conv: 2, seq: 1})
	readCancel()
	must(t, tx.Rollback())
	must(t, readErr)
	report, err := phase(ctx, kv, w, c, g, [2]int{4, 2}, time.Second, 17)
	must(t, err)
	if report.Read.Success == 0 || report.Write.Success == 0 || report.ReadPool.Count != 0 || report.WritePool.Count != 0 || report.Read.Errors+report.Write.Errors != 0 {
		t.Fatalf("unexpected result: %+v", report)
	}
	must(t, verifyWrites(ctx, w.read, c.layout, w.sent))
	must(t, w.close())
	must(t, kv.Close())
	kv, err = instance.Open(cfg)
	must(t, err)
	db = sql.OpenDB(sokvsql.NewConnector(kv))
	defer db.Close()
	must(t, validate(ctx, db, c.layout, e))
	must(t, verifyWrites(ctx, db, c.layout, w.sent))
	// Validation must detect corruption, not merely successful SELECT calls.
	_, err = db.ExecContext(ctx, `UPDATE messages SET checksum = 0 WHERE id = 1`)
	must(t, err)
	if err = validate(ctx, db, c.layout, e); err == nil {
		t.Fatal("corrupted message passed validation")
	}
}

func TestMatrixRejectsInvalidCounts(t *testing.T) {
	for _, input := range []string{"0:1", "8:-1", "8:2junk", "129:0", "8:65", "8:2,"} {
		if _, err := matrix(input); err == nil {
			t.Fatalf("accepted %q", input)
		}
	}
	got, err := matrix("8:0,32:8")
	must(t, err)
	if len(got) != 2 || got[1] != [2]int{32, 8} {
		t.Fatal(got)
	}
}
