package main

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nyan233/sokv"
	sokvsql "github.com/nyan233/sokv/sql"
)

func mustWorkload(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestPayloadFamilies(t *testing.T) {
	layout := Layout{PayloadBytes: 64 << 10, Seed: 12345}
	if sizes := [3]int{payloadBytesForTable(layout, 0), payloadBytesForTable(layout, 24), payloadBytesForTable(layout, 48)}; sizes != [3]int{1920, 16064, 64640} {
		t.Fatalf("family payload sizes: %v", sizes)
	}
	initial, crc := factPayload(layout, 48, 1)
	repeated, _ := factPayload(layout, 48, 1)
	other, _ := factPayload(layout, 48, 2)
	if !bytes.Equal(initial, repeated) || bytes.Equal(initial[24:], other[24:]) {
		t.Fatal("payload generation should be repeatable and vary per row")
	}
	var frequencies [256]int
	for _, b := range initial[24:] {
		frequencies[b]++
	}
	entropy := 0.0
	for _, count := range frequencies {
		if count > 0 {
			fraction := float64(count) / float64(len(initial)-24)
			entropy -= fraction * math.Log2(fraction)
		}
	}
	if entropy < 7.9 {
		t.Fatalf("payload sample entropy %.3f bits per byte", entropy)
	}
	mustWorkload(t, verifyPayload(layout, 48, 1, crc, initial))
	initial[25] ^= 1
	if err := verifyPayload(layout, 48, 1, crc, initial); err == nil {
		t.Fatal("corrupted payload passed verification")
	}
}

func TestWorkloadAllOperations(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp(os.Getenv("SOKV_LARGE_TEST_ROOT"), "sql-large-workload-")
	mustWorkload(t, err)
	t.Logf("fixture: %s", dir)
	cfg := sokv.Config{
		RootDir: dir, Name: "workload", BufferPoolPages: 512, GroupCommitDelay: time.Microsecond,
		FlushInterval: time.Hour, VacuumInterval: -1,
	}
	db, err := sokv.Open(cfg)
	mustWorkload(t, err)
	read, write := sokvsql.OpenReadWritePools(db)
	defer func() {
		mustWorkload(t, read.Close())
		mustWorkload(t, write.Close())
		mustWorkload(t, db.Close())
	}()

	fixture := Fixture{Layout: Layout{PayloadBytes: 8192, Seed: 77}}
	mustWorkload(t, createSchema(ctx, write, fixture.Layout))
	mustWorkload(t, createSchema(ctx, write, fixture.Layout))
	for table := range FactTables {
		mustWorkload(t, loadBatch(ctx, write, fixture.Layout, table, 1, 35))
		fixture.Rows[table] = 35
	}
	// A second batch with a duplicate in the middle aborts as a unit.
	if err := loadBatch(ctx, write, fixture.Layout, 0, 0, 2); err == nil {
		t.Fatal("duplicate key did not abort the entire load batch")
	}
	exists, err := hasBaseRow(ctx, read, 0, 0)
	mustWorkload(t, err)
	if exists {
		t.Fatal("first row of failed batch committed")
	}
	before, err := validateFixture(ctx, read, fixture)
	mustWorkload(t, err)
	if before.Tables != 64 || before.Samples != 16*FactTables || before.FactRows != 35*FactTables ||
		before.PayloadBytes != fixture.payloadBytes() || len(before.Families) != 3 {
		t.Fatalf("validation: %+v", before)
	}

	work, err := prepareWorkload(ctx, read, write, fixture)
	mustWorkload(t, err)
	defer func() { mustWorkload(t, work.close()) }()
	plans, err := work.plans(ctx)
	mustWorkload(t, err)
	if plans["secondary"][0] != "index ordered scan" || plans["group"][0] != "primary range" || plans["join"][0] != "hash join" {
		t.Fatalf("unexpected plans: %v", plans)
	}
	for _, request := range []Request{
		{Kind: opPoint, Table: 0, Key: 1},
		{Kind: opSecondary, Table: 24, Key: 29}, // The tenant ends before the overall range.
		{Kind: opRange, Table: 48, Key: 33},     // The table ends before the overall range.
		{Kind: opGroup, Table: 61, Key: 2},
		{Kind: opJoin, Table: 5, Key: 35},
		{Kind: opUpdate, Table: 0, Key: 1, Sequence: 7},
		{Kind: opInsert, Table: 14, Key: 1, Sequence: 9},
		{Kind: opDelete, Table: 14, Key: 1, Sequence: 10},
		{Kind: opCross, Table: 61, Key: 10, Sequence: 11},
		{Kind: opCross, Table: 61, Key: 10, Sequence: 12},
		{Kind: opInsert, Table: 14, Key: 2, Sequence: 13},
	} {
		if err := work.execute(ctx, request); err != nil {
			t.Fatalf("%s: %v", request.Kind, err)
		}
	}
	if revision, err := work.readPoint(ctx, work.facts[0].point, 0, 1); err != nil || revision != 1 {
		t.Fatalf("update revision=%d error=%v", revision, err)
	}
	if _, err := work.readPoint(ctx, work.facts[14].point, 14, 35+1+9); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("delete should remove the inserted row: %v", err)
	}
	for _, table := range []int{0, 61} {
		_, err = work.readPoint(ctx, work.facts[table].point, table, -13)
		mustWorkload(t, err)
		if _, err := work.readPoint(ctx, work.facts[table].point, table, -14); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("rolled-back cross-table row present: %v", err)
		}
	}
	witnesses := work.witnesses()
	if len(witnesses) != 7 {
		t.Fatalf("expected one insert/update/delete and two pairs of cross-table witnesses, got %v", witnesses)
	}
	mustWorkload(t, work.close())
	mustWorkload(t, read.Close())
	mustWorkload(t, write.Close())
	mustWorkload(t, db.Close())
	db, err = sokv.Open(cfg)
	mustWorkload(t, err)
	read, write = sokvsql.OpenReadWritePools(db)
	mustWorkload(t, verifyWitnesses(ctx, read, fixture.Layout, witnesses))

	if _, err := write.ExecContext(ctx, "UPDATE "+factTable(0)+" SET checksum = 0 WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	if _, err := validateFixture(ctx, read, fixture); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("corrupt checksum validation: %v", err)
	}
}
