package sqladapter

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nyan233/sokv/benchmarks/tpcc"
)

// Exercise the benchmark's actual pools and transaction adapter. Merely having
// several connections would not prove that independent writers can progress.
func TestSokvBenchmarkAllowsOverlappingWriters(t *testing.T) {
	ctx := context.Background()
	cfg := fixtureConfig(t, "sokv")
	cfg.Clients = 8
	s, err := Open(cfg)
	must(t, err)
	defer func() { must(t, s.Close()) }()
	must(t, s.Create(ctx))
	row := func(table tpcc.Table) tpcc.Row {
		values := make(tpcc.Row, len(tpcc.Schema[table].Columns))
		for i, column := range tpcc.Schema[table].Columns {
			if column.Type == tpcc.Integer {
				values[i] = int64(1)
			} else {
				values[i] = "concurrency probe"
			}
		}
		return values
	}

	first, err := s.Begin(ctx, false)
	must(t, err)
	defer first.Rollback()
	must(t, first.Insert(tpcc.Warehouse, 1, row(tpcc.Warehouse)))
	for _, target := range []struct {
		table tpcc.Table
		key   tpcc.Key
	}{{tpcc.Warehouse, 2}, {tpcc.Item, 1}} {
		secondCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		second, err := s.Begin(secondCtx, false)
		if err != nil {
			cancel()
			t.Fatalf("second writer could not begin while first remained open: %v", err)
		}
		err = second.Insert(target.table, target.key, row(target.table))
		if err == nil {
			err = second.Commit()
		}
		_ = second.Rollback()
		cancel()
		must(t, err)
		t.Logf("writer B committed %s/%d while writer A's warehouse/1 remained uncommitted", tpcc.Schema[target.table].Name, target.key)
	}
	if _, found, err := first.Get(tpcc.Warehouse, 1); err != nil || !found {
		t.Fatalf("first writer lost its own uncommitted row: found=%v, err=%v", found, err)
	}
	if _, found, err := first.Get(tpcc.Warehouse, 2); err != nil || found {
		t.Fatalf("first writer's begin snapshot changed: found=%v, err=%v", found, err)
	}
	reader, err := s.Begin(ctx, true)
	must(t, err)
	defer reader.Rollback()
	if _, found, err := reader.Get(tpcc.Warehouse, 1); err != nil || found {
		t.Fatalf("reader observed uncommitted row: found=%v, err=%v", found, err)
	}
	if _, found, err := reader.Get(tpcc.Warehouse, 2); err != nil || !found {
		t.Fatalf("reader missed second writer's committed row: found=%v, err=%v", found, err)
	}
	must(t, reader.Commit())
	must(t, first.Commit())
	stats := s.writer.Stats()
	if stats.MaxOpenConnections != 8 || stats.OpenConnections < 2 || stats.WaitCount != 0 {
		t.Fatalf("unexpected multiwriter pool stats: %+v", stats)
	}
	t.Logf("multiwriter pool: max=%d, opened=%d, waits=%d", stats.MaxOpenConnections, stats.OpenConnections, stats.WaitCount)

	// Negative control: the same probe must detect a one-connection write pool.
	s.writer.SetMaxOpenConns(1)
	held, err := s.Begin(ctx, false)
	must(t, err)
	defer held.Rollback()
	must(t, held.Insert(tpcc.Warehouse, 3, row(tpcc.Warehouse)))
	blockedCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	blocked, err := s.Begin(blockedCtx, false)
	if blocked != nil {
		_ = blocked.Rollback()
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("one-connection control did not block second writer: %v", err)
	}
	must(t, held.Rollback())
	t.Log("single-connection control blocked writer B as expected")
}
