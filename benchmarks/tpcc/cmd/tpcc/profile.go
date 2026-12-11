package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sync/atomic"
	"time"

	"github.com/nyan233/sokv/benchmarks/tpcc"
)

// Profiles are opt-in and never used for headline throughput comparisons.
// Block and mutex totals sum goroutine delays, not elapsed wall time. All
// files are retained, including when collecting a profile fails.
func startProfiles(dir string) (func() error, error) {
	if err := os.Mkdir(dir, 0700); err != nil {
		return nil, err
	}
	cpu, err := os.OpenFile(filepath.Join(dir, "cpu.pprof"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	if err := pprof.StartCPUProfile(cpu); err != nil {
		return nil, errors.Join(err, cpu.Close())
	}
	previousMutexRate := runtime.SetMutexProfileFraction(1)
	runtime.SetBlockProfileRate(1_000_000)
	return func() error {
		pprof.StopCPUProfile()
		runtime.SetBlockProfileRate(0)
		runtime.SetMutexProfileFraction(previousMutexRate)
		errs := []error{cpu.Close()}
		for _, name := range []string{"block", "mutex", "allocs"} {
			file, err := os.OpenFile(filepath.Join(dir, name+".pprof"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			errs = append(errs, pprof.Lookup(name).WriteTo(file, 0), file.Close())
		}
		return errors.Join(errs...)
	}, nil
}

const (
	diagGet = iota
	diagInsert
	diagUpdate
	diagDelete
	diagScan
	diagCustomer
	diagLatest
	diagPending
	diagBeginRead
	diagBeginWrite
	diagCommitRead
	diagCommitWrite
	diagRollback
	diagCount
)

var diagnosticNames = [diagCount]string{"get", "insert", "update", "delete", "scan", "customers_by_last", "latest_order", "first_pending", "begin_read", "begin_write", "commit_read", "commit_write", "rollback"}

type diagnosticTiming struct {
	calls, nanos, failures atomic.Int64
}

type diagnosticStore struct {
	tpcc.Store
	timings [diagCount][len(tpcc.Schema) + 1]diagnosticTiming
}

func (s *diagnosticStore) record(kind int, table tpcc.Table, start time.Time, err error) {
	t := &s.timings[kind][table]
	t.nanos.Add(time.Since(start).Nanoseconds())
	t.calls.Add(1)
	if err != nil {
		t.failures.Add(1)
	}
}

func (s *diagnosticStore) report() map[string]any {
	out := make(map[string]any)
	for kind := range s.timings {
		for table := range s.timings[kind] {
			t := &s.timings[kind][table]
			calls := t.calls.Load()
			if calls == 0 {
				continue
			}
			name := diagnosticNames[kind]
			if table < len(tpcc.Schema) {
				name += "/" + tpcc.Schema[table].Name
			}
			out[name] = map[string]any{"calls": calls, "failures": t.failures.Load(), "total_seconds": float64(t.nanos.Load()) / 1e9, "mean_ms": float64(t.nanos.Load()) / float64(calls) / 1e6}
		}
	}
	return out
}

func (s *diagnosticStore) Begin(ctx context.Context, readOnly bool) (tpcc.Tx, error) {
	kind := diagBeginWrite
	if readOnly {
		kind = diagBeginRead
	}
	start := time.Now()
	tx, err := s.Store.Begin(ctx, readOnly)
	s.record(kind, tpcc.Table(len(tpcc.Schema)), start, err)
	if err != nil {
		return nil, err
	}
	return &diagnosticTx{Tx: tx, store: s, readOnly: readOnly}, nil
}

type diagnosticTx struct {
	tpcc.Tx
	store    *diagnosticStore
	readOnly bool
}

func (t *diagnosticTx) Get(table tpcc.Table, key tpcc.Key) (tpcc.Row, bool, error) {
	start := time.Now()
	row, found, err := t.Tx.Get(table, key)
	t.store.record(diagGet, table, start, err)
	return row, found, err
}

func (t *diagnosticTx) Insert(table tpcc.Table, key tpcc.Key, row tpcc.Row) error {
	start := time.Now()
	err := t.Tx.Insert(table, key, row)
	t.store.record(diagInsert, table, start, err)
	return err
}

func (t *diagnosticTx) Update(table tpcc.Table, key tpcc.Key, row tpcc.Row) error {
	start := time.Now()
	err := t.Tx.Update(table, key, row)
	t.store.record(diagUpdate, table, start, err)
	return err
}

func (t *diagnosticTx) Delete(table tpcc.Table, key tpcc.Key) error {
	start := time.Now()
	err := t.Tx.Delete(table, key)
	t.store.record(diagDelete, table, start, err)
	return err
}

func (t *diagnosticTx) Scan(table tpcc.Table, startKey, endKey tpcc.Key) ([]tpcc.Record, error) {
	start := time.Now()
	rows, err := t.Tx.Scan(table, startKey, endKey)
	t.store.record(diagScan, table, start, err)
	return rows, err
}

func (t *diagnosticTx) CustomersByLast(w, d int64, last string) ([]tpcc.Record, error) {
	start := time.Now()
	rows, err := t.Tx.CustomersByLast(w, d, last)
	t.store.record(diagCustomer, tpcc.Customer, start, err)
	return rows, err
}

func (t *diagnosticTx) LatestOrder(w, d, c int64) (tpcc.Record, bool, error) {
	start := time.Now()
	row, found, err := t.Tx.LatestOrder(w, d, c)
	t.store.record(diagLatest, tpcc.Orders, start, err)
	return row, found, err
}

func (t *diagnosticTx) FirstPending(w, d int64) (tpcc.Record, bool, error) {
	start := time.Now()
	row, found, err := t.Tx.FirstPending(w, d)
	t.store.record(diagPending, tpcc.NewOrder, start, err)
	return row, found, err
}

func (t *diagnosticTx) Commit() error {
	kind := diagCommitWrite
	if t.readOnly {
		kind = diagCommitRead
	}
	start := time.Now()
	err := t.Tx.Commit()
	t.store.record(kind, tpcc.Table(len(tpcc.Schema)), start, err)
	return err
}

func (t *diagnosticTx) Rollback() error {
	start := time.Now()
	err := t.Tx.Rollback()
	t.store.record(diagRollback, tpcc.Table(len(tpcc.Schema)), start, err)
	return err
}
