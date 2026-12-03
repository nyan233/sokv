package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/nyan233/sokv"
	sokvsql "github.com/nyan233/sokv/sql"
)

type runOptions struct {
	clients, retries, id, round int
	pool, locality              string
	maintenance                 string
	seed                        uint64
	warmup, duration            time.Duration
}

type metrics struct {
	Requests     int64   `json:"requests"`
	Attempts     int64   `json:"attempts"`
	Reads        int64   `json:"successful_reads"`
	Commits      int64   `json:"commits"`
	Rollbacks    int64   `json:"expected_rollbacks"`
	Conflicts    int64   `json:"conflicts"`
	Retries      int64   `json:"retries"`
	Unexpected   int64   `json:"unexpected_errors"`
	PointPayload int64   `json:"verified_point_payload_bytes"`
	GuardCalls   int64   `json:"write_guard_calls"`
	GuardSeconds float64 `json:"write_guard_seconds"`
	P50MS        float64 `json:"p50_ms"`
	P95MS        float64 `json:"p95_ms"`
	P99MS        float64 `json:"p99_ms"`
}

type opSamples struct {
	metrics
	latency []time.Duration
	guard   time.Duration
}

type phaseReport struct {
	Seconds             float64            `json:"seconds"`
	Rate                float64            `json:"successful_requests_per_second"`
	Total               metrics            `json:"total"`
	Operations          map[string]metrics `json:"operations"`
	CacheHits           uint64             `json:"cache_hits_delta"`
	CacheMisses         uint64             `json:"cache_misses_delta"`
	Evictions           uint64             `json:"evictions_delta"`
	DeleteRefills       uint64             `json:"delete_refills"`
	WALGenerationBefore uint64             `json:"wal_generation_before"`
	WALGenerationAfter  uint64             `json:"wal_generation_after"`
}

func benchPools(kv *sokv.DB, mode string, clients int) (read, write *sql.DB, closePools func() error) {
	if mode == "split" {
		read, write = sokvsql.OpenReadWritePools(kv)
		read.SetMaxOpenConns(clients)
		read.SetMaxIdleConns(clients)
		return read, write, func() error { return errors.Join(read.Close(), write.Close()) }
	}
	pool := sql.OpenDB(sokvsql.NewConnector(kv))
	pool.SetMaxOpenConns(clients)
	pool.SetMaxIdleConns(clients)
	return pool, pool, pool.Close
}

func runCase(ctx context.Context, kv *sokv.DB, j *journal, guard *budgetGuard, cfg runOptions, output *events) (err error) {
	if j.pending != nil {
		return errors.New("finish the pending load batch before running")
	}
	for _, rows := range j.fixture.Rows {
		if rows == 0 {
			return errors.New("every fact table must have loaded rows")
		}
	}
	_, release, err := guard.reserve(256 * MiB)
	if err != nil {
		return err
	}
	id, err := j.allocateRunID(cfg.id)
	if err != nil {
		release()
		return err
	}
	cfg.id = id
	defer func() {
		err = errors.Join(err, j.write(journalRecord{Event: "run_growth", RunID: id, MaintenanceDebt: guard.currentDebt()}))
	}()
	read, write, closePools := benchPools(kv, cfg.pool, cfg.clients)
	defer func() { err = errors.Join(err, closePools()) }()
	w, err := prepareWorkload(ctx, read, write, j.fixture)
	guard.performedWrites(FactTables)
	release()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, w.close()) }()
	plans, err := w.plans(ctx)
	if err != nil {
		return err
	}
	output.emit("case_start", map[string]any{"id": cfg.id, "round": cfg.round, "pool": cfg.pool, "locality": cfg.locality,
		"clients": cfg.clients, "seed": cfg.seed, "warmup_seconds": cfg.warmup.Seconds(), "duration_seconds": cfg.duration.Seconds(), "plans": plans,
		"maintenance": cfg.maintenance})
	var warm phaseReport
	if cfg.warmup > 0 {
		warm, err = runPhase(ctx, kv, w, guard, cfg, true, output)
		if err != nil {
			output.emit("warmup_error", map[string]any{"id": cfg.id, "warmup": warm, "error": err.Error()})
			return err
		}
	}
	measured, err := runPhase(ctx, kv, w, guard, cfg, false, output)
	var witnesses []writeWitness
	if err == nil {
		witnesses = w.witnesses()
		err = verifyWitnesses(ctx, read, j.fixture.Layout, witnesses)
		if err == nil {
			for _, witness := range witnesses {
				if err = j.write(journalRecord{Event: "witness", RunID: cfg.id, Witness: &witness}); err != nil {
					break
				}
			}
		}
	}
	usage, diskErr := guard.snapshot()
	err = errors.Join(err, diskErr)
	fields := map[string]any{"id": cfg.id, "round": cfg.round, "pool": cfg.pool, "locality": cfg.locality,
		"clients": cfg.clients, "seed": cfg.seed, "warmup": warm, "measurement": measured, "disk": usage,
		"read_pool": read.Stats(), "write_pool": write.Stats(), "sokv": kv.Stats(), "write_witnesses": witnesses, "maintenance": cfg.maintenance}
	if err != nil {
		fields["error"] = err.Error()
	}
	output.emit("case_result", fields)
	return err
}

func runPhase(parent context.Context, kv *sokv.DB, w *workload, guard *budgetGuard, cfg runOptions, warmup bool, output *events) (phaseReport, error) {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	window := cfg.duration
	if warmup {
		window = cfg.warmup
	}
	before := kv.Stats()
	refills := w.deleteRefills.Load()
	samples := make([][operationCount]opSamples, cfg.clients)
	startSignal := make(chan struct{})
	monitorStop := make(chan struct{})
	monitorDone := make(chan struct{})
	go func() {
		defer close(monitorDone)
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-monitorStop:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				usage, err := guard.snapshot()
				if err == nil && !guard.fits(usage, usage.ReservedBytes) {
					err = fmt.Errorf("%w during benchmark: artifacts=%d free=%d", errBudget, usage.TotalBytes, usage.FreeBytes)
				}
				if err != nil {
					cancel(err)
					return
				}
				output.emit("run_progress", map[string]any{"id": cfg.id, "warmup": warmup, "disk": usage})
			}
		}
	}()
	var start time.Time
	var workers sync.WaitGroup
	workers.Add(cfg.clients)
	for worker := range cfg.clients {
		go func() {
			defer workers.Done()
			<-startSignal
			deadline := start.Add(window)
			rng := workerRNG(cfg.seed, worker, warmup)
			for seq := uint64(1); ctx.Err() == nil && time.Now().Before(deadline); seq++ {
				if seq >= 1<<31 {
					cancel(fmt.Errorf("client %d exhausted sequence space", worker))
					return
				}
				q := nextRequest(rng, w.fixture, cfg, worker, seq, warmup)
				m := &samples[worker][q.Kind]
				begin := time.Now()
				m.Requests++
				err := executeRequest(ctx, w, guard, cfg.retries, q, m)
				m.latency = append(m.latency, time.Since(begin))
				if err != nil {
					m.Unexpected++
					cancel(fmt.Errorf("client %d %s table %d key %d: %w", worker, q.Kind, q.Table, q.Key, err))
					return
				}
			}
		}()
	}
	start = time.Now()
	close(startSignal)
	workers.Wait()
	elapsed := time.Since(start).Seconds()
	close(monitorStop)
	<-monitorDone
	after := kv.Stats()
	report := summarize(samples)
	report.Seconds, report.DeleteRefills = elapsed, w.deleteRefills.Load()-refills
	report.WALGenerationBefore, report.WALGenerationAfter = before.WALGeneration, after.WALGeneration
	report.CacheHits, report.CacheMisses, report.Evictions = after.CacheHits-before.CacheHits, after.CacheMisses-before.CacheMisses, after.Evictions-before.Evictions
	if elapsed > 0 {
		report.Rate = float64(report.Total.Reads+report.Total.Commits+report.Total.Rollbacks) / elapsed
	}
	return report, context.Cause(ctx)
}

func workerRNG(seed uint64, worker int, warmup bool) *rand.Rand {
	stream := uint64(worker) + 1
	if warmup {
		stream |= 1 << 32
	}
	return rand.New(rand.NewPCG(seed, stream))
}

func nextRequest(rng *rand.Rand, fixture Fixture, cfg runOptions, worker int, seq uint64, warmup bool) Request {
	table := rng.IntN(FactTables)
	hot := rng.IntN(100) < 80
	operation := operationFor(rng.IntN(100))
	limit := fixture.Rows[table]
	if cfg.locality == "hot" && hot {
		limit = max(1, limit/100)
	}
	key := rng.Int64N(limit) + 1
	sequence := uint64(cfg.id)<<40 | uint64(worker)<<31 | seq
	if warmup {
		sequence |= 1 << 39
	}
	return Request{Kind: operation, Table: table, Key: key, Sequence: sequence}
}

func executeRequest(ctx context.Context, w *workload, guard *budgetGuard, limit int, q Request, m *opSamples) error {
	for retry := 0; ; retry++ {
		var release func()
		if q.Kind.Writes() {
			begin := time.Now()
			// Delete may use a different fact family, and the cross-table path
			// mutates two rows. Budget every write against the largest family.
			_, reserved, err := guard.reserveCached(16*MiB + int64(w.fixture.Layout.PayloadBytes)*32)
			m.GuardCalls++
			m.guard += time.Since(begin)
			if err != nil {
				return err
			}
			release = reserved
		}
		m.Attempts++
		err := w.execute(ctx, q)
		if release != nil {
			guard.performedWrites(1)
			release()
		}
		if err == nil {
			switch {
			case expectedRollback(q):
				m.Rollbacks++
			case q.Kind.Writes():
				m.Commits++
			default:
				m.Reads++
				if q.Kind == opPoint {
					m.PointPayload += int64(payloadBytesForTable(w.fixture.Layout, q.Table))
				}
			}
			return nil
		}
		if !errors.Is(err, sokv.ErrConflict) {
			return err
		}
		m.Conflicts++
		if retry == limit {
			return fmt.Errorf("retry limit exhausted (%d): %w", limit, err)
		}
		backoff := 100*time.Microsecond*time.Duration(1<<min(retry, 7)) + time.Duration(q.Sequence%113)*time.Microsecond
		select {
		case <-time.After(backoff):
			m.Retries++
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (m *opSamples) combine(other opSamples) {
	m.Requests += other.Requests
	m.Attempts += other.Attempts
	m.Reads += other.Reads
	m.Commits += other.Commits
	m.Rollbacks += other.Rollbacks
	m.Conflicts += other.Conflicts
	m.Retries += other.Retries
	m.Unexpected += other.Unexpected
	m.PointPayload += other.PointPayload
	m.GuardCalls += other.GuardCalls
	m.guard += other.guard
	m.latency = append(m.latency, other.latency...)
}

func (m opSamples) report() metrics {
	if len(m.latency) != 0 {
		slices.Sort(m.latency)
		at := func(p int) float64 {
			return float64(m.latency[(len(m.latency)*p+99)/100-1]) / float64(time.Millisecond)
		}
		m.P50MS, m.P95MS, m.P99MS = at(50), at(95), at(99)
	}
	m.GuardSeconds = m.guard.Seconds()
	return m.metrics
}

func summarize(samples [][operationCount]opSamples) phaseReport {
	result := phaseReport{Operations: make(map[string]metrics, operationCount)}
	var total opSamples
	for operation := range operationCount {
		var op opSamples
		for i := range samples {
			op.combine(samples[i][operation])
		}
		result.Operations[operation.String()] = op.report()
		total.combine(op)
	}
	result.Total = total.report()
	return result
}
