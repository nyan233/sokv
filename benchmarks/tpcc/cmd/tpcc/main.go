// Command tpcc compares embedded SQL engines using a TPC-C-derived workload.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"time"

	"github.com/nyan233/sokv/benchmarks/tpcc"
	"github.com/nyan233/sokv/benchmarks/tpcc/sqladapter"
)

type options struct {
	command, backend, dir, name  string
	scale                        tpcc.Scale
	seed                         uint64
	pages, workers, depth, batch int
	clients, runID, retries, ops int
	duration, warmup             time.Duration
	profileDir                   string
}

func parse(args []string) (options, error) {
	o := options{scale: tpcc.StandardScale}
	if len(args) == 0 {
		return o, errors.New("usage: tpcc seed|run|validate -backend sokv|sqlite -dir PATH [options]")
	}
	o.command = args[0]
	if o.command != "seed" && o.command != "run" && o.command != "validate" {
		return o, fmt.Errorf("unknown command %q; expected seed, run or validate", o.command)
	}
	f := flag.NewFlagSet(o.command, flag.ContinueOnError)
	f.StringVar(&o.backend, "backend", "sokv", "storage backend: sokv or sqlite")
	f.StringVar(&o.dir, "dir", "", "database directory (required; never automatically deleted)")
	f.StringVar(&o.name, "name", "tpcc", "database file name")
	f.Int64Var(&o.scale.Warehouses, "warehouses", o.scale.Warehouses, "warehouses")
	f.Int64Var(&o.scale.Items, "items", o.scale.Items, "shared item count")
	f.Int64Var(&o.scale.Districts, "districts", o.scale.Districts, "districts per warehouse")
	f.Int64Var(&o.scale.Customers, "customers", o.scale.Customers, "customers and initial orders per district")
	f.Int64Var(&o.scale.PendingOrders, "pending-orders", o.scale.PendingOrders, "initial pending orders per district")
	f.Uint64Var(&o.seed, "seed", 1, "reproducible data and request seed")
	f.IntVar(&o.pages, "cache-pages", 16384, "shared 8 KiB buffer pool pages")
	f.IntVar(&o.workers, "io-workers", 0, "sokv I/O workers; zero uses logical CPU count")
	f.IntVar(&o.depth, "queue-depth", 256, "requested queue depth per I/O worker")
	f.IntVar(&o.batch, "batch", 256, "seed rows per transaction")
	f.IntVar(&o.clients, "clients", 1, "concurrent clients")
	f.IntVar(&o.runID, "run-id", 1, "unique run ID for this fixture, 1..16383")
	f.IntVar(&o.retries, "max-retries", 1000, "maximum conflict retries per logical request")
	f.IntVar(&o.ops, "operations", 0, "requests per client instead of duration; zero means timed")
	f.DurationVar(&o.duration, "duration", 30*time.Second, "measurement duration before draining in-flight requests")
	f.DurationVar(&o.warmup, "warmup", 5*time.Second, "warm-up excluded from measurement counters")
	f.StringVar(&o.profileDir, "profile-dir", "", "optional new directory for run diagnostics (includes warmup; adds overhead)")
	if err := f.Parse(args[1:]); err != nil {
		return o, err
	}
	if f.NArg() != 0 {
		return o, fmt.Errorf("unexpected arguments: %v", f.Args())
	}
	if o.profileDir != "" && o.command != "run" {
		return o, errors.New("-profile-dir is only supported by run")
	}
	if o.backend != "sokv" && o.backend != "sqlite" {
		return o, errors.New("backend must be sokv or sqlite")
	}
	if o.dir == "" || filepath.Base(o.name) != o.name || o.name == "." || o.name == ".." || o.name == "" {
		return o, errors.New("provide -dir and a simple nonempty -name")
	}
	if o.runID < 1 || o.runID >= 1<<14 || o.clients < 1 || o.clients > 1<<16 {
		return o, errors.New("run-id must be 1..16383 and clients 1..65536")
	}
	if o.batch < 1 || o.retries < 0 || o.ops < 0 || o.ops >= 1<<31 || o.warmup < 0 || (o.ops == 0 && o.duration <= 0) {
		return o, errors.New("invalid batch, retry, operation count or duration")
	}
	return o, nil
}

func merge(report map[string]any, value any) error {
	encoded, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return json.Unmarshal(encoded, &report)
}

func execute(ctx context.Context, o options) (report map[string]any, err error) {
	started := time.Now()
	suffixes := []string{".data", ".wal", ".wal.alt", ".control"}
	if o.backend == "sqlite" {
		suffixes = []string{".sqlite", ".sqlite-wal", ".sqlite-shm"}
	}
	dataPath := filepath.Join(o.dir, o.name+suffixes[0])
	if o.command == "seed" {
		for _, suffix := range suffixes {
			path := filepath.Join(o.dir, o.name+suffix)
			if _, statErr := os.Stat(path); statErr == nil {
				return nil, fmt.Errorf("seed requires a new database; %s already exists", path)
			} else if !errors.Is(statErr, os.ErrNotExist) {
				return nil, statErr
			}
		}
	} else if _, err := os.Stat(dataPath); err != nil {
		return nil, fmt.Errorf("open existing seeded database: %w", err)
	}
	store, err := sqladapter.Open(sqladapter.Config{Backend: o.backend, Dir: o.dir, Name: o.name, CachePages: o.pages, Clients: o.clients, IOWorkers: o.workers, QueueDepth: o.depth})
	if err != nil {
		return nil, err
	}

	report = map[string]any{
		"backend": o.backend, "command": o.command, "scale": o.scale, "seed": o.seed,
		"settings": map[string]any{"cache_pages": o.pages, "io_workers": o.workers, "queue_depth": o.depth,
			"gomaxprocs": runtime.GOMAXPROCS(0), "run_id": o.runID, "max_retries": o.retries,
			"batch": o.batch, "operations_per_client": o.ops, "duration_seconds": o.duration.Seconds(),
			"engine_maintenance": "defaults", "engine": store.Settings},
	}
	defer func() {
		report["engine_stats_before_close"] = store.Stats()
		err = errors.Join(err, store.Close())
		report["command_seconds"] = time.Since(started).Seconds()
		files := make(map[string]int64)
		for _, suffix := range suffixes {
			if info, statErr := os.Stat(filepath.Join(o.dir, o.name+suffix)); statErr == nil {
				files[suffix] = info.Size()
			} else if !errors.Is(statErr, os.ErrNotExist) {
				err = errors.Join(err, statErr)
			}
		}
		report["file_bytes_after_close"] = files
	}()
	switch o.command {
	case "seed":
		fmt.Fprintf(os.Stderr, "Loading %s: %+v\n", o.backend, o.scale)
		err = tpcc.Load(ctx, store, o.scale, o.seed, o.batch)
		if err == nil {
			err = store.FinishLoad(ctx)
		}
	case "run":
		var runStore tpcc.Store = store
		var diagnostic *diagnosticStore
		var finishProfile func() error
		if o.profileDir != "" {
			finishProfile, err = startProfiles(o.profileDir)
			if err != nil {
				return report, err
			}
			diagnostic = &diagnosticStore{Store: store}
			runStore = diagnostic
		}
		var result tpcc.RunReport
		result, err = tpcc.Run(ctx, runStore, tpcc.RunConfig{Scale: o.scale, Seed: o.seed, Clients: o.clients,
			RunID: o.runID, MaxRetries: o.retries, Operations: o.ops, Duration: o.duration, Warmup: o.warmup})
		if finishProfile != nil {
			err = errors.Join(err, finishProfile())
			report["diagnostics"] = diagnostic.report()
			report["profile_scope"] = "warmup and measurement, excluding open and close; diagnostic overhead is included"
		}
		err = errors.Join(err, merge(report, result))
	case "validate":
		result, validationErr := tpcc.Validate(ctx, store, o.scale)
		err = errors.Join(validationErr, merge(report, result))
	}
	return report, err
}

func main() {
	o, err := parse(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	report, err := execute(ctx, o)
	stop()
	if report != nil {
		if err != nil {
			report["error"] = err.Error()
		}
		encoder := json.NewEncoder(os.Stdout)
		encoder.SetIndent("", "  ")
		err = errors.Join(err, encoder.Encode(report))
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
