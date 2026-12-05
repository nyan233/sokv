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
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/nyan233/sokv"
)

type events struct {
	mu      sync.Mutex
	encoder *json.Encoder
	err     error
}

func (e *events) emit(event string, fields map[string]any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.err == nil {
		fields["event"], fields["time"] = event, time.Now().UTC()
		e.err = e.encoder.Encode(fields)
	}
}

type config struct {
	command, dir, name, root        string
	maxBytes, minFree               int64
	cachePages, workers, depth      int
	load                            loadOptions
	run                             runOptions
	clientCounts, pools, localities string
	rounds                          int
	maintenance                     string
	validateVacuum                  bool
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	output := &events{encoder: json.NewEncoder(os.Stdout)}
	cfg, err := parseConfig(os.Args[1:])
	if err == nil {
		err = runCommand(ctx, cfg, output)
	}
	if err = errors.Join(err, output.err); err != nil {
		output.emit("error", map[string]any{"command": cfg.command, "error": err.Error()})
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func parseConfig(args []string) (config, error) {
	var c config
	if len(args) == 0 {
		return c, errors.New("usage: sql-large <load|run|suite|validate|inspect> -dir PATH [options]")
	}
	c.command = args[0]
	flags := flag.NewFlagSet(c.command, flag.ContinueOnError)
	flags.StringVar(&c.dir, "dir", "", "private directory for the benchmark database")
	flags.StringVar(&c.name, "name", "large", "fixture's database name")
	flags.StringVar(&c.root, "artifact-root", "", "directory containing the database and this benchmark's logs and artifacts")
	flags.Int64Var(&c.maxBytes, "max-bytes", hardCapBytes, "maximum accounted artifact bytes")
	flags.Int64Var(&c.minFree, "min-free-bytes", minFreeBytes, "minimum free filesystem bytes")
	flags.IntVar(&c.cachePages, "cache-pages", 131072, "shared sokv cache pages")
	flags.IntVar(&c.workers, "io-workers", 4, "native sokv I/O workers")
	flags.IntVar(&c.depth, "queue-depth", 256, "native queue depth per worker")
	switch c.command {
	case "load":
		flags.Int64Var(&c.load.target, "target-data-bytes", 64*GiB, "minimum allocated and logical bytes of the data file")
		flags.Int64Var(&c.load.minPayload, "min-payload-bytes", 0, "minimum committed BLOB bytes, default above 32 GiB for a 64 GiB target")
		flags.IntVar(&c.load.layout.PayloadBytes, "payload-bytes", 64*KiB, "nominal large-family payload bytes")
		flags.Uint64Var(&c.load.layout.Seed, "seed", 1, "deterministic load seed")
		flags.IntVar(&c.load.batchRows, "batch-rows", 16, "maximum inserted rows per SQL transaction")
		flags.Int64Var(&c.load.pauseAt, "pause-at-data-bytes", 0, "optional calibration threshold before waiting for -proceed-file")
		flags.StringVar(&c.load.proceedFile, "proceed-file", "", "signal file within artifact-root for continuing after calibration")
		flags.BoolVar(&c.load.calibrationVacuum, "calibration-vacuum", false, "run guarded quiescent Vacuum before the calibration pause")
		flags.Int64Var(&c.load.vacuumWAL, "vacuum-wal-bytes", 16*GiB, "run guarded quiescent Vacuum at this WAL size, zero disables")
		flags.BoolVar(&c.load.vacuumAtEnd, "vacuum-at-end", false, "run guarded quiescent Vacuum before finishing the load")
	case "run", "suite":
		flags.StringVar(&c.maintenance, "maintenance", "default", "default engine background Vacuum or manual")
		flags.Uint64Var(&c.run.seed, "seed", 1, "deterministic request seed")
		flags.IntVar(&c.run.retries, "max-retries", 30, "maximum retries on transaction conflicts")
		flags.DurationVar(&c.run.warmup, "warmup", 5*time.Second, "warmup duration per sample")
		flags.DurationVar(&c.run.duration, "duration", 30*time.Second, "measurement duration per sample before draining")
		if c.command == "run" {
			flags.IntVar(&c.run.clients, "clients", 1, "number of concurrent clients")
			flags.StringVar(&c.run.pool, "pool", "split", "split or shared SQL connections")
			flags.StringVar(&c.run.locality, "locality", "hot", "hot or uniform base-row selection")
			flags.IntVar(&c.run.id, "run-id", 0, "unique run ID, zero allocates the next ID")
		} else {
			flags.StringVar(&c.clientCounts, "client-counts", "1,8", "comma-separated client counts")
			flags.StringVar(&c.pools, "pools", "split", "comma-separated split or shared SQL connection modes")
			flags.StringVar(&c.localities, "localities", "hot,uniform", "comma-separated base-row selection modes")
			flags.IntVar(&c.rounds, "rounds", 3, "number of times to run the matrix")
		}
	case "validate":
		flags.BoolVar(&c.validateVacuum, "vacuum", false, "time one guarded quiescent Vacuum after reopening")
	case "inspect":
	default:
		return c, fmt.Errorf("unknown command %q", c.command)
	}
	if err := flags.Parse(args[1:]); err != nil {
		return c, err
	}
	if flags.NArg() != 0 || c.dir == "" || c.name == "" || c.name == "." || c.name == ".." || filepath.Base(c.name) != c.name {
		return c, errors.New("specify -dir and a simple database name without positional arguments")
	}
	if c.maxBytes <= 0 || c.maxBytes > hardCapBytes || c.minFree < minFreeBytes || c.minFree > 1<<60 ||
		c.cachePages < 16 || c.cachePages > 1<<20 {
		return c, errors.New("max-bytes must be in 1..200000000000, min-free-bytes at least 34359738368, cache-pages in 16..1048576")
	}
	if c.command == "load" {
		l := c.load
		if l.target <= 0 || l.target >= c.maxBytes || l.layout.PayloadBytes < 1024 || l.layout.PayloadBytes > 4*MiB ||
			l.batchRows < 1 || l.batchRows > 256 || int64(l.layout.PayloadBytes)*int64(l.batchRows) > 64*MiB ||
			l.minPayload < 0 || l.minPayload >= c.maxBytes || l.pauseAt < 0 || l.pauseAt >= l.target ||
			(l.pauseAt > 0 && l.proceedFile == "") || l.vacuumWAL < 0 {
			return c, errors.New("invalid target, payload, batch, calibration or vacuum settings")
		}
		if l.target >= 64*GiB {
			c.load.minPayload = max(l.minPayload, 32*GiB+1)
		}
	}
	if c.root == "" {
		c.root = c.dir
	}
	return c, nil
}

func containsPath(root, child string) bool {
	path, err := filepath.Rel(root, child)
	return err == nil && path != ".." && !strings.HasPrefix(path, ".."+string(filepath.Separator))
}

func (c *config) normalizePaths() error {
	var err error
	if c.dir, err = filepath.Abs(c.dir); err != nil {
		return err
	}
	if c.root, err = filepath.Abs(c.root); err != nil {
		return err
	}
	if !containsPath(c.root, c.dir) {
		return errors.New("-artifact-root must contain -dir")
	}
	if c.command == "load" {
		if err := os.MkdirAll(c.dir, 0700); err != nil {
			return err
		}
	}
	if c.root, err = filepath.EvalSymlinks(c.root); err != nil {
		return err
	}
	if c.dir, err = filepath.EvalSymlinks(c.dir); err != nil {
		return err
	}
	if !containsPath(c.root, c.dir) {
		return errors.New("resolved -dir lies outside the artifact root")
	}
	if c.load.proceedFile != "" {
		if c.load.proceedFile, err = filepath.Abs(c.load.proceedFile); err != nil {
			return err
		}
		parent, err := filepath.EvalSymlinks(filepath.Dir(c.load.proceedFile))
		if err != nil {
			return err
		}
		c.load.proceedFile = filepath.Join(parent, filepath.Base(c.load.proceedFile))
		if !containsPath(c.root, c.load.proceedFile) {
			return errors.New("proceed file must be inside the artifact root")
		}
	}
	return nil
}

func runCommand(ctx context.Context, c config, output *events) (err error) {
	if err := c.normalizePaths(); err != nil {
		return err
	}
	cases, err := c.cases()
	if err != nil {
		return err
	}
	guard := &budgetGuard{root: c.root, dir: c.dir, name: c.name, cap: c.maxBytes, minFree: c.minFree,
		shutdownReserve: 512*MiB + 2*int64(c.cachePages)*sokv.PageSize}
	journalPath := filepath.Join(c.dir, c.name+".load-journal")
	j, err := openJournal(journalPath, c.command == "load" || c.command == "run" || c.command == "suite" || c.validateVacuum)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, j.file.Close()) }()
	guard.maintenanceDebt = j.maintenanceDebt
	if c.maintenance == "default" {
		// Allow a second WAL bank and the extra page images from freezing seed
		// rows added since our last quiescent load Vacuum.
		guard.autoBaseReserve = 512*MiB + (j.fixture.totalRows()-j.frozenRows)*4*sokv.PageSize
	}
	usage, err := guard.snapshot()
	if err != nil {
		return err
	}
	if c.command == "inspect" {
		output.emit("inspect", map[string]any{"fixture": j.fixture, "payload_bytes": j.fixture.payloadBytes(),
			"disk": usage, "pending": j.pending, "last_run_id": j.lastRunID, "frozen_rows": j.frozenRows})
		return nil
	}
	if !guard.fits(usage, usage.ReservedBytes+64*MiB) {
		return fmt.Errorf("%w before opening: artifacts=%d, free=%d", errBudget, usage.TotalBytes, usage.FreeBytes)
	}
	if j.name != "" && j.name != c.name {
		return errors.New("database name does not match load journal")
	}
	if c.command == "load" && j.name == "" {
		if usage.DataBytes != 0 || usage.WALBytes != 0 {
			return errors.New("refusing to load existing storage without its load journal")
		}
		if err := j.write(journalRecord{Event: "fixture", Name: c.name, Layout: &c.load.layout}); err != nil {
			return err
		}
	} else if j.name == "" || (j.schema && usage.DataBytes == 0) ||
		(c.command != "load" && (!j.schema || j.pending != nil)) {
		return errors.New("missing data file, unfinished load, or pending batch in the fixture")
	}
	instance, err := sokv.NewInstance(sokv.InstanceConfig{BufferPoolPages: c.cachePages, IOWorkers: c.workers, QueueDepth: c.depth})
	if err != nil {
		return err
	}
	defer func() {
		closeStart := time.Now()
		err = errors.Join(err, instance.Close())
		closeSeconds := time.Since(closeStart).Seconds()
		final, diskErr := guard.snapshot()
		err = errors.Join(err, diskErr)
		if diskErr == nil && (final.TotalBytes > guard.cap || final.FreeBytes < guard.minFree) {
			err = errors.Join(err, fmt.Errorf("%w after closing: artifacts=%d free=%d", errBudget, final.TotalBytes, final.FreeBytes))
		}
		output.emit("closed", map[string]any{"disk": final, "command": c.command, "seconds": closeSeconds})
	}()
	started := time.Now()
	dbConfig := sokv.Config{RootDir: c.dir, Name: c.name}
	if c.maintenance != "default" {
		dbConfig.VacuumInterval = -1
	}
	kv, err := instance.Open(dbConfig)
	if err != nil {
		return err
	}
	output.emit("opened", map[string]any{"command": c.command, "seconds": time.Since(started).Seconds(),
		"fixture": j.fixture, "disk": usage, "cache_pages": c.cachePages, "sokv": kv.Stats(),
		"io_workers": instance.Stats().IOWorkers, "queue_depth": instance.Stats().QueueDepth,
		"gomaxprocs": runtime.GOMAXPROCS(0), "go_version": runtime.Version(), "automatic_vacuum": c.maintenance == "default",
		"flush_interval_ms": 100, "max_artifact_bytes": c.maxBytes, "minimum_free_bytes": c.minFree})
	switch c.command {
	case "load":
		_, write, closePools := benchPools(kv, "split", 1)
		defer func() { err = errors.Join(err, closePools()) }()
		return load(ctx, kv, write, j, guard, c.load, output)
	case "run", "suite":
		for _, run := range cases {
			if err := runCase(ctx, kv, j, guard, run, output); err != nil {
				return err
			}
		}
		return nil
	default:
		if c.validateVacuum {
			if err := guardedVacuum(ctx, kv, j, guard, output); err != nil {
				return err
			}
		}
		read, _, closePools := benchPools(kv, "split", 1)
		defer func() { err = errors.Join(err, closePools()) }()
		started := time.Now()
		validation, err := validateFixture(ctx, read, j.fixture)
		if err == nil {
			err = verifyWitnesses(ctx, read, j.fixture.Layout, j.witnesses)
		}
		fields := map[string]any{"seconds": time.Since(started).Seconds(), "validation": validation, "write_witness_count": len(j.witnesses)}
		if err != nil {
			fields["error"] = err.Error()
		}
		output.emit("validation", fields)
		return err
	}
}

func (c config) cases() ([]runOptions, error) {
	if c.command != "run" && c.command != "suite" {
		return nil, nil
	}
	if c.run.retries < 0 || c.run.retries > 1000 || c.run.duration <= 0 || c.run.warmup < 0 || c.run.id < 0 {
		return nil, errors.New("invalid duration, warmup, retry limit or run ID")
	}
	if c.maintenance != "default" && c.maintenance != "manual" {
		return nil, errors.New("maintenance must be default or manual")
	}
	c.run.maintenance = c.maintenance
	legal := func(run runOptions) bool {
		return run.clients >= 1 && run.clients <= 128 && (run.pool == "split" || run.pool == "shared") &&
			(run.locality == "hot" || run.locality == "uniform")
	}
	if c.command == "run" {
		if !legal(c.run) {
			return nil, errors.New("clients must be 1–128, pool split or shared, locality hot or uniform")
		}
		c.run.round = 1
		return []runOptions{c.run}, nil
	}
	if c.rounds < 1 || c.rounds > 100 {
		return nil, errors.New("rounds must be 1–100")
	}
	var cases []runOptions
	for round := 1; round <= c.rounds; round++ {
		for _, locality := range strings.Split(c.localities, ",") {
			for _, count := range strings.Split(c.clientCounts, ",") {
				clients, err := strconv.Atoi(count)
				if err != nil {
					return nil, err
				}
				for _, pool := range strings.Split(c.pools, ",") {
					run := c.run
					run.round, run.clients, run.pool, run.locality = round, clients, pool, locality
					run.seed += uint64(round - 1)
					if !legal(run) {
						return nil, errors.New("clients must be 1–128, pool split or shared, locality hot or uniform")
					}
					cases = append(cases, run)
				}
			}
		}
	}
	return cases, nil
}
