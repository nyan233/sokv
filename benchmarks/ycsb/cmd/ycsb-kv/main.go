// ycsb-kv runs the upstream go-ycsb client/core workload with embedded KV bindings.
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
	"sync/atomic"
	"time"

	"github.com/magiconair/properties"
	"github.com/nyan233/sokv/benchmarks/ycsb/bindings"
	"github.com/pingcap/go-ycsb/pkg/client"
	"github.com/pingcap/go-ycsb/pkg/measurement"
	"github.com/pingcap/go-ycsb/pkg/prop"
	"github.com/pingcap/go-ycsb/pkg/util"
	_ "github.com/pingcap/go-ycsb/pkg/workload"
	"github.com/pingcap/go-ycsb/pkg/ycsb"
)

type stringsFlag []string

func (s *stringsFlag) String() string     { return strings.Join(*s, ",") }
func (s *stringsFlag) Set(v string) error { *s = append(*s, v); return nil }

type auditedWorkload struct {
	ycsb.Workload
	cancel                     context.CancelFunc
	attempted, success, failed atomic.Uint64
	mu                         sync.Mutex
	first                      error
}

func (a *auditedWorkload) record(err error) error {
	a.attempted.Add(1)
	if err == nil {
		a.success.Add(1)
	} else {
		a.failed.Add(1)
		a.mu.Lock()
		if a.first == nil {
			a.first = err
		}
		a.mu.Unlock()
		a.cancel()
	}
	return err
}
func (a *auditedWorkload) DoInsert(ctx context.Context, db ycsb.DB) error {
	return a.record(a.Workload.DoInsert(ctx, db))
}
func (a *auditedWorkload) DoTransaction(ctx context.Context, db ycsb.DB) error {
	return a.record(a.Workload.DoTransaction(ctx, db))
}

type summary struct {
	Engine, Phase                                  string
	Properties                                     map[string]string
	Seconds                                        float64
	Attempted, Successful, Errors, ConflictRetries uint64
	LogicalOpsPerSecond                            float64
	GoVersion                                      string
	GOMAXPROCS                                     int
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	if len(os.Args) < 3 {
		return errors.New("usage: ycsb-kv load|run|verify sokv|bbolt|badger|pebble -P workload -p dir=NEW_DIRECTORY [-p key=value] [-summary FILE]")
	}
	phase, engine := os.Args[1], os.Args[2]
	if phase != "load" && phase != "run" && phase != "verify" {
		return errors.New("unknown phase")
	}
	flags := flag.NewFlagSet("ycsb-kv", flag.ContinueOnError)
	var files, values stringsFlag
	flags.Var(&files, "P", "properties file (repeatable)")
	flags.Var(&values, "p", "key=value override (repeatable)")
	output := flags.String("summary", "", "write JSON summary (must not exist)")
	if err := flags.Parse(os.Args[3:]); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	p := properties.NewProperties()
	for _, path := range files {
		q, err := properties.LoadFile(path, properties.UTF8)
		if err != nil {
			return err
		}
		for k, v := range q.Map() {
			if _, _, err = p.Set(k, v); err != nil {
				return err
			}
		}
	}
	for _, v := range values {
		k, value, ok := strings.Cut(v, "=")
		if !ok {
			return fmt.Errorf("bad property %q", v)
		}
		if _, _, err := p.Set(k, value); err != nil {
			return err
		}
	}
	dir := p.GetString("dir", "")
	if dir == "" {
		return errors.New("dir is required")
	}
	records, operations, threads := p.GetInt64(prop.RecordCount, 0), p.GetInt64(prop.OperationCount, 0), p.GetInt(prop.ThreadCount, 1)
	if records < 1 || threads < 1 || p.GetInt("cache_mib", 32) < 1 {
		return errors.New("positive recordcount, threadcount and cache_mib required")
	}
	if p.GetInt(prop.BatchSize, 1) != 1 || p.GetInt64(prop.WarmUpTime, 0) != 0 {
		return errors.New("this runner requires batchsize=1 and warmuptime=0; use a separate warm-up phase")
	}
	expected := operations
	if phase == "load" {
		expected = records
	}
	if phase != "verify" && expected < int64(threads) {
		return errors.New("operation count must be >= thread count")
	}
	if phase == "load" {
		if _, err := os.Stat(dir); err == nil {
			return errors.New("load refuses an existing directory")
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	} else if st, err := os.Stat(dir); err != nil || !st.IsDir() {
		return fmt.Errorf("existing database directory required: %s", dir)
	}
	var summaryFile *os.File
	if *output != "" {
		var err error
		summaryFile, err = os.OpenFile(*output, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		defer summaryFile.Close()
	}
	for k, v := range map[string]string{prop.DoTransactions: strconv.FormatBool(phase != "load"), prop.Command: phase, "outputstyle": "json", "measurementtype": "histogram", prop.LogInterval: "3600"} {
		p.MustSet(k, v)
	}
	// No network/debug server, destructive dropdata option, or relational imports.
	if p.GetBool("dropdata", false) {
		return errors.New("dropdata is forbidden")
	}
	fmt.Printf("PROPERTIES %s\n", p.String())
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	db, err := bindings.Open(engine, p)
	if err != nil {
		return err
	}
	if phase == "verify" {
		err = verify(ctx, db, p)
		return errors.Join(err, db.Close())
	}
	if p.GetBool("verify_before_run", false) && phase == "run" {
		if err := verify(ctx, db, p); err != nil {
			return errors.Join(err, db.Close())
		}
	}
	measurement.InitMeasure(p)
	creator := ycsb.GetWorkloadCreator(p.GetString(prop.Workload, "core"))
	if creator == nil {
		db.Close()
		return errors.New("unknown workload")
	}
	workload, err := creator.Create(p)
	if err != nil {
		db.Close()
		return err
	}
	audit := &auditedWorkload{Workload: workload, cancel: cancel}
	start := time.Now()
	client.NewClient(p, audit, client.DbWrapper{DB: db}).Run(ctx)
	elapsed := time.Since(start).Seconds()
	measurement.Output()
	result := summary{Engine: engine, Phase: phase, Properties: p.Map(), Seconds: elapsed, Attempted: audit.attempted.Load(), Successful: audit.success.Load(), Errors: audit.failed.Load(), ConflictRetries: db.Retries.Load(), LogicalOpsPerSecond: float64(audit.success.Load()) / elapsed, GoVersion: runtime.Version(), GOMAXPROCS: runtime.GOMAXPROCS(0)}
	b, _ := json.Marshal(result)
	fmt.Printf("RESULT %s\n", b)
	closeErr := errors.Join(db.Close(), workload.Close())
	audit.mu.Lock()
	first := audit.first
	audit.mu.Unlock()
	err = errors.Join(first, closeErr, ctx.Err())
	if result.Successful != uint64(expected) {
		err = errors.Join(err, fmt.Errorf("completed %d of %d operations", result.Successful, expected))
	}
	// A JSON result is only emitted to the success artifact after close succeeds.
	if summaryFile != nil && err == nil {
		err = json.NewEncoder(summaryFile).Encode(result)
	}
	return err
}
func verify(ctx context.Context, db ycsb.DB, p *properties.Properties) error {
	count := p.GetInt64(prop.RecordCount, 0)
	fieldCount := p.GetInt(prop.FieldCount, 10)
	fieldLength := p.GetInt(prop.FieldLength, 100)
	table := p.GetString(prop.TableName, prop.TableNameDefault)
	prefix := p.GetString(prop.KeyPrefix, prop.KeyPrefixDefault)
	padding := p.GetInt(prop.ZeroPadding, 1)
	ordered := p.GetString(prop.InsertOrder, prop.InsertOrderDefault) == "ordered"
	for i := range count {
		keyNum := i
		if !ordered {
			keyNum = util.Hash64(keyNum)
		}
		key := fmt.Sprintf("%s%0[3]*[2]d", prefix, keyNum, padding)
		row, err := db.Read(ctx, table, key, nil)
		if err != nil {
			return fmt.Errorf("verify %s: %w", key, err)
		}
		if len(row) != fieldCount {
			return fmt.Errorf("verify %s: %d fields", key, len(row))
		}
		for j := range fieldCount {
			if len(row[fmt.Sprintf("field%d", j)]) != fieldLength {
				return fmt.Errorf("verify %s field%d length", key, j)
			}
		}
	}
	fmt.Printf("VERIFIED %d records in %s\n", count, filepath.Clean(p.GetString("dir", "")))
	return nil
}
