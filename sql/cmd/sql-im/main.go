// sql-im exercises one SQL database shared by independent IM readers and writers.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/nyan233/sokv"
	sokvsql "github.com/nyan233/sokv/sql"
)

type events struct {
	mu      sync.Mutex
	encoder *json.Encoder
	err     error
}

func (e *events) emit(kind string, fields map[string]any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	fields["event"], fields["time"] = kind, time.Now().UTC()
	if e.err == nil {
		e.err = e.encoder.Encode(fields)
	}
}

type layout struct {
	Owners        int64 `json:"owners"`
	Contacts      int64 `json:"contacts_per_owner"`
	Conversations int64 `json:"conversations_per_owner"`
	Messages      int64 `json:"messages_per_conversation"`
}

func (l layout) conversations() int64 { return l.Owners * l.Conversations }
func (l layout) messages() int64      { return l.conversations() * l.Messages }

type config struct {
	command, root, dir, matrix, locality, maintenance, profile string
	layout                                                     layout
	cache, workers, batch, rounds, retries                     int
	warmup, duration                                           time.Duration
	vacuumRows                                                 int64
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	e := &events{encoder: json.NewEncoder(os.Stdout)}
	c, err := parse(os.Args[1:])
	if err == nil {
		err = command(ctx, c, e)
	}
	if err = errors.Join(err, e.err); err != nil {
		e.emit("error", map[string]any{"error": err.Error()})
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func parse(args []string) (config, error) {
	c := config{}
	if len(args) == 0 {
		return c, errors.New("usage: sql-im <load|run|validate> -artifact-root DIR")
	}
	c.command = args[0]
	f := flag.NewFlagSet(c.command, flag.ContinueOnError)
	f.StringVar(&c.root, "artifact-root", "", "owned directory containing all fixture files and logs")
	f.Int64Var(&c.layout.Owners, "owners", 10000, "number of accounts")
	f.Int64Var(&c.layout.Contacts, "contacts", 100, "contacts per account")
	f.Int64Var(&c.layout.Conversations, "conversations", 10, "conversations per account")
	f.Int64Var(&c.layout.Messages, "messages", 100, "seed messages per conversation")
	f.IntVar(&c.cache, "cache-pages", 131072, "shared 8 KiB cache pages")
	f.IntVar(&c.workers, "io-workers", 0, "I/O workers; zero uses logical CPU count")
	f.IntVar(&c.batch, "batch-rows", 256, "SQL insert batch rows")
	f.Int64Var(&c.vacuumRows, "vacuum-rows", 1000000, "quiescent maintenance after this many seed rows")
	f.StringVar(&c.matrix, "matrix", "8:0,8:2,32:0,32:8,64:0,64:16", "comma-separated reader:writer counts")
	f.StringVar(&c.locality, "locality", "hot", "hot (80% in first 1% of accounts) or uniform")
	f.StringVar(&c.maintenance, "maintenance", "default", "default or manual; applies to run")
	f.StringVar(&c.profile, "profile", "", "optional profile prefix within artifact root")
	f.IntVar(&c.rounds, "rounds", 3, "matrix repetitions, alternating forward/reverse order")
	f.IntVar(&c.retries, "max-retries", 16, "bounded retries of whole synthetic write transactions")
	f.DurationVar(&c.warmup, "warmup", 5*time.Second, "warmup per case")
	f.DurationVar(&c.duration, "duration", 30*time.Second, "measurement per case; in-flight requests drain")
	if err := f.Parse(args[1:]); err != nil {
		return c, err
	}
	if f.NArg() != 0 || c.root == "" || (c.command != "load" && c.command != "run" && c.command != "validate") {
		return c, errors.New("invalid command or missing artifact root")
	}
	if c.layout.Owners < 1 || c.layout.Owners > 100000 || c.layout.Contacts < 1 || c.layout.Contacts > 1000 || c.layout.Conversations < 1 || c.layout.Conversations > 100 || c.layout.Messages < 50 || c.layout.Messages > 10000 || c.layout.messages() > 100000000 || c.cache < 16 || c.cache > 1<<20 || c.batch < 1 || c.batch > 1024 || c.rounds < 1 || c.rounds > 20 || c.duration <= 0 || c.warmup < 0 || c.retries < 0 || c.retries > 100 || c.vacuumRows < 1 || c.vacuumRows > 1000000 {
		return c, errors.New("fixture or run options outside supported bounds")
	}
	if c.locality != "hot" && c.locality != "uniform" || c.maintenance != "default" && c.maintenance != "manual" {
		return c, errors.New("invalid locality or maintenance")
	}
	if c.profile != "" && filepath.Base(c.profile) != c.profile {
		return c, errors.New("profile must be a simple filename prefix")
	}
	var err error
	c.root, err = filepath.Abs(c.root)
	if err != nil {
		return c, err
	}
	c.root, err = filepath.EvalSymlinks(c.root)
	if err != nil {
		return c, err
	}
	c.dir = filepath.Join(c.root, "db")
	return c, nil
}

func command(ctx context.Context, c config, e *events) (err error) {
	if err = os.MkdirAll(c.dir, 0700); err != nil {
		return err
	}
	manifest := filepath.Join(c.root, "fixture.json")
	if c.command == "load" {
		if _, err = os.Stat(filepath.Join(c.dir, "im.data")); !errors.Is(err, os.ErrNotExist) {
			return errors.New("load requires a new fixture; existing data is never overwritten")
		}
	} else {
		b, readErr := os.ReadFile(manifest)
		if readErr != nil {
			return readErr
		}
		if err = json.Unmarshal(b, &c.layout); err != nil {
			return err
		}
	}
	g := &budgetGuard{root: c.root, dir: c.dir, name: "im", cap: hardCapBytes, minFree: minFreeBytes, shutdownReserve: 512*MiB + int64(c.cache)*2*sokv.PageSize}
	if c.command == "run" && c.maintenance == "default" {
		g.autoBaseReserve = 512 * MiB
	}
	_, release, err := g.reserve(64 * MiB)
	if err != nil {
		return err
	}
	release()
	instance, err := sokv.NewInstance(sokv.InstanceConfig{BufferPoolPages: c.cache, IOWorkers: c.workers, QueueDepth: 256})
	if err != nil {
		return err
	}
	defer func() {
		start := time.Now()
		closeErr := instance.Close()
		disk, diskErr := g.snapshot()
		err = errors.Join(err, closeErr, diskErr)
		e.emit("closed", map[string]any{"seconds": time.Since(start).Seconds(), "disk": disk, "error": errorText(closeErr)})
	}()
	dbconfig := sokv.Config{RootDir: c.dir, Name: "im"}
	if c.command != "run" || c.maintenance == "manual" {
		dbconfig.VacuumInterval = -1
	}
	start := time.Now()
	kv, err := instance.Open(dbconfig)
	if err != nil {
		return err
	}
	e.emit("opened", map[string]any{"seconds": time.Since(start).Seconds(), "layout": c.layout, "instance": instance.Stats(), "go": runtime.Version(), "gomaxprocs": runtime.GOMAXPROCS(0), "maintenance": c.maintenance, "command": c.command})
	if c.profile != "" {
		f, err := os.OpenFile(filepath.Join(c.root, c.profile+".cpu.pprof"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		if err = pprof.StartCPUProfile(f); err != nil {
			f.Close()
			return err
		}
		runtime.SetMutexProfileFraction(10)
		defer func() {
			pprof.StopCPUProfile()
			err = errors.Join(err, f.Close())
			mf, me := os.OpenFile(filepath.Join(c.root, c.profile+".mutex.pprof"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
			if me == nil {
				me = errors.Join(pprof.Lookup("mutex").WriteTo(mf, 0), mf.Close())
			}
			err = errors.Join(err, me)
			runtime.SetMutexProfileFraction(0)
		}()
	}
	switch c.command {
	case "load":
		db := sql.OpenDB(sokvsql.NewConnector(kv))
		defer db.Close()
		if err = load(ctx, db, kv, c, g, e); err != nil {
			return err
		}
		b, err := json.MarshalIndent(c.layout, "", "  ")
		if err != nil {
			return err
		}
		return os.WriteFile(manifest, append(b, '\n'), 0600)
	case "run":
		return suite(ctx, kv, c, g, e)
	default:
		db := sql.OpenDB(sokvsql.NewConnector(kv))
		defer db.Close()
		if err := validate(ctx, db, c.layout, e); err != nil {
			return err
		}
		return verifySaved(ctx, db, c.layout, c.root, e)
	}
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func matrix(s string) ([][2]int, error) {
	var out [][2]int
	for _, part := range strings.Split(s, ",") {
		var r, w int
		var extra string
		n, err := fmt.Sscanf(part, "%d:%d%s", &r, &w, &extra)
		if n != 2 || err != nil && n != 2 || r < 1 || r > 128 || w < 0 || w > 64 {
			return nil, fmt.Errorf("invalid reader:writer pair %q", part)
		}
		out = append(out, [2]int{r, w})
	}
	return out, nil
}
