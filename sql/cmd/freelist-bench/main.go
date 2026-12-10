// freelist-bench compares KV/SQL workloads using the same public storage APIs.
// Fixtures and results are retained; this command never deletes files.
package main

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nyan233/sokv"
	sokvsql "github.com/nyan233/sokv/sql"
)

type config struct {
	Mode, Layer, Case, Dir                                     string
	Tables, Live, Garbage, Workers, Transactions, Batch, Cache int
}

type result struct {
	Config                                                 config
	Go                                                     string
	OpenMS, WorkSeconds, OperationsPerSecond, P50MS, P99MS float64
	CheckpointMS                                           []float64
	VacuumMS, CloseMS, ReopenMS                            float64
	Before, After                                          sokv.Stats
	Reopened                                               sokv.Stats
	DataBytes                                              int64
	GCs                                                    uint32
	GCPauseMS                                              float64
}

type store struct {
	c                       config
	i                       *sokv.Instance
	kv                      *sokv.DB
	sql                     *sql.DB
	reads, inserts, updates []*sql.Stmt
	openMS                  float64
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}
func name(table int) string { return fmt.Sprintf("t%04d", table) }
func key(id int) []byte     { return binary.BigEndian.AppendUint64(nil, uint64(id)) }
func payload(size int, mark byte) []byte {
	b := make([]byte, size)
	rng := rand.New(rand.NewPCG(371, 117))
	for i := range b {
		b[i] = byte(rng.Uint32())
	}
	b[0] = mark
	return b
}

func open(c config) *store {
	policy := sokv.BufferS3FIFO
	if c.Layer == "sql" {
		policy = sokv.BufferCLOCK
	}
	i, err := sokv.NewInstance(sokv.InstanceConfig{BufferPoolPages: c.Cache, BufferPoolPolicy: policy, IOWorkers: 4, QueueDepth: 256})
	check(err)
	s := &store{c: c, i: i}
	start := time.Now()
	s.kv, err = i.Open(s.dbConfig())
	check(err)
	s.openMS = float64(time.Since(start)) / float64(time.Millisecond)
	if c.Layer == "sql" {
		s.sql = sql.OpenDB(sokvsql.NewConnector(s.kv))
		s.sql.SetMaxOpenConns(c.Workers)
		s.sql.SetMaxIdleConns(c.Workers)
	}
	return s
}

func (s *store) dbConfig() sokv.Config {
	return sokv.Config{RootDir: s.c.Dir, Name: "bench", GroupCommitDelay: 200 * time.Microsecond, FlushInterval: time.Hour, VacuumInterval: -1, MaxWALBytes: 1 << 60}
}

func (s *store) prepare() {
	if s.sql == nil {
		return
	}
	s.reads = make([]*sql.Stmt, s.c.Tables)
	s.inserts = make([]*sql.Stmt, s.c.Tables)
	s.updates = make([]*sql.Stmt, s.c.Tables)
	for table := range s.c.Tables {
		var err error
		s.reads[table], err = s.sql.Prepare("SELECT payload FROM " + name(table) + " WHERE id=?")
		check(err)
		s.inserts[table], err = s.sql.Prepare("INSERT INTO " + name(table) + " VALUES (?, ?, ?)")
		check(err)
		s.updates[table], err = s.sql.Prepare("UPDATE " + name(table) + " SET payload=? WHERE id=?")
		check(err)
	}
}

func (s *store) create() {
	if s.sql == nil {
		tx, err := s.kv.Begin(context.Background(), false)
		check(err)
		for table := range s.c.Tables {
			_, err = tx.CreateBucket([]byte(name(table)))
			check(err)
		}
		check(tx.Commit())
		return
	}
	for table := range s.c.Tables {
		_, err := s.sql.Exec("CREATE TABLE " + name(table) + " (id INTEGER PRIMARY KEY, tag INTEGER NOT NULL, payload BLOB NOT NULL)")
		check(err)
		_, err = s.sql.Exec("CREATE INDEX ix_" + name(table) + " ON " + name(table) + " (tag)")
		check(err)
	}
}

func (s *store) insert(table, first, count int, value []byte) error {
	if s.sql == nil {
		tx, err := s.kv.Begin(context.Background(), false)
		if err != nil {
			return err
		}
		defer tx.Close()
		b, err := tx.Bucket([]byte(name(table)))
		if err != nil {
			return err
		}
		for id := first; id < first+count; id++ {
			if _, err = b.Put(key(id), value); err != nil {
				return err
			}
		}
		return tx.Commit()
	}
	tx, err := s.sql.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt := tx.Stmt(s.inserts[table])
	defer stmt.Close()
	for id := first; id < first+count; id++ {
		if _, err = stmt.Exec(id, id%32, value); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *store) erase(table int) error {
	if s.sql == nil {
		tx, err := s.kv.Begin(context.Background(), false)
		if err != nil {
			return err
		}
		defer tx.Close()
		b, err := tx.Bucket([]byte(name(table)))
		if err != nil {
			return err
		}
		for id := s.c.Live; id < s.c.Live+s.c.Garbage; id++ {
			_, found, err := b.Delete(key(id))
			if err != nil {
				return err
			}
			if !found {
				return errors.New("delete missed seed row")
			}
		}
		return tx.Commit()
	}
	r, err := s.sql.Exec("DELETE FROM "+name(table)+" WHERE id>=?", s.c.Live)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err == nil && n != int64(s.c.Garbage) {
		return fmt.Errorf("deleted %d rows", n)
	}
	return err
}

// Each caller owns disjoint tables. Mixed transactions issue twelve point reads
// and four updates per 16-row batch, without conflict retries or shared hot keys.
func (s *store) readMix(table, serial int, mixed bool, value []byte) error {
	if s.sql == nil {
		tx, err := s.kv.Begin(context.Background(), !mixed)
		if err != nil {
			return err
		}
		defer tx.Close()
		b, err := tx.Bucket([]byte(name(table)))
		if err != nil {
			return err
		}
		for j := range s.c.Batch {
			id := (serial*s.c.Batch + j) % s.c.Live
			if mixed && j%4 == 0 {
				_, err = b.Put(key(id), value)
			} else {
				var got []byte
				var found bool
				got, found, err = b.Get(key(id))
				if err == nil && (!found || len(got) != 512) {
					return errors.New("invalid point read")
				}
			}
			if err != nil {
				return err
			}
		}
		if mixed {
			return tx.Commit()
		}
		return tx.Close()
	}
	tx, err := s.sql.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: !mixed})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	read := tx.Stmt(s.reads[table])
	defer read.Close()
	var update *sql.Stmt
	if mixed {
		update = tx.Stmt(s.updates[table])
		defer update.Close()
	}
	for j := range s.c.Batch {
		id := (serial*s.c.Batch + j) % s.c.Live
		if mixed && j%4 == 0 {
			var r sql.Result
			r, err = update.Exec(value, id)
			if err == nil {
				var n int64
				n, err = r.RowsAffected()
				if err == nil && n != 1 {
					return errors.New("update missed row")
				}
			}
		} else {
			var got []byte
			err = read.QueryRow(id).Scan(&got)
			if err == nil && len(got) != 512 {
				return errors.New("invalid SQL point read")
			}
		}
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *store) warm() {
	var wg sync.WaitGroup
	for w := range s.c.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for table := w; table < s.c.Tables; table += s.c.Workers {
				check(s.readMix(table, 0, false, nil))
			}
		}()
	}
	wg.Wait()
}

func (s *store) closeSQL() {
	for _, group := range [][]*sql.Stmt{s.reads, s.inserts, s.updates} {
		for _, stmt := range group {
			check(stmt.Close())
		}
	}
	if s.sql != nil {
		check(s.sql.Close())
	}
}

func (s *store) finish(r *result) {
	s.closeSQL()
	start := time.Now()
	check(s.kv.Close())
	r.CloseMS = float64(time.Since(start)) / float64(time.Millisecond)
	info, err := os.Stat(filepath.Join(s.c.Dir, "bench.data"))
	check(err)
	r.DataBytes = info.Size()
	start = time.Now()
	db, err := s.i.Open(s.dbConfig())
	check(err)
	r.ReopenMS = float64(time.Since(start)) / float64(time.Millisecond)
	r.Reopened = db.Stats()
	if s.c.Layer == "sql" {
		dbSQL := sql.OpenDB(sokvsql.NewConnector(db))
		var got []byte
		check(dbSQL.QueryRow("SELECT payload FROM t0000 WHERE id=0").Scan(&got))
		if len(got) != 512 {
			panic("reopen SQL validation")
		}
		check(dbSQL.Close())
	} else {
		tx, err := db.Begin(context.Background(), true)
		check(err)
		b, err := tx.Bucket([]byte("t0000"))
		check(err)
		got, found, err := b.Get(key(0))
		check(err)
		if !found || len(got) != 512 {
			panic("reopen KV validation")
		}
		check(tx.Close())
	}
	check(s.i.Close())
}

func (s *store) seed() result {
	s.create()
	s.prepare()
	small, big := payload(512, 1), payload(8192, 2)
	var wg sync.WaitGroup
	var complete atomic.Int64
	start := time.Now()
	for w := range s.c.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for table := w; table < s.c.Tables; table += s.c.Workers {
				check(s.insert(table, 0, s.c.Live, small))
				check(s.insert(table, s.c.Live, s.c.Garbage, big))
				check(s.erase(table))
				if n := complete.Add(1); n%100 == 0 {
					fmt.Fprintf(os.Stderr, "seed %s %d/%d tables %.1fs\n", s.c.Layer, n, s.c.Tables, time.Since(start).Seconds())
				}
			}
		}()
	}
	wg.Wait()
	startVac := time.Now()
	stats, err := s.kv.Vacuum()
	check(err)
	fmt.Fprintf(os.Stderr, "vacuum free=%d reclaimed=%d duration=%s\n", stats.FreePages, stats.ReclaimedPages, time.Since(startVac))
	if stats.FreePages < s.c.Tables*s.c.Garbage {
		panic("fixture did not create whole free pages")
	}
	r := result{Config: s.c, Go: runtime.Version(), After: s.kv.Stats(), WorkSeconds: time.Since(start).Seconds()}
	s.finish(&r)
	return r
}

func (s *store) verify() {
	inserted := s.c.Case == "write" || s.c.Case == "reuse"
	for table := range s.c.Tables {
		want := s.c.Live
		if inserted {
			own := table % s.c.Workers
			for serial := range s.c.Transactions / s.c.Workers {
				if own+(serial*17)%(s.c.Tables/s.c.Workers)*s.c.Workers == table {
					want += s.c.Batch
				}
			}
		}
		if s.sql != nil {
			var n int
			check(s.sql.QueryRow("SELECT COUNT(*) FROM " + name(table)).Scan(&n))
			if n != want {
				panic(fmt.Sprintf("SQL table %d rows=%d want=%d", table, n, want))
			}
		} else {
			tx, err := s.kv.Begin(context.Background(), true)
			check(err)
			b, err := tx.Bucket([]byte(name(table)))
			check(err)
			rows, err := b.Scan(nil, nil)
			check(err)
			if len(rows) != want {
				panic(fmt.Sprintf("KV table %d rows=%d want=%d", table, len(rows), want))
			}
			for _, row := range rows {
				if len(row.Value) != 512 && !(s.c.Case == "reuse" && len(row.Value) == 8192) {
					panic("invalid stored value size")
				}
			}
			check(tx.Close())
		}
	}
}

func (s *store) run() result {
	s.prepare()
	s.warm()
	runtime.GC()
	r := result{Config: s.c, Go: runtime.Version(), OpenMS: s.openMS, Before: s.kv.Stats()}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	start := time.Now()
	if s.c.Case == "maintenance" {
		for range 12 {
			t := time.Now()
			check(s.kv.Checkpoint())
			r.CheckpointMS = append(r.CheckpointMS, float64(time.Since(t))/float64(time.Millisecond))
		}
		t := time.Now()
		_, err := s.kv.Vacuum()
		check(err)
		r.VacuumMS = float64(time.Since(t)) / float64(time.Millisecond)
	} else {
		samples := make([]float64, s.c.Transactions)
		value := payload(512, 3)
		if s.c.Case == "reuse" {
			value = payload(8192, 4)
		}
		requests, checkpointDone := make(chan struct{}, s.c.Transactions/256+1), make(chan struct{})
		go func() {
			defer close(checkpointDone)
			for range requests {
				t := time.Now()
				check(s.kv.Checkpoint())
				r.CheckpointMS = append(r.CheckpointMS, float64(time.Since(t))/float64(time.Millisecond))
			}
		}()
		var wg sync.WaitGroup
		var complete atomic.Int64
		for own := range s.c.Workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for serial := range s.c.Transactions / s.c.Workers {
					table := own + (serial*17)%(s.c.Tables/s.c.Workers)*s.c.Workers
					t := time.Now()
					if s.c.Case == "write" || s.c.Case == "reuse" {
						check(s.insert(table, s.c.Live+s.c.Garbage+serial*s.c.Batch, s.c.Batch, value))
					} else {
						check(s.readMix(table, serial, s.c.Case != "read", value))
					}
					samples[own*(s.c.Transactions/s.c.Workers)+serial] = float64(time.Since(t)) / float64(time.Millisecond)
					if n := complete.Add(1); s.c.Case == "mixed-checkpoint" && n%256 == 0 {
						requests <- struct{}{}
					}
				}
			}()
		}
		wg.Wait()
		close(requests)
		<-checkpointDone
		r.WorkSeconds = time.Since(start).Seconds()
		slices.Sort(samples)
		r.P50MS, r.P99MS = samples[(len(samples)-1)/2], samples[(len(samples)-1)*99/100]
		r.OperationsPerSecond = float64(s.c.Transactions*s.c.Batch) / r.WorkSeconds
	}
	if r.WorkSeconds == 0 {
		r.WorkSeconds = time.Since(start).Seconds()
	}
	r.After = s.kv.Stats()
	runtime.ReadMemStats(&after)
	r.GCs = after.NumGC - before.NumGC
	r.GCPauseMS = float64(after.PauseTotalNs-before.PauseTotalNs) / float64(time.Millisecond)
	if s.c.Case == "mixed-checkpoint" && len(r.CheckpointMS) != s.c.Transactions/256 {
		panic("checkpoint count mismatch")
	}
	s.verify()
	s.finish(&r)
	return r
}

func main() {
	c := config{}
	flag.StringVar(&c.Mode, "mode", "run", "seed, convert, or run")
	flag.StringVar(&c.Layer, "layer", "kv", "kv or sql")
	flag.StringVar(&c.Case, "case", "mixed", "read, write, reuse, mixed, mixed-checkpoint, maintenance")
	flag.StringVar(&c.Dir, "dir", "", "database artifact directory")
	flag.IntVar(&c.Tables, "tables", 1000, "number of buckets/tables")
	flag.IntVar(&c.Live, "live", 16, "live seed rows per table")
	flag.IntVar(&c.Garbage, "garbage", 64, "deleted 8KiB rows per table")
	flag.IntVar(&c.Workers, "workers", 8, "concurrent callers")
	flag.IntVar(&c.Transactions, "transactions", 4096, "fixed transaction count")
	flag.IntVar(&c.Batch, "batch", 16, "operations per transaction")
	flag.IntVar(&c.Cache, "cache-pages", 131072, "shared 8KiB cache pages")
	flag.Parse()
	if c.Dir == "" || (c.Layer != "kv" && c.Layer != "sql") || c.Workers < 1 || c.Tables < 1 || c.Tables%c.Workers != 0 || c.Transactions < 1 || c.Transactions%c.Workers != 0 || c.Batch < 1 || c.Live < 1 || c.Garbage < 1 {
		panic("invalid options")
	}
	if !slices.Contains([]string{"seed", "convert", "run"}, c.Mode) || !slices.Contains([]string{"read", "write", "reuse", "mixed", "mixed-checkpoint", "maintenance"}, c.Case) {
		panic("invalid mode/case")
	}
	check(os.MkdirAll(c.Dir, 0700))
	if c.Mode == "seed" {
		if _, err := os.Stat(filepath.Join(c.Dir, "bench.data")); !errors.Is(err, os.ErrNotExist) {
			panic("seed requires a new directory")
		}
	}
	s := open(c)
	var r result
	switch c.Mode {
	case "seed":
		r = s.seed()
	case "convert":
		r = result{Config: c, Go: runtime.Version(), Before: s.kv.Stats()}
		s.finish(&r)
	default:
		r = s.run()
	}
	check(json.NewEncoder(os.Stdout).Encode(r))
}
