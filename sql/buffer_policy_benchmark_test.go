//go:build research

package sql

import (
	stdsql "database/sql"
	"fmt"
	"math/rand/v2"
	"os"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nyan233/sokv"
)

// This exact fixture also builds against the original CLOCK worktree. Reflection
// only selects the optional experimental policy during untimed initialization.
func BenchmarkSQLBufferPolicy(b *testing.B) {
	for _, workload := range []string{"Point", "Mixed", "HotScan", "HotShift"} {
		b.Run(workload, func(b *testing.B) {
			const rowCount = 4096
			config := sokv.InstanceConfig{BufferPoolPages: 256, IOWorkers: 4, QueueDepth: 256}
			if policy := os.Getenv("SOKV_BUFFER_POLICY"); policy != "" {
				field := reflect.ValueOf(&config).Elem().FieldByName("BufferPoolPolicy")
				if !field.IsValid() {
					b.Fatal("selected policy unavailable in this build")
				}
				field.SetString(policy)
			}
			i, err := sokv.NewInstance(config)
			benchMust(b, err)
			b.Cleanup(func() { benchMust(b, i.Close()) })
			dir, err := os.MkdirTemp("", "sokv-sql-buffer-")
			benchMust(b, err)
			b.Logf("retained fixture: %s", dir)
			kv, err := i.Open(sokv.Config{RootDir: dir, Name: "bench", FlushInterval: time.Hour, VacuumInterval: -1, GroupCommitDelay: time.Microsecond, MaxWALBytes: 1 << 60})
			benchMust(b, err)
			db := stdsql.OpenDB(NewConnector(kv))
			b.Cleanup(func() { benchMust(b, db.Close()) })
			workers := runtime.GOMAXPROCS(0)
			db.SetMaxOpenConns(workers)
			payload := strings.Repeat("p", 512)
			for table := range 4 {
				_, err = db.Exec(fmt.Sprintf("CREATE TABLE messages%d (id INTEGER PRIMARY KEY, payload TEXT)", table))
				benchMust(b, err)
				for start := 0; start < rowCount; start += 128 {
					var values []string
					for n := start; n < start+128; n++ {
						values = append(values, fmt.Sprintf("(%d,'%s')", n, payload))
					}
					_, err = db.Exec(fmt.Sprintf("INSERT INTO messages%d VALUES %s", table, strings.Join(values, ",")))
					benchMust(b, err)
				}
			}
			var points, scans, updates [4]*stdsql.Stmt
			for table := range 4 {
				points[table], err = db.Prepare(fmt.Sprintf("SELECT payload FROM messages%d WHERE id=?", table))
				benchMust(b, err)
				scans[table], err = db.Prepare(fmt.Sprintf("SELECT id,payload FROM messages%d WHERE id>=? ORDER BY id LIMIT 64", table))
				benchMust(b, err)
				updates[table], err = db.Prepare(fmt.Sprintf("UPDATE messages%d SET payload=? WHERE id=?", table))
				benchMust(b, err)
				b.Cleanup(func() {
					benchMust(b, points[table].Close())
					benchMust(b, scans[table].Close())
					benchMust(b, updates[table].Close())
				})
			}
			point := func(table, key int) error {
				var value string
				if err := points[table].QueryRow(key).Scan(&value); err != nil {
					return err
				}
				if value != payload {
					return fmt.Errorf("invalid payload for %d/%d", table, key)
				}
				return nil
			}
			for range 4 {
				for table := range 4 {
					for key := range 512 {
						benchMust(b, point(table, key))
					}
				}
			}
			rngs := make([]*rand.Rand, workers)
			for own := range workers {
				rngs[own] = rand.New(rand.NewPCG(uint64(own), 83))
			}
			var samples []int64
			var sampleMu sync.Mutex
			before := kv.Stats()
			b.ReportAllocs()
			b.ResetTimer()
			for from := 0; from < (b.N+workers-1)/workers; from += 512 {
				var wg sync.WaitGroup
				for own := range workers {
					wg.Add(1)
					go func() {
						defer wg.Done()
						quota := b.N / workers
						if own < b.N%workers {
							quota++
						}
						table, rng := own%4, rngs[own]
						var localSamples []int64
						for n := from; n < min(from+512, quota); n++ {
							key := rng.IntN(rowCount/workers)*workers + own
							var start time.Time
							if (n+own*17)%31 == 0 {
								start = time.Now()
							}
							var err error
							if workload == "Mixed" && n%10 == 0 {
								var result stdsql.Result
								result, err = updates[table].Exec(payload, key)
								if err == nil {
									var count int64
									count, err = result.RowsAffected()
									if err == nil && count != 1 {
										err = fmt.Errorf("update affected %d rows", count)
									}
								}
							} else if (workload == "HotScan" || workload == "HotShift") && n%10 == 0 {
								first := 512 + (n/10*64)%(rowCount-512-64)
								var rows *stdsql.Rows
								rows, err = scans[table].Query(first)
								if err == nil {
									count := 0
									for rows.Next() {
										var id int
										var value string
										err = rows.Scan(&id, &value)
										if err != nil || id != first+count || value != payload {
											err = fmt.Errorf("invalid scan row %d: %v", count, err)
											break
										}
										count++
									}
									if err == nil {
										err = rows.Err()
									}
									_ = rows.Close()
									if err == nil && count != 64 {
										err = fmt.Errorf("scan returned %d rows", count)
									}
								}
							} else {
								if workload == "HotScan" || workload == "HotShift" {
									key = rng.IntN(512)
									if workload == "HotShift" && (n/512)%2 == 1 {
										key += 2048
									}
								}
								err = point(table, key)
							}
							if err != nil {
								b.Error(err)
								return
							}
							if !start.IsZero() {
								localSamples = append(localSamples, time.Since(start).Nanoseconds())
							}
						}
						sampleMu.Lock()
						samples = append(samples, localSamples...)
						sampleMu.Unlock()
					}()
				}
				wg.Wait()
			}
			b.StopTimer()
			slices.Sort(samples)
			if len(samples) > 0 {
				b.ReportMetric(float64(samples[(len(samples)-1)*99/100]), "p99-ns")
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
			b.ReportMetric(float64(kv.Stats().CacheMisses-before.CacheMisses)/float64(b.N), "misses/op")
		})
	}
}
