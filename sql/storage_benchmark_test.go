package sql

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nyan233/sokv"
)

const storageBenchDDL = `(id INTEGER PRIMARY KEY, name TEXT NOT NULL, score REAL NOT NULL, enabled BOOLEAN NOT NULL, payload BLOB, note TEXT)`

func benchMust(b *testing.B, err error) {
	b.Helper()
	if err != nil {
		b.Fatal(err)
	}
}
func storageBenchRow(id int, blobSize int) []driver.Value {
	payload := make([]byte, blobSize)
	rng := rand.New(rand.NewPCG(uint64(id)+1, 0x94d049bb133111eb))
	for i := range payload {
		payload[i] = byte(rng.Uint32())
	}
	return []driver.Value{int64(id), fmt.Sprintf("user-%08d/测试", id), 12345.625, true, payload, "line one\n\"quoted\"\\text"}
}
func storageBenchSchema(b *testing.B) *schema {
	b.Helper()
	p, err := compileSQL("CREATE TABLE bench " + storageBenchDDL)
	benchMust(b, err)
	s, err := buildSchema(p, nil)
	benchMust(b, err)
	return s
}

// The same file is copied byte-for-byte into the JSON baseline worktree. These
// benchmarks call the existing codec/storage interfaces, not a JSON imitation.
func BenchmarkSQLRowCodec(b *testing.B) {
	for _, size := range []int{64, 1024, 8192} {
		b.Run(fmt.Sprintf("blob%d", size), func(b *testing.B) {
			s := storageBenchSchema(b)
			row := storageBenchRow(42, size)
			encoded, err := encodeRow(s, row)
			benchMust(b, err)
			for _, operation := range []string{"encode", "decode"} {
				b.Run(operation, func(b *testing.B) {
					b.ReportAllocs()
					b.SetBytes(int64(size + len(row[1].(string)) + len(row[5].(string)) + 17))
					b.ResetTimer()
					for range b.N {
						if operation == "encode" {
							data, err := encodeRow(s, row)
							if err != nil || len(data) != len(encoded) {
								b.Fatalf("encode: len=%d error=%v", len(data), err)
							}
						} else {
							data, err := decodeRow(s, encoded)
							if err != nil || data[0] != int64(42) || len(data[4].([]byte)) != size {
								b.Fatalf("decode: %v", err)
							}
						}
					}
					b.StopTimer()
					b.ReportMetric(float64(len(encoded)), "encoded-B/row")
				})
			}
		})
	}
}

func storageBenchDB(b *testing.B) (*stdsql.DB, *sokv.DB, string) {
	b.Helper()
	dir, err := os.MkdirTemp(os.Getenv("SOKV_SQL_BENCH_ROOT"), "sql-storage-")
	benchMust(b, err)
	b.Logf("retained fixture: %s", dir)
	instance, err := sokv.NewInstance(sokv.InstanceConfig{BufferPoolPages: 4096, IOWorkers: 4, QueueDepth: 256})
	benchMust(b, err)
	b.Cleanup(func() { benchMust(b, instance.Close()) })
	kv, err := instance.Open(sokv.Config{RootDir: dir, Name: "bench", GroupCommitDelay: 200 * time.Microsecond, FlushInterval: time.Hour, VacuumInterval: -1, MaxWALBytes: 1 << 60})
	benchMust(b, err)
	db := stdsql.OpenDB(NewConnector(kv))
	db.SetMaxOpenConns(runtime.GOMAXPROCS(0))
	b.Cleanup(func() { benchMust(b, db.Close()) })
	return db, kv, dir
}
func storageBenchCreate(b *testing.B, db *stdsql.DB, table string) *stdsql.Stmt {
	b.Helper()
	_, err := db.Exec("CREATE TABLE " + table + " " + storageBenchDDL)
	benchMust(b, err)
	stmt, err := db.Prepare("INSERT INTO " + table + " VALUES (?, ?, ?, ?, ?, ?)")
	benchMust(b, err)
	b.Cleanup(func() { benchMust(b, stmt.Close()) })
	return stmt
}
func storageBenchInsert(stmt *stdsql.Stmt, row []driver.Value) error {
	_, err := stmt.Exec(row[0], row[1], row[2], row[3], row[4], row[5])
	return err
}
func storageBenchSeed(b *testing.B, db *stdsql.DB, insert *stdsql.Stmt) {
	b.Helper()
	tx, err := db.Begin()
	benchMust(b, err)
	defer tx.Rollback()
	stmt := tx.Stmt(insert)
	defer stmt.Close()
	for i := range 512 {
		benchMust(b, storageBenchInsert(stmt, storageBenchRow(i, 1024)))
	}
	benchMust(b, tx.Commit())
}
func storageBenchScan(stmt *stdsql.Stmt) error {
	rows, err := stmt.Query()
	if err != nil {
		return err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var id int64
		var name, note string
		var score float64
		var enabled bool
		var blob []byte
		if err = rows.Scan(&id, &name, &score, &enabled, &blob, &note); err != nil {
			return err
		}
		if id != int64(n) || len(blob) != 1024 || !enabled || score != 12345.625 {
			return fmt.Errorf("unexpected row %d", id)
		}
		n++
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if n != 512 {
		return fmt.Errorf("row count %d", n)
	}
	return nil
}
func storageBenchFiles(b *testing.B, db *stdsql.DB, kv *sokv.DB, dir string) {
	b.Helper()
	benchMust(b, db.Close())
	benchMust(b, kv.Close())
	info, err := os.Stat(filepath.Join(dir, "bench.data"))
	benchMust(b, err)
	b.ReportMetric(float64(info.Size()), "data-file-B")
	var wal int64
	for _, name := range []string{"bench.wal", "bench.wal.alt", "bench.control"} {
		info, err := os.Stat(filepath.Join(dir, name))
		benchMust(b, err)
		wal += info.Size()
	}
	b.ReportMetric(float64(wal), "wal-files-B")
}

func BenchmarkSQLCatalogDecode(b *testing.B) {
	db, kv, _ := storageBenchDB(b)
	storageBenchCreate(b, db, "bench")
	tx, err := kv.Begin(context.Background(), true)
	benchMust(b, err)
	data, found, err := tx.Get(catalogKey("bench"))
	benchMust(b, err)
	if !found {
		b.Fatal("missing catalog")
	}
	benchMust(b, tx.Close())
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		s, err := decodeSchema(data)
		if err != nil || len(s.Columns) != 6 {
			b.Fatalf("decode: %v", err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(len(data)), "encoded-B/schema")
}

func BenchmarkSQLStorage(b *testing.B) {
	for _, operation := range []string{"scan512", "parallel_scan512", "durable_insert1", "durable_insert32", "update512", "parallel_insert_tables"} {
		b.Run(operation, func(b *testing.B) {
			db, kv, dir := storageBenchDB(b)
			insert := storageBenchCreate(b, db, "bench")
			switch operation {
			case "scan512", "parallel_scan512":
				storageBenchSeed(b, db, insert)
				stmt, err := db.Prepare("SELECT * FROM bench ORDER BY id")
				benchMust(b, err)
				defer stmt.Close()
				benchMust(b, storageBenchScan(stmt)) // Warm the identical logical dataset.
				b.ReportAllocs()
				b.ResetTimer()
				if operation == "scan512" {
					for range b.N {
						benchMust(b, storageBenchScan(stmt))
					}
				} else {
					b.RunParallel(func(pb *testing.PB) {
						for pb.Next() {
							if err := storageBenchScan(stmt); err != nil {
								b.Error(err)
								return
							}
						}
					})
				}
			case "durable_insert1", "durable_insert32":
				batch := 1
				if operation == "durable_insert32" {
					batch = 32
				}
				values := make([][]driver.Value, b.N*batch)
				for i := range values {
					values[i] = storageBenchRow(i, 1024)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if batch == 1 {
						benchMust(b, storageBenchInsert(insert, values[i]))
						continue
					}
					tx, err := db.Begin()
					benchMust(b, err)
					stmt := tx.Stmt(insert)
					for j := range batch {
						if err = storageBenchInsert(stmt, values[i*batch+j]); err != nil {
							_ = stmt.Close()
							_ = tx.Rollback()
							b.Fatal(err)
						}
					}
					benchMust(b, stmt.Close())
					benchMust(b, tx.Commit())
				}
			case "update512":
				storageBenchSeed(b, db, insert)
				stmt, err := db.Prepare("UPDATE bench SET score = score + 1 WHERE id = ?")
				benchMust(b, err)
				defer stmt.Close()
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					result, err := stmt.Exec(i % 512)
					benchMust(b, err)
					n, err := result.RowsAffected()
					benchMust(b, err)
					if n != 1 {
						b.Fatal(n)
					}
				}
			case "parallel_insert_tables":
				workers := runtime.GOMAXPROCS(0)
				stmts := make([]*stdsql.Stmt, workers)
				for i := range stmts {
					stmts[i] = storageBenchCreate(b, db, fmt.Sprintf("worker%d", i))
				}
				values := make([][]driver.Value, b.N)
				for i := range values {
					values[i] = storageBenchRow(i, 1024)
				}
				var worker, next atomic.Int64
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					stmt := stmts[worker.Add(1)-1]
					for pb.Next() {
						i := next.Add(1) - 1
						if err := storageBenchInsert(stmt, values[i]); err != nil {
							b.Error(err)
							return
						}
					}
				})
			}
			b.StopTimer()
			rows := 1
			if operation == "durable_insert32" {
				rows = 32
			} else if operation == "scan512" || operation == "parallel_scan512" {
				rows = 512
			}
			b.ReportMetric(float64(b.N*rows)/b.Elapsed().Seconds(), "rows/s")
			storageBenchFiles(b, db, kv, dir)
		})
	}
}

func BenchmarkSQLSecondaryIndex(b *testing.B) {
	for _, workload := range []string{"lookup", "insert"} {
		b.Run(workload, func(b *testing.B) {
			for _, indexed := range []bool{false, true} {
				name := "table_scan"
				if indexed {
					name = "secondary_index"
				} else if workload == "insert" {
					name = "primary_only"
				}
				b.Run(name, func(b *testing.B) {
					if workload == "insert" {
						benchmarkIndexedInsert(b, indexed)
					} else {
						benchmarkIndexedLookup(b, indexed)
					}
				})
			}
		})
	}
}

func benchmarkIndexedLookup(b *testing.B, indexed bool) {
	const rowCount = 2048
	db, _, _ := storageBenchDB(b)
	insert := storageBenchCreate(b, db, "bench")
	if indexed {
		_, err := db.Exec("CREATE INDEX by_name ON bench (name)")
		benchMust(b, err)
	}
	tx, err := db.Begin()
	benchMust(b, err)
	defer tx.Rollback()
	stmt := tx.Stmt(insert)
	defer stmt.Close()
	names := make([]string, rowCount)
	for i := range names {
		row := storageBenchRow(i, 128)
		names[i] = row[1].(string)
		benchMust(b, storageBenchInsert(stmt, row))
	}
	benchMust(b, tx.Commit())
	const query = "SELECT id FROM bench WHERE name = ?"
	var access string
	var index stdsql.NullString
	benchMust(b, db.QueryRow("EXPLAIN "+query, names[0]).Scan(&access, &index))
	if indexed && (access != "index range" || index.String != "by_name") || !indexed && access != "table scan" {
		b.Fatalf("unexpected access path %q with index %v", access, index)
	}
	find, err := db.Prepare(query)
	benchMust(b, err)
	defer find.Close()
	var id int
	benchMust(b, find.QueryRow(names[0]).Scan(&id))
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		want := (i * 29) % rowCount
		benchMust(b, find.QueryRow(names[want]).Scan(&id))
		if id != want {
			b.Fatalf("lookup returned %d, want %d", id, want)
		}
	}
}

func benchmarkIndexedInsert(b *testing.B, indexed bool) {
	db, _, _ := storageBenchDB(b)
	insert := storageBenchCreate(b, db, "bench")
	if indexed {
		_, err := db.Exec("CREATE INDEX by_name ON bench (name)")
		benchMust(b, err)
	}
	rows := make([][]driver.Value, b.N)
	for i := range rows {
		rows[i] = storageBenchRow(i, 128)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for _, row := range rows {
		benchMust(b, storageBenchInsert(insert, row))
	}
	b.StopTimer()
	var count, id int
	benchMust(b, db.QueryRow("SELECT COUNT(*) FROM bench").Scan(&count))
	benchMust(b, db.QueryRow("SELECT id FROM bench WHERE name = ?", rows[len(rows)-1][1]).Scan(&id))
	if count != b.N || id != b.N-1 {
		b.Fatalf("expected %d rows with final ID %d, got %d rows with final ID %d", b.N, b.N-1, count, id)
	}
}
