package sql_test

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"os"
	osexec "os/exec"
	"slices"
	"testing"
	"time"

	"github.com/nyan233/sokv"
	sokvsql "github.com/nyan233/sokv/sql"
)

func bucketSQLMust(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func bucketSQLFile(t testing.TB, dir string) (*sokv.DB, *sql.DB) {
	t.Helper()
	instance, err := sokv.NewInstance(sokv.InstanceConfig{BufferPoolPages: 64, IOWorkers: 2})
	bucketSQLMust(t, err)
	t.Cleanup(func() { bucketSQLMust(t, instance.Close()) })
	kv, err := instance.Open(sokv.Config{RootDir: dir, Name: "contract", FlushInterval: time.Hour, VacuumInterval: -1})
	bucketSQLMust(t, err)
	db := sql.OpenDB(sokvsql.NewConnector(kv))
	t.Cleanup(func() { bucketSQLMust(t, db.Close()) })
	return kv, db
}

type bucketSQLExecutor interface {
	Exec(string, ...any) (sql.Result, error)
}

func bucketSQLExec(t testing.TB, db bucketSQLExecutor, statement string, args ...any) {
	t.Helper()
	_, err := db.Exec(statement, args...)
	bucketSQLMust(t, err)
}

type bucketSQLQuerier interface {
	Query(string, ...any) (*sql.Rows, error)
}

func bucketSQLIDs(t testing.TB, db bucketSQLQuerier, query string, want []int64, args ...any) {
	t.Helper()
	rows, err := db.Query(query, args...)
	bucketSQLMust(t, err)
	defer rows.Close()
	var got []int64
	for rows.Next() {
		var id int64
		bucketSQLMust(t, rows.Scan(&id))
		got = append(got, id)
	}
	bucketSQLMust(t, rows.Err())
	if !slices.Equal(got, want) {
		t.Fatalf("%s: got %v, want %v", query, got, want)
	}
}

func TestBucketSQLSnapshotAcrossIndexAndTableReplacement(t *testing.T) {
	dir, err := os.MkdirTemp("", "sokv-bucket-sql-snapshot-")
	bucketSQLMust(t, err)
	t.Logf("retained artifacts: %s", dir)
	kv, db := bucketSQLFile(t, dir)
	tx, err := kv.Begin(context.Background(), false)
	bucketSQLMust(t, err)
	defer tx.Close()
	b, err := tx.CreateBucket([]byte("application"))
	bucketSQLMust(t, err)
	_, err = b.Put([]byte("keep"), []byte("shared packed page survivor"))
	bucketSQLMust(t, err)
	bucketSQLMust(t, tx.Commit())
	bucketSQLExec(t, db, "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, score REAL, tag TEXT)")
	bucketSQLExec(t, db, "CREATE UNIQUE INDEX unique_n ON t(n)")
	bucketSQLExec(t, db, "CREATE INDEX score_index ON t(score)")
	bucketSQLExec(t, db, "INSERT INTO t VALUES (?, ?, ?, ?), (?, ?, ?, ?), (3, NULL, 1, 'c'), (4, NULL, 2, 'd')",
		1, int64(1<<53), 0.0, "a\x00b", 2, int64(1<<53)+1, math.Copysign(0, -1), "a")
	bucketSQLIDs(t, db, "SELECT id FROM t WHERE n = ? ORDER BY id", []int64{1}, float64(1<<53))
	bucketSQLIDs(t, db, "SELECT id FROM t WHERE score = ? ORDER BY id", []int64{1, 2}, 0)
	old, err := db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	bucketSQLMust(t, err)
	defer old.Rollback()
	failed, err := db.Begin()
	bucketSQLMust(t, err)
	defer failed.Rollback()
	bucketSQLExec(t, failed, "INSERT INTO t VALUES (5, 5, 5, 'temporary')")
	_, err = failed.Exec("UPDATE t SET n = ? WHERE id = 2", int64(1<<53))
	if !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatalf("duplicate index update: %v", err)
	}
	_ = failed.Rollback()
	bucketSQLIDs(t, db, "SELECT id FROM t ORDER BY id", []int64{1, 2, 3, 4})
	bucketSQLExec(t, db, "DROP INDEX score_index ON t")
	bucketSQLExec(t, db, "CREATE INDEX score_index ON t(tag)")
	bucketSQLIDs(t, db, "SELECT id FROM t WHERE tag = ?", []int64{1}, "a\x00b")
	bucketSQLIDs(t, old, "SELECT id FROM t WHERE score = ? ORDER BY id", []int64{1, 2}, 0)
	bucketSQLExec(t, db, "DROP TABLE t")
	bucketSQLExec(t, db, "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)")
	bucketSQLExec(t, db, "INSERT INTO t VALUES (99, 99)")
	_, err = kv.Vacuum()
	bucketSQLMust(t, err)
	bucketSQLIDs(t, old, "SELECT id FROM t ORDER BY id", []int64{1, 2, 3, 4})
	bucketSQLIDs(t, old, "SELECT id FROM t WHERE n = ?", []int64{2}, int64(1<<53)+1)
	bucketSQLIDs(t, db, "SELECT id FROM t", []int64{99})
	bucketSQLMust(t, old.Commit())
	_, err = kv.Vacuum()
	bucketSQLMust(t, err)
	bucketSQLMust(t, db.Close())
	bucketSQLMust(t, kv.Close())
	kv, db = bucketSQLFile(t, dir)
	bucketSQLIDs(t, db, "SELECT id FROM t", []int64{99})
	reader, err := kv.Begin(context.Background(), true)
	bucketSQLMust(t, err)
	defer reader.Close()
	b, err = reader.Bucket([]byte("application"))
	bucketSQLMust(t, err)
	if b == nil {
		t.Fatal("unrelated application bucket was reclaimed")
	}
	value, found, err := b.Get([]byte("keep"))
	bucketSQLMust(t, err)
	if !found || string(value) != "shared packed page survivor" {
		t.Fatalf("application bucket value: %q, %v", value, found)
	}
}

func TestBucketSQLCrashUndoAcrossTrees(t *testing.T) {
	const childEnv = "SOKV_BUCKET_SQL_CRASH_CHILD"
	if dir := os.Getenv(childEnv); dir != "" {
		kv, db := bucketSQLFile(t, dir)
		writer, err := db.Begin()
		bucketSQLMust(t, err)
		defer writer.Rollback()
		bucketSQLExec(t, writer, "UPDATE t SET n = 999 WHERE id = 1")
		bucketSQLExec(t, writer, "CREATE INDEX unfinished ON t(tag)")
		raw, err := kv.Begin(context.Background(), false)
		bucketSQLMust(t, err)
		defer raw.Close()
		bucketSQLMust(t, raw.DeleteBucket([]byte("application")))
		b, err := raw.CreateBucket([]byte("application"))
		bucketSQLMust(t, err)
		child, err := b.CreateBucket([]byte("uncommitted"))
		bucketSQLMust(t, err)
		_, err = child.Put([]byte("same-key"), []byte("loser"))
		bucketSQLMust(t, err)
		bucketSQLMust(t, kv.Checkpoint()) // force both loser undo chains
		os.Exit(0)                        // simulate a process crash; skip every Close
	}
	dir, err := os.MkdirTemp("", "sokv-bucket-sql-crash-")
	bucketSQLMust(t, err)
	t.Logf("retained artifacts: %s", dir)
	kv, db := bucketSQLFile(t, dir)
	bucketSQLExec(t, db, "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, tag TEXT)")
	bucketSQLExec(t, db, "CREATE UNIQUE INDEX unique_n ON t(n)")
	bucketSQLExec(t, db, "INSERT INTO t VALUES (1, 10, 'one'), (2, 20, 'two')")
	raw, err := kv.Begin(context.Background(), false)
	bucketSQLMust(t, err)
	defer raw.Close()
	b, err := raw.CreateBucket([]byte("application"))
	bucketSQLMust(t, err)
	_, err = b.Put([]byte("same-key"), []byte("winner"))
	bucketSQLMust(t, err)
	bucketSQLMust(t, raw.Commit())
	bucketSQLMust(t, db.Close())
	bucketSQLMust(t, kv.Close())
	command := osexec.Command(os.Args[0], "-test.run=^TestBucketSQLCrashUndoAcrossTrees$", "-test.timeout=60s")
	command.Env = append(os.Environ(), childEnv+"="+dir)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("crash subprocess: %v\n%s", err, output)
	}
	for pass := range 2 {
		kv, db = bucketSQLFile(t, dir)
		bucketSQLIDs(t, db, "SELECT id FROM t WHERE n = 10", []int64{1})
		bucketSQLIDs(t, db, "SELECT id FROM t WHERE n = 999", nil)
		// A losing index's catalog entry and tree must both be undone.
		bucketSQLExec(t, db, "CREATE INDEX unfinished ON t(tag)")
		bucketSQLIDs(t, db, "SELECT id FROM t WHERE tag = 'two'", []int64{2})
		bucketSQLExec(t, db, "DROP INDEX unfinished ON t")
		reader, err := kv.Begin(context.Background(), true)
		bucketSQLMust(t, err)
		t.Cleanup(func() { _ = reader.Close() })
		b, err = reader.Bucket([]byte("application"))
		bucketSQLMust(t, err)
		if b == nil {
			t.Fatalf("pass %d: lost committed bucket", pass)
		}
		value, found, err := b.Get([]byte("same-key"))
		bucketSQLMust(t, err)
		if !found || string(value) != "winner" {
			t.Fatalf("pass %d: bad recovered value %q, %v", pass, value, found)
		}
		child, err := b.Bucket([]byte("uncommitted"))
		bucketSQLMust(t, err)
		if child != nil {
			t.Fatal("losing nested bucket survived")
		}
		bucketSQLMust(t, reader.Close())
		_, err = kv.Vacuum()
		bucketSQLMust(t, err)
		bucketSQLMust(t, db.Close())
		bucketSQLMust(t, kv.Close())
	}
}
