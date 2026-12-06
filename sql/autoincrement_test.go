package sql_test

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"math"
	"os"
	osexec "os/exec"
	"testing"
	"time"

	"github.com/nyan233/sokv"
	sokvsql "github.com/nyan233/sokv/sql"
)

func generatedID(t testing.TB, db executor, want int64, query string, args ...any) sql.Result {
	t.Helper()
	r, err := db.Exec(query, args...)
	must(t, err)
	id, err := r.LastInsertId()
	must(t, err)
	if id != want {
		t.Fatalf("generated ID = %d, want %d", id, want)
	}
	return r
}

func TestAutoIncrementInsertAndExplicitValues(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t (id BIGINT AUTO_INCREMENT PRIMARY KEY, name TEXT UNIQUE, n INTEGER DEFAULT 7)`)
	stmt, err := db.Prepare(`INSERT INTO t(name) VALUES (?)`)
	must(t, err)
	defer stmt.Close()
	first := generatedID(t, stmtExecutor{stmt}, 1, "", "one")
	generatedID(t, stmtExecutor{stmt}, 2, "", "two")
	r := generatedID(t, db, 3, `INSERT INTO t(name) VALUES ('three'), ('four')`)
	affected, err := r.RowsAffected()
	must(t, err)
	if affected != 2 {
		t.Fatalf("affected = %d", affected)
	}
	id, err := first.LastInsertId()
	must(t, err)
	if id != 1 {
		t.Fatal("another statement changed an earlier Result")
	}
	generatedID(t, db, 5, `INSERT INTO t VALUES (DEFAULT, 'default', DEFAULT)`)
	generatedID(t, db, 6, `INSERT INTO t(id, name) VALUES (?, ?)`, nil, "null")
	generatedID(t, db, 7, `INSERT INTO t(id, name) VALUES (0, 'zero')`)
	r, err = db.Exec(`INSERT INTO t(id, name) VALUES (10000, 'manual')`)
	must(t, err)
	if id, err := r.LastInsertId(); err != nil || id != 0 {
		t.Fatalf("explicit-only INSERT has generated ID: %v", err)
	}
	exec(t, db, `DELETE FROM t WHERE id = 10000`)
	generatedID(t, db, 10001, `INSERT INTO t(name) VALUES ('after-delete')`)
	exec(t, db, `INSERT INTO t(id, name) VALUES (20, 'small'), (-1, 'negative')`)
	generatedID(t, db, 10002, `INSERT INTO t(name) VALUES ('after-small')`)
	exec(t, db, `UPDATE t SET id = 20000 WHERE id = 20`)
	exec(t, db, `DELETE FROM t WHERE id = 20000`)
	generatedID(t, db, 20001, `INSERT INTO t(name) VALUES ('after-update')`)
	generatedID(t, db, 30001, `INSERT INTO t(id, name) VALUES (30000, 'large'), (NULL, 'generated'), (50, 'small-again')`)
	generatedID(t, db, 30002, `INSERT INTO t(name) VALUES ('after-mixed')`)
	checkIndexedCount(t, db, 1, `SELECT COUNT(*) FROM t WHERE name = 'generated'`)
	var n int64
	must(t, db.QueryRow(`SELECT n FROM t WHERE id = 5`).Scan(&n))
	if n != 7 {
		t.Fatal("DEFAULT did not use the column default")
	}
	if _, err := db.Exec(`INSERT INTO t(id, name) VALUES (50, 'duplicate')`); !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatalf("explicit duplicate: %v", err)
	}
	exec(t, db, `CREATE TABLE only_id (id INTEGER AUTO_INCREMENT, PRIMARY KEY(id))`)
	generatedID(t, db, 1, `INSERT INTO only_id () VALUES (), ()`)
	generatedID(t, db, 3, `INSERT INTO only_id VALUES (DEFAULT)`)
}

func TestAutoIncrementRollbackSnapshotsAndStatementFailure(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY AUTO_INCREMENT, tag TEXT UNIQUE)`)
	generatedID(t, db, 1, `INSERT INTO t(tag) VALUES ('original')`)
	reader := begin(t, db, &sql.TxOptions{ReadOnly: true})
	writer := begin(t, db, nil)
	generatedID(t, writer, 2, `INSERT INTO t(tag) VALUES ('uncommitted')`)
	if count(t, writer, "t") != 2 || count(t, reader, "t") != 1 {
		t.Fatal("auto IDs broke own-write visibility or snapshots")
	}
	exec(t, writer, `INSERT INTO t VALUES (10000, 'high')`)
	generatedID(t, writer, 10001, `INSERT INTO t(tag) VALUES ('after-high')`)
	must(t, writer.Rollback())
	generatedID(t, db, 2, `INSERT INTO t(tag) VALUES ('committed')`)
	if count(t, reader, "t") != 1 {
		t.Fatal("old reader changed after another commit")
	}
	must(t, reader.Commit())

	failed := begin(t, db, nil)
	generatedID(t, failed, 3, `INSERT INTO t(tag) VALUES ('rolled-back-statement')`)
	if _, err := failed.Exec(`INSERT INTO t VALUES (10000, 'temporary'), (NULL, 'original')`); !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatalf("unique error: %v", err)
	}
	if err := failed.Commit(); !errors.Is(err, sokvsql.ErrTxAborted) {
		t.Fatalf("failed transaction committed: %v", err)
	}
	generatedID(t, db, 3, `INSERT INTO t(tag) VALUES ('after-failure')`)
	if _, err := db.Exec(`INSERT INTO t VALUES (50000, 'temporary'), (NULL, 'original')`); !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatalf("multi-row failure: %v", err)
	}
	generatedID(t, db, 4, `INSERT INTO t(tag) VALUES ('after-autocommit-failure')`)
	if count(t, db, "t") != 4 {
		t.Fatal("failed statement left rows behind")
	}
}

func TestAutoIncrementTransactionalDDL(t *testing.T) {
	db, _, _ := open(t)
	created := begin(t, db, nil)
	exec(t, created, `CREATE TABLE t (id INTEGER PRIMARY KEY AUTO_INCREMENT)`)
	generatedID(t, created, 1, `INSERT INTO t VALUES (NULL)`)
	must(t, created.Rollback())
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY AUTO_INCREMENT)`)
	generatedID(t, db, 1, `INSERT INTO t VALUES (NULL)`)
	exec(t, db, `CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY AUTO_INCREMENT)`)
	generatedID(t, db, 2, `INSERT INTO t VALUES (NULL)`)
	old := begin(t, db, &sql.TxOptions{ReadOnly: true})
	replaced := begin(t, db, nil)
	exec(t, replaced, `DROP TABLE t`)
	exec(t, replaced, `CREATE TABLE t (id INTEGER PRIMARY KEY AUTO_INCREMENT)`)
	generatedID(t, replaced, 1, `INSERT INTO t VALUES (NULL)`)
	must(t, replaced.Rollback())
	generatedID(t, db, 3, `INSERT INTO t VALUES (NULL)`)
	if count(t, old, "t") != 2 {
		t.Fatal("DDL rollback changed an old snapshot")
	}
	must(t, old.Commit())
	replaced = begin(t, db, nil)
	exec(t, replaced, `DROP TABLE t`)
	exec(t, replaced, `CREATE TABLE t (id INTEGER PRIMARY KEY AUTO_INCREMENT)`)
	generatedID(t, replaced, 1, `INSERT INTO t VALUES (NULL)`)
	must(t, replaced.Commit())
	generatedID(t, db, 2, `INSERT INTO t VALUES (NULL)`)
}

func TestAutoIncrementPersistsAfterDeleteAndMaintenance(t *testing.T) {
	db, kv, cfg := open(t)
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY AUTO_INCREMENT)`)
	exec(t, db, `INSERT INTO t VALUES (10000)`)
	exec(t, db, `DELETE FROM t`)
	must(t, kv.Checkpoint())
	_, err := kv.Vacuum()
	must(t, err)
	must(t, db.Close())
	must(t, kv.Close())
	for want := int64(10001); want <= 10002; want++ {
		kv, err := sokv.Open(cfg)
		must(t, err)
		db := sql.OpenDB(sokvsql.NewConnector(kv))
		generatedID(t, db, want, `INSERT INTO t VALUES (NULL)`)
		exec(t, db, `DELETE FROM t`)
		must(t, db.Close())
		must(t, kv.Close())
	}
}

func TestAutoIncrementCounterConflictsArePerTable(t *testing.T) {
	db, kv, _ := open(t)
	otherPool := sql.OpenDB(sokvsql.NewConnector(kv))
	defer otherPool.Close()
	exec(t, db, `CREATE TABLE a (id INTEGER PRIMARY KEY AUTO_INCREMENT, n INTEGER)`)
	exec(t, db, `CREATE TABLE b (id INTEGER PRIMARY KEY AUTO_INCREMENT, n INTEGER)`)
	exec(t, db, `INSERT INTO a VALUES (1, 10)`)
	writer := begin(t, db, nil)
	generatedID(t, writer, 2, `INSERT INTO a(n) VALUES (20)`)
	peer := begin(t, otherPool, nil)
	if _, err := peer.Exec(`INSERT INTO a(n) VALUES (30)`); !errors.Is(err, sokv.ErrConflict) {
		t.Fatalf("same counter did not conflict: %v", err)
	}
	must(t, peer.Rollback())
	generatedID(t, otherPool, 1, `INSERT INTO b(n) VALUES (40)`)
	// Updating a non-key column does not touch the sequence key.
	exec(t, otherPool, `UPDATE a SET n = 11 WHERE id = 1`)
	if count(t, otherPool, "a") != 1 {
		t.Fatal("reader saw uncommitted auto ID")
	}
	stale := begin(t, otherPool, nil)
	must(t, writer.Commit())
	if _, err := stale.Exec(`INSERT INTO a(n) VALUES (50)`); !errors.Is(err, sokv.ErrConflict) {
		t.Fatalf("stale counter snapshot accepted: %v", err)
	}
	must(t, stale.Rollback())
	generatedID(t, otherPool, 3, `INSERT INTO a(n) VALUES (60)`)
}

func TestAutoIncrementValidationAndExhaustion(t *testing.T) {
	db, _, _ := open(t)
	for _, ddl := range []string{
		`CREATE TABLE bad (id TEXT PRIMARY KEY AUTO_INCREMENT)`,
		`CREATE TABLE bad (id INTEGER PRIMARY KEY, n INTEGER AUTO_INCREMENT)`,
		`CREATE TABLE bad (id INTEGER PRIMARY KEY AUTO_INCREMENT, n INTEGER AUTO_INCREMENT)`,
		`CREATE TABLE bad (id INTEGER PRIMARY KEY AUTO_INCREMENT DEFAULT 1)`,
		`CREATE TABLE bad (id INTEGER PRIMARY KEY AUTO_INCREMENT DEFAULT NULL)`,
	} {
		if _, err := db.Exec(ddl); !errors.Is(err, sokvsql.ErrConstraint) {
			t.Fatalf("accepted invalid declaration %s: %v", ddl, err)
		}
	}
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY AUTO_INCREMENT)`)
	if _, err := db.Exec(`INSERT INTO t VALUES ('1')`); !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatalf("accepted non-integer auto ID: %v", err)
	}
	generatedID(t, db, 1, `INSERT INTO t VALUES (NULL)`)
	exec(t, db, `INSERT INTO t VALUES (?)`, int64(math.MaxInt64-1))
	generatedID(t, db, math.MaxInt64, `INSERT INTO t VALUES (NULL)`)
	exec(t, db, `DELETE FROM t`)
	if _, err := db.Exec(`INSERT INTO t VALUES (NULL)`); !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatalf("counter wrapped after exhaustion: %v", err)
	}
	exec(t, db, `INSERT INTO t VALUES (20)`)
	if count(t, db, "t") != 1 {
		t.Fatal("exhaustion corrupted the table")
	}
}

func TestAutoIncrementCorruptionDoesNotResetCounter(t *testing.T) {
	for _, data := range [][]byte{nil, {1}, binary.LittleEndian.AppendUint64(nil, uint64(math.MaxInt64)+1)} {
		db, kv, _ := open(t)
		exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY AUTO_INCREMENT)`)
		exec(t, db, `INSERT INTO t VALUES (10000)`)
		exec(t, db, `DELETE FROM t`)
		tx, err := kv.Begin(context.Background(), false)
		must(t, err)
		bucket, err := tx.Bucket([]byte("\x00sokv.sql/v1/sequences"))
		must(t, err)
		if bucket == nil {
			t.Fatal("missing internal counter table")
		}
		if data == nil {
			_, _, err = bucket.Delete([]byte("t"))
		} else {
			_, err = bucket.Put([]byte("t"), data)
		}
		must(t, err)
		must(t, tx.Commit())
		if _, err := db.Exec(`INSERT INTO t VALUES (NULL)`); !errors.Is(err, sokv.ErrCorrupt) {
			t.Fatalf("damaged counter was reused: %v", err)
		}
		if count(t, db, "t") != 0 {
			t.Fatal("corruption inserted a row")
		}
	}
}

func TestAutoIncrementCrashRecovery(t *testing.T) {
	const childEnv = "SOKV_SQL_SEQUENCE_CRASH_DIR"
	config := func(dir string) sokv.Config {
		return sokv.Config{RootDir: dir, Name: "sequence", BufferPoolPages: 32, FlushInterval: time.Hour, VacuumInterval: -1}
	}
	if dir := os.Getenv(childEnv); dir != "" {
		kv, err := sokv.Open(config(dir))
		must(t, err)
		db := sql.OpenDB(sokvsql.NewConnector(kv))
		exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY AUTO_INCREMENT)`)
		exec(t, db, `INSERT INTO t VALUES (10000)`)
		exec(t, db, `DELETE FROM t`)
		loser := begin(t, db, nil)
		generatedID(t, loser, 10001, `INSERT INTO t VALUES (NULL)`)
		exec(t, loser, `UPDATE t SET id = 20000 WHERE id = 10001`)
		exec(t, loser, `DROP TABLE t`)
		exec(t, loser, `CREATE TABLE t (id INTEGER PRIMARY KEY AUTO_INCREMENT)`)
		generatedID(t, loser, 1, `INSERT INTO t VALUES (NULL)`)
		must(t, kv.Checkpoint())
		os.Exit(0) // Leave durable loser records; deliberately skip rollback/Close.
	}
	dir, err := os.MkdirTemp("", "sokv-sql-sequence-crash-")
	must(t, err)
	t.Logf("retained crash artifacts: %s", dir)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	command := osexec.CommandContext(ctx, os.Args[0], "-test.run=^TestAutoIncrementCrashRecovery$")
	command.Env = append(os.Environ(), childEnv+"="+dir)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("crash helper: %v\n%s", err, output)
	}
	for want := int64(10001); want <= 10002; want++ {
		kv, err := sokv.Open(config(dir))
		must(t, err)
		db := sql.OpenDB(sokvsql.NewConnector(kv))
		if got := count(t, db, "t"); got != want-10001 {
			t.Fatalf("recovered rows = %d", got)
		}
		generatedID(t, db, want, `INSERT INTO t VALUES (NULL)`)
		must(t, db.Close())
		must(t, kv.Close())
	}
}

func TestLegacySQLCatalogRemainsWritable(t *testing.T) {
	db, kv, _ := open(t)
	exec(t, db, `CREATE TABLE legacy (id INTEGER PRIMARY KEY, n INTEGER)`)
	exec(t, db, `INSERT INTO legacy VALUES (1, 10)`)
	tx, err := kv.Begin(context.Background(), false)
	must(t, err)
	key := []byte("\x00sokv.sql/v1/m/legacy")
	data, found, err := tx.GetForUpdate(key)
	must(t, err)
	if !found {
		t.Fatal("missing catalog")
	}
	data = append(data[:len(data)-5], data[len(data)-2:]...) // Remove the empty v5 layout extension.
	data[3] = 3
	_, err = tx.Put(key, data)
	must(t, err)
	must(t, tx.Commit())
	exec(t, db, `INSERT INTO legacy VALUES (2, 20)`)
	exec(t, db, `CREATE INDEX legacy_n ON legacy(n)`)
	checkIndexedCount(t, db, 1, `SELECT COUNT(*) FROM legacy WHERE n = 20`)
	if _, err := db.Exec(`INSERT INTO legacy(n) VALUES (30)`); !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatalf("legacy primary key became automatic: %v", err)
	}
}
