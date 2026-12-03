package sql_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	osexec "os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/nyan233/sokv"
	sokvsql "github.com/nyan233/sokv/sql"
)

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func open(t testing.TB) (*sql.DB, *sokv.DB, sokv.Config) {
	t.Helper()
	// Retain artifacts: deleting files requires the repository owner's approval.
	dir, err := os.MkdirTemp("", "sokv-sql-test-")
	must(t, err)
	t.Logf("artifacts: %s", dir)
	cfg := sokv.Config{RootDir: dir, Name: "sql", BufferPoolPages: 64, GroupCommitDelay: time.Microsecond, FlushInterval: time.Hour, VacuumInterval: -1}
	kv, err := sokv.Open(cfg)
	must(t, err)
	db := sql.OpenDB(sokvsql.NewConnector(kv))
	t.Cleanup(func() { must(t, db.Close()); must(t, kv.Close()) })
	return db, kv, cfg
}

type executor interface {
	Exec(string, ...any) (sql.Result, error)
}
type querier interface{ QueryRow(string, ...any) *sql.Row }

func exec(t testing.TB, db executor, query string, args ...any) int64 {
	t.Helper()
	r, err := db.Exec(query, args...)
	must(t, err)
	n, err := r.RowsAffected()
	must(t, err)
	return n
}
func count(t testing.TB, db querier, table string) int64 {
	t.Helper()
	var n int64
	must(t, db.QueryRow("SELECT COUNT(*) FROM "+table).Scan(&n))
	return n
}
func begin(t testing.TB, db *sql.DB, opts *sql.TxOptions) *sql.Tx {
	t.Helper()
	tx, err := db.BeginTx(context.Background(), opts)
	must(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	return tx
}

func TestDDLAndDML(t *testing.T) {
	db, _, _ := open(t)
	must(t, db.Ping())
	exec(t, db, `CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, age INTEGER DEFAULT 18, active BOOLEAN DEFAULT TRUE, data BLOB, score REAL)`)
	exec(t, db, `CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY)`)
	stmt, err := db.Prepare(`INSERT INTO users (id, name, data, score) VALUES (?, ?, ?, ?)`)
	must(t, err)
	defer stmt.Close()
	name := "O'Brien'); DROP TABLE users; --"
	if got := exec(t, stmtExecutor{stmt}, "", 1, name, []byte{0, 255, 42}, 3); got != 1 {
		t.Fatal(got)
	}
	exec(t, stmtExecutor{stmt}, "", 2, "two", []byte{}, 2.5)
	if got := exec(t, db, `INSERT INTO users (id, name, age) VALUES (3, 'three', 30), (4, 'four', NULL)`); got != 2 {
		t.Fatal(got)
	}
	var gotName string
	var age int64
	var active bool
	var blob []byte
	var score float64
	must(t, db.QueryRow(`SELECT name, age, active, data, score FROM users WHERE id = ?`, 1).Scan(&gotName, &age, &active, &blob, &score))
	if gotName != name || age != 18 || !active || !bytes.Equal(blob, []byte{0, 255, 42}) || score != 3 {
		t.Fatalf("wrong row: %q %d %v %x %f", gotName, age, active, blob, score)
	}
	rows, err := db.Query(`SELECT id AS ident, age + 1 AS next_age FROM users WHERE active AND (age >= ? OR age IS NULL) ORDER BY age DESC, id ASC LIMIT ? OFFSET ?`, 18, 2, 1)
	must(t, err)
	cols, err := rows.Columns()
	must(t, err)
	if !reflect.DeepEqual(cols, []string{"ident", "next_age"}) {
		t.Fatal(cols)
	}
	var ids []int64
	for rows.Next() {
		var id, a int64
		must(t, rows.Scan(&id, &a))
		ids = append(ids, id)
	}
	must(t, rows.Err())
	must(t, rows.Close())
	if !reflect.DeepEqual(ids, []int64{1, 2}) {
		t.Fatal(ids)
	}
	if got := exec(t, db, `UPDATE users SET age = age + 2, name = 'changed' WHERE id <= 2`); got != 2 {
		t.Fatal(got)
	}
	if got := exec(t, db, `DELETE FROM users WHERE age IS NULL OR NOT active`); got != 1 {
		t.Fatal(got)
	}
	if got := count(t, db, "users"); got != 3 {
		t.Fatal(got)
	}
	exec(t, db, `UPDATE users SET id = 10 WHERE id = 1`)
	must(t, db.QueryRow(`SELECT age FROM users WHERE id = 10`).Scan(&age))
	if age != 20 {
		t.Fatal(age)
	}
	r, err := db.Exec(`UPDATE users SET age = 19 WHERE id = 99`)
	must(t, err)
	if _, err = r.LastInsertId(); !errors.Is(err, sokvsql.ErrUnsupported) {
		t.Fatal(err)
	}
	exec(t, db, `DROP TABLE users`)
	exec(t, db, `DROP TABLE IF EXISTS users`)
	if err = db.QueryRow(`SELECT * FROM users`).Scan(&age); !errors.Is(err, sokvsql.ErrTableNotFound) {
		t.Fatal(err)
	}
}

type stmtExecutor struct{ stmt *sql.Stmt }

func (s stmtExecutor) Exec(_ string, args ...any) (sql.Result, error) { return s.stmt.Exec(args...) }

func TestTypedPersistenceAndNames(t *testing.T) {
	db, kv, cfg := open(t)
	exec(t, db, `CREATE TABLE "中文表" ("Key" TEXT, n INTEGER NOT NULL, b BLOB NOT NULL, PRIMARY KEY ("Key"))`)
	exec(t, db, `INSERT INTO "中文表" VALUES (?, ?, ?), (?, ?, ?)`, "a\x00b", int64(math.MaxInt64), []byte{}, "other", int64(math.MinInt64), []byte{255})
	must(t, db.Close())
	must(t, kv.Close())
	kv2, err := sokv.Open(cfg)
	must(t, err)
	db2 := sql.OpenDB(sokvsql.NewConnector(kv2))
	defer func() { must(t, db2.Close()); must(t, kv2.Close()) }()
	var n int64
	var b []byte
	must(t, db2.QueryRow(`SELECT n, b FROM "中文表" WHERE "Key" = ?`, "a\x00b").Scan(&n, &b))
	if n != math.MaxInt64 || b == nil || len(b) != 0 {
		t.Fatalf("%d %#v", n, b)
	}
	must(t, db2.QueryRow(`SELECT n, b FROM "中文表" WHERE "Key" = 'other'`).Scan(&n, &b))
	if n != math.MinInt64 || !bytes.Equal(b, []byte{255}) {
		t.Fatalf("%d %x", n, b)
	}
	must(t, db2.Close())
	raw, err := kv2.Begin(context.Background(), true)
	must(t, err)
	must(t, raw.Close()) // SQL does not own KV.
}

func TestTransactionsAndSnapshots(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)`)
	exec(t, db, `INSERT INTO t VALUES (1, 10)`)
	reader := begin(t, db, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelSnapshot})
	writer := begin(t, db, nil)
	exec(t, writer, `UPDATE t SET n = 20 WHERE id = 1`)
	exec(t, writer, `INSERT INTO t VALUES (2, 30)`)
	var n int64
	must(t, writer.QueryRow(`SELECT n FROM t WHERE id = 1`).Scan(&n))
	if n != 20 {
		t.Fatal(n)
	}
	if count(t, writer, "t") != 2 || count(t, reader, "t") != 1 {
		t.Fatal("own writes or snapshot incorrect")
	}
	must(t, writer.Commit())
	must(t, reader.QueryRow(`SELECT n FROM t WHERE id = 1`).Scan(&n))
	if n != 10 || count(t, reader, "t") != 1 {
		t.Fatal("snapshot changed after commit")
	}
	must(t, reader.Commit())
	rolled := begin(t, db, nil)
	exec(t, rolled, `DELETE FROM t`)
	must(t, rolled.Rollback())
	if count(t, db, "t") != 2 {
		t.Fatal("rollback lost rows")
	}
	ro := begin(t, db, &sql.TxOptions{ReadOnly: true})
	if _, err := ro.Exec(`DELETE FROM t`); !errors.Is(err, sokv.ErrReadOnly) {
		t.Fatal(err)
	}
	if err := ro.Commit(); !errors.Is(err, sokvsql.ErrTxAborted) {
		t.Fatal(err)
	}
	for _, level := range []sql.IsolationLevel{sql.LevelReadCommitted, sql.LevelSerializable, sql.LevelRepeatableRead} {
		if tx, err := db.BeginTx(context.Background(), &sql.TxOptions{Isolation: level}); !errors.Is(err, sokvsql.ErrUnsupported) {
			if tx != nil {
				_ = tx.Rollback()
			}
			t.Fatalf("level %v: %v", level, err)
		}
	}
}

func TestReadWritePools(t *testing.T) {
	_, kv, _ := open(t)
	read, write := sokvsql.OpenReadWritePools(kv)
	t.Cleanup(func() {
		must(t, read.Close())
		must(t, write.Close())
	})
	exec(t, write, `CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)`)
	exec(t, write, `INSERT INTO t VALUES (1, 10)`)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := write.BeginTx(ctx, nil)
	must(t, err)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `UPDATE t SET n = 20 WHERE id = 1`)
	must(t, err)

	queued := make(chan error, 1)
	go func() {
		_, err := write.ExecContext(ctx, `UPDATE t SET n = n + 1 WHERE id = 1`)
		queued <- err
	}()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for write.Stats().WaitCount == 0 {
		select {
		case err := <-queued:
			t.Fatalf("second write bypassed the occupied write connection: %v", err)
		case <-ctx.Done():
			t.Fatal("second write did not queue")
		case <-ticker.C:
		}
	}

	var n int64
	must(t, read.QueryRowContext(ctx, `SELECT n FROM t WHERE id = 1`).Scan(&n))
	if n != 10 {
		t.Fatalf("reader saw %d before commit, want 10", n)
	}
	must(t, tx.Commit())
	select {
	case err := <-queued:
		must(t, err)
	case <-ctx.Done():
		t.Fatal("queued write did not complete")
	}
	must(t, read.QueryRowContext(ctx, `SELECT n FROM t WHERE id = 1`).Scan(&n))
	if n != 21 {
		t.Fatalf("reader saw %d after both commits, want 21", n)
	}

	if _, err := read.Exec(`DELETE FROM t`); !errors.Is(err, sokv.ErrReadOnly) {
		t.Fatalf("read pool Exec returned %v, want ErrReadOnly", err)
	}
	readTx := begin(t, read, nil)
	if _, err := readTx.Exec(`DELETE FROM t`); !errors.Is(err, sokv.ErrReadOnly) {
		t.Fatalf("read pool transaction returned %v, want ErrReadOnly", err)
	}
}

func TestFailureRollsBackWholeTransaction(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)`)
	if _, err := db.Exec(`INSERT INTO t VALUES (1, 10), (1, 20)`); !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatal(err)
	}
	if count(t, db, "t") != 0 {
		t.Fatal("partial autocommit insert")
	}
	tx := begin(t, db, nil)
	exec(t, tx, `INSERT INTO t VALUES (1, 10)`)
	if _, err := tx.Exec(`INSERT INTO t VALUES (2, 20), (3, NULL)`); !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatal(err)
	}
	if err := tx.QueryRow(`SELECT COUNT(*) FROM t`).Scan(new(int64)); !errors.Is(err, sokvsql.ErrTxAborted) {
		t.Fatal(err)
	}
	if err := tx.Commit(); !errors.Is(err, sokvsql.ErrTxAborted) {
		t.Fatal(err)
	}
	if count(t, db, "t") != 0 {
		t.Fatal("transaction changes survived error")
	}
	exec(t, db, `INSERT INTO t VALUES (1, 10), (2, 20)`)
	if _, err := db.Exec(`UPDATE t SET id = 5`); !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatal(err)
	}
	if count(t, db, "t") != 2 {
		t.Fatal("partial update")
	}
	var n int64
	must(t, db.QueryRow(`SELECT n FROM t WHERE id = 1`).Scan(&n))
	if n != 10 {
		t.Fatal(n)
	}
	tx2 := begin(t, db, nil)
	exec(t, tx2, `DELETE FROM t`)
	if err := tx2.QueryRow(`SELECT 1 / 0`).Scan(&n); !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatal(err)
	}
	must(t, tx2.Rollback())
	if count(t, db, "t") != 2 {
		t.Fatal("query error failed to rollback")
	}
}

func TestConcurrentWritersAndDDL(t *testing.T) {
	db, kv, _ := open(t)
	other := sql.OpenDB(sokvsql.NewConnector(kv))
	defer other.Close()
	exec(t, db, `CREATE TABLE a (id INTEGER PRIMARY KEY)`)
	exec(t, db, `CREATE TABLE b (id INTEGER PRIMARY KEY)`)
	first := begin(t, db, nil)
	second := begin(t, other, nil)
	exec(t, first, `INSERT INTO a VALUES (1)`)
	exec(t, second, `INSERT INTO b VALUES (1)`)
	must(t, second.Commit()) // Different tables progress while first is still open.
	young := begin(t, other, nil)
	if _, err := young.Exec(`INSERT INTO a VALUES (2)`); !errors.Is(err, sokv.ErrConflict) {
		t.Fatalf("same table: %v", err)
	}
	must(t, young.Rollback())
	must(t, first.Commit())
	stale := begin(t, db, nil)
	exec(t, other, `INSERT INTO a VALUES (3)`)
	if _, err := stale.Exec(`DROP TABLE a`); !errors.Is(err, sokv.ErrConflict) {
		t.Fatalf("stale DROP: %v", err)
	}
	must(t, stale.Rollback())
	reader := begin(t, db, &sql.TxOptions{ReadOnly: true})
	dropper := begin(t, other, nil)
	exec(t, dropper, `DROP TABLE a`)
	exec(t, dropper, `CREATE TABLE a (id INTEGER PRIMARY KEY)`)
	exec(t, dropper, `INSERT INTO a VALUES (9)`)
	must(t, dropper.Commit())
	if count(t, reader, "a") != 2 || count(t, db, "a") != 1 {
		t.Fatal("drop/recreate broke MVCC")
	}
	must(t, reader.Rollback())
	d := begin(t, db, nil)
	exec(t, d, `DROP TABLE a`)
	must(t, d.Rollback())
	if count(t, db, "a") != 1 {
		t.Fatal("DDL rollback")
	}
	c := begin(t, db, nil)
	exec(t, c, `CREATE TABLE c (id INTEGER PRIMARY KEY)`)
	exec(t, c, `INSERT INTO c VALUES (1)`)
	must(t, c.Rollback())
	if err := db.QueryRow(`SELECT * FROM c`).Scan(new(int)); !errors.Is(err, sokvsql.ErrTableNotFound) {
		t.Fatal(err)
	}
}

func TestCancellationWhileWaitingForTable(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE a (id INTEGER PRIMARY KEY)`)
	exec(t, db, `CREATE TABLE b (id INTEGER PRIMARY KEY)`)
	older := begin(t, db, nil)
	younger := begin(t, db, nil)
	exec(t, older, `INSERT INTO b VALUES (1)`)
	exec(t, younger, `INSERT INTO a VALUES (1)`)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := older.ExecContext(ctx, `INSERT INTO a VALUES (2)`)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("cancellation did not interrupt lock wait")
	}
	if err := older.Commit(); !errors.Is(err, sokvsql.ErrTxAborted) {
		t.Fatal(err)
	}
	must(t, younger.Commit())
	if count(t, db, "a") != 1 || count(t, db, "b") != 0 {
		t.Fatal("cancellation leaked writes")
	}
	exec(t, db, `INSERT INTO b VALUES (2)`) // Aborted transaction released its other table lock.
}

func TestExpressionsAndNull(t *testing.T) {
	db, _, _ := open(t)
	for _, tt := range []struct {
		sql  string
		want any
	}{
		{`SELECT 1 + 2 * 3`, int64(7)}, {`SELECT (1 + 2) * 3`, int64(9)},
		{`SELECT -9223372036854775808`, int64(math.MinInt64)}, {`SELECT 9223372036854775807`, int64(math.MaxInt64)},
		{`SELECT 9007199254740993 = 9007199254740992.0`, false}, {`SELECT 9223372036854775807 < 9223372036854775808.0`, true},
		{`SELECT NOT 1 = 2 AND TRUE`, true}, {`SELECT NULL = NULL`, nil},
		{`SELECT NULL IS NULL`, true}, {`SELECT NULL IS NOT NULL`, false},
		{`SELECT FALSE AND NULL`, false}, {`SELECT TRUE OR NULL`, true}, {`SELECT TRUE AND NULL`, nil}, {`SELECT FALSE OR NULL`, nil},
		{`SELECT NOT NULL`, nil}, {`SELECT 'it''s fine'`, "it's fine"}, {`SELECT 7 / 2`, int64(3)}, {`SELECT 7 / 2.0`, 3.5},
		{`/* comment */ SELECT 1; -- end`, int64(1)}, {`SELECT COUNT(*) WHERE FALSE`, int64(0)},
	} {
		t.Run(tt.sql, func(t *testing.T) {
			var v any
			must(t, db.QueryRow(tt.sql).Scan(&v))
			if !reflect.DeepEqual(v, tt.want) {
				t.Fatalf("got %#v, want %#v", v, tt.want)
			}
		})
	}
	for _, q := range []string{`SELECT 1 WHERE NULL`, `SELECT 1 LIMIT 0`, `SELECT COUNT(*) LIMIT 1 OFFSET 1`} {
		if err := db.QueryRow(q).Scan(new(any)); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("%s: %v", q, err)
		}
	}
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)`)
	exec(t, db, `INSERT INTO t VALUES (1, 2, 3)`)
	exec(t, db, `UPDATE t SET a = b, b = a`)
	var a, b int64
	must(t, db.QueryRow(`SELECT a, b FROM t`).Scan(&a, &b))
	if a != 3 || b != 2 {
		t.Fatal(a, b)
	}
}

func TestRejectedStatementsAndConstraints(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)`)
	for _, q := range []string{
		``, `SELECT`, `SELECT 1; SELECT 2`, `SELECT 1 eof; DROP TABLE t`, `SELECT 1 'or' 2`, `SELECT 'unterminated`, `SELECT 1 /*`,
		`SELECT 1e999`, `SELECT 9223372036854775808`, `SELECT * FROM t JOIN t`, `SELECT DISTINCT id FROM t`,
		`SELECT COUNT(id) FROM t`, `SELECT SUM(id) FROM t`, `SELECT 1 LIMIT -1`, `SELECT ?`,
		`SELECT missing FROM t`, `SELECT * FROM t WHERE missing = 1`, `SELECT * FROM t ORDER BY missing`,
		`SELECT 9223372036854775807 + 1`, `SELECT -9223372036854775808 - 1`, `SELECT -9223372036854775808 / -1`,
		`SELECT -1 * -9223372036854775808`, `SELECT 9223372036854775807 * 2`, `SELECT 1 / 0`, `SELECT 1.0 / 0`,
		`SELECT 1e308 * 1e308`, `SELECT 'a' = 1`, `SELECT 1 WHERE 1`, `SELECT COUNT(*) + 1 FROM t`,
		`SELECT ` + strings.Repeat("(", 80) + `1` + strings.Repeat(")", 80),
		`SELECT 1` + strings.Repeat(" + 1", 200),
	} {
		t.Run(q[:min(len(q), 60)], func(t *testing.T) {
			rows, err := db.Query(q)
			if rows != nil {
				_ = rows.Close()
			}
			if err == nil {
				t.Fatalf("accepted %s", q)
			}
		})
	}
	for _, q := range []string{
		`CREATE TABLE missing_pk (n TEXT)`, `CREATE TABLE duplicate (id INTEGER PRIMARY KEY, id TEXT)`,
		`CREATE TABLE pk (id REAL PRIMARY KEY)`, `CREATE TABLE pk (id INTEGER PRIMARY KEY DEFAULT NULL)`,
		`CREATE TABLE pk (id INTEGER PRIMARY KEY, n INTEGER DEFAULT id)`,
		`CREATE TABLE t (id INTEGER PRIMARY KEY)`, `INSERT INTO t VALUES (1, 'wrong')`, `INSERT INTO t (id) VALUES (1)`,
		`INSERT INTO t (id, id) VALUES (1, 2)`, `INSERT INTO t VALUES (1)`, `UPDATE t SET n=1, n=2`, `UPDATE t SET missing=1`,
		`ALTER TABLE t ADD n TEXT`, `CREATE INDEX x ON t (n DESC)`, `BEGIN`,
	} {
		t.Run(q, func(t *testing.T) {
			if _, err := db.Exec(q); err == nil {
				t.Fatalf("accepted %s", q)
			}
		})
	}
	for _, v := range []any{math.NaN(), math.Inf(1), time.Now(), sql.Named("id", 1)} {
		if err := db.QueryRow(`SELECT ?`, v).Scan(new(any)); err == nil {
			t.Fatalf("accepted %T: %v", v, v)
		}
	}
	exec(t, db, `CREATE TABLE text_key (id TEXT PRIMARY KEY)`)
	if _, err := db.Exec(`INSERT INTO text_key VALUES (?)`, strings.Repeat("x", sokv.MaxKeySize)); !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatal(err)
	}
	if count(t, db, "t") != 0 {
		t.Fatal("errors mutated table")
	}
	must(t, db.Ping()) // Invalid SQL must not poison the storage engine.
}

func TestPreparedStatementsAndPool(t *testing.T) {
	db, _, _ := open(t)
	db.SetMaxOpenConns(4)
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY)`)
	insert, err := db.Prepare(`INSERT INTO t VALUES (?)`)
	must(t, err)
	defer insert.Close()
	tx := begin(t, db, nil)
	ts := tx.Stmt(insert)
	_, err = ts.Exec(1)
	must(t, err)
	must(t, ts.Close())
	must(t, tx.Commit())
	query, err := db.Prepare(`SELECT id FROM t WHERE id = ?`)
	must(t, err)
	var id int64
	must(t, query.QueryRow(1).Scan(&id))
	if id != 1 {
		t.Fatal(id)
	}
	must(t, query.Close())
	if err := query.QueryRow(1).Scan(&id); err == nil {
		t.Fatal("closed statement used")
	}
	for i := range 3 {
		conn, err := db.Conn(context.Background())
		must(t, err)
		var n int64
		must(t, conn.QueryRowContext(context.Background(), `SELECT ?`, i).Scan(&n))
		must(t, conn.Close())
		if n != int64(i) {
			t.Fatal(n)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := db.QueryContext(ctx, `SELECT 1`); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := sokvsql.NewConnector(nil).Connect(context.Background()); err == nil {
		t.Fatal("nil DB accepted")
	}
	if _, err := sokvsql.NewConnector(nil).Driver().Open("file.db"); !errors.Is(err, sokvsql.ErrUnsupported) {
		t.Fatal(err)
	}
}

func TestConcurrentPoolAndPreparedReads(t *testing.T) {
	db, _, _ := open(t)
	const workers = 6
	db.SetMaxOpenConns(workers + 1)
	for i := range workers {
		exec(t, db, fmt.Sprintf("CREATE TABLE t%d (id INTEGER PRIMARY KEY, n INTEGER)", i))
	}
	query, err := db.Prepare(`SELECT ? + 1`)
	must(t, err)
	defer query.Close()
	ready := make(chan struct{}, workers)
	release := make(chan struct{})
	done := make(chan error, workers)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i := range workers {
		go func() {
			tx, err := db.BeginTx(ctx, nil)
			if err == nil {
				defer tx.Rollback()
				_, err = tx.ExecContext(ctx, fmt.Sprintf("INSERT INTO t%d VALUES (1, ?)", i), i)
			}
			ready <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				done <- ctx.Err()
				return
			}
			if err == nil {
				err = tx.Commit()
			}
			if err == nil {
				for j := range 10 {
					var n int64
					err = query.QueryRowContext(ctx, j).Scan(&n)
					if err != nil {
						break
					}
					if n != int64(j+1) {
						err = fmt.Errorf("prepared result %d", n)
						break
					}
				}
			}
			done <- err
		}()
	}
	for range workers {
		select {
		case <-ready:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(release)
	for range workers {
		must(t, <-done)
	}
	for i := range workers {
		if count(t, db, fmt.Sprintf("t%d", i)) != 1 {
			t.Fatal("lost concurrent write")
		}
	}
}

func TestCompilerParameterOrderAndPlanReuse(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)`)
	insert, err := db.Prepare(`INSERT INTO t VALUES (?, ?), (?, ?), (?, ?)`)
	must(t, err)
	defer insert.Close()
	_, err = insert.Exec(1, 30, 2, 10, 3, 20)
	must(t, err)
	// AST Limit.Count precedes Offset, but the text spells OFFSET first here.
	query, err := db.Prepare(`SELECT n + ? AS result FROM t WHERE id > ? ORDER BY n LIMIT ?, ?`)
	must(t, err)
	defer query.Close()
	for _, tt := range []struct{ add, minimum, offset, limit, want int }{
		{100, 0, 1, 1, 120}, {200, 1, 0, 1, 210}, {300, 0, 2, 1, 330},
	} {
		var n int
		must(t, query.QueryRow(tt.add, tt.minimum, tt.offset, tt.limit).Scan(&n))
		if n != tt.want {
			t.Fatalf("parameter order or plan reuse: %d, want %d", n, tt.want)
		}
	}
	exec(t, db, `UPDATE t SET n = n + ? WHERE id = ?`, 5, 2)
	var n int64
	must(t, db.QueryRow(`SELECT n FROM t WHERE id = 2`).Scan(&n))
	if n != 15 {
		t.Fatal(n)
	}
	must(t, db.QueryRow(`SELECT COUNT(*) FROM t WHERE n > ? LIMIT ?, ?`, 15, 0, 1).Scan(&n))
	if n != 2 {
		t.Fatalf("COUNT must precede LIMIT: %d", n)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM t LIMIT ?, ?`, 1, 1).Scan(&n); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}

	prepared, err := db.Prepare(`SELECT * FROM t ORDER BY id`)
	must(t, err)
	defer prepared.Close()
	exec(t, db, `DROP TABLE t`)
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, active BOOLEAN)`)
	exec(t, db, `INSERT INTO t VALUES (7, 'new schema', TRUE)`)
	rows, err := prepared.Query()
	must(t, err)
	defer rows.Close()
	cols, err := rows.Columns()
	must(t, err)
	if !reflect.DeepEqual(cols, []string{"id", "name", "active"}) {
		t.Fatalf("stale prepared schema: %v", cols)
	}
	if !rows.Next() {
		t.Fatal("missing recreated row")
	}
	var id int64
	var name string
	var active bool
	must(t, rows.Scan(&id, &name, &active))
	if id != 7 || name != "new schema" || !active {
		t.Fatalf("%d %s %v", id, name, active)
	}
	if _, err := db.Exec(`CREATE TABLE defaults (id INTEGER PRIMARY KEY, n INTEGER DEFAULT (? + 2))`, 5); !errors.Is(err, sokvsql.ErrSyntax) {
		t.Fatal(err)
	}
}

func TestCompilerRejectsUnsupportedASTBeforeMutation(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)`)
	exec(t, db, `INSERT INTO t VALUES (1, 10), (2, 20)`)
	for _, q := range []string{
		`DELETE FROM t LIMIT 1`, `DELETE FROM t ORDER BY id`, `DELETE QUICK FROM t`,
		`DELETE FROM t WHERE id = 1 RETURNING id`, `DELETE t FROM t`,
		`UPDATE t SET n = 99 LIMIT 1`, `UPDATE IGNORE t SET n = 99`, `UPDATE t SET n = 99 ORDER BY id`,
		`UPDATE t AS x SET n = 99`, `UPDATE t, t AS x SET t.n = 99`,
		`INSERT IGNORE INTO t VALUES (1, 99)`, `REPLACE INTO t VALUES (1, 99)`,
		`INSERT INTO t VALUES (1, 99) ON DUPLICATE KEY UPDATE n = 99`, `INSERT INTO t SELECT 3, 30`,
		`DROP TABLE t, missing`, `CREATE TABLE copy LIKE t`, `CREATE TABLE copy AS SELECT * FROM t`,
		`CREATE TEMPORARY TABLE tmp (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE extra (id INTEGER PRIMARY KEY, n INTEGER CHECK(n > 0))`,
		`CREATE TABLE extra (id INTEGER PRIMARY KEY, n INTEGER REFERENCES t(id))`,
		`CREATE TABLE extra (id INTEGER PRIMARY KEY AUTO_INCREMENT)`,
		`CREATE TABLE extra (id INTEGER PRIMARY KEY, n INTEGER GENERATED ALWAYS AS (id + 1))`,
		`CREATE TABLE extra (id INTEGER PRIMARY KEY, n TEXT, INDEX(n(3)))`,
		`CREATE TABLE extra (id INTEGER, n INTEGER, PRIMARY KEY(id, n))`,
		`CREATE TABLE extra (id INTEGER PRIMARY KEY) ENGINE=InnoDB`,
		`CREATE TABLE extra (id INTEGER PRIMARY KEY, n TEXT COLLATE utf8mb4_general_ci)`,
		`CREATE TABLE extra (id INTEGER UNSIGNED PRIMARY KEY)`,
	} {
		t.Run(q, func(t *testing.T) {
			if _, err := db.Exec(q); err == nil {
				t.Fatalf("silently accepted: %s", q)
			}
		})
	}
	for _, q := range []string{
		`SELECT * FROM t FOR UPDATE`, `SELECT * FROM t LOCK IN SHARE MODE`,
		`SELECT DISTINCT n FROM t`, `SELECT n, COUNT(*) FROM t GROUP BY n`,
		`SELECT * FROM t WHERE id IN (1, 2)`, `SELECT CASE WHEN TRUE THEN 1 ELSE 2 END`,
		`SELECT * FROM t UNION SELECT * FROM t`, `WITH x AS (SELECT * FROM t) SELECT * FROM x`,
		`SELECT * FROM t INTO OUTFILE 'unexpected-output'`, `SELECT COUNT(id) FROM t`,
		`SELECT COUNT(DISTINCT 1) FROM t`, `SELECT SUM(n) FROM t`,
		`SELECT * FROM t ORDER BY 1`, `SELECT * FROM t USE INDEX (PRIMARY)`,
		`SELECT * FROM t WHERE n COLLATE utf8mb4_general_ci = 'a'`,
		`SELECT _latin1'abc'`, `SELECT @@version`, `SELECT @user_variable`,
		`SELECT GET_LOCK('lock', 1)`, `SELECT * FROM t JOIN t AS x ON t.id = x.id`,
	} {
		t.Run(q, func(t *testing.T) {
			rows, err := db.Query(q)
			if rows != nil {
				_ = rows.Close()
			}
			if err == nil {
				t.Fatalf("silently accepted: %s", q)
			}
		})
	}
	if count(t, db, "t") != 2 {
		t.Fatal("unsupported AST mutated rows")
	}
	var n int64
	must(t, db.QueryRow(`SELECT n FROM t WHERE id = 1`).Scan(&n))
	if n != 10 {
		t.Fatal("unsupported UPDATE was executed")
	}
	if err := db.QueryRow(`SELECT * FROM extra`).Scan(&n); !errors.Is(err, sokvsql.ErrTableNotFound) {
		t.Fatal(err)
	}
}

func TestPingCAPNamesLiteralsAndComments(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, "CREATE TABLE `MiX` (`Key` INTEGER PRIMARY KEY, `Value` TEXT)")
	exec(t, db, `INSERT INTO "MiX" VALUES (1, 'C:\tmp\file')`)
	var value string
	must(t, db.QueryRow("SELECT `Value` FROM `MiX` WHERE `Key` = 1").Scan(&value))
	if value != `C:\tmp\file` {
		t.Fatal(value)
	}
	must(t, db.QueryRow(`SELECT Value FROM MiX WHERE "Key" = 1`).Scan(&value))
	if err := db.QueryRow(`SELECT * FROM mix`).Scan(new(any)); !errors.Is(err, sokvsql.ErrTableNotFound) {
		t.Fatal(err)
	}
	var n int64
	must(t, db.QueryRow("# MySQL comment\nSELECT COUNT(1) AS total FROM `MiX`").Scan(&n))
	if n != 1 {
		t.Fatal(n)
	}
	// The two names differ only in case, but occupy distinct persisted keys.
	exec(t, db, `CREATE TABLE mix (id INTEGER PRIMARY KEY)`)
	if count(t, db, "mix") != 0 || count(t, db, "MiX") != 1 {
		t.Fatal("case-sensitive names aliased")
	}
}

func TestOversizedParserLiteralsAbortTransaction(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY)`)
	for _, literal := range []string{strings.Repeat("9", 256), "184467440737095516160000"} {
		tx := begin(t, db, nil)
		exec(t, tx, `INSERT INTO t VALUES (1)`)
		if err := tx.QueryRow("SELECT " + literal).Scan(new(any)); err == nil {
			t.Fatal("oversized INTEGER accepted")
		}
		if err := tx.Commit(); !errors.Is(err, sokvsql.ErrTxAborted) {
			t.Fatal(err)
		}
		if count(t, db, "t") != 0 {
			t.Fatal("parse failure did not roll back earlier writes")
		}
	}
	var large float64
	must(t, db.QueryRow(`SELECT 1e200`).Scan(&large))
	if large != 1e200 {
		t.Fatal(large)
	}
}

func TestSQLCrashRecovery(t *testing.T) {
	const marker = "SOKV_SQL_CRASH_DIR"
	config := func(dir string) sokv.Config {
		return sokv.Config{RootDir: dir, Name: "recovery", BufferPoolPages: 32, FlushInterval: time.Hour, VacuumInterval: -1}
	}
	if dir := os.Getenv(marker); dir != "" {
		kv, err := sokv.Open(config(dir))
		must(t, err)
		db := sql.OpenDB(sokvsql.NewConnector(kv))
		exec(t, db, `CREATE TABLE stable (id INTEGER PRIMARY KEY, n INTEGER)`)
		exec(t, db, `INSERT INTO stable VALUES (1, 9223372036854775807)`)
		exec(t, db, `CREATE UNIQUE INDEX stable_n ON stable (n)`)
		tx := begin(t, db, nil)
		exec(t, tx, `DROP INDEX stable_n ON stable`)
		exec(t, tx, `CREATE INDEX losing_index ON stable (n)`)
		exec(t, tx, `DROP TABLE stable`)
		exec(t, tx, `CREATE TABLE ghost (id INTEGER PRIMARY KEY, n TEXT UNIQUE)`)
		exec(t, tx, `INSERT INTO ghost VALUES (2, 'ghost')`)
		must(t, kv.Checkpoint()) // Force the loser transaction's WAL without committing it.
		os.Exit(0)               // Intentionally skip SQL/KV Close and all rollback defers.
	}
	dir, err := os.MkdirTemp("", "sokv-sql-crash-")
	must(t, err)
	t.Logf("artifacts: %s", dir)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := osexec.CommandContext(ctx, os.Args[0], "-test.run=^TestSQLCrashRecovery$")
	cmd.Env = append(os.Environ(), marker+"="+dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("crash helper: %v\n%s", err, out)
	}
	for range 2 {
		kv, err := sokv.Open(config(dir))
		must(t, err)
		db := sql.OpenDB(sokvsql.NewConnector(kv))
		var n int64
		checkAccess(t, db, "index lookup", "stable_n", `EXPLAIN SELECT n FROM stable WHERE n = ?`, int64(math.MaxInt64))
		err = db.QueryRow(`SELECT n FROM stable WHERE n = ?`, int64(math.MaxInt64)).Scan(&n)
		ghostErr := db.QueryRow(`SELECT COUNT(*) FROM ghost`).Scan(new(int64))
		must(t, db.Close())
		must(t, kv.Close())
		must(t, err)
		if n != math.MaxInt64 || !errors.Is(ghostErr, sokvsql.ErrTableNotFound) {
			t.Fatalf("recovery: n=%d ghost=%v", n, ghostErr)
		}
	}
}

func TestBinaryTableStorageReopenAndFormatRejection(t *testing.T) {
	db, kv, cfg := open(t)
	exec(t, db, `CREATE TABLE binary_rows (id INTEGER PRIMARY KEY, text TEXT DEFAULT NULL, empty TEXT DEFAULT '', payload BLOB, enabled BOOLEAN DEFAULT FALSE)`)
	payload := bytes.Repeat([]byte{0, 1, 255, 128, 34}, 5000)
	exec(t, db, `INSERT INTO binary_rows (id, payload) VALUES (?, ?)`, int64(math.MinInt64), payload)
	raw, err := kv.Begin(context.Background(), true)
	must(t, err)
	defer raw.Close()
	catalog, found, err := raw.Get([]byte("\x00sokv.sql/v1/m/binary_rows"))
	must(t, err)
	if !found || !bytes.HasPrefix(catalog, []byte("SKS\x03")) {
		t.Fatalf("catalog is not binary: %x", catalog)
	}
	table, err := raw.Bucket([]byte("\x00sokv.sql/v1/t/binary_rows"))
	must(t, err)
	if table == nil {
		t.Fatal("table bucket is missing")
	}
	pairs, err := table.Scan(nil, nil)
	must(t, err)
	if len(pairs) != 1 || !bytes.HasPrefix(pairs[0].Value, []byte("SKR\x02")) {
		t.Fatal("row is not binary")
	}
	must(t, raw.Close())
	must(t, db.Close())
	must(t, kv.Close())
	kv2, err := sokv.Open(cfg)
	must(t, err)
	db2 := sql.OpenDB(sokvsql.NewConnector(kv2))
	defer func() { must(t, db2.Close()); must(t, kv2.Close()) }()
	var id int64
	var text sql.NullString
	var empty string
	var blob []byte
	var enabled bool
	must(t, db2.QueryRow(`SELECT * FROM binary_rows`).Scan(&id, &text, &empty, &blob, &enabled))
	if id != math.MinInt64 || text.Valid || empty != "" || enabled || !bytes.Equal(blob, payload) {
		t.Fatal("binary row or defaults changed across reopen")
	}
	// Model a table created by the previous JSON writer. Errors must not rewrite
	// the old catalog or make the table silently disappear into another namespace.
	old := []byte(`{"Version":1,"Columns":[{"Name":"id","Kind":"INTEGER","NotNull":true}],"Primary":0}`)
	writer, err := kv2.Begin(context.Background(), false)
	must(t, err)
	defer writer.Close()
	_, err = writer.Put([]byte("\x00sokv.sql/v1/m/legacy"), old)
	must(t, err)
	must(t, writer.Commit())
	if err := db2.QueryRow(`SELECT * FROM legacy`).Scan(&id); !errors.Is(err, sokvsql.ErrStorageFormat) {
		t.Fatal(err)
	}
	if _, err := db2.Exec(`INSERT INTO legacy VALUES (1)`); !errors.Is(err, sokvsql.ErrStorageFormat) {
		t.Fatal(err)
	}
	if _, err := db2.Exec(`CREATE TABLE IF NOT EXISTS legacy (id INTEGER PRIMARY KEY)`); !errors.Is(err, sokvsql.ErrStorageFormat) {
		t.Fatal(err)
	}
	reader, err := kv2.Begin(context.Background(), true)
	must(t, err)
	defer reader.Close()
	got, found, err := reader.Get([]byte("\x00sokv.sql/v1/m/legacy"))
	must(t, err)
	must(t, reader.Close())
	if !found || !bytes.Equal(got, old) {
		t.Fatal("incompatible catalog was changed")
	}
}

func ExampleNewConnector() {
	kv, err := sokv.Open(sokv.Config{RootDir: "data", Name: "example"})
	if err != nil {
		panic(err)
	}
	defer kv.Close()
	pool := sql.OpenDB(sokvsql.NewConnector(kv))
	defer pool.Close()
	if _, err := pool.Exec(`CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT)`); err != nil {
		panic(err)
	}
	tx, err := pool.BeginTx(context.Background(), nil)
	if err != nil {
		panic(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT INTO users VALUES (?, ?)`, 1, "Alice"); err != nil {
		panic(err)
	}
	var name string
	if err := tx.QueryRow(`SELECT name FROM users WHERE id = ?`, 1).Scan(&name); err != nil {
		panic(err)
	}
	if err := tx.Commit(); err != nil {
		panic(err)
	}
	fmt.Println(name)
}
