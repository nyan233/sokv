package sql_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nyan233/sokv"
	sokvsql "github.com/nyan233/sokv/sql"
)

func TestMembershipAndMultiLookup(t *testing.T) {
	db, _, _ := open(t)
	for _, tc := range []struct {
		query string
		want  any
	}{
		{`SELECT 2 IN (1,2,NULL)`, true}, {`SELECT 2 NOT IN (1,2,NULL)`, false},
		{`SELECT 3 IN (1,2,NULL)`, nil}, {`SELECT 3 NOT IN (1,2,NULL)`, nil},
		{`SELECT NULL IN (1,2)`, nil}, {`SELECT 3 NOT IN (1,2)`, true},
		{`SELECT 2 IN (1+1,3) AND 4 NOT IN (5,6)`, true},
	} {
		var got any
		must(t, db.QueryRow(tc.query).Scan(&got))
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s: %#v", tc.query, got)
		}
	}
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, tag TEXT, n INTEGER, INDEX tags(tag))`)
	exec(t, db, `INSERT INTO t VALUES (1,'a',NULL),(2,'b',2),(3,'b',3),(4,'c',4)`)
	for _, where := range []string{`id=999 AND tag IN (42)`, `id=999 AND tag NOT IN (42)`} {
		var n int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM t WHERE ` + where).Scan(&n); !errors.Is(err, sokvsql.ErrConstraint) {
			t.Fatalf("index narrowing hid a comparison error: %s: %v", where, err)
		}
	}
	for _, tc := range []struct {
		where, access string
		count         int64
	}{
		{`id IN (3,1,1,NULL)`, "primary multi lookup", 2},
		{`tag IN ('b','b',NULL)`, "index multi lookup", 2},
		{`id NOT IN (1,2,NULL)`, "table scan", 0},
		{`id IN (1.0, 3.0)`, "table scan", 2},
		{`id IN (1,2) AND n IS NULL`, "primary multi lookup", 1},
	} {
		var count int64
		must(t, db.QueryRow(`SELECT COUNT(*) FROM t WHERE `+tc.where).Scan(&count))
		if count != tc.count {
			t.Fatal(tc, count)
		}
		var access string
		var index any
		must(t, db.QueryRow(`EXPLAIN SELECT * FROM t WHERE `+tc.where).Scan(&access, &index))
		if access != tc.access {
			t.Fatal(tc, access)
		}
	}
	stmt, err := db.Prepare(`SELECT id FROM t WHERE id IN (?,?) ORDER BY id`)
	must(t, err)
	defer stmt.Close()
	rows, err := stmt.Query(3, 1)
	must(t, err)
	var ids []int64
	for rows.Next() {
		var id int64
		must(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	must(t, rows.Close())
	if !reflect.DeepEqual(ids, []int64{1, 3}) {
		t.Fatal(ids)
	}
	exec(t, db, `UPDATE t SET n=9 WHERE t.id IN (1,2)`)
	exec(t, db, `DELETE FROM t WHERE t.id IN (3,4)`)
	if count(t, db, "t") != 2 {
		t.Fatal("DML IN")
	}
	if _, err = db.Exec(`UPDATE t SET n=1 WHERE other.id=1`); err == nil {
		t.Fatal("accepted another table")
	}
}

func TestTimestampDateIndexesAndReopen(t *testing.T) {
	db, kv, cfg := open(t)
	exec(t, db, `CREATE TABLE events (id INTEGER PRIMARY KEY, at DATETIME, day DATE, INDEX by_time(at), INDEX by_day(day))`)
	at := time.Date(2026, 12, 6, 12, 34, 56, 123456789, time.FixedZone("+8", 8*3600))
	exec(t, db, `INSERT INTO events VALUES (1,?,?),(2,?,NULL),(3,NULL,NULL)`, at, at, time.Time{})
	var got, day time.Time
	must(t, db.QueryRow(`SELECT at,day FROM events WHERE id=1`).Scan(&got, &day))
	if !got.Equal(at) || got.Location() != time.UTC || !day.Equal(time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)) {
		t.Fatal(got, day)
	}
	var n int
	must(t, db.QueryRow(`SELECT COUNT(*) FROM events WHERE at IN (?,?)`, at.UTC(), time.Time{}).Scan(&n))
	if n != 2 {
		t.Fatal(n)
	}
	var access, index string
	must(t, db.QueryRow(`EXPLAIN SELECT * FROM events WHERE at >= ?`, at).Scan(&access, &index))
	if access != "index range" {
		t.Fatal(access, index)
	}
	exec(t, db, `INSERT INTO events(id,at) VALUES (4,'2026-12-06T04:34:56.123456789Z')`)
	for _, tc := range []struct {
		where string
		want  int
	}{
		{`at IN ('2026-12-06T12:34:56.123456789+08:00')`, 2},
		{`at > '2026-12-06T04:34:56.123456788Z'`, 2},
		{`day < '2026-12-06T12:00:00Z'`, 1},
		{`day IN ('2026-12-06T12:00:00Z')`, 0},
	} {
		must(t, db.QueryRow(`SELECT COUNT(*) FROM events WHERE `+tc.where).Scan(&n))
		if n != tc.want {
			t.Fatal(tc.where, n)
		}
	}
	must(t, db.Close())
	must(t, kv.Close())
	reopened, err := sokv.Open(cfg)
	must(t, err)
	defer reopened.Close()
	conn := sql.OpenDB(sokvsql.NewConnector(reopened))
	defer conn.Close()
	must(t, conn.QueryRow(`SELECT at FROM events WHERE id=4`).Scan(&got))
	if !got.Equal(at) {
		t.Fatal(got)
	}
}

func TestAlterAcrossScanPagesAndLateFailure(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER, UNIQUE INDEX by_n(n))`)
	tx := begin(t, db, nil)
	for i := range 300 {
		exec(t, tx, `INSERT INTO t VALUES (?,?)`, i, i)
	}
	must(t, tx.Commit())
	exec(t, db, `ALTER TABLE t MODIFY n TEXT NOT NULL, RENAME INDEX by_n TO renamed_n`)
	rows, err := db.Query(`SELECT id,n FROM t ORDER BY id`)
	must(t, err)
	var seen int
	for rows.Next() {
		var id int
		var value string
		must(t, rows.Scan(&id, &value))
		if id != seen || value != strconv.Itoa(seen) {
			t.Fatal(id, value, seen)
		}
		seen++
	}
	must(t, rows.Err())
	must(t, rows.Close())
	if seen != 300 {
		t.Fatal(seen)
	}
	var id int
	must(t, db.QueryRow(`SELECT id FROM t WHERE n='255'`).Scan(&id))
	if id != 255 {
		t.Fatal(id)
	}
	exec(t, db, `UPDATE t SET n='invalid' WHERE id=299`)
	if _, err := db.Exec(`ALTER TABLE t MODIFY n INTEGER NOT NULL`); !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatal(err)
	}
	info, err := sokvsql.DescribeTable(context.Background(), db, "t")
	must(t, err)
	if info.Columns[1].DataType != "TEXT" || count(t, db, "t") != 300 {
		t.Fatal(info)
	}
	must(t, db.QueryRow(`SELECT id FROM t WHERE n='255'`).Scan(&id))
	if id != 255 {
		t.Fatal("index damaged by rolled back migration", id)
	}
	exec(t, db, `UPDATE t SET n='299' WHERE id=299`)
	exec(t, db, `ALTER TABLE t MODIFY n INTEGER NOT NULL`)
	var sum int
	must(t, db.QueryRow(`SELECT SUM(n) FROM t`).Scan(&sum))
	if sum != 300*299/2 {
		t.Fatal(sum)
	}
}

func TestShowCreateRecreatesDefaults(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE original(id INTEGER PRIMARY KEY, b BLOB DEFAULT X'00ff', empty BLOB DEFAULT X'', note TEXT DEFAULT 'a''b\c', at TIMESTAMP DEFAULT '2026-12-06T04:34:56.123456789Z', ratio REAL DEFAULT 0.5)`)
	var name, ddl string
	must(t, db.QueryRow(`SHOW CREATE TABLE original`).Scan(&name, &ddl))
	exec(t, db, strings.Replace(ddl, `"original"`, `"copy"`, 1))
	a, err := sokvsql.DescribeTable(context.Background(), db, "original")
	must(t, err)
	b, err := sokvsql.DescribeTable(context.Background(), db, "copy")
	must(t, err)
	if !reflect.DeepEqual(a.Columns, b.Columns) {
		t.Fatalf("defaults changed: %#v != %#v", a.Columns, b.Columns)
	}
	exec(t, db, `INSERT INTO copy(id) VALUES (1)`)
	var blob, empty []byte
	var note string
	must(t, db.QueryRow(`SELECT b,empty,note FROM copy WHERE id=1`).Scan(&blob, &empty, &note))
	if !bytes.Equal(blob, []byte{0, 255}) || empty == nil || len(empty) != 0 || note != "a'b\\c" {
		t.Fatal(blob, empty, note)
	}
}

func TestAlterLayoutsMetadataAndSnapshots(t *testing.T) {
	db, kv, cfg := open(t)
	exec(t, db, `CREATE TABLE users (id INTEGER PRIMARY KEY AUTO_INCREMENT, name TEXT, score INTEGER, INDEX by_score(score))`)
	exec(t, db, `INSERT INTO users(name,score) VALUES ('one',10),('two',20)`)
	reader := begin(t, db, &sql.TxOptions{ReadOnly: true})
	rawBefore := beginRaw(t, kv)
	bucket, err := rawBefore.Bucket([]byte("\x00sokv.sql/v1/t/users"))
	must(t, err)
	before, err := bucket.Scan(nil, nil)
	must(t, err)
	must(t, rawBefore.Close())
	exec(t, db, `ALTER TABLE users ADD COLUMN status TEXT NOT NULL DEFAULT 'old' AFTER id`)
	exec(t, db, `ALTER TABLE users ALTER COLUMN status SET DEFAULT 'new'`)
	exec(t, db, `ALTER TABLE users RENAME COLUMN name TO label`)
	rawAfter := beginRaw(t, kv)
	bucket, err = rawAfter.Bucket([]byte("\x00sokv.sql/v1/t/users"))
	must(t, err)
	after, err := bucket.Scan(nil, nil)
	must(t, err)
	must(t, rawAfter.Close())
	if !reflect.DeepEqual(before, after) {
		t.Fatal("metadata-only DDL rewrote existing rows")
	}
	var name, status string
	must(t, reader.QueryRow(`SELECT name FROM users WHERE id=1`).Scan(&name))
	if name != "one" {
		t.Fatal(name)
	}
	must(t, db.QueryRow(`SELECT status FROM users WHERE id=1`).Scan(&status))
	if status != "old" {
		t.Fatal(status)
	}
	generatedID(t, db, 3, `INSERT INTO users(label,score) VALUES ('three',30)`)
	must(t, db.QueryRow(`SELECT status FROM users WHERE id=3`).Scan(&status))
	if status != "new" {
		t.Fatal(status)
	}
	info, err := sokvsql.DescribeTable(context.Background(), db, "users")
	must(t, err)
	if len(info.Columns) != 4 || info.Columns[1].Name != "status" || info.Columns[1].Default != "new" || !info.Columns[0].AutoIncrement {
		t.Fatal(info)
	}
	exec(t, db, `ALTER TABLE users MODIFY COLUMN score TEXT`)
	var score string
	must(t, db.QueryRow(`SELECT score FROM users WHERE score='20'`).Scan(&score))
	if score != "20" {
		t.Fatal(score)
	}
	exec(t, db, `ALTER TABLE users DROP COLUMN label, ADD COLUMN label TEXT DEFAULT 'replacement'`)
	must(t, db.QueryRow(`SELECT label FROM users WHERE id=1`).Scan(&name))
	if name != "replacement" {
		t.Fatal(name)
	}
	exec(t, db, `ALTER TABLE users RENAME TO people`)
	generatedID(t, db, 4, `INSERT INTO people(score) VALUES ('40')`)
	exec(t, db, `CREATE TABLE users (id INTEGER PRIMARY KEY)`)
	names, err := sokvsql.TableNames(context.Background(), db)
	must(t, err)
	if !reflect.DeepEqual(names, []string{"people", "users"}) {
		t.Fatal(names)
	}
	must(t, reader.QueryRow(`SELECT name FROM users WHERE id=2`).Scan(&name))
	if name != "two" {
		t.Fatal(name)
	}
	var table, ddl string
	must(t, db.QueryRow(`SHOW CREATE TABLE people`).Scan(&table, &ddl))
	if table != "people" || !bytes.Contains([]byte(ddl), []byte("AUTO_INCREMENT")) {
		t.Fatal(ddl)
	}
	must(t, reader.Commit())
	must(t, db.Close())
	must(t, kv.Close())
	reopened, err := sokv.Open(cfg)
	must(t, err)
	defer reopened.Close()
	conn := sql.OpenDB(sokvsql.NewConnector(reopened))
	defer conn.Close()
	info, err = sokvsql.DescribeTable(context.Background(), conn, "people")
	must(t, err)
	if info.Columns[1].Name != "status" {
		t.Fatal(info)
	}
	must(t, conn.QueryRow(`SELECT score,status FROM people WHERE id=1`).Scan(&score, &status))
	if score != "10" || status != "old" {
		t.Fatal(score, status)
	}
	generatedID(t, conn, 5, `INSERT INTO people(score) VALUES ('50')`)
}

func beginRaw(t *testing.T, kv *sokv.DB) *sokv.Transaction {
	t.Helper()
	tx, err := kv.Begin(context.Background(), true)
	must(t, err)
	return tx
}

func TestAlterFailureRollbackAndDefaultIsolation(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t(id INTEGER PRIMARY KEY, n TEXT)`)
	exec(t, db, `INSERT INTO t VALUES (1,'1'),(2,'bad')`)
	for _, query := range []string{`ALTER TABLE t MODIFY n INTEGER`, `ALTER TABLE t ADD required TEXT NOT NULL`, `ALTER TABLE t DROP id`, `ALTER TABLE t ADD x INTEGER, DROP missing`} {
		if _, err := db.Exec(query); err == nil {
			t.Fatal(query)
		}
		info, err := sokvsql.DescribeTable(context.Background(), db, "t")
		must(t, err)
		if len(info.Columns) != 2 || info.Columns[1].DataType != "TEXT" {
			t.Fatal(info)
		}
		var value string
		must(t, db.QueryRow(`SELECT n FROM t WHERE id=1`).Scan(&value))
		if value != "1" {
			t.Fatal(value)
		}
	}
	tx := begin(t, db, nil)
	exec(t, tx, `ALTER TABLE t ADD stamp TIMESTAMP DEFAULT '2026-01-01'`)
	var stamp time.Time
	must(t, tx.QueryRow(`SELECT stamp FROM t WHERE id=1`).Scan(&stamp))
	must(t, tx.Rollback())
	if _, err := db.Query(`SELECT stamp FROM t`); err == nil {
		t.Fatal("rolled back column visible")
	}
}

func TestUpsertUniqueTargetsIDsAndAtomicity(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t(id INTEGER PRIMARY KEY AUTO_INCREMENT, email TEXT UNIQUE, n INTEGER)`)
	generatedID(t, db, 1, `INSERT INTO t(email,n) VALUES ('a',1)`)
	generatedID(t, db, 1, `INSERT INTO t(email,n) VALUES ('a',2) ON DUPLICATE KEY UPDATE n=VALUES(n)+n`)
	var n int
	must(t, db.QueryRow(`SELECT n FROM t WHERE id=1`).Scan(&n))
	if n != 3 {
		t.Fatal(n)
	}
	if affected := exec(t, db, `INSERT IGNORE INTO t(email,n) VALUES ('a',99),('b',4)`); affected != 1 {
		t.Fatal(affected)
	}
	r, err := db.Exec(`INSERT IGNORE INTO t(email,n) VALUES ('a',99)`)
	must(t, err)
	id, err := r.LastInsertId()
	must(t, err)
	if id != 0 {
		t.Fatal(id)
	}
	if _, err = db.Exec(`INSERT INTO t(id,email,n) VALUES (1,'b',20) ON DUPLICATE KEY UPDATE n=20`); !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatal(err)
	}
	if _, err = db.Exec(`INSERT INTO t(email,n) VALUES ('a',10),('c',30) ON DUPLICATE KEY UPDATE n=1/0`); err == nil {
		t.Fatal("accepted invalid update")
	}
	must(t, db.QueryRow(`SELECT n FROM t WHERE id=1`).Scan(&n))
	if n != 3 {
		t.Fatal("failed UPSERT leaked", n)
	}
	tx := begin(t, db, nil)
	exec(t, tx, `INSERT INTO t(email,n) VALUES ('a',20) ON DUPLICATE KEY UPDATE n=VALUES(n)`)
	must(t, tx.Rollback())
	must(t, db.QueryRow(`SELECT n FROM t WHERE id=1`).Scan(&n))
	if n != 3 {
		t.Fatal(n)
	}
}

func TestUpsertConflictsAndReaderSnapshot(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t(id INTEGER PRIMARY KEY, tag TEXT UNIQUE, n INTEGER)`)
	exec(t, db, `INSERT INTO t VALUES (1,'one',1)`)
	reader := begin(t, db, &sql.TxOptions{ReadOnly: true})
	writer := begin(t, db, nil)
	exec(t, writer, `INSERT INTO t VALUES (1,'one',2) ON DUPLICATE KEY UPDATE n=VALUES(n)`)
	contender := begin(t, db, nil)
	if _, err := contender.Exec(`INSERT INTO t VALUES (2,'one',3) ON DUPLICATE KEY UPDATE n=VALUES(n)`); !errors.Is(err, sokv.ErrConflict) {
		t.Fatal(err)
	}
	must(t, contender.Rollback())
	var n int
	must(t, reader.QueryRow(`SELECT n FROM t WHERE id=1`).Scan(&n))
	if n != 1 {
		t.Fatal(n)
	}
	must(t, writer.Commit())
	must(t, reader.QueryRow(`SELECT n FROM t WHERE id=1`).Scan(&n))
	if n != 1 {
		t.Fatal(n)
	}
	must(t, db.QueryRow(`SELECT n FROM t WHERE id=1`).Scan(&n))
	if n != 2 {
		t.Fatal(n)
	}
}
