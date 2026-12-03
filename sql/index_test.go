package sql_test

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/nyan233/sokv"
	sokvsql "github.com/nyan233/sokv/sql"
)

func checkAccess(t *testing.T, q querier, wantAccess, wantIndex, query string, args ...any) {
	t.Helper()
	var access string
	var index sql.NullString
	must(t, q.QueryRow(query, args...).Scan(&access, &index))
	if access != wantAccess || index.Valid != (wantIndex != "") || index.String != wantIndex {
		t.Fatalf("%s got access %q with index %+v, want %q with index %q", query, access, index, wantAccess, wantIndex)
	}
}

func checkIndexedCount(t *testing.T, q querier, want int, query string, args ...any) {
	t.Helper()
	var got int
	must(t, q.QueryRow(query, args...).Scan(&got))
	if got != want {
		t.Fatalf("%s with %v: got %d, want %d", query, args, got, want)
	}
}

func TestSQLIndexAccessPaths(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, tag TEXT, n INTEGER, r REAL, payload BLOB, active BOOLEAN,
		INDEX tag_n(tag, n), INDEX real_values(r), INDEX blobs(payload), INDEX flags(active))`)
	exec(t, db, `INSERT INTO t VALUES (1, ?, NULL, ?, ?, FALSE), (2, ?, 2, ?, ?, TRUE),
		(3, ?, 3, 1.25, ?, TRUE), (4, ?, 4, -1.25, ?, NULL),
		(5, NULL, 5, NULL, NULL, NULL), (?, 'large', ?, 1e20, NULL, NULL)`,
		"a", math.Copysign(0, -1), []byte{}, "a", 0.0, []byte{0},
		"a\x00", []byte{0, 255}, "a\x00b", []byte{255}, int64(9007199254740993), int64(9007199254740993))

	for _, tc := range []struct {
		where, access, index string
		count                int
		args                 []any
	}{
		{"id = ?", "primary lookup", "PRIMARY", 1, []any{2}},
		{"id >= ? AND ? > id", "primary range", "PRIMARY", 2, []any{2, 4}},
		{"id > -1 AND id < 2", "primary range", "PRIMARY", 1, nil},
		{"id = ?", "table scan", "", 0, []any{float64(9007199254740993)}},
		{"id > ?", "table scan", "", 1, []any{float64(9007199254740993)}},
		{"tag = ?", "index range", "tag_n", 2, []any{"a"}},
		{"tag = ? AND n >= 2 AND n < 3", "index range", "tag_n", 1, []any{"a"}},
		{"tag = ? AND n IS NULL", "index range", "tag_n", 1, []any{"a"}},
		{"tag <= ? AND tag > ?", "index range", "tag_n", 1, []any{"a\x00", "a"}},
		{"tag < ?", "index range", "tag_n", 2, []any{"a\x00"}},
		{"tag IS NULL", "index range", "tag_n", 1, nil},
		{"n = 2", "table scan", "", 1, nil},
		{"tag = ?", "table scan", "", 0, []any{nil}},
		{"tag = ? OR n = ?", "table scan", "", 3, []any{"a", 4}},
		{"r = ?", "index range", "real_values", 2, []any{math.Copysign(0, -1)}},
		{"r < ?", "index range", "real_values", 1, []any{0.0}},
		{"r = ?", "table scan", "", 2, []any{0}},
		{"payload > ? AND payload <= ?", "index range", "blobs", 2, []any{[]byte{}, []byte{0, 255}}},
		{"payload = ?", "index range", "blobs", 1, []any{[]byte{}}},
		{"payload = ?", "table scan", "", 0, []any{[]byte(nil)}},
		{"active = TRUE", "index range", "flags", 2, nil},
	} {
		t.Run(tc.where+"/"+tc.access, func(t *testing.T) {
			query := "SELECT COUNT(*) FROM t WHERE " + tc.where
			checkAccess(t, db, tc.access, tc.index, "EXPLAIN "+query, tc.args...)
			checkIndexedCount(t, db, tc.count, query, tc.args...)
		})
	}
	for _, where := range []string{"tag = ? AND n = 'wrong'", "tag = ? AND 1 / 0 > 1"} {
		query := "SELECT id FROM t WHERE " + where
		checkAccess(t, db, "table scan", "", "EXPLAIN "+query, "absent")
		if err := db.QueryRow(query, "absent").Scan(new(int64)); !errors.Is(err, sokvsql.ErrConstraint) {
			t.Fatalf("WHERE %s masked a scalar error: %v", where, err)
		}
	}
}

func TestSQLPrimaryTextBoundsAndSecondaryOrdering(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t (id TEXT PRIMARY KEY, n INTEGER)`)
	long := strings.Repeat("a", sokv.MaxKeySize-1)
	exec(t, db, `INSERT INTO t VALUES ('', 1), ('a', 1), (?, 1), (?, 1), ('b', 1), (?, NULL)`, "a\x00", "a\x00b", long)
	for _, tc := range []struct {
		where string
		count int
		args  []any
	}{
		{"id > ? AND id <= ?", 2, []any{"a", "a\x00b"}},
		{"id > ?", 1, []any{long}},
		{"id <= ?", 5, []any{long}},
		{"id < ?", 4, []any{long}},
	} {
		query := "SELECT COUNT(*) FROM t WHERE " + tc.where
		checkAccess(t, db, "primary range", "PRIMARY", "EXPLAIN "+query, tc.args...)
		checkIndexedCount(t, db, tc.count, query, tc.args...)
	}
	exec(t, db, `DELETE FROM t WHERE id = ?`, long)
	exec(t, db, `CREATE INDEX n_idx ON t(n)`)
	rows, err := db.Query(`SELECT id FROM t WHERE n = 1 ORDER BY n LIMIT 3 OFFSET 1`)
	must(t, err)
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		must(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	must(t, rows.Err())
	if !slices.Equal(ids, []string{"a", "a\x00", "a\x00b"}) {
		t.Fatalf("ORDER BY ties changed: %q", ids)
	}
}

func TestSQLIndexMaintenanceAndRollback(t *testing.T) {
	db, kv, _ := open(t)
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, email TEXT UNIQUE, team TEXT, score REAL,
		UNIQUE KEY team_score(team, score), KEY team_idx(team))`)
	exec(t, db, `INSERT INTO t VALUES (1, 'one', 'a', 0.0), (2, NULL, 'a', NULL), (3, NULL, 'a', NULL), (4, 'four', 'b', NULL)`)
	checkAccess(t, db, "index lookup", "team_score", `EXPLAIN SELECT id FROM t WHERE team = 'a' AND score = 0.0`)
	checkIndexedCount(t, db, 2, `SELECT COUNT(*) FROM t WHERE email IS NULL`)
	for _, query := range []string{
		`INSERT INTO t VALUES (5, 'four', 'a', NULL)`,
		`INSERT INTO t VALUES (5, 'five', 'a', -0.0)`,
		`UPDATE t SET email = 'four' WHERE email = 'one'`,
		`UPDATE t SET team = 'a', score = 0 WHERE email = 'four'`,
	} {
		if _, err := db.Exec(query); !errors.Is(err, sokvsql.ErrConstraint) {
			t.Fatalf("%s: %v", query, err)
		}
	}
	tx := begin(t, db, nil)
	exec(t, tx, `UPDATE t SET id = 7, email = 'changed', score = 2 WHERE email = 'one'`)
	checkIndexedCount(t, tx, 0, `SELECT COUNT(*) FROM t WHERE email = 'one'`)
	checkIndexedCount(t, tx, 1, `SELECT COUNT(*) FROM t WHERE email = 'changed'`)
	checkIndexedCount(t, tx, 1, `SELECT COUNT(*) FROM t WHERE id = 7`)
	exec(t, tx, `INSERT INTO t VALUES (8, 'before_failure', 'c', NULL)`)
	if _, err := tx.Exec(`INSERT INTO t VALUES (9, 'four', 'a', NULL)`); !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatal(err)
	}
	if err := tx.Commit(); !errors.Is(err, sokvsql.ErrTxAborted) {
		t.Fatal(err)
	}
	checkIndexedCount(t, db, 0, `SELECT COUNT(*) FROM t WHERE email = 'before_failure' OR id = 7`)
	checkIndexedCount(t, db, 1, `SELECT COUNT(*) FROM t WHERE email = 'one'`)
	exec(t, db, `UPDATE t SET id = 9 WHERE email = 'one'`)
	var id int64
	must(t, db.QueryRow(`SELECT id FROM t WHERE email = 'one'`).Scan(&id))
	if id != 9 {
		t.Fatalf("unique index references id %d after a primary key update", id)
	}
	if deleted := exec(t, db, `DELETE FROM t WHERE team = 'a' AND score IS NULL`); deleted != 2 {
		t.Fatal(deleted)
	}
	exec(t, db, `DELETE FROM t WHERE email = 'four'`)
	exec(t, db, `INSERT INTO t VALUES (10, 'four', 'd', NULL)`)
	exec(t, db, `INSERT INTO t VALUES (11, 'duplicate_team', 'd', NULL)`)
	if _, err := db.Exec(`CREATE UNIQUE INDEX failed ON t(team)`); !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatal(err)
	}
	exec(t, db, `CREATE INDEX failed ON t(team)`) // The failed backfill did not leave a bucket behind.

	raw, err := kv.Begin(context.Background(), true)
	must(t, err)
	defer raw.Close()
	table, err := raw.Bucket([]byte("\x00sokv.sql/v1/t/t"))
	must(t, err)
	if table == nil {
		t.Fatal("missing table bucket")
	}
	index, err := table.Bucket([]byte("\x00email"))
	must(t, err)
	if index == nil {
		t.Fatal("missing index bucket")
	}
	pairs, err := index.Scan(nil, nil)
	must(t, err)
	if len(pairs) != 3 {
		t.Fatalf("email index has %d entries", len(pairs))
	}
}

func TestSQLIndexDDLAndSnapshots(t *testing.T) {
	db, kv, cfg := open(t)
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT)`)
	exec(t, db, `INSERT INTO t VALUES (1, 10, 'old'), (2, 20, 'new')`)
	before := begin(t, db, &sql.TxOptions{ReadOnly: true})
	stale := begin(t, db, nil)
	stmt, err := db.Prepare(`EXPLAIN SELECT id FROM t WHERE a = ?`)
	must(t, err)
	defer stmt.Close()
	checkPrepared := func(wantAccess, wantIndex string) {
		t.Helper()
		var gotAccess string
		var gotIndex sql.NullString
		must(t, stmt.QueryRow(10).Scan(&gotAccess, &gotIndex))
		if gotAccess != wantAccess || gotIndex.String != wantIndex {
			t.Fatalf("prepared plan: %s %+v", gotAccess, gotIndex)
		}
	}
	checkPrepared("table scan", "")
	writer := begin(t, db, nil)
	exec(t, writer, `CREATE INDEX idx ON t(a)`)
	checkAccess(t, writer, "index range", "idx", `EXPLAIN SELECT id FROM t WHERE a = 10`)
	checkIndexedCount(t, writer, 1, `SELECT COUNT(*) FROM t WHERE a = 10`)
	checkAccess(t, before, "table scan", "", `EXPLAIN SELECT id FROM t WHERE a = 10`)
	must(t, writer.Commit())
	checkPrepared("index range", "idx")
	if _, err := stale.Exec(`INSERT INTO t VALUES (3, 30, 'stale')`); !errors.Is(err, sokv.ErrConflict) {
		t.Fatalf("stale snapshot bypassed new index: %v", err)
	}
	must(t, stale.Rollback())
	checkAccess(t, before, "table scan", "", `EXPLAIN SELECT id FROM t WHERE a = 10`)
	must(t, before.Commit())
	indexed := begin(t, db, &sql.TxOptions{ReadOnly: true})
	dropper := begin(t, db, nil)
	exec(t, dropper, `DROP INDEX idx ON t`)
	exec(t, dropper, `CREATE UNIQUE INDEX idx ON t(b)`)
	checkAccess(t, dropper, "table scan", "", `EXPLAIN SELECT id FROM t WHERE a = 10`)
	checkAccess(t, dropper, "index lookup", "idx", `EXPLAIN SELECT id FROM t WHERE b = 'old'`)
	must(t, dropper.Commit())
	checkAccess(t, indexed, "index range", "idx", `EXPLAIN SELECT id FROM t WHERE a = 10`)
	checkIndexedCount(t, indexed, 1, `SELECT COUNT(*) FROM t WHERE a = 10`)
	checkPrepared("table scan", "")

	rolled := begin(t, db, nil)
	exec(t, rolled, `DROP INDEX idx ON t`)
	exec(t, rolled, `CREATE INDEX a_index ON t(a)`)
	must(t, rolled.Rollback())
	checkAccess(t, db, "index lookup", "idx", `EXPLAIN SELECT id FROM t WHERE b = 'old'`)
	if _, err := db.Exec(`DROP INDEX a_index ON t`); !errors.Is(err, sokvsql.ErrIndexNotFound) {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE INDEX idx ON t(a)`); !errors.Is(err, sokvsql.ErrIndexExists) {
		t.Fatal(err)
	}
	exec(t, db, `CREATE INDEX IF NOT EXISTS idx ON t(a)`)
	exec(t, db, `DROP INDEX IF EXISTS a_index ON t`)
	exec(t, db, `DROP TABLE t`)
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT, INDEX idx(b))`)
	exec(t, db, `INSERT INTO t VALUES (4, 40, 'new table')`)
	checkIndexedCount(t, indexed, 1, `SELECT COUNT(*) FROM t WHERE a = 10`)
	checkIndexedCount(t, db, 0, `SELECT COUNT(*) FROM t WHERE b = 'old'`)
	must(t, indexed.Commit())
	must(t, db.Close())
	must(t, kv.Close())

	reopened, err := sokv.Open(cfg)
	must(t, err)
	defer reopened.Close()
	sqlDB := sql.OpenDB(sokvsql.NewConnector(reopened))
	defer sqlDB.Close()
	checkAccess(t, sqlDB, "index range", "idx", `EXPLAIN SELECT id FROM t WHERE b = 'new table'`)
	checkIndexedCount(t, sqlDB, 1, `SELECT COUNT(*) FROM t WHERE b = 'new table'`)
}

func TestSQLIndexKeyLimitAndIndependentTableWriters(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE a (id INTEGER PRIMARY KEY, v BLOB UNIQUE)`)
	exec(t, db, `CREATE TABLE b (id INTEGER PRIMARY KEY, v BLOB UNIQUE)`)
	first := begin(t, db, nil)
	second := begin(t, db, nil)
	exec(t, first, `INSERT INTO a VALUES (1, ?)`, []byte{1})
	exec(t, second, `INSERT INTO b VALUES (1, ?)`, []byte{1})
	must(t, second.Commit())
	must(t, first.Commit())
	if _, err := db.Exec(`INSERT INTO a VALUES (2, ?)`, make([]byte, sokv.MaxKeySize)); !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatal(err)
	}
	checkIndexedCount(t, db, 0, `SELECT COUNT(*) FROM a WHERE id = 2`)
	checkIndexedCount(t, db, 1, `SELECT COUNT(*) FROM b WHERE v = ?`, []byte{1})

	exec(t, db, `CREATE TABLE text_keys (id INTEGER PRIMARY KEY, v TEXT UNIQUE)`)
	long := strings.Repeat("a", sokv.MaxKeySize-3)
	exec(t, db, `INSERT INTO text_keys VALUES (1, ?), (2, ?), (3, 'b'), (4, NULL)`, long, long[:len(long)-1])
	checkAccess(t, db, "index lookup", "v", `EXPLAIN SELECT id FROM text_keys WHERE v = ?`, long)
	checkIndexedCount(t, db, 1, `SELECT COUNT(*) FROM text_keys WHERE v = ?`, long)
	checkAccess(t, db, "index range", "v", `EXPLAIN SELECT id FROM text_keys WHERE v > ?`, long)
	checkIndexedCount(t, db, 1, `SELECT COUNT(*) FROM text_keys WHERE v > ?`, long)
	checkIndexedCount(t, db, 2, `SELECT COUNT(*) FROM text_keys WHERE v <= ?`, long)
	if _, err := db.Exec(`INSERT INTO text_keys VALUES (5, ?)`, long+"x"); !errors.Is(err, sokvsql.ErrConstraint) {
		t.Fatal(err)
	}
}
