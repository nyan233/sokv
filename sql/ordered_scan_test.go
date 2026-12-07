package sql_test

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/nyan233/sokv"
	sokvsql "github.com/nyan233/sokv/sql"
)

type rowsQueryer interface {
	Query(string, ...any) (*sql.Rows, error)
}

func collectOrderedRows(t *testing.T, q rowsQueryer, query string, args ...any) [][]any {
	t.Helper()
	rows, err := q.Query(query, args...)
	must(t, err)
	defer rows.Close()
	columns, err := rows.Columns()
	must(t, err)
	var result [][]any
	for rows.Next() {
		row := make([]any, len(columns))
		refs := make([]any, len(columns))
		for i := range refs {
			refs[i] = &row[i]
		}
		must(t, rows.Scan(refs...))
		result = append(result, row)
	}
	must(t, rows.Err())
	return result
}

func TestOrderedScansAndTopNMatchFullSort(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t(id INTEGER PRIMARY KEY, tenant INTEGER, at TIMESTAMP, score INTEGER, nullable INTEGER,
		INDEX by_tenant_time(tenant,at), INDEX by_nullable(nullable))`)
	exec(t, db, `CREATE TABLE singleton(dummy INTEGER PRIMARY KEY)`)
	exec(t, db, `INSERT INTO singleton VALUES(1)`)
	tx := begin(t, db, nil)
	for i := 1; i <= 600; i++ {
		var nullable any = i % 11
		if i%7 == 0 {
			nullable = nil
		}
		exec(t, tx, `INSERT INTO t VALUES(?,?,?,?,?)`, i, i%3, time.Unix(int64(i/4), 0), (i*97)%31, nullable)
	}
	must(t, tx.Commit())
	for _, tc := range []struct {
		where, order, tail, plan, index string
	}{
		{"", "id DESC", "", "primary reverse scan", "PRIMARY"},
		{"", "id DESC", "LIMIT 17 OFFSET 123", "primary reverse scan + limit", "PRIMARY"},
		{"id>=10 AND id<590", "id DESC", "LIMIT 50", "primary reverse scan + limit", "PRIMARY"},
		{"id>590", "id ASC", "LIMIT 50 OFFSET 2", "primary ordered scan + limit", "PRIMARY"},
		{"tenant=1", "at DESC,id DESC", "LIMIT 50 OFFSET 9", "index reverse scan + limit", "by_tenant_time"},
		{"tenant=1", "tenant DESC,at ASC,id ASC", "LIMIT 20", "index ordered scan + limit", "by_tenant_time"},
		{"tenant=1 AND at>='1970-01-01T00:01:00Z'", "at DESC,id DESC", "LIMIT 20", "index reverse scan + limit", "by_tenant_time"},
		{"tenant=1", "at DESC,id ASC", "LIMIT 50 OFFSET 5", "index range + top-n", "by_tenant_time"},
		{"tenant=1", "id DESC", "LIMIT 30", "index range + top-n", "by_tenant_time"},
		{"", "score DESC,id ASC", "LIMIT 20 OFFSET 7", "table scan + top-n", ""},
		{"", "nullable DESC,id DESC", "LIMIT 80 OFFSET 500", "index reverse scan + limit", "by_nullable"},
		{"", "nullable ASC,id ASC", "LIMIT 110", "index ordered scan + limit", "by_nullable"},
		{"nullable IS NULL", "nullable DESC,id DESC", "LIMIT 30", "index reverse scan + limit", "by_nullable"},
		{"", "nullable ASC,id DESC", "LIMIT 10", "table scan + top-n", ""},
		{"score=7", "id DESC", "LIMIT 10", "primary reverse scan + limit", "PRIMARY"},
		{"score=7 OR score=11", "id DESC", "LIMIT 10", "primary reverse scan", "PRIMARY"},
		{"", "id DESC,score ASC", "LIMIT 10", "primary reverse scan + limit", "PRIMARY"},
		{"", "id DESC", "LIMIT 0 OFFSET 100", "primary reverse scan + limit", "PRIMARY"},
		{"", "score DESC,id ASC", "LIMIT 9223372036854775807 OFFSET 9223372036854775807", "table scan + top-n", ""},
	} {
		tail := ""
		if tc.where != "" {
			tail = " WHERE " + tc.where
		}
		tail += " ORDER BY " + tc.order + " " + tc.tail
		t.Run(tail, func(t *testing.T) {
			query := "SELECT t.* FROM t" + tail
			// A one-row CROSS JOIN exercises the unchanged materialize/sort
			// executor with exactly the same rows, predicates and ordering.
			want := collectOrderedRows(t, db, "SELECT t.* FROM t CROSS JOIN singleton"+tail)
			got := collectOrderedRows(t, db, query)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("ordered path differs: got %d rows, want %d", len(got), len(want))
			}
			checkAccess(t, db, tc.plan, tc.index, "EXPLAIN "+query)
		})
	}
	stmt, err := db.Prepare(`SELECT id FROM t WHERE tenant=? ORDER BY at DESC,id DESC LIMIT ? OFFSET ?`)
	must(t, err)
	defer stmt.Close()
	for _, tenant := range []int{1, 2, 0} {
		rows, err := stmt.Query(tenant, 1, 0)
		must(t, err)
		if !rows.Next() {
			t.Fatal("prepared ordered query returned no row")
		}
		var id int
		must(t, rows.Scan(&id))
		must(t, rows.Close())
		want := 600 - (3-tenant)%3
		if id != want {
			t.Fatal(id, want)
		}
	}
}

func TestOrderedLimitSnapshotsAndErrors(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER, INDEX by_v(v))`)
	exec(t, db, `INSERT INTO t VALUES(1,1),(2,2),(3,3),(4,NULL)`)
	reader := begin(t, db, &sql.TxOptions{ReadOnly: true})
	writer := begin(t, db, nil)
	exec(t, writer, `DELETE FROM t WHERE id=3`)
	exec(t, writer, `UPDATE t SET v=8 WHERE id=2`)
	exec(t, writer, `INSERT INTO t VALUES(5,9)`)
	for _, query := range []string{`SELECT id FROM t ORDER BY id DESC LIMIT 1`, `SELECT id FROM t ORDER BY v DESC,id DESC LIMIT 1`} {
		got := collectOrderedRows(t, writer, query)
		if !reflect.DeepEqual(got, [][]any{{int64(5)}}) {
			t.Fatal(query, got)
		}
	}
	must(t, writer.Commit())
	old := collectOrderedRows(t, reader, `SELECT id FROM t ORDER BY v DESC,id DESC LIMIT 1`)
	if !reflect.DeepEqual(old, [][]any{{int64(3)}}) {
		t.Fatal(old)
	}
	must(t, reader.Commit())
	for _, suffix := range []string{`ORDER BY id DESC LIMIT 1`, `ORDER BY v DESC LIMIT 1`, `ORDER BY id DESC LIMIT 0`} {
		var id int
		err := db.QueryRow(`SELECT id FROM t WHERE 10/(id-1)>0 ` + suffix).Scan(&id)
		if !errors.Is(err, sokvsql.ErrConstraint) {
			t.Fatalf("LIMIT hid an expression failure: %s: %v", suffix, err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := db.QueryContext(ctx, `SELECT * FROM t ORDER BY id DESC LIMIT 1`); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestReverseTextBoundsAndNullableUniqueIndex(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t(id TEXT PRIMARY KEY, code TEXT)`)
	long := strings.Repeat("a", sokv.MaxKeySize-1)
	exec(t, db, `INSERT INTO t VALUES('',NULL),('a','a'),(?,NULL),(?,'b'),('b',NULL),(?,NULL)`, "a\x00", "a\x00b", long)
	got := collectOrderedRows(t, db, `SELECT id FROM t WHERE id<=? ORDER BY id DESC LIMIT 3 OFFSET 1`, long)
	want := [][]any{{"a\x00b"}, {"a\x00"}, {"a"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatal(got)
	}
	got = collectOrderedRows(t, db, `SELECT id FROM t WHERE id<? ORDER BY id DESC`, "a\x00")
	if !reflect.DeepEqual(got, [][]any{{"a"}, {""}}) {
		t.Fatal(got)
	}
	// Leave one byte for the nullable unique index's NULL tag before adding it.
	exec(t, db, `DELETE FROM t WHERE id=?`, long)
	long = strings.Repeat("a", sokv.MaxKeySize-2)
	exec(t, db, `INSERT INTO t VALUES(?,NULL)`, long)
	exec(t, db, `CREATE UNIQUE INDEX code ON t(code)`)
	// Nullable unique keys carry a primary suffix; non-NULL keys do not.
	// Both encodings must agree with the same DESC ordering across the boundary.
	got = collectOrderedRows(t, db, `SELECT id FROM t ORDER BY code DESC,id DESC LIMIT 4`)
	if !reflect.DeepEqual(got, [][]any{{"a\x00b"}, {"a"}, {"b"}, {long}}) {
		t.Fatal(got)
	}
	checkAccess(t, db, "index reverse scan + limit", "code", `EXPLAIN SELECT id FROM t ORDER BY code DESC,id DESC LIMIT 4`)
}
