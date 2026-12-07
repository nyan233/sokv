package sql_test

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// The identical benchmark also runs on the pre-optimization main commit.
// Dataset setup and preparation are excluded; every result is checked in full.
func BenchmarkSQLOrderedLimit(b *testing.B) {
	const rowCount = 20000
	const resultCount = 50
	queries := []struct{ name, query string }{
		{"PrimaryDesc", `SELECT id,payload FROM ordered_bench ORDER BY id DESC LIMIT 50`},
		{"TenantTimeDesc", `SELECT id,payload FROM ordered_bench WHERE tenant=7 ORDER BY created DESC,id DESC LIMIT 50`},
		{"UnindexedTopN", `SELECT id,payload FROM ordered_bench ORDER BY score DESC,id ASC LIMIT 50`},
	}
	for _, query := range queries {
		b.Run(query.name, func(b *testing.B) {
			db, _, _ := open(b)
			exec(b, db, `CREATE TABLE ordered_bench(id INTEGER PRIMARY KEY, tenant INTEGER, created INTEGER, score INTEGER, payload TEXT, INDEX by_tenant_time(tenant,created))`)
			tx, err := db.Begin()
			must(b, err)
			defer tx.Rollback()
			payload := strings.Repeat("x", 128)
			for first := 0; first < rowCount; first += 100 {
				values := make([]string, 100)
				for j := range values {
					i := first + j
					values[j] = fmt.Sprintf("(%d,%d,%d,%d,'%s')", i, i%16, i/4, (i*7919)%10007, payload)
				}
				exec(b, tx, `INSERT INTO ordered_bench VALUES `+strings.Join(values, ","))
			}
			must(b, tx.Commit())
			want := make([]int, rowCount)
			for i := range want {
				want[i] = i
			}
			switch query.name {
			case "PrimaryDesc":
				slices.Reverse(want)
			case "TenantTimeDesc":
				want = slices.DeleteFunc(want, func(i int) bool { return i%16 != 7 })
				slices.Reverse(want)
			case "UnindexedTopN":
				slices.SortFunc(want, func(a, b int) int {
					return cmp.Or(cmp.Compare((b*7919)%10007, (a*7919)%10007), cmp.Compare(a, b))
				})
			}
			want = want[:resultCount]
			stmt, err := db.Prepare(query.query)
			must(b, err)
			defer stmt.Close()
			run := func() {
				rows, err := stmt.Query()
				must(b, err)
				defer rows.Close()
				n := 0
				for rows.Next() {
					var id int
					var value string
					must(b, rows.Scan(&id, &value))
					if n >= len(want) || id != want[n] || value != payload {
						b.Fatalf("unexpected row %d: id=%d", n, id)
					}
					n++
				}
				must(b, rows.Err())
				if n != len(want) {
					b.Fatal(n)
				}
			}
			run()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				run()
			}
		})
	}
}
