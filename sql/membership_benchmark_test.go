package sql_test

import (
	"fmt"
	"strings"
	"testing"
)

// Compare the IN multi-lookup plan with the equivalent existing OR scan on the
// same 10k-row shape and the test helper's 64-page buffer pool. Setup is excluded.
func BenchmarkSQLMembership(b *testing.B) {
	queries := []struct{ name, where string }{
		{"PrimaryIN", `id IN (2,102,502,1002,2002,4002,7002,9002)`},
		{"EquivalentOR", `id=2 OR id=102 OR id=502 OR id=1002 OR id=2002 OR id=4002 OR id=7002 OR id=9002`},
	}
	for _, query := range queries {
		b.Run(query.name, func(b *testing.B) {
			db, _, _ := open(b)
			if _, err := db.Exec(`CREATE TABLE t(id INTEGER PRIMARY KEY, value TEXT)`); err != nil {
				b.Fatal(err)
			}
			tx, err := db.Begin()
			if err != nil {
				b.Fatal(err)
			}
			for first := 0; first < 10000; first += 100 {
				values := make([]string, 100)
				for i := range values {
					values[i] = fmt.Sprintf("(%d,'payload')", first+i)
				}
				if _, err = tx.Exec(`INSERT INTO t VALUES ` + strings.Join(values, ",")); err != nil {
					_ = tx.Rollback()
					b.Fatal(err)
				}
			}
			if err = tx.Commit(); err != nil {
				b.Fatal(err)
			}
			stmt, err := db.Prepare(`SELECT id FROM t WHERE ` + query.where)
			if err != nil {
				b.Fatal(err)
			}
			defer stmt.Close()
			run := func() {
				rows, err := stmt.Query()
				if err != nil {
					b.Fatal(err)
				}
				count := 0
				for rows.Next() {
					var id int64
					if err = rows.Scan(&id); err != nil {
						b.Fatal(err)
					}
					count++
				}
				if err = rows.Err(); err != nil {
					b.Fatal(err)
				}
				if err = rows.Close(); err != nil {
					b.Fatal(err)
				}
				if count != 8 {
					b.Fatal(count)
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
