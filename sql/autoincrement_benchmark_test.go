package sql

import (
	"fmt"
	"strings"
	"testing"
)

// Both modes use the same prepared VALUES statement and durable autocommit.
// Only AUTO_INCREMENT and NULL-vs-explicit primary key parameters differ.
func BenchmarkSQLAutoIncrement(b *testing.B) {
	for _, batch := range []int{1, 64} {
		for _, automatic := range []bool{false, true} {
			mode := "explicit"
			option := ""
			if automatic {
				mode, option = "auto", " AUTO_INCREMENT"
			}
			b.Run(fmt.Sprintf("%s/rows%d", mode, batch), func(b *testing.B) {
				db, _, _ := storageBenchDB(b)
				_, err := db.Exec("CREATE TABLE t (id INTEGER PRIMARY KEY" + option + ", payload TEXT)")
				benchMust(b, err)
				query := "INSERT INTO t VALUES " + strings.TrimSuffix(strings.Repeat("(?, ?),", batch), ",")
				stmt, err := db.Prepare(query)
				benchMust(b, err)
				defer stmt.Close()
				args := make([]any, 2*batch)
				for i := range batch {
					args[2*i+1] = strings.Repeat("x", 64)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for op := range b.N {
					if !automatic {
						for i := range batch {
							args[2*i] = int64(op*batch + i + 1)
						}
					}
					_, err := stmt.Exec(args...)
					if err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(batch), "rows/op")
				b.ReportMetric(float64(b.N)*float64(batch)/b.Elapsed().Seconds(), "rows/s")
				var count, largest int64
				benchMust(b, db.QueryRow("SELECT COUNT(*), MAX(id) FROM t").Scan(&count, &largest))
				if count != int64(b.N*batch) || largest != count {
					b.Fatalf("unexpected inserted rows: count=%d largest=%d", count, largest)
				}
			})
		}
	}
}
