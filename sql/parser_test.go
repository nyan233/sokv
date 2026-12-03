package sql

import (
	"database/sql/driver"
	"testing"
)

// Exercise the parser and scalar evaluator without filesystem setup. Valid
// scalar ASTs must either evaluate or return an error, never panic on input.
func FuzzParser(f *testing.F) {
	for _, query := range []string{
		`SELECT 1 + 2 * 3`, `SELECT -9223372036854775808 / -1`,
		`SELECT NULL IS NOT NULL OR TRUE`, `SELECT ? WHERE ?`,
		`CREATE TABLE t (id INTEGER PRIMARY KEY, b BLOB)`,
		`INSERT INTO t VALUES (1, 'it''s fine'), (2, NULL)`,
		`SELECT 1 eof; DELETE FROM t`, `SELECT 1 'and' 2`, `SELECT (((`,
	} {
		f.Add(query)
	}
	f.Fuzz(func(t *testing.T, query string) {
		if len(query) > 65536 {
			return
		}
		st, err := parse(query)
		if err != nil {
			return
		}
		args := make([]driver.Value, st.params)
		check := func(x *expression) {
			if x != nil && validateExpr(x, &schema{}, 0) == nil {
				_, _ = (evaluation{args: args}).eval(x)
			}
		}
		for _, p := range st.selects {
			check(p.expr)
		}
		for _, d := range st.definitions {
			check(d.def)
		}
		for _, row := range st.values {
			for _, x := range row {
				check(x)
			}
		}
		for _, a := range st.set {
			check(a.expr)
		}
		check(st.where)
		check(st.limit)
		check(st.offset)
	})
}
