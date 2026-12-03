package sql

import (
	"database/sql/driver"
	"testing"
)

// Exercise the upstream parser, AST compiler and scalar VM without filesystem
// setup. Compiled scalar programs must evaluate or return an error, never panic.
func FuzzParser(f *testing.F) {
	for _, query := range []string{
		`SELECT 1 + 2 * 3`, `SELECT -9223372036854775808 / -1`,
		`SELECT NULL IS NOT NULL OR TRUE`, `SELECT ? WHERE ?`,
		`CREATE TABLE t (id INTEGER PRIMARY KEY, b BLOB)`,
		`INSERT INTO t VALUES (1, 'it''s fine'), (2, NULL)`,
		`SELECT 1 eof; DELETE FROM t`, `SELECT 1 'and' 2`, `SELECT (((`,
		"SELECT `col` + ? FROM `t` ORDER BY `col` LIMIT ?, ?",
		`SELECT COUNT(*) FROM t LIMIT ?, ?`, `DELETE FROM t LIMIT 1`,
		`SELECT a.k, COUNT(b.k) FROM a LEFT JOIN b ON a.k = b.k GROUP BY a.k`,
		`SELECT SUM(a.k + ?) AS n FROM a, b WHERE a.k = b.k ORDER BY n`,
	} {
		f.Add(query)
	}
	f.Fuzz(func(t *testing.T, query string) {
		if len(query) > 65536 {
			return
		}
		st, err := compileSQL(query)
		if err != nil {
			return
		}
		args := make([]driver.Value, st.params)
		check := func(x *expression) {
			if x != nil && validateExpr(x, &schema{}) == nil {
				_, _ = (evaluation{args: args}).eval(x)
			}
		}
		for _, p := range st.selects {
			check(p.expr)
		}
		for _, key := range st.group {
			check(key)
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
