package sql_test

import (
	"database/sql"
	"errors"
	"reflect"
	"testing"

	sokvsql "github.com/nyan233/sokv/sql"
)

func assertRows(t *testing.T, rows *sql.Rows, err error, columns []string, want [][]any) {
	t.Helper()
	must(t, err)
	defer rows.Close()
	names, err := rows.Columns()
	must(t, err)
	if !reflect.DeepEqual(names, columns) {
		t.Fatalf("columns %v, want %v", names, columns)
	}
	var got [][]any
	for rows.Next() {
		values := make([]any, len(names))
		dest := make([]any, len(names))
		for i := range dest {
			dest[i] = &values[i]
		}
		must(t, rows.Scan(dest...))
		got = append(got, values)
	}
	must(t, rows.Err())
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("rows %v, want %v", got, want)
	}
}

func TestJoinQueries(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, boss INTEGER)`)
	exec(t, db, `INSERT INTO people VALUES (1, 'Ada', NULL), (2, 'Ben', 1), (3, 'Cora', 1), (4, 'Dan', 9)`)
	exec(t, db, `CREATE TABLE tasks (id INTEGER PRIMARY KEY, owner INTEGER, title TEXT)`)
	exec(t, db, `INSERT INTO tasks VALUES (10, 1, 'a'), (20, 1, 'b'), (30, 2, 'c'), (40, NULL, 'd'), (50, 9, 'e')`)
	exec(t, db, `CREATE TABLE labels (id INTEGER PRIMARY KEY, task INTEGER, mark TEXT)`)
	exec(t, db, `INSERT INTO labels VALUES (100, 10, 'first'), (200, 30, 'third')`)

	t.Run("inner and plan", func(t *testing.T) {
		q := `SELECT p.name, t.title FROM people AS p INNER JOIN tasks AS t ON t.owner = p.id ORDER BY t.id`
		rows, err := db.Query(q)
		assertRows(t, rows, err, []string{"name", "title"}, [][]any{{"Ada", "a"}, {"Ada", "b"}, {"Ben", "c"}})
		rows, err = db.Query("EXPLAIN " + q)
		assertRows(t, rows, err, []string{"access", "index"}, [][]any{{"hash join", nil}})
		rows, err = db.Query(`EXPLAIN SELECT p.name FROM people p WHERE p.id = 1`)
		assertRows(t, rows, err, []string{"access", "index"}, [][]any{{"primary lookup", "PRIMARY"}})
	})
	t.Run("left join ON and WHERE", func(t *testing.T) {
		q := `SELECT p.id, t.title FROM people p LEFT JOIN tasks t ON p.id = t.owner AND t.id >= ?`
		rows, err := db.Query(q+` ORDER BY p.id, t.id`, 20)
		assertRows(t, rows, err, []string{"id", "title"}, [][]any{{int64(1), "b"}, {int64(2), "c"}, {int64(3), nil}, {int64(4), nil}})
		rows, err = db.Query(q+` WHERE t.id IS NULL ORDER BY p.id`, 20)
		assertRows(t, rows, err, []string{"id", "title"}, [][]any{{int64(3), nil}, {int64(4), nil}})
	})
	t.Run("right and wildcards", func(t *testing.T) {
		rows, err := db.Query(`SELECT p.*, t.* FROM people p RIGHT JOIN tasks t ON p.id = t.owner WHERE p.id IS NULL ORDER BY t.id`)
		assertRows(t, rows, err, []string{"id", "name", "boss", "id", "owner", "title"},
			[][]any{{nil, nil, nil, int64(40), nil, "d"}, {nil, nil, nil, int64(50), int64(9), "e"}})
	})
	t.Run("cross, comma and chained sources", func(t *testing.T) {
		rows, err := db.Query(`SELECT COUNT(*) FROM people CROSS JOIN labels`)
		assertRows(t, rows, err, []string{"count(*)"}, [][]any{{int64(8)}})
		rows, err = db.Query(`SELECT p.name, l.mark FROM people p, (tasks t JOIN labels l ON t.id = l.task) WHERE p.id = t.owner ORDER BY l.id`)
		assertRows(t, rows, err, []string{"name", "mark"}, [][]any{{"Ada", "first"}, {"Ben", "third"}})
		rows, err = db.Query(`SELECT p.name, t.title, l.mark FROM people p JOIN tasks t ON p.id = t.owner LEFT JOIN labels l ON t.id = l.task ORDER BY t.id`)
		assertRows(t, rows, err, []string{"name", "title", "mark"}, [][]any{{"Ada", "a", "first"}, {"Ada", "b", nil}, {"Ben", "c", "third"}})
	})
	t.Run("self join", func(t *testing.T) {
		rows, err := db.Query(`SELECT employee.name, boss.name AS manager FROM people employee JOIN people boss ON employee.boss = boss.id ORDER BY employee.id`)
		assertRows(t, rows, err, []string{"name", "manager"}, [][]any{{"Ben", "Ada"}, {"Cora", "Ada"}})
	})
	t.Run("bad references on empty inputs", func(t *testing.T) {
		exec(t, db, `CREATE TABLE empty (id INTEGER PRIMARY KEY)`)
		for _, tc := range []struct {
			query string
			err   error
		}{
			{`SELECT id FROM empty e JOIN tasks t ON e.id = t.id`, sokvsql.ErrConstraint},
			{`SELECT empty.id FROM empty e JOIN tasks t ON e.id = t.id`, sokvsql.ErrColumnNotFound},
			{`SELECT e.* FROM empty e JOIN tasks t ON e.missing = t.id`, sokvsql.ErrColumnNotFound},
			{`SELECT e.* FROM empty e JOIN tasks t ON e.id = t.id JOIN labels e ON t.id = e.task`, sokvsql.ErrConstraint},
			{`SELECT e.* FROM empty e JOIN tasks t ON e.id = labels.task JOIN labels ON t.id = labels.task`, sokvsql.ErrColumnNotFound},
		} {
			rows, err := db.Query(tc.query)
			if rows != nil {
				rows.Close()
			}
			if !errors.Is(err, tc.err) {
				t.Errorf("%s: got %v, want %v", tc.query, err, tc.err)
			}
		}
	})
}

func TestJoinExactNumbersAndSnapshot(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE a (id INTEGER PRIMARY KEY, v INTEGER)`)
	exec(t, db, `CREATE TABLE b (id INTEGER PRIMARY KEY, v REAL)`)
	exec(t, db, `INSERT INTO a VALUES (1, 9007199254740992), (2, 9007199254740993), (3, 0), (4, NULL)`)
	exec(t, db, `INSERT INTO b VALUES (1, 9007199254740992.0), (2, -0.0), (3, NULL)`)
	stmt, err := db.Prepare(`SELECT a.id AS a_id, b.id AS b_id FROM a JOIN b ON a.v = b.v WHERE a.id > ? ORDER BY a.id`)
	must(t, err)
	defer stmt.Close()
	snapshot := begin(t, db, &sql.TxOptions{ReadOnly: true})
	exec(t, db, `UPDATE b SET v = 1 WHERE id = 1`)
	rows, err := snapshot.Stmt(stmt).Query(0)
	assertRows(t, rows, err, []string{"a_id", "b_id"}, [][]any{{int64(1), int64(1)}, {int64(3), int64(2)}})
	must(t, snapshot.Commit())
	rows, err = stmt.Query(0)
	assertRows(t, rows, err, []string{"a_id", "b_id"}, [][]any{{int64(3), int64(2)}})
}

func TestGroupBy(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE teams (id INTEGER PRIMARY KEY, name TEXT)`)
	exec(t, db, `INSERT INTO teams VALUES (1, 'a'), (2, 'b'), (3, 'c')`)
	exec(t, db, `CREATE TABLE scores (id INTEGER PRIMARY KEY, team INTEGER, value INTEGER)`)
	exec(t, db, `INSERT INTO scores VALUES (1, 1, 10), (2, 1, NULL), (3, 1, 20), (4, 2, 30), (5, NULL, NULL)`)

	rows, err := db.Query(`SELECT t.name, COUNT(*) AS total, COUNT(s.value) AS present, SUM(s.value) AS sum_n,
		AVG(s.value) AS avg_n, MIN(s.value) AS lo, MAX(s.value) AS hi
		FROM teams t LEFT JOIN scores s ON t.id = s.team GROUP BY t.name ORDER BY total DESC, t.name`)
	assertRows(t, rows, err, []string{"name", "total", "present", "sum_n", "avg_n", "lo", "hi"}, [][]any{
		{"a", int64(3), int64(2), int64(30), float64(15), int64(10), int64(20)},
		{"b", int64(1), int64(1), int64(30), float64(30), int64(30), int64(30)},
		{"c", int64(1), int64(0), nil, nil, nil, nil},
	})
	rows, err = db.Query(`SELECT team + 1 AS bucket, COUNT(*) AS n FROM scores GROUP BY team + 1 ORDER BY bucket`)
	assertRows(t, rows, err, []string{"bucket", "n"}, [][]any{{nil, int64(1)}, {int64(2), int64(3)}, {int64(3), int64(1)}})
	rows, err = db.Query(`SELECT team FROM scores WHERE id >= ? GROUP BY team ORDER BY COUNT(*) DESC, team LIMIT ? OFFSET ?`, 1, 1, 1)
	assertRows(t, rows, err, []string{"team"}, [][]any{{nil}})
	rows, err = db.Query(`SELECT team, value IS NULL AS missing, COUNT(*) AS n FROM scores
		WHERE team = 1 GROUP BY team, value IS NULL ORDER BY missing`)
	assertRows(t, rows, err, []string{"team", "missing", "n"}, [][]any{{int64(1), false, int64(2)}, {int64(1), true, int64(1)}})
	rows, err = db.Query(`SELECT COUNT(*), COUNT(value), SUM(value) FROM scores WHERE id < 0`)
	assertRows(t, rows, err, []string{"count(*)", "count(value)", "sum(value)"}, [][]any{{int64(0), int64(0), nil}})
	rows, err = db.Query(`SELECT team, COUNT(*) FROM scores WHERE id < 0 GROUP BY team`)
	assertRows(t, rows, err, []string{"team", "count(*)"}, nil)
	exec(t, db, `CREATE TABLE large_values (id INTEGER PRIMARY KEY, v REAL)`)
	exec(t, db, `INSERT INTO large_values VALUES (1, 1e308), (2, 1e308)`)
	rows, err = db.Query(`SELECT AVG(v) FROM large_values`)
	assertRows(t, rows, err, []string{"avg(v)"}, [][]any{{float64(1e308)}})
	for _, query := range []string{
		`SELECT id, COUNT(*) FROM scores GROUP BY team`,
		`SELECT team, COUNT(*) FROM scores GROUP BY team ORDER BY id`,
		`SELECT COUNT(*) FROM scores WHERE TRUE GROUP BY team HAVING COUNT(*) > 1`,
		`SELECT SUM(name) FROM teams`,
		`SELECT SUM(value + 4611686018427387900) FROM scores WHERE id <= 3`,
	} {
		rows, err := db.Query(query)
		if rows != nil {
			rows.Close()
		}
		if err == nil {
			t.Errorf("accepted %s", query)
		}
	}
}
