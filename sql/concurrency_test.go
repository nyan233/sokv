package sql_test

import (
	"database/sql"
	"errors"
	"testing"

	"github.com/nyan233/sokv"
)

func TestDisjointWritersSameTable(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE messages (id INTEGER PRIMARY KEY, conversation INTEGER, body TEXT, INDEX by_conversation (conversation, id))`)
	first := begin(t, db, nil)
	second := begin(t, db, nil)
	exec(t, first, `INSERT INTO messages VALUES (1, 10, 'first')`)
	// A different conversation must commit while the first writer remains open.
	exec(t, second, `INSERT INTO messages VALUES (2, 20, 'second')`)
	must(t, second.Commit())
	if count(t, db, "messages") != 1 || count(t, first, "messages") != 1 {
		t.Fatal("disjoint writes broke snapshot visibility")
	}
	must(t, first.Commit())
	if count(t, db, "messages") != 2 {
		t.Fatal("disjoint writes were lost")
	}
}

func TestSchemaGuardsAndConcurrentDML(t *testing.T) {
	for _, ddl := range []string{`CREATE INDEX idx ON t(n)`, `DROP INDEX base ON t`, `DROP TABLE t`} {
		t.Run(ddl, func(t *testing.T) {
			db, _, _ := open(t)
			exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, INDEX base (n))`)
			exec(t, db, `INSERT INTO t VALUES (1, 10)`)
			writer := begin(t, db, nil)
			exec(t, writer, `INSERT INTO t VALUES (2, 20)`)
			blocked := begin(t, db, nil)
			if _, err := blocked.Exec(ddl); !errors.Is(err, sokv.ErrConflict) {
				t.Fatalf("DDL bypassed active writer: %v", err)
			}
			must(t, blocked.Rollback())
			stale := begin(t, db, nil)
			must(t, writer.Commit())
			if _, err := stale.Exec(ddl); !errors.Is(err, sokv.ErrConflict) {
				t.Fatalf("DDL missed a write committed after Begin: %v", err)
			}
			must(t, stale.Rollback())

			reader := begin(t, db, &sql.TxOptions{ReadOnly: true})
			oldWriter := begin(t, db, nil)
			changer := begin(t, db, nil)
			exec(t, changer, ddl)
			blocked = begin(t, db, nil)
			if _, err := blocked.Exec(`UPDATE t SET n = 30 WHERE id = 1`); !errors.Is(err, sokv.ErrConflict) {
				t.Fatalf("writer bypassed active DDL: %v", err)
			}
			must(t, blocked.Rollback())
			if count(t, reader, "t") != 2 {
				t.Fatal("DDL changed an open reader snapshot")
			}
			must(t, changer.Commit())
			if _, err := oldWriter.Exec(`INSERT INTO t VALUES (3, 30)`); !errors.Is(err, sokv.ErrConflict) {
				t.Fatalf("writer used schema from before committed DDL: %v", err)
			}
			must(t, oldWriter.Rollback())
			if count(t, reader, "t") != 2 {
				t.Fatal("committed DDL changed reader snapshot")
			}
			must(t, reader.Commit())
		})
	}
}

func TestSchemaGuardUpgradeAndRollback(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)`)
	first := begin(t, db, nil)
	second := begin(t, db, nil)
	exec(t, first, `INSERT INTO t VALUES (1, 10)`)
	exec(t, second, `INSERT INTO t VALUES (2, 20)`)
	if _, err := first.Exec(`CREATE INDEX idx ON t(n)`); !errors.Is(err, sokv.ErrConflict) {
		t.Fatalf("upgrade bypassed peer writer: %v", err)
	}
	must(t, first.Rollback())
	must(t, second.Commit())
	stale := begin(t, db, nil)
	changer := begin(t, db, nil)
	exec(t, changer, `CREATE INDEX idx ON t(n)`)
	must(t, changer.Rollback())
	exec(t, stale, `INSERT INTO t VALUES (3, 30)`)
	// A sole writer can upgrade and index its own uncommitted rows.
	exec(t, stale, `CREATE INDEX idx ON t(n)`)
	checkIndexedCount(t, stale, 1, `SELECT COUNT(*) FROM t WHERE n = 30`)
	must(t, stale.Commit())
	checkIndexedCount(t, db, 1, `SELECT COUNT(*) FROM t WHERE n = 30`)
}

func TestSameRecordAndUniqueIndexStillConflict(t *testing.T) {
	for _, secondSQL := range []string{`INSERT INTO t VALUES (1, 20)`, `INSERT INTO t VALUES (2, 10)`} {
		t.Run(secondSQL, func(t *testing.T) {
			db, _, _ := open(t)
			exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, UNIQUE INDEX idx (n))`)
			first := begin(t, db, nil)
			exec(t, first, `INSERT INTO t VALUES (1, 10)`)
			second := begin(t, db, nil)
			if _, err := second.Exec(secondSQL); !errors.Is(err, sokv.ErrConflict) {
				t.Fatalf("conflicting record was accepted: %v", err)
			}
			must(t, second.Rollback())
			must(t, first.Commit())
			if count(t, db, "t") != 1 {
				t.Fatal("conflicting transaction left rows behind")
			}
		})
	}
}

func TestRangeDMLUsesBeginSnapshot(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, INDEX idx (n))`)
	exec(t, db, `INSERT INTO t VALUES (1, 10)`)
	old := begin(t, db, nil)
	exec(t, db, `INSERT INTO t VALUES (2, 10)`)
	if n := exec(t, old, `DELETE FROM t WHERE n = 10`); n != 1 {
		t.Fatalf("range DML included rows outside Begin snapshot: %d", n)
	}
	must(t, old.Commit())
	checkIndexedCount(t, db, 1, `SELECT COUNT(*) FROM t WHERE n = 10`)
	var id int64
	must(t, db.QueryRow(`SELECT id FROM t WHERE n = 10`).Scan(&id))
	if id != 2 {
		t.Fatal("range DML deleted a concurrent insert")
	}
}
