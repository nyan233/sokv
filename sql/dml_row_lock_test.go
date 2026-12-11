package sql_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/nyan233/sokv"
)

func TestUpdateLocksRowBeforeWaitingForIndex(t *testing.T) {
	db, _, _ := open(t)
	exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, code TEXT, payload INTEGER, UNIQUE INDEX by_code(code))`)
	exec(t, db, `INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20)`)
	owner := begin(t, db, nil)
	exec(t, owner, `UPDATE t SET payload = 11 WHERE id = 1`)
	contender := begin(t, db, nil)
	indexOwner := begin(t, db, nil)
	exec(t, indexOwner, `UPDATE t SET code = 'reserved' WHERE id = 2`)

	// The target row already conflicts with an older transaction. Detect that
	// before touching an index key held by a younger transaction, which would
	// otherwise make this doomed UPDATE wait until its context expires.
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err := contender.ExecContext(ctx, `UPDATE t SET code = 'reserved' WHERE id = 1`)
	if !errors.Is(err, sokv.ErrConflict) {
		t.Fatalf("wanted immediate row conflict before index wait, got %v", err)
	}
	must(t, contender.Rollback())
	must(t, indexOwner.Commit())
	must(t, owner.Commit())
	checkIndexedCount(t, db, 1, `SELECT COUNT(*) FROM t WHERE code = 'a'`)
	checkIndexedCount(t, db, 1, `SELECT COUNT(*) FROM t WHERE code = 'reserved'`)
}

func TestDMLRowLocksAllowIndependentWriters(t *testing.T) {
	for _, statement := range []string{`UPDATE t SET n = n + 1 WHERE id = ?`, `DELETE FROM t WHERE id = ?`} {
		t.Run(statement, func(t *testing.T) {
			db, _, _ := open(t)
			exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, INDEX by_n(n))`)
			exec(t, db, `INSERT INTO t VALUES (1, 10), (2, 20)`)
			reader := begin(t, db, &sql.TxOptions{ReadOnly: true})
			first := begin(t, db, nil)
			exec(t, first, statement, 1)
			second := begin(t, db, nil)
			exec(t, second, statement, 2)
			must(t, second.Commit())
			conflicting := begin(t, db, nil)
			if _, err := conflicting.Exec(statement, 1); !errors.Is(err, sokv.ErrConflict) {
				t.Fatalf("same row did not conflict: %v", err)
			}
			must(t, conflicting.Rollback())
			var old int64
			must(t, reader.QueryRow(`SELECT SUM(n) FROM t`).Scan(&old))
			if old != 30 {
				t.Fatalf("reader's begin snapshot changed: %d", old)
			}
			must(t, first.Commit())
			must(t, reader.Commit())
		})
	}
}

func TestDMLDoesNotLockFilteredOutRows(t *testing.T) {
	for _, statement := range []string{
		`UPDATE t SET n = 99 WHERE id = 1 AND n = 999`,
		`DELETE FROM t WHERE id = 1 AND n = 999`,
	} {
		t.Run(statement, func(t *testing.T) {
			db, _, _ := open(t)
			exec(t, db, `CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)`)
			exec(t, db, `INSERT INTO t VALUES (1, 10)`)
			owner := begin(t, db, nil)
			exec(t, owner, `UPDATE t SET n = 11 WHERE id = 1`)
			other := begin(t, db, nil)
			if affected := exec(t, other, statement); affected != 0 {
				t.Fatalf("unmatched row affected: %d", affected)
			}
			must(t, other.Commit())
			must(t, owner.Commit())
		})
	}
}
