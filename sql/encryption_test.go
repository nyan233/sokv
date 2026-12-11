package sql_test

import (
	"bytes"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nyan233/sokv"
	sokvsql "github.com/nyan233/sokv/sql"
)

func TestEncryptedSQLTablesIndexesAndSequences(t *testing.T) {
	dir, err := os.MkdirTemp("", "sokv-sql-encrypted-")
	must(t, err)
	t.Logf("retained artifacts: %s", dir)
	cfg := sokv.Config{RootDir: dir, Name: "sql", EncryptionKey: bytes.Repeat([]byte{0x71}, 32), BufferPoolPages: 32, FlushInterval: time.Hour, VacuumInterval: -1}
	kv, err := sokv.Open(cfg)
	must(t, err)
	db := sql.OpenDB(sokvsql.NewConnector(kv))
	exec(t, db, `CREATE TABLE users (id BIGINT AUTO_INCREMENT PRIMARY KEY, email TEXT UNIQUE, name TEXT)`)
	exec(t, db, `CREATE TABLE messages (id BIGINT PRIMARY KEY, user_id BIGINT, body TEXT)`)
	exec(t, db, `CREATE INDEX by_user ON messages(user_id)`)
	tx := begin(t, db, nil)
	result, err := tx.Exec(`INSERT INTO users(email, name) VALUES (?, ?)`, "secret@example.invalid", "private-user-name")
	must(t, err)
	id, err := result.LastInsertId()
	must(t, err)
	exec(t, tx, `INSERT INTO messages VALUES (1, ?, ?)`, id, "confidential-message-body")
	must(t, tx.Commit())
	loser := begin(t, db, nil)
	exec(t, loser, `UPDATE users SET name = 'rolled-back' WHERE id = ?`, id)
	exec(t, loser, `INSERT INTO messages VALUES (2, ?, 'rolled-back')`, id)
	must(t, loser.Rollback())
	_, err = kv.Vacuum()
	must(t, err)
	must(t, db.Close())
	must(t, kv.Close())
	for _, suffix := range []string{".data", ".wal", ".wal.alt", ".control"} {
		data, err := os.ReadFile(filepath.Join(dir, "sql"+suffix))
		must(t, err)
		for _, needle := range []string{"secret@example.invalid", "private-user-name", "confidential-message-body", "by_user"} {
			if bytes.Contains(data, []byte(needle)) {
				t.Fatalf("plaintext %q in %s", needle, suffix)
			}
		}
	}
	kv, err = sokv.Open(cfg)
	must(t, err)
	db = sql.OpenDB(sokvsql.NewConnector(kv))
	t.Cleanup(func() { must(t, db.Close()); must(t, kv.Close()) })
	var gotID int64
	var name, body string
	must(t, db.QueryRow(`SELECT id, name FROM users WHERE email = ?`, "secret@example.invalid").Scan(&gotID, &name))
	if gotID != id || name != "private-user-name" {
		t.Fatalf("reopened user: %d %q", gotID, name)
	}
	must(t, db.QueryRow(`SELECT body FROM messages WHERE user_id = ? ORDER BY id DESC LIMIT 1`, id).Scan(&body))
	if body != "confidential-message-body" || count(t, db, "messages") != 1 {
		t.Fatal("indexed SQL/rollback mismatch")
	}
	result, err = db.Exec(`INSERT INTO users(email, name) VALUES ('next@example.invalid', 'next')`)
	must(t, err)
	next, err := result.LastInsertId()
	must(t, err)
	if next != id+1 {
		t.Fatalf("encrypted sequence: %d after %d", next, id)
	}
}
