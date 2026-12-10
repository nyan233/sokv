package sql

import (
	stdsql "database/sql"
	"os"
	"testing"

	"github.com/nyan233/sokv"
)

func TestInstancePolicyDefaultsAndBorrowedConnector(t *testing.T) {
	for _, test := range []struct {
		name   string
		create func(sokv.InstanceConfig) (*sokv.Instance, error)
		policy sokv.BufferPoolPolicy
		want   sokv.BufferPoolPolicy
	}{
		{"sql-default", NewInstance, "", sokv.BufferCLOCK},
		{"sql-explicit", NewInstance, sokv.BufferS3FIFO, sokv.BufferS3FIFO},
		{"borrowed-kv", sokv.NewInstance, "", sokv.BufferS3FIFO},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir, err := os.MkdirTemp("", "sokv-sql-policy-")
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("artifacts: %s", dir)
			instance, err := test.create(sokv.InstanceConfig{BufferPoolPages: 128, IOWorkers: 2, BufferPoolPolicy: test.policy})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := instance.Close(); err != nil {
					t.Error(err)
				}
			}()
			kv, err := instance.Open(sokv.Config{RootDir: dir, Name: "policy"})
			if err != nil {
				t.Fatal(err)
			}
			if got := instance.Stats().BufferPoolPolicy; got != test.want {
				t.Fatalf("initial policy %s, want %s", got, test.want)
			}
			db := stdsql.OpenDB(NewConnector(kv))
			defer func() {
				if err := db.Close(); err != nil {
					t.Error(err)
				}
			}()
			for _, query := range []string{
				"CREATE TABLE users (id INTEGER PRIMARY KEY AUTO_INCREMENT, email TEXT)",
				"CREATE UNIQUE INDEX email_idx ON users (email)",
				"INSERT INTO users (email) VALUES ('a@example.com')",
			} {
				if _, err := db.Exec(query); err != nil {
					t.Fatal(err)
				}
			}
			var id int64
			if err := db.QueryRow("SELECT id FROM users WHERE email = ?", "a@example.com").Scan(&id); err != nil {
				t.Fatal(err)
			}
			if id != 1 {
				t.Fatalf("generated ID %d, want 1", id)
			}
			if got := instance.Stats().BufferPoolPolicy; got != test.want {
				t.Fatalf("connector changed shared policy to %s, want %s", got, test.want)
			}
		})
	}
}
