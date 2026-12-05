package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hash/crc32"
	"strings"
	"time"

	"github.com/nyan233/sokv"
)

var ddl = []string{
	`CREATE TABLE contacts (id INTEGER PRIMARY KEY, owner_id INTEGER NOT NULL, peer_id INTEGER NOT NULL, name TEXT NOT NULL, profile TEXT NOT NULL, INDEX by_owner(owner_id, id))`,
	`CREATE TABLE conversations (id INTEGER PRIMARY KEY, owner_id INTEGER NOT NULL, last_seq INTEGER NOT NULL, unread INTEGER NOT NULL, last_at INTEGER NOT NULL, INDEX by_owner(owner_id, id))`,
	`CREATE TABLE messages (id INTEGER PRIMARY KEY, conversation_id INTEGER NOT NULL, sender_id INTEGER NOT NULL, sent_at INTEGER NOT NULL, checksum INTEGER NOT NULL, body TEXT NOT NULL, INDEX by_conversation(conversation_id, id))`,
}

const (
	contactPageSQL        = `SELECT id, owner_id, peer_id, name FROM contacts WHERE owner_id = ? AND id >= ? AND id < ? ORDER BY id`
	conversationSQL       = `SELECT id, owner_id, last_seq, unread, last_at FROM conversations WHERE owner_id = ? ORDER BY last_at DESC`
	messagePointSQL       = `SELECT id, conversation_id, checksum, body FROM messages WHERE id = ?`
	messagePageSQL        = `SELECT id, conversation_id, checksum, body FROM messages WHERE conversation_id = ? AND id >= ? AND id < ? ORDER BY id DESC`
	conversationPointSQL  = `SELECT last_seq, unread FROM conversations WHERE id = ?`
	sendSQL               = `INSERT INTO messages VALUES (?, ?, ?, ?, ?, ?)`
	updateConversationSQL = `UPDATE conversations SET last_seq = ?, unread = unread + 1, last_at = ? WHERE id = ?`
	ackSQL                = `UPDATE conversations SET unread = 0 WHERE id = ?`
)

func mix(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}
func bodySize(id int64) int {
	n := mix(uint64(id)) % 20
	if n < 16 {
		return 256
	}
	if n < 19 {
		return 1024
	}
	return 4096
}
func messageBody(id int64) (string, int64) {
	b := make([]byte, bodySize(id))
	state := uint64(id)
	copy(b, fmt.Sprintf("message-%016d ", id))
	for i := 25; i < len(b); i++ {
		if i%8 == 1 {
			state = mix(state + uint64(i))
		}
		b[i] = 'a' + byte(state%26)
		state = state/26 + 0x9e3779b97f4a7c15
	}
	return string(b), int64(crc32.ChecksumIEEE(b))
}
func messageID(l layout, conv, seq int64) int64 { return (seq-1)*l.conversations() + conv }
func messageArgs(l layout, id int64) []any {
	conv := (id-1)%l.conversations() + 1
	seq := (id-1)/l.conversations() + 1
	body, crc := messageBody(id)
	return []any{id, conv, (conv-1)/l.Conversations + 1, seq, crc, body}
}

func execRows(ctx context.Context, stmt *sql.Stmt, n int64, args ...any) error {
	r, err := stmt.ExecContext(ctx, args...)
	if err != nil {
		return err
	}
	got, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if got != n {
		return fmt.Errorf("expected %d affected rows, got %d", n, got)
	}
	return nil
}

func load(ctx context.Context, db *sql.DB, kv *sokv.DB, c config, g *budgetGuard, e *events) error {
	start := time.Now()
	for _, query := range ddl {
		if _, err := db.ExecContext(ctx, query); err != nil {
			return err
		}
	}
	var loaded, unfrozen, bodyBytes int64
	lastLog := time.Time{}
	vacuum := func() error {
		usage, err := g.snapshot()
		if err != nil {
			return err
		}
		// Every seed row creates a table and an index version. Reserve full page
		// images for freezing both, and a second WAL bank during rotation.
		_, release, err := g.reserve(usage.WALBytes + unfrozen*4*sokv.PageSize + 512*MiB)
		if err != nil {
			return err
		}
		defer release()
		e.emit("load_vacuum_start", map[string]any{"rows": loaded, "unfrozen_rows": unfrozen, "disk": usage})
		beg := time.Now()
		stats, err := kv.Vacuum()
		if err != nil {
			return err
		}
		unfrozen = 0
		e.emit("load_vacuum_complete", map[string]any{"seconds": time.Since(beg).Seconds(), "stats": stats})
		return nil
	}
	for _, table := range []struct {
		name    string
		rows    int64
		columns int
	}{
		{"contacts", c.layout.Owners * c.layout.Contacts, 5},
		{"conversations", c.layout.conversations(), 5},
		{"messages", c.layout.messages(), 6},
	} {
		tuple := "(" + strings.TrimSuffix(strings.Repeat("?,", table.columns), ",") + ")"
		query := `INSERT INTO ` + table.name + ` VALUES ` + tuple + strings.Repeat(","+tuple, c.batch-1)
		stmt, err := db.PrepareContext(ctx, query)
		if err != nil {
			return err
		}
		for first := int64(1); first <= table.rows; first += int64(c.batch) {
			if err := ctx.Err(); err != nil {
				stmt.Close()
				return err
			}
			n := min(int64(c.batch), table.rows-first+1)
			_, release, err := g.reserve(n * 128 * KiB)
			if err != nil {
				stmt.Close()
				return err
			}
			args := make([]any, 0, n*int64(table.columns))
			for id := first; id < first+n; id++ {
				switch table.name {
				case "contacts":
					owner := (id-1)/c.layout.Contacts + 1
					peer := (id-1)%c.layout.Contacts + 1
					args = append(args, id, owner, peer, fmt.Sprintf("contact-%d", peer), fmt.Sprintf("avatar://%d/profile", id))
				case "conversations":
					args = append(args, id, (id-1)/c.layout.Conversations+1, c.layout.Messages, int64(0), c.layout.Messages)
				case "messages":
					args = append(args, messageArgs(c.layout, id)...)
					bodyBytes += int64(bodySize(id))
				}
			}
			if n == int64(c.batch) {
				err = execRows(ctx, stmt, n, args...)
			} else {
				partial, pe := db.PrepareContext(ctx, `INSERT INTO `+table.name+` VALUES `+tuple+strings.Repeat(","+tuple, int(n)-1))
				if pe != nil {
					err = pe
				} else {
					err = errors.Join(execRows(ctx, partial, n, args...), partial.Close())
				}
			}
			release()
			if err != nil {
				stmt.Close()
				return fmt.Errorf("load %s from %d: %w", table.name, first, err)
			}
			loaded += n
			unfrozen += n
			if time.Since(lastLog) >= 3*time.Second {
				disk, de := g.snapshot()
				if de != nil {
					stmt.Close()
					return de
				}
				e.emit("load_progress", map[string]any{"table": table.name, "table_rows": first + n - 1, "total_rows": loaded, "body_bytes": bodyBytes, "seconds": time.Since(start).Seconds(), "disk": disk})
				lastLog = time.Now()
			}
			if unfrozen >= c.vacuumRows {
				if err := vacuum(); err != nil {
					stmt.Close()
					return err
				}
			}
		}
		if err := stmt.Close(); err != nil {
			return err
		}
	}
	if unfrozen > 0 {
		if err := vacuum(); err != nil {
			return err
		}
	}
	disk, err := g.snapshot()
	if err != nil {
		return err
	}
	e.emit("load_complete", map[string]any{"rows": loaded, "messages": c.layout.messages(), "body_bytes": bodyBytes, "seconds": time.Since(start).Seconds(), "disk": disk})
	return validate(ctx, db, c.layout, e)
}

func checkMessage(l layout, id, conv, crc int64, body string) error {
	if id < 1 || conv != (id-1)%l.conversations()+1 || len(body) != bodySize(id) || crc != int64(crc32.ChecksumIEEE([]byte(body))) {
		return fmt.Errorf("invalid message %d / conversation %d", id, conv)
	}
	if !strings.HasPrefix(body, fmt.Sprintf("message-%016d ", id)) {
		return fmt.Errorf("message %d identity mismatch", id)
	}
	return nil
}

func verifyMessage(l layout, id, conv, crc int64, body string) error {
	if err := checkMessage(l, id, conv, crc, body); err != nil {
		return err
	}
	want, wantCRC := messageBody(id)
	if body != want || crc != wantCRC {
		return fmt.Errorf("message %d payload differs from deterministic fixture", id)
	}
	return nil
}

func validate(ctx context.Context, db *sql.DB, l layout, e *events) error {
	start := time.Now()
	samples := min(int64(1024), l.messages())
	stmt, err := db.PrepareContext(ctx, messagePointSQL)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for i := range samples {
		id := int64(1)
		if samples > 1 {
			id += i * (l.messages() - 1) / (samples - 1)
		}
		var got, conv, crc int64
		var body string
		if err := stmt.QueryRowContext(ctx, id).Scan(&got, &conv, &crc, &body); err != nil {
			return err
		}
		if got != id {
			return errors.New("point lookup returned a different message")
		}
		if err := verifyMessage(l, got, conv, crc, body); err != nil {
			return err
		}
	}
	for _, table := range []struct {
		name string
		rows int64
	}{{"contacts", l.Owners * l.Contacts}, {"conversations", l.conversations()}} {
		for _, id := range []int64{1, table.rows/2 + 1, table.rows} {
			var got int64
			if err := db.QueryRowContext(ctx, "SELECT id FROM "+table.name+" WHERE id = ?", id).Scan(&got); err != nil {
				return err
			}
			if got != id {
				return errors.New("fixture boundary mismatch")
			}
		}
	}
	e.emit("validation", map[string]any{"seconds": time.Since(start).Seconds(), "sampled_messages": samples, "boundary_samples": 6, "seed_rows": l.messages() + l.conversations() + l.Owners*l.Contacts})
	return nil
}
