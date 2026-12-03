package main

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"strings"

	"github.com/nyan233/sokv"
)

const (
	smallTables   = 24
	mediumTables  = 24
	dimensionRows = 256
	tenantRows    = 32
	rangeRows     = 16
)

const (
	factIndex  = "by_tenant_id"
	dimLabel   = "region_labels"
	dimWeight  = "region_weights"
	factFields = "id, tenant, group_id, metric, revision, checksum, payload"
)

func factTable(table int) string {
	return fmt.Sprintf("facts_%02d", table+1)
}

func payloadFamily(table int) string {
	switch {
	case table < smallTables:
		return "small"
	case table < smallTables+mediumTables:
		return "medium"
	default:
		return "large"
	}
}

func payloadBytesForTable(layout Layout, table int) int {
	size := layout.PayloadBytes
	switch payloadFamily(table) {
	case "small":
		size /= 32
	case "medium":
		size /= 4
	}
	// Reserve space for the SQL row header and the storage header on each
	// overflow page. Common page-aligned sizes still fit their intended pages.
	return max(32, size-min(size/8, 128+96*(size/sokv.PageSize)))
}

func factTenant(id int64) int64 { return (id - 1) / tenantRows }
func factGroup(id int64) int64  { return id & 3 }
func factMetric(table int, id int64) int64 {
	return int64(table+1)*1000 + (id & 1023)
}

func factPayload(layout Layout, table int, id int64) ([]byte, int64) {
	var seed [32]byte
	binary.LittleEndian.PutUint64(seed[:8], layout.Seed)
	binary.LittleEndian.PutUint64(seed[8:16], uint64(table+1))
	binary.LittleEndian.PutUint64(seed[16:24], uint64(id))
	payload := make([]byte, payloadBytesForTable(layout, table))
	_, _ = rand.NewChaCha8(seed).Read(payload)
	copy(payload[:24], seed[:24])
	return payload, int64(crc32.ChecksumIEEE(payload))
}

func verifyPayload(layout Layout, table int, id, checksum int64, payload []byte) error {
	if len(payload) != payloadBytesForTable(layout, table) ||
		binary.LittleEndian.Uint64(payload[:8]) != layout.Seed ||
		binary.LittleEndian.Uint64(payload[8:16]) != uint64(table+1) ||
		binary.LittleEndian.Uint64(payload[16:24]) != uint64(id) ||
		int64(crc32.ChecksumIEEE(payload)) != checksum {
		return fmt.Errorf("%s ID %d failed payload identity, size or checksum", factTable(table), id)
	}
	return nil
}

func factInsert(table int) string {
	return "INSERT INTO " + factTable(table) + " (" + factFields + ") VALUES (?, ?, ?, ?, ?, ?, ?)"
}

func factInsertArgs(layout Layout, table int, id int64) []any {
	payload, checksum := factPayload(layout, table, id)
	return []any{id, factTenant(id), factGroup(id), factMetric(table, id), int64(0), checksum, payload}
}

func createSchema(ctx context.Context, db *sql.DB, _ Layout) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for table := range FactTables {
		name := factTable(table)
		query := "CREATE TABLE IF NOT EXISTS " + name + " (id INTEGER PRIMARY KEY, tenant INTEGER NOT NULL, group_id INTEGER NOT NULL, " +
			"metric INTEGER NOT NULL, revision INTEGER NOT NULL, checksum INTEGER NOT NULL, payload BLOB NOT NULL, INDEX " + factIndex + "(tenant, id))"
		if _, err := tx.ExecContext(ctx, query); err != nil {
			return fmt.Errorf("create %s: %w", name, err)
		}
	}
	for _, query := range []string{
		"CREATE TABLE IF NOT EXISTS " + dimLabel + " (id INTEGER PRIMARY KEY, label TEXT NOT NULL)",
		"CREATE TABLE IF NOT EXISTS " + dimWeight + " (id INTEGER PRIMARY KEY, weight INTEGER NOT NULL)",
	} {
		if _, err := tx.ExecContext(ctx, query); err != nil {
			return err
		}
	}
	var existing int
	err = tx.QueryRowContext(ctx, "SELECT id FROM "+dimLabel+" WHERE id = ?", dimensionRows).Scan(&existing)
	switch {
	case err == nil:
		// All dimensions were seeded atomically in the earlier schema commit.
	case errors.Is(err, sql.ErrNoRows):
		labels, err := tx.PrepareContext(ctx, "INSERT INTO "+dimLabel+" VALUES (?, ?)")
		if err != nil {
			return err
		}
		defer labels.Close()
		weights, err := tx.PrepareContext(ctx, "INSERT INTO "+dimWeight+" VALUES (?, ?)")
		if err != nil {
			return err
		}
		defer weights.Close()
		for i := 1; i <= dimensionRows; i++ {
			if err := execOne(ctx, labels, i, regionLabel(i)); err != nil {
				return err
			}
			if err := execOne(ctx, weights, i, regionWeight(i)); err != nil {
				return err
			}
		}
	default:
		return err
	}
	return tx.Commit()
}

func regionLabel(i int) string { return fmt.Sprintf("region-%03d", i) }
func regionWeight(i int) int   { return 3*i + 7 }

func loadBatch(ctx context.Context, db *sql.DB, layout Layout, table int, first int64, count int) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	const tuple = "(?, ?, ?, ?, ?, ?, ?)"
	query := factInsert(table) + strings.Repeat(", "+tuple, count-1)
	args := make([]any, 0, 7*count)
	for i := range count {
		args = append(args, factInsertArgs(layout, table, first+int64(i))...)
	}
	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("insert %s IDs [%d, %d): %w", factTable(table), first, first+int64(count), err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != int64(count) {
		return fmt.Errorf("expected %d loaded rows, got %d", count, affected)
	}
	return tx.Commit()
}

func hasBaseRow(ctx context.Context, db *sql.DB, table int, id int64) (bool, error) {
	var found int64
	err := db.QueryRowContext(ctx, "SELECT id FROM "+factTable(table)+" WHERE id = ?", id).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func execOne(ctx context.Context, stmt *sql.Stmt, args ...any) error {
	result, err := stmt.ExecContext(ctx, args...)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("expected one affected row, got %d", n)
	}
	return nil
}
