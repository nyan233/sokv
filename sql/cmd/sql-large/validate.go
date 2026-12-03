package main

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
)

const validationSamples = 16

type familyValidation struct {
	Tables       int   `json:"tables"`
	Rows         int64 `json:"manifest_rows"`
	PayloadBytes int64 `json:"manifest_payload_bytes"`
}

type Validation struct {
	Tables       int                         `json:"tables"`
	FactRows     int64                       `json:"manifest_fact_rows"`
	PayloadBytes int64                       `json:"manifest_payload_bytes"`
	Samples      int64                       `json:"verified_fact_rows"`
	Families     map[string]familyValidation `json:"families"`
	Invariants   []string                    `json:"checks"`
}

// Validate a spread of seed rows from every fact table and all dimension
// rows. The manifest accounts for the loaded rows and their payload bytes;
// sampling keeps verification bounded independently of the database size.
func validateFixture(ctx context.Context, db *sql.DB, fixture Fixture) (Validation, error) {
	result := Validation{Tables: TableCount, Families: make(map[string]familyValidation)}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return Validation{}, err
	}
	defer tx.Rollback()
	for table, total := range fixture.Rows {
		if err := validateFactTable(ctx, tx, fixture.Layout, table, total, &result); err != nil {
			return Validation{}, err
		}
	}
	for _, name := range []string{dimLabel, dimWeight} {
		var count int64
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+name).Scan(&count); err != nil {
			return Validation{}, err
		}
		if count != dimensionRows {
			return Validation{}, fmt.Errorf("%s has %d rows, expected %d", name, count, dimensionRows)
		}
	}
	stmt, err := tx.PrepareContext(ctx, joinQuery)
	if err != nil {
		return Validation{}, err
	}
	defer stmt.Close()
	if err := readJoin(ctx, stmt, 1, dimensionRows+1); err != nil {
		return Validation{}, err
	}
	result.Invariants = []string{"spread_primary_key_samples", "deterministic_payload_identity_and_crc", "full_dimension_counts_and_join"}
	return result, tx.Commit()
}

func validateFactTable(ctx context.Context, tx *sql.Tx, layout Layout, table int, total int64, result *Validation) error {
	stmt, err := tx.PrepareContext(ctx, "SELECT "+factFields+" FROM "+factTable(table)+" WHERE id = ?")
	if err != nil {
		return err
	}
	defer stmt.Close()
	name := payloadFamily(table)
	family := result.Families[name]
	family.Tables++
	family.Rows += total
	family.PayloadBytes += total * int64(payloadBytesForTable(layout, table))
	result.Families[name] = family
	result.FactRows += total
	result.PayloadBytes += total * int64(payloadBytesForTable(layout, table))

	samples := min(int64(validationSamples), total)
	for i := range samples {
		want := 1 + i*(total-1)/max(1, samples-1)
		var id, tenant, group, metric, revision, checksum int64
		var payload []byte
		if err := stmt.QueryRowContext(ctx, want).Scan(&id, &tenant, &group, &metric, &revision, &checksum, &payload); err != nil {
			return fmt.Errorf("validate %s ID %d: %w", factTable(table), want, err)
		}
		if id != want || tenant != factTenant(want) || group != factGroup(want) || metric != factMetric(table, want) || revision < 0 {
			return fmt.Errorf("%s ID %d has unexpected typed metadata", factTable(table), want)
		}
		if err := verifyPayload(layout, table, want, checksum, payload); err != nil {
			return err
		}
		expected, _ := factPayload(layout, table, want)
		if !bytes.Equal(payload, expected) {
			return fmt.Errorf("%s ID %d differs from the deterministic seed", factTable(table), want)
		}
		result.Samples++
	}
	return nil
}
