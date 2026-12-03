package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

type writeWitness struct {
	Kind        string `json:"kind"`
	Table       int    `json:"fact_table_zero_based"`
	Key         int64  `json:"id"`
	Present     bool   `json:"present"`
	MinRevision int64  `json:"min_revision,omitempty"`
}

func (w *workload) recordUpdate(table int, id int64) {
	w.deleteMu.Lock()
	defer w.deleteMu.Unlock()
	w.lastUpdate = append(w.lastUpdate[:0], writeWitness{Kind: "update", Table: table, Key: id, Present: true, MinRevision: 1})
}

func (w *workload) recordDelete(table int, id int64) {
	if id < 0 {
		return // The next run can repopulate the reusable setup row.
	}
	w.deleteMu.Lock()
	defer w.deleteMu.Unlock()
	w.lastDelete = append(w.lastDelete[:0], writeWitness{Kind: "delete", Table: table, Key: id})
}

func (w *workload) recordCross(tables [2]int, id int64, committed bool) {
	w.deleteMu.Lock()
	defer w.deleteMu.Unlock()
	target, kind := &w.lastCrossCommit, "cross_commit"
	if !committed {
		target, kind = &w.lastCrossAbort, "cross_rollback"
	}
	*target = (*target)[:0]
	for _, table := range tables {
		*target = append(*target, writeWitness{Kind: kind, Table: table, Key: id, Present: committed})
	}
}

// witnesses is called after the run workers finish. A live inserted row is
// selected from the same inventory used by the measured deletes.
func (w *workload) witnesses() []writeWitness {
	w.deleteMu.Lock()
	defer w.deleteMu.Unlock()
	result := append([]writeWitness{}, w.lastUpdate...)
	result = append(result, w.lastDelete...)
	result = append(result, w.lastCrossCommit...)
	result = append(result, w.lastCrossAbort...)
	for table, ids := range w.deleteCandidates {
		if len(ids) > 0 && ids[len(ids)-1] > w.fixture.Rows[table] {
			result = append(result, writeWitness{Kind: "insert", Table: table, Key: ids[len(ids)-1], Present: true})
			break
		}
	}
	return result
}

func verifyWitnesses(ctx context.Context, db *sql.DB, layout Layout, witnesses []writeWitness) error {
	for _, witness := range witnesses {
		if witness.Table < 0 || witness.Table >= FactTables {
			return fmt.Errorf("invalid witness table %d", witness.Table)
		}
		q := queries(witness.Table)
		var id, revision, checksum int64
		var payload []byte
		err := db.QueryRowContext(ctx, q.point, witness.Key).Scan(&id, &revision, &checksum, &payload)
		if !witness.Present && errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return fmt.Errorf("%s witness %s ID %d: %w", witness.Kind, factTable(witness.Table), witness.Key, err)
		}
		if !witness.Present || witness.Key != id || revision < witness.MinRevision {
			return fmt.Errorf("%s witness %s ID %d has unexpected visibility or revision", witness.Kind, factTable(witness.Table), witness.Key)
		}
		if err := verifyPayload(layout, witness.Table, id, checksum, payload); err != nil {
			return err
		}
	}
	return nil
}
