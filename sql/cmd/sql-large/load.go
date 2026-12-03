package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/nyan233/sokv"
)

type loadOptions struct {
	layout                                 Layout
	target, minPayload, pauseAt, vacuumWAL int64
	batchRows                              int
	proceedFile                            string
	vacuumAtEnd                            bool
	calibrationVacuum                      bool
}

func load(ctx context.Context, kv *sokv.DB, sqlDB *sql.DB, j *journal, guard *budgetGuard, opts loadOptions, output *events) error {
	start := time.Now()
	if j.fixture.Layout != opts.layout || j.name != guard.name {
		return errors.New("load layout or database name differs from the existing fixture")
	}
	if !j.schema {
		_, release, err := guard.reserve(64 * MiB)
		if err != nil {
			return err
		}
		err = createSchema(ctx, sqlDB, opts.layout)
		release()
		if err != nil {
			return err
		}
		if err := j.write(journalRecord{Event: "schema"}); err != nil {
			return err
		}
	}
	if j.pending != nil {
		if err := resolveBatch(ctx, sqlDB, j, guard); err != nil {
			return err
		}
	}
	paused := false
	lastLog := time.Time{}
	var lastVacuumRows int64 = -1
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		usage, err := guard.snapshot()
		if err != nil {
			return err
		}
		totalRows := j.fixture.totalRows()
		payload := j.fixture.payloadBytes()
		if time.Since(lastLog) >= 2*time.Second {
			output.emit("load_progress", map[string]any{"fixture": j.fixture, "fact_rows": totalRows,
				"payload_bytes": payload, "seconds": time.Since(start).Seconds(), "disk": usage, "sokv": kv.Stats()})
			lastLog = time.Now()
		}
		data := min(usage.DataBytes, usage.DataAllocated)
		if !paused && opts.pauseAt > 0 && data >= opts.pauseAt {
			if opts.calibrationVacuum {
				if err := guardedVacuum(ctx, kv, j, guard, output); err != nil {
					return err
				}
				lastVacuumRows = totalRows
				usage, err = guard.snapshot()
				if err != nil {
					return err
				}
			}
			output.emit("calibration", map[string]any{"fixture": j.fixture, "fact_rows": totalRows,
				"payload_bytes": payload, "seconds": time.Since(start).Seconds(), "disk": usage, "sokv": kv.Stats()})
			if err := waitForProceed(ctx, guard, opts.proceedFile, &opts.vacuumWAL); err != nil {
				return err
			}
			paused = true
		}
		if data >= opts.target && payload >= opts.minPayload && j.fixture.Rows[FactTables-1] != 0 {
			if opts.vacuumAtEnd {
				if err := guardedVacuum(ctx, kv, j, guard, output); err != nil {
					return err
				}
				usage, err = guard.snapshot()
				if err != nil {
					return err
				}
			}
			output.emit("load_complete", map[string]any{"fixture": j.fixture, "fact_rows": totalRows,
				"payload_bytes": payload, "seconds": time.Since(start).Seconds(), "disk": usage, "sokv": kv.Stats()})
			return nil
		}
		if opts.vacuumWAL > 0 && usage.WALBytes >= opts.vacuumWAL && totalRows != lastVacuumRows {
			if err := guardedVacuum(ctx, kv, j, guard, output); err != nil {
				return err
			}
			lastVacuumRows = totalRows
		}
		batch := nextBatch(j.fixture, opts.batchRows)
		if err := insertBatch(ctx, sqlDB, j, guard, batch, false); err != nil {
			return fmt.Errorf("load table %d starting at %d: %w", batch.Table, batch.First, err)
		}
	}
}

func nextBatch(fixture Fixture, rows int) batchIntent {
	table := 0
	for t := 1; t < FactTables; t++ {
		if fixture.Rows[t] < fixture.Rows[table] {
			table = t
		}
	}
	return batchIntent{Table: table, First: fixture.Rows[table] + 1, Count: rows}
}

func resolveBatch(ctx context.Context, sqlDB *sql.DB, j *journal, guard *budgetGuard) error {
	b := *j.pending
	first, err := hasBaseRow(ctx, sqlDB, b.Table, b.First)
	if err != nil {
		return err
	}
	last, err := hasBaseRow(ctx, sqlDB, b.Table, b.First+int64(b.Count)-1)
	if err != nil {
		return err
	}
	if first != last {
		return fmt.Errorf("incomplete SQL batch for table %d at %d", b.Table, b.First)
	}
	if last {
		return j.write(journalRecord{Event: "commit"})
	}
	return insertBatch(ctx, sqlDB, j, guard, b, true)
}

func insertBatch(ctx context.Context, db *sql.DB, j *journal, guard *budgetGuard, batch batchIntent, pending bool) error {
	// Include both data and WAL, per-row index/page splits, direct I/O padding,
	// and writes already in memory. A single SQL transaction is small by design.
	reserve := int64(batch.Count) * (4*int64(payloadBytesForTable(j.fixture.Layout, batch.Table)) + MiB)
	_, release, err := guard.reserve(reserve)
	if err != nil {
		return err
	}
	defer release()
	if !pending {
		if err := j.write(journalRecord{Event: "intent", Batch: &batch}); err != nil {
			return err
		}
	}
	if err := loadBatch(ctx, db, j.fixture.Layout, batch.Table, batch.First, batch.Count); err != nil {
		return err // Keep the intent to resolve after reopening.
	}
	return j.write(journalRecord{Event: "commit"})
}

func guardedVacuum(ctx context.Context, kv *sokv.DB, j *journal, guard *budgetGuard, output *events) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	before, err := guard.snapshot()
	if err != nil {
		return err
	}
	// Reserve space for version freezing, reclamation records and their data
	// writes, plus a full copy of the current WAL and those new log records.
	rows := j.fixture.totalRows()
	freeze := max(64*MiB, (rows-j.frozenRows)*2*sokv.PageSize)
	freeze += j.maintenanceDebt
	_, release, err := guard.reserve(before.WALBytes + 2*freeze)
	if err != nil {
		return fmt.Errorf("vacuum reserve: %w", err)
	}
	defer release()
	output.emit("vacuum_start", map[string]any{"disk": before, "reserved_increment_bytes": before.WALBytes + 2*freeze})
	start := time.Now()
	stats, err := kv.Vacuum()
	if err != nil {
		return err
	}
	if err := j.write(journalRecord{Event: "vacuum", FrozenRows: rows}); err != nil {
		return err
	}
	guard.mu.Lock()
	guard.maintenanceDebt = 0
	guard.mu.Unlock()
	after, err := guard.snapshot()
	if err != nil {
		return err
	}
	output.emit("vacuum_complete", map[string]any{"seconds": time.Since(start).Seconds(), "vacuum": stats, "disk": after, "sokv": kv.Stats()})
	return nil
}

func waitForProceed(ctx context.Context, guard *budgetGuard, path string, vacuumWAL *int64) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		data, err := os.ReadFile(path)
		if err == nil {
			if strings.TrimSpace(string(data)) == "" {
				return nil
			}
			var settings struct {
				VacuumWALBytes int64 `json:"vacuum_wal_bytes"`
			}
			if err := json.Unmarshal(data, &settings); err != nil {
				return fmt.Errorf("proceed file: %w", err)
			}
			if settings.VacuumWALBytes < 0 {
				return errors.New("vacuum_wal_bytes must be nonnegative")
			}
			*vacuumWAL = settings.VacuumWALBytes
			return nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		_, release, err := guard.reserve(0)
		if err != nil {
			return err
		}
		release()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
