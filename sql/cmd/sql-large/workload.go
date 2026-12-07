package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
)

type Operation uint8

const (
	opPoint Operation = iota
	opSecondary
	opRange
	opGroup
	opJoin
	opInsert
	opUpdate
	opDelete
	opCross
	operationCount
)

var operationNames = [operationCount]string{
	"point", "secondary", "range", "group", "join", "insert", "update", "delete", "cross_table_tx",
}

func (o Operation) String() string { return operationNames[o] }
func (o Operation) Writes() bool   { return o >= opInsert }

func operationFor(roll int) Operation {
	switch {
	case roll < 30:
		return opPoint
	case roll < 50:
		return opSecondary
	case roll < 60:
		return opRange
	case roll < 70:
		return opGroup
	case roll < 75:
		return opJoin
	case roll < 85:
		return opInsert
	case roll < 92:
		return opUpdate
	case roll < 97:
		return opDelete
	default:
		return opCross
	}
}

type factQueries struct {
	point, secondary, primaryRange, group, update, delete string
}

func queries(table int) factQueries {
	name := factTable(table)
	return factQueries{
		point:        "SELECT id, revision, checksum, payload FROM " + name + " WHERE id = ?",
		secondary:    "SELECT id, metric FROM " + name + " WHERE tenant = ? AND id >= ? AND id < ? ORDER BY id",
		primaryRange: "SELECT id, metric FROM " + name + " WHERE id >= ? AND id < ? ORDER BY id",
		group:        "SELECT group_id, COUNT(*), SUM(metric) FROM " + name + " WHERE id >= ? AND id < ? GROUP BY group_id ORDER BY group_id",
		update:       "UPDATE " + name + " SET revision = revision + 1 WHERE id = ?",
		delete:       "DELETE FROM " + name + " WHERE id = ?",
	}
}

const joinQuery = "SELECT a.id, a.label, b.weight FROM " + dimLabel + " a JOIN " + dimWeight +
	" b ON a.id = b.id WHERE a.id >= ? AND a.id < ? ORDER BY a.id"

type factStatements struct {
	point, secondary, primaryRange, group, insert, update, delete, writePoint *sql.Stmt
}

type workload struct {
	read, write *sql.DB
	fixture     Fixture
	facts       [FactTables]factStatements
	join        *sql.Stmt
	prepared    []*sql.Stmt

	deleteMu         sync.Mutex
	deleteCandidates [FactTables][]int64
	deleteRefills    atomic.Uint64
	lastUpdate       []writeWitness
	lastDelete       []writeWitness
	lastCrossCommit  []writeWitness
	lastCrossAbort   []writeWitness
}

func prepareWorkload(ctx context.Context, read, write *sql.DB, fixture Fixture) (w *workload, err error) {
	work := &workload{read: read, write: write, fixture: fixture}
	defer func() {
		if err != nil {
			err = errors.Join(err, work.close())
		}
	}()
	prepare := func(db *sql.DB, target **sql.Stmt, query string) error {
		stmt, err := db.PrepareContext(ctx, query)
		if err != nil {
			return fmt.Errorf("prepare %q: %w", query, err)
		}
		*target = stmt
		work.prepared = append(work.prepared, stmt)
		return nil
	}
	for table := range FactTables {
		stmts, q := &work.facts[table], queries(table)
		for _, item := range []struct {
			pool  *sql.DB
			stmt  **sql.Stmt
			query string
		}{
			{read, &stmts.point, q.point}, {read, &stmts.secondary, q.secondary},
			{read, &stmts.primaryRange, q.primaryRange}, {read, &stmts.group, q.group},
			{write, &stmts.insert, factInsert(table)}, {write, &stmts.update, q.update},
			{write, &stmts.delete, q.delete}, {write, &stmts.writePoint, q.point},
		} {
			if err := prepare(item.pool, item.stmt, item.query); err != nil {
				return nil, err
			}
		}
	}
	if err := prepare(read, &work.join, joinQuery); err != nil {
		return nil, err
	}
	if _, err := work.plans(ctx); err != nil {
		return nil, err
	}
	if err := work.prepareDeleteCandidates(ctx); err != nil {
		return nil, err
	}
	return work, nil
}

func (w *workload) close() error {
	var err error
	for _, stmt := range w.prepared {
		err = errors.Join(err, stmt.Close())
	}
	return err
}

func (w *workload) plans(ctx context.Context) (map[string][]string, error) {
	result := make(map[string][]string)
	for table := range FactTables {
		q := queries(table)
		for _, probe := range []struct {
			operation Operation
			query     string
			access    string
			index     string
			args      []any
		}{
			{opPoint, q.point, "primary lookup", "PRIMARY", []any{1}},
			{opSecondary, q.secondary, "index ordered scan", factIndex, []any{0, 1, rangeRows + 1}},
			{opRange, q.primaryRange, "primary ordered scan", "PRIMARY", []any{1, rangeRows + 1}},
			{opGroup, q.group, "primary range", "PRIMARY", []any{1, rangeRows + 1}},
		} {
			access, index, err := explain(ctx, w.read, probe.query, probe.args...)
			if err != nil {
				return nil, err
			}
			if access != probe.access || index != probe.index {
				return nil, fmt.Errorf("%s %s plan: got %q on %q, want %q on %q", factTable(table), probe.operation, access, index, probe.access, probe.index)
			}
			result[probe.operation.String()] = []string{access, index}
		}
	}
	access, index, err := explain(ctx, w.read, joinQuery, 1, rangeRows+1)
	if err != nil {
		return nil, err
	}
	if access != "hash join" || index != "" {
		return nil, fmt.Errorf("bounded dimension join plan: got %q on %q", access, index)
	}
	result[opJoin.String()] = []string{access, index}
	return result, nil
}

func explain(ctx context.Context, db *sql.DB, query string, args ...any) (string, string, error) {
	var access string
	var index sql.NullString
	err := db.QueryRowContext(ctx, "EXPLAIN "+query, args...).Scan(&access, &index)
	return access, index.String, err
}

func (w *workload) readPoint(ctx context.Context, stmt *sql.Stmt, table int, id int64) (int64, error) {
	var found, revision, checksum int64
	var payload []byte
	if err := stmt.QueryRowContext(ctx, id).Scan(&found, &revision, &checksum, &payload); err != nil {
		return 0, err
	}
	if found != id || revision < 0 {
		return 0, fmt.Errorf("%s point read returned ID %d revision %d for ID %d", factTable(table), found, revision, id)
	}
	return revision, verifyPayload(w.fixture.Layout, table, id, checksum, payload)
}

func (w *workload) prepareDeleteCandidates(ctx context.Context) error {
	tx, err := w.write.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	const reusable = -1
	for table := range FactTables {
		stmts := &w.facts[table]
		_, err := w.readPoint(ctx, tx.StmtContext(ctx, stmts.writePoint), table, reusable)
		if errors.Is(err, sql.ErrNoRows) {
			err = execOne(ctx, tx.StmtContext(ctx, stmts.insert), factInsertArgs(w.fixture.Layout, table, reusable)...)
		}
		if err != nil {
			return fmt.Errorf("prepare delete candidate for %s: %w", factTable(table), err)
		}
		w.deleteCandidates[table] = []int64{reusable}
	}
	return tx.Commit()
}

func (w *workload) execute(ctx context.Context, request Request) error {
	table, key := request.Table, request.Key
	if table < 0 || table >= FactTables {
		return fmt.Errorf("invalid fact table %d", table)
	}
	total := w.fixture.Rows[table]
	if key < 1 || key > total || request.Sequence >= uint64(math.MaxInt64-total-2) {
		return fmt.Errorf("invalid request key %d or sequence %d for %s with %d seed rows", key, request.Sequence, factTable(table), total)
	}
	statements := &w.facts[table]
	end := min(total+1, key+rangeRows)
	newID := total + 1 + int64(request.Sequence)
	switch request.Kind {
	case opPoint:
		_, err := w.readPoint(ctx, statements.point, table, key)
		return err
	case opSecondary:
		tenant := factTenant(key)
		end = min(end, (tenant+1)*tenantRows+1)
		return readList(ctx, statements.secondary, table, key, end, tenant, key, end)
	case opRange:
		return readList(ctx, statements.primaryRange, table, key, end, key, end)
	case opGroup:
		return readGroups(ctx, statements.group, table, key, end)
	case opJoin:
		first := int((key-1)%dimensionRows) + 1
		return readJoin(ctx, w.join, first, min(dimensionRows+1, first+rangeRows))
	case opInsert:
		if err := execOne(ctx, statements.insert, factInsertArgs(w.fixture.Layout, table, newID)...); err != nil {
			return err
		}
		w.addDeleteCandidate(table, newID)
		return nil
	case opUpdate:
		if err := execOne(ctx, statements.update, key); err != nil {
			return err
		}
		w.recordUpdate(table, key)
		return nil
	case opDelete:
		return w.delete(ctx, table, newID)
	case opCross:
		return w.cross(ctx, request)
	default:
		return fmt.Errorf("unknown operation %d", request.Kind)
	}
}

func readList(ctx context.Context, stmt *sql.Stmt, table int, first, end int64, args ...any) error {
	rows, err := stmt.QueryContext(ctx, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	want := first
	for rows.Next() {
		var id, metric int64
		if err := rows.Scan(&id, &metric); err != nil {
			return err
		}
		if want >= end || id != want || metric != factMetric(table, want) {
			return fmt.Errorf("%s list returned unexpected ID %d or metric %d at ID %d", factTable(table), id, metric, want)
		}
		want++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if want != end {
		return fmt.Errorf("%s list ended at ID %d, want %d", factTable(table), want, end)
	}
	return nil
}

func readGroups(ctx context.Context, stmt *sql.Stmt, table int, first, end int64) error {
	var counts, totals [4]int64
	for id := first; id < end; id++ {
		group := factGroup(id)
		counts[group]++
		totals[group] += factMetric(table, id)
	}
	rows, err := stmt.QueryContext(ctx, first, end)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var group, count, total int64
		if err := rows.Scan(&group, &count, &total); err != nil {
			return err
		}
		if group < 0 || group >= 4 || count <= 0 || counts[group] != count || totals[group] != total {
			return fmt.Errorf("%s returned unexpected group %d count %d sum %d", factTable(table), group, count, total)
		}
		counts[group] = 0
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if counts != [4]int64{} {
		return fmt.Errorf("%s group results missed expected rows: %v", factTable(table), counts)
	}
	return nil
}

func readJoin(ctx context.Context, stmt *sql.Stmt, first, end int) error {
	rows, err := stmt.QueryContext(ctx, first, end)
	if err != nil {
		return err
	}
	defer rows.Close()
	want := first
	for rows.Next() {
		var id, weight int
		var label string
		if err := rows.Scan(&id, &label, &weight); err != nil {
			return err
		}
		if want >= end || id != want || label != regionLabel(want) || weight != regionWeight(want) {
			return fmt.Errorf("dimension join returned unexpected row (%d, %q, %d) at ID %d", id, label, weight, want)
		}
		want++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if want != end {
		return fmt.Errorf("dimension join ended at ID %d, want %d", want, end)
	}
	return nil
}

func (w *workload) addDeleteCandidate(table int, id int64) {
	w.deleteMu.Lock()
	w.deleteCandidates[table] = append(w.deleteCandidates[table], id)
	w.deleteMu.Unlock()
}

func (w *workload) takeDeleteCandidate(preferred int) (table int, id int64, found bool) {
	w.deleteMu.Lock()
	defer w.deleteMu.Unlock()
	for offset := range FactTables {
		table := (preferred + offset) % FactTables
		ids := w.deleteCandidates[table]
		if len(ids) > 0 {
			w.deleteCandidates[table] = ids[:len(ids)-1]
			return table, ids[len(ids)-1], true
		}
	}
	return preferred, 0, false
}

func (w *workload) delete(ctx context.Context, preferred int, fallbackID int64) error {
	table, id, found := w.takeDeleteCandidate(preferred)
	stmts := &w.facts[table]
	if found {
		err := execOne(ctx, stmts.delete, id)
		if err != nil {
			w.addDeleteCandidate(table, id)
		} else {
			w.recordDelete(table, id)
		}
		return err
	}
	// Keep DELETE meaningful even if a burst exhausts all disposable rows.
	// Leave neither a new live row nor a missing seed row in this case.
	w.deleteRefills.Add(1)
	tx, err := w.write.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := execOne(ctx, tx.StmtContext(ctx, stmts.insert), factInsertArgs(w.fixture.Layout, table, fallbackID)...); err != nil {
		return err
	}
	if err := execOne(ctx, tx.StmtContext(ctx, stmts.delete), fallbackID); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	w.recordDelete(table, fallbackID)
	return nil
}

func expectedRollback(request Request) bool {
	return request.Kind == opCross && request.Sequence%4 == 0
}

func (w *workload) cross(ctx context.Context, request Request) error {
	tables := [...]int{request.Table, (request.Table + 1) % FactTables}
	id := -2 - int64(request.Sequence)
	tx, err := w.write.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, table := range tables {
		stmts := &w.facts[table]
		if err := execOne(ctx, tx.StmtContext(ctx, stmts.insert), factInsertArgs(w.fixture.Layout, table, id)...); err != nil {
			return err
		}
	}
	for _, table := range tables {
		if _, err := w.readPoint(ctx, tx.StmtContext(ctx, w.facts[table].writePoint), table, id); err != nil {
			return fmt.Errorf("read own transaction writes: %w", err)
		}
	}
	if !expectedRollback(request) {
		if err := tx.Commit(); err != nil {
			return err
		}
		w.recordCross(tables, id, true)
		return nil
	}
	if err := tx.Rollback(); err != nil {
		return err
	}
	for _, table := range tables {
		_, err := w.readPoint(ctx, w.facts[table].point, table, id)
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%s ID %d should be absent after rollback: %v", factTable(table), id, err)
		}
	}
	w.recordCross(tables, id, false)
	return nil
}
