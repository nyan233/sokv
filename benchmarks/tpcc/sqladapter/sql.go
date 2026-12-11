// Package sqladapter runs the shared TPC-C transactions through database/sql.
package sqladapter

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/nyan233/sokv/benchmarks/tpcc"
)

type statementID uint8

const (
	getRow statementID = iota
	insertRow
	updateRow
	deleteRow
	scanRows
	statementCount
)

type statements struct {
	table        [len(tpcc.Schema)][statementCount]*sql.Stmt
	customer     *sql.Stmt
	latestOrder  *sql.Stmt
	firstPending *sql.Stmt
}

const (
	customerIndexDefinition = `INDEX customer_by_name (warehouse_id, district_id, "last", "first", customer_id)`
	orderIndexDefinition    = `INDEX orders_by_customer (warehouse_id, district_id, customer_id, order_id)`
	customersByLast         = ` WHERE warehouse_id = ? AND district_id = ? AND "last" = ? ORDER BY "first", customer_id`
	latestOrder             = ` WHERE warehouse_id = ? AND district_id = ? AND customer_id = ? ORDER BY order_id DESC LIMIT 1`
)

func ident(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

func createTable(table tpcc.Table, schema tpcc.TableSchema) string {
	columns := []string{"pk INTEGER PRIMARY KEY"}
	for _, column := range schema.Columns {
		kind := "INTEGER"
		if column.Type == tpcc.Text {
			kind = "TEXT"
		}
		columns = append(columns, ident(column.Name)+" "+kind+" NOT NULL")
	}

	return "CREATE TABLE " + ident(schema.Name) + " (" + strings.Join(columns, ", ") + ")"
}

func (s *Store) Create(ctx context.Context) error {
	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for i, schema := range tpcc.Schema {
		if _, err := tx.ExecContext(ctx, createTable(tpcc.Table(i), schema)); err != nil {
			return fmt.Errorf("create %s: %w", schema.Name, err)
		}
	}
	for _, query := range []string{
		`CREATE INDEX customer_by_name ON customer (warehouse_id, district_id, "last", "first", customer_id)`,
		`CREATE INDEX orders_by_customer ON orders (warehouse_id, district_id, customer_id, order_id)`,
	} {
		if _, err := tx.ExecContext(ctx, query); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func prepareStatements(pool *sql.DB) (*statements, error) {
	stmts := new(statements)
	var prepared []*sql.Stmt
	prepare := func(target **sql.Stmt, query string) error {
		stmt, err := pool.Prepare(query)
		if err != nil {
			for _, stmt := range prepared {
				_ = stmt.Close()
			}
			return fmt.Errorf("prepare %q: %w", query, err)
		}
		*target = stmt
		prepared = append(prepared, stmt)
		return nil
	}
	for i, schema := range tpcc.Schema {
		table := ident(schema.Name)
		fields := []string{"pk"}
		assignments := make([]string, 0, len(schema.Columns))
		for _, column := range schema.Columns {
			field := ident(column.Name)
			fields = append(fields, field)
			assignments = append(assignments, field+" = ?")
		}
		fieldList := strings.Join(fields, ", ")
		selectRows := "SELECT " + fieldList + " FROM " + table
		queries := [statementCount]string{
			getRow:    selectRows + " WHERE pk = ?",
			insertRow: "INSERT INTO " + table + " (" + fieldList + ") VALUES (" + strings.Repeat("?, ", len(fields)-1) + "?)",
			updateRow: "UPDATE " + table + " SET " + strings.Join(assignments, ", ") + " WHERE pk = ?",
			deleteRow: "DELETE FROM " + table + " WHERE pk = ?",
			scanRows:  selectRows + " WHERE pk >= ? AND pk < ? ORDER BY pk",
		}
		for j, query := range queries {
			if err := prepare(&stmts.table[i][j], query); err != nil {
				return nil, err
			}
		}
		switch tpcc.Table(i) {
		case tpcc.Customer:
			if err := prepare(&stmts.customer, selectRows+customersByLast); err != nil {
				return nil, err
			}
		case tpcc.Orders:
			if err := prepare(&stmts.latestOrder, selectRows+latestOrder); err != nil {
				return nil, err
			}
		case tpcc.NewOrder:
			if err := prepare(&stmts.firstPending, selectRows+" WHERE pk >= ? AND pk < ? ORDER BY pk LIMIT 1"); err != nil {
				return nil, err
			}
		}
	}
	return stmts, nil
}

func (s *Store) Begin(ctx context.Context, readOnly bool) (tpcc.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	pool, prepare := s.writer, s.writePrepare
	if readOnly {
		pool, prepare = s.reader, s.readPrepare
	}
	stmts, err := prepare()
	if err != nil {
		return nil, err
	}
	tx, err := pool.BeginTx(ctx, &sql.TxOptions{ReadOnly: readOnly})
	if err != nil {
		return nil, err
	}
	return &transaction{ctx: ctx, tx: tx, stmts: stmts, bound: make(map[*sql.Stmt]*sql.Stmt)}, nil
}

type transaction struct {
	ctx   context.Context
	tx    *sql.Tx
	stmts *statements
	bound map[*sql.Stmt]*sql.Stmt
}

func (t *transaction) bind(stmt *sql.Stmt) *sql.Stmt {
	if bound := t.bound[stmt]; bound != nil {
		return bound
	}
	bound := t.tx.StmtContext(t.ctx, stmt)
	t.bound[stmt] = bound
	return bound
}

type recordScanner interface {
	Scan(...any) error
}

func readRecord(table tpcc.Table, scanner recordScanner) (tpcc.Record, error) {
	record := tpcc.Record{Row: make(tpcc.Row, len(tpcc.Schema[table].Columns))}
	dest := make([]any, 1+len(record.Row))
	dest[0] = &record.Key
	for i := range record.Row {
		dest[i+1] = &record.Row[i]
	}
	if err := scanner.Scan(dest...); err != nil {
		return tpcc.Record{}, err
	}
	return record, nil
}

func (t *transaction) get(table tpcc.Table, stmt *sql.Stmt, args ...any) (tpcc.Record, bool, error) {
	record, err := readRecord(table, t.bind(stmt).QueryRowContext(t.ctx, args...))
	if errors.Is(err, sql.ErrNoRows) {
		return tpcc.Record{}, false, nil
	}
	return record, err == nil, err
}

func (t *transaction) Get(table tpcc.Table, key tpcc.Key) (tpcc.Row, bool, error) {
	record, found, err := t.get(table, t.stmts.table[table][getRow], key)
	return record.Row, found, err
}

func (t *transaction) write(table tpcc.Table, statement statementID, args ...any) error {
	result, err := t.bind(t.stmts.table[table][statement]).ExecContext(t.ctx, args...)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("%s: expected to affect one row, affected %d", tpcc.Schema[table].Name, n)
	}
	return nil
}

func (t *transaction) Insert(table tpcc.Table, key tpcc.Key, row tpcc.Row) error {
	return t.write(table, insertRow, append([]any{key}, row...)...)
}

func (t *transaction) Update(table tpcc.Table, key tpcc.Key, row tpcc.Row) error {
	args := make([]any, len(row)+1)
	copy(args, row)
	args[len(row)] = key
	return t.write(table, updateRow, args...)
}

func (t *transaction) Delete(table tpcc.Table, key tpcc.Key) error {
	return t.write(table, deleteRow, key)
}

func (t *transaction) scan(table tpcc.Table, stmt *sql.Stmt, args ...any) ([]tpcc.Record, error) {
	rows, err := t.bind(stmt).QueryContext(t.ctx, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var records []tpcc.Record
	for rows.Next() {
		record, err := readRecord(table, rows)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, rows.Err()
}

func (t *transaction) Scan(table tpcc.Table, start, end tpcc.Key) ([]tpcc.Record, error) {
	return t.scan(table, t.stmts.table[table][scanRows], start, end)
}

func (t *transaction) CustomersByLast(w, d int64, last string) ([]tpcc.Record, error) {
	return t.scan(tpcc.Customer, t.stmts.customer, w, d, last)
}

func (t *transaction) LatestOrder(w, d, c int64) (tpcc.Record, bool, error) {
	return t.get(tpcc.Orders, t.stmts.latestOrder, w, d, c)
}

func (t *transaction) FirstPending(w, d int64) (tpcc.Record, bool, error) {
	return t.get(tpcc.NewOrder, t.stmts.firstPending, tpcc.DistrictRecordKey(w, d, 0), tpcc.DistrictRecordKey(w, d+1, 0))
}

func (t *transaction) Commit() error {
	err := t.tx.Commit()
	// database/sql may roll back on context cancellation before Commit runs.
	if errors.Is(err, sql.ErrTxDone) && t.ctx.Err() != nil {
		return t.ctx.Err()
	}
	return err
}

func (t *transaction) Rollback() error {
	err := t.tx.Rollback()
	if errors.Is(err, sql.ErrTxDone) {
		return nil
	}
	return err
}
