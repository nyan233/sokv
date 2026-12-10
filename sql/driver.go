// Package sql provides a small database/sql driver backed by an existing sokv DB.
// Use database/sql.OpenDB(NewConnector(kv)) or OpenReadWritePools(kv).
// The caller retains ownership of kv.
// Transactions use begin-time MVCC snapshots and see their own writes. SQL
// writers lock row/index/counter keys and share schema guards; DDL excludes writers.
// An execution error aborts the entire transaction;
// there are no implicit retries or statement savepoints. See README.md for the
// supported SQL grammar and isolation limitations.
package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nyan233/sokv"
)

// Connector adapts a borrowed sokv DB to database/sql. It can be shared by pools.
// Closing a pool does not close the underlying KV database.
type Connector struct {
	db       *sokv.DB
	readOnly bool
}

// NewConnector creates a connector for database/sql.OpenDB. Close all SQL pools
// before closing db. The namespace starting with \x00sokv.sql/v1/ is reserved.
// It inherits the DB's instance policy; use NewInstance for the SQL CLOCK default.
func NewConnector(db *sokv.DB) *Connector { return &Connector{db: db} }

// OpenReadWritePools opens independent read-only and write pools borrowing db.
// The write pool uses one connection, so writes sent through it wait for a
// connection before starting a transaction. Use the read pool for standalone
// queries and the write pool for transactions that read and write together.
// Close both pools before closing db.
func OpenReadWritePools(db *sokv.DB) (read, write *stdsql.DB) {
	read = stdsql.OpenDB(&Connector{db: db, readOnly: true})
	write = stdsql.OpenDB(NewConnector(db))
	write.SetMaxOpenConns(1)
	return read, write
}

// Connect creates a logical connection; I/O workers belong to the shared KV DB.
func (c *Connector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.db == nil {
		return nil, errors.New("sokv/sql: nil KV database")
	}
	return &connection{db: c.db, readOnly: c.readOnly}, nil
}

// Driver returns this connector's driver. Prefer OpenDB rather than global DSNs.
func (c *Connector) Driver() driver.Driver { return &boundDriver{connector: c} }

type boundDriver struct{ connector *Connector }

func (d *boundDriver) Open(name string) (driver.Conn, error) {
	if name != "" {
		return nil, fmt.Errorf("%w: DSNs; use database/sql.OpenDB(NewConnector(kv))", ErrUnsupported)
	}
	return d.connector.Connect(context.Background())
}

type session struct {
	raw    *sokv.Transaction
	cancel context.CancelFunc
	failed error
}

func (s *session) abort(err error) error {
	s.cancel()
	s.failed = errors.Join(err, s.raw.Close())
	return s.failed
}

type connection struct {
	mu       sync.Mutex
	db       *sokv.DB
	readOnly bool
	active   *session
	closed   bool
}

func (c *connection) check() error {
	if c.closed {
		return errors.New("sokv/sql: connection closed")
	}
	if c.active != nil && c.active.failed != nil {
		return errors.Join(ErrTxAborted, c.active.failed)
	}
	return nil
}

func (c *connection) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}
func (c *connection) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.check(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	st, err := compileSQL(query)
	if err != nil {
		return nil, err
	}
	return &prepared{conn: c, stmt: st}, nil
}

func (c *connection) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	if c.active != nil {
		s := c.active
		c.active = nil
		s.cancel()
		return s.raw.Close()
	}
	return nil
}

func (c *connection) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}
func (c *connection) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.check(); err != nil {
		return nil, err
	}
	if c.active != nil {
		return nil, fmt.Errorf("%w: nested transactions", ErrUnsupported)
	}
	if opts.Isolation != driver.IsolationLevel(stdsql.LevelDefault) && opts.Isolation != driver.IsolationLevel(stdsql.LevelSnapshot) {
		return nil, fmt.Errorf("%w: isolation level %d; use LevelDefault or LevelSnapshot", ErrUnsupported, opts.Isolation)
	}
	ctx, cancel := context.WithCancel(ctx)
	raw, err := c.db.BeginWithOptions(ctx, sokv.TransactionOptions{ReadOnly: c.readOnly || opts.ReadOnly, Concurrency: sokv.Pessimistic})
	if err != nil {
		cancel()
		return nil, err
	}
	s := &session{raw: raw, cancel: cancel}
	c.active = s
	return &transaction{conn: c, session: s}, nil
}

func (c *connection) Ping(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.check(); err != nil {
		return err
	}
	tx, err := c.db.Begin(ctx, true)
	if err != nil {
		return err
	}
	return tx.Close()
}

func bind(st *program, values []driver.NamedValue) ([]driver.Value, error) {
	if len(values) != st.params {
		return nil, fmt.Errorf("%w: expected %d parameters, got %d", ErrConstraint, st.params, len(values))
	}
	args := make([]driver.Value, len(values))
	for i, v := range values {
		if v.Name != "" {
			return nil, fmt.Errorf("%w: named parameters; use ? placeholders", ErrUnsupported)
		}
		switch value := v.Value.(type) {
		case nil, int64, bool, string:
			args[i] = value
		case float64:
			if math.IsNaN(value) || math.IsInf(value, 0) {
				return nil, fmt.Errorf("%w: non-finite REAL parameter", ErrConstraint)
			}
			args[i] = value
		case time.Time:
			normalized, err := normalizeTime(value, false)
			if err != nil {
				return nil, err
			}
			args[i] = normalized
		case []byte:
			if value != nil {
				args[i] = bytes.Clone(value)
			}
		default:
			return nil, fmt.Errorf("%w: parameter type %T", ErrUnsupported, value)
		}
	}
	return args, nil
}

// run owns the connection throughout a statement. Materialized query results do
// not retain a KV transaction in autocommit mode, even if callers abandon Rows.
func (c *connection) run(ctx context.Context, query string, st *program, values []driver.NamedValue, wantRows bool) (result, *queryResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.check(); err != nil {
		return result{}, nil, err
	}
	fail := func(err error) (result, *queryResult, error) {
		if c.active != nil {
			err = c.active.abort(err)
		}
		return result{}, nil, err
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	if c.readOnly && !wantRows {
		return fail(sokv.ErrReadOnly)
	}
	var err error
	if st == nil {
		st, err = compileSQL(query)
		if err != nil {
			return fail(err)
		}
	}
	args, err := bind(st, values)
	if err != nil {
		return fail(err)
	}
	s := c.active
	autocommit := s == nil
	if autocommit {
		txCtx, cancel := context.WithCancel(ctx)
		raw, err := c.db.BeginWithOptions(txCtx, sokv.TransactionOptions{ReadOnly: wantRows, Concurrency: sokv.Pessimistic})
		if err != nil {
			cancel()
			return result{}, nil, err
		}
		s = &session{raw: raw, cancel: cancel}
		defer cancel()
	}
	stop := context.AfterFunc(ctx, s.cancel)
	defer stop()
	affected, queried, err := execute(ctx, s.raw, st, args, wantRows)
	if ctxErr := ctx.Err(); ctxErr != nil {
		err = errors.Join(ctxErr, err)
	}
	if err != nil {
		return result{}, nil, s.abort(err)
	}
	if autocommit {
		if wantRows {
			err = s.raw.Close()
		} else {
			err = s.raw.Commit()
		}
		if err != nil {
			return result{}, nil, errors.Join(err, s.raw.Close())
		}
	}
	return affected, queried, nil
}

func (c *connection) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	n, _, err := c.run(ctx, query, nil, args, false)
	if err != nil {
		return nil, err
	}
	return n, nil
}
func (c *connection) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	_, r, err := c.run(ctx, query, nil, args, true)
	if err != nil {
		return nil, err
	}
	return &rows{result: r}, nil
}

type transaction struct {
	conn    *connection
	session *session
}

func (t *transaction) finish(commit bool) error {
	c := t.conn
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.active != t.session {
		return stdsql.ErrTxDone
	}
	s := c.active
	c.active = nil
	defer s.cancel()
	if s.failed != nil {
		if commit {
			return errors.Join(ErrTxAborted, s.failed)
		}
		return nil
	}
	if !commit {
		return s.raw.Close()
	}
	if err := s.raw.Commit(); err != nil {
		return errors.Join(err, s.raw.Close())
	}
	return nil
}
func (t *transaction) Commit() error   { return t.finish(true) }
func (t *transaction) Rollback() error { return t.finish(false) }

type prepared struct {
	conn   *connection
	stmt   *program
	closed atomic.Bool
}

func (p *prepared) Close() error  { p.closed.Store(true); return nil }
func (p *prepared) NumInput() int { return p.stmt.params }
func named(values []driver.Value) []driver.NamedValue {
	args := make([]driver.NamedValue, len(values))
	for i, value := range values {
		args[i] = driver.NamedValue{Ordinal: i + 1, Value: value}
	}
	return args
}
func (p *prepared) Exec(values []driver.Value) (driver.Result, error) {
	return p.ExecContext(context.Background(), named(values))
}
func (p *prepared) Query(values []driver.Value) (driver.Rows, error) {
	return p.QueryContext(context.Background(), named(values))
}
func (p *prepared) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if p.closed.Load() {
		return nil, errors.New("sokv/sql: statement closed")
	}
	n, _, err := p.conn.run(ctx, "", p.stmt, args, false)
	if err != nil {
		return nil, err
	}
	return n, nil
}
func (p *prepared) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if p.closed.Load() {
		return nil, errors.New("sokv/sql: statement closed")
	}
	_, r, err := p.conn.run(ctx, "", p.stmt, args, true)
	if err != nil {
		return nil, err
	}
	return &rows{result: r}, nil
}

type result struct {
	affected int64
	insertID int64
}

func (r result) LastInsertId() (int64, error) {
	return r.insertID, nil
}
func (r result) RowsAffected() (int64, error) { return r.affected, nil }

type rows struct {
	result *queryResult
	at     int
}

func (r *rows) Columns() []string { return slices.Clone(r.result.columns) }
func (r *rows) Close() error      { r.result.rows = nil; return nil }
func (r *rows) Next(dest []driver.Value) error {
	if r.at >= len(r.result.rows) {
		return io.EOF
	}
	copy(dest, r.result.rows[r.at])
	r.at++
	return nil
}

var (
	_ driver.Connector          = (*Connector)(nil)
	_ driver.Conn               = (*connection)(nil)
	_ driver.ConnBeginTx        = (*connection)(nil)
	_ driver.ConnPrepareContext = (*connection)(nil)
	_ driver.ExecerContext      = (*connection)(nil)
	_ driver.QueryerContext     = (*connection)(nil)
	_ driver.Pinger             = (*connection)(nil)
	_ driver.StmtExecContext    = (*prepared)(nil)
	_ driver.StmtQueryContext   = (*prepared)(nil)
)
