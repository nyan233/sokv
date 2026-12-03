package sql

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/nyan233/sokv"
)

func buildSchema(st *program, args []driver.Value) (*schema, error) {
	s := &schema{Version: 1, Primary: -1}
	seen := make(map[string]bool)
	primary := st.primary
	for _, d := range st.definitions {
		if seen[d.column.Name] {
			return nil, fmt.Errorf("%w: duplicate column %s", ErrConstraint, d.column.Name)
		}
		seen[d.column.Name] = true

		s.Columns = append(s.Columns, d.column)
	}
	if len(s.Columns) == 0 || primary == "" {
		return nil, fmt.Errorf("%w: one INTEGER or TEXT PRIMARY KEY is required", ErrConstraint)
	}
	i, err := s.index(primary)
	if err != nil {
		return nil, err
	}
	s.Primary = i
	s.Columns[i].NotNull = true
	if kind := s.Columns[i].Kind; kind != "INTEGER" && kind != "TEXT" {
		return nil, fmt.Errorf("%w: PRIMARY KEY must be INTEGER or TEXT", ErrConstraint)
	}
	for i, d := range st.definitions {
		if d.def == nil {
			continue
		}
		if err := validateExpr(d.def, &schema{}); err != nil {
			return nil, err
		}
		v, err := (evaluation{args: args}).eval(d.def)
		if err != nil {
			return nil, err
		}
		v, err = normalize(s.Columns[i], v)
		if err != nil {
			return nil, err
		}
		s.Columns[i].Default, err = json.Marshal(v)
		if err != nil {
			return nil, err
		}
	}
	return s, nil
}

func insertRows(ctx context.Context, tx *sokv.Transaction, st *program, s *schema, args []driver.Value) (int64, error) {
	var targets []int
	if len(st.columns) == 0 {
		for i := range s.Columns {
			targets = append(targets, i)
		}
	} else {
		seen := make(map[string]bool)
		for _, name := range st.columns {
			if seen[name] {
				return 0, fmt.Errorf("%w: duplicate column %s", ErrConstraint, name)
			}
			seen[name] = true
			i, err := s.index(name)
			if err != nil {
				return 0, err
			}
			targets = append(targets, i)
		}
	}
	defaults := make([]driver.Value, len(s.Columns))
	for i, c := range s.Columns {
		if c.Default != nil {
			v, err := decodeValue(c, c.Default)
			if err != nil {
				return 0, err
			}
			defaults[i] = v
		}
	}
	for _, exprs := range st.values {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if len(exprs) != len(targets) {
			return 0, fmt.Errorf("%w: INSERT column/value count mismatch", ErrConstraint)
		}
		row := slices.Clone(defaults)
		for i, x := range exprs {
			if err := validateExpr(x, &schema{}); err != nil {
				return 0, err
			}
			v, err := (evaluation{args: args}).eval(x)
			if err != nil {
				return 0, err
			}
			row[targets[i]] = v
		}
		data, err := encodeRow(s, row)
		if err != nil {
			return 0, err
		}
		key, err := rowKey(st.table, row[s.Primary])
		if err != nil {
			return 0, err
		}
		_, exists, err := tx.Get(key)
		if err != nil {
			return 0, err
		}
		if exists {
			return 0, fmt.Errorf("%w: duplicate primary key", ErrConstraint)
		}
		if _, err = tx.Put(key, data); err != nil {
			return 0, err
		}
	}
	return int64(len(st.values)), nil
}

type queryResult struct {
	columns []string
	rows    [][]driver.Value
}

// vm is fresh for every execution, including repeated executions of one prepared
// program. No instruction changes the program or holds a PingCAP AST reference.
type vm struct {
	ctx                   context.Context
	tx                    *sokv.Transaction
	p                     *program
	args                  []driver.Value
	schema                *schema
	rows                  []storedRow
	projections           []projection
	targets, orderColumns []int
	limit, offset         int64
	affected              int64
	result                *queryResult
}

func execute(ctx context.Context, tx *sokv.Transaction, p *program, args []driver.Value, wantRows bool) (int64, *queryResult, error) {
	if p.query != wantRows {
		return 0, nil, unsupported("use Query for SELECT and Exec for DDL/DML")
	}
	v := &vm{ctx: ctx, tx: tx, p: p, args: args, schema: &schema{}, limit: -1, result: &queryResult{}}
	for _, op := range p.code {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
		var err error
		switch op {
		case opCreateTable:
			err = v.create()
		case opOpenRead, opOpenWrite:
			v.schema, err = loadTable(tx, p.table, op == opOpenWrite)
			if op == opOpenWrite && p.conditional && errors.Is(err, ErrTableNotFound) {
				return 0, v.result, nil
			}
		case opBind:
			err = v.bind()
		case opScan:
			v.rows, err = scanTable(ctx, tx, p.table, v.schema)
		case opSingleton:
			v.rows = []storedRow{{}}
		case opFilter:
			err = v.filter()
		case opSort:
			err = v.sort()
		case opSlice:
			start := min(v.offset, int64(len(v.rows)))
			end := int64(len(v.rows))
			if v.limit >= 0 {
				end = start + min(v.limit, end-start)
			}
			v.rows = v.rows[start:end]
		case opCount:
			v.rows = []storedRow{{values: []driver.Value{int64(len(v.rows))}}}
		case opProject:
			err = v.project()
		case opInsert:
			v.affected, err = insertRows(ctx, tx, p, v.schema, args)
		case opUpdate:
			err = v.update()
		case opDelete:
			for _, row := range v.rows {
				if err = ctx.Err(); err != nil {
					break
				}
				if _, _, err = tx.Delete(row.key); err != nil {
					break
				}
				v.affected++
			}
		case opDropTable:
			_, _, err = tx.Delete(catalogKey(p.table))
			v.affected = 0
		default:
			err = unsupported(fmt.Sprintf("invalid relational opcode %d", op))
		}
		if err != nil {
			return 0, nil, err
		}
	}
	return v.affected, v.result, nil
}

func (v *vm) create() error {
	s, err := buildSchema(v.p, v.args)
	if err != nil {
		return err
	}
	_, found, err := v.tx.GetForUpdate(catalogKey(v.p.table))
	if err != nil {
		return err
	}
	if found {
		if v.p.conditional {
			return nil
		}
		return fmt.Errorf("%w: %s", ErrTableExists, v.p.table)
	}
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}
	if len(data) > sokv.MaxValueSize {
		return fmt.Errorf("%w: catalog entry too large", ErrConstraint)
	}
	_, err = v.tx.Put(catalogKey(v.p.table), data)
	return err
}

func (v *vm) bind() error {
	p, s := v.p, v.schema
	if err := validateExpr(p.where, s); err != nil {
		return err
	}
	seen := make(map[string]bool)
	for _, a := range p.set {
		if seen[a.name] {
			return fmt.Errorf("%w: duplicate assignment %s", ErrConstraint, a.name)
		}
		seen[a.name] = true
		i, err := s.index(a.name)
		if err != nil {
			return err
		}
		v.targets = append(v.targets, i)
		if err = validateExpr(a.expr, s); err != nil {
			return err
		}
	}
	for _, proj := range p.selects {
		if proj.kind == projectAll {
			for _, c := range s.Columns {
				v.projections = append(v.projections, projection{expr: &expression{code: []scalarInstruction{{op: pushColumn, name: c.Name}}, stack: 1}})
			}
		} else {
			if err := validateExpr(proj.expr, s); err != nil {
				return err
			}
			v.projections = append(v.projections, proj)
		}
	}
	for _, proj := range v.projections {
		name := proj.alias
		if name == "" {
			switch {
			case proj.kind == projectCount:
				name = "count(*)"
			case len(proj.expr.code) == 1 && proj.expr.code[0].op == pushColumn:
				name = proj.expr.code[0].name
			default:
				name = "expression"
			}
		}
		v.result.columns = append(v.result.columns, name)
	}
	for _, o := range p.order {
		i, err := s.index(o.name)
		if err != nil {
			return err
		}
		v.orderColumns = append(v.orderColumns, i)
	}
	for i, x := range []*expression{p.limit, p.offset} {
		if x == nil {
			continue
		}
		if err := validateExpr(x, &schema{}); err != nil {
			return err
		}
		value, err := (evaluation{args: v.args}).eval(x)
		if err != nil {
			return err
		}
		n, ok := value.(int64)
		if !ok || n < 0 {
			return fmt.Errorf("%w: LIMIT/OFFSET must be nonnegative INTEGER", ErrConstraint)
		}
		if i == 0 {
			v.limit = n
		} else {
			v.offset = n
		}
	}
	return nil
}

func (v *vm) filter() error {
	if v.p.where == nil {
		return nil
	}
	filtered := v.rows[:0]
	for _, row := range v.rows {
		if err := v.ctx.Err(); err != nil {
			return err
		}
		match, err := (evaluation{v.schema, row.values, v.args}).matches(v.p.where)
		if err != nil {
			return err
		}
		if match {
			filtered = append(filtered, row)
		}
	}
	v.rows = filtered
	return nil
}

func (v *vm) sort() error {
	var sortErr error
	slices.SortStableFunc(v.rows, func(a, b storedRow) int {
		if sortErr != nil {
			return 0
		}
		if sortErr = v.ctx.Err(); sortErr != nil {
			return 0
		}
		for i, col := range v.orderColumns {
			n, err := compare(a.values[col], b.values[col])
			if err != nil {
				sortErr = err
				return 0
			}
			if v.p.order[i].desc {
				n = -n
			}
			if n != 0 {
				return n
			}
		}
		return 0
	})
	return sortErr
}

func (v *vm) project() error {
	for _, row := range v.rows {
		if err := v.ctx.Err(); err != nil {
			return err
		}
		values := make([]driver.Value, len(v.projections))
		for i, p := range v.projections {
			if p.kind == projectCount {
				values[i] = row.values[0]
				continue
			}
			value, err := (evaluation{v.schema, row.values, v.args}).eval(p.expr)
			if err != nil {
				return err
			}
			values[i] = value
		}
		v.result.rows = append(v.result.rows, values)
	}
	return nil
}

func (v *vm) update() error {
	for _, row := range v.rows {
		if err := v.ctx.Err(); err != nil {
			return err
		}
		updated := slices.Clone(row.values)
		for i, a := range v.p.set {
			value, err := (evaluation{v.schema, row.values, v.args}).eval(a.expr)
			if err != nil {
				return err
			}
			updated[v.targets[i]] = value
		}
		data, err := encodeRow(v.schema, updated)
		if err != nil {
			return err
		}
		key, err := rowKey(v.p.table, updated[v.schema.Primary])
		if err != nil {
			return err
		}
		if !bytes.Equal(key, row.key) {
			_, exists, err := v.tx.Get(key)
			if err != nil {
				return err
			}
			if exists {
				return fmt.Errorf("%w: duplicate primary key", ErrConstraint)
			}
			if _, _, err = v.tx.Delete(row.key); err != nil {
				return err
			}
		}
		if _, err = v.tx.Put(key, data); err != nil {
			return err
		}
		v.affected++
	}
	return nil
}
