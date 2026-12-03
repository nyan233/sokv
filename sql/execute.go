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

func buildSchema(st *statement, args []driver.Value) (*schema, error) {
	s := &schema{Version: 1, Primary: -1}
	seen := make(map[string]bool)
	primary := st.primary
	for _, d := range st.definitions {
		if seen[d.column.Name] {
			return nil, fmt.Errorf("%w: duplicate column %s", ErrConstraint, d.column.Name)
		}
		seen[d.column.Name] = true
		if d.primary {
			if primary != "" {
				return nil, fmt.Errorf("%w: multiple primary keys", ErrConstraint)
			}
			primary = d.column.Name
		}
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
		if err := validateExpr(d.def, &schema{}, 0); err != nil {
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

func execStatement(ctx context.Context, tx *sokv.Transaction, st *statement, args []driver.Value) (int64, error) {
	if st.kind == "select" {
		return 0, fmt.Errorf("%w: SELECT requires Query", ErrUnsupported)
	}
	if st.kind == "create" {
		s, err := buildSchema(st, args)
		if err != nil {
			return 0, err
		}
		_, found, err := tx.GetForUpdate(catalogKey(st.table))
		if err != nil {
			return 0, err
		}
		if found {
			if st.conditional {
				return 0, nil
			}
			return 0, fmt.Errorf("%w: %s", ErrTableExists, st.table)
		}
		data, err := json.Marshal(s)
		if err != nil {
			return 0, err
		}
		if len(data) > sokv.MaxValueSize {
			return 0, fmt.Errorf("%w: catalog entry too large", ErrConstraint)
		}
		_, err = tx.Put(catalogKey(st.table), data)
		return 0, err
	}
	s, err := loadTable(tx, st.table, true)
	if err != nil {
		if st.kind == "drop" && st.conditional && errors.Is(err, ErrTableNotFound) {
			return 0, nil
		}
		return 0, err
	}
	if err = validateExpr(st.where, s, 0); err != nil {
		return 0, err
	}
	if st.kind == "insert" {
		return insertRows(ctx, tx, st, s, args)
	}
	var targets []int
	seen := make(map[string]bool)
	for _, a := range st.set {
		if seen[a.name] {
			return 0, fmt.Errorf("%w: duplicate assignment %s", ErrConstraint, a.name)
		}
		seen[a.name] = true
		i, err := s.index(a.name)
		if err != nil {
			return 0, err
		}
		targets = append(targets, i)
		if err = validateExpr(a.expr, s, 0); err != nil {
			return 0, err
		}
	}
	rows, err := scanTable(ctx, tx, st.table, s)
	if err != nil {
		return 0, err
	}
	var affected int64
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		e := evaluation{s, row.values, args}
		match, err := e.matches(st.where)
		if err != nil {
			return 0, err
		}
		if !match {
			continue
		}
		switch st.kind {
		case "drop", "delete":
			if _, _, err = tx.Delete(row.key); err != nil {
				return 0, err
			}
		case "update":
			updated := slices.Clone(row.values)
			for i, a := range st.set {
				updated[targets[i]], err = e.eval(a.expr)
				if err != nil {
					return 0, err
				}
			}
			data, err := encodeRow(s, updated)
			if err != nil {
				return 0, err
			}
			key, err := rowKey(st.table, updated[s.Primary])
			if err != nil {
				return 0, err
			}
			if !bytes.Equal(key, row.key) {
				_, exists, err := tx.Get(key)
				if err != nil {
					return 0, err
				}
				if exists {
					return 0, fmt.Errorf("%w: duplicate primary key", ErrConstraint)
				}
				if _, _, err = tx.Delete(row.key); err != nil {
					return 0, err
				}
			}
			if _, err = tx.Put(key, data); err != nil {
				return 0, err
			}
		default:
			return 0, fmt.Errorf("%w: statement %s", ErrUnsupported, st.kind)
		}
		affected++
	}
	if st.kind == "drop" {
		_, _, err = tx.Delete(catalogKey(st.table))
		return 0, err
	}
	return affected, nil
}

func insertRows(ctx context.Context, tx *sokv.Transaction, st *statement, s *schema, args []driver.Value) (int64, error) {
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
			if err := validateExpr(x, &schema{}, 0); err != nil {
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

func queryStatement(ctx context.Context, tx *sokv.Transaction, st *statement, args []driver.Value) (*queryResult, error) {
	if st.kind != "select" {
		return nil, fmt.Errorf("%w: use Exec for DDL/DML", ErrUnsupported)
	}
	s := &schema{}
	var err error
	if st.table != "" {
		s, err = loadTable(tx, st.table, false)
		if err != nil {
			return nil, err
		}
	}
	if err = validateExpr(st.where, s, 0); err != nil {
		return nil, err
	}
	var projections []projection
	aggregate := false
	for _, p := range st.selects {
		switch p.expr.op {
		case "star":
			if st.table == "" || p.alias != "" {
				return nil, fmt.Errorf("%w: * requires a table and cannot have an alias", ErrSyntax)
			}
			for _, c := range s.Columns {
				projections = append(projections, projection{expr: &expression{op: "column", text: c.Name}})
			}
		case "count":
			if len(st.selects) != 1 {
				return nil, fmt.Errorf("%w: COUNT(*) must be the only projection", ErrUnsupported)
			}
			aggregate = true
			projections = append(projections, p)
		default:
			if err = validateExpr(p.expr, s, 0); err != nil {
				return nil, err
			}
			projections = append(projections, p)
		}
	}
	var orderColumns []int
	if aggregate && len(st.order) > 0 {
		return nil, fmt.Errorf("%w: ORDER BY with COUNT(*)", ErrUnsupported)
	}
	for _, o := range st.order {
		i, err := s.index(o.name)
		if err != nil {
			return nil, err
		}
		orderColumns = append(orderColumns, i)
	}
	limit, offset := int64(-1), int64(0)
	for i, x := range []*expression{st.limit, st.offset} {
		if x == nil {
			continue
		}
		if err = validateExpr(x, &schema{}, 0); err != nil {
			return nil, err
		}
		v, err := (evaluation{args: args}).eval(x)
		if err != nil {
			return nil, err
		}
		n, ok := v.(int64)
		if !ok || n < 0 {
			return nil, fmt.Errorf("%w: LIMIT/OFFSET must be nonnegative INTEGER", ErrConstraint)
		}
		if i == 0 {
			limit = n
		} else {
			offset = n
		}
	}
	result := &queryResult{}
	for _, p := range projections {
		name := p.alias
		if name == "" {
			switch p.expr.op {
			case "column":
				name = p.expr.text
			case "count":
				name = "count(*)"
			default:
				name = "expression"
			}
		}
		result.columns = append(result.columns, name)
	}
	rows := []storedRow{{}}
	if st.table != "" {
		rows, err = scanTable(ctx, tx, st.table, s)
		if err != nil {
			return nil, err
		}
	}
	filtered := rows[:0]
	for _, row := range rows {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		match, err := (evaluation{s, row.values, args}).matches(st.where)
		if err != nil {
			return nil, err
		}
		if match {
			filtered = append(filtered, row)
		}
	}
	if aggregate {
		if offset == 0 && limit != 0 {
			result.rows = [][]driver.Value{{int64(len(filtered))}}
		}
		return result, nil
	}
	var sortErr error
	if len(orderColumns) > 0 {
		slices.SortStableFunc(filtered, func(a, b storedRow) int {
			if sortErr != nil {
				return 0
			}
			if sortErr = ctx.Err(); sortErr != nil {
				return 0
			}
			for i, col := range orderColumns {
				n, err := compare(a.values[col], b.values[col])
				if err != nil {
					sortErr = err
					return 0
				}
				if st.order[i].desc {
					n = -n
				}
				if n != 0 {
					return n
				}
			}
			return 0
		})
		if sortErr != nil {
			return nil, sortErr
		}
	}
	start := min(offset, int64(len(filtered)))
	end := int64(len(filtered))
	if limit >= 0 {
		end = start + min(limit, end-start)
	}
	for _, row := range filtered[start:end] {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		values := make([]driver.Value, len(projections))
		for i, p := range projections {
			values[i], err = (evaluation{s, row.values, args}).eval(p.expr)
			if err != nil {
				return nil, err
			}
		}
		result.rows = append(result.rows, values)
	}
	return result, nil
}
