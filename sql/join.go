package sql

import (
	"context"
	"database/sql/driver"
	"slices"

	"github.com/nyan233/sokv"
)

type boundSource struct {
	columns     queryColumns
	table       *sokv.Bucket
	schema      *schema
	left, right *boundSource
	on          *expression
	join        joinKind
}

func openSource(tx *sokv.Transaction, source *tableSource) (*boundSource, error) {
	if source.right == nil {
		s, table, err := loadTable(tx, source.table, false)
		if err != nil {
			return nil, err
		}
		return &boundSource{columns: columnsFor(s, source.alias), table: table, schema: s}, nil
	}
	left, err := openSource(tx, source.left)
	if err != nil {
		return nil, err
	}
	right, err := openSource(tx, source.right)
	if err != nil {
		return nil, err
	}
	columns := slices.Concat(left.columns, right.columns)
	on, err := columns.bind(source.on)
	if err != nil {
		return nil, err
	}
	return &boundSource{columns: columns, left: left, right: right, on: on, join: source.join}, nil
}

// A single equality between compatible columns on opposite sides can use a
// hash lookup. Evaluating other predicates on every candidate preserves the
// scalar VM's error and NULL semantics.
func (s *boundSource) equality(on *expression) (left, right int, ok bool) {
	if on == nil || len(on.code) != 3 {
		return 0, 0, false
	}
	a, b, op := on.code[0], on.code[1], on.code[2].op
	if a.op != pushOrdinal || b.op != pushOrdinal || op != scalarEqual {
		return 0, 0, false
	}
	left, right = min(a.slot, b.slot), max(a.slot, b.slot)
	width := len(s.left.columns)
	if left >= width || right < width {
		return 0, 0, false
	}
	lkind, rkind := s.columns[left].kind, s.columns[right].kind
	return left, right - width, lkind == rkind || numericKind(lkind) && numericKind(rkind)
}

func numericKind(kind string) bool { return kind == "INTEGER" || kind == "REAL" }

func (s *boundSource) read(ctx context.Context, args []driver.Value) ([]storedRow, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.table != nil {
		return scanTable(ctx, s.table, s.schema, nil, nil)
	}
	probe, err := s.left.read(ctx, args)
	if err != nil {
		return nil, err
	}
	build, err := s.right.read(ctx, args)
	if err != nil {
		return nil, err
	}
	values := make([]driver.Value, len(s.columns))
	probeValues, buildValues := values[:len(s.left.columns)], values[len(s.left.columns):]
	probeKey, buildKey, hashed := s.equality(s.on)
	if s.join == rightJoin {
		probe, build = build, probe
		probeValues, buildValues = buildValues, probeValues
		probeKey, buildKey = buildKey, probeKey
	}
	var index map[string][]storedRow
	var key []byte
	if hashed {
		index = make(map[string][]storedRow)
		for _, row := range build {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if value := row.values[buildKey]; value != nil {
				key = appendEqualityKey(key[:0], value)
				encoded := string(key)
				index[encoded] = append(index[encoded], row)
			}
		}
	}
	var rows []storedRow
	eval := evaluation{row: values, args: args}
	for _, probeRow := range probe {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		candidates := build
		if hashed {
			candidates = nil
			if value := probeRow.values[probeKey]; value != nil {
				key = appendEqualityKey(key[:0], value)
				candidates = index[string(key)]
			}
		}
		copy(probeValues, probeRow.values)
		before := len(rows)
		for _, buildRow := range candidates {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			copy(buildValues, buildRow.values)
			match, err := eval.matches(s.on)
			if err != nil {
				return nil, err
			}
			if match {
				rows = append(rows, storedRow{values: slices.Clone(values)})
			}
		}
		if s.join != innerJoin && len(rows) == before {
			clear(buildValues)
			rows = append(rows, storedRow{values: slices.Clone(values)})
		}
	}
	return rows, nil
}
