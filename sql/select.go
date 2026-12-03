package sql

import (
	"fmt"
	"slices"
)

// These columns describe an execution row. A joined row has no catalog
// schema or primary key, but its columns still know their source names.
type queryColumn struct {
	columnRef
	kind string
}

type queryColumns []queryColumn

func columnsFor(s *schema, table string) queryColumns {
	columns := make(queryColumns, len(s.Columns))
	for i, col := range s.Columns {
		columns[i] = queryColumn{columnRef{table, col.Name}, col.Kind}
	}
	return columns
}

func (cs queryColumns) resolve(ref columnRef) (int, error) {
	slot := -1
	for i, col := range cs {
		if col.name != ref.name || ref.table != "" && col.table != ref.table {
			continue
		}
		if slot >= 0 {
			return 0, fmt.Errorf("%w: ambiguous column %s", ErrConstraint, ref.name)
		}
		slot = i
	}
	if slot < 0 {
		if ref.table != "" {
			return 0, fmt.Errorf("%w: %s.%s", ErrColumnNotFound, ref.table, ref.name)
		}
		return 0, fmt.Errorf("%w: %s", ErrColumnNotFound, ref.name)
	}
	return slot, nil
}

// Bind against the current snapshot without changing the prepared program.
func (cs queryColumns) bind(x *expression) (*expression, error) {
	if x == nil {
		return nil, nil
	}
	var bound *expression
	for i, in := range x.code {
		if in.op != pushColumn {
			continue
		}
		slot, err := cs.resolve(columnRef{in.table, in.name})
		if err != nil {
			return nil, err
		}
		if bound == nil {
			bound = &expression{code: slices.Clone(x.code), stack: x.stack}
		}
		bound.code[i] = scalarInstruction{op: pushOrdinal, slot: slot}
	}
	if bound != nil {
		return bound, nil
	}
	return x, nil
}

func ordinal(slot int) *expression {
	return &expression{code: []scalarInstruction{{op: pushOrdinal, slot: slot}}, stack: 1}
}

func (v *vm) bindSelect() error {
	var columns queryColumns
	switch {
	case v.from != nil:
		columns = v.from.columns
	case v.p.from != nil:
		columns = columnsFor(v.schema, v.p.from.alias)
	}
	var err error
	v.where, err = columns.bind(v.p.where)
	if err != nil {
		return err
	}
	if source := v.from; source != nil && source.join == innerJoin && source.on == nil {
		if _, _, ok := source.equality(v.where); ok {
			source.on, v.where = v.where, nil
		}
	}
	for _, proj := range v.p.selects {
		if proj.kind == projectAll {
			before := len(v.projections)
			for i, col := range columns {
				if proj.qualifier == "" || col.table == proj.qualifier {
					v.projections = append(v.projections, projection{expr: ordinal(i)})
					v.result.columns = append(v.result.columns, col.name)
				}
			}
			if len(v.projections) == before {
				return fmt.Errorf("%w: %s.*", ErrColumnNotFound, proj.qualifier)
			}
			continue
		}
		label := proj.label()
		proj.expr, err = columns.bind(proj.expr)
		if err != nil {
			return err
		}
		v.projections = append(v.projections, proj)
		v.result.columns = append(v.result.columns, label)
	}
	if v.p.grouped {
		return v.bindGrouping(columns)
	}
	for _, order := range v.p.order {
		slot, err := columns.resolve(order.column)
		if err != nil {
			return err
		}
		v.orderColumns = append(v.orderColumns, slot)
	}
	return nil
}

func (p projection) label() string {
	if p.alias != "" {
		return p.alias
	}
	if p.expr == nil {
		return "count(*)"
	}
	arg := "expression"
	if len(p.expr.code) == 1 && p.expr.code[0].op == pushColumn {
		arg = p.expr.code[0].name
	}
	if p.kind == projectExpression {
		return arg
	}
	function := [...]string{projectCount: "count", projectSum: "sum", projectAvg: "avg", projectMin: "min", projectMax: "max"}
	return function[p.kind] + "(" + arg + ")"
}
