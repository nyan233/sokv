package sql

import (
	"database/sql/driver"
	"fmt"
	"math"
	"reflect"
)

func (v *vm) bindGrouping(columns queryColumns) error {
	keyColumns := make(map[int]bool)
	for _, key := range v.p.group {
		x, err := columns.bind(key)
		if err != nil {
			return err
		}
		if len(x.code) == 1 && x.code[0].op == pushOrdinal {
			keyColumns[x.code[0].slot] = true
		}
		v.groupKeys = append(v.groupKeys, x)
	}
	v.groupProjections = v.projections
	for _, order := range v.p.order {
		slot, err := v.bindGroupOrder(columns, order)
		if err != nil {
			return err
		}
		v.orderColumns = append(v.orderColumns, slot)
	}
	for _, proj := range v.groupProjections {
		if proj.kind == projectExpression && !groupedExpression(proj.expr, v.groupKeys, keyColumns) {
			return fmt.Errorf("%w: expression must use GROUP BY columns or an aggregate", ErrConstraint)
		}
	}
	return nil
}

func (v *vm) bindGroupOrder(columns queryColumns, order ordering) (int, error) {
	if order.aggregate != nil {
		proj := *order.aggregate
		x, err := columns.bind(proj.expr)
		if err != nil {
			return 0, err
		}
		proj.expr = x
		slot := len(v.groupProjections)
		v.groupProjections = append(v.groupProjections, proj)
		return slot, nil
	}
	if order.column.table == "" {
		slot := -1
		for i, proj := range v.projections {
			if proj.alias == order.column.name {
				if slot >= 0 {
					return 0, fmt.Errorf("%w: ambiguous ORDER BY alias %s", ErrConstraint, proj.alias)
				}
				slot = i
			}
		}
		if slot >= 0 {
			return slot, nil
		}
	}
	column, err := columns.resolve(order.column)
	if err != nil {
		return 0, err
	}
	slot := len(v.groupProjections)
	v.groupProjections = append(v.groupProjections, projection{expr: ordinal(column)})
	return slot, nil
}

func groupedExpression(x *expression, keys []*expression, columns map[int]bool) bool {
	for _, key := range keys {
		if reflect.DeepEqual(x.code, key.code) {
			return true
		}
	}
	for _, in := range x.code {
		if in.op == pushOrdinal && !columns[in.slot] {
			return false
		}
	}
	return true
}

type groupState struct {
	row    []driver.Value
	values []aggregateState
}

type aggregateState struct {
	value driver.Value
	count int64
}

func (v *vm) group() error {
	var groups []groupState
	if len(v.groupKeys) == 0 {
		// Global aggregation has one group even when WHERE finds no rows.
		groups = append(groups, groupState{values: make([]aggregateState, len(v.groupProjections))})
	}
	indices := make(map[string]int)
	var key []byte
	for _, row := range v.rows {
		if err := v.ctx.Err(); err != nil {
			return err
		}
		eval := evaluation{row: row.values, args: v.args}
		slot := 0
		if len(v.groupKeys) > 0 {
			key = key[:0]
			for _, part := range v.groupKeys {
				value, err := eval.eval(part)
				if err != nil {
					return err
				}
				key = appendEqualityKey(key, value)
			}
			var found bool
			slot, found = indices[string(key)]
			if !found {
				slot = len(groups)
				indices[string(key)] = slot
				groups = append(groups, groupState{row: row.values, values: make([]aggregateState, len(v.groupProjections))})
			}
		}
		for i, proj := range v.groupProjections {
			if proj.kind == projectExpression {
				continue
			}
			state := &groups[slot].values[i]
			if proj.expr == nil { // COUNT(*)
				state.count++
				continue
			}
			value, err := eval.eval(proj.expr)
			if err != nil {
				return err
			}
			if value != nil {
				if err := state.add(proj.kind, value); err != nil {
					return err
				}
			}
		}
	}
	v.rows = make([]storedRow, 0, len(groups))
	for _, group := range groups {
		if err := v.ctx.Err(); err != nil {
			return err
		}
		eval := evaluation{row: group.row, args: v.args}
		values := make([]driver.Value, len(v.groupProjections))
		for i, proj := range v.groupProjections {
			state := group.values[i]
			switch proj.kind {
			case projectExpression:
				value, err := eval.eval(proj.expr)
				if err != nil {
					return err
				}
				values[i] = value
			case projectCount:
				values[i] = state.count
			default:
				values[i] = state.value
			}
		}
		v.rows = append(v.rows, storedRow{values: values})
	}
	return nil
}

func (a *aggregateState) add(kind projectionKind, value driver.Value) error {
	a.count++
	switch kind {
	case projectCount:
	case projectSum, projectAvg:
		number, ok := numeric(value)
		if !ok {
			return fmt.Errorf("%w: SUM and AVG require numeric values", ErrConstraint)
		}
		if kind == projectAvg {
			mean, initialized := a.value.(float64)
			if !initialized {
				a.value = number
				return nil
			}
			fraction := 1 / float64(a.count)
			// Avoid overflowing a running sum or subtracting opposite
			// extremes, even when the resulting mean is finite.
			if math.Signbit(mean) == math.Signbit(number) {
				a.value = mean + (number-mean)*fraction
			} else {
				a.value = mean*(1-fraction) + number*fraction
			}
			return nil
		}
		if a.value == nil {
			a.value = value
			return nil
		}
		var err error
		a.value, err = arithmetic(scalarAdd, a.value, value)
		return err
	case projectMin, projectMax:
		if a.value == nil {
			a.value = value
			return nil
		}
		order, err := compare(value, a.value)
		if err != nil {
			return err
		}
		if kind == projectMin && order < 0 || kind == projectMax && order > 0 {
			a.value = value
		}
	}
	return nil
}
