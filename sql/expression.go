package sql

import (
	"bytes"
	"cmp"
	"database/sql/driver"
	"fmt"
	"math"
	"math/big"
	"time"
)

func validateExpr(x *expression, s *schema) error {
	if x == nil {
		return nil
	}
	for _, in := range x.code {
		if in.op == pushColumn || in.op == pushInserted {
			if _, err := s.index(in.name); err != nil {
				return err
			}
		}
	}
	return nil
}

type evaluation struct {
	schema    *schema
	row, args []driver.Value
	inserted  []driver.Value
}

func truth(v driver.Value) (bool, error) {
	if v == nil {
		return false, nil
	}
	b, ok := v.(bool)
	if !ok {
		return false, fmt.Errorf("%w: expected BOOLEAN, got %T", ErrConstraint, v)
	}
	return b, nil
}

func (e evaluation) matches(x *expression) (bool, error) {
	if x == nil {
		return true, nil
	}
	v, err := e.eval(x)
	if err != nil {
		return false, err
	}
	return truth(v)
}

// eval runs scalar bytecode, with no AST traversal or operator string dispatch.
func (e evaluation) eval(x *expression) (driver.Value, error) {
	stack := make([]driver.Value, 0, x.stack)
	for _, in := range x.code {
		switch in.op {
		case pushLiteral:
			stack = append(stack, in.value)
		case pushParameter:
			stack = append(stack, e.args[in.slot])
		case pushOrdinal:
			stack = append(stack, e.row[in.slot])
		case pushInserted:
			i, err := e.schema.index(in.name)
			if err != nil {
				return nil, err
			}
			stack = append(stack, e.inserted[i])
		case pushColumn:
			i, err := e.schema.index(in.name)
			if err != nil {
				return nil, err
			}
			stack = append(stack, e.row[i])
		case scalarIn, scalarNotIn:
			start := len(stack) - in.slot - 1
			value, err := membership(stack[start], stack[start+1:])
			if err != nil {
				return nil, err
			}
			if in.op == scalarNotIn && value != nil {
				value = !value.(bool)
			}
			stack = append(stack[:start], value)
		default:
			top := len(stack) - 1
			var v driver.Value
			var err error
			if in.op <= scalarNegative {
				v, err = unary(in.op, stack[top])
			} else {
				v, err = evalBinary(in.op, stack[top-1], stack[top])
				stack = stack[:top]
				top--
			}
			if err != nil {
				return nil, err
			}
			stack[top] = v
		}
	}
	return stack[0], nil
}

func unary(op scalarOpcode, a driver.Value) (driver.Value, error) {
	switch op {
	case scalarIsNull:
		return a == nil, nil
	case scalarIsNotNull:
		return a != nil, nil
	}
	if a == nil {
		return nil, nil
	}
	if op == scalarNot {
		b, err := truth(a)
		return !b, err
	}
	switch v := a.(type) {
	case int64:
		if op == scalarPositive {
			return v, nil
		}
		if v == math.MinInt64 {
			return nil, fmt.Errorf("%w: INTEGER overflow", ErrConstraint)
		}
		return -v, nil
	case float64:
		if op == scalarNegative {
			return -v, nil
		}
		return v, nil
	default:
		return nil, fmt.Errorf("%w: expected numeric operand", ErrConstraint)
	}
}

func evalBinary(op scalarOpcode, a, b driver.Value) (driver.Value, error) {
	if op == scalarAnd || op == scalarOr {
		av, err := truth(a)
		if err != nil {
			return nil, err
		}
		bv, err := truth(b)
		if err != nil {
			return nil, err
		}
		if op == scalarAnd {
			if a != nil && !av || b != nil && !bv {
				return false, nil
			}
			if a == nil || b == nil {
				return nil, nil
			}
			return true, nil
		}
		if av || bv {
			return true, nil
		}
		if a == nil || b == nil {
			return nil, nil
		}
		return false, nil
	}
	if a == nil || b == nil {
		return nil, nil
	}
	switch op {
	case scalarAdd, scalarSubtract, scalarMultiply, scalarDivide:
		return arithmetic(op, a, b)
	}
	n, err := compare(a, b)
	if err != nil {
		return nil, err
	}
	switch op {
	case scalarEqual:
		return n == 0, nil
	case scalarNotEqual:
		return n != 0, nil
	case scalarLess:
		return n < 0, nil
	case scalarLessEqual:
		return n <= 0, nil
	case scalarGreater:
		return n > 0, nil
	case scalarGreaterEqual:
		return n >= 0, nil
	}
	return nil, fmt.Errorf("%w: invalid scalar opcode %d", ErrUnsupported, op)
}

func numeric(v driver.Value) (float64, bool) {
	switch n := v.(type) {
	case int64:
		return float64(n), true
	case float64:
		return n, true
	}
	return 0, false
}

// Components are self-delimiting and type-tagged for grouping and joins.
// Integral REAL values share a key with the equal INTEGER value.
func appendEqualityKey(key []byte, value driver.Value) []byte {
	if n, ok := value.(float64); ok && n >= -0x1p63 && n < 0x1p63 && n == math.Trunc(n) {
		value = int64(n)
	}
	switch value.(type) {
	case nil:
		return append(key, 0)
	case int64:
		key = append(key, 1)
	case float64:
		key = append(key, 2)
	case string:
		key = append(key, 3)
	case []byte:
		key = append(key, 4)
	case bool:
		key = append(key, 5)
	case time.Time:
		key = append(key, 6)
	}
	return appendIndexValue(key, value)
}

// Mixed numeric comparisons use exact rationals so integers above 2^53 are not
// rounded into equality with their neighbouring INTEGER or REAL values.
func compare(a, b driver.Value) (int, error) {
	if a == nil {
		if b == nil {
			return 0, nil
		}
		return -1, nil
	}
	if b == nil {
		return 1, nil
	}
	if _, ok := a.(time.Time); ok {
		if text, ok := b.(string); ok {
			parsed, err := normalizeTime(text, false)
			if err != nil {
				return 0, err
			}
			b = parsed
		}
	}
	if _, ok := b.(time.Time); ok {
		if text, ok := a.(string); ok {
			parsed, err := normalizeTime(text, false)
			if err != nil {
				return 0, err
			}
			a = parsed
		}
	}
	switch av := a.(type) {
	case int64:
		if bv, ok := b.(int64); ok {
			return cmp.Compare(av, bv), nil
		}
	case float64:
		if bv, ok := b.(float64); ok {
			return cmp.Compare(av, bv), nil
		}
	case string:
		if bv, ok := b.(string); ok {
			return cmp.Compare(av, bv), nil
		}
	case []byte:
		if bv, ok := b.([]byte); ok {
			return bytes.Compare(av, bv), nil
		}
	case time.Time:
		if bv, ok := b.(time.Time); ok {
			return av.Compare(bv), nil
		}
	case bool:
		if bv, ok := b.(bool); ok {
			if av == bv {
				return 0, nil
			}
			if av {
				return 1, nil
			}
			return -1, nil
		}
	}
	_, an := numeric(a)
	_, bn := numeric(b)
	if an && bn {
		toRat := func(v driver.Value) *big.Rat {
			if n, ok := v.(int64); ok {
				return new(big.Rat).SetInt64(n)
			}
			return new(big.Rat).SetFloat64(v.(float64))
		}
		return toRat(a).Cmp(toRat(b)), nil
	}
	return 0, fmt.Errorf("%w: cannot compare %T and %T", ErrConstraint, a, b)
}

func arithmetic(op scalarOpcode, a, b driver.Value) (driver.Value, error) {
	fail := func(message string) (driver.Value, error) { return nil, fmt.Errorf("%w: %s", ErrConstraint, message) }
	ai, aInt := a.(int64)
	bi, bInt := b.(int64)
	if aInt && bInt {
		var n int64
		switch op {
		case scalarAdd:
			if bi > 0 && ai > math.MaxInt64-bi || bi < 0 && ai < math.MinInt64-bi {
				return fail("INTEGER overflow")
			}
			n = ai + bi
		case scalarSubtract:
			if bi < 0 && ai > math.MaxInt64+bi || bi > 0 && ai < math.MinInt64+bi {
				return fail("INTEGER overflow")
			}
			n = ai - bi
		case scalarMultiply:
			n = ai * bi
			if ai == -1 && bi == math.MinInt64 || ai != 0 && n/ai != bi {
				return fail("INTEGER overflow")
			}
		case scalarDivide:
			if bi == 0 {
				return fail("division by zero")
			}
			if ai == math.MinInt64 && bi == -1 {
				return fail("INTEGER overflow")
			}
			n = ai / bi
		}
		return n, nil
	}
	af, ok := numeric(a)
	bf, okB := numeric(b)
	if !ok || !okB {
		return fail("arithmetic requires numeric operands")
	}
	var n float64
	switch op {
	case scalarAdd:
		n = af + bf
	case scalarSubtract:
		n = af - bf
	case scalarMultiply:
		n = af * bf
	case scalarDivide:
		if bf == 0 {
			return fail("division by zero")
		}
		n = af / bf
	}
	if math.IsNaN(n) || math.IsInf(n, 0) {
		return fail("REAL overflow")
	}
	return n, nil
}

// membership implements SQL three-valued IN semantics, including NULL members.
func membership(value driver.Value, items []driver.Value) (driver.Value, error) {
	unknown := false
	for _, item := range items {
		if value == nil || item == nil {
			unknown = true
			continue
		}
		order, err := compare(value, item)
		if err != nil {
			return nil, err
		}
		if order == 0 {
			return true, nil
		}
	}
	if unknown {
		return nil, nil
	}
	return false, nil
}
