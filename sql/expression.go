package sql

import (
	"bytes"
	"cmp"
	"database/sql/driver"
	"fmt"
	"math"
	"math/big"
)

func validateExpr(x *expression, s *schema, depth int) error {
	if x == nil {
		return nil
	}
	if depth > 128 {
		return fmt.Errorf("%w: expression tree exceeds 128 levels", ErrSyntax)
	}
	switch x.op {
	case "column":
		_, err := s.index(x.text)
		return err
	case "count", "star":
		return fmt.Errorf("%w: %s in expression", ErrUnsupported, x.op)
	}
	if err := validateExpr(x.left, s, depth+1); err != nil {
		return err
	}
	return validateExpr(x.right, s, depth+1)
}

type evaluation struct {
	schema    *schema
	row, args []driver.Value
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

func (e evaluation) eval(x *expression) (driver.Value, error) {
	switch x.op {
	case "literal":
		return x.value, nil
	case "param":
		return e.args[x.param], nil
	case "column":
		i, err := e.schema.index(x.text)
		if err != nil {
			return nil, err
		}
		return e.row[i], nil
	}
	a, err := e.eval(x.left)
	if err != nil {
		return nil, err
	}
	switch x.op {
	case "isnull":
		return a == nil, nil
	case "notnull":
		return a != nil, nil
	case "not":
		if a == nil {
			return nil, nil
		}
		b, err := truth(a)
		return !b, err
	case "unary+", "unary-":
		if a == nil {
			return nil, nil
		}
		switch v := a.(type) {
		case int64:
			if x.op == "unary+" {
				return v, nil
			}
			if v == math.MinInt64 {
				return nil, fmt.Errorf("%w: INTEGER overflow", ErrConstraint)
			}
			return -v, nil
		case float64:
			if x.op == "unary-" {
				return -v, nil
			}
			return v, nil
		default:
			return nil, fmt.Errorf("%w: expected numeric operand", ErrConstraint)
		}
	}
	b, err := e.eval(x.right)
	if err != nil {
		return nil, err
	}
	if x.op == "and" || x.op == "or" {
		av, err := truth(a)
		if err != nil {
			return nil, err
		}
		bv, err := truth(b)
		if err != nil {
			return nil, err
		}
		if x.op == "and" {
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
	switch x.op {
	case "+", "-", "*", "/":
		return arithmetic(x.op, a, b)
	}
	n, err := compare(a, b)
	if err != nil {
		return nil, err
	}
	switch x.op {
	case "=":
		return n == 0, nil
	case "!=", "<>":
		return n != 0, nil
	case "<":
		return n < 0, nil
	case "<=":
		return n <= 0, nil
	case ">":
		return n > 0, nil
	case ">=":
		return n >= 0, nil
	}
	return nil, fmt.Errorf("%w: operator %s", ErrUnsupported, x.op)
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

func arithmetic(op string, a, b driver.Value) (driver.Value, error) {
	fail := func(message string) (driver.Value, error) { return nil, fmt.Errorf("%w: %s", ErrConstraint, message) }
	ai, aInt := a.(int64)
	bi, bInt := b.(int64)
	if aInt && bInt {
		var n int64
		switch op {
		case "+":
			if bi > 0 && ai > math.MaxInt64-bi || bi < 0 && ai < math.MinInt64-bi {
				return fail("INTEGER overflow")
			}
			n = ai + bi
		case "-":
			if bi < 0 && ai > math.MaxInt64+bi || bi > 0 && ai < math.MinInt64+bi {
				return fail("INTEGER overflow")
			}
			n = ai - bi
		case "*":
			n = ai * bi
			if ai == -1 && bi == math.MinInt64 || ai != 0 && n/ai != bi {
				return fail("INTEGER overflow")
			}
		case "/":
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
	case "+":
		n = af + bf
	case "-":
		n = af - bf
	case "*":
		n = af * bf
	case "/":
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
