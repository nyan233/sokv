package sql

import (
	"bytes"
	"context"
	"database/sql/driver"
	"slices"
	"time"

	"github.com/nyan233/sokv"
)

type filterTerm struct {
	column   string
	op       scalarOpcode
	constant []scalarInstruction
	choices  [][]scalarInstruction
}

// Only narrow the candidate set if every WHERE term is a simple comparison
// or a NULL test. The scalar VM evaluates both sides of AND, so narrowing an
// expression with potentially failing arithmetic would hide errors.
func indexTerms(terms []filterTerm, code []scalarInstruction) ([]filterTerm, bool) {
	op := code[len(code)-1].op
	if op == scalarIn || op == scalarNotIn {
		end := len(code) - 1
		choices := make([][]scalarInstruction, code[end].slot)
		for i := len(choices) - 1; i >= 0; i-- {
			start := operandStart(code[:end])
			part := code[start:end]
			if len(part) < 1 || len(part) > 2 || part[0].op > pushParameter || len(part) == 2 && part[1].op != scalarPositive && part[1].op != scalarNegative {
				return nil, false
			}
			choices[i], end = part, start
		}
		if end != 1 || code[0].op != pushColumn {
			return nil, false
		}
		return append(terms, filterTerm{column: code[0].name, op: op, choices: choices}), true
	}
	if len(code) == 2 && code[0].op == pushColumn && (op == scalarIsNull || op == scalarIsNotNull) {
		return append(terms, filterTerm{column: code[0].name, op: op}), true
	}
	if op != scalarAnd && (op < scalarEqual || op > scalarGreaterEqual) {
		return nil, false
	}
	operands := code[:len(code)-1]
	split := operandStart(operands)
	left, right := operands[:split], operands[split:]
	if op == scalarAnd {
		terms, ok := indexTerms(terms, left)
		if !ok {
			return nil, false
		}
		return indexTerms(terms, right)
	}
	if len(right) == 1 && right[0].op == pushColumn {
		left, right = right, left
		switch op {
		case scalarLess:
			op = scalarGreater
		case scalarLessEqual:
			op = scalarGreaterEqual
		case scalarGreater:
			op = scalarLess
		case scalarGreaterEqual:
			op = scalarLessEqual
		}
	}
	if len(left) != 1 || left[0].op != pushColumn || len(right) > 2 || right[0].op > pushParameter {
		return nil, false
	}
	if len(right) == 2 && right[1].op != scalarPositive && right[1].op != scalarNegative {
		return nil, false
	}
	return append(terms, filterTerm{column: left[0].name, op: op, constant: right}), true
}

// A postfix operand ends at the last instruction and is complete when its
// literals, parameters and columns satisfy the pending operator arguments.
func operandStart(code []scalarInstruction) int {
	needed := 1
	for i := len(code) - 1; i >= 0; i-- {
		switch {
		case code[i].op <= pushColumn:
			needed--
		case code[i].op == scalarIn || code[i].op == scalarNotIn:
			needed += code[i].slot
		case code[i].op >= scalarAnd:
			needed++
		}
		if needed == 0 {
			return i
		}
	}
	panic("unbalanced SQL expression bytecode")
}

type comparisonBound struct {
	value     driver.Value
	inclusive bool
	set       bool
}

type columnBounds struct {
	equal, lower, upper comparisonBound
}

func valueKind(v driver.Value) string {
	switch v.(type) {
	case int64:
		return "INTEGER"
	case float64:
		return "REAL"
	case string:
		return "TEXT"
	case []byte:
		return "BLOB"
	case bool:
		return "BOOLEAN"
	case time.Time:
		return "TIMESTAMP"
	}
	return ""
}

func (v *vm) comparisonBounds() map[int]columnBounds {
	bounds := make(map[int]columnBounds)
	for _, term := range v.p.terms {
		ordinal, err := v.schema.index(term.column)
		if err != nil {
			return nil // Bind has already checked the column.
		}
		bound := bounds[ordinal]
		switch term.op {
		case scalarIsNull:
			bound.equal = comparisonBound{set: true}
		case scalarIn, scalarNotIn:
			kind := v.schema.Columns[ordinal].Kind
			for _, code := range term.choices {
				value, err := (evaluation{args: v.args}).eval(&expression{code: code, stack: 1})
				if err != nil {
					return nil
				}
				if value == nil {
					continue
				}
				if _, ok := indexComparisonValue(kind, value); !ok && !(numericKind(kind) && numericKind(valueKind(value))) {
					return nil
				}
			}
			continue
		case scalarIsNotNull:
			continue
		default:
			x := expression{code: term.constant, stack: 1}
			value, err := (evaluation{args: v.args}).eval(&x)
			if err != nil {
				return nil
			}
			if value == nil {
				continue
			}
			kind := v.schema.Columns[ordinal].Kind
			converted, compatible := indexComparisonValue(kind, value)
			if !compatible {
				got := valueKind(value)
				if got == "INTEGER" && kind == "REAL" || got == "REAL" && kind == "INTEGER" {
					// The VM compares mixed numbers exactly. Encoding the
					// bound as the column's type could round across a key.
					continue
				}
				return nil
			}
			value = converted
			switch term.op {
			case scalarEqual:
				bound.equal = comparisonBound{value: value, inclusive: true, set: true}
			case scalarGreater, scalarGreaterEqual:
				bound.lower = tighterBound(bound.lower, value, term.op == scalarGreaterEqual, 1)
			case scalarLess, scalarLessEqual:
				bound.upper = tighterBound(bound.upper, value, term.op == scalarLessEqual, -1)
			}
		}
		bounds[ordinal] = bound
	}
	return bounds
}

func tighterBound(old comparisonBound, value driver.Value, inclusive bool, direction int) comparisonBound {
	if old.set {
		order, _ := compare(value, old.value) // Bounds for one column have one physical type.
		if order*direction < 0 || order == 0 && (inclusive || !old.inclusive) {
			return old
		}
	}
	return comparisonBound{value: value, inclusive: inclusive, set: true}
}

type accessPath struct {
	index      *indexSchema
	start, end []byte
	lookup     []byte
	score      int
	empty      bool
	paths      []accessPath
}

func (v *vm) accessPath() accessPath {
	if len(v.p.terms) == 0 {
		return accessPath{}
	}
	bounds := v.comparisonBounds()
	if bounds == nil {
		return accessPath{}
	}
	for _, term := range v.p.terms {
		if term.op != scalarIn {
			continue
		}
		ordinal, err := v.schema.index(term.column)
		if err != nil {
			continue
		}
		paths := make([]accessPath, 0, len(term.choices))
		usable := true
		for _, code := range term.choices {
			value, err := (evaluation{args: v.args}).eval(&expression{code: code, stack: 1})
			if err != nil {
				usable = false
				break
			}
			if value == nil {
				continue
			}
			converted, ok := indexComparisonValue(v.schema.Columns[ordinal].Kind, value)
			if !ok {
				usable = false
				break
			}
			value = converted
			b := make(map[int]columnBounds, len(bounds)+1)
			for k, v := range bounds {
				b[k] = v
			}
			bound := b[ordinal]
			bound.equal = comparisonBound{value: value, set: true, inclusive: true}
			b[ordinal] = bound
			path := primaryPath(b[v.schema.Primary])
			if path.lookup == nil && !path.empty {
				for i := range v.schema.Indexes {
					if next := secondaryPath(&v.schema.Indexes[i], b); next.score > path.score {
						path = next
					}
				}
			}
			if !path.empty && path.lookup == nil && path.score == 0 {
				usable = false
				break
			}
			paths = append(paths, path)
		}
		if usable {
			if len(paths) == 0 {
				return accessPath{empty: true}
			}
			return accessPath{paths: paths}
		}
	}
	primary := primaryPath(bounds[v.schema.Primary])
	if primary.lookup != nil || primary.empty {
		return primary
	}
	best := primary
	for i := range v.schema.Indexes {
		if path := secondaryPath(&v.schema.Indexes[i], bounds); path.score > best.score {
			best = path
		}
	}
	return best
}

func primaryPath(bounds columnBounds) accessPath {
	if bounds.equal.set {
		if bounds.equal.value == nil {
			return accessPath{empty: true}
		}
		key, err := rowKey(bounds.equal.value)
		if err == nil {
			return accessPath{lookup: key}
		}
		return accessPath{empty: true}
	}
	if !bounds.lower.set && !bounds.upper.set {
		return accessPath{}
	}
	path := accessPath{score: 1}
	if bounds.lower.set {
		key, err := rowKey(bounds.lower.value)
		if err != nil {
			return accessPath{}
		}
		path.start = key
		if !bounds.lower.inclusive {
			path.start = afterRowKey(key)
		}
	}
	if bounds.upper.set {
		key, err := rowKey(bounds.upper.value)
		if err != nil {
			return accessPath{}
		}
		path.end = key
		if bounds.upper.inclusive {
			path.end = afterRowKey(key)
		}
	}
	return path
}

func secondaryPath(index *indexSchema, bounds map[int]columnBounds) accessPath {
	var prefix []byte
	var count int
	uniqueLookup := index.unique
	for _, ordinal := range index.columns {
		bound := bounds[ordinal]
		if bound.equal.set {
			next, ok := indexBound(prefix, bound.equal.value)
			if !ok {
				break
			}
			prefix = next
			count++
			uniqueLookup = uniqueLookup && bound.equal.value != nil
			continue
		}
		if bound.lower.set || bound.upper.set {
			if path, ok := secondaryRange(index, prefix, bound, 2*count+1); ok {
				return path
			}
		}
		break
	}
	if count == 0 {
		return accessPath{}
	}
	if uniqueLookup && count == len(index.columns) {
		return accessPath{index: index, lookup: prefix, score: 2*count + 1}
	}
	return accessPath{index: index, start: prefix, end: prefixEnd(prefix), score: 2 * count}
}

func secondaryRange(index *indexSchema, prefix []byte, bound columnBounds, score int) (accessPath, bool) {
	if len(prefix) >= sokv.MaxKeySize {
		return accessPath{}, false
	}
	path := accessPath{index: index, start: append(bytes.Clone(prefix), 1), end: prefixEnd(prefix), score: score}
	if bound.lower.set {
		key, ok := indexBound(prefix, bound.lower.value)
		if !ok {
			return accessPath{}, false
		}
		path.start = key
		if !bound.lower.inclusive {
			path.start = prefixEnd(key)
		}
	}
	if bound.upper.set {
		key, ok := indexBound(prefix, bound.upper.value)
		if !ok {
			return accessPath{}, false
		}
		path.end = key
		if bound.upper.inclusive {
			path.end = prefixEnd(key)
		}
	}
	return path, true
}

func indexBound(prefix []byte, value driver.Value) ([]byte, bool) {
	switch v := value.(type) {
	case string:
		if len(v) >= sokv.MaxKeySize-len(prefix) {
			return nil, false
		}
	case []byte:
		if len(v) >= sokv.MaxKeySize-len(prefix) {
			return nil, false
		}
	}
	key := appendIndexValue(bytes.Clone(prefix), value)
	return key, len(key) <= sokv.MaxKeySize
}

func prefixEnd(prefix []byte) []byte {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] < 255 {
			end := bytes.Clone(prefix[:i+1])
			end[i]++
			return end
		}
	}
	return nil
}

func afterRowKey(key []byte) []byte {
	if len(key) < sokv.MaxKeySize {
		return append(key, 0)
	}
	return prefixEnd(key)
}

func (p accessPath) read(ctx context.Context, table *sokv.Bucket, s *schema) ([]storedRow, error) {
	if len(p.paths) > 0 {
		var rows []storedRow
		seen := make(map[string]bool)
		for _, path := range p.paths {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			found, err := path.read(ctx, table, s)
			if err != nil {
				return nil, err
			}
			for _, row := range found {
				if !seen[string(row.key)] {
					seen[string(row.key)] = true
					rows = append(rows, row)
				}
			}
		}
		slices.SortFunc(rows, func(a, b storedRow) int { return bytes.Compare(a.key, b.key) })
		return rows, nil
	}
	if p.empty || p.end != nil && bytes.Compare(p.start, p.end) >= 0 {
		return nil, nil
	}
	if p.index == nil {
		if p.lookup == nil {
			return scanTable(ctx, table, s, p.start, p.end)
		}
		data, found, err := table.Get(p.lookup)
		if err != nil || !found {
			return nil, err
		}
		row, err := decodeStoredRow(s, p.lookup, data)
		if err != nil {
			return nil, err
		}
		return []storedRow{row}, nil
	}
	index, err := openIndex(table, *p.index)
	if err != nil {
		return nil, err
	}
	var entries []sokv.KeyValue
	if p.lookup != nil {
		key, found, err := index.bucket.Get(p.lookup)
		if err != nil || !found {
			return nil, err
		}
		entries = []sokv.KeyValue{{Key: p.lookup, Value: key}}
	} else {
		entries, err = index.bucket.Scan(p.start, p.end)
		if err != nil {
			return nil, err
		}
	}
	rows := make([]storedRow, 0, len(entries))
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		row, err := readIndexRow(table, s, index, entry)
		if err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	// Keep stable ORDER BY ties and the order in which mutations are applied
	// consistent with a primary-bucket scan.
	slices.SortFunc(rows, func(a, b storedRow) int { return bytes.Compare(a.key, b.key) })
	return rows, nil
}

func (v *vm) explain() {
	access := "constant"
	var name driver.Value
	if v.from != nil {
		access = "nested loop join"
		if _, _, ok := v.from.equality(v.from.on); ok {
			access = "hash join"
		}
	} else if v.table != nil {
		path := v.accessPath()
		plan := v.selectScanPlan()
		if !v.p.grouped && len(path.paths) == 0 {
			path = plan.path
		}
		switch {
		case len(path.paths) > 0:
			access, name = "primary multi lookup", "PRIMARY"
			if index := path.paths[0].index; index != nil {
				access, name = "index multi lookup", index.name
			}
		case path.empty:
			access = "empty"
		case path.index != nil:
			name = path.index.name
			access = "index range"
			if path.lookup != nil {
				access = "index lookup"
			}
		case path.lookup != nil:
			access, name = "primary lookup", "PRIMARY"
		case path.score != 0:
			access, name = "primary range", "PRIMARY"
		default:
			access = "table scan"
		}
		if !v.p.grouped && len(path.paths) == 0 && !path.empty && path.lookup == nil {
			if len(v.p.order) > 0 && plan.ordered {
				access, name = "primary ordered scan", "PRIMARY"
				if plan.reverse {
					access = "primary reverse scan"
				}
				if path.index != nil {
					access, name = "index ordered scan", path.index.name
					if plan.reverse {
						access = "index reverse scan"
					}
				}
			}
			if v.limit >= 0 {
				if plan.ordered && plan.early {
					access += " + limit"
				} else if !plan.ordered {
					access += " + top-n"
				}
			}
		}
	}
	v.result.columns = []string{"access", "index"}
	v.result.rows = [][]driver.Value{{access, name}}
}

// Time literals compare as UTC instants. DATE uses the same ordered encoding;
// do not truncate bounds, which would change inequalities against midday.
func indexComparisonValue(kind string, value driver.Value) (driver.Value, bool) {
	if kind == "TIMESTAMP" || kind == "DATE" {
		t, err := normalizeTime(value, false)
		return t, err == nil
	}
	return value, valueKind(value) == kind
}
