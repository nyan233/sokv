package sql

import (
	"bytes"
	"container/heap"
	"context"
	"fmt"
	"math"
	"slices"

	"github.com/nyan233/sokv"
)

type scanPlan struct {
	path             accessPath
	ordered, reverse bool
	early            bool
}

func (v *vm) selectScanPlan() scanPlan {
	base := v.accessPath()
	bounds := v.comparisonBounds()
	plan := scanPlan{path: base, early: v.where == nil || len(v.p.terms) > 0 && bounds != nil}
	if len(v.p.order) == 0 || base.empty || base.lookup != nil {
		plan.ordered = true
		return plan
	}
	if len(base.paths) > 0 {
		return plan // Preserve the existing deduplicated IN union path.
	}
	consider := func(path accessPath, columns []int) {
		// Without cardinality statistics, do not discard a more constrained
		// access path just to obtain order from an unrelated full index scan.
		if path.score < base.score || plan.ordered && path.score <= plan.path.score {
			return
		}
		reverse, ok := v.matchesOrder(columns, bounds)
		if ok {
			plan.path, plan.ordered, plan.reverse = path, true, reverse
		}
	}
	consider(primaryPath(bounds[v.schema.Primary]), []int{v.schema.Primary})
	for i := range v.schema.Indexes {
		index := &v.schema.Indexes[i]
		path := secondaryPath(index, bounds)
		path.index = index // No WHERE prefix means a full, ordered index scan.
		columns := append(slices.Clone(index.columns), v.schema.Primary)
		consider(path, columns)
	}
	return plan
}

// Indexes encode every component ascending. Equal WHERE components do not
// constrain traversal direction. The primary-key suffix orders duplicate and
// nullable unique-index entries; once a primary key is ordered, later ORDER BY
// components cannot affect the result. Unspecified ties follow traversal order.
func (v *vm) matchesOrder(columns []int, bounds map[int]columnBounds) (reverse, ok bool) {
	physical := make([]int, 0, len(columns))
	for _, col := range columns {
		if !bounds[col].equal.set && !slices.Contains(physical, col) {
			physical = append(physical, col)
		}
	}
	used := make(map[int]bool)
	position := 0
	for i, col := range v.orderColumns {
		if bounds[col].equal.set || used[col] {
			continue
		}
		if position >= len(physical) || physical[position] != col {
			return false, false
		}
		if position == 0 {
			reverse = v.p.order[i].desc
		} else if reverse != v.p.order[i].desc {
			return false, false
		}
		position++
		used[col] = true
		if col == v.schema.Primary {
			return reverse, true
		}
	}
	return reverse, true
}

// scan fuses scan/filter/order/slice only for a single, non-aggregate
// SELECT. DML, joins, groups and multi-lookup unions keep their existing path.
func (v *vm) scan() error {
	if !v.p.query || v.p.grouped {
		var err error
		v.rows, err = v.accessPath().read(v.ctx, v.table, v.schema)
		return err
	}
	plan := v.selectScanPlan()
	if len(plan.path.paths) > 0 {
		var err error
		v.rows, err = plan.path.read(v.ctx, v.table, v.schema)
		return err
	}
	v.scanComplete = true
	if plan.early && v.limit == 0 {
		return nil
	}
	pageSize := 128
	if plan.ordered && plan.early && v.limit >= 0 && v.offset < 128 && v.limit < 128-v.offset {
		pageSize = max(1, int(v.offset+v.limit))
	}
	selected := &topRows{vm: v}
	keep := int64(math.MaxInt64)
	if v.limit >= 0 && v.limit <= math.MaxInt64-v.offset {
		keep = v.offset + v.limit
	}
	if v.limit == 0 {
		keep = 0
	}
	var matched int64
	err := plan.path.walk(v.ctx, v.table, v.schema, plan.reverse, pageSize, func(row storedRow) (bool, error) {
		match, err := (evaluation{schema: v.schema, row: row.values, args: v.args}).matches(v.where)
		if err != nil || !match {
			return false, err
		}
		if plan.ordered {
			if matched >= v.offset && (v.limit < 0 || int64(len(v.rows)) < v.limit) {
				v.rows = append(v.rows, row)
			}
			if matched < math.MaxInt64 {
				matched++
			}
			return plan.early && v.limit >= 0 && int64(len(v.rows)) >= v.limit, nil
		}
		if v.limit < 0 {
			selected.rows = append(selected.rows, row)
		} else if keep > 0 {
			if int64(len(selected.rows)) < keep {
				heap.Push(selected, row)
			} else if selected.compare(row, selected.rows[0]) < 0 {
				selected.rows[0] = row
				heap.Fix(selected, 0)
			}
		}
		return false, selected.err
	})
	if err != nil || plan.ordered {
		return err
	}
	slices.SortFunc(selected.rows, selected.compare)
	if selected.err != nil {
		return selected.err
	}
	start := min(v.offset, int64(len(selected.rows)))
	v.rows = selected.rows[start:]
	return v.ctx.Err()
}

// A max-heap retains the best OFFSET+LIMIT rows, with primary-key order for
// equal sort keys as in the original stable sort over a primary-ordered scan.
type topRows struct {
	vm   *vm
	rows []storedRow
	err  error
}

func (h *topRows) compare(a, b storedRow) int {
	if h.err != nil {
		return 0
	}
	if h.err = h.vm.ctx.Err(); h.err != nil {
		return 0
	}
	for i, col := range h.vm.orderColumns {
		n, err := compare(a.values[col], b.values[col])
		if err != nil {
			h.err = err
			return 0
		}
		if h.vm.p.order[i].desc {
			n = -n
		}
		if n != 0 {
			return n
		}
	}
	return bytes.Compare(a.key, b.key)
}
func (h *topRows) Len() int           { return len(h.rows) }
func (h *topRows) Less(i, j int) bool { return h.compare(h.rows[i], h.rows[j]) > 0 }
func (h *topRows) Swap(i, j int)      { h.rows[i], h.rows[j] = h.rows[j], h.rows[i] }
func (h *topRows) Push(x any)         { h.rows = append(h.rows, x.(storedRow)) }
func (h *topRows) Pop() any {
	i := len(h.rows) - 1
	row := h.rows[i]
	h.rows[i] = storedRow{}
	h.rows = h.rows[:i]
	return row
}

func (p accessPath) walk(ctx context.Context, table *sokv.Bucket, s *schema, reverse bool, pageSize int, visit func(storedRow) (bool, error)) error {
	if p.empty || p.end != nil && bytes.Compare(p.start, p.end) >= 0 {
		return nil
	}
	if p.lookup != nil {
		rows, err := p.read(ctx, table, s)
		if err != nil {
			return err
		}
		for _, row := range rows {
			if _, err = visit(row); err != nil {
				return err
			}
		}
		return nil
	}
	bucket := table
	var index secondaryIndex
	var err error
	if p.index != nil {
		index, err = openIndex(table, *p.index)
		if err != nil {
			return err
		}
		bucket = index.bucket
	}
	start, end := p.start, p.end
	for {
		if err = ctx.Err(); err != nil {
			return err
		}
		var pairs []sokv.KeyValue
		var next []byte
		if reverse {
			pairs, next, err = bucket.ScanPageReverse(start, end, pageSize)
		} else {
			pairs, next, err = bucket.ScanPage(start, end, pageSize)
		}
		if err != nil {
			return err
		}
		for _, pair := range pairs {
			if err = ctx.Err(); err != nil {
				return err
			}
			var row storedRow
			if p.index == nil {
				row, err = decodeStoredRow(s, pair.Key, pair.Value)
			} else {
				row, err = readIndexRow(table, s, index, pair)
			}
			if err != nil {
				return err
			}
			stop, err := visit(row)
			if err != nil || stop {
				return err
			}
		}
		if next == nil {
			return nil
		}
		if reverse {
			end = next
		} else {
			start = next
		}
	}
}

func readIndexRow(table *sokv.Bucket, s *schema, index secondaryIndex, entry sokv.KeyValue) (storedRow, error) {
	if len(entry.Value) == 0 || len(entry.Value) > sokv.MaxKeySize {
		return storedRow{}, fmt.Errorf("%w: malformed SQL index %q row reference", sokv.ErrCorrupt, index.name)
	}
	data, found, err := table.Get(entry.Value)
	if err != nil {
		return storedRow{}, err
	}
	if !found {
		return storedRow{}, fmt.Errorf("%w: SQL index %q points to a missing row", sokv.ErrCorrupt, index.name)
	}
	row, err := decodeStoredRow(s, entry.Value, data)
	if err != nil {
		return storedRow{}, err
	}
	key, _, err := index.key(row.key, row.values)
	if err != nil || !bytes.Equal(key, entry.Key) {
		return storedRow{}, fmt.Errorf("%w: SQL index %q key mismatch", sokv.ErrCorrupt, index.name)
	}
	return row, nil
}
