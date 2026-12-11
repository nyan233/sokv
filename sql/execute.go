package sql

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"

	"github.com/nyan233/sokv"
)

func buildSchema(st *program, args []driver.Value) (*schema, error) {
	s := &schema{Version: sqlStorageVersion, Primary: -1}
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
		s.Columns[i].HasDefault = true
		s.Columns[i].Default = v
	}
	for _, definition := range st.indexes {
		index, err := bindIndex(s, definition)
		if err != nil {
			return nil, err
		}
		s.Indexes = append(s.Indexes, index)
	}
	return s, nil
}

func insertRows(ctx context.Context, tx *sokv.Transaction, table *sokv.Bucket, st *program, s *schema, args []driver.Value) (result, error) {
	var targets []int
	if len(st.columns) == 0 {
		for i := range s.Columns {
			targets = append(targets, i)
		}
	} else {
		seen := make(map[string]bool)
		for _, name := range st.columns {
			if seen[name] {
				return result{}, fmt.Errorf("%w: duplicate column %s", ErrConstraint, name)
			}
			seen[name] = true
			i, err := s.index(name)
			if err != nil {
				return result{}, err
			}
			targets = append(targets, i)
		}
	}
	defaults := make([]driver.Value, len(s.Columns))
	for i, c := range s.Columns {
		if c.HasDefault {
			defaults[i] = c.Default
		}
	}
	indexes, err := openIndexes(table, s)
	if err != nil {
		return result{}, err
	}
	counter, err := openSequence(tx, st.table, s)
	if err != nil {
		return result{}, err
	}
	for _, a := range st.upsert {
		if _, err := s.index(a.name); err != nil {
			return result{}, err
		}
		if err := validateExpr(a.expr, s); err != nil {
			return result{}, err
		}
	}
	seenAssignments := make(map[string]bool)
	for _, a := range st.upsert {
		if seenAssignments[a.name] {
			return result{}, fmt.Errorf("%w: duplicate assignment %s", ErrConstraint, a.name)
		}
		seenAssignments[a.name] = true
	}
	var out result
	for _, exprs := range st.values {
		if err := ctx.Err(); err != nil {
			return result{}, err
		}
		if len(exprs) != len(targets) && !(len(exprs) == 0 && len(st.columns) == 0) {
			return result{}, fmt.Errorf("%w: INSERT column/value count mismatch", ErrConstraint)
		}
		row := slices.Clone(defaults)
		for i, x := range exprs {
			if x == nil {
				continue // DEFAULT uses the initialized default value.
			}
			if err := validateExpr(x, &schema{}); err != nil {
				return result{}, err
			}
			v, err := (evaluation{args: args}).eval(x)
			if err != nil {
				return result{}, err
			}
			row[targets[i]] = v
		}
		generated := false
		if counter != nil {
			id, auto, err := counter.insert(row[s.Primary])
			if err != nil {
				return result{}, err
			}
			row[s.Primary] = id
			generated = auto
		}
		data, err := encodeRow(s, row)
		if err != nil {
			return result{}, err
		}
		key, err := rowKey(row[s.Primary])
		if err != nil {
			return result{}, err
		}
		if st.ignore || len(st.upsert) > 0 {
			previous, err := conflictingRow(table, s, indexes, key, row, st.ignore)
			if err != nil {
				return result{}, err
			}
			if previous.key != nil {
				if st.ignore {
					continue
				}
				updated, err := upsertRow(table, s, indexes, previous, row, st.upsert, args)
				if err != nil {
					return result{}, err
				}
				if counter != nil {
					id := updated[s.Primary].(int64)
					counter.value = max(counter.value, id)
					if out.insertID == 0 {
						out.insertID = id
					}
				}
				out.affected++
				continue
			}
		}
		// Reserve the primary key before changing any secondary index. This
		// also validates an absent key against the transaction's Begin snapshot.
		_, exists, err := table.GetForUpdate(key)
		if err != nil {
			return result{}, err
		}
		if exists {
			return result{}, fmt.Errorf("%w: duplicate primary key", ErrConstraint)
		}
		if err = changeIndexes(indexes, storedRow{}, storedRow{key, row}); err != nil {
			return result{}, err
		}
		if _, err = table.Put(key, data); err != nil {
			return result{}, err
		}
		out.affected++
		if generated && out.insertID == 0 {
			out.insertID = row[s.Primary].(int64)
		}
	}
	if err := counter.flush(); err != nil {
		return result{}, err
	}
	return out, nil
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
	table                 *sokv.Bucket
	from                  *boundSource
	rows                  []storedRow
	where                 *expression
	projections           []projection
	groupKeys             []*expression
	groupProjections      []projection
	targets, orderColumns []int
	limit, offset         int64
	affected, insertID    int64
	result                *queryResult
	scanComplete          bool // Single-table SELECT already filtered, ordered and sliced.
}

func execute(ctx context.Context, tx *sokv.Transaction, p *program, args []driver.Value, wantRows bool) (result, *queryResult, error) {
	if p.query != wantRows {
		return result{}, nil, unsupported("use Query for SELECT/EXPLAIN/SHOW and Exec for DDL/DML")
	}
	v := &vm{ctx: ctx, tx: tx, p: p, args: args, schema: &schema{}, where: p.where, limit: -1, result: &queryResult{}}
	for _, op := range p.code {
		if err := ctx.Err(); err != nil {
			return result{}, nil, err
		}
		var err error
		switch op {
		case opAlter:
			err = v.alterTable()
		case opShow:
			err = v.show()
		case opCreateTable:
			err = v.create()
		case opOpenRead, opOpenWrite:
			v.schema, v.table, err = loadTable(tx, p.table, op == opOpenWrite)
		case opOpenJoin:
			v.from, err = openSource(tx, p.from)
		case opBind:
			err = v.bind()
		case opScan:
			err = v.scan()
		case opJoin:
			v.rows, err = v.from.read(ctx, v.args)
		case opSingleton:
			v.rows = []storedRow{{}}
		case opFilter:
			if !v.scanComplete {
				err = v.filter()
			}
		case opSort:
			if !v.scanComplete {
				err = v.sort()
			}
		case opSlice:
			if v.scanComplete {
				continue
			}
			start := min(v.offset, int64(len(v.rows)))
			end := int64(len(v.rows))
			if v.limit >= 0 {
				end = start + min(v.limit, end-start)
			}
			v.rows = v.rows[start:end]
		case opGroup:
			err = v.group()
		case opProject:
			err = v.project()
		case opInsert:
			var inserted result
			inserted, err = insertRows(ctx, tx, v.table, p, v.schema, args)
			v.affected, v.insertID = inserted.affected, inserted.insertID
		case opUpdate:
			err = v.update()
		case opDelete:
			err = v.delete()
		case opDropTable:
			err = v.dropTable()
		case opCreateIndex:
			err = v.createIndex()
		case opDropIndex:
			err = v.dropIndex()
		case opExplain:
			v.explain()
		default:
			err = unsupported(fmt.Sprintf("invalid relational opcode %d", op))
		}
		if err != nil {
			return result{}, nil, err
		}
	}
	return result{affected: v.affected, insertID: v.insertID}, v.result, nil
}

func (v *vm) create() error {
	s, err := buildSchema(v.p, v.args)
	if err != nil {
		return err
	}
	existing, found, err := v.tx.GetForUpdate(catalogKey(v.p.table))
	if err != nil {
		return err
	}
	if found {
		if _, err := decodeSchema(existing); err != nil {
			return err
		}
		if v.p.conditional {
			return nil
		}
		return fmt.Errorf("%w: %s", ErrTableExists, v.p.table)
	}
	if existing, err := v.tx.Bucket(tableBucketName(v.p.table)); err != nil {
		return err
	} else if existing != nil {
		s.Bucket, err = newTableIdentity()
		if err != nil {
			return err
		}
	}
	data, err := encodeSchema(s)
	if err != nil {
		return err
	}
	bucketName := v.p.table
	if s.Bucket != "" {
		bucketName = s.Bucket
	}
	table, err := v.tx.CreateBucket(tableBucketName(bucketName))
	if err != nil {
		return err
	}
	for _, index := range s.Indexes {
		if _, err := table.CreateBucket(indexBucketName(index.name)); err != nil {
			return err
		}
	}
	if s.Columns[s.Primary].AutoIncrement {
		if err := createSequence(v.tx, v.p.table); err != nil {
			return err
		}
	}
	_, err = v.tx.Put(catalogKey(v.p.table), data)
	return err
}

func (v *vm) dropTable() error {
	s, table, err := loadTable(v.tx, v.p.table, true)
	if v.p.conditional && errors.Is(err, ErrTableNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := table.ProtectExclusive(); err != nil {
		return err
	}
	counter, err := openSequence(v.tx, v.p.table, s)
	if err != nil {
		return err
	}
	if counter != nil {
		if _, _, err := counter.bucket.Delete(counter.key); err != nil {
			return err
		}
	}
	bucketName := v.p.table
	if s.Bucket != "" {
		bucketName = s.Bucket
	}
	if err := v.tx.DeleteBucket(tableBucketName(bucketName)); err != nil {
		return err
	}
	_, _, err = v.tx.Delete(catalogKey(v.p.table))
	return err
}

func (v *vm) createIndex() error {
	if err := v.table.ProtectExclusive(); err != nil {
		return err
	}
	definition := v.p.indexes[0]
	if v.schema.findIndex(definition.name) >= 0 {
		if v.p.conditional {
			return nil
		}
		return fmt.Errorf("%w: %s", ErrIndexExists, definition.name)
	}
	index, err := bindIndex(v.schema, definition)
	if err != nil {
		return err
	}
	v.schema.Indexes = append(v.schema.Indexes, index)
	data, err := encodeSchema(v.schema)
	if err != nil {
		return err
	}
	bucket, err := v.table.CreateBucket(indexBucketName(index.name))
	if err != nil {
		return err
	}
	target := secondaryIndex{index, bucket}
	if err := walkTable(v.ctx, v.table, v.schema, func(row storedRow) error {
		key, distinct, err := index.key(row.key, row.values)
		if err != nil {
			return err
		}
		return target.add(key, row.key, distinct)
	}); err != nil {
		return err
	}

	_, err = v.tx.Put(catalogKey(v.p.table), data)
	return err
}

func (v *vm) dropIndex() error {
	if err := v.table.ProtectExclusive(); err != nil {
		return err
	}
	name := v.p.indexes[0].name
	ordinal := v.schema.findIndex(name)
	if ordinal < 0 {
		if v.p.conditional {
			return nil
		}
		return fmt.Errorf("%w: %s", ErrIndexNotFound, name)
	}
	v.schema.Indexes = slices.Delete(v.schema.Indexes, ordinal, ordinal+1)
	data, err := encodeSchema(v.schema)
	if err != nil {
		return err
	}
	if err := v.table.DeleteBucket(indexBucketName(name)); err != nil {
		return err
	}
	_, err = v.tx.Put(catalogKey(v.p.table), data)
	return err
}

func (v *vm) bind() error {
	if v.p.query {
		if err := v.bindSelect(); err != nil {
			return err
		}
		return v.bindLimit()
	}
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
	return nil
}

func (v *vm) bindLimit() error {
	for i, x := range []*expression{v.p.limit, v.p.offset} {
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
	if v.where == nil {
		return nil
	}
	filtered := v.rows[:0]
	for _, row := range v.rows {
		if err := v.ctx.Err(); err != nil {
			return err
		}
		match, err := (evaluation{schema: v.schema, row: row.values, args: v.args}).matches(v.where)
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
		if v.p.grouped {
			v.result.rows = append(v.result.rows, row.values[:len(v.projections)])
			continue
		}
		values := make([]driver.Value, len(v.projections))
		for i, p := range v.projections {
			value, err := (evaluation{schema: v.schema, row: row.values, args: v.args}).eval(p.expr)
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
	indexes, err := openIndexes(v.table, v.schema)
	if err != nil {
		return err
	}
	var counter *sequence
	if len(v.rows) > 0 && slices.Contains(v.targets, v.schema.Primary) {
		counter, err = openSequence(v.tx, v.p.table, v.schema)
		if err != nil {
			return err
		}
	}
	for _, row := range v.rows {
		if err := v.ctx.Err(); err != nil {
			return err
		}
		// WHERE has already selected this row from our Begin snapshot. Lock
		// and validate it before evaluating assignments or changing indexes,
		// so an already-conflicting row does not create index work to undo.
		if _, _, err := v.table.GetForUpdate(row.key); err != nil {
			return err
		}
		updated := slices.Clone(row.values)
		for i, a := range v.p.set {
			value, err := (evaluation{schema: v.schema, row: row.values, args: v.args}).eval(a.expr)
			if err != nil {
				return err
			}
			updated[v.targets[i]] = value
		}
		data, err := encodeRow(v.schema, updated)
		if err != nil {
			return err
		}
		if counter != nil {
			counter.value = max(counter.value, updated[v.schema.Primary].(int64))
		}
		key, err := rowKey(updated[v.schema.Primary])
		if err != nil {
			return err
		}
		if !bytes.Equal(key, row.key) {
			_, exists, err := v.table.GetForUpdate(key)
			if err != nil {
				return err
			}
			if exists {
				return fmt.Errorf("%w: duplicate primary key", ErrConstraint)
			}
			if _, _, err = v.table.Delete(row.key); err != nil {
				return err
			}
		}
		if err = changeIndexes(indexes, row, storedRow{key, updated}); err != nil {
			return err
		}
		if _, err = v.table.Put(key, data); err != nil {
			return err
		}
		v.affected++
	}
	return counter.flush()
}

func (v *vm) delete() error {
	indexes, err := openIndexes(v.table, v.schema)
	if err != nil {
		return err
	}
	for _, row := range v.rows {
		if err := v.ctx.Err(); err != nil {
			return err
		}
		if _, _, err := v.table.GetForUpdate(row.key); err != nil {
			return err
		}
		if err := changeIndexes(indexes, row, storedRow{}); err != nil {
			return err
		}
		if _, _, err := v.table.Delete(row.key); err != nil {
			return err
		}
		v.affected++
	}
	return nil
}
