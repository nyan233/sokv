package sql

import (
	"crypto/rand"
	"database/sql/driver"
	"encoding/hex"
	"fmt"
	"math"
	"slices"
	"strconv"
)

func newTableIdentity() (string, error) {
	var bytes [16]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", err
	}
	return "_sql_" + hex.EncodeToString(bytes[:]), nil
}

func (v *vm) alterTable() error {
	// The program is immutable and may belong to a prepared statement.
	copy := *v.p
	v.p = &copy
	for _, a := range v.p.alter {
		var err error
		v.schema, v.table, err = loadTable(v.tx, v.p.table, true)
		if err != nil {
			return err
		}
		if err = v.table.ProtectExclusive(); err != nil {
			return err
		}
		if a.kind == alterRenameTable {
			if err = v.renameTable(a.newName); err != nil {
				return err
			}
			v.p.table = a.newName
			continue
		}
		if a.kind == alterRenameIndex {
			ordinal := v.schema.findIndex(a.name)
			if ordinal < 0 {
				return fmt.Errorf("%w: %s", ErrIndexNotFound, a.name)
			}
			if a.name == a.newName {
				continue
			}
			index := v.schema.Indexes[ordinal]
			definition := indexDefinition{name: a.newName, unique: index.unique}
			for _, i := range index.columns {
				definition.columns = append(definition.columns, v.schema.Columns[i].Name)
			}
			v.p.indexes = []indexDefinition{definition}
			v.p.conditional = false
			if err = v.createIndex(); err != nil {
				return err
			}
			v.p.indexes = []indexDefinition{{name: a.name}}
			if err = v.dropIndex(); err != nil {
				return err
			}
			continue
		}
		if a.kind == alterAddIndex || a.kind == alterDropIndex {
			v.p.indexes = []indexDefinition{a.index}
			v.p.conditional = a.conditional
			if a.kind == alterAddIndex {
				err = v.createIndex()
			} else {
				err = v.dropIndex()
			}
			if err != nil {
				return err
			}
			continue
		}
		if err = v.alterColumn(a); err != nil {
			return err
		}
	}
	return nil
}

func (v *vm) renameTable(target string) error {
	if target == v.p.table {
		return nil
	}
	if _, found, err := v.tx.GetForUpdate(catalogKey(target)); err != nil {
		return err
	} else if found {
		return fmt.Errorf("%w: %s", ErrTableExists, target)
	}
	s := cloneSchema(v.schema)
	if s.Bucket == "" {
		s.Bucket = v.p.table
	}
	counter, err := openSequence(v.tx, v.p.table, s)
	if err != nil {
		return err
	}
	if counter != nil {
		data, found, err := counter.bucket.GetForUpdate(counter.key)
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("%w: missing sequence", ErrConstraint)
		}
		if _, err = counter.bucket.Put([]byte(target), data); err != nil {
			return err
		}
		if _, _, err = counter.bucket.Delete(counter.key); err != nil {
			return err
		}
	}
	data, err := encodeSchema(s)
	if err != nil {
		return err
	}
	if _, err = v.tx.Put(catalogKey(target), data); err != nil {
		return err
	}
	_, _, err = v.tx.Delete(catalogKey(v.p.table))
	return err
}

func definitionColumn(d definition, args []driver.Value) (column, error) {
	c := d.column
	if d.def != nil {
		if err := validateExpr(d.def, &schema{}); err != nil {
			return c, err
		}
		value, err := (evaluation{args: args}).eval(d.def)
		if err != nil {
			return c, err
		}
		c.Default, err = normalize(c, value)
		if err != nil {
			return c, err
		}
		c.HasDefault = true
	}
	return c, nil
}

func (v *vm) alterColumn(a alteration) error {
	old := v.schema
	s := cloneSchema(old)
	s.layout()
	i, findErr := s.index(a.name)
	if a.kind == alterAdd {
		if findErr == nil {
			if a.conditional {
				return nil
			}
			return fmt.Errorf("%w: column %s already exists", ErrConstraint, a.name)
		}
	} else if findErr != nil {
		if a.conditional {
			return nil
		}
		return findErr
	}
	rewrite, check := false, false
	switch a.kind {
	case alterAdd:
		c, err := definitionColumn(a.definition, v.args)
		if err != nil {
			return err
		}
		if c.AutoIncrement {
			return unsupported("adding an auto increment column")
		}
		i = len(s.Columns)
		s.Columns = append(s.Columns, c)
		s.Slots = append(s.Slots, len(s.Physical))
		s.Physical = append(s.Physical, column{Kind: c.Kind, Default: c.Default})
		check = c.NotNull && c.Default == nil
	case alterDrop:
		if i == s.Primary {
			return unsupported("dropping the primary key column")
		}
		for _, index := range s.Indexes {
			if slices.Contains(index.columns, i) {
				return fmt.Errorf("%w: drop index %s before column %s", ErrConstraint, index.name, a.name)
			}
		}
		s.Columns = slices.Delete(s.Columns, i, i+1)
		s.Slots = slices.Delete(s.Slots, i, i+1)
		if s.Primary > i {
			s.Primary--
		}
		for j := range s.Indexes {
			for k, ordinal := range s.Indexes[j].columns {
				if ordinal > i {
					s.Indexes[j].columns[k]--
				}
			}
		}
	case alterRename:
		if j, err := s.index(a.newName); err == nil && j != i {
			return fmt.Errorf("%w: duplicate column %s", ErrConstraint, a.newName)
		}
		s.Columns[i].Name = a.newName
	case alterDefault:
		c := s.Columns[i]
		c.HasDefault = false
		c.Default = nil
		d := a.definition
		d.column = c
		var err error
		s.Columns[i], err = definitionColumn(d, v.args)
		if err != nil {
			return err
		}
	case alterModify:
		c, err := definitionColumn(a.definition, v.args)
		if err != nil {
			return err
		}
		if j, err := s.index(c.Name); err == nil && j != i {
			return fmt.Errorf("%w: duplicate column %s", ErrConstraint, c.Name)
		}
		if c.AutoIncrement != s.Columns[i].AutoIncrement {
			return unsupported("changing AUTO_INCREMENT")
		}
		if i == s.Primary {
			if c.Kind != s.Columns[i].Kind {
				return unsupported("changing primary key type")
			}
			c.NotNull = true
		}
		rewrite = c.Kind != s.Columns[i].Kind
		check = c.NotNull && !s.Columns[i].NotNull
		s.Columns[i] = c
		if rewrite {
			s.Slots[i] = len(s.Physical)
			s.Physical = append(s.Physical, column{Kind: c.Kind, Default: c.Default})
		}
	}
	if err := validateSchema(s); err != nil {
		return err
	}
	if rewrite || check {
		err := walkTable(v.ctx, v.table, old, func(row storedRow) error {
			values := slices.Clone(row.values)
			if a.kind == alterAdd {
				values = append(values, s.Columns[i].Default)
			}
			var err error
			values[i], err = convertColumn(s.Columns[i], values[i])
			if err != nil {
				return err
			}
			if rewrite {
				data, err := encodeRow(s, values)
				if err != nil {
					return err
				}
				_, err = v.table.Put(row.key, data)
				return err
			}
			return nil
		})
		if err != nil {
			return err
		}
		if rewrite {
			// Rebuild only indexes whose key encoding changed, in the same tx.
			for _, index := range s.Indexes {
				if !slices.Contains(index.columns, i) {
					continue
				}
				if err = v.table.DeleteBucket(indexBucketName(index.name)); err != nil {
					return err
				}
				bucket, err := v.table.CreateBucket(indexBucketName(index.name))
				if err != nil {
					return err
				}
				target := secondaryIndex{index, bucket}
				if err = walkTable(v.ctx, v.table, s, func(row storedRow) error {
					key, distinct, err := index.key(row.key, row.values)
					if err != nil {
						return err
					}
					return target.add(key, row.key, distinct)
				}); err != nil {
					return err
				}
			}
		}
	}

	if (a.kind == alterAdd || a.kind == alterModify) && (a.first || a.after != "") {
		dest := 0
		if a.after != "" {
			j, err := s.index(a.after)
			if err != nil {
				return err
			}
			if j == i {
				return fmt.Errorf("%w: column AFTER itself", ErrConstraint)
			}
			dest = j + 1
			if j > i {
				dest--
			}
		}
		order := make([]int, len(s.Columns))
		for j := range order {
			order[j] = j
		}
		order = slices.Delete(order, i, i+1)
		order = slices.Insert(order, dest, i)
		columns, slots := slices.Clone(s.Columns), slices.Clone(s.Slots)
		for j, k := range order {
			s.Columns[j], s.Slots[j] = columns[k], slots[k]
		}
		s.Primary = slices.Index(order, s.Primary)
		for j := range s.Indexes {
			for k, ordinal := range s.Indexes[j].columns {
				s.Indexes[j].columns[k] = slices.Index(order, ordinal)
			}
		}
	}
	data, err := encodeSchema(s)
	if err != nil {
		return err
	}
	_, err = v.tx.Put(catalogKey(v.p.table), data)
	return err
}

// Conversion is explicit and rejects truncation rather than silently changing
// values. Timestamp normalization and INTEGER -> REAL follow normal assignment.
func convertColumn(c column, value driver.Value) (driver.Value, error) {
	if normalized, err := normalize(c, value); err == nil {
		return normalized, nil
	}
	var next driver.Value
	switch c.Kind {
	case "TEXT":
		switch v := value.(type) {
		case int64:
			next = strconv.FormatInt(v, 10)
		case float64:
			next = strconv.FormatFloat(v, 'g', -1, 64)
		case bool:
			next = strconv.FormatBool(v)
		}
	case "INTEGER":
		switch v := value.(type) {
		case string:
			n, err := strconv.ParseInt(v, 10, 64)
			if err == nil {
				next = n
			}
		case float64:
			if v >= -0x1p63 && v < 0x1p63 && math.Trunc(v) == v {
				next = int64(v)
			}
		}
	case "REAL":
		if v, ok := value.(string); ok {
			n, err := strconv.ParseFloat(v, 64)
			if err == nil {
				next = n
			}
		}
	}
	if next == nil {
		return nil, fmt.Errorf("%w: cannot convert %T to %s", ErrConstraint, value, c.Kind)
	}
	return normalize(c, next)
}
