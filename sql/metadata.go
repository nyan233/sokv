package sql

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/tidb/pkg/parser/ast"
)

// Queryer is implemented by *database/sql.DB and *database/sql.Tx. Metadata
// reads share the caller's transaction and therefore its schema snapshot.
type Queryer interface {
	QueryContext(context.Context, string, ...any) (*stdsql.Rows, error)
}
type ColumnInfo struct {
	Name, DataType                                  string
	Nullable, PrimaryKey, AutoIncrement, HasDefault bool
	Default                                         any
}
type IndexInfo struct {
	Name               string
	Columns            []string
	Unique, PrimaryKey bool
}
type TableInfo struct {
	Name    string
	Columns []ColumnInfo
	Indexes []IndexInfo
}

func quoteName(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// TableNames returns SQL tables visible in the caller's snapshot.
func TableNames(ctx context.Context, q Queryer) ([]string, error) {
	rows, err := q.QueryContext(ctx, "SHOW TABLES")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err = rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

// DescribeTable returns logical columns and indexes, hiding row layout details.
func DescribeTable(ctx context.Context, q Queryer, table string) (TableInfo, error) {
	if db, ok := q.(*stdsql.DB); ok {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{ReadOnly: true})
		if err != nil {
			return TableInfo{}, err
		}
		defer tx.Rollback()
		info, err := DescribeTable(ctx, tx, table)
		if err != nil {
			return info, err
		}
		return info, tx.Commit()
	}
	info := TableInfo{Name: table}
	if !validName(table) {
		return info, fmt.Errorf("%w: invalid table name", ErrSyntax)
	}
	rows, err := q.QueryContext(ctx, "SHOW COLUMNS FROM "+quoteName(table))
	if err != nil {
		return info, err
	}
	for rows.Next() {
		var c ColumnInfo
		if err = rows.Scan(&c.Name, &c.DataType, &c.Nullable, &c.PrimaryKey, &c.AutoIncrement, &c.HasDefault, &c.Default); err != nil {
			_ = rows.Close()
			return info, err
		}
		info.Columns = append(info.Columns, c)
	}
	err = rows.Err()
	closeErr := rows.Close()
	if err != nil {
		return info, err
	}
	if closeErr != nil {
		return info, closeErr
	}
	rows, err = q.QueryContext(ctx, "SHOW INDEX FROM "+quoteName(table))
	if err != nil {
		return info, err
	}
	defer rows.Close()
	for rows.Next() {
		var name, col string
		var unique, primary bool
		var ordinal int64
		if err = rows.Scan(&name, &unique, &primary, &ordinal, &col); err != nil {
			return info, err
		}
		if ordinal == 1 {
			info.Indexes = append(info.Indexes, IndexInfo{Name: name, Unique: unique, PrimaryKey: primary})
		}
		i := len(info.Indexes) - 1
		if i < 0 {
			return info, fmt.Errorf("%w: malformed index metadata", ErrStorageFormat)
		}
		info.Indexes[i].Columns = append(info.Indexes[i].Columns, col)
	}
	return info, rows.Err()
}

type showKind uint8

const (
	showTables showKind = iota
	showColumns
	showIndexes
	showCreate
)

func (c *compiler) showStatement(n *ast.ShowStmt, p *program) error {
	if n.DBName != "" || n.Pattern != nil || n.Where != nil || n.Full || n.Extended || n.Column != nil || n.Limit != nil {
		return unsupported("SHOW modifiers or filters")
	}
	switch n.Tp {
	case ast.ShowTables:
		p.show = showTables
	case ast.ShowColumns:
		p.show = showColumns
	case ast.ShowIndex:
		p.show = showIndexes
	case ast.ShowCreateTable:
		p.show = showCreate
	default:
		return unsupported("SHOW statement")
	}
	if p.show != showTables {
		var err error
		p.table, err = tableName(n.Table)
		if err != nil {
			return err
		}
	}
	p.query = true
	p.code = []opcode{opShow}
	return nil
}

func (v *vm) show() error {
	if v.p.show == showTables {
		prefix := []byte(namespace + "m/")
		pairs, err := v.tx.Scan(prefix, prefixEnd(prefix))
		if err != nil {
			return err
		}
		v.result.columns = []string{"Table"}
		for _, pair := range pairs {
			if err := v.ctx.Err(); err != nil {
				return err
			}
			if _, err := decodeSchema(pair.Value); err != nil {
				return err
			}
			v.result.rows = append(v.result.rows, []driver.Value{string(pair.Key[len(prefix):])})
		}
		return nil
	}
	s, _, err := loadTable(v.tx, v.p.table, false)
	if err != nil {
		return err
	}
	switch v.p.show {
	case showColumns:
		v.result.columns = []string{"Name", "Type", "Nullable", "PrimaryKey", "AutoIncrement", "HasDefault", "Default"}
		for i, c := range s.Columns {
			v.result.rows = append(v.result.rows, []driver.Value{c.Name, c.Kind, !c.NotNull, i == s.Primary, c.AutoIncrement, c.HasDefault, c.Default})
		}
	case showIndexes:
		v.result.columns = []string{"Name", "Unique", "PrimaryKey", "Ordinal", "Column"}
		v.result.rows = append(v.result.rows, []driver.Value{"PRIMARY", true, true, int64(1), s.Columns[s.Primary].Name})
		for _, index := range s.Indexes {
			for i, ordinal := range index.columns {
				v.result.rows = append(v.result.rows, []driver.Value{index.name, index.unique, false, int64(i + 1), s.Columns[ordinal].Name})
			}
		}
	case showCreate:
		v.result.columns = []string{"Table", "Create Table"}
		v.result.rows = [][]driver.Value{{v.p.table, createTableSQL(v.p.table, s)}}
	}
	return nil
}

func sqlLiteral(value any) string {
	switch v := value.(type) {
	case nil:
		return "NULL"
	case string:
		return "'" + strings.ReplaceAll(v, "'", "''") + "'"
	case []byte:
		return fmt.Sprintf("X'%x'", v)
	case bool:
		if v {
			return "TRUE"
		}
		return "FALSE"
	case int64:
		return strconv.FormatInt(v, 10)
	case float64:
		return strconv.FormatFloat(v, 'e', -1, 64)
	case time.Time:
		return "'" + v.Format(time.RFC3339Nano) + "'"
	}
	panic("unrecognized normalized SQL value")
}

func createTableSQL(name string, s *schema) string {
	parts := make([]string, 0, len(s.Columns)+len(s.Indexes))
	for i, c := range s.Columns {
		part := quoteName(c.Name) + " " + c.Kind
		if i == s.Primary {
			part += " PRIMARY KEY"
		} else if c.NotNull {
			part += " NOT NULL"
		}
		if c.AutoIncrement {
			part += " AUTO_INCREMENT"
		}
		if c.HasDefault {
			part += " DEFAULT " + sqlLiteral(c.Default)
		}
		parts = append(parts, part)
	}
	for _, index := range s.Indexes {
		part := "INDEX "
		if index.unique {
			part = "UNIQUE INDEX "
		}
		cols := make([]string, len(index.columns))
		for i, ordinal := range index.columns {
			cols[i] = quoteName(s.Columns[ordinal].Name)
		}
		parts = append(parts, part+quoteName(index.name)+" ("+strings.Join(cols, ", ")+")")
	}
	return "CREATE TABLE " + quoteName(name) + " (" + strings.Join(parts, ", ") + ")"
}
