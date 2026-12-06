// Package sokvgorm adapts sokv/sql to GORM. The caller owns the underlying KV
// database. Nested transactions/savepoints, foreign keys and CHECK are unsupported.
package sokvgorm

import (
	stdsql "database/sql"
	"fmt"
	"strings"

	"github.com/nyan233/sokv"
	sokvsql "github.com/nyan233/sokv/sql"
	"gorm.io/gorm"
	"gorm.io/gorm/callbacks"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
	"gorm.io/gorm/migrator"
	"gorm.io/gorm/schema"
)

type Dialector struct{ Conn *stdsql.DB }

// New borrows an existing database/sql pool, including its connection limits.
func New(conn *stdsql.DB) gorm.Dialector { return Dialector{Conn: conn} }

// Open creates a SQL pool borrowing kv. Close the pool returned by gorm.DB.DB()
// before closing kv; closing that pool does not close the KV database.
func Open(kv *sokv.DB) gorm.Dialector { return New(stdsql.OpenDB(sokvsql.NewConnector(kv))) }
func (Dialector) Name() string        { return "sokv" }
func (d Dialector) Initialize(db *gorm.DB) error {
	if d.Conn == nil {
		return fmt.Errorf("sokv/gorm: nil SQL pool")
	}
	db.ConnPool = d.Conn
	config := &callbacks.Config{CreateClauses: []string{"INSERT", "VALUES", "ON CONFLICT"}, UpdateClauses: []string{"UPDATE", "SET", "WHERE"}, DeleteClauses: []string{"DELETE", "FROM", "WHERE"}}
	callbacks.RegisterDefaultCallbacks(db, config)
	db.ClauseBuilders["VALUES"] = func(c clause.Clause, b clause.Builder) {
		values, ok := c.Expression.(clause.Values)
		if !ok {
			c.Build(b)
			return
		}
		if len(values.Columns) > 0 {
			c.Build(b)
			return
		}
		b.WriteString("() VALUES ")
		for i := range max(1, len(values.Values)) {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString("()")
		}
	}
	db.ClauseBuilders["INSERT"] = func(c clause.Clause, b clause.Builder) {
		insert, ok := c.Expression.(clause.Insert)
		if !ok {
			c.Build(b)
			return
		}
		if stmt, ok := b.(*gorm.Statement); ok {
			if conflict, ok := stmt.Clauses["ON CONFLICT"].Expression.(clause.OnConflict); ok && conflict.DoNothing {
				insert.Modifier = "IGNORE"
			}
		}
		c.Expression = insert
		c.Build(b)
	}
	db.ClauseBuilders["ON CONFLICT"] = buildConflict
	return db.Callback().Create().Replace("gorm:create", createCallback(config))
}

func buildConflict(c clause.Clause, b clause.Builder) {
	on, ok := c.Expression.(clause.OnConflict)
	if !ok {
		b.AddError(fmt.Errorf("%w: conflict clause", sokvsql.ErrUnsupported))
		return
	}
	if len(on.Where.Exprs) > 0 || len(on.TargetWhere.Exprs) > 0 || on.OnConstraint != "" {
		b.AddError(fmt.Errorf("%w: conditional/named UPSERT targets", sokvsql.ErrUnsupported))
		return
	}
	if on.DoNothing {
		return
	}
	// Like MySQL's Dialector, Columns does not restrict the conflict target:
	// ON DUPLICATE KEY UPDATE handles any primary/unique key conflict.
	if len(on.DoUpdates) == 0 {
		b.AddError(fmt.Errorf("%w: UPSERT without assignments", sokvsql.ErrUnsupported))
		return
	}
	b.WriteString("ON DUPLICATE KEY UPDATE ")
	for i, a := range on.DoUpdates {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteQuoted(a.Column)
		b.WriteByte('=')
		if col, ok := a.Value.(clause.Column); ok && col.Table == "excluded" {
			b.WriteString("VALUES(")
			b.WriteQuoted(clause.Column{Name: col.Name})
			b.WriteByte(')')
		} else {
			b.AddVar(b, a.Value)
		}
	}
}

func (d Dialector) Migrator(db *gorm.DB) gorm.Migrator {
	return Migrator{Migrator: migrator.Migrator{Config: migrator.Config{DB: db, Dialector: d, CreateIndexAfterCreateTable: true}}}
}
func (Dialector) DataTypeOf(f *schema.Field) string {
	var kind string
	switch f.DataType {
	case schema.Bool:
		kind = "BOOLEAN"
	case schema.Int, schema.Uint:
		kind = "INTEGER"
	case schema.Float:
		kind = "REAL"
	case schema.String:
		kind = "TEXT"
	case schema.Bytes:
		kind = "BLOB"
	case schema.Time:
		kind = "TIMESTAMP"
	default:
		kind = strings.ToUpper(string(f.DataType))
		switch kind {
		case "INT", "BIGINT":
			kind = "INTEGER"
		case "FLOAT", "DOUBLE":
			kind = "REAL"
		case "DATETIME":
			kind = "TIMESTAMP"
		case "BOOL":
			kind = "BOOLEAN"
		}
	}
	if f.AutoIncrement {
		kind += " AUTO_INCREMENT"
	}
	return kind
}
func (Dialector) DefaultValueOf(*schema.Field) clause.Expression      { return clause.Expr{SQL: "DEFAULT"} }
func (Dialector) BindVarTo(w clause.Writer, _ *gorm.Statement, _ any) { w.WriteByte('?') }
func (Dialector) QuoteTo(w clause.Writer, s string) {
	for i, part := range strings.Split(s, ".") {
		if i > 0 {
			w.WriteByte('.')
		}
		if part == "*" {
			w.WriteByte('*')
			continue
		}
		w.WriteByte('"')
		w.WriteString(strings.ReplaceAll(part, `"`, `""`))
		w.WriteByte('"')
	}
}
func (Dialector) Explain(query string, vars ...any) string {
	return logger.ExplainSQL(query, nil, "'", vars...)
}

var _ gorm.Dialector = Dialector{}
