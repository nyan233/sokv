package sokvgorm

import (
	stdsql "database/sql"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	sokvsql "github.com/nyan233/sokv/sql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/migrator"
	"gorm.io/gorm/schema"
)

type Migrator struct{ migrator.Migrator }

func (m Migrator) CurrentDatabase() string { return "sokv" }
func (m Migrator) GetTables() ([]string, error) {
	return sokvsql.TableNames(m.DB.Statement.Context, m.DB.Statement.ConnPool)
}
func (m Migrator) describe(value any) (sokvsql.TableInfo, error) {
	var info sokvsql.TableInfo
	err := m.RunWithValue(value, func(stmt *gorm.Statement) error {
		var err error
		info, err = sokvsql.DescribeTable(m.DB.Statement.Context, m.DB.Statement.ConnPool, stmt.Table)
		return err
	})
	return info, err
}
func (m Migrator) HasTable(value any) bool {
	var found bool
	err := m.RunWithValue(value, func(stmt *gorm.Statement) error {
		tables, err := m.GetTables()
		found = slices.Contains(tables, stmt.Table)
		return err
	})
	if err != nil {
		m.DB.AddError(err)
	}
	return found
}
func (m Migrator) HasColumn(value any, name string) bool {
	found := false
	err := m.RunWithValue(value, func(stmt *gorm.Statement) error {
		if stmt.Schema != nil {
			if f := stmt.Schema.LookUpField(name); f != nil {
				name = f.DBName
			}
		}
		info, err := m.describe(value)
		if err != nil {
			return err
		}
		for _, c := range info.Columns {
			found = found || c.Name == name
		}
		return nil
	})
	if err != nil {
		m.DB.AddError(err)
	}
	return found
}
func (m Migrator) HasIndex(value any, name string) bool {
	info, err := m.describe(value)
	if err != nil {
		m.DB.AddError(err)
		return false
	}
	return slices.ContainsFunc(info.Indexes, func(i sokvsql.IndexInfo) bool { return i.Name == name })
}
func (m Migrator) GetIndexes(value any) ([]gorm.Index, error) {
	info, err := m.describe(value)
	if err != nil {
		return nil, err
	}
	out := make([]gorm.Index, 0, len(info.Indexes))
	for _, i := range info.Indexes {
		out = append(out, migrator.Index{TableName: info.Name, NameValue: i.Name, ColumnList: i.Columns, PrimaryKeyValue: stdsql.NullBool{Bool: i.PrimaryKey, Valid: true}, UniqueValue: stdsql.NullBool{Bool: i.Unique, Valid: true}})
	}
	return out, nil
}

func (m Migrator) ColumnTypes(value any) ([]gorm.ColumnType, error) {
	info, err := m.describe(value)
	if err != nil {
		return nil, err
	}
	out := make([]gorm.ColumnType, 0, len(info.Columns))
	for _, c := range info.Columns {
		uniqueName := m.DB.NamingStrategy.UniqueName(info.Name, c.Name)
		unique := slices.ContainsFunc(info.Indexes, func(i sokvsql.IndexInfo) bool {
			return i.Unique && i.Name == uniqueName && len(i.Columns) == 1 && i.Columns[0] == c.Name
		})
		var scan reflect.Type
		switch c.DataType {
		case "INTEGER":
			scan = reflect.TypeFor[int64]()
		case "REAL":
			scan = reflect.TypeFor[float64]()
		case "BOOLEAN":
			scan = reflect.TypeFor[bool]()
		case "TEXT":
			scan = reflect.TypeFor[string]()
		case "BLOB":
			scan = reflect.TypeFor[[]byte]()
		case "TIMESTAMP", "DATE":
			scan = reflect.TypeFor[time.Time]()
		}
		def := fmt.Sprint(c.Default)
		if c.Default == nil {
			def = "NULL"
		}
		if t, ok := c.Default.(time.Time); ok {
			def = t.Format(time.RFC3339Nano)
		}
		out = append(out, migrator.ColumnType{NameValue: stdsql.NullString{String: c.Name, Valid: true}, DataTypeValue: stdsql.NullString{String: c.DataType, Valid: true}, ColumnTypeValue: stdsql.NullString{String: c.DataType, Valid: true}, PrimaryKeyValue: stdsql.NullBool{Bool: c.PrimaryKey, Valid: true}, AutoIncrementValue: stdsql.NullBool{Bool: c.AutoIncrement, Valid: true}, NullableValue: stdsql.NullBool{Bool: c.Nullable, Valid: true}, UniqueValue: stdsql.NullBool{Bool: unique, Valid: true}, DefaultValueValue: stdsql.NullString{String: def, Valid: c.HasDefault}, ScanTypeValue: scan})
	}
	return out, nil
}

// AutoMigrate never treats failed metadata reads as an absent table. It adds
// missing columns/indexes and changes supported type/default/null constraints;
// like GORM, it does not infer destructive renames or drop extra columns.
func (m Migrator) AutoMigrate(values ...any) error {
	for _, value := range m.ReorderModels(values, true) {
		if err := m.RunWithValue(value, func(stmt *gorm.Statement) error {
			if stmt.Schema == nil {
				return fmt.Errorf("sokv/gorm: migration requires a model")
			}
			if len(stmt.Schema.PrimaryFields) != 1 {
				return fmt.Errorf("%w: one primary key required", sokvsql.ErrConstraint)
			}
			if len(stmt.Schema.ParseCheckConstraints()) > 0 {
				return fmt.Errorf("%w: CHECK constraints", sokvsql.ErrUnsupported)
			}
			if !m.DB.DisableForeignKeyConstraintWhenMigrating && !m.DB.IgnoreRelationshipsWhenMigrating {
				for _, r := range stmt.Schema.Relationships.Relations {
					if !r.Field.IgnoreMigration {
						if c := r.ParseConstraint(); c != nil && c.Schema == stmt.Schema {
							return fmt.Errorf("%w: foreign keys; use DisableForeignKeyConstraintWhenMigrating for application-managed associations", sokvsql.ErrUnsupported)
						}
					}
				}
			}
			tables, err := m.GetTables()
			if err != nil {
				return err
			}
			if !slices.Contains(tables, stmt.Table) {
				return m.CreateTable(value)
			}
			columns, err := m.ColumnTypes(value)
			if err != nil {
				return err
			}
			for _, name := range stmt.Schema.DBNames {
				f := stmt.Schema.FieldsByDBName[name]
				if f.IgnoreMigration {
					continue
				}
				i := slices.IndexFunc(columns, func(c gorm.ColumnType) bool { return c.Name() == name })
				if i < 0 {
					err = m.AddColumn(value, name)
				} else {
					err = m.MigrateColumn(value, f, columns[i])
				}
				if err != nil {
					return err
				}
			}
			info, err := m.describe(value)
			if err != nil {
				return err
			}
			for _, index := range stmt.Schema.ParseIndexes() {
				if !slices.ContainsFunc(info.Indexes, func(i sokvsql.IndexInfo) bool { return i.Name == index.Name }) {
					if err = m.CreateIndex(value, index.Name); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func (m Migrator) AlterColumn(value any, name string) error {
	return m.RunWithValue(value, func(stmt *gorm.Statement) error {
		if stmt.Schema == nil {
			return fmt.Errorf("sokv/gorm: ALTER requires a model")
		}
		f := stmt.Schema.LookUpField(name)
		if f == nil {
			return fmt.Errorf("%w: %s", sokvsql.ErrColumnNotFound, name)
		}
		return m.DB.Exec("ALTER TABLE ? MODIFY COLUMN ? ?", m.CurrentTable(stmt), clause.Column{Name: f.DBName}, m.FullDataTypeOf(f)).Error
	})
}

func (m Migrator) MigrateColumn(value any, f *schema.Field, c gorm.ColumnType) error {
	if f.IgnoreMigration {
		return nil
	}
	kind := strings.Fields(strings.ToUpper(m.DataTypeOf(f)))[0]
	pk, _ := c.PrimaryKey()
	auto, _ := c.AutoIncrement()
	nullable, _ := c.Nullable()
	if pk != f.PrimaryKey || auto != f.AutoIncrement {
		return fmt.Errorf("%w: changing primary key or AUTO_INCREMENT", sokvsql.ErrUnsupported)
	}
	def, hasDefault := c.DefaultValue()
	wantDefault := f.HasDefaultValue && !f.AutoIncrement && f.DefaultValue != "(-)"
	want := f.DefaultValue
	if f.DefaultValueInterface != nil {
		want = fmt.Sprint(f.DefaultValueInterface)
		if value, ok := f.DefaultValueInterface.(time.Time); ok {
			want = value.UTC().Format(time.RFC3339Nano)
		}
	}
	change := kind != strings.ToUpper(c.DatabaseTypeName()) || nullable == (f.NotNull || f.PrimaryKey)
	if !f.PrimaryKey {
		change = change || hasDefault != wantDefault || hasDefault && def != want
	}
	if change {
		if err := m.AlterColumn(value, f.DBName); err != nil {
			return err
		}
	}
	return m.MigrateColumnUnique(value, f, c)
}

func (m Migrator) CreateConstraint(value any, name string) error {
	return m.RunWithValue(value, func(stmt *gorm.Statement) error {
		if stmt.Schema != nil {
			for _, u := range stmt.Schema.ParseUniqueConstraints() {
				if u.Name == name || u.Field.Name == name {
					return m.DB.Exec("CREATE UNIQUE INDEX ? ON ? (?)", clause.Column{Name: u.Name}, m.CurrentTable(stmt), clause.Column{Name: u.Field.DBName}).Error
				}
			}
		}
		return fmt.Errorf("%w: constraint %s", sokvsql.ErrUnsupported, name)
	})
}
func (m Migrator) HasConstraint(value any, name string) bool   { return m.HasIndex(value, name) }
func (m Migrator) DropConstraint(value any, name string) error { return m.DropIndex(value, name) }
func (m Migrator) RenameIndex(value any, oldName, newName string) error {
	return m.RunWithValue(value, func(stmt *gorm.Statement) error {
		return m.DB.Exec("ALTER TABLE ? RENAME INDEX ? TO ?", m.CurrentTable(stmt), clause.Column{Name: oldName}, clause.Column{Name: newName}).Error
	})
}

type tableType struct{ name string }

func (t tableType) Schema() string        { return "sokv" }
func (t tableType) Name() string          { return t.name }
func (tableType) Type() string            { return "BASE TABLE" }
func (tableType) Comment() (string, bool) { return "", false }
func (m Migrator) TableType(value any) (gorm.TableType, error) {
	info, err := m.describe(value)
	if err != nil {
		return nil, err
	}
	return tableType{name: info.Name}, nil
}

var _ gorm.Migrator = Migrator{}
