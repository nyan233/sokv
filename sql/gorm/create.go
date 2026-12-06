package sokvgorm

import (
	"context"
	stdsql "database/sql"
	"reflect"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/callbacks"
)

type resultPool struct {
	gorm.ConnPool
	result stdsql.Result
}

func (p *resultPool) ExecContext(ctx context.Context, q string, args ...any) (stdsql.Result, error) {
	r, err := p.ConnPool.ExecContext(ctx, q, args...)
	p.result = r
	return r, err
}

// Preserve the fast multi-row path when every ID is generated (or every ID is
// explicit). Mixed batches and UPSERT need per-row results; split only the SQL
// execution callback so GORM's hooks/association callbacks still run normally.
func createCallback(config *callbacks.Config) func(*gorm.DB) {
	create := callbacks.Create(config)
	return func(db *gorm.DB) {
		if db.Error != nil {
			return
		}
		original := db.Statement
		values := original.ReflectValue
		_, conflict := original.Clauses["ON CONFLICT"]
		batch := values.Kind() == reflect.Slice || values.Kind() == reflect.Array
		element := values.Type()
		if batch {
			element = element.Elem()
		}
		for element.Kind() == reflect.Ptr {
			element = element.Elem()
		}
		structs := element.Kind() == reflect.Struct
		split := batch && (conflict || !structs)
		if batch && structs && original.Schema != nil && original.Schema.PrioritizedPrimaryField != nil {
			pk := original.Schema.PrioritizedPrimaryField
			zero, explicit := false, false
			for i := 0; i < values.Len(); i++ {
				_, isZero := pk.ValueOf(original.Context, values.Index(i))
				zero = zero || isZero
				explicit = explicit || !isZero
			}
			split = split || zero && explicit
		}
		if db.DryRun || !split && !conflict {
			create(db)
			return
		}
		var owned *gorm.DB
		pool := original.ConnPool
		if split {
			if _, inTransaction := pool.(gorm.TxCommitter); !inTransaction {
				owned = db.Begin()
				if owned.Error != nil {
					db.AddError(owned.Error)
					return
				}
				pool = owned.Statement.ConnPool
				defer func() {
					if owned != nil {
						owned.Rollback()
					}
				}()
			}
		}
		n := 1
		if split {
			n = values.Len()
		}
		var affected int64
		defer func() {
			db.Statement = original
			db.RowsAffected = affected
			if original.Result != nil {
				original.Result.RowsAffected = affected
			}
		}()
		for i := range n {
			db.Statement = original
			stmt := db.Session(&gorm.Session{Context: original.Context}).Statement
			stmt.DB = db
			stmt.BuildClauses = original.BuildClauses
			stmt.SQL.Reset()
			stmt.Vars = nil
			delete(stmt.Clauses, "VALUES")
			if split {
				slice := reflect.MakeSlice(reflect.SliceOf(values.Type().Elem()), 1, 1)
				slice.Index(0).Set(values.Index(i))
				// Slice directly when possible, preserving updates to struct IDs.
				if values.Kind() == reflect.Slice {
					slice = values.Slice(i, i+1)
				}
				stmt.ReflectValue = slice
				stmt.Dest = slice.Interface()
			}
			tracked := &resultPool{ConnPool: pool}
			stmt.ConnPool = tracked
			db.Statement = stmt
			started := time.Now()
			create(db)
			db.Logger.Trace(stmt.Context, started, func() (string, int64) {
				query, vars := stmt.SQL.String(), stmt.Vars
				if filter, ok := db.Logger.(gorm.ParamsFilter); ok {
					query, vars = filter.ParamsFilter(stmt.Context, query, vars...)
				}
				return db.Dialector.Explain(query, vars...), db.RowsAffected
			}, db.Error)
			affected += db.RowsAffected
			if db.Error != nil {
				return
			}
			if conflict && tracked.result != nil {
				id, err := tracked.result.LastInsertId()
				if err == nil && id != 0 {
					err = fillUpsertID(stmt, batch, id)
				}
				if err != nil {
					db.AddError(err)
					return
				}
			}
			if split && values.Kind() == reflect.Array && values.Index(i).CanSet() {
				values.Index(i).Set(stmt.ReflectValue.Index(0))
			}
		}
		if owned != nil {
			db.AddError(owned.Commit().Error)
			owned = nil
		}
	}
}

// An UPSERT may update a manually assigned negative ID. GORM's default callback
// only fills positive generated IDs, so apply the actual result to maps as well
// as structs, respecting the model's field permissions.
func fillUpsertID(stmt *gorm.Statement, batch bool, id int64) error {
	name := "@id"
	if stmt.Schema != nil {
		pk := stmt.Schema.PrioritizedPrimaryField
		if pk == nil || !pk.AutoIncrement || !pk.Readable {
			return nil
		}
		name = pk.DBName
	}
	target := stmt.ReflectValue
	if batch {
		target = target.Index(0)
	}
	if values, ok := target.Interface().(map[string]any); ok {
		values[name] = id
		return nil
	}
	if stmt.Schema != nil {
		return stmt.Schema.PrioritizedPrimaryField.Set(stmt.Context, target, id)
	}
	return nil
}
