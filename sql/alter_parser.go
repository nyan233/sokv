package sql

import (
	"github.com/pingcap/tidb/pkg/parser/ast"
)

type alterKind uint8

const (
	alterAdd alterKind = iota
	alterDrop
	alterRename
	alterModify
	alterDefault
	alterRenameTable
	alterAddIndex
	alterDropIndex
	alterRenameIndex
)

type alteration struct {
	kind          alterKind
	name, newName string
	definition    definition
	index         indexDefinition
	conditional   bool
	first         bool
	after         string
}

func (c *compiler) alterTable(n *ast.AlterTableStmt, p *program) error {
	var err error
	p.table, err = tableName(n.Table)
	if err != nil {
		return err
	}
	for _, spec := range n.Specs {
		a := alteration{conditional: spec.IfExists || spec.IfNotExists}
		if spec.Position != nil {
			switch spec.Position.Tp {
			case ast.ColumnPositionFirst:
				a.first = true
			case ast.ColumnPositionAfter:
				a.after, err = columnName(spec.Position.RelativeColumn)
			}
			if err != nil {
				return err
			}
		}
		switch spec.Tp {
		case ast.AlterTableAddColumns, ast.AlterTableModifyColumn, ast.AlterTableChangeColumn:
			if len(spec.NewColumns) != 1 || len(spec.NewConstraints) != 0 {
				return unsupported("use separate ALTER actions for each column")
			}
			var columnProgram program
			if err = c.statement(&ast.CreateTableStmt{Table: n.Table, Cols: spec.NewColumns}, &columnProgram); err != nil {
				return err
			}
			if columnProgram.primary != "" || len(columnProgram.indexes) != 0 {
				return unsupported("ALTER column PRIMARY KEY/UNIQUE; use CREATE INDEX")
			}
			a.definition = columnProgram.definitions[0]
			a.kind, a.name = alterAdd, a.definition.column.Name
			if spec.Tp != ast.AlterTableAddColumns {
				a.kind = alterModify
			}
			if spec.Tp == ast.AlterTableChangeColumn {
				a.name, err = columnName(spec.OldColumnName)
			}
		case ast.AlterTableDropColumn:
			a.kind = alterDrop
			a.name, err = columnName(spec.OldColumnName)
		case ast.AlterTableRenameColumn:
			a.kind = alterRename
			a.name, err = columnName(spec.OldColumnName)
			if err == nil {
				a.newName, err = columnName(spec.NewColumnName)
			}
		case ast.AlterTableAlterColumn:
			if len(spec.NewColumns) != 1 {
				return unsupported("ALTER DEFAULT")
			}
			a.kind = alterDefault
			a.name, err = columnName(spec.NewColumns[0].Name)
			options := spec.NewColumns[0].Options
			if len(options) > 1 {
				return unsupported("ALTER DEFAULT options")
			}
			if len(options) == 1 {
				a.definition.def, err = c.expression(options[0].Expr)
			}
		case ast.AlterTableRenameTable:
			a.kind = alterRenameTable
			a.newName, err = tableName(spec.NewTable)
		case ast.AlterTableRenameIndex:
			a.kind = alterRenameIndex
			a.name, err = name(spec.FromKey.O)
			if err == nil {
				a.newName, err = name(spec.ToKey.O)
			}
		case ast.AlterTableDropIndex:
			a.kind = alterDropIndex
			a.index.name, err = name(spec.Name)
		case ast.AlterTableAddConstraint:
			con := spec.Constraint
			if con == nil || con.Option != nil && !con.Option.IsEmpty() || con.Refer != nil || con.Expr != nil {
				return unsupported("ALTER constraint")
			}
			switch con.Tp {
			case ast.ConstraintKey, ast.ConstraintIndex, ast.ConstraintUniq, ast.ConstraintUniqKey, ast.ConstraintUniqIndex:
			default:
				return unsupported("ALTER supports index constraints")
			}
			a.kind = alterAddIndex
			a.index.columns, err = indexColumns(con.Keys)
			if err == nil {
				indexName := con.Name
				if indexName == "" {
					indexName = a.index.columns[0]
				}
				a.index.name, err = name(indexName)
			}
			a.index.unique = con.Tp == ast.ConstraintUniq || con.Tp == ast.ConstraintUniqKey || con.Tp == ast.ConstraintUniqIndex
		default:
			return unsupported("ALTER TABLE operation")
		}
		if err != nil {
			return err
		}
		p.alter = append(p.alter, a)
	}
	p.code = []opcode{opAlter}
	return nil
}
