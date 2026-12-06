package sql

import (
	"cmp"
	"database/sql/driver"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	pcop "github.com/pingcap/tidb/pkg/parser/opcode"
	literal "github.com/pingcap/tidb/pkg/parser/test_driver"
	"github.com/pingcap/tidb/pkg/parser/types"
)

func validName(s string) bool {
	return len(s) > 0 && len(s) <= 63 && !strings.ContainsRune(s, 0) && utf8.ValidString(s)
}
func unsupported(feature string) error { return fmt.Errorf("%w: %s", ErrUnsupported, feature) }

// compileSQL is the only entry into PingCAP. Its AST is consumed here and never
// escapes into the VM or prepared statement. Parser instances are not shared.
func compileSQL(query string) (*program, error) {
	if len(query) > 4<<20 || !utf8.ValidString(query) {
		return nil, fmt.Errorf("%w: SQL must be valid UTF-8 and at most 4 MiB", ErrSyntax)
	}
	nodes, err := parseAST(query)
	if err != nil {
		return nil, err
	}
	if len(nodes) != 1 {
		return nil, fmt.Errorf("%w: exactly one statement is required", ErrSyntax)
	}
	guard := new(astGuard)
	nodes[0].Accept(guard)
	if guard.err != nil {
		return nil, guard.err
	}
	slices.SortFunc(guard.params, func(a, b *literal.ParamMarkerExpr) int { return cmp.Compare(a.Offset, b.Offset) })
	c := &compiler{params: make(map[ast.ParamMarkerExpr]int)}
	for i, param := range guard.params {
		c.params[param] = i
	}
	out := &program{params: len(guard.params)}
	if err := c.statement(nodes[0], out); err != nil {
		return nil, err
	}
	if out.where != nil && out.table != "" {
		out.terms, _ = indexTerms(nil, out.where.code)
	}
	return out, nil
}

// The upstream lightweight literal driver deliberately panics for decimals that
// exceed its capacity. Treat third-party parse failures as input errors before
// any DB work. The compiler and VM are deliberately outside this recovery scope.
func parseAST(query string) (nodes []ast.StmtNode, err error) {
	defer func() {
		if failure := recover(); failure != nil {
			nodes = nil
			err = fmt.Errorf("%w: upstream parser rejected input: %v", ErrSyntax, failure)
		}
	}()
	p := parser.New()
	p.SetSQLMode(mysql.ModeANSIQuotes | mysql.ModeNoBackslashEscapes)
	var warnings []error
	nodes, warnings, err = p.ParseSQL(query)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSyntax, err)
	}
	if len(warnings) > 0 {
		return nil, unsupported(fmt.Sprintf("parser warning: %v", warnings[0]))
	}
	return nodes, nil
}

type astGuard struct {
	nodes, depth int
	params       []*literal.ParamMarkerExpr
	err          error
}

func (g *astGuard) Enter(n ast.Node) (ast.Node, bool) {
	g.nodes++
	g.depth++
	if g.nodes > 100000 || g.depth > 64 {
		g.err = fmt.Errorf("%w: AST exceeds 100000 nodes or 64 nesting levels", ErrSyntax)
	}
	if p, ok := n.(ast.ParamMarkerExpr); ok {
		marker, ok := p.(*literal.ParamMarkerExpr)
		if !ok {
			g.err = unsupported("foreign PingCAP literal driver")
		} else {
			g.params = append(g.params, marker)
		}
	}
	return n, g.err != nil
}
func (g *astGuard) Leave(n ast.Node) (ast.Node, bool) { g.depth--; return n, g.err == nil }

type compiler struct {
	params         map[ast.ParamMarkerExpr]int
	qualifiedNames bool
	targetTable    string
	upsert         bool
}

func name(s string) (string, error) {
	if !validName(s) {
		return "", fmt.Errorf("%w: identifier must contain 1..63 UTF-8 bytes without NUL", ErrSyntax)
	}
	return strings.Clone(s), nil
}
func columnName(n *ast.ColumnName) (string, error) {
	if n == nil || n.Schema.O != "" || n.Table.O != "" {
		return "", unsupported("qualified column names")
	}
	return name(n.Name.O)
}
func columnReference(n *ast.ColumnName) (columnRef, error) {
	if n == nil || n.Schema.O != "" {
		return columnRef{}, unsupported("schema-qualified columns")
	}
	col, err := name(n.Name.O)
	if err != nil {
		return columnRef{}, err
	}
	ref := columnRef{name: col}
	if n.Table.O != "" {
		ref.table, err = name(n.Table.O)
	}
	return ref, err
}
func tableName(n *ast.TableName) (string, error) {
	if n == nil || n.Schema.O != "" || len(n.IndexHints) > 0 || len(n.PartitionNames) > 0 || n.TableSample != nil || n.AsOf != nil || n.IsAlias {
		return "", unsupported("qualified tables, table hints, partitions or temporal queries")
	}
	return name(n.Name.O)
}
func singleTable(ref *ast.TableRefsClause) (string, error) {
	if ref == nil || ref.TableRefs == nil {
		return "", unsupported("missing table")
	}
	j := ref.TableRefs
	if j.Right != nil || j.On != nil || len(j.Using) > 0 || j.NaturalJoin || j.StraightJoin {
		return "", unsupported("joins")
	}
	source, ok := j.Left.(*ast.TableSource)
	if !ok || source.AsName.O != "" {
		return "", unsupported("table aliases or derived tables")
	}
	table, ok := source.Source.(*ast.TableName)
	if !ok {
		return "", unsupported("derived tables")
	}
	return tableName(table)
}

func (c *compiler) selectSource(n ast.ResultSetNode, names map[string]bool) (*tableSource, error) {
	switch n := n.(type) {
	case *ast.TableSource:
		table, ok := n.Source.(*ast.TableName)
		if !ok {
			if join, ok := n.Source.(*ast.Join); ok && n.AsName.O == "" {
				return c.selectSource(join, names)
			}
			return nil, unsupported("derived tables")
		}
		tableID, err := tableName(table)
		if err != nil {
			return nil, err
		}
		alias, err := name(cmp.Or(n.AsName.O, tableID))
		if err != nil {
			return nil, err
		}
		if names[alias] {
			return nil, fmt.Errorf("%w: duplicate table name or alias %s", ErrConstraint, alias)
		}
		names[alias] = true
		return &tableSource{table: tableID, alias: alias}, nil
	case *ast.Join:
		if len(n.Using) != 0 || n.NaturalJoin || n.StraightJoin {
			return nil, unsupported("USING, NATURAL JOIN or STRAIGHT_JOIN")
		}
		left, err := c.selectSource(n.Left, names)
		if err != nil {
			return nil, err
		}
		if n.Right == nil {
			return left, nil
		}
		source := &tableSource{left: left}
		switch n.Tp {
		case ast.CrossJoin:
		case ast.LeftJoin:
			source.join = leftJoin
		case ast.RightJoin:
			source.join = rightJoin
		default:
			return nil, unsupported("join type")
		}
		source.right, err = c.selectSource(n.Right, names)
		if err != nil {
			return nil, err
		}
		if n.On != nil {
			source.on, err = c.expression(n.On.Expr)
		}
		return source, err
	default:
		return nil, unsupported("FROM source")
	}
}

func (c *compiler) statement(node ast.StmtNode, p *program) error {
	var err error
	switch n := node.(type) {
	case *ast.AlterTableStmt:
		return c.alterTable(n, p)
	case *ast.ShowStmt:
		return c.showStatement(n, p)
	case *ast.RenameTableStmt:
		if len(n.TableToTables) != 1 {
			return unsupported("multiple table renames")
		}
		pair := n.TableToTables[0]
		p.table, err = tableName(pair.OldTable)
		if err != nil {
			return err
		}
		target, e := tableName(pair.NewTable)
		if e != nil {
			return e
		}
		p.alter = []alteration{{kind: alterRenameTable, newName: target}}
		p.code = []opcode{opAlter}
	case *ast.CreateTableStmt:
		if n.TemporaryKeyword != ast.TemporaryNone || n.OnCommitDelete || n.ReferTable != nil || len(n.Options) > 0 || n.Partition != nil || n.Select != nil || n.OnDuplicate != 0 {
			return unsupported("CREATE TABLE options, LIKE or AS SELECT")
		}
		p.table, err = tableName(n.Table)
		if err != nil {
			return err
		}
		p.conditional = n.IfNotExists
		if len(n.Cols) == 0 || len(n.Cols) > 256 {
			return fmt.Errorf("%w: expected 1..256 columns", ErrConstraint)
		}
		primary := func(col string) error {
			if p.primary != "" {
				return fmt.Errorf("%w: multiple primary keys", ErrConstraint)
			}
			p.primary = col
			return nil
		}
		for _, col := range n.Cols {
			d := definition{}
			d.column.Name, err = columnName(col.Name)
			if err != nil {
				return err
			}
			d.column.Kind, err = columnType(col.Tp)
			if err != nil {
				return err
			}
			seen := make(map[ast.ColumnOptionType]bool)
			for _, opt := range col.Options {
				if seen[opt.Tp] {
					return fmt.Errorf("%w: duplicate column option", ErrConstraint)
				}
				seen[opt.Tp] = true
				switch opt.Tp {
				case ast.ColumnOptionPrimaryKey:
					if opt.PrimaryKeyTp != 0 {
						return unsupported("clustered primary key options")
					}
					if err = primary(d.column.Name); err != nil {
						return err
					}
				case ast.ColumnOptionNotNull:
					d.column.NotNull = true
				case ast.ColumnOptionAutoIncrement:
					d.column.AutoIncrement = true
				case ast.ColumnOptionNull:
				case ast.ColumnOptionUniqKey:
					p.indexes = append(p.indexes, indexDefinition{name: d.column.Name, columns: []string{d.column.Name}, unique: true})
				case ast.ColumnOptionDefaultValue:
					d.def, err = c.expression(opt.Expr)
					if err != nil {
						return err
					}
				default:
					return unsupported("column constraints/options other than PRIMARY KEY, UNIQUE, NULL, NOT NULL, DEFAULT and AUTO_INCREMENT")
				}
			}
			if seen[ast.ColumnOptionNull] && seen[ast.ColumnOptionNotNull] {
				return fmt.Errorf("%w: conflicting NULL constraints", ErrConstraint)
			}
			p.definitions = append(p.definitions, d)
		}
		for _, con := range n.Constraints {
			if con.Option != nil && !con.Option.IsEmpty() || con.Refer != nil || con.Expr != nil || con.IfNotExists {
				return unsupported("table constraint options")
			}
			switch con.Tp {
			case ast.ConstraintPrimaryKey:
				if len(con.Keys) != 1 {
					return unsupported("composite primary keys")
				}
				columns, err := indexColumns(con.Keys)
				if err != nil {
					return err
				}
				if err = primary(columns[0]); err != nil {
					return err
				}
			case ast.ConstraintKey, ast.ConstraintIndex, ast.ConstraintUniq, ast.ConstraintUniqKey, ast.ConstraintUniqIndex:
				columns, err := indexColumns(con.Keys)
				if err != nil {
					return err
				}
				indexName, err := name(cmp.Or(con.Name, columns[0]))
				if err != nil {
					return err
				}
				unique := con.Tp == ast.ConstraintUniq || con.Tp == ast.ConstraintUniqKey || con.Tp == ast.ConstraintUniqIndex
				p.indexes = append(p.indexes, indexDefinition{name: indexName, columns: columns, unique: unique})
			default:
				return unsupported("table constraints other than PRIMARY KEY, INDEX and UNIQUE")
			}
		}
		p.code = []opcode{opCreateTable}
	case *ast.DropTableStmt:
		if n.IsView || n.TemporaryKeyword != ast.TemporaryNone || len(n.Tables) != 1 {
			return unsupported("DROP VIEW, temporary tables or multiple tables")
		}
		p.table, err = tableName(n.Tables[0])
		if err != nil {
			return err
		}
		p.conditional = n.IfExists
		p.code = []opcode{opDropTable}
	case *ast.CreateIndexStmt:
		if n.LockAlg != nil || n.IndexOption != nil && !n.IndexOption.IsEmpty() || n.KeyType != ast.IndexKeyTypeNone && n.KeyType != ast.IndexKeyTypeUnique {
			return unsupported("CREATE INDEX options other than UNIQUE and IF NOT EXISTS")
		}
		p.table, err = tableName(n.Table)
		if err != nil {
			return err
		}
		indexName, err := name(n.IndexName)
		if err != nil {
			return err
		}
		columns, err := indexColumns(n.IndexPartSpecifications)
		if err != nil {
			return err
		}
		p.conditional = n.IfNotExists
		p.indexes = []indexDefinition{{name: indexName, columns: columns, unique: n.KeyType == ast.IndexKeyTypeUnique}}
		p.code = []opcode{opOpenWrite, opCreateIndex}
	case *ast.DropIndexStmt:
		if n.LockAlg != nil || n.IsHypo {
			return unsupported("DROP INDEX options other than IF EXISTS")
		}
		p.table, err = tableName(n.Table)
		if err != nil {
			return err
		}
		indexName, err := name(n.IndexName)
		if err != nil {
			return err
		}
		p.conditional = n.IfExists
		p.indexes = []indexDefinition{{name: indexName}}
		p.code = []opcode{opOpenWrite, opDropIndex}
	case *ast.InsertStmt:
		if n.IsReplace || n.Setlist || n.Priority != mysql.NoPriority || n.Select != nil || len(n.TableHints) > 0 || len(n.PartitionNames) > 0 {
			return unsupported("REPLACE, INSERT IGNORE/SET/SELECT, hints or ON DUPLICATE KEY")
		}
		p.table, err = singleTable(n.Table)
		if err != nil {
			return err
		}
		for _, col := range n.Columns {
			v, err := columnName(col)
			if err != nil {
				return err
			}
			p.columns = append(p.columns, v)
		}
		if len(n.Lists) == 0 {
			return unsupported("INSERT without VALUES")
		}
		for _, row := range n.Lists {
			values := make([]*expression, len(row))
			for i, x := range row {
				if def, ok := x.(*ast.DefaultExpr); ok && def.Name == nil {
					continue // A nil VALUES expression uses this column's default.
				}
				values[i], err = c.expression(x)
				if err != nil {
					return err
				}
			}
			p.values = append(p.values, values)
		}
		if n.IgnoreErr && len(n.OnDuplicate) > 0 {
			return unsupported("combining INSERT IGNORE and ON DUPLICATE KEY UPDATE")
		}
		p.ignore = n.IgnoreErr
		c.upsert = true
		c.targetTable = p.table
		for _, a := range n.OnDuplicate {
			col, err := columnName(a.Column)
			if err != nil {
				return err
			}
			x, err := c.expression(a.Expr)
			if err != nil {
				return err
			}
			p.upsert = append(p.upsert, assignment{name: col, expr: x})
		}
		p.code = []opcode{opOpenWrite, opBind, opInsert}
	case *ast.UpdateStmt:
		if n.Order != nil || n.Limit != nil || n.Priority != mysql.NoPriority || n.IgnoreErr || n.MultipleTable || len(n.TableHints) > 0 || n.With != nil {
			return unsupported("UPDATE ordering, limit, modifiers, multiple tables or CTE")
		}
		p.table, err = singleTable(n.TableRefs)
		if err != nil {
			return err
		}
		c.targetTable = p.table
		for _, a := range n.List {
			ref, err := columnReference(a.Column)
			col := ref.name
			if err == nil && ref.table != "" && ref.table != p.table {
				err = unsupported("assignment to another table")
			}
			if err != nil {
				return err
			}
			x, err := c.expression(a.Expr)
			if err != nil {
				return err
			}
			p.set = append(p.set, assignment{col, x})
		}
		p.where, err = c.expression(n.Where)
		if err != nil {
			return err
		}
		p.code = []opcode{opOpenWrite, opBind, opScan, opFilter, opUpdate}
	case *ast.DeleteStmt:
		if n.Tables != nil || n.Order != nil || n.Limit != nil || n.Priority != mysql.NoPriority || n.IgnoreErr || n.Quick || n.IsMultiTable || n.BeforeFrom || len(n.TableHints) > 0 || n.With != nil {
			return unsupported("DELETE ordering, limit, modifiers, multiple tables or CTE")
		}
		p.table, err = singleTable(n.TableRefs)
		if err != nil {
			return err
		}
		c.targetTable = p.table
		p.where, err = c.expression(n.Where)
		if err != nil {
			return err
		}
		p.code = []opcode{opOpenWrite, opBind, opScan, opFilter, opDelete}
	case *ast.SelectStmt:
		return c.selectStatement(n, p)
	case *ast.ExplainStmt:
		if show, ok := n.Stmt.(*ast.ShowStmt); ok {
			return c.showStatement(show, p)
		}
		selectStmt, ok := n.Stmt.(*ast.SelectStmt)
		if !ok || n.Analyze || n.Format != "row" {
			return unsupported("EXPLAIN supports a plain SELECT")
		}
		if err := c.selectStatement(selectStmt, p); err != nil {
			return err
		}
		p.code = append(p.code[:slices.Index(p.code, opBind)+1], opExplain)
	default:
		return unsupported(fmt.Sprintf("statement %T", node))
	}
	return nil
}

func indexColumns(parts []*ast.IndexPartSpecification) ([]string, error) {
	if len(parts) == 0 || len(parts) > 256 {
		return nil, fmt.Errorf("%w: expected 1..256 index columns", ErrConstraint)
	}
	columns := make([]string, 0, len(parts))
	for _, part := range parts {
		if part.Expr != nil || part.Length != types.UnspecifiedLength || part.Desc {
			return nil, unsupported("index expressions, prefixes or descending keys")
		}
		column, err := columnName(part.Column)
		if err != nil {
			return nil, err
		}
		columns = append(columns, column)
	}
	return columns, nil
}

func columnType(t *types.FieldType) (string, error) {
	if t == nil {
		return "", unsupported("column type")
	}
	if t.GetFlag() & ^mysql.BinaryFlag != 0 || t.GetDecimal() != types.UnspecifiedLength || len(t.GetElems()) > 0 {
		return "", unsupported("type modifiers")
	}
	if t.GetType() == mysql.TypeTiny && t.GetFlen() == 1 && t.GetCharset() == "" {
		return "BOOLEAN", nil
	}
	if t.GetType() == mysql.TypeDatetime || t.GetType() == mysql.TypeTimestamp {
		return "TIMESTAMP", nil
	}
	if t.GetFlen() != types.UnspecifiedLength {
		return "", unsupported("type lengths/precision")
	}
	switch t.GetType() {
	case mysql.TypeDatetime, mysql.TypeTimestamp:
		return "TIMESTAMP", nil
	case mysql.TypeDate:
		return "DATE", nil
	case mysql.TypeLong, mysql.TypeLonglong:
		if t.GetCharset() == "" && t.GetFlag() == 0 {
			return "INTEGER", nil
		}
	case mysql.TypeFloat, mysql.TypeDouble:
		if t.GetCharset() == "" && t.GetFlag() == 0 {
			return "REAL", nil
		}
	case mysql.TypeBlob:
		if t.GetCharset() == "binary" && t.GetCollate() == "binary" && t.GetFlag() == mysql.BinaryFlag {
			return "BLOB", nil
		}
		if t.GetCharset() == "" && t.GetCollate() == "" && t.GetFlag() == 0 {
			return "TEXT", nil
		}
	}
	return "", unsupported("column type or charset/collation; use INTEGER, REAL, TEXT, BOOLEAN or BLOB")
}

func (c *compiler) selectStatement(n *ast.SelectStmt, p *program) error {
	if n.Kind != ast.SelectStmtKindSelect || n.Distinct || n.Having != nil || len(n.WindowSpecs) > 0 || n.LockInfo != nil || len(n.TableHints) > 0 || n.SelectIntoOpt != nil || n.AfterSetOperator != nil || n.With != nil || n.AsViewSchema || len(n.Lists) > 0 {
		return unsupported("SELECT HAVING, DISTINCT, windows, locking, hints, INTO, sets or CTE")
	}
	if o := n.SelectStmtOpts; o != nil {
		if o.Distinct || o.SQLBigResult || o.SQLBufferResult || o.SQLSmallResult || o.CalcFoundRows || o.StraightJoin || o.Priority != mysql.NoPriority || len(o.TableHints) > 0 {
			return unsupported("SELECT options")
		}
	}
	p.query = true
	c.qualifiedNames = true
	var err error
	if n.From != nil {
		if n.From.TableRefs == nil {
			return unsupported("missing FROM source")
		}
		p.from, err = c.selectSource(n.From.TableRefs, make(map[string]bool))
		if err != nil {
			return err
		}
		if p.from.right == nil {
			p.table = p.from.table
			p.code = append(p.code, opOpenRead)
		} else {
			p.code = append(p.code, opOpenJoin)
		}
	}
	if n.Fields == nil || len(n.Fields.Fields) == 0 {
		return unsupported("empty SELECT list")
	}
	aggregate := n.GroupBy != nil
	for _, field := range n.Fields.Fields {
		proj := projection{}
		if field.AsName.O != "" {
			proj.alias, err = name(field.AsName.O)
			if err != nil {
				return err
			}
		}
		if field.WildCard != nil {
			if field.WildCard.Schema.O != "" || p.from == nil || proj.alias != "" {
				return unsupported("schema-qualified wildcards, wildcard aliases or wildcard without table")
			}
			if field.WildCard.Table.O != "" {
				proj.qualifier, err = name(field.WildCard.Table.O)
				if err != nil {
					return err
				}
			}
			proj.kind = projectAll
		} else if agg, ok := field.Expr.(*ast.AggregateFuncExpr); ok {
			if err := c.aggregate(agg, &proj); err != nil {
				return err
			}
			aggregate = true
		} else {
			proj.expr, err = c.expression(field.Expr)
			if err != nil {
				return err
			}
		}
		p.selects = append(p.selects, proj)
	}
	p.where, err = c.expression(n.Where)
	if err != nil {
		return err
	}
	if n.GroupBy != nil {
		if n.GroupBy.Rollup {
			return unsupported("GROUP BY WITH ROLLUP")
		}
		for _, item := range n.GroupBy.Items {
			if item.Desc {
				return unsupported("GROUP BY ordering")
			}
			x, err := c.expression(item.Expr)
			if err != nil {
				return err
			}
			p.group = append(p.group, x)
		}
	}
	if n.OrderBy != nil {
		for _, item := range n.OrderBy.Items {
			if agg, ok := item.Expr.(*ast.AggregateFuncExpr); ok && aggregate {
				var proj projection
				if err := c.aggregate(agg, &proj); err != nil {
					return err
				}
				p.order = append(p.order, ordering{aggregate: &proj, desc: item.Desc})
				continue
			}
			col, ok := item.Expr.(*ast.ColumnNameExpr)
			// PingCAP's NullOrder means ASC/DESC was omitted, not NULLS FIRST/LAST.
			if !ok {
				return unsupported("ORDER BY expressions or positions")
			}
			ref, err := columnReference(col.Name)
			if err != nil {
				return err
			}
			p.order = append(p.order, ordering{column: ref, desc: item.Desc})
		}
	}
	if n.Limit != nil {
		p.limit, err = c.expression(n.Limit.Count)
		if err != nil {
			return err
		}
		p.offset, err = c.expression(n.Limit.Offset)
		if err != nil {
			return err
		}
	}
	p.code = append(p.code, opBind)
	switch {
	case p.table != "":
		p.code = append(p.code, opScan)
	case p.from != nil:
		p.code = append(p.code, opJoin)
	default:
		p.code = append(p.code, opSingleton)
	}
	p.code = append(p.code, opFilter)
	p.grouped = aggregate
	if aggregate {
		p.code = append(p.code, opGroup)
	}
	if len(p.order) > 0 {
		p.code = append(p.code, opSort)
	}
	p.code = append(p.code, opSlice, opProject)
	return nil
}

func (c *compiler) aggregate(agg *ast.AggregateFuncExpr, proj *projection) error {
	if agg.Distinct || agg.Order != nil || len(agg.Args) != 1 {
		return unsupported("DISTINCT, ordering or multiple aggregate arguments")
	}
	switch strings.ToLower(agg.F) {
	case "count":
		proj.kind = projectCount
		// The parser represents COUNT(*) as COUNT(1).
		if literal, ok := agg.Args[0].(ast.ValueExpr); ok && literal.GetValue() == int64(1) {
			return nil
		}
	case "sum":
		proj.kind = projectSum
	case "avg":
		proj.kind = projectAvg
	case "min":
		proj.kind = projectMin
	case "max":
		proj.kind = projectMax
	default:
		return unsupported("aggregate function " + agg.F)
	}
	var err error
	proj.expr, err = c.expression(agg.Args[0])
	return err
}

func literalValue(n ast.ValueExpr) (driver.Value, error) {
	value := n.GetValue()
	if mysql.HasIsBooleanFlag(n.GetType().GetFlag()) {
		v, ok := value.(int64)
		if !ok {
			return nil, unsupported("boolean literal representation")
		}
		return v != 0, nil
	}
	switch v := value.(type) {
	case nil, int64, bool:
		return v, nil
	case literal.BinaryLiteral:
		// Hex/bit literals are byte strings, including the non-NULL empty BLOB.
		return append([]byte{}, v...), nil
	case uint64:
		if v > math.MaxInt64 {
			return nil, fmt.Errorf("%w: INTEGER literal outside int64 range", ErrConstraint)
		}
		return int64(v), nil
	case string:
		if n.GetType().GetFlag()&mysql.UnderScoreCharsetFlag != 0 {
			return nil, unsupported("character set introducers")
		}
		return strings.Clone(v), nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, fmt.Errorf("%w: non-finite REAL literal", ErrConstraint)
		}
		return v, nil
	case *literal.MyDecimal:
		text := v.String()
		// The lexer promotes integers above uint64 to decimal AST values. Do not
		// silently reinterpret an overflowing INTEGER as an imprecise REAL.
		if !strings.Contains(text, ".") {
			if _, err := strconv.ParseInt(text, 10, 64); err != nil {
				return nil, fmt.Errorf("%w: INTEGER literal outside int64 range", ErrConstraint)
			}
		}
		f, err := strconv.ParseFloat(text, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, fmt.Errorf("%w: REAL literal overflow", ErrConstraint)
		}
		return f, nil
	default:
		return nil, unsupported(fmt.Sprintf("literal %T", value))
	}
}

func (c *compiler) expression(n ast.ExprNode) (*expression, error) {
	if n == nil {
		return nil, nil
	}
	x := new(expression)
	if err := c.emit(n, x); err != nil {
		return nil, err
	}
	depth := 0
	for _, in := range x.code {
		if in.op <= pushColumn {
			depth++
		} else if in.op == scalarIn || in.op == scalarNotIn {
			depth -= in.slot
		} else if in.op >= scalarAnd {
			depth--
		}
		x.stack = max(x.stack, depth)
	}
	return x, nil
}
func (c *compiler) emit(n ast.ExprNode, x *expression) error {
	var in scalarInstruction
	switch n := n.(type) {
	case *ast.ValuesExpr:
		if !c.upsert {
			return unsupported("VALUES(column) outside ON DUPLICATE KEY UPDATE")
		}
		in.op = pushInserted
		var err error
		in.name, err = columnName(n.Column.Name)
		if err != nil {
			return err
		}
	case ast.ParamMarkerExpr:
		in.op = pushParameter
		var ok bool
		in.slot, ok = c.params[n]
		if !ok {
			return unsupported("unbound parameter marker")
		}
	case ast.ValueExpr:
		in.op = pushLiteral
		v, err := literalValue(n)
		if err != nil {
			return err
		}
		in.value = v
	case *ast.ColumnNameExpr:
		in.op = pushColumn
		ref, err := columnReference(n.Name)
		if err != nil {
			return err
		}
		if ref.table != "" && !c.qualifiedNames && ref.table != c.targetTable {
			return unsupported("qualified columns outside SELECT")
		}
		in.name, in.table = ref.name, ref.table
	case *ast.PatternInExpr:
		if n.Sel != nil {
			return unsupported("IN subqueries")
		}
		if err := c.emit(n.Expr, x); err != nil {
			return err
		}
		for _, item := range n.List {
			if err := c.emit(item, x); err != nil {
				return err
			}
		}
		in.op, in.slot = scalarIn, len(n.List)
		if n.Not {
			in.op = scalarNotIn
		}
	case *ast.ParenthesesExpr:
		return c.emit(n.Expr, x)
	case *ast.IsNullExpr:
		if err := c.emit(n.Expr, x); err != nil {
			return err
		}
		in.op = scalarIsNull
		if n.Not {
			in.op = scalarIsNotNull
		}
	case *ast.UnaryOperationExpr:
		switch n.Op {
		case pcop.Plus:
			in.op = scalarPositive
		case pcop.Minus:
			in.op = scalarNegative
		case pcop.Not, pcop.Not2:
			in.op = scalarNot
		default:
			return unsupported("unary operator")
		}
		// PingCAP represents the positive half of MinInt64 as uint64. Fold only
		// this literal edge before validating the signed INTEGER value range.
		if n.Op == pcop.Minus {
			if v, ok := n.V.(ast.ValueExpr); ok {
				if u, ok := v.GetValue().(uint64); ok && u == uint64(1)<<63 {
					x.code = append(x.code, scalarInstruction{op: pushLiteral, value: int64(math.MinInt64)})
					return nil
				}
			}
		}
		if err := c.emit(n.V, x); err != nil {
			return err
		}
	case *ast.BinaryOperationExpr:
		switch n.Op {
		case pcop.LogicAnd:
			in.op = scalarAnd
		case pcop.LogicOr:
			in.op = scalarOr
		case pcop.EQ:
			in.op = scalarEqual
		case pcop.NE:
			in.op = scalarNotEqual
		case pcop.LT:
			in.op = scalarLess
		case pcop.LE:
			in.op = scalarLessEqual
		case pcop.GT:
			in.op = scalarGreater
		case pcop.GE:
			in.op = scalarGreaterEqual
		case pcop.Plus:
			in.op = scalarAdd
		case pcop.Minus:
			in.op = scalarSubtract
		case pcop.Mul:
			in.op = scalarMultiply
		case pcop.Div:
			in.op = scalarDivide
		default:
			return unsupported("binary operator")
		}
		if err := c.emit(n.L, x); err != nil {
			return err
		}
		if err := c.emit(n.R, x); err != nil {
			return err
		}
	default:
		return unsupported(fmt.Sprintf("expression %T", n))
	}
	x.code = append(x.code, in)
	return nil
}
