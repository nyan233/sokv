package sql

import "database/sql/driver"

// Programs are immutable and contain no PingCAP AST nodes. Table/column binding
// happens at execution against the transaction's visible schema, so a prepared
// program can be reused after DDL without caching stale schema or row state.
type program struct {
	code          []opcode
	query         bool
	grouped       bool
	table         string
	from          *tableSource
	conditional   bool
	definitions   []definition
	primary       string
	indexes       []indexDefinition
	columns       []string
	values        [][]*expression
	set           []assignment
	upsert        []assignment
	ignore        bool
	selects       []projection
	where         *expression
	terms         []filterTerm
	group         []*expression
	order         []ordering
	limit, offset *expression
	alter         []alteration
	show          showKind
	params        int
}

// Relational instructions operate on a VM's current table, row set and result.
// Their operands live in the immutable program; mutable state belongs to the VM.
type opcode uint8

const (
	opCreateTable opcode = iota
	opOpenRead
	opOpenWrite
	opOpenJoin
	opBind
	opScan
	opJoin
	opSingleton
	opFilter
	opSort
	opSlice
	opProject
	opGroup
	opInsert
	opUpdate
	opDelete
	opDropTable
	opCreateIndex
	opDropIndex
	opExplain
	opAlter
	opShow
)

type definition struct {
	column column
	def    *expression
}
type indexDefinition struct {
	name    string
	columns []string
	unique  bool
}
type assignment struct {
	name string
	expr *expression
}
type ordering struct {
	column    columnRef
	aggregate *projection
	desc      bool
}
type columnRef struct {
	table string
	name  string
}
type tableSource struct {
	table, alias string
	left, right  *tableSource
	on           *expression
	join         joinKind
}

type joinKind uint8

const (
	innerJoin joinKind = iota
	leftJoin
	rightJoin
)

type projection struct {
	expr      *expression
	alias     string
	qualifier string
	kind      projectionKind
}
type projectionKind uint8

const (
	projectExpression projectionKind = iota
	projectAll
	projectCount
	projectSum
	projectAvg
	projectMin
	projectMax
)

// Scalar instructions use a stack: constants/parameters/columns push one value,
// unary operations replace the top, and binary operations consume two values.
type expression struct {
	code  []scalarInstruction
	stack int
}
type scalarInstruction struct {
	op    scalarOpcode
	value driver.Value
	name  string
	table string
	slot  int
}
type scalarOpcode uint8

const (
	pushLiteral scalarOpcode = iota
	pushParameter
	pushInserted
	pushColumn
	pushOrdinal
	scalarIsNull
	scalarIsNotNull
	scalarNot
	scalarPositive
	scalarNegative
	scalarAnd
	scalarOr
	scalarEqual
	scalarNotEqual
	scalarLess
	scalarLessEqual
	scalarGreater
	scalarGreaterEqual
	scalarAdd
	scalarSubtract
	scalarMultiply
	scalarDivide
	scalarIn
	scalarNotIn
)
