package sql

import "database/sql/driver"

// Programs are immutable and contain no PingCAP AST nodes. Table/column binding
// happens at execution against the transaction's visible schema, so a prepared
// program can be reused after DDL without caching stale schema or row state.
type program struct {
	code          []opcode
	query         bool
	table         string
	conditional   bool
	definitions   []definition
	primary       string
	indexes       []indexDefinition
	columns       []string
	values        [][]*expression
	set           []assignment
	selects       []projection
	where         *expression
	terms         []filterTerm
	order         []ordering
	limit, offset *expression
	params        int
}

// Relational instructions operate on a VM's current table, row set and result.
// Their operands live in the immutable program; mutable state belongs to the VM.
type opcode uint8

const (
	opCreateTable opcode = iota
	opOpenRead
	opOpenWrite
	opBind
	opScan
	opSingleton
	opFilter
	opSort
	opSlice
	opProject
	opCount
	opInsert
	opUpdate
	opDelete
	opDropTable
	opCreateIndex
	opDropIndex
	opExplain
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
	name string
	desc bool
}
type projection struct {
	expr  *expression
	alias string
	kind  projectionKind
}
type projectionKind uint8

const (
	projectExpression projectionKind = iota
	projectAll
	projectCount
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
	param int
}
type scalarOpcode uint8

const (
	pushLiteral scalarOpcode = iota
	pushParameter
	pushColumn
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
)
