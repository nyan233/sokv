package sql

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

type token struct {
	kind, text string
	pos        int
	quoted     bool
}

func lex(query string) ([]token, error) {
	if len(query) > 4<<20 || !utf8.ValidString(query) {
		return nil, fmt.Errorf("%w: SQL must be valid UTF-8 and at most 4 MiB; use parameters for large values", ErrSyntax)
	}
	var out []token
	for i := 0; i < len(query); {
		start, c := i, query[i]
		if strings.ContainsRune(" \t\r\n", rune(c)) {
			i++
			continue
		}
		if strings.HasPrefix(query[i:], "--") {
			for i < len(query) && query[i] != '\n' {
				i++
			}
			continue
		}
		if strings.HasPrefix(query[i:], "/*") {
			end := strings.Index(query[i+2:], "*/")
			if end < 0 {
				return nil, fmt.Errorf("%w: unterminated comment at byte %d", ErrSyntax, i)
			}
			i += end + 4
			continue
		}
		if c == '\'' || c == '"' {
			i++
			var b strings.Builder
			closed := false
			for i < len(query) {
				if query[i] == c {
					i++
					if i < len(query) && query[i] == c {
						b.WriteByte(c)
						i++
						continue
					}
					closed = true
					break
				}
				b.WriteByte(query[i])
				i++
			}
			if !closed {
				return nil, fmt.Errorf("%w: unterminated quoted text at byte %d", ErrSyntax, start)
			}
			kind := "string"
			if c == '"' {
				kind = "ident"
			}
			out = append(out, token{kind, b.String(), start, c == '"'})
		} else if identStart(c) {
			i++
			for i < len(query) && (identStart(query[i]) || digit(query[i])) {
				i++
			}
			out = append(out, token{"ident", strings.ToLower(query[start:i]), start, false})
		} else if digit(c) || (c == '.' && i+1 < len(query) && digit(query[i+1])) {
			for i < len(query) && digit(query[i]) {
				i++
			}
			if i < len(query) && query[i] == '.' {
				i++
				for i < len(query) && digit(query[i]) {
					i++
				}
			}
			if i < len(query) && (query[i] == 'e' || query[i] == 'E') {
				i++
				if i < len(query) && (query[i] == '+' || query[i] == '-') {
					i++
				}
				for i < len(query) && digit(query[i]) {
					i++
				}
			}
			out = append(out, token{"number", query[start:i], start, false})
		} else {
			i++
			op := query[start:i]
			if i < len(query) && (op == "<" || op == ">" || op == "!") && (query[i] == '=' || (op == "<" && query[i] == '>')) {
				i++
				op = query[start:i]
			}
			if !strings.ContainsRune("(),;?=<>!+-*/", rune(c)) || op == "!" {
				return nil, fmt.Errorf("%w: unexpected character at byte %d", ErrSyntax, start)
			}
			out = append(out, token{op, op, start, false})
		}
		if len(out) > 100000 {
			return nil, fmt.Errorf("%w: too many SQL tokens", ErrSyntax)
		}
	}
	return append(out, token{kind: "eof", pos: len(query)}), nil
}
func digit(c byte) bool      { return c >= '0' && c <= '9' }
func identStart(c byte) bool { return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' }

type expression struct {
	op, text    string
	value       any
	param       int
	left, right *expression
}
type definition struct {
	column  column
	primary bool
	def     *expression
}
type projection struct {
	expr  *expression
	alias string
}
type assignment struct {
	name string
	expr *expression
}
type ordering struct {
	name string
	desc bool
}
type statement struct {
	kind, table   string
	conditional   bool
	definitions   []definition
	primary       string
	columns       []string
	values        [][]*expression
	set           []assignment
	selects       []projection
	where         *expression
	order         []ordering
	limit, offset *expression
	params        int
}
type parser struct {
	tokens            []token
	at, params, depth int
	err               error
}

func (p *parser) peek() token { return p.tokens[min(p.at, len(p.tokens)-1)] }
func (p *parser) next() token {
	t := p.peek()
	if t.kind != "eof" {
		p.at++
	}
	return t
}
func (p *parser) take(s string) bool {
	t := p.peek()
	if !t.quoted && (t.kind == s || t.kind == "ident" && t.text == s) {
		p.next()
		return true
	}
	return false
}
func (p *parser) fail(message string) {
	if p.err == nil {
		p.err = fmt.Errorf("%w at byte %d: %s", ErrSyntax, p.peek().pos, message)
	}
}
func (p *parser) need(s string) {
	if !p.take(s) {
		p.fail("expected " + s)
	}
}
func validName(s string) bool {
	return len(s) > 0 && len(s) <= 63 && !strings.ContainsRune(s, 0) && utf8.ValidString(s)
}
func (p *parser) name() string {
	t := p.next()
	if t.kind != "ident" || !validName(t.text) {
		p.fail("expected identifier (1..63 bytes)")
		return ""
	}
	return t.text
}
func (p *parser) names() []string {
	var names []string
	for p.err == nil {
		names = append(names, p.name())
		if !p.take(",") {
			break
		}
	}
	return names
}
func parse(query string) (*statement, error) {
	tokens, err := lex(query)
	if err != nil {
		return nil, err
	}
	p := &parser{tokens: tokens}
	s := new(statement)
	switch {
	case p.take("create"):
		s.kind = "create"
		p.need("table")
		if p.take("if") {
			p.need("not")
			p.need("exists")
			s.conditional = true
		}
		s.table = p.name()
		p.need("(")
		for p.err == nil {
			if p.take("primary") {
				p.need("key")
				p.need("(")
				if s.primary != "" {
					p.fail("multiple primary keys")
				}
				s.primary = p.name()
				p.need(")")
			} else {
				d := definition{column: column{Name: p.name()}}
				switch p.name() {
				case "int", "integer", "bigint":
					d.column.Kind = "INTEGER"
				case "real", "float", "double":
					d.column.Kind = "REAL"
				case "text":
					d.column.Kind = "TEXT"
				case "blob":
					d.column.Kind = "BLOB"
				case "bool", "boolean":
					d.column.Kind = "BOOLEAN"
				default:
					p.fail("supported types: INTEGER, REAL, TEXT, BLOB, BOOLEAN")
				}
				nullSeen := false
				for p.err == nil {
					if p.take("primary") {
						p.need("key")
						if d.primary {
							p.fail("duplicate PRIMARY KEY")
						}
						d.primary = true
					} else if p.take("not") {
						p.need("null")
						if nullSeen {
							p.fail("duplicate null constraint")
						}
						nullSeen = true
						d.column.NotNull = true
					} else if p.take("null") {
						if nullSeen {
							p.fail("duplicate null constraint")
						}
						nullSeen = true
					} else if p.take("default") {
						if d.def != nil {
							p.fail("duplicate DEFAULT")
						}
						d.def = p.expr(5)
					} else {
						break
					}
				}
				s.definitions = append(s.definitions, d)
				if len(s.definitions) > 256 {
					p.fail("at most 256 columns")
				}
			}
			if !p.take(",") {
				break
			}
		}
		p.need(")")
	case p.take("drop"):
		s.kind = "drop"
		p.need("table")
		if p.take("if") {
			p.need("exists")
			s.conditional = true
		}
		s.table = p.name()
	case p.take("insert"):
		s.kind = "insert"
		p.need("into")
		s.table = p.name()
		if p.take("(") {
			s.columns = p.names()
			p.need(")")
		}
		p.need("values")
		for p.err == nil {
			p.need("(")
			var row []*expression
			for p.err == nil {
				row = append(row, p.expr(1))
				if !p.take(",") {
					break
				}
			}
			p.need(")")
			s.values = append(s.values, row)
			if !p.take(",") {
				break
			}
		}
	case p.take("update"):
		s.kind = "update"
		s.table = p.name()
		p.need("set")
		for p.err == nil {
			a := assignment{name: p.name()}
			p.need("=")
			a.expr = p.expr(1)
			s.set = append(s.set, a)
			if !p.take(",") {
				break
			}
		}
		if p.take("where") {
			s.where = p.expr(1)
		}
	case p.take("delete"):
		s.kind = "delete"
		p.need("from")
		s.table = p.name()
		if p.take("where") {
			s.where = p.expr(1)
		}
	case p.take("select"):
		s.kind = "select"
		for p.err == nil {
			var x *expression
			if p.take("*") {
				x = &expression{op: "star"}
			} else {
				x = p.expr(1)
			}
			item := projection{expr: x}
			if p.take("as") {
				item.alias = p.name()
			}
			s.selects = append(s.selects, item)
			if !p.take(",") {
				break
			}
		}
		if p.take("from") {
			s.table = p.name()
		}
		if p.take("where") {
			s.where = p.expr(1)
		}
		if p.take("order") {
			p.need("by")
			for p.err == nil {
				o := ordering{name: p.name()}
				if p.take("desc") {
					o.desc = true
				} else {
					p.take("asc")
				}
				s.order = append(s.order, o)
				if !p.take(",") {
					break
				}
			}
		}
		if p.take("limit") {
			s.limit = p.expr(5)
			if p.take("offset") {
				s.offset = p.expr(5)
			}
		}
	default:
		p.fail("expected CREATE TABLE, DROP TABLE, INSERT, SELECT, UPDATE or DELETE")
	}
	p.take(";")
	if p.peek().kind != "eof" {
		p.fail("expected end of statement")
	}
	s.params = p.params
	if p.err != nil {
		return nil, p.err
	}
	return s, nil
}

func precedence(t token) int {
	if t.quoted || t.kind == "string" || t.kind == "number" {
		return 0
	}
	s := t.text
	switch s {
	case "or":
		return 1
	case "and":
		return 2
	case "=", "!=", "<>", "<", "<=", ">", ">=", "is":
		return 4
	case "+", "-":
		return 5
	case "*", "/":
		return 6
	}
	return 0
}
func (p *parser) expr(minimum int) *expression {
	p.depth++
	defer func() { p.depth-- }()
	if p.depth > 64 {
		p.fail("expression nesting exceeds 64")
		return &expression{op: "literal"}
	}
	t := p.next()
	x := &expression{op: "literal"}
	switch {
	case t.kind == "number":
		x.value = p.number(t.text)
	case t.kind == "string":
		x.value = t.text
	case t.kind == "?":
		x.op = "param"
		x.param = p.params
		p.params++
	case t.kind == "(":
		x = p.expr(1)
		p.need(")")
	case t.kind == "+" || t.kind == "-":
		if p.peek().kind == "number" {
			x.value = p.number(t.text + p.next().text)
		} else {
			x = &expression{op: "unary" + t.text, left: p.expr(7)}
		}
	case t.kind == "ident":
		if !t.quoted {
			switch t.text {
			case "null":
				x.value = nil
			case "true":
				x.value = true
			case "false":
				x.value = false
			case "not":
				x = &expression{op: "not", left: p.expr(3)}
			case "count":
				if p.take("(") {
					p.need("*")
					p.need(")")
					x.op = "count"
				} else {
					x = &expression{op: "column", text: t.text}
				}
			default:
				x = &expression{op: "column", text: t.text}
			}
		} else {
			x = &expression{op: "column", text: t.text}
		}
	default:
		p.fail("expected expression")
	}
	for p.err == nil {
		op := p.peek()
		level := precedence(op)
		if level < minimum || level == 0 {
			break
		}
		p.next()
		if op.text == "is" {
			neg := p.take("not")
			p.need("null")
			name := "isnull"
			if neg {
				name = "notnull"
			}
			x = &expression{op: name, left: x}
		} else {
			x = &expression{op: op.text, left: x, right: p.expr(level + 1)}
		}
	}
	return x
}
func (p *parser) number(s string) any {
	if strings.ContainsAny(s, ".eE") {
		v, err := strconv.ParseFloat(s, 64)
		if err != nil {
			p.fail("invalid REAL literal")
		}
		return v
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		p.fail("INTEGER literal outside int64 range")
	}
	return v
}
