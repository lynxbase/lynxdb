// Package ast defines immutable SQL syntax tree nodes emitted by pkg/sql/parser.
//
// Every node records its half-open source span via Span() (lexer.Pos, lexer.Pos).
// Nodes carry no semantic resolution or type information.
package ast

import "github.com/lynxbase/lynxdb/pkg/sql/lexer"

// compactSpan stores a half-open source range in 24 bytes instead of 48 bytes.
// MaxQueryBytes is 256 KiB, so 32-bit offsets, lines, and columns never overflow.
type compactSpan struct {
	startOff  int32
	startLine int32
	startCol  int32
	endOff    int32
	endLine   int32
	endCol    int32
}

// MakeSpan encodes start and end positions into a compactSpan.
func makeCompactSpan(start, end lexer.Pos) compactSpan {
	return compactSpan{
		startOff:  int32(start.Offset),
		startLine: int32(start.Line),
		startCol:  int32(start.Col),
		endOff:    int32(end.Offset),
		endLine:   int32(end.Line),
		endCol:    int32(end.Col),
	}
}

func (s compactSpan) unpack() (lexer.Pos, lexer.Pos) {
	return lexer.Pos{Offset: int(s.startOff), Line: int(s.startLine), Col: int(s.startCol)},
		lexer.Pos{Offset: int(s.endOff), Line: int(s.endLine), Col: int(s.endCol)}
}

// Statement is a top-level SQL statement.
type Statement interface {
	Span() (lexer.Pos, lexer.Pos)
	isStatement()
}

// QueryBody is the core query expression of a QueryStmt: *SelectBody,
// *SetOpBody, or a parenthesized *QueryStmt.
type QueryBody interface {
	Span() (lexer.Pos, lexer.Pos)
	isQueryBody()
}

// TableRef is a table source in a FROM clause or DESCRIBE target.
type TableRef interface {
	Span() (lexer.Pos, lexer.Pos)
	isTableRef()
}

// Expr is a SQL value or predicate expression.
type Expr interface {
	Span() (lexer.Pos, lexer.Pos)
	isExpr()
}

// MaterializedKind records an explicit CTE materialization hint.
type MaterializedKind uint8

const (
	MaterializedDefault MaterializedKind = iota
	MaterializedYes
	MaterializedNo
)

// CTEDef is a single WITH common table expression definition.
type CTEDef struct {
	Name         string
	Columns      []string
	Query        *QueryStmt
	Start, End   lexer.Pos
	Materialized MaterializedKind
}

// Span returns the source span of c.
func (c CTEDef) Span() (lexer.Pos, lexer.Pos) { return c.Start, c.End }

// OrderItem is one key in an ORDER BY list.
type OrderItem struct {
	Expr       Expr
	NullsFirst *bool // nil if unspecified; true for NULLS FIRST, false for NULLS LAST
	span       compactSpan
	Desc       bool
}

// SetSpan sets the source span of o.
func (o *OrderItem) SetSpan(start, end lexer.Pos) { o.span = makeCompactSpan(start, end) }

// Span returns the source span of o.
func (o OrderItem) Span() (lexer.Pos, lexer.Pos) { return o.span.unpack() }

// QueryStmt is a top-level or subquery SQL query with optional CTEs, ORDER BY,
// LIMIT, and OFFSET clauses.
type QueryStmt struct {
	With               []CTEDef
	Body               QueryBody
	OrderBy            []OrderItem
	OrderAllNullsFirst *bool
	LimitBy            []Expr
	LimitByCount       Expr
	LimitByOffset      Expr
	Limit              Expr
	Offset             Expr
	Start, End         lexer.Pos
	Recursive          bool
	OrderAll           bool
	OrderAllDesc       bool
}

func (q *QueryStmt) Span() (lexer.Pos, lexer.Pos) { return q.Start, q.End }
func (*QueryStmt) isStatement()                   {}
func (*QueryStmt) isQueryBody()                   {}

// IdentPart is one segment of a multipart identifier. Quoted distinguishes
// quoted single segments ("a.b") from unquoted dotted paths (a.b).
type IdentPart struct {
	Name   string
	Quoted bool
}

// ReplaceItem is a single entry inside * REPLACE (expr AS alias, ...).
type ReplaceItem struct {
	Expr       Expr
	Alias      string
	Start, End lexer.Pos
}

// StarSpec holds optional qualifier, EXCLUDE, and REPLACE modifiers for a
// wildcard projection (t.*, * EXCLUDE (...), * REPLACE (...)).
type StarSpec struct {
	Table   []IdentPart
	Exclude []string
	Replace []ReplaceItem
}

// SelectItem is one projection in a SELECT list.
type SelectItem struct {
	Expr        Expr      // nil when Star is true
	Alias       string    // optional output alias
	StarSpec    *StarSpec // non-nil for qualified or EXCLUDE/REPLACE wildcards
	span        compactSpan
	Star        bool
	AliasQuoted bool
}

// SetSpan sets the source span of s.
func (s *SelectItem) SetSpan(start, end lexer.Pos) { s.span = makeCompactSpan(start, end) }

// Span returns the source span of s.
func (s SelectItem) Span() (lexer.Pos, lexer.Pos) { return s.span.unpack() }

// NamedWindow is a WINDOW w AS (...) definition.
type NamedWindow struct {
	Name       string
	Spec       WindowSpec
	Start, End lexer.Pos
}

// SelectBody represents a SELECT query block.
type SelectBody struct {
	DistinctOn []Expr
	Targets    []SelectItem
	From       []TableRef
	Where      Expr
	GroupBy    []Expr
	Having     Expr
	Windows    []NamedWindow
	Qualify    Expr
	Start, End lexer.Pos
	Distinct   bool
	GroupAll   bool
}

func (s *SelectBody) Span() (lexer.Pos, lexer.Pos) { return s.Start, s.End }
func (*SelectBody) isQueryBody()                   {}

// SetOpKind identifies a set operation between two query bodies.
type SetOpKind uint8

const (
	SetUnion SetOpKind = iota + 1
	SetIntersect
	SetExcept
)

func (k SetOpKind) String() string {
	switch k {
	case SetUnion:
		return "UNION"
	case SetIntersect:
		return "INTERSECT"
	case SetExcept:
		return "EXCEPT"
	default:
		return ""
	}
}

// SetOpBody combines two query bodies with UNION, INTERSECT, or EXCEPT.
type SetOpBody struct {
	Left       QueryBody
	Right      QueryBody
	Start, End lexer.Pos
	Op         SetOpKind
	All        bool
}

func (s *SetOpBody) Span() (lexer.Pos, lexer.Pos) { return s.Start, s.End }
func (*SetOpBody) isQueryBody()                   {}

// ExplainStmt represents EXPLAIN [ANALYZE] [FORMAT ...] <stmt>.
type ExplainStmt struct {
	Format     string // "", "text", "json"
	Stmt       Statement
	Start, End lexer.Pos
	Analyze    bool
}

func (e *ExplainStmt) Span() (lexer.Pos, lexer.Pos) { return e.Start, e.End }
func (*ExplainStmt) isStatement()                   {}

// ShowTablesStmt represents SHOW TABLES [LIKE '...'].
type ShowTablesStmt struct {
	Like       string
	Start, End lexer.Pos
}

func (s *ShowTablesStmt) Span() (lexer.Pos, lexer.Pos) { return s.Start, s.End }
func (*ShowTablesStmt) isStatement()                   {}

// DescribeStmt represents DESCRIBE [TABLE] <target>.
type DescribeStmt struct {
	Target     TableRef
	Start, End lexer.Pos
}

func (d *DescribeStmt) Span() (lexer.Pos, lexer.Pos) { return d.Start, d.End }
func (*DescribeStmt) isStatement()                   {}

// SystemFlushLogsStmt represents SYSTEM FLUSH LOGS.
type SystemFlushLogsStmt struct {
	Start, End lexer.Pos
}

func (s *SystemFlushLogsStmt) Span() (lexer.Pos, lexer.Pos) { return s.Start, s.End }
func (*SystemFlushLogsStmt) isStatement()                   {}

// TableName is a named table reference (including dotted or glob names such as
// logs, otel_logs, or app-*).
type TableName struct {
	Parts      []IdentPart
	Alias      string
	Columns    []string
	Start, End lexer.Pos
}

func (t *TableName) Span() (lexer.Pos, lexer.Pos) { return t.Start, t.End }
func (*TableName) isTableRef()                    {}

// NamedArg is a key = val or key => val argument in a table or scalar function.
type NamedArg struct {
	Name       string
	Value      Expr
	Start, End lexer.Pos
}

// TableFunc is a table-valued function call such as s3(...), parquet(...),
// iceberg(...), or ndjson(...).
type TableFunc struct {
	Name       string
	Args       []Expr
	NamedArgs  []NamedArg
	Alias      string
	Columns    []string
	Start, End lexer.Pos
}

func (t *TableFunc) Span() (lexer.Pos, lexer.Pos) { return t.Start, t.End }
func (*TableFunc) isTableRef()                    {}

// SubqueryRef is a derived table: (SELECT ...) [AS] alias [(col1, col2)].
type SubqueryRef struct {
	Query      *QueryStmt
	Alias      string
	Columns    []string
	Start, End lexer.Pos
}

func (s *SubqueryRef) Span() (lexer.Pos, lexer.Pos) { return s.Start, s.End }
func (*SubqueryRef) isTableRef()                    {}

// JoinKind identifies a SQL JOIN type.
type JoinKind uint8

const (
	JoinInner JoinKind = iota + 1
	JoinLeft
	JoinRight
	JoinFull
	JoinCross
	JoinSemi
	JoinAnti
	JoinRightSemi
	JoinRightAnti
)

func (k JoinKind) String() string {
	switch k {
	case JoinInner:
		return "INNER"
	case JoinLeft:
		return "LEFT"
	case JoinRight:
		return "RIGHT"
	case JoinFull:
		return "FULL"
	case JoinCross:
		return "CROSS"
	case JoinSemi:
		return "SEMI"
	case JoinAnti:
		return "ANTI"
	case JoinRightSemi:
		return "RIGHT SEMI"
	case JoinRightAnti:
		return "RIGHT ANTI"
	default:
		return ""
	}
}

// JoinRef is a JOIN between two table references.
type JoinRef struct {
	Left       TableRef
	Right      TableRef
	On         Expr
	Using      []string
	Start, End lexer.Pos
	Kind       JoinKind
	Natural    bool
}

func (j *JoinRef) Span() (lexer.Pos, lexer.Pos) { return j.Start, j.End }
func (*JoinRef) isTableRef()                    {}

// IntLit is an integer or hexadecimal numeric literal.
type IntLit struct {
	Raw      string
	Value    int64
	span     compactSpan
	Overflow bool // true if Raw exceeds int64 range
}

// SetSpan sets the source span of l.
func (l *IntLit) SetSpan(start, end lexer.Pos) { l.span = makeCompactSpan(start, end) }
func (l *IntLit) Span() (lexer.Pos, lexer.Pos) { return l.span.unpack() }
func (*IntLit) isExpr()                        {}

// FloatLit is a decimal or scientific-notation numeric literal.
type FloatLit struct {
	Raw   string
	Value float64
	span  compactSpan
}

// SetSpan sets the source span of l.
func (l *FloatLit) SetSpan(start, end lexer.Pos) { l.span = makeCompactSpan(start, end) }
func (l *FloatLit) Span() (lexer.Pos, lexer.Pos) { return l.span.unpack() }
func (*FloatLit) isExpr()                        {}

// StringLit is a string literal with escape sequences resolved.
type StringLit struct {
	Value string
	span  compactSpan
}

// SetSpan sets the source span of l.
func (l *StringLit) SetSpan(start, end lexer.Pos) { l.span = makeCompactSpan(start, end) }
func (l *StringLit) Span() (lexer.Pos, lexer.Pos) { return l.span.unpack() }
func (*StringLit) isExpr()                        {}

// BoolLit is a TRUE or FALSE boolean literal.
type BoolLit struct {
	span  compactSpan
	Value bool
}

// SetSpan sets the source span of l.
func (l *BoolLit) SetSpan(start, end lexer.Pos) { l.span = makeCompactSpan(start, end) }
func (l *BoolLit) Span() (lexer.Pos, lexer.Pos) { return l.span.unpack() }
func (*BoolLit) isExpr()                        {}

// NullLit is a NULL literal.
type NullLit struct {
	span compactSpan
}

// SetSpan sets the source span of l.
func (l *NullLit) SetSpan(start, end lexer.Pos) { l.span = makeCompactSpan(start, end) }
func (l *NullLit) Span() (lexer.Pos, lexer.Pos) { return l.span.unpack() }
func (*NullLit) isExpr()                        {}

// TypedLit is a typed string literal such as TIMESTAMP '2025-09-23 00:00:00'
// or DATE '2025-01-01'.
type TypedLit struct {
	Type  string // uppercase type keyword, e.g. "TIMESTAMP", "DATE", "TIME"
	Value string
	span  compactSpan
}

// SetSpan sets the source span of l.
func (l *TypedLit) SetSpan(start, end lexer.Pos) { l.span = makeCompactSpan(start, end) }
func (l *TypedLit) Span() (lexer.Pos, lexer.Pos) { return l.span.unpack() }
func (*TypedLit) isExpr()                        {}

// IntervalLit is an INTERVAL literal such as INTERVAL '5' MINUTE or INTERVAL 5 MINUTE.
type IntervalLit struct {
	Value Expr
	Unit  string // uppercase unit when explicitly specified, e.g. "MINUTE"
	span  compactSpan
}

// SetSpan sets the source span of l.
func (l *IntervalLit) SetSpan(start, end lexer.Pos) { l.span = makeCompactSpan(start, end) }
func (l *IntervalLit) Span() (lexer.Pos, lexer.Pos) { return l.span.unpack() }
func (*IntervalLit) isExpr()                        {}

// ArrayLit is an array literal: [e1, e2] or ARRAY[e1, e2].
type ArrayLit struct {
	Elems []Expr
	span  compactSpan
}

// SetSpan sets the source span of l.
func (l *ArrayLit) SetSpan(start, end lexer.Pos) { l.span = makeCompactSpan(start, end) }
func (l *ArrayLit) Span() (lexer.Pos, lexer.Pos) { return l.span.unpack() }
func (*ArrayLit) isExpr()                        {}

// ParamExpr is a query bind parameter: ?, $1, or $name.
type ParamExpr struct {
	Raw   string
	Name  string // non-empty for $name
	Index int    // > 0 for $1, 0 for ? or $name
	span  compactSpan
}

// SetSpan sets the source span of p.
func (p *ParamExpr) SetSpan(start, end lexer.Pos) { p.span = makeCompactSpan(start, end) }
func (p *ParamExpr) Span() (lexer.Pos, lexer.Pos) { return p.span.unpack() }
func (*ParamExpr) isExpr()                        {}

// IdentRef is a possibly qualified identifier reference (e.g. a, t.a, a.b.c, "a.b").
type IdentRef struct {
	Parts []IdentPart
	span  compactSpan
}

// SetSpan sets the source span of r.
func (r *IdentRef) SetSpan(start, end lexer.Pos) { r.span = makeCompactSpan(start, end) }
func (r *IdentRef) Span() (lexer.Pos, lexer.Pos) { return r.span.unpack() }
func (*IdentRef) isExpr()                        {}

// StarExpr is a wildcard expression (* or t.*) inside an aggregate call such as COUNT(*).
type StarExpr struct {
	Table []IdentPart
	span  compactSpan
}

// SetSpan sets the source span of s.
func (s *StarExpr) SetSpan(start, end lexer.Pos) { s.span = makeCompactSpan(start, end) }
func (s *StarExpr) Span() (lexer.Pos, lexer.Pos) { return s.span.unpack() }
func (*StarExpr) isExpr()                        {}

// UnaryOp identifies a prefix unary operator.
type UnaryOp uint8

const (
	UnaryPlus UnaryOp = iota + 1
	UnaryMinus
	UnaryNot
)

func (op UnaryOp) String() string {
	switch op {
	case UnaryPlus:
		return "+"
	case UnaryMinus:
		return "-"
	case UnaryNot:
		return "NOT"
	default:
		return ""
	}
}

// UnaryExpr applies a prefix operator (+, -, NOT) to Expr.
type UnaryExpr struct {
	Expr Expr
	span compactSpan
	Op   UnaryOp
}

// SetSpan sets the source span of u.
func (u *UnaryExpr) SetSpan(start, end lexer.Pos) { u.span = makeCompactSpan(start, end) }
func (u *UnaryExpr) Span() (lexer.Pos, lexer.Pos) { return u.span.unpack() }
func (*UnaryExpr) isExpr()                        {}

// BinaryOp identifies an infix binary operator.
type BinaryOp uint8

const (
	OpOr BinaryOp = iota + 1
	OpAnd
	OpEq
	OpNotEq
	OpLt
	OpLe
	OpGt
	OpGe
	OpNullSafeEq
	OpDistinctFrom
	OpNotDistinctFrom
	OpRegexMatch
	OpRegexNotMatch
	OpRegexIMatch
	OpRegexINotMatch
	OpAtAt
	OpConcat
	OpHashHash
	OpAdd
	OpSub
	OpMul
	OpDiv
	OpMod
)

func (op BinaryOp) String() string {
	switch op {
	case OpOr:
		return "OR"
	case OpAnd:
		return "AND"
	case OpEq:
		return "="
	case OpNotEq:
		return "!="
	case OpLt:
		return "<"
	case OpLe:
		return "<="
	case OpGt:
		return ">"
	case OpGe:
		return ">="
	case OpNullSafeEq:
		return "<=>"
	case OpDistinctFrom:
		return "IS DISTINCT FROM"
	case OpNotDistinctFrom:
		return "IS NOT DISTINCT FROM"
	case OpRegexMatch:
		return "~"
	case OpRegexNotMatch:
		return "!~"
	case OpRegexIMatch:
		return "~*"
	case OpRegexINotMatch:
		return "!~*"
	case OpAtAt:
		return "@@"
	case OpConcat:
		return "||"
	case OpHashHash:
		return "##"
	case OpAdd:
		return "+"
	case OpSub:
		return "-"
	case OpMul:
		return "*"
	case OpDiv:
		return "/"
	case OpMod:
		return "%"
	default:
		return ""
	}
}

// BinaryExpr applies an infix binary operator to Left and Right.
type BinaryExpr struct {
	Left  Expr
	Right Expr
	span  compactSpan
	Op    BinaryOp
}

// SetSpan sets the source span of b.
func (b *BinaryExpr) SetSpan(start, end lexer.Pos) { b.span = makeCompactSpan(start, end) }
func (b *BinaryExpr) Span() (lexer.Pos, lexer.Pos) { return b.span.unpack() }
func (*BinaryExpr) isExpr()                        {}

// BetweenExpr represents Expr [NOT] BETWEEN [SYMMETRIC] Low AND High.
type BetweenExpr struct {
	Expr      Expr
	Low       Expr
	High      Expr
	span      compactSpan
	Not       bool
	Symmetric bool
}

// SetSpan sets the source span of b.
func (b *BetweenExpr) SetSpan(start, end lexer.Pos) { b.span = makeCompactSpan(start, end) }
func (b *BetweenExpr) Span() (lexer.Pos, lexer.Pos) { return b.span.unpack() }
func (*BetweenExpr) isExpr()                        {}

// InExpr represents Expr [NOT] IN (list...) or Expr [NOT] IN (subquery).
type InExpr struct {
	Expr     Expr
	List     []Expr
	Subquery *QueryStmt
	span     compactSpan
	Not      bool
}

// SetSpan sets the source span of i.
func (i *InExpr) SetSpan(start, end lexer.Pos) { i.span = makeCompactSpan(start, end) }
func (i *InExpr) Span() (lexer.Pos, lexer.Pos) { return i.span.unpack() }
func (*InExpr) isExpr()                        {}

// LikeExpr represents Expr [NOT] LIKE/ILIKE Pattern [ESCAPE Escape].
type LikeExpr struct {
	Expr    Expr
	Pattern Expr
	Escape  Expr
	span    compactSpan
	ILike   bool
	Not     bool
}

// SetSpan sets the source span of l.
func (l *LikeExpr) SetSpan(start, end lexer.Pos) { l.span = makeCompactSpan(start, end) }
func (l *LikeExpr) Span() (lexer.Pos, lexer.Pos) { return l.span.unpack() }
func (*LikeExpr) isExpr()                        {}

// IsNullExpr represents Expr IS [NOT] NULL.
type IsNullExpr struct {
	Expr Expr
	span compactSpan
	Not  bool
}

// SetSpan sets the source span of i.
func (i *IsNullExpr) SetSpan(start, end lexer.Pos) { i.span = makeCompactSpan(start, end) }
func (i *IsNullExpr) Span() (lexer.Pos, lexer.Pos) { return i.span.unpack() }
func (*IsNullExpr) isExpr()                        {}

// IsBoolExpr represents Expr IS [NOT] TRUE|FALSE.
type IsBoolExpr struct {
	Expr  Expr
	span  compactSpan
	Value bool
	Not   bool
}

// SetSpan sets the source span of i.
func (i *IsBoolExpr) SetSpan(start, end lexer.Pos) { i.span = makeCompactSpan(start, end) }
func (i *IsBoolExpr) Span() (lexer.Pos, lexer.Pos) { return i.span.unpack() }
func (*IsBoolExpr) isExpr()                        {}

// SubscriptExpr represents Base[Index].
type SubscriptExpr struct {
	Base  Expr
	Index Expr
	span  compactSpan
}

// SetSpan sets the source span of s.
func (s *SubscriptExpr) SetSpan(start, end lexer.Pos) { s.span = makeCompactSpan(start, end) }
func (s *SubscriptExpr) Span() (lexer.Pos, lexer.Pos) { return s.span.unpack() }
func (*SubscriptExpr) isExpr()                        {}

// TupleExpr represents a parenthesized row tuple: (e1, e2, ...).
type TupleExpr struct {
	Elems []Expr
	span  compactSpan
}

// SetSpan sets the source span of t.
func (t *TupleExpr) SetSpan(start, end lexer.Pos) { t.span = makeCompactSpan(start, end) }
func (t *TupleExpr) Span() (lexer.Pos, lexer.Pos) { return t.span.unpack() }
func (*TupleExpr) isExpr()                        {}

// WhenClause is a single WHEN Cond THEN Result branch in a CaseExpr.
type WhenClause struct {
	Cond       Expr
	Result     Expr
	Start, End lexer.Pos
}

// CaseExpr represents both simple (CASE Operand WHEN ...) and searched
// (CASE WHEN ...) expressions.
type CaseExpr struct {
	Operand Expr
	Whens   []WhenClause
	Else    Expr
	span    compactSpan
}

// SetSpan sets the source span of c.
func (c *CaseExpr) SetSpan(start, end lexer.Pos) { c.span = makeCompactSpan(start, end) }
func (c *CaseExpr) Span() (lexer.Pos, lexer.Pos) { return c.span.unpack() }
func (*CaseExpr) isExpr()                        {}

// TypeName describes a SQL data type in CAST, TRY_CAST, or :: expressions.
type TypeName struct {
	Name       string   // e.g. "INT", "VARCHAR", "DECIMAL", "TIMESTAMP_NS", "DOUBLE PRECISION"
	Params     []string // optional type parameters, e.g. ["10", "2"]
	Start, End lexer.Pos
	Array      bool // true for trailing []
}

// CastExpr represents CAST(Expr AS Type), TRY_CAST(Expr AS Type), or Expr::Type.
type CastExpr struct {
	Expr    Expr
	Type    TypeName
	span    compactSpan
	Try     bool
	Postfix bool
}

// SetSpan sets the source span of c.
func (c *CastExpr) SetSpan(start, end lexer.Pos) { c.span = makeCompactSpan(start, end) }
func (c *CastExpr) Span() (lexer.Pos, lexer.Pos) { return c.span.unpack() }
func (*CastExpr) isExpr()                        {}

// JSONAccessExpr represents Base -> Path or Base ->> Path.
type JSONAccessExpr struct {
	Base   Expr
	Path   Expr
	span   compactSpan
	AsText bool // true for ->>, false for ->
}

// SetSpan sets the source span of j.
func (j *JSONAccessExpr) SetSpan(start, end lexer.Pos) { j.span = makeCompactSpan(start, end) }
func (j *JSONAccessExpr) Span() (lexer.Pos, lexer.Pos) { return j.span.unpack() }
func (*JSONAccessExpr) isExpr()                        {}

// ExtractExpr represents EXTRACT(Field FROM Expr).
type ExtractExpr struct {
	Field string // uppercase date/time field, e.g. "MINUTE", "YEAR"
	Expr  Expr
	span  compactSpan
}

// SetSpan sets the source span of e.
func (e *ExtractExpr) SetSpan(start, end lexer.Pos) { e.span = makeCompactSpan(start, end) }
func (e *ExtractExpr) Span() (lexer.Pos, lexer.Pos) { return e.span.unpack() }
func (*ExtractExpr) isExpr()                        {}

// CallExtra holds less common clauses on a CallExpr so ordinary function calls
// remain compact (80 bytes, 48 bytes pointer prefix).
type CallExtra struct {
	Qualifier   []IdentPart
	NamedArgs   []NamedArg
	OrderBy     []OrderItem
	Filter      Expr
	WithinGroup bool
}

// CallExpr represents a function or aggregate invocation, with optional
// schema qualifier, DISTINCT, FILTER (WHERE ...), and WITHIN GROUP (ORDER BY ...).
type CallExpr struct {
	Name     string
	Args     []Expr
	Extra    *CallExtra
	span     compactSpan
	Distinct bool
}

// SetSpan sets the source span of c.
func (c *CallExpr) SetSpan(start, end lexer.Pos) { c.span = makeCompactSpan(start, end) }
func (c *CallExpr) Span() (lexer.Pos, lexer.Pos) { return c.span.unpack() }
func (*CallExpr) isExpr()                        {}

// Filter returns the FILTER (WHERE ...) predicate, or nil if absent.
func (c *CallExpr) Filter() Expr {
	if c.Extra == nil {
		return nil
	}
	return c.Extra.Filter
}

// OrderBy returns the in-call or WITHIN GROUP ORDER BY items, or nil if absent.
func (c *CallExpr) OrderBy() []OrderItem {
	if c.Extra == nil {
		return nil
	}
	return c.Extra.OrderBy
}

// WithinGroup reports whether OrderBy came from WITHIN GROUP (ORDER BY ...).
func (c *CallExpr) WithinGroup() bool {
	return c.Extra != nil && c.Extra.WithinGroup
}

// Qualifier returns the optional schema/namespace prefix (e.g. paradedb.regex).
func (c *CallExpr) Qualifier() []IdentPart {
	if c.Extra == nil {
		return nil
	}
	return c.Extra.Qualifier
}

// NamedArgs returns any key => val arguments on the call.
func (c *CallExpr) NamedArgs() []NamedArg {
	if c.Extra == nil {
		return nil
	}
	return c.Extra.NamedArgs
}

// ParamCallExpr represents ClickHouse-style parametric aggregates such as
// quantile(0.99)(latency_ms) or quantiles(0.5, 0.95, 0.99)(latency_ms).
type ParamCallExpr struct {
	Name     string
	Params   []Expr
	Args     []Expr
	Filter   Expr
	span     compactSpan
	Distinct bool
}

// SetSpan sets the source span of p.
func (p *ParamCallExpr) SetSpan(start, end lexer.Pos) { p.span = makeCompactSpan(start, end) }
func (p *ParamCallExpr) Span() (lexer.Pos, lexer.Pos) { return p.span.unpack() }
func (*ParamCallExpr) isExpr()                        {}

// FrameUnit identifies the unit of a window frame.
type FrameUnit uint8

const (
	FrameRows FrameUnit = iota + 1
	FrameRange
	FrameGroups
)

func (u FrameUnit) String() string {
	switch u {
	case FrameRows:
		return "ROWS"
	case FrameRange:
		return "RANGE"
	case FrameGroups:
		return "GROUPS"
	default:
		return ""
	}
}

// FrameBoundKind identifies one boundary of a window frame.
type FrameBoundKind uint8

const (
	BoundUnboundedPreceding FrameBoundKind = iota + 1
	BoundPreceding
	BoundCurrentRow
	BoundFollowing
	BoundUnboundedFollowing
)

// FrameBound is a start or end bound of a WindowFrame.
type FrameBound struct {
	Offset Expr // non-nil for BoundPreceding and BoundFollowing
	Kind   FrameBoundKind
}

// WindowFrame is a ROWS/RANGE/GROUPS frame specification inside OVER (...).
type WindowFrame struct {
	StartBound FrameBound
	EndBound   *FrameBound
	Start, End lexer.Pos
	Unit       FrameUnit
}

// WindowSpec defines PARTITION BY, ORDER BY, and frame clauses for OVER (...).
type WindowSpec struct {
	RefName     string
	PartitionBy []Expr
	OrderBy     []OrderItem
	Frame       *WindowFrame
	Start, End  lexer.Pos
}

// WindowExpr applies an OVER clause to a function or parametric call.
type WindowExpr struct {
	Call       Expr // *CallExpr or *ParamCallExpr
	WindowName string
	Spec       *WindowSpec
	span       compactSpan
}

// SetSpan sets the source span of w.
func (w *WindowExpr) SetSpan(start, end lexer.Pos) { w.span = makeCompactSpan(start, end) }
func (w *WindowExpr) Span() (lexer.Pos, lexer.Pos) { return w.span.unpack() }
func (*WindowExpr) isExpr()                        {}

// MatchExpr represents full-text match syntax: MATCH(col, 'q' [, opts...]),
// MATCH_PHRASE(col, 'q' [, slop]), or col @@@ 'q'.
type MatchExpr struct {
	Column    Expr
	Query     Expr
	Options   []Expr
	NamedOpts []NamedArg
	span      compactSpan
	Phrase    bool // true for MATCH_PHRASE
	Operator  bool // true for col @@@ q
}

// SetSpan sets the source span of m.
func (m *MatchExpr) SetSpan(start, end lexer.Pos) { m.span = makeCompactSpan(start, end) }
func (m *MatchExpr) Span() (lexer.Pos, lexer.Pos) { return m.span.unpack() }
func (*MatchExpr) isExpr()                        {}

// BM25Expr represents BM25(col, 'q' [, k1, b]) or BM25(table.tableoid).
type BM25Expr struct {
	Column Expr
	Query  Expr
	K1     Expr
	B      Expr
	Args   []Expr
	span   compactSpan
}

// SetSpan sets the source span of b.
func (b *BM25Expr) SetSpan(start, end lexer.Pos) { b.span = makeCompactSpan(start, end) }
func (b *BM25Expr) Span() (lexer.Pos, lexer.Pos) { return b.span.unpack() }
func (*BM25Expr) isExpr()                        {}

// ScoreExpr represents SCORE() (or SCORE(arg...)).
type ScoreExpr struct {
	Args []Expr
	span compactSpan
}

// SetSpan sets the source span of s.
func (s *ScoreExpr) SetSpan(start, end lexer.Pos) { s.span = makeCompactSpan(start, end) }
func (s *ScoreExpr) Span() (lexer.Pos, lexer.Pos) { return s.span.unpack() }
func (*ScoreExpr) isExpr()                        {}

// ExistsExpr represents [NOT] EXISTS (subquery).
type ExistsExpr struct {
	Query *QueryStmt
	span  compactSpan
	Not   bool
}

// SetSpan sets the source span of e.
func (e *ExistsExpr) SetSpan(start, end lexer.Pos) { e.span = makeCompactSpan(start, end) }
func (e *ExistsExpr) Span() (lexer.Pos, lexer.Pos) { return e.span.unpack() }
func (*ExistsExpr) isExpr()                        {}

// SubqueryExpr represents a scalar subquery expression: (SELECT ...).
type SubqueryExpr struct {
	Query *QueryStmt
	span  compactSpan
}

// SetSpan sets the source span of s.
func (s *SubqueryExpr) SetSpan(start, end lexer.Pos) { s.span = makeCompactSpan(start, end) }
func (s *SubqueryExpr) Span() (lexer.Pos, lexer.Pos) { return s.span.unpack() }
func (*SubqueryExpr) isExpr()                        {}

// LambdaExpr represents an arrow lambda expression inside a function argument:
// x -> body, (x) -> body, or (x, y) -> body.
type LambdaExpr struct {
	Params []string
	Body   Expr
	span   compactSpan
}

// SetSpan sets the source span of l.
func (l *LambdaExpr) SetSpan(start, end lexer.Pos) { l.span = makeCompactSpan(start, end) }
func (l *LambdaExpr) Span() (lexer.Pos, lexer.Pos) { return l.span.unpack() }
func (*LambdaExpr) isExpr()                        {}
