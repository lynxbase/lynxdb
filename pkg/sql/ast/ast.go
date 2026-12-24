// Package ast defines immutable SQL syntax tree nodes emitted by pkg/sql/parser.
//
// Every node records its half-open source span via Span() (lexer.Pos, lexer.Pos).
// Nodes carry no semantic resolution or type information.
package ast

import "github.com/lynxbase/lynxdb/pkg/sql/lexer"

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
	Start, End lexer.Pos
	Desc       bool
}

// Span returns the source span of o.
func (o OrderItem) Span() (lexer.Pos, lexer.Pos) { return o.Start, o.End }

// QueryStmt is a top-level or subquery SQL query with optional CTEs, ORDER BY,
// LIMIT, and OFFSET clauses.
type QueryStmt struct {
	With               []CTEDef
	Body               QueryBody
	OrderBy            []OrderItem
	OrderAllNullsFirst *bool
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

// SelectItem is one projection in a SELECT list.
type SelectItem struct {
	Expr        Expr          // nil when Star is true
	Alias       string        // optional output alias
	Table       []IdentPart   // optional qualifier for t.*
	Exclude     []string      // columns listed in * EXCLUDE (...)
	Replace     []ReplaceItem // replacements listed in * REPLACE (...)
	Start, End  lexer.Pos
	Star        bool
	AliasQuoted bool
}

// Span returns the source span of s.
func (s SelectItem) Span() (lexer.Pos, lexer.Pos) { return s.Start, s.End }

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
	Raw        string
	Value      int64
	Start, End lexer.Pos
	Overflow   bool // true if Raw exceeds int64 range
}

func (l *IntLit) Span() (lexer.Pos, lexer.Pos) { return l.Start, l.End }
func (*IntLit) isExpr()                        {}

// FloatLit is a decimal or scientific-notation numeric literal.
type FloatLit struct {
	Raw        string
	Value      float64
	Start, End lexer.Pos
}

func (l *FloatLit) Span() (lexer.Pos, lexer.Pos) { return l.Start, l.End }
func (*FloatLit) isExpr()                        {}

// StringLit is a string literal with escape sequences resolved.
type StringLit struct {
	Value      string
	Start, End lexer.Pos
}

func (l *StringLit) Span() (lexer.Pos, lexer.Pos) { return l.Start, l.End }
func (*StringLit) isExpr()                        {}

// BoolLit is a TRUE or FALSE boolean literal.
type BoolLit struct {
	Start, End lexer.Pos
	Value      bool
}

func (l *BoolLit) Span() (lexer.Pos, lexer.Pos) { return l.Start, l.End }
func (*BoolLit) isExpr()                        {}

// NullLit is a NULL literal.
type NullLit struct {
	Start, End lexer.Pos
}

func (l *NullLit) Span() (lexer.Pos, lexer.Pos) { return l.Start, l.End }
func (*NullLit) isExpr()                        {}

// TypedLit is a typed string literal such as TIMESTAMP '2025-09-23 00:00:00'
// or DATE '2025-01-01'.
type TypedLit struct {
	Type       string // uppercase type keyword, e.g. "TIMESTAMP", "DATE", "TIME"
	Value      string
	Start, End lexer.Pos
}

func (l *TypedLit) Span() (lexer.Pos, lexer.Pos) { return l.Start, l.End }
func (*TypedLit) isExpr()                        {}

// IntervalLit is an INTERVAL literal such as INTERVAL '5' MINUTE or INTERVAL 5 MINUTE.
type IntervalLit struct {
	Value      Expr
	Unit       string // uppercase unit when explicitly specified, e.g. "MINUTE"
	Start, End lexer.Pos
}

func (l *IntervalLit) Span() (lexer.Pos, lexer.Pos) { return l.Start, l.End }
func (*IntervalLit) isExpr()                        {}

// ArrayLit is an array literal: [e1, e2] or ARRAY[e1, e2].
type ArrayLit struct {
	Elems      []Expr
	Start, End lexer.Pos
}

func (l *ArrayLit) Span() (lexer.Pos, lexer.Pos) { return l.Start, l.End }
func (*ArrayLit) isExpr()                        {}

// ParamExpr is a query bind parameter: ?, $1, or $name.
type ParamExpr struct {
	Raw        string
	Name       string // non-empty for $name
	Index      int    // > 0 for $1, 0 for ? or $name
	Start, End lexer.Pos
}

func (p *ParamExpr) Span() (lexer.Pos, lexer.Pos) { return p.Start, p.End }
func (*ParamExpr) isExpr()                        {}

// IdentRef is a possibly qualified identifier reference (e.g. a, t.a, a.b.c, "a.b").
type IdentRef struct {
	Parts      []IdentPart
	Start, End lexer.Pos
}

func (r *IdentRef) Span() (lexer.Pos, lexer.Pos) { return r.Start, r.End }
func (*IdentRef) isExpr()                        {}

// StarExpr is a wildcard expression (* or t.*) inside an aggregate call such as COUNT(*).
type StarExpr struct {
	Table      []IdentPart
	Start, End lexer.Pos
}

func (s *StarExpr) Span() (lexer.Pos, lexer.Pos) { return s.Start, s.End }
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
	Expr       Expr
	Start, End lexer.Pos
	Op         UnaryOp
}

func (u *UnaryExpr) Span() (lexer.Pos, lexer.Pos) { return u.Start, u.End }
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
	Left       Expr
	Right      Expr
	Start, End lexer.Pos
	Op         BinaryOp
}

func (b *BinaryExpr) Span() (lexer.Pos, lexer.Pos) { return b.Start, b.End }
func (*BinaryExpr) isExpr()                        {}

// BetweenExpr represents Expr [NOT] BETWEEN [SYMMETRIC] Low AND High.
type BetweenExpr struct {
	Expr       Expr
	Low        Expr
	High       Expr
	Start, End lexer.Pos
	Not        bool
	Symmetric  bool
}

func (b *BetweenExpr) Span() (lexer.Pos, lexer.Pos) { return b.Start, b.End }
func (*BetweenExpr) isExpr()                        {}

// InExpr represents Expr [NOT] IN (list...) or Expr [NOT] IN (subquery).
type InExpr struct {
	Expr       Expr
	List       []Expr
	Subquery   *QueryStmt
	Start, End lexer.Pos
	Not        bool
}

func (i *InExpr) Span() (lexer.Pos, lexer.Pos) { return i.Start, i.End }
func (*InExpr) isExpr()                        {}

// LikeExpr represents Expr [NOT] LIKE/ILIKE Pattern [ESCAPE Escape].
type LikeExpr struct {
	Expr       Expr
	Pattern    Expr
	Escape     Expr
	Start, End lexer.Pos
	ILike      bool
	Not        bool
}

func (l *LikeExpr) Span() (lexer.Pos, lexer.Pos) { return l.Start, l.End }
func (*LikeExpr) isExpr()                        {}

// IsNullExpr represents Expr IS [NOT] NULL.
type IsNullExpr struct {
	Expr       Expr
	Start, End lexer.Pos
	Not        bool
}

func (i *IsNullExpr) Span() (lexer.Pos, lexer.Pos) { return i.Start, i.End }
func (*IsNullExpr) isExpr()                        {}

// IsBoolExpr represents Expr IS [NOT] TRUE|FALSE.
type IsBoolExpr struct {
	Expr       Expr
	Start, End lexer.Pos
	Value      bool
	Not        bool
}

func (i *IsBoolExpr) Span() (lexer.Pos, lexer.Pos) { return i.Start, i.End }
func (*IsBoolExpr) isExpr()                        {}

// SubscriptExpr represents Base[Index].
type SubscriptExpr struct {
	Base       Expr
	Index      Expr
	Start, End lexer.Pos
}

func (s *SubscriptExpr) Span() (lexer.Pos, lexer.Pos) { return s.Start, s.End }
func (*SubscriptExpr) isExpr()                        {}

// TupleExpr represents a parenthesized row tuple: (e1, e2, ...).
type TupleExpr struct {
	Elems      []Expr
	Start, End lexer.Pos
}

func (t *TupleExpr) Span() (lexer.Pos, lexer.Pos) { return t.Start, t.End }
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
	Operand    Expr
	Whens      []WhenClause
	Else       Expr
	Start, End lexer.Pos
}

func (c *CaseExpr) Span() (lexer.Pos, lexer.Pos) { return c.Start, c.End }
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
	Expr       Expr
	Type       TypeName
	Start, End lexer.Pos
	Try        bool
	Postfix    bool
}

func (c *CastExpr) Span() (lexer.Pos, lexer.Pos) { return c.Start, c.End }
func (*CastExpr) isExpr()                        {}

// JSONAccessExpr represents Base -> Path or Base ->> Path.
type JSONAccessExpr struct {
	Base       Expr
	Path       Expr
	Start, End lexer.Pos
	AsText     bool // true for ->>, false for ->
}

func (j *JSONAccessExpr) Span() (lexer.Pos, lexer.Pos) { return j.Start, j.End }
func (*JSONAccessExpr) isExpr()                        {}

// ExtractExpr represents EXTRACT(Field FROM Expr).
type ExtractExpr struct {
	Field      string // uppercase date/time field, e.g. "MINUTE", "YEAR"
	Expr       Expr
	Start, End lexer.Pos
}

func (e *ExtractExpr) Span() (lexer.Pos, lexer.Pos) { return e.Start, e.End }
func (*ExtractExpr) isExpr()                        {}

// CallExpr represents a function or aggregate invocation, with optional
// schema qualifier, DISTINCT, FILTER (WHERE ...), and WITHIN GROUP (ORDER BY ...).
type CallExpr struct {
	Name        string
	Qualifier   []IdentPart
	Args        []Expr
	NamedArgs   []NamedArg
	OrderBy     []OrderItem
	Filter      Expr
	Start, End  lexer.Pos
	Distinct    bool
	WithinGroup bool
}

func (c *CallExpr) Span() (lexer.Pos, lexer.Pos) { return c.Start, c.End }
func (*CallExpr) isExpr()                        {}

// ParamCallExpr represents ClickHouse-style parametric aggregates such as
// quantile(0.99)(latency_ms) or quantiles(0.5, 0.95, 0.99)(latency_ms).
type ParamCallExpr struct {
	Name       string
	Params     []Expr
	Args       []Expr
	Filter     Expr
	Start, End lexer.Pos
	Distinct   bool
}

func (p *ParamCallExpr) Span() (lexer.Pos, lexer.Pos) { return p.Start, p.End }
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
	Start, End lexer.Pos
}

func (w *WindowExpr) Span() (lexer.Pos, lexer.Pos) { return w.Start, w.End }
func (*WindowExpr) isExpr()                        {}

// MatchExpr represents full-text match syntax: MATCH(col, 'q' [, opts...]),
// MATCH_PHRASE(col, 'q' [, slop]), or col @@@ 'q'.
type MatchExpr struct {
	Column     Expr
	Query      Expr
	Options    []Expr
	NamedOpts  []NamedArg
	Start, End lexer.Pos
	Phrase     bool // true for MATCH_PHRASE
	Operator   bool // true for col @@@ q
}

func (m *MatchExpr) Span() (lexer.Pos, lexer.Pos) { return m.Start, m.End }
func (*MatchExpr) isExpr()                        {}

// BM25Expr represents BM25(col, 'q' [, k1, b]) or BM25(table.tableoid).
type BM25Expr struct {
	Column     Expr
	Query      Expr
	K1         Expr
	B          Expr
	Args       []Expr
	Start, End lexer.Pos
}

func (b *BM25Expr) Span() (lexer.Pos, lexer.Pos) { return b.Start, b.End }
func (*BM25Expr) isExpr()                        {}

// ScoreExpr represents SCORE() (or SCORE(arg...)).
type ScoreExpr struct {
	Args       []Expr
	Start, End lexer.Pos
}

func (s *ScoreExpr) Span() (lexer.Pos, lexer.Pos) { return s.Start, s.End }
func (*ScoreExpr) isExpr()                        {}

// ExistsExpr represents [NOT] EXISTS (subquery).
type ExistsExpr struct {
	Query      *QueryStmt
	Start, End lexer.Pos
	Not        bool
}

func (e *ExistsExpr) Span() (lexer.Pos, lexer.Pos) { return e.Start, e.End }
func (*ExistsExpr) isExpr()                        {}

// SubqueryExpr represents a scalar subquery expression: (SELECT ...).
type SubqueryExpr struct {
	Query      *QueryStmt
	Start, End lexer.Pos
}

func (s *SubqueryExpr) Span() (lexer.Pos, lexer.Pos) { return s.Start, s.End }
func (*SubqueryExpr) isExpr()                        {}
