package ir

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// TimeColumn is the column that holds an event's timestamp.
const TimeColumn = "_time"

// RawColumn is the column that holds an event's original text.
const RawColumn = "_raw"

// Plan is a compiled query: a tree of logical operators.
type Plan struct {
	Root Node
	// Optimized marks plans produced by opt.Optimize so execution-time
	// snapshot-guarded rewrites leave unoptimized logical plans untouched.
	Optimized bool
}

// WithRoot returns a shallow copy of p with Root replaced, preserving metadata
// such as Optimized.
func (p *Plan) WithRoot(root Node) *Plan {
	return &Plan{Root: root, Optimized: p != nil && p.Optimized}
}

// Schema returns the output schema of the plan.
func (p *Plan) Schema() Schema { return p.Root.Schema() }

// Node is a logical operator. Operators are immutable values: rewrites build
// new nodes with WithInputs instead of mutating shared ones.
type Node interface {
	// Inputs returns the operator's input operators in order.
	Inputs() []Node
	// WithInputs returns a shallow copy of the operator reading from the
	// given inputs; len(inputs) must equal len(Inputs()).
	WithInputs(inputs []Node) Node
	// Schema returns the operator's output schema.
	Schema() Schema
	// Label renders a one-line description for EXPLAIN.
	Label() string
	isNode()
}

// unary is implemented by operators with exactly one input, so traversals
// can reach it without allocating an input slice.
type unary interface {
	input() Node
}

// AppendInputs appends the inputs of n to dst, in the order Inputs returns
// them.
func AppendInputs(dst []Node, n Node) []Node {
	if u, ok := n.(unary); ok {
		return append(dst, u.input())
	}
	return append(dst, n.Inputs()...)
}

// DeriveSchema returns the output schema of n computed from the output
// schemas of its inputs, given in input order; it equals n.Schema() and
// lets a caller that already knows the input schemas avoid recomputing
// them.
func DeriveSchema(n Node, inputs ...Schema) Schema {
	switch x := n.(type) {
	case *Hide, *Filter, *Sort, *Limit, *TopN, *Reverse, *Dedup:
		return inputs[0]
	case *Project:
		return x.schemaFrom(inputs[0])
	case *RenameColumns:
		return x.schemaFrom(inputs[0])
	case *Compute:
		return x.schemaFrom(inputs[0])
	case *Window:
		return x.schemaFrom(inputs[0])
	case *Extract:
		return x.schemaFrom(inputs[0])
	case *Patterns:
		return x.schemaFrom(inputs[0])
	case *Unnest:
		return x.schemaFrom(inputs[0])
	case *FlattenObject:
		return x.schemaFrom(inputs[0])
	case *FillNull:
		return x.schemaFrom(inputs[0])
	case *Totals:
		return x.schemaFrom(inputs[0])
	case *CombineValues:
		return x.schemaFrom(inputs[0])
	case *ChartSeries:
		return x.schemaFrom(inputs[0])
	case *Join:
		return x.schemaFrom(inputs[0], inputs[1])
	case *ZipColumns:
		return x.schemaFrom(inputs[0], inputs[1])
	case *Union:
		return UnionSchemas(inputs...)
	case *With:
		return inputs[len(inputs)-1]
	}
	return n.Schema()
}

func one(inputs []Node, op string) Node {
	if len(inputs) != 1 {
		panic(fmt.Sprintf("ir: %s takes 1 input, got %d", op, len(inputs)))
	}
	return inputs[0]
}

// Source names a dataset a Scan reads. A Pattern name may contain '*'.
type Source struct {
	Name    string
	Pattern bool
}

// TableFunc describes an external table-valued function source such as s3(),
// parquet(), iceberg(), or ndjson().
type TableFunc struct {
	Name    string // "s3", "parquet", "iceberg", "ndjson"
	URI     string
	Options map[string]string
}

// Scan reads events from one or more sources. Sources empty means the
// execution environment's default source.
type Scan struct {
	Sources []Source
	// TableFunc, when non-nil, reads from an external table function instead
	// of local colstore indexes.
	TableFunc *TableFunc
	// Time restricts the events read by event time.
	Time *TimeRange
	// Prune lists predicates the scan may use to skip data that cannot
	// satisfy them. They are hints: every one is also enforced by an
	// operator above the scan, so a scan may ignore any of them.
	Prune []Expr
	// Columns lists the columns operators above the scan read; nil means
	// all columns.
	Columns []string
	// Limit, when positive, bounds the number of rows operators above the
	// scan consume in scan order.
	Limit int64
	Out   Schema
}

func (*Scan) Inputs() []Node { return nil }
func (s *Scan) WithInputs(in []Node) Node {
	if len(in) != 0 {
		panic("ir: Scan takes no inputs")
	}
	c := *s
	return &c
}
func (s *Scan) Schema() Schema { return s.Out }
func (*Scan) isNode()          {}
func (s *Scan) Label() string {
	var b strings.Builder
	b.WriteString("Scan(")
	if s.TableFunc != nil {
		b.WriteString(s.TableFunc.Name)
		b.WriteByte('(')
		if s.TableFunc.URI != "" {
			b.WriteString(strconv.Quote(s.TableFunc.URI))
		}
		if len(s.TableFunc.Options) > 0 {
			keys := make([]string, 0, len(s.TableFunc.Options))
			for k := range s.TableFunc.Options {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				if s.TableFunc.URI != "" || k != keys[0] {
					b.WriteString(", ")
				}
				b.WriteString(k + "=" + strconv.Quote(s.TableFunc.Options[k]))
			}
		}
		b.WriteByte(')')
	} else {
		if len(s.Sources) == 0 {
			b.WriteString("<default>")
		}
		for i, src := range s.Sources {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(src.Name)
		}
	}
	b.WriteString(")")
	if !s.Time.IsZero() {
		b.WriteString(" time=" + s.Time.String())
	}
	if s.Limit > 0 {
		b.WriteString(" limit=" + strconv.FormatInt(s.Limit, 10))
	}
	if s.Columns != nil {
		b.WriteString(" columns=[" + strings.Join(s.Columns, ", ") + "]")
	}
	for _, p := range s.Prune {
		b.WriteString(" prune=" + p.String())
	}
	return b.String()
}

// Values produces literal rows.
type Values struct {
	Out  Schema
	Rows [][]Expr
}

func (*Values) Inputs() []Node { return nil }
func (v *Values) WithInputs(in []Node) Node {
	if len(in) != 0 {
		panic("ir: Values takes no inputs")
	}
	c := *v
	return &c
}
func (v *Values) Schema() Schema { return v.Out }
func (*Values) isNode()          {}
func (v *Values) Label() string {
	return fmt.Sprintf("Values(rows=%d, columns=[%s])", len(v.Rows), strings.Join(v.Out.Names(), ", "))
}

// SourceSchema produces one row per column observed in a source.
type SourceSchema struct {
	// Input, when present, supplies the visible events instead of part metadata.
	Input  Node
	Source Source
}

// SourceSchemaColumns is the output schema of SourceSchema: one row per
// column with its position and the type name of its observed values.
var SourceSchemaColumns = ClosedSchema(
	Column{Name: "TABLE_NAME", Type: String},
	Column{Name: "COLUMN_NAME", Type: String},
	Column{Name: "TYPE_NAME", Type: String},
	Column{Name: "ORDINAL_POSITION", Type: Int},
)

func (s *SourceSchema) Inputs() []Node {
	if s.Input != nil {
		return []Node{s.Input}
	}
	return nil
}
func (s *SourceSchema) WithInputs(in []Node) Node {
	c := *s
	if s.Input != nil || len(in) > 0 {
		c.Input = one(in, "SourceSchema")
	}
	return &c
}
func (*SourceSchema) Schema() Schema  { return SourceSchemaColumns }
func (*SourceSchema) isNode()         {}
func (s *SourceSchema) Label() string { return "SourceSchema(" + s.Source.Name + ")" }

// Filter keeps the rows for which Cond is TRUE.
type Filter struct {
	Input Node
	Cond  Expr
}

func (f *Filter) Inputs() []Node { return []Node{f.Input} }
func (f *Filter) input() Node    { return f.Input }
func (f *Filter) WithInputs(in []Node) Node {
	c := *f
	c.Input = one(in, "Filter")
	return &c
}
func (f *Filter) Schema() Schema { return f.Input.Schema() }
func (*Filter) isNode()          {}
func (f *Filter) Label() string  { return "Filter(" + f.Cond.String() + ")" }

// Project keeps (Drop false) or removes (Drop true) columns. Names may be
// wildcard patterns. Keeping emits the columns in the order the names are
// listed, a pattern contributing its matches in input order; a name that
// matches no column contributes nothing.
type Project struct {
	Input Node
	Names []string
	Drop  bool
}

func (p *Project) Inputs() []Node { return []Node{p.Input} }
func (p *Project) input() Node    { return p.Input }
func (p *Project) WithInputs(in []Node) Node {
	c := *p
	c.Input = one(in, "Project")
	return &c
}
func (*Project) isNode() {}
func (p *Project) Label() string {
	names := make([]string, len(p.Names))
	for i, n := range p.Names {
		names[i] = n
		if !IsNamePattern(n) {
			names[i] = QuoteName(n)
		}
	}
	if p.Drop {
		return "Project(drop " + strings.Join(names, ", ") + ")"
	}
	return "Project(" + strings.Join(names, ", ") + ")"
}
func (p *Project) Schema() Schema { return p.schemaFrom(p.Input.Schema()) }

func (p *Project) schemaFrom(in Schema) Schema {
	if p.Drop {
		cols := make([]Column, 0, len(in.Columns))
		for _, c := range in.Columns {
			if !p.drops(c.Name) {
				cols = append(cols, c)
			}
		}
		return Schema{Columns: cols, Open: in.Open}
	}
	out := Schema{}
	var seen map[string]bool
	add := func(c Column) {
		if seen != nil {
			if seen[c.Name] {
				return
			}
			seen[c.Name] = true
		} else {
			for i := range out.Columns {
				if out.Columns[i].Name == c.Name {
					return
				}
			}
			if len(out.Columns) >= 16 {
				seen = make(map[string]bool, 2*len(out.Columns))
				for i := range out.Columns {
					seen[out.Columns[i].Name] = true
				}
				seen[c.Name] = true
			}
		}
		if out.Columns == nil {
			out.Columns = make([]Column, 0, len(p.Names))
		}
		out.Columns = append(out.Columns, c)
	}
	var first map[string]int
	if len(in.Columns) > wideSchema && len(p.Names) > 4 {
		first = make(map[string]int, len(in.Columns))
		for i := len(in.Columns) - 1; i >= 0; i-- {
			first[in.Columns[i].Name] = i
		}
	}
	lookup := func(name string) (Column, bool) {
		if first == nil {
			return in.Lookup(name)
		}
		if i, ok := first[name]; ok {
			return in.Columns[i], true
		}
		return Column{}, false
	}
	for _, n := range p.Names {
		if !IsNamePattern(n) {
			if c, ok := lookup(n); ok {
				add(c)
			} else if in.Open {
				add(Column{Name: n, Type: Any, Nullable: true})
			}
			continue
		}
		if in.Open {
			out.Open = true
		}
		for _, c := range in.Columns {
			if MatchName(n, c.Name) {
				add(c)
			}
		}
	}
	return out
}

// drops reports whether a dropping projection removes the column name.
func (p *Project) drops(name string) bool {
	for _, n := range p.Names {
		if n == name || IsNamePattern(n) && MatchName(n, name) {
			return true
		}
	}
	return false
}

// Rename is one column rename. From and To may both contain '*'; the text a
// wildcard in From matches replaces the wildcard in To.
type Rename struct {
	From string
	To   string
}

// RenameColumns renames columns. A rename whose source is absent is a no-op;
// a rename onto an existing column replaces it.
type RenameColumns struct {
	Input   Node
	Renames []Rename
}

func (r *RenameColumns) Inputs() []Node { return []Node{r.Input} }
func (r *RenameColumns) input() Node    { return r.Input }
func (r *RenameColumns) WithInputs(in []Node) Node {
	c := *r
	c.Input = one(in, "RenameColumns")
	return &c
}
func (*RenameColumns) isNode() {}
func (r *RenameColumns) Label() string {
	parts := make([]string, len(r.Renames))
	for i, rn := range r.Renames {
		parts[i] = rn.From + " -> " + rn.To
	}
	return "Rename(" + strings.Join(parts, ", ") + ")"
}
func (r *RenameColumns) Schema() Schema { return r.schemaFrom(r.Input.Schema()) }

func (r *RenameColumns) schemaFrom(in Schema) Schema {
	s := in.Clone()
	for _, rn := range r.Renames {
		s = RenameSchema(s, rn)
	}
	return s
}

// RenameSchema returns s with the columns rn applies to renamed.
func RenameSchema(s Schema, rn Rename) Schema {
	var out Schema
	out.Open = s.Open
	renamed := map[string]Column{}
	var order []string
	for _, c := range s.Columns {
		to, ok := RenameTarget(rn, c.Name)
		if !ok {
			continue
		}
		cc := c
		cc.Name = to
		renamed[c.Name] = cc
		order = append(order, to)
	}
	targets := map[string]bool{}
	for _, t := range order {
		targets[t] = true
	}
	for _, c := range s.Columns {
		if nc, ok := renamed[c.Name]; ok {
			out.Columns = append(out.Columns, nc)
			continue
		}
		if targets[c.Name] {
			continue
		}
		out.Columns = append(out.Columns, c)
	}
	if len(renamed) == 0 && !IsNamePattern(rn.From) && s.Open {
		out = out.With(Column{Name: rn.To, Type: Any, Nullable: true})
	}
	return out
}

// RenameTarget returns the new name of column name under rn, or false when
// rn does not apply to it.
func RenameTarget(rn Rename, name string) (string, bool) {
	if !IsNamePattern(rn.From) {
		return rn.To, name == rn.From
	}
	parts := strings.Split(rn.From, "*")
	if !strings.HasPrefix(name, parts[0]) {
		return "", false
	}
	rest := name[len(parts[0]):]
	var caps []string
	for i := 1; i < len(parts); i++ {
		p := parts[i]
		if i == len(parts)-1 {
			if !strings.HasSuffix(rest, p) {
				return "", false
			}
			caps = append(caps, rest[:len(rest)-len(p)])
			break
		}
		j := strings.Index(rest, p)
		if j < 0 {
			return "", false
		}
		caps = append(caps, rest[:j])
		rest = rest[j+len(p):]
	}
	toParts := strings.Split(rn.To, "*")
	var b strings.Builder
	for i, p := range toParts {
		b.WriteString(p)
		if i < len(toParts)-1 && i < len(caps) {
			b.WriteString(caps[i])
		}
	}
	return b.String(), true
}

// Assign binds a column name to an expression.
type Assign struct {
	Name string
	Expr Expr
}

// Compute adds or replaces columns. Assignments run in order, and each sees
// the columns assigned before it.
type Compute struct {
	Input   Node
	Assigns []Assign
}

func (c *Compute) Inputs() []Node { return []Node{c.Input} }
func (c *Compute) input() Node    { return c.Input }
func (c *Compute) WithInputs(in []Node) Node {
	cc := *c
	cc.Input = one(in, "Compute")
	return &cc
}
func (*Compute) isNode() {}
func (c *Compute) Label() string {
	parts := make([]string, len(c.Assigns))
	for i, a := range c.Assigns {
		parts[i] = QuoteName(a.Name) + " = " + a.Expr.String()
	}
	return "Compute(" + strings.Join(parts, ", ") + ")"
}
func (c *Compute) Schema() Schema { return c.schemaFrom(c.Input.Schema()) }

func (c *Compute) schemaFrom(in Schema) Schema {
	if len(c.Assigns) == 0 {
		return in
	}
	var b SchemaBuilder
	b.Init(in, len(c.Assigns))
	for _, a := range c.Assigns {
		b.With(Column{Name: a.Name, Type: a.Expr.Type(), Nullable: true})
	}
	return b.Schema()
}

// NamedExpr is an expression with an output column name.
type NamedExpr struct {
	Name string
	Expr Expr
}

// NamedAgg is an aggregate call with an output column name.
type NamedAgg struct {
	Name string
	Agg  *AggCall
}

// Aggregate groups rows by Groups and computes Aggs per group. The output
// has the group columns followed by the aggregate columns. Without groups it
// produces exactly one row, even for empty input.
type Aggregate struct {
	Input  Node
	Groups []NamedExpr
	Aggs   []NamedAgg
	// DropNullGroups drops input rows whose group values contain a NULL
	// instead of forming a NULL group.
	DropNullGroups bool
}

func (a *Aggregate) Inputs() []Node { return []Node{a.Input} }
func (a *Aggregate) input() Node    { return a.Input }
func (a *Aggregate) WithInputs(in []Node) Node {
	c := *a
	c.Input = one(in, "Aggregate")
	return &c
}
func (*Aggregate) isNode() {}
func (a *Aggregate) Label() string {
	var b strings.Builder
	b.WriteString("Aggregate(")
	for i, ag := range a.Aggs {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(QuoteName(ag.Name) + " = " + ag.Agg.String())
	}
	if len(a.Groups) > 0 {
		b.WriteString(" BY ")
		for i, g := range a.Groups {
			if i > 0 {
				b.WriteString(", ")
			}
			if fr, ok := g.Expr.(*FieldRef); ok && fr.Name == g.Name {
				b.WriteString(QuoteName(g.Name))
			} else {
				b.WriteString(QuoteName(g.Name) + " = " + g.Expr.String())
			}
		}
	}
	b.WriteString(")")
	if a.DropNullGroups {
		b.WriteString(" drop_null_groups")
	}
	return b.String()
}

func (a *Aggregate) Schema() Schema {
	var s Schema
	if n := len(a.Groups) + len(a.Aggs); n > 0 {
		s.Columns = make([]Column, 0, n)
	}
	for _, g := range a.Groups {
		s.Columns = append(s.Columns, Column{Name: g.Name, Type: g.Expr.Type(), Nullable: !a.DropNullGroups})
	}
	for _, ag := range a.Aggs {
		s.Columns = append(s.Columns, Column{Name: ag.Name, Type: ag.Agg.Type(), Nullable: true})
	}
	return s
}

// FrameKind selects the rows a window function sees for each row.
type FrameKind uint8

const (
	// FramePartition evaluates each function over the whole partition and
	// attaches the result to every row of it.
	FramePartition FrameKind = iota + 1
	// FrameRunning evaluates each function over the rows of the partition up
	// to the current row in input order, optionally bounded by Rows.
	FrameRunning
	// FrameBounds evaluates each function over an explicit SQL ROWS or RANGE
	// frame defined by Unit, Start, and End.
	FrameBounds
)

// FrameUnit selects whether a SQL window frame counts physical rows or peer
// ranges along the ORDER BY keys.
type FrameUnit uint8

const (
	FrameUnitRows FrameUnit = iota
	FrameUnitRange
)

func (u FrameUnit) String() string {
	switch u {
	case FrameUnitRows:
		return "ROWS"
	case FrameUnitRange:
		return "RANGE"
	default:
		return "invalid"
	}
}

// FrameBoundKind selects one endpoint of a SQL window frame.
type FrameBoundKind uint8

const (
	BoundUnboundedPreceding FrameBoundKind = iota
	BoundPreceding
	BoundCurrentRow
	BoundFollowing
	BoundUnboundedFollowing
)

// FrameBound is one endpoint of a SQL window frame.
type FrameBound struct {
	Kind   FrameBoundKind
	Offset int64
}

func (b FrameBound) String() string {
	switch b.Kind {
	case BoundUnboundedPreceding:
		return "UNBOUNDED PRECEDING"
	case BoundPreceding:
		return strconv.FormatInt(b.Offset, 10) + " PRECEDING"
	case BoundCurrentRow:
		return "CURRENT ROW"
	case BoundFollowing:
		return strconv.FormatInt(b.Offset, 10) + " FOLLOWING"
	case BoundUnboundedFollowing:
		return "UNBOUNDED FOLLOWING"
	default:
		return "INVALID"
	}
}

// Frame bounds the rows a window function sees.
type Frame struct {
	Kind FrameKind
	// Rows, when positive, limits a FrameRunning frame to the last Rows rows.
	Rows int
	// ExcludeCurrent leaves the current row out of a FrameRunning frame.
	ExcludeCurrent bool
	// Unit, Start, and End define the bounds of a FrameBounds SQL frame.
	Unit  FrameUnit
	Start FrameBound
	End   FrameBound
}

// Window evaluates aggregate and window functions per row and appends their
// results as columns, keeping every input row in input order.
type Window struct {
	Input       Node
	PartitionBy []NamedExpr
	OrderBy     []SortKey
	Funcs       []NamedAgg
	Frame       Frame
	// DropNullPartitions excludes rows whose partition values contain a
	// NULL from computation; they pass through with NULL results.
	DropNullPartitions bool
}

func (w *Window) Inputs() []Node { return []Node{w.Input} }
func (w *Window) input() Node    { return w.Input }
func (w *Window) WithInputs(in []Node) Node {
	c := *w
	c.Input = one(in, "Window")
	return &c
}
func (*Window) isNode() {}
func (w *Window) Label() string {
	var b strings.Builder
	switch w.Frame.Kind {
	case FrameRunning:
		b.WriteString("Window[running")
		if w.Frame.Rows > 0 {
			fmt.Fprintf(&b, " rows=%d", w.Frame.Rows)
		}
		if w.Frame.ExcludeCurrent {
			b.WriteString(" exclude_current")
		}
		b.WriteString("](")
	case FrameBounds:
		fmt.Fprintf(&b, "Window[%s BETWEEN %s AND %s](", w.Frame.Unit, w.Frame.Start, w.Frame.End)
	default:
		b.WriteString("Window[partition](")
	}
	for i, f := range w.Funcs {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(QuoteName(f.Name) + " = " + f.Agg.String())
	}
	if len(w.PartitionBy) > 0 {
		b.WriteString(" BY ")
		for i, p := range w.PartitionBy {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(p.Expr.String())
		}
	}
	if len(w.OrderBy) > 0 {
		b.WriteString(" ORDER BY " + sortKeysString(w.OrderBy))
	}
	b.WriteString(")")
	return b.String()
}
func (w *Window) Schema() Schema { return w.schemaFrom(w.Input.Schema()) }

func (w *Window) schemaFrom(in Schema) Schema {
	if len(w.Funcs) == 0 {
		return in
	}
	var b SchemaBuilder
	b.Init(in, len(w.Funcs))
	for _, f := range w.Funcs {
		b.With(Column{Name: f.Name, Type: f.Agg.Type(), Nullable: true})
	}
	return b.Schema()
}

// SortKey is one ordering key. NULLs sort before all values when NullsFirst
// is set and after them otherwise. When Lexical is set, string values compare
// purely by byte order instead of parsing numeric strings as numbers.
type SortKey struct {
	Expr       Expr
	Desc       bool
	NullsFirst bool
	Lexical    bool
}

func sortKeysString(keys []SortKey) string {
	parts := make([]string, len(keys))
	for i, k := range keys {
		s := k.Expr.String()
		if k.Desc {
			s += " DESC"
		}
		if k.NullsFirst {
			s += " NULLS FIRST"
		} else {
			s += " NULLS LAST"
		}
		parts[i] = s
	}
	return strings.Join(parts, ", ")
}

// Sort orders rows by Keys; ties keep input order.
type Sort struct {
	Input Node
	Keys  []SortKey
}

func (s *Sort) Inputs() []Node { return []Node{s.Input} }
func (s *Sort) input() Node    { return s.Input }
func (s *Sort) WithInputs(in []Node) Node {
	c := *s
	c.Input = one(in, "Sort")
	return &c
}
func (s *Sort) Schema() Schema { return s.Input.Schema() }
func (*Sort) isNode()          {}
func (s *Sort) Label() string  { return "Sort(" + sortKeysString(s.Keys) + ")" }

// Limit skips Offset rows and then passes at most Count rows; Count < 0
// means no upper bound.
type Limit struct {
	Input  Node
	Count  int64
	Offset int64
}

func (l *Limit) Inputs() []Node { return []Node{l.Input} }
func (l *Limit) input() Node    { return l.Input }
func (l *Limit) WithInputs(in []Node) Node {
	c := *l
	c.Input = one(in, "Limit")
	return &c
}
func (l *Limit) Schema() Schema { return l.Input.Schema() }
func (*Limit) isNode()          {}
func (l *Limit) Label() string {
	if l.Offset > 0 {
		return fmt.Sprintf("Limit(%d, offset=%d)", l.Count, l.Offset)
	}
	return fmt.Sprintf("Limit(%d)", l.Count)
}

// TopN is Sort followed by Limit, executed with a bounded heap.
type TopN struct {
	Input  Node
	Keys   []SortKey
	Count  int64
	Offset int64
}

func (t *TopN) Inputs() []Node { return []Node{t.Input} }
func (t *TopN) input() Node    { return t.Input }
func (t *TopN) WithInputs(in []Node) Node {
	c := *t
	c.Input = one(in, "TopN")
	return &c
}
func (t *TopN) Schema() Schema { return t.Input.Schema() }
func (*TopN) isNode()          {}
func (t *TopN) Label() string {
	s := fmt.Sprintf("TopN(%d, %s", t.Count, sortKeysString(t.Keys))
	if t.Offset > 0 {
		s += fmt.Sprintf(", offset=%d", t.Offset)
	}
	return s + ")"
}

// Reverse emits its input's rows in reverse order.
type Reverse struct {
	Input Node
}

func (r *Reverse) Inputs() []Node { return []Node{r.Input} }
func (r *Reverse) input() Node    { return r.Input }
func (r *Reverse) WithInputs(in []Node) Node {
	c := *r
	c.Input = one(in, "Reverse")
	return &c
}
func (r *Reverse) Schema() Schema { return r.Input.Schema() }
func (*Reverse) isNode()          {}
func (*Reverse) Label() string    { return "Reverse()" }

// DedupNulls says what Dedup does with a row where any key is NULL.
type DedupNulls uint8

const (
	// DedupDropNulls drops the row.
	DedupDropNulls DedupNulls = iota
	// DedupKeepNulls passes the row without counting it.
	DedupKeepNulls
	// DedupNullGroups counts the row like any other, a NULL key value
	// forming a group of its own.
	DedupNullGroups
)

// Dedup keeps the first Count rows for each distinct combination of Keys.
// Nulls decides what happens to rows where any key is NULL. With Consecutive
// only adjacent duplicates collapse.
type Dedup struct {
	Input       Node
	Keys        []Expr
	Count       int64
	Nulls       DedupNulls
	Consecutive bool
}

func (d *Dedup) Inputs() []Node { return []Node{d.Input} }
func (d *Dedup) input() Node    { return d.Input }
func (d *Dedup) WithInputs(in []Node) Node {
	c := *d
	c.Input = one(in, "Dedup")
	return &c
}
func (d *Dedup) Schema() Schema { return d.Input.Schema() }
func (*Dedup) isNode()          {}
func (d *Dedup) Label() string {
	s := fmt.Sprintf("Dedup(%s, count=%d", joinExprs(d.Keys), d.Count)
	switch d.Nulls {
	case DedupKeepNulls:
		s += ", keep_null"
	case DedupNullGroups:
		s += ", null_groups"
	}
	if d.Consecutive {
		s += ", consecutive"
	}
	return s + ")"
}

// JoinKind is the kind of a Join.
type JoinKind uint8

const (
	JoinInner JoinKind = iota + 1
	JoinLeft
	JoinRight
	JoinFull
	// JoinSemi emits each left row that has a match, once, with left columns.
	JoinSemi
	// JoinAnti emits each left row that has no match, with left columns.
	JoinAnti
	JoinCross
)

var joinKindNames = map[JoinKind]string{
	JoinInner: "inner", JoinLeft: "left", JoinRight: "right", JoinFull: "full",
	JoinSemi: "semi", JoinAnti: "anti", JoinCross: "cross",
}

func (k JoinKind) String() string { return joinKindNames[k] }

// JoinCollision decides which side's value a joined row keeps for a column
// name both sides produce.
type JoinCollision uint8

const (
	// CollisionRight keeps the right side's column.
	CollisionRight JoinCollision = iota
	// CollisionLeft keeps the left side's column.
	CollisionLeft
)

// Join combines rows of Left and Right. Rows match when every
// LeftKeys[i] = RightKeys[i] (NULL never matches) and Cond, when set, is TRUE
// for the combined row. MaxMatches, when positive, caps the right rows
// joined to one left row.
type Join struct {
	Left       Node
	Right      Node
	Kind       JoinKind
	LeftKeys   []Expr
	RightKeys  []Expr
	Cond       Expr
	MaxMatches int64
	Collision  JoinCollision
	// LeftQualifier and RightQualifier, when set, make each joined row also
	// carry every column of that side under "<qualifier>.<column>".
	LeftQualifier  string
	RightQualifier string
}

func (j *Join) Inputs() []Node { return []Node{j.Left, j.Right} }
func (j *Join) WithInputs(in []Node) Node {
	if len(in) != 2 {
		panic("ir: Join takes 2 inputs")
	}
	c := *j
	c.Left, c.Right = in[0], in[1]
	return &c
}
func (*Join) isNode() {}
func (j *Join) Label() string {
	var b strings.Builder
	b.WriteString("Join[" + j.Kind.String() + "](")
	for i := range j.LeftKeys {
		if i > 0 {
			b.WriteString(" AND ")
		}
		b.WriteString(j.LeftKeys[i].String() + " = " + j.RightKeys[i].String())
	}
	if j.Cond != nil {
		if len(j.LeftKeys) > 0 {
			b.WriteString(" AND ")
		}
		b.WriteString(j.Cond.String())
	}
	b.WriteString(")")
	if j.MaxMatches > 0 {
		fmt.Fprintf(&b, " max=%d", j.MaxMatches)
	}
	if j.Collision == CollisionLeft {
		b.WriteString(" keep_left")
	}
	if j.LeftQualifier != "" || j.RightQualifier != "" {
		b.WriteString(" qualify=" + j.LeftQualifier + "," + j.RightQualifier)
	}
	return b.String()
}
func (j *Join) Schema() Schema { return j.schemaFrom(j.Left.Schema(), j.Right.Schema()) }

func (j *Join) schemaFrom(left, right Schema) Schema {
	l := left
	if j.Kind == JoinSemi || j.Kind == JoinAnti {
		return l
	}
	r := right
	out := Schema{Open: l.Open || r.Open}
	leftNullable := j.Kind == JoinRight || j.Kind == JoinFull
	rightNullable := j.Kind == JoinLeft || j.Kind == JoinFull
	for _, c := range l.Columns {
		if _, dup := r.Lookup(c.Name); dup && j.Collision == CollisionRight {
			continue
		}
		cc := c
		cc.Nullable = cc.Nullable || leftNullable
		out.Columns = append(out.Columns, cc)
	}
	for _, c := range r.Columns {
		if _, dup := l.Lookup(c.Name); dup && j.Collision == CollisionLeft {
			continue
		}
		cc := c
		cc.Nullable = cc.Nullable || rightNullable
		out.Columns = append(out.Columns, cc)
	}
	qualify := func(q string, s Schema, nullable bool) {
		if q == "" {
			return
		}
		for _, c := range s.Columns {
			cc := c
			cc.Name = q + "." + c.Name
			cc.Nullable = cc.Nullable || nullable
			out.Columns = append(out.Columns, cc)
		}
		if s.Open {
			out.Open = true
		}
	}
	qualify(j.LeftQualifier, l, leftNullable)
	qualify(j.RightQualifier, r, rightNullable)
	return out
}

// UnionMode selects how Union orders rows.
type UnionMode uint8

const (
	// UnionAll emits all rows of each input in turn.
	UnionAll UnionMode = iota
	// UnionByTime merges the inputs ordered by the time column, newest
	// first.
	UnionByTime
)

// Union concatenates the rows of its inputs, matching columns by name.
type Union struct {
	Sources []Node
	Mode    UnionMode
}

func (u *Union) Inputs() []Node { return u.Sources }
func (u *Union) WithInputs(in []Node) Node {
	c := *u
	c.Sources = append([]Node(nil), in...)
	return &c
}
func (*Union) isNode() {}
func (u *Union) Label() string {
	if u.Mode == UnionByTime {
		return fmt.Sprintf("Union[by_time](%d inputs)", len(u.Sources))
	}
	return fmt.Sprintf("Union(%d inputs)", len(u.Sources))
}
func (u *Union) Schema() Schema {
	ss := make([]Schema, len(u.Sources))
	for i, s := range u.Sources {
		ss[i] = s.Schema()
	}
	return UnionSchemas(ss...)
}

// ZipColumns pairs the n-th row of Left with the n-th row of Right and emits
// their combined columns; unpaired rows are emitted alone. Right columns
// replace Left columns of the same name only when Override is set.
type ZipColumns struct {
	Left     Node
	Right    Node
	Override bool
}

func (z *ZipColumns) Inputs() []Node { return []Node{z.Left, z.Right} }
func (z *ZipColumns) WithInputs(in []Node) Node {
	if len(in) != 2 {
		panic("ir: ZipColumns takes 2 inputs")
	}
	c := *z
	c.Left, c.Right = in[0], in[1]
	return &c
}
func (*ZipColumns) isNode() {}
func (z *ZipColumns) Label() string {
	if z.Override {
		return "ZipColumns(override)"
	}
	return "ZipColumns()"
}
func (z *ZipColumns) Schema() Schema { return z.schemaFrom(z.Left.Schema(), z.Right.Schema()) }

func (z *ZipColumns) schemaFrom(left, right Schema) Schema {
	s := left
	for _, c := range right.Columns {
		if _, ok := s.Lookup(c.Name); ok && !z.Override {
			continue
		}
		cc := c
		cc.Nullable = true
		s = s.With(cc)
	}
	if right.Open {
		s.Open = true
	}
	return s
}

// Extract derives columns from a string expression with an RE2 pattern, one
// for each named group. A row whose text does not match gets NoMatch in the
// outputs: NULL, or the empty string when NoMatchEmpty is set. With
// MaxMatches > 1 an output holds an array of up to MaxMatches matches.
type Extract struct {
	Input        Node
	Source       Expr
	Pattern      string
	Outputs      []Column
	MaxMatches   int
	NoMatchEmpty bool
}

func (e *Extract) Inputs() []Node { return []Node{e.Input} }
func (e *Extract) input() Node    { return e.Input }
func (e *Extract) WithInputs(in []Node) Node {
	c := *e
	c.Input = one(in, "Extract")
	return &c
}
func (*Extract) isNode() {}
func (e *Extract) Label() string {
	s := "Extract[regex](" + e.Source.String()
	if e.Pattern != "" {
		s += ", " + strconv.Quote(e.Pattern)
	}
	names := make([]string, len(e.Outputs))
	for i, c := range e.Outputs {
		names[i] = c.Name
	}
	s += " -> " + strings.Join(names, ", ") + ")"
	if e.MaxMatches > 1 {
		s += fmt.Sprintf(" max_matches=%d", e.MaxMatches)
	}
	return s
}
func (e *Extract) Schema() Schema { return e.schemaFrom(e.Input.Schema()) }

func (e *Extract) schemaFrom(in Schema) Schema {
	s := in
	if len(e.Outputs) > 0 {
		var b SchemaBuilder
		b.Init(in, len(e.Outputs))
		for _, c := range e.Outputs {
			b.With(c)
		}
		s = b.Schema()
	}
	return s
}

// Patterns derives a log pattern from a text column by replacing every
// maximal run of characters matching Regex with a placeholder. In row mode
// it adds the pattern column to each row; in aggregate mode it emits one row
// per pattern with its count and sample texts.
type Patterns struct {
	Input     Node
	Source    Expr
	Output    string
	Aggregate bool
	Regex     string
	// MaxSamples bounds the samples kept per pattern in aggregate mode.
	MaxSamples int
	GroupBy    []Expr
}

func (p *Patterns) Inputs() []Node { return []Node{p.Input} }
func (p *Patterns) input() Node    { return p.Input }
func (p *Patterns) WithInputs(in []Node) Node {
	c := *p
	c.Input = one(in, "Patterns")
	return &c
}
func (*Patterns) isNode() {}
func (p *Patterns) Label() string {
	mode := "rows"
	if p.Aggregate {
		mode = "aggregate"
	}
	return fmt.Sprintf("Patterns[simple, %s](%s -> %s)", mode, p.Source, p.Output)
}

// Pattern-aggregate output column names.
const (
	PatternCountColumn   = "pattern_count"
	PatternSamplesColumn = "sample_logs"
)

func (p *Patterns) Schema() Schema {
	if !p.Aggregate {
		return p.schemaFrom(p.Input.Schema())
	}
	return p.schemaFrom(Schema{})
}

func (p *Patterns) schemaFrom(in Schema) Schema {
	if !p.Aggregate {
		return in.With(Column{Name: p.Output, Type: String, Nullable: true})
	}
	var s Schema
	for _, g := range p.GroupBy {
		if fr, ok := g.(*FieldRef); ok {
			s.Columns = append(s.Columns, Column{Name: fr.Name, Type: fr.T, Nullable: true})
		}
	}
	s.Columns = append(s.Columns,
		Column{Name: p.Output, Type: String},
		Column{Name: PatternCountColumn, Type: Int},
		Column{Name: PatternSamplesColumn, Type: ArrayOf(String)},
	)
	return s
}

// Unnest emits one row per element of an array column, with the element in
// column As (Field when As is empty). A non-array value passes as a single
// element; an empty array or NULL emits the row once with a NULL element.
// Limit, when positive, caps the rows emitted per input row.
type Unnest struct {
	Input Node
	Field string
	As    string
	Limit int
}

func (u *Unnest) Inputs() []Node { return []Node{u.Input} }
func (u *Unnest) input() Node    { return u.Input }
func (u *Unnest) WithInputs(in []Node) Node {
	c := *u
	c.Input = one(in, "Unnest")
	return &c
}
func (*Unnest) isNode() {}
func (u *Unnest) Label() string {
	s := "Unnest(" + QuoteName(u.Field)
	if u.As != "" && u.As != u.Field {
		s += " AS " + QuoteName(u.As)
	}
	if u.Limit > 0 {
		s += fmt.Sprintf(", limit=%d", u.Limit)
	}
	return s + ")"
}
func (u *Unnest) Schema() Schema { return u.schemaFrom(u.Input.Schema()) }

func (u *Unnest) schemaFrom(in Schema) Schema {
	s := in
	t := Any
	if c, ok := s.Lookup(u.Field); ok {
		t = c.Type.ElemType()
	}
	name := u.Field
	if u.As != "" {
		name = u.As
	}
	return s.With(Column{Name: name, Type: t, Nullable: true})
}

// FlattenObject replaces an object column with one column per member,
// named "<field>.<member>" for nested members, recursively. With Aliases the
// top-level members become columns with those names in member order.
type FlattenObject struct {
	Input   Node
	Field   string
	Aliases []string
}

func (f *FlattenObject) Inputs() []Node { return []Node{f.Input} }
func (f *FlattenObject) input() Node    { return f.Input }
func (f *FlattenObject) WithInputs(in []Node) Node {
	c := *f
	c.Input = one(in, "FlattenObject")
	return &c
}
func (*FlattenObject) isNode() {}
func (f *FlattenObject) Label() string {
	s := "FlattenObject(" + QuoteName(f.Field)
	if len(f.Aliases) > 0 {
		s += " AS " + strings.Join(f.Aliases, ", ")
	}
	return s + ")"
}
func (f *FlattenObject) Schema() Schema { return f.schemaFrom(f.Input.Schema()) }

func (f *FlattenObject) schemaFrom(in Schema) Schema {
	s := in
	if len(f.Aliases) > 0 {
		var b SchemaBuilder
		b.Init(in, len(f.Aliases))
		for _, a := range f.Aliases {
			b.With(Column{Name: a, Type: Any, Nullable: true})
		}
		s = b.Schema()
	}
	s.Open = true
	return s
}

// FillNull replaces NULL and absent values. With Fields set it fills those
// columns with their own values; otherwise it fills every column of the row
// with Default.
type FillNull struct {
	Input   Node
	Fields  []Assign
	Default Expr
}

func (f *FillNull) Inputs() []Node { return []Node{f.Input} }
func (f *FillNull) input() Node    { return f.Input }
func (f *FillNull) WithInputs(in []Node) Node {
	c := *f
	c.Input = one(in, "FillNull")
	return &c
}
func (*FillNull) isNode() {}
func (f *FillNull) Label() string {
	if len(f.Fields) == 0 {
		return "FillNull(* = " + f.Default.String() + ")"
	}
	parts := make([]string, len(f.Fields))
	for i, a := range f.Fields {
		parts[i] = QuoteName(a.Name) + " = " + a.Expr.String()
	}
	return "FillNull(" + strings.Join(parts, ", ") + ")"
}
func (f *FillNull) Schema() Schema { return f.schemaFrom(f.Input.Schema()) }

func (f *FillNull) schemaFrom(in Schema) Schema {
	if len(f.Fields) == 0 {
		return in
	}
	var b SchemaBuilder
	b.Init(in, len(f.Fields))
	for _, a := range f.Fields {
		t := a.Expr.Type()
		if c, ok := b.Lookup(a.Name); ok {
			t = Unify(c.Type, t)
		}
		b.With(Column{Name: a.Name, Type: t})
	}
	return b.Schema()
}

// Transpose turns up to MaxRows rows into columns: each input column becomes
// an output row whose first column (HeaderColumn) holds the column name and
// whose following columns, named "row 1", "row 2", ..., hold the values.
type Transpose struct {
	Input        Node
	MaxRows      int
	HeaderColumn string
}

func (t *Transpose) Inputs() []Node { return []Node{t.Input} }
func (t *Transpose) input() Node    { return t.Input }
func (t *Transpose) WithInputs(in []Node) Node {
	c := *t
	c.Input = one(in, "Transpose")
	return &c
}
func (*Transpose) isNode() {}
func (t *Transpose) Label() string {
	return fmt.Sprintf("Transpose(max_rows=%d, header=%s)", t.MaxRows, t.HeaderColumn)
}
func (t *Transpose) Schema() Schema {
	s := Schema{Columns: []Column{{Name: t.HeaderColumn, Type: String}}}
	for i := 1; i <= t.MaxRows; i++ {
		s.Columns = append(s.Columns, Column{Name: fmt.Sprintf("row %d", i), Type: Any, Nullable: true})
	}
	return s
}

// Totals appends sums of numeric columns. With RowTotals each row gets a
// RowColumn holding the sum of its numeric Fields (all numeric columns when
// Fields is empty). With ColumnTotals a final row holds each column's sum,
// and LabelColumn, when set, holds LabelValue in that row.
type Totals struct {
	Input        Node
	Fields       []string
	RowTotals    bool
	RowColumn    string
	ColumnTotals bool
	LabelColumn  string
	LabelValue   string
}

func (t *Totals) Inputs() []Node { return []Node{t.Input} }
func (t *Totals) input() Node    { return t.Input }
func (t *Totals) WithInputs(in []Node) Node {
	c := *t
	c.Input = one(in, "Totals")
	return &c
}
func (*Totals) isNode() {}
func (t *Totals) Label() string {
	var parts []string
	if t.RowTotals {
		parts = append(parts, "row="+t.RowColumn)
	}
	if t.ColumnTotals {
		parts = append(parts, "column")
	}
	if len(t.Fields) > 0 {
		parts = append(parts, "fields=["+strings.Join(t.Fields, ", ")+"]")
	}
	return "Totals(" + strings.Join(parts, ", ") + ")"
}
func (t *Totals) Schema() Schema { return t.schemaFrom(t.Input.Schema()) }

func (t *Totals) schemaFrom(in Schema) Schema {
	s := in
	if t.RowTotals {
		s = s.With(Column{Name: t.RowColumn, Type: Float, Nullable: true})
	}
	if t.ColumnTotals && t.LabelColumn != "" {
		if _, ok := s.Lookup(t.LabelColumn); !ok {
			s = s.With(Column{Name: t.LabelColumn, Type: String, Nullable: true})
		}
	}
	return s
}

// CombineValues merges rows that are identical on every column except
// Field into one row whose Field holds the array of their Field values in
// input order.
type CombineValues struct {
	Input Node
	Field string
}

func (c *CombineValues) Inputs() []Node { return []Node{c.Input} }
func (c *CombineValues) input() Node    { return c.Input }
func (c *CombineValues) WithInputs(in []Node) Node {
	cc := *c
	cc.Input = one(in, "CombineValues")
	return &cc
}
func (*CombineValues) isNode()          {}
func (c *CombineValues) Label() string  { return "CombineValues(" + QuoteName(c.Field) + ")" }
func (c *CombineValues) Schema() Schema { return c.schemaFrom(c.Input.Schema()) }

func (c *CombineValues) schemaFrom(in Schema) Schema {
	s := in
	t := Any
	if col, ok := s.Lookup(c.Field); ok {
		t = col.Type
	}
	return s.With(Column{Name: c.Field, Type: ArrayOf(t), Nullable: true})
}

// ChartSeries formats the Series group column of an Aggregate as text, ranks
// series by the sum of Value across row keys, and folds series beyond Limit
// into OtherStr when UseOther is set, or drops them otherwise. When UseNull
// is false, null series groups are dropped after aggregation; when UseNull is
// true, null series map to NullStr.
type ChartSeries struct {
	Input    Node
	Series   string
	Value    string
	Limit    int64
	Bottom   bool
	UseOther bool
	UseNull  bool
	NullStr  string
	OtherStr string
}

func (c *ChartSeries) Inputs() []Node { return []Node{c.Input} }
func (c *ChartSeries) input() Node    { return c.Input }
func (c *ChartSeries) WithInputs(in []Node) Node {
	cc := *c
	cc.Input = one(in, "ChartSeries")
	return &cc
}
func (*ChartSeries) isNode() {}
func (c *ChartSeries) Label() string {
	var b strings.Builder
	fmt.Fprintf(&b, "ChartSeries(%s, value=%s", QuoteName(c.Series), QuoteName(c.Value))
	if c.Limit > 0 {
		dir := "top"
		if c.Bottom {
			dir = "bottom"
		}
		fmt.Fprintf(&b, ", limit=%s %d", dir, c.Limit)
		if c.UseOther {
			fmt.Fprintf(&b, ", other=%s", strconv.Quote(c.OtherStr))
		}
	}
	if c.UseNull {
		fmt.Fprintf(&b, ", null=%s", strconv.Quote(c.NullStr))
	}
	b.WriteByte(')')
	return b.String()
}
func (c *ChartSeries) Schema() Schema { return c.schemaFrom(c.Input.Schema()) }

func (c *ChartSeries) schemaFrom(in Schema) Schema {
	return in.With(Column{Name: c.Series, Type: String, Nullable: true})
}

// NamedCTE is one common table expression bound by a With operator.
type NamedCTE struct {
	Name         string
	Plan         Node
	Materialized bool
}

// With binds named CTE subplans referenced by CTERef inside Body.
type With struct {
	CTEs []NamedCTE
	Body Node
}

func (w *With) Inputs() []Node {
	ins := make([]Node, len(w.CTEs)+1)
	for i, cte := range w.CTEs {
		ins[i] = cte.Plan
	}
	ins[len(w.CTEs)] = w.Body
	return ins
}

func (w *With) WithInputs(in []Node) Node {
	if len(in) != len(w.CTEs)+1 {
		panic(fmt.Sprintf("ir: With takes %d inputs, got %d", len(w.CTEs)+1, len(in)))
	}
	ctes := make([]NamedCTE, len(w.CTEs))
	for i, cte := range w.CTEs {
		cte.Plan = in[i]
		ctes[i] = cte
	}
	return &With{CTEs: ctes, Body: in[len(w.CTEs)]}
}

func (w *With) Schema() Schema {
	if w.Body == nil {
		return Schema{}
	}
	return w.Body.Schema()
}

func (*With) isNode() {}

func (w *With) Label() string {
	names := make([]string, len(w.CTEs))
	for i, cte := range w.CTEs {
		names[i] = QuoteName(cte.Name)
	}
	return "With(" + strings.Join(names, ", ") + ")"
}

// CTERef reads rows from a named CTE bound by an enclosing With operator.
type CTERef struct {
	Name string
	Out  Schema
}

func (*CTERef) Inputs() []Node { return nil }
func (r *CTERef) WithInputs(in []Node) Node {
	if len(in) != 0 {
		panic("ir: CTERef takes no inputs")
	}
	c := *r
	return &c
}
func (r *CTERef) Schema() Schema { return r.Out }
func (*CTERef) isNode()          {}
func (r *CTERef) Label() string  { return "CTERef(" + QuoteName(r.Name) + ")" }

// Export streams its input rows directly to an external destination URI
// (s3://... or allowlisted file://...) as Parquet or NDJSON shards.
type Export struct {
	Input                Node
	Destination          string
	Format               string // "parquet" (default) | "ndjson"
	Compression          string // "zstd" (default) | "snappy" | "uncompressed"
	PartitionBy          []string
	MaxFileSize          int64 // bytes; 0 uses default (256 MiB)
	RowGroupRows         int64 // rows; 0 uses default (128K)
	BloomColumns         []string
	MaxOpenWriters       int // 0 uses default (32)
	WriteSuccessManifest bool
}

func (e *Export) input() Node    { return e.Input }
func (e *Export) Inputs() []Node { return []Node{e.Input} }
func (e *Export) WithInputs(in []Node) Node {
	c := *e
	c.Input = one(in, "Export")
	return &c
}
func (*Export) isNode() {}

// Schema returns the summary schema produced when an Export statement finishes.
func (*Export) Schema() Schema {
	return ClosedSchema(
		Column{Name: "destination", Type: String},
		Column{Name: "format", Type: String},
		Column{Name: "compression", Type: String},
		Column{Name: "rows", Type: Int},
		Column{Name: "bytes", Type: Int},
		Column{Name: "files", Type: Int},
		Column{Name: "manifest", Type: String},
	)
}

func (e *Export) Label() string {
	var b strings.Builder
	b.WriteString("Export(")
	b.WriteString(strconv.Quote(e.Destination))
	if e.Format != "" {
		b.WriteString(", format=")
		b.WriteString(e.Format)
	}
	if e.Compression != "" {
		b.WriteString(", compression=")
		b.WriteString(e.Compression)
	}
	if len(e.PartitionBy) > 0 {
		b.WriteString(", partition_by=(")
		b.WriteString(strings.Join(e.PartitionBy, ", "))
		b.WriteByte(')')
	}
	if e.MaxFileSize > 0 {
		b.WriteString(", max_file_size=")
		b.WriteString(strconv.FormatInt(e.MaxFileSize, 10))
	}
	if len(e.BloomColumns) > 0 {
		b.WriteString(", bloom_columns=(")
		b.WriteString(strings.Join(e.BloomColumns, ", "))
		b.WriteByte(')')
	}
	b.WriteByte(')')
	return b.String()
}
