package ir

import (
	"errors"
	"fmt"
	"math"
	"strings"
)

// ValidationError reports one violated IR invariant.
type ValidationError struct {
	Node string
	Msg  string
}

func (e *ValidationError) Error() string { return "ir: " + e.Node + ": " + e.Msg }

// Validate checks the structural and typing invariants of a plan: operator
// shapes, column resolution against closed input schemas, function kinds,
// arity and static argument types, aggregate placement, and lambda scoping.
func Validate(p *Plan) error {
	if p == nil || p.Root == nil {
		return &ValidationError{Node: "plan", Msg: "empty plan"}
	}
	v := &validator{}
	v.node(p.Root)
	return errors.Join(v.errs...)
}

type validator struct {
	errs []error
	ctes map[string]Schema
}

func (v *validator) fail(n Node, format string, args ...any) {
	v.errs = append(v.errs, &ValidationError{Node: n.Label(), Msg: fmt.Sprintf(format, args...)})
}

// node validates n and its inputs and returns the output schema of n; ok
// is false when n has a nil input somewhere below it.
func (v *validator) node(n Node) (out Schema, ok bool) {
	if w, isWith := n.(*With); isWith {
		return v.validateWith(w)
	}
	var nodeBuf [2]Node
	ins := AppendInputs(nodeBuf[:0], n)
	var schemaBuf [2]Schema
	schemas := schemaBuf[:0]
	ok = true
	for _, in := range ins {
		if in == nil {
			v.fail(n, "nil input")
			return Schema{}, false
		}
		s, inOK := v.node(in)
		schemas = append(schemas, s)
		ok = ok && inOK
	}
	if !ok {
		for i, in := range ins {
			schemas[i] = in.Schema()
		}
	}
	var in Schema
	if len(ins) == 1 {
		in = schemas[0]
	}
	v.check(n, in, schemas)
	return DeriveSchema(n, schemas...), true
}

func (v *validator) validateWith(w *With) (Schema, bool) {
	prev := v.ctes
	scoped := make(map[string]Schema, len(prev)+len(w.CTEs))
	for k, s := range prev {
		scoped[k] = s
	}
	v.ctes = scoped
	defer func() { v.ctes = prev }()

	if len(w.CTEs) == 0 {
		v.fail(w, "with without CTEs")
	}
	seen := make(map[string]bool, len(w.CTEs))
	for _, cte := range w.CTEs {
		if cte.Name == "" {
			v.fail(w, "CTE without a name")
		} else if seen[cte.Name] {
			v.fail(w, "duplicate CTE %s", QuoteName(cte.Name))
		} else {
			seen[cte.Name] = true
		}
		if cte.Plan == nil {
			v.fail(w, "CTE %s has nil plan", QuoteName(cte.Name))
			continue
		}
		s, _ := v.node(cte.Plan)
		if cte.Name != "" {
			scoped[cte.Name] = s
		}
	}
	if w.Body == nil {
		v.fail(w, "nil input")
		return Schema{}, false
	}
	return v.node(w.Body)
}

// check validates the operator n itself against its input schemas.
func (v *validator) check(n Node, in Schema, inputs []Schema) {
	scalarIn := func(e Expr) { v.expr(n, e, in, false, nil) }

	switch x := n.(type) {
	case *Hide:
		if err := x.Fields.Validate(); err != nil {
			v.fail(n, "%v", err)
		}
	case *Scan:
		if x.TableFunc != nil && x.TableFunc.Name == "" {
			v.fail(n, "table function without a name")
		}
		for _, e := range x.Prune {
			v.expr(n, e, x.Out, false, nil)
		}
	case *CTERef:
		if x.Name == "" {
			v.fail(n, "CTE reference without a name")
		} else if _, ok := v.ctes[x.Name]; !ok {
			v.fail(n, "unknown CTE %s", QuoteName(x.Name))
		}
	case *Values:
		for i, r := range x.Rows {
			if len(r) != len(x.Out.Columns) {
				v.fail(n, "row %d has %d values for %d columns", i, len(r), len(x.Out.Columns))
			}
			for _, e := range r {
				if _, ok := e.(*Literal); !ok {
					v.fail(n, "row %d holds a non-literal %s", i, e)
				}
			}
		}
	case *Filter:
		scalarIn(x.Cond)
		v.boolean(n, x.Cond)
	case *Compute:
		var b SchemaBuilder
		b.Init(in, len(x.Assigns))
		for _, a := range x.Assigns {
			if a.Name == "" {
				v.fail(n, "assignment without a name")
			}
			v.expr(n, a.Expr, b.Schema(), false, nil)
			b.With(Column{Name: a.Name, Type: a.Expr.Type(), Nullable: true})
		}
	case *Project:
		if len(x.Names) == 0 {
			v.fail(n, "no columns")
		}
		if !in.Open {
			var known map[string]bool
			if len(in.Columns) > wideSchema && len(x.Names) > 8 {
				known = make(map[string]bool, len(in.Columns))
				for _, c := range in.Columns {
					known[c.Name] = true
				}
			}
			for _, name := range x.Names {
				if !IsNamePattern(name) && !known[name] {
					if _, ok := in.Resolve(name); !ok {
						v.fail(n, "unknown column %s", QuoteName(name))
					}
				}
			}
		}
	case *Aggregate:
		names := map[string]bool{}
		for _, g := range x.Groups {
			scalarIn(g.Expr)
			v.unique(n, names, g.Name)
		}
		for _, a := range x.Aggs {
			v.unique(n, names, a.Name)
			v.agg(n, a.Agg, in, AggregateFunc)
		}
		if len(x.Aggs) == 0 && len(x.Groups) == 0 {
			v.fail(n, "no groups and no aggregates")
		}
	case *Window:
		for _, g := range x.PartitionBy {
			scalarIn(g.Expr)
		}
		for _, k := range x.OrderBy {
			scalarIn(k.Expr)
		}
		names := map[string]bool{}
		for _, f := range x.Funcs {
			v.unique(n, names, f.Name)
			v.agg(n, f.Agg, in, WindowFunc)
		}
		switch x.Frame.Kind {
		case FramePartition, FrameRunning:
		case FrameBounds:
			if x.Frame.Unit != FrameUnitRows && x.Frame.Unit != FrameUnitRange {
				v.fail(n, "invalid frame unit")
			}
			if x.Frame.Start.Kind == BoundUnboundedFollowing {
				v.fail(n, "frame start cannot be UNBOUNDED FOLLOWING")
			}
			if x.Frame.End.Kind == BoundUnboundedPreceding {
				v.fail(n, "frame end cannot be UNBOUNDED PRECEDING")
			}
			if (x.Frame.Start.Kind == BoundPreceding || x.Frame.Start.Kind == BoundFollowing) && x.Frame.Start.Offset < 0 {
				v.fail(n, "negative frame start offset %d", x.Frame.Start.Offset)
			}
			if (x.Frame.End.Kind == BoundPreceding || x.Frame.End.Kind == BoundFollowing) && x.Frame.End.Offset < 0 {
				v.fail(n, "negative frame end offset %d", x.Frame.End.Offset)
			}
		default:
			v.fail(n, "invalid frame kind")
		}
	case *Sort:
		if len(x.Keys) == 0 {
			v.fail(n, "no sort keys")
		}
		for _, k := range x.Keys {
			scalarIn(k.Expr)
		}
	case *TopN:
		if len(x.Keys) == 0 || x.Count < 0 {
			v.fail(n, "TopN needs keys and a non-negative count")
		}
		for _, k := range x.Keys {
			scalarIn(k.Expr)
		}
	case *Limit:
		if x.Count < -1 || x.Offset < 0 {
			v.fail(n, "invalid count %d or offset %d", x.Count, x.Offset)
		}
	case *Dedup:
		if len(x.Keys) == 0 || x.Count < 1 {
			v.fail(n, "dedup needs keys and a count of at least 1")
		}
		for _, k := range x.Keys {
			scalarIn(k)
		}
	case *Join:
		if len(x.LeftKeys) != len(x.RightKeys) {
			v.fail(n, "%d left keys for %d right keys", len(x.LeftKeys), len(x.RightKeys))
		}
		ls, rs := inputs[0], inputs[1]
		for _, k := range x.LeftKeys {
			v.expr(n, k, ls, false, nil)
		}
		for _, k := range x.RightKeys {
			v.expr(n, k, rs, false, nil)
		}
		if x.Cond != nil {
			both := UnionSchemas(ls, rs)
			addQualified := func(q string, s Schema) {
				if q == "" {
					return
				}
				for _, c := range s.Columns {
					cc := c
					cc.Name = q + "." + c.Name
					both.Columns = append(both.Columns, cc)
				}
			}
			addQualified(x.LeftQualifier, ls)
			addQualified(x.RightQualifier, rs)
			v.expr(n, x.Cond, both, false, nil)
			v.boolean(n, x.Cond)
		}
		if x.Kind != JoinCross && len(x.LeftKeys) == 0 && x.Cond == nil {
			v.fail(n, "%s join without a condition", x.Kind)
		}
	case *Union:
		if len(x.Sources) == 0 {
			v.fail(n, "no inputs")
		}
	case *Extract:
		scalarIn(x.Source)
		if len(x.Outputs) == 0 {
			v.fail(n, "no output columns")
		}
		if x.Pattern == "" {
			v.fail(n, "empty pattern")
		}
	case *Patterns:
		scalarIn(x.Source)
	case *FillNull:
		for _, a := range x.Fields {
			scalarIn(a.Expr)
		}
		if len(x.Fields) == 0 && x.Default == nil {
			v.fail(n, "nothing to fill")
		}
		if x.Default != nil {
			scalarIn(x.Default)
		}
	case *Unnest:
		if x.Field == "" {
			v.fail(n, "no field")
		}
	case *Transpose:
		if x.MaxRows < 1 {
			v.fail(n, "max rows must be positive")
		}
	case *ChartSeries:
		if x.Limit < 0 {
			v.fail(n, "negative limit %d", x.Limit)
		}
		agg, ok := x.Input.(*Aggregate)
		if !ok {
			v.fail(n, "input must be Aggregate, got %s", x.Input.Label())
			return
		}
		hasSeries := false
		for _, g := range agg.Groups {
			if g.Name == x.Series {
				hasSeries = true
				break
			}
		}
		if !hasSeries {
			v.fail(n, "unknown series column %s", QuoteName(x.Series))
		}
		hasValue := false
		for _, a := range agg.Aggs {
			if a.Name == x.Value {
				hasValue = true
				break
			}
		}
		if !hasValue {
			v.fail(n, "unknown value column %s", QuoteName(x.Value))
		}
	case *Export:
		if strings.TrimSpace(x.Destination) == "" {
			v.fail(n, "export destination must not be empty")
		}
		switch x.Format {
		case "", "parquet", "ndjson":
		default:
			v.fail(n, "unsupported export format %q", x.Format)
		}
		switch x.Compression {
		case "", "zstd", "snappy", "uncompressed":
		default:
			v.fail(n, "unsupported export compression %q", x.Compression)
		}
		if x.MaxFileSize < 0 {
			v.fail(n, "negative export max_file_size %d", x.MaxFileSize)
		}
		if x.RowGroupRows < 0 {
			v.fail(n, "negative export row_group_rows %d", x.RowGroupRows)
		}
		if x.MaxOpenWriters < 0 {
			v.fail(n, "negative export max_open_writers %d", x.MaxOpenWriters)
		}
		if !in.Open {
			for _, col := range x.PartitionBy {
				if _, ok := in.Resolve(col); !ok {
					v.fail(n, "export partition_by column %q not in schema", col)
				}
			}
			for _, col := range x.BloomColumns {
				if _, ok := in.Resolve(col); !ok {
					v.fail(n, "export bloom_columns column %q not in schema", col)
				}
			}
		}
	}
}

func (v *validator) unique(n Node, seen map[string]bool, name string) {
	if name == "" {
		v.fail(n, "output without a name")
		return
	}
	if seen[name] {
		v.fail(n, "duplicate output column %s", QuoteName(name))
	}
	seen[name] = true
}

func (v *validator) boolean(n Node, e Expr) {
	switch e.Type().Kind {
	case KindBool, KindAny, KindNull:
	default:
		v.fail(n, "condition %s has type %s, want bool", e, e.Type())
	}
}

func (v *validator) agg(n Node, a *AggCall, in Schema, place FuncKind) {
	if a == nil || a.Func == nil {
		v.fail(n, "aggregate without a function")
		return
	}
	switch {
	case a.Func.Kind == AggregateFunc:
	case a.Func.Kind == WindowFunc && place == WindowFunc:
	default:
		v.fail(n, "%s is a %s function", a.Func.Name, a.Func.Kind)
	}
	types := make([]Type, len(a.Args))
	for i, arg := range a.Args {
		v.expr(n, arg, in, false, nil)
		types[i] = arg.Type()
		if prm, ok := a.Func.ParamFor(i); ok && prm.Const {
			if _, lit := arg.(*Literal); !lit {
				v.fail(n, "%s: argument %d must be a constant", a.Func.Name, i+1)
			}
		}
	}
	if _, err := a.Func.Check(types); err != nil {
		v.fail(n, "%v", err)
	}
	if a.Filter != nil {
		v.expr(n, a.Filter, in, false, nil)
		v.boolean(n, a.Filter)
	}
}

func (v *validator) expr(n Node, e Expr, in Schema, inLambdaArg bool, scope []*LambdaParam) {
	if e == nil {
		v.fail(n, "nil expression")
		return
	}
	switch x := e.(type) {
	case *FieldRef:
		if _, ok := in.Resolve(x.Name); !ok {
			v.fail(n, "unknown column %s", QuoteName(x.Name))
		}
	case *LambdaParam:
		for _, p := range scope {
			if p == x || p.Name == x.Name {
				return
			}
		}
		v.fail(n, "lambda parameter %s outside its lambda", x.Name)
	case *Lambda:
		if !inLambdaArg {
			v.fail(n, "lambda %s outside a function argument", x)
		}
		v.expr(n, x.Body, in, false, append(append([]*LambdaParam(nil), scope...), x.Params...))
		return
	case *AggCall:
		v.fail(n, "aggregate %s used as a scalar expression", x)
	case *Call:
		if x.Func == nil {
			v.fail(n, "call without a function")
			return
		}
		if x.Func.Kind != ScalarFunc {
			v.fail(n, "%s is a %s function", x.Func.Name, x.Func.Kind)
		}
		types := make([]Type, len(x.Args))
		for i, a := range x.Args {
			prm, _ := x.Func.ParamFor(i)
			if prm.Lambda > 0 {
				l, ok := a.(*Lambda)
				if !ok {
					v.fail(n, "%s: argument %d must be a lambda", x.Func.Name, i+1)
				} else if len(l.Params) > prm.Lambda {
					v.fail(n, "%s: argument %d takes at most %d lambda parameters", x.Func.Name, i+1, prm.Lambda)
				}
			}
			if prm.Const {
				if _, lit := a.(*Literal); !lit {
					v.fail(n, "%s: argument %d must be a constant", x.Func.Name, i+1)
				}
			}
			v.expr(n, a, in, prm.Lambda > 0, scope)
			types[i] = a.Type()
		}
		if _, err := x.Func.Check(types); err != nil {
			v.fail(n, "%v", err)
		}
		return
	case *Subquery:
		if x.Plan == nil {
			v.fail(n, "subquery without a plan")
		} else {
			s, ok := v.node(x.Plan)
			if !ok {
				s = x.Plan.Schema()
			}
			if x.Mode == SubqueryScalar && !s.Open && len(s.Columns) != 1 {
				v.fail(n, "scalar subquery returns %d columns", len(s.Columns))
			}
			if x.Mode == SubqueryIn && !s.Open && len(s.Columns) != len(x.Args) {
				v.fail(n, "IN subquery returns %d columns for %d values", len(s.Columns), len(x.Args))
			}
			if x.Mode == SubqueryExists && len(x.Args) > 0 && !s.Open && len(s.Columns) != len(x.Args) {
				v.fail(n, "EXISTS subquery returns %d columns for %d correlated values", len(s.Columns), len(x.Args))
			}
		}
	case *InSet:
		if x.Set == nil {
			v.fail(n, "InSet without a set")
		}
	case *Lookup:
		if x.Table == nil {
			v.fail(n, "Lookup without a table")
		}
		if len(x.Keys) == 0 {
			v.fail(n, "Lookup without keys")
		}
	case *BM25:
		if len(x.Clauses) == 0 || (x.Op != BM25Or && x.Op != BM25And) ||
			x.MinShouldMatch < 0 || x.MinShouldMatch > len(x.Clauses) ||
			!(x.K1 > 0 && x.K1 <= math.MaxFloat32 && x.B >= 0 && x.B <= 1 && x.TieBreaker >= 0 && x.TieBreaker <= 1) {
			v.fail(n, "invalid BM25 parameters")
		}
		for _, c := range x.Clauses {
			if c.Search == nil || c.Must && c.MustNot || !(c.Boost > 0 && c.Boost <= math.MaxFloat32) {
				v.fail(n, "invalid BM25 clause")
				return
			}
		}
	case *Search:
		if x.Pattern == "" {
			v.fail(n, "empty search pattern")
		}
		if x.Slop < 0 || (x.Slop != 0 && x.Mode != SearchPhrase && x.Mode != SearchPhrasePrefix) {
			v.fail(n, "slop %d of a %s search", x.Slop, x.Mode)
		}
		if fuzzy := x.Mode == SearchFuzzy; fuzzy && (x.Edits < 1 || x.Edits > MaxSearchEdits) {
			v.fail(n, "a fuzzy search within %d edits", x.Edits)
		} else if x.PrefixLength < 0 || (!fuzzy && (x.Edits != 0 || x.PrefixLength != 0 || x.NoSwaps)) {
			v.fail(n, "edits of a %s search", x.Mode)
		}
	}
	for _, c := range ExprChildren(e) {
		v.expr(n, c, in, false, scope)
	}
}
