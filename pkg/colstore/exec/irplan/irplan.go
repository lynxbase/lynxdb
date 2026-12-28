// Package irplan plans queries in the canonical IR onto the columnar
// executor. It takes the plans that executor can run: a scan with filters,
// computed columns, one aggregate with a filter and computed columns above
// it, a choice of columns or whole events, a sort, a limit, and the first
// row of each key.
// Anything else is refused with ErrUnsupported and a name of what it met.
package irplan

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irfunc"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// ErrUnsupported reports a plan that is valid but that the executor cannot
// run.
var ErrUnsupported = errors.New("irplan: not supported")

// Options sets how a plan is translated.
type Options struct {
	// ScoreSnapshot is the input corpus for a row expression.
	ScoreSnapshot func() *colstore.Snapshot
	// Now is the time that relative times count from; the zero time means
	// the time of the call.
	Now time.Time
	// Ctx is checked while building large literal sets.
	Ctx context.Context
	// Account receives charges for sets held by the compiled plan (such as
	// literal IN maps); the caller releases it when the query ends.
	Account *mem.Account
}

func unsupported(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrUnsupported, fmt.Sprintf(format, args...))
}

// newTranslator returns a translator of the operators of one plan.
func newTranslator(opts Options) *translator {
	t := &translator{
		now:    opts.Now,
		corpus: opts.ScoreSnapshot,
		ctx:    opts.Ctx,
		acct:   opts.Account,
		env:    map[string]*exec.Expr{},
		params: map[*ir.LambdaParam]string{},
	}
	if t.now.IsZero() {
		t.now = time.Now()
	}

	return t
}

// Expr returns the executor's expression for a value over the fields of a
// row, which an exec.RowExpr computes row by row: a field is the column of
// its name, read whatever kinds it holds, and the time is in nanoseconds.
// It fails for an expression that is not valid.
func Expr(e ir.Expr, opts Options) (*exec.Expr, error) {
	t := newTranslator(opts)
	t.rows = true

	return t.expr(e)
}

// Cond is Expr for a condition, which exec.RowExpr.True tests as the
// filter of a scan would.
func Cond(e ir.Expr, opts Options) (*exec.Expr, error) {
	t := newTranslator(opts)
	t.rows = true

	return t.pred(e, false, false)
}

// Plan returns the executor's plan for p.
func Plan(p *ir.Plan, opts Options) (exec.Node, error) {
	t := newTranslator(opts)
	// The operators from the scan upwards.
	var chain []ir.Node
	for n := p.Root; n != nil; {
		chain = append(chain, n)
		in := n.Inputs()
		if len(in) > 1 {
			return nil, unsupported("%s reads more than one input", n.Label())
		}
		if len(in) == 0 {
			break
		}
		n = in[0]
	}
	for i := len(chain) - 1; i >= 0; i-- {
		if err := t.node(chain[i]); err != nil {
			return nil, err
		}
	}

	return t.plan()
}

// Rows returns the plan that gives the events of a scan as rows: those in
// its time range that pass the conditions among its hints which the executor
// has operations for, with the columns it names or else whole, and no more
// of them than its limit. The conditions it leaves out are for the operators
// above the scan, which hold them all.
func Rows(scan *ir.Scan, opts Options) (exec.Node, error) {
	t := newTranslator(opts)
	if err := t.node(&ir.Scan{Time: scan.Time}); err != nil {
		return nil, err
	}
	for _, hint := range scan.Prune {
		if p, err := t.pred(hint, false, true); err == nil {
			t.filter = append(t.filter, p)
		}
	}
	if scan.Columns != nil {
		// The time stands for the row where no column is asked for.
		names := scan.Columns
		if len(names) == 0 {
			names = []string{ir.TimeColumn}
		}
		if err := t.project(&ir.Project{Names: names}); err != nil {
			return nil, err
		}
	}
	if scan.Limit > 0 {
		t.sort = &exec.Sort{Limit: int(scan.Limit)}
	}

	return t.plan()
}

// translator builds a plan from the operators of a query from its scan
// upwards.
type translator struct {
	corpus     func() *colstore.Snapshot
	hidden     ir.HiddenFields
	restricted bool
	anySearch  bool
	now        time.Time
	ctx        context.Context
	acct       *mem.Account
	// rows is set for an expression computed one row at a time, in the
	// order the rows come, which a function that gives another value each
	// time it is called needs.
	rows bool
	// fold enables folding query-constant subexpressions to literals during
	// filter translation so time bounds push down into scan pruning without
	// folding aggregate arguments into bare literals.
	fold bool
	// params maps the parameters of the lambdas that the expressions hold
	// to the columns that stand for them.
	params map[*ir.LambdaParam]string
	filter []*exec.Expr
	// env maps the name of a computed or renamed column to its expression:
	// over the table's paths below an aggregate, over the aggregate's
	// columns above it.
	env map[string]*exec.Expr
	// cols lists the output columns once an operator has named them. Until
	// then the rows are whole events: every stored field less gone, with
	// the fields of assigned as env defines them. scanCols holds the pruned
	// column list recorded on *ir.Scan when column pruning proved a finite
	// set of columns suffices for operators above this subplan.
	cols     []exec.Named
	named    bool
	scanCols []string
	assigned []string
	gone     []string
	// unseen holds the columns that order the rows and that an operator
	// above the sort left out of the output.
	unseen           []exec.Named
	agg              *exec.Aggregate
	aggGroups        []ir.NamedExpr
	having           []*exec.Expr
	stream           *exec.StreamStats
	postStreamFilter []*exec.Expr
	sort             *exec.Sort
	// dedup holds the keys whose every combination keeps its first row.
	dedup []exec.Named
	// totals is set once a column stands for a total over the groups, which
	// a later filter of the groups would change.
	totals bool
}

func (t *translator) node(n ir.Node) error {
	if t.sort != nil {
		return t.aboveSort(n)
	}
	switch n := n.(type) {
	case *ir.Scan:
		t.scanCols = n.Columns
		hasLo, lo, hasHi, hi, empty := n.Time.ResolveNanos(t.now)
		if empty {
			t.filter = append(t.filter, exec.Bool(false))
		} else {
			if hasLo {
				t.filter = append(t.filter, exec.Ge(exec.Time(), exec.Int(lo)))
			}
			if hasHi {
				t.filter = append(t.filter, exec.Lt(exec.Time(), exec.Int(hi)))
			}
		}
	case *ir.Hide:
		// A predicate below Hide may itself search every field. It needs a
		// separate pass before the visibility of those fields changes.
		if t.anySearch {
			return unsupported("hide after an all-field search")
		}
		t.restricted = true
		t.hidden = append(t.hidden, n.Fields...)
	case *ir.Filter:
		if t.restricted && t.agg == nil {
			// Only a token test can share the scan without evaluating arbitrary
			// user expressions on rows outside the restriction.
			if _, ok := n.Cond.(*ir.Search); !ok {
				return unsupported("filter above hide")
			}
		}
		if t.dedup != nil || t.totals {
			return unsupported("a filter above the first rows of keys or above a total of the groups")
		}
		prevFold := t.fold
		t.fold = true
		p, err := t.pred(n.Cond, false, t.agg == nil)
		t.fold = prevFold
		if err != nil {
			return err
		}
		if t.agg != nil {
			t.having = append(t.having, p)
		} else if t.stream != nil {
			t.postStreamFilter = append(t.postStreamFilter, p)
		} else {
			t.filter = append(t.filter, p)
		}
	case *ir.Compute:
		for _, a := range n.Assigns {
			e, err := t.expr(a.Expr)
			if err != nil {
				return err
			}
			t.set(a.Name, e)
		}
	case *ir.Extract:
		return t.extract(n)
	case *ir.FillNull:
		return t.fill(n)
	case *ir.Project:
		return t.project(n)
	case *ir.RenameColumns:
		return t.rename(n)
	case *ir.Aggregate:
		return t.aggregate(n)
	case *ir.ChartSeries:
		return t.chartSeries(n)
	case *ir.Window:
		if t.agg == nil && n.Frame.Kind == ir.FrameRunning {
			return t.streamStats(n)
		}

		return t.total(n)
	case *ir.Dedup:
		if n.Count < 1 || n.Consecutive || len(n.Keys) == 0 || t.agg != nil || t.dedup != nil || t.stream != nil {
			return unsupported("%s", n.Label())
		}
		if n.Count == 1 && n.Nulls == ir.DedupDropNulls {
			for _, k := range n.Keys {
				e, err := t.expr(k)
				if err != nil {
					return err
				}
				t.addPresent(e)
				t.dedup = append(t.dedup, exec.Named{Name: fmt.Sprintf("\x00key%d", len(t.dedup)), Expr: e})
			}

			return nil
		}
		keepNull := n.Nulls == ir.DedupKeepNulls
		nullGroups := n.Nulls == ir.DedupNullGroups
		keys := make([]*exec.Expr, len(n.Keys))
		for i, k := range n.Keys {
			var err error
			keys[i], err = t.expr(k)
			if err != nil {
				return err
			}
			if !keepNull && !nullGroups {
				t.addPresent(keys[i])
			}
		}
		t.sort = &exec.Sort{Dedup: &exec.Dedup{
			Keys:       keys,
			Count:      int(min(n.Count, math.MaxInt)),
			KeepNull:   keepNull,
			NullGroups: nullGroups,
		}}
	case *ir.Sort:
		return t.order(n.Keys, 0)
	case *ir.TopN:
		if n.Count <= 0 || n.Offset != 0 {
			return unsupported("%s", n.Label())
		}

		return t.order(n.Keys, n.Count)
	case *ir.Limit:
		t.sort = &exec.Sort{}

		return t.limit(n)
	default:
		return unsupported("%s", n.Label())
	}

	return nil
}

func (t *translator) limit(n *ir.Limit) error {
	if n.Offset != 0 || n.Count <= 0 {
		return unsupported("%s", n.Label())
	}
	if count := int(n.Count); t.sort.Limit == 0 || count < t.sort.Limit {
		t.sort.Limit = count
	}

	return nil
}

// aboveSort takes the operators that give the same rows below a sort and
// a limit as above them: a choice among the columns that keeps the sort's
// own, and columns computed under other names.
func (t *translator) aboveSort(n ir.Node) error {
	sorts := func(name string) bool {
		for _, by := range t.sort.By {
			if by.Column == name {
				return true
			}
		}

		return false
	}
	refused := unsupported("%s above a sort or a limit", n.Label())
	switch n := n.(type) {
	case *ir.Limit:
		return t.limit(n)
	case *ir.Filter:
		if t.restricted || t.sort.Limit != 0 || t.sort.Dedup != nil || t.agg != nil || t.dedup != nil || t.stream != nil {
			return refused
		}
		p, err := t.pred(n.Cond, false, true)
		if err != nil {
			return err
		}
		t.filter = append(t.filter, p)
		return nil
	case *ir.Dedup:
		if n.Count < 1 || n.Consecutive || len(n.Keys) == 0 || t.sort.Limit != 0 || t.sort.Dedup != nil || t.agg != nil || t.dedup != nil || t.stream != nil || len(t.sort.By) != 1 {
			return refused
		}
		by, err := t.ordering(t.sort.By[0].Column)
		if err != nil || by.Op != exec.OpColumn || by.Path != part.TimePath || by.Kind != vec.KindInt {
			return refused
		}
		keepNull := n.Nulls == ir.DedupKeepNulls
		nullGroups := n.Nulls == ir.DedupNullGroups
		keys := make([]*exec.Expr, len(n.Keys))
		for i, k := range n.Keys {
			keys[i], err = t.expr(k)
			if err != nil {
				return err
			}
			if !keepNull && !nullGroups {
				t.addPresent(keys[i])
			}
		}
		t.sort.Dedup = &exec.Dedup{
			Keys:       keys,
			Count:      int(min(n.Count, math.MaxInt)),
			KeepNull:   keepNull,
			NullGroups: nullGroups,
		}
		return nil
	case *ir.Extract:
		for _, c := range n.Outputs {
			if sorts(c.Name) {
				return refused
			}
		}
		return t.extract(n)
	case *ir.RenameColumns:
		for _, rename := range n.Renames {
			if sorts(rename.From) || sorts(rename.To) {
				return refused
			}
		}
		return t.rename(n)
	case *ir.Project:
		// What the sort reads keeps ordering the rows when the choice of
		// columns leaves it out.
		ordering := make([]exec.Named, 0, len(t.sort.By))
		for _, by := range t.sort.By {
			if slices.ContainsFunc(t.unseen, func(c exec.Named) bool { return c.Name == by.Column }) {
				continue
			}
			e, err := t.shown(by.Column)
			if err != nil {
				return err
			}
			ordering = append(ordering, exec.Named{Name: by.Column, Expr: e})
		}
		if err := t.project(n); err != nil {
			return err
		}
		for _, c := range ordering {
			if _, err := t.shown(c.Name); err != nil || (!t.named && slices.Contains(t.gone, c.Name)) {
				t.unseen = append(t.unseen, c)
			}
		}

		return nil
	case *ir.Compute:
		for _, a := range n.Assigns {
			if sorts(a.Name) {
				return refused
			}
		}
		for _, a := range n.Assigns {
			e, err := t.expr(a.Expr)
			if err != nil {
				return err
			}
			t.set(a.Name, e)
		}

		return nil
	}

	return refused
}

// ordering returns the expression that orders by name, whether name is still
// among the output columns or was hidden by a projection above the sort.
func (t *translator) ordering(name string) (*exec.Expr, error) {
	for _, c := range t.unseen {
		if c.Name == name {
			return c.Expr, nil
		}
	}

	return t.shown(name)
}

// shown returns what the output column name holds; it is an error for a
// name that the named columns do not have.
func (t *translator) shown(name string) (*exec.Expr, error) {
	if !t.named {
		return t.field(name)
	}
	for _, c := range t.cols {
		if c.Name == name {
			return c.Expr, nil
		}
	}

	return nil, unsupported("a sort by %s, which is not among the columns", name)
}

// total translates the sum of a column of an aggregate over all of its
// groups, which every group then holds.
func (t *translator) total(n *ir.Window) error {
	if t.agg == nil || n.Frame.Kind != ir.FramePartition || len(n.PartitionBy) != 0 || len(n.OrderBy) != 0 {
		return unsupported("%s; a window gives the sum of a column of an aggregate over all of its groups", n.Label())
	}
	for _, f := range n.Funcs {
		call := f.Agg
		refused := unsupported("the window function %s; a window gives the sum of a column of an aggregate", call)
		if call.Func.Name != "sum" || len(call.Args) != 1 || call.Filter != nil {
			return refused
		}
		e, err := t.expr(call.Args[0])
		if err != nil {
			return err
		}
		if e.Op != exec.OpColumn {
			return refused
		}
		t.set(f.Name, exec.Total(e))
	}
	t.totals = true

	return nil
}

// streamStats translates a running window (PPL streamstats without ORDER BY)
// into a parallel-prefix exec.StreamStats node over the scan.
func (t *translator) streamStats(n *ir.Window) error {
	if t.agg != nil || t.dedup != nil || t.stream != nil {
		return unsupported("%s above an aggregate, streamstats, or dedup", n.Label())
	}
	if len(n.OrderBy) != 0 || n.DropNullPartitions || len(n.Funcs) == 0 || n.Frame.Rows < 0 || n.Frame.Rows > 4096 {
		return unsupported("%s", n.Label())
	}
	keys := make([]exec.Named, len(n.PartitionBy))
	for i, p := range n.PartitionBy {
		e, err := t.expr(p.Expr)
		if err != nil {
			return err
		}
		keys[i] = exec.Named{Name: p.Name, Expr: e}
	}
	aggs := make([]exec.Agg, len(n.Funcs))
	for i, f := range n.Funcs {
		if f.Agg == nil || f.Agg.Func == nil || f.Agg.Func.Kind != ir.AggregateFunc {
			return unsupported("%s", n.Label())
		}
		out, err := t.aggCall(f)
		if err != nil {
			return err
		}
		switch out.Func {
		case exec.Count, exec.Sum, exec.Avg, exec.Min, exec.Max, exec.Var, exec.Stdev, exec.VarPop, exec.StdevPop:
		default:
			return unsupported("streamstats function %s", f.Agg.Func.Name)
		}
		aggs[i] = out
	}
	t.stream = &exec.StreamStats{
		Keys:           keys,
		Aggs:           aggs,
		Window:         n.Frame.Rows,
		ExcludeCurrent: n.Frame.ExcludeCurrent,
	}
	for i, f := range n.Funcs {
		t.set(f.Name, exec.StreamCol(i, exec.StreamColKinds(aggs[i].Func)))
	}

	return nil
}

// addPresent appends a filter requiring e to be non-null and present, omitting
// tautological non-null literals and collapsing null literals to false.
func (t *translator) addPresent(e *exec.Expr) {
	var pred *exec.Expr
	if e.Op == exec.OpLiteral {
		if !e.Value.IsNull() {
			return
		}
		pred = exec.Bool(false)
	} else {
		pred = present(e)
	}
	if t.stream != nil {
		t.postStreamFilter = append(t.postStreamFilter, pred)
	} else {
		t.filter = append(t.filter, pred)
	}
}

// present is true for the rows in which e has a value that is not null.
func present(e *exec.Expr) *exec.Expr {
	return exec.Not(exec.Or(exec.IsNull(e), exec.IsMissing(e)))
}

func (t *translator) order(keys []ir.SortKey, limit int64) error {
	t.sort = &exec.Sort{Limit: int(limit)}
	for i, k := range keys {
		if ref, ok := k.Expr.(*ir.FieldRef); ok {
			t.sort.By = append(t.sort.By, exec.Order{Column: ref.Name, Desc: k.Desc, NullsFirst: k.NullsFirst, Lexical: k.Lexical})

			continue
		}
		cast, ok := k.Expr.(*ir.Cast)
		if _, score := k.Expr.(*ir.BM25); !score && (!ok || !cast.To.IsNumeric()) {
			return unsupported("a sort by %s; compute it as a column first", k.Expr)
		}
		e, err := t.expr(k.Expr)
		if err != nil {
			return err
		}
		name := fmt.Sprintf("\x00sort%d", i)
		t.unseen = append(t.unseen, exec.Named{Name: name, Expr: e})
		t.sort.By = append(t.sort.By, exec.Order{Column: name, Desc: k.Desc, NullsFirst: k.NullsFirst, Lexical: k.Lexical})
	}

	return nil
}

func (t *translator) project(n *ir.Project) error {
	for _, name := range n.Names {
		if strings.ContainsAny(name, "*?") {
			return unsupported("the column pattern %s", name)
		}
	}
	if n.Drop {
		if t.named {
			for _, name := range n.Names {
				for _, c := range t.cols {
					if hasObjectPrefix(name, c.Name) {
						return unsupported("dropping %s from projected object %s", name, c.Name)
					}
				}
			}
		}
		for _, name := range n.Names {
			t.drop(name)
		}

		return nil
	}
	cols := make([]exec.Named, 0, len(n.Names))
	for _, name := range n.Names {
		e, err := t.field(name)
		if err != nil {
			return err
		}
		cols = append(cols, exec.Named{Name: name, Expr: e})
	}
	t.cols, t.named = cols, true

	return nil
}

// fill gives the columns that the node names their own value where they
// hold one and the node's value where they hold null or nothing.
func (t *translator) fill(n *ir.FillNull) error {
	otherwise, ok := ir.LookupFunc("coalesce")
	if len(n.Fields) == 0 || !ok {
		return unsupported("%s", n.Label())
	}
	cols := make([]*exec.Expr, len(n.Fields))
	for i, f := range n.Fields {
		var err error
		filled := &ir.Call{Func: otherwise, Args: []ir.Expr{&ir.FieldRef{Name: f.Name, T: ir.Any}, f.Expr}, T: ir.Any}
		if cols[i], err = t.expr(filled); err != nil {
			return err
		}
	}
	for i, f := range n.Fields {
		t.set(f.Name, cols[i])
	}

	return nil
}

// extract takes the columns that a regular expression captures in a text
// as OpExtract expressions sharing one compiled regex; a text without a
// match gives them null, or the empty string where the node asks for it.
func (t *translator) extract(n *ir.Extract) error {
	if n.MaxMatches > 1 {
		return unsupported("%s", n.Label())
	}
	spec, err := exec.NewRegexSpec(n.Pattern)
	if err != nil {
		return unsupported("%s: %v", n.Label(), err)
	}
	src, err := t.extractSource(n.Source)
	if err != nil {
		return err
	}
	// The columns are read from the text as it is before any of them is set.
	cols := make([]*exec.Expr, len(n.Outputs))
	for i, c := range n.Outputs {
		group := spec.Re.SubexpIndex(c.Name)
		if group < 0 {
			return unsupported("%s, which has no group %s", n.Label(), c.Name)
		}
		cols[i] = exec.Extract(src, spec, group, n.NoMatchEmpty)
	}
	for i, c := range n.Outputs {
		t.set(c.Name, cols[i])
	}

	return nil
}

// extractSource translates the input of an ir.Extract, formatting timestamps
// and durations as event.Value.String does since exec stores them as int64
// nanoseconds.
func (t *translator) extractSource(e ir.Expr) (*exec.Expr, error) {
	switch e.Type().Kind {
	case ir.KindTimestamp:
		return t.native(func() exec.Func {
			return func(args []exec.Value, buf []byte) (exec.Value, []byte) {
				if args[0].Kind != vec.KindInt {
					return exec.Value{Kind: vec.KindNull}, buf
				}
				start := len(buf)
				buf = time.Unix(0, args[0].Int).UTC().AppendFormat(buf, time.RFC3339Nano)

				return exec.Value{Kind: vec.KindString, Bytes: buf[start:]}, buf
			}
		}, "extract_timestamp", []ir.Expr{e}, true, vec.KindString)
	case ir.KindDuration:
		return t.native(func() exec.Func {
			return func(args []exec.Value, buf []byte) (exec.Value, []byte) {
				if args[0].Kind != vec.KindInt {
					return exec.Value{Kind: vec.KindNull}, buf
				}
				start := len(buf)
				buf = append(buf, time.Duration(args[0].Int).String()...)

				return exec.Value{Kind: vec.KindString, Bytes: buf[start:]}, buf
			}
		}, "extract_duration", []ir.Expr{e}, true, vec.KindString)
	}

	return t.expr(e)
}

func (t *translator) rename(n *ir.RenameColumns) error {
	for _, r := range n.Renames {
		if strings.Contains(r.From, "*") || strings.Contains(r.To, "*") {
			return unsupported("the rename pattern %s", r.From)
		}
		e, err := t.field(r.From)
		if err != nil {
			return err
		}
		if !t.named {
			t.drop(r.From)
			t.set(r.To, e)

			continue
		}
		renamed := false
		for i := range t.cols {
			if t.cols[i].Name == r.From {
				t.cols[i].Name, renamed = r.To, true
			}
		}
		if !renamed {
			return unsupported("the rename of %s, which is not among the columns", r.From)
		}
		delete(t.env, r.From)
		t.env[r.To] = e
	}

	return nil
}

func hasObjectPrefix(name, prefix string) bool {
	return len(name) > len(prefix) && name[len(prefix)] == '.' && strings.HasPrefix(name, prefix)
}

// drop removes the column name from the output.
func (t *translator) drop(name string) {
	if t.named {
		t.cols = slices.DeleteFunc(t.cols, func(c exec.Named) bool {
			return c.Name == name || hasObjectPrefix(c.Name, name)
		})

		return
	}
	for k := range t.env {
		if k == name || hasObjectPrefix(k, name) {
			delete(t.env, k)
		}
	}
	t.assigned = slices.DeleteFunc(t.assigned, func(a string) bool {
		return a == name || hasObjectPrefix(a, name)
	})
	if !slices.Contains(t.gone, name) {
		t.gone = append(t.gone, name)
	}
}

// set defines the column name as e and adds it to the named columns.
func (t *translator) set(name string, e *exec.Expr) {
	t.env[name] = e
	if !t.named {
		t.gone = slices.DeleteFunc(t.gone, func(g string) bool { return g == name })
		if !slices.Contains(t.assigned, name) {
			t.assigned = append(t.assigned, name)
		}

		return
	}
	for i := range t.cols {
		if t.cols[i].Name == name {
			t.cols[i].Expr = e

			return
		}
	}
	t.cols = append(t.cols, exec.Named{Name: name, Expr: e})
}

var aggFuncs = map[string]exec.AggFunc{
	"count": exec.Count, "sum": exec.Sum, "avg": exec.Avg, "min": exec.Min, "max": exec.Max,
	"var_samp": exec.Var, "stddev_samp": exec.Stdev, "var_pop": exec.VarPop, "stddev_pop": exec.StdevPop,
	"distinct_count": exec.CountDistinct, "distinct_count_approx": exec.ApproxDistinct,
	"percentile": exec.Percentile,
	"earliest":   exec.Earliest, "latest": exec.Latest, "first": exec.First, "last": exec.Last,
	"arg_min": exec.ArgMin, "arg_max": exec.ArgMax,
	"list": exec.List, "take": exec.Take, "values": exec.Values,
}

// AggFunc returns the executor's function of the IR's aggregate of a name.
func AggFunc(name string) (exec.AggFunc, bool) {
	fn, ok := aggFuncs[name]

	return fn, ok
}

func (t *translator) aggregate(n *ir.Aggregate) error {
	if t.agg != nil || t.dedup != nil {
		return unsupported("%s above an aggregate or above the first rows of keys", n.Label())
	}
	agg := &exec.Aggregate{}
	env := map[string]*exec.Expr{}
	var cols []exec.Named
	add := func(name string) {
		env[name] = exec.Col(name, exec.KindAny)
		cols = append(cols, exec.Named{Name: name, Expr: env[name]})
	}
	for _, g := range n.Groups {
		e, err := t.expr(g.Expr)
		if err != nil {
			return err
		}
		if n.DropNullGroups {
			t.addPresent(e)
		}
		agg.Keys = append(agg.Keys, exec.Named{Name: g.Name, Expr: e})
		add(g.Name)
	}
	for _, a := range n.Aggs {
		out, err := t.aggCall(a)
		if err != nil {
			return err
		}
		agg.Aggs = append(agg.Aggs, out)
		add(out.Name)
	}
	t.agg, t.aggGroups, t.env, t.cols, t.named = agg, n.Groups, env, cols, true

	return nil
}

func (t *translator) chartSeries(n *ir.ChartSeries) error {
	if _, ok := n.Input.(*ir.Aggregate); !ok || t.agg == nil || t.agg.Chart != nil || len(t.having) != 0 || t.totals {
		return unsupported("%s requires an aggregate directly beneath it", n.Label())
	}
	if n.Limit < 0 || n.Limit > math.MaxInt {
		return unsupported("%s limit %d out of range", n.Label(), n.Limit)
	}
	for _, a := range t.agg.Aggs {
		if a.Func == exec.List || a.Func == exec.Take {
			return unsupported("%s does not support %s", n.Label(), a.Name)
		}
	}
	seriesKey := -1
	for i, k := range t.agg.Keys {
		if k.Name == n.Series {
			seriesKey = i

			break
		}
	}
	if seriesKey < 0 {
		return unsupported("%s unknown series key %s", n.Label(), n.Series)
	}
	valueAgg := -1
	for i, a := range t.agg.Aggs {
		if a.Name == n.Value {
			valueAgg = i

			break
		}
	}
	if valueAgg < 0 {
		return unsupported("%s unknown value aggregate %s", n.Label(), n.Value)
	}
	format, err := irfunc.Cast(&ir.Cast{X: t.aggGroups[seriesKey].Expr, To: ir.String})
	if err != nil {
		return err
	}
	t.agg.Chart = &exec.ChartSeries{
		SeriesKey: seriesKey,
		ValueAgg:  valueAgg,
		Limit:     int(n.Limit),
		Bottom:    n.Bottom,
		UseOther:  n.UseOther,
		UseNull:   n.UseNull,
		NullStr:   n.NullStr,
		OtherStr:  n.OtherStr,
		Format:    format,
	}

	return nil
}

func (t *translator) aggCall(a ir.NamedAgg) (exec.Agg, error) {
	call := a.Agg
	refused := unsupported("the aggregate %s", call)
	fn, ok := aggFuncs[call.Func.Name]
	if !ok || fn == exec.Values {
		// Values runs via the two-stage distinct rewrite in engine/columnar.
		return exec.Agg{}, refused
	}
	out := exec.Agg{Name: a.Name, Func: fn}
	args := call.Args
	switch {
	case fn == exec.Count && len(args) > 1:
		return exec.Agg{}, refused
	case fn == exec.Take:
		if len(args) != 2 {
			return exec.Agg{}, refused
		}
		lit, isLit := args[1].(*ir.Literal)
		if !isLit {
			return exec.Agg{}, refused
		}
		switch v := lit.V.(type) {
		case int64:
			if v < 0 || v > math.MaxInt {
				return exec.Agg{}, refused
			}
			out.Size = int(v)
		case float64:
			if v < 0 || v > math.MaxInt || math.IsNaN(v) {
				return exec.Agg{}, refused
			}
			out.Size = int(v)
		default:
			return exec.Agg{}, refused
		}
		args = args[:1]
	case fn == exec.Percentile:
		if len(args) != 2 {
			return exec.Agg{}, refused
		}
		lit, isLit := args[1].(*ir.Literal)
		if !isLit {
			return exec.Agg{}, refused
		}
		switch v := lit.V.(type) {
		case int64:
			out.P = float64(v)
		case float64:
			out.P = v
		default:
			return exec.Agg{}, refused
		}
		args = args[:1]
	case (fn == exec.Earliest || fn == exec.Latest) && len(args) == 2:
		// The picks order by the time of the row and by nothing else.
		at, err := t.expr(args[1])
		if err != nil {
			return exec.Agg{}, err
		}
		if at.Op != exec.OpColumn || at.Path != part.TimePath {
			return exec.Agg{}, refused
		}
		args = args[:1]
	case (fn == exec.ArgMin || fn == exec.ArgMax) && len(args) == 2:
		// Columnar ArgMin/ArgMax orders by numeric/timestamp keys only; fall
		// back to the row engine when the ordering key is statically non-numeric.
		if k := args[1].Type().Kind; k == ir.KindString || k == ir.KindBool {
			return exec.Agg{}, refused
		}
		by, err := t.expr(args[1])
		if err != nil {
			return exec.Agg{}, err
		}
		out.By = by
		args = args[:1]
	case fn != exec.Count && len(args) != 1:
		return exec.Agg{}, refused
	}
	if len(args) == 1 {
		e, err := t.expr(args[0])
		if err != nil {
			return exec.Agg{}, err
		}
		out.Arg = e
	}
	if call.Filter != nil {
		cond, err := t.expr(call.Filter)
		if err != nil {
			return exec.Agg{}, err
		}
		// Rows are counted where a constant is present.
		if out.Arg == nil {
			out.Arg = exec.Bool(true)
		}
		out.Arg = exec.If(cond, out.Arg, &exec.Expr{Op: exec.OpLiteral})
		if out.By != nil {
			out.By = exec.If(cond, out.By, &exec.Expr{Op: exec.OpLiteral})
		}
	}

	return out, nil
}

// plan assembles the nodes the operators asked for.
func (t *translator) plan() (exec.Node, error) {
	scan := &exec.Scan{Hidden: t.hidden}
	switch len(t.filter) {
	case 0:
	case 1:
		scan.Filter = t.filter[0]
	default:
		scan.Filter = exec.And(t.filter...)
	}
	base := exec.Node(scan)
	if t.stream != nil {
		t.stream.Input = scan
		switch len(t.postStreamFilter) {
		case 0:
		case 1:
			t.stream.PostFilter = t.postStreamFilter[0]
		default:
			t.stream.PostFilter = exec.And(t.postStreamFilter...)
		}
		base = t.stream
	}
	// The columns of the plan: the output, then what only orders it.
	cols := append(t.cols[:len(t.cols):len(t.cols)], t.unseen...)
	var node exec.Node
	switch {
	case t.agg != nil:
		t.agg.Input = base
		node = t.agg
		if len(t.having) != 0 {
			node = &exec.Filter{Input: node, Cond: exec.And(t.having...)}
		}
		// The aggregate's own columns in their order need no projection.
		same := len(cols) == len(t.agg.Keys)+len(t.agg.Aggs)
		for i := 0; same && i < len(cols); i++ {
			name := ""
			if i < len(t.agg.Keys) {
				name = t.agg.Keys[i].Name
			} else {
				name = t.agg.Aggs[i-len(t.agg.Keys)].Name
			}
			c := cols[i]
			same = c.Name == name && c.Expr.Op == exec.OpColumn && c.Expr.Path == name
		}
		if !same {
			node = &exec.Project{Input: node, Exprs: cols}
		}
	case t.named && len(cols) == 0:
		return nil, unsupported("rows without a column")
	case !t.named:
		// Whole events: what the sort reads and what the query computed,
		// then every other field (or only scanCols when column pruning
		// proved a finite set of scan columns suffices).
		names := t.assigned
		if t.scanCols != nil {
			names = append([]string(nil), t.assigned...)
			for _, name := range t.scanCols {
				if t.hidden.Hides(name) || slices.ContainsFunc(t.gone, func(g string) bool { return name == g || hasObjectPrefix(name, g) }) {
					continue
				}
				if !slices.Contains(names, name) {
					names = append(names, name)
				}
			}
			if len(names) == 0 && len(t.unseen) == 0 {
				names = append(names, ir.TimeColumn)
			}
		}
		if t.sort != nil {
			for _, by := range t.sort.By {
				if !slices.Contains(names, by.Column) && !slices.ContainsFunc(t.unseen, func(c exec.Named) bool { return c.Name == by.Column }) {
					names = append(names[:len(names):len(names)], by.Column)
				}
			}
		}
		cols = cols[:0:0]
		for _, name := range names {
			e, err := t.field(name)
			if err != nil {
				return nil, err
			}
			cols = append(cols, exec.Named{Name: name, Expr: e})
		}
		cols = append(cols, t.unseen...)
		if t.scanCols != nil {
			if t.dedup != nil {
				node = t.firstRows(scan, cols, false)
			} else {
				var objects []string
				for _, c := range cols {
					if c.Expr.Op == exec.OpColumn && c.Expr.Path == c.Name && c.Name != part.TimePath {
						objects = append(objects, c.Name)
					}
				}
				node = &exec.Project{Input: base, Exprs: cols, Rest: len(objects) > 0, Under: objects, Except: t.gone}
			}
		} else if t.dedup != nil {
			node = t.firstRows(scan, cols, true)
		} else {
			node = &exec.Project{Input: base, Exprs: cols, Rest: true, Except: t.gone}
		}
	case t.dedup != nil:
		node = t.firstRows(scan, cols, false)
	default:
		// A field that is an object has no value of its own: its members
		// follow the columns.
		var objects []string
		for _, c := range cols {
			if c.Expr.Op == exec.OpColumn && c.Expr.Path == c.Name && c.Name != part.TimePath {
				objects = append(objects, c.Name)
			}
		}
		node = &exec.Project{Input: base, Exprs: cols, Rest: len(objects) > 0, Under: objects}
	}
	if t.sort != nil {
		for _, by := range t.sort.By {
			if !slices.ContainsFunc(cols, func(c exec.Named) bool { return c.Name == by.Column }) {
				return nil, unsupported("a sort by %s, which is not among the columns", by.Column)
			}
		}
		for _, c := range t.unseen {
			t.sort.Hide = append(t.sort.Hide, c.Name)
		}
		t.sort.Input = node
		node = t.sort
	}

	return node, nil
}

// firstRows returns cols computed over the first row of each combination of
// the dedup keys: an aggregate that reads, from that row, every field the
// columns use, and with whole every other field of the row after them.
func (t *translator) firstRows(scan *exec.Scan, cols []exec.Named, whole bool) exec.Node {
	agg := &exec.Aggregate{Input: scan, Keys: t.dedup}
	var over func(e *exec.Expr) *exec.Expr
	over = func(e *exec.Expr) *exec.Expr {
		if e.Op == exec.OpColumn {
			for i, a := range agg.Aggs {
				if a.Arg.Path == e.Path && a.Arg.Kind == e.Kind {
					return exec.Col(agg.Aggs[i].Name, exec.KindAny)
				}
			}
			name := fmt.Sprintf("\x00field%d", len(agg.Aggs))
			agg.Aggs = append(agg.Aggs, exec.Agg{Name: name, Func: exec.FirstRow, Arg: e})

			return exec.Col(name, exec.KindAny)
		}
		out := *e
		out.Args = make([]*exec.Expr, len(e.Args))
		for i, a := range e.Args {
			out.Args[i] = over(a)
		}

		return &out
	}
	first := &exec.Project{Input: agg, Exprs: make([]exec.Named, len(cols))}
	for i, c := range cols {
		first.Exprs[i] = exec.Named{Name: c.Name, Expr: over(c.Expr)}
	}
	if whole {
		// A pick of its own: its column stays the place of the row.
		const row = "\x00row"
		agg.Aggs = append(agg.Aggs, exec.Agg{Name: row, Func: exec.FirstRow, Arg: exec.Time()})
		first.Exprs = append(first.Exprs, exec.Named{Name: row, Expr: exec.Col(row, exec.KindAny)})
		first.Rest, first.Except = true, t.gone
	}

	return first
}

// parseJSONSource returns the input expression when e is a parse_json(x) call.
func parseJSONSource(e *exec.Expr) (*exec.Expr, bool) {
	if e != nil && e.Op == exec.OpFunc && len(e.Args) == 1 && strings.HasPrefix(e.Name, "parse_json(") {
		return e.Args[0], true
	}

	return nil, false
}

// field returns what a column name stands for.
func (t *translator) field(name string) (*exec.Expr, error) {
	if e, ok := t.env[name]; ok {
		if t.fold {
			return foldConstDeep(e), nil
		}

		return e, nil
	}
	// A member of a value that the query computed is inside that value,
	// and no stored column holds it. Members of parse_json(x) (from spath
	// without path=) lower directly to OpJSONExtract so they run on the
	// columnar executor and coalesce with sibling extractions.
	for i := strings.LastIndexByte(name, '.'); i > 0; i = strings.LastIndexByte(name[:i], '.') {
		if e, ok := t.env[name[:i]]; ok && (e.Op != exec.OpColumn || e.Path != name[:i]) {
			if src, ok := parseJSONSource(e); ok {
				keys := strings.Split(name[i+1:], ".")

				return exec.JSONExtract(src, exec.CompileLiteralKeyJSONSpec(keys, true)), nil
			}
			if e.Op == exec.OpJSONExtract && e.JSON != nil && e.JSON.AsVariant &&
				!e.JSON.Invalid && len(e.JSON.Paths) == 1 && !e.JSON.Paths[0].Wildcard {
				keys := strings.Split(name[i+1:], ".")

				return exec.JSONExtract(e.Args[0], e.JSON.AppendLiteralKeys(keys)), nil
			}

			return nil, unsupported("%s, a member of a computed column", name)
		}
	}
	if t.agg != nil {
		return nil, unsupported("the column %s, which the aggregate does not have", name)
	}
	if t.named {
		kept := false
		partial := false
		for _, c := range t.cols {
			if c.Name == name || hasObjectPrefix(name, c.Name) {
				kept = true
				break
			}
			if hasObjectPrefix(c.Name, name) {
				partial = true
			}
		}
		if !kept {
			if partial {
				return nil, unsupported("%s, of which only chosen members remain", name)
			}

			return &exec.Expr{Op: exec.OpLiteral}, nil
		}
	} else {
		for _, g := range t.gone {
			if g == name || hasObjectPrefix(name, g) {
				return &exec.Expr{Op: exec.OpLiteral}, nil
			}
			if hasObjectPrefix(g, name) {
				return nil, unsupported("%s, after dropping its member %s", name, g)
			}
		}
	}
	if t.hidden.Hides(name) || t.hidden.Partial(name) {
		return nil, unsupported("field requires a redacted row")
	}
	if name == part.TimePath {
		return exec.Time(), nil
	}

	return exec.Col(name, exec.KindAny), nil
}

func literal(l *ir.Literal) (*exec.Expr, error) {
	switch v := l.V.(type) {
	case nil:
		return &exec.Expr{Op: exec.OpLiteral}, nil
	case bool:
		return exec.Bool(v), nil
	case int64:
		return exec.Int(v), nil
	case float64:
		return exec.Float(v), nil
	case string:
		return exec.Str(v), nil
	case time.Time:
		if v.Before(ir.MinNanoTime) || v.After(ir.MaxNanoTime) {
			return &exec.Expr{Op: exec.OpLiteral}, nil
		}

		return exec.Int(v.UnixNano()), nil
	case time.Duration:
		return exec.Int(int64(v)), nil
	}

	return nil, unsupported("the literal %s", l)
}

// outOfRangeTimeBinary resolves comparisons between a timestamp expression and
// a constant time.Time literal outside [ir.MinNanoTime, ir.MaxNanoTime] without
// overflowing UnixNano, preserving 3VL null propagation when the operand is null.
func (t *translator) outOfRangeTimeBinary(e *ir.Binary) (*exec.Expr, bool, error) {
	switch e.Op {
	case ir.OpEq, ir.OpNe, ir.OpLt, ir.OpLe, ir.OpGt, ir.OpGe:
	default:
		return nil, false, nil
	}
	var other ir.Expr
	var tm time.Time
	op := e.Op
	if lit, ok := e.R.(*ir.Literal); ok {
		if v, isTime := lit.V.(time.Time); isTime && (v.Before(ir.MinNanoTime) || v.After(ir.MaxNanoTime)) && e.L.Type().Kind == ir.KindTimestamp {
			other, tm = e.L, v
		}
	}
	if other == nil {
		if lit, ok := e.L.(*ir.Literal); ok {
			if v, isTime := lit.V.(time.Time); isTime && (v.Before(ir.MinNanoTime) || v.After(ir.MaxNanoTime)) && e.R.Type().Kind == ir.KindTimestamp {
				other, tm = e.R, v
				op = flipIRCompare(op)
			}
		}
	}
	if other == nil {
		return nil, false, nil
	}
	a, err := t.expr(other)
	if err != nil {
		return nil, false, err
	}
	below := tm.Before(ir.MinNanoTime)
	above := tm.After(ir.MaxNanoTime)
	var holds bool
	switch op {
	case ir.OpEq:
		holds = false
	case ir.OpNe:
		holds = true
	case ir.OpLt, ir.OpLe:
		holds = above
	case ir.OpGt, ir.OpGe:
		holds = below
	}

	return exec.Case(present(a), exec.Bool(holds)), true, nil
}

var binaryOps = map[ir.BinaryOp]exec.Op{
	ir.OpEq: exec.OpEq, ir.OpNe: exec.OpNe, ir.OpLt: exec.OpLt, ir.OpLe: exec.OpLe, ir.OpGt: exec.OpGt, ir.OpGe: exec.OpGe,
	ir.OpAdd: exec.OpAdd, ir.OpSub: exec.OpSub, ir.OpMul: exec.OpMul, ir.OpDiv: exec.OpDiv, ir.OpMod: exec.OpMod,
	ir.OpAnd: exec.OpAnd, ir.OpOr: exec.OpOr,
}

// opposite maps a comparison to the one that holds where it does not, for
// values that compare at all.
var opposite = map[ir.BinaryOp]ir.BinaryOp{
	ir.OpEq: ir.OpNe, ir.OpNe: ir.OpEq, ir.OpLt: ir.OpGe, ir.OpGe: ir.OpLt, ir.OpGt: ir.OpLe, ir.OpLe: ir.OpGt,
}

// scalarCalls maps the functions that take their arguments as they are.
// Functions that the executor would compute value by value anyway run as
// their native implementations, which follow the IR's rules.
var scalarCalls = map[string]exec.Op{
	"coalesce": exec.OpCoalesce, "num_bucket": exec.OpBin,
}

// expr translates a value expression into the operations of the executor,
// folding query-constant subexpressions once against t.now when t.fold is set.
func (t *translator) expr(e ir.Expr) (*exec.Expr, error) {
	out, err := t.operations(e)
	if err != nil {
		return nil, err
	}
	if !t.fold || out == nil || out.Op == exec.OpLiteral || len(out.Args) == 0 {
		return out, nil
	}

	return foldConst(out), nil
}

// foldConst evaluates an executor node whose arguments are all literals and
// replaces it with its scalar literal result. Volatile functions (empty Name)
// and variant values stay unfolded.
func foldConst(e *exec.Expr) *exec.Expr {
	if e == nil || e.Op == exec.OpLiteral || len(e.Args) == 0 {
		return e
	}
	for _, a := range e.Args {
		if a == nil || a.Op != exec.OpLiteral {
			return e
		}
	}
	v, ok := exec.EvalConst(e)
	if !ok || v.Kind == vec.KindVariant {
		return e
	}

	return &exec.Expr{Op: exec.OpLiteral, Value: v}
}

// foldConstDeep evaluates an already-built expression tree (such as an eval
// binding referenced from a filter) when it depends on no columns or volatile
// functions.
func foldConstDeep(e *exec.Expr) *exec.Expr {
	if e == nil || e.Op == exec.OpLiteral || e.Op == exec.OpColumn {
		return e
	}
	v, ok := exec.EvalConst(e)
	if !ok || v.Kind == vec.KindVariant {
		return e
	}

	return &exec.Expr{Op: exec.OpLiteral, Value: v}
}

// operations translates a value expression into the operations of the
// executor.
func (t *translator) operations(e ir.Expr) (*exec.Expr, error) {
	switch e := e.(type) {
	case *ir.Literal:
		return literal(e)
	case *ir.FieldRef:
		return t.field(e.Name)
	case *ir.LambdaParam:
		path, ok := t.params[e]
		if !ok {
			return nil, fmt.Errorf("irplan: the lambda parameter %s outside its lambda", e.Name)
		}

		return exec.Col(path, exec.KindAny), nil
	case *ir.Index:
		return t.native(irfunc.Index(e), "[]", []ir.Expr{e.X, e.Key}, true, exec.KindAny)
	case *ir.RelativeTime:
		tm := e.Bound.Resolve(t.now)
		if tm.Before(ir.MinNanoTime) || tm.After(ir.MaxNanoTime) {
			return &exec.Expr{Op: exec.OpLiteral}, nil
		}

		return exec.Int(tm.UnixNano()), nil
	case *ir.Unary:
		a, err := t.expr(e.X)
		if err != nil {
			return nil, err
		}
		if e.Op == ir.OpNot {
			return exec.Not(a), nil
		}

		return exec.Neg(a), nil
	case *ir.Binary:
		if e.Op == ir.OpXor {
			a, err := t.expr(e.L)
			if err != nil {
				return nil, err
			}
			b, err := t.expr(e.R)
			if err != nil {
				return nil, err
			}

			return exec.Or(exec.And(a, exec.Not(b)), exec.And(exec.Not(a), b)), nil
		}
		op, ok := binaryOps[e.Op]
		if !ok {
			return nil, unsupported("the operator %s", e.Op)
		}
		if res, handled, err := t.outOfRangeTimeBinary(e); handled || err != nil {
			return res, err
		}
		a, err := t.expr(e.L)
		if err != nil {
			return nil, err
		}
		b, err := t.expr(e.R)
		if err != nil {
			return nil, err
		}
		if t.fold && a.Op == exec.OpLiteral && b.Op == exec.OpLiteral &&
			a.Value.Kind == vec.KindInt && b.Value.Kind == vec.KindInt {
			switch op {
			case exec.OpAdd:
				return exec.Int(a.Value.Int + b.Value.Int), nil
			case exec.OpSub:
				return exec.Int(a.Value.Int - b.Value.Int), nil
			}
		}

		return &exec.Expr{Op: op, Args: []*exec.Expr{a, b}}, nil
	case *ir.Case:
		var args []*exec.Expr
		widen := e.T.Kind == ir.KindFloat
		for _, w := range e.Whens {
			cond, err := t.expr(w.Cond)
			if err != nil {
				return nil, err
			}
			then, err := t.expr(w.Then)
			if err != nil {
				return nil, err
			}
			if widen {
				then = widenFloatExpr(then, w.Then.Type())
			}
			args = append(args, cond, then)
		}
		if e.Else != nil {
			other, err := t.expr(e.Else)
			if err != nil {
				return nil, err
			}
			if widen {
				other = widenFloatExpr(other, e.Else.Type())
			}
			args = append(args, other)
		}

		return exec.Case(args...), nil
	case *ir.Cast:
		// The executor's conversions differ from the IR's, which the native
		// cast follows.
		newFunc, err := irfunc.Cast(e)
		if err != nil {
			return nil, unsupported("a cast to %s", e.To)
		}

		return t.native(newFunc, "cast to "+e.To.String(), []ir.Expr{e.X}, true, vecKind(e.To))
	case *ir.BM25:
		score := *e
		score.Clauses = slices.Clone(e.Clauses)
		for i, c := range score.Clauses {
			if c.Search == nil {
				return nil, unsupported("BM25 needs a search clause")
			}
			s := *c.Search
			if s.Field == "" {
				if t.rows || t.named || t.restricted || t.agg != nil {
					return nil, unsupported("unqualified BM25 needs a visible snapshot")
				}
				t.anySearch = true
				continue
			}
			col, err := t.field(s.Field)
			if err != nil {
				return nil, err
			}
			if col.Op != exec.OpColumn {
				return nil, unsupported("BM25 over computed field %s", s.Field)
			}
			s.Field = col.Path
			score.Clauses[i].Search = &s
		}
		if t.rows {
			if t.corpus == nil {
				return nil, unsupported("BM25 needs a snapshot")
			}
			return exec.RowBM25(t.ctx, t.corpus(), &score, t.acct)
		}
		return exec.BM25Expr(&score)
	case *ir.InList, *ir.InSet, *ir.Search:
		return t.pred(e, false, false)
	case *ir.Lookup:
		lt, ok := e.Table.(*exec.LookupTable)
		if !ok || lt == nil {
			return nil, unsupported("lookup without exec.LookupTable")
		}
		keys := make([]*exec.Expr, len(e.Keys))
		for i, k := range e.Keys {
			ke, err := t.expr(k)
			if err != nil {
				return nil, err
			}
			keys[i] = ke
		}

		if e.Field {
			return exec.LookupField(lt, e.Col, keys...), nil
		}

		return exec.Lookup(lt, e.Col, keys...), nil
	case *ir.Call:
		return t.call(e)
	}

	return nil, unsupported("the expression %s", e)
}

func text(e ir.Expr) (string, bool) {
	l, ok := e.(*ir.Literal)
	if !ok {
		return "", false
	}
	s, ok := l.V.(string)

	return s, ok
}

// call translates a call into the executor's operations, or else into the
// native implementation of its function.
func (t *translator) call(c *ir.Call) (*exec.Expr, error) {
	if c.Func.Volatile && !t.rows {
		// The executor may compute a function once for the rows whose
		// arguments are alike, and on several goroutines.
		return nil, unsupported("the function %s, which gives another value each time", c.Func.Name)
	}
	if slices.ContainsFunc(c.Args, func(a ir.Expr) bool { _, ok := a.(*ir.Lambda); return ok }) {
		return t.lambdaCall(c)
	}
	out, err := t.operationCall(c)
	if err == nil || !errors.Is(err, ErrUnsupported) {
		return out, err
	}
	b, ok := irfunc.Lookup(c.Func.Name)
	if !ok {
		return nil, err
	}
	newFunc, err := b(c, irfunc.Env{Now: t.now})
	if err != nil {
		return nil, fmt.Errorf("irplan: %s: %w", c, err)
	}
	name := c.Func.Name
	if c.Func.Volatile {
		name = ""
	}

	return t.native(newFunc, name, c.Args, irfunc.Strict(c), funcReturnKind(c))
}

func vecKind(t ir.Type) vec.Kind {
	switch t.Kind {
	case ir.KindBool:
		return vec.KindBool
	case ir.KindInt, ir.KindTimestamp, ir.KindDuration:
		return vec.KindInt
	case ir.KindFloat:
		return vec.KindFloat
	case ir.KindString:
		return vec.KindString
	}

	return exec.KindAny
}

// funcReturnKind returns the executor column kind that call always produces
// when non-null, or exec.KindAny when the runtime kind may vary from call.T.
func funcReturnKind(c *ir.Call) vec.Kind {
	if c == nil || c.Func == nil {
		return exec.KindAny
	}
	switch c.Func.Name {
	case "addtime", "subtime", "mod":
		return vec.KindInt
	case "scalar_sum", "greatest", "least", "abs", "round", "mvdedup":
		return exec.KindAny
	}

	return vecKind(c.T)
}

// native translates the arguments of a native function. The function is
// known by its name and the IR types of its arguments, which it may
// specialize on, and an empty name leaves it unknown, as for a function
// that gives another value each time.
func (t *translator) native(newFunc func() exec.Func, name string, in []ir.Expr, strict bool, retKind vec.Kind) (*exec.Expr, error) {
	args := make([]*exec.Expr, 0, max(len(in), 1))
	for _, a := range in {
		e, err := t.expr(a)
		if err != nil {
			return nil, err
		}
		args = append(args, e)
	}
	if len(args) == 0 {
		// A function takes an argument: a constant stands in for none.
		args = append(args, exec.Bool(true))
	}
	call := exec.Call(newFunc, args...)
	call.Strict = strict && len(in) > 0
	call.Kind = retKind
	if name != "" {
		types := make([]string, len(in))
		for i, a := range in {
			types[i] = a.Type().String()
		}
		call.Name = name + "(" + strings.Join(types, ", ") + ")"
	}

	return call, nil
}

func (t *translator) operationCall(c *ir.Call) (*exec.Expr, error) {
	refused := unsupported("the function %s", c)
	name := c.Func.Name
	switch {
	case name == "now" && len(c.Args) == 0:
		return exec.Int(t.now.UnixNano()), nil
	case name == "curdate" && len(c.Args) == 0:
		u := t.now.UTC()
		y, m, d := u.Date()

		return exec.Int(time.Date(y, m, d, 0, 0, 0, 0, time.UTC).UnixNano()), nil
	case name == "curtime" && len(c.Args) == 0:
		u := t.now.UTC()
		y, m, d := u.Date()
		start := time.Date(y, m, d, 0, 0, 0, 0, time.UTC)

		return exec.Int(int64(u.Sub(start))), nil
	case name == "unix_timestamp" && len(c.Args) == 0:
		return exec.Float(float64(t.now.Unix()) + float64(t.now.Nanosecond())/1e9), nil
	case name == "date_add" && len(c.Args) == 3 && t.fold && c.Args[0].Type().Kind == ir.KindTimestamp:
		unit, ok := text(c.Args[2])
		if !ok {
			return nil, refused
		}
		a0, err := t.expr(c.Args[0])
		if err != nil {
			return nil, err
		}
		a1, err := t.expr(c.Args[1])
		if err != nil {
			return nil, err
		}
		if a0.Op == exec.OpLiteral && a0.Value.Kind == vec.KindInt &&
			a1.Op == exec.OpLiteral && a1.Value.Kind == vec.KindInt {
			if out, ok := irfunc.AddCalendar(time.Unix(0, a0.Value.Int).UTC(), a1.Value.Int, unit); ok {
				if out.Before(ir.MinNanoTime) || out.After(ir.MaxNanoTime) {
					return &exec.Expr{Op: exec.OpLiteral}, nil
				}

				return exec.Int(out.UnixNano()), nil
			}
		}

		return nil, refused
	case name == "timestamp" && len(c.Args) == 1:
		// Other forms of a time are the native function's to read.
		if s, ok := text(c.Args[0]); ok {
			if at, err := time.Parse(time.RFC3339Nano, s); err == nil {
				if at.Before(ir.MinNanoTime) || at.After(ir.MaxNanoTime) {
					return &exec.Expr{Op: exec.OpLiteral}, nil
				}

				return exec.Int(at.UnixNano()), nil
			}
		}

		return nil, refused
	case name == "is_null" && len(c.Args) == 1:
		a, err := t.expr(c.Args[0])
		if err != nil {
			return nil, err
		}

		return exec.Or(exec.IsNull(a), exec.IsMissing(a)), nil
	case name == "like" || name == "regexp_match" || name == "contains":
		p, err := pattern(c)
		if err != nil {
			return nil, err
		}
		field, err := t.expr(c.Args[0])
		if err != nil {
			return nil, err
		}

		return exec.Match(field, p), nil
	case name == "time_bucket" && len(c.Args) == 3 && c.Args[0].Type().Kind == ir.KindTimestamp:
		width, ok := bucketWidth(c.Args[1], c.Args[2])
		if !ok {
			return nil, refused
		}
		a, err := t.expr(c.Args[0])
		if err != nil {
			return nil, err
		}

		return exec.Bin(a, exec.Int(int64(width))), nil
	case (name == "hour" || name == "minute" || name == "second" || name == "day" || name == "month" || name == "year") &&
		len(c.Args) == 1 && c.Args[0].Type().Kind == ir.KindTimestamp:
		a, err := t.expr(c.Args[0])
		if err != nil {
			return nil, err
		}

		return timePartExpr(name, a), nil
	case extractTimePartName(c) != "":
		a, err := t.expr(c.Args[1])
		if err != nil {
			return nil, err
		}

		return timePartExpr(extractTimePartName(c), a), nil
	case name == "json_extract" && len(c.Args) >= 1:
		var rawPaths []string
		if len(c.Args) > 1 {
			rawPaths = make([]string, len(c.Args)-1)
			for i, a := range c.Args[1:] {
				p, ok := text(a)
				if !ok {
					return nil, refused
				}
				rawPaths[i] = p
			}
		}
		src, err := t.expr(c.Args[0])
		if err != nil {
			return nil, err
		}

		return exec.JSONExtract(src, exec.CompileJSONSpec(rawPaths, false)), nil
	case (name == "length" || name == "char_length") && len(c.Args) == 1 &&
		c.Args[0].Type().Kind != ir.KindTimestamp && c.Args[0].Type().Kind != ir.KindDuration:
		a, err := t.expr(c.Args[0])
		if err != nil {
			return nil, err
		}

		return exec.Length(a), nil
	case (name == "octet_length" || name == "byte_length") && len(c.Args) == 1 &&
		c.Args[0].Type().Kind != ir.KindTimestamp && c.Args[0].Type().Kind != ir.KindDuration:
		a, err := t.expr(c.Args[0])
		if err != nil {
			return nil, err
		}

		return exec.ByteLength(a), nil
	case name == "lower" && len(c.Args) == 1 && !hasTemporalArg(c.Args):
		a, err := t.expr(c.Args[0])
		if err != nil {
			return nil, err
		}

		return exec.Lower(a), nil
	case name == "upper" && len(c.Args) == 1 && !hasTemporalArg(c.Args):
		a, err := t.expr(c.Args[0])
		if err != nil {
			return nil, err
		}

		return exec.Upper(a), nil
	case (name == "substring" || name == "substr") && (len(c.Args) == 2 || len(c.Args) == 3) && !hasTemporalArg(c.Args):
		args := make([]*exec.Expr, len(c.Args))
		for i, a := range c.Args {
			e, err := t.expr(a)
			if err != nil {
				return nil, err
			}
			args[i] = e
		}

		return exec.Substr(args...), nil
	case name == "concat" && len(c.Args) >= 1 && !hasTemporalArg(c.Args):
		args := make([]*exec.Expr, len(c.Args))
		for i, a := range c.Args {
			e, err := t.expr(a)
			if err != nil {
				return nil, err
			}
			args[i] = e
		}

		return exec.Concat(args...), nil
	case (name == "regexp_replace" || name == "regexp_replace_first") && len(c.Args) == 3 &&
		c.Args[0].Type().Kind != ir.KindTimestamp && c.Args[0].Type().Kind != ir.KindDuration:
		pat, ok := text(c.Args[1])
		repl, ok2 := text(c.Args[2])
		if !ok || !ok2 {
			return nil, refused
		}
		spec, err := exec.NewReplaceSpec(pat, repl, name == "regexp_replace_first")
		if err != nil {
			return nil, fmt.Errorf("irplan: %s: %w", c, err)
		}
		a, err := t.expr(c.Args[0])
		if err != nil {
			return nil, err
		}

		return exec.RegexpReplace(a, spec), nil
	case name == "regexp_extract" && (len(c.Args) == 2 || len(c.Args) == 3) &&
		c.Args[0].Type().Kind != ir.KindTimestamp && c.Args[0].Type().Kind != ir.KindDuration:
		pat, ok := text(c.Args[1])
		if !ok {
			return nil, refused
		}
		spec, err := exec.NewRegexSpec(pat)
		if err != nil {
			return nil, fmt.Errorf("irplan: %s: %w", c, err)
		}
		group := 0
		if len(c.Args) == 3 {
			lit, isLit := c.Args[2].(*ir.Literal)
			if !isLit {
				return nil, refused
			}
			switch v := lit.V.(type) {
			case nil:
				group = 0
			case int64:
				group = int(v)
			case float64:
				group = int(int64(v))
			default:
				return nil, refused
			}
		}
		if group < 0 || group > spec.Re.NumSubexp() {
			return nil, refused
		}
		a, err := t.expr(c.Args[0])
		if err != nil {
			return nil, err
		}

		return exec.ExtractIR(a, spec, group), nil
	case name == "locate" && len(c.Args) == 2:
		sub, err := t.expr(c.Args[0])
		if err != nil {
			return nil, err
		}
		a, err := t.expr(c.Args[1])
		if err != nil {
			return nil, err
		}
		// Counted from one, and zero where the string does not hold it.
		at := exec.Coalesce(exec.Add(exec.IndexOf(a, sub), exec.Int(1)), exec.Int(0))

		return exec.Case(present(a), at), nil
	}
	op, ok := scalarCalls[name]
	if !ok {
		return nil, refused
	}
	args := make([]*exec.Expr, len(c.Args))
	for i, a := range c.Args {
		e, err := t.expr(a)
		if err != nil {
			return nil, err
		}
		if op == exec.OpCoalesce && c.T.Kind == ir.KindFloat {
			e = widenFloatExpr(e, a.Type())
		}
		args[i] = e
	}

	return &exec.Expr{Op: op, Args: args}, nil
}

// widenFloatExpr converts an integer-typed expression to float64 when an
// enclosing CASE or COALESCE unified its result type to float.
func widenFloatExpr(e *exec.Expr, typ ir.Type) *exec.Expr {
	if typ.Kind != ir.KindInt {
		return e
	}
	if e.Op == exec.OpLiteral && e.Value.Kind == vec.KindInt {
		return exec.Float(float64(e.Value.Int))
	}

	return exec.Add(e, exec.Float(0))
}

func hasTemporalArg(args []ir.Expr) bool {
	for _, a := range args {
		if k := a.Type().Kind; k == ir.KindTimestamp || k == ir.KindDuration {
			return true
		}
	}

	return false
}

func extractTimePartName(c *ir.Call) string {
	if c.Func.Name != "extract" || len(c.Args) != 2 || c.Args[1].Type().Kind != ir.KindTimestamp {
		return ""
	}
	unit, ok := text(c.Args[0])
	if !ok {
		return ""
	}
	switch fn := strings.ToLower(unit); fn {
	case "hour", "minute", "second", "day", "month", "year":
		return fn
	}

	return ""
}

func timePartExpr(name string, a *exec.Expr) *exec.Expr {
	switch name {
	case "hour":
		return exec.HourOfDay(a)
	case "minute":
		return exec.MinuteOfHour(a)
	case "second":
		return exec.SecondOfMinute(a)
	case "day":
		return exec.DayOfMonth(a)
	case "month":
		return exec.MonthOfYear(a)
	case "year":
		return exec.YearOf(a)
	}

	return nil
}

// bucketWidth returns the nanoseconds of n units for the units whose
// buckets align to the epoch.
func bucketWidth(n, unit ir.Expr) (time.Duration, bool) {
	lit, ok := n.(*ir.Literal)
	if !ok {
		return 0, false
	}
	count, ok := lit.V.(int64)
	name, isText := text(unit)
	if !ok || !isText || count <= 0 {
		return 0, false
	}
	units := map[string]time.Duration{
		"ms": time.Millisecond, "s": time.Second, "m": time.Minute, "h": time.Hour, "d": 24 * time.Hour, "w": 7 * 24 * time.Hour,
	}
	width, ok := units[name]

	return time.Duration(count) * width, ok
}

func constText(e ir.Expr) (string, bool) {
	if s, ok := text(e); ok {
		return s, true
	}
	if call, ok := e.(*ir.Call); ok && call.Func != nil && len(call.Args) == 1 {
		if s, ok := text(call.Args[0]); ok {
			switch call.Func.Name {
			case "lower":
				return strings.ToLower(s), true
			case "upper":
				return strings.ToUpper(s), true
			}
		}
	}

	return "", false
}

// pattern returns what a function that tests a string looks for.
func pattern(c *ir.Call) (tokenfilter.Pattern, error) {
	refused := unsupported("the function %s with a pattern that is not a constant", c)
	if len(c.Args) < 2 {
		return tokenfilter.Pattern{}, refused
	}
	term, ok := constText(c.Args[1])
	if !ok || term == "" {
		return tokenfilter.Pattern{}, refused
	}
	switch c.Func.Name {
	case "contains":
		return tokenfilter.Substring(term), nil
	case "regexp_match":
		p, err := tokenfilter.Regexp(term)
		if err != nil {
			return p, fmt.Errorf("irplan: %s: %w", c, err)
		}

		return p, nil
	}
	// like: case-sensitive unless its third argument is false.
	exact := true
	if len(c.Args) == 3 {
		lit, isLit := c.Args[2].(*ir.Literal)
		if !isLit {
			return tokenfilter.Pattern{}, refused
		}
		if b, ok := lit.V.(bool); ok {
			exact = b
		}
	}
	if inner, ok := likeSubstring(term); ok && (exact || isSafeASCIIFold(inner)) {
		p := tokenfilter.Substring(inner)
		if !exact {
			p = p.IgnoreCase()
		}

		return p, nil
	}
	expr := likeRegexp(term)
	if !exact {
		expr = "(?i)" + expr
	}
	p, err := tokenfilter.Regexp(expr)
	if err != nil {
		return p, fmt.Errorf("irplan: %s: %w", c, err)
	}

	return p, nil
}

// isSafeASCIIFold reports whether ASCII case-folding (c|0x20) matches RE2's
// Unicode SimpleFold (?i) for every character in s. Non-ASCII bytes, 'k'/'K'
// (Kelvin sign U+212A), and 's'/'S' (long s U+017F) fold with non-ASCII runes
// and must use the Regexp path.
func isSafeASCIIFold(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x80 || c|0x20 == 'k' || c|0x20 == 's' {
			return false
		}
	}

	return true
}

// likeSubstring returns the text between the two percent signs of a LIKE
// pattern that has no other wildcard, which is a search for a substring.
func likeSubstring(pattern string) (string, bool) {
	if len(pattern) < 3 || pattern[0] != '%' || pattern[len(pattern)-1] != '%' {
		return "", false
	}
	inner := pattern[1 : len(pattern)-1]
	if strings.ContainsAny(inner, `%_\`) {
		return "", false
	}

	return inner, true
}

// likeRegexp returns the regular expression that matches the whole of what
// a LIKE pattern matches.
func likeRegexp(pattern string) string {
	var b strings.Builder
	b.WriteString("(?s)^")
	for i := 0; i < len(pattern); i++ {
		switch c := pattern[i]; {
		case c == '%':
			b.WriteString(".*")
		case c == '_':
			b.WriteByte('.')
		case c == '\\' && i+1 < len(pattern):
			i++
			b.WriteString(quoteMeta(pattern[i : i+1]))
		default:
			b.WriteString(quoteMeta(pattern[i : i+1]))
		}
	}
	b.WriteByte('$')

	return b.String()
}

func quoteMeta(s string) string {
	if strings.ContainsAny(s, `\.+*?()|[]{}^$`) {
		return `\` + s
	}

	return s
}

// search translates a search of text: of one column, or of every string of
// the row when it names none.
func (t *translator) search(s *ir.Search) (*exec.Expr, error) {
	fold := tokenfilter.Pattern.IgnoreCase
	hasToken := strings.ContainsFunc(s.Pattern, tokenfilter.IsTokenRune)
	var patterns []tokenfilter.Pattern
	switch s.Mode {
	case ir.SearchWord:
		// Every token of the pattern, as a whole token, wherever it is.
		for _, token := range strings.FieldsFunc(s.Pattern, func(r rune) bool { return !tokenfilter.IsTokenRune(r) }) {
			patterns = append(patterns, fold(tokenfilter.Word(token)))
		}
	case ir.SearchPrefix:
		patterns = append(patterns, fold(tokenfilter.Prefix(s.Pattern)))
	case ir.SearchPhrase:
		// The tokens of the pattern in their order, in any case.
		if hasToken {
			patterns = append(patterns, tokenfilter.Phrase(s.Pattern, s.Slop))
		}
	case ir.SearchPhrasePrefix:
		if hasToken {
			patterns = append(patterns, tokenfilter.PhrasePrefix(s.Pattern, s.Slop))
		}
	case ir.SearchSubstring:
		patterns = append(patterns, fold(tokenfilter.Substring(s.Pattern)))
	case ir.SearchRegex:
		p, err := tokenfilter.Regexp("(?i)" + s.Pattern)
		if err != nil {
			return nil, fmt.Errorf("irplan: %s: %w", s, err)
		}
		patterns = append(patterns, p)
	case ir.SearchGlob:
		p, err := tokenfilter.Glob(s.Pattern)
		if err != nil {
			return nil, fmt.Errorf("irplan: %s: %w", s, err)
		}
		patterns = append(patterns, p)
	case ir.SearchTokenRegex:
		p, err := tokenfilter.TokenRegexp(s.Pattern)
		if err != nil {
			return nil, fmt.Errorf("irplan: %s: %w", s, err)
		}
		patterns = append(patterns, p)
	case ir.SearchFuzzy:
		if hasToken {
			patterns = append(patterns, tokenfilter.Fuzzy(s.Pattern, s.Edits, s.PrefixLength, !s.NoSwaps))
		}
	}
	if len(patterns) == 0 {
		return nil, unsupported("%s", s)
	}
	var field *exec.Expr
	if s.Field != "" {
		var err error
		if field, err = t.field(s.Field); err != nil {
			return nil, err
		}
	} else if t.agg != nil {
		return nil, unsupported("%s above an aggregate", s)
	}
	out := make([]*exec.Expr, len(patterns))
	for i, p := range patterns {
		if field == nil {
			t.anySearch = true
			out[i] = exec.MatchAny(p)
		} else {
			out[i] = exec.Match(field, p)
		}
	}
	if len(out) == 1 {
		return out[0], nil
	}

	return exec.And(out...), nil
}

// atLeast translates a count of conditions that hold into the executor's
// filter of them, or nil for one that it leaves to the function: a count
// that is not a constant, or more conditions than the filter takes. The
// count is false where too many of the conditions are false for the rest
// to make it up, which not asks for.
func (t *translator) atLeast(c *ir.Call, not, twoValued bool) (*exec.Expr, error) {
	if len(c.Args) < 2 || len(c.Args)-1 > exec.MaxAtLeast {
		return nil, nil
	}
	lit, ok := c.Args[0].(*ir.Literal)
	if !ok {
		return nil, nil
	}
	n, ok := lit.V.(int64)
	if !ok {
		return nil, nil
	}
	args := make([]*exec.Expr, 0, len(c.Args)-1)
	for _, a := range c.Args[1:] {
		p, err := t.pred(a, not, twoValued)
		if err != nil {
			return nil, err
		}
		args = append(args, p)
	}
	if not {
		n = int64(len(args)) - n + 1
	}
	switch {
	case n <= 0:
		return exec.Bool(true), nil
	case n > int64(len(args)):
		return exec.Bool(false), nil
	case n == 1:
		return exec.Or(args...), nil
	case n == int64(len(args)):
		return exec.And(args...), nil
	}

	return exec.AtLeast(int(n), args...), nil
}

// numberEquals translates the test of a stored field for a number into
// comparisons of its integers and of its floats, which a block without a
// number at the path settles from its column directory; not asks for the
// numbers that differ. It returns nil for anything else, which is left to
// the function.
func (t *translator) numberEquals(c *ir.Call, not bool) *exec.Expr {
	f, isField := c.Args[0].(*ir.FieldRef)
	lit, isLit := c.Args[1].(*ir.Literal)
	if !isField || !isLit {
		return nil
	}
	col, err := t.field(f.Name)
	if err != nil || col.Op != exec.OpColumn || col.Kind != exec.KindAny {
		return nil
	}
	n, err := literal(lit)
	if err != nil || (n.Value.Kind != vec.KindInt && n.Value.Kind != vec.KindFloat) {
		return nil
	}
	compare := exec.Eq
	if not {
		compare = exec.Ne
	}

	return exec.Or(compare(exec.Col(col.Path, vec.KindInt), n), compare(exec.Col(col.Path, vec.KindFloat), n))
}

// join returns the conjunction or disjunction of a and b as one node over
// the terms of both, which lets the executor order all of them by cost.
func join(op exec.Op, a, b *exec.Expr) *exec.Expr {
	out := &exec.Expr{Op: op}
	for _, e := range []*exec.Expr{a, b} {
		if e.Op == op {
			out.Args = append(out.Args, e.Args...)
		} else {
			out.Args = append(out.Args, e)
		}
	}

	return out
}

// pred translates a condition; not asks for the rows where it is false.
// twoValued is set in a scan filter context where null and false both reject a
// row, allowing string IN filters to split onto OpIn/OpInSet plus numeric side
// checks.
func (t *translator) pred(e ir.Expr, not, twoValued bool) (*exec.Expr, error) {
	switch e := e.(type) {
	case *ir.Unary:
		if e.Op == ir.OpNot {
			return t.pred(e.X, !not, twoValued)
		}
	case *ir.Binary:
		switch e.Op {
		case ir.OpAnd, ir.OpOr:
			a, err := t.pred(e.L, not, twoValued)
			if err != nil {
				return nil, err
			}
			b, err := t.pred(e.R, not, twoValued)
			if err != nil {
				return nil, err
			}
			if (e.Op == ir.OpAnd) != not {
				return join(exec.OpAnd, a, b), nil
			}

			return join(exec.OpOr, a, b), nil
		}
		if op, ok := opposite[e.Op]; ok && not {
			return t.expr(&ir.Binary{Op: op, L: e.L, R: e.R, T: e.T})
		}
	case *ir.InList:
		if len(e.List) == 0 {
			return nil, unsupported("%s", e)
		}
		negated := e.Not != not
		if in, err := t.inList(e.X, e.List, negated, twoValued); err != nil || in != nil {
			return in, err
		}
		any := make([]*exec.Expr, 0, len(e.List))
		for _, v := range e.List {
			op := ir.OpEq
			if negated {
				op = ir.OpNe
			}
			p, err := t.expr(&ir.Binary{Op: op, L: e.X, R: v, T: ir.Bool})
			if err != nil {
				return nil, err
			}
			any = append(any, p)
		}
		if negated {
			return exec.And(any...), nil
		}

		return exec.Or(any...), nil
	case *ir.InSet:
		return t.inSet(e.X, e.Set, e.Not != not, e.Mode, twoValued)
	case *ir.Search:
		p, err := t.search(e)
		if err != nil || !not {
			return p, err
		}
		if e.Field == "" {
			// A row either holds the text somewhere or does not.
			return exec.Not(p), nil
		}

		return exec.Eq(p, exec.Bool(false)), nil
	case *ir.Literal:
		if v, ok := e.V.(bool); ok {
			return exec.Bool(v != not), nil
		}
	case *ir.Call:
		switch e.Func.Name {
		case "is_null":
			if len(e.Args) == 1 {
				a, err := t.expr(e.Args[0])
				if err != nil {
					return nil, err
				}
				if not {
					return present(a), nil
				}

				return exec.Not(present(a)), nil
			}
		case "at_least":
			if p, err := t.atLeast(e, not, twoValued); p != nil || err != nil {
				return p, err
			}
		case "number_equals":
			if p := t.numberEquals(e, not); p != nil {
				return p, nil
			}
		}
		// A condition that is false where it is unknown: the rows where it
		// is true, or the rest of them.
		if e.Func.Name == "coalesce" && len(e.Args) == 2 {
			if lit, ok := e.Args[1].(*ir.Literal); ok && lit.V == false {
				p, err := t.pred(e.Args[0], false, twoValued)
				if err != nil || !not {
					return p, err
				}

				return exec.Not(p), nil
			}
		}
	}
	p, err := t.expr(e)
	if err != nil {
		return nil, err
	}
	if p.Op == exec.OpLiteral {
		if p.Value.Kind == vec.KindBool {
			return exec.Bool(p.Value.Bool != not), nil
		}
		if twoValued && p.Value.IsNull() {
			return exec.Bool(false), nil
		}
	}
	if !not {
		return p, nil
	}
	switch p.Op {
	case exec.OpIsNull, exec.OpIsMissing:
		// These are true or false for every row.
		return exec.Not(p), nil
	}

	// False, as opposed to unknown.
	return exec.Eq(p, exec.Bool(false)), nil
}
