package opt

import (
	"math"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

// Indexes tells SettleText what the indexes of a query are.
type Indexes interface {
	// Names returns the indexes that the sources of a scan name, those
	// that match a pattern among them, each once.
	Names(sources []ir.Source) []string
	// IsText reports whether index names field among its text fields.
	IsText(index, field string) bool
}

// SettleText returns the plan under root with every ir.IfText replaced by
// the reading that the indexes of its scan give it, those of subqueries
// included. A nil indexes knows no text field.
//
// A filter directly above a scan takes the reading of the scan's indexes,
// and the scan then takes the pruning predicates that the settled filter
// gives it. Where the indexes of one scan read a field in both ways, the
// scan becomes a union of one scan for each group of indexes that agree,
// each under the filter as that group reads it; the operators above the
// union that each group can run for itself move into its branches, as
// overSplit tells. Anywhere else an IfText is its Else: rows that are not
// the events of an index have no text field.
func SettleText(root ir.Node, indexes Indexes) ir.Node {
	if !waitsForText(root) {
		return root
	}
	s := &settler{indexes: indexes, split: map[*ir.Union]bool{}}
	return ir.Transform(root, s.node)
}

// settler is the state of one SettleText.
type settler struct {
	indexes Indexes
	// split holds the unions that stand for a scan of indexes that read a
	// field in both ways, with the operators moved into their branches.
	split map[*ir.Union]bool
}

func (s *settler) node(n ir.Node) ir.Node {
	var scan *ir.Scan
	if f, ok := n.(*ir.Filter); ok {
		scan, _ = f.Input.(*ir.Scan)
	}
	n = ir.RewriteNodeExprs(n, func(e ir.Expr) ir.Expr {
		switch x := e.(type) {
		case *ir.Subquery:
			if plan := SettleText(x.Plan, s.indexes); plan != x.Plan {
				c := *x
				c.Plan = plan
				return &c
			}
		case *ir.IfText:
			if scan == nil {
				return x.Else
			}
		}
		return e
	})
	if scan != nil {
		out := settleFilter(n.(*ir.Filter), scan, s.indexes)
		if u, ok := out.(*ir.Union); ok {
			s.split[u] = true
		}
		return out
	}
	return s.overSplit(n)
}

// overSplit moves n, an operator directly above the union of a split scan,
// into the branches of the union, so that the columnar executor runs it
// with the scan of each group of indexes and the rows of the groups meet
// as late as they can:
//
//   - an operator that works row by row, each row by itself, runs in each
//     branch, and the rows above it are still those of a split scan;
//   - the first rows of an order, or of the scan, are among the first rows
//     of each branch, which a branch finds for itself;
//   - an aggregate of counts, sums, smallest and largest values is the sum,
//     the smallest or the largest of what each branch aggregates.
//
// Any other operator reads the union as it is.
func (s *settler) overSplit(n ir.Node) ir.Node {
	ins := n.Inputs()
	if len(ins) != 1 {
		return n
	}
	u, ok := ins[0].(*ir.Union)
	if !ok || !s.split[u] {
		return n
	}
	each := func(over func(branch ir.Node) ir.Node) *ir.Union {
		out := &ir.Union{Mode: u.Mode, Sources: make([]ir.Node, len(u.Sources))}
		for i, branch := range u.Sources {
			out.Sources[i] = over(branch)
		}
		return out
	}
	switch x := n.(type) {
	case *ir.Filter, *ir.Compute, *ir.Project, *ir.RenameColumns, *ir.Extract, *ir.FillNull:
		if !rowLocal(n) {
			return n
		}
		out := each(func(branch ir.Node) ir.Node { return n.WithInputs([]ir.Node{branch}) })
		s.split[out] = true
		return out
	case *ir.TopN:
		if x.Count > math.MaxInt64-x.Offset {
			return n
		}
		return n.WithInputs([]ir.Node{each(func(branch ir.Node) ir.Node {
			return &ir.TopN{Input: branch, Keys: x.Keys, Count: x.Count + x.Offset}
		})})
	case *ir.Limit:
		if x.Count < 0 || x.Count > math.MaxInt64-x.Offset {
			return n
		}
		return n.WithInputs([]ir.Node{each(func(branch ir.Node) ir.Node {
			return &ir.Limit{Input: branch, Count: x.Count + x.Offset}
		})})
	case *ir.Aggregate:
		merge, ok := mergeOf(x)
		if !ok {
			return n
		}
		merge.Input = each(func(branch ir.Node) ir.Node { return n.WithInputs([]ir.Node{branch}) })
		return merge
	}
	return n
}

// rowLocal reports whether the expressions of n give each row a value that
// depends on that row alone: they call no function that gives another
// value each time it is called, whose values would repeat from branch to
// branch, and hold no subquery, which would run once for each branch.
func rowLocal(n ir.Node) bool {
	local := true
	for _, e := range ir.NodeExprs(n) {
		ir.WalkExpr(e, func(x ir.Expr) bool {
			switch x := x.(type) {
			case *ir.Call:
				local = local && x.Func.RowLocal()
			case *ir.Subquery:
				local = false
			}
			return local
		})
	}
	return local
}

// mergeFuncs names, for an aggregate function whose value over rows in
// several places is an aggregate of its values over each place, the
// function that merges them.
var mergeFuncs = map[string]string{"count": "sum", "sum": "sum", "min": "min", "max": "max"}

// mergeOf returns the aggregate that gives, over the rows that a aggregates
// to for each of several inputs, what a gives over all their rows: by the
// groups of a, each aggregate merged by its function of mergeFuncs. It
// reports false when one of the aggregates of a has none.
func mergeOf(a *ir.Aggregate) (*ir.Aggregate, bool) {
	out := &ir.Aggregate{DropNullGroups: a.DropNullGroups}
	for _, g := range a.Groups {
		out.Groups = append(out.Groups, ir.NamedExpr{Name: g.Name, Expr: &ir.FieldRef{Name: g.Name, T: g.Expr.Type()}})
	}
	for _, named := range a.Aggs {
		name, ok := mergeFuncs[named.Agg.Func.Name]
		if !ok {
			return nil, false
		}
		f, ok := ir.LookupFunc(name)
		if !ok {
			return nil, false
		}
		part := &ir.FieldRef{Name: named.Name, T: named.Agg.Type()}
		t, err := f.Check([]ir.Type{part.T})
		if err != nil {
			return nil, false
		}
		out.Aggs = append(out.Aggs, ir.NamedAgg{Name: named.Name, Agg: &ir.AggCall{Func: f, Args: []ir.Expr{part}, T: t}})
	}
	return out, true
}

// waitsForText reports whether the plan under root, its subqueries
// included, holds an ir.IfText.
func waitsForText(root ir.Node) bool {
	found := false
	ir.WalkPlan(root, func(n ir.Node) bool {
		for _, e := range ir.NodeExprs(n) {
			ir.WalkExpr(e, func(x ir.Expr) bool {
				_, is := x.(*ir.IfText)
				found = found || is
				return !found
			})
		}
		return !found
	})
	return found
}

// settleFilter settles the filter f of scan for the indexes the scan reads.
func settleFilter(f *ir.Filter, scan *ir.Scan, indexes Indexes) ir.Node {
	var fields []string
	ir.WalkExpr(f.Cond, func(x ir.Expr) bool {
		if c, ok := x.(*ir.IfText); ok && !slices.Contains(fields, c.Field) {
			fields = append(fields, c.Field)
		}
		return true
	})
	if len(fields) == 0 {
		return f
	}
	// The indexes that read every one of the fields alike make a group.
	type group struct {
		names []string
		text  []bool
	}
	var groups []group
	if indexes != nil {
		for _, name := range indexes.Names(scan.Sources) {
			text := make([]bool, len(fields))
			for i, field := range fields {
				text[i] = indexes.IsText(name, field)
			}
			at := slices.IndexFunc(groups, func(g group) bool { return slices.Equal(g.text, text) })
			if at < 0 {
				at = len(groups)
				groups = append(groups, group{text: text})
			}
			groups[at].names = append(groups[at].names, name)
		}
	}
	read := func(scan *ir.Scan, text []bool) ir.Node {
		cond := ir.RewriteExpr(f.Cond, func(e ir.Expr) ir.Expr {
			c, ok := e.(*ir.IfText)
			switch {
			case !ok:
				return e
			case text != nil && text[slices.Index(fields, c.Field)]:
				return c.Then
			}
			return c.Else
		})
		out, _ := pruneScan(&ir.Filter{Input: scan, Cond: cond}, nil)
		return out
	}
	switch len(groups) {
	case 0:
		return read(scan, nil)
	case 1:
		return read(scan, groups[0].text)
	}
	parts := make([]ir.Node, len(groups))
	for i, g := range groups {
		part := *scan
		part.Sources = make([]ir.Source, len(g.names))
		for j, name := range g.names {
			part.Sources[j] = ir.Source{Name: name}
		}
		parts[i] = read(&part, g.text)
	}
	return &ir.Union{Sources: parts}
}
