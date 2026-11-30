package opt

import (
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
// each under the filter as that group reads it. Anywhere else an IfText is
// its Else: rows that are not the events of an index have no text field.
func SettleText(root ir.Node, indexes Indexes) ir.Node {
	if !waitsForText(root) {
		return root
	}
	return ir.Transform(root, func(n ir.Node) ir.Node {
		var scan *ir.Scan
		if f, ok := n.(*ir.Filter); ok {
			scan, _ = f.Input.(*ir.Scan)
		}
		n = ir.RewriteNodeExprs(n, func(e ir.Expr) ir.Expr {
			switch x := e.(type) {
			case *ir.Subquery:
				if plan := SettleText(x.Plan, indexes); plan != x.Plan {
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
			return settleFilter(n.(*ir.Filter), scan, indexes)
		}
		return n
	})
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
