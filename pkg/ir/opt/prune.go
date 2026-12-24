package opt

import (
	"sort"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

func timestampBound(lit *ir.Literal) *ir.TimeBound {
	t, ok := lit.V.(time.Time)
	if !ok {
		return nil
	}
	return ir.AbsoluteBound(t)
}

// colSet is a set of required column names; nil means every column. A set
// travels down a chain of single-input operators and is updated in place:
// an operator no longer needs its own set once its input's is known.
type colSet map[string]bool

func (s colSet) all() bool { return s == nil }

// addCols adds the columns e reads and returns the set, which is every
// column for a search of free text: it reads every field.
func (s colSet) addCols(e ir.Expr) colSet {
	if s == nil || e == nil {
		return s
	}
	all := false
	ir.WalkExpr(e, func(x ir.Expr) bool {
		switch v := x.(type) {
		case *ir.FieldRef:
			s[v.Name] = true
		case *ir.Search:
			if v.Field == "" {
				all = true
			} else {
				s[v.Field] = true
			}
		}
		return !all
	})
	if all {
		return nil
	}
	return s
}

// columnPruning records on each scan the columns the plan above it reads,
// when they are known.
func columnPruning(root ir.Node) ir.Node {
	return prune(root, nil)
}

func prune(n ir.Node, req colSet) ir.Node {
	var in colSet
	switch x := n.(type) {
	case *ir.Scan:
		if req.all() {
			return n
		}
		req[ir.TimeColumn] = true
		cols := make([]string, 0, len(req))
		for c := range req {
			cols = append(cols, c)
		}
		sort.Strings(cols)
		cp := *x
		cp.Columns = cols
		return &cp
	case *ir.Project:
		switch {
		case x.Drop:
			in = req
		case hasPattern(x.Names):
		case req.all():
			in = make(colSet, len(x.Names))
			for _, name := range x.Names {
				in[name] = true
			}
		default:
			next := make(colSet, len(req))
			for c := range req {
				for _, name := range x.Names {
					switch {
					case c == name || hasObjectPrefix(c, name):
						next[c] = true
					case hasObjectPrefix(name, c):
						next[name] = true
					}
				}
			}
			in = next
		}
	case *ir.Aggregate:
		if !req.all() && len(x.Groups) > 0 && len(x.Aggs) > 0 {
			var kept []ir.NamedAgg
			for _, a := range x.Aggs {
				if colNeeded(req, a.Name) {
					kept = append(kept, a)
				}
			}
			if len(kept) < len(x.Aggs) {
				cp := *x
				cp.Aggs = kept
				x = &cp
				n = x
			}
		}
		in = colSet{}
		for _, g := range x.Groups {
			in = in.addCols(g.Expr)
		}
		for _, a := range x.Aggs {
			in = in.addCols(a.Agg)
		}
	case *ir.Hide:
		for name := range req {
			if x.Fields.Hides(name) {
				delete(req, name)
			}
		}
		in = req
	case *ir.Filter:
		in = req.addCols(x.Cond)
	case *ir.Compute:
		if !req.all() {
			for _, a := range x.Assigns {
				delete(req, a.Name)
			}
			for _, a := range x.Assigns {
				req = req.addCols(a.Expr)
			}
			in = req
		}
	case *ir.Window:
		// Prune columns through SQL ordered/bounded windows; leave legacy PPL
		// eventstats/streamstats windows unpruned so existing PPL golden plans
		// remain unchanged.
		if !req.all() && (len(x.OrderBy) > 0 || x.Frame.Kind == ir.FrameBounds) {
			for _, f := range x.Funcs {
				delete(req, f.Name)
			}
			for _, p := range x.PartitionBy {
				req = req.addCols(p.Expr)
			}
			for _, k := range x.OrderBy {
				req = req.addCols(k.Expr)
			}
			for _, f := range x.Funcs {
				req = req.addCols(f.Agg)
			}
			in = req
		}
	case *ir.Sort:
		in = req
		for _, k := range x.Keys {
			in = in.addCols(k.Expr)
		}
	case *ir.TopN:
		in = req
		for _, k := range x.Keys {
			in = in.addCols(k.Expr)
		}
	case *ir.Limit, *ir.Reverse:
		in = req
	case *ir.ChartSeries:
		if !req.all() {
			req[x.Series] = true
			req[x.Value] = true
		}
		in = req
	case *ir.Dedup:
		in = req
		for _, k := range x.Keys {
			in = in.addCols(k)
		}
	case *ir.RenameColumns:
		if !req.all() && !hasPatternRename(x.Renames) {
			in = req
			for i := len(x.Renames) - 1; i >= 0; i-- {
				rn := x.Renames[i]
				if rn.From == rn.To {
					continue
				}
				next := make(colSet, len(in))
				for c := range in {
					switch {
					case c == rn.To:
						next[rn.From] = true
					case hasObjectPrefix(c, rn.To) && !renamedBefore(x.Renames[:i], c):
						next[rn.From+c[len(rn.To):]] = true
					case hasObjectPrefix(rn.To, c):
						next[c] = true
						next[rn.From] = true
					default:
						next[c] = true
					}
				}
				in = next
			}
		}
	case *ir.Extract:
		if !req.all() {
			for _, c := range x.Outputs {
				delete(req, c.Name)
			}
			in = req.addCols(x.Source)
		}
	}
	var buf [2]ir.Node
	ins := ir.AppendInputs(buf[:0], n)
	switch len(ins) {
	case 0:
		return n
	case 1:
		pruned := prune(ins[0], in)
		if pruned == ins[0] {
			return n
		}
		out := n.WithInputs([]ir.Node{pruned})
		// If a child Aggregate dropped unreferenced aggregates, drop those
		// removed columns from intermediate Project and RenameColumns nodes so
		// closed-schema validation and columnar translation stay valid.
		if s := pruned.Schema(); !s.Open {
			switch p := out.(type) {
			case *ir.Project:
				if !p.Drop && !hasPattern(p.Names) {
					kept := make([]string, 0, len(p.Names))
					for _, name := range p.Names {
						if _, ok := s.Resolve(name); ok {
							kept = append(kept, name)
						}
					}
					if len(kept) > 0 && len(kept) < len(p.Names) {
						cp := *p
						cp.Names = kept
						out = &cp
					}
				}
			case *ir.RenameColumns:
				if !hasPatternRename(p.Renames) {
					kept := make([]ir.Rename, 0, len(p.Renames))
					for _, rn := range p.Renames {
						if _, ok := s.Resolve(rn.From); ok {
							kept = append(kept, rn)
						}
					}
					if len(kept) == 0 {
						out = pruned
					} else if len(kept) < len(p.Renames) {
						cp := *p
						cp.Renames = kept
						out = &cp
					}
				}
			}
		}

		return out
	}
	if u, ok := n.(*ir.Union); ok && !req.all() {
		var nins []ir.Node
		for i, c := range ins {
			branchReq := make(colSet, len(req)+1)
			for k := range req {
				branchReq[k] = true
			}
			if u.Mode == ir.UnionByTime {
				branchReq[ir.TimeColumn] = true
			}
			p := prune(c, branchReq)
			if p != c && nins == nil {
				nins = make([]ir.Node, len(ins))
				copy(nins, ins[:i])
			}
			if nins != nil {
				nins[i] = p
			}
		}
		if nins == nil {
			return n
		}
		return n.WithInputs(nins)
	}
	var nins []ir.Node
	for i, c := range ins {
		p := prune(c, nil)
		if p != c && nins == nil {
			nins = make([]ir.Node, len(ins))
			copy(nins, ins[:i])
		}
		if nins != nil {
			nins[i] = p
		}
	}
	if nins == nil {
		return n
	}
	return n.WithInputs(nins)
}

func colNeeded(req colSet, name string) bool {
	if req[name] {
		return true
	}
	for c := range req {
		if hasObjectPrefix(c, name) {
			return true
		}
	}

	return false
}

func hasPattern(names []string) bool {
	for _, n := range names {
		if ir.IsNamePattern(n) {
			return true
		}
	}
	return false
}

func hasObjectPrefix(name, prefix string) bool {
	return len(name) > len(prefix) && name[len(prefix)] == '.' && strings.HasPrefix(name, prefix)
}

func renamedBefore(renames []ir.Rename, target string) bool {
	for _, rn := range renames {
		if rn.To == target {
			return true
		}
	}

	return false
}

func hasPatternRename(renames []ir.Rename) bool {
	for _, rn := range renames {
		if ir.IsNamePattern(rn.From) {
			return true
		}
	}
	return false
}
