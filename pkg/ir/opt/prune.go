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

func (s colSet) clone() colSet {
	if s == nil {
		return nil
	}
	c := make(colSet, len(s))
	for name := range s {
		c[name] = true
	}
	return c
}

// joinSideCols gives the columns one input of a Join must provide when the
// join's output is read for req. Names under the side's qualifier also stand
// for that side's own columns; the keys and the condition are read from both
// sides. Passing a column to both sides is safe; omitting one is not.
func joinSideCols(req colSet, qualifier string, keys []ir.Expr, cond ir.Expr) colSet {
	// `fields b` names the whole right side: its columns are not known to be
	// the qualified names requested, so the side keeps every column.
	if qualifier != "" && req[qualifier] {
		return nil
	}
	s := make(colSet, len(req))
	for c := range req {
		s[c] = true
		if qualifier != "" && hasObjectPrefix(c, qualifier) {
			s[c[len(qualifier)+1:]] = true
		}
	}
	for _, k := range keys {
		s = s.addCols(k)
	}
	return s.addCols(cond)
}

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
	// multi, when set, is the set each input of a multi-input node needs.
	var multi []colSet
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
	case *ir.Window:
		if !req.all() {
			// Clone: the parent's set must not lose the window's outputs or
			// gain its inputs.
			// Window outputs are not removed: an output replaces one field
			// and leaves its object children (`http.path`) in place, so the
			// input must keep providing them.
			in = req.clone()
			for _, p := range x.PartitionBy {
				in = in.addCols(p.Expr)
			}
			for _, f := range x.Funcs {
				in = in.addCols(f.Agg)
			}
		}
	case *ir.FillNull:
		// Without fields it fills every column, so the scan reads all.
		if !req.all() && len(x.Fields) > 0 {
			var kept []ir.Assign
			for _, f := range x.Fields {
				if colNeeded(req, f.Name) {
					kept = append(kept, f)
				}
			}
			if len(kept) == 0 {
				// No fill target is read: the node computes nothing needed.
				return prune(x.Input, req)
			}
			if len(kept) < len(x.Fields) {
				cp := *x
				cp.Fields = kept
				x = &cp
				n = x
			}
			in = req
			for _, f := range kept {
				in = in.addCols(&ir.FieldRef{Name: f.Name, T: ir.Any})
				in = in.addCols(f.Expr)
			}
		}
	case *ir.Join:
		if !req.all() {
			multi = []colSet{
				joinSideCols(req, x.LeftQualifier, x.LeftKeys, x.Cond),
				joinSideCols(req, x.RightQualifier, x.RightKeys, x.Cond),
			}
		}
	case *ir.Union:
		if !req.all() {
			in = req.clone()
			if x.Mode == ir.UnionByTime {
				in[ir.TimeColumn] = true
			}
			multi = make([]colSet, len(x.Sources))
			for i := range multi {
				multi[i] = in.clone()
			}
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
		// Only a name the pruning removed is taken out: a name the child never
		// produced is left as the plan wrote it.
		if s := pruned.Schema(); !s.Open {
			orig := ins[0].Schema()
			gone := func(name string) bool {
				if orig.Open {
					return false
				}
				_, wasIn := orig.Resolve(name)
				_, isIn := s.Resolve(name)
				return wasIn && !isIn
			}
			switch p := out.(type) {
			case *ir.Project:
				if !hasPattern(p.Names) {
					kept := make([]string, 0, len(p.Names))
					for _, name := range p.Names {
						if !gone(name) {
							kept = append(kept, name)
						}
					}
					switch {
					case len(kept) == 0:
						// Every name the projection lists was pruned away. An
						// exclusion then drops nothing, and an inclusion reads
						// nothing from this input, so it is a no-op either way.
						out = pruned
					case len(kept) < len(p.Names):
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
	var nins []ir.Node
	for i, c := range ins {
		var creq colSet
		if multi != nil {
			creq = multi[i]
		}
		p := prune(c, creq)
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

// colNeeded reports whether an output named name is read. A required object
// field (`http`) reads its children (`http.path`) too, and a required child
// reads the object it sits under.
func colNeeded(req colSet, name string) bool {
	if req[name] {
		return true
	}
	for c := range req {
		if hasObjectPrefix(c, name) || hasObjectPrefix(name, c) {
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
