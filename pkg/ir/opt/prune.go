package opt

import (
	"maps"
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
	return pruneNode(root, nil, nil)
}

type cteScope struct {
	reqs   map[string]colSet
	all    map[string]bool
	used   map[string]bool
	parent *cteScope
}

func (s *cteScope) record(name string, req colSet) {
	for cur := s; cur != nil; cur = cur.parent {
		set, ok := cur.reqs[name]
		if !ok {
			continue
		}
		cur.used[name] = true
		if req.all() {
			cur.all[name] = true
			return
		}
		if cur.all[name] {
			return
		}
		for c := range req {
			set[c] = true
		}
		return
	}
}

func pruneNode(n ir.Node, req colSet, scope *cteScope) ir.Node {
	if scope != nil {
		// Record CTERef column requirements inside any subqueries carried by n.
		for _, e := range ir.NodeExprs(n) {
			ir.WalkExpr(e, func(x ir.Expr) bool {
				if sq, ok := x.(*ir.Subquery); ok && sq.Plan != nil {
					pruneNode(sq.Plan, nil, scope)
				}
				return true
			})
		}
	}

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
	case *ir.CTERef:
		if scope != nil {
			scope.record(x.Name, req)
		}
		return n
	case *ir.With:
		return pruneWith(x, req, scope)
	case *ir.Join:
		return pruneJoin(x, req, scope)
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
		if !req.all() {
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
	case *ir.FillNull:
		if !req.all() {
			if len(x.Fields) > 0 {
				for _, f := range x.Fields {
					if colOverlaps(req, f.Name) {
						req = req.addCols(f.Expr)
					}
				}
			}
			if x.Default != nil {
				req = req.addCols(x.Default)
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
		pruned := pruneNode(ins[0], in, scope)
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
			branchReq := maps.Clone(req)
			if u.Mode == ir.UnionByTime {
				branchReq[ir.TimeColumn] = true
			}
			p := pruneNode(c, branchReq, scope)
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
		p := pruneNode(c, nil, scope)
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

func pruneWith(w *ir.With, req colSet, parent *cteScope) ir.Node {
	sc := &cteScope{
		reqs:   make(map[string]colSet, len(w.CTEs)),
		all:    make(map[string]bool, len(w.CTEs)),
		used:   make(map[string]bool, len(w.CTEs)),
		parent: parent,
	}
	for _, cte := range w.CTEs {
		sc.reqs[cte.Name] = colSet{}
	}
	body := pruneNode(w.Body, req, sc)
	changed := body != w.Body

	ctes := make([]ir.NamedCTE, len(w.CTEs))
	copy(ctes, w.CTEs)
	var updatedSchemas map[string]ir.Schema
	for i := len(ctes) - 1; i >= 0; i-- {
		cte := ctes[i]
		var cteReq colSet
		if sc.used[cte.Name] && !sc.all[cte.Name] {
			cteReq = sc.reqs[cte.Name]
		}
		np := pruneNode(cte.Plan, cteReq, sc)
		if np != cte.Plan {
			changed = true
			oldSchema := cte.Plan.Schema()
			newSchema := np.Schema()
			if !sameSchema(oldSchema, newSchema) {
				if updatedSchemas == nil {
					updatedSchemas = make(map[string]ir.Schema)
				}
				updatedSchemas[cte.Name] = newSchema
			}
			ctes[i].Plan = np
		}
	}
	if !changed {
		return w
	}
	if len(updatedSchemas) > 0 {
		body = updateCTERefSchemas(body, updatedSchemas)
		for i := range ctes {
			ctes[i].Plan = updateCTERefSchemas(ctes[i].Plan, updatedSchemas)
		}
	}
	return &ir.With{CTEs: ctes, Body: body}
}

func sameSchema(a, b ir.Schema) bool {
	if a.Open != b.Open || len(a.Columns) != len(b.Columns) {
		return false
	}
	for i := range a.Columns {
		if a.Columns[i] != b.Columns[i] {
			return false
		}
	}
	return true
}

func updateCTERefSchemas(root ir.Node, updated map[string]ir.Schema) ir.Node {
	return ir.Transform(root, func(n ir.Node) ir.Node {
		if ref, ok := n.(*ir.CTERef); ok {
			if s, found := updated[ref.Name]; found {
				cp := *ref
				cp.Out = s
				return &cp
			}
		}
		return ir.RewriteNodeExprs(n, func(e ir.Expr) ir.Expr {
			if sq, ok := e.(*ir.Subquery); ok && sq.Plan != nil {
				np := updateCTERefSchemas(sq.Plan, updated)
				if np != sq.Plan {
					cp := *sq
					cp.Plan = np
					return &cp
				}
			}
			return e
		})
	})
}

func pruneJoin(j *ir.Join, req colSet, scope *cteScope) ir.Node {
	if req.all() {
		pl := pruneNode(j.Left, nil, scope)
		pr := pruneNode(j.Right, nil, scope)
		if pl == j.Left && pr == j.Right {
			return j
		}
		return j.WithInputs([]ir.Node{pl, pr})
	}
	leftReq, rightReq := joinChildReqs(j, req)
	pl := pruneNode(j.Left, leftReq, scope)
	pr := pruneNode(j.Right, rightReq, scope)
	if pl == j.Left && pr == j.Right {
		return j
	}
	return j.WithInputs([]ir.Node{pl, pr})
}

func joinChildReqs(j *ir.Join, req colSet) (leftReq, rightReq colSet) {
	ls, rs := j.Left.Schema(), j.Right.Schema()
	lq, rq := j.LeftQualifier, j.RightQualifier

	leftReq = colSet{}
	rightReq = colSet{}

	routeCol := func(c string) {
		if j.Kind == ir.JoinSemi || j.Kind == ir.JoinAnti {
			if leftReq != nil {
				leftReq[c] = true
			}
			return
		}
		if lq != "" && lq != rq && hasObjectPrefix(c, lq) {
			if leftReq != nil {
				leftReq[c[len(lq)+1:]] = true
			}
			return
		}
		if rq != "" && rq != lq && hasObjectPrefix(c, rq) {
			if rightReq != nil {
				rightReq[c[len(rq)+1:]] = true
			}
			return
		}
		if lq != "" && c == lq {
			leftReq = nil
			return
		}
		if rq != "" && c == rq {
			rightReq = nil
			return
		}
		inL := ls.Open || schemaHasColOrChild(ls, c)
		inR := rs.Open || schemaHasColOrChild(rs, c)
		// Synthetic compiler.lookup columns (__lookup_*) come exclusively from
		// Right's closed schema even when Left has an open schema.
		if inL && inR && ls.Open && !rs.Open && strings.HasPrefix(c, "__lookup_") {
			if _, ok := rs.Lookup(c); ok {
				inL = false
			}
		}
		if inL && leftReq != nil {
			leftReq[c] = true
		}
		if inR && rightReq != nil {
			rightReq[c] = true
		}
	}

	for c := range req {
		routeCol(c)
	}
	for _, k := range j.LeftKeys {
		leftReq = leftReq.addCols(k)
	}
	for _, k := range j.RightKeys {
		rightReq = rightReq.addCols(k)
	}
	if j.Cond != nil {
		ir.WalkExpr(j.Cond, func(x ir.Expr) bool {
			switch v := x.(type) {
			case *ir.FieldRef:
				routeCol(v.Name)
			case *ir.Search:
				if v.Field == "" {
					leftReq = nil
					rightReq = nil
					return false
				}
				routeCol(v.Field)
			}
			return leftReq != nil || rightReq != nil
		})
	}
	return leftReq, rightReq
}

func colOverlaps(req colSet, name string) bool {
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
