package sql

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/sql/ast"
)

type cteBinding struct {
	name         string
	columns      []string
	plan         ir.Node
	schema       ir.Schema
	materialized bool
}

type compiler struct {
	opts    Options
	sources []string
	ctes    map[string]*cteBinding
	temps   int
}

func (c *compiler) nextTemp(prefix string) string {
	c.temps++
	return "__sql_" + prefix + strconv.Itoa(c.temps)
}

// lowerQuery compiles a QueryStmt including CTEs, body, ORDER BY, LIMIT, OFFSET.
func (c *compiler) lowerQuery(q *ast.QueryStmt) (ir.Node, error) {
	if q.Recursive {
		return nil, unsupportedFeature(q, "WITH RECURSIVE is not supported")
	}

	var materialized []ir.NamedCTE
	prevCTEs := c.ctes
	if len(q.With) > 0 {
		scoped := make(map[string]*cteBinding, len(prevCTEs)+len(q.With))
		for k, v := range prevCTEs {
			scoped[k] = v
		}
		c.ctes = scoped
		defer func() { c.ctes = prevCTEs }()

		refCounts := countCTERefs(q)
		for _, def := range q.With {
			ctePlan, err := c.lowerQuery(def.Query)
			if err != nil {
				return nil, err
			}
			if len(def.Columns) > 0 {
				ctePlan, err = applyColumnAliasList(def, ctePlan, def.Columns)
				if err != nil {
					return nil, err
				}
			}
			refs := refCounts[def.Name]
			mat := false
			switch def.Materialized {
			case ast.MaterializedYes:
				mat = true
			case ast.MaterializedNo:
				mat = false
			default:
				mat = refs > 1
			}
			if mat {
				materialized = append(materialized, ir.NamedCTE{
					Name:         def.Name,
					Plan:         ctePlan,
					Materialized: true,
				})
			}
			scoped[def.Name] = &cteBinding{
				name:         def.Name,
				columns:      def.Columns,
				plan:         ctePlan,
				schema:       ctePlan.Schema(),
				materialized: mat,
			}
		}
	}

	var body ir.Node
	var err error
	switch b := q.Body.(type) {
	case *ast.SelectBody:
		body, err = c.lowerSelect(b, q)
	case *ast.SetOpBody:
		body, err = c.lowerSetOp(b, q)
	case *ast.QueryStmt:
		body, err = c.lowerQuery(b)
		if err == nil {
			body, err = c.applyOuterModifiers(body, q, nil)
		}
	default:
		return nil, unsupportedFeature(q, "unsupported query body %T", q.Body)
	}
	if err != nil {
		return nil, err
	}

	if len(materialized) > 0 {
		return &ir.With{CTEs: materialized, Body: body}, nil
	}
	return body, nil
}

// countCTERefs counts how many times each CTE declared in q.With is referenced
// in subsequent CTEs and in q.Body (respecting shadowing by inner WITH blocks).
func countCTERefs(q *ast.QueryStmt) map[string]int {
	counts := make(map[string]int, len(q.With))
	defined := make(map[string]bool, len(q.With))
	for _, cte := range q.With {
		defined[cte.Name] = true
	}

	var walkQuery func(sub *ast.QueryStmt, shadowed map[string]bool)
	var walkBody func(body ast.QueryBody, shadowed map[string]bool)
	var walkTable func(ref ast.TableRef, shadowed map[string]bool)
	var walkExpr func(e ast.Expr, shadowed map[string]bool)

	walkExpr = func(e ast.Expr, shadowed map[string]bool) {
		if e == nil {
			return
		}
		switch x := e.(type) {
		case *ast.SubqueryExpr:
			walkQuery(x.Query, shadowed)
		case *ast.ExistsExpr:
			walkQuery(x.Query, shadowed)
		case *ast.InExpr:
			walkExpr(x.Expr, shadowed)
			for _, item := range x.List {
				walkExpr(item, shadowed)
			}
			if x.Subquery != nil {
				walkQuery(x.Subquery, shadowed)
			}
		default:
			walkASTExpr(e, func(child ast.Expr) bool {
				if child == e {
					return true
				}
				switch child.(type) {
				case *ast.SubqueryExpr, *ast.ExistsExpr, *ast.InExpr:
					walkExpr(child, shadowed)
					return false
				}
				return true
			})
		}
	}

	walkTable = func(ref ast.TableRef, shadowed map[string]bool) {
		switch t := ref.(type) {
		case *ast.TableName:
			if len(t.Parts) == 1 && !t.Parts[0].Quoted {
				name := t.Parts[0].Name
				if defined[name] && !shadowed[name] {
					counts[name]++
				}
			}
		case *ast.SubqueryRef:
			walkQuery(t.Query, shadowed)
		case *ast.JoinRef:
			walkTable(t.Left, shadowed)
			walkTable(t.Right, shadowed)
			walkExpr(t.On, shadowed)
		}
	}

	walkBody = func(body ast.QueryBody, shadowed map[string]bool) {
		switch b := body.(type) {
		case *ast.SelectBody:
			for _, f := range b.From {
				walkTable(f, shadowed)
			}
			for _, t := range b.Targets {
				walkExpr(t.Expr, shadowed)
			}
			walkExpr(b.Where, shadowed)
			for _, g := range b.GroupBy {
				walkExpr(g, shadowed)
			}
			walkExpr(b.Having, shadowed)
			walkExpr(b.Qualify, shadowed)
		case *ast.SetOpBody:
			walkBody(b.Left, shadowed)
			walkBody(b.Right, shadowed)
		case *ast.QueryStmt:
			walkQuery(b, shadowed)
		}
	}

	walkQuery = func(sub *ast.QueryStmt, shadowed map[string]bool) {
		nextShadow := shadowed
		if len(sub.With) > 0 {
			nextShadow = make(map[string]bool, len(shadowed)+len(sub.With))
			for k, v := range shadowed {
				nextShadow[k] = v
			}
			for _, cte := range sub.With {
				walkQuery(cte.Query, nextShadow)
				nextShadow[cte.Name] = true
			}
		}
		walkBody(sub.Body, nextShadow)
		for _, o := range sub.OrderBy {
			walkExpr(o.Expr, nextShadow)
		}
	}

	// Walk CTEs sequentially so earlier CTEs referenced by later CTEs are counted.
	visible := map[string]bool{}
	for _, cte := range q.With {
		// Inside cte.Query, names not yet defined are shadowed (cannot be forward-referenced).
		sh := make(map[string]bool, len(q.With))
		for name := range defined {
			if !visible[name] {
				sh[name] = true
			}
		}
		walkQuery(cte.Query, sh)
		visible[cte.Name] = true
	}
	walkBody(q.Body, nil)
	for _, o := range q.OrderBy {
		walkExpr(o.Expr, nil)
	}
	return counts
}

// lowerSetOp lowers UNION [ALL], INTERSECT [ALL], and EXCEPT [ALL] with
// positional right-hand column alignment onto left-hand column names.
func (c *compiler) lowerSetOp(s *ast.SetOpBody, outer *ast.QueryStmt) (ir.Node, error) {
	left, err := c.lowerBodyStandalone(s.Left)
	if err != nil {
		return nil, err
	}
	right, err := c.lowerBodyStandalone(s.Right)
	if err != nil {
		return nil, err
	}
	leftSchema := left.Schema()
	rightSchema := right.Schema()
	if !leftSchema.Open && !rightSchema.Open {
		if len(leftSchema.Columns) != len(rightSchema.Columns) {
			return nil, semanticErr(s, "%s branches have different column counts (%d vs %d)", s.Op, len(leftSchema.Columns), len(rightSchema.Columns))
		}
		right = alignColumnsPositionally(right, leftSchema.Names(), rightSchema.Names())
	} else if leftSchema.Open || rightSchema.Open {
		// Align known columns when present.
		if !leftSchema.Open && len(leftSchema.Columns) > 0 {
			if !rightSchema.Open {
				right = alignColumnsPositionally(right, leftSchema.Names(), rightSchema.Names())
			}
		}
	}

	var node ir.Node
	switch s.Op {
	case ast.SetUnion:
		node = &ir.Union{Sources: []ir.Node{left, right}, Mode: ir.UnionAll}
		if !s.All {
			ns := node.Schema()
			if ns.Open {
				return nil, semanticErr(s, "UNION DISTINCT requires explicit column list (cannot deduplicate SELECT *)")
			}
			groups := make([]ir.NamedExpr, len(ns.Columns))
			for i, col := range ns.Columns {
				groups[i] = ir.NamedExpr{Name: col.Name, Expr: &ir.FieldRef{Name: col.Name, T: col.Type}}
			}
			node = &ir.Aggregate{Input: node, Groups: groups, DropNullGroups: false}
		}
	case ast.SetIntersect, ast.SetExcept:
		ls := left.Schema()
		rs := right.Schema()
		if ls.Open || rs.Open {
			return nil, semanticErr(s, "%s requires explicit column list", s.Op)
		}
		sideCol := c.nextTemp("set_side")
		lcCol := c.nextTemp("set_lc")
		rcCol := c.nextTemp("set_rc")

		leftTagged := &ir.Compute{
			Input:   left,
			Assigns: []ir.Assign{{Name: sideCol, Expr: ir.IntLit(0)}},
		}
		rightTagged := &ir.Compute{
			Input:   right,
			Assigns: []ir.Assign{{Name: sideCol, Expr: ir.IntLit(1)}},
		}
		node = &ir.Union{Sources: []ir.Node{leftTagged, rightTagged}, Mode: ir.UnionAll}

		outNames := make([]string, len(ls.Columns))
		groups := make([]ir.NamedExpr, len(ls.Columns), len(ls.Columns)+1)
		for i, col := range ls.Columns {
			t := ir.Unify(col.Type, rs.Columns[i].Type)
			outNames[i] = col.Name
			groups[i] = ir.NamedExpr{Name: col.Name, Expr: &ir.FieldRef{Name: col.Name, T: t}}
		}

		sideRef := &ir.FieldRef{Name: sideCol, T: ir.Int}
		if s.All {
			rnCol := c.nextTemp("set_rn")
			partBy := make([]ir.NamedExpr, len(groups)+1)
			copy(partBy, groups)
			partBy[len(groups)] = ir.NamedExpr{Name: sideCol, Expr: sideRef}
			node = &ir.Window{
				Input:              node,
				PartitionBy:        partBy,
				Funcs:              []ir.NamedAgg{{Name: rnCol, Agg: &ir.AggCall{Func: ir.MustFunc("row_number"), T: ir.Int}}},
				Frame:              ir.Frame{Kind: ir.FramePartition},
				DropNullPartitions: false,
			}
			groups = append(groups, ir.NamedExpr{Name: rnCol, Expr: &ir.FieldRef{Name: rnCol, T: ir.Int}})
		}

		countFn := ir.MustFunc("count")
		leftCount := ir.NamedAgg{
			Name: lcCol,
			Agg: &ir.AggCall{
				Func:   countFn,
				Filter: &ir.Binary{Op: ir.OpEq, L: sideRef, R: ir.IntLit(0), T: ir.Bool},
				T:      ir.Int,
			},
		}
		rightCount := ir.NamedAgg{
			Name: rcCol,
			Agg: &ir.AggCall{
				Func:   countFn,
				Filter: &ir.Binary{Op: ir.OpEq, L: sideRef, R: ir.IntLit(1), T: ir.Bool},
				T:      ir.Int,
			},
		}
		node = &ir.Aggregate{
			Input:          node,
			Groups:         groups,
			Aggs:           []ir.NamedAgg{leftCount, rightCount},
			DropNullGroups: false,
		}

		lcPos := &ir.Binary{Op: ir.OpGt, L: &ir.FieldRef{Name: lcCol, T: ir.Int}, R: ir.IntLit(0), T: ir.Bool}
		var rcCond ir.Expr
		if s.Op == ast.SetIntersect {
			rcCond = &ir.Binary{Op: ir.OpGt, L: &ir.FieldRef{Name: rcCol, T: ir.Int}, R: ir.IntLit(0), T: ir.Bool}
		} else {
			rcCond = &ir.Binary{Op: ir.OpEq, L: &ir.FieldRef{Name: rcCol, T: ir.Int}, R: ir.IntLit(0), T: ir.Bool}
		}
		node = &ir.Filter{
			Input: node,
			Cond:  &ir.Binary{Op: ir.OpAnd, L: lcPos, R: rcCond, T: ir.Bool},
		}
		node = &ir.Project{Input: node, Names: outNames}
	default:
		return nil, unsupportedFeature(s, "unsupported set operation %s", s.Op)
	}

	if outer != nil {
		return c.applyOuterModifiers(node, outer, nil)
	}
	return node, nil
}

func (c *compiler) lowerBodyStandalone(body ast.QueryBody) (ir.Node, error) {
	switch b := body.(type) {
	case *ast.SelectBody:
		return c.lowerSelect(b, nil)
	case *ast.SetOpBody:
		return c.lowerSetOp(b, nil)
	case *ast.QueryStmt:
		return c.lowerQuery(b)
	default:
		return nil, unsupportedFeature(body, "unsupported query body %T", body)
	}
}

// alignColumnsPositionally projects and renames right's columns so they match
// leftNames positionally, using temporary names when renames cycle (e.g. a->b, b->a).
func alignColumnsPositionally(right ir.Node, leftNames, rightNames []string) ir.Node {
	same := len(leftNames) == len(rightNames)
	if same {
		for i := range leftNames {
			if leftNames[i] != rightNames[i] {
				same = false
				break
			}
		}
	}
	if same {
		return right
	}
	// Project right columns in positional order first.
	right = &ir.Project{Input: right, Names: rightNames}
	// Check if any target name collides with a later source name; if so, rename
	// through temporary names first to avoid clobbering.
	hasCycle := false
	for i := range rightNames {
		if rightNames[i] == leftNames[i] {
			continue
		}
		for j := i + 1; j < len(rightNames); j++ {
			if leftNames[i] == rightNames[j] {
				hasCycle = true
				break
			}
		}
		if hasCycle {
			break
		}
	}
	if !hasCycle {
		var renames []ir.Rename
		for i := range rightNames {
			if rightNames[i] != leftNames[i] {
				renames = append(renames, ir.Rename{From: rightNames[i], To: leftNames[i]})
			}
		}
		return &ir.RenameColumns{Input: right, Renames: renames}
	}
	step1 := make([]ir.Rename, len(rightNames))
	step2 := make([]ir.Rename, len(rightNames))
	for i := range rightNames {
		tmp := fmt.Sprintf("__union_%d", i)
		step1[i] = ir.Rename{From: rightNames[i], To: tmp}
		step2[i] = ir.Rename{From: tmp, To: leftNames[i]}
	}
	return &ir.RenameColumns{
		Input:   &ir.RenameColumns{Input: right, Renames: step1},
		Renames: step2,
	}
}

func applyColumnAliasList(n spannable, plan ir.Node, cols []string) (ir.Node, error) {
	s := plan.Schema()
	if s.Open {
		return nil, semanticErr(n, "column alias list requires an explicit output column list")
	}
	if len(s.Columns) != len(cols) {
		return nil, semanticErr(n, "column alias list has %d names for %d columns", len(cols), len(s.Columns))
	}
	return alignColumnsPositionally(plan, cols, s.Names()), nil
}

// lowerFrom compiles the FROM list into a single ir.Node and populated fromScope.
func (c *compiler) lowerFrom(refs []ast.TableRef, outer *fromScope) (ir.Node, *fromScope, error) {
	if len(refs) == 0 {
		// FROM-less SELECT (e.g. SELECT 1 + 2): emit one empty row.
		node := &ir.Values{Out: ir.ClosedSchema(), Rows: [][]ir.Expr{{}}}
		return node, newFromScope(outer), nil
	}
	node, scope, err := c.lowerTableRef(refs[0], outer)
	if err != nil {
		return nil, nil, err
	}
	for _, r := range refs[1:] {
		if tf, ok := r.(*ast.TableFunc); ok && strings.EqualFold(tf.Name, "unnest") {
			node, scope, err = c.applyUnnestTableFunc(node, scope, tf)
			if err != nil {
				return nil, nil, err
			}
			continue
		}
		rNode, rScope, err := c.lowerTableRef(r, outer)
		if err != nil {
			return nil, nil, err
		}
		node, scope, err = c.combineJoin(r, node, scope, rNode, rScope, ir.JoinCross, nil, nil, false)
		if err != nil {
			return nil, nil, err
		}
	}
	return node, scope, nil
}

func (c *compiler) applyUnnestTableFunc(left ir.Node, scope *fromScope, tf *ast.TableFunc) (ir.Node, *fromScope, error) {
	if len(tf.Args) != 1 || len(tf.NamedArgs) > 0 {
		return nil, nil, typeErr(tf, "UNNEST expects 1 array expression argument")
	}
	b := &exprBinder{c: c, scope: scope}
	arg, err := b.expr(tf.Args[0])
	if err != nil {
		return nil, nil, err
	}
	colName := ""
	if len(tf.Columns) > 1 {
		return nil, nil, semanticErr(tf, "UNNEST accepts at most one column alias")
	}
	if len(tf.Columns) == 1 {
		colName = tf.Columns[0]
	} else if tf.Alias != "" {
		colName = tf.Alias
	} else if fr, ok := arg.(*ir.FieldRef); ok {
		colName = fr.Name
	} else {
		colName = "unnest"
	}

	elemType := ir.Any
	if arg.Type().Kind == ir.KindArray {
		elemType = arg.Type().ElemType()
	}

	var out ir.Node
	if fr, ok := arg.(*ir.FieldRef); ok {
		as := ""
		if colName != fr.Name {
			as = colName
		}
		out = &ir.Unnest{Input: left, Field: fr.Name, As: as}
	} else {
		comp := &ir.Compute{Input: left, Assigns: []ir.Assign{{Name: colName, Expr: arg}}}
		out = &ir.Unnest{Input: comp, Field: colName}
	}
	nextScope := scope.clone()
	nextScope.addUnnestCol(tf.Alias, colName, elemType)
	return out, nextScope, nil
}

func (c *compiler) lowerTableRef(ref ast.TableRef, outer *fromScope) (ir.Node, *fromScope, error) {
	switch t := ref.(type) {
	case *ast.TableName:
		name := joinIdentParts(t.Parts)
		// Check CTEs first for single unquoted identifier.
		if len(t.Parts) == 1 && !t.Parts[0].Quoted {
			if cte, ok := c.ctes[name]; ok {
				var node ir.Node
				if cte.materialized {
					node = &ir.CTERef{Name: cte.name, Out: cte.schema}
				} else {
					node = cte.plan
				}
				if len(t.Columns) > 0 {
					var err error
					node, err = applyColumnAliasList(t, node, t.Columns)
					if err != nil {
						return nil, nil, err
					}
				}
				alias := t.Alias
				if alias == "" {
					alias = name
				}
				sc := newFromScope(outer)
				s := node.Schema()
				sc.addRel(&relBinding{alias: alias, schema: s, open: s.Open})
				sc.initClosedStarCols(s)
				return node, sc, nil
			}
		}
		c.noteSource(name)
		var node ir.Node = &ir.Scan{
			Sources: []ir.Source{{Name: name, Pattern: ir.IsNamePattern(name)}},
			Out:     EventSchema(),
		}
		if len(t.Columns) > 0 {
			return nil, nil, semanticErr(t, "column alias list is not supported on open-schema table %s", name)
		}
		alias := t.Alias
		if alias == "" {
			if len(t.Parts) == 2 && strings.EqualFold(t.Parts[0].Name, "system") {
				alias = t.Parts[1].Name
			} else {
				alias = name
			}
		}
		sc := newFromScope(outer)
		sc.addRel(&relBinding{alias: alias, schema: node.Schema(), open: true})
		return node, sc, nil

	case *ast.TableFunc:
		tf, err := c.lowerTableFunc(t)
		if err != nil {
			return nil, nil, err
		}
		node := &ir.Scan{TableFunc: tf, Out: EventSchema()}
		alias := t.Alias
		if alias == "" {
			alias = strings.ToLower(t.Name)
		}
		sc := newFromScope(outer)
		sc.addRel(&relBinding{alias: alias, schema: node.Schema(), open: true})
		return node, sc, nil

	case *ast.SubqueryRef:
		sub, err := c.lowerQuery(t.Query)
		if err != nil {
			return nil, nil, err
		}
		if len(t.Columns) > 0 {
			sub, err = applyColumnAliasList(t, sub, t.Columns)
			if err != nil {
				return nil, nil, err
			}
		}
		sc := newFromScope(outer)
		s := sub.Schema()
		sc.addRel(&relBinding{alias: t.Alias, schema: s, open: s.Open})
		sc.initClosedStarCols(s)
		return sub, sc, nil

	case *ast.JoinRef:
		lNode, lScope, err := c.lowerTableRef(t.Left, outer)
		if err != nil {
			return nil, nil, err
		}
		if tf, ok := t.Right.(*ast.TableFunc); ok && strings.EqualFold(tf.Name, "unnest") {
			if t.Kind != ast.JoinCross && t.Kind != ast.JoinInner {
				return nil, nil, unsupportedFeature(t, "UNNEST is only supported with CROSS JOIN or comma FROM")
			}
			if t.On != nil {
				if bl, ok := t.On.(*ast.BoolLit); !ok || !bl.Value {
					return nil, nil, unsupportedFeature(t.On, "UNNEST join only supports CROSS JOIN or ON TRUE")
				}
			}
			return c.applyUnnestTableFunc(lNode, lScope, tf)
		}
		rNode, rScope, err := c.lowerTableRef(t.Right, outer)
		if err != nil {
			return nil, nil, err
		}
		kind := mapJoinKind(t.Kind)
		if t.Kind == ast.JoinRightSemi || t.Kind == ast.JoinRightAnti {
			lNode, rNode = rNode, lNode
			lScope, rScope = rScope, lScope
		}
		return c.combineJoin(t, lNode, lScope, rNode, rScope, kind, t.On, t.Using, t.Natural)

	default:
		return nil, nil, unsupportedFeature(ref, "unsupported FROM item %T", ref)
	}
}

func (c *compiler) lowerTableFunc(t *ast.TableFunc) (*ir.TableFunc, error) {
	lname := strings.ToLower(t.Name)
	switch lname {
	case "s3", "parquet", "iceberg", "ndjson":
	default:
		return nil, unsupportedFunction(t, "unknown table function %s", t.Name)
	}
	if len(t.Args) < 1 {
		return nil, typeErr(t, "%s() requires a URI string argument", t.Name)
	}
	uriLit, ok := t.Args[0].(*ast.StringLit)
	if !ok {
		return nil, semanticErr(t.Args[0], "%s(): URI must be a string literal", t.Name)
	}
	var opts map[string]string
	if len(t.NamedArgs) > 0 {
		opts = make(map[string]string, len(t.NamedArgs))
		for _, na := range t.NamedArgs {
			val, err := constOptionString(na.Value)
			if err != nil {
				return nil, err
			}
			opts[na.Name] = val
		}
	}
	return &ir.TableFunc{
		Name:    lname,
		URI:     uriLit.Value,
		Options: opts,
	}, nil
}

func constOptionString(e ast.Expr) (string, error) {
	switch v := e.(type) {
	case *ast.StringLit:
		return v.Value, nil
	case *ast.IntLit:
		return strconv.FormatInt(v.Value, 10), nil
	case *ast.FloatLit:
		return v.Raw, nil
	case *ast.BoolLit:
		return strconv.FormatBool(v.Value), nil
	default:
		return "", semanticErr(e, "table function option value must be a constant literal")
	}
}

func mapJoinKind(k ast.JoinKind) ir.JoinKind {
	switch k {
	case ast.JoinInner:
		return ir.JoinInner
	case ast.JoinLeft:
		return ir.JoinLeft
	case ast.JoinRight:
		return ir.JoinRight
	case ast.JoinFull:
		return ir.JoinFull
	case ast.JoinCross:
		return ir.JoinCross
	case ast.JoinSemi, ast.JoinRightSemi:
		return ir.JoinSemi
	case ast.JoinAnti, ast.JoinRightAnti:
		return ir.JoinAnti
	default:
		return ir.JoinInner
	}
}

func qualifyFieldRefs(e ir.Expr, qual string) ir.Expr {
	if e == nil || qual == "" {
		return e
	}
	return ir.RewriteExpr(e, func(cur ir.Expr) ir.Expr {
		if fr, ok := cur.(*ir.FieldRef); ok {
			return &ir.FieldRef{Name: qual + "." + fr.Name, T: fr.T}
		}
		return cur
	})
}

func sideStarCols(sc *fromScope, node ir.Node) []starCol {
	if len(sc.starCols) > 0 {
		return sc.starCols
	}
	s := node.Schema()
	if s.Open {
		return nil
	}
	out := make([]starCol, len(s.Columns))
	for i, col := range s.Columns {
		out[i] = starCol{name: col.Name, expr: &ir.FieldRef{Name: col.Name, T: col.Type}}
	}
	return out
}

func (c *compiler) combineJoin(n spannable, lNode ir.Node, lScope *fromScope, rNode ir.Node, rScope *fromScope, kind ir.JoinKind, on ast.Expr, using []string, natural bool) (ir.Node, *fromScope, error) {
	if natural {
		if on != nil || len(using) > 0 {
			return nil, nil, semanticErr(n, "NATURAL JOIN cannot specify an ON or USING condition")
		}
		if kind == ir.JoinCross {
			return nil, nil, semanticErr(n, "NATURAL CROSS JOIN is not supported")
		}
	}

	j := &ir.Join{
		Left:      lNode,
		Right:     rNode,
		Kind:      kind,
		Collision: ir.CollisionLeft,
	}

	// Assign LeftQualifier/RightQualifier for single-relation inputs so joined
	// rows carry "a.<col>" and "b.<col>" without clobbering prior qualifiers in
	// multi-way joins. Anonymous subqueries receive a synthetic internal qualifier.
	leftSingle := len(lScope.rels) == 1 && lScope.rels[0].qualifier == ""
	rightSingle := len(rScope.rels) == 1 && rScope.rels[0].qualifier == ""
	if leftSingle {
		if lScope.rels[0].alias != "" {
			j.LeftQualifier = lScope.rels[0].alias
		} else {
			j.LeftQualifier = c.nextTemp("rel")
		}
	}
	if rightSingle {
		if rScope.rels[0].alias != "" {
			j.RightQualifier = rScope.rels[0].alias
		} else {
			j.RightQualifier = c.nextTemp("rel")
		}
	}

	// Build combined scope for ON residual conditions and downstream clauses.
	combined := newFromScope(lScope.outer)
	for _, r := range lScope.rels {
		cp := *r
		if leftSingle && j.LeftQualifier != "" {
			cp.qualifier = j.LeftQualifier
		}
		combined.addRel(&cp)
	}
	if kind != ir.JoinSemi && kind != ir.JoinAnti {
		for _, r := range rScope.rels {
			cp := *r
			if rightSingle && j.RightQualifier != "" {
				cp.qualifier = j.RightQualifier
			}
			combined.addRel(&cp)
		}
	}

	// For Semi/Anti ON clause binding, right relations are visible in ON even
	// though they are not emitted downstream.
	onScope := combined
	if kind == ir.JoinSemi || kind == ir.JoinAnti {
		onScope = combined.clone()
		for _, r := range rScope.rels {
			cp := *r
			if rightSingle && j.RightQualifier != "" {
				cp.qualifier = j.RightQualifier
			}
			onScope.addRel(&cp)
		}
	}

	ls, rs := lNode.Schema(), rNode.Schema()
	lStars := sideStarCols(lScope, lNode)
	rStars := sideStarCols(rScope, rNode)

	if natural {
		if ls.Open || rs.Open {
			return nil, nil, semanticErr(n, "NATURAL JOIN requires known schemas; use ON or USING")
		}
		rNames := make(map[string]bool, len(rStars))
		for _, rc := range rStars {
			rNames[rc.name] = true
		}
		seen := make(map[string]bool)
		for _, lc := range lStars {
			if rNames[lc.name] && !seen[lc.name] {
				seen[lc.name] = true
				using = append(using, lc.name)
			}
		}
		if len(using) == 0 {
			if kind == ir.JoinInner {
				kind = ir.JoinCross
				j.Kind = ir.JoinCross
			} else {
				j.Cond = ir.BoolLit(true)
			}
		}
	}

	mergedByCol := map[string]ir.Expr{}
	if len(using) > 0 {
		lBinder := &exprBinder{c: c, scope: lScope}
		rBinder := &exprBinder{c: c, scope: rScope}
		dedupUsing := make([]string, 0, len(using))
		seen := make(map[string]bool, len(using))
		for _, col := range using {
			if seen[col] {
				continue
			}
			seen[col] = true
			dedupUsing = append(dedupUsing, col)

			ident := &ast.IdentRef{Parts: []ast.IdentPart{{Name: col}}}
			if n != nil {
				ident.SetSpan(n.Span())
			}
			lExpr, err := lBinder.resolveUnqualifiedName(ident, col, false)
			if err != nil {
				return nil, nil, semanticErr(n, "USING column %s: %v", ir.QuoteName(col), err)
			}
			rExpr, err := rBinder.resolveUnqualifiedName(ident, col, false)
			if err != nil {
				return nil, nil, semanticErr(n, "USING column %s: %v", ir.QuoteName(col), err)
			}
			j.LeftKeys = append(j.LeftKeys, lExpr)
			j.RightKeys = append(j.RightKeys, rExpr)

			lPost := lExpr
			if leftSingle {
				lPost = qualifyFieldRefs(lPost, j.LeftQualifier)
			}
			rPost := rExpr
			if rightSingle {
				rPost = qualifyFieldRefs(rPost, j.RightQualifier)
			}
			switch kind {
			case ir.JoinRight:
				mergedByCol[col] = rPost
			case ir.JoinFull:
				mergedByCol[col] = &ir.Call{
					Func: ir.MustFunc("coalesce"),
					Args: []ir.Expr{lPost, rPost},
					T:    ir.Unify(lPost.Type(), rPost.Type()),
				}
			default:
				mergedByCol[col] = lPost
			}
		}
		using = dedupUsing
	} else if on != nil {
		if err := c.bindJoinOn(j, on, lScope, rScope, onScope); err != nil {
			return nil, nil, err
		}
	} else if kind != ir.JoinCross && !natural {
		return nil, nil, semanticErr(n, "%s JOIN requires an ON or USING condition", kind)
	}

	if kind == ir.JoinSemi || kind == ir.JoinAnti {
		// Semi/Anti emits left rows directly without LeftQualifier prefixing.
		j.LeftQualifier = ""
		return j, lScope, nil
	}

	// Propagate merged USING columns into combined scope, dropping any prior
	// USING column that collides with a column on the opposite side unless it
	// is also merged by this join.
	leftQual := ""
	if leftSingle {
		leftQual = j.LeftQualifier
	}
	rightQual := ""
	if rightSingle {
		rightQual = j.RightQualifier
	}
	if len(lScope.usingCols) > 0 || len(rScope.usingCols) > 0 || len(mergedByCol) > 0 {
		combined.usingCols = make(map[string]ir.Expr, len(lScope.usingCols)+len(rScope.usingCols)+len(mergedByCol))
		for k, e := range lScope.usingCols {
			if _, reMerged := mergedByCol[k]; !reMerged && !rScope.hasColumn(k) {
				combined.usingCols[k] = qualifyFieldRefs(e, leftQual)
			}
		}
		for k, e := range rScope.usingCols {
			if _, reMerged := mergedByCol[k]; !reMerged && !lScope.hasColumn(k) {
				combined.usingCols[k] = qualifyFieldRefs(e, rightQual)
			}
		}
		for k, e := range mergedByCol {
			combined.usingCols[k] = e
		}
	}

	// Build closed-schema wildcard column order: coalesced USING columns first,
	// then non-USING left columns, then non-USING right columns.
	if !ls.Open && !rs.Open {
		usingSet := toSet(using)
		combined.starCols = make([]starCol, 0, len(using)+len(lStars)+len(rStars))
		for _, col := range using {
			combined.starCols = append(combined.starCols, starCol{name: col, expr: mergedByCol[col]})
		}
		for _, lc := range lStars {
			if usingSet[lc.name] {
				continue
			}
			combined.starCols = append(combined.starCols, starCol{
				name: lc.name,
				expr: qualifyFieldRefs(lc.expr, leftQual),
			})
		}
		for _, rc := range rStars {
			if usingSet[rc.name] {
				continue
			}
			combined.starCols = append(combined.starCols, starCol{
				name: rc.name,
				expr: qualifyFieldRefs(rc.expr, rightQual),
			})
		}
	}

	return j, combined, nil
}

// bindJoinOn extracts equi-join key pairs into LeftKeys/RightKeys and puts any
// remaining conjuncts into Join.Cond.
func (c *compiler) bindJoinOn(j *ir.Join, on ast.Expr, lScope, rScope, onScope *fromScope) error {
	var conjuncts []ast.Expr
	var split func(ast.Expr)
	split = func(e ast.Expr) {
		if b, ok := e.(*ast.BinaryExpr); ok && b.Op == ast.OpAnd {
			split(b.Left)
			split(b.Right)
			return
		}
		conjuncts = append(conjuncts, e)
	}
	split(on)

	leftBinder := &exprBinder{c: c, scope: lScope}
	rightBinder := &exprBinder{c: c, scope: rScope}
	onBinder := &exprBinder{c: c, scope: onScope}

	var residual []ir.Expr
	for _, conj := range conjuncts {
		if b, ok := conj.(*ast.BinaryExpr); ok && b.Op == ast.OpEq {
			// Try Left = Right, then Right = Left, checking that each side references
			// only its own scope's aliases.
			if lk, rk, ok := tryJoinKeyPair(b.Left, b.Right, lScope, rScope, leftBinder, rightBinder); ok {
				j.LeftKeys = append(j.LeftKeys, lk)
				j.RightKeys = append(j.RightKeys, rk)
				continue
			}
			if lk, rk, ok := tryJoinKeyPair(b.Right, b.Left, lScope, rScope, leftBinder, rightBinder); ok {
				j.LeftKeys = append(j.LeftKeys, lk)
				j.RightKeys = append(j.RightKeys, rk)
				continue
			}
		}
		cond, err := onBinder.expr(conj)
		if err != nil {
			return err
		}
		if err := requireBool(conj, cond); err != nil {
			return err
		}
		residual = append(residual, cond)
	}
	if len(residual) > 0 {
		j.Cond = ir.And(residual...)
	}
	return nil
}

func tryJoinKeyPair(lExpr, rExpr ast.Expr, lScope, rScope *fromScope, lb, rb *exprBinder) (ir.Expr, ir.Expr, bool) {
	if exprMentionsAnyAlias(lExpr, rScope) || exprMentionsAnyAlias(rExpr, lScope) {
		return nil, nil, false
	}
	// Require explicit alias match when both sides are open-schema so
	// unqualified expressions don't bind to the wrong side.
	if !exprBelongsToSide(lExpr, lScope, rScope) || !exprBelongsToSide(rExpr, rScope, lScope) {
		return nil, nil, false
	}
	lk, err1 := lb.expr(lExpr)
	if err1 != nil || len(ir.ColumnsRead(lk)) == 0 {
		return nil, nil, false
	}
	rk, err2 := rb.expr(rExpr)
	if err2 != nil || len(ir.ColumnsRead(rk)) == 0 {
		return nil, nil, false
	}
	return lk, rk, true
}

func exprMentionsAnyAlias(e ast.Expr, other *fromScope) bool {
	found := false
	walkFreeIdents(e, func(id *ast.IdentRef) bool {
		if len(id.Parts) >= 2 {
			if _, ok := other.lookupAlias(id.Parts[0].Name); ok {
				found = true
				return false
			}
		}
		return true
	})
	return found
}

func exprBelongsToSide(e ast.Expr, side, other *fromScope) bool {
	ok := true
	walkFreeIdents(e, func(id *ast.IdentRef) bool {
		if len(id.Parts) == 0 {
			return ok
		}
		if len(id.Parts) >= 2 {
			if _, inSide := side.lookupAlias(id.Parts[0].Name); inSide {
				return true
			}
		}
		// Unqualified column: valid if uniquely found in side's closed schema and not in other.
		full := joinIdentParts(id.Parts)
		inSide := false
		for _, r := range side.rels {
			if !r.open {
				if _, found := r.schema.Resolve(full); found {
					inSide = true
					break
				}
			}
		}
		inOther := false
		for _, r := range other.rels {
			if r.open {
				inOther = true
				break
			}
			if _, found := r.schema.Resolve(full); found {
				inOther = true
				break
			}
		}
		if !inSide || inOther {
			ok = false
		}
		return ok
	})
	return ok
}

// lowerExistsSubquery lowers an EXISTS subquery, extracting correlated
// outer = inner equality predicates into ir.Subquery.Args so the columnar
// engine executes them as vectorized ValueSet semi-joins.
func (c *compiler) lowerExistsSubquery(q *ast.QueryStmt, outer *fromScope) (ir.Node, []ir.Expr, error) {
	sel, isSimple := q.Body.(*ast.SelectBody)
	if !isSimple || outer == nil || len(q.With) > 0 || sel.Where == nil ||
		len(sel.GroupBy) > 0 || sel.GroupAll || sel.Having != nil || sel.Qualify != nil ||
		len(sel.Windows) > 0 || len(q.OrderBy) > 0 || q.Limit != nil || q.Offset != nil {
		plan, err := c.lowerQuery(q)
		return plan, nil, err
	}

	node, innerScope, err := c.lowerFrom(sel.From, outer)
	if err != nil {
		return nil, nil, err
	}

	var conjuncts []ast.Expr
	var split func(ast.Expr)
	split = func(e ast.Expr) {
		if b, ok := e.(*ast.BinaryExpr); ok && b.Op == ast.OpAnd {
			split(b.Left)
			split(b.Right)
			return
		}
		conjuncts = append(conjuncts, e)
	}
	split(sel.Where)

	outerBinder := &exprBinder{c: c, scope: outer, outerOnly: true}
	innerBinder := &exprBinder{c: c, scope: innerScope}

	var outerArgs []ir.Expr
	var innerExprs []ir.Expr
	var innerConds []ir.Expr
	for _, conj := range conjuncts {
		if b, ok := conj.(*ast.BinaryExpr); ok && b.Op == ast.OpEq {
			if oe, ie, matched := tryCorrPair(b.Left, b.Right, outer, innerScope, outerBinder, innerBinder); matched {
				outerArgs = append(outerArgs, oe)
				innerExprs = append(innerExprs, ie)
				continue
			}
			if oe, ie, matched := tryCorrPair(b.Right, b.Left, outer, innerScope, outerBinder, innerBinder); matched {
				outerArgs = append(outerArgs, oe)
				innerExprs = append(innerExprs, ie)
				continue
			}
		}
		cond, err := innerBinder.expr(conj)
		if err != nil {
			return nil, nil, err
		}
		if err := requireBool(conj, cond); err != nil {
			return nil, nil, err
		}
		innerConds = append(innerConds, cond)
	}

	if len(innerConds) > 0 {
		node = &ir.Filter{Input: node, Cond: ir.And(innerConds...)}
	}
	if len(outerArgs) == 0 {
		return node, nil, nil
	}

	// Project inner correlation columns so SubqueryExists matches Args positionally.
	var assigns []ir.Assign
	names := make([]string, len(innerExprs))
	for i, ie := range innerExprs {
		if fr, ok := ie.(*ir.FieldRef); ok {
			names[i] = fr.Name
		} else {
			tmp := c.nextTemp("corr")
			assigns = append(assigns, ir.Assign{Name: tmp, Expr: ie})
			names[i] = tmp
		}
	}
	if len(assigns) > 0 {
		node = &ir.Compute{Input: node, Assigns: assigns}
	}
	node = &ir.Project{Input: node, Names: names}
	return node, outerArgs, nil
}

func tryCorrPair(outerAST, innerAST ast.Expr, outerScope, innerScope *fromScope, ob, ib *exprBinder) (ir.Expr, ir.Expr, bool) {
	if exprMentionsAnyAlias(outerAST, innerScope) || exprMentionsAnyAlias(innerAST, outerScope) {
		return nil, nil, false
	}
	// Outer side must bind cleanly against outerScope (strictly: known closed
	// column or explicit outer alias).
	oe, err := ob.expr(outerAST)
	if err != nil || len(ir.ColumnsRead(oe)) == 0 {
		return nil, nil, false
	}
	// Check outerAST actually references an outer alias or outer-only column
	// (not an unqualified column that also belongs to innerScope).
	if !exprReferencesOuter(outerAST, outerScope, innerScope) {
		return nil, nil, false
	}
	ie, err := ib.expr(innerAST)
	if err != nil || len(ir.ColumnsRead(ie)) == 0 {
		return nil, nil, false
	}
	return oe, ie, true
}

func exprReferencesOuter(e ast.Expr, outerScope, innerScope *fromScope) bool {
	hasOuter := false
	walkFreeIdents(e, func(id *ast.IdentRef) bool {
		if len(id.Parts) == 0 {
			return true
		}
		if len(id.Parts) >= 2 {
			if _, ok := outerScope.lookupAlias(id.Parts[0].Name); ok {
				hasOuter = true
				return false
			}
		}
		if len(id.Parts) == 1 {
			name := id.Parts[0].Name
			inInner := false
			for _, r := range innerScope.rels {
				if r.open {
					inInner = true
					break
				}
				if _, ok := r.schema.Resolve(name); ok {
					inInner = true
					break
				}
			}
			if !inInner {
				hasOuter = true
				return false
			}
		}
		return true
	})
	return hasOuter
}

// lowerSelect lowers a SelectBody plus optional outer ORDER BY / LIMIT / OFFSET.
func (c *compiler) lowerSelect(sel *ast.SelectBody, outer *ast.QueryStmt) (ir.Node, error) {
	node, scope, err := c.lowerFrom(sel.From, nil)
	if err != nil {
		return nil, err
	}

	fromBinder := &exprBinder{c: c, scope: scope}
	scope.bindingWhere = sel.Where != nil

	// 1. WHERE clause (no aggregates or window functions allowed).
	if sel.Where != nil {
		if exprHasAgg(sel.Where) {
			return nil, semanticErr(sel.Where, "aggregate functions are not allowed in WHERE")
		}
		if exprHasWindow(sel.Where) {
			return nil, semanticErr(sel.Where, "window functions are not allowed in WHERE")
		}
		cond, err := fromBinder.expr(sel.Where)
		if err != nil {
			return nil, err
		}
		if err := requireBool(sel.Where, cond); err != nil {
			return nil, err
		}
		scope.where = cond
		scope.bindingWhere = false
		if scope.score != nil {
			// SCORE() in WHERE can precede its MATCH in source order.
			if err := scope.bindScore(sel.Where); err != nil {
				return nil, err
			}
		}
		node = &ir.Filter{Input: node, Cond: cond}
	}

	// 1b. Expand top-level SELECT unnest(expr) [AS alias] targets into ir.Unnest.
	targets := sel.Targets
	unnestRewritten := false
	for i, item := range targets {
		if item.Star {
			continue
		}
		ce, ok := item.Expr.(*ast.CallExpr)
		if !ok || len(ce.Qualifier()) != 0 || !strings.EqualFold(ce.Name, "unnest") {
			continue
		}
		if len(ce.Args) != 1 {
			return nil, typeErr(ce, "unnest expects 1 argument, got %d", len(ce.Args))
		}
		if !unnestRewritten {
			targets = slices.Clone(sel.Targets)
			unnestRewritten = true
		}
		arg, err := fromBinder.expr(ce.Args[0])
		if err != nil {
			return nil, err
		}
		colName := item.Alias
		if colName == "" {
			if fr, isRef := arg.(*ir.FieldRef); isRef {
				colName = fr.Name
			} else {
				colName = "unnest"
			}
		}
		elemType := ir.Any
		if arg.Type().Kind == ir.KindArray {
			elemType = arg.Type().ElemType()
		}
		if fr, isRef := arg.(*ir.FieldRef); isRef {
			as := ""
			if colName != fr.Name {
				as = colName
			}
			node = &ir.Unnest{Input: node, Field: fr.Name, As: as}
		} else {
			node = &ir.Unnest{
				Input: &ir.Compute{Input: node, Assigns: []ir.Assign{{Name: colName, Expr: arg}}},
				Field: colName,
			}
		}
		scope = scope.clone()
		scope.addUnnestCol("", colName, elemType)
		fromBinder = &exprBinder{c: c, scope: scope}
		id := &ast.IdentRef{Parts: []ast.IdentPart{{Name: colName}}}
		sPos, ePos := ce.Span()
		id.SetSpan(sPos, ePos)
		targets[i].Expr = id
	}
	if unnestRewritten {
		cp := *sel
		cp.Targets = targets
		sel = &cp
	}

	// Build SELECT alias map lazily only when at least one target has an alias.
	var selectAliases map[string]ast.Expr
	for _, t := range sel.Targets {
		if !t.Star && t.Alias != "" {
			if selectAliases == nil {
				selectAliases = make(map[string]ast.Expr, len(sel.Targets))
			}
			selectAliases[t.Alias] = t.Expr
		}
	}

	var orderBy []ast.OrderItem
	if outer != nil {
		orderBy = outer.OrderBy
	}

	// 2. Detect aggregation.
	isAgg := len(sel.GroupBy) > 0 || sel.GroupAll || sel.Having != nil ||
		targetsHaveAgg(sel.Targets) || orderByHasAgg(orderBy)

	curBinder := fromBinder
	if isAgg {
		var err error
		node, curBinder, err = c.lowerAggregateAndHaving(node, sel, orderBy, scope, selectAliases)
		if err != nil {
			return nil, err
		}
	}

	// 3. WINDOW functions & QUALIFY.
	hasWindows := targetsHaveWindow(sel.Targets) ||
		(sel.Qualify != nil && exprHasWindow(sel.Qualify)) ||
		orderByHasWindow(orderBy) ||
		sel.Qualify != nil

	if hasWindows {
		var err error
		node, curBinder, err = c.lowerWindowsAndQualify(node, sel, orderBy, curBinder, selectAliases)
		if err != nil {
			return nil, err
		}
	}

	// 4. SELECT targets, DISTINCT / DISTINCT ON, ORDER BY, LIMIT BY, LIMIT / OFFSET.
	return c.lowerProjectionAndModifiers(node, sel, outer, scope, curBinder)
}

func (c *compiler) lowerAggregateAndHaving(node ir.Node, sel *ast.SelectBody, orderBy []ast.OrderItem, scope *fromScope, selectAliases map[string]ast.Expr) (ir.Node, *exprBinder, error) {
	gbBinder := &exprBinder{
		c:             c,
		scope:         scope,
		selectAliases: selectAliases,
	}

	var groups []ir.NamedExpr
	groupByCanon := map[string]*ir.FieldRef{}
	usedNames := map[string]bool{}

	addGroup := func(n spannable, rawExpr ast.Expr, preferredName string) error {
		if exprHasAgg(rawExpr) {
			return semanticErr(n, "aggregate functions are not allowed in GROUP BY")
		}
		if exprHasWindow(rawExpr) {
			return semanticErr(n, "window functions are not allowed in GROUP BY")
		}
		irExpr, err := gbBinder.expr(rawExpr)
		if err != nil {
			return err
		}
		canon := irExpr.String()
		if _, dup := groupByCanon[canon]; dup {
			return nil
		}
		name := preferredName
		if name == "" {
			if id, ok := rawExpr.(*ast.IdentRef); ok && len(id.Parts) == 1 && scope.usingCols[id.Parts[0].Name] != nil {
				name = id.Parts[0].Name
			} else if fr, ok := irExpr.(*ir.FieldRef); ok {
				name = fr.Name
			} else {
				name = canon
			}
		}
		name = uniqueName(name, usedNames)
		groups = append(groups, ir.NamedExpr{Name: name, Expr: irExpr})
		ref := &ir.FieldRef{Name: name, T: irExpr.Type()}
		groupByCanon[canon] = ref
		if id, ok := rawExpr.(*ast.IdentRef); ok && len(id.Parts) == 1 && scope.usingCols[id.Parts[0].Name] != nil {
			groupByCanon[id.Parts[0].Name] = ref
		}
		return nil
	}

	if sel.GroupAll {
		for _, item := range sel.Targets {
			if item.Star {
				return nil, nil, semanticErr(item, "SELECT * cannot be combined with GROUP BY ALL")
			}
			// Reject nested aggregates inside targets even when skipped as group keys.
			if err := checkNoNestedAgg(item.Expr); err != nil {
				return nil, nil, err
			}
			if exprHasAgg(item.Expr) || exprHasWindow(item.Expr) {
				continue
			}
			if err := addGroup(item, item.Expr, item.Alias); err != nil {
				return nil, nil, err
			}
		}
	} else {
		for _, g := range sel.GroupBy {
			// Positional 1-based GROUP BY reference (e.g. GROUP BY 1, URL).
			if il, ok := g.(*ast.IntLit); ok && !il.Overflow && il.Value >= 1 && int(il.Value) <= len(sel.Targets) {
				target := sel.Targets[il.Value-1]
				if target.Star {
					return nil, nil, semanticErr(g, "GROUP BY position %d refers to '*'", il.Value)
				}
				if err := addGroup(g, target.Expr, target.Alias); err != nil {
					return nil, nil, err
				}
				continue
			}
			// Check if single unquoted identifier matches a SELECT alias.
			preferred := ""
			if id, ok := g.(*ast.IdentRef); ok && len(id.Parts) == 1 && !id.Parts[0].Quoted {
				if _, isAlias := selectAliases[id.Parts[0].Name]; isAlias {
					preferred = id.Parts[0].Name
				}
			}
			if err := addGroup(g, g, preferred); err != nil {
				return nil, nil, err
			}
		}
	}

	// Collect all aggregate calls from SELECT targets, HAVING, QUALIFY, and ORDER BY.
	var aggs []ir.NamedAgg
	aggSubs := map[ast.Expr]ir.Expr{}
	aggByCanon := map[string]ir.Expr{}
	aggInputBinder := &exprBinder{c: c, scope: scope}

	registerAggCall := func(call *ir.AggCall, preferredName string) *ir.FieldRef {
		canon := call.String()
		if existing, ok := aggByCanon[canon]; ok {
			if fr, isRef := existing.(*ir.FieldRef); isRef {
				return fr
			}
		}
		name := preferredName
		if name == "" {
			name = canon
		}
		name = uniqueName(name, usedNames)
		aggs = append(aggs, ir.NamedAgg{Name: name, Agg: call})
		ref := &ir.FieldRef{Name: name, T: call.Type()}
		aggByCanon[canon] = ref
		return ref
	}

	var collectAggs func(e ast.Expr, topAlias string) error
	collectAggs = func(e ast.Expr, topAlias string) error {
		if e == nil {
			return nil
		}
		switch x := e.(type) {
		case *ast.LambdaExpr:
			if exprHasAgg(x.Body) {
				return semanticErr(x, "aggregate functions are not allowed inside lambda expressions")
			}
			if exprHasWindow(x.Body) {
				return semanticErr(x, "window functions are not allowed inside lambda expressions")
			}
			return nil

		case *ast.WindowExpr:
			// Window call itself is NOT a group aggregate; its arguments may contain
			// group aggregates (e.g. sum(count(*)) OVER ()).
			if ce, ok := x.Call.(*ast.CallExpr); ok {
				for _, a := range ce.Args {
					if err := collectAggs(a, ""); err != nil {
						return err
					}
				}
			}
			if x.Spec != nil {
				for _, p := range x.Spec.PartitionBy {
					if err := collectAggs(p, ""); err != nil {
						return err
					}
				}
				for _, o := range x.Spec.OrderBy {
					if err := collectAggs(o.Expr, ""); err != nil {
						return err
					}
				}
			}
			return nil

		case *ast.CallExpr:
			if len(x.Qualifier()) == 0 && isAggregateName(x.Name) {
				for _, a := range x.Args {
					if exprHasAgg(a) {
						return semanticErr(x, "nested aggregate functions are not allowed")
					}
					if exprHasWindow(a) {
						return semanticErr(x, "window functions are not allowed inside aggregate functions")
					}
				}
				if f := x.Filter(); f != nil && (exprHasAgg(f) || exprHasWindow(f)) {
					return semanticErr(f, "aggregate or window functions are not allowed in FILTER")
				}
				// string_agg(x [, sep]) / group_concat(x [, sep]) lowers to
				// mvjoin(list(x), sep) (or mvjoin(values(x), sep) for DISTINCT).
				if lname := strings.ToLower(x.Name); lname == "string_agg" || lname == "group_concat" {
					if len(x.Args) < 1 || len(x.Args) > 2 {
						return typeErr(x, "%s expects 1 or 2 arguments (expr [, separator]), got %d", x.Name, len(x.Args))
					}
					target, err := aggInputBinder.expr(x.Args[0])
					if err != nil {
						return err
					}
					var sep ir.Expr = ir.StringLit(",")
					if len(x.Args) == 2 {
						sep, err = aggInputBinder.expr(x.Args[1])
						if err != nil {
							return err
						}
					}
					aggIR := "list"
					if x.Distinct {
						aggIR = "values"
					}
					call, err := aggInputBinder.checkedAgg(x, aggIR, []ir.Expr{target})
					if err != nil {
						return err
					}
					if f := x.Filter(); f != nil {
						fe, err := aggInputBinder.expr(f)
						if err != nil {
							return err
						}
						if err := requireBool(f, fe); err != nil {
							return err
						}
						call.Filter = fe
					}
					ref := registerAggCall(call, "")
					joined, err := aggInputBinder.checkedCall(x, "mvjoin", []ir.Expr{ref, sep})
					if err != nil {
						return err
					}
					aggSubs[x] = joined
					return nil
				}
				call, err := aggInputBinder.lowerAggCall(x)
				if err != nil {
					return err
				}
				aggSubs[x] = registerAggCall(call, topAlias)
				return nil
			}
			for _, a := range x.Args {
				if err := collectAggs(a, ""); err != nil {
					return err
				}
			}
			return nil

		case *ast.ParamCallExpr:
			for _, a := range x.Args {
				if exprHasAgg(a) {
					return semanticErr(x, "nested aggregate functions are not allowed")
				}
				if exprHasWindow(a) {
					return semanticErr(x, "window functions are not allowed inside aggregate functions")
				}
			}
			if strings.EqualFold(x.Name, "quantiles") {
				if len(x.Params) == 0 {
					return typeErr(x, "quantiles expects at least 1 quantile parameter")
				}
				if len(x.Args) != 1 {
					return typeErr(x, "quantiles expects 1 value argument")
				}
				target, err := aggInputBinder.expr(x.Args[0])
				if err != nil {
					return err
				}
				var filter ir.Expr
				if x.Filter != nil {
					filter, err = aggInputBinder.expr(x.Filter)
					if err != nil {
						return err
					}
					if err := requireBool(x.Filter, filter); err != nil {
						return err
					}
				}
				refs := make([]ir.Expr, len(x.Params))
				for i, p := range x.Params {
					q, err := aggInputBinder.constQuantile(p)
					if err != nil {
						return err
					}
					call, err := aggInputBinder.checkedAgg(x, "percentile", []ir.Expr{target, ir.FloatLit(q * 100.0)})
					if err != nil {
						return err
					}
					call.Filter = filter
					refs[i] = registerAggCall(call, "")
				}
				arrExpr, err := aggInputBinder.checkedCall(x, "array", refs)
				if err != nil {
					return err
				}
				aggSubs[x] = arrExpr
				return nil
			}
			call, err := aggInputBinder.lowerParamAggCall(x)
			if err != nil {
				return err
			}
			aggSubs[x] = registerAggCall(call, topAlias)
			return nil
		}

		// Recurse into children.
		var firstErr error
		walkASTExpr(e, func(child ast.Expr) bool {
			if child == e {
				return true
			}
			if firstErr != nil {
				return false
			}
			switch child.(type) {
			case *ast.CallExpr, *ast.ParamCallExpr, *ast.WindowExpr, *ast.LambdaExpr:
				firstErr = collectAggs(child, "")
				return false
			}
			return true
		})
		return firstErr
	}

	for _, item := range sel.Targets {
		if item.Star {
			return nil, nil, semanticErr(item, "SELECT * is not allowed with GROUP BY or aggregate functions")
		}
		if err := collectAggs(item.Expr, item.Alias); err != nil {
			return nil, nil, err
		}
	}
	if sel.Having != nil {
		if err := collectAggs(sel.Having, ""); err != nil {
			return nil, nil, err
		}
	}
	if sel.Qualify != nil {
		if err := collectAggs(sel.Qualify, ""); err != nil {
			return nil, nil, err
		}
	}
	for _, o := range orderBy {
		if err := collectAggs(o.Expr, ""); err != nil {
			return nil, nil, err
		}
	}

	aggNode := &ir.Aggregate{
		Input:          node,
		Groups:         groups,
		Aggs:           aggs,
		DropNullGroups: false,
	}
	aggSchema := aggNode.Schema()

	postBinder := &exprBinder{
		c:             c,
		scope:         scope,
		postSchema:    &aggSchema,
		aggSubs:       aggSubs,
		aggByCanon:    aggByCanon,
		groupByCanon:  groupByCanon,
		selectAliases: selectAliases,
	}

	outNode := ir.Node(aggNode)
	if sel.Having != nil {
		if exprHasWindow(sel.Having) {
			return nil, nil, semanticErr(sel.Having, "window functions are not allowed in HAVING; use QUALIFY")
		}
		havingCond, err := postBinder.expr(sel.Having)
		if err != nil {
			return nil, nil, err
		}
		if err := requireBool(sel.Having, havingCond); err != nil {
			return nil, nil, err
		}
		outNode = &ir.Filter{Input: outNode, Cond: havingCond}
	}
	return outNode, postBinder, nil
}

// lowerWindowsAndQualify lowers all WindowExprs across targets, QUALIFY, and
// ORDER BY, grouping functions with identical specs into shared *ir.Window nodes,
// and emits ir.Filter(qualify) directly above ir.Window.
func (c *compiler) lowerWindowsAndQualify(node ir.Node, sel *ast.SelectBody, orderBy []ast.OrderItem, baseBinder *exprBinder, selectAliases map[string]ast.Expr) (ir.Node, *exprBinder, error) {
	namedWins := make(map[string]ast.WindowSpec, len(sel.Windows))
	for _, nw := range sel.Windows {
		namedWins[nw.Name] = nw.Spec
	}

	type winGroup struct {
		sig         string
		partitionBy []ir.NamedExpr
		orderBy     []ir.SortKey
		frame       ir.Frame
		funcs       []ir.NamedAgg
	}

	var groups []*winGroup
	groupIdx := map[string]int{}
	winSubs := map[ast.Expr]*ir.FieldRef{}

	// Map SELECT aliases to their window expressions so QUALIFY/ORDER BY can refer to them.
	aliasWin := map[string]*ast.WindowExpr{}

	collectWin := func(e ast.Expr, alias string) error {
		var firstErr error
		walkASTExpr(e, func(x ast.Expr) bool {
			if firstErr != nil {
				return false
			}
			if lam, isLam := x.(*ast.LambdaExpr); isLam {
				if exprHasWindow(lam.Body) {
					firstErr = semanticErr(lam, "window functions are not allowed inside lambda expressions")
				}
				return false
			}
			w, ok := x.(*ast.WindowExpr)
			if !ok {
				return true
			}
			if _, seen := winSubs[w]; seen {
				return false
			}
			spec, err := resolveWindowSpec(w, namedWins)
			if err != nil {
				firstErr = err
				return false
			}
			partBy := make([]ir.NamedExpr, len(spec.PartitionBy))
			for i, pe := range spec.PartitionBy {
				ie, err := baseBinder.expr(pe)
				if err != nil {
					firstErr = err
					return false
				}
				name := ie.String()
				if fr, ok := ie.(*ir.FieldRef); ok {
					name = fr.Name
				}
				partBy[i] = ir.NamedExpr{Name: name, Expr: ie}
			}
			ordBy := make([]ir.SortKey, len(spec.OrderBy))
			for i, oe := range spec.OrderBy {
				ie, err := baseBinder.expr(oe.Expr)
				if err != nil {
					firstErr = err
					return false
				}
				ordBy[i] = makeSortKey(ie, oe.Desc, oe.NullsFirst)
			}
			frame, err := lowerWindowFrame(w, spec.Frame, len(ordBy) > 0, baseBinder)
			if err != nil {
				firstErr = err
				return false
			}
			call, err := baseBinder.lowerWindowFuncCall(w)
			if err != nil {
				firstErr = err
				return false
			}

			sig := windowSpecSig(partBy, ordBy, frame)
			gi, exists := groupIdx[sig]
			if !exists {
				gi = len(groups)
				groupIdx[sig] = gi
				groups = append(groups, &winGroup{
					sig:         sig,
					partitionBy: partBy,
					orderBy:     ordBy,
					frame:       frame,
				})
			}
			colName := c.nextTemp("win")
			groups[gi].funcs = append(groups[gi].funcs, ir.NamedAgg{Name: colName, Agg: call})
			winSubs[w] = &ir.FieldRef{Name: colName, T: call.Type()}
			if alias != "" && x == e {
				aliasWin[alias] = w
			}
			return false
		})
		return firstErr
	}

	for _, item := range sel.Targets {
		if !item.Star {
			if err := collectWin(item.Expr, item.Alias); err != nil {
				return nil, nil, err
			}
		}
	}
	if sel.Qualify != nil {
		if err := collectWin(sel.Qualify, ""); err != nil {
			return nil, nil, err
		}
	}
	for _, o := range orderBy {
		if err := collectWin(o.Expr, ""); err != nil {
			return nil, nil, err
		}
	}

	out := node
	for _, g := range groups {
		out = &ir.Window{
			Input:       out,
			PartitionBy: g.partitionBy,
			OrderBy:     g.orderBy,
			Funcs:       g.funcs,
			Frame:       g.frame,
		}
	}

	winSchema := out.Schema()
	nextBinder := *baseBinder
	nextBinder.postSchema = &winSchema
	nextBinder.winSubs = winSubs
	if nextBinder.selectAliases == nil && len(selectAliases) > 0 {
		nextBinder.selectAliases = selectAliases
	}
	_ = aliasWin

	if sel.Qualify != nil {
		qualCond, err := nextBinder.expr(sel.Qualify)
		if err != nil {
			return nil, nil, err
		}
		if err := requireBool(sel.Qualify, qualCond); err != nil {
			return nil, nil, err
		}
		out = &ir.Filter{Input: out, Cond: qualCond}
	}
	return out, &nextBinder, nil
}

func resolveWindowSpec(w *ast.WindowExpr, named map[string]ast.WindowSpec) (ast.WindowSpec, error) {
	if w.Spec == nil {
		if w.WindowName == "" {
			return ast.WindowSpec{}, semanticErr(w, "OVER requires a window specification or named window")
		}
		sp, ok := named[w.WindowName]
		if !ok {
			return ast.WindowSpec{}, semanticErr(w, "unknown window %s", ir.QuoteName(w.WindowName))
		}
		return sp, nil
	}
	sp := *w.Spec
	if sp.RefName != "" {
		base, ok := named[sp.RefName]
		if !ok {
			return ast.WindowSpec{}, semanticErr(w, "unknown window %s", ir.QuoteName(sp.RefName))
		}
		if len(sp.PartitionBy) == 0 {
			sp.PartitionBy = base.PartitionBy
		}
		if len(sp.OrderBy) == 0 {
			sp.OrderBy = base.OrderBy
		}
		if sp.Frame == nil {
			sp.Frame = base.Frame
		}
	}
	return sp, nil
}

func lowerWindowFrame(w *ast.WindowExpr, f *ast.WindowFrame, hasOrderBy bool, b *exprBinder) (ir.Frame, error) {
	if f == nil {
		if hasOrderBy {
			// SQL standard default when ORDER BY is present:
			// RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW.
			return ir.Frame{
				Kind:  ir.FrameBounds,
				Unit:  ir.FrameUnitRange,
				Start: ir.FrameBound{Kind: ir.BoundUnboundedPreceding},
				End:   ir.FrameBound{Kind: ir.BoundCurrentRow},
			}, nil
		}
		return ir.Frame{Kind: ir.FramePartition}, nil
	}
	var unit ir.FrameUnit
	switch f.Unit {
	case ast.FrameRows:
		unit = ir.FrameUnitRows
	case ast.FrameRange:
		unit = ir.FrameUnitRange
	default:
		return ir.Frame{}, unsupportedFeature(w, "%s window frames are not supported; use ROWS or RANGE", f.Unit)
	}
	start, err := lowerFrameBound(f.StartBound, b)
	if err != nil {
		return ir.Frame{}, err
	}
	end := ir.FrameBound{Kind: ir.BoundCurrentRow}
	if f.EndBound != nil {
		end, err = lowerFrameBound(*f.EndBound, b)
		if err != nil {
			return ir.Frame{}, err
		}
	}
	return ir.Frame{Kind: ir.FrameBounds, Unit: unit, Start: start, End: end}, nil
}

func lowerFrameBound(fb ast.FrameBound, b *exprBinder) (ir.FrameBound, error) {
	switch fb.Kind {
	case ast.BoundUnboundedPreceding:
		return ir.FrameBound{Kind: ir.BoundUnboundedPreceding}, nil
	case ast.BoundCurrentRow:
		return ir.FrameBound{Kind: ir.BoundCurrentRow}, nil
	case ast.BoundUnboundedFollowing:
		return ir.FrameBound{Kind: ir.BoundUnboundedFollowing}, nil
	case ast.BoundPreceding:
		n, err := b.constIntExpr(fb.Offset)
		if err != nil || n < 0 {
			return ir.FrameBound{}, semanticErr(fb.Offset, "frame offset must be a non-negative integer")
		}
		return ir.FrameBound{Kind: ir.BoundPreceding, Offset: n}, nil
	case ast.BoundFollowing:
		n, err := b.constIntExpr(fb.Offset)
		if err != nil || n < 0 {
			return ir.FrameBound{}, semanticErr(fb.Offset, "frame offset must be a non-negative integer")
		}
		return ir.FrameBound{Kind: ir.BoundFollowing, Offset: n}, nil
	default:
		return ir.FrameBound{}, semanticErr(fb.Offset, "invalid frame bound")
	}
}

func windowSpecSig(partBy []ir.NamedExpr, ordBy []ir.SortKey, frame ir.Frame) string {
	var b strings.Builder
	b.WriteString("P:")
	for i, p := range partBy {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(p.Expr.String())
	}
	b.WriteString("|O:")
	for i, k := range ordBy {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(k.Expr.String())
		if k.Desc {
			b.WriteString(":D")
		}
		if k.NullsFirst {
			b.WriteString(":NF")
		}
	}
	fmt.Fprintf(&b, "|F:%d:%d:%d:%d:%d:%d", frame.Kind, frame.Unit, frame.Start.Kind, frame.Start.Offset, frame.End.Kind, frame.End.Offset)
	return b.String()
}

// lowerProjectionAndModifiers lowers SELECT targets (*, * EXCLUDE, * REPLACE,
// explicit projections), DISTINCT / DISTINCT ON, ORDER BY / ORDER BY ALL, and
// LIMIT / OFFSET.
func (c *compiler) lowerProjectionAndModifiers(node ir.Node, sel *ast.SelectBody, outer *ast.QueryStmt, scope *fromScope, binder *exprBinder) (ir.Node, error) {
	// Fast path: single wildcard target (SELECT *, SELECT * EXCLUDE (...), SELECT * REPLACE (...)).
	// Closed-schema multi-table joins (and qualified t.* on closed joins) fall
	// through to target expansion so output columns follow SQL wildcard order
	// without leaking internal join qualifier columns (l.k, r.k).
	singleStarFast := len(sel.Targets) == 1 && sel.Targets[0].Star
	if singleStarFast {
		item := sel.Targets[0]
		if item.StarSpec != nil && len(item.StarSpec.Table) > 0 {
			qual := joinIdentParts(item.StarSpec.Table)
			if rel, ok := scope.lookupAlias(qual); ok && !rel.open && len(scope.rels) > 1 {
				singleStarFast = false
			}
		} else if binder.postSchema == nil && len(scope.starCols) > 0 && !node.Schema().Open && len(scope.rels) > 1 {
			singleStarFast = false
		}
	}
	if singleStarFast {
		item := sel.Targets[0]
		if sel.Distinct && len(sel.DistinctOn) == 0 {
			if node.Schema().Open {
				return nil, semanticErr(sel, "SELECT DISTINCT * is not supported on open-schema tables; list columns explicitly")
			}
			cols := node.Schema().Columns
			groups := make([]ir.NamedExpr, len(cols))
			for i, col := range cols {
				groups[i] = ir.NamedExpr{Name: col.Name, Expr: &ir.FieldRef{Name: col.Name, T: col.Type}}
			}
			node = &ir.Aggregate{Input: node, Groups: groups, DropNullGroups: false}
			if outer != nil {
				return c.applyOuterModifiers(node, outer, binder)
			}
			return node, nil
		}
		var err error
		node, err = c.applyStarSpec(node, item, scope, binder)
		if err != nil {
			return nil, err
		}
		if len(sel.DistinctOn) > 0 {
			node, err = c.applyDistinctOn(node, sel.DistinctOn, outer, binder)
			if err != nil {
				return nil, err
			}
			return c.applyLimitOffset(node, outer)
		}
		if outer != nil {
			return c.applyOuterModifiers(node, outer, binder)
		}
		return node, nil
	}

	// Expand targets (including qualified stars t.* on closed schemas or single tables).
	type boundTarget struct {
		name      string
		slot      string
		expr      ir.Expr
		astExpr   ast.Expr
		alias     string
		isDirect  bool
		sourceCol string
	}

	targets := make([]boundTarget, 0, len(sel.Targets))
	var usedNames nameSet
	var excludeCols []string
	var replaceAssigns []ir.Assign
	hasOpenStar := false

	// Work on a shallow copy of binder so lateral SELECT aliases stay scoped
	// to this SELECT block and subsequent ORDER BY / LIMIT BY clauses.
	projBinder := *binder
	isSimpleDistinct := sel.Distinct && len(sel.DistinctOn) == 0
	var slotDisplay map[string]string

	for _, item := range sel.Targets {
		if item.Star {
			if item.StarSpec != nil && len(item.StarSpec.Table) > 0 {
				qual := joinIdentParts(item.StarSpec.Table)
				rel, ok := scope.lookupAlias(qual)
				if !ok {
					return nil, semanticErr(item, "unknown table alias %s in %s.*", ir.QuoteName(qual), qual)
				}
				if rel.open {
					hasOpenStar = true
					if len(item.StarSpec.Exclude) > 0 {
						excludeCols = append(excludeCols, item.StarSpec.Exclude...)
					}
					for _, r := range item.StarSpec.Replace {
						re, err := projBinder.expr(r.Expr)
						if err != nil {
							return nil, err
						}
						replaceAssigns = append(replaceAssigns, ir.Assign{Name: r.Alias, Expr: re})
					}
					continue
				}
				excluded := toSet(item.StarSpec.Exclude)
				replaced := map[string]ast.Expr{}
				for _, r := range item.StarSpec.Replace {
					replaced[r.Alias] = r.Expr
				}
				for _, col := range rel.schema.Columns {
					if excluded[col.Name] {
						continue
					}
					var expr ir.Expr
					if rAst, isRep := replaced[col.Name]; isRep {
						var err error
						expr, err = projBinder.expr(rAst)
						if err != nil {
							return nil, err
						}
					} else {
						expr = qualifiedRef(rel, len(scope.rels) > 1, col.Name, col.Type)
					}
					name := usedNames.unique(col.Name)
					fr, isRef := expr.(*ir.FieldRef)
					isDirect := isRef && fr.Name == name
					slot := name
					if !isDirect {
						slot = c.nextTemp("sel")
					}
					targets = append(targets, boundTarget{
						name:      name,
						slot:      slot,
						expr:      expr,
						isDirect:  isDirect,
						sourceCol: col.Name,
					})
				}
				continue
			}
			// Unqualified * mixed with other expressions.
			s := node.Schema()
			if s.Open {
				hasOpenStar = true
				if item.StarSpec != nil {
					excludeCols = append(excludeCols, item.StarSpec.Exclude...)
					for _, r := range item.StarSpec.Replace {
						re, err := projBinder.expr(r.Expr)
						if err != nil {
							return nil, err
						}
						replaceAssigns = append(replaceAssigns, ir.Assign{Name: r.Alias, Expr: re})
					}
				}
				continue
			}
			var excluded map[string]bool
			replaced := map[string]ast.Expr{}
			if item.StarSpec != nil {
				excluded = toSet(item.StarSpec.Exclude)
				for _, r := range item.StarSpec.Replace {
					replaced[r.Alias] = r.Expr
				}
			}
			if binder.postSchema == nil && len(scope.starCols) > 0 && !s.Open {
				for _, sc := range scope.starCols {
					if excluded[sc.name] {
						continue
					}
					expr := sc.expr
					if rAst, isRep := replaced[sc.name]; isRep {
						var err error
						expr, err = projBinder.expr(rAst)
						if err != nil {
							return nil, err
						}
					}
					name := usedNames.unique(sc.name)
					fr, isRef := expr.(*ir.FieldRef)
					isDirect := isRef && fr.Name == name
					slot := name
					if !isDirect {
						slot = c.nextTemp("sel")
					}
					targets = append(targets, boundTarget{
						name:      name,
						slot:      slot,
						expr:      expr,
						isDirect:  isDirect,
						sourceCol: sc.name,
					})
				}
				continue
			}
			for _, col := range s.Columns {
				if excluded[col.Name] {
					continue
				}
				var expr ir.Expr = &ir.FieldRef{Name: col.Name, T: col.Type}
				if rAst, isRep := replaced[col.Name]; isRep {
					var err error
					expr, err = projBinder.expr(rAst)
					if err != nil {
						return nil, err
					}
				}
				name := usedNames.unique(col.Name)
				fr, isRef := expr.(*ir.FieldRef)
				isDirect := isRef && fr.Name == name
				slot := name
				if !isDirect {
					slot = c.nextTemp("sel")
				}
				targets = append(targets, boundTarget{
					name:      name,
					slot:      slot,
					expr:      expr,
					isDirect:  isDirect,
					sourceCol: col.Name,
				})
			}
			continue
		}

		irExpr, err := projBinder.expr(item.Expr)
		if err != nil {
			return nil, err
		}
		name := item.Alias
		if name == "" {
			displayExpr := rewriteFieldRefs(irExpr, slotDisplay)
			if id, ok := item.Expr.(*ast.IdentRef); ok && len(id.Parts) == 1 && scope.usingCols[id.Parts[0].Name] != nil {
				name = id.Parts[0].Name
			} else if fr, ok := displayExpr.(*ir.FieldRef); ok {
				// Strip join qualifier for default output column name (e.g. a.id -> id).
				name = fr.Name
				if len(scope.rels) > 1 {
					if dot := strings.IndexByte(name, '.'); dot > 0 {
						prefix := name[:dot]
						if _, isAlias := scope.lookupAlias(prefix); isAlias || strings.HasPrefix(prefix, "__rel_") {
							name = name[dot+1:]
						}
					}
				}
			} else {
				name = displayExpr.String()
			}
		}
		name = usedNames.unique(name)
		fr, isRef := irExpr.(*ir.FieldRef)
		isDirect := isRef && fr.Name == name
		slot := name
		if !isDirect {
			slot = c.nextTemp("sel")
		}
		targets = append(targets, boundTarget{
			name:     name,
			slot:     slot,
			expr:     irExpr,
			astExpr:  item.Expr,
			alias:    item.Alias,
			isDirect: isDirect,
		})
		// Register explicit aliases as lateral column aliases so subsequent
		// SELECT targets can build eval-style expression chains.
		if item.Alias != "" {
			if projBinder.lateralAliases == nil {
				projBinder.lateralAliases = make(map[string]ir.Expr, len(sel.Targets))
				projBinder.lateralExprs = make(map[string]ir.Expr, len(sel.Targets))
			}
			projBinder.lateralExprs[item.Alias] = irExpr
			if isSimpleDistinct {
				// SELECT DISTINCT lowers straight to ir.Aggregate without a preceding
				// ir.Compute, so inline the bound expression directly.
				projBinder.lateralAliases[item.Alias] = irExpr
			} else {
				projBinder.lateralAliases[item.Alias] = &ir.FieldRef{Name: slot, T: irExpr.Type()}
				if slot != name {
					if slotDisplay == nil {
						slotDisplay = make(map[string]string, len(sel.Targets))
					}
					slotDisplay[slot] = item.Alias
				}
			}
		}
	}

	// Open star mixed with extra expressions: Compute extra expressions & drop exclusions.
	if hasOpenStar {
		var openSortKeys []ir.SortKey
		var openLimitByKeys []ir.Expr
		if outer != nil {
			if outer.OrderAll {
				s := node.Schema()
				if s.Open && len(s.Columns) == 0 {
					return nil, semanticErr(outer, "ORDER BY ALL requires explicit SELECT columns")
				}
				openSortKeys = make([]ir.SortKey, len(s.Columns))
				for i, col := range s.Columns {
					openSortKeys[i] = makeSortKey(&ir.FieldRef{Name: col.Name, T: col.Type}, outer.OrderAllDesc, outer.OrderAllNullsFirst)
				}
			} else if len(outer.OrderBy) > 0 {
				openSortKeys = make([]ir.SortKey, len(outer.OrderBy))
				for i, item := range outer.OrderBy {
					e, err := projBinder.expr(item.Expr)
					if err != nil {
						return nil, err
					}
					openSortKeys[i] = makeSortKey(e, item.Desc, item.NullsFirst)
				}
			}
			if len(outer.LimitBy) > 0 {
				openLimitByKeys = make([]ir.Expr, len(outer.LimitBy))
				for i, lk := range outer.LimitBy {
					e, err := projBinder.expr(lk)
					if err != nil {
						return nil, err
					}
					openLimitByKeys[i] = e
				}
			}
		}

		openOuterReads := map[string]bool{}
		for _, sk := range openSortKeys {
			for _, col := range ir.ColumnsRead(sk.Expr) {
				openOuterReads[col] = true
			}
		}
		for _, lk := range openLimitByKeys {
			for _, col := range ir.ColumnsRead(lk) {
				openOuterReads[col] = true
			}
		}

		rewriteOpen := map[string]string{}
		var conflicting []boundTarget
		for j := range targets {
			if targets[j].isDirect {
				continue
			}
			conflict := openOuterReads[targets[j].name]
			if !conflict {
				for i := j + 1; i < len(targets); i++ {
					if (targets[i].isDirect && targets[i].name == targets[j].name) || slices.Contains(ir.ColumnsRead(targets[i].expr), targets[j].name) {
						conflict = true
						break
					}
				}
			}
			if !conflict {
				rewriteOpen[targets[j].slot] = targets[j].name
			} else {
				conflicting = append(conflicting, targets[j])
			}
		}
		for i := range openSortKeys {
			openSortKeys[i].Expr = rewriteFieldRefs(openSortKeys[i].Expr, rewriteOpen)
		}
		for i := range openLimitByKeys {
			openLimitByKeys[i] = rewriteFieldRefs(openLimitByKeys[i], rewriteOpen)
		}
		var assigns []ir.Assign
		for _, a := range replaceAssigns {
			assigns = append(assigns, ir.Assign{Name: a.Name, Expr: rewriteFieldRefs(a.Expr, rewriteOpen)})
		}
		for _, t := range targets {
			if !t.isDirect {
				outCol := t.slot
				if mapped, ok := rewriteOpen[outCol]; ok {
					outCol = mapped
				}
				assigns = append(assigns, ir.Assign{Name: outCol, Expr: rewriteFieldRefs(t.expr, rewriteOpen)})
			}
		}
		if len(assigns) > 0 {
			node = &ir.Compute{Input: node, Assigns: assigns}
		}
		if len(openSortKeys) > 0 {
			node = &ir.Sort{Input: node, Keys: openSortKeys}
		}
		if len(openLimitByKeys) > 0 {
			var err error
			node, err = c.applyLimitByKeys(node, outer, openSortKeys, openLimitByKeys)
			if err != nil {
				return nil, err
			}
		}
		if outer != nil {
			var err error
			node, err = c.applyLimitOffset(node, outer)
			if err != nil {
				return nil, err
			}
		}
		if len(conflicting) > 0 {
			finalAssigns := make([]ir.Assign, len(conflicting))
			for i, t := range conflicting {
				finalAssigns[i] = ir.Assign{Name: t.name, Expr: &ir.FieldRef{Name: t.slot, T: t.expr.Type()}}
				excludeCols = append(excludeCols, t.slot)
			}
			node = &ir.Compute{Input: node, Assigns: finalAssigns}
		}
		if len(excludeCols) > 0 {
			node = &ir.Project{Input: node, Names: excludeCols, Drop: true}
		}
		return node, nil
	}

	// SELECT DISTINCT a, b FROM t -> Aggregate{Groups: [a, b], DropNullGroups: false}.
	if isSimpleDistinct {
		groups := make([]ir.NamedExpr, len(targets))
		for i, t := range targets {
			groups[i] = ir.NamedExpr{Name: t.name, Expr: t.expr}
		}
		node = &ir.Aggregate{Input: node, Groups: groups, DropNullGroups: false}
		if outer != nil {
			return c.applyOuterModifiers(node, outer, nil)
		}
		return node, nil
	}

	// Build output column names and tentative slot names.
	outNames := make([]string, len(targets))
	outSlots := make([]string, len(targets))
	for i, t := range targets {
		outNames[i] = t.name
		outSlots[i] = t.slot
	}

	// Check if node's schema ALREADY matches targets 1:1 (common for Aggregate).
	alreadyExact := func() bool {
		s := node.Schema()
		if s.Open || len(s.Columns) != len(targets) {
			return false
		}
		for i, t := range targets {
			if !t.isDirect || s.Columns[i].Name != t.name {
				return false
			}
		}
		return true
	}()

	var sortKeys []ir.SortKey
	var err error
	if outer != nil && (outer.OrderAll || len(outer.OrderBy) > 0) {
		sortKeys, err = c.bindOrderBy(outer, outNames, outSlots, &projBinder)
		if err != nil {
			return nil, err
		}
	}

	var dedupKeys []ir.Expr
	if len(sel.DistinctOn) > 0 {
		dedupKeys = make([]ir.Expr, len(sel.DistinctOn))
		for i, dk := range sel.DistinctOn {
			dedupKeys[i], err = projBinder.expr(dk)
			if err != nil {
				return nil, err
			}
		}
	}

	var limitByKeys []ir.Expr
	if outer != nil && len(outer.LimitBy) > 0 {
		limitByKeys = make([]ir.Expr, len(outer.LimitBy))
		for i, lk := range outer.LimitBy {
			limitByKeys[i], err = projBinder.expr(lk)
			if err != nil {
				return nil, err
			}
		}
	}

	// Detect targets whose output name collides with a pre-projection input
	// column read by a later target, ORDER BY, DISTINCT ON, or LIMIT BY.
	// Only conflicting targets keep their temporary slot (renamed back after
	// Project/Limit); non-conflicting targets collapse to their final name so
	// normal queries keep identical IR and columnar sort pushdown.
	outerReads := map[string]bool{}
	for _, sk := range sortKeys {
		for _, col := range ir.ColumnsRead(sk.Expr) {
			outerReads[col] = true
		}
	}
	for _, dk := range dedupKeys {
		for _, col := range ir.ColumnsRead(dk) {
			outerReads[col] = true
		}
	}
	for _, lk := range limitByKeys {
		for _, col := range ir.ColumnsRead(lk) {
			outerReads[col] = true
		}
	}

	slotToName := map[string]string{}
	var renames []ir.Rename
	for j := range targets {
		if targets[j].isDirect {
			continue
		}
		conflict := outerReads[targets[j].name]
		if !conflict {
			for i := j + 1; i < len(targets); i++ {
				if (targets[i].isDirect && targets[i].name == targets[j].name) || slices.Contains(ir.ColumnsRead(targets[i].expr), targets[j].name) {
					conflict = true
					break
				}
			}
		}
		if conflict {
			renames = append(renames, ir.Rename{From: targets[j].slot, To: targets[j].name})
		} else {
			slotToName[targets[j].slot] = targets[j].name
			targets[j].slot = targets[j].name
			outSlots[j] = targets[j].name
		}
	}

	if len(slotToName) > 0 {
		for i := range targets {
			targets[i].expr = rewriteFieldRefs(targets[i].expr, slotToName)
		}
		for i := range sortKeys {
			sortKeys[i].Expr = rewriteFieldRefs(sortKeys[i].Expr, slotToName)
		}
		for i := range dedupKeys {
			dedupKeys[i] = rewriteFieldRefs(dedupKeys[i], slotToName)
		}
		for i := range limitByKeys {
			limitByKeys[i] = rewriteFieldRefs(limitByKeys[i], slotToName)
		}
	}

	var assigns []ir.Assign
	for _, t := range targets {
		if !t.isDirect {
			assigns = append(assigns, ir.Assign{Name: t.slot, Expr: t.expr})
		}
	}

	// DISTINCT ON (k1, ...) ...
	if len(sel.DistinctOn) > 0 {
		if len(assigns) > 0 {
			node = &ir.Compute{Input: node, Assigns: assigns}
		}
		if len(sortKeys) > 0 {
			node = &ir.Sort{Input: node, Keys: sortKeys}
		}
		node = &ir.Dedup{Input: node, Keys: dedupKeys, Count: 1, Nulls: ir.DedupNullGroups}
		if len(limitByKeys) > 0 {
			node, err = c.applyLimitByKeys(node, outer, sortKeys, limitByKeys)
			if err != nil {
				return nil, err
			}
		}
		if !alreadyExact {
			node = &ir.Project{Input: node, Names: outSlots}
		}
		node, err = c.applyLimitOffset(node, outer)
		if err != nil {
			return nil, err
		}
		if len(renames) > 0 {
			node = &ir.RenameColumns{Input: node, Renames: renames}
		}
		return node, nil
	}

	if len(assigns) > 0 {
		node = &ir.Compute{Input: node, Assigns: assigns}
	}

	// Place Sort BEFORE Project so pre-projection ORDER BY keys (like
	// SELECT SearchPhrase FROM hits ORDER BY EventTime LIMIT 10) remain visible;
	// opt.BoundSort and irplan.aboveSort handle Project above Sort/TopN natively.
	if len(sortKeys) > 0 {
		node = &ir.Sort{Input: node, Keys: sortKeys}
	}

	if len(limitByKeys) > 0 {
		node, err = c.applyLimitByKeys(node, outer, sortKeys, limitByKeys)
		if err != nil {
			return nil, err
		}
	}

	if !alreadyExact {
		node = &ir.Project{Input: node, Names: outSlots}
	}

	node, err = c.applyLimitOffset(node, outer)
	if err != nil {
		return nil, err
	}
	if len(renames) > 0 {
		node = &ir.RenameColumns{Input: node, Renames: renames}
	}
	return node, nil
}

func rewriteFieldRefs(e ir.Expr, renames map[string]string) ir.Expr {
	if e == nil || len(renames) == 0 {
		return e
	}
	return ir.RewriteExpr(e, func(cur ir.Expr) ir.Expr {
		if fr, ok := cur.(*ir.FieldRef); ok {
			if to, found := renames[fr.Name]; found {
				return &ir.FieldRef{Name: to, T: fr.T}
			}
		}
		return cur
	})
}

func (c *compiler) applyStarSpec(node ir.Node, item ast.SelectItem, scope *fromScope, binder *exprBinder) (ir.Node, error) {
	if item.StarSpec == nil {
		return node, nil
	}
	sp := item.StarSpec
	if len(sp.Table) > 0 {
		qual := joinIdentParts(sp.Table)
		rel, ok := scope.lookupAlias(qual)
		if !ok {
			return nil, semanticErr(item, "unknown table alias %s in %s.*", ir.QuoteName(qual), qual)
		}
		if !rel.open && len(scope.rels) > 1 {
			excluded := toSet(sp.Exclude)
			var names []string
			for _, col := range rel.schema.Columns {
				if !excluded[col.Name] {
					names = append(names, rel.qualifier+"."+col.Name)
				}
			}
			if len(names) > 0 {
				node = &ir.Project{Input: node, Names: names}
			}
			return node, nil
		}
	}
	if len(sp.Replace) > 0 {
		assigns := make([]ir.Assign, len(sp.Replace))
		for i, r := range sp.Replace {
			e, err := binder.expr(r.Expr)
			if err != nil {
				return nil, err
			}
			assigns[i] = ir.Assign{Name: r.Alias, Expr: e}
		}
		node = &ir.Compute{Input: node, Assigns: assigns}
	}
	if len(sp.Exclude) > 0 {
		node = &ir.Project{Input: node, Names: slices.Clone(sp.Exclude), Drop: true}
	}
	return node, nil
}

func (c *compiler) applyDistinctOn(node ir.Node, keys []ast.Expr, outer *ast.QueryStmt, binder *exprBinder) (ir.Node, error) {
	if outer != nil && (outer.OrderAll || len(outer.OrderBy) > 0) {
		var err error
		node, err = c.applyOrderOnly(node, outer, binder)
		if err != nil {
			return nil, err
		}
	}
	irKeys := make([]ir.Expr, len(keys))
	for i, k := range keys {
		e, err := binder.expr(k)
		if err != nil {
			return nil, err
		}
		irKeys[i] = e
	}
	return &ir.Dedup{Input: node, Keys: irKeys, Count: 1, Nulls: ir.DedupNullGroups}, nil
}

func (c *compiler) bindOrderBy(outer *ast.QueryStmt, outNames, outSlots []string, binder *exprBinder) ([]ir.SortKey, error) {
	if outSlots == nil {
		outSlots = outNames
	}
	if outer.OrderAll {
		keys := make([]ir.SortKey, len(outSlots))
		for i, name := range outSlots {
			keys[i] = makeSortKey(&ir.FieldRef{Name: name, T: ir.Any}, outer.OrderAllDesc, outer.OrderAllNullsFirst)
		}
		return keys, nil
	}
	if len(outer.OrderBy) == 0 {
		return nil, nil
	}

	outColIdx := make(map[string]int, len(outNames))
	for i, n := range outNames {
		if _, exists := outColIdx[n]; !exists {
			outColIdx[n] = i
		}
	}

	keys := make([]ir.SortKey, len(outer.OrderBy))
	for i, item := range outer.OrderBy {
		// 1. Positional integer 1..len(outNames).
		if il, ok := item.Expr.(*ast.IntLit); ok && !il.Overflow && il.Value >= 1 && int(il.Value) <= len(outSlots) {
			name := outSlots[il.Value-1]
			keys[i] = makeSortKey(&ir.FieldRef{Name: name, T: ir.Any}, item.Desc, item.NullsFirst)
			continue
		}
		// 2. Single unquoted identifier matching an output column alias.
		if id, ok := item.Expr.(*ast.IdentRef); ok && len(id.Parts) == 1 && !id.Parts[0].Quoted {
			if idx, found := outColIdx[id.Parts[0].Name]; found {
				keys[i] = makeSortKey(&ir.FieldRef{Name: outSlots[idx], T: ir.Any}, item.Desc, item.NullsFirst)
				continue
			}
		}
		// 3. General expression in binder scope.
		var e ir.Expr
		var err error
		if binder != nil {
			e, err = binder.expr(item.Expr)
		} else {
			e, err = (&exprBinder{c: c}).expr(item.Expr)
		}
		if err != nil {
			return nil, err
		}
		keys[i] = makeSortKey(e, item.Desc, item.NullsFirst)
	}
	return keys, nil
}

func (c *compiler) applyOrderOnly(node ir.Node, outer *ast.QueryStmt, binder *exprBinder) (ir.Node, error) {
	s := node.Schema()
	if outer.OrderAll {
		if s.Open && len(s.Columns) == 0 {
			return nil, semanticErr(outer, "ORDER BY ALL requires explicit SELECT columns")
		}
		keys := make([]ir.SortKey, len(s.Columns))
		for i, col := range s.Columns {
			keys[i] = makeSortKey(&ir.FieldRef{Name: col.Name, T: col.Type}, outer.OrderAllDesc, outer.OrderAllNullsFirst)
		}
		if len(keys) > 0 {
			return &ir.Sort{Input: node, Keys: keys}, nil
		}
		return node, nil
	}
	if len(outer.OrderBy) == 0 {
		return node, nil
	}
	b := binder
	if b == nil {
		sc := s
		b = &exprBinder{c: c, postSchema: &sc}
	}
	keys := make([]ir.SortKey, len(outer.OrderBy))
	for i, item := range outer.OrderBy {
		if il, ok := item.Expr.(*ast.IntLit); ok && !il.Overflow && !s.Open && il.Value >= 1 && int(il.Value) <= len(s.Columns) {
			col := s.Columns[il.Value-1]
			keys[i] = makeSortKey(&ir.FieldRef{Name: col.Name, T: col.Type}, item.Desc, item.NullsFirst)
			continue
		}
		e, err := b.expr(item.Expr)
		if err != nil {
			return nil, err
		}
		keys[i] = makeSortKey(e, item.Desc, item.NullsFirst)
	}
	return &ir.Sort{Input: node, Keys: keys}, nil
}

func (c *compiler) applyOuterModifiers(node ir.Node, outer *ast.QueryStmt, binder *exprBinder) (ir.Node, error) {
	if outer == nil {
		return node, nil
	}
	var err error
	var sortKeys []ir.SortKey
	if outer.OrderAll || len(outer.OrderBy) > 0 {
		node, err = c.applyOrderOnly(node, outer, binder)
		if err != nil {
			return nil, err
		}
		if s, ok := node.(*ir.Sort); ok {
			sortKeys = s.Keys
		}
	}
	if len(outer.LimitBy) > 0 {
		b := binder
		if b == nil {
			sc := node.Schema()
			b = &exprBinder{c: c, postSchema: &sc}
		}
		node, err = c.applyLimitBy(node, outer, sortKeys, b)
		if err != nil {
			return nil, err
		}
	}
	return c.applyLimitOffset(node, outer)
}

// applyLimitBy lowers ClickHouse's LIMIT n [OFFSET m] BY expr, ... clause.
// When offset == 0 it emits ir.Dedup{Count: n, Nulls: ir.DedupNullGroups} so
// the columnar executor handles top-N per group natively. When offset > 0 it
// filters on row_number() over the BY partition.
func (c *compiler) applyLimitBy(node ir.Node, outer *ast.QueryStmt, sortKeys []ir.SortKey, binder *exprBinder) (ir.Node, error) {
	keys := make([]ir.Expr, len(outer.LimitBy))
	for i, k := range outer.LimitBy {
		e, err := binder.expr(k)
		if err != nil {
			return nil, err
		}
		keys[i] = e
	}
	return c.applyLimitByKeys(node, outer, sortKeys, keys)
}

func (c *compiler) applyLimitByKeys(node ir.Node, outer *ast.QueryStmt, sortKeys []ir.SortKey, keys []ir.Expr) (ir.Node, error) {
	cb := &exprBinder{c: c}
	count, err := cb.constIntExpr(outer.LimitByCount)
	if err != nil || count < 0 {
		return nil, semanticErr(outer.LimitByCount, "LIMIT BY count must be a non-negative constant integer")
	}
	var offset int64
	if outer.LimitByOffset != nil {
		offset, err = cb.constIntExpr(outer.LimitByOffset)
		if err != nil || offset < 0 {
			return nil, semanticErr(outer.LimitByOffset, "LIMIT BY OFFSET must be a non-negative constant integer")
		}
	}
	if count == 0 {
		return &ir.Limit{Input: node, Count: 0}, nil
	}

	if offset == 0 {
		return &ir.Dedup{
			Input: node,
			Keys:  keys,
			Count: count,
			Nulls: ir.DedupNullGroups,
		}, nil
	}

	partBy := make([]ir.NamedExpr, len(keys))
	for i, k := range keys {
		name := k.String()
		if fr, ok := k.(*ir.FieldRef); ok {
			name = fr.Name
		}
		partBy[i] = ir.NamedExpr{Name: name, Expr: k}
	}
	rnCol := c.nextTemp("limitby_rn")
	rnCall := &ir.AggCall{Func: ir.MustFunc("row_number"), T: ir.Int}
	win := &ir.Window{
		Input:       node,
		PartitionBy: partBy,
		OrderBy:     sortKeys,
		Funcs:       []ir.NamedAgg{{Name: rnCol, Agg: rnCall}},
		Frame: ir.Frame{
			Kind:  ir.FrameBounds,
			Unit:  ir.FrameUnitRows,
			Start: ir.FrameBound{Kind: ir.BoundUnboundedPreceding},
			End:   ir.FrameBound{Kind: ir.BoundCurrentRow},
		},
	}
	rnRef := &ir.FieldRef{Name: rnCol, T: ir.Int}
	cond := &ir.Binary{
		Op: ir.OpAnd,
		L:  &ir.Binary{Op: ir.OpGt, L: rnRef, R: ir.IntLit(offset), T: ir.Bool},
		R:  &ir.Binary{Op: ir.OpLe, L: rnRef, R: ir.IntLit(offset + count), T: ir.Bool},
		T:  ir.Bool,
	}
	filt := &ir.Filter{Input: win, Cond: cond}
	return &ir.Project{Input: filt, Names: []string{rnCol}, Drop: true}, nil
}

func (c *compiler) applyLimitOffset(node ir.Node, outer *ast.QueryStmt) (ir.Node, error) {
	if outer == nil || (outer.Limit == nil && outer.Offset == nil) {
		return node, nil
	}
	b := &exprBinder{c: c}
	count := int64(-1)
	if outer.Limit != nil {
		v, err := b.constIntExpr(outer.Limit)
		if err != nil || v < 0 {
			return nil, semanticErr(outer.Limit, "LIMIT must be a non-negative constant integer")
		}
		count = v
	}
	var offset int64
	if outer.Offset != nil {
		v, err := b.constIntExpr(outer.Offset)
		if err != nil || v < 0 {
			return nil, semanticErr(outer.Offset, "OFFSET must be a non-negative constant integer")
		}
		offset = v
	}
	return &ir.Limit{Input: node, Count: count, Offset: offset}, nil
}

func makeSortKey(e ir.Expr, desc bool, nullsFirst *bool) ir.SortKey {
	// Default matches LynxDB / PPL / ClickHouse: ASC puts NULLs first when
	// unspecified? Wait: SQL standard (Postgres/DuckDB) defaults ASC -> NULLS LAST,
	// DESC -> NULLS FIRST. Respect explicit NULLS FIRST / NULLS LAST always.
	nf := desc
	if nullsFirst != nil {
		nf = *nullsFirst
	}
	return ir.SortKey{Expr: e, Desc: desc, NullsFirst: nf, Lexical: true}
}

func targetsHaveAgg(items []ast.SelectItem) bool {
	for _, item := range items {
		if !item.Star && exprHasAgg(item.Expr) {
			return true
		}
	}
	return false
}

func orderByHasAgg(items []ast.OrderItem) bool {
	for _, item := range items {
		if exprHasAgg(item.Expr) {
			return true
		}
	}
	return false
}

func targetsHaveWindow(items []ast.SelectItem) bool {
	for _, item := range items {
		if !item.Star && exprHasWindow(item.Expr) {
			return true
		}
	}
	return false
}

func orderByHasWindow(items []ast.OrderItem) bool {
	for _, item := range items {
		if exprHasWindow(item.Expr) {
			return true
		}
	}
	return false
}

func exprHasAgg(e ast.Expr) bool {
	found := false
	walkASTExpr(e, func(x ast.Expr) bool {
		if found {
			return false
		}
		switch v := x.(type) {
		case *ast.LambdaExpr:
			return false
		case *ast.WindowExpr:
			// A window call's outer function is a window op, not a group agg,
			// though its arguments may hold group aggs.
			if ce, ok := v.Call.(*ast.CallExpr); ok {
				for _, a := range ce.Args {
					if exprHasAgg(a) {
						found = true
						return false
					}
				}
			}
			return false
		case *ast.CallExpr:
			if len(v.Qualifier()) == 0 && isAggregateName(v.Name) {
				found = true
				return false
			}
		case *ast.ParamCallExpr:
			found = true
			return false
		}
		return true
	})
	return found
}

func checkNoNestedAgg(e ast.Expr) error {
	var err error
	walkASTExpr(e, func(x ast.Expr) bool {
		if err != nil {
			return false
		}
		switch v := x.(type) {
		case *ast.LambdaExpr:
			if exprHasAgg(v.Body) {
				err = semanticErr(v, "aggregate functions are not allowed inside lambda expressions")
			}
			return false
		case *ast.WindowExpr:
			return false
		case *ast.CallExpr:
			if len(v.Qualifier()) == 0 && isAggregateName(v.Name) {
				for _, a := range v.Args {
					if exprHasAgg(a) {
						err = semanticErr(v, "nested aggregate functions are not allowed")
						return false
					}
				}
				return false
			}
		case *ast.ParamCallExpr:
			for _, a := range v.Args {
				if exprHasAgg(a) {
					err = semanticErr(v, "nested aggregate functions are not allowed")
					return false
				}
			}
			return false
		}
		return true
	})
	return err
}

func exprHasWindow(e ast.Expr) bool {
	found := false
	walkASTExpr(e, func(x ast.Expr) bool {
		if _, ok := x.(*ast.WindowExpr); ok {
			found = true
			return false
		}
		return !found
	})
	return found
}

// nameSet deduplicates output column names with an inline small-slice fast
// path to avoid map allocation for queries with <= 12 targets.
type nameSet struct {
	small [12]string
	n     int
	large map[string]bool
}

func (s *nameSet) unique(base string) string {
	if s.large == nil {
		for i := 0; i < s.n; i++ {
			if s.small[i] == base {
				s.promote()
				return uniqueName(base, s.large)
			}
		}
		if s.n < len(s.small) {
			s.small[s.n] = base
			s.n++
			return base
		}
		s.promote()
	}
	return uniqueName(base, s.large)
}

func (s *nameSet) promote() {
	s.large = make(map[string]bool, s.n*2+4)
	for i := 0; i < s.n; i++ {
		s.large[s.small[i]] = true
	}
}

func uniqueName(base string, used map[string]bool) string {
	if !used[base] {
		used[base] = true
		return base
	}
	for i := 2; ; i++ {
		cand := base + "_" + strconv.Itoa(i)
		if !used[cand] {
			used[cand] = true
			return cand
		}
	}
}

func toSet(names []string) map[string]bool {
	if len(names) == 0 {
		return nil
	}
	m := make(map[string]bool, len(names))
	for _, n := range names {
		m[n] = true
	}
	return m
}
