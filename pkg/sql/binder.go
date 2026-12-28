package sql

import (
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/sql/ast"
)

// TimestampAlias matches OpenSearch/PPL's @timestamp convention.
const TimestampAlias = "@timestamp"

// relBinding represents one table, CTE, or derived table visible in a FROM scope.
type relBinding struct {
	// alias is the active qualifier name (explicit alias or implicit table name).
	alias string
	// qualifier is the prefix emitted on FieldRefs when this relation is part
	// of a multi-table join (matches ir.Join LeftQualifier / RightQualifier).
	qualifier string
	schema    ir.Schema
	open      bool
}

type starCol struct {
	name string
	expr ir.Expr
}

// fromScope tracks all relations visible in a SELECT block's FROM clause.
// Single-table queries (the common case) store the sole relation inline in
// relsBuf without allocating an aliases map.
type fromScope struct {
	// All implicit score references in this SELECT share the same search.
	where        ir.Expr
	score        *ir.BM25
	bindingWhere bool
	rels         []*relBinding
	relsBuf      [1]*relBinding
	aliases      map[string]*relBinding
	// unnestCols maps qualified "alias.col" (and bare "col") produced by
	// FROM ..., UNNEST(expr) AS alias(col) to the underlying unnested column.
	unnestCols map[string]ir.Column
	// usingCols maps unqualified column names merged by JOIN ... USING / NATURAL JOIN
	// to their coalesced post-join expression.
	usingCols map[string]ir.Expr
	// starCols holds the ordered SQL wildcard expansion for closed-schema
	// relations and joins (coalesced USING keys first, then remaining left/right
	// columns without leaking internal join qualifiers).
	starCols []starCol
	outer    *fromScope
}

func newFromScope(outer *fromScope) *fromScope {
	return &fromScope{outer: outer}
}

func (s *fromScope) addRel(r *relBinding) {
	if len(s.rels) == 0 {
		s.relsBuf[0] = r
		s.rels = s.relsBuf[:1]
		return
	}
	if s.aliases == nil {
		s.aliases = make(map[string]*relBinding, 4)
		if first := s.rels[0]; first.alias != "" {
			s.aliases[first.alias] = first
		}
	}
	s.rels = append(s.rels, r)
	if r.alias != "" {
		s.aliases[r.alias] = r
	}
}

func (s *fromScope) lookupAlias(name string) (*relBinding, bool) {
	if s == nil {
		return nil, false
	}
	if s.aliases != nil {
		r, ok := s.aliases[name]
		return r, ok
	}
	if len(s.rels) == 1 && s.rels[0].alias == name {
		return s.rels[0], true
	}
	return nil, false
}

func (s *fromScope) clone() *fromScope {
	cp := &fromScope{outer: s.outer, where: s.where, score: s.score}
	for _, r := range s.rels {
		cp.addRel(r)
	}
	if len(s.unnestCols) > 0 {
		cp.unnestCols = make(map[string]ir.Column, len(s.unnestCols))
		for k, v := range s.unnestCols {
			cp.unnestCols[k] = v
		}
	}
	if len(s.usingCols) > 0 {
		cp.usingCols = make(map[string]ir.Expr, len(s.usingCols))
		for k, v := range s.usingCols {
			cp.usingCols[k] = v
		}
	}
	if len(s.starCols) > 0 {
		cp.starCols = slices.Clone(s.starCols)
	}
	return cp
}

func (s *fromScope) initClosedStarCols(schema ir.Schema) {
	if schema.Open {
		return
	}
	s.starCols = make([]starCol, len(schema.Columns))
	for i, col := range schema.Columns {
		s.starCols[i] = starCol{
			name: col.Name,
			expr: &ir.FieldRef{Name: col.Name, T: col.Type},
		}
	}
}

// hasColumn reports whether name is visible unqualified in s.
func (s *fromScope) hasColumn(name string) bool {
	if s == nil {
		return false
	}
	if _, ok := s.usingCols[name]; ok {
		return true
	}
	if _, ok := s.unnestCols[name]; ok {
		return true
	}
	for _, rel := range s.rels {
		if rel.open {
			return true
		}
		if _, ok := rel.schema.Resolve(name); ok {
			return true
		}
	}
	return false
}

func (s *fromScope) addUnnestCol(alias, col string, typ ir.Type) {
	if s.unnestCols == nil {
		s.unnestCols = make(map[string]ir.Column, 2)
	}
	c := ir.Column{Name: col, Type: typ}
	s.unnestCols[col] = c
	if alias != "" && alias != col {
		s.unnestCols[alias+"."+col] = c
	}
}

// exprBinder lowers SQL AST expressions into canonical ir.Expr nodes against a
// lexical scope, optional post-aggregate/post-window substitution maps, and
// SELECT alias definitions.
type exprBinder struct {
	c     *compiler
	scope *fromScope
	// postSchema, when non-nil, is the closed or open schema produced after
	// Aggregate or Window operators; references resolve against it first.
	postSchema *ir.Schema
	// aggSubs replaces bound aggregate AST expressions (and structural matches)
	// with their output FieldRefs from the Aggregate operator.
	aggSubs      map[ast.Expr]ir.Expr
	aggByCanon   map[string]ir.Expr
	groupByCanon map[string]*ir.FieldRef
	// winSubs replaces bound WindowExpr AST nodes with their output FieldRefs.
	winSubs map[ast.Expr]*ir.FieldRef
	// selectAliases maps SELECT target aliases to their AST expressions (for
	// GROUP BY / HAVING / ORDER BY / QUALIFY alias resolution).
	selectAliases map[string]ast.Expr
	// lateralAliases maps prior SELECT target aliases to their bound IR
	// expressions/references so later targets can chain eval-style calculations.
	lateralAliases map[string]ir.Expr
	// lateralExprs stores the original bound IR expression of prior SELECT
	// targets (used to fold grok/regexp_extract_groups field accesses).
	lateralExprs map[string]ir.Expr
	// aliasStack guards against recursive SELECT alias expansion (e.g. SELECT a + 1 AS a GROUP BY a).
	aliasStack map[string]bool
	// lambdaParams holds bound parameters of enclosing higher-order array
	// function lambdas from outermost to innermost.
	lambdaParams []*ir.LambdaParam
	// outerOnly restricts resolution to outer columns only (used when extracting
	// correlated EXISTS equalities).
	outerOnly bool
}

func (b *exprBinder) expr(e ast.Expr) (ir.Expr, error) {
	if e == nil {
		return nil, nil
	}
	if b.winSubs != nil {
		if ref, ok := b.winSubs[e]; ok {
			return ref, nil
		}
	}
	if b.aggSubs != nil {
		if rep, ok := b.aggSubs[e]; ok {
			return rep, nil
		}
	}

	// Post-aggregate mode: check if an expression structurally matches a
	// GROUP BY expression (e.g. DATE_TRUNC('minute', EventTime) or ClientIP - 1).
	if len(b.groupByCanon) > 0 && !isLiteralAST(e) {
		if _, isIdent := e.(*ast.IdentRef); !isIdent {
			if raw, err := b.bindInFromScope(e); err == nil {
				if ref, ok := b.groupByCanon[raw.String()]; ok {
					return ref, nil
				}
			}
		}
	}

	switch n := e.(type) {
	case *ast.IntLit:
		if n.Overflow {
			return nil, typeErr(n, "integer literal %s overflows int64", n.Raw)
		}
		return ir.IntLit(n.Value), nil
	case *ast.FloatLit:
		return ir.FloatLit(n.Value), nil
	case *ast.StringLit:
		return ir.StringLit(n.Value), nil
	case *ast.BoolLit:
		return ir.BoolLit(n.Value), nil
	case *ast.NullLit:
		return ir.NullLit(), nil
	case *ast.TypedLit:
		return lowerTypedLit(n)
	case *ast.IntervalLit:
		amt, calUnit, err := parseIntervalParts(n)
		if err != nil {
			return nil, err
		}
		d, ok := fixedIntervalDuration(amt, calUnit)
		if !ok {
			return nil, typeErr(n, "interval of %s can only be used with timestamp +/- or date_add", calUnit)
		}
		return ir.DurationLit(d), nil
	case *ast.ArrayLit:
		elems := make([]ir.Expr, len(n.Elems))
		for i, el := range n.Elems {
			v, err := b.expr(el)
			if err != nil {
				return nil, err
			}
			elems[i] = v
		}
		return b.checkedCall(n, "array", elems)
	case *ast.ParamExpr:
		return nil, unsupportedFeature(n, "query bind parameter %s is not supported", n.Raw)
	case *ast.StarExpr:
		return nil, semanticErr(n, "'*' is only valid in SELECT lists and COUNT(*)")
	case *ast.IdentRef:
		return b.resolveIdent(n)
	case *ast.UnaryExpr:
		return b.lowerUnary(n)
	case *ast.BinaryExpr:
		return b.lowerBinary(n)
	case *ast.BetweenExpr:
		return b.lowerBetween(n)
	case *ast.InExpr:
		return b.lowerIn(n)
	case *ast.LikeExpr:
		return b.lowerLike(n)
	case *ast.IsNullExpr:
		return b.lowerIsNull(n)
	case *ast.IsBoolExpr:
		return b.lowerIsBool(n)
	case *ast.SubscriptExpr:
		return b.lowerSubscript(n)
	case *ast.TupleExpr:
		return nil, semanticErr(n, "row tuple is only valid on the left-hand side of IN")
	case *ast.CaseExpr:
		return b.lowerCase(n)
	case *ast.CastExpr:
		return b.lowerCast(n)
	case *ast.JSONAccessExpr:
		return b.lowerJSONAccess(n)
	case *ast.ExtractExpr:
		arg, err := b.expr(n.Expr)
		if err != nil {
			return nil, err
		}
		return b.checkedCall(n, "extract", []ir.Expr{ir.StringLit(strings.ToLower(n.Field)), arg})
	case *ast.CallExpr:
		// Post-aggregate structural match for repeated aggregate calls (e.g. ORDER BY COUNT(*) DESC).
		if b.aggByCanon != nil && isAggregateName(n.Name) && len(n.Qualifier()) == 0 {
			fb := b.fromScopeBinder()
			if call, err := fb.lowerAggCall(n); err == nil {
				if rep, ok := b.aggByCanon[call.String()]; ok {
					return rep, nil
				}
			}
		}
		return b.lowerScalarCall(n)
	case *ast.ParamCallExpr:
		if b.aggByCanon != nil {
			fb := b.fromScopeBinder()
			if call, err := fb.lowerParamAggCall(n); err == nil {
				if rep, ok := b.aggByCanon[call.String()]; ok {
					return rep, nil
				}
			}
		}
		return nil, semanticErr(n, "parametric aggregate %s is not allowed in this context", n.Name)
	case *ast.WindowExpr:
		return nil, semanticErr(n, "window function is not allowed in this context")
	case *ast.MatchExpr:
		return b.lowerMatch(n)
	case *ast.BM25Expr:
		return b.lowerBM25(n)
	case *ast.ScoreExpr:
		return b.lowerScore(n)
	case *ast.ExistsExpr:
		return b.lowerExists(n)
	case *ast.SubqueryExpr:
		return b.lowerScalarSubquery(n)
	case *ast.LambdaExpr:
		return nil, semanticErr(n, "lambda expressions are only supported in higher-order array functions")
	default:
		return nil, unsupportedFeature(e, "unsupported SQL expression %T", e)
	}
}

func (b *exprBinder) fromScopeBinder() *exprBinder {
	return &exprBinder{
		c:            b.c,
		scope:        b.scope,
		lambdaParams: b.lambdaParams,
	}
}

func (b *exprBinder) lookupLambdaParam(name string) *ir.LambdaParam {
	for i := len(b.lambdaParams) - 1; i >= 0; i-- {
		if b.lambdaParams[i].Name == name {
			return b.lambdaParams[i]
		}
	}
	return nil
}

func (b *exprBinder) bindInFromScope(e ast.Expr) (ir.Expr, error) {
	return b.fromScopeBinder().expr(e)
}

func isLiteralAST(e ast.Expr) bool {
	switch e.(type) {
	case *ast.IntLit, *ast.FloatLit, *ast.StringLit, *ast.BoolLit, *ast.NullLit:
		return true
	}
	return false
}

// resolveIdent implements the deterministic 4-stage schema-on-read dot-path
// disambiguation algorithm for SQL IdentRef nodes:
//  1. Single quoted segment ("a.b.c" / `a.b.c`) -> literal column name, never split.
//  2. Active FROM alias match (s_0 in scope.aliases) -> strip for single table,
//     qualify as "a.rest" for multi-table JOIN.
//  3. Closed-schema lookup (CTEs, derived tables, post-Aggregate scopes) ->
//     exact match then longest object-typed prefix; ambiguity error if >=2 match.
//  4. Open-schema nested JSON path -> single open table emits "s_0...s_k" (Any);
//     >=2 open tables fails with ErrSemantic requiring a table alias.
func (b *exprBinder) resolveIdent(n *ast.IdentRef) (ir.Expr, error) {
	parts := n.Parts
	if len(parts) == 0 {
		return nil, semanticErr(n, "empty identifier")
	}

	// Stage 1: Single quoted segment is always one literal column name.
	if len(parts) == 1 && parts[0].Quoted {
		return b.resolveUnqualifiedName(n, canonicalField(parts[0].Name), false)
	}

	// Single unquoted segment: check post-schema, SELECT aliases, closed schemas, open schema.
	if len(parts) == 1 {
		return b.resolveUnqualifiedName(n, canonicalField(parts[0].Name), true)
	}

	// Multi-segment identifier s_0.s_1...s_k (k >= 1).
	if !parts[0].Quoted {
		if lp := b.lookupLambdaParam(parts[0].Name); lp != nil {
			return b.checkedCall(n, "json_extract", []ir.Expr{lp, ir.StringLit(formatMemberJSONPath(parts[1:]))})
		}
	}
	s0 := parts[0].Name
	rest := canonicalField(joinIdentParts(parts[1:]))
	full := canonicalField(joinIdentParts(parts))

	// Check UNNEST alias.col mappings (e.g. FROM logs, UNNEST(tags) AS t(tag) -> t.tag).
	if b.scope != nil && b.scope.unnestCols != nil {
		if uc, ok := b.scope.unnestCols[full]; ok {
			return &ir.FieldRef{Name: uc.Name, T: uc.Type}, nil
		}
	}

	// Check post-aggregate/window schema first if present and exact/prefix matches.
	if b.postSchema != nil {
		// In post-aggregate scope, still allow single-table alias stripping if the
		// base alias is referenced on a grouped column (e.g. SELECT t.a FROM t GROUP BY t.a ORDER BY t.a).
		if b.scope != nil && len(b.scope.rels) == 1 {
			if _, isAlias := b.scope.lookupAlias(s0); isAlias {
				if t, ok := b.postSchema.Resolve(rest); ok {
					return &ir.FieldRef{Name: rest, T: t}, nil
				}
				if ref, ok := b.groupByCanon[rest]; ok {
					return ref, nil
				}
			}
		}
		if t, ok := b.postSchema.Resolve(full); ok {
			return &ir.FieldRef{Name: full, T: t}, nil
		}
		if ref, ok := b.groupByCanon[full]; ok {
			return ref, nil
		}
		if !b.postSchema.Open {
			return nil, semanticErr(n, "column %s must appear in the GROUP BY clause or be used in an aggregate function", ir.QuoteName(full))
		}
	}

	if b.scope == nil || len(b.scope.rels) == 0 {
		return nil, semanticErr(n, "unknown column %s", ir.QuoteName(full))
	}

	// Stage 2: Active FROM alias match (s_0 in scope.aliases).
	if len(parts) >= 3 && strings.EqualFold(s0, "system") {
		s1 := strings.ToLower(parts[1].Name)
		if rel, ok := b.scope.lookupAlias(s1); ok {
			subRest := canonicalField(joinIdentParts(parts[2:]))
			t, found := rel.schema.Resolve(subRest)
			if !found {
				return nil, semanticErr(n, "column %s not found in %s", ir.QuoteName(subRest), ir.QuoteName("system."+s1))
			}
			if len(b.scope.rels) == 1 && rel.qualifier == "" {
				return &ir.FieldRef{Name: subRest, T: t}, nil
			}
			qual := rel.qualifier
			if qual == "" {
				qual = s1
			}
			return &ir.FieldRef{Name: qual + "." + subRest, T: t}, nil
		}
	}
	if rel, ok := b.scope.lookupAlias(s0); ok {
		t, found := rel.schema.Resolve(rest)
		if !found {
			return nil, semanticErr(n, "column %s not found in %s", ir.QuoteName(rest), ir.QuoteName(s0))
		}
		if len(b.scope.rels) == 1 && rel.qualifier == "" {
			// Single table in FROM: strip alias prefix -> FieldRef{Name: rest}.
			return &ir.FieldRef{Name: rest, T: t}, nil
		}
		// Multi-table JOIN: emit qualified FieldRef matching ir.Join LeftQualifier/RightQualifier.
		qual := rel.qualifier
		if qual == "" {
			qual = s0
		}
		return &ir.FieldRef{Name: qual + "." + rest, T: t}, nil
	}

	// Stage 3: Closed-schema lookup across visible relations.
	var closedMatches []*relBinding
	var closedType ir.Type
	for _, rel := range b.scope.rels {
		if rel.open {
			continue
		}
		if t, ok := rel.schema.Resolve(full); ok {
			closedMatches = append(closedMatches, rel)
			closedType = t
		}
	}
	if len(closedMatches) == 1 {
		return qualifiedRef(closedMatches[0], len(b.scope.rels) > 1, full, closedType), nil
	}
	if len(closedMatches) > 1 {
		return nil, ambiguousClosedErr(n, full, closedMatches)
	}

	// Stage 4: Open-schema nested JSON path.
	if b.outerOnly {
		return nil, semanticErr(n, "unknown column %s", ir.QuoteName(full))
	}
	var openRels []*relBinding
	for _, rel := range b.scope.rels {
		if rel.open {
			openRels = append(openRels, rel)
		}
	}
	if len(openRels) == 1 {
		return qualifiedRef(openRels[0], len(b.scope.rels) > 1, full, ir.Any), nil
	}
	if len(openRels) > 1 {
		return nil, ambiguousOpenErr(n, full, openRels)
	}
	return nil, semanticErr(n, "unknown column %s", ir.QuoteName(full))
}

func (b *exprBinder) resolveUnqualifiedName(n *ast.IdentRef, name string, allowAlias bool) (ir.Expr, error) {
	// Bound lambda parameters shadow lateral aliases, SELECT aliases, and columns.
	if allowAlias {
		if lp := b.lookupLambdaParam(name); lp != nil {
			return lp, nil
		}
	}

	// Check lateral column aliases defined by earlier targets in the same SELECT list.
	if allowAlias && b.lateralAliases != nil {
		if ref, ok := b.lateralAliases[name]; ok {
			return ref, nil
		}
	}

	// Check post-aggregate / post-window schema first.
	if b.postSchema != nil {
		if c, ok := b.postSchema.Lookup(name); ok {
			return &ir.FieldRef{Name: name, T: c.Type}, nil
		}
		if allowAlias && b.selectAliases != nil && !b.aliasStack[name] {
			if aliasExpr, ok := b.selectAliases[name]; ok {
				return b.expandSelectAlias(name, aliasExpr)
			}
		}
		if t, ok := b.postSchema.Resolve(name); ok {
			return &ir.FieldRef{Name: name, T: t}, nil
		}
		if ref, ok := b.groupByCanon[name]; ok {
			return ref, nil
		}
		if !b.postSchema.Open {
			return nil, semanticErr(n, "column %s must appear in the GROUP BY clause or be used in an aggregate function", ir.QuoteName(name))
		}
	}

	// Check SELECT aliases (for GROUP BY / ORDER BY / HAVING / QUALIFY) before
	// open-schema fallback, avoiding self-referential expansion.
	if allowAlias && b.selectAliases != nil && !b.aliasStack[name] {
		if aliasExpr, ok := b.selectAliases[name]; ok {
			if !identMentionsName(aliasExpr, name) {
				return b.expandSelectAlias(name, aliasExpr)
			}
		}
	}

	// Check UNNEST column bindings from FROM ..., UNNEST(...) AS col.
	if b.scope != nil && b.scope.unnestCols != nil {
		if uc, ok := b.scope.unnestCols[name]; ok {
			return &ir.FieldRef{Name: uc.Name, T: uc.Type}, nil
		}
	}

	// Check merged USING / NATURAL JOIN column bindings.
	if b.scope != nil && b.scope.usingCols != nil {
		if expr, ok := b.scope.usingCols[name]; ok {
			return expr, nil
		}
	}

	if b.scope == nil || len(b.scope.rels) == 0 {
		return nil, semanticErr(n, "unknown column %s", ir.QuoteName(name))
	}

	// Single relation fast path.
	if len(b.scope.rels) == 1 {
		rel := b.scope.rels[0]
		if c, ok := rel.schema.Lookup(name); ok {
			return qualifiedRef(rel, false, name, c.Type), nil
		}
		if b.outerOnly {
			return nil, semanticErr(n, "unknown column %s", ir.QuoteName(name))
		}
		if t, ok := rel.schema.Resolve(name); ok {
			return qualifiedRef(rel, false, name, t), nil
		}
		return nil, semanticErr(n, "unknown column %s", ir.QuoteName(name))
	}

	// Multi-table JOIN: Stage 3 (closed schemas) then Stage 4 (open schemas).
	var closedMatches []*relBinding
	var closedType ir.Type
	var openRels []*relBinding
	for _, rel := range b.scope.rels {
		if rel.open {
			openRels = append(openRels, rel)
			// Known fixed columns on open tables (_time, _raw) also count as ambiguity
			// when multiple open tables are joined without qualification.
			continue
		}
		if t, ok := rel.schema.Resolve(name); ok {
			closedMatches = append(closedMatches, rel)
			closedType = t
		}
	}
	if len(closedMatches) == 1 {
		return qualifiedRef(closedMatches[0], true, name, closedType), nil
	}
	if len(closedMatches) > 1 {
		return nil, ambiguousClosedErr(n, name, closedMatches)
	}
	if b.outerOnly {
		return nil, semanticErr(n, "unknown column %s", ir.QuoteName(name))
	}
	if len(openRels) == 1 {
		t, _ := openRels[0].schema.Resolve(name)
		return qualifiedRef(openRels[0], true, name, t), nil
	}
	if len(openRels) > 1 {
		return nil, ambiguousOpenErr(n, name, openRels)
	}
	return nil, semanticErr(n, "unknown column %s", ir.QuoteName(name))
}

func (b *exprBinder) expandSelectAlias(name string, aliasExpr ast.Expr) (ir.Expr, error) {
	if b.aliasStack == nil {
		b.aliasStack = map[string]bool{}
	}
	b.aliasStack[name] = true
	defer delete(b.aliasStack, name)
	return b.expr(aliasExpr)
}

func qualifiedRef(rel *relBinding, multi bool, name string, t ir.Type) *ir.FieldRef {
	if multi && rel.qualifier != "" {
		return &ir.FieldRef{Name: rel.qualifier + "." + name, T: t}
	}
	return &ir.FieldRef{Name: name, T: t}
}

func ambiguousClosedErr(n spannable, name string, rels []*relBinding) *Error {
	q1, q2 := rels[0].alias, rels[1].alias
	if q1 == "" {
		q1 = "left"
	}
	if q2 == "" {
		q2 = "right"
	}
	return semanticErr(n, "ambiguous column %q; qualify with %q or %q", name, q1+"."+name, q2+"."+name)
}

func ambiguousOpenErr(n spannable, name string, rels []*relBinding) *Error {
	q1, q2 := rels[0].alias, rels[1].alias
	if q1 == "" {
		q1 = "left"
	}
	if q2 == "" {
		q2 = "right"
	}
	return semanticErr(n, "unqualified field %q is ambiguous across open-schema tables %q and %q; qualify with a table alias", name, q1, q2)
}

func canonicalField(name string) string {
	if name == TimestampAlias {
		return ir.TimeColumn
	}
	return name
}

// lowerJSONAccess lowers base -> path and base ->> path.
// When base is a bare FieldRef and all chained path steps are constant simple
// object keys (optionally prefixed with "$.") with no intermediate ->>, fold
// directly to ir.FieldRef{Name: "base.k1.k2", T: ir.Any} so shredded columns
// hit the zero-parse columnar fast path.
func (b *exprBinder) lowerJSONAccess(n *ast.JSONAccessExpr) (ir.Expr, error) {
	if looksLikeStrayLambda(n) {
		return nil, semanticErr(n, "lambda expressions are only supported in higher-order array functions")
	}

	// Fast path: fold grok(_raw, '%{...}')->>'field' or lateral alias g->>'field'
	// directly onto columnar regexp_extract(src, re, groupIdx) without allocating
	// an intermediate object when the field is a named capture group.
	if lit, ok := n.Path.(*ast.StringLit); ok {
		if keys, simple := parseSimpleJSONPath(lit.Value); simple && len(keys) == 1 {
			if folded, ok, err := b.tryFoldGrokAccess(n, keys[0]); err != nil {
				return nil, err
			} else if ok {
				return folded, nil
			}
		}
	}

	if folded, ok, err := b.tryFoldJSONChain(n); err != nil {
		return nil, err
	} else if ok {
		if n.AsText {
			return &ir.Cast{X: folded, To: ir.String}, nil
		}
		return folded, nil
	}

	base, err := b.expr(n.Base)
	if err != nil {
		return nil, err
	}
	pathExpr, err := b.expr(n.Path)
	if err != nil {
		return nil, err
	}
	// Normalize simple key string literals ('status' -> '$.status') for json_extract.
	if s, ok := constString(pathExpr); ok {
		if !strings.HasPrefix(s, "$") {
			pathExpr = ir.StringLit("$." + s)
		}
	} else if lit, ok := pathExpr.(*ir.Literal); ok {
		if idx, isInt := lit.V.(int64); isInt {
			pathExpr = ir.StringLit(fmt.Sprintf("$[%d]", idx))
		}
	}
	call, err := b.checkedCall(n, "json_extract", []ir.Expr{base, pathExpr})
	if err != nil {
		return nil, err
	}
	if n.AsText {
		return &ir.Cast{X: call, To: ir.String}, nil
	}
	return call, nil
}

// tryFoldGrokAccess detects base -> 'field' / base ->> 'field' where base is a
// regexp_extract_groups(src, re) call (directly or via a lateral SELECT alias)
// and rewrites it to regexp_extract(src, re, groupIdx) for columnar execution.
func (b *exprBinder) tryFoldGrokAccess(n *ast.JSONAccessExpr, field string) (ir.Expr, bool, error) {
	var call *ir.Call
	switch base := n.Base.(type) {
	case *ast.IdentRef:
		if len(base.Parts) == 1 && !base.Parts[0].Quoted && b.lateralExprs != nil {
			if orig, ok := b.lateralExprs[base.Parts[0].Name]; ok {
				call, _ = orig.(*ir.Call)
			}
		}
	case *ast.CallExpr:
		lname := strings.ToLower(base.Name)
		if len(base.Qualifier()) == 0 && (lname == "grok" || lname == "grok_extract" || lname == "grok_parse" || lname == "regexp_extract_groups") {
			bound, err := b.lowerScalarCall(base)
			if err != nil {
				return nil, false, err
			}
			call, _ = bound.(*ir.Call)
		}
	}
	if call == nil || call.Func == nil || call.Func.Name != "regexp_extract_groups" || len(call.Args) != 2 {
		return nil, false, nil
	}
	pat, ok := constString(call.Args[1])
	if !ok {
		return nil, false, nil
	}
	re, err := regexp.Compile(pat)
	if err != nil {
		return nil, false, nil
	}
	idx := re.SubexpIndex(field)
	if idx <= 0 {
		return nil, false, nil
	}
	ext, err := b.checkedCall(n, "regexp_extract", []ir.Expr{call.Args[0], call.Args[1], ir.IntLit(int64(idx))})
	if err != nil {
		return nil, false, err
	}
	return ext, true, nil
}

func (b *exprBinder) tryFoldJSONChain(n *ast.JSONAccessExpr) (ir.Expr, bool, error) {
	var segs []string
	cur := n
	for {
		lit, ok := cur.Path.(*ast.StringLit)
		if !ok {
			return nil, false, nil
		}
		keys, ok := parseSimpleJSONPath(lit.Value)
		if !ok {
			return nil, false, nil
		}
		// Prepend keys (walking outer -> inner).
		segs = append(keys, segs...)
		switch inner := cur.Base.(type) {
		case *ast.JSONAccessExpr:
			if inner.AsText {
				return nil, false, nil
			}
			cur = inner
		case *ast.IdentRef:
			if len(inner.Parts) >= 2 && !inner.Parts[0].Quoted {
				if lp := b.lookupLambdaParam(inner.Parts[0].Name); lp != nil {
					allParts := make([]ast.IdentPart, 0, len(inner.Parts)-1+len(segs))
					allParts = append(allParts, inner.Parts[1:]...)
					for _, s := range segs {
						allParts = append(allParts, ast.IdentPart{Name: s})
					}
					call, err := b.checkedCall(n, "json_extract", []ir.Expr{lp, ir.StringLit(formatMemberJSONPath(allParts))})
					return call, err == nil, err
				}
			}
			baseExpr, err := b.resolveIdent(inner)
			if err != nil {
				return nil, false, err
			}
			if lp, isParam := baseExpr.(*ir.LambdaParam); isParam {
				call, err := b.checkedCall(n, "json_extract", []ir.Expr{lp, ir.StringLit("$." + strings.Join(segs, "."))})
				return call, err == nil, err
			}
			fr, ok := baseExpr.(*ir.FieldRef)
			if !ok {
				return nil, false, nil
			}
			// Only fold onto open schemas or object/any-typed columns so
			// closed-schema validation succeeds.
			if b.postSchema != nil && !b.postSchema.Open {
				if _, ok := b.postSchema.Resolve(fr.Name + "." + strings.Join(segs, ".")); !ok {
					return nil, false, nil
				}
			}
			return &ir.FieldRef{Name: fr.Name + "." + strings.Join(segs, "."), T: ir.Any}, true, nil
		default:
			return nil, false, nil
		}
	}
}

func formatMemberJSONPath(parts []ast.IdentPart) string {
	var sb strings.Builder
	sb.Grow(2 + len(parts)*8)
	sb.WriteByte('$')
	for _, p := range parts {
		if isSimpleJSONKey(p.Name) {
			sb.WriteByte('.')
			sb.WriteString(p.Name)
		} else if !strings.ContainsRune(p.Name, '\'') {
			sb.WriteString("['")
			sb.WriteString(p.Name)
			sb.WriteString("']")
		} else {
			sb.WriteString(`["`)
			sb.WriteString(strings.ReplaceAll(p.Name, `"`, ""))
			sb.WriteString(`"]`)
		}
	}
	return sb.String()
}

// looksLikeStrayLambda detects arrow lambda syntax written outside a
// higher-order function argument slot (such as SELECT x -> x + 1 or
// SELECT (x, y) -> x + y) that parsed as JSONAccessExpr at operator precedence.
func looksLikeStrayLambda(n *ast.JSONAccessExpr) bool {
	if n.AsText {
		return false
	}
	if _, isTuple := n.Base.(*ast.TupleExpr); isTuple {
		return true
	}
	id, ok := n.Base.(*ast.IdentRef)
	if !ok || len(id.Parts) != 1 || id.Parts[0].Quoted {
		return false
	}
	param := id.Parts[0].Name
	found := false
	walkFreeIdents(n.Path, func(ref *ast.IdentRef) bool {
		if len(ref.Parts) > 0 && !ref.Parts[0].Quoted && ref.Parts[0].Name == param {
			found = true
			return false
		}
		return true
	})
	return found
}

// parseSimpleJSONPath extracts dot-separated simple keys from a constant path
// such as "$.http.status", "http.status", or "status". Returns false for
// array subscripts, wildcards, recursive descent, or quoted/special characters.
func parseSimpleJSONPath(raw string) ([]string, bool) {
	s := raw
	if strings.HasPrefix(s, "$.") {
		s = s[2:]
	} else if strings.HasPrefix(s, "$") {
		return nil, false
	}
	if s == "" || strings.HasPrefix(s, ".") || strings.HasSuffix(s, ".") || strings.Contains(s, "..") {
		return nil, false
	}
	parts := strings.Split(s, ".")
	for _, p := range parts {
		if !isSimpleJSONKey(p) {
			return nil, false
		}
	}
	return parts, true
}

func isSimpleJSONKey(k string) bool {
	if k == "" {
		return false
	}
	for i := 0; i < len(k); i++ {
		c := k[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-'
		if !ok {
			return false
		}
	}
	return true
}

// isMinInt64Magnitude reports whether e (after unwrapping any UnaryPlus) is an
// overflowing integer literal whose unsigned magnitude is exactly 2^63.
func isMinInt64Magnitude(e ast.Expr) bool {
	for {
		u, ok := e.(*ast.UnaryExpr)
		if !ok || u.Op != ast.UnaryPlus {
			break
		}
		e = u.Expr
	}
	il, ok := e.(*ast.IntLit)
	if !ok || !il.Overflow {
		return false
	}
	s := il.Raw
	base := 10
	if len(s) >= 2 && s[0] == '0' && (s[1] == 'x' || s[1] == 'X') {
		s, base = s[2:], 16
	}
	u, err := strconv.ParseUint(s, base, 64)
	return err == nil && u == 1<<63
}

func (b *exprBinder) lowerUnary(n *ast.UnaryExpr) (ir.Expr, error) {
	if n.Op == ast.UnaryMinus && isMinInt64Magnitude(n.Expr) {
		return ir.IntLit(math.MinInt64), nil
	}
	x, err := b.expr(n.Expr)
	if err != nil {
		return nil, err
	}
	switch n.Op {
	case ast.UnaryPlus:
		return x, nil
	case ast.UnaryMinus:
		// Fold negative integer/float literals directly.
		if lit, ok := x.(*ir.Literal); ok {
			switch v := lit.V.(type) {
			case int64:
				if v != math.MinInt64 {
					return ir.IntLit(-v), nil
				}
			case float64:
				return ir.FloatLit(-v), nil
			}
		}
		t := x.Type()
		if !t.IsDynamic() && !t.IsNumeric() && t.Kind != ir.KindNull && t.Kind != ir.KindDuration {
			return nil, typeErr(n, "cannot negate %s", t)
		}
		return &ir.Unary{Op: ir.OpNeg, X: x, T: t}, nil
	case ast.UnaryNot:
		if err := requireBool(n.Expr, x); err != nil {
			return nil, err
		}
		return &ir.Unary{Op: ir.OpNot, X: x, T: ir.Bool}, nil
	default:
		return nil, unsupportedFeature(n, "unsupported unary operator %v", n.Op)
	}
}

func (b *exprBinder) lowerBinary(n *ast.BinaryExpr) (ir.Expr, error) {
	if n.Op == ast.OpAtAt {
		return b.lowerAtAt(n)
	}

	// Calendar interval arithmetic: ts + INTERVAL '1' MONTH -> date_add(ts, 1, 'month').
	if n.Op == ast.OpAdd || n.Op == ast.OpSub {
		if iv, ok := n.Right.(*ast.IntervalLit); ok {
			amt, calUnit, err := parseIntervalParts(iv)
			if err != nil {
				return nil, err
			}
			if _, isFixed := fixedIntervalDuration(amt, calUnit); !isFixed {
				lhs, err := b.expr(n.Left)
				if err != nil {
					return nil, err
				}
				if n.Op == ast.OpSub {
					amt = -amt
				}
				return b.checkedCall(n, "date_add", []ir.Expr{lhs, ir.IntLit(amt), ir.StringLit(calUnit)})
			}
		}
	}

	l, err := b.expr(n.Left)
	if err != nil {
		return nil, err
	}
	r, err := b.expr(n.Right)
	if err != nil {
		return nil, err
	}

	switch n.Op {
	case ast.OpAnd:
		if err := requireBool(n.Left, l); err != nil {
			return nil, err
		}
		if err := requireBool(n.Right, r); err != nil {
			return nil, err
		}
		return &ir.Binary{Op: ir.OpAnd, L: l, R: r, T: ir.Bool}, nil
	case ast.OpOr:
		if err := requireBool(n.Left, l); err != nil {
			return nil, err
		}
		if err := requireBool(n.Right, r); err != nil {
			return nil, err
		}
		return &ir.Binary{Op: ir.OpOr, L: l, R: r, T: ir.Bool}, nil
	case ast.OpConcat:
		return b.checkedCall(n, "concat", []ir.Expr{l, r})
	case ast.OpNullSafeEq, ast.OpNotDistinctFrom:
		// CASE WHEN is_null(l) THEN is_null(r) WHEN is_null(r) THEN FALSE ELSE l = r END
		lNull, err := b.checkedCall(n, "is_null", []ir.Expr{l})
		if err != nil {
			return nil, err
		}
		rNull, err := b.checkedCall(n, "is_null", []ir.Expr{r})
		if err != nil {
			return nil, err
		}
		return &ir.Case{
			Whens: []ir.When{
				{Cond: lNull, Then: rNull},
				{Cond: rNull, Then: ir.BoolLit(false)},
			},
			Else: &ir.Binary{Op: ir.OpEq, L: l, R: r, T: ir.Bool},
			T:    ir.Bool,
		}, nil
	case ast.OpDistinctFrom:
		// CASE WHEN is_null(l) THEN NOT is_null(r) WHEN is_null(r) THEN TRUE ELSE l != r END
		lNull, err := b.checkedCall(n, "is_null", []ir.Expr{l})
		if err != nil {
			return nil, err
		}
		rNull, err := b.checkedCall(n, "is_null", []ir.Expr{r})
		if err != nil {
			return nil, err
		}
		return &ir.Case{
			Whens: []ir.When{
				{Cond: lNull, Then: &ir.Unary{Op: ir.OpNot, X: rNull, T: ir.Bool}},
				{Cond: rNull, Then: ir.BoolLit(true)},
			},
			Else: &ir.Binary{Op: ir.OpNe, L: l, R: r, T: ir.Bool},
			T:    ir.Bool,
		}, nil
	case ast.OpRegexMatch, ast.OpRegexNotMatch, ast.OpRegexIMatch, ast.OpRegexINotMatch:
		pat, ok := constString(r)
		if !ok {
			return nil, semanticErr(n.Right, "%s requires a constant string pattern", n.Op)
		}
		if n.Op == ast.OpRegexIMatch || n.Op == ast.OpRegexINotMatch {
			pat = "(?i)" + pat
		}
		if _, err := regexp.Compile(pat); err != nil {
			return nil, semanticErr(n.Right, "invalid regular expression: %v", err)
		}
		call, err := b.checkedCall(n, "regexp_match", []ir.Expr{l, ir.StringLit(pat)})
		if err != nil {
			return nil, err
		}
		if n.Op == ast.OpRegexNotMatch || n.Op == ast.OpRegexINotMatch {
			return &ir.Unary{Op: ir.OpNot, X: call, T: ir.Bool}, nil
		}
		return call, nil
	case ast.OpEq, ast.OpNotEq, ast.OpLt, ast.OpLe, ast.OpGt, ast.OpGe:
		op := mapCompareOp(n.Op)
		return &ir.Binary{Op: op, L: l, R: r, T: ir.Bool}, nil
	case ast.OpAdd, ast.OpSub, ast.OpMul, ast.OpDiv, ast.OpMod:
		op := mapArithOp(n.Op)
		t := inferArithType(op, l.Type(), r.Type())
		return &ir.Binary{Op: op, L: l, R: r, T: t}, nil
	default:
		return nil, unsupportedFeature(n, "unsupported binary operator %s", n.Op)
	}
}

func mapCompareOp(op ast.BinaryOp) ir.BinaryOp {
	switch op {
	case ast.OpEq:
		return ir.OpEq
	case ast.OpNotEq:
		return ir.OpNe
	case ast.OpLt:
		return ir.OpLt
	case ast.OpLe:
		return ir.OpLe
	case ast.OpGt:
		return ir.OpGt
	case ast.OpGe:
		return ir.OpGe
	default:
		return 0
	}
}

func mapArithOp(op ast.BinaryOp) ir.BinaryOp {
	switch op {
	case ast.OpAdd:
		return ir.OpAdd
	case ast.OpSub:
		return ir.OpSub
	case ast.OpMul:
		return ir.OpMul
	case ast.OpDiv:
		return ir.OpDiv
	case ast.OpMod:
		return ir.OpMod
	default:
		return 0
	}
}

func inferArithType(op ir.BinaryOp, l, r ir.Type) ir.Type {
	if l.Kind == ir.KindTimestamp && r.Kind == ir.KindTimestamp && op == ir.OpSub {
		return ir.Duration
	}
	if l.Kind == ir.KindTimestamp && r.Kind == ir.KindDuration && (op == ir.OpAdd || op == ir.OpSub) {
		return ir.Timestamp
	}
	if l.Kind == ir.KindDuration && r.Kind == ir.KindTimestamp && op == ir.OpAdd {
		return ir.Timestamp
	}
	if l.Kind == ir.KindInt && r.Kind == ir.KindInt {
		return ir.Int
	}
	if l.IsNumeric() && r.IsNumeric() {
		return ir.Float
	}
	if l.Kind == ir.KindString && r.Kind == ir.KindString && op == ir.OpAdd {
		return ir.String
	}
	return ir.Any
}

func (b *exprBinder) lowerBetween(n *ast.BetweenExpr) (ir.Expr, error) {
	x, err := b.expr(n.Expr)
	if err != nil {
		return nil, err
	}
	lo, err := b.expr(n.Low)
	if err != nil {
		return nil, err
	}
	hi, err := b.expr(n.High)
	if err != nil {
		return nil, err
	}
	fwd := ir.And(
		&ir.Binary{Op: ir.OpGe, L: x, R: lo, T: ir.Bool},
		&ir.Binary{Op: ir.OpLe, L: x, R: hi, T: ir.Bool},
	)
	var out ir.Expr = fwd
	if n.Symmetric {
		rev := ir.And(
			&ir.Binary{Op: ir.OpGe, L: x, R: hi, T: ir.Bool},
			&ir.Binary{Op: ir.OpLe, L: x, R: lo, T: ir.Bool},
		)
		out = &ir.Binary{Op: ir.OpOr, L: fwd, R: rev, T: ir.Bool}
	}
	if n.Not {
		out = &ir.Unary{Op: ir.OpNot, X: out, T: ir.Bool}
	}
	return out, nil
}

func (b *exprBinder) lowerIn(n *ast.InExpr) (ir.Expr, error) {
	if n.Subquery != nil {
		var args []ir.Expr
		if tup, ok := n.Expr.(*ast.TupleExpr); ok {
			args = make([]ir.Expr, len(tup.Elems))
			for i, el := range tup.Elems {
				v, err := b.expr(el)
				if err != nil {
					return nil, err
				}
				args[i] = v
			}
		} else {
			v, err := b.expr(n.Expr)
			if err != nil {
				return nil, err
			}
			args = []ir.Expr{v}
		}
		plan, err := b.c.lowerQuery(n.Subquery)
		if err != nil {
			return nil, err
		}
		s := plan.Schema()
		if !s.Open && len(s.Columns) != len(args) {
			return nil, semanticErr(n, "IN subquery returns %d columns for %d values", len(s.Columns), len(args))
		}
		return &ir.Subquery{Mode: ir.SubqueryIn, Plan: plan, Args: args, Not: n.Not, T: ir.Bool}, nil
	}

	x, err := b.expr(n.Expr)
	if err != nil {
		return nil, err
	}
	if len(n.List) == 0 {
		return ir.BoolLit(n.Not), nil
	}
	list := make([]ir.Expr, len(n.List))
	for i, item := range n.List {
		v, err := b.expr(item)
		if err != nil {
			return nil, err
		}
		list[i] = v
	}
	return &ir.InList{X: x, List: list, Not: n.Not}, nil
}

func (b *exprBinder) lowerLike(n *ast.LikeExpr) (ir.Expr, error) {
	x, err := b.expr(n.Expr)
	if err != nil {
		return nil, err
	}
	pat, err := b.expr(n.Pattern)
	if err != nil {
		return nil, err
	}
	if n.Escape != nil {
		esc, err := b.expr(n.Escape)
		if err != nil {
			return nil, err
		}
		escStr, ok := constString(esc)
		if !ok || len([]rune(escStr)) != 1 {
			return nil, semanticErr(n.Escape, "ESCAPE must be a single-character string literal")
		}
		patStr, ok := constString(pat)
		if !ok {
			return nil, semanticErr(n.Pattern, "LIKE pattern must be a string literal")
		}
		pat = ir.StringLit(rewriteLikeEscape(patStr, []rune(escStr)[0]))
	}
	call, err := b.checkedCall(n, "like", []ir.Expr{x, pat, ir.BoolLit(!n.ILike)})
	if err != nil {
		return nil, err
	}
	if n.Not {
		return &ir.Unary{Op: ir.OpNot, X: call, T: ir.Bool}, nil
	}
	return call, nil
}

func rewriteLikeEscape(pat string, esc rune) string {
	if esc == '\\' {
		return pat
	}
	var b strings.Builder
	b.Grow(len(pat))
	runes := []rune(pat)
	for i := 0; i < len(runes); i++ {
		r := runes[i]
		if r == esc && i+1 < len(runes) {
			i++
			b.WriteByte('\\')
			b.WriteRune(runes[i])
		} else if r == '\\' {
			b.WriteString(`\\`)
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func (b *exprBinder) lowerIsNull(n *ast.IsNullExpr) (ir.Expr, error) {
	x, err := b.expr(n.Expr)
	if err != nil {
		return nil, err
	}
	call, err := b.checkedCall(n, "is_null", []ir.Expr{x})
	if err != nil {
		return nil, err
	}
	if n.Not {
		return &ir.Unary{Op: ir.OpNot, X: call, T: ir.Bool}, nil
	}
	return call, nil
}

func (b *exprBinder) lowerIsBool(n *ast.IsBoolExpr) (ir.Expr, error) {
	x, err := b.expr(n.Expr)
	if err != nil {
		return nil, err
	}
	if err := requireBool(n.Expr, x); err != nil {
		return nil, err
	}
	cond := x
	if !n.Value {
		cond = &ir.Unary{Op: ir.OpNot, X: x, T: ir.Bool}
	}
	thenVal, elseVal := ir.BoolLit(true), ir.BoolLit(false)
	if n.Not {
		thenVal, elseVal = elseVal, thenVal
	}
	return &ir.Case{
		Whens: []ir.When{{Cond: cond, Then: thenVal}},
		Else:  elseVal,
		T:     ir.Bool,
	}, nil
}

func (b *exprBinder) lowerSubscript(n *ast.SubscriptExpr) (ir.Expr, error) {
	base, err := b.expr(n.Base)
	if err != nil {
		return nil, err
	}
	idx, err := b.expr(n.Index)
	if err != nil {
		return nil, err
	}
	t := ir.Any
	if base.Type().Kind == ir.KindArray {
		t = base.Type().ElemType()
	}
	return &ir.Index{X: base, Key: idx, T: t}, nil
}

func (b *exprBinder) lowerCase(n *ast.CaseExpr) (ir.Expr, error) {
	var operand ir.Expr
	if n.Operand != nil {
		var err error
		operand, err = b.expr(n.Operand)
		if err != nil {
			return nil, err
		}
	}
	whens := make([]ir.When, len(n.Whens))
	t := ir.Null
	for i, w := range n.Whens {
		cond, err := b.expr(w.Cond)
		if err != nil {
			return nil, err
		}
		if operand != nil {
			cond = &ir.Binary{Op: ir.OpEq, L: operand, R: cond, T: ir.Bool}
		} else if err := requireBool(w.Cond, cond); err != nil {
			return nil, err
		}
		res, err := b.expr(w.Result)
		if err != nil {
			return nil, err
		}
		t = ir.Unify(t, res.Type())
		whens[i] = ir.When{Cond: cond, Then: res}
	}
	var els ir.Expr
	if n.Else != nil {
		var err error
		els, err = b.expr(n.Else)
		if err != nil {
			return nil, err
		}
		t = ir.Unify(t, els.Type())
	}
	if t.Kind == ir.KindNull {
		t = ir.Any
	}
	return &ir.Case{Whens: whens, Else: els, T: t}, nil
}

func (b *exprBinder) lowerCast(n *ast.CastExpr) (ir.Expr, error) {
	x, err := b.expr(n.Expr)
	if err != nil {
		return nil, err
	}
	upperName := strings.ToUpper(strings.TrimSpace(n.Type.Name))
	if (upperName == "JSON" || upperName == "JSONB") && !n.Type.Array {
		return b.checkedCall(n, "parse_json", []ir.Expr{x})
	}
	to, err := mapSQLType(n.Type)
	if err != nil {
		return nil, err
	}
	return &ir.Cast{X: x, To: to}, nil
}

func (b *exprBinder) lowerExists(n *ast.ExistsExpr) (ir.Expr, error) {
	plan, outerArgs, err := b.c.lowerExistsSubquery(n.Query, b.scope)
	if err != nil {
		return nil, err
	}
	return &ir.Subquery{Mode: ir.SubqueryExists, Plan: plan, Args: outerArgs, Not: n.Not, T: ir.Bool}, nil
}

func (b *exprBinder) lowerScalarSubquery(n *ast.SubqueryExpr) (ir.Expr, error) {
	plan, err := b.c.lowerQuery(n.Query)
	if err != nil {
		return nil, err
	}
	s := plan.Schema()
	if s.Open || len(s.Columns) != 1 {
		return nil, semanticErr(n, "scalar subquery must return exactly one column")
	}
	return &ir.Subquery{Mode: ir.SubqueryScalar, Plan: plan, T: s.Columns[0].Type}, nil
}

func lowerTypedLit(n *ast.TypedLit) (ir.Expr, error) {
	switch strings.ToUpper(n.Type) {
	case "TIMESTAMP", "TIMESTAMPTZ":
		t, err := parseTimestampLit(n.Value)
		if err != nil {
			return nil, typeErr(n, "invalid TIMESTAMP literal %q", n.Value)
		}
		return ir.TimestampLit(t), nil
	case "DATE":
		t, err := time.Parse("2006-01-02", strings.TrimSpace(n.Value))
		if err != nil {
			return nil, typeErr(n, "invalid DATE literal %q", n.Value)
		}
		return ir.TimestampLit(t.UTC()), nil
	case "TIME":
		d, err := parseTimeLit(n.Value)
		if err != nil {
			return nil, typeErr(n, "invalid TIME literal %q", n.Value)
		}
		return ir.DurationLit(d), nil
	case "UUID":
		return ir.StringLit(n.Value), nil
	default:
		return nil, typeErr(n, "unsupported typed literal %s", n.Type)
	}
}

var timestampLayouts = []string{
	time.RFC3339Nano,
	time.RFC3339,
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04:05",
	"2006-01-02T15:04:05",
	"2006-01-02",
}

func parseTimestampLit(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	for _, layout := range timestampLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("cannot parse timestamp %q", s)
}

func parseTimeLit(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	t, err := time.Parse("15:04:05.999999999", s)
	if err != nil {
		t, err = time.Parse("15:04:05", s)
		if err != nil {
			return 0, err
		}
	}
	return time.Duration(t.Hour())*time.Hour +
		time.Duration(t.Minute())*time.Minute +
		time.Duration(t.Second())*time.Second +
		time.Duration(t.Nanosecond()), nil
}

func (b *exprBinder) constStringExpr(e ast.Expr) (string, error) {
	if s, ok := e.(*ast.StringLit); ok {
		return s.Value, nil
	}
	return "", typeErr(e, "expected a string literal")
}

func (b *exprBinder) constIntExpr(e ast.Expr) (int64, error) {
	switch x := e.(type) {
	case *ast.IntLit:
		if x.Overflow {
			return 0, typeErr(x, "integer literal %s overflows int64", x.Raw)
		}
		return x.Value, nil
	case *ast.UnaryExpr:
		if x.Op == ast.UnaryMinus && isMinInt64Magnitude(x.Expr) {
			return math.MinInt64, nil
		}
		v, err := b.constIntExpr(x.Expr)
		if err != nil {
			return 0, err
		}
		if x.Op == ast.UnaryMinus {
			return -v, nil
		}
		if x.Op == ast.UnaryPlus {
			return v, nil
		}
	case *ast.BinaryExpr:
		l, err := b.constIntExpr(x.Left)
		if err != nil {
			return 0, err
		}
		r, err := b.constIntExpr(x.Right)
		if err != nil {
			return 0, err
		}
		switch x.Op {
		case ast.OpAdd:
			return l + r, nil
		case ast.OpSub:
			return l - r, nil
		case ast.OpMul:
			return l * r, nil
		}
	}
	return 0, typeErr(e, "expected a constant integer")
}

func requireBool(n spannable, e ir.Expr) error {
	switch e.Type().Kind {
	case ir.KindBool, ir.KindAny, ir.KindNull:
		return nil
	default:
		return typeErr(n, "expected a boolean expression, got %s", e.Type())
	}
}

func identMentionsName(e ast.Expr, name string) bool {
	found := false
	walkFreeIdents(e, func(id *ast.IdentRef) bool {
		if len(id.Parts) == 1 && id.Parts[0].Name == name {
			found = true
			return false
		}
		return true
	})
	return found
}

// walkFreeIdents visits every *ast.IdentRef in e (stopping at subqueries) whose
// leading unquoted segment is not bound by an enclosing *ast.LambdaExpr.
func walkFreeIdents(e ast.Expr, visit func(*ast.IdentRef) bool) {
	var stack [4]string
	bound := stack[:0]
	stop := false
	var rec func(ast.Expr)
	rec = func(cur ast.Expr) {
		if cur == nil || stop {
			return
		}
		switch x := cur.(type) {
		case *ast.IdentRef:
			if len(x.Parts) > 0 && !x.Parts[0].Quoted && slices.Contains(bound, x.Parts[0].Name) {
				return
			}
			if !visit(x) {
				stop = true
			}
		case *ast.LambdaExpr:
			mark := len(bound)
			bound = append(bound, x.Params...)
			rec(x.Body)
			bound = bound[:mark]
		default:
			walkASTExpr(cur, func(child ast.Expr) bool {
				if child == cur {
					return true
				}
				rec(child)
				return false
			})
		}
	}
	rec(e)
}

// walkASTExpr visits e and its direct expression descendants (stopping at subqueries).
func walkASTExpr(e ast.Expr, visit func(ast.Expr) bool) {
	if e == nil || !visit(e) {
		return
	}
	switch x := e.(type) {
	case *ast.UnaryExpr:
		walkASTExpr(x.Expr, visit)
	case *ast.BinaryExpr:
		walkASTExpr(x.Left, visit)
		walkASTExpr(x.Right, visit)
	case *ast.BetweenExpr:
		walkASTExpr(x.Expr, visit)
		walkASTExpr(x.Low, visit)
		walkASTExpr(x.High, visit)
	case *ast.InExpr:
		walkASTExpr(x.Expr, visit)
		for _, item := range x.List {
			walkASTExpr(item, visit)
		}
	case *ast.LikeExpr:
		walkASTExpr(x.Expr, visit)
		walkASTExpr(x.Pattern, visit)
		walkASTExpr(x.Escape, visit)
	case *ast.IsNullExpr:
		walkASTExpr(x.Expr, visit)
	case *ast.IsBoolExpr:
		walkASTExpr(x.Expr, visit)
	case *ast.SubscriptExpr:
		walkASTExpr(x.Base, visit)
		walkASTExpr(x.Index, visit)
	case *ast.TupleExpr:
		for _, el := range x.Elems {
			walkASTExpr(el, visit)
		}
	case *ast.ArrayLit:
		for _, el := range x.Elems {
			walkASTExpr(el, visit)
		}
	case *ast.CaseExpr:
		walkASTExpr(x.Operand, visit)
		for _, w := range x.Whens {
			walkASTExpr(w.Cond, visit)
			walkASTExpr(w.Result, visit)
		}
		walkASTExpr(x.Else, visit)
	case *ast.CastExpr:
		walkASTExpr(x.Expr, visit)
	case *ast.JSONAccessExpr:
		walkASTExpr(x.Base, visit)
		walkASTExpr(x.Path, visit)
	case *ast.ExtractExpr:
		walkASTExpr(x.Expr, visit)
	case *ast.CallExpr:
		for _, a := range x.Args {
			walkASTExpr(a, visit)
		}
		if f := x.Filter(); f != nil {
			walkASTExpr(f, visit)
		}
		for _, o := range x.OrderBy() {
			walkASTExpr(o.Expr, visit)
		}
	case *ast.ParamCallExpr:
		for _, a := range x.Args {
			walkASTExpr(a, visit)
		}
		if x.Filter != nil {
			walkASTExpr(x.Filter, visit)
		}
	case *ast.WindowExpr:
		walkASTExpr(x.Call, visit)
		if x.Spec != nil {
			for _, p := range x.Spec.PartitionBy {
				walkASTExpr(p, visit)
			}
			for _, o := range x.Spec.OrderBy {
				walkASTExpr(o.Expr, visit)
			}
		}
	case *ast.MatchExpr:
		walkASTExpr(x.Column, visit)
		walkASTExpr(x.Query, visit)
	case *ast.BM25Expr:
		for _, a := range x.Args {
			walkASTExpr(a, visit)
		}
	case *ast.ScoreExpr:
		for _, a := range x.Args {
			walkASTExpr(a, visit)
		}
	case *ast.LambdaExpr:
		walkASTExpr(x.Body, visit)
	}
}
