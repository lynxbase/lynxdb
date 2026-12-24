package ppl

import (
	"strconv"
	"strings"
	"unicode"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ppl/ast"
)

// Search expressions follow Lucene query-string semantics: a term matches or
// does not, so NOT, != and missing fields are two-valued. Free-text terms
// search the tokens of the string values of every field of the event,
// case-insensitively. Field equality and IN match a field's tokens
// case-insensitively (and numbers or booleans for numeric or boolean values),
// punctuated wildcards match the whole value, and range comparisons compare
// values.

func (c *compiler) search(cmd *ast.SearchCommand) (*pipe, error) {
	var node ir.Node
	if cmd.Sub != nil {
		sub, err := c.pipeline(cmd.Sub)
		if err != nil {
			return nil, err
		}
		node = sub
	} else {
		scan := &ir.Scan{Out: EventSchema()}
		for _, s := range cmd.Sources {
			scan.Sources = append(scan.Sources, ir.Source{Name: s.Name, Pattern: strings.ContainsRune(s.Name, '*')})
			c.noteSource(s.Name)
		}
		node = scan
	}
	st := &pipe{node: node, origin: node}
	if cmd.Alias != "" {
		st.aliases = map[string]bool{cmd.Alias: true}
		st.sourceAliases = map[string]bool{cmd.Alias: true}
	}
	if cmd.Filter != nil {
		rest, tr, err := splitTimeModifiers(cmd.Filter)
		if err != nil {
			return nil, err
		}
		if !tr.IsZero() {
			scan, ok := node.(*ir.Scan)
			if !ok {
				return nil, semanticErr(cmd, "earliest and latest apply to an index source, not a subsearch")
			}
			cp := *scan
			cp.Time = tr
			node = &cp
			st.node, st.origin = node, node
		}
		if rest != nil {
			prev := c.st
			c.st = st
			pred, err := c.searchPredicate(rest, node.Schema())
			c.st = prev
			if err != nil {
				return nil, err
			}
			node = &ir.Filter{Input: node, Cond: pred}
		}
	}
	st.node, st.origin = node, node
	return st, nil
}

// splitTimeModifiers removes top-level earliest/latest terms from a search
// expression and returns them as a time range.
func splitTimeModifiers(e ast.SearchExpr) (ast.SearchExpr, *ir.TimeRange, error) {
	tr := &ir.TimeRange{}
	var keep []ast.SearchExpr
	var walk func(e ast.SearchExpr) error
	walk = func(e ast.SearchExpr) error {
		switch n := e.(type) {
		case *ast.SearchAnd:
			if err := walk(n.L); err != nil {
				return err
			}
			return walk(n.R)
		case *ast.TimeModifier:
			b, err := parseTimeModifier(n, n.Value)
			if err != nil {
				return err
			}
			if n.Latest {
				tr.Latest = b
			} else {
				tr.Earliest = b
			}
			return nil
		}
		if containsTimeModifier(e) {
			return semanticErr(e, "earliest and latest can only be combined with AND")
		}
		keep = append(keep, e)
		return nil
	}
	if err := walk(e); err != nil {
		return nil, nil, err
	}
	var out ast.SearchExpr
	for _, k := range keep {
		if out == nil {
			out = k
		} else {
			out = &ast.SearchAnd{L: out, R: k}
		}
	}
	return out, tr, nil
}

func containsTimeModifier(e ast.SearchExpr) bool {
	switch n := e.(type) {
	case *ast.TimeModifier:
		return true
	case *ast.SearchAnd:
		return containsTimeModifier(n.L) || containsTimeModifier(n.R)
	case *ast.SearchOr:
		return containsTimeModifier(n.L) || containsTimeModifier(n.R)
	case *ast.SearchNot:
		return containsTimeModifier(n.X)
	}
	return false
}

func definitely(e ir.Expr) ir.Expr {
	if s, ok := e.(*ir.Search); ok && s.Field == "" {
		return e
	}
	return callIR("coalesce", e, ir.BoolLit(false))
}

func (c *compiler) searchPredicate(e ast.SearchExpr, s ir.Schema) (ir.Expr, error) {
	switch n := e.(type) {
	case *ast.SearchAnd:
		l, err := c.searchPredicate(n.L, s)
		if err != nil {
			return nil, err
		}
		r, err := c.searchPredicate(n.R, s)
		if err != nil {
			return nil, err
		}
		return ir.And(l, r), nil
	case *ast.SearchOr:
		l, err := c.searchPredicate(n.L, s)
		if err != nil {
			return nil, err
		}
		r, err := c.searchPredicate(n.R, s)
		if err != nil {
			return nil, err
		}
		return &ir.Binary{Op: ir.OpOr, L: l, R: r, T: ir.Bool}, nil
	case *ast.SearchNot:
		if ex, ok := n.X.(*ast.SearchExists); ok {
			return c.ectx(s).subquery(&ast.Subquery{Base: n.Base, Kind: ast.SubqueryExists, Not: true, Pipeline: ex.Pipeline})
		}
		x, err := c.searchPredicate(n.X, s)
		if err != nil {
			return nil, err
		}
		return &ir.Unary{Op: ir.OpNot, X: definitely(x), T: ir.Bool}, nil
	case *ast.SearchExists:
		return c.ectx(s).subquery(&ast.Subquery{Base: n.Base, Kind: ast.SubqueryExists, Pipeline: n.Pipeline})
	case *ast.SearchText:
		return textSearch(n), nil
	case *ast.SearchCompare:
		return c.searchCompare(n, s)
	case *ast.SearchIn:
		var out ir.Expr
		for i := range n.Values {
			v := n.Values[i]
			p, err := c.searchCompare(&v, s)
			if err != nil {
				return nil, err
			}
			if out == nil {
				out = p
			} else {
				out = &ir.Binary{Op: ir.OpOr, L: out, R: p, T: ir.Bool}
			}
		}
		return out, nil
	case *ast.TimeModifier:
		return nil, semanticErr(n, "earliest and latest can only be combined with AND")
	}
	return nil, semanticErr(e, "unsupported search expression")
}

// textSearch maps a free-text term to a search predicate over every field
// of the event, which token filters can narrow. A term of several tokens,
// quoted or joined by punctuation, is the phrase of them.
func textSearch(n *ast.SearchText) ir.Expr {
	text := n.Text
	if !n.Quoted && strings.ContainsAny(text, "*?") {
		if strings.HasSuffix(text, "*") && !strings.ContainsAny(text[:len(text)-1], "*?") {
			prefix := text[:len(text)-1]
			if len(tokenize(prefix)) == 1 && tokenize(prefix)[0] == prefix {
				return &ir.Search{Mode: ir.SearchPrefix, Pattern: prefix}
			}
		}
		if text == "*" {
			return ir.BoolLit(true)
		}
		return &ir.Search{Mode: ir.SearchGlob, Pattern: text}
	}
	if tokens := tokenize(text); len(tokens) != 0 {
		return phraseSearch("", tokens, 0, false)
	}
	return &ir.Search{Mode: ir.SearchSubstring, Pattern: text}
}

// tokenize splits text into index tokens: maximal runs of letters and
// digits, matching LynxDB's term-index tokenizer.
func tokenize(s string) []string {
	return strings.FieldsFunc(s, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
}

var searchOps = map[string]ir.BinaryOp{"=": ir.OpEq, "!=": ir.OpNe, "<": ir.OpLt, "<=": ir.OpLe, ">": ir.OpGt, ">=": ir.OpGe}

func (c *compiler) searchCompare(n *ast.SearchCompare, s ir.Schema) (ir.Expr, error) {
	f, err := c.resolveField(n.Field, s)
	if err != nil {
		return nil, err
	}
	op := searchOps[n.Op]
	if op != ir.OpEq && op != ir.OpNe {
		v, err := c.searchValue(n, f, s)
		if err != nil {
			return nil, err
		}
		return &ir.Binary{Op: op, L: f, R: v, T: ir.Bool}, nil
	}
	if f.Type().Kind != ir.KindString && f.Type().Kind != ir.KindAny {
		v, err := c.searchValue(n, f, s)
		if err != nil {
			return nil, err
		}
		equal := &ir.Binary{Op: ir.OpEq, L: f, R: v, T: ir.Bool}
		if op == ir.OpNe {
			return &ir.Unary{Op: ir.OpNot, X: definitely(equal), T: ir.Bool}, nil
		}
		return equal, nil
	}
	var equal ir.Expr
	switch {
	case !n.Quoted && strings.ContainsAny(n.Value, "*?"):
		switch {
		case n.Value == "*":
			equal = holdsValue(queryField{ref: f})
		case isTokenGlob(n.Value):
			equal = globSearch(f.Name, n.Value)
		default:
			equal = callIR("like", toStringArg(f), ir.StringLit(globToLike(n.Value)), ir.BoolLit(false))
		}
	case n.Numeric && strings.HasPrefix(n.Value, "-") && f.Type().Kind == ir.KindAny:
		v, err := c.searchValue(n, f, s)
		if err != nil {
			return nil, err
		}
		equal = &ir.Binary{Op: ir.OpEq, L: f, R: v, T: ir.Bool}
	default:
		tokens := tokenize(n.Value)
		if len(tokens) == 0 {
			equal = ir.BoolLit(false)
		} else {
			equal = phraseSearch(f.Name, tokens, 0, false)
			if f.Type().Kind == ir.KindAny {
				if n.Numeric {
					if numLit, ok := parseSearchNumber(n.Value); ok {
						equal = &ir.Binary{Op: ir.OpOr, L: equal, R: callIR("number_equals", f, numLit), T: ir.Bool}
					}
				}
				if n.Bool {
					b := ir.BoolLit(strings.EqualFold(n.Value, "true"))
					equal = &ir.Binary{Op: ir.OpOr, L: equal, R: &ir.Binary{Op: ir.OpEq, L: f, R: b, T: ir.Bool}, T: ir.Bool}
				}
			}
		}
	}
	if op == ir.OpNe {
		return &ir.Unary{Op: ir.OpNot, X: definitely(equal), T: ir.Bool}, nil
	}
	return equal, nil
}

func (c *compiler) searchValue(n *ast.SearchCompare, f *ir.FieldRef, s ir.Schema) (ir.Expr, error) {
	var v ir.Expr
	switch {
	case n.Numeric:
		if numLit, ok := parseSearchNumber(n.Value); ok {
			v = numLit
		}
	case n.Bool:
		v = ir.BoolLit(strings.EqualFold(n.Value, "true"))
	}
	if v == nil {
		v = ir.StringLit(n.Value)
	}
	x := &ectx{c: c, schema: s}
	return x.coerceForCompare(n, f, v)
}

func parseSearchNumber(text string) (ir.Expr, bool) {
	if i, err := strconv.ParseInt(text, 10, 64); err == nil {
		return ir.IntLit(i), true
	}
	if fl, err := strconv.ParseFloat(text, 64); err == nil {
		return ir.FloatLit(fl), true
	}
	return nil, false
}

func isTokenGlob(s string) bool {
	for _, r := range s {
		if r != '*' && r != '?' && !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			return false
		}
	}
	return true
}

// globToLike converts a search wildcard pattern to a LIKE pattern.
func globToLike(g string) string {
	var b strings.Builder
	for _, r := range g {
		switch r {
		case '*':
			b.WriteByte('%')
		case '?':
			b.WriteByte('_')
		case '%', '_', '\\':
			b.WriteByte('\\')
			b.WriteRune(r)
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}
