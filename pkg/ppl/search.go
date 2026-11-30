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
// case-insensitively. A field comparison compares values exactly, and on a
// text field of the index it reads, = and != search the tokens of the field
// instead; which fields those are is the index's to say when the query runs.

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
	st := &pipe{node: node}
	if cmd.Alias != "" {
		st.aliases = map[string]bool{cmd.Alias: true}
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
		}
		if rest != nil {
			// The events of a subsearch come from no one index.
			pred, err := c.searchPredicate(rest, node.Schema(), cmd.Sub == nil)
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
	switch e.(type) {
	case *ir.Search:
		return e
	}
	return callIR("coalesce", e, ir.BoolLit(false))
}

// searchPredicate lowers a search expression over rows of the schema s;
// index is set for the events of an index, whose text fields change how a
// comparison reads.
func (c *compiler) searchPredicate(e ast.SearchExpr, s ir.Schema, index bool) (ir.Expr, error) {
	switch n := e.(type) {
	case *ast.SearchAnd:
		l, err := c.searchPredicate(n.L, s, index)
		if err != nil {
			return nil, err
		}
		r, err := c.searchPredicate(n.R, s, index)
		if err != nil {
			return nil, err
		}
		return ir.And(l, r), nil
	case *ast.SearchOr:
		l, err := c.searchPredicate(n.L, s, index)
		if err != nil {
			return nil, err
		}
		r, err := c.searchPredicate(n.R, s, index)
		if err != nil {
			return nil, err
		}
		return &ir.Binary{Op: ir.OpOr, L: l, R: r, T: ir.Bool}, nil
	case *ast.SearchNot:
		x, err := c.searchPredicate(n.X, s, index)
		if err != nil {
			return nil, err
		}
		return &ir.Unary{Op: ir.OpNot, X: definitely(x), T: ir.Bool}, nil
	case *ast.SearchText:
		return textSearch(n), nil
	case *ast.SearchCompare:
		return c.searchCompare(n, s, index)
	case *ast.SearchIn:
		var out ir.Expr
		for i := range n.Values {
			v := n.Values[i]
			p, err := c.searchCompare(&v, s, index)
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

// searchCompare lowers field <op> value. With index set, = and != on a
// field that can hold text have two readings, of which the index of an
// event picks one: the tokens of a text field, and the whole value of any
// other.
func (c *compiler) searchCompare(n *ast.SearchCompare, s ir.Schema, index bool) (ir.Expr, error) {
	f, err := resolve(n.Field, s)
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
	var equal ir.Expr
	if !n.Quoted && !n.Numeric && !n.Bool && strings.ContainsAny(n.Value, "*?") {
		equal = callIR("like", toStringArg(f), ir.StringLit(globToLike(n.Value)), ir.BoolLit(true))
	} else {
		v, err := c.searchValue(n, f, s)
		if err != nil {
			return nil, err
		}
		equal = &ir.Binary{Op: ir.OpEq, L: f, R: v, T: ir.Bool}
	}
	if kind := f.Type().Kind; index && (kind == ir.KindString || kind == ir.KindAny) {
		equal = &ir.IfText{Field: f.Name, Then: tokenCompare(n, f), Else: equal}
	}
	if op == ir.OpNe {
		return &ir.Unary{Op: ir.OpNot, X: definitely(equal), T: ir.Bool}, nil
	}
	return equal, nil
}

// searchValue returns the value of a comparison as the field compares it:
// a number or a boolean as it is written, and anything else as text, or as
// a time for a field of times.
func (c *compiler) searchValue(n *ast.SearchCompare, f *ir.FieldRef, s ir.Schema) (ir.Expr, error) {
	var v ir.Expr
	switch {
	case n.Numeric:
		if i, err := strconv.ParseInt(n.Value, 10, 64); err == nil {
			v = ir.IntLit(i)
		} else if fl, err := strconv.ParseFloat(n.Value, 64); err == nil {
			v = ir.FloatLit(fl)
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

// tokenCompare returns field = value as a text field reads it: by the
// tokens of the field, as a free-text term searches those of the event and
// as OpenSearch searches a field mapped as text. A value with a wildcard is
// a pattern that one token matches, and a star alone asks for a field with
// a value. Any other value is its tokens one after another, which is the
// word for one token; a value without a token matches nothing.
func tokenCompare(n *ast.SearchCompare, f *ir.FieldRef) ir.Expr {
	if !n.Quoted && strings.ContainsAny(n.Value, "*?") {
		if n.Value == "*" {
			return holdsValue(queryField{ref: f})
		}
		return globSearch(f.Name, n.Value)
	}
	if tokens := tokenize(n.Value); len(tokens) != 0 {
		return phraseSearch(f.Name, tokens, 0, false)
	}
	return ir.BoolLit(false)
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
