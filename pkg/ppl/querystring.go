package ppl

import (
	"errors"
	"regexp"
	"strconv"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ppl/ast"
	"github.com/lynxbase/lynxdb/pkg/ppl/querystring"
)

// queryLowering turns the tree of a query of query_string or
// simple_query_string into a predicate over the fields it searches.
//
// A text is split into tokens and searched as OpenSearch searches an
// analysed field: its tokens in a field, joined by the default operator. A
// wildcard, a regular expression and a term with a tilde match one token.
// A range and a number after a field name compare the value of the field.
type queryLowering struct {
	boosts   map[querystring.Node]float64
	optional []ir.Expr
	x        *ectx
	call     *ast.Call
	// at is the text of the query, where its errors point.
	at ast.Node
	// fields are searched by the clauses that name no field.
	fields []queryField
	o      *relOptions
}

// branch is a clause on its way to a predicate: one predicate, nil when the
// clause has no token to search for, or with boolean set the clauses of a
// query whose optional ones are counted once it is known how many are
// required.
type branch struct {
	expr    ir.Expr
	boolean bool
	clauses []queryClause
}

type queryClause struct {
	occur querystring.Occur
	expr  ir.Expr
}

func (l *queryLowering) fail(err error) error {
	var syntax *querystring.Error
	if errors.As(err, &syntax) {
		return semanticErr(l.at, "%s: %s of the query", l.call.Name, syntax.Error())
	}
	return err
}

// predicate returns the predicate of a whole query: TRUE where it matches,
// and FALSE elsewhere, also for a query without a clause.
func (l *queryLowering) predicate(tree querystring.Node) (ir.Expr, error) {
	if tree == nil {
		return ir.BoolLit(false), nil
	}
	b, err := l.node(tree)
	if err != nil {
		return nil, err
	}
	// minimum_should_match counts the optional clauses of the query itself,
	// not those of the queries in its parentheses.
	e := l.join(b, true)
	if e == nil {
		return ir.BoolLit(false), nil
	}
	e = definite(e)
	if len(l.optional) > 0 && l.x.c.st != nil {
		p := l.x.c.st
		if p.optional == nil {
			p.optional = make(map[ir.Expr][]ir.Expr)
		}
		p.optional[e] = l.optional
	}
	return e, nil
}

// occur is the place of a clause that no operator sets.
func (l *queryLowering) occur() querystring.Occur {
	if l.o.and {
		return querystring.Must
	}
	return querystring.Should
}

// join returns the predicate of a branch. Its required clauses all match
// and its prohibited ones do not. Of the optional ones, one matches when
// nothing is required, and with top as many as minimum_should_match asks
// for.
func (l *queryLowering) join(b branch, top bool) ir.Expr {
	if !b.boolean {
		return b.expr
	}
	var must, should, not []ir.Expr
	for _, c := range b.clauses {
		switch c.occur {
		case querystring.Must:
			must = append(must, c.expr)
		case querystring.MustNot:
			not = append(not, c.expr)
		default:
			should = append(should, c.expr)
		}
	}
	out := allOf(must)
	if len(should) > 0 {
		least := 0
		if len(must) == 0 {
			least = 1
		}
		need := least
		if top {
			need = l.o.required(len(should), least)
		}
		if need > 0 {
			out = ir.And(out, atLeast(need, should))
		} else if top {
			// Optional terms affect rank even when a required clause
			// already determines whether the document is a match.
			l.optional = should
		}
	}
	// Prohibited clauses alone match everything else.
	for _, e := range not {
		out = ir.And(out, &ir.Unary{Op: ir.OpNot, X: definite(e), T: ir.Bool})
	}
	return out
}

func (l *queryLowering) node(n querystring.Node) (branch, error) {
	b, err := l.lowerNode(n)
	if boost, ok := l.boosts[n]; ok && err == nil && l.x.c.st != nil {
		w := scoreWeight{boost: boost, tie: 1}
		l.x.c.st.applyWeight(b.expr, w, nil)
		for _, c := range b.clauses {
			l.x.c.st.applyWeight(c.expr, w, nil)
		}
	}
	return b, err
}

func (l *queryLowering) lowerNode(n querystring.Node) (branch, error) {
	switch n := n.(type) {
	case *querystring.Bool:
		out := branch{boolean: true}
		for _, c := range n.Clauses {
			sub, err := l.node(c.Node)
			if err != nil {
				return branch{}, err
			}
			// The tokens of a run of terms in one field are clauses of
			// the query that holds the run.
			if t, isText := c.Node.(*querystring.Text); isText && t.Run && sub.boolean {
				out.clauses = append(out.clauses, sub.clauses...)
				continue
			}
			if e := l.join(sub, false); e != nil {
				out.clauses = append(out.clauses, queryClause{occur: c.Occur, expr: e})
			}
		}
		return out, nil
	case *querystring.Text:
		return l.text(n)
	case *querystring.Phrase:
		fields, err := l.targets(n.Field)
		if err != nil {
			return branch{}, err
		}
		tokens := tokenize(n.Text)
		if len(tokens) == 0 {
			return branch{}, nil
		}
		slop := n.Slop
		if slop < 0 {
			slop = l.o.slop
		}
		return l.each(fields, func(f queryField) (ir.Expr, error) {
			return phraseSearch(f.name(), tokens, slop, false), nil
		})
	case *querystring.Wildcard:
		return l.wildcard(n)
	case *querystring.Regexp:
		return l.regexp(n)
	case *querystring.Fuzzy:
		return l.fuzzy(n)
	case *querystring.Range:
		fields, err := l.targets(n.Field)
		if err != nil {
			return branch{}, err
		}
		return l.each(fields, func(f queryField) (ir.Expr, error) { return l.between(f, n) })
	case *querystring.Exists:
		f, err := l.x.queryField(l.call, l.at, n.Field)
		if err != nil {
			return branch{}, err
		}
		return branch{expr: holdsValue(f)}, nil
	}
	return branch{}, semanticErr(l.at, "%s: unsupported clause", l.call.Name)
}

// targets returns the fields that a clause searches: the one it names,
// every field for a star, and the fields of the query for none.
func (l *queryLowering) targets(field string) ([]queryField, error) {
	if field == "" {
		return l.fields, nil
	}
	f, err := l.x.queryField(l.call, l.at, field)
	if err != nil {
		return nil, err
	}
	return []queryField{f}, nil
}

// each returns the predicate that search gives for one of the fields.
func (l *queryLowering) each(fields []queryField, search func(f queryField) (ir.Expr, error)) (branch, error) {
	in := make([]ir.Expr, len(fields))
	for i, f := range fields {
		e, err := search(f)
		if err != nil {
			return branch{}, err
		}
		in[i] = e
	}
	return branch{expr: anyOf(in)}, nil
}

// holdsValue is true where the field holds a value, and for every field
// always.
func holdsValue(f queryField) ir.Expr {
	if f.ref == nil {
		return ir.BoolLit(true)
	}
	return &ir.Unary{Op: ir.OpNot, X: callIR("is_null", f.ref), T: ir.Bool}
}

// text returns the search for the tokens of the terms of a text. In one
// field each token is a clause, as OpenSearch flattens them; in several
// fields the text is searched in each on its own, unless the type is
// cross_fields.
func (l *queryLowering) text(t *querystring.Text) (branch, error) {
	fields, err := l.targets(t.Field)
	if err != nil {
		return branch{}, err
	}
	o := *l.o
	// A fuzziness applies to the terms that end in a tilde, and the
	// operator joins the tokens here as it joins the clauses.
	o.fuzzy, o.minMatch = fuzziness{}, ""
	if len(fields) > 1 && o.kind != "cross_fields" || o.kind == "phrase" || o.kind == "phrase_prefix" || o.kind == "bool_prefix" {
		tokens := tokenize(strings.Join(t.Terms, " "))
		if len(tokens) == 0 {
			return branch{}, nil
		}
		expr := o.tokens(fields, tokens)
		if equal, ok := l.value(t.Field, fields[0], strings.TrimSpace(t.Terms[0])); ok && !t.Run {
			expr = &ir.Binary{Op: ir.OpOr, L: expr, R: equal, T: ir.Bool}
		}
		return branch{expr: expr}, nil
	}
	out := branch{boolean: true}
	for _, term := range t.Terms {
		words := branch{boolean: true}
		for _, tok := range tokenize(term) {
			words.clauses = append(words.clauses, queryClause{occur: l.occur(), expr: o.tokens(fields, []string{tok})})
		}
		// A number or a boolean after a field name is also the value of
		// the field, which holds no token.
		if equal, ok := l.value(t.Field, fields[0], strings.TrimSpace(term)); ok && len(words.clauses) != 0 {
			either := &ir.Binary{Op: ir.OpOr, L: l.join(words, false), R: equal, T: ir.Bool}
			words.clauses = []queryClause{{occur: l.occur(), expr: either}}
		}
		out.clauses = append(out.clauses, words.clauses...)
	}
	switch {
	case len(out.clauses) == 0:
		return branch{}, nil
	case len(out.clauses) == 1 && !t.Run:
		return branch{expr: out.clauses[0].expr}, nil
	}
	return out, nil
}

// value returns the test of a field for the number or the boolean that a
// term after its name spells. A string of the field that holds the number
// is left to the search of its tokens.
func (l *queryLowering) value(named string, f queryField, text string) (ir.Expr, bool) {
	switch {
	case named == "" || f.ref == nil:
		return nil, false
	case strings.EqualFold(text, "true") || strings.EqualFold(text, "false"):
		v := ir.BoolLit(strings.EqualFold(text, "true"))
		return &ir.Binary{Op: ir.OpEq, L: f.ref, R: v, T: ir.Bool}, true
	case !numberText.MatchString(text):
		return nil, false
	}
	if i, err := strconv.ParseInt(text, 10, 64); err == nil {
		return callIR("number_equals", f.ref, ir.IntLit(i)), true
	}
	if fl, err := strconv.ParseFloat(text, 64); err == nil {
		return callIR("number_equals", f.ref, ir.FloatLit(fl)), true
	}
	return nil, false
}

// numberText is a decimal number.
var numberText = regexp.MustCompile(`^[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$`)

// wildcard returns the search for a token that matches a pattern. A star
// alone asks for a field with a value.
func (l *queryLowering) wildcard(w *querystring.Wildcard) (branch, error) {
	fields, err := l.targets(w.Field)
	if err != nil {
		return branch{}, err
	}
	switch {
	case w.Pattern == "*":
		return l.each(fields, func(f queryField) (ir.Expr, error) { return holdsValue(f), nil })
	case w.Literal:
		// No token holds a star or a question mark.
		return branch{expr: ir.BoolLit(false)}, nil
	case l.o.noLeading && strings.IndexAny(w.Pattern, "*?") == 0:
		return branch{}, semanticErr(l.at, "%s: the pattern %s starts with a wildcard, which allow_leading_wildcard=false refuses", l.call.Name, w.Pattern)
	}
	return l.each(fields, func(f queryField) (ir.Expr, error) { return globSearch(f.name(), w.Pattern), nil })
}

// globSearch returns the search of field for a token that matches a
// wildcard pattern: a prefix search for one word and a star after it.
func globSearch(field, pattern string) ir.Expr {
	if prefix, star := strings.CutSuffix(pattern, "*"); star && !strings.ContainsAny(prefix, "*?") {
		if tokens := tokenize(prefix); len(tokens) == 1 && tokens[0] == prefix {
			return &ir.Search{Mode: ir.SearchPrefix, Field: field, Pattern: prefix}
		}
	}
	return &ir.Search{Mode: ir.SearchGlob, Field: field, Pattern: pattern}
}

// regexp returns the search for a token that a regular expression of
// Lucene's syntax matches whole.
func (l *queryLowering) regexp(r *querystring.Regexp) (branch, error) {
	fields, err := l.targets(r.Field)
	if err != nil {
		return branch{}, err
	}
	expr, err := querystring.RE2(r.Expr)
	if err != nil {
		var syntax *querystring.Error
		errors.As(err, &syntax)
		return branch{}, semanticErr(l.at, "%s: /%s/: %s", l.call.Name, r.Expr, syntax.Error())
	}
	if _, err := regexp.Compile("(?i)^(?:" + expr + ")$"); err != nil {
		return branch{}, semanticErr(l.at, "%s: /%s/: %v", l.call.Name, r.Expr, err)
	}
	if expr == "" {
		// Only a token without characters matches, and there is none.
		return branch{expr: ir.BoolLit(false)}, nil
	}
	return l.each(fields, func(f queryField) (ir.Expr, error) {
		return &ir.Search{Mode: ir.SearchTokenRegex, Field: f.name(), Pattern: expr}, nil
	})
}

// fuzzy returns the search for a token within a few edits of a term. The
// number after its tilde says how many, and without one the fuzziness
// option does, which is AUTO when it is not given. The fields are
// resolved first, so that a field that is not there fails either way.
func (l *queryLowering) fuzzy(n *querystring.Fuzzy) (branch, error) {
	fields, err := l.targets(n.Field)
	if err != nil {
		return branch{}, err
	}
	term := strings.TrimSpace(n.Term)
	if len(tokenize(term)) == 0 {
		return branch{}, nil
	}
	o := *l.o
	if n.Fuzziness != "" {
		var ok bool
		if o.fuzzy, ok = parseFuzziness(n.Fuzziness); !ok {
			return branch{}, semanticErr(l.at, "%s: %s~%s: the number of edits must be 0, 1 or 2", l.call.Name, n.Term, n.Fuzziness)
		}
	} else if !o.fuzzy.given {
		o.fuzzy = autoFuzziness
	}
	edits := o.fuzzy.of(term)
	if edits == 0 {
		// Without an edit the term is its words.
		return l.text(&querystring.Text{Field: n.Field, Terms: []string{term}})
	}
	// The term is compared as it is written: time-out~1 is one edit from the
	// token timeout, and no token holds its dash.
	return l.each(fields, func(f queryField) (ir.Expr, error) {
		return &ir.Search{Mode: ir.SearchFuzzy, Field: f.name(), Pattern: term, Edits: edits, PrefixLength: o.prefixLen, NoSwaps: o.noSwaps}, nil
	})
}

// between returns the comparisons of a field with the bounds of a range.
// A bound that spells a number compares as one, and any other as text, or
// as a time for a field of times.
func (l *queryLowering) between(f queryField, r *querystring.Range) (ir.Expr, error) {
	if f.ref == nil {
		return nil, semanticErr(l.at, "%s: a range needs a field, as in status:[400 TO 499]", l.call.Name)
	}
	var out ir.Expr
	bound := func(text string, open bool, op ir.BinaryOp) error {
		if open {
			return nil
		}
		var v ir.Expr = ir.StringLit(text)
		if numberText.MatchString(text) {
			if i, err := strconv.ParseInt(text, 10, 64); err == nil {
				v = ir.IntLit(i)
			} else if fl, err := strconv.ParseFloat(text, 64); err == nil {
				v = ir.FloatLit(fl)
			}
		}
		v, err := l.x.coerceForCompare(l.at, f.ref, v)
		if err != nil {
			return err
		}
		out = ir.And(out, &ir.Binary{Op: op, L: f.ref, R: v, T: ir.Bool})
		return nil
	}
	low, high := ir.OpGt, ir.OpLt
	if r.IncLow {
		low = ir.OpGe
	}
	if r.IncHigh {
		high = ir.OpLe
	}
	if err := bound(r.Low, r.LowOpen, low); err != nil {
		return nil, err
	}
	if err := bound(r.High, r.HighOpen, high); err != nil {
		return nil, err
	}
	if out == nil {
		// A range open at both ends holds every value.
		return holdsValue(f), nil
	}
	return out, nil
}

// escapeQuery puts a backslash before every character that query_string
// reads as an operator, as its escape option asks.
func escapeQuery(text string) string {
	var b strings.Builder
	for _, r := range text {
		if strings.ContainsRune(`\+-!():^[]"{}~*?|&/`, r) {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}
