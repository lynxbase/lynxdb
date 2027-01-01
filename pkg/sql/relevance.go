package sql

import (
	"strconv"
	"strings"
	"unicode"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/sql/ast"
)

// lowerMatch lowers MATCH(col, 'q' [, opts]), MATCH_PHRASE(col, 'q' [, slop]),
// and ParadeDB-style col @@@ 'q' / id @@@ paradedb.regex(...) / fuzzy_term(...).
func (b *exprBinder) lowerMatch(m *ast.MatchExpr) (ir.Expr, error) {
	// Resolve column to validate its existence and obtain any join qualifier.
	colRef, err := b.resolveMatchField(m.Column)
	if err != nil {
		return nil, err
	}

	// ParadeDB operator form: col @@@ paradedb.regex('body', 'pat') or fuzzy_term(...)
	if m.Operator {
		if call, ok := m.Query.(*ast.CallExpr); ok {
			return b.lowerParadeCall(m, colRef, call)
		}
		qStr, err := b.constStringExpr(m.Query)
		if err != nil {
			return nil, semanticErr(m.Query, "@@@ query must be a string literal or search function")
		}
		return lowerParadeQueryString(m, colRef.Name, qStr)
	}

	// Standard MATCH / MATCH_PHRASE form.
	qStr, err := b.constStringExpr(m.Query)
	if err != nil {
		return nil, semanticErr(m.Query, "MATCH query must be a string literal")
	}

	if m.Phrase {
		slop := 0
		if len(m.Options) > 0 {
			s, err := b.constIntExpr(m.Options[0])
			if err != nil || s < 0 {
				return nil, semanticErr(m.Options[0], "MATCH_PHRASE slop must be a non-negative integer")
			}
			slop = int(s)
		}
		for _, na := range m.NamedOpts {
			if strings.EqualFold(na.Name, "slop") {
				s, err := b.constIntExpr(na.Value)
				if err != nil || s < 0 {
					return nil, semanticErr(na.Value, "MATCH_PHRASE slop must be a non-negative integer")
				}
				slop = int(s)
			}
		}
		return makePhraseSearch(colRef.Name, tokenizeSearch(qStr), slop), nil
	}

	// MATCH(col, 'q' [, opts])
	useOr := false
	edits := 0
	for _, na := range m.NamedOpts {
		switch strings.ToLower(na.Name) {
		case "operator":
			v, err := b.constStringExpr(na.Value)
			if err != nil {
				return nil, semanticErr(na.Value, "MATCH operator must be 'AND' or 'OR'")
			}
			switch strings.ToUpper(v) {
			case "OR":
				useOr = true
			case "AND":
				useOr = false
			default:
				return nil, semanticErr(na.Value, "MATCH operator must be 'AND' or 'OR', got %q", v)
			}
		case "fuzziness", "distance", "edits":
			d, err := b.constIntExpr(na.Value)
			if err != nil || d < 0 || d > ir.MaxSearchEdits {
				return nil, semanticErr(na.Value, "MATCH fuzziness must be between 0 and %d", ir.MaxSearchEdits)
			}
			edits = int(d)
		}
	}
	tokens := tokenizeSearch(qStr)
	if len(tokens) == 0 {
		return ir.BoolLit(false), nil
	}
	var out ir.Expr
	for _, tok := range tokens {
		var s ir.Expr
		if edits > 0 {
			s = &ir.Search{Mode: ir.SearchFuzzy, Field: colRef.Name, Pattern: tok, Edits: edits}
		} else {
			s = &ir.Search{Mode: ir.SearchWord, Field: colRef.Name, Pattern: tok}
		}
		if out == nil {
			out = s
		} else if useOr {
			out = &ir.Binary{Op: ir.OpOr, L: out, R: s, T: ir.Bool}
		} else {
			out = &ir.Binary{Op: ir.OpAnd, L: out, R: s, T: ir.Bool}
		}
	}
	return out, nil
}

// lowerParadeCall handles paradedb.regex('field', 'pat') and
// paradedb.fuzzy_term('field', 'term', distance => N) on the RHS of @@@.
func (b *exprBinder) lowerParadeCall(m *ast.MatchExpr, lhs *ir.FieldRef, call *ast.CallExpr) (ir.Expr, error) {
	// Inherit any multi-table join qualifier from lhs (e.g. a.id @@@ paradedb.regex('body', ...)).
	qualPrefix := ""
	if b.scope != nil && len(b.scope.rels) > 1 {
		if dot := strings.IndexByte(lhs.Name, '.'); dot > 0 {
			prefix := lhs.Name[:dot]
			if _, ok := b.scope.lookupAlias(prefix); ok {
				qualPrefix = prefix + "."
			}
		}
	}

	lname := strings.ToLower(call.Name)
	switch lname {
	case "regex", "regexp":
		if len(call.Args) != 2 {
			return nil, typeErr(call, "paradedb.regex expects 2 arguments (field, pattern)")
		}
		field, err := b.constStringExpr(call.Args[0])
		if err != nil {
			return nil, semanticErr(call.Args[0], "paradedb.regex: field must be a string literal")
		}
		pat, err := b.constStringExpr(call.Args[1])
		if err != nil || pat == "" {
			return nil, semanticErr(call.Args[1], "paradedb.regex: pattern must be a non-empty string literal")
		}
		s := &ir.Search{Mode: ir.SearchTokenRegex, Field: qualPrefix + field, Pattern: pat}
		if cs, ok := ir.CanonicalizeSearch(s); ok {
			return cs, nil
		}
		return s, nil

	case "fuzzy_term":
		if len(call.Args) < 2 {
			return nil, typeErr(call, "paradedb.fuzzy_term expects at least 2 arguments (field, term)")
		}
		field, err := b.constStringExpr(call.Args[0])
		if err != nil {
			return nil, semanticErr(call.Args[0], "paradedb.fuzzy_term: field must be a string literal")
		}
		term, err := b.constStringExpr(call.Args[1])
		if err != nil || term == "" {
			return nil, semanticErr(call.Args[1], "paradedb.fuzzy_term: term must be a non-empty string literal")
		}
		dist := 1
		if len(call.Args) >= 3 {
			d, err := b.constIntExpr(call.Args[2])
			if err != nil || d < 1 || d > ir.MaxSearchEdits {
				return nil, semanticErr(call.Args[2], "paradedb.fuzzy_term: distance must be 1 or %d", ir.MaxSearchEdits)
			}
			dist = int(d)
		}
		for _, na := range call.NamedArgs() {
			if strings.EqualFold(na.Name, "distance") {
				d, err := b.constIntExpr(na.Value)
				if err != nil || d < 1 || d > ir.MaxSearchEdits {
					return nil, semanticErr(na.Value, "paradedb.fuzzy_term: distance must be 1 or %d", ir.MaxSearchEdits)
				}
				dist = int(d)
			}
		}
		return &ir.Search{Mode: ir.SearchFuzzy, Field: qualPrefix + field, Pattern: term, Edits: dist}, nil

	default:
		return nil, unsupportedFunction(call, "unsupported search function %s", call.Name)
	}
}

func lowerParadeQueryString(n spannable, field, raw string) (ir.Expr, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ir.BoolLit(false), nil
	}
	// Phrase query: '"place order"' or proximity '"failed order"~2'
	if strings.HasPrefix(s, `"`) {
		if closeIdx := strings.LastIndexByte(s[1:], '"'); closeIdx >= 0 {
			closeIdx++ // account for s[1:]
			phrase := s[1:closeIdx]
			rest := strings.TrimSpace(s[closeIdx+1:])
			slop := 0
			if strings.HasPrefix(rest, "~") {
				v, err := strconv.Atoi(strings.TrimSpace(rest[1:]))
				if err != nil || v < 0 {
					return nil, semanticErr(n, "invalid phrase proximity %q", rest)
				}
				slop = v
			} else if rest != "" {
				return nil, semanticErr(n, "unexpected trailing characters after phrase: %q", rest)
			}
			return makePhraseSearch(field, tokenizeSearch(phrase), slop), nil
		}
	}
	tokens := tokenizeSearch(s)
	if len(tokens) == 0 {
		return ir.BoolLit(false), nil
	}
	var out ir.Expr
	for _, tok := range tokens {
		term := &ir.Search{Mode: ir.SearchWord, Field: field, Pattern: tok}
		if out == nil {
			out = term
		} else {
			out = &ir.Binary{Op: ir.OpAnd, L: out, R: term, T: ir.Bool}
		}
	}
	return out, nil
}

// lowerAtAt lowers SereneDB-style full-text predicates:
// Body @@ 'term', Body @@ ts_all([...]), Body @@ ts_any([...], [minMatch]),
// Body @@ ts_phrase(...), Body @@ (ts_phrase('a') ## 2 ## 'b'),
// Body @@ ts_regexp('pat'), Body @@ ts_starts_with('pre'),
// Body @@ ts_levenshtein('term', dist), Body @@ ts_like('pat').
func (b *exprBinder) lowerAtAt(bin *ast.BinaryExpr) (ir.Expr, error) {
	colRef, err := b.resolveMatchField(bin.Left)
	if err != nil {
		return nil, err
	}
	return b.lowerSereneRHS(colRef.Name, bin.Right)
}

func (b *exprBinder) lowerSereneRHS(field string, rhs ast.Expr) (ir.Expr, error) {
	switch x := rhs.(type) {
	case *ast.StringLit:
		return lowerParadeQueryString(x, field, x.Value)

	case *ast.BinaryExpr:
		if x.Op == ast.OpHashHash {
			// Proximity: ts_phrase('failed') ## 2 ## 'order'
			// Pratt parser parses left-associatively: (ts_phrase('failed') ## 2) ## 'order'
			var tokens []string
			slop := 0
			if err := b.collectProximity(x, &tokens, &slop); err != nil {
				return nil, err
			}
			return makePhraseSearch(field, tokens, slop), nil
		}
		return nil, semanticErr(rhs, "unsupported @@ right-hand expression")

	case *ast.CallExpr:
		lname := strings.ToLower(x.Name)
		switch lname {
		case "ts_all", "ts_any":
			if len(x.Args) < 1 || len(x.Args) > 2 {
				return nil, typeErr(x, "%s expects 1 or 2 arguments", x.Name)
			}
			terms, err := b.extractStringArray(x.Args[0])
			if err != nil {
				return nil, err
			}
			if len(terms) == 0 {
				return ir.BoolLit(false), nil
			}
			searches := make([]ir.Expr, len(terms))
			for i, term := range terms {
				searches[i] = &ir.Search{Mode: ir.SearchWord, Field: field, Pattern: term}
			}
			if len(x.Args) == 2 {
				minMatch, err := b.constIntExpr(x.Args[1])
				if err != nil || minMatch < 1 {
					return nil, semanticErr(x.Args[1], "%s: min_match must be a positive integer", x.Name)
				}
				args := make([]ir.Expr, 0, len(searches)+1)
				args = append(args, ir.IntLit(minMatch))
				args = append(args, searches...)
				return b.checkedCall(x, "at_least", args)
			}
			op := ir.OpOr
			if lname == "ts_all" {
				op = ir.OpAnd
			}
			out := searches[0]
			for _, s := range searches[1:] {
				out = &ir.Binary{Op: op, L: out, R: s, T: ir.Bool}
			}
			return out, nil

		case "ts_phrase":
			if len(x.Args) == 0 {
				return nil, typeErr(x, "ts_phrase expects at least 1 term")
			}
			var tokens []string
			for _, a := range x.Args {
				s, err := b.constStringExpr(a)
				if err != nil {
					return nil, semanticErr(a, "ts_phrase: arguments must be string literals")
				}
				tokens = append(tokens, tokenizeSearch(s)...)
			}
			return makePhraseSearch(field, tokens, 0), nil

		case "ts_regexp":
			if len(x.Args) != 1 {
				return nil, typeErr(x, "ts_regexp expects 1 argument")
			}
			pat, err := b.constStringExpr(x.Args[0])
			if err != nil || pat == "" {
				return nil, semanticErr(x.Args[0], "ts_regexp: pattern must be a non-empty string literal")
			}
			s := &ir.Search{Mode: ir.SearchTokenRegex, Field: field, Pattern: pat}
			if cs, ok := ir.CanonicalizeSearch(s); ok {
				return cs, nil
			}
			return s, nil

		case "ts_starts_with":
			if len(x.Args) != 1 {
				return nil, typeErr(x, "ts_starts_with expects 1 argument")
			}
			pre, err := b.constStringExpr(x.Args[0])
			if err != nil || pre == "" {
				return nil, semanticErr(x.Args[0], "ts_starts_with: prefix must be a non-empty string literal")
			}
			return &ir.Search{Mode: ir.SearchPrefix, Field: field, Pattern: pre}, nil

		case "ts_levenshtein":
			if len(x.Args) != 2 {
				return nil, typeErr(x, "ts_levenshtein expects 2 arguments (term, edits)")
			}
			term, err := b.constStringExpr(x.Args[0])
			if err != nil || term == "" {
				return nil, semanticErr(x.Args[0], "ts_levenshtein: term must be a non-empty string literal")
			}
			edits, err := b.constIntExpr(x.Args[1])
			if err != nil || edits < 1 || edits > ir.MaxSearchEdits {
				return nil, semanticErr(x.Args[1], "ts_levenshtein: edits must be 1 or %d", ir.MaxSearchEdits)
			}
			return &ir.Search{Mode: ir.SearchFuzzy, Field: field, Pattern: term, Edits: int(edits)}, nil

		case "ts_like":
			if len(x.Args) != 1 {
				return nil, typeErr(x, "ts_like expects 1 argument")
			}
			pat, err := b.constStringExpr(x.Args[0])
			if err != nil || pat == "" {
				return nil, semanticErr(x.Args[0], "ts_like: pattern must be a non-empty string literal")
			}
			s := &ir.Search{Mode: ir.SearchGlob, Field: field, Pattern: sqlLikeToGlob(pat)}
			if cs, ok := ir.CanonicalizeSearch(s); ok {
				return cs, nil
			}
			return s, nil

		default:
			return nil, unsupportedFunction(x, "unsupported text-search function %s", x.Name)
		}
	default:
		return nil, semanticErr(rhs, "unsupported @@ right-hand expression")
	}
}

func (b *exprBinder) collectProximity(e ast.Expr, tokens *[]string, slop *int) error {
	switch x := e.(type) {
	case *ast.BinaryExpr:
		if x.Op != ast.OpHashHash {
			return semanticErr(x, "invalid proximity expression")
		}
		if err := b.collectProximity(x.Left, tokens, slop); err != nil {
			return err
		}
		return b.collectProximity(x.Right, tokens, slop)
	case *ast.IntLit:
		if x.Value < 0 {
			return semanticErr(x, "proximity distance must be non-negative")
		}
		*slop = int(x.Value)
		return nil
	case *ast.StringLit:
		*tokens = append(*tokens, tokenizeSearch(x.Value)...)
		return nil
	case *ast.CallExpr:
		if strings.EqualFold(x.Name, "ts_phrase") {
			for _, a := range x.Args {
				s, err := b.constStringExpr(a)
				if err != nil {
					return semanticErr(a, "ts_phrase: arguments must be string literals")
				}
				*tokens = append(*tokens, tokenizeSearch(s)...)
			}
			return nil
		}
		return semanticErr(x, "invalid proximity term %s", x.Name)
	default:
		return semanticErr(e, "invalid proximity expression")
	}
}

func (b *exprBinder) extractStringArray(e ast.Expr) ([]string, error) {
	arr, ok := e.(*ast.ArrayLit)
	if !ok {
		return nil, semanticErr(e, "expected an array literal of string terms")
	}
	out := make([]string, 0, len(arr.Elems))
	for _, el := range arr.Elems {
		s, err := b.constStringExpr(el)
		if err != nil {
			return nil, semanticErr(el, "search term must be a string literal")
		}
		out = append(out, s)
	}
	return out, nil
}

func (b *exprBinder) resolveMatchField(e ast.Expr) (*ir.FieldRef, error) {
	resolved, err := b.expr(e)
	if err != nil {
		return nil, err
	}
	fr, ok := resolved.(*ir.FieldRef)
	if !ok {
		return nil, semanticErr(e, "full-text search target must be a column reference")
	}
	return fr, nil
}

// BM25(field, query[, k1[, b]]) scores any of the query terms. A separate
// WHERE MATCH can impose stronger constraints without changing the score.
func (b *exprBinder) lowerBM25(n *ast.BM25Expr) (ir.Expr, error) {
	if len(n.Args) == 1 {
		id, ok := n.Column.(*ast.IdentRef)
		if !ok || len(id.Parts) == 0 || len(id.Parts) > 2 || !strings.EqualFold(id.Parts[len(id.Parts)-1].Name, "tableoid") {
			return nil, typeErr(n, "single-argument BM25 expects tableoid")
		}
		if len(id.Parts) == 2 {
			if _, ok := b.scope.lookupAlias(id.Parts[0].Name); !ok {
				return nil, semanticErr(n, "unknown relation %s", id.Parts[0].Name)
			}
		}
		return b.implicitScore(n)
	}
	if len(n.Args) < 2 || len(n.Args) > 4 {
		return nil, typeErr(n, "BM25 expects a field, query and optional k1 and b")
	}
	field, err := b.resolveMatchField(n.Column)
	if err != nil {
		return nil, err
	}
	text, err := b.constStringExpr(n.Query)
	if err != nil {
		return nil, semanticErr(n.Query, "BM25 query must be a string literal")
	}
	score := ir.NewBM25()
	if n.K1 != nil {
		if score.K1, err = b.constFloat(n.K1); err != nil || score.K1 <= 0 {
			return nil, typeErr(n.K1, "BM25 k1 must be a positive number")
		}
	}
	if n.B != nil {
		if score.B, err = b.constFloat(n.B); err != nil || score.B < 0 || score.B > 1 {
			return nil, typeErr(n.B, "BM25 b must be a number in [0, 1]")
		}
	}
	for _, token := range tokenizeSearch(text) {
		s := &ir.Search{Field: field.Name, Mode: ir.SearchWord, Pattern: token}
		score.Clauses = append(score.Clauses, ir.BM25Clause{Search: s, Boost: 1})
	}
	if len(score.Clauses) == 0 {
		return ir.FloatLit(0), nil
	}
	return score, nil
}

func (b *exprBinder) lowerScore(n *ast.ScoreExpr) (ir.Expr, error) {
	if len(n.Args) != 0 {
		return nil, typeErr(n, "SCORE expects no arguments")
	}
	return b.implicitScore(n)
}

func (b *exprBinder) implicitScore(at spannable) (ir.Expr, error) {
	if b.scope == nil || (!b.scope.bindingWhere && b.scope.where == nil) {
		return nil, semanticErr(at, "SCORE requires a search predicate")
	}
	if b.scope.score == nil {
		b.scope.score = ir.NewBM25()
		if b.scope.where != nil {
			if err := b.scope.bindScore(at); err != nil {
				return nil, err
			}
		}
	}
	return b.scope.score, nil
}

func (s *fromScope) bindScore(at spannable) error {
	score, _ := ir.ScoreSearch(s.where)
	if len(score.Clauses) == 0 {
		return semanticErr(at, "SCORE requires a search predicate")
	}
	*s.score = *score
	return nil
}

func makePhraseSearch(field string, tokens []string, slop int) ir.Expr {
	if len(tokens) == 0 {
		return ir.BoolLit(false)
	}
	if len(tokens) == 1 && slop == 0 {
		return &ir.Search{Mode: ir.SearchWord, Field: field, Pattern: tokens[0]}
	}
	s := &ir.Search{Mode: ir.SearchPhrase, Field: field, Pattern: strings.Join(tokens, " "), Slop: slop}
	if cs, ok := ir.CanonicalizeSearch(s); ok {
		return cs
	}
	return s
}

func tokenizeSearch(s string) []string {
	var out []string
	start := -1
	for i, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' {
			if start < 0 {
				start = i
			}
		} else if start >= 0 {
			out = append(out, s[start:i])
			start = -1
		}
	}
	if start >= 0 {
		out = append(out, s[start:])
	}
	return out
}

func sqlLikeToGlob(pat string) string {
	var b strings.Builder
	b.Grow(len(pat))
	for i := 0; i < len(pat); i++ {
		switch pat[i] {
		case '\\':
			if i+1 < len(pat) {
				i++
				b.WriteByte(pat[i])
			}
		case '%':
			b.WriteByte('*')
		case '_':
			b.WriteByte('?')
		default:
			b.WriteByte(pat[i])
		}
	}
	return b.String()
}
