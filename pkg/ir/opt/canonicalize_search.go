package opt

import (
	"regexp/syntax"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

// canonicalizeSearch applies 1-to-1 Search canonicalizations (including inside
// BM25 clauses so BM25 scoring and bm25-filter-and-topn-fusion stay aligned)
// and rewrites equivalent scalar like/regexp_match predicates into cheaper
// indexable or non-regex forms.
func canonicalizeSearch(n ir.Node, opts *Options) (ir.Node, bool) {
	var input ir.Node
	if ins := n.Inputs(); len(ins) == 1 {
		if _, isCompute := n.(*ir.Compute); !isCompute {
			input = ins[0]
		}
	}
	out := ir.RewriteNodeExprs(n, func(e ir.Expr) ir.Expr {
		return canonicalizeSearchExpr(e, input, opts)
	})
	return out, out != n
}

func canonicalizeSearchExpr(e ir.Expr, input ir.Node, opts *Options) ir.Expr {
	switch x := e.(type) {
	case *ir.Search:
		if ns, ok := ir.CanonicalizeSearch(x); ok {
			return ns
		}
	case *ir.Call:
		if x.Func == nil {
			return e
		}
		switch x.Func.Name {
		case "like":
			if repl := canonicalizeLikeCall(x, input, opts); repl != nil {
				return repl
			}
		case "regexp_match":
			if repl := canonicalizeRegexpMatchCall(x, input, opts); repl != nil {
				return repl
			}
		}
	}
	return e
}

func canonicalizeLikeCall(c *ir.Call, input ir.Node, opts *Options) ir.Expr {
	if len(c.Args) != 2 && len(c.Args) != 3 {
		return nil
	}
	patLit, ok := c.Args[1].(*ir.Literal)
	if !ok {
		return nil
	}
	pat, ok := patLit.V.(string)
	if !ok {
		return nil
	}
	cs := true
	if len(c.Args) == 3 {
		csLit, ok := c.Args[2].(*ir.Literal)
		if !ok {
			return nil
		}
		b, ok := csLit.V.(bool)
		if !ok {
			return nil
		}
		cs = b
	}

	target := c.Args[0]
	normPat := collapseLikePercents(pat)
	changed := normPat != pat

	// Rewrite like(lower(x), pat, true/false) or like(upper(x), pat, true/false)
	// into like(x, pat, false) when x is proven pure string and every literal
	// character in pat has identical semantics under unicode.ToLower/ToUpper
	// and case-insensitive LIKE.
	if inner, ok := target.(*ir.Call); ok && inner.Func != nil && len(inner.Args) == 1 {
		isLower := inner.Func.Name == "lower"
		isUpper := inner.Func.Name == "upper"
		if (isLower || isUpper) && isPureStringExpr(inner.Args[0], input, opts) &&
			isSafeCaseFoldLikePattern(normPat, isLower, isUpper, cs) {
			target = inner.Args[0]
			cs = false
			changed = true
		}
	}

	if lit, ok := unescapeLikeLiteral(normPat); ok {
		if (cs || hasNoCaseVariants(lit)) && (isPureStringExpr(target, input, opts) || (lit != "" && !looksLikeNumberText(lit))) {
			return &ir.Binary{Op: ir.OpEq, L: target, R: ir.StringLit(lit), T: ir.Bool}
		}
	}

	if !changed {
		return nil
	}
	return &ir.Call{
		Func: c.Func,
		Args: []ir.Expr{target, ir.StringLit(normPat), ir.BoolLit(cs)},
		T:    c.T,
	}
}

func canonicalizeRegexpMatchCall(c *ir.Call, input ir.Node, opts *Options) ir.Expr {
	if len(c.Args) != 2 {
		return nil
	}
	patLit, ok := c.Args[1].(*ir.Literal)
	if !ok {
		return nil
	}
	pat, ok := patLit.V.(string)
	if !ok || pat == "" {
		return nil
	}
	tree, err := syntax.Parse(pat, syntax.Perl)
	if err != nil {
		return nil
	}

	var items []*syntax.Regexp
	flattenRegexpConcat(tree, &items)
	if len(items) == 0 {
		return nil
	}

	// Only OpBeginText (\A, or ^ without (?m)) and OpEndText (\z, or $ without
	// (?m)) anchor to the start/end of the whole string. OpBeginLine/OpEndLine
	// match around embedded newlines and are never stripped.
	beginAnchored := false
	for len(items) > 0 && items[0].Op == syntax.OpBeginText {
		beginAnchored = true
		items = items[1:]
	}
	endAnchored := false
	for len(items) > 0 && items[len(items)-1].Op == syntax.OpEndText {
		endAnchored = true
		items = items[:len(items)-1]
	}

	// Strip redundant leading/trailing .* on unanchored patterns (where .* can
	// match empty regardless of newlines), and leading/trailing (?s).* on
	// anchored patterns (which turns an anchored end into an unanchored end).
	for len(items) > 0 {
		if isAnyCharStar(items[0], beginAnchored) {
			beginAnchored = false
			items = items[1:]
			continue
		}
		if isAnyCharStar(items[len(items)-1], endAnchored) {
			endAnchored = false
			items = items[:len(items)-1]
			continue
		}
		break
	}
	if len(items) == 0 {
		return nil
	}

	var litBuf []byte
	allCaseSensitive := true
	allFoldSafeASCII := true
	anyFoldedCased := false
	for _, item := range items {
		if item.Op != syntax.OpLiteral {
			return nil
		}
		fold := item.Flags&syntax.FoldCase != 0
		for _, r := range item.Rune {
			if r == utf8.RuneError {
				return nil
			}
			cased := unicode.SimpleFold(r) != r
			if cased {
				if fold {
					allCaseSensitive = false
					anyFoldedCased = true
				} else {
					allFoldSafeASCII = false
				}
			}
			if r >= utf8.RuneSelf {
				allFoldSafeASCII = false
			} else if cased && (byte(r)|0x20 == 'k' || byte(r)|0x20 == 's') {
				allFoldSafeASCII = false
			}
			litBuf = utf8.AppendRune(litBuf, r)
		}
	}
	if len(litBuf) == 0 {
		return nil
	}
	lit := string(litBuf)
	target := c.Args[0]

	if beginAnchored && endAnchored && allCaseSensitive {
		if isPureStringExpr(target, input, opts) || !looksLikeNumberText(lit) {
			return &ir.Binary{Op: ir.OpEq, L: target, R: ir.StringLit(lit), T: ir.Bool}
		}
		return nil
	}
	if !beginAnchored && !endAnchored {
		if allCaseSensitive {
			return &ir.Call{
				Func: ir.MustFunc("contains"),
				Args: []ir.Expr{target, ir.StringLit(lit)},
				T:    ir.Bool,
			}
		}
		if anyFoldedCased && allFoldSafeASCII && !strings.ContainsAny(lit, `%_\`) {
			return &ir.Call{
				Func: ir.MustFunc("like"),
				Args: []ir.Expr{target, ir.StringLit("%" + strings.ToLower(lit) + "%"), ir.BoolLit(false)},
				T:    ir.Bool,
			}
		}
	}
	return nil
}

func flattenRegexpConcat(re *syntax.Regexp, dst *[]*syntax.Regexp) {
	switch re.Op {
	case syntax.OpEmptyMatch:
		return
	case syntax.OpCapture:
		flattenRegexpConcat(re.Sub[0], dst)
	case syntax.OpConcat:
		for _, sub := range re.Sub {
			flattenRegexpConcat(sub, dst)
		}
	default:
		*dst = append(*dst, re)
	}
}

func isAnyCharStar(re *syntax.Regexp, requireDotNL bool) bool {
	if re.Op != syntax.OpStar {
		return false
	}
	sub := re.Sub[0]
	for sub.Op == syntax.OpCapture {
		sub = sub.Sub[0]
	}
	if requireDotNL {
		return sub.Op == syntax.OpAnyChar
	}
	return sub.Op == syntax.OpAnyChar || sub.Op == syntax.OpAnyCharNotNL
}

func collapseLikePercents(pat string) string {
	if !strings.Contains(pat, "%%") {
		return pat
	}
	var b strings.Builder
	b.Grow(len(pat))
	prevPercent := false
	for i := 0; i < len(pat); {
		c := pat[i]
		if c == '\\' {
			prevPercent = false
			b.WriteByte(c)
			i++
			if i < len(pat) {
				_, sz := utf8.DecodeRuneInString(pat[i:])
				b.WriteString(pat[i : i+sz])
				i += sz
			}
			continue
		}
		if c == '%' {
			if prevPercent {
				i++
				continue
			}
			prevPercent = true
			b.WriteByte(c)
			i++
			continue
		}
		prevPercent = false
		_, sz := utf8.DecodeRuneInString(pat[i:])
		b.WriteString(pat[i : i+sz])
		i += sz
	}
	return b.String()
}

// unescapeLikeLiteral returns the exact string matched by pat when pat has no
// unescaped '%' or '_' wildcards. Patterns with a trailing lone backslash or
// an escaped non-ASCII rune are rejected conservatively so irplan and irfunc
// backslash handling stay identical.
func unescapeLikeLiteral(pat string) (string, bool) {
	if !strings.ContainsAny(pat, `%_\`) {
		return pat, true
	}
	var b strings.Builder
	b.Grow(len(pat))
	for i := 0; i < len(pat); {
		switch pat[i] {
		case '%', '_':
			return "", false
		case '\\':
			if i+1 >= len(pat) || pat[i+1] >= utf8.RuneSelf {
				return "", false
			}
			b.WriteByte(pat[i+1])
			i += 2
		default:
			_, sz := utf8.DecodeRuneInString(pat[i:])
			b.WriteString(pat[i : i+sz])
			i += sz
		}
	}
	return b.String(), true
}

// isSafeCaseFoldLikePattern reports whether every non-wildcard character in pat
// is an ASCII byte whose matching under unicode.ToLower/ToUpper equals
// case-insensitive LIKE. Excludes non-ASCII bytes, 'i'/'I' (İ U+0130, ı U+0131),
// 'k'/'K' (K U+212A), and 's'/'S' (ſ U+017F), plus impossible-case ASCII
// letters when cs is true.
func isSafeCaseFoldLikePattern(pat string, isLower, isUpper, cs bool) bool {
	for i := 0; i < len(pat); {
		c := pat[i]
		if c == '%' || c == '_' {
			i++
			continue
		}
		if c == '\\' {
			if i+1 >= len(pat) {
				return false
			}
			c = pat[i+1]
			i += 2
		} else {
			i++
		}
		if c >= utf8.RuneSelf {
			return false
		}
		if cs {
			if isLower && c >= 'A' && c <= 'Z' {
				return false
			}
			if isUpper && c >= 'a' && c <= 'z' {
				return false
			}
		}
		low := c | 0x20
		if low == 'i' || low == 'k' || low == 's' {
			return false
		}
	}
	return true
}

func hasNoCaseVariants(s string) bool {
	for _, r := range s {
		if unicode.SimpleFold(r) != r {
			return false
		}
	}
	return true
}

// looksLikeNumberText reports whether s could be parsed as a number by the
// executor's string-to-number comparison coercion.
func looksLikeNumberText(s string) bool {
	s = strings.Trim(s, " \t\n\r")
	if s == "" {
		return false
	}
	if _, err := strconv.ParseInt(s, 10, 64); err == nil {
		return true
	}
	if _, err := strconv.ParseFloat(s, 64); err == nil {
		return true
	}
	return false
}

// isPureStringExpr reports whether e can only evaluate to a string or NULL.
func isPureStringExpr(e ir.Expr, input ir.Node, opts *Options) bool {
	if e == nil {
		return false
	}
	if e.Type().Kind == ir.KindString {
		return true
	}
	if ref, ok := e.(*ir.FieldRef); ok && input != nil && opts != nil && opts.ColumnStats != nil {
		if st, ok := resolveScanColumnStats(input, ref.Name, opts); ok && st.PureString {
			return true
		}
	}
	return false
}

// canonicalizeSearchBool expands SearchTokenRegex alternations, splits
// multi-token SearchWord conjuncts, deduplicates identical Search leaves, and
// applies same-field ASCII prefix/word subsumption in AND/OR trees. It runs
// after bm25-filter-and-topn-fusion and skips BM25 nodes so BM25 clause counts
// and scoring semantics never change.
func canonicalizeSearchBool(n ir.Node, _ *Options) (ir.Node, bool) {
	switch x := n.(type) {
	case *ir.Filter:
		cond := rewriteSearchBoolExpr(x.Cond, true)
		if cond == x.Cond {
			return n, false
		}
		in := x.Input
		if scan, ok := in.(*ir.Scan); ok && len(scan.Prune) > 0 {
			oldConjs := ir.AppendConjuncts(nil, x.Cond)
			oldSet := pruneSet{list: oldConjs}
			kept := make([]ir.Expr, 0, len(scan.Prune))
			dropped := false
			for _, p := range scan.Prune {
				if oldSet.contains(p) {
					dropped = true
					continue
				}
				kept = append(kept, p)
			}
			if dropped {
				cp := *scan
				cp.Prune = kept
				in = &cp
			}
		}
		return &ir.Filter{Input: in, Cond: cond}, true
	case *ir.Compute:
		var assigns []ir.Assign
		for i, a := range x.Assigns {
			ne := rewriteSearchBoolExpr(a.Expr, false)
			if ne != a.Expr && assigns == nil {
				assigns = make([]ir.Assign, len(x.Assigns))
				copy(assigns, x.Assigns[:i])
			}
			if assigns != nil {
				assigns[i] = ir.Assign{Name: a.Name, Expr: ne}
			}
		}
		if assigns == nil {
			return n, false
		}
		return &ir.Compute{Input: x.Input, Assigns: assigns}, true
	case *ir.Join:
		if x.Cond == nil {
			return n, false
		}
		cond := rewriteSearchBoolExpr(x.Cond, true)
		if cond == x.Cond {
			return n, false
		}
		cp := *x
		cp.Cond = cond
		return &cp, true
	case *ir.Aggregate:
		changed := false
		aggs := make([]ir.NamedAgg, len(x.Aggs))
		for i, a := range x.Aggs {
			aggs[i] = a
			if a.Agg != nil && a.Agg.Filter != nil {
				nf := rewriteSearchBoolExpr(a.Agg.Filter, true)
				if nf != a.Agg.Filter {
					changed = true
					ac := *a.Agg
					ac.Filter = nf
					aggs[i].Agg = &ac
				}
			}
		}
		if !changed {
			return n, false
		}
		cp := *x
		cp.Aggs = aggs
		return &cp, true
	}
	return n, false
}

// rewriteSearchBoolExpr rewrites boolean search trees bottom-up while leaving
// BM25 nodes untouched. splitTopWord permits splitting a standalone or
// top-level conjunct multi-token SearchWord into AND without breaking
// orFieldWordTerms inside OR trees.
func rewriteSearchBoolExpr(e ir.Expr, splitTopWord bool) ir.Expr {
	if e == nil {
		return nil
	}
	switch x := e.(type) {
	case *ir.BM25:
		return e
	case *ir.Search:
		if x.Mode == ir.SearchTokenRegex {
			if branches, ok := ir.ExpandTokenRegexAlternation(x, ir.MaxTokenRegexAlternationBranches); ok {
				es := make([]ir.Expr, len(branches))
				for i, br := range branches {
					es[i] = br
				}
				return simplifySearchOr(es)
			}
		}
		if splitTopWord && x.Mode == ir.SearchWord {
			if parts, ok := ir.SplitSearchWord(x); ok {
				es := make([]ir.Expr, len(parts))
				for i, p := range parts {
					es[i] = p
				}
				return simplifySearchAnd(es)
			}
		}
		return e
	case *ir.Binary:
		if x.Op == ir.OpAnd {
			var raw []ir.Expr
			raw = appendFlatBinary(raw, x, ir.OpAnd)
			changed := false
			terms := make([]ir.Expr, 0, len(raw))
			for _, item := range raw {
				nitem := rewriteSearchBoolExpr(item, true)
				if nitem != item {
					changed = true
				}
				if nb, ok := nitem.(*ir.Binary); ok && nb.Op == ir.OpAnd {
					terms = appendFlatBinary(terms, nb, ir.OpAnd)
					changed = true
				} else {
					terms = append(terms, nitem)
				}
			}
			simplified, reduced := simplifySearchAndChanged(terms)
			if !changed && !reduced {
				return e
			}
			return simplified
		}
		if x.Op == ir.OpOr {
			var raw []ir.Expr
			raw = appendFlatBinary(raw, x, ir.OpOr)
			changed := false
			terms := make([]ir.Expr, 0, len(raw))
			for _, item := range raw {
				nitem := rewriteSearchBoolExpr(item, false)
				if nitem != item {
					changed = true
				}
				if nb, ok := nitem.(*ir.Binary); ok && nb.Op == ir.OpOr {
					terms = appendFlatBinary(terms, nb, ir.OpOr)
					changed = true
				} else {
					terms = append(terms, nitem)
				}
			}
			simplified, reduced := simplifySearchOrChanged(terms)
			if !changed && !reduced {
				return e
			}
			return simplified
		}
		nl := rewriteSearchBoolExpr(x.L, false)
		nr := rewriteSearchBoolExpr(x.R, false)
		if nl == x.L && nr == x.R {
			return e
		}
		cp := *x
		cp.L, cp.R = nl, nr
		return &cp
	case *ir.Unary:
		nx := rewriteSearchBoolExpr(x.X, false)
		if nx == x.X {
			return e
		}
		cp := *x
		cp.X = nx
		return &cp
	case *ir.Call:
		var args []ir.Expr
		for i, a := range x.Args {
			na := rewriteSearchBoolExpr(a, false)
			if na != a && args == nil {
				args = make([]ir.Expr, len(x.Args))
				copy(args, x.Args[:i])
			}
			if args != nil {
				args[i] = na
			}
		}
		if args == nil {
			return e
		}
		cp := *x
		cp.Args = args
		return &cp
	case *ir.Case:
		changed := false
		whens := make([]ir.When, len(x.Whens))
		for i, w := range x.Whens {
			nc := rewriteSearchBoolExpr(w.Cond, false)
			nt := rewriteSearchBoolExpr(w.Then, false)
			whens[i] = ir.When{Cond: nc, Then: nt}
			changed = changed || nc != w.Cond || nt != w.Then
		}
		var els ir.Expr
		if x.Else != nil {
			els = rewriteSearchBoolExpr(x.Else, false)
			changed = changed || els != x.Else
		}
		if !changed {
			return e
		}
		return &ir.Case{Whens: whens, Else: els, T: x.T}
	}
	return e
}

func appendFlatBinary(dst []ir.Expr, e ir.Expr, op ir.BinaryOp) []ir.Expr {
	if b, ok := e.(*ir.Binary); ok && b.Op == op {
		dst = appendFlatBinary(dst, b.L, op)
		return appendFlatBinary(dst, b.R, op)
	}
	return append(dst, e)
}

func simplifySearchAnd(terms []ir.Expr) ir.Expr {
	out, _ := simplifySearchAndChanged(terms)
	return out
}

func simplifySearchOr(terms []ir.Expr) ir.Expr {
	out, _ := simplifySearchOrChanged(terms)
	return out
}

func simplifySearchAndChanged(terms []ir.Expr) (ir.Expr, bool) {
	kept, reduced := dedupAndSubsumeSearches(terms, true)
	return ir.And(kept...), reduced
}

func simplifySearchOrChanged(terms []ir.Expr) (ir.Expr, bool) {
	kept, reduced := dedupAndSubsumeSearches(terms, false)
	return joinOr(kept), reduced
}

func joinOr(es []ir.Expr) ir.Expr {
	var out ir.Expr
	for _, e := range es {
		if e == nil {
			continue
		}
		if out == nil {
			out = e
			continue
		}
		out = &ir.Binary{Op: ir.OpOr, L: out, R: e, T: ir.Bool}
	}
	return out
}

type searchKey struct {
	mode         ir.SearchMode
	field        string
	pattern      string
	slop         int
	edits        int
	prefixLength int
	noSwaps      bool
}

func makeSearchKey(s *ir.Search) searchKey {
	pat := s.Pattern
	switch s.Mode {
	case ir.SearchWord, ir.SearchPrefix, ir.SearchGlob, ir.SearchPhrase, ir.SearchPhrasePrefix, ir.SearchSubstring, ir.SearchFuzzy:
		if utf8.ValidString(pat) {
			pat = strings.ToLower(pat)
		}
	}
	return searchKey{
		mode:         s.Mode,
		field:        s.Field,
		pattern:      pat,
		slop:         s.Slop,
		edits:        s.Edits,
		prefixLength: s.PrefixLength,
		noSwaps:      s.NoSwaps,
	}
}

func dedupAndSubsumeSearches(terms []ir.Expr, isAnd bool) ([]ir.Expr, bool) {
	if len(terms) <= 1 {
		return terms, false
	}
	reduced := false
	seen := make(map[searchKey]struct{}, len(terms))
	deduped := make([]ir.Expr, 0, len(terms))
	var searches []*ir.Search
	for _, term := range terms {
		if s, ok := term.(*ir.Search); ok {
			key := makeSearchKey(s)
			if _, dup := seen[key]; dup {
				reduced = true
				continue
			}
			seen[key] = struct{}{}
			searches = append(searches, s)
		}
		deduped = append(deduped, term)
	}
	if len(searches) < 2 {
		return deduped, reduced
	}

	// Same-field prefix/word subsumption:
	//   strong => weak on the same field (with identical NULLness):
	//   - in AND: keep strong, drop weak (weak AND strong == strong)
	//   - in OR:  keep weak,   drop strong (weak OR strong == weak)
	kept := make([]ir.Expr, 0, len(deduped))
	for _, term := range deduped {
		s, ok := term.(*ir.Search)
		if !ok {
			kept = append(kept, term)
			continue
		}
		drop := false
		for _, other := range searches {
			if other == s {
				continue
			}
			if isAnd {
				if searchImplies(other, s) {
					drop = true
					break
				}
			} else {
				if searchImplies(s, other) {
					drop = true
					break
				}
			}
		}
		if drop {
			reduced = true
			continue
		}
		kept = append(kept, term)
	}
	return kept, reduced
}

// searchImplies reports whether strong strictly implies weak on the same field
// with identical NULL semantics. Only all-ASCII single-token SearchWord and
// SearchPrefix predicates participate so both sides use the same ASCII folding;
// whole-event (Field == "") digit words are excluded because SearchWord also
// matches numbers whereas SearchPrefix does not.
func searchImplies(strong, weak *ir.Search) bool {
	if strong.Field != weak.Field || weak.Mode != ir.SearchPrefix {
		return false
	}
	if !isSingleASCIIToken(weak.Pattern) {
		return false
	}
	weakLower := strings.ToLower(weak.Pattern)
	switch strong.Mode {
	case ir.SearchWord:
		if !isSingleASCIIToken(strong.Pattern) {
			return false
		}
		if strong.Field == "" && isAllASCIIDigits(strong.Pattern) {
			return false
		}
		return strings.HasPrefix(strings.ToLower(strong.Pattern), weakLower)
	case ir.SearchPrefix:
		if !isSingleASCIIToken(strong.Pattern) {
			return false
		}
		strongLower := strings.ToLower(strong.Pattern)
		return len(strongLower) > len(weakLower) && strings.HasPrefix(strongLower, weakLower)
	}
	return false
}

func isSingleASCIIToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')) {
			return false
		}
	}
	return true
}

func isAllASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
