package ppl

import (
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ppl/ast"
	"github.com/lynxbase/lynxdb/pkg/ppl/querystring"
)

// The relevance functions filter on the tokens of columns,
// case-insensitively, as the search command does on the raw text. Only a
// reference to _score adds a scoring expression to the pipeline.
//
// A function of one field gives NULL where the field holds no text, as
// its Search predicates do. A function over a list of fields gives TRUE or
// FALSE: an event matches the query or it does not.
func init() {
	relevance("match", "SEARCH_WORD", func(x *ectx, n *ast.Call) (ir.Expr, error) {
		field, text, o, err := x.fieldQuery(n, matchOptions)
		if err != nil {
			return nil, err
		}
		tokens := tokenize(text)
		if len(tokens) == 0 {
			return ir.BoolLit(o.zeroAll), nil
		}
		return o.words(field, tokens, false), nil
	})
	relevance("match_phrase", "SEARCH_PHRASE", func(x *ectx, n *ast.Call) (ir.Expr, error) {
		field, text, o, err := x.fieldQuery(n, phraseOptions)
		if err != nil {
			return nil, err
		}
		tokens := tokenize(text)
		if len(tokens) == 0 {
			return ir.BoolLit(o.zeroAll), nil
		}
		return phraseSearch(field, tokens, o.slop, false), nil
	})
	relevance("match_phrase_prefix", "SEARCH_PHRASE_PREFIX", func(x *ectx, n *ast.Call) (ir.Expr, error) {
		field, text, o, err := x.fieldQuery(n, phraseOptions)
		if err != nil {
			return nil, err
		}
		tokens := tokenize(text)
		if len(tokens) == 0 {
			return ir.BoolLit(o.zeroAll), nil
		}
		return phraseSearch(field, tokens, o.slop, true), nil
	})
	relevance("match_bool_prefix", "SEARCH_WORD and SEARCH_PREFIX", func(x *ectx, n *ast.Call) (ir.Expr, error) {
		field, text, o, err := x.fieldQuery(n, boolPrefixOptions)
		if err != nil {
			return nil, err
		}
		tokens := tokenize(text)
		if len(tokens) == 0 {
			return ir.BoolLit(false), nil
		}
		return o.words(field, tokens, true), nil
	})
	relevance("multi_match", "Search predicates on each field", func(x *ectx, n *ast.Call) (ir.Expr, error) {
		fields, query, o, err := x.fieldsQuery(n, multiMatchOptions)
		if err != nil {
			return nil, err
		}
		text, _ := relevanceText(query)
		tokens := tokenize(text)
		if len(tokens) == 0 {
			return ir.BoolLit(o.zeroAll), nil
		}
		// OpenSearch refuses the same combinations.
		if o.fuzzy.given && (o.kind == "cross_fields" || o.kind == "phrase" || o.kind == "phrase_prefix") {
			return nil, semanticErr(n, "%s: fuzziness does not go with type='%s'", n.Name, o.kind)
		}
		return definite(o.tokens(fields, tokens)), nil
	})
	relevance("query_string", "Search predicates and comparisons", func(x *ectx, n *ast.Call) (ir.Expr, error) {
		fields, query, o, err := x.fieldsQuery(n, queryStringOptions)
		if err != nil {
			return nil, err
		}
		text, _ := relevanceText(query)
		if o.escape {
			text = escapeQuery(text)
		}
		l := &queryLowering{x: x, call: n, at: query, fields: fields, o: o}
		tree, boosts, err := querystring.ParseWithBoosts(text, o.and)
		l.boosts = boosts
		if err != nil {
			return nil, l.fail(err)
		}
		return l.predicate(tree)
	})
	relevance("simple_query_string", "Search predicates", func(x *ectx, n *ast.Call) (ir.Expr, error) {
		fields, query, o, err := x.fieldsQuery(n, simpleQueryOptions)
		if err != nil {
			return nil, err
		}
		text, _ := relevanceText(query)
		l := &queryLowering{x: x, call: n, at: query, fields: fields, o: o}
		return l.predicate(querystring.ParseSimple(text, o.flags, o.and))
	})
}

// phraseSearch returns the search of field, of every field when it names
// none, for tokens one after another, whatever separates them in the text;
// prefix lets the last one be the start of a longer token. One token alone
// is a word, or a prefix.
func phraseSearch(field string, tokens []string, slop int, prefix bool) ir.Expr {
	mode, alone := ir.SearchPhrase, ir.SearchWord
	if prefix {
		mode, alone = ir.SearchPhrasePrefix, ir.SearchPrefix
	}
	if len(tokens) == 1 {
		return &ir.Search{Mode: alone, Field: field, Pattern: tokens[0]}
	}
	return &ir.Search{Mode: mode, Field: field, Pattern: strings.Join(tokens, " "), Slop: slop}
}

func relevance(name, construct string, f func(x *ectx, n *ast.Call) (ir.Expr, error)) {
	lower := func(x *ectx, n *ast.Call) (ir.Expr, error) {
		e, err := f(x, n)
		if err == nil && x.c.st != nil {
			err = x.c.st.recordWeights(n, e)
		}
		return e, err
	}
	scalarCatalog[name] = &FuncSupport{Name: name, Lowering: construct, lower: lower, namedArgs: true}
}

// The options each function takes. An option of OpenSearch that is not
// listed for a function fails by its name.
var (
	// scoreOptions affect ordering or analysis, not the boolean predicate.
	scoreOptions = []string{"boost", "tie_breaker", "lenient", "auto_generate_synonyms_phrase_query",
		"enable_position_increments", "max_determinized_states", "analyze_wildcard", "fuzzy_rewrite", "rewrite"}

	matchOptions       = []string{"boost", "operator", "zero_terms_query", "minimum_should_match", "fuzziness", "prefix_length", "fuzzy_transpositions", "lenient", "auto_generate_synonyms_phrase_query", "fuzzy_rewrite"}
	phraseOptions      = []string{"boost", "slop", "zero_terms_query"}
	boolPrefixOptions  = []string{"boost", "operator", "minimum_should_match", "fuzziness", "prefix_length", "fuzzy_transpositions", "fuzzy_rewrite"}
	multiMatchOptions  = []string{"boost", "operator", "zero_terms_query", "minimum_should_match", "fuzziness", "prefix_length", "fuzzy_transpositions", "type", "slop", "tie_breaker", "lenient", "auto_generate_synonyms_phrase_query", "fuzzy_rewrite"}
	queryStringOptions = []string{"boost", "default_operator", "minimum_should_match", "phrase_slop", "fuzziness", "fuzzy_prefix_length", "fuzzy_transpositions", "allow_leading_wildcard", "analyze_wildcard", "escape", "type", "tie_breaker", "lenient", "auto_generate_synonyms_phrase_query", "enable_position_increments", "max_determinized_states", "fuzzy_rewrite", "rewrite"}
	simpleQueryOptions = []string{"boost", "default_operator", "minimum_should_match", "flags", "fuzzy_prefix_length", "fuzzy_transpositions", "analyze_wildcard", "lenient", "auto_generate_synonyms_phrase_query"}
)

// matchTypes are the values of the type option: how a text is searched in
// several fields.
var matchTypes = []string{"best_fields", "most_fields", "cross_fields", "phrase", "phrase_prefix", "bool_prefix"}

// relOptions holds the options of a relevance function that decide which
// events match.
type relOptions struct {
	// and requires every word of a text; otherwise minMatch says how many
	// of them, and one when it is empty.
	and      bool
	minMatch string
	slop     int
	zeroAll  bool
	// fuzzy is how far a word may be from a token, and prefixLen and
	// noSwaps how the edits count.
	fuzzy     fuzziness
	prefixLen int
	noSwaps   bool
	// kind is the type option.
	kind string
	// noLeading refuses a pattern that starts with a wildcard, and escape
	// reads the operators of a query as text.
	noLeading, escape bool
	flags             querystring.Flags
}

// fuzziness is how many edits a word may be away from a token: a number,
// or with auto a number that grows with the word, none below low
// characters, one below high and two from there.
type fuzziness struct {
	given     bool
	auto      bool
	edits     int
	low, high int
}

// autoFuzziness is what AUTO stands for.
var autoFuzziness = fuzziness{given: true, auto: true, low: 3, high: 6}

// parseFuzziness reads a fuzziness as OpenSearch writes it: 0, 1, 2, AUTO
// or AUTO:low,high.
func parseFuzziness(text string) (fuzziness, bool) {
	upper := strings.ToUpper(strings.TrimSpace(text))
	if upper == "AUTO" {
		return autoFuzziness, true
	}
	if bounds, ok := strings.CutPrefix(upper, "AUTO:"); ok {
		low, high, _ := strings.Cut(bounds, ",")
		l, err1 := strconv.Atoi(strings.TrimSpace(low))
		h, err2 := strconv.Atoi(strings.TrimSpace(high))
		if err1 != nil || err2 != nil || l < 0 || h < l {
			return fuzziness{}, false
		}
		return fuzziness{given: true, auto: true, low: l, high: h}, true
	}
	n, err := strconv.ParseFloat(upper, 64)
	if err != nil || n != math.Trunc(n) || n < 0 || n > ir.MaxSearchEdits {
		return fuzziness{}, false
	}
	return fuzziness{given: true, edits: int(n)}, true
}

// of returns the edits that a token may be away from a word.
func (f fuzziness) of(word string) int {
	if !f.auto {
		return f.edits
	}
	switch n := utf8.RuneCountInString(word); {
	case n < f.low:
		return 0
	case n < f.high:
		return 1
	}
	return ir.MaxSearchEdits
}

// options reads the name=value arguments of n, of which it takes those of
// allowed.
func (x *ectx) options(n *ast.Call, allowed []string) (*relOptions, error) {
	o := &relOptions{flags: querystring.FlagAll}
	for _, a := range n.NamedArgs {
		v, ok := relevanceText(a.Value)
		v = strings.TrimSpace(v)
		bad := func(want string) error {
			return semanticErr(a.Value, "%s: %s must be %s", n.Name, a.Name, want)
		}
		flag := func(dst *bool, negate bool) error {
			b, err := strconv.ParseBool(strings.ToLower(v))
			if !ok || err != nil {
				return bad("true or false")
			}
			*dst = b != negate
			return nil
		}
		count := func(dst *int) error {
			c, err := strconv.ParseInt(v, 10, 32)
			if !ok || err != nil || c < 0 {
				return bad("a whole number from 0 to " + strconv.Itoa(math.MaxInt32))
			}
			*dst = int(c)
			return nil
		}
		if !slices.Contains(allowed, a.Name) {
			return nil, unsupportedFeature(a.Value, "%s: the %s option is not supported", n.Name, a.Name)
		}
		var err error
		switch a.Name {
		case "operator", "default_operator":
			if !ok || (!strings.EqualFold(v, "and") && !strings.EqualFold(v, "or")) {
				return nil, bad("AND or OR")
			}
			o.and = strings.EqualFold(v, "and")
		case "slop", "phrase_slop":
			err = count(&o.slop)
		case "prefix_length", "fuzzy_prefix_length":
			err = count(&o.prefixLen)
		case "zero_terms_query":
			if !ok || (!strings.EqualFold(v, "none") && !strings.EqualFold(v, "all")) {
				return nil, bad("none or all")
			}
			o.zeroAll = strings.EqualFold(v, "all")
		case "minimum_should_match":
			if _, mErr := querystring.MinimumShouldMatch(v, 1); !ok || mErr != nil {
				return nil, bad("a number of words such as 2 or -1, a share such as 75% or -25%, or conditions such as 3<90%")
			}
			o.minMatch = v
		case "fuzziness":
			if o.fuzzy, ok = parseFuzziness(v); !ok {
				return nil, bad("0, 1, 2, AUTO or AUTO:low,high")
			}
		case "fuzzy_transpositions":
			err = flag(&o.noSwaps, true)
		case "allow_leading_wildcard":
			err = flag(&o.noLeading, true)
		case "escape":
			err = flag(&o.escape, false)
		case "type":
			if o.kind = strings.ToLower(v); !ok || !slices.Contains(matchTypes, o.kind) {
				return nil, bad("one of " + strings.Join(matchTypes, ", "))
			}
		case "flags":
			var fErr error
			if o.flags, fErr = querystring.ParseFlags(v); !ok || fErr != nil {
				return nil, bad("names of operators joined by |, such as AND|OR|PREFIX")
			}
		case "fuzzy_rewrite", "rewrite":
			// The methods that keep some of the matching words change
			// what matches.
			if strings.HasPrefix(strings.ToLower(v), "top_terms") {
				return nil, unsupportedFeature(a.Value, "%s: %s='%s' is not supported: LynxDB matches every word", n.Name, a.Name, v)
			}
		default:
			if !slices.Contains(scoreOptions, a.Name) {
				return nil, unsupportedFeature(a.Value, "%s: the %s option is not supported", n.Name, a.Name)
			}
		}
		if err != nil {
			return nil, err
		}
	}
	return o, nil
}

// fieldQuery reads f(field, text [, option=value ...]).
func (x *ectx) fieldQuery(n *ast.Call, allowed []string) (field, text string, o *relOptions, err error) {
	if len(n.Args) != 2 {
		return "", "", nil, typeErr(n, "%s expects 2 argument(s), got %d", n.Name, len(n.Args))
	}
	name, ok := relevanceText(n.Args[0])
	if lit, isLit := n.Args[0].(*ast.Literal); isLit && lit.Kind != ast.LitString {
		ok = false
	}
	if !ok {
		return "", "", nil, semanticErr(n.Args[0], "%s: the first argument must be a field", n.Name)
	}
	if f, isField := n.Args[0].(*ast.Field); isField && len(f.Parts) > 1 {
		name = x.c.stripSelfQualifier(name, x.schema)
	}
	ref, err := resolveName(n.Args[0], name, x.schema)
	if err != nil {
		return "", "", nil, err
	}
	if text, ok = relevanceText(n.Args[1]); !ok {
		return "", "", nil, semanticErr(n.Args[1], "%s: the query must be a constant text", n.Name)
	}
	o, err = x.options(n, allowed)
	return ref.Name, text, o, err
}

// queryField is a field that a query searches: every field when ref is
// nil.
type queryField struct {
	ref *ir.FieldRef
}

func (f queryField) name() string {
	if f.ref == nil {
		return ""
	}
	return f.ref.Name
}

// everyField is the list of fields of a query that names none.
var everyField = []queryField{{}}

// fieldsQuery reads f([field, ...], text [, option=value ...]) and
// f(text [, option=value ...]), which searches every field. It returns the
// text as its argument, for the errors that point into it.
func (x *ectx) fieldsQuery(n *ast.Call, allowed []string) (fields []queryField, query ast.Expr, o *relOptions, err error) {
	switch list, isList := firstArg(n).(*ast.Call); {
	case len(n.Args) == 1 && !isList:
		fields, query = everyField, n.Args[0]
	case len(n.Args) == 2 && isList && list.Name == "array":
		query = n.Args[1]
		if len(list.Args) == 0 {
			return nil, nil, nil, semanticErr(list, "%s: the list of fields is empty", n.Name)
		}
		for _, a := range list.Args {
			name, _ := relevanceText(a)
			// A boost of a field orders results and nothing else.
			name, _, _ = strings.Cut(name, "^")
			f, err := x.queryField(n, a, strings.TrimSpace(name))
			if err != nil {
				return nil, nil, nil, err
			}
			if f.ref == nil {
				fields = everyField
				break
			}
			fields = append(fields, f)
		}
	default:
		return nil, nil, nil, typeErr(n, "%s expects a list of fields and a query, or a query alone: %s(['f1', 'f2'], 'text')", n.Name, n.Name)
	}
	if _, ok := relevanceText(query); !ok {
		return nil, nil, nil, semanticErr(query, "%s: the query must be a constant text", n.Name)
	}
	if lit, isLit := query.(*ast.Literal); !isLit || lit.Kind != ast.LitString {
		return nil, nil, nil, semanticErr(query, "%s: the query must be a constant text", n.Name)
	}
	o, err = x.options(n, allowed)
	return fields, query, o, err
}

func firstArg(n *ast.Call) ast.Expr {
	if len(n.Args) == 0 {
		return nil
	}
	return n.Args[0]
}

// queryField resolves a field that a query names; a star is every field.
func (x *ectx) queryField(n *ast.Call, at ast.Node, name string) (queryField, error) {
	switch {
	case name == "*":
		return queryField{}, nil
	case name == "":
		return queryField{}, semanticErr(at, "%s: a field without a name", n.Name)
	case strings.ContainsAny(name, "*?"):
		return queryField{}, unsupportedFeature(at, "%s: a pattern of field names, %s, is not supported; name the fields, or use * for every field", n.Name, name)
	}
	if f, isField := at.(*ast.Field); isField && len(f.Parts) > 1 {
		name = x.c.stripSelfQualifier(name, x.schema)
	}
	ref, err := resolveName(at, name, x.schema)
	return queryField{ref: ref}, err
}

// word returns the search of field for one token: the word, or with
// fuzziness a token within the edits it gives a word of that length.
func (o *relOptions) word(field, token string) ir.Expr {
	if edits := o.fuzzy.of(token); edits > 0 {
		return &ir.Search{Mode: ir.SearchFuzzy, Field: field, Pattern: token, Edits: edits, PrefixLength: o.prefixLen, NoSwaps: o.noSwaps}
	}
	return &ir.Search{Mode: ir.SearchWord, Field: field, Pattern: token}
}

// words returns the search of field for tokens, joined as the options say;
// with lastPrefix the last one is the start of a token.
func (o *relOptions) words(field string, tokens []string, lastPrefix bool) ir.Expr {
	terms := make([]ir.Expr, len(tokens))
	for i, tok := range tokens {
		if lastPrefix && i == len(tokens)-1 {
			terms[i] = &ir.Search{Mode: ir.SearchPrefix, Field: field, Pattern: tok}
		} else {
			terms[i] = o.word(field, tok)
		}
	}
	return o.join(terms)
}

// join requires every term with an operator of AND, and otherwise as many
// as minimum_should_match asks for, one without it.
func (o *relOptions) join(terms []ir.Expr) ir.Expr {
	if o.and {
		return allOf(terms)
	}
	return atLeast(o.required(len(terms), 1), terms)
}

// required returns how many of optional clauses have to match: what
// minimum_should_match asks for when that is at least one, and otherwise
// least.
func (o *relOptions) required(optional, least int) int {
	if o.minMatch == "" {
		return least
	}
	// The option was checked when it was read.
	if n, err := querystring.MinimumShouldMatch(o.minMatch, optional); err == nil && n > 0 {
		return n
	}
	return least
}

// tokens returns the search of fields for the tokens of a text that is no
// phrase, as the type option says: in each field on its own, or with
// cross_fields each token in any of the fields.
func (o *relOptions) tokens(fields []queryField, tokens []string) ir.Expr {
	each := func(search func(field string) ir.Expr) ir.Expr {
		in := make([]ir.Expr, len(fields))
		for i, f := range fields {
			in[i] = search(f.name())
		}
		return anyOf(in)
	}
	switch o.kind {
	case "phrase":
		return each(func(f string) ir.Expr { return phraseSearch(f, tokens, o.slop, false) })
	case "phrase_prefix":
		return each(func(f string) ir.Expr { return phraseSearch(f, tokens, o.slop, true) })
	case "bool_prefix":
		return each(func(f string) ir.Expr { return o.words(f, tokens, true) })
	case "cross_fields":
		terms := make([]ir.Expr, len(tokens))
		for i, tok := range tokens {
			terms[i] = each(func(f string) ir.Expr { return o.word(f, tok) })
		}
		return o.join(terms)
	}
	return each(func(f string) ir.Expr { return o.words(f, tokens, false) })
}

// anyOf joins predicates with OR, and allOf with AND; each is nil for none.
func anyOf(es []ir.Expr) ir.Expr {
	var out ir.Expr
	for _, e := range es {
		if out == nil {
			out = e
		} else {
			out = &ir.Binary{Op: ir.OpOr, L: out, R: e, T: ir.Bool}
		}
	}
	return out
}

func allOf(es []ir.Expr) ir.Expr { return ir.And(es...) }

// atLeast is true where n of the predicates are.
func atLeast(n int, es []ir.Expr) ir.Expr {
	switch {
	case n <= 1:
		return anyOf(es)
	case n >= len(es):
		return allOf(es)
	}
	return callIR("at_least", append([]ir.Expr{ir.IntLit(int64(n))}, es...)...)
}

// definite returns e where it is TRUE and FALSE elsewhere, also where e is
// unknown, as it is where a field holds no text.
func definite(e ir.Expr) ir.Expr {
	if twoValued(e) {
		return e
	}
	return callIR("coalesce", e, ir.BoolLit(false))
}

// twoValued reports whether e is never NULL.
func twoValued(e ir.Expr) bool {
	switch e := e.(type) {
	case *ir.Search:
		return e.Field == ""
	case *ir.Literal:
		_, ok := e.V.(bool)
		return ok
	case *ir.Unary:
		return e.Op == ir.OpNot && twoValued(e.X)
	case *ir.Binary:
		return (e.Op == ir.OpAnd || e.Op == ir.OpOr) && twoValued(e.L) && twoValued(e.R)
	case *ir.Call:
		switch e.Func.Name {
		case "is_null":
			return true
		case "coalesce":
			return len(e.Args) > 0 && twoValued(e.Args[len(e.Args)-1])
		case "at_least":
			return !slices.ContainsFunc(e.Args[1:], func(a ir.Expr) bool { return !twoValued(a) })
		}
	}
	return false
}

// relevanceText returns the text of a field name or a literal argument.
func relevanceText(e ast.Expr) (string, bool) {
	switch v := e.(type) {
	case *ast.Field:
		return v.Name(), true
	case *ast.Literal:
		return v.Text, v.Kind != ast.LitNull
	}
	return "", false
}
