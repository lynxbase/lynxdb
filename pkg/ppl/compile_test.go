package ppl

import (
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ppl/parser"
)

var update = flag.Bool("update", false, "rewrite golden files")

// TestCompileGolden compiles each query in testdata/compile/*.ppl and
// compares the rendered IR with the .ir golden file next to it.
func TestCompileGolden(t *testing.T) {
	files, err := filepath.Glob("testdata/compile/*.ppl")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("no golden queries")
	}
	for _, f := range files {
		name := strings.TrimSuffix(filepath.Base(f), ".ppl")
		t.Run(name, func(t *testing.T) {
			src, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			var got string
			res, err := Compile(string(src))
			if err != nil {
				got = "ERROR " + err.Error() + "\n"
			} else {
				got = ir.Render(res.Plan)
			}
			golden := strings.TrimSuffix(f, ".ppl") + ".ir"
			if *update {
				if err := os.WriteFile(golden, []byte(got), 0o644); err != nil {
					t.Fatal(err)
				}
				return
			}
			want, err := os.ReadFile(golden)
			if err != nil {
				t.Fatalf("missing golden %s (run with -update): %v", golden, err)
			}
			if got != string(want) {
				t.Errorf("plan mismatch for %s\n--- got\n%s--- want\n%s", src, got, want)
			}
		})
	}
}

// TestUncorrelatedSubqueriesCompile pins subqueries that read only their own
// fields, including through their own source name or alias.
func TestUncorrelatedSubqueriesCompile(t *testing.T) {
	for _, q := range []string{
		"source=outer | where a in [ source=inner | fields b ]",
		"source=logs | where exists [ source=logs | where logs.x = 1 ]",
		"source=outer | where exists [ source=inner as i | where i.c > 10 ]",
		"source=outer | where a = [ source=inner | join left=l right=r on l.k = r.k other | stats max(c) ]",
		"source=outer | eval m = [ source=inner | stats max(c) ] | where m > b",
		"source=outer | stats count() as n by k | where k in [ source=inner | fields k ]",
	} {
		if _, err := Compile(q); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
}

// TestCorrelatedExistsCompile pins equality-correlated EXISTS and NOT EXISTS
// subqueries, including table aliases, search-level exists, and nested
// single-level correlations.
func TestCorrelatedExistsCompile(t *testing.T) {
	for _, q := range []string{
		"source=t1 as a | where exists [ source=t2 | where a.id = id ]",
		"source=t1 as a | where not exists [ source=t2 as b | where a.id = b.id ]",
		"source=otel_logs as a | where a.TraceId != '' AND match(a.Body, 'error failed') | where exists [ source=otel_logs as b | where b.ServiceName = 'payment' AND a.TraceId = b.TraceId ] | stats dc(TraceId)",
		"source=table as t1 exists [ source=table as t2 | where t1.a = t2.a ]",
		"source=table as t1 not exists [ source=table as t2 | where t1.a = t2.a ]",
		"source=a | where exists [ source=b | where exists [ source=c | where b.x = y ] ]",
		"source=t1 as a | where exists [ source=t2 as b | where a.k1 = b.k1 AND a.k2 = b.k2 ]",
		"source=logs | where exists [ source=users | where host = logs.host ] | fields host",
		"source=logs | eval k = 1 | where exists [ source=users | fields u | where u = k ]",
	} {
		if _, err := Compile(q); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
}

func TestCompileErrors(t *testing.T) {
	cases := []struct {
		q    string
		kind ErrorKind
		msg  string
	}{
		{"source=t | where", ErrSyntax, "expected an expression"},
		{"where x > 1", ErrSyntax, "missing source"},
		{"source=t | stats count() by host | where status > 1", ErrSemantic, "field status not found"},
		{"source=t | eval x = 1 + true", ErrType, "not defined"},
		{"source=t | where 'a' = true", ErrType, "cannot compare"},
		{"source=t | where query_string(['body'], 'a AND')", ErrSemantic, "query_string: the query ends where a term should follow at character 6 of the query"},
		{"source=t | where query_string(['body'], '(a OR b')", ErrSemantic, "a parenthesis without its closing one at character 1"},
		{"source=t | where query_string(['body'], 'a \"b')", ErrSemantic, "a phrase without its closing quote at character 3"},
		{"source=t | where query_string(['body'], 'path:/var')", ErrSemantic, "a regular expression without its closing slash"},
		{"source=t | where query_string(['body'], '/a(b/')", ErrSemantic, "/a(b/: regular expression: a parenthesis without its closing one"},
		{"source=t | where query_string(['body'], '/~a/')", ErrSemantic, "the complement ~ is not supported"},
		{"source=t | where query_string(['body'], '/a&b/')", ErrSemantic, "the intersection & is not supported"},
		{"source=t | where query_string(['body'], '/<1-9>/')", ErrSemantic, "the interval <n-m> is not supported"},
		{"source=t | where query_string(['body'], 'a~3')", ErrSemantic, "a~3: the number of edits must be 0, 1 or 2"},
		{"source=t | where query_string('[1 TO 5]')", ErrSemantic, "a range needs a field"},
		{"source=t | where query_string(['body'], 'f:[1 5]')", ErrSemantic, "a range needs TO between its bounds"},
		{"source=t | where query_string(['body'], '_time:[yesterday TO *]')", ErrType, "cannot compare a timestamp"},
		{"source=t | where query_string(['bo*'], 'x')", ErrUnsupportedFeature, "a pattern of field names, bo*, is not supported"},
		{"source=t | where query_string(['body'], 'bo*:x')", ErrSemantic, "unexpected :"},
		{"source=t | where query_string([], 'x')", ErrSemantic, "the list of fields is empty"},
		{"source=t | where query_string(body, 'x')", ErrType, "expects a list of fields and a query, or a query alone"},
		{"source=t | where query_string(['body'], body)", ErrSemantic, "the query must be a constant text"},
		{"source=t | where query_string(['body'], '*tion', allow_leading_wildcard=false)", ErrSemantic, "the pattern *tion starts with a wildcard"},
		{"source=t | where query_string(['body'], 'x', analyzer='standard')", ErrUnsupportedFeature, "the analyzer option is not supported"},
		{"source=t | where query_string(['body'], 'x', fuzzy_max_expansions=10)", ErrUnsupportedFeature, "the fuzzy_max_expansions option is not supported"},
		{"source=t | where query_string(['body'], 'x', time_zone='UTC')", ErrUnsupportedFeature, "the time_zone option is not supported"},
		{"source=t | where query_string(['body'], 'x', flags='AND')", ErrUnsupportedFeature, "the flags option is not supported"},
		{"source=t | where query_string(['body'], 'x', rewrite='top_terms_10')", ErrUnsupportedFeature, "rewrite='top_terms_10' is not supported"},
		{"source=t | where query_string(['body'], 'x', default_operator='xor')", ErrSemantic, "default_operator must be AND or OR"},
		{"source=t | where query_string(['body'], 'x', minimum_should_match='most')", ErrSemantic, "minimum_should_match must be a number of words"},
		{"source=t | where query_string(['body'], 'x', fuzziness=3)", ErrSemantic, "fuzziness must be 0, 1, 2, AUTO or AUTO:low,high"},
		{"source=t | where query_string(['body'], 'x', type='best')", ErrSemantic, "type must be one of best_fields"},
		{"source=t | where query_string(['body'], 'x', phrase_slop=-1)", ErrSemantic, "phrase_slop must be a whole number"},
		{"source=t | where query_string(['body'], 'x', escape='maybe')", ErrSemantic, "escape must be true or false"},
		{"source=t | stats count() by host | where query_string(['body'], 'x')", ErrSemantic, "field body not found"},
		{"source=t | stats count() by host | where query_string(['host'], 'body:x')", ErrSemantic, "field body not found"},
		{"source=t | where simple_query_string(['body'], 'x', flags='AND|BOOST')", ErrSemantic, "flags must be names of operators"},
		{"source=t | where simple_query_string(['body'], 'x', phrase_slop=1)", ErrUnsupportedFeature, "the phrase_slop option is not supported"},
		{"source=t | where multi_match(['body'], 'x', type='cross_fields', fuzziness=1)", ErrSemantic, "fuzziness does not go with type='cross_fields'"},
		{"source=t | where multi_match(['body'], 'x y', type='phrase', fuzziness=1)", ErrSemantic, "fuzziness does not go with type='phrase'"},
		{"source=t | where multi_match(['body'], 'x y', type='phrase_prefix', fuzziness='AUTO')", ErrSemantic, "fuzziness does not go with type='phrase_prefix'"},
		{"source=t | where match(body, 'a b c d e', minimum_should_match='3<abc')", ErrSemantic, "minimum_should_match must be a number of words"},
		{"source=t | where query_string(['body'], 'a b', minimum_should_match='1<50% 4<x')", ErrSemantic, "minimum_should_match must be a number of words"},
		{"source=t | where query_string(['body'], '/a{03,2}/')", ErrSemantic, "a repeat takes counts"},
		{"source=t | where query_string(['body'], '/a|/')", ErrSemantic, "the expression ends where a character should follow"},
		{"source=t | where multi_match(['body'], 'x', max_expansions=5)", ErrUnsupportedFeature, "the max_expansions option is not supported"},
		{"source=t | where multi_match(['body'], 'x', analyzer=default)", ErrUnsupportedFeature, "the analyzer option is not supported"},
		{"source=t | where match_bool_prefix(body, 'x', zero_terms_query='all')", ErrUnsupportedFeature, "the zero_terms_query option is not supported"},
		{"source=t | where match_bool_prefix(1, 'x')", ErrSemantic, "must be a field"},
		{"source=t | where match(body, 'x', fuzziness='AUTO:5,2')", ErrSemantic, "fuzziness must be 0, 1, 2, AUTO or AUTO:low,high"},
		{"source=t | where match(body, 'x', minimum_should_match='')", ErrSemantic, "minimum_should_match must be a number of words"},
		{"source=t | where match_phrase(body, 'x', fuzziness=1)", ErrUnsupportedFeature, "the fuzziness option is not supported"},
		{"source=t | where match_phrase(body, 'a b', slop=-1)", ErrSemantic, "slop must be a whole number"},
		{"source=t | where match_phrase(body, 'a b', slop='two')", ErrSemantic, "slop must be a whole number"},
		{"source=t | where match_phrase_prefix(body, 'a b', slop=2.5)", ErrSemantic, "slop must be a whole number"},
		{"source=t | where match_phrase(body, 'a b', slop=3000000000)", ErrSemantic, "slop must be a whole number"},
		{"source=t | where match(body, 'a b', slop=2)", ErrUnsupportedFeature, "slop option"},
		{"source=t | where match_phrase(body, 'a b', operator='and')", ErrUnsupportedFeature, "operator option"},
		{"source=t | where match_phrase_prefix(body, 'a b', max_expansions=10)", ErrUnsupportedFeature, "max_expansions option"},
		{"source=t | where match(body, 'a', operator='xor')", ErrSemantic, "operator must be AND or OR"},
		{"source=t | where match(1, 'a')", ErrSemantic, "must be a field"},
		{"source=t | stats count() by host | where match(body, 'a')", ErrSemantic, "field body not found"},
		{"source=t | kmeans centroids=3", ErrUnsupportedCommand, "ML Commons"},
		{"source=t | eval x = nosuchfunc(1)", ErrUnsupportedFunction, "unknown function nosuchfunc"},
		{"source=t | eval x = count()", ErrSemantic, "only valid in stats"},
		{"source=t | stats foo(x)", ErrUnsupportedFunction, "unknown aggregation foo"},
		{"source=t | head -1", ErrSyntax, "unexpected"},
		{"source=t | dedup 0 a", ErrSemantic, "greater than 0"},
		{"source=t | rename a* as b", ErrSemantic, "same number of wildcards"},
		{"source=t | where abs('x') > 1", ErrType, "abs"},
		{"source=t earliest=-7x", ErrSemantic, "invalid time modifier"},
		{"source=t | stats count() as c, avg(x) as c", ErrSemantic, "duplicate aggregation name"},
		{"source=t | stats percentile(x, y)", ErrType, "percent must be a number"},
		{"sourCe=0|stAts perCentile(0,A)", ErrType, "percent must be a number"},
		{`source=t | rex field=msg mode=sed "s\\a\\b\\"`, ErrSemantic, "invalid sed expression"},
		{`source=t | rex field=msg mode=sed "s/a/b\\/"`, ErrSemantic, "invalid sed expression"},
		{`source=t | rex field=msg mode=sed "s/a/b/g/"`, ErrSemantic, "invalid sed expression"},
		{`source=t | rex field=msg mode=sed "s/a/b/2"`, ErrUnsupportedFeature, "sed flags \"2\" are not supported"},
		{"source=t | patterns body method=brain", ErrUnsupportedFeature, "patterns method=brain is not supported"},
		{"source=t | patterns body method=BRAIN mode=aggregation", ErrUnsupportedFeature, "patterns method=brain is not supported"},
		{"source=t | eventstats bucket_nullable=false count() by host", ErrUnsupportedFeature, "eventstats bucket_nullable=false is not supported"},
		{"source=t | streamstats count() by host bucket_nullable=false", ErrUnsupportedFeature, "streamstats bucket_nullable=false is not supported"},
		{"source=t | streamstats reset_before=status > 300 count()", ErrUnsupportedFeature, "streamstats reset_before is not supported"},
		{"source=t | streamstats reset_after=(status > 300) count() as n by host", ErrUnsupportedFeature, "streamstats reset_after is not supported"},
		{"source=t | stats earliest(status, event_time) by host", ErrUnsupportedFeature, "earliest ordered by event_time is not supported"},
		{"source=t | eventstats latest(msg, date_add(_time, INTERVAL 1 DAY)) as m", ErrUnsupportedFeature, "latest ordered by an expression is not supported"},
		{"source=outer | eval m = [ source=inner | where outer.b = inner.d | stats max(c) ]", ErrUnsupportedFeature, "correlated subqueries are not supported: the subquery refers to outer.b"},
		{"source=t1 as a | where exists [ source=t2 | where a.id > id ]", ErrUnsupportedFeature, "the subquery refers to a.id of the outer query"},
		{"source=t1 as a | where exists [ source=t2 as b | where a.id = b.id OR b.x = 1 ]", ErrUnsupportedFeature, "the subquery refers to a.id of the outer query"},
		{"source=t1 as a | where exists [ source=t2 as b | where a.id = b.id | stats count() ]", ErrUnsupportedFeature, "outer fields before stats"},
		{"source=outer | where a in [ source=inner | where b > 1 ]", ErrSemantic, "an IN subquery must name the columns it returns"},
		{"source=outer | where a in [ source=inner | fields b, c ]", ErrSemantic, "the IN subquery returns 2 columns for 1 values"},
		{"source=a | where exists [ source=b | where exists [ source=c | where a.x = y ] ]", ErrUnsupportedFeature, "the subquery refers to a.x"},
		{"source=logs | eval lim = 10 | where exists [ source=users | fields owner, n | where n > lim ]", ErrUnsupportedFeature, "the subquery refers to field lim of the outer query"},
		{"source=logs | eval lim = 10 | where host in [ source=users | stats count() by host | sort lim | fields host ]", ErrUnsupportedFeature, "the subquery refers to field lim"},
		{"source=a | eval k = 1 | where exists [ source=b | where exists [ source=c | fields n | where n = k ] ]", ErrUnsupportedFeature, "the subquery refers to field k of the outer query"},
		{"source=outer | where exists [ source=inner | fields c | where a = c ]", ErrSemantic, "field a not found"},
	}
	for _, c := range cases {
		_, err := Compile(c.q)
		if err == nil {
			t.Errorf("%q: expected an error", c.q)
			continue
		}
		pe, ok := AsError(err)
		if !ok {
			t.Errorf("%q: %v is not a PPL error", c.q, err)
			continue
		}
		if pe.Kind != c.kind || !strings.Contains(pe.Error(), c.msg) {
			t.Errorf("%q: got %s %q, want %s containing %q", c.q, pe.Kind, pe.Error(), c.kind, c.msg)
		}
		if pe.Pos.Line < 1 || pe.Pos.Col < 1 {
			t.Errorf("%q: missing position in %v", c.q, pe)
		}
	}
}

// TestDefaultSource pins that a query naming no source compiles with a
// default source as the query that names it, and that errors keep their
// positions in the text as written.
func TestDefaultSource(t *testing.T) {
	opts := parser.Options{DefaultSource: "main"}
	for q, same := range map[string]string{
		"where status >= 500 | stats count()": "source=main | where status >= 500 | stats count()",
		"| where status >= 500":               "source=main | where status >= 500",
		"grace ERROR | stats count()":         "search source=main grace ERROR | stats count()",
		"search grace":                        "search source=main grace",
		"status=500 | head 1":                 "search source=main status=500 | head 1",
		"top=5":                               "search source=main top=5",
		"source=web | head 1":                 "source=web | head 1",
		"explain where x > 1":                 "explain source=main | where x > 1",
		"head 3":                              "source=main | head 3",
		"search tail 3":                       "search source=main tail 3",
		`"tail" 3`:                            `search source=main "tail" 3`,
		"tail=3":                              "search source=main tail=3",
		"error timeout":                       "search source=main error timeout",
		"union [search source=a] [search source=b]": "union [search source=a] [search source=b]",
	} {
		got, err := CompileWith(q, opts)
		if err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		want, err := Compile(same)
		if err != nil {
			t.Fatalf("%s: %v", same, err)
		}
		if ir.Render(got.Plan) != ir.Render(want.Plan) || got.Explain != want.Explain {
			t.Errorf("%s compiles to\n%s\nwant the plan of %s:\n%s", q, ir.Render(got.Plan), same, ir.Render(want.Plan))
		}
	}
	for q, msg := range map[string]string{
		"where status >":                   "line 1, column 15: expected an expression",
		"| tstats count":                   `line 1, column 3: unknown command "tstats"`,
		"| stats count() by":               "line 1, column 19",
		"wher level=ERROR":                 `line 1, column 1: unknown command "wher" (where)`,
		"tail 3":                           `line 1, column 1: unknown command "tail"`,
		"tstats count":                     `line 1, column 1: unknown command "tstats"`,
		"explain wher level=ERROR":         `line 1, column 9: unknown command "wher" (where)`,
		"":                                 "expected a query",
		"where x > 1 | search y":           "search can only be the first command",
		"x | where exists [ where y > 1 ]": "missing source",
	} {
		_, err := CompileWith(q, opts)
		if err == nil || !strings.Contains(err.Error(), msg) {
			t.Errorf("%q: got %v, want an error containing %q", q, err, msg)
		}
	}
	for _, q := range []string{"where x > 1", "tail 3", "wher level=ERROR"} {
		if _, err := Compile(q); err == nil || !strings.Contains(err.Error(), "missing source") {
			t.Errorf("without a default source (%q): got %v, want a missing source error", q, err)
		}
	}
}
