package columnar

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/query"
)

// TestQuerySemantics requires the documented meaning of values of every
// kind in one field, by the columnar executor and by the row operators.
func TestQuerySemantics(t *testing.T) {
	t.Parallel()
	var many []string
	for i := 0; i < 30000; i++ {
		many = append(many, fmt.Sprintf(`{"ts":1,"k":"v%d"}`, i))
	}
	tables := testTables{
		"nums":  tableOf(t, `{"ts":1,"s":"10"}`, `{"ts":2,"s":"9"}`, `{"ts":3,"s":"100"}`),
		"keys":  tableOf(t, `{"ts":1,"a":null,"k":1}`, `{"ts":2,"k":2}`, `{"ts":3,"a":"x","k":3}`),
		"mixed": tableOf(t, `{"ts":1,"x":1}`, `{"ts":2,"x":1.0}`, `{"ts":3,"x":"1"}`, `{"ts":4,"x":"2"}`, `{"ts":5,"x":"10"}`, `{"ts":6,"x":"1z"}`),
		"many":  tableOf(t, many...),
		"lines": tableOf(t, `{"ts":1,"_raw":"req took 10ms"}`, `{"ts":2,"_raw":"req took 9ms"}`, `{"ts":3,"_raw":"req took 100ms"}`,
			`{"ts":4,"_raw":"connection fused"}`, `{"ts":5,"msg":"a fused relay"}`, `{"ts":6,"msg":"defused","tags":["fusedx"]}`),
		"lists": tableOf(t, `{"ts":1,"g":"a","h":"a|||b"}`, `{"ts":2,"g":"a","h":"c"}`, `{"ts":3,"g":"b","h":"a|||b"}`),
	}
	for _, c := range []struct{ text, want string }{
		{`source=nums | eval x = s + 1 | sort ts | fields x`, "x=11; x=10; x=101"},
		{`source=nums | stats sum(s) as x, avg(s) as y, min(s) as lo, max(s) as hi`, "hi=100 lo=9 x=119 y=39.666666666666664"},
		{`source=nums | sort s | fields s`, "s=9; s=10; s=100"},
		{`source=nums | where s > 9 | sort ts | fields s`, "s=10; s=100"},
		{`source=keys | stats count() as c by a | sort a`, "a=<null> c=2; a=x c=1"},
		{`source=mixed | stats dc(x) as d, count() as c by x | sort x`, "c=2 d=1 x=1; c=1 d=1 x=1; c=1 d=1 x=2; c=1 d=1 x=10; c=1 d=1 x=1z"},
		{`source=mixed | sort x, ts | fields ts`, "ts=1; ts=2; ts=3; ts=4; ts=5; ts=6"},
		{`source=mixed | where x = 1 | stats count() as c`, "c=3"},
		{`source=many | stats dc(k) as d`, "d=30000"},
		{`source=lines | rex field=_raw "took (?<ms>\d+)ms" | stats avg(ms) as a`, "a=39.666666666666664"},
		{`source=lines | rex field=_raw "took (?<ms>\d+)ms" | where ms > 9 | sort ts | fields ms`, "ms=10; ms=100"},
		{`source=lines *fused | sort ts | fields ts`, "ts=4; ts=5; ts=6"},
		{`source=lines fus* | sort ts | fields ts`, "ts=4; ts=5; ts=6"},
		{`source=lists | stats list(h) as l, values(h) as v, take(h, 1) as t by g | sort g`,
			`g=a l=["a|||b","c"] t=["a|||b"] v=["a|||b","c"]; g=b l=["a|||b"] t=["a|||b"] v=["a|||b"]`},
		{`source=lists | eventstats values(h) as v by g | sort ts | fields v`, `v=["a|||b","c"]; v=["a|||b","c"]; v=["a|||b"]`},
		{`source=lists | sort ts | streamstats list(h) as l | fields l`, `l=["a|||b"]; l=["a|||b","c"]; l=["a|||b","c","a|||b"]`},
	} {
		compiled, err := query.Compile(c.text)
		if err != nil {
			t.Fatalf("%s: %v", c.text, err)
		}
		for _, rows := range []bool{false, true} {
			res, err := Run(context.Background(), compiled.Plan, tables, Options{Now: testNow, rows: rows})
			if err != nil {
				t.Fatalf("%s: %v", c.text, err)
			}
			if got := render(res.Maps(), "_time"); got != c.want {
				t.Errorf("%s (row operators %v)\n got  %s\n want %s", c.text, rows, got, c.want)
			}
		}
	}
}

// TestRexSed requires rex mode=sed to replace the first match without g and
// every match with g, with \1 to \9 numbered as the groups of the regex, by
// the columnar executor and by the row operators.
func TestRexSed(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ raw, script, want string }{
		{"a(x)b foo123 tail", `s/foo/bar/`, "a(x)b bar123 tail"},
		{"a(x)b foo123 tail", `s/\(x\)/y/`, "ayb foo123 tail"},
		{"a(x)b foo123 tail", `s/(?:foo)/bar/`, "a(x)b bar123 tail"},
		{"a(x)b foo123 tail", `s/(foo)([0-9]+)/\2-\1/`, "a(x)b 123-foo tail"},
		{"a(x)b foo123 tail", `s/(foo)([0-9]+)/\2-\1/g`, "a(x)b 123-foo tail"},
		{"price 123 total", `s/(?i)PRICE/cost/`, "cost 123 total"},
		{"k=v1 j=v2", `s/(?P<key>\w)=(?<val>\w+)/\2=\1/`, "v1=k j=v2"},
		{"k=v1 j=v2", `s/(?P<key>\w)=(?<val>\w+)/\2=\1/g`, "v1=k v2=j"},
		{"aaa", `s/a/b/`, "baa"},
		{"aaa", `s/a/b/g`, "bbb"},
		{"abc", `s/^a/b/`, "bbc"},
		{"abc", `s/c$/d/`, "abd"},
		{"abc", `s/z/y/`, "abc"},
		{"abc", `s/x*/-/`, "-abc"},
		{"abc", `s/x*/-/g`, "-a-b-c-"},
		{"foo1\nfoo2", `s/foo/bar/`, "bar1\nfoo2"},
		{"foo1\nfoo2", `s/o\d$/x/`, "foo1\nfox"},
		{"a/b c", `s#/#-#`, "a-b c"},
		{"price 123 total", `s/123/$USD/g`, "price $USD total"},
		{"price 123 total", `s/123/$5/g`, "price $5 total"},
		{"price 123 total", `s/123/$/`, "price $ total"},
		{"price 123 total", `s/(\d+)/\1$/`, "price 123$ total"},
		{"price 123 total", `s/123/\$/`, "price $ total"},
		{"price 123 total", `s/123/a\\b/`, `price a\b total`},
		{"price 123 total", `s/123/\\1/`, `price \1 total`},
		{"GET /api/v1/items 200", `s/\/api/\/v2/`, "GET /v2/v1/items 200"},
		{"a|b c", `s|a\|b|X|`, "X c"},
		{"axb.c", `s.\..-.`, "axb-c"},
		{"a/b c", `s#/#\##g`, "a#b c"},
		{"a2b", `s$2$\$$`, "a$b"},
	} {
		doc, err := json.Marshal(map[string]any{"ts": 1, "_raw": c.raw})
		if err != nil {
			t.Fatal(err)
		}
		tables := testTables{"lines": tableOf(t, string(doc))}
		text := `source=lines | rex field=_raw mode=sed "` + strings.ReplaceAll(c.script, `\`, `\\`) + `" | fields _raw`
		for _, rows := range []bool{false, true} {
			if got := runSemantics(t, tables, text, rows); got != "_raw="+c.want {
				t.Errorf("%q on %q (row operators %v)\n got  %s\n want _raw=%s", c.script, c.raw, rows, got, c.want)
			}
		}
	}

	tables := testTables{"lines": tableOf(t, `{"ts":1,"other":1}`)}
	for _, rows := range []bool{false, true} {
		text := `source=lines | rex field=_raw mode=sed "s/a/b/" | eval n = isnull(_raw) | fields n`
		if got := runSemantics(t, tables, text, rows); got != "n=true" {
			t.Errorf("a null field (row operators %v): got %s, want n=true", rows, got)
		}
	}
}

// TestTopRareNullGroups requires top and rare with by to keep at most N rows
// of each group, a NULL by value forming a group of its own, and dedup
// keepempty=true to keep passing every row with a NULL key, by the columnar
// executor and by the row operators.
func TestTopRareNullGroups(t *testing.T) {
	t.Parallel()
	tables := testTables{"hits": tableOf(t,
		`{"ts":1,"dc":"eu","host":"web","status":200}`,
		`{"ts":2,"dc":"eu","host":"web","status":200}`,
		`{"ts":3,"dc":"eu","host":"web","status":404}`,
		`{"ts":4,"dc":"eu","host":null,"status":201}`,
		`{"ts":5,"dc":"eu","status":201}`,
		`{"ts":6,"dc":"eu","status":500}`,
		`{"ts":7,"status":503}`,
		`{"ts":8,"status":504}`)}
	for _, c := range []struct{ text, want string }{
		{`source=hits | top 1 status by host`, "count=2 host=<null> status=201; count=2 host=web status=200"},
		{`source=hits | rare 1 status by host`, "count=1 host=<null> status=500; count=1 host=web status=404"},
		{`source=hits | top 2 status by host`,
			"count=2 host=<null> status=201; count=1 host=<null> status=500; count=2 host=web status=200; count=1 host=web status=404"},
		{`source=hits | top 1 status by dc, host`,
			"count=1 dc=<null> host=<null> status=503; count=2 dc=eu host=<null> status=201; count=2 dc=eu host=web status=200"},
		{`source=hits | top 1 showperc=true status by host`,
			"count=2 host=<null> percent=40 status=201; count=2 host=web percent=66.67 status=200"},
		{`source=hits | top 1 usenull=false status by host`, "count=2 host=web status=200"},
		{`source=hits | sort ts | dedup host keepempty=true | fields ts`, "ts=1; ts=4; ts=5; ts=6; ts=7; ts=8"},
		{`source=hits | sort ts | dedup host | fields ts`, "ts=1"},
	} {
		for _, rows := range []bool{false, true} {
			if got := runSemantics(t, tables, c.text, rows); got != c.want {
				t.Errorf("%s (row operators %v)\n got  %s\n want %s", c.text, rows, got, c.want)
			}
		}
	}
}

func runSemantics(t *testing.T, tables testTables, text string, rows bool) string {
	t.Helper()
	compiled, err := query.Compile(text)
	if err != nil {
		t.Fatalf("%s: %v", text, err)
	}
	res, err := Run(context.Background(), compiled.Plan, tables, Options{Now: testNow, rows: rows})
	if err != nil {
		t.Fatalf("%s: %v", text, err)
	}

	return render(res.Maps(), "_time")
}

// TestReplaceReplacement requires $N, ${N} and \N in the replacement of
// replace() to insert a group, \$ a dollar sign and \\ a backslash, whether
// the replacement is a constant or a field, by the columnar executor and by
// the row operators.
func TestReplaceReplacement(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ repl, want string }{
		{`<$1>`, "price <123> total"},
		{`<\1>`, "price <123> total"},
		{`${1}5`, "price 1235 total"},
		{`\$USD`, "price $USD total"},
		{`$$`, "price $ total"},
		{`5$`, "price 5$ total"},
		{`a\\b`, `price a\b total`},
		{`\\1`, `price \1 total`},
		{`\x`, `price \x total`},
	} {
		doc, err := json.Marshal(map[string]any{"ts": 1, "_raw": "price 123 total", "r": c.repl})
		if err != nil {
			t.Fatal(err)
		}
		tables := testTables{"lines": tableOf(t, string(doc))}
		constant := `"` + strings.ReplaceAll(c.repl, `\`, `\\`) + `"`
		for _, repl := range []string{constant, "r"} {
			text := `source=lines | eval x = replace(_raw, "(\\d+)", ` + repl + `) | fields x`
			for _, rows := range []bool{false, true} {
				if got := runSemantics(t, tables, text, rows); got != "x="+c.want {
					t.Errorf("%s (row operators %v)\n got  %s\n want x=%s", text, rows, got, c.want)
				}
			}
		}
	}
}

// TestLikeAndILikeCaseSensitivity requires LIKE and like() to match case by
// default, and ILIKE, ilike(), and like(..., false) to ignore case, across
// filter and eval positions on both executors.
func TestLikeAndILikeCaseSensitivity(t *testing.T) {
	t.Parallel()
	tables := testTables{
		"urls": tableOf(t,
			`{"ts":1,"k":1,"url":"https://google.com/search","host":"web-01"}`,
			`{"ts":2,"k":2,"url":"https://Google.com/search","host":"WEB-02"}`,
			`{"ts":3,"k":3,"url":"https://GOOGLE.com/search","host":"api-01"}`,
		),
	}
	for _, c := range []struct{ text, want string }{
		{`source=urls | where url LIKE '%google%' | sort k | fields k`, "k=1"},
		{`source=urls | where url ILIKE '%google%' | sort k | fields k`, "k=1; k=2; k=3"},
		{`source=urls | where like(url, '%google%') | sort k | fields k`, "k=1"},
		{`source=urls | where like(url, '%google%', true) | sort k | fields k`, "k=1"},
		{`source=urls | where like(url, '%google%', false) | sort k | fields k`, "k=1; k=2; k=3"},
		{`source=urls | where ilike(url, '%google%') | sort k | fields k`, "k=1; k=2; k=3"},
		{`source=urls | where url LIKE 'https://google%' | sort k | fields k`, "k=1"},
		{`source=urls | where url ILIKE 'https://google%' | sort k | fields k`, "k=1; k=2; k=3"},
		{`source=urls | where not like(url, '%google%') | sort k | fields k`, "k=2; k=3"},
		{`source=urls | where not ilike(url, '%google%') | sort k | fields k`, ""},
		{`source=urls | eval a = (url LIKE '%google%'), b = (url ILIKE '%google%'), c = like(url, '%google%'), d = ilike(url, '%google%'), e = like(url, '%google%', false) | sort k | fields k, a, b, c, d, e`,
			"a=true b=true c=true d=true e=true k=1; a=false b=true c=false d=true e=true k=2; a=false b=true c=false d=true e=true k=3"},
		{`search source=urls host=web-* | sort k | fields k`, "k=1; k=2"},
		{`search source=urls host=WEB-* | sort k | fields k`, "k=1; k=2"},
	} {
		for _, rows := range []bool{false, true} {
			if got := runSemantics(t, tables, c.text, rows); got != c.want {
				t.Errorf("%s (row operators %v)\n got  %s\n want %s", c.text, rows, got, c.want)
			}
		}
	}
}
