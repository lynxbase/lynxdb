package columnar

import (
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/query"
)

// Compare with indexes that never held the denied data, including rows
// whose join key matches an allowed event in another index.
func TestRestrictionAgreement(t *testing.T) {
	t.Parallel()
	raw := testTables{
		"a": tableOf(t,
			`{"ts":1700000001000000,"team":"blue","k":"x","card":"pinsecret 4111","user":{"email":"pinsecret","name":"ok"},"num":4111,"tags":["pinsecret"]}`,
			`{"ts":1700000002000000,"team":"red","k":"y","private":"denied"}`,
			`{"ts":1700000003000000,"team":"blue","k":"z","card":4111}`),
		"b": tableOf(t,
			`{"ts":1700000004000000,"team":"blue","k":"x","name":"public","card":"pinsecret"}`,
			`{"ts":1700000005000000,"team":"red","k":"z","name":"denied"}`),
	}
	clean := testTables{
		"a": tableOf(t, `{"ts":1700000001000000,"k":"x","user":{"name":"ok"}}`, `{"ts":1700000003000000,"k":"z"}`),
		"b": tableOf(t, `{"ts":1700000004000000,"k":"x","name":"public"}`),
	}
	policy, err := (query.Policy{}).Narrow("team='blue'", []string{"team", "card", "user.email", "num*", "tags"})
	if err != nil {
		t.Fatal(err)
	}
	queries := []string{
		"makeresults | eval card=1",
		"describe a",
		"multisearch [search source=a] [search source=b]",
		"| union [search source=a] [search source=b]",
		"source=a",
		"source=a pinsecret",
		"source=a 4111",
		"source=a pinse*",
		"source=a \"pinsecret 4111\"",
		"source=a *nsec*",
		"source=a card=4111",
		"source=a ok",
		"source=a card!=4111",
	}
	for _, cmd := range []string{
		"fields *",
		"fields card",
		"fields user",
		"table *",
		"rename card as cc",
		"eval cc=card",
		"eval cc=json_extract(user,'$.email')",
		"spath input=user path=email output=cc",
		"flatten user",
		"stats count() by card",
		"stats count()",
		"stats dc(card)",
		"stats values(card)",
		"timechart span=1h count() by card",
		"chart count() by card",
		"eventstats count(card) as n",
		"streamstats count(card) as n",
		"top card",
		"rare card",
		"dedup card",
		"sort card",
		"parse card '(?<cc>.*)'",
		"rex field=card \"(?<cc>.*)\"",
		"expand tags as tag",
		"fillnull with 'none' in card",
		"fields k,card | transpose",
		"addtotals",
		"regex card='pin.*'",
		"append [search source=b]",
		"appendcol [stats count() as n]",
		"appendpipe [stats count() as n]",
		"lookup b k OUTPUT name",
		"where k in [source=b | fields k]",
		"where k not in [source=b | fields k]",
		"where exists [source=b | where k='z']",
		"where k = [source=b | fields k]",
		"where k in [source=b | where k in [source=a | fields k] | fields k]",
	} {
		queries = append(queries, "source=a | "+cmd)
	}
	for _, kind := range []string{"inner", "left", "right", "full", "left semi", "left anti"} {
		queries = append(queries, "source=a | "+kind+" join left=l right=r on l.k=r.k b")
	}
	queries = append(queries, "source=a | cross join b")
	for _, src := range queries {
		t.Run(src, func(t *testing.T) {
			run := func(p query.Policy, tables testTables, o Options) []string {
				t.Helper()
				c, err := p.Compile(src)
				if err != nil {
					t.Fatal(err)
				}
				o.Now = testNow
				o.Workers = 1
				res, err := Run(t.Context(), c.Plan, tables, o)
				if err != nil {
					t.Fatal(err)
				}
				if p.Active() && len(res.Warnings) > 0 {
					t.Fatal(res.Warnings)
				}
				rows := shownRows(res.Maps())
				if !ordered(c.Plan.Root) {
					slices.Sort(rows)
				}
				return rows
			}
			want := run(query.Policy{}, clean, Options{rows: true})
			for _, opts := range []Options{{}, {rows: true}, {scanText: true}, {noValueSet: true}} {
				if got := run(policy, raw, opts); !slices.Equal(got, want) {
					t.Fatalf("%+v got %q want %q", opts, got, want)
				}
			}
		})
	}
}

func TestRestrictionMissingAndLayers(t *testing.T) {
	t.Parallel()
	tables := testTables{"a": tableOf(t, `{"ts":1700000001000000,"card":"blue"}`, `{"ts":1700000002000000}`)}
	for _, filter := range []string{"card!='red'", "not(card='red')", "card not in ('red')", "card < 'red'", "card like 'b%'"} {
		p, err := (query.Policy{}).Narrow(filter, []string{"card"})
		if err != nil {
			t.Fatal(err)
		}
		for _, inner := range []bool{false, true} {
			if inner {
				p, err = p.Narrow("card='blue'", nil)
				if err != nil {
					t.Fatal(err)
				}
			}
			c, err := p.Compile("source=a")
			if err != nil {
				t.Fatal(err)
			}
			res, err := Run(t.Context(), c.Plan, tables, Options{})
			if err != nil {
				t.Fatal(err)
			}
			if inner && res.Len() != 0 || !inner && res.Len() != 1 || strings.Contains(render(res.Maps()), "blue") {
				t.Errorf("%s inner=%t: %v", filter, inner, res.Maps())
			}
		}
	}
}

func TestRestrictedVariants(t *testing.T) {
	t.Parallel()
	tables := testTables{"a": tableWithColumns(t, 2, `{"ts":1700000001000000,"items":[{"secret":"privateword","ok":"publicword"}],"user.email":"privateword","user.id":"visible","card":4111,"other":{"pin":"privateword","name":"kept"}}`)}
	p, err := (query.Policy{}).Narrow("", []string{"items.secret", "user.*", "card", "other.pin"})
	if err != nil {
		t.Fatal(err)
	}
	for _, src := range []string{"source=a", "source=a privateword", "source=a | fields _rest,items", "source=a | expand items as item", "source=a | eval x=json_extract(_rest,'$.other')", "source=a publicword"} {
		c, err := p.Compile(src)
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range []Options{{}, {rows: true}} {
			res, err := Run(t.Context(), c.Plan, tables, o)
			if err != nil {
				t.Fatal(err)
			}
			got := strings.Join(shownRows(res.Maps()), " ")
			if src == "source=a" && (!strings.Contains(got, "kept") || !strings.Contains(got, "_rest")) {
				t.Fatal(got)
			}
			if strings.Contains(got, "privateword") || strings.Contains(got, "4111") || strings.Contains(got, "user.id") || (src == "source=a privateword") != (res.Len() == 0) {
				t.Fatalf("%s: %s", src, got)
			}
		}
	}
}

func TestRestrictedPartitionedSubquery(t *testing.T) {
	old := valueSetCardinalityThreshold
	valueSetCardinalityThreshold = 1
	defer func() { valueSetCardinalityThreshold = old }()
	tables := testTables{
		"a": tableOf(t,
			`{"ts":1700000001000000,"team":"blue","k":"a"}`,
			`{"ts":1700000002000000,"team":"blue","k":"b"}`,
			`{"ts":1700000003000000,"team":"blue","k":"c"}`,
			`{"ts":1700000004000000,"team":"red","k":"d"}`),
		"b": tableOf(t,
			`{"ts":1700000001000000,"team":"blue","k":"a"}`,
			`{"ts":1700000002000000,"team":"blue","k":"b"}`,
			`{"ts":1700000003000000,"team":"red","k":"c"}`,
			`{"ts":1700000004000000,"team":"blue","k":"d"}`),
	}
	p, err := (query.Policy{}).Narrow("team='blue'", []string{"team"})
	if err != nil {
		t.Fatal(err)
	}
	c, err := p.Compile("source=a | where k in [source=b | fields k] | fields k")
	if err != nil {
		t.Fatal(err)
	}
	res, err := Run(t.Context(), c.Plan, tables, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Len() != 2 || res.Values("k")[0].AsString() != "b" || res.Values("k")[1].AsString() != "a" {
		t.Fatal(res.Maps())
	}
}

func TestRestrictedPage(t *testing.T) {
	t.Parallel()
	db, err := Open(testConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := appendTo(db, "a", []byte(`{"ts":1700000001000000,"team":"blue","k":"first"}
{"ts":1700000002000000,"team":"blue","k":"second"}
{"ts":1700000003000000,"team":"red","k":"denied"}
`)); err != nil {
		t.Fatal(err)
	}
	p, err := (query.Policy{}).Narrow("team='blue'", []string{"team"})
	if err != nil {
		t.Fatal(err)
	}
	c, err := p.Compile("source=a")
	if err != nil {
		t.Fatal(err)
	}
	for _, accept := range []bool{true, false} {
		res, err := db.QueryPage(t.Context(), c.Plan, Options{}, 1, func() bool { return accept })
		if err != nil {
			t.Fatal(err)
		}
		total, _ := res.Total()
		rows := render(res.Maps())
		if total != 2 || accept != (res.Len() == 1) || !strings.Contains(rows, "second") ||
			strings.Contains(rows, "denied") || strings.Contains(rows, "team") {
			t.Fatalf("accept=%t total=%d rows=%s", accept, total, rows)
		}
	}
}
