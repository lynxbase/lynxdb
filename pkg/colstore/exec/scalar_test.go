package exec_test

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func float(path string) *exec.Expr { return exec.Col(path, vec.KindFloat) }

// scalarExprs returns expressions of every scalar function over the
// synthetic documents, by name.
func scalarExprs() []exec.Named {
	n, x, big, score := anyOf("n"), num("nested.x"), anyOf("big"), anyOf("score")
	msg, kind, coll, user := anyOf("msg"), str("kind"), anyOf("coll"), str("user")

	return []exec.Named{
		named("any plus int", exec.Add(n, exec.Int(3))),
		named("any times float", exec.Mul(n, exec.Float(1.5))),
		named("float minus int", exec.Sub(score, x)),
		named("int over any", exec.Div(big, n)),
		named("float over float", exec.Div(score, exec.Sub(float("n"), exec.Float(10.5)))),
		named("mod", exec.Mod(num("big"), exec.Add(x, exec.Int(-3)))),
		named("nested ints", exec.Add(cast(ir.Float, exec.Mul(x, num("id"))), exec.Float(0.5))),
		named("joined", exec.Add(kind, coll)),
		named("abs", fn("abs", exec.Sub(n, exec.Int(50)))),
		named("abs of float", fn("abs", exec.Sub(score, exec.Float(500)))),
		named("round", fn("round", score)),
		named("round to digits", fn("round", exec.Div(score, exec.Int(7)), exec.Int(2))),
		named("round to tens", fn("round", n, exec.Int(-1))),
		named("floor", fn("floor", exec.Div(score, exec.Float(-3)))),
		named("ceil", fn("ceil", exec.Div(score, exec.Int(3)))),
		named("floor of any", fn("floor", n)),
		named("sqrt", fn("sqrt", exec.Sub(n, exec.Int(40)))),
		named("ln", fn("ln", exec.Sub(score, exec.Int(100)))),
		named("log", fn("log", score)),
		named("log to base", fn("log", n, exec.Int(2))),
		named("exp", fn("exp", exec.Div(n, exec.Float(10)))),
		named("pow", fn("pow", x, exec.Int(3))),
		named("pow of any", fn("pow", exec.Sub(n, exec.Int(30)), exec.Float(0.5))),
		named("trim", fn("trim", fn("concat", exec.Str(" \t"), msg, exec.Str("  ")))),
		named("trim characters", fn("trim", msg, exec.Str("gdtme "))),
		named("trim left", fn("ltrim", coll, exec.Str("fedg."))),
		named("trim right", fn("rtrim", fn("concat", coll, exec.Str("\n")))),
		named("index of", exec.IndexOf(msg, exec.Str("o"))),
		named("index of any", exec.IndexOf(exec.Add(exec.Str("né "), coll), n)),
		named("bin time", exec.Bin(exec.Time(), exec.Int(60_000_000_000))),
		named("bin float", exec.Bin(score, exec.Float(2.5))),
		named("bin any", exec.Bin(n, x)),
		named("to int", cast(ir.Int, n)),
		named("to int of text", cast(ir.Int, fn("substring", user, exec.Int(1)))),
		named("to float", cast(ir.Float, n)),
		named("to string", cast(ir.String, n)),
		named("to string of float", cast(ir.String, score)),
		named("to bool", cast(ir.Bool, n)),
		named("if", exec.If(exec.Gt(n, exec.Int(50)), exec.Str("high"), cast(ir.String, x))),
		named("if of flag", exec.If(anyOf("flag"), n, score)),
		named("case", exec.Case(exec.Lt(n, exec.Int(10)), exec.Str("low"), exec.Lt(n, exec.Float(60.5)), exec.Int(1), exec.Eq(coll, exec.Str("feed.post")), kind)),
		named("case with default", exec.Case(fn("like", msg, exec.Str("good%"), exec.Bool(true)), exec.Int(1), exec.Int(0))),
		named("coalesce", exec.Coalesce(anyOf("op"), msg, exec.Str("none"))),
		named("coalesce numbers", exec.Coalesce(num("n"), float("n"), x)),
		named("nullif", nullIf(kind, exec.Str("commit"))),
		named("nullif numbers", nullIf(n, exec.Float(5))),
		named("exists", exists(n)),
		named("exists typed", exists(num("n"))),
		named("is null", exec.IsNull(n)),
		named("is missing", exec.IsMissing(n)),
		named("type", fn("typeof", n)),
		named("type of tags", fn("typeof", anyOf("tags"))),
		named("type of sum", fn("typeof", exec.Add(n, x))),
		named("length", fn("length", msg)),
		named("length of kind", fn("length", kind)),
		named("lower", fn("lower", msg)),
		named("upper", fn("upper", coll)),
		named("substr", fn("substring", msg, exec.Int(2), exec.Int(5))),
		named("substr from end", fn("substring", user, exec.Int(-2))),
		named("substr by column", fn("substring", msg, x, x)),
		named("concat", fn("concat", kind, exec.Str("/"), exec.Coalesce(coll, exec.Str("-")), exec.Str("/"), user)),
		named("concat with a number", fn("concat", kind, cast(ir.String, x))),
		named("starts with", fn("like", coll, exec.Str("feed.%"), exec.Bool(true))),
		named("ends with", fn("like", msg, exec.Str("%e"), exec.Bool(true))),
		named("replace", fn("regexp_replace", msg, exec.Str("o"), exec.Str("00"))),
		named("replace in keys", fn("regexp_replace", fn("upper", coll), exec.Str(`\.`), exec.Str(""))),
		named("upper of lower", fn("upper", fn("substring", fn("lower", kind), exec.Int(0), exec.Int(3)))),
		named("compare", exec.Le(exec.Mul(n, exec.Int(2)), score)),
		named("compare strings", exec.Lt(kind, user)),
		named("logic", exec.Or(exec.And(exec.Gt(n, exec.Int(20)), exec.Lt(score, exec.Float(500))), exec.Not(anyOf("flag")))),
		named("match", exec.Match(fn("lower", msg), tokenfilter.Word("good"))),
		named("hour", exec.HourOfDay(exec.Time())),
	}
}

func TestScalarFunctions(t *testing.T) {
	t.Parallel()
	exprs := scalarExprs()
	n := 2500
	if raceDetector {
		n = 640
	}
	for _, e := range exprs {
		t.Run(e.Name, func(t *testing.T) {
			t.Parallel()
			filter := exec.Gt(num("id"), exec.Int(int64(n*7/25)))
			row := []exec.Named{named("id", num("id")), named("v", e.Expr)}
			count := []exec.Agg{{Name: "rows", Func: exec.Count}}
			aggs := []exec.Agg{count[0], {Name: "values", Func: exec.Count, Arg: e.Expr}, {Name: "distinct", Func: exec.CountDistinct, Arg: e.Expr},
				{Name: "sum", Func: exec.Sum, Arg: exec.Coalesce(cast(ir.Float, e.Expr), cast(ir.Float, fn("length", cast(ir.String, e.Expr))))}}
			plans := map[string]exec.Node{
				"rows":          &exec.Sort{Input: &exec.Project{Input: &exec.Scan{}, Exprs: row}, By: []exec.Order{{Column: "id"}}},
				"filtered rows": &exec.Sort{Input: &exec.Project{Input: &exec.Scan{Filter: filter}, Exprs: row}, By: []exec.Order{{Column: "id"}}},
				"key":           &exec.Aggregate{Input: &exec.Scan{}, Keys: []exec.Named{named("v", e.Expr)}, Aggs: count},
				"filtered keys": &exec.Aggregate{Input: &exec.Scan{Filter: filter}, Keys: []exec.Named{named("kind", anyOf("kind")), named("v", e.Expr)}, Aggs: count},
				"argument":      &exec.Aggregate{Input: &exec.Scan{}, Keys: keys("kind"), Aggs: aggs},
				"all arguments": &exec.Aggregate{Input: &exec.Scan{Filter: filter}, Aggs: aggs},
				"filter":        &exec.Aggregate{Input: &exec.Scan{Filter: e.Expr}, Keys: keys("kind"), Aggs: count},
				"negated":       &exec.Aggregate{Input: &exec.Scan{Filter: exec.And(filter, exec.Not(e.Expr))}, Aggs: count},
				"compared":      &exec.Aggregate{Input: &exec.Scan{Filter: exec.Ge(cast(ir.String, e.Expr), exec.Str("c"))}, Aggs: count},
			}
			for name, plan := range plans {
				_, sorted := plan.(*exec.Sort)
				t.Run(name, func(t *testing.T) { checkLayouts(t, n, plan, sorted) })
			}
		})
	}
}

func TestPresenceFilters(t *testing.T) {
	t.Parallel()
	count := []exec.Agg{{Name: "rows", Func: exec.Count}}
	for _, path := range []string{"n", "kind", "op", "msg", "flag", "tags", "nope", "nested", "nested.x"} {
		for name, e := range map[string]*exec.Expr{
			"exists": exists(anyOf(path)), "null": exec.IsNull(anyOf(path)), "missing": exec.IsMissing(anyOf(path)),
			"exists as int": exists(num(path)), "missing as string": exec.IsMissing(str(path)), "null as int": exec.IsNull(num(path)),
		} {
			for filter, f := range map[string]*exec.Expr{"alone": e, "negated": exec.Not(e),
				"with others": exec.And(exec.Gt(num("id"), exec.Int(300)), exec.Or(e, exec.Eq(str("kind"), exec.Str("identity"))))} {
				t.Run(fmt.Sprintf("%s/%s/%s", path, name, filter), func(t *testing.T) {
					checkLayouts(t, 2500, &exec.Aggregate{Input: &exec.Scan{Filter: f}, Keys: keys("kind"), Aggs: count}, false)
				})
			}
		}
	}
}

func TestScalarFunctionsOverAggregates(t *testing.T) {
	t.Parallel()
	agg := &exec.Aggregate{Input: &exec.Scan{}, Keys: keys("kind", "coll"), Aggs: []exec.Agg{
		{Name: "rows", Func: exec.Count}, {Name: "total", Func: exec.Sum, Arg: anyOf("n")}, {Name: "top", Func: exec.Max, Arg: anyOf("score")}}}
	plan := &exec.Sort{Input: &exec.Project{Input: agg, Exprs: []exec.Named{
		named("kind", anyOf("kind")),
		named("coll", anyOf("coll")),
		named("label", fn("concat", fn("upper", anyOf("kind")), exec.Str(":"), exec.Coalesce(anyOf("coll"), exec.Str("-")))),
		named("share", exec.Div(cast(ir.Float, anyOf("total")), cast(ir.Float, anyOf("rows")))),
		named("size", exec.Case(exec.Gt(anyOf("rows"), exec.Int(100)), exec.Str("big"), exec.Gt(anyOf("rows"), exec.Int(10)), exec.Str("mid"), exec.Str("small"))),
		named("bucket", exec.Bin(anyOf("top"), exec.Int(100))),
		named("typed", fn("typeof", anyOf("total"))),
		named("none", exec.IsMissing(anyOf("coll"))),
	}}, By: []exec.Order{{Column: "kind"}, {Column: "coll"}}}
	checkLayouts(t, 2500, plan, true)
}

func TestNullAndMissingKeys(t *testing.T) {
	t.Parallel()
	var docs [][]byte
	for i := 0; i < 900; i++ {
		switch i % 9 {
		case 0, 1:
			docs = append(docs, []byte(fmt.Sprintf(`{"id":%d,"k":"a"}`, i)))
		case 2, 3, 4:
			docs = append(docs, []byte(fmt.Sprintf(`{"id":%d,"k":null}`, i)))
		default:
			docs = append(docs, []byte(fmt.Sprintf(`{"id":%d}`, i)))
		}
	}
	rows := referenceRows(t, docs, "")
	count := []exec.Agg{{Name: "rows", Func: exec.Count}}
	upper := fn("upper", anyOf("k"))
	cases := []struct {
		name string
		plan exec.Node
		want string
	}{
		{"a path", &exec.Aggregate{Input: &exec.Scan{}, Keys: keys("k"), Aggs: count}, `["a" | 200 null | 700]`},
		{"a path as strings", &exec.Aggregate{Input: &exec.Scan{}, Keys: []exec.Named{named("k", str("k"))}, Aggs: count}, `["a" | 200 null | 700]`},
		{"a function", &exec.Aggregate{Input: &exec.Scan{}, Keys: []exec.Named{named("k", upper)}, Aggs: count}, `["A" | 200 null | 700]`},
		{"null function", &exec.Aggregate{Input: &exec.Scan{Filter: exec.IsNull(upper)}, Aggs: count}, `[700]`},
		{"missing function", &exec.Aggregate{Input: &exec.Scan{Filter: exec.IsMissing(upper)}, Aggs: count}, `[0]`},
		{"present function", &exec.Aggregate{Input: &exec.Scan{Filter: exists(upper)}, Aggs: count}, `[900]`},
		{"null path", &exec.Aggregate{Input: &exec.Scan{Filter: exec.IsNull(anyOf("k"))}, Aggs: count}, `[300]`},
		{"missing path", &exec.Aggregate{Input: &exec.Scan{Filter: exec.IsMissing(anyOf("k"))}, Aggs: count}, `[400]`},
		{"kinds", &exec.Aggregate{Input: &exec.Scan{}, Keys: []exec.Named{named("t", fn("typeof", anyOf("k"))), named("u", fn("typeof", upper))}, Aggs: count},
			`["null" | "null" | 700 "string" | "string" | 200]`},
	}
	for _, blockRows := range []int{64, 1 << 16} {
		tbl := buildTable(t, docs, "", layout{blockRows: blockRows, parts: 2})
		snap := tbl.Snapshot()
		for _, c := range cases {
			t.Run(fmt.Sprintf("%s/%d", c.name, blockRows), func(t *testing.T) {
				res := check(t, snap, rows, c.plan, false, 3)
				got := resultRows(res)
				sort.Strings(got)
				if fmt.Sprint(got) != c.want {
					t.Fatalf("got %v, want %s", got, c.want)
				}
			})
		}
		snap.Release()
	}
}

// TestTotalsOverGroups covers the share of each group in the total of a
// column, over the groups that pass the filter above the aggregate.
func TestTotalsOverGroups(t *testing.T) {
	t.Parallel()
	aggs := []exec.Agg{
		{Name: "rows", Func: exec.Count},
		{Name: "sum_score", Func: exec.Sum, Arg: float("score")},
		{Name: "sum_n", Func: exec.Sum, Arg: num("n")},
		{Name: "max_msg", Func: exec.Max, Arg: str("msg")},
	}
	shares := []exec.Named{
		named("user", anyOf("user")),
		named("rows", anyOf("rows")),
		named("all", exec.Total(anyOf("rows"))),
		named("share", fn("round", exec.Div(exec.Mul(anyOf("rows"), exec.Float(100)), exec.Total(anyOf("rows"))), exec.Int(3))),
		named("of score", exec.Div(anyOf("sum_score"), exec.Total(anyOf("sum_score")))),
		named("ints", exec.Sub(exec.Total(anyOf("sum_n")), anyOf("sum_n"))),
		named("no numbers", exec.Total(anyOf("max_msg"))),
	}
	posts := exec.And(exec.Eq(str("kind"), exec.Str("commit")), exec.Eq(str("op"), exec.Str("create")), exec.Eq(str("coll"), exec.Str("feed.post")))
	byUser := func(filter *exec.Expr) exec.Node {
		return &exec.Aggregate{Input: &exec.Scan{Filter: filter}, Keys: keys("user"), Aggs: aggs}
	}
	top := []exec.Order{{Column: "rows", Desc: true}, {Column: "user"}}
	plans := map[string]exec.Node{
		"top":           &exec.Sort{Input: &exec.Project{Input: byUser(nil), Exprs: shares}, By: top, Limit: 10},
		"in key order":  &exec.Sort{Input: &exec.Project{Input: byUser(posts), Exprs: shares}, By: top, Limit: 10},
		"of the passed": &exec.Sort{Input: &exec.Project{Input: &exec.Filter{Input: byUser(nil), Cond: exec.Gt(anyOf("rows"), exec.Int(3))}, Exprs: shares}, By: top},
		"of none":       &exec.Project{Input: &exec.Filter{Input: byUser(nil), Cond: exec.Gt(anyOf("rows"), exec.Int(1<<40))}, Exprs: shares},
		"of one group":  &exec.Project{Input: &exec.Aggregate{Input: &exec.Scan{}, Aggs: aggs}, Exprs: shares[1:]},
		"above a share": &exec.Sort{Input: &exec.Project{Input: &exec.Filter{Input: byUser(nil),
			Cond: exec.Gt(exec.Mul(anyOf("rows"), exec.Int(200)), exec.Total(anyOf("rows")))}, Exprs: shares}, By: top},
	}
	configs := []exec.Limits{groupLimits(1<<16, 4096), groupLimits(4, 0)}
	for name, plan := range plans {
		t.Run(name, func(t *testing.T) {
			_, sorted := plan.(*exec.Sort)
			checkLayouts(t, 3000, plan, sorted, configs...)
		})
	}
	for name, plan := range map[string]exec.Node{
		"a total of rows":       &exec.Project{Input: &exec.Scan{}, Exprs: []exec.Named{named("x", exec.Total(anyOf("n")))}},
		"a total of a function": &exec.Project{Input: byUser(nil), Exprs: []exec.Named{named("x", exec.Total(exec.Add(anyOf("rows"), exec.Int(1))))}},
	} {
		if _, err := exec.Run(context.Background(), colstore.NewTable().Snapshot(), plan, exec.Options{}); !errors.Is(err, exec.ErrUnsupported) {
			t.Errorf("%s: got %v, want ErrUnsupported", name, err)
		}
	}
}

func TestNestedObjectPresenceAndScalars(t *testing.T) {
	t.Parallel()
	var docs [][]byte
	for round := 0; round < 40; round++ {
		base := round * 8
		docs = append(docs,
			[]byte(fmt.Sprintf(`{"id":%d,"kind":"commit","coll":"feed.post","reply":{"parent":{"uri":"at://1"}}}`, base+1)),
			[]byte(fmt.Sprintf(`{"id":%d,"kind":"commit","coll":"feed.post","reply":{}}`, base+2)),
			[]byte(fmt.Sprintf(`{"id":%d,"kind":"commit","coll":"feed.like","reply":null}`, base+3)),
			[]byte(fmt.Sprintf(`{"id":%d,"kind":"commit","coll":"feed.like"}`, base+4)),
			[]byte(fmt.Sprintf(`{"id":%d,"kind":"commit","coll":"feed.repost","reply":{"parent":null}}`, base+5)),
			[]byte(fmt.Sprintf(`{"id":%d,"kind":"identity","coll":"actor.profile","reply_other":"x"}`, base+6)),
			[]byte(fmt.Sprintf(`{"id":%d,"kind":"identity","coll":"actor.profile","reply":["x"]}`, base+7)),
			[]byte(fmt.Sprintf(`{"id":%d,"kind":"account","coll":"actor.profile","reply":""}`, base+8)),
		)
	}
	// Trailing rows without any reply fields form whole blocks that stats can skip.
	for i := 0; i < 128; i++ {
		docs = append(docs, []byte(fmt.Sprintf(`{"id":%d,"kind":"account","coll":"graph.follow","reply_other":"only"}`, 1000+i)))
	}
	rows := referenceRows(t, docs, "")

	queries := []struct {
		name string
		ppl  string
		want string
	}{
		{"isnotnull filter", `source=logs | where isnotnull(reply) | stats count() as c`, `[200]`},
		{"ispresent filter", `source=logs | where ispresent(reply) | stats count() as c`, `[200]`},
		{"isnull filter", `source=logs | where isnull(reply) | stats count() as c`, `[248]`},
		{"exists wildcard", `source=logs reply=* | stats count() as c`, `[200]`},
		{"query_string exists", `source=logs | where query_string('_exists_:reply') | stats count() as c`, `[200]`},
		{"count reply", `source=logs | stats count(reply) as c`, `[200]`},
		{"ordered key scan", `source=logs | where kind = 'commit' and isnotnull(reply) | stats count(reply) as c by coll | fields coll, c | sort coll`,
			`["feed.post" | 80 "feed.repost" | 40]`},
		{"scalar eval", `source=logs | where id <= 8 | eval nn = isnotnull(reply), nl = isnull(reply), tp = typeof(reply), emp = isempty(reply), blk = isblank(reply) | fields id, nn, nl, tp, emp, blk | sort id`,
			`[1 | true | false | "object" | false | false ` +
				`2 | true | false | "object" | false | false ` +
				`3 | false | true | "null" | true | true ` +
				`4 | false | true | "null" | true | true ` +
				`5 | true | false | "object" | false | false ` +
				`6 | false | true | "null" | true | true ` +
				`7 | true | false | "array" | false | false ` +
				`8 | true | false | "string" | true | true]`},
	}

	testLayouts := []layout{
		{name: "multi-part", blockRows: 32, parts: 3},
		{name: "ordered", blockRows: 32, parts: 2, sortKey: []string{"kind", "coll"}, shared: true},
	}
	for _, l := range testLayouts {
		tbl := buildTable(t, docs, "", l)
		snap := tbl.Snapshot()
		for _, q := range queries {
			t.Run(l.name+"/"+q.name, func(t *testing.T) {
				plan, err := pplPlan(q.ppl, time.Time{})
				if err != nil {
					t.Fatalf("%s: %v", q.ppl, err)
				}
				_, sorted := plan.(*exec.Sort)
				res := check(t, snap, rows, plan, sorted, 2)
				if got := fmt.Sprint(resultRows(res)); got != q.want {
					t.Fatalf("got %s, want %s", got, q.want)
				}
				if l.name == "multi-part" && q.name == "isnotnull filter" && res.Stats.SkippedByStats == 0 {
					t.Fatalf("expected SkippedByStats > 0 on blocks without reply, got %+v", res.Stats)
				}
				if l.name == "ordered" && q.name == "ordered key scan" && !res.Stats.Ordered {
					t.Fatalf("expected ordered aggregation, got %+v", res.Stats)
				}
			})
		}

		for _, unsupportedPPL := range []string{
			`source=logs | stats count() by reply`,
			`source=logs | stats dc(reply)`,
			`source=logs | eval r = reply`,
			`source=logs | eval s = tostring(reply)`,
			`source=logs | eval c = coalesce(reply, 'none')`,
			`source=logs | eval l = lower(reply)`,
			`source=logs | eval u = upper(reply)`,
			`source=logs | eval sb = substr(reply, 1, 4)`,
			`source=logs | eval ct = concat(kind, ':', reply)`,
			`source=logs | sort reply`,
		} {
			plan, err := pplPlan(unsupportedPPL, time.Time{})
			if err != nil {
				t.Fatalf("%s: %v", unsupportedPPL, err)
			}
			if _, err := exec.Run(context.Background(), snap, plan, exec.Options{}); !errors.Is(err, exec.ErrUnsupported) {
				t.Fatalf("%s: got err=%v, want ErrUnsupported", unsupportedPPL, err)
			}
		}
		snap.Release()
	}
}

// TestNativeStringOpsParity compares native OpConcat, OpLower, OpUpper, and
// OpSubstr against irfunc across ASCII, multi-byte UTF-8 (Turkish, Greek,
// Cyrillic, emoji), NULL/missing, sparse validity, Const/Dict/Flat layouts,
// dual/triple dictionaries, negative/OOB/overflow substr indices, and
// post-aggregation / RowExpr / EvalConst contexts.
func TestNativeStringOpsParity(t *testing.T) {
	t.Parallel()
	const rowsN = 1024
	services := []string{"Api-GW", "Auth-Svc", "Billing", "Checkout", "Search", "Metrics"}
	levels := []string{"INFO", "info", "WARN", "ERROR", "DEBUG"}
	kinds := []string{"commit", "identity"}
	ops := []string{"create", "update", "delete"}
	colls := []string{"app.bsky.feed.post", "app.bsky.feed.like", "app.bsky.graph.follow", "app.bsky.actor.profile"}
	utf8Msgs := []string{
		"ASCII-Only-Log-Line-1234567890",
		"İSTANBUL_NODE ıslak café",
		"Ελληνικά ΣΟΦΟΣ ς",
		"ОшибкаСервера Кириллица",
		"Rocket 🚀🔥 Emoji Test!",
		"",
		"a",
		"SHORT",
	}

	docs := make([][]byte, 0, rowsN)
	for i := 0; i < rowsN; i++ {
		svc := services[i%len(services)]
		lvl := levels[(i/3)%len(levels)]
		kind := kinds[(i/7)%len(kinds)]
		op := ops[(i/11)%len(ops)]
		coll := colls[(i/13)%len(colls)]
		// High-cardinality flat string (distinct per row) + periodic UTF-8.
		body := fmt.Sprintf("Req-%04d-%s-%s", i, svc, utf8Msgs[i%len(utf8Msgs)])
		trace := fmt.Sprintf("TRACE-%08x-%08x", i*2654435761, i)
		// Codes16-sized dictionary (300 distinct entries).
		bigDict := fmt.Sprintf("Key-%03d-ABC", i%300)
		// Mixed-type column for canonical text coercion.
		var mix string
		switch i % 6 {
		case 0:
			mix = fmt.Sprintf(`"mix":%d`, i-500)
		case 1:
			mix = `"mix":3.0`
		case 2:
			mix = `"mix":2.5`
		case 3:
			mix = `"mix":true`
		case 4:
			mix = `"mix":null`
		default:
			mix = `"mix":["a",1]`
		}
		// Sparse nullable columns.
		sparse := ""
		if i%5 == 0 {
			sparse = fmt.Sprintf(`,"sparse_const":"CONST_VAL","sparse_dict":%q`, svc)
		} else if i%5 == 1 {
			sparse = `,"sparse_const":null,"sparse_dict":null`
		}
		docs = append(docs, []byte(fmt.Sprintf(
			`{"id":%d,"svc":%q,"lvl":%q,"kind":%q,"op":%q,"coll":%q,"const_col":"FIXED_TAG","body":%q,"trace":%q,"big_dict":%q,"pos":%d,"ln":%d,%s%s}`,
			i, svc, lvl, kind, op, coll, body, trace, bigDict, (i%11)-5, (i%7)-2, mix, sparse,
		)))
	}

	refRows := referenceRows(t, docs, "")
	layouts := []layout{
		{name: "arrival", blockRows: 256, parts: 2},
		{name: "sorted_const", blockRows: 256, parts: 1, sortKey: []string{"kind", "op", "coll"}},
	}

	pairs := []struct {
		name   string
		native *exec.Expr
		legacy *exec.Expr
	}{
		{"lower/const", exec.Lower(anyOf("const_col")), fn("lower", anyOf("const_col"))},
		{"upper/const", exec.Upper(anyOf("const_col")), fn("upper", anyOf("const_col"))},
		{"lower/dict8_collide", exec.Lower(anyOf("lvl")), fn("lower", anyOf("lvl"))},
		{"upper/dict8", exec.Upper(anyOf("svc")), fn("upper", anyOf("svc"))},
		{"lower/dict16", exec.Lower(anyOf("big_dict")), fn("lower", anyOf("big_dict"))},
		{"upper/dict16", exec.Upper(anyOf("big_dict")), fn("upper", anyOf("big_dict"))},
		{"lower/flat_utf8", exec.Lower(anyOf("body")), fn("lower", anyOf("body"))},
		{"upper/flat_utf8", exec.Upper(anyOf("body")), fn("upper", anyOf("body"))},
		{"lower/flat_ascii", exec.Lower(anyOf("trace")), fn("lower", anyOf("trace"))},
		{"lower/sparse_const", exec.Lower(anyOf("sparse_const")), fn("lower", anyOf("sparse_const"))},
		{"lower/sparse_dict", exec.Lower(anyOf("sparse_dict")), fn("lower", anyOf("sparse_dict"))},
		{"lower/mixed_types", exec.Lower(anyOf("mix")), fn("lower", anyOf("mix"))},
		{"upper/mixed_types", exec.Upper(anyOf("mix")), fn("upper", anyOf("mix"))},
		{"concat/all_const", exec.Concat(anyOf("const_col"), exec.Str(":"), exec.Str("tail")), fn("concat", anyOf("const_col"), exec.Str(":"), exec.Str("tail"))},
		{"concat/single_dict", exec.Concat(exec.Str("svc="), anyOf("svc"), exec.Str("!")), fn("concat", exec.Str("svc="), anyOf("svc"), exec.Str("!"))},
		{"concat/dual_dict_lower", exec.Concat(anyOf("svc"), exec.Str(":"), exec.Lower(anyOf("lvl"))), fn("concat", anyOf("svc"), exec.Str(":"), fn("lower", anyOf("lvl")))},
		{"concat/triple_dict", exec.Concat(anyOf("kind"), exec.Str(":"), anyOf("op"), exec.Str(":"), anyOf("coll")), fn("concat", anyOf("kind"), exec.Str(":"), anyOf("op"), exec.Str(":"), anyOf("coll"))},
		{"concat/sparse_dual", exec.Concat(anyOf("sparse_dict"), exec.Str("-"), anyOf("lvl")), fn("concat", anyOf("sparse_dict"), exec.Str("-"), anyOf("lvl"))},
		{"concat/sparse_const_dict", exec.Concat(anyOf("sparse_const"), exec.Str("/"), anyOf("svc")), fn("concat", anyOf("sparse_const"), exec.Str("/"), anyOf("svc"))},
		{"concat/flat_ascii", exec.Concat(anyOf("trace"), exec.Str(":"), anyOf("body")), fn("concat", anyOf("trace"), exec.Str(":"), anyOf("body"))},
		{"concat/dict16_flat", exec.Concat(anyOf("big_dict"), exec.Str("|"), anyOf("trace")), fn("concat", anyOf("big_dict"), exec.Str("|"), anyOf("trace"))},
		{"concat/mixed_types", exec.Concat(anyOf("svc"), exec.Str("="), anyOf("mix")), fn("concat", anyOf("svc"), exec.Str("="), anyOf("mix"))},
		{"concat/1arg", exec.Concat(anyOf("mix")), fn("concat", anyOf("mix"))},
		{"substr/flat_ascii_pos", exec.Substr(anyOf("trace"), exec.Int(1), exec.Int(8)), fn("substring", anyOf("trace"), exec.Int(1), exec.Int(8))},
		{"substr/flat_utf8_pos", exec.Substr(anyOf("body"), exec.Int(2), exec.Int(12)), fn("substring", anyOf("body"), exec.Int(2), exec.Int(12))},
		{"substr/flat_utf8_neg", exec.Substr(anyOf("body"), exec.Int(-6), exec.Int(4)), fn("substring", anyOf("body"), exec.Int(-6), exec.Int(4))},
		{"substr/2arg_neg", exec.Substr(anyOf("body"), exec.Int(-5)), fn("substring", anyOf("body"), exec.Int(-5))},
		{"substr/dict8", exec.Substr(anyOf("coll"), exec.Int(1), exec.Int(8)), fn("substring", anyOf("coll"), exec.Int(1), exec.Int(8))},
		{"substr/dict16", exec.Substr(anyOf("big_dict"), exec.Int(5), exec.Int(3)), fn("substring", anyOf("big_dict"), exec.Int(5), exec.Int(3))},
		{"substr/const", exec.Substr(anyOf("const_col"), exec.Int(2), exec.Int(4)), fn("substring", anyOf("const_col"), exec.Int(2), exec.Int(4))},
		{"substr/start_zero", exec.Substr(anyOf("svc"), exec.Int(0), exec.Int(3)), fn("substring", anyOf("svc"), exec.Int(0), exec.Int(3))},
		{"substr/neg_len", exec.Substr(anyOf("svc"), exec.Int(1), exec.Int(-2)), fn("substring", anyOf("svc"), exec.Int(1), exec.Int(-2))},
		{"substr/oob_start", exec.Substr(anyOf("svc"), exec.Int(999), exec.Int(3)), fn("substring", anyOf("svc"), exec.Int(999), exec.Int(3))},
		{"substr/overflow_len", exec.Substr(anyOf("svc"), exec.Int(2), exec.Int(1<<62+1<<61)), fn("substring", anyOf("svc"), exec.Int(2), exec.Int(1<<62+1<<61))},
		{"substr/overflow_maxint", exec.Substr(anyOf("svc"), exec.Int(2), exec.Int(9223372036854775807)), fn("substring", anyOf("svc"), exec.Int(2), exec.Int(9223372036854775807))},
		{"substr/dynamic_cols", exec.Substr(anyOf("body"), anyOf("pos"), anyOf("ln")), fn("substring", anyOf("body"), anyOf("pos"), anyOf("ln"))},
		{"substr/sparse", exec.Substr(anyOf("sparse_dict"), exec.Int(1), exec.Int(4)), fn("substring", anyOf("sparse_dict"), exec.Int(1), exec.Int(4))},
		{"substr/mixed_arg0", exec.Substr(anyOf("mix"), exec.Int(1), exec.Int(3)), fn("substring", anyOf("mix"), exec.Int(1), exec.Int(3))},
		{"substr/bad_len_const", exec.Substr(anyOf("svc"), exec.Int(100), exec.Str("nope")), fn("substring", anyOf("svc"), exec.Int(100), exec.Str("nope"))},
		{"substr/bad_len_const_inrange", exec.Substr(anyOf("svc"), exec.Int(1), exec.Str("nope")), fn("substring", anyOf("svc"), exec.Int(1), exec.Str("nope"))},
	}

	filter := exec.Gt(num("id"), exec.Int(300))
	for _, l := range layouts {
		tbl := buildTable(t, docs, "", l)
		snap := tbl.Snapshot()
		for _, tc := range pairs {
			t.Run(l.name+"/"+tc.name, func(t *testing.T) {
				rowPlan := func(e *exec.Expr, f *exec.Expr) exec.Node {
					return &exec.Sort{
						Input: &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("id", num("id")), named("v", e)}},
						By:    []exec.Order{{Column: "id"}},
					}
				}
				aggPlan := func(e *exec.Expr, f *exec.Expr) exec.Node {
					return &exec.Aggregate{
						Input: &exec.Scan{Filter: f},
						Keys:  []exec.Named{named("v", e)},
						Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
					}
				}
				for _, sub := range []struct {
					label  string
					nat    exec.Node
					leg    exec.Node
					sorted bool
				}{
					{"rows", rowPlan(tc.native, nil), rowPlan(tc.legacy, nil), true},
					{"filtered_rows", rowPlan(tc.native, filter), rowPlan(tc.legacy, filter), true},
					{"group_by", aggPlan(tc.native, nil), aggPlan(tc.legacy, nil), false},
					{"filtered_group_by", aggPlan(tc.native, filter), aggPlan(tc.legacy, filter), false},
				} {
					gotNat := check(t, snap, refRows, sub.nat, sub.sorted, 2)
					gotLeg, err := exec.Run(context.Background(), snap, sub.leg, exec.Options{Workers: 2})
					if err != nil {
						t.Fatalf("%s legacy err: %v", sub.label, err)
					}
					a, b := resultRows(gotNat), resultRows(gotLeg)
					if !sub.sorted {
						sort.Strings(a)
						sort.Strings(b)
					}
					if fmt.Sprint(a) != fmt.Sprint(b) {
						t.Fatalf("%s mismatch:\nnative: %v\nlegacy: %v", sub.label, a[:min(len(a), 10)], b[:min(len(b), 10)])
					}
				}
			})
		}
		snap.Release()
	}

	// Verify EvalConst parity for all four native ops.
	constCases := []struct {
		nat *exec.Expr
		leg *exec.Expr
	}{
		{exec.Lower(exec.Str("HeLLo İSTANBUL")), fn("lower", exec.Str("HeLLo İSTANBUL"))},
		{exec.Upper(exec.Str("café 123")), fn("upper", exec.Str("café 123"))},
		{exec.Concat(exec.Str("a"), exec.Int(42), exec.Float(3), exec.Bool(true)), fn("concat", exec.Str("a"), exec.Int(42), exec.Float(3), exec.Bool(true))},
		{exec.Substr(exec.Str("héllo🚀world"), exec.Int(-5), exec.Int(3)), fn("substring", exec.Str("héllo🚀world"), exec.Int(-5), exec.Int(3))},
		{exec.Substr(exec.Str("abc"), exec.Int(2), exec.Int(9223372036854775807)), fn("substring", exec.Str("abc"), exec.Int(2), exec.Int(9223372036854775807))},
	}
	for i, tc := range constCases {
		vn, ok1 := exec.EvalConst(tc.nat)
		vl, ok2 := exec.EvalConst(tc.leg)
		if ok1 != ok2 || vn.Kind != vl.Kind || string(vn.Bytes) != string(vl.Bytes) {
			t.Fatalf("EvalConst[%d]: native=(%v,%v) legacy=(%v,%v)", i, vn, ok1, vl, ok2)
		}
	}
}
