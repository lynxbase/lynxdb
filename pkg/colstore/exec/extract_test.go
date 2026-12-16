package exec_test

import (
	"fmt"
	"regexp"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestExtractDictAndFlatParity(t *testing.T) {
	t.Parallel()
	// Build a dataset covering:
	// - low-cardinality dict string column ("route") with partial matches, optional groups, and nulls
	// - >256-entry dict16 string column ("code16") collapsing to <=256 extracted values
	// - high-cardinality flat string column ("body") with partial matches, optional groups, and nulls
	// - non-string columns ("status" int, "dur" float incl. whole 1.0, "ok" bool, "tags" variant array)
	// - mixed-kind column ("mixed") holding string, int, float, bool across rows
	routes := []string{
		"GET /api/v1/orders 200 ok",
		"POST /api/v1/orders 201",
		"GET /api/v1/users 404 miss",
		"DELETE /api/v2/items 500 fail",
		"no-match-route",
		"GET /health 200",
	}
	var docs [][]byte
	for i := 0; i < 420; i++ {
		code16 := fmt.Sprintf("grp-%02d-item-%03d", i%10, i%300)
		dur := fmt.Sprintf("%.1f", float64(i%4)+0.5)
		if i%4 == 0 {
			dur = "1.0"
		}
		var mixed string
		switch i % 4 {
		case 0:
			mixed = fmt.Sprintf(`"str-%d"`, i%7)
		case 1:
			mixed = fmt.Sprintf("%d", 100+i%5)
		case 2:
			mixed = dur
		case 3:
			mixed = "true"
		}
		if i%17 == 0 {
			docs = append(docs, []byte(fmt.Sprintf(
				`{"ts":%d,"code16":%q,"status":%d,"dur":%s,"ok":%t,"tags":["a","b"],"mixed":%s}`,
				1_700_000_000+i, code16, 200+(i%3)*100, dur, i%2 == 0, mixed)))
			continue
		}
		route := routes[i%len(routes)]
		var body string
		switch i % 5 {
		case 0:
			body = fmt.Sprintf("req-%04d method=GET path=/item/%d tag=hot", i, i%9)
		case 1:
			body = fmt.Sprintf("req-%04d method=POST path=/order/%d", i, i%7)
		case 2:
			body = fmt.Sprintf("unmatched-%04d payload", i)
		default:
			body = fmt.Sprintf("req-%04d method=PUT path=/cart/%d tag=vip", i, i%5)
		}
		docs = append(docs, []byte(fmt.Sprintf(
			`{"ts":%d,"route":%q,"code16":%q,"body":%q,"status":%d,"dur":%s,"ok":%t,"tags":["x%d","y"],"mixed":%s}`,
			1_700_000_000+i, route, code16, body, 200+(i%3)*100, dur, i%2 == 0, i%5, mixed)))
	}
	tbl := buildTable(t, docs, "ts", layout{name: "multi", blockRows: 128, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()
	rows := make([]refRow, len(docs))
	for i, d := range docs {
		rows[i] = flatten(t, d, "ts")
	}

	routePat := `^(?P<method>[A-Z]+) (?P<path>/\S+) (?P<code_str>\d+)(?: (?P<note>\w+))?$`
	routeSpec := &exec.RegexSpec{Pattern: routePat, Re: regexp.MustCompile(routePat)}
	bodyPat := `req-\d+ method=(?P<method>\w+) path=(?P<path>/\S+)(?: tag=(?P<tag>\w+))?`
	bodySpec := &exec.RegexSpec{Pattern: bodyPat, Re: regexp.MustCompile(bodyPat)}
	code16Pat := `^grp-(?P<grp>\d+)-item-(?P<item>\d+)$`
	code16Spec := &exec.RegexSpec{Pattern: code16Pat, Re: regexp.MustCompile(code16Pat)}
	wholePat := `method=\w+`
	wholeSpec := &exec.RegexSpec{Pattern: wholePat, Re: regexp.MustCompile(wholePat)}
	missPat := `^never-matches-(?P<x>\w+)$`
	missSpec := &exec.RegexSpec{Pattern: missPat, Re: regexp.MustCompile(missPat)}
	constPat := `^(?P<prefix>grp)-`
	constSpec := &exec.RegexSpec{Pattern: constPat, Re: regexp.MustCompile(constPat)}

	for _, emptyOnMiss := range []bool{false, true} {
		suffix := "rex"
		if emptyOnMiss {
			suffix = "parse"
		}

		t.Run("dict_multi_group_stats/"+suffix, func(t *testing.T) {
			src := exec.Col("route", exec.KindAny)
			plan := &exec.Aggregate{
				Input: &exec.Scan{},
				Keys: []exec.Named{
					{Name: "method", Expr: exec.Extract(src, routeSpec, 1, emptyOnMiss)},
					{Name: "path", Expr: exec.Extract(src, routeSpec, 2, emptyOnMiss)},
					{Name: "note", Expr: exec.Extract(src, routeSpec, 4, emptyOnMiss)},
				},
				Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
			}
			check(t, snap, rows, plan, false, 1)
			check(t, snap, rows, plan, false, 4)
		})

		t.Run("dict_single_group_histogram8/"+suffix, func(t *testing.T) {
			src := exec.Col("route", exec.KindAny)
			plan := &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{{Name: "method", Expr: exec.Extract(src, routeSpec, 1, emptyOnMiss)}},
				Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
			}
			check(t, snap, rows, plan, false, 2)
		})

		t.Run("dict_filter_and_stats_sibling_groups/"+suffix, func(t *testing.T) {
			src := exec.Col("route", exec.KindAny)
			plan := &exec.Aggregate{
				Input: &exec.Scan{
					Filter: exec.Ne(exec.Extract(src, routeSpec, 1, emptyOnMiss), exec.Str("DELETE")),
				},
				Keys: []exec.Named{
					{Name: "method", Expr: exec.Extract(src, routeSpec, 1, emptyOnMiss)},
					{Name: "note", Expr: exec.Extract(src, routeSpec, 4, emptyOnMiss)},
				},
				Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
			}
			check(t, snap, rows, plan, false, 4)
		})

		t.Run("dict16_collapse_to_dict8/"+suffix, func(t *testing.T) {
			src := exec.Col("code16", exec.KindAny)
			plan := &exec.Aggregate{
				Input: &exec.Scan{},
				Keys: []exec.Named{
					{Name: "grp", Expr: exec.Extract(src, code16Spec, 1, emptyOnMiss)},
				},
				Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
			}
			check(t, snap, rows, plan, false, 2)
		})

		t.Run("dict_all_miss_and_const/"+suffix, func(t *testing.T) {
			plan := &exec.Aggregate{
				Input: &exec.Scan{},
				Keys: []exec.Named{
					{Name: "miss", Expr: exec.Extract(exec.Col("route", exec.KindAny), missSpec, 1, emptyOnMiss)},
					{Name: "c", Expr: exec.Extract(exec.Col("code16", exec.KindAny), constSpec, 1, emptyOnMiss)},
				},
				Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
			}
			check(t, snap, rows, plan, false, 2)
		})

		t.Run("flat_multi_group_filter_and_stats/"+suffix, func(t *testing.T) {
			src := exec.Col("body", exec.KindAny)
			plan := &exec.Aggregate{
				Input: &exec.Scan{
					Filter: exec.And(
						exec.Ge(exec.Col("status", exec.KindAny), exec.Int(200)),
						exec.Ne(exec.Extract(src, bodySpec, 1, emptyOnMiss), exec.Str("POST")),
					),
				},
				Keys: []exec.Named{
					{Name: "method", Expr: exec.Extract(src, bodySpec, 1, emptyOnMiss)},
					{Name: "path", Expr: exec.Extract(src, bodySpec, 2, emptyOnMiss)},
					{Name: "tag", Expr: exec.Extract(src, bodySpec, 3, emptyOnMiss)},
				},
				Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
			}
			check(t, snap, rows, plan, false, 1)
			check(t, snap, rows, plan, false, 4)
		})

		t.Run("group_zero_find_index/"+suffix, func(t *testing.T) {
			plan := &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{{Name: "m", Expr: exec.Extract(exec.Col("body", exec.KindAny), wholeSpec, 0, emptyOnMiss)}},
				Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
			}
			check(t, snap, rows, plan, false, 2)
		})

		t.Run("non_string_and_mixed_sources/"+suffix, func(t *testing.T) {
			numSpec := &exec.RegexSpec{Pattern: `(?P<lead>\w+)(?:\.(?P<frac>\d+))?`, Re: regexp.MustCompile(`(?P<lead>\w+)(?:\.(?P<frac>\d+))?`)}
			arrSpec := &exec.RegexSpec{Pattern: `\["(?P<first>[^"]+)"`, Re: regexp.MustCompile(`\["(?P<first>[^"]+)"`)}
			plan := &exec.Aggregate{
				Input: &exec.Scan{},
				Keys: []exec.Named{
					{Name: "st", Expr: exec.Extract(exec.Col("status", exec.KindAny), numSpec, 1, emptyOnMiss)},
					{Name: "dur_lead", Expr: exec.Extract(exec.Col("dur", exec.KindAny), numSpec, 1, emptyOnMiss)},
					{Name: "dur_frac", Expr: exec.Extract(exec.Col("dur", exec.KindAny), numSpec, 2, emptyOnMiss)},
					{Name: "ok_s", Expr: exec.Extract(exec.Col("ok", exec.KindAny), numSpec, 1, emptyOnMiss)},
					{Name: "tag0", Expr: exec.Extract(exec.Col("tags", exec.KindAny), arrSpec, 1, emptyOnMiss)},
					{Name: "mix", Expr: exec.Extract(exec.Col("mixed", exec.KindAny), numSpec, 1, emptyOnMiss)},
				},
				Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
			}
			check(t, snap, rows, plan, false, 2)
		})
	}

	t.Run("chained_extract", func(t *testing.T) {
		pathExpr := exec.Extract(exec.Col("route", exec.KindAny), routeSpec, 2, false)
		segSpec := &exec.RegexSpec{Pattern: `^/(?P<root>[^/]+)/(?P<ver>[^/]+)`, Re: regexp.MustCompile(`^/(?P<root>[^/]+)/(?P<ver>[^/]+)`)}
		plan := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys: []exec.Named{
				{Name: "root", Expr: exec.Extract(pathExpr, segSpec, 1, false)},
				{Name: "ver", Expr: exec.Extract(pathExpr, segSpec, 2, false)},
			},
			Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 2)
	})

	t.Run("extract_inside_if_case_coalesce", func(t *testing.T) {
		src := exec.Col("body", exec.KindAny)
		cond := exec.Eq(exec.Col("status", exec.KindAny), exec.Int(400))
		plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.Ne(exec.Extract(src, bodySpec, 1, false), exec.Str("DELETE"))},
			Keys: []exec.Named{
				{Name: "a", Expr: exec.If(cond, exec.Extract(src, bodySpec, 1, false), exec.Extract(src, bodySpec, 3, false))},
				{Name: "b", Expr: exec.Coalesce(exec.Extract(src, bodySpec, 3, false), exec.Extract(src, bodySpec, 2, false), exec.Str("none"))},
			},
			Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 2)
	})

	t.Run("extract_above_aggregate_post_and_having", func(t *testing.T) {
		keySpec := &exec.RegexSpec{Pattern: `^(?P<method>[A-Z]+) (?P<path>/\S+)`, Re: regexp.MustCompile(`^(?P<method>[A-Z]+) (?P<path>/\S+)`)}
		agg := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys:  []exec.Named{{Name: "route", Expr: exec.Col("route", exec.KindAny)}},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		plan := &exec.Project{
			Input: &exec.Filter{
				Input: agg,
				Cond:  exec.Ne(exec.Extract(exec.Col("route", exec.KindAny), keySpec, 1, false), exec.Str("DELETE")),
			},
			Exprs: []exec.Named{
				{Name: "method", Expr: exec.Extract(exec.Col("route", exec.KindAny), keySpec, 1, false)},
				{Name: "path", Expr: exec.Extract(exec.Col("route", exec.KindAny), keySpec, 2, false)},
				{Name: "n", Expr: exec.Col("n", exec.KindAny)},
			},
		}
		check(t, snap, rows, plan, false, 2)
	})

	t.Run("extract_in_sort_dedup_limit", func(t *testing.T) {
		src := exec.Col("route", exec.KindAny)
		plan := &exec.Sort{
			Input: &exec.Project{
				Input: &exec.Scan{},
				Exprs: []exec.Named{
					{Name: "_time", Expr: exec.Time()},
					{Name: "method", Expr: exec.Extract(src, routeSpec, 1, false)},
					{Name: "path", Expr: exec.Extract(src, routeSpec, 2, false)},
				},
			},
			By:    []exec.Order{{Column: "_time", Desc: true}},
			Dedup: &exec.Dedup{Keys: []*exec.Expr{exec.Extract(src, routeSpec, 1, false)}, Count: 1},
			Limit: 10,
		}
		check(t, snap, rows, plan, true, 2)
	})

	t.Run("const_extract_group_key", func(t *testing.T) {
		plan := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys: []exec.Named{
				{Name: "m", Expr: exec.Extract(exec.Str("GET /items"), routeSpec, 1, false)},
				{Name: "miss", Expr: exec.Extract(exec.Str("nomatch"), routeSpec, 1, true)},
			},
			Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 2)
	})
}

func TestRowExprExtractSinglePass(t *testing.T) {
	t.Parallel()
	pat := `(?P<a>\w+)-(?P<b>\w+)(?:-(?P<c>\w+))?`
	spec := &exec.RegexSpec{Pattern: pat, Re: regexp.MustCompile(pat)}
	src := exec.Col("s", exec.KindAny)
	expr := exec.Add(
		exec.Add(
			exec.Extract(src, spec, 1, true),
			exec.Str(":"),
		),
		exec.Add(
			exec.Extract(src, spec, 2, true),
			exec.Add(exec.Str(":"), exec.Extract(src, spec, 3, true)),
		),
	)
	re := exec.NewRowExpr(expr)
	cases := []struct {
		in   exec.Value
		want string
	}{
		{exec.Value{Kind: vec.KindString, Bytes: []byte("foo-bar-baz")}, "foo:bar:baz"},
		{exec.Value{Kind: vec.KindString, Bytes: []byte("one-two")}, "one:two:"},
		{exec.Value{Kind: vec.KindString, Bytes: []byte("nomatch")}, "::"},
		{exec.Value{Kind: vec.KindNull}, "::"},
		{exec.Value{Kind: vec.KindVariant, Bytes: variant.AppendString(nil, []byte("var-str-ok"))}, "var:str:ok"},
	}
	for i, tc := range cases {
		got := re.Value(mapRow{"s": tc.in})
		if got.Kind != vec.KindString || string(got.Bytes) != tc.want {
			t.Fatalf("case %d: got (%v, %q), want (KindString, %q)", i, got.Kind, string(got.Bytes), tc.want)
		}
	}
	// Verify emptyOnMiss=false returns null on no-match and "" for missing optional group.
	reNull := exec.NewRowExpr(exec.Extract(src, spec, 3, false))
	if v := reNull.Value(mapRow{"s": exec.Value{Kind: vec.KindString, Bytes: []byte("one-two")}}); v.Kind != vec.KindString || len(v.Bytes) != 0 {
		t.Fatalf("optional group on match: got (%v, %q), want empty string", v.Kind, string(v.Bytes))
	}
	if v := reNull.Value(mapRow{"s": exec.Value{Kind: vec.KindString, Bytes: []byte("nomatch")}}); v.Kind != vec.KindNull {
		t.Fatalf("no-match with emptyOnMiss=false: got %v, want KindNull", v.Kind)
	}
}
