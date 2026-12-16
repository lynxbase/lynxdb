package exec_test

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestJSONExtractDictFlatVariantAndShreddedParity(t *testing.T) {
	t.Parallel()
	metas := []string{
		`{"svc":"api","code":200,"ok":true,"lat":1.5,"opt":"v1","sub":{"x":1}}`,
		`{"svc":"auth","code":401,"ok":false,"lat":0.25,"opt":null,"sub":{"x":2}}`,
		`{"svc":"worker","code":500,"ok":false,"lat":10.0}`,
		`not-json`,
		`{"svc":"api","code":200} trailing`,
		`{"svc":"cache","code":200,"ok":true,"sub":{"x":3,"y":"z"}}`,
	}
	var docs [][]byte
	for i := 0; i < 420; i++ {
		bigdict := fmt.Sprintf(`{"grp":"g%d","id":%d}`, i%8, i%300)
		var payload string
		switch i % 6 {
		case 0:
			payload = fmt.Sprintf(`{"user":{"name":"alice-%d","age":%d},"tags":["go","db"],"score":%.2f,"ok":true,"opt":null,"dup":"a","dup":"b"}`, i, 20+i%30, float64(i%5)+0.5)
		case 1:
			payload = fmt.Sprintf(`{"user":{"name":"bob\n\"%d\"","age":%d},"tags":["rust"],"score":1.0,"ok":false,"nested":{"k":"v%d"}}`, i, 30+i%20, i%4)
		case 2:
			payload = fmt.Sprintf(`{"user":{"name":"carol-\u0041-%d"},"tags":[],"opt":"present"}`, i)
		case 3:
			payload = `{"broken":`
		case 4:
			payload = fmt.Sprintf(`{"user":{"name":"dave-%d","age":%d},"tags":["a","b","c"],"nested":{"k":"v%d","arr":[10,20,30]}}`, i, 40+i%10, i%3)
		default:
			payload = fmt.Sprintf(`{"user":{"name":"eve-%d"},"ok":true} extra`, i)
		}

		var mixed string
		switch i % 5 {
		case 0:
			mixed = fmt.Sprintf(`"{\"k\":\"s%d\"}"`, i%4)
		case 1:
			mixed = fmt.Sprintf("%d", 100+i%5)
		case 2:
			mixed = `["x","y"]`
		case 3:
			mixed = "true"
		default:
			mixed = "null"
		}

		var commit string
		switch i % 8 {
		case 0, 1, 2:
			commit = fmt.Sprintf(`{"op":"create","seq":%d,"tags":["t%d","end"],"opt":null}`, i%7, i%4)
		case 3, 4:
			commit = fmt.Sprintf(`{"op":"delete","seq":%d,"tags":["only"],"opt":"yes","sub":"{\"k\":1}"}`, i%5)
		case 5:
			commit = `{}`
		case 6:
			commit = fmt.Sprintf(`"{\"op\":\"from_str\",\"seq\":%d}"`, i%3)
		default:
			commit = `null`
		}

		if i%19 == 0 {
			docs = append(docs, fmt.Appendf(nil,
				`{"ts":%d,"bigdict":%q,"items":["a","b"],"mixed":%s,"commit":%s}`,
				1_700_000_000+i, bigdict, mixed, commit))
			continue
		}
		meta := metas[i%len(metas)]
		docs = append(docs, fmt.Appendf(nil,
			`{"ts":%d,"meta":%q,"bigdict":%q,"payload":%q,"items":["i%d","j%d","last"],"mixed":%s,"commit":%s}`,
			1_700_000_000+i, meta, bigdict, payload, i%5, i%3, mixed, commit))
	}

	tbl := buildTable(t, docs, "ts", layout{name: "multi", blockRows: 128, parts: 2})
	snap := tbl.Snapshot()
	defer snap.Release()
	rows := make([]refRow, len(docs))
	for i, d := range docs {
		rows[i] = flatten(t, d, "ts")
	}

	t.Run("dict_multi_path_stats", func(t *testing.T) {
		src := exec.Col("meta", exec.KindAny)
		plan := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys: []exec.Named{
				{Name: "svc", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.svc"}, false))},
				{Name: "code", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.code"}, false))},
				{Name: "ok", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.ok"}, false))},
				{Name: "lat", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.lat"}, false))},
			},
			Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 1)
		check(t, snap, rows, plan, false, 4)
	})

	t.Run("dict_single_group_histogram8", func(t *testing.T) {
		src := exec.Col("meta", exec.KindAny)
		plan := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys:  []exec.Named{{Name: "svc", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.svc"}, false))}},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 2)
	})

	t.Run("dict_filter_and_stats_coalesced", func(t *testing.T) {
		src := exec.Col("meta", exec.KindAny)
		plan := &exec.Aggregate{
			Input: &exec.Scan{
				Filter: exec.Ne(exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.svc"}, false)), exec.Str("worker")),
			},
			Keys: []exec.Named{
				{Name: "svc", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.svc"}, false))},
				{Name: "opt", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.opt"}, false))},
				{Name: "sub", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.sub"}, false))},
			},
			Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 4)
	})

	t.Run("dict16_collapse_to_dict8", func(t *testing.T) {
		src := exec.Col("bigdict", exec.KindAny)
		plan := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys: []exec.Named{
				{Name: "grp", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.grp"}, false))},
			},
			Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 2)
	})

	t.Run("dict_all_miss_and_const", func(t *testing.T) {
		plan := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys: []exec.Named{
				{Name: "miss", Expr: exec.JSONExtract(exec.Col("meta", exec.KindAny), exec.CompileJSONSpec([]string{"$.never"}, false))},
				{Name: "c", Expr: exec.JSONExtract(exec.Str(`{"k":"v"}`), exec.CompileJSONSpec([]string{"$.k"}, false))},
			},
			Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 2)
	})

	t.Run("flat_multi_path_filter_and_stats", func(t *testing.T) {
		src := exec.Col("payload", exec.KindAny)
		plan := &exec.Aggregate{
			Input: &exec.Scan{
				Filter: exec.And(
					exec.Not(exec.IsNull(exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.user.name"}, false)))),
					exec.Ne(exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.dup"}, false)), exec.Str("a")),
				),
			},
			Keys: []exec.Named{
				{Name: "age", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.user.age"}, false))},
				{Name: "tag0", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.tags[0]"}, false))},
				{Name: "score", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.score"}, false))},
				{Name: "ok", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.ok"}, false))},
				{Name: "dup", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.dup"}, false))},
			},
			Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 1)
		check(t, snap, rows, plan, false, 4)
	})

	t.Run("flat_as_variant_and_json_extract_shared", func(t *testing.T) {
		src := exec.Col("payload", exec.KindAny)
		plan := &exec.Project{
			Input: &exec.Scan{},
			Exprs: []exec.Named{
				{Name: "_time", Expr: exec.Time()},
				{Name: "name", Expr: exec.JSONExtract(src, exec.CompileLiteralKeyJSONSpec([]string{"user", "name"}, true))},
				{Name: "opt_var", Expr: exec.JSONExtract(src, exec.CompileLiteralKeyJSONSpec([]string{"opt"}, true))},
				{Name: "opt_ext", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.opt"}, false))},
				{Name: "nested_str", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.nested"}, false))},
				{Name: "nested_var", Expr: exec.JSONExtract(src, exec.CompileLiteralKeyJSONSpec([]string{"nested"}, true))},
			},
		}
		check(t, snap, rows, plan, false, 1)
		check(t, snap, rows, plan, false, 4)
	})

	t.Run("flat_multi_path_array_wildcards_and_zero_path", func(t *testing.T) {
		src := exec.Col("payload", exec.KindAny)
		plan := &exec.Project{
			Input: &exec.Scan{},
			Exprs: []exec.Named{
				{Name: "_time", Expr: exec.Time()},
				{Name: "both", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.user.age", "$.ok"}, false))},
				{Name: "all_tags", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"tags{}"}, false))},
				{Name: "last_tag", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"tags{-1}"}, false))},
				{Name: "whole", Expr: exec.JSONExtract(src, exec.CompileJSONSpec(nil, false))},
			},
		}
		check(t, snap, rows, plan, false, 2)
	})

	t.Run("variant_and_mixed_sources", func(t *testing.T) {
		items := exec.Col("items", exec.KindAny)
		mixed := exec.Col("mixed", exec.KindAny)
		plan := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys: []exec.Named{
				{Name: "first", Expr: exec.JSONExtract(items, exec.CompileJSONSpec([]string{"$[0]"}, false))},
				{Name: "last", Expr: exec.JSONExtract(items, exec.CompileJSONSpec([]string{"$[-1]"}, false))},
				{Name: "all", Expr: exec.JSONExtract(items, exec.CompileJSONSpec([]string{"$[*]"}, false))},
				{Name: "mk", Expr: exec.JSONExtract(mixed, exec.CompileJSONSpec([]string{"$.k"}, false))},
				{Name: "m0", Expr: exec.JSONExtract(mixed, exec.CompileJSONSpec([]string{"$[0]"}, false))},
			},
			Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 2)
	})

	t.Run("shredded_object_leaves_and_mixed_rows", func(t *testing.T) {
		commit := exec.Col("commit", exec.KindAny)
		plan := &exec.Aggregate{
			Input: &exec.Scan{
				Filter: exec.Ne(exec.JSONExtract(commit, exec.CompileJSONSpec([]string{"$.op"}, false)), exec.Str("skip")),
			},
			Keys: []exec.Named{
				{Name: "op", Expr: exec.JSONExtract(commit, exec.CompileJSONSpec([]string{"$.op"}, false))},
				{Name: "seq", Expr: exec.JSONExtract(commit, exec.CompileJSONSpec([]string{"$.seq"}, false))},
				{Name: "tags_json", Expr: exec.JSONExtract(commit, exec.CompileJSONSpec([]string{"$.tags"}, false))},
				{Name: "tag0", Expr: exec.JSONExtract(commit, exec.CompileJSONSpec([]string{"$.tags[0]"}, false))},
				{Name: "tag_last", Expr: exec.JSONExtract(commit, exec.CompileJSONSpec([]string{"$.tags[-1]"}, false))},
				{Name: "opt", Expr: exec.JSONExtract(commit, exec.CompileJSONSpec([]string{"$.opt"}, false))},
				{Name: "sub_k", Expr: exec.JSONExtract(commit, exec.CompileJSONSpec([]string{"$.sub.k"}, false))},
				{Name: "missing", Expr: exec.JSONExtract(commit, exec.CompileJSONSpec([]string{"$.missing"}, false))},
			},
			Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 1)
		check(t, snap, rows, plan, false, 4)
	})

	t.Run("chained_json_extract", func(t *testing.T) {
		nested := exec.JSONExtract(exec.Col("payload", exec.KindAny), exec.CompileJSONSpec([]string{"$.nested"}, false))
		plan := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys: []exec.Named{
				{Name: "k", Expr: exec.JSONExtract(nested, exec.CompileJSONSpec([]string{"$.k"}, false))},
				{Name: "a1", Expr: exec.JSONExtract(nested, exec.CompileJSONSpec([]string{"$.arr[1]"}, false))},
			},
			Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 2)
	})

	t.Run("inside_if_case_coalesce", func(t *testing.T) {
		src := exec.Col("payload", exec.KindAny)
		cond := exec.Eq(exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.ok"}, false)), exec.Bool(true))
		plan := &exec.Aggregate{
			Input: &exec.Scan{
				Filter: exec.Ne(exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.opt"}, false)), exec.Str("drop")),
			},
			Keys: []exec.Named{
				{Name: "a", Expr: exec.If(cond, exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.opt"}, false)), exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.tags[0]"}, false)))},
				{Name: "b", Expr: exec.Coalesce(exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.opt"}, false)), exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.nested.k"}, false)), exec.Str("none"))},
			},
			Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 2)
	})

	t.Run("above_aggregate_post_and_having", func(t *testing.T) {
		agg := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys:  []exec.Named{{Name: "meta", Expr: exec.Col("meta", exec.KindAny)}},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		plan := &exec.Project{
			Input: &exec.Filter{
				Input: agg,
				Cond:  exec.Ne(exec.JSONExtract(exec.Col("meta", exec.KindAny), exec.CompileJSONSpec([]string{"$.svc"}, false)), exec.Str("worker")),
			},
			Exprs: []exec.Named{
				{Name: "svc", Expr: exec.JSONExtract(exec.Col("meta", exec.KindAny), exec.CompileJSONSpec([]string{"$.svc"}, false))},
				{Name: "code", Expr: exec.JSONExtract(exec.Col("meta", exec.KindAny), exec.CompileJSONSpec([]string{"$.code"}, false))},
				{Name: "n", Expr: exec.Col("n", exec.KindAny)},
			},
		}
		check(t, snap, rows, plan, false, 2)
	})

	t.Run("sort_dedup_limit", func(t *testing.T) {
		src := exec.Col("meta", exec.KindAny)
		plan := &exec.Sort{
			Input: &exec.Project{
				Input: &exec.Scan{},
				Exprs: []exec.Named{
					{Name: "_time", Expr: exec.Time()},
					{Name: "svc", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.svc"}, false))},
					{Name: "code", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.code"}, false))},
				},
			},
			By:    []exec.Order{{Column: "_time", Desc: true}},
			Dedup: &exec.Dedup{Keys: []*exec.Expr{exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.svc"}, false))}, Count: 1},
			Limit: 10,
		}
		check(t, snap, rows, plan, true, 2)
	})
}

func TestShreddedJSONOverflowRestParity(t *testing.T) {
	t.Parallel()
	// Force _rest overflow with MaxColumns: 3 so commit.op gets a column, while
	// commit.extra, commit.meta.k, and whole-object overflow live in _rest.
	docs := [][]byte{
		[]byte(`{"ts":1700000001,"commit":{"op":"create","extra":"e1","meta":{"k":"m1","tags":["x","y"]}},"other":{"a":1}}`),
		[]byte(`{"ts":1700000002,"commit":{"op":"delete","extra":"e2","meta":{"k":"m2","tags":["z"]}},"other":{"a":2}}`),
		[]byte(`{"ts":1700000003,"commit":{"op":"update","meta":{"k":"m3"}},"other":{"a":3}}`),
	}
	batch := shred.NewBatch(shred.Options{TimeField: "ts", MaxColumns: 3})
	for _, d := range docs {
		if err := batch.AddJSON(d, 0); err != nil {
			t.Fatal(err)
		}
	}
	if batch.Lookup(shred.RestPath, vec.KindVariant) == nil {
		t.Fatal("expected _rest overflow column to be populated")
	}
	var buf bytes.Buffer
	pw := part.NewWriter(&buf, part.Options{})
	if err := pw.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	tbl := colstore.NewTable()
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()
	snap := tbl.Snapshot()
	defer snap.Release()

	rows := make([]refRow, len(docs))
	for i, d := range docs {
		rows[i] = flatten(t, d, "ts")
	}

	commit := exec.Col("commit", exec.KindAny)
	other := exec.Col("other", exec.KindAny)
	plan := &exec.Project{
		Input: &exec.Scan{},
		Exprs: []exec.Named{
			{Name: "_time", Expr: exec.Time()},
			{Name: "op", Expr: exec.JSONExtract(commit, exec.CompileJSONSpec([]string{"$.op"}, false))},
			{Name: "extra", Expr: exec.JSONExtract(commit, exec.CompileJSONSpec([]string{"$.extra"}, false))},
			{Name: "meta_k", Expr: exec.JSONExtract(commit, exec.CompileJSONSpec([]string{"$.meta.k"}, false))},
			{Name: "meta_obj", Expr: exec.JSONExtract(commit, exec.CompileJSONSpec([]string{"$.meta"}, false))},
			{Name: "tag_last", Expr: exec.JSONExtract(commit, exec.CompileJSONSpec([]string{"$.meta.tags[-1]"}, false))},
			{Name: "other_a", Expr: exec.JSONExtract(other, exec.CompileJSONSpec([]string{"$.a"}, false))},
		},
	}
	check(t, snap, rows, plan, false, 1)
	check(t, snap, rows, plan, false, 2)
}

func TestShreddedJSONPredicatePushdownVariantParity(t *testing.T) {
	t.Parallel()
	// Mix string, int, bool, null, and KindVariant array values in the same
	// shredded leaf column commit.val to verify pushdown never diverges on variants.
	docs := [][]byte{
		[]byte(`{"ts":1700000001,"commit":{"val":"create","seq":10,"ok":true}}`),
		[]byte(`{"ts":1700000002,"commit":{"val":"delete","seq":20,"ok":false}}`),
		[]byte(`{"ts":1700000003,"commit":{"val":["a"],"seq":["x"],"ok":["y"]}}`),
		[]byte(`{"ts":1700000004,"commit":{"val":null,"seq":null,"ok":null}}`),
		[]byte(`{"ts":1700000005,"commit":{"val":10,"seq":"20","ok":true}}`),
	}
	tbl := buildTable(t, docs, "ts", layout{name: "mixed-leaf", blockRows: 2, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()
	rows := make([]refRow, len(docs))
	for i, d := range docs {
		rows[i] = flatten(t, d, "ts")
	}

	commit := exec.Col("commit", exec.KindAny)
	valSpec := exec.CompileJSONSpec([]string{"$.val"}, false)
	seqSpec := exec.CompileJSONSpec([]string{"$.seq"}, false)
	okSpec := exec.CompileJSONSpec([]string{"$.ok"}, false)

	filters := []struct {
		name string
		cond *exec.Expr
	}{
		{"eq_str", exec.Eq(exec.JSONExtract(commit, valSpec), exec.Str("create"))},
		{"ne_str", exec.Ne(exec.JSONExtract(commit, valSpec), exec.Str("create"))},
		{"eq_container_str", exec.Eq(exec.JSONExtract(commit, valSpec), exec.Str(`["a"]`))},
		{"ge_int", exec.Ge(exec.JSONExtract(commit, seqSpec), exec.Int(15))},
		{"ne_int", exec.Ne(exec.JSONExtract(commit, seqSpec), exec.Int(10))},
		{"eq_bool", exec.Eq(exec.JSONExtract(commit, okSpec), exec.Bool(true))},
		{"ne_bool", exec.Ne(exec.JSONExtract(commit, okSpec), exec.Bool(true))},
		{"bare_bool", exec.JSONExtract(commit, okSpec)},
		{"in_str", exec.In(exec.JSONExtract(commit, valSpec), map[string]struct{}{"create": {}, "delete": {}})},
		{"in_container_str", exec.In(exec.JSONExtract(commit, valSpec), map[string]struct{}{"create": {}, `["a"]`: {}})},
	}
	for _, tc := range filters {
		t.Run(tc.name, func(t *testing.T) {
			plan := &exec.Project{
				Input: &exec.Scan{Filter: tc.cond},
				Exprs: []exec.Named{{Name: "_time", Expr: exec.Time()}},
			}
			check(t, snap, rows, plan, false, 1)
			check(t, snap, rows, plan, false, 2)
		})
	}
}

func TestJSONExtractAdaptiveDictSpillParity(t *testing.T) {
	t.Parallel()
	// Exercise every jsonOutSink transition (Const, Dict, nullable Dict,
	// cardinality spill >128, mixed-kind spill, AsVariant explicit-null spill,
	// and byte-cap spill) across multi-block flat JSON.
	const n = 220
	pad := make([]byte, 200)
	for i := range pad {
		pad[i] = 'a' + byte(i%26)
	}
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		mix := fmt.Sprintf(`"m%d"`, i%4)
		if i == 140 {
			mix = `777`
		}
		opt := fmt.Sprintf(`"o%d"`, i%3)
		if i%9 == 0 {
			opt = `null`
		}
		payload := fmt.Sprintf(
			`{"const":"same","low":"l%d","opt":%s,"high":"h-%04d","mix":%s,"big":"%s-%04d"}`,
			i%6, opt, i, mix, string(pad), i,
		)
		docs[i] = fmt.Appendf(nil, `{"ts":%d,"payload":%q}`, 1_700_000_000+i, payload)
	}
	tbl := buildTable(t, docs, "ts", layout{name: "one", blockRows: 256, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()
	rows := make([]refRow, n)
	for i, d := range docs {
		rows[i] = flatten(t, d, "ts")
	}

	src := exec.Col("payload", exec.KindAny)
	plan := &exec.Project{
		Input: &exec.Scan{},
		Exprs: []exec.Named{
			{Name: "_time", Expr: exec.Time()},
			{Name: "c", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.const"}, false))},
			{Name: "low", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.low"}, false))},
			{Name: "opt", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.opt"}, false))},
			{Name: "opt_var", Expr: exec.JSONExtract(src, exec.CompileLiteralKeyJSONSpec([]string{"opt"}, true))},
			{Name: "high", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.high"}, false))},
			{Name: "mix", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.mix"}, false))},
			{Name: "big", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.big"}, false))},
		},
	}
	check(t, snap, rows, plan, false, 1)
	check(t, snap, rows, plan, false, 4)

	aggPlan := &exec.Aggregate{
		Input: &exec.Scan{
			Filter: exec.Eq(exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.low"}, false)), exec.Str("l2")),
		},
		Keys: []exec.Named{
			{Name: "opt", Expr: exec.JSONExtract(src, exec.CompileJSONSpec([]string{"$.opt"}, false))},
		},
		Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
	}
	check(t, snap, rows, aggPlan, false, 2)
}

func TestRowExprJSONExtractSinglePass(t *testing.T) {
	t.Parallel()
	src := exec.Col("s", exec.KindAny)
	specA := exec.CompileJSONSpec([]string{"$.a"}, false)
	specB := exec.CompileJSONSpec([]string{"$.b"}, false)
	expr := exec.Add(
		exec.JSONExtract(src, specA),
		exec.Add(exec.Str(":"), exec.JSONExtract(src, specB)),
	)
	re := exec.NewRowExpr(expr)

	varObj, mark := variant.BeginObject(nil)
	varObj = variant.AppendString(variant.AppendKey(varObj, []byte("a")), []byte("va"))
	varObj = variant.AppendString(variant.AppendKey(varObj, []byte("b")), []byte("vb"))
	varObj = variant.End(varObj, mark)

	cases := []struct {
		in       exec.Value
		wantKind vec.Kind
		wantStr  string
	}{
		{exec.Value{Kind: vec.KindString, Bytes: []byte(`{"a":"foo","b":"bar","c":123}`)}, vec.KindString, "foo:bar"},
		{exec.Value{Kind: vec.KindVariant, Bytes: varObj}, vec.KindString, "va:vb"},
		{exec.Value{Kind: vec.KindString, Bytes: []byte(`{"a":"only"}`)}, vec.KindNull, ""},
		{exec.Value{Kind: vec.KindString, Bytes: []byte(`not-json`)}, vec.KindNull, ""},
		{exec.Value{Kind: vec.KindNull}, vec.KindNull, ""},
	}
	for i, tc := range cases {
		got := re.Value(mapRow{"s": tc.in})
		if got.Kind != tc.wantKind || (tc.wantKind == vec.KindString && string(got.Bytes) != tc.wantStr) {
			t.Fatalf("case %d: got (%v, %q), want (%v, %q)", i, got.Kind, string(got.Bytes), tc.wantKind, tc.wantStr)
		}
	}

	// Verify AsVariant keeps explicit null distinct from missing.
	reVar := exec.NewRowExpr(exec.JSONExtract(src, exec.CompileLiteralKeyJSONSpec([]string{"n"}, true)))
	if v := reVar.Value(mapRow{"s": exec.Value{Kind: vec.KindString, Bytes: []byte(`{"n":null}`)}}); v.Kind != vec.KindNull {
		t.Fatalf("AsVariant explicit null: got %v, want KindNull", v.Kind)
	}
	if v := reVar.Value(mapRow{"s": exec.Value{Kind: vec.KindString, Bytes: []byte(`{"x":1}`)}}); v.Kind != exec.KindAny {
		t.Fatalf("AsVariant missing key: got %v, want KindAny", v.Kind)
	}
}
