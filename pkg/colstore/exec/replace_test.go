package exec_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestOpRegexpReplaceQueriesMatchReference(t *testing.T) {
	t.Parallel()
	// Mix ASCII URLs, Cyrillic/CJK/emoji URLs, unmatched app URIs, empty strings,
	// nulls, missing fields, non-string scalars (int, whole/fractional float,
	// bool, variant array/object), low-card dict, and >256-entry dict16 columns.
	var docs [][]byte
	for i := 0; i < 420; i++ {
		code16 := fmt.Sprintf("grp-%02d-item-%03d", i%10, i%300)
		var url, ref, msg string
		switch i % 10 {
		case 0, 1, 2:
			url = fmt.Sprintf("http://example%d.com/path/%d?q=alpha&p=%d", i%7, i, i%5)
			ref = fmt.Sprintf("https://www.domain%02d.example.com/page/%d", i%12, i)
			msg = fmt.Sprintf("trace-id=%04d level=INFO host=web-%02d", i, i%4)
		case 3:
			url = fmt.Sprintf("https://shop.ru/поиск?q=новости+%d+дня&cat=%d", i, i%5)
			ref = fmt.Sprintf("http://news.ru/статья/%d/обзор", i)
			msg = fmt.Sprintf("日本語-trace-%d 🚀 café", i)
		case 4:
			url = fmt.Sprintf("http://emoji.test/%d/🚀🎉/end", i)
			ref = fmt.Sprintf("android-app://com.app.%d/open", i)
			msg = fmt.Sprintf("err: foo=11 foo=22 bar=%d", i)
		case 5:
			url = ""
			ref = ""
			msg = ""
		case 6:
			// Sparse missing URL / Referer / msg on some rows, null on others.
			if i%2 == 0 {
				docs = append(docs, []byte(fmt.Sprintf(
					`{"ts":%d,"cid":%d,"code16":%q,"tag":"const-val","repl":"X","mixed":null,"obj":{"a":1}}`,
					1_700_000_000+i, i%5, code16)))
			} else {
				docs = append(docs, []byte(fmt.Sprintf(
					`{"ts":%d,"cid":%d,"URL":null,"Referer":null,"msg":null,"code16":%q,"tag":"const-val","repl":"Y","mixed":2.0,"obj":{"a":2}}`,
					1_700_000_000+i, i%5, code16)))
			}
			continue
		default:
			url = fmt.Sprintf("https://www.site%d.org/a/b/c/%d", i%9, i)
			ref = fmt.Sprintf("https://domain%02d.example.com/x/%d", i%12, i)
			msg = fmt.Sprintf("trace-%d-trace-%d", i%7, i%3)
		}

		var mixed string
		switch i % 5 {
		case 0:
			mixed = fmt.Sprintf(`"val-%d"`, i%7)
		case 1:
			mixed = fmt.Sprintf("%d", 100+i%5)
		case 2:
			mixed = "2.0"
		case 3:
			mixed = "1.5"
		case 4:
			mixed = `["a","é"]`
		}
		repl := "R" + fmt.Sprintf("%d", i%3)
		docs = append(docs, []byte(fmt.Sprintf(
			`{"ts":%d,"cid":%d,"URL":%q,"Referer":%q,"msg":%q,"code16":%q,"tag":"const-val","repl":%q,"mixed":%s,"obj":{"a":%d}}`,
			1_700_000_000+i, i%5, url, ref, msg, code16, repl, mixed, i%3)))
	}

	tbl := buildTable(t, docs, "ts", layout{name: "multi", blockRows: 128, parts: 2})
	snap := tbl.Snapshot()
	defer snap.Release()

	refRows := make([]refRow, len(docs))
	for i, doc := range docs {
		refRows[i] = flatten(t, doc, "ts")
	}

	now := time.Date(2026, 2, 15, 0, 0, 0, 0, time.UTC)
	queries := []struct {
		name    string
		ppl     string
		ordered bool
	}{
		{
			name: "clickbench_q28",
			ppl: `source=hits | where URL != ''
				| eval t = regexp_replace(URL, '[\x00-\x7F]+', ''),
				       n = length(URL) + length(t)
				         + length(regexp_replace(t, '[\x{80}-\x{7FF}]+', ''))
				         + length(regexp_replace(t, '[\x{80}-\x{FFFF}]+', ''))
				| stats avg(n) as l, count() as c by cid
				| sort - l, cid | head 10 | fields cid, l, c`,
			ordered: true,
		},
		{
			name: "clickbench_q29",
			ppl: `source=hits | where Referer != ''
				| eval k = regexp_replace(Referer, '^https?://(?:www\.)?([^/]+)/.*$', '$1'),
				       t = regexp_replace(Referer, '[\x00-\x7F]+', ''),
				       n = length(Referer) + length(t)
				         + length(regexp_replace(t, '[\x{80}-\x{7FF}]+', ''))
				         + length(regexp_replace(t, '[\x{80}-\x{FFFF}]+', ''))
				| stats avg(n) as l, count() as c, min(Referer) as mr by k
				| sort - l, k | head 15 | fields k, l, c, mr`,
			ordered: true,
		},
		{
			name:    "literal_replace_flat_and_dict",
			ppl:     `source=hits | eval a = replace(msg, 'trace', 'tr'), b = replace(code16, 'grp-', 'g:') | stats count() as c by a, b`,
			ordered: false,
		},
		{
			name:    "rex_sed_first_and_global",
			ppl:     `source=hits | rex field=msg mode=sed "s/trace/TR/" | eval g = regexp_replace(msg, 'trace', 'ALL') | stats count() as c by msg, g`,
			ordered: false,
		},
		{
			name:    "mixed_kind_canonical_text",
			ppl:     `source=hits | eval m = regexp_replace(mixed, '[0-9]+', '#') | stats count() as c by m`,
			ordered: false,
		},
		{
			name:    "const_column_replace",
			ppl:     `source=hits | eval x = regexp_replace(tag, 'const', 'fixed') | stats count() as c by x`,
			ordered: false,
		},
		{
			name:    "where_and_stats_shared_replace",
			ppl:     `source=hits | eval d = regexp_replace(Referer, '^https?://(?:www\.)?([^/]+)/.*$', '$1') | where d != '' and d != 'news.ru' | stats count() as c by d | sort d`,
			ordered: true,
		},
		{
			name:    "conditional_branch_replace",
			ppl:     `source=hits | eval d = regexp_replace(Referer, '^https?://(?:www\.)?([^/]+)/.*$', '$1') | eval out = if(cid > 1, d, 'low') | stats count() as c by out`,
			ordered: false,
		},
		{
			name:    "post_agg_and_having_replace",
			ppl:     `source=hits | stats count() as c by code16 | eval g = regexp_replace(code16, '^grp-(\d+)-.*$', '$1') | where regexp_replace(code16, '^grp-(\d+)-.*$', '$1') != '00' | sort code16 | fields code16, g, c`,
			ordered: true,
		},
		{
			name:    "row_projection_and_sort",
			ppl:     `source=hits | eval d = regexp_replace(Referer, '^https?://(?:www\.)?([^/]+)/.*$', '$1') | sort d, ts | head 20 | fields ts, d`,
			ordered: true,
		},
		{
			name:    "dynamic_replacement_fallback",
			ppl:     `source=hits | eval m = regexp_replace(msg, 'trace', repl) | stats count() as c by m`,
			ordered: false,
		},
		{
			name:    "backslash_group_template",
			ppl:     `source=hits | eval m = regexp_replace(code16, '^grp-(\d+)-item-(\d+)$', '\2:\1:\$\\') | stats count() as c by m`,
			ordered: false,
		},
		{
			name:    "empty_match_replace",
			ppl:     `source=hits | eval m = regexp_replace(tag, 'z*', '-') | stats count() as c by m`,
			ordered: false,
		},
		{
			name:    "octet_length_with_regexp_replace",
			ppl:     `source=hits | where Referer != '' | eval k = regexp_replace(Referer, '^https?://(?:www\.)?([^/]+)/.*$', '$1'), bl = octet_length(Referer), kl = octet_length(k) | stats avg(bl) as ab, avg(kl) as ak, count() as c by k | sort k`,
			ordered: true,
		},
		{
			name:    "regexp_match_and_like",
			ppl:     `source=hits | where regexp_match(URL, '^https?://') and like(code16, 'grp-0%') | stats count() as c by cid`,
			ordered: false,
		},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := pplPlan(tc.ppl, now)
			if err != nil {
				t.Fatalf("plan %s: %v", tc.name, err)
			}
			for _, workers := range []int{1, 4} {
				check(t, snap, refRows, plan, tc.ordered, workers)
			}
		})
	}
}

func TestOpRegexpReplaceAndExtractDirectPlans(t *testing.T) {
	t.Parallel()
	var docs [][]byte
	for i := 0; i < 64; i++ {
		if i%8 == 0 {
			docs = append(docs, []byte(fmt.Sprintf(`{"ts":%d,"s":"ascii-only-%d","n":%d,"f":2.0}`, 1_700_000_000+i, i, i)))
		} else if i%8 == 1 {
			docs = append(docs, []byte(fmt.Sprintf(`{"ts":%d,"s":"foo-bar-foo-%d","n":%d,"f":1.5}`, 1_700_000_000+i, i, i)))
		} else if i%8 == 2 {
			docs = append(docs, []byte(fmt.Sprintf(`{"ts":%d,"s":null,"n":%d,"f":2.0}`, 1_700_000_000+i, i)))
		} else {
			docs = append(docs, []byte(fmt.Sprintf(`{"ts":%d,"s":"http://www.h%d.io/p/%d","n":%d,"f":3.0}`, 1_700_000_000+i, i%4, i, i)))
		}
	}
	tbl := buildTable(t, docs, "ts", layout{name: "single", blockRows: 32, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()
	refRows := make([]refRow, len(docs))
	for i, doc := range docs {
		refRows[i] = flatten(t, doc, "ts")
	}

	specAll, err := exec.NewReplaceSpec("foo", "X", false)
	if err != nil {
		t.Fatal(err)
	}
	specFirst, err := exec.NewReplaceSpec("foo", "X", true)
	if err != nil {
		t.Fatal(err)
	}
	specHost, err := exec.NewReplaceSpec(`^https?://(?:www\.)?([^/]+)/.*$`, "$1", false)
	if err != nil {
		t.Fatal(err)
	}
	extSpec, err := exec.NewRegexSpec(`^https?://(?:www\.)?([^/]+)/(.*)$`)
	if err != nil {
		t.Fatal(err)
	}
	floatExtSpec, err := exec.NewRegexSpec(`^(\d+\.\d+)$`)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("first_only_vs_all_cse_separation", func(t *testing.T) {
		plan := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys: []exec.Named{
				{Name: "all", Expr: exec.RegexpReplace(exec.Col("s", exec.KindAny), specAll)},
				{Name: "first", Expr: exec.RegexpReplace(exec.Col("s", exec.KindAny), specFirst)},
			},
			Aggs: []exec.Agg{{Name: "c", Func: exec.Count}},
		}
		check(t, snap, refRows, plan, false, 1)
		check(t, snap, refRows, plan, false, 4)
	})

	t.Run("const_folded_group_key", func(t *testing.T) {
		plan := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys: []exec.Named{
				{Name: "k1", Expr: exec.RegexpReplace(exec.Str("https://www.example.com/a/b"), specHost)},
				{Name: "k2", Expr: exec.ExtractIR(exec.Str("https://www.example.com/a/b"), extSpec, 1)},
			},
			Aggs: []exec.Agg{{Name: "c", Func: exec.Count}},
		}
		check(t, snap, refRows, plan, false, 1)
	})

	t.Run("extract_ir_whole_float_and_groups", func(t *testing.T) {
		plan := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys: []exec.Named{
				{Name: "host", Expr: exec.ExtractIR(exec.Col("s", exec.KindAny), extSpec, 1)},
				{Name: "path", Expr: exec.ExtractIR(exec.Col("s", exec.KindAny), extSpec, 2)},
				{Name: "fstr", Expr: exec.ExtractIR(exec.Col("f", exec.KindAny), floatExtSpec, 1)},
			},
			Aggs: []exec.Agg{{Name: "c", Func: exec.Count}},
		}
		check(t, snap, refRows, plan, false, 1)
		check(t, snap, refRows, plan, false, 4)
	})

	t.Run("irplan_lowers_regexp_replace_and_regexp_extract", func(t *testing.T) {
		opts := irplan.Options{}
		repCall := &ir.Call{
			Func: ir.MustFunc("regexp_replace"),
			Args: []ir.Expr{
				&ir.FieldRef{Name: "s", T: ir.Type{Kind: ir.KindString}},
				&ir.Literal{V: "foo", T: ir.Type{Kind: ir.KindString}},
				&ir.Literal{V: "bar", T: ir.Type{Kind: ir.KindString}},
			},
			T: ir.Type{Kind: ir.KindString},
		}
		gotRep, err := irplan.Expr(repCall, opts)
		if err != nil {
			t.Fatal(err)
		}
		if gotRep.Op != exec.OpRegexpReplace || gotRep.Replace == nil || gotRep.Replace.FirstOnly {
			t.Fatalf("regexp_replace lowered to %+v, want OpRegexpReplace(FirstOnly=false)", gotRep)
		}

		repFirstCall := &ir.Call{
			Func: ir.MustFunc("regexp_replace_first"),
			Args: repCall.Args,
			T:    ir.Type{Kind: ir.KindString},
		}
		gotFirst, err := irplan.Expr(repFirstCall, opts)
		if err != nil {
			t.Fatal(err)
		}
		if gotFirst.Op != exec.OpRegexpReplace || gotFirst.Replace == nil || !gotFirst.Replace.FirstOnly {
			t.Fatalf("regexp_replace_first lowered to %+v, want OpRegexpReplace(FirstOnly=true)", gotFirst)
		}

		extCall := &ir.Call{
			Func: ir.MustFunc("regexp_extract"),
			Args: []ir.Expr{
				&ir.FieldRef{Name: "s", T: ir.Type{Kind: ir.KindString}},
				&ir.Literal{V: `^https?://([^/]+)/`, T: ir.Type{Kind: ir.KindString}},
				&ir.Literal{V: int64(1), T: ir.Type{Kind: ir.KindInt}},
			},
			T: ir.Type{Kind: ir.KindString},
		}
		gotExt, err := irplan.Expr(extCall, opts)
		if err != nil {
			t.Fatal(err)
		}
		if gotExt.Op != exec.OpExtract || !gotExt.IRText || gotExt.Group != 1 || gotExt.EmptyOnMiss {
			t.Fatalf("regexp_extract lowered to %+v, want OpExtract(IRText=true, Group=1)", gotExt)
		}

		// Timestamp arg stays on OpFunc so irfunc formats timestamps identically.
		tsRepCall := &ir.Call{
			Func: ir.MustFunc("regexp_replace"),
			Args: []ir.Expr{
				&ir.FieldRef{Name: "ts", T: ir.Type{Kind: ir.KindTimestamp}},
				&ir.Literal{V: "2026", T: ir.Type{Kind: ir.KindString}},
				&ir.Literal{V: "2027", T: ir.Type{Kind: ir.KindString}},
			},
			T: ir.Type{Kind: ir.KindString},
		}
		gotTS, err := irplan.Expr(tsRepCall, opts)
		if err != nil {
			t.Fatal(err)
		}
		if gotTS.Op != exec.OpFunc {
			t.Fatalf("timestamp regexp_replace lowered to %v, want OpFunc", gotTS.Op)
		}

		// Invalid regex must still fail at plan time.
		badCall := &ir.Call{
			Func: ir.MustFunc("regexp_replace"),
			Args: []ir.Expr{
				&ir.FieldRef{Name: "s", T: ir.Type{Kind: ir.KindString}},
				&ir.Literal{V: "[unclosed", T: ir.Type{Kind: ir.KindString}},
				&ir.Literal{V: "", T: ir.Type{Kind: ir.KindString}},
			},
			T: ir.Type{Kind: ir.KindString},
		}
		if _, err := irplan.Expr(badCall, opts); err == nil {
			t.Fatal("expected error for invalid regex in regexp_replace")
		}
	})

	t.Run("shredded_object_rejected", func(t *testing.T) {
		objDocs := [][]byte{
			[]byte(`{"ts":1,"obj":{"a":1}}`),
			[]byte(`{"ts":2,"obj":{"a":2}}`),
		}
		objTbl := buildTable(t, objDocs, "ts", layout{name: "obj", blockRows: 16, parts: 1})
		objSnap := objTbl.Snapshot()
		defer objSnap.Release()

		plan := &exec.Project{
			Input: &exec.Scan{},
			Exprs: []exec.Named{{Name: "r", Expr: exec.RegexpReplace(exec.Col("obj", exec.KindAny), specAll)}},
		}
		_, err := exec.Run(context.Background(), objSnap, plan, exec.Options{Workers: 1})
		if !errors.Is(err, exec.ErrUnsupported) {
			t.Fatalf("shredded object err = %v, want ErrUnsupported", err)
		}
	})

	t.Run("row_expr_matches_all_and_first", func(t *testing.T) {
		eAll := exec.NewRowExpr(exec.RegexpReplace(exec.Col("s", exec.KindAny), specAll))
		eFirst := exec.NewRowExpr(exec.RegexpReplace(exec.Col("s", exec.KindAny), specFirst))
		row := mapRow{"s": exec.Value{Kind: vec.KindString, Bytes: []byte("foo-bar-foo")}}
		if got := string(eAll.Value(row).Bytes); got != "X-bar-X" {
			t.Fatalf("RowExpr all = %q, want %q", got, "X-bar-X")
		}
		if got := string(eFirst.Value(row).Bytes); got != "X-bar-foo" {
			t.Fatalf("RowExpr first = %q, want %q", got, "X-bar-foo")
		}
	})
}
