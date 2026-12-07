package exec

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestJSONExtractCoalesceCompile(t *testing.T) {
	specA := CompileJSONSpec([]string{"$.a"}, false)
	specB := CompileJSONSpec([]string{"$.b"}, false)
	specC := CompileJSONSpec([]string{"$.c.d"}, false)
	specAVar := CompileLiteralKeyJSONSpec([]string{"a"}, true)
	specMulti := CompileJSONSpec([]string{"$.a", "$.b"}, false)

	t.Run("coalesces_filter_and_agg_dedups_paths", func(t *testing.T) {
		src := Col("payload", KindAny)
		plan := &Aggregate{
			Input: &Scan{Filter: Ne(JSONExtract(src, specA), Str("skip"))},
			Keys: []Named{
				{Name: "a", Expr: JSONExtract(Col("payload", KindAny), CompileJSONSpec([]string{"$.a"}, false))},
				{Name: "b", Expr: JSONExtract(src, specB)},
				{Name: "c", Expr: JSONExtract(src, specC)},
			},
			Aggs: []Agg{{Name: "n", Func: Count}},
		}
		q, err := compile(nil, plan)
		if err != nil {
			t.Fatal(err)
		}
		if len(q.jsonGroups) != 1 {
			t.Fatalf("jsonGroups = %d, want 1", len(q.jsonGroups))
		}
		if got := len(q.jsonGroups[0].outputs); got != 3 {
			t.Fatalf("jsonGroup outputs = %d, want 3", got)
		}
		if q.agg.keys[0].refs < 2 {
			t.Fatalf("shared $.a refs = %d, want >= 2", q.agg.keys[0].refs)
		}
	})

	t.Run("coalesces_json_extract_and_asVariant_same_source", func(t *testing.T) {
		src := Col("payload", KindAny)
		plan := &Project{
			Input: &Scan{},
			Exprs: []Named{
				{Name: "a", Expr: JSONExtract(src, specA)},
				{Name: "av", Expr: JSONExtract(src, specAVar)},
				{Name: "m", Expr: JSONExtract(src, specMulti)},
			},
		}
		q, err := compile(nil, plan)
		if err != nil {
			t.Fatal(err)
		}
		if len(q.jsonGroups) != 1 {
			t.Fatalf("jsonGroups = %d, want 1", len(q.jsonGroups))
		}
		if got := len(q.jsonGroups[0].outputs); got != 3 {
			t.Fatalf("jsonGroup outputs = %d, want 3", got)
		}
	})

	t.Run("separates_different_sources", func(t *testing.T) {
		plan := &Project{
			Input: &Scan{},
			Exprs: []Named{
				{Name: "a", Expr: JSONExtract(Col("p1", KindAny), specA)},
				{Name: "b", Expr: JSONExtract(Col("p2", KindAny), specA)},
			},
		}
		q, err := compile(nil, plan)
		if err != nil {
			t.Fatal(err)
		}
		if len(q.jsonGroups) != 2 {
			t.Fatalf("jsonGroups = %d, want 2", len(q.jsonGroups))
		}
	})

	t.Run("branch_isolation_and_parentMemo", func(t *testing.T) {
		src := Col("payload", KindAny)
		cond := Eq(Col("status", KindAny), Int(500))
		plan := &Aggregate{
			Input: &Scan{Filter: Ne(JSONExtract(src, specA), Str("drop"))},
			Keys: []Named{
				{Name: "x", Expr: If(cond, JSONExtract(src, specA), JSONExtract(src, specB))},
			},
			Aggs: []Agg{{Name: "n", Func: Count}},
		}
		q, err := compile(nil, plan)
		if err != nil {
			t.Fatal(err)
		}
		if len(q.jsonGroups) != 3 {
			t.Fatalf("jsonGroups = %d, want 3", len(q.jsonGroups))
		}
		ifExpr := q.agg.keys[0]
		if ifExpr.args[1].parentMemo == nil {
			t.Fatal("then-branch $.a should link parentMemo to top-level $.a")
		}
		if ifExpr.args[2].parentMemo != nil {
			t.Fatal("else-branch $.b should not link parentMemo")
		}
	})

	t.Run("condition_distinguishes_json_params", func(t *testing.T) {
		k1, ok1 := condition(nil, Eq(JSONExtract(Col("payload", KindAny), specA), Str("x")))
		k2, ok2 := condition(nil, Eq(JSONExtract(Col("payload", KindAny), specB), Str("x")))
		k3, ok3 := condition(nil, Eq(JSONExtract(Col("payload", KindAny), specAVar), Str("x")))
		k4, ok4 := condition(nil, Eq(JSONExtract(Col("payload", KindAny), specMulti), Str("x")))
		if !ok1 || !ok2 || !ok3 || !ok4 {
			t.Fatalf("condition ok = (%v, %v, %v, %v), want all true", ok1, ok2, ok3, ok4)
		}
		keys := []string{string(k1), string(k2), string(k3), string(k4)}
		for i := range keys {
			for j := i + 1; j < len(keys); j++ {
				if keys[i] == keys[j] {
					t.Fatalf("conditions %d and %d collided: %q", i, j, keys[i])
				}
			}
		}
	})
}

func TestJSONExtractEmptyDictColumn(t *testing.T) {
	for _, asVar := range []bool{false, true} {
		name := "json_extract"
		if asVar {
			name = "spath_variant"
		}
		t.Run(name, func(t *testing.T) {
			specA := CompileJSONSpec([]string{"$.a"}, asVar)
			specB := CompileJSONSpec([]string{"$.b"}, asVar)
			plan := &Project{
				Input: &Scan{},
				Exprs: []Named{
					{Name: "a", Expr: JSONExtract(Col("payload", KindAny), specA)},
					{Name: "b", Expr: JSONExtract(Col("payload", KindAny), specB)},
				},
			}
			q, err := compile(nil, plan)
			if err != nil {
				t.Fatal(err)
			}
			x := &execution{q: q}
			w := newWorker(x)
			defer w.release()
			const rows = 16
			w.rows = rows
			w.blockGen++
			pathIdx := q.rowExprs[0].args[0].path
			slot := pathIdx*kindSlots + int(vec.KindString) - 1
			w.state[slot] = slotDecoded
			w.cols[slot] = vec.Column{
				Kind:    vec.KindString,
				Layout:  vec.Dict,
				Rows:    rows,
				Valid:   make(vec.Bitmap, vec.BitmapWords(rows)),
				Offsets: []uint32{0},
				Codes8:  make([]uint8, rows),
			}
			for i, e := range q.rowExprs {
				o, err := w.operand(e, rows, nil)
				if err != nil {
					t.Fatalf("col %d: %v", i, err)
				}
				if !o.empty() {
					t.Fatalf("col %d: expected empty operand, got %+v", i, o)
				}
			}
		})
	}
}

func TestShreddedJSONCompileAndScanAhead(t *testing.T) {
	batch := shred.NewBatch(shred.Options{TimeField: "ts"})
	docs := []string{
		`{"ts":1700000001,"commit":{"op":"create","collection":"app.post","unused":"big","nested":{"a":1,"b":2}}}`,
		`{"ts":1700000002,"commit":{"op":"delete","collection":"app.like","unused":"big2","nested":{"a":3,"b":4}}}`,
	}
	for _, d := range docs {
		if err := batch.AddJSON([]byte(d), 0); err != nil {
			t.Fatal(err)
		}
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

	t.Run("targets_only_requested_leaf", func(t *testing.T) {
		plan := &Aggregate{
			Input: &Scan{},
			Keys: []Named{
				{Name: "op", Expr: JSONExtract(Col("commit", KindAny), CompileJSONSpec([]string{"$.op"}, false))},
			},
			Aggs: []Agg{{Name: "n", Func: Count}},
		}
		q, err := compile(snap, plan)
		if err != nil {
			t.Fatal(err)
		}
		if q.agg.keys[0].op != opShredJSON {
			t.Fatalf("op = %v, want opShredJSON", q.agg.keys[0].op)
		}
		if len(q.jsonGroups) != 0 {
			t.Fatalf("jsonGroups = %d, want 0", len(q.jsonGroups))
		}
		if q.paths[q.agg.keys[0].shred.target] != "commit.op" {
			t.Fatalf("target path = %q, want commit.op", q.paths[q.agg.keys[0].shred.target])
		}
		for i, name := range q.paths {
			if name == "commit.unused" || name == "commit.collection" || name == "commit.nested.a" {
				t.Fatalf("unread sibling column %q should not be in plan paths (ahead=%v)", name, q.ahead[i])
			}
		}
	})

	t.Run("missing_leaf_folds_to_null_literal", func(t *testing.T) {
		plan := &Project{
			Input: &Scan{},
			Exprs: []Named{
				{Name: "m", Expr: JSONExtract(Col("commit", KindAny), CompileJSONSpec([]string{"$.nonexistent"}, false))},
			},
		}
		q, err := compile(snap, plan)
		if err != nil {
			t.Fatal(err)
		}
		if q.rowExprs[0].op != OpLiteral || !q.rowExprs[0].lit.IsNull() {
			t.Fatalf("missing shredded leaf compiled to op=%v lit=%+v, want null literal", q.rowExprs[0].op, q.rowExprs[0].lit)
		}
		if len(q.paths) != 0 {
			t.Fatalf("missing shredded leaf added %d paths, want 0", len(q.paths))
		}
	})

	t.Run("subobject_dotted_key_and_multipath_fall_back", func(t *testing.T) {
		cases := []*JSONSpec{
			CompileJSONSpec([]string{"$.nested"}, false),
			CompileJSONSpec([]string{"$['a.b']"}, false),
			CompileJSONSpec([]string{"$.op", "$.collection"}, false),
			CompileJSONSpec([]string{"$.*"}, false),
		}
		for i, sp := range cases {
			plan := &Project{
				Input: &Scan{},
				Exprs: []Named{{Name: "v", Expr: JSONExtract(Col("commit", KindAny), sp)}},
			}
			_, err := compile(snap, plan)
			if !errors.Is(err, ErrUnsupported) {
				t.Fatalf("case %d (%s): err = %v, want ErrUnsupported", i, sp.Key, err)
			}
		}
	})

	t.Run("predicate_pushdown_and_block_skipping", func(t *testing.T) {
		const blocks = 8
		const perBlock = 128
		all := shred.NewBatch(shred.Options{TimeField: "ts"})
		for b := 0; b < blocks; b++ {
			for i := 0; i < perBlock; i++ {
				op := "common"
				if i%2 == 1 {
					op = "other"
				}
				seq := b*100 + i%50
				ok := false
				if b == blocks-1 && i < 5 {
					op = "rare_op"
					seq = 9000 + i
					ok = true
				}
				doc := fmt.Appendf(nil, `{"ts":%d,"commit":{"op":%q,"seq":%d,"ok":%t}}`, 1_700_000_000+b*perBlock+i, op, seq, ok)
				if err := all.AddJSON(doc, 0); err != nil {
					t.Fatal(err)
				}
			}
		}
		var buf bytes.Buffer
		all.SortBy([]string{"commit.op"})
		pw := part.NewWriter(&buf, part.Options{Ordered: true, SortKey: []string{"commit.op"}})
		blk := shred.NewBatch(shred.Options{})
		for row := 0; row < all.Rows; row += perBlock {
			blk.Reset()
			all.CopyRows(blk, row, min(row+perBlock, all.Rows))
			if err := pw.WriteBatch(blk); err != nil {
				t.Fatal(err)
			}
		}
		if err := pw.Close(); err != nil {
			t.Fatal(err)
		}
		partMulti, err := part.Open(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		tblMulti := colstore.NewTable()
		if err := tblMulti.Apply([]*colstore.Handle{colstore.NewHandle(partMulti, nil)}, nil); err != nil {
			t.Fatal(err)
		}
		defer tblMulti.Close()
		sMulti := tblMulti.Snapshot()
		defer sMulti.Release()

		commit := Col("commit", KindAny)
		opSpec := CompileJSONSpec([]string{"$.op"}, false)
		seqSpec := CompileJSONSpec([]string{"$.seq"}, false)
		okSpec := CompileJSONSpec([]string{"$.ok"}, false)
		opVarSpec := CompileLiteralKeyJSONSpec([]string{"op"}, true)

		// Equality on non-container string pushes down to predStrEq and skips blocks by sort key.
		qEq, err := compile(sMulti, &Aggregate{
			Input: &Scan{Filter: Eq(JSONExtract(commit, opSpec), Str("rare_op"))},
			Aggs:  []Agg{{Name: "n", Func: Count}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if qEq.filter.kind != predStrEq {
			t.Fatalf("eq filter kind = %v, want predStrEq", qEq.filter.kind)
		}
		resEq, err := Run(context.Background(), sMulti, &Aggregate{
			Input: &Scan{Filter: Eq(JSONExtract(commit, opSpec), Str("rare_op"))},
			Aggs:  []Agg{{Name: "n", Func: Count}},
		}, Options{Workers: 1})
		if err != nil {
			t.Fatal(err)
		}
		if got := resEq.Value(0, 0).Int; got != 5 {
			t.Fatalf("rare_op count = %d, want 5", got)
		}
		if resEq.Stats.SkippedByKey != blocks-1 {
			t.Fatalf("rare_op SkippedByKey = %d, want %d (stats=%+v)", resEq.Stats.SkippedByKey, blocks-1, resEq.Stats)
		}

		// Numeric comparison pushes down to predNum (inside predOr with predStr) and skips blocks via min/max.
		resNum, err := Run(context.Background(), sMulti, &Aggregate{
			Input: &Scan{Filter: Ge(JSONExtract(commit, seqSpec), Int(9000))},
			Aggs:  []Agg{{Name: "n", Func: Count}},
		}, Options{Workers: 1})
		if err != nil {
			t.Fatal(err)
		}
		if got := resNum.Value(0, 0).Int; got != 5 {
			t.Fatalf("seq >= 9000 count = %d, want 5", got)
		}
		if resNum.Stats.SkippedByStats != blocks-1 {
			t.Fatalf("seq >= 9000 SkippedByStats = %d, want %d (stats=%+v)", resNum.Stats.SkippedByStats, blocks-1, resNum.Stats)
		}

		// Bare boolean and bool equality push down to predBool.
		qBool, err := compile(sMulti, &Aggregate{
			Input: &Scan{Filter: JSONExtract(commit, okSpec)},
			Aggs:  []Agg{{Name: "n", Func: Count}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if qBool.filter.kind != predBool {
			t.Fatalf("bare bool filter kind = %v, want predBool", qBool.filter.kind)
		}

		// Inequality on json_extract string stays predExpr (variant safety), while AsVariant pushes down to predStr.
		qNe, err := compile(sMulti, &Aggregate{
			Input: &Scan{Filter: Ne(JSONExtract(commit, opSpec), Str("common"))},
			Aggs:  []Agg{{Name: "n", Func: Count}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if qNe.filter.kind != predExpr {
			t.Fatalf("json_extract != string kind = %v, want predExpr", qNe.filter.kind)
		}
		qNeVar, err := compile(sMulti, &Aggregate{
			Input: &Scan{Filter: Ne(JSONExtract(commit, opVarSpec), Str("common"))},
			Aggs:  []Agg{{Name: "n", Func: Count}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if qNeVar.filter.kind != predStr {
			t.Fatalf("AsVariant != string kind = %v, want predStr", qNeVar.filter.kind)
		}
		qContainer, err := compile(sMulti, &Aggregate{
			Input: &Scan{Filter: Eq(JSONExtract(commit, opSpec), Str(`["a"]`))},
			Aggs:  []Agg{{Name: "n", Func: Count}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if qContainer.filter.kind != predExpr {
			t.Fatalf("json_extract = container string kind = %v, want predExpr", qContainer.filter.kind)
		}
	})
}

func TestJSONBytesRowsAdaptiveDictLayouts(t *testing.T) {
	const rows = 200
	docs := make([][]byte, rows)
	longPad := make([]byte, 200)
	for i := range longPad {
		longPad[i] = 'a' + byte(i%26)
	}
	for i := 0; i < rows; i++ {
		mix := fmt.Sprintf(`"s%d"`, i%3)
		if i == 150 {
			mix = `42`
		}
		var payload string
		if i%10 == 0 {
			payload = fmt.Sprintf(`{"const":"only","low":"v%d","high":"u-%04d","mix":%s,"big":"%s-%04d"}`,
				i%5, i, mix, string(longPad), i)
		} else {
			payload = fmt.Sprintf(`{"const":"only","low":"v%d","opt":"p%d","high":"u-%04d","mix":%s,"big":"%s-%04d"}`,
				i%5, i%4, i, mix, string(longPad), i)
		}
		docs[i] = fmt.Appendf(nil, `{"ts":%d,"payload":%q}`, 1_700_000_000+i, payload)
	}
	batch := shred.NewBatch(shred.Options{TimeField: "ts"})
	for _, d := range docs {
		if err := batch.AddJSON(d, 0); err != nil {
			t.Fatal(err)
		}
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

	src := Col("payload", KindAny)
	plan := &Project{
		Input: &Scan{},
		Exprs: []Named{
			{Name: "c", Expr: JSONExtract(src, CompileJSONSpec([]string{"$.const"}, false))},
			{Name: "low", Expr: JSONExtract(src, CompileJSONSpec([]string{"$.low"}, false))},
			{Name: "opt", Expr: JSONExtract(src, CompileJSONSpec([]string{"$.opt"}, false))},
			{Name: "high", Expr: JSONExtract(src, CompileJSONSpec([]string{"$.high"}, false))},
			{Name: "mix", Expr: JSONExtract(src, CompileJSONSpec([]string{"$.mix"}, false))},
			{Name: "big", Expr: JSONExtract(src, CompileJSONSpec([]string{"$.big"}, false))},
		},
	}
	q, err := compile(snap, plan)
	if err != nil {
		t.Fatal(err)
	}
	x := &execution{q: q}
	w := newWorker(x)
	defer w.release()
	var blk part.Block
	if err := p.OpenBlock(0, &blk); err != nil {
		t.Fatal(err)
	}
	w.open(p, &blk)

	wantLayouts := []struct {
		name      string
		layout    vec.Layout
		wantValid bool
	}{
		{"const", vec.Const, false},
		{"low", vec.Dict, false},
		{"opt_nullable", vec.Dict, true},
		{"high_spill", vec.Flat, false},
		{"mix_spill", vec.Flat, true},
		{"big_spill", vec.Flat, false},
	}
	for i, tc := range wantLayouts {
		o, err := w.operand(q.rowExprs[i], rows, nil)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		sc := o.cols[vec.KindString]
		if sc == nil {
			t.Fatalf("%s: expected string column", tc.name)
		}
		if sc.Layout != tc.layout {
			t.Fatalf("%s: layout = %v, want %v", tc.name, sc.Layout, tc.layout)
		}
		if (sc.Valid != nil) != tc.wantValid {
			t.Fatalf("%s: Valid!=nil is %v, want %v", tc.name, sc.Valid != nil, tc.wantValid)
		}
	}
}
