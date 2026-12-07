package exec

import (
	"bytes"
	"errors"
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
}
