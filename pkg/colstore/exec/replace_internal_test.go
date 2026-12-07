package exec

import (
	"bytes"
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func openInternalTable(t *testing.T, docs [][]byte, blockRows int) *colstore.Table {
	t.Helper()
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{})
	all := shred.NewBatch(shred.Options{TimeField: "ts"})
	for _, doc := range docs {
		if err := all.AddJSON(doc, 0); err != nil {
			t.Fatalf("%v in %s", err, doc)
		}
	}
	block := shred.NewBatch(shred.Options{})
	for row := 0; row < all.Rows; row += blockRows {
		block.Reset()
		all.CopyRows(block, row, min(row+blockRows, all.Rows))
		if err := w.WriteBatch(block); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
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
	t.Cleanup(tbl.Close)

	return tbl
}

func TestQ28SingleEvalAndEmptySkip(t *testing.T) {
	buildQ28 := func(sASCII, s2Byte, sBMP *ReplaceSpec) Node {
		url := Col("URL", KindAny)
		tExpr := RegexpReplace(url, sASCII)
		r2 := RegexpReplace(tExpr, s2Byte)
		rBMP := RegexpReplace(tExpr, sBMP)
		nExpr := Add(
			Add(Add(Length(url), Length(tExpr)), Length(r2)),
			Length(rBMP),
		)

		return &Aggregate{
			Input: &Scan{Filter: Ne(url, Str(""))},
			Keys:  []Named{{Name: "cid", Expr: Col("cid", KindAny)}},
			Aggs: []Agg{
				{Name: "l", Func: Avg, Arg: nExpr},
				{Name: "c", Func: Count},
			},
		}
	}

	t.Run("pure_ascii_flat_zero_per_row_invocations", func(t *testing.T) {
		const nRows = 1280
		docs := make([][]byte, nRows)
		for i := range docs {
			docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"cid":%d,"URL":"http://example.com/path/%06d?k=v"}`, 1_700_000_000+i, i%5, i))
		}
		tbl := openInternalTable(t, docs, 1024)
		snap := tbl.Snapshot()
		defer snap.Release()

		var cASCII, c2Byte, cBMP atomic.Int64
		sASCII, _ := NewReplaceSpec(`[\x00-\x7F]+`, "", false)
		sASCII.onCall = func() { cASCII.Add(1) }
		s2Byte, _ := NewReplaceSpec(`[\x{80}-\x{7FF}]+`, "", false)
		s2Byte.onCall = func() { c2Byte.Add(1) }
		sBMP, _ := NewReplaceSpec(`[\x{80}-\x{FFFF}]+`, "", false)
		sBMP.onCall = func() { cBMP.Add(1) }

		res, err := Run(context.Background(), snap, buildQ28(sASCII, s2Byte, sBMP), Options{Workers: 1})
		if err != nil {
			t.Fatal(err)
		}
		if res.Rows != 5 {
			t.Fatalf("rows = %d, want 5", res.Rows)
		}
		// Whole-block AllASCIIBecomesEmpty collapses t to Const("") without per-row calls;
		// downstream r2 and rBMP skip len("") < minInputLen.
		if cASCII.Load() != 0 || c2Byte.Load() != 0 || cBMP.Load() != 0 {
			t.Fatalf("invocations = (%d, %d, %d), want (0, 0, 0) on pure-ASCII flat blocks",
				cASCII.Load(), c2Byte.Load(), cBMP.Load())
		}
	})

	t.Run("mixed_flat_evals_t_once_and_skips_empty_downstream", func(t *testing.T) {
		const nRows = 1200
		docs := make([][]byte, nRows)
		nonASCII := 0
		for i := range docs {
			if i%10 == 0 {
				nonASCII++
				docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"cid":%d,"URL":"https://site.ru/p/%06d/новости-%d"}`, 1_700_000_000+i, i%5, i, i))
			} else {
				docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"cid":%d,"URL":"http://example.com/path/%06d?k=v"}`, 1_700_000_000+i, i%5, i))
			}
		}
		tbl := openInternalTable(t, docs, 1200)
		snap := tbl.Snapshot()
		defer snap.Release()

		var cASCII, c2Byte, cBMP atomic.Int64
		sASCII, _ := NewReplaceSpec(`[\x00-\x7F]+`, "", false)
		sASCII.onCall = func() { cASCII.Add(1) }
		s2Byte, _ := NewReplaceSpec(`[\x{80}-\x{7FF}]+`, "", false)
		s2Byte.onCall = func() { c2Byte.Add(1) }
		sBMP, _ := NewReplaceSpec(`[\x{80}-\x{FFFF}]+`, "", false)
		sBMP.onCall = func() { cBMP.Add(1) }

		_, err := Run(context.Background(), snap, buildQ28(sASCII, s2Byte, sBMP), Options{Workers: 1})
		if err != nil {
			t.Fatal(err)
		}
		// t is referenced 3 times (length(t), r2(t), rBMP(t)), but CSE memoizes it to 1x per row.
		if got := cASCII.Load(); got != nRows {
			t.Fatalf("cASCII = %d, want exactly %d (single eval via CSE)", got, nRows)
		}
		// r2 and rBMP skip the 90% empty strings because len("") < minInputLen.
		if got := c2Byte.Load(); got > int64(nonASCII) || got == 0 {
			t.Fatalf("c2Byte = %d, want in (0, %d]", got, nonASCII)
		}
		if got := cBMP.Load(); got > int64(nonASCII) || got == 0 {
			t.Fatalf("cBMP = %d, want in (0, %d]", got, nonASCII)
		}
	})
}

func TestRegexpReplaceWhereAndStatsMemoized(t *testing.T) {
	const nRows = 1200
	docs := make([][]byte, nRows)
	for i := range docs {
		docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"Referer":"https://www.dom%02d.com/p/%06d"}`, 1_700_000_000+i, i%20, i))
	}
	tbl := openInternalTable(t, docs, 1200)
	snap := tbl.Snapshot()
	defer snap.Release()

	var calls atomic.Int64
	spec, _ := NewReplaceSpec(`^https?://(?:www\.)?([^/]+)/.*$`, "$1", false)
	spec.onCall = func() { calls.Add(1) }

	dom := RegexpReplace(Col("Referer", KindAny), spec)
	plan := &Aggregate{
		Input: &Scan{Filter: Ne(dom, Str("dom00.com"))},
		Keys:  []Named{{Name: "k", Expr: RegexpReplace(Col("Referer", KindAny), spec)}},
		Aggs:  []Agg{{Name: "c", Func: Count}},
	}
	res, err := Run(context.Background(), snap, plan, Options{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows != 19 {
		t.Fatalf("rows = %d, want 19", res.Rows)
	}
	// Shared across WHERE and GROUP BY: must run once per row (nRows), not twice (2*nRows).
	if got := calls.Load(); got != nRows {
		t.Fatalf("calls = %d, want %d (shared across filter and agg)", got, nRows)
	}
}

func TestRegexpReplaceConditionalParentMemo(t *testing.T) {
	const nRows = 1200
	docs := make([][]byte, nRows)
	for i := range docs {
		docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"flag":%d,"Referer":"https://www.dom%02d.com/p/%06d"}`, 1_700_000_000+i, i%2, i%10, i))
	}
	tbl := openInternalTable(t, docs, 1200)
	snap := tbl.Snapshot()
	defer snap.Release()

	var calls atomic.Int64
	spec, _ := NewReplaceSpec(`^https?://(?:www\.)?([^/]+)/.*$`, "$1", false)
	spec.onCall = func() { calls.Add(1) }

	ref := Col("Referer", KindAny)
	plan := &Aggregate{
		Input: &Scan{Filter: Ne(RegexpReplace(ref, spec), Str("never"))},
		Keys: []Named{{
			Name: "k",
			Expr: If(Eq(Col("flag", KindAny), Int(1)), RegexpReplace(ref, spec), Str("other")),
		}},
		Aggs: []Agg{{Name: "c", Func: Count}},
	}
	_, err := Run(context.Background(), snap, plan, Options{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	// Top-level filter evaluates full block (memoFull=true); narrowed If then-branch
	// must reuse parentMemo instead of re-running regex.
	if got := calls.Load(); got != nRows {
		t.Fatalf("calls = %d, want %d (branch must reuse parentMemo)", got, nRows)
	}
}

func TestOpExtractSiblingCoalesceAndMinLenSkip(t *testing.T) {
	const nRows = 1200
	docs := make([][]byte, nRows)
	longRows := 0
	for i := range docs {
		if i%4 == 0 {
			// Shorter than minInputLen of "method=([A-Z]+) path=(/\S+) code=(\d+)"
			docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"msg":"x%d"}`, 1_700_000_000+i, i))
		} else {
			longRows++
			docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"msg":"method=GET path=/item/%06d code=%d"}`, 1_700_000_000+i, i, 200+i%5))
		}
	}
	tbl := openInternalTable(t, docs, 1200)
	snap := tbl.Snapshot()
	defer snap.Release()

	var calls atomic.Int64
	spec, err := NewRegexSpec(`method=([A-Z]+) path=(/\S+) code=(\d+)`)
	if err != nil {
		t.Fatal(err)
	}
	spec.onCall = func() { calls.Add(1) }

	src := Col("msg", KindAny)
	plan := &Aggregate{
		Input: &Scan{},
		Keys: []Named{
			{Name: "m", Expr: ExtractIR(src, spec, 1)},
			{Name: "p", Expr: ExtractIR(src, spec, 2)},
			{Name: "s", Expr: ExtractIR(src, spec, 3)},
		},
		Aggs: []Agg{{Name: "c", Func: Count}},
	}
	_, err = Run(context.Background(), snap, plan, Options{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	// 3 sibling groups coalesce into 1 regexGroup AND short rows skip before regex execution.
	if got := calls.Load(); got != int64(longRows) {
		t.Fatalf("calls = %d, want %d (coalesced across 3 groups, skipping short rows)", got, longRows)
	}
}

func TestOpRegexpReplaceCSESeparation(t *testing.T) {
	sAll, _ := NewReplaceSpec("a+", "X", false)
	sFirst, _ := NewReplaceSpec("a+", "X", true)
	sOtherT, _ := NewReplaceSpec("a+", "Y", false)
	sOtherP, _ := NewReplaceSpec("b+", "X", false)

	c1, ok1 := condition(nil, Eq(RegexpReplace(Col("x", KindAny), sAll), Str("X")))
	c2, ok2 := condition(nil, Eq(RegexpReplace(Col("x", KindAny), sFirst), Str("X")))
	c3, ok3 := condition(nil, Eq(RegexpReplace(Col("x", KindAny), sOtherT), Str("X")))
	c4, ok4 := condition(nil, Eq(RegexpReplace(Col("x", KindAny), sOtherP), Str("X")))
	if !ok1 || !ok2 || !ok3 || !ok4 {
		t.Fatalf("condition ok = (%v,%v,%v,%v), want all true", ok1, ok2, ok3, ok4)
	}
	keys := map[string]bool{string(c1): true, string(c2): true, string(c3): true, string(c4): true}
	if len(keys) != 4 {
		t.Fatalf("expected 4 distinct condition keys, got %d", len(keys))
	}

	// Verify compile produces 4 distinct sexpr slots and does not merge them.
	plan := &Project{
		Input: &Scan{},
		Exprs: []Named{
			{Name: "a", Expr: RegexpReplace(Col("x", KindAny), sAll)},
			{Name: "b", Expr: RegexpReplace(Col("x", KindAny), sFirst)},
			{Name: "c", Expr: RegexpReplace(Col("x", KindAny), sOtherT)},
			{Name: "d", Expr: RegexpReplace(Col("x", KindAny), sOtherP)},
		},
	}
	q, err := compile(nil, plan)
	if err != nil {
		t.Fatal(err)
	}
	slots := map[int]bool{}
	for _, e := range q.rowExprs {
		slots[e.slot] = true
	}
	if len(slots) != 4 {
		t.Fatalf("expected 4 distinct slots, got %d", len(slots))
	}
	// Verify worker memory accounting includes regex state after execution.
	x := &execution{q: q}
	w := newWorker(x)
	defer w.release()
	w.rows = 1
	w.blockGen++
	pathIdx := q.rowExprs[0].args[0].path
	slot := pathIdx*kindSlots + int(vec.KindString) - 1
	w.state[slot] = slotDecoded
	w.cols[slot] = vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Const,
		Rows:    1,
		Offsets: []uint32{0, 3},
		Data:    []byte("aaa"),
	}
	if _, err := w.operand(q.rowExprs[0], 1, nil); err != nil {
		t.Fatal(err)
	}
	if w.held() < 0 {
		t.Fatalf("negative held bytes: %d", w.held())
	}
}

func TestFlatStrOutWideDictAndSpill(t *testing.T) {
	t.Run("promotes_to_codes16_with_nulls_and_empty_fastpath", func(t *testing.T) {
		const n = 4096
		var s scalarOut
		var wideHT []uint32
		var fb flatStrOut
		fb.beginWide(&s, &wideHT, n, true, true)

		want := make([]string, n)
		valid := make([]bool, n)
		for j := 0; j < n; j++ {
			if j%17 == 0 {
				continue
			}
			valid[j] = true
			if j%5 == 0 {
				// Distinct value every 5 rows (~400 total < 2048, crossing 256 after row 1280 >= 1024).
				want[j] = fmt.Sprintf("dom-%04d.example.com", (j/5)%400)
			} else {
				want[j] = ""
			}
			fb.put(j, []byte(want[j]))
		}
		op, err := fb.finish()
		if err != nil {
			t.Fatal(err)
		}
		col := op.cols[vec.KindString]
		if col == nil || col.Layout != vec.Dict || len(col.Codes8) != 0 || len(col.Codes16) != n {
			t.Fatalf("expected Codes16 Dict, got layout=%v codes8=%d codes16=%d", col.Layout, len(col.Codes8), len(col.Codes16))
		}
		if col.DictLen() != 401 {
			t.Fatalf("DictLen = %d, want 401", col.DictLen())
		}
		for j := 0; j < n; j++ {
			if col.IsValid(j) != valid[j] {
				t.Fatalf("row %d valid = %v, want %v", j, col.IsValid(j), valid[j])
			}
			if !valid[j] {
				if col.Codes16[j] != 0 {
					t.Fatalf("null row %d code16 = %d, want 0", j, col.Codes16[j])
				}
				continue
			}
			if got := string(col.Bytes(j)); got != want[j] {
				t.Fatalf("row %d = %q, want %q", j, got, want[j])
			}
		}
	})

	t.Run("promotes_to_codes16_then_spills_to_flat_with_nulls", func(t *testing.T) {
		const n = 16384
		var s scalarOut
		var wideHT []uint32
		var fb flatStrOut
		fb.beginWide(&s, &wideHT, n, true, true)

		want := make([]string, n)
		valid := make([]bool, n)
		uniq := 0
		for j := 0; j < n; j++ {
			if j%23 == 0 {
				continue
			}
			valid[j] = true
			if j%6 == 0 {
				// ~2730 unique strings: crosses 256 at j~1536 (>=1024 -> promotes to Codes16),
				// then crosses 2048 at j~12288 -> spills from Codes16 to Flat.
				want[j] = fmt.Sprintf("uniq-%05d", uniq)
				uniq++
			} else {
				want[j] = "common"
			}
			fb.put(j, []byte(want[j]))
		}
		op, err := fb.finish()
		if err != nil {
			t.Fatal(err)
		}
		col := op.cols[vec.KindString]
		if col == nil || col.Layout != vec.Flat {
			t.Fatalf("expected Flat after wide spill, got layout=%v", col.Layout)
		}
		for j := 0; j < n; j++ {
			if col.IsValid(j) != valid[j] {
				t.Fatalf("row %d valid = %v, want %v", j, col.IsValid(j), valid[j])
			}
			if valid[j] {
				if got := string(col.Bytes(j)); got != want[j] {
					t.Fatalf("row %d = %q, want %q", j, got, want[j])
				}
			}
		}
	})
}
