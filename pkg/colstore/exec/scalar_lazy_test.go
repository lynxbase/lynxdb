package exec

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildLazyTestSnapshot(t *testing.T, docs []string) *colstore.Snapshot {
	t.Helper()
	batch := shred.NewBatch(shred.Options{})
	for _, doc := range docs {
		if err := batch.AddJSON([]byte(doc), 0); err != nil {
			t.Fatalf("add %s: %v", doc, err)
		}
	}
	var bb bytesWriter
	pw := part.NewWriter(&bb, part.Options{})
	if err := pw.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(bb.buf)
	if err != nil {
		t.Fatal(err)
	}
	tbl := colstore.NewTable()
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tbl.Close)
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	return snap
}

func makeDictStringCol(rows int, dict []string, codes []int, valid []bool, use16 bool) *vec.Column {
	var data []byte
	offs := make([]uint32, len(dict)+1)
	for i, s := range dict {
		data = append(data, s...)
		offs[i+1] = uint32(len(data))
	}
	c := &vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Dict,
		Rows:    rows,
		Offsets: offs,
		Data:    data,
	}
	if use16 || len(dict) > 256 {
		c.Codes16 = make([]uint16, rows)
		for i, code := range codes {
			c.Codes16[i] = uint16(code)
		}
	} else {
		c.Codes8 = make([]uint8, rows)
		for i, code := range codes {
			c.Codes8[i] = uint8(code)
		}
	}
	if valid != nil {
		bm := make(vec.Bitmap, vec.BitmapWords(rows))
		all := true
		for i, ok := range valid {
			if ok {
				bm.Set(i)
			} else {
				all = false
			}
		}
		if !all {
			c.Valid = bm
		}
	}

	return c
}

func makeConstStringCol(rows int, val string, valid []bool) *vec.Column {
	c := &vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Const,
		Rows:    rows,
		Offsets: []uint32{0, uint32(len(val))},
		Data:    []byte(val),
	}
	if valid != nil {
		bm := make(vec.Bitmap, vec.BitmapWords(rows))
		all := true
		for i, ok := range valid {
			if ok {
				bm.Set(i)
			} else {
				all = false
			}
		}
		if !all {
			c.Valid = bm
		}
	}

	return c
}

func makeFlatStringCol(rows int, vals []string, valid []bool) *vec.Column {
	var data []byte
	offs := make([]uint32, rows+1)
	for i := 0; i < rows; i++ {
		if valid == nil || valid[i] {
			data = append(data, vals[i]...)
		}
		offs[i+1] = uint32(len(data))
	}
	c := &vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Flat,
		Rows:    rows,
		Offsets: offs,
		Data:    data,
	}
	if valid != nil {
		bm := make(vec.Bitmap, vec.BitmapWords(rows))
		all := true
		for i, ok := range valid {
			if ok {
				bm.Set(i)
			} else {
				all = false
			}
		}
		if !all {
			c.Valid = bm
		}
	}

	return c
}

func makeIntCol(layout vec.Layout, rows int, vals []int64, valid []bool) *vec.Column {
	c := &vec.Column{Kind: vec.KindInt, Layout: layout, Rows: rows}
	if layout == vec.Const {
		c.Ints = []int64{vals[0]}
	} else {
		c.Ints = append([]int64(nil), vals...)
	}
	if valid != nil {
		bm := make(vec.Bitmap, vec.BitmapWords(rows))
		all := true
		for i, ok := range valid {
			if ok {
				bm.Set(i)
			} else {
				all = false
			}
		}
		if !all {
			c.Valid = bm
		}
	}

	return c
}

func makeFloatCol(layout vec.Layout, rows int, vals []float64, valid []bool) *vec.Column {
	c := &vec.Column{Kind: vec.KindFloat, Layout: layout, Rows: rows}
	if layout == vec.Const {
		c.Floats = []float64{vals[0]}
	} else {
		c.Floats = append([]float64(nil), vals...)
	}
	if valid != nil {
		bm := make(vec.Bitmap, vec.BitmapWords(rows))
		all := true
		for i, ok := range valid {
			if ok {
				bm.Set(i)
			} else {
				all = false
			}
		}
		if !all {
			c.Valid = bm
		}
	}

	return c
}

func makeNullCol(rows int, valid []bool) *vec.Column {
	bm := make(vec.Bitmap, vec.BitmapWords(rows))
	any := false
	all := true
	for i, ok := range valid {
		if ok {
			bm.Set(i)
			any = true
		} else {
			all = false
		}
	}
	if !any {
		return nil
	}
	c := &vec.Column{Kind: vec.KindNull, Layout: vec.Flat, Rows: rows}
	if !all {
		c.Valid = bm
	}

	return c
}

func TestLazyConditionalAndCoalesceSemantics(t *testing.T) {
	t.Parallel()
	// 120 rows covering:
	// - flag: true (0..39), false (40..79), explicit null (80..94), missing (95..109), non-bool int/string (110..119)
	// - coll: "post" (0..29), "like" (30..59), "follow" (60..79), "other" (80..99), null (100..109), missing (110..119)
	// - a: present on even rows < 60, null on 60..79, missing on rest
	// - b: present on rows 40..99, missing on rest
	// - flat_sparse: unique string on 20 rows (<= 64)
	// - flat_large: unique string on 90 rows (> 64)
	// - mixed: int, float, string, bool, variant, null, missing
	const N = 120
	docs := make([]string, N)
	for i := 0; i < N; i++ {
		var parts []string
		parts = append(parts, fmt.Sprintf(`"id":%d`, i))
		switch {
		case i < 40:
			parts = append(parts, `"flag":true`)
		case i < 80:
			parts = append(parts, `"flag":false`)
		case i < 95:
			parts = append(parts, `"flag":null`)
		case i < 110:
			// missing
		case i < 115:
			parts = append(parts, `"flag":1`)
		default:
			parts = append(parts, `"flag":"true"`)
		}
		switch {
		case i < 30:
			parts = append(parts, `"coll":"post"`)
		case i < 60:
			parts = append(parts, `"coll":"like"`)
		case i < 80:
			parts = append(parts, `"coll":"follow"`)
		case i < 100:
			parts = append(parts, `"coll":"other"`)
		case i < 110:
			parts = append(parts, `"coll":null`)
		}
		switch {
		case i < 60 && i%2 == 0:
			parts = append(parts, fmt.Sprintf(`"a":"a_%d"`, i%3))
		case i >= 60 && i < 80:
			parts = append(parts, `"a":null`)
		}
		if i >= 40 && i < 100 {
			parts = append(parts, fmt.Sprintf(`"b":"b_%d"`, i%4))
		}
		if i < 20 {
			parts = append(parts, fmt.Sprintf(`"flat_sparse":"fs_%03d"`, i))
		}
		if i < 90 {
			parts = append(parts, fmt.Sprintf(`"flat_large":"fl_%03d"`, i))
		}
		switch i % 7 {
		case 0:
			parts = append(parts, fmt.Sprintf(`"mixed":%d`, i))
		case 1:
			parts = append(parts, fmt.Sprintf(`"mixed":%d.5`, i))
		case 2:
			parts = append(parts, fmt.Sprintf(`"mixed":"m_%d"`, i))
		case 3:
			parts = append(parts, `"mixed":true`)
		case 4:
			parts = append(parts, fmt.Sprintf(`"mixed":[1,%d]`, i))
		case 5:
			parts = append(parts, `"mixed":null`)
		}
		docs[i] = "{" + strings.Join(parts, ",") + "}"
	}
	snap := buildLazyTestSnapshot(t, docs)

	countingStr := func(counter *atomic.Int64, prefix string, strict bool) func() Func {
		return func() Func {
			return func(args []Value, b []byte) (Value, []byte) {
				counter.Add(1)
				if args[0].IsNull() {
					return Value{Kind: vec.KindNull}, b
				}
				start := len(b)
				b = append(b, prefix...)
				if args[0].Kind == vec.KindString {
					b = append(b, args[0].Bytes...)
				} else {
					b = append(b, fmt.Sprintf("%d", args[0].Int)...)
				}

				return Value{Kind: vec.KindString, Bytes: b[start:]}, b
			}
		}
	}

	// 1. OpIf: 3-valued PPL semantics + branch laziness + IsNull/IsMissing.
	t.Run("if_three_valued_and_lazy", func(t *testing.T) {
		var thenCalls, elseCalls atomic.Int64
		thenExpr := Call(countingStr(&thenCalls, "T:", true), Col("id", KindAny))
		thenExpr.Strict = true
		elseExpr := Call(countingStr(&elseCalls, "E:", true), Col("id", KindAny))
		elseExpr.Strict = true
		ifExpr := If(Col("flag", KindAny), thenExpr, elseExpr)

		res, err := Run(context.Background(), snap, &Project{
			Input: &Scan{},
			Exprs: []Named{
				{Name: "id", Expr: Col("id", KindAny)},
				{Name: "v", Expr: ifExpr},
				{Name: "is_null", Expr: IsNull(ifExpr)},
				{Name: "is_miss", Expr: IsMissing(ifExpr)},
			},
		}, Options{Workers: 1})
		if err != nil {
			t.Fatal(err)
		}
		if res.Rows != N {
			t.Fatalf("got %d rows, want %d", res.Rows, N)
		}
		for i := 0; i < res.Rows; i++ {
			row := res.Row(i, nil)
			id := int(row[0].Int)
			v, isNull, isMiss := row[1], row[2].Bool, row[3].Bool
			if isMiss {
				t.Fatalf("row %d: computed if output must never be missing", id)
			}
			switch {
			case id < 40:
				if isNull || v.Kind != vec.KindString || string(v.Bytes) != fmt.Sprintf("T:%d", id) {
					t.Fatalf("row %d: got (%v, null=%v), want T:%d", id, v, isNull, id)
				}
			case id < 80:
				if isNull || v.Kind != vec.KindString || string(v.Bytes) != fmt.Sprintf("E:%d", id) {
					t.Fatalf("row %d: got (%v, null=%v), want E:%d", id, v, isNull, id)
				}
			default:
				if !isNull || !v.IsNull() {
					t.Fatalf("row %d: non-bool/null/missing cond must yield null, got (%v, null=%v)", id, v, isNull)
				}
			}
		}
		// Each of the 3 expressions in Project evaluates ifExpr once; check per-eval budget:
		// 3 * 40 = 120 max calls (not 3 * 120 = 360!).
		if thenCalls.Load() > 120 || elseCalls.Load() > 120 {
			t.Fatalf("branches evaluated on undecided/wrong rows: then=%d else=%d (want <= 120 each)",
				thenCalls.Load(), elseCalls.Load())
		}
	})

	// 2. OpCase: falls through on false, null, missing, and non-bool; stops early when decided.
	t.Run("case_lazy_and_short_circuit", func(t *testing.T) {
		var deadCondCalls, deadValCalls, secondCondCalls atomic.Int64
		deadCond := Call(func() Func {
			return func(_ []Value, b []byte) (Value, []byte) {
				deadCondCalls.Add(1)

				return Value{Kind: vec.KindBool, Bool: true}, b
			}
		}, Col("id", KindAny))
		deadVal := Call(countingStr(&deadValCalls, "DEAD:", true), Col("id", KindAny))
		deadVal.Strict = true

		// Case with literal true first: later conditions/values must NEVER be evaluated.
		shortCase := Case(Bool(true), Str("always"), deadCond, deadVal, deadVal)
		res, err := Run(context.Background(), snap, &Aggregate{
			Input: &Scan{},
			Keys:  []Named{{Name: "k", Expr: shortCase}},
			Aggs:  []Agg{{Name: "n", Func: Count}},
		}, Options{Workers: 1})
		if err != nil {
			t.Fatal(err)
		}
		if res.Rows != 1 || string(res.Row(0, nil)[0].Bytes) != "always" || res.Row(0, nil)[1].Int != N {
			t.Fatalf("shortCase unexpected result: rows=%d row0=%v", res.Rows, res.Row(0, nil))
		}
		if deadCondCalls.Load() != 0 || deadValCalls.Load() != 0 {
			t.Fatalf("short-circuited case called dead branches: cond=%d val=%d", deadCondCalls.Load(), deadValCalls.Load())
		}

		// Case where first when matches 30 rows ("post"); second cond only runs on remaining 90 rows.
		secondCond := Call(func() Func {
			return func(args []Value, b []byte) (Value, []byte) {
				secondCondCalls.Add(1)

				return Value{Kind: vec.KindBool, Bool: args[0].Kind == vec.KindString && string(args[0].Bytes) == "like"}, b
			}
		}, Col("coll", KindAny))
		// Note: secondCond is NOT strict so it runs on every undecided row passed to it.
		caseExpr := Case(
			Eq(Col("coll", KindAny), Str("post")), Str("P"),
			secondCond, Str("L"),
			Eq(Col("coll", KindAny), Str("follow")), Str("F"),
			Str("O"),
		)
		res2, err := Run(context.Background(), snap, &Aggregate{
			Input: &Scan{},
			Keys:  []Named{{Name: "k", Expr: caseExpr}},
			Aggs:  []Agg{{Name: "n", Func: Count}},
		}, Options{Workers: 1})
		if err != nil {
			t.Fatal(err)
		}
		if secondCondCalls.Load() != 90 {
			t.Fatalf("secondCond ran on %d rows, want 90 (30 post rows decided early)", secondCondCalls.Load())
		}
		counts := map[string]int64{}
		for i := 0; i < res2.Rows; i++ {
			row := res2.Row(i, nil)
			counts[string(row[0].Bytes)] = row[1].Int
		}
		if counts["P"] != 30 || counts["L"] != 30 || counts["F"] != 20 || counts["O"] != 40 {
			t.Fatalf("unexpected case group counts: %v", counts)
		}
	})

	// 3. OpCase with NO else and NO matching branch: output is all null (IsNull=true, IsMissing=false).
	t.Run("case_no_match_no_else", func(t *testing.T) {
		noMatch := Case(Eq(Col("coll", KindAny), Str("never")), Str("x"))
		res, err := Run(context.Background(), snap, &Aggregate{
			Input: &Scan{Filter: And(IsNull(noMatch), Not(IsMissing(noMatch)))},
			Aggs:  []Agg{{Name: "n", Func: Count}},
		}, Options{Workers: 1})
		if err != nil {
			t.Fatal(err)
		}
		if got := res.Row(0, nil)[0].Int; got != N {
			t.Fatalf("no-match case null count = %d, want %d", got, N)
		}
	})

	// 4. OpCoalesce laziness and null-vs-missing semantics.
	t.Run("coalesce_lazy", func(t *testing.T) {
		var bCalls, cCalls atomic.Int64
		bExpr := Call(countingStr(&bCalls, "B:", true), Col("b", KindAny))
		bExpr.Strict = true
		cExpr := Call(countingStr(&cCalls, "C:", true), Col("id", KindAny))
		cExpr.Strict = true
		coal := Coalesce(Col("a", KindAny), bExpr, cExpr)

		res, err := Run(context.Background(), snap, &Project{
			Input: &Scan{},
			Exprs: []Named{{Name: "id", Expr: Col("id", KindAny)}, {Name: "v", Expr: coal}},
		}, Options{Workers: 1})
		if err != nil {
			t.Fatal(err)
		}
		// a is present on 30 rows (even rows 0..58).
		// On remaining 90 rows, b is present on: odd rows in 40..59 (10) + all rows in 60..99 (40) = 50 rows.
		// bExpr is strict on a Dict column (4 entries) so overEntries calls it at most 4 times (or <= 50 rows).
		// cExpr runs ONLY on rows where both a and b are null/missing: odd rows 0..39 (20) + rows 100..119 (20) = 40 rows.
		if cCalls.Load() != 40 {
			t.Fatalf("coalesce third arg ran on %d rows, want 40", cCalls.Load())
		}
		for i := 0; i < res.Rows; i++ {
			row := res.Row(i, nil)
			id := int(row[0].Int)
			got := string(row[1].Bytes)
			var want string
			switch {
			case id < 60 && id%2 == 0:
				want = fmt.Sprintf("a_%d", id%3)
			case id >= 40 && id < 100:
				want = fmt.Sprintf("B:b_%d", id%4)
			default:
				want = fmt.Sprintf("C:%d", id)
			}
			if got != want {
				t.Fatalf("row %d: got %q, want %q", id, got, want)
			}
		}
	})

	// 5. Nested conditionals + mixed kinds (numeric, string, bool, variant) + sparse/large Flat branches.
	t.Run("nested_and_mixed_kinds", func(t *testing.T) {
		nested := Case(
			Col("flag", KindAny),
			Coalesce(Col("flat_sparse", KindAny), Col("mixed", KindAny)),
			Eq(Col("coll", KindAny), Str("follow")),
			If(Eq(Col("id", KindAny), Int(65)), Float(65.25), Col("flat_large", KindAny)),
			Col("mixed", KindAny),
		)
		res, err := Run(context.Background(), snap, &Project{
			Input: &Scan{},
			Exprs: []Named{
				{Name: "id", Expr: Col("id", KindAny)},
				{Name: "v", Expr: nested},
			},
		}, Options{Workers: 1})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < res.Rows; i++ {
			row := res.Row(i, nil)
			id := int(row[0].Int)
			v := row[1]
			switch {
			case id < 20:
				if v.Kind != vec.KindString || string(v.Bytes) != fmt.Sprintf("fs_%03d", id) {
					t.Fatalf("row %d: got %v, want fs_%03d", id, v, id)
				}
			case id == 65:
				if v.Kind != vec.KindFloat || v.Float != 65.25 {
					t.Fatalf("row %d: got %v, want 65.25", id, v)
				}
			case id >= 60 && id < 80:
				if v.Kind != vec.KindString || string(v.Bytes) != fmt.Sprintf("fl_%03d", id) {
					t.Fatalf("row %d: got %v, want fl_%03d", id, v, id)
				}
			default:
				switch id % 7 {
				case 0:
					if v.Kind != vec.KindInt || v.Int != int64(id) {
						t.Fatalf("row %d: got %v, want int %d", id, v, id)
					}
				case 1:
					if v.Kind != vec.KindFloat || v.Float != float64(id)+0.5 {
						t.Fatalf("row %d: got %v, want float %d.5", id, v, id)
					}
				case 2:
					if v.Kind != vec.KindString || string(v.Bytes) != fmt.Sprintf("m_%d", id) {
						t.Fatalf("row %d: got %v, want m_%d", id, v, id)
					}
				case 3:
					if v.Kind != vec.KindBool || !v.Bool {
						t.Fatalf("row %d: got %v, want true", id, v)
					}
				case 4:
					if v.Kind != vec.KindVariant {
						t.Fatalf("row %d: got %v, want variant", id, v)
					}
				default:
					if !v.IsNull() {
						t.Fatalf("row %d: got %v, want null", id, v)
					}
				}
			}
		}
	})
}

func TestBranchMergerLayoutsAndOverflow(t *testing.T) {
	t.Parallel()
	// 1. Single unique string across multiple branches collapses to vec.Const.
	t.Run("single_entry_collapses_to_const", func(t *testing.T) {
		var m branchMerger
		var b builder
		var dictCol vec.Column
		m.begin(10)
		op1 := operand{dense: true}
		op1.cols[vec.KindString] = makeConstStringCol(4, "same", nil)
		m.add(&b, []uint32{0, 2, 4, 6}, nil, op1)
		op2 := operand{dense: true}
		op2.cols[vec.KindString] = makeFlatStringCol(3, []string{"same", "same", "same"}, nil)
		m.add(&b, []uint32{1, 3, 5}, nil, op2)
		out, err := m.finish(&b, &dictCol)
		if err != nil {
			t.Fatal(err)
		}
		c := out.cols[vec.KindString]
		if c == nil || c.Layout != vec.Const || c.DictLen() != 1 || string(c.DictValue(0)) != "same" {
			t.Fatalf("got layout=%v dictLen=%d, want Const 'same'", c.Layout, c.DictLen())
		}
		if c.Valid == nil || c.Valid.Count() != 7 {
			t.Fatalf("valid count = %v, want 7", c.Valid)
		}
	})

	// 2. Const + Dict + sparse Flat (<= 64 rows) stay in vec.Dict (Codes8) and satisfy Histogram8 invariant.
	t.Run("const_dict_sparse_flat_stay_dict_and_histogram8", func(t *testing.T) {
		const n = 300
		var m branchMerger
		var b builder
		var dictCol vec.Column
		m.begin(n)

		// Branch 0: Const on rows 0..99
		pos0 := make([]uint32, 100)
		for i := range pos0 {
			pos0[i] = uint32(i)
		}
		op0 := operand{dense: true}
		op0.cols[vec.KindString] = makeConstStringCol(100, "const_v", nil)
		m.add(&b, pos0, nil, op0)

		// Branch 1: Dict (Codes8) on rows 100..219 (with some nulls)
		pos1 := make([]uint32, 120)
		codes1 := make([]int, 120)
		valid1 := make([]bool, 120)
		for i := range pos1 {
			pos1[i] = uint32(100 + i)
			codes1[i] = i % 5
			valid1[i] = i%6 != 0
		}
		op1 := operand{dense: true}
		op1.cols[vec.KindString] = makeDictStringCol(120, []string{"d0", "d1", "d2", "d3", "const_v"}, codes1, valid1, false)
		m.add(&b, pos1, nil, op1)

		// Branch 2: Sparse Flat (<= 64 rows) on rows 220..269 (50 rows, leaving 270..299 null)
		pos2 := make([]uint32, 50)
		vals2 := make([]string, 50)
		for i := range pos2 {
			pos2[i] = uint32(220 + i)
			vals2[i] = fmt.Sprintf("sf_%d", i%10)
		}
		op2 := operand{dense: true}
		op2.cols[vec.KindString] = makeFlatStringCol(50, vals2, nil)
		m.add(&b, pos2, nil, op2)

		out, err := m.finish(&b, &dictCol)
		if err != nil {
			t.Fatal(err)
		}
		c := out.cols[vec.KindString]
		if c == nil || c.Layout != vec.Dict || len(c.Codes8) != n || c.DictLen() != 15 {
			t.Fatalf("got layout=%v codes8=%d dictLen=%d, want Dict len=%d dictLen=15",
				c.Layout, len(c.Codes8), c.DictLen(), n)
		}
		// Verify Histogram8 invariant: every unwritten (null) row MUST have Codes8[j] == 0.
		for j := 0; j < n; j++ {
			if !c.Valid.Get(j) && c.Codes8[j] != 0 {
				t.Fatalf("null row %d has Codes8=%d, want 0", j, c.Codes8[j])
			}
		}
		// Verify aggWorker.classifyOperand classifies it as partDict with Codes8.
		w := makeTestWorker(2)
		defer w.release()
		var a aggWorker
		a.w = w
		var kp keyPart
		kp.card = 1
		a.classifyOperand(&sexpr{op: OpCase}, &out, &kp)
		if kp.mode != partDict || kp.card != 16 || !kp.nullable || !kp.dense {
			t.Fatalf("classifyOperand = (mode=%v card=%d nullable=%v dense=%v), want partDict card=16 nullable dense",
				kp.mode, kp.card, kp.nullable, kp.dense)
		}
	})

	// 3. Exact 256-entry boundary with nulls stays vec.Dict Codes8 and aggregates cleanly via Histogram8.
	t.Run("exact_256_entries_with_nulls", func(t *testing.T) {
		const n = 520
		var m branchMerger
		var b builder
		var dictCol vec.Column
		m.begin(n)

		dict := make([]string, 256)
		for i := range dict {
			dict[i] = fmt.Sprintf("k_%03d", i)
		}
		pos := make([]uint32, 512)
		codes := make([]int, 512)
		for i := range pos {
			pos[i] = uint32(i)
			codes[i] = i % 256
		}
		op := operand{dense: true}
		op.cols[vec.KindString] = makeDictStringCol(512, dict, codes, nil, false)
		m.add(&b, pos, nil, op) // rows 512..519 remain null

		out, err := m.finish(&b, &dictCol)
		if err != nil {
			t.Fatal(err)
		}
		c := out.cols[vec.KindString]
		if c == nil || c.Layout != vec.Dict || len(c.Codes8) != n || c.DictLen() != 256 {
			t.Fatalf("got layout=%v dictLen=%d, want Dict(256)", c.Layout, c.DictLen())
		}
		// Run Histogram8 logic matching agg.go:873-879.
		var hist [257]uint32
		vec.Histogram8((*[256]uint32)(hist[:256]), c.Codes8)
		missing := uint32(c.Rows - c.Valid.Count())
		hist[0] -= missing
		hist[256] += missing
		for code := 0; code < 256; code++ {
			if hist[code] != 2 {
				t.Fatalf("hist[%d] = %d, want 2", code, hist[code])
			}
		}
		if hist[256] != 8 {
			t.Fatalf("null hist[256] = %d, want 8", hist[256])
		}
	})

	// 4. Dictionary overflow past 256 entries across branches, mid-Codes16, and mid-sparse-Flat.
	t.Run("overflow_256_across_branches", func(t *testing.T) {
		const n = 300
		var m branchMerger
		var b builder
		var dictCol vec.Column
		m.begin(n)

		// Interleaved positions: even rows from branch 0 (150 entries), odd rows from branch 1 (150 entries).
		d0 := make([]string, 150)
		pos0 := make([]uint32, 150)
		codes0 := make([]int, 150)
		for i := 0; i < 150; i++ {
			d0[i] = fmt.Sprintf("a_%03d", i)
			pos0[i] = uint32(2 * i)
			codes0[i] = i
		}
		op0 := operand{dense: true}
		op0.cols[vec.KindString] = makeDictStringCol(150, d0, codes0, nil, false)
		m.add(&b, pos0, nil, op0)

		d1 := make([]string, 150)
		pos1 := make([]uint32, 150)
		codes1 := make([]int, 150)
		for i := 0; i < 150; i++ {
			d1[i] = fmt.Sprintf("b_%03d", i)
			pos1[i] = uint32(2*i + 1)
			codes1[i] = i
		}
		op1 := operand{dense: true}
		op1.cols[vec.KindString] = makeDictStringCol(150, d1, codes1, nil, false)
		m.add(&b, pos1, nil, op1)

		out, err := m.finish(&b, &dictCol)
		if err != nil {
			t.Fatal(err)
		}
		c := out.cols[vec.KindString]
		if c == nil || c.Layout != vec.Flat || c.Rows != n {
			t.Fatalf("got layout=%v rows=%d, want Flat %d", c.Layout, c.Rows, n)
		}
		for i := 0; i < n; i++ {
			want := fmt.Sprintf("a_%03d", i/2)
			if i%2 == 1 {
				want = fmt.Sprintf("b_%03d", i/2)
			}
			if got := string(c.Bytes(i)); got != want {
				t.Fatalf("row %d: got %q, want %q", i, got, want)
			}
		}
	})

	t.Run("overflow_256_mid_codes16_and_mid_sparse_flat", func(t *testing.T) {
		// Mid-Codes16 overflow (300 distinct entries in one branch, non-monotonic dstPos interleaved with another branch).
		const n = 320
		var m branchMerger
		var b builder
		var dictCol vec.Column
		m.begin(n)

		d16 := make([]string, 300)
		pos := make([]uint32, 300)
		codes := make([]int, 300)
		for i := 0; i < 300; i++ {
			d16[i] = fmt.Sprintf("c16_%03d", i)
			pos[i] = uint32(i + 10)
			codes[i] = i
		}
		op := operand{dense: true}
		op.cols[vec.KindString] = makeDictStringCol(300, d16, codes, nil, true)
		m.add(&b, pos, nil, op)
		// Add out-of-order rows at 0..9 AFTER spilling.
		opHead := operand{dense: true}
		opHead.cols[vec.KindString] = makeConstStringCol(10, "head", nil)
		m.add(&b, []uint32{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, nil, opHead)

		out, err := m.finish(&b, &dictCol)
		if err != nil {
			t.Fatal(err)
		}
		c := out.cols[vec.KindString]
		if c == nil || c.Layout != vec.Flat {
			t.Fatalf("got layout=%v, want Flat", c.Layout)
		}
		for i := 0; i < n; i++ {
			v := out.at(i)
			switch {
			case i < 10:
				if string(v.Bytes) != "head" {
					t.Fatalf("row %d: got %q, want head", i, v.Bytes)
				}
			case i < 310:
				want := fmt.Sprintf("c16_%03d", i-10)
				if string(v.Bytes) != want {
					t.Fatalf("row %d: got %q, want %q", i, v.Bytes, want)
				}
			default:
				if !v.IsNull() {
					t.Fatalf("row %d: got %v, want null", i, v)
				}
			}
		}

		// Mid-sparse-Flat overflow: 250 entries in dict + 20-row sparse Flat adding 10 new entries -> spills at 257th.
		m.begin(270)
		d250 := make([]string, 250)
		p250 := make([]uint32, 250)
		c250 := make([]int, 250)
		for i := 0; i < 250; i++ {
			d250[i] = fmt.Sprintf("p_%03d", i)
			p250[i] = uint32(i)
			c250[i] = i
		}
		op250 := operand{dense: true}
		op250.cols[vec.KindString] = makeDictStringCol(250, d250, c250, nil, false)
		m.add(&b, p250, nil, op250)

		p20 := make([]uint32, 20)
		v20 := make([]string, 20)
		for i := 0; i < 20; i++ {
			p20[i] = uint32(250 + i)
			v20[i] = fmt.Sprintf("new_%02d", i)
		}
		op20 := operand{dense: true}
		op20.cols[vec.KindString] = makeFlatStringCol(20, v20, nil)
		m.add(&b, p20, nil, op20)

		out2, err := m.finish(&b, &dictCol)
		if err != nil {
			t.Fatal(err)
		}
		if out2.cols[vec.KindString].Layout != vec.Flat {
			t.Fatalf("expected Flat spill on mid-sparse-flat overflow")
		}
		for i := 0; i < 270; i++ {
			want := fmt.Sprintf("p_%03d", i)
			if i >= 250 {
				want = fmt.Sprintf("new_%02d", i-250)
			}
			if got := string(out2.at(i).Bytes); got != want {
				t.Fatalf("row %d: got %q, want %q", i, got, want)
			}
		}
	})

	// 5. Large Flat (> 64 rows) falls back to Flat with out-of-order row staging preserving exact row order.
	t.Run("large_flat_out_of_order_staging", func(t *testing.T) {
		const n = 200
		var m branchMerger
		var b builder
		var dictCol vec.Column
		m.begin(n)

		// Branch 0 writes rows 1, 4, 7, ... (67 rows > 64 -> direct Flat fallback).
		var pos0, pos1, pos2 []uint32
		var vals0 []string
		for i := 0; i < n; i++ {
			switch i % 3 {
			case 1:
				pos0 = append(pos0, uint32(i))
				vals0 = append(vals0, fmt.Sprintf("large_%03d", i))
			case 2:
				pos1 = append(pos1, uint32(i))
			case 0:
				if i%6 == 0 {
					pos2 = append(pos2, uint32(i))
				}
			}
		}
		op0 := operand{dense: true}
		op0.cols[vec.KindString] = makeFlatStringCol(len(pos0), vals0, nil)
		m.add(&b, pos0, nil, op0)

		// Branch 1 writes Const strings at rows 2, 5, 8, ...
		op1 := operand{dense: true}
		op1.cols[vec.KindString] = makeConstStringCol(len(pos1), "const_b1", nil)
		m.add(&b, pos1, nil, op1)

		// Branch 2 writes ints at rows 0, 6, 12, ... (interleaved with strings!)
		ints2 := make([]int64, len(pos2))
		for i, p := range pos2 {
			ints2[i] = int64(p) * 10
		}
		op2 := operand{dense: true}
		op2.cols[vec.KindInt] = makeIntCol(vec.Flat, len(pos2), ints2, nil)
		m.add(&b, pos2, nil, op2)

		out, err := m.finish(&b, &dictCol)
		if err != nil {
			t.Fatal(err)
		}
		if out.cols[vec.KindString].Layout != vec.Flat {
			t.Fatalf("large Flat branch must stay Flat, got %v", out.cols[vec.KindString].Layout)
		}
		for i := 0; i < n; i++ {
			v := out.at(i)
			switch i % 3 {
			case 1:
				if v.Kind != vec.KindString || string(v.Bytes) != fmt.Sprintf("large_%03d", i) {
					t.Fatalf("row %d: got %v, want large_%03d", i, v, i)
				}
			case 2:
				if v.Kind != vec.KindString || string(v.Bytes) != "const_b1" {
					t.Fatalf("row %d: got %v, want const_b1", i, v)
				}
			case 0:
				if i%6 == 0 {
					if v.Kind != vec.KindInt || v.Int != int64(i)*10 {
						t.Fatalf("row %d: got %v, want int %d", i, v, i*10)
					}
				} else if !v.IsNull() {
					t.Fatalf("row %d: got %v, want null", i, v)
				}
			}
		}
	})

	// 6. Monotonic single-branch Flat writes directly to builder without staging.
	t.Run("monotonic_flat_skips_staging", func(t *testing.T) {
		const n = 120
		var m branchMerger
		var b builder
		var dictCol vec.Column
		m.begin(n)

		pos := make([]uint32, 80)
		vals := make([]string, 80)
		for i := range pos {
			pos[i] = uint32(i + 10)
			vals[i] = fmt.Sprintf("mono_%03d", i)
		}
		op := operand{dense: true}
		op.cols[vec.KindString] = makeFlatStringCol(len(pos), vals, nil)
		m.add(&b, pos, nil, op)
		if m.stageInit {
			t.Fatalf("monotonic single-branch Flat unexpectedly initialized staging buffers")
		}
		out, err := m.finish(&b, &dictCol)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < n; i++ {
			v := out.at(i)
			if i >= 10 && i < 90 {
				want := fmt.Sprintf("mono_%03d", i-10)
				if v.Kind != vec.KindString || string(v.Bytes) != want {
					t.Fatalf("row %d: got %v, want %q", i, v, want)
				}
			} else if !v.IsNull() {
				t.Fatalf("row %d: got %v, want null", i, v)
			}
		}
	})

	// 7. Two-dictionary strict function evaluates once per occurring pair into Dict/Const.
	t.Run("pair_dictionary_over_pair_entries", func(t *testing.T) {
		const n = 200
		w := makeTestWorker(4)
		defer w.release()
		w.q.funcs = 2

		d0 := []string{"svc-a", "svc-b", "svc-c"}
		d1 := []string{"err", "warn"}
		c0, c1 := make([]int, n), make([]int, n)
		v0, v1 := make([]bool, n), make([]bool, n)
		for i := 0; i < n; i++ {
			c0[i] = i % 3
			c1[i] = i % 2
			v0[i] = i%7 != 0
			v1[i] = i%11 != 0
		}
		op0 := operand{dense: true}
		op0.cols[vec.KindString] = makeDictStringCol(n, d0, c0, v0, false)
		op1 := operand{dense: true}
		op1.cols[vec.KindString] = makeDictStringCol(n, d1, c1, v1, false)

		var calls int
		e := &sexpr{
			op:     OpFunc,
			strict: true,
			slot:   0,
			fn:     0,
			args:   []*sexpr{{op: OpColumn}, {op: OpColumn}},
			newFunc: func() Func {
				return func(args []Value, b []byte) (Value, []byte) {
					calls++
					start := len(b)
					b = append(b, args[0].Bytes...)
					b = append(b, ':')
					b = append(b, args[1].Bytes...)

					return Value{Kind: vec.KindString, Bytes: b[start:]}, b
				}
			},
		}
		k0, k1 := pairDictionary(e, []operand{op0, op1}, n)
		if k0 != 0 || k1 != 1 {
			t.Fatalf("pairDictionary = (%d, %d), want (0, 1)", k0, k1)
		}
		out, err := w.overPairEntries(e, []operand{op0, op1}, k0, k1, n, nil)
		if err != nil {
			t.Fatal(err)
		}
		if calls != 6 {
			t.Fatalf("pair calls = %d, want 6", calls)
		}
		sc := out.cols[vec.KindString]
		if sc == nil || sc.Layout != vec.Dict || len(sc.Codes8) != n || sc.DictLen() != 6 {
			t.Fatalf("overPairEntries layout=%v codes8=%d dictLen=%d", sc.Layout, len(sc.Codes8), sc.DictLen())
		}
		for i := 0; i < n; i++ {
			v := out.at(i)
			if v0[i] && v1[i] {
				want := d0[c0[i]] + ":" + d1[c1[i]]
				if v.Kind != vec.KindString || string(v.Bytes) != want {
					t.Fatalf("row %d: got %v, want %q", i, v, want)
				}
			} else {
				if !v.IsNull() || sc.Codes8[i] != 0 {
					t.Fatalf("null row %d: val=%v code=%d, want null & code 0", i, v, sc.Codes8[i])
				}
			}
		}
	})

	// 8. errComputedStrings propagation when m.long is set.
	t.Run("err_computed_strings", func(t *testing.T) {
		var m branchMerger
		var b builder
		var dictCol vec.Column
		m.begin(4)
		m.long = true
		if _, err := m.finish(&b, &dictCol); err != errComputedStrings {
			t.Fatalf("got err=%v, want errComputedStrings", err)
		}
	})
}

// evalEager computes e with a completely eager row-by-row reference evaluator
// (no lazy conditionals, no overEntries, no boolean vectorization, no strict
// skipping), returning exact per-row Values for differential checking.
func evalEager(w *worker, e *sexpr, n int, idx []uint32) ([]Value, bool) {
	if e.op == OpColumn {
		o, err := w.operand(e, n, idx)
		if err != nil {
			panic(err)
		}
		out := make([]Value, n)
		for j := 0; j < n; j++ {
			r := j
			if idx != nil {
				r = int(idx[j])
			}
			out[j] = o.at(r)
		}

		return out, false
	}
	if e.op == OpLiteral {
		out := make([]Value, n)
		for j := 0; j < n; j++ {
			if e.lit.IsNull() {
				out[j] = Value{Kind: vec.KindNull}
			} else {
				out[j] = e.lit
			}
		}

		return out, true
	}
	argVals := make([][]Value, len(e.args))
	for i, a := range e.args {
		argVals[i], _ = evalEager(w, a, n, idx)
	}
	out := make([]Value, n)
	vals := make([]Value, len(e.args))
	var buf []byte
	for j := 0; j < n; j++ {
		for i := range e.args {
			vals[i] = argVals[i][j]
		}
		var v Value
		v, buf = w.value(e, vals, buf[:0])
		if v.IsNull() {
			out[j] = Value{Kind: vec.KindNull}
		} else {
			if v.Bytes != nil {
				cp := make([]byte, len(v.Bytes))
				copy(cp, v.Bytes)
				v.Bytes = cp
			}
			out[j] = v
		}
	}

	return out, true
}

func valuesEqual(a, b Value) bool {
	if a.Kind != b.Kind {
		return false
	}
	switch a.Kind {
	case KindAny, vec.KindNull:
		return true
	case vec.KindBool:
		return a.Bool == b.Bool
	case vec.KindInt:
		return a.Int == b.Int
	case vec.KindFloat:
		return a.Float == b.Float || (math.IsNaN(a.Float) && math.IsNaN(b.Float))
	default:
		return bytes.Equal(a.Bytes, b.Bytes)
	}
}

func makeSyntheticBlockWorker(rng *rand.Rand, rows int, numPaths, maxSlots, maxFuncs int) *worker {
	q := &query{
		paths: make([]string, numPaths),
		slots: maxSlots,
		funcs: maxFuncs,
	}
	for i := range q.paths {
		q.paths[i] = fmt.Sprintf("c%d", i)
	}
	w := newWorker(&execution{q: q})
	w.rows = rows

	// Populate each path with a distinct randomized layout/kind profile.
	// Guarantee no row holds two kinds in the same path.
	for p := 0; p < numPaths; p++ {
		for k := 0; k < kindSlots; k++ {
			w.state[p*kindSlots+k] = slotAbsent
		}
		putCol := func(kind vec.Kind, c *vec.Column) {
			if c == nil {
				return
			}
			s := p*kindSlots + int(kind) - 1
			w.state[s] = slotDecoded
			w.refs[s] = &part.ColumnRef{Count: rows}
			w.cols[s] = *c
		}
		profile := p % 13
		switch profile {
		case 0:
			// Absent column.
		case 1:
			// Only explicit KindNull on some rows.
			v := make([]bool, rows)
			for i := range v {
				v[i] = rng.Intn(2) == 0
			}
			putCol(vec.KindNull, makeNullCol(rows, v))
		case 2:
			// Dense Const string.
			putCol(vec.KindString, makeConstStringCol(rows, "const_s", nil))
		case 3:
			// Sparse Const string + explicit KindNull on disjoint rows.
			vs, vn := make([]bool, rows), make([]bool, rows)
			for i := range vs {
				switch rng.Intn(4) {
				case 0:
					vs[i] = true
				case 1:
					vn[i] = true
				}
			}
			putCol(vec.KindString, makeConstStringCol(rows, "sparse_c", vs))
			putCol(vec.KindNull, makeNullCol(rows, vn))
		case 4:
			// Dict Codes8 string (4 entries) with gaps and explicit nulls.
			dict := []string{"alpha", "beta", "gamma", "delta"}
			codes := make([]int, rows)
			vs, vn := make([]bool, rows), make([]bool, rows)
			for i := range codes {
				switch r := rng.Intn(6); {
				case r < 4:
					codes[i] = r
					vs[i] = true
				case r == 4:
					vn[i] = true
				}
			}
			putCol(vec.KindString, makeDictStringCol(rows, dict, codes, vs, false))
			putCol(vec.KindNull, makeNullCol(rows, vn))
		case 5:
			// Dict Codes16 string (300 entries to test overflow past 256).
			dict := make([]string, 300)
			for i := range dict {
				dict[i] = fmt.Sprintf("u_%03d", i)
			}
			codes := make([]int, rows)
			vs := make([]bool, rows)
			for i := range codes {
				if rng.Intn(5) != 0 {
					codes[i] = rng.Intn(300)
					vs[i] = true
				}
			}
			putCol(vec.KindString, makeDictStringCol(rows, dict, codes, vs, true))
		case 6:
			// Sparse Flat string (~10% present).
			vals := make([]string, rows)
			vs := make([]bool, rows)
			for i := range vals {
				if rng.Intn(10) == 0 {
					vals[i] = fmt.Sprintf("sf_%d", i)
					vs[i] = true
				}
			}
			putCol(vec.KindString, makeFlatStringCol(rows, vals, vs))
		case 7:
			// Dense Flat string.
			vals := make([]string, rows)
			for i := range vals {
				vals[i] = fmt.Sprintf("df_%d", i)
			}
			putCol(vec.KindString, makeFlatStringCol(rows, vals, nil))
		case 8:
			// Bool column (Const or Flat, nullable).
			vals := make([]bool, rows)
			vb, vn := make([]bool, rows), make([]bool, rows)
			for i := range vals {
				switch rng.Intn(4) {
				case 0:
					vals[i], vb[i] = true, true
				case 1:
					vals[i], vb[i] = false, true
				case 2:
					vn[i] = true
				}
			}
			putCol(vec.KindBool, makeBoolCol(vec.Flat, rows, vals, vb))
			putCol(vec.KindNull, makeNullCol(rows, vn))
		case 9:
			// Bool Const (true or false, sparse or dense).
			v := rng.Intn(2) == 0
			var vb []bool
			if rng.Intn(2) == 0 {
				vb = make([]bool, rows)
				for i := range vb {
					vb[i] = rng.Intn(3) != 0
				}
			}
			putCol(vec.KindBool, makeBoolCol(vec.Const, rows, []bool{v}, vb))
		case 10:
			// Int column with nulls and gaps.
			vals := make([]int64, rows)
			vi := make([]bool, rows)
			for i := range vals {
				if rng.Intn(3) != 0 {
					vals[i] = int64(rng.Intn(20) - 10)
					vi[i] = true
				}
			}
			putCol(vec.KindInt, makeIntCol(vec.Flat, rows, vals, vi))
		case 11:
			// Mixed-kind path: string + int + float + bool + null + missing.
			svals := make([]string, rows)
			ivals := make([]int64, rows)
			fvals := make([]float64, rows)
			bvals := make([]bool, rows)
			vs, vi, vf, vb, vn := make([]bool, rows), make([]bool, rows), make([]bool, rows), make([]bool, rows), make([]bool, rows)
			for i := 0; i < rows; i++ {
				switch rng.Intn(6) {
				case 0:
					svals[i], vs[i] = fmt.Sprintf("mx_%d", i%5), true
				case 1:
					ivals[i], vi[i] = int64(i%7), true
				case 2:
					fvals[i], vf[i] = float64(i%7)+0.25, true
				case 3:
					bvals[i], vb[i] = i%2 == 0, true
				case 4:
					vn[i] = true
				}
			}
			putCol(vec.KindString, makeFlatStringCol(rows, svals, vs))
			putCol(vec.KindInt, makeIntCol(vec.Flat, rows, ivals, vi))
			putCol(vec.KindFloat, makeFloatCol(vec.Flat, rows, fvals, vf))
			putCol(vec.KindBool, makeBoolCol(vec.Flat, rows, bvals, vb))
			putCol(vec.KindNull, makeNullCol(rows, vn))
		case 12:
			// Dense Dict Codes8 string (3 entries) to pair with profile 4 in pairDictionary.
			dict := []string{"err", "warn", "info"}
			codes := make([]int, rows)
			for i := range codes {
				codes[i] = rng.Intn(3)
			}
			putCol(vec.KindString, makeDictStringCol(rows, dict, codes, nil, false))
		}
	}

	return w
}

func TestDifferentialLazyAndStrictAgainstEagerByRow(t *testing.T) {
	t.Parallel()
	const (
		numPaths = 13
		maxSlots = 128
		maxFuncs = 64
	)
	rng := rand.New(rand.NewSource(261))

	strictUpper := func() Func {
		return func(args []Value, b []byte) (Value, []byte) {
			if args[0].Kind != vec.KindString {
				return Value{Kind: vec.KindNull}, b
			}
			start := len(b)
			b = append(b, strings.ToUpper(string(args[0].Bytes))...)

			return Value{Kind: vec.KindString, Bytes: b[start:]}, b
		}
	}
	strictLen := func() Func {
		return func(args []Value, b []byte) (Value, []byte) {
			if args[0].Kind != vec.KindString {
				return Value{Kind: vec.KindNull}, b
			}

			return Value{Kind: vec.KindInt, Int: int64(len(args[0].Bytes))}, b
		}
	}
	strictConcat := func() Func {
		return func(args []Value, b []byte) (Value, []byte) {
			if args[0].Kind != vec.KindString || args[1].Kind != vec.KindString {
				return Value{Kind: vec.KindNull}, b
			}
			start := len(b)
			b = append(b, args[0].Bytes...)
			b = append(b, ':')
			b = append(b, args[1].Bytes...)

			return Value{Kind: vec.KindString, Bytes: b[start:]}, b
		}
	}
	nonStrictMarker := func() Func {
		return func(args []Value, b []byte) (Value, []byte) {
			switch args[0].Kind {
			case KindAny:
				return Value{Kind: vec.KindString, Bytes: []byte("MISSING")}, b
			case vec.KindNull:
				return Value{Kind: vec.KindString, Bytes: []byte("NULL")}, b
			case vec.KindString:
				return args[0], b
			default:
				return Value{Kind: vec.KindString, Bytes: []byte("OTHER")}, b
			}
		}
	}

	var buildExpr func(depth int, nextSlot, nextFn *int, wantBool bool) *sexpr
	buildExpr = func(depth int, nextSlot, nextFn *int, wantBool bool) *sexpr {
		allocSlot := func() int {
			s := *nextSlot
			*nextSlot++

			return s
		}
		allocFn := func() int {
			f := *nextFn
			*nextFn++

			return f
		}
		if depth <= 0 {
			if wantBool {
				switch rng.Intn(4) {
				case 0:
					return &sexpr{op: OpColumn, path: 8, kinds: allKinds | nullBit, slot: allocSlot()}
				case 1:
					return &sexpr{op: OpColumn, path: 9, kinds: allKinds | nullBit, slot: allocSlot()}
				case 2:
					return &sexpr{op: OpLiteral, lit: Value{Kind: vec.KindBool, Bool: rng.Intn(2) == 0}, slot: allocSlot()}
				default:
					return &sexpr{op: OpColumn, path: 11, kinds: allKinds | nullBit, slot: allocSlot()}
				}
			}
			if rng.Intn(4) == 0 {
				switch rng.Intn(5) {
				case 0:
					return &sexpr{op: OpLiteral, lit: Value{Kind: vec.KindString, Bytes: []byte([]string{"alpha", "beta", "lit_x", ""}[rng.Intn(4)])}, slot: allocSlot()}
				case 1:
					return &sexpr{op: OpLiteral, lit: Value{Kind: vec.KindInt, Int: int64(rng.Intn(10))}, slot: allocSlot()}
				case 2:
					return &sexpr{op: OpLiteral, lit: Value{Kind: vec.KindBool, Bool: rng.Intn(2) == 0}, slot: allocSlot()}
				case 3:
					return &sexpr{op: OpLiteral, lit: Value{Kind: vec.KindNull}, slot: allocSlot()}
				default:
					return &sexpr{op: OpLiteral, lit: Value{Kind: vec.KindFloat, Float: 1.5}, slot: allocSlot()}
				}
			}
			p := rng.Intn(numPaths)

			return &sexpr{op: OpColumn, path: p, kinds: allKinds | nullBit, slot: allocSlot()}
		}

		if wantBool {
			switch rng.Intn(7) {
			case 0, 1:
				// String comparison against dict/const/flat column (hits overEntries!).
				colPath := []int{2, 3, 4, 5, 6, 7, 11}[rng.Intn(7)]
				op := OpEq
				if rng.Intn(2) == 0 {
					op = OpNe
				}
				lit := []string{"alpha", "beta", "const_s", "sparse_c", "u_005", "nope"}[rng.Intn(6)]

				return &sexpr{
					op: op, strict: true, slot: allocSlot(),
					args: []*sexpr{
						{op: OpColumn, path: colPath, kinds: allKinds, slot: allocSlot()},
						{op: OpLiteral, lit: Value{Kind: vec.KindString, Bytes: []byte(lit)}, slot: allocSlot()},
					},
				}
			case 2:
				return &sexpr{
					op: OpAnd, slot: allocSlot(),
					args: []*sexpr{
						buildExpr(depth-1, nextSlot, nextFn, true),
						buildExpr(depth-1, nextSlot, nextFn, true),
					},
				}
			case 3:
				return &sexpr{
					op: OpOr, slot: allocSlot(),
					args: []*sexpr{
						buildExpr(depth-1, nextSlot, nextFn, true),
						buildExpr(depth-1, nextSlot, nextFn, true),
					},
				}
			case 4:
				return &sexpr{
					op: OpNot, strict: true, slot: allocSlot(),
					args: []*sexpr{buildExpr(depth-1, nextSlot, nextFn, true)},
				}
			case 5:
				return &sexpr{
					op: OpLt, strict: true, slot: allocSlot(),
					args: []*sexpr{
						{op: OpColumn, path: 10, kinds: allKinds, slot: allocSlot()},
						{op: OpLiteral, lit: Value{Kind: vec.KindInt, Int: int64(rng.Intn(15) - 7)}, slot: allocSlot()},
					},
				}
			default:
				return buildExpr(0, nextSlot, nextFn, true)
			}
		}

		switch rng.Intn(8) {
		case 0, 1:
			// OpCase with 1..4 whens, optional else.
			numWhens := rng.Intn(4) + 1
			args := make([]*sexpr, 0, 2*numWhens+1)
			for i := 0; i < numWhens; i++ {
				if rng.Intn(6) == 0 {
					// Occasional non-bool or literal condition.
					args = append(args, buildExpr(0, nextSlot, nextFn, false))
				} else {
					args = append(args, buildExpr(depth-1, nextSlot, nextFn, true))
				}
				args = append(args, buildExpr(depth-1, nextSlot, nextFn, false))
			}
			if rng.Intn(2) == 0 {
				args = append(args, buildExpr(depth-1, nextSlot, nextFn, false))
			}

			return &sexpr{op: OpCase, slot: allocSlot(), args: args}
		case 2, 3:
			// OpIf.
			cond := buildExpr(depth-1, nextSlot, nextFn, rng.Intn(5) != 0)

			return &sexpr{
				op: OpIf, slot: allocSlot(),
				args: []*sexpr{
					cond,
					buildExpr(depth-1, nextSlot, nextFn, false),
					buildExpr(depth-1, nextSlot, nextFn, false),
				},
			}
		case 4, 5:
			// OpCoalesce with 1..4 args.
			k := rng.Intn(4) + 1
			args := make([]*sexpr, k)
			for i := 0; i < k; i++ {
				args[i] = buildExpr(depth-1, nextSlot, nextFn, false)
			}

			return &sexpr{op: OpCoalesce, slot: allocSlot(), args: args}
		case 6:
			// Strict OpFunc (upper, length, or concat).
			switch rng.Intn(3) {
			case 0:
				return &sexpr{
					op: OpFunc, strict: true, slot: allocSlot(), fn: allocFn(), newFunc: strictUpper,
					args: []*sexpr{buildExpr(depth-1, nextSlot, nextFn, false)},
				}
			case 1:
				return &sexpr{
					op: OpFunc, strict: true, slot: allocSlot(), fn: allocFn(), newFunc: strictLen,
					args: []*sexpr{buildExpr(depth-1, nextSlot, nextFn, false)},
				}
			default:
				return &sexpr{
					op: OpFunc, strict: true, slot: allocSlot(), fn: allocFn(), newFunc: strictConcat,
					args: []*sexpr{
						buildExpr(depth-1, nextSlot, nextFn, false),
						buildExpr(depth-1, nextSlot, nextFn, false),
					},
				}
			}
		default:
			// Non-strict OpFunc (must still distinguish missing vs null!).
			return &sexpr{
				op: OpFunc, strict: false, slot: allocSlot(), fn: allocFn(), newFunc: nonStrictMarker,
				args: []*sexpr{buildExpr(depth-1, nextSlot, nextFn, false)},
			}
		}
	}

	blockSizes := []int{0, 1, 17, 63, 64, 65, 257, 400}
	for blockTrial, rows := range blockSizes {
		w := makeSyntheticBlockWorker(rng, rows, numPaths, maxSlots, maxFuncs)

		// Build subset indices to test both idx == nil and idx != nil (empty, sparse, medium).
		var idxCases [][]uint32
		idxCases = append(idxCases, nil)
		idxCases = append(idxCases, []uint32{})
		for _, frac := range []float64{0.15, 0.55} {
			var sub []uint32
			for r := 0; r < rows; r++ {
				if rng.Float64() < frac {
					sub = append(sub, uint32(r))
				}
			}
			sort.Slice(sub, func(i, j int) bool { return sub[i] < sub[j] })
			idxCases = append(idxCases, sub)
		}

		for exprTrial := 0; exprTrial < 100; exprTrial++ {
			nextSlot, nextFn := 0, 0
			depth := rng.Intn(3) + 1
			e := buildExpr(depth, &nextSlot, &nextFn, false)
			// Reset cached funcs per expression.
			w.fns = nil
			w.q.funcs = max(nextFn, 1)

			for ic, idx := range idxCases {
				n := rows
				if idx != nil {
					n = len(idx)
				}
				gotOp, err := w.operand(e, n, idx)
				if err != nil {
					t.Fatalf("block=%d expr=%d idxCase=%d: operand err: %v", blockTrial, exprTrial, ic, err)
				}
				wantVals, _ := evalEager(w, e, n, idx)
				for j := 0; j < n; j++ {
					r := j
					if !gotOp.dense && idx != nil {
						r = int(idx[j])
					}
					got := gotOp.at(r)
					if !valuesEqual(got, wantVals[j]) {
						t.Fatalf("block=%d (rows=%d) expr=%d (op=%v) idxCase=%d (n=%d) row=%d: got %#v, want %#v",
							blockTrial, rows, exprTrial, e.op, ic, n, j, got, wantVals[j])
					}
				}
			}
		}
		w.release()
	}
}
