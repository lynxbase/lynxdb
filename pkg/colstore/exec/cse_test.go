package exec_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func countingUpper(name string, calls *atomic.Int64, arg *exec.Expr) *exec.Expr {
	e := exec.Call(func() exec.Func {
		return func(args []exec.Value, buf []byte) (exec.Value, []byte) {
			calls.Add(1)
			if args[0].Kind != vec.KindString {
				return exec.Value{Kind: vec.KindNull}, buf
			}
			buf = append(buf[:0], strings.ToUpper(string(args[0].Bytes))...)

			return exec.Value{Kind: vec.KindString, Bytes: buf}, buf
		}
	}, arg)
	e.Name = name
	e.Strict = true

	return e
}

func TestScalarCSEWhereAndStats(t *testing.T) {
	t.Parallel()
	// Mix flat high-cardinality (body) and dict low-cardinality (svc) columns across multiple blocks.
	var docs [][]byte
	services := []string{"frontend", "checkout", "payment", "auth"}
	for i := 0; i < 400; i++ {
		if i%19 == 0 {
			docs = append(docs, []byte(fmt.Sprintf(`{"ts":%d,"svc":%q,"status":500,"a":%d,"b":%d}`,
				1_700_000_000+i, services[i%len(services)], i%11, (i%5)-2)))
			continue
		}
		docs = append(docs, []byte(fmt.Sprintf(`{"ts":%d,"svc":%q,"body":"row-%04d-payload","status":%d,"a":%d,"b":%d}`,
			1_700_000_000+i, services[i%len(services)], i, []int{200, 404, 500}[i%3], i%11, (i%5)-2)))
	}
	tbl := buildTable(t, docs, "ts", layout{name: "multi", blockRows: 128, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()
	rows := make([]refRow, len(docs))
	for i, d := range docs {
		rows[i] = flatten(t, d, "ts")
	}

	t.Run("flat_where_and_stats_runs_once", func(t *testing.T) {
		var calls atomic.Int64
		// Build two structurally identical but distinct *Expr trees to test structural CSE.
		e1 := countingUpper("upper_test(string)", &calls, exec.Col("body", exec.KindAny))
		e2 := countingUpper("upper_test(string)", &calls, exec.Col("body", exec.KindAny))
		plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.Ne(e1, exec.Str("ROW-0001-PAYLOAD"))},
			Keys:  []exec.Named{{Name: "u", Expr: e2}},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 4)
		for _, workers := range []int{1, 4} {
			calls.Store(0)
			if _, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: workers, Forgetful: true}); err != nil {
				t.Fatal(err)
			}
			// 400 rows minus 22 missing body rows (i%19==0) = 378 valid strings, evaluated once each.
			if gotCalls := calls.Load(); gotCalls != 378 {
				t.Fatalf("workers=%d: func called %d times, want 378 (once per valid row)", workers, gotCalls)
			}
		}
	})

	t.Run("dict_where_and_stats_runs_once_per_entry", func(t *testing.T) {
		var calls atomic.Int64
		shared := countingUpper("upper_svc(string)", &calls, exec.Col("svc", exec.KindAny))
		plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.Ne(shared, exec.Str("AUTH"))},
			Keys:  []exec.Named{{Name: "u", Expr: shared}, {Name: "u2", Expr: shared}},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 2)
		calls.Store(0)
		if _, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true}); err != nil {
			t.Fatal(err)
		}
		// 4 blocks (128, 128, 128, 16 rows) x 4 dict entries = 16 calls total.
		if gotCalls := calls.Load(); gotCalls != 16 {
			t.Fatalf("func called %d times, want 16 (once per dict entry per block)", gotCalls)
		}
	})

	t.Run("lexical_selgen_after_lazy_if_reuses_cache", func(t *testing.T) {
		var calls atomic.Int64
		r := countingUpper("upper_body(string)", &calls, exec.Col("body", exec.KindAny))
		cond := exec.Eq(exec.Col("status", exec.KindAny), exec.Int(500))
		concat := exec.Add(exec.Add(r, exec.If(cond, exec.Str(":err:"), exec.Str(":ok:"))), r)
		plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.Eq(exec.Col("svc", exec.KindAny), exec.Str("frontend"))},
			Keys:  []exec.Named{{Name: "k", Expr: concat}},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 2)
		calls.Store(0)
		if _, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true}); err != nil {
			t.Fatal(err)
		}
		// 100 frontend rows minus rows where i%19==0 and i%4==0 (i=0, 76, 152, 228, 304, 380 -> 6 rows) = 94.
		if gotCalls := calls.Load(); gotCalls != 94 {
			t.Fatalf("func called %d times, want 94 (once per surviving valid row)", gotCalls)
		}
	})

	t.Run("narrowed_branch_does_not_clobber_outer_key", func(t *testing.T) {
		var calls atomic.Int64
		r := countingUpper("upper_body(string)", &calls, exec.Col("body", exec.KindAny))
		cond := exec.Eq(exec.Col("status", exec.KindAny), exec.Int(500))
		branch := exec.If(cond, r, exec.Str("other"))
		plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.Eq(exec.Col("svc", exec.KindAny), exec.Str("frontend"))},
			Keys:  []exec.Named{{Name: "r", Expr: r}, {Name: "y", Expr: branch}},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 2)
	})

	t.Run("narrowed_branch_reuses_full_block_cache", func(t *testing.T) {
		var calls atomic.Int64
		r := countingUpper("upper_body(string)", &calls, exec.Col("body", exec.KindAny))
		cond := exec.Eq(exec.Col("status", exec.KindAny), exec.Int(500))
		branch := exec.If(cond, r, exec.Str("other"))
		plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.Ne(r, exec.Str("ROW-0001-PAYLOAD"))},
			Keys:  []exec.Named{{Name: "r", Expr: r}, {Name: "y", Expr: branch}},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 2)
		calls.Store(0)
		if _, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true}); err != nil {
			t.Fatal(err)
		}
		if gotCalls := calls.Load(); gotCalls != 378 {
			t.Fatalf("func called %d times, want 378 (narrowed branch should reuse full-block cache)", gotCalls)
		}
	})

	t.Run("deduplicate_if_expression_itself", func(t *testing.T) {
		var calls atomic.Int64
		mkIf := func() *exec.Expr {
			cond := exec.Eq(exec.Col("status", exec.KindAny), exec.Int(500))
			return exec.If(cond, countingUpper("upper_if(string)", &calls, exec.Col("body", exec.KindAny)), exec.Str("ok"))
		}
		plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.Ne(mkIf(), exec.Str("ROW-0002-PAYLOAD"))},
			Keys:  []exec.Named{{Name: "c", Expr: mkIf()}},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 2)
		calls.Store(0)
		if _, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true}); err != nil {
			t.Fatal(err)
		}
		wantCalls := int64(0)
		for i := 0; i < 400; i++ {
			if i%19 != 0 && i%3 == 2 {
				wantCalls++
			}
		}
		if gotCalls := calls.Load(); gotCalls != wantCalls {
			t.Fatalf("func called %d times, want %d", gotCalls, wantCalls)
		}
	})

	t.Run("shared_int_subtrees_with_nulls_and_deep_reuse", func(t *testing.T) {
		// (a + 1) / b has division-by-zero nulls when b == 0 and is reused in
		// filter, agg keys, agg arg, and a deeper expression.
		sub := exec.Div(exec.Add(exec.Col("a", vec.KindInt), exec.Int(1)), exec.Col("b", vec.KindInt))
		deep := exec.Add(exec.Mul(exec.Add(sub, exec.Int(2)), exec.Int(3)), sub)
		plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.Gt(sub, exec.Int(-100))},
			Keys:  []exec.Named{{Name: "k1", Expr: sub}, {Name: "k2", Expr: deep}},
			Aggs:  []exec.Agg{{Name: "s", Func: exec.Sum, Arg: sub}, {Name: "n", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 2)
	})

	t.Run("unnamed_func_not_deduplicated", func(t *testing.T) {
		var calls atomic.Int64
		unnamed := countingUpper("", &calls, exec.Col("svc", exec.KindAny))
		plan := &exec.Project{
			Input: &exec.Scan{},
			Exprs: []exec.Named{{Name: "a", Expr: unnamed}, {Name: "b", Expr: unnamed}},
		}
		got, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		if got.Rows != 400 {
			t.Fatalf("rows = %d, want 400", got.Rows)
		}
		// 4 blocks x 4 dict entries x 2 independent calls = 32.
		if gotCalls := calls.Load(); gotCalls != 32 {
			t.Fatalf("unnamed func called %d times, want 32 (independent evaluations)", gotCalls)
		}
	})

	t.Run("ordered_agg_residual_and_agg_cse", func(t *testing.T) {
		ordTbl := buildTable(t, docs, "ts", layout{name: "ordered", blockRows: 128, parts: 2, sortKey: []string{"svc"}})
		ordSnap := ordTbl.Snapshot()
		defer ordSnap.Release()

		var calls atomic.Int64
		u := countingUpper("upper_ord(string)", &calls, exec.Col("body", exec.KindAny))
		plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.And(
				exec.Eq(exec.Col("svc", exec.KindAny), exec.Str("frontend")),
				exec.Ne(u, exec.Str("ROW-0004-PAYLOAD")),
			)},
			Keys: []exec.Named{{Name: "svc", Expr: exec.Col("svc", exec.KindAny)}},
			Aggs: []exec.Agg{{Name: "n", Func: exec.Count, Arg: u}, {Name: "dc", Func: exec.CountDistinct, Arg: u}},
		}
		check(t, ordSnap, rows, plan, false, 2)
	})
}

type mapRow map[string]exec.Value

func (m mapRow) Field(path string) exec.Value { return m[path] }
func (m mapRow) Values(fn func(exec.Value) bool) {
	for _, v := range m {
		if !fn(v) {
			return
		}
	}
}

func TestRowExprMemoization(t *testing.T) {
	t.Parallel()
	var pureCalls, unnamedCalls atomic.Int64
	pure := countingUpper("upper_row(string)", &pureCalls, exec.Col("s", exec.KindAny))
	pureDup := countingUpper("upper_row(string)", &pureCalls, exec.Col("s", exec.KindAny))
	expr := exec.Add(exec.Add(pure, exec.Str(":")), pureDup)

	rx := exec.NewRowExpr(expr)
	for i, in := range []string{"alpha", "beta", "gamma"} {
		v := rx.Value(mapRow{"s": {Kind: vec.KindString, Bytes: []byte(in)}})
		want := strings.ToUpper(in) + ":" + strings.ToUpper(in)
		if v.Kind != vec.KindString || string(v.Bytes) != want {
			t.Fatalf("row %d: got %q, want %q", i, v.Bytes, want)
		}
	}
	if got := pureCalls.Load(); got != 3 {
		t.Fatalf("pure func called %d times across 3 rows, want 3", got)
	}

	// Unnamed OpFunc must not be deduplicated.
	u1 := countingUpper("", &unnamedCalls, exec.Col("s", exec.KindAny))
	u2 := countingUpper("", &unnamedCalls, exec.Col("s", exec.KindAny))
	rxU := exec.NewRowExpr(exec.Add(u1, u2))
	v := rxU.Value(mapRow{"s": {Kind: vec.KindString, Bytes: []byte("ab")}})
	if string(v.Bytes) != "ABAB" {
		t.Fatalf("got %q, want ABAB", v.Bytes)
	}
	if got := unnamedCalls.Load(); got != 2 {
		t.Fatalf("unnamed func called %d times, want 2", got)
	}

	// Distinct OpInSet nodes over the same column must not be deduplicated.
	setA := exec.NewValueSet(nil, "")
	defer setA.Release()
	if err := setA.AddBytes([]byte("alpha")); err != nil {
		t.Fatal(err)
	}
	if err := setA.Freeze(t.Context()); err != nil {
		t.Fatal(err)
	}

	setB := exec.NewValueSet(nil, "")
	defer setB.Release()
	if err := setB.AddBytes([]byte("beta")); err != nil {
		t.Fatal(err)
	}
	if err := setB.Freeze(t.Context()); err != nil {
		t.Fatal(err)
	}

	inA := exec.InSet(exec.Col("s", exec.KindAny), setA)
	inB := exec.InSet(exec.Col("s", exec.KindAny), setB)
	notInB := exec.NotInSet(exec.Col("s", exec.KindAny), setB)
	rxIn := exec.NewRowExpr(exec.And(inA, notInB))
	rxBoth := exec.NewRowExpr(exec.And(inA, inB))
	rowAlpha := mapRow{"s": {Kind: vec.KindString, Bytes: []byte("alpha")}}
	rowBeta := mapRow{"s": {Kind: vec.KindString, Bytes: []byte("beta")}}
	if !rxIn.True(rowAlpha) || rxIn.True(rowBeta) {
		t.Fatalf("InSet(A) AND NotInSet(B): alpha=%v beta=%v, want true false", rxIn.True(rowAlpha), rxIn.True(rowBeta))
	}
	if rxBoth.True(rowAlpha) || rxBoth.True(rowBeta) {
		t.Fatalf("InSet(A) AND InSet(B): alpha=%v beta=%v, want false false", rxBoth.True(rowAlpha), rxBoth.True(rowBeta))
	}
}
