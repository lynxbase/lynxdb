package exec

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildFlattenInternalSnap(t *testing.T, maxCols int) *colstore.Snapshot {
	t.Helper()
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{})
	batch := shred.NewBatch(shred.Options{TimeField: "ts", MaxColumns: maxCols})
	for i := range 64 {
		doc := fmt.Sprintf(
			`{"ts":%d,"ServiceName":%q,"TraceId":"%016x%016x","Body":"request error timeout failed %d","code":%d,"overflow_n":%d,"overflow_k":%d}`,
			1_700_000_000_000_000+int64(i)*1000,
			[]string{"frontend", "checkout"}[i%2],
			uint64(i+1)*0x9e3779b97f4a7c15, uint64(i+7)*0xbf58476d1ce4e5b9,
			i, 200+i%400, i, i%4,
		)
		if err := batch.AddJSON([]byte(doc), 0); err != nil {
			t.Fatal(err)
		}
	}
	if maxCols > 0 && batch.Lookup(shred.RestPath, vec.KindVariant) == nil {
		t.Fatal("expected _rest overflow column in batch")
	}
	if err := w.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	return snap
}

func TestCompileFlattensNestedAndPredicates(t *testing.T) {
	t.Parallel()
	snap := buildFlattenInternalSnap(t, 0)

	word := func(w string) *Expr { return Match(Col("Body", KindAny), tokenfilter.Word(w).IgnoreCase()) }
	const (
		t0 = int64(1_700_000_000_000_000_000)
		t1 = int64(1_700_000_010_000_000_000)
	)
	countOf := func(f *Expr) *Aggregate {
		return &Aggregate{Input: &Scan{Filter: f}, Aggs: []Agg{{Name: "n", Func: Count}}}
	}

	t.Run("q30_merges_time_ranges_and_recomputes_cost", func(t *testing.T) {
		f := And(
			Ge(Time(), Int(t0)),
			Lt(Time(), Int(t1)),
			And(word("error"), Ge(Time(), Int(t0)), Le(Time(), Int(t1))),
		)
		q, err := compile(snap, countOf(f))
		if err != nil {
			t.Fatal(err)
		}
		if q.filter.kind != predAnd || len(q.filter.args) != 2 {
			t.Fatalf("filter = (kind=%v len=%d), want flat predAnd of len 2", q.filter.kind, len(q.filter.args))
		}
		a0, a1 := q.filter.args[0], q.filter.args[1]
		if a0.kind != predNum || q.paths[a0.path] != part.TimePath || a0.lo != t0 || a0.hi != t1-1 || a0.none {
			t.Fatalf("args[0] = %+v, want merged _time predNum [%d, %d]", a0, t0, t1-1)
		}
		if a1.kind != predStr || a1.op != OpMatch || string(a1.word) != "error" {
			t.Fatalf("args[1] = %+v, want word match 'error'", a1)
		}
		if q.filter.cost != a0.cost+a1.cost {
			t.Fatalf("filter.cost = %d, want %d", q.filter.cost, a0.cost+a1.cost)
		}
		if !q.countsWords {
			t.Fatal("expected countsWords == true")
		}
	})

	t.Run("cost_ordering_across_nested_levels", func(t *testing.T) {
		f := And(
			Ge(Time(), Int(t0)),
			Lt(Time(), Int(t1)),
			And(Eq(Col("ServiceName", KindAny), Str("frontend")), word("error")),
		)
		q, err := compile(snap, countOf(f))
		if err != nil {
			t.Fatal(err)
		}
		if q.filter.kind != predAnd || len(q.filter.args) != 3 {
			t.Fatalf("filter = (kind=%v len=%d), want flat predAnd of len 3", q.filter.kind, len(q.filter.args))
		}
		if q.filter.args[0].kind != predStrEq || q.filter.args[1].kind != predNum || q.filter.args[2].kind != predStr {
			t.Fatalf("args kinds = [%v %v %v], want [predStrEq predNum predStr]",
				q.filter.args[0].kind, q.filter.args[1].kind, q.filter.args[2].kind)
		}
		if wantCost := q.filter.args[0].cost + q.filter.args[1].cost + q.filter.args[2].cost; q.filter.cost != wantCost {
			t.Fatalf("filter.cost = %d, want %d", q.filter.cost, wantCost)
		}
		if !q.countsWords {
			t.Fatal("expected countsWords == true")
		}
	})

	t.Run("longest_token_ordering_across_nested_levels", func(t *testing.T) {
		f := And(word("err"), And(word("exception"), word("timeout")))
		q, err := compile(snap, countOf(f))
		if err != nil {
			t.Fatal(err)
		}
		if q.filter.kind != predAnd || len(q.filter.args) != 3 {
			t.Fatalf("filter = (kind=%v len=%d), want flat predAnd of len 3", q.filter.kind, len(q.filter.args))
		}
		got := []string{string(q.filter.args[0].word), string(q.filter.args[1].word), string(q.filter.args[2].word)}
		want := []string{"exception", "timeout", "err"}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("token order = %v, want %v", got, want)
			}
		}
	})

	t.Run("contradictory_range_merges_across_levels", func(t *testing.T) {
		f := And(
			Ge(Col("code", vec.KindInt), Int(500)),
			And(Lt(Col("code", vec.KindInt), Int(400)), Eq(Col("ServiceName", vec.KindString), Str("frontend"))),
		)
		q, err := compile(snap, countOf(f))
		if err != nil {
			t.Fatal(err)
		}
		if q.filter.kind != predAnd || len(q.filter.args) != 2 {
			t.Fatalf("filter = (kind=%v len=%d), want flat predAnd of len 2", q.filter.kind, len(q.filter.args))
		}
		if q.filter.args[1].kind != predNum || !q.filter.args[1].none {
			t.Fatalf("expected merged empty predNum range, got %+v", q.filter.args[1])
		}
	})

	t.Run("single_merged_range_unwraps", func(t *testing.T) {
		f := And(Ge(Time(), Int(t0)), Lt(Time(), Int(t1)))
		q, err := compile(snap, countOf(f))
		if err != nil {
			t.Fatal(err)
		}
		if q.filter.kind != predNum || q.filter.lo != t0 || q.filter.hi != t1-1 {
			t.Fatalf("filter = %+v, want unwrapped predNum [%d, %d]", q.filter, t0, t1-1)
		}
	})

	t.Run("double_negated_nested_and_flattens", func(t *testing.T) {
		f := And(
			Ge(Time(), Int(t0)),
			Not(Not(And(Lt(Time(), Int(t1)), Eq(Col("ServiceName", vec.KindString), Str("frontend"))))),
		)
		q, err := compile(snap, countOf(f))
		if err != nil {
			t.Fatal(err)
		}
		if q.filter.kind != predAnd || len(q.filter.args) != 2 {
			t.Fatalf("filter = (kind=%v len=%d), want flat predAnd of len 2", q.filter.kind, len(q.filter.args))
		}
		if q.filter.args[1].kind != predNum || q.filter.args[1].lo != t0 || q.filter.args[1].hi != t1-1 {
			t.Fatalf("expected merged _time predNum, got %+v", q.filter.args[1])
		}
	})

	t.Run("empty_and_preserved_and_nested_empty_elided", func(t *testing.T) {
		qEmpty, err := compile(snap, countOf(And()))
		if err != nil {
			t.Fatal(err)
		}
		if qEmpty.filter.kind != predAnd || len(qEmpty.filter.args) != 0 {
			t.Fatalf("empty And compiled to %+v", qEmpty.filter)
		}
		qOne, err := compile(snap, countOf(And(And(), word("error"))))
		if err != nil {
			t.Fatal(err)
		}
		if qOne.filter.kind != predStr || string(qOne.filter.word) != "error" {
			t.Fatalf("And(And(), word) compiled to %+v, want predStr", qOne.filter)
		}
	})

	t.Run("time_bounded_fused_dc_activates", func(t *testing.T) {
		vs := NewValueSet(nil, "test")
		defer vs.Release()
		w := vs.NewWriter(context.Background(), 0)
		hi, lo := uint64(1), uint64(7)
		if err := w.AddBytes([]byte(fmt.Sprintf("%016x%016x", hi*0x9e3779b97f4a7c15, lo*0xbf58476d1ce4e5b9))); err != nil {
			t.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := vs.Freeze(context.Background()); err != nil {
			t.Fatal(err)
		}
		f := And(
			Ge(Time(), Int(t0)),
			Lt(Time(), Int(t1)),
			And(InSet(Col("TraceId", KindAny), vs), Eq(Col("ServiceName", KindAny), Str("frontend"))),
		)
		plan := &Aggregate{
			Input: &Scan{Filter: f},
			Aggs:  []Agg{{Name: "dc", Func: CountDistinct, Arg: Col("TraceId", KindAny)}},
		}
		q, err := compile(snap, plan)
		if err != nil {
			t.Fatal(err)
		}
		if q.fusedDC == nil {
			t.Fatal("expected fusedDC plan to activate for time-bounded nested AND with InSet")
		}
	})
}

func TestCompileFlattensNestedOrPredicates(t *testing.T) {
	t.Parallel()
	snap := buildFlattenInternalSnap(t, 0)

	word := func(w string) *Expr { return Match(Col("Body", KindAny), tokenfilter.Word(w).IgnoreCase()) }
	countOf := func(f *Expr) *Aggregate {
		return &Aggregate{Input: &Scan{Filter: f}, Aggs: []Agg{{Name: "n", Func: Count}}}
	}

	t.Run("nested_or_combines_word_group", func(t *testing.T) {
		f := Or(Or(word("error"), word("timeout")), word("failed"))
		q, err := compile(snap, countOf(f))
		if err != nil {
			t.Fatal(err)
		}
		if q.filter.kind != predOr || len(q.filter.args) != 3 {
			t.Fatalf("filter = (kind=%v len=%d), want flat predOr of len 3", q.filter.kind, len(q.filter.args))
		}
		if len(q.filter.words) != 1 || len(q.filter.words[0].args) != 3 {
			t.Fatalf("wordGroups = %+v, want 1 group of 3 words", q.filter.words)
		}
		if !q.countsWords {
			t.Fatal("expected countsWords == true")
		}
	})

	t.Run("double_negated_nested_or_flattens", func(t *testing.T) {
		f := Or(word("error"), Not(Not(Or(word("timeout"), word("failed")))))
		q, err := compile(snap, countOf(f))
		if err != nil {
			t.Fatal(err)
		}
		if q.filter.kind != predOr || len(q.filter.args) != 3 {
			t.Fatalf("filter = (kind=%v len=%d), want flat predOr of len 3", q.filter.kind, len(q.filter.args))
		}
		if len(q.filter.words) != 1 || len(q.filter.words[0].args) != 3 {
			t.Fatalf("wordGroups = %+v, want 1 group of 3 words", q.filter.words)
		}
	})

	t.Run("empty_or_preserved_and_single_unwraps", func(t *testing.T) {
		qEmpty, err := compile(snap, countOf(Or()))
		if err != nil {
			t.Fatal(err)
		}
		if qEmpty.filter.kind != predOr || len(qEmpty.filter.args) != 0 {
			t.Fatalf("empty Or compiled to %+v", qEmpty.filter)
		}
		qOne, err := compile(snap, countOf(Or(Or(), word("error"))))
		if err != nil {
			t.Fatal(err)
		}
		if qOne.filter.kind != predStr || string(qOne.filter.word) != "error" {
			t.Fatalf("Or(Or(), word) compiled to %+v, want predStr", qOne.filter)
		}
	})
}

func TestCompileFlattenPreservesRestFallback(t *testing.T) {
	t.Parallel()
	snap := buildFlattenInternalSnap(t, 4)

	countOf := func(f *Expr) *Aggregate {
		return &Aggregate{Input: &Scan{Filter: f}, Aggs: []Agg{{Name: "n", Func: Count}}}
	}

	// Non-_time integer range over an overflowed column must keep both
	// restFallbacks so _rest blocks enforce both lower and upper bounds.
	rangeFilter := And(
		Ge(Col("overflow_n", vec.KindInt), Int(10)),
		And(Le(Col("overflow_n", vec.KindInt), Int(19)), Ge(Time(), Int(0))),
	)
	qRange, err := compile(snap, countOf(rangeFilter))
	if err != nil {
		t.Fatal(err)
	}
	res, err := Run(context.Background(), snap, countOf(rangeFilter), Options{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Value(0, 0).Int; got != 10 {
		t.Fatalf("overflow_n in [10, 19] count = %d, want 10 (filter=%+v)", got, qRange.filter)
	}

	// OR over KindAny numeric comparisons produces either() predOr children
	// that carry their own restFallback; flattening must preserve them.
	orFilter := Or(
		Eq(Col("overflow_k", KindAny), Int(1)),
		Eq(Col("overflow_k", KindAny), Int(3)),
	)
	res, err = Run(context.Background(), snap, countOf(orFilter), Options{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Value(0, 0).Int; got != 32 {
		t.Fatalf("overflow_k in {1, 3} count = %d, want 32", got)
	}

	// _time has no restFallback and still merges across nested AND even when
	// the snapshot carries _rest.
	const (
		t0 = int64(1_700_000_000_000_000_000)
		t1 = int64(1_700_000_010_000_000_000)
	)
	timeFilter := And(Ge(Time(), Int(t0)), Lt(Time(), Int(t1)), And(Ge(Time(), Int(t0)), Le(Time(), Int(t1))))
	qTime, err := compile(snap, countOf(timeFilter))
	if err != nil {
		t.Fatal(err)
	}
	if qTime.filter.kind != predNum || qTime.filter.lo != t0 || qTime.filter.hi != t1-1 {
		t.Fatalf("_time filter on _rest snapshot = %+v, want single merged predNum", qTime.filter)
	}
}
