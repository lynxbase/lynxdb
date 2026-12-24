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
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildTestLookup(t *testing.T, budget *mem.Budget, numKeys, numCols int, rejectDup bool, maxRows int, rows [][2][]Value) (*LookupTable, error) {
	t.Helper()
	b := NewLookupBuilder(budget, numKeys, numCols, rejectDup, maxRows)
	defer b.Close()
	for _, r := range rows {
		if err := b.AddRow(r[0], r[1]); err != nil {
			return nil, err
		}
	}

	return b.Freeze()
}

func TestLookupTableModesAndSemantics(t *testing.T) {
	t.Parallel()

	t.Run("string_keys_first_wins_and_null_skipped", func(t *testing.T) {
		lt, err := buildTestLookup(t, nil, 1, 2, false, 100, [][2][]Value{
			{{Value{Kind: vec.KindNull}}, {Value{Kind: vec.KindString, Bytes: []byte("ignored")}, Value{Kind: vec.KindInt, Int: 0}}},
			{{Value{Kind: vec.KindString, Bytes: []byte("payment")}}, {Value{Kind: vec.KindString, Bytes: []byte("tier0")}, Value{Kind: vec.KindInt, Int: 1}}},
			{{Value{Kind: vec.KindString, Bytes: []byte("payment")}}, {Value{Kind: vec.KindString, Bytes: []byte("tier9")}, Value{Kind: vec.KindInt, Int: 9}}},
			{{Value{Kind: vec.KindString, Bytes: []byte("auth")}}, {Value{Kind: vec.KindNull}, Value{Kind: vec.KindInt, Int: 2}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer lt.Close()

		if lt.Entries != 2 || lt.KeyKind != vec.KindString || lt.keyMode != lookupKeyString {
			t.Fatalf("entries=%d keyKind=%v mode=%v", lt.Entries, lt.KeyKind, lt.keyMode)
		}
		v, _ := lt.EvalValue(0, []Value{{Kind: vec.KindString, Bytes: []byte("payment")}}, nil)
		if v.Kind != vec.KindString || string(v.Bytes) != "tier0" {
			t.Fatalf("payment tier = %+v, want tier0", v)
		}
		v, _ = lt.EvalValue(0, []Value{{Kind: vec.KindString, Bytes: []byte("auth")}}, nil)
		if !v.IsNull() {
			t.Fatalf("auth tier = %+v, want null", v)
		}
		m, _ := lt.EvalValue(LookupMatchCol, []Value{{Kind: vec.KindString, Bytes: []byte("auth")}}, nil)
		if m.Kind != vec.KindBool || !m.Bool {
			t.Fatalf("auth match = %+v, want true", m)
		}
		miss, _ := lt.EvalValue(LookupMatchCol, []Value{{Kind: vec.KindString, Bytes: []byte("missing")}}, nil)
		if !miss.IsNull() {
			t.Fatalf("missing match = %+v, want null", miss)
		}
	})

	t.Run("int_keys_whole_float_equivalence_and_reject_duplicates", func(t *testing.T) {
		lt, err := buildTestLookup(t, nil, 1, 1, true, 100, [][2][]Value{
			{{Value{Kind: vec.KindInt, Int: 42}}, {Value{Kind: vec.KindString, Bytes: []byte("ans")}}},
			{{Value{Kind: vec.KindFloat, Float: 7.0}}, {Value{Kind: vec.KindString, Bytes: []byte("seven")}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer lt.Close()

		if lt.keyMode != lookupKeyInt {
			t.Fatalf("keyMode = %v, want lookupKeyInt", lt.keyMode)
		}
		v, _ := lt.EvalValue(0, []Value{{Kind: vec.KindFloat, Float: 42.0}}, nil)
		if v.Kind != vec.KindString || string(v.Bytes) != "ans" {
			t.Fatalf("42.0 lookup = %+v, want ans", v)
		}
		v, _ = lt.EvalValue(0, []Value{{Kind: vec.KindInt, Int: 7}}, nil)
		if v.Kind != vec.KindString || string(v.Bytes) != "seven" {
			t.Fatalf("7 lookup = %+v, want seven", v)
		}
		// String "42" must not match int 42.
		v, _ = lt.EvalValue(0, []Value{{Kind: vec.KindString, Bytes: []byte("42")}}, nil)
		if !v.IsNull() {
			t.Fatalf(`"42" matched int 42: %+v`, v)
		}

		// Duplicate int/float key rejected when rejectDuplicates=true.
		_, dupErr := buildTestLookup(t, nil, 1, 1, true, 100, [][2][]Value{
			{{Value{Kind: vec.KindInt, Int: 5}}, {Value{Kind: vec.KindInt, Int: 1}}},
			{{Value{Kind: vec.KindFloat, Float: 5.0}}, {Value{Kind: vec.KindInt, Int: 2}}},
		})
		if !errors.Is(dupErr, ErrLookupDuplicateKey) {
			t.Fatalf("err = %v, want ErrLookupDuplicateKey", dupErr)
		}
	})

	t.Run("multi_key_and_mixed_value_kinds", func(t *testing.T) {
		lt, err := buildTestLookup(t, nil, 2, 1, false, 100, [][2][]Value{
			{{Value{Kind: vec.KindString, Bytes: []byte("pay")}, Value{Kind: vec.KindInt, Int: 1}}, {Value{Kind: vec.KindString, Bytes: []byte("s")}}},
			{{Value{Kind: vec.KindString, Bytes: []byte("pay")}, Value{Kind: vec.KindInt, Int: 2}}, {Value{Kind: vec.KindInt, Int: 99}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer lt.Close()

		v1, _ := lt.EvalValue(0, []Value{{Kind: vec.KindString, Bytes: []byte("pay")}, {Kind: vec.KindInt, Int: 1}}, nil)
		v2, _ := lt.EvalValue(0, []Value{{Kind: vec.KindString, Bytes: []byte("pay")}, {Kind: vec.KindInt, Int: 2}}, nil)
		if v1.Kind != vec.KindString || string(v1.Bytes) != "s" || v2.Kind != vec.KindInt || v2.Int != 99 {
			t.Fatalf("multi-key results = %+v, %+v", v1, v2)
		}
	})

	t.Run("memory_budget_limit_and_zero_leak", func(t *testing.T) {
		budget := mem.NewBudget(64<<10, nil) // 64 KiB cap
		b := NewLookupBuilder(budget, 1, 1, false, 100_000)
		var hitErr error
		for i := 0; i < 10_000; i++ {
			k := Value{Kind: vec.KindString, Bytes: []byte(fmt.Sprintf("service-key-%06d-padding-bytes", i))}
			v := Value{Kind: vec.KindString, Bytes: []byte(fmt.Sprintf("payload-value-%06d-padding-bytes", i))}
			if err := b.AddRow([]Value{k}, []Value{v}); err != nil {
				hitErr = err

				break
			}
		}
		b.Close()
		var le *mem.LimitError
		if !errors.As(hitErr, &le) {
			t.Fatalf("expected *mem.LimitError, got %v", hitErr)
		}
		if used := budget.Used(); used != 0 {
			t.Fatalf("leaked budget bytes after Close: %d", used)
		}
	})
}

func TestOpLookupExecutionAndCountParts(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	pw := part.NewWriter(&buf, part.Options{})
	svcs := []string{"payment", "checkout", "auth", "search", "unmatched"}
	batch := shred.NewBatch(shred.Options{})
	for i := 0; i < 2000; i++ {
		svc := svcs[i%len(svcs)]
		doc := fmt.Sprintf(`{"ServiceName":%q,"SeverityNumber":%d,"Uid":%d}`, svc, i%20, i%5)
		if err := batch.AddJSON([]byte(doc), int64(i+1)*1_000_000); err != nil {
			t.Fatal(err)
		}
	}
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
	snap := tbl.Snapshot()
	defer snap.Release()

	budget := mem.NewBudget(8<<20, nil)
	lt, err := buildTestLookup(t, budget, 1, 2, true, 100, [][2][]Value{
		{{Value{Kind: vec.KindString, Bytes: []byte("payment")}}, {Value{Kind: vec.KindString, Bytes: []byte("tier0")}, Value{Kind: vec.KindInt, Int: 100}}},
		{{Value{Kind: vec.KindString, Bytes: []byte("checkout")}}, {Value{Kind: vec.KindString, Bytes: []byte("tier0")}, Value{Kind: vec.KindInt, Int: 200}}},
		{{Value{Kind: vec.KindString, Bytes: []byte("auth")}}, {Value{Kind: vec.KindString, Bytes: []byte("tier1")}, Value{Kind: vec.KindInt, Int: 300}}},
		{{Value{Kind: vec.KindString, Bytes: []byte("search")}}, {Value{Kind: vec.KindString, Bytes: []byte("tier2")}, Value{Kind: vec.KindInt, Int: 400}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		lt.Close()
		if used := budget.Used(); used != 0 {
			t.Fatalf("leaked budget bytes: %d", used)
		}
	}()

	// 1. Unfiltered count() by OpLookup(ServiceName -> tier) exercises countParts.
	plan := &Aggregate{
		Input: &Scan{},
		Keys:  []Named{{Name: "tier", Expr: Lookup(lt, 0, Col("ServiceName", KindAny))}},
		Aggs:  []Agg{{Name: "cnt", Func: Count}},
	}
	res, err := Run(context.Background(), snap, plan, Options{Budget: budget})
	if err != nil {
		t.Fatal(err)
	}
	if res.Stats.CountedByIndex == 0 {
		t.Fatalf("expected CountedByIndex > 0 on part.Counts fast path, got %+v", res.Stats)
	}
	got := map[string]int64{}
	for r := 0; r < res.Rows; r++ {
		k := res.Value(r, 0)
		name := "<null>"
		if !k.IsNull() {
			name = string(k.Bytes)
		}
		got[name] = res.Value(r, 1).Int
	}
	want := map[string]int64{"tier0": 800, "tier1": 400, "tier2": 400, "<null>": 400}
	for k, w := range want {
		if got[k] != w {
			t.Fatalf("group %q = %d, want %d (all=%v)", k, got[k], w, got)
		}
	}

	// 2. Filtered count() + sum(lookup int col) exercises block evalLookupDictString + Histogram8.
	planFiltered := &Aggregate{
		Input: &Scan{Filter: Ge(Col("SeverityNumber", KindAny), Int(10))},
		Keys:  []Named{{Name: "tier", Expr: Lookup(lt, 0, Col("ServiceName", KindAny))}},
		Aggs: []Agg{
			{Name: "cnt", Func: Count},
			{Name: "score", Func: Sum, Arg: Lookup(lt, 1, Col("ServiceName", KindAny))},
		},
	}
	resF, err := Run(context.Background(), snap, planFiltered, Options{Budget: budget})
	if err != nil {
		t.Fatal(err)
	}
	if resF.Rows != 4 {
		t.Fatalf("filtered rows = %d, want 4", resF.Rows)
	}
	var totalCnt, totalScore int64
	for r := 0; r < resF.Rows; r++ {
		totalCnt += resF.Value(r, 1).Int
		if v := resF.Value(r, 2); !v.IsNull() {
			totalScore += v.Int
		}
	}
	if totalCnt != 1000 {
		t.Fatalf("total filtered count = %d, want 1000", totalCnt)
	}
	// Each of the 4 matched services has 200 matching rows: 200*(100+200+300+400) = 200000.
	if totalScore != 200_000 {
		t.Fatalf("total score = %d, want 200000", totalScore)
	}
}
