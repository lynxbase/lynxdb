package exec_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/spill"
)

func buildHighCardDocs(n, distinctKeys, distinctSpans int, zipfSkew bool) [][]byte {
	rng := rand.New(rand.NewPCG(107, 42))
	pad := strings.Repeat("a", 64)
	docs := make([][]byte, n)
	for i := range n {
		kIdx := i % distinctKeys
		if zipfSkew && rng.IntN(100) < 80 {
			kIdx = 0 // 80% of rows share key 0
		} else if zipfSkew {
			kIdx = 1 + rng.IntN(max(1, distinctKeys-1))
		}
		spanIdx := rng.IntN(distinctSpans)
		dur := float64(10 + rng.IntN(5000)) + float64(rng.IntN(100))/100.0
		svc := fmt.Sprintf("svc-%02d", i%8)
		docs[i] = fmt.Appendf(nil,
			`{"ts":%d,"trace_id":"%016x-%s","service":"%s","span_id":"span-%08d","duration":%.2f,"msg":"msg-%04d"}`,
			1700000000000000000+int64(i)*1000, kIdx, pad, svc, spanIdx, dur, i%256,
		)
	}
	return docs
}

func assertSpillResultsEqual(t *testing.T, label string, want, got *exec.Result, ordered bool) {
	t.Helper()
	if want.Rows != got.Rows {
		t.Fatalf("%s: row count got=%d want=%d", label, got.Rows, want.Rows)
	}
	if len(want.Columns) != len(got.Columns) {
		t.Fatalf("%s: column count got=%d want=%d", label, len(got.Columns), len(want.Columns))
	}
	wantRows := formatRows(want)
	gotRows := formatRows(got)
	if !ordered {
		sortStrings(wantRows)
		sortStrings(gotRows)
	}
	for i := range wantRows {
		if wantRows[i] != gotRows[i] {
			t.Fatalf("%s: mismatch at row %d:\n  want: %s\n  got:  %s", label, i, wantRows[i], gotRows[i])
		}
	}
}

func formatRows(r *exec.Result) []string {
	out := make([]string, r.Rows)
	var row []exec.Value
	for i := range r.Rows {
		row = r.Row(i, row[:0])
		var sb strings.Builder
		for c, v := range row {
			if c > 0 {
				sb.WriteByte('|')
			}
			fmt.Fprintf(&sb, "%d:%d:%.6f:%v:%q", v.Kind, v.Int, v.Float, v.Bool, string(v.Bytes))
		}
		out[i] = sb.String()
	}
	return out
}

func sortStrings(a []string) {
	// Insertion/quicksort via standard slice sort.
	for i := 1; i < len(a); i++ {
		for j := i; j > 0 && a[j] < a[j-1]; j-- {
			a[j], a[j-1] = a[j-1], a[j]
		}
	}
}

func newTightSpillBudget(softLimit, hardLimit int64) (*mem.BytePool, *mem.Budget, context.Context, context.CancelFunc) {
	pool := mem.NewBytePool("query", hardLimit)
	pool.SetFixedLimit(hardLimit)
	// SoftRatioPercent sets pool.SoftLimit(), while Budget.SoftLimit() is
	// min(0.70*limit, 0.75*pool.Limit()/active). Use pool.SetSoftRatioPercent
	// and a query limit whose 70% equals softLimit.
	queryLimit := hardLimit
	if softLimit > 0 {
		// Budget.softCap = 70% of budget.limit; pool soft triggers at 80% of pool.Limit().
		// Size queryLimit so softCap ~ softLimit while hard limit allows spill buffers.
		queryLimit = max(hardLimit, (softLimit*10)/7)
	}
	ctx, cancel := context.WithCancel(context.Background())
	budget := mem.NewBudgetWithPool(queryLimit, pool, cancel)
	ctx = mem.WithBudget(ctx, budget)
	return pool, budget, ctx, cancel
}

func TestForcedSpillDifferentialParity_AggDistinctDDSketchAndSort(t *testing.T) {
	// 18,000 rows with 9,000 distinct 81-byte trace_id keys (~1.5 MiB raw keys)
	// plus 12,000 distinct span_ids; under a tight budget this forces disk spill
	// on group aggregation, DDSketch percentiles, exact distinct_count (including
	// key-embedded fallback when sharedGroups > SoftLimit/4), and unbounded sort.
	docs := buildHighCardDocs(18000, 9000, 12000, false)
	tbl := buildTable(t, docs, "ts", layout{name: "multi", blockRows: 512, parts: 4})
	snap := tbl.Snapshot()
	defer snap.Release()

	plans := []struct {
		name    string
		plan    exec.Node
		ordered bool
	}{
		{
			name: "group_by_agg_and_ddsketch",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  keys("trace_id"),
				Aggs: []exec.Agg{
					{Name: "cnt", Func: exec.Count},
					{Name: "sum_dur", Func: exec.Sum, Arg: anyOf("duration")},
					{Name: "p99_dur", Func: exec.Percentile, P: 99, Arg: anyOf("duration")},
					{Name: "min_msg", Func: exec.Min, Arg: str("msg")},
					{Name: "max_msg", Func: exec.Max, Arg: str("msg")},
				},
			},
		},
		{
			name: "distinct_count_by_service",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  keys("service"),
				Aggs: []exec.Agg{
					{Name: "cnt", Func: exec.Count},
					{Name: "dc_span", Func: exec.CountDistinct, Arg: str("span_id")},
				},
			},
		},
		{
			name: "high_card_key_embedded_distinct_shared_only",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  keys("trace_id"),
				Aggs: []exec.Agg{
					{Name: "dc_span", Func: exec.CountDistinct, Arg: str("span_id")},
				},
			},
		},
		{
			name: "high_card_key_embedded_distinct_with_aggs",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  keys("trace_id"),
				Aggs: []exec.Agg{
					{Name: "cnt", Func: exec.Count},
					{Name: "sum_dur", Func: exec.Sum, Arg: anyOf("duration")},
					{Name: "dc_span", Func: exec.CountDistinct, Arg: str("span_id")},
				},
			},
		},
		{
			name: "unbounded_sorted_sink",
			plan: &exec.Sort{
				Input: &exec.Project{
					Input: &exec.Scan{},
					Exprs: []exec.Named{
						{Name: "ts", Expr: exec.Time()},
						{Name: "duration", Expr: anyOf("duration")},
						{Name: "trace_id", Expr: str("trace_id")},
					},
				},
				By: []exec.Order{
					{Column: "duration", Desc: true, NullsFirst: false},
					{Column: "ts", Desc: false, NullsFirst: true},
				},
			},
			ordered: true,
		},
	}

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			// 1. Unlimited RAM baseline (zero spill).
			want, err := exec.Run(context.Background(), snap, tc.plan, exec.Options{Workers: 4})
			if err != nil {
				t.Fatalf("baseline Run: %v", err)
			}
			if want.Stats.SpilledBytes != 0 {
				t.Fatalf("baseline spilled %d bytes unexpectedly", want.Stats.SpilledBytes)
			}

			// 2. Constrained RAM with LocalStore (forced spill).
			store := spill.NewLocalStore(spill.DefaultConfig(t.TempDir()))
			defer store.Close()

			// 2 MiB SoftLimit + 8 MiB HardLimit via RootPool elastic Query pool
			// (Query base = 3 MiB -> SoftLimit = 2.25 MiB, elastic headroom = 8 MiB).
			// For low-group distinct_count_by_service (~380 KiB dlogs), tighten
			// Query base to 512 KiB so distinct dlogs deterministically spill.
			root := mem.NewRootPool(16 << 20)
			if tc.name == "distinct_count_by_service" {
				root.Query.SetLimit(512 << 10)
			} else {
				root.Query.SetLimit(3 << 20)
			}
			root.Cache.SetLimit(8 << 20)
			root.Cache.SetFloor(0)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			budget := mem.NewBudgetWithPool(8<<20, root.Query, cancel)
			defer budget.Close()

			ctx = mem.WithBudget(ctx, budget)
			ctx = spill.WithStore(ctx, store)

			got, err := exec.Run(ctx, snap, tc.plan, exec.Options{
				Workers: 4,
				Budget:  budget,
				Spill:   store,
			})
			if err != nil {
				t.Fatalf("spilled Run: %v", err)
			}
			if got.Stats.SpilledBytes == 0 && budget.SpilledBytes() == 0 {
				t.Fatalf("%s: expected forced spill > 0 bytes, got 0", tc.name)
			}
			assertSpillResultsEqual(t, tc.name, want, got, tc.ordered)

			if used, _ := store.Usage(); used != 0 {
				t.Fatalf("%s: leaked %d spill disk bytes after Run", tc.name, used)
			}
			if budget.Used() != 0 {
				t.Fatalf("%s: leaked %d budget bytes after Run", tc.name, budget.Used())
			}
			if root.Query.Used() != 0 {
				t.Fatalf("%s: leaked %d pool bytes after Run", tc.name, root.Query.Used())
			}
		})
	}
}

func TestForcedSpillZipfianSkewParity(t *testing.T) {
	// 80% of rows share a single key, 20% spread across 6,000 distinct keys.
	docs := buildHighCardDocs(20000, 6000, 8000, true)
	tbl := buildTable(t, docs, "ts", layout{name: "skew", blockRows: 512, parts: 4})
	snap := tbl.Snapshot()
	defer snap.Release()

	plan := &exec.Aggregate{
		Input: &exec.Scan{},
		Keys:  keys("trace_id"),
		Aggs: []exec.Agg{
			{Name: "cnt", Func: exec.Count},
			{Name: "sum_dur", Func: exec.Sum, Arg: anyOf("duration")},
			{Name: "p95_dur", Func: exec.Percentile, P: 95, Arg: anyOf("duration")},
			{Name: "dc_span", Func: exec.CountDistinct, Arg: str("span_id")},
		},
	}

	want, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4})
	if err != nil {
		t.Fatalf("baseline Run: %v", err)
	}

	store := spill.NewLocalStore(spill.DefaultConfig(t.TempDir()))
	defer store.Close()

	root := mem.NewRootPool(16 << 20)
	root.Query.SetLimit(3 << 20)
	root.Cache.SetLimit(5 << 20)
	root.Cache.SetFloor(0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	budget := mem.NewBudgetWithPool(8<<20, root.Query, cancel)
	defer budget.Close()

	got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Budget: budget, Spill: store})
	if err != nil {
		t.Fatalf("skew spilled Run: %v", err)
	}
	assertSpillResultsEqual(t, "zipfian_skew", want, got, false)
	if used, _ := store.Usage(); used != 0 {
		t.Fatalf("leaked spill bytes: %d", used)
	}
	if root.Query.Used() != 0 {
		t.Fatalf("leaked pool bytes: %d", root.Query.Used())
	}
}

func TestSpillFaultInjection_DiskFullCleanCleanup(t *testing.T) {
	docs := buildHighCardDocs(16000, 8000, 4000, false)
	tbl := buildTable(t, docs, "ts", layout{name: "full", blockRows: 512, parts: 4})
	snap := tbl.Snapshot()
	defer snap.Release()

	plan := &exec.Aggregate{
		Input: &exec.Scan{},
		Keys:  keys("trace_id"),
		Aggs: []exec.Agg{
			{Name: "cnt", Func: exec.Count},
			{Name: "sum_dur", Func: exec.Sum, Arg: anyOf("duration")},
		},
	}

	// Tiny 32 KiB spill disk quota triggers ErrSpillDiskFull mid-spill.
	cfg := spill.DefaultConfig(t.TempDir())
	cfg.MaxBytes = 32 << 10
	store := spill.NewLocalStore(cfg)
	defer store.Close()

	root := mem.NewRootPool(16 << 20)
	root.Query.SetLimit(2 << 20)
	root.Cache.SetLimit(6 << 20)
	root.Cache.SetFloor(0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	budget := mem.NewBudgetWithPool(8<<20, root.Query, cancel)
	defer budget.Close()

	_, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 2, Budget: budget, Spill: store})
	if !errors.Is(err, spill.ErrSpillDiskFull) {
		t.Fatalf("expected ErrSpillDiskFull, got %v", err)
	}
	if used, _ := store.Usage(); used != 0 {
		t.Fatalf("leaked %d spill bytes after ErrSpillDiskFull", used)
	}
	if budget.Used() != 0 || root.Query.Used() != 0 {
		t.Fatalf("leaked memory after ErrSpillDiskFull: budget=%d pool=%d", budget.Used(), root.Query.Used())
	}
}

func TestSpillFaultInjection_50ConcurrentCancellationsZeroLeak(t *testing.T) {
	docs := buildHighCardDocs(12000, 6000, 4000, false)
	tbl := buildTable(t, docs, "ts", layout{name: "cancel", blockRows: 256, parts: 4})
	snap := tbl.Snapshot()
	defer snap.Release()

	plan := &exec.Aggregate{
		Input: &exec.Scan{},
		Keys:  keys("trace_id"),
		Aggs: []exec.Agg{
			{Name: "cnt", Func: exec.Count},
			{Name: "dc_span", Func: exec.CountDistinct, Arg: str("span_id")},
			{Name: "p99", Func: exec.Percentile, P: 99, Arg: anyOf("duration")},
		},
	}

	store := spill.NewLocalStore(spill.DefaultConfig(t.TempDir()))
	defer store.Close()
	pool := mem.NewBytePool("query", 32<<20)
	pool.SetFixedLimit(32 << 20)

	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			delay := time.Duration(1+(idx*7)%50) * time.Millisecond
			ctx, cancel := context.WithTimeout(context.Background(), delay)
			defer cancel()
			budget := mem.NewBudgetWithPool(3<<20, pool, cancel)
			defer budget.Close()
			_, _ = exec.Run(ctx, snap, plan, exec.Options{
				Workers: 2,
				Budget:  budget,
				Spill:   store,
			})
		}(i)
	}
	wg.Wait()

	if used, _ := store.Usage(); used != 0 {
		t.Fatalf("SpillStore.Usage() = %d after 50 cancellations, want 0", used)
	}
	if pool.Used() != 0 {
		t.Fatalf("QueryPool.Used() = %d after 50 cancellations, want 0", pool.Used())
	}
}
