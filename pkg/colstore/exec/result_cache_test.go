package exec_test

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func compileExecPlan(t testing.TB, src string, now time.Time) exec.Node {
	t.Helper()
	c, err := query.Compile(src)
	if err != nil {
		t.Fatalf("compile %q: %v", src, err)
	}
	node, err := irplan.Plan(c.Plan, irplan.Options{Now: now})
	if err != nil {
		t.Fatalf("irplan %q: %v", src, err)
	}
	return node
}

func makeLogDocs(n int, start time.Time, step time.Duration) [][]byte {
	rng := rand.New(rand.NewPCG(102, 2027))
	services := []string{"api", "auth", "billing", "search", "ingest", "edge", "cache", "worker"}
	levels := []string{"INFO", "INFO", "INFO", "WARN", "ERROR"}
	docs := make([][]byte, n)
	for i := range n {
		ts := start.Add(time.Duration(i) * step).UnixNano()
		svc := services[i%len(services)]
		lvl := levels[rng.IntN(len(levels))]
		lat := 1 + rng.IntN(500)
		// Mix int and float values across different fields, plus string values.
		score := float64(rng.IntN(1000)) / 10.0
		user := fmt.Sprintf("u%04d", rng.IntN(600))
		docs[i] = fmt.Appendf(nil,
			`{"_time":%d,"service":%q,"level":%q,"latency_ms":%d,"score":%.1f,"user":%q,"code":%d}`,
			ts, svc, lvl, lat, score, user, 200+(i%5)*100)
	}
	return docs
}

func assertResultsEqual(t testing.TB, label string, got, want *exec.Result) {
	t.Helper()
	if got.Rows != want.Rows {
		t.Fatalf("%s: rows = %d, want %d", label, got.Rows, want.Rows)
	}
	if len(got.Columns) != len(want.Columns) {
		t.Fatalf("%s: cols = %d, want %d", label, len(got.Columns), len(want.Columns))
	}
	for c := range got.Columns {
		if got.Columns[c].Name != want.Columns[c].Name {
			t.Fatalf("%s: col[%d] name = %q, want %q", label, c, got.Columns[c].Name, want.Columns[c].Name)
		}
		for r := 0; r < got.Rows; r++ {
			gv := got.Value(r, c)
			wv := want.Value(r, c)
			if gv.Kind != wv.Kind {
				t.Fatalf("%s: col %q row %d kind = %v (%s), want %v (%s)",
					label, got.Columns[c].Name, r, gv.Kind, render(gv), wv.Kind, render(wv))
			}
			switch gv.Kind {
			case vec.KindFloat:
				if math.IsNaN(gv.Float) && math.IsNaN(wv.Float) {
					continue
				}
				diff := math.Abs(gv.Float - wv.Float)
				tol := 1e-9 * max(1.0, math.Abs(wv.Float))
				if diff > tol {
					t.Fatalf("%s: col %q row %d = %v, want %v (diff=%g)",
						label, got.Columns[c].Name, r, gv.Float, wv.Float, diff)
				}
			default:
				if render(gv) != render(wv) {
					t.Fatalf("%s: col %q row %d = %s, want %s",
						label, got.Columns[c].Name, r, render(gv), render(wv))
				}
			}
		}
	}
}

func TestResultReuse_AllEligibleAggregatesAndLayouts(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	docs := makeLogDocs(4000, base, time.Minute)
	now := base.Add(4000 * time.Minute)

	testLayouts := []layout{
		{name: "multi_part", blockRows: 256, parts: 6},
		{name: "single_part_wide", blockRows: 256, parts: 1},
		{name: "part_dictionary", blockRows: 256, parts: 4, shared: true},
	}

	queries := []struct {
		name string
		ppl  string
	}{
		{
			name: "dashboard_p95_and_count_by_span_service",
			ppl:  `source=logs | stats p95(latency_ms) as p95, count() as n by span(_time, 1h) as bucket, service | sort bucket, service`,
		},
		{
			name: "exact_monoids_count_sum_avg_min_max_strings",
			ppl:  `source=logs | stats count() as n, count(latency_ms) as nc, sum(latency_ms) as s, avg(latency_ms) as a, sum(score) as sf, avg(score) as af, min(latency_ms) as lo, max(latency_ms) as hi, min(level) as minl, max(level) as maxl by service | sort service`,
		},
		{
			name: "spread_var_stdev_pop",
			ppl:  `source=logs | stats var_samp(latency_ms) as vs, stddev_samp(latency_ms) as ss, var_pop(score) as vp, stddev_pop(score) as sp by service | sort service`,
		},
		{
			name: "approx_distinct_and_multi_percentiles",
			ppl:  `source=logs | stats distinct_count_approx(user) as users, p50(latency_ms) as p50, p95(latency_ms) as p95, p99(latency_ms) as p99 by service | sort service`,
		},
		{
			name: "ungrouped_aggregates",
			ppl:  `source=logs | stats count() as n, sum(latency_ms) as s, avg(score) as a, p95(latency_ms) as p95, distinct_count_approx(user) as u`,
		},
		{
			name: "filtered_with_having_eval_sort_head",
			ppl:  `source=logs level=ERROR | stats count() as n, avg(latency_ms) as a, p95(latency_ms) as p95 by service | where n > 5 | eval ratio = a / n | sort - p95, service | head 4`,
		},
		{
			name: "timechart_with_limit_and_other",
			ppl:  `source=logs | timechart span=6h limit=3 useother=true count() as n by service`,
		},
		{
			name: "empty_match_filter",
			ppl:  `source=logs level=NONEXISTENT | stats count() as n, sum(latency_ms) as s by service`,
		},
	}

	for _, l := range testLayouts {
		t.Run(l.name, func(t *testing.T) {
			t.Parallel()
			tbl := buildTable(t, docs, "_time", l)
			snap := tbl.Snapshot()
			defer snap.Release()

			totalBlocks := int64(0)
			for _, h := range snap.Parts() {
				totalBlocks += int64(h.NumBlocks())
			}

			cache := exec.NewResultCache(16<<20, nil)
			for _, q := range queries {
				t.Run(q.name, func(t *testing.T) {
					plan := compileExecPlan(t, q.ppl, now)

					ref, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4})
					if err != nil {
						t.Fatalf("ref run: %v", err)
					}

					cold, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4, ResultCache: cache})
					if err != nil {
						t.Fatalf("cold run: %v", err)
					}
					assertResultsEqual(t, "cold vs ref", cold, ref)
					if cold.Stats.ReusedBlocks != 0 {
						t.Fatalf("cold ReusedBlocks = %d, want 0", cold.Stats.ReusedBlocks)
					}

					warm, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4, ResultCache: cache})
					if err != nil {
						t.Fatalf("warm run: %v", err)
					}
					assertResultsEqual(t, "warm vs ref", warm, ref)
					if warm.Stats.ReusedBlocks != totalBlocks {
						t.Fatalf("warm ReusedBlocks = %d, want %d (blocks=%d)", warm.Stats.ReusedBlocks, totalBlocks, warm.Stats.Blocks)
					}
					if warm.Stats.Blocks != 0 {
						t.Fatalf("warm Blocks = %d, want 0", warm.Stats.Blocks)
					}
					if warm.Stats.RowsMatched != ref.Stats.RowsMatched {
						t.Fatalf("warm RowsMatched = %d, want %d", warm.Stats.RowsMatched, ref.Stats.RowsMatched)
					}
				})
			}
		})
	}
}

func TestResultReuse_SlidingWindowReusesInteriorBlocks(t *testing.T) {
	t.Parallel()
	// 14 blocks of 256 rows = 3584 events spanning 3 days (one part AND 3 parts).
	const blockRows = 256
	const totalRows = 14 * blockRows
	start := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	step := (72 * time.Hour) / totalRows
	docs := makeLogDocs(totalRows, start, step)
	end := start.Add(time.Duration(totalRows) * step)

	for _, parts := range []int{1, 3} {
		t.Run(fmt.Sprintf("parts=%d", parts), func(t *testing.T) {
			t.Parallel()
			tbl := buildTable(t, docs, "_time", layout{name: "sliding", blockRows: blockRows, parts: parts})
			snap := tbl.Snapshot()
			defer snap.Release()
			var totalBlocks int64
			for _, h := range snap.Parts() {
				totalBlocks += int64(h.NumBlocks())
			}

			cache := exec.NewResultCache(16<<20, nil)
			// Window starts midway through block 0 and ends at/after last event:
			// block 0 is cut by minT, remaining interior blocks are strictly uncut.
			now1 := end.Add(30 * time.Second)
			qStr := `source=logs | where _time >= now() - interval 71 hour - interval 45 minute | stats p95(latency_ms) as p95, count() as n by span(_time, 1h) as bucket, service | sort bucket, service`

			plan1 := compileExecPlan(t, qStr, now1)
			ref1, err := exec.Run(context.Background(), snap, plan1, exec.Options{Workers: 4})
			if err != nil {
				t.Fatalf("ref1: %v", err)
			}
			cold, err := exec.Run(context.Background(), snap, plan1, exec.Options{Workers: 4, ResultCache: cache})
			if err != nil {
				t.Fatalf("cold: %v", err)
			}
			assertResultsEqual(t, "cold", cold, ref1)

			// Slide window forward by 30s (still cutting block 0, leaving interior blocks intact).
			now2 := now1.Add(30 * time.Second)
			plan2 := compileExecPlan(t, qStr, now2)
			ref2, err := exec.Run(context.Background(), snap, plan2, exec.Options{Workers: 4})
			if err != nil {
				t.Fatalf("ref2: %v", err)
			}
			warm, err := exec.Run(context.Background(), snap, plan2, exec.Options{Workers: 4, ResultCache: cache})
			if err != nil {
				t.Fatalf("warm: %v", err)
			}
			assertResultsEqual(t, "warm sliding", warm, ref2)
			if warm.Stats.ReusedBlocks != totalBlocks-1 {
				t.Fatalf("warm ReusedBlocks = %d, want %d (blocks=%d, skipped_by_time=%d)",
					warm.Stats.ReusedBlocks, totalBlocks-1, warm.Stats.Blocks, warm.Stats.SkippedByTime)
			}
			if warm.Stats.Blocks != 1 {
				t.Fatalf("warm Blocks = %d, want 1", warm.Stats.Blocks)
			}

			// Slide window forward by 10h so oldest blocks are skipped by time and
			// remaining interior blocks are still reused.
			now3 := now1.Add(10 * time.Hour)
			plan3 := compileExecPlan(t, qStr, now3)
			ref3, err := exec.Run(context.Background(), snap, plan3, exec.Options{Workers: 4})
			if err != nil {
				t.Fatalf("ref3: %v", err)
			}
			warm3, err := exec.Run(context.Background(), snap, plan3, exec.Options{Workers: 4, ResultCache: cache})
			if err != nil {
				t.Fatalf("warm3: %v", err)
			}
			assertResultsEqual(t, "warm3 sliding", warm3, ref3)
			if warm3.Stats.ReusedBlocks == 0 || warm3.Stats.Blocks > 1 {
				t.Fatalf("warm3: ReusedBlocks=%d Blocks=%d, want >0 reused and <=1 scanned",
					warm3.Stats.ReusedBlocks, warm3.Stats.Blocks)
			}
		})
	}
}

func TestResultReuse_LargeCutPartUsesAlignedChunks(t *testing.T) {
	t.Parallel()
	// 80 blocks (> 64 threshold) in 1 part => aligned 16-block chunks.
	const blockRows = 64
	const numBlocks = 80
	start := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	docs := makeLogDocs(numBlocks*blockRows, start, time.Second)
	tbl := buildTable(t, docs, "_time", layout{name: "big1part", blockRows: blockRows, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()

	cache := exec.NewResultCache(16<<20, nil)
	// Cut inside block 2 (chunk [0,16) is cut; chunks [16,32), [32,48), [48,64), [64,80) = 64 blocks uncut).
	t1 := start.Add(150 * time.Second)
	t2 := start.Add(180 * time.Second)
	mkPlan := func(lo time.Time) exec.Node {
		return &exec.Sort{
			Input: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.Ge(exec.Time(), exec.Int(lo.UnixNano()))},
				Keys:  []exec.Named{{Name: "service", Expr: exec.Col("service", exec.KindAny)}},
				Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}, {Name: "p95", Func: exec.Percentile, Arg: exec.Col("latency_ms", exec.KindAny), P: 95}},
			},
			By: []exec.Order{{Column: "service"}},
		}
	}

	p1 := mkPlan(t1)
	if _, err := exec.Run(context.Background(), snap, p1, exec.Options{Workers: 4, ResultCache: cache}); err != nil {
		t.Fatalf("cold: %v", err)
	}
	p2 := mkPlan(t2)
	ref, err := exec.Run(context.Background(), snap, p2, exec.Options{Workers: 4})
	if err != nil {
		t.Fatalf("ref: %v", err)
	}
	warm, err := exec.Run(context.Background(), snap, p2, exec.Options{Workers: 4, ResultCache: cache})
	if err != nil {
		t.Fatalf("warm: %v", err)
	}
	assertResultsEqual(t, "aligned chunk reuse", warm, ref)
	if warm.Stats.ReusedBlocks != 64 {
		t.Fatalf("ReusedBlocks = %d, want 64", warm.Stats.ReusedBlocks)
	}
}

func TestResultReuse_ExcludesUnsafeAndBypassedQueries(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	docs := makeLogDocs(1024, base, time.Second)
	tbl := buildTable(t, docs, "_time", layout{name: "p4", blockRows: 128, parts: 4})
	snap := tbl.Snapshot()
	defer snap.Release()
	now := base.Add(time.Hour)

	cache := exec.NewResultCache(16<<20, nil)

	excluded := []struct {
		name string
		ppl  string
	}{
		{"exact_distinct_count", `source=logs | stats distinct_count(user) as dc by service | sort service`},
		{"earliest_pick", `source=logs | stats earliest(level) as e by service | sort service`},
		{"latest_pick", `source=logs | stats latest(level) as l by service | sort service`},
		{"event_search", `source=logs level=ERROR | fields _time, service | head 10`},
	}

	for _, tc := range excluded {
		t.Run(tc.name, func(t *testing.T) {
			plan := compileExecPlan(t, tc.ppl, now)
			for range 2 {
				res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2, ResultCache: cache})
				if err != nil {
					t.Fatalf("run: %v", err)
				}
				if res.Stats.ReusedBlocks != 0 {
					t.Fatalf("%s unexpectedly reused %d blocks", tc.name, res.Stats.ReusedBlocks)
				}
			}
		})
	}
	if got := cache.Stats().Entries; got != 0 {
		t.Fatalf("excluded queries populated %d cache entries", got)
	}

	// NoResultReuse bypasses both read and write.
	plan := compileExecPlan(t, `source=logs | stats count() as n by service | sort service`, now)
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2, ResultCache: cache, NoResultReuse: true})
	if err != nil {
		t.Fatalf("NoResultReuse run: %v", err)
	}
	if res.Stats.ReusedBlocks != 0 || cache.Stats().Entries != 0 {
		t.Fatalf("NoResultReuse touched cache: reused=%d entries=%d", res.Stats.ReusedBlocks, cache.Stats().Entries)
	}
}

func TestResultReuse_ScopeAndHiddenIsolation(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	docs := makeLogDocs(1024, base, time.Second)
	tbl := buildTable(t, docs, "_time", layout{name: "p4", blockRows: 256, parts: 4})
	snap := tbl.Snapshot()
	defer snap.Release()

	cache := exec.NewResultCache(16<<20, nil)
	plan := compileExecPlan(t, `source=logs | stats sum(latency_ms) as s, count() as n by service | sort service`, base.Add(time.Hour))

	scopeA := [32]byte{1}
	scopeB := [32]byte{2}
	r1, err := exec.Run(context.Background(), snap, plan, exec.Options{ResultCache: cache, ResultScope: scopeA})
	if err != nil {
		t.Fatalf("scopeA cold: %v", err)
	}
	if r1.Stats.ReusedBlocks != 0 {
		t.Fatalf("scopeA cold ReusedBlocks=%d", r1.Stats.ReusedBlocks)
	}
	r2, err := exec.Run(context.Background(), snap, plan, exec.Options{ResultCache: cache, ResultScope: scopeB})
	if err != nil {
		t.Fatalf("scopeB cold: %v", err)
	}
	if r2.Stats.ReusedBlocks != 0 {
		t.Fatalf("scopeB must not reuse scopeA entries, got ReusedBlocks=%d", r2.Stats.ReusedBlocks)
	}
	r3, err := exec.Run(context.Background(), snap, plan, exec.Options{ResultCache: cache, ResultScope: scopeA})
	if err != nil {
		t.Fatalf("scopeA warm: %v", err)
	}
	if r3.Stats.ReusedBlocks == 0 {
		t.Fatal("scopeA warm expected cache hit")
	}

	// Hidden fields must also isolate cache keys.
	planHidden := &exec.Aggregate{
		Input: &exec.Scan{Hidden: ir.HiddenFields{"level"}},
		Keys:  []exec.Named{{Name: "service", Expr: exec.Col("service", exec.KindAny)}},
		Aggs:  []exec.Agg{{Name: "s", Func: exec.Sum, Arg: exec.Col("latency_ms", exec.KindAny)}, {Name: "n", Func: exec.Count}},
	}
	rh, err := exec.Run(context.Background(), snap, planHidden, exec.Options{ResultCache: cache, ResultScope: scopeA})
	if err != nil {
		t.Fatalf("hidden cold: %v", err)
	}
	if rh.Stats.ReusedBlocks != 0 {
		t.Fatalf("hidden plan must not reuse non-hidden entry, got ReusedBlocks=%d", rh.Stats.ReusedBlocks)
	}
}

func TestResultReuse_HighCardinalityBypassesCacheLosslessly(t *testing.T) {
	t.Parallel()
	// 20,000 unique group keys in 1 part (> resultCacheMaxEntryGroups = 16,384).
	base := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	docs := make([][]byte, 20000)
	for i := range docs {
		docs[i] = fmt.Appendf(nil, `{"_time":%d,"req_id":"req-%06d","v":%d}`, base.Add(time.Duration(i)*time.Millisecond).UnixNano(), i, i%100)
	}
	tbl := buildTable(t, docs, "_time", layout{name: "highcard", blockRows: 2048, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()

	cache := exec.NewResultCache(16<<20, nil)
	plan := compileExecPlan(t, `source=logs | stats count() as n, sum(v) as s by req_id | sort req_id`, base.Add(time.Hour))

	ref, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4})
	if err != nil {
		t.Fatalf("ref: %v", err)
	}
	got, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4, ResultCache: cache})
	if err != nil {
		t.Fatalf("cached run: %v", err)
	}
	assertResultsEqual(t, "high-cardinality lossless", got, ref)
	if got.Rows != 20000 {
		t.Fatalf("rows = %d, want 20000", got.Rows)
	}
	if cache.Stats().Entries != 0 || cache.Bytes() != 0 {
		t.Fatalf("high-cardinality query polluted cache: %+v", cache.Stats())
	}
}

func TestResultReuse_SharedStateAcrossCompatibleQueries(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	docs := makeLogDocs(2048, base, time.Second)
	tbl := buildTable(t, docs, "_time", layout{name: "p4", blockRows: 256, parts: 4})
	snap := tbl.Snapshot()
	defer snap.Release()
	now := base.Add(time.Hour)

	cache := exec.NewResultCache(16<<20, nil)
	// p50 and p95 share identical DDSketch partial state.
	p50 := compileExecPlan(t, `source=logs | stats p50(latency_ms) as p by service | sort service`, now)
	p95 := compileExecPlan(t, `source=logs | stats p95(latency_ms) as p by service | sort service`, now)
	if _, err := exec.Run(context.Background(), snap, p50, exec.Options{ResultCache: cache}); err != nil {
		t.Fatalf("p50: %v", err)
	}
	ref95, err := exec.Run(context.Background(), snap, p95, exec.Options{})
	if err != nil {
		t.Fatalf("ref95: %v", err)
	}
	got95, err := exec.Run(context.Background(), snap, p95, exec.Options{ResultCache: cache})
	if err != nil {
		t.Fatalf("got95: %v", err)
	}
	assertResultsEqual(t, "p95 reusing p50 sketch", got95, ref95)
	if got95.Stats.ReusedBlocks == 0 || got95.Stats.Blocks != 0 {
		t.Fatalf("p95 did not reuse p50 DDSketch: reused=%d blocks=%d", got95.Stats.ReusedBlocks, got95.Stats.Blocks)
	}

	// Conjunct order invariance: (service="api" AND level="ERROR") == (level="ERROR" AND service="api").
	qA := compileExecPlan(t, `source=logs service=api level=ERROR | stats count() as n by code | sort code`, now)
	qB := compileExecPlan(t, `source=logs level=ERROR service=api | stats count() as n by code | sort code`, now)
	if _, err := exec.Run(context.Background(), snap, qA, exec.Options{ResultCache: cache}); err != nil {
		t.Fatalf("qA: %v", err)
	}
	gotB, err := exec.Run(context.Background(), snap, qB, exec.Options{ResultCache: cache})
	if err != nil {
		t.Fatalf("qB: %v", err)
	}
	if gotB.Stats.ReusedBlocks == 0 || gotB.Stats.Blocks != 0 {
		t.Fatalf("reordered filter conjuncts missed cache: reused=%d blocks=%d", gotB.Stats.ReusedBlocks, gotB.Stats.Blocks)
	}
}

func TestResultCache_BoundsEvictionRootPoolAndInvalidate(t *testing.T) {
	t.Parallel()
	// 100 MiB RootPool => Cache=20 MiB (floor 5 MiB), Query=45 MiB (elastic 60 MiB).
	root := mem.NewRootPool(100 << 20)
	cache := exec.NewResultCache(8<<20, root.Cache)
	root.Cache.SetEvictor(cache)

	base := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	docs := makeLogDocs(4096, base, time.Second)
	tbl := buildTable(t, docs, "_time", layout{name: "p8", blockRows: 256, parts: 8})
	snap := tbl.Snapshot()
	defer snap.Release()
	now := base.Add(2 * time.Hour)

	// Populate cache with several distinct queries.
	for i := range 5 {
		ppl := fmt.Sprintf(`source=logs code!=%d | stats p95(latency_ms) as p95, distinct_count_approx(user) as u by service, level | sort service, level`, 900+i)
		plan := compileExecPlan(t, ppl, now)
		if _, err := exec.Run(context.Background(), snap, plan, exec.Options{ResultCache: cache}); err != nil {
			t.Fatalf("populate %d: %v", i, err)
		}
	}
	if cache.Bytes() == 0 || root.Cache.Used() != cache.Bytes() {
		t.Fatalf("pool accounting mismatch: cache=%d root.Cache.Used=%d", cache.Bytes(), root.Cache.Used())
	}

	// Invalidate one part and verify its entries disappear immediately.
	partID := snap.Parts()[0].CacheID()
	before := cache.Bytes()
	cache.InvalidatePart(partID)
	if cache.Bytes() >= before {
		t.Fatalf("InvalidatePart did not reduce bytes: before=%d after=%d", before, cache.Bytes())
	}
	if root.Cache.Used() != cache.Bytes() {
		t.Fatalf("after invalidate: cache=%d root.Cache.Used=%d", cache.Bytes(), root.Cache.Used())
	}

	// Query pool elastic borrowing triggers EvictBytes on ResultCache.
	// Fill root.Cache up to Limit so Query's elastic borrow must reclaim bytes
	// from ResultCache (keeping un-evictable filler below Cache.Limit - cacheBytes).
	cachedBefore := cache.Bytes()
	filler := root.Cache.Limit() - cachedBefore
	if filler > 0 {
		if err := root.Cache.Reserve(filler); err != nil {
			t.Fatalf("fill cache pool: %v", err)
		}
		defer root.Cache.Release(filler)
	}
	borrow := root.Query.Limit() + max(cachedBefore/2, 1)
	if err := root.Query.Reserve(borrow); err != nil {
		t.Fatalf("elastic query reserve: %v", err)
	}
	root.Query.Release(borrow)
	if cache.Stats().Evictions == 0 {
		t.Fatalf("expected elastic query borrowing to evict ResultCache entries, stats=%+v", cache.Stats())
	}

	// Setting MaxBytes(0) disables reuse and releases all charged bytes.
	cache.SetMaxBytes(0)
	if cache.Enabled() || cache.Bytes() != 0 || cache.Stats().Entries != 0 {
		t.Fatalf("SetMaxBytes(0) did not clear cache: %+v", cache.Stats())
	}
}

func TestResultCache_ConcurrentStress(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	docs := makeLogDocs(2048, base, time.Second)
	tbl := buildTable(t, docs, "_time", layout{name: "p8", blockRows: 128, parts: 8})
	snap := tbl.Snapshot()
	defer snap.Release()
	now := base.Add(time.Hour)

	root := mem.NewRootPool(64 << 20)
	cache := exec.NewResultCache(256<<10, root.Cache)
	root.Cache.SetEvictor(cache)

	plans := []exec.Node{
		compileExecPlan(t, `source=logs | stats p95(latency_ms) as p95, count() as n by span(_time, 5m) as bucket, service | sort bucket, service`, now),
		compileExecPlan(t, `source=logs level=ERROR | stats avg(score) as a, distinct_count_approx(user) as u by service | sort service`, now),
		compileExecPlan(t, `source=logs | stats sum(latency_ms) as s, min(latency_ms) as lo, max(latency_ms) as hi by level | sort level`, now),
	}
	refs := make([]*exec.Result, len(plans))
	for i, p := range plans {
		r, err := exec.Run(context.Background(), snap, p, exec.Options{Workers: 2})
		if err != nil {
			t.Fatalf("ref %d: %v", i, err)
		}
		refs[i] = r
	}

	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for g := range 12 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := range 15 {
				idx := (id + iter) % len(plans)
				res, err := exec.Run(context.Background(), snap, plans[idx], exec.Options{Workers: 2, ResultCache: cache})
				if err != nil {
					errs <- err
					return
				}
				if res.Rows != refs[idx].Rows {
					errs <- fmt.Errorf("plan %d rows=%d want=%d", idx, res.Rows, refs[idx].Rows)
					return
				}
				if iter%5 == 0 {
					cache.InvalidatePart(snap.Parts()[(id+iter)%len(snap.Parts())].CacheID())
				}
				if iter%7 == 0 {
					cache.EvictBytes(32 << 10)
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if cache.Bytes() < 0 || cache.Bytes() > cache.MaxBytes() {
		t.Fatalf("cache bytes out of bounds: bytes=%d max=%d", cache.Bytes(), cache.MaxBytes())
	}
	cache.Clear()
	if root.Cache.Used() != 0 {
		t.Fatalf("root.Cache.Used = %d after Clear, want 0", root.Cache.Used())
	}
}
