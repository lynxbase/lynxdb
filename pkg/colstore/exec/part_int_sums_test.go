package exec_test

import (
	"context"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildPartIntSumsStore(t testing.TB, partsCount, blocksPerPart, blockRows int) (*colstore.Store, int64, int64, int64, int64) {
	t.Helper()
	s, err := colstore.OpenStore(filepath.Join(t.TempDir(), "store"), colstore.StoreOptions{
		BlockRows:     blockRows,
		BufferBytes:   64 << 10,
		MergeFanIn:    8,
		FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	ts := int64(1_700_000_000_000_000_000)
	var part1Start, part2End, straddleStart, straddleEnd int64
	for pi := range partsCount {
		err := s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
			for bi := range blocksPerPart {
				b := l.Batch()
				nbytes := 0
				for i := range blockRows {
					rowIdx := (pi*blocksPerPart+bi)*blockRows + i
					if pi == 1 && bi == 0 && i == 0 {
						part1Start = ts
					}
					if pi == partsCount-2 && bi == blocksPerPart-1 && i == blockRows-1 {
						part2End = ts
					}
					if pi == 0 && bi == blocksPerPart/2 && i == blockRows/2 {
						straddleStart = ts
					}
					if pi == partsCount-1 && bi == blocksPerPart/2 && i == blockRows/2 {
						straddleEnd = ts
					}

					amount := int64((rowIdx%1000)-500) * 17
					var bigVal int64
					switch rowIdx % 5 {
					case 0:
						bigVal = math.MaxInt64 - 7
					case 1:
						bigVal = math.MaxInt64 - 13
					case 2:
						bigVal = math.MinInt64 + 7
					case 3:
						bigVal = math.MinInt64 + 13
					default:
						bigVal = 42
					}
					var doc string
					if rowIdx%11 == 0 {
						// Sparse row missing optional_metric.
						doc = fmt.Sprintf(`{"ts":%d,"region":"r%d","amount":%d,"big_val":%d,"const_val":1000}`,
							ts, pi, amount, bigVal)
					} else {
						doc = fmt.Sprintf(`{"ts":%d,"region":"r%d","amount":%d,"big_val":%d,"const_val":1000,"optional_metric":%d}`,
							ts, pi, amount, bigVal, int64(rowIdx%97)-40)
					}
					if err := b.AddJSON([]byte(doc), ts); err != nil {
						return err
					}
					ts += 1_000_000
					nbytes += len(doc) + 1
				}
				b.Bytes = nbytes
				if err := l.Put(b); err != nil {
					return err
				}
			}

			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	return s, part1Start, part2End, straddleStart, straddleEnd
}

func TestPartIntSumsExecDifferential(t *testing.T) {
	t.Parallel()
	const (
		partsCount    = 4
		blocksPerPart = 6
		blockRows     = 256
	)
	s, part1Start, part2End, straddleStart, straddleEnd := buildPartIntSumsStore(t, partsCount, blocksPerPart, blockRows)
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()

	totalBlocks := int64(partsCount * blocksPerPart)
	for _, h := range snap.Parts() {
		if !h.HasPartIntSums() {
			t.Fatalf("part run=%d missing SEC_PART_INT_SUMS", h.Run)
		}
	}

	aggNode := func(f *exec.Expr, keys []exec.Named, aggs ...exec.Agg) exec.Node {
		return &exec.Aggregate{
			Input: &exec.Scan{Filter: f},
			Keys:  keys,
			Aggs:  aggs,
		}
	}
	timeWin := func(lo, hi int64) *exec.Expr {
		return exec.And(
			exec.Ge(exec.Time(), exec.Int(lo)),
			exec.Le(exec.Time(), exec.Int(hi)),
		)
	}

	allAggs := []exec.Agg{
		{Name: "rows", Func: exec.Count},
		{Name: "sum_amt", Func: exec.Sum, Arg: anyOf("amount")},
		{Name: "avg_amt", Func: exec.Avg, Arg: anyOf("amount")},
		{Name: "cnt_amt", Func: exec.Count, Arg: anyOf("amount")},
		{Name: "sum_big", Func: exec.Sum, Arg: exec.Col("big_val", vec.KindInt)},
		{Name: "avg_big", Func: exec.Avg, Arg: exec.Col("big_val", vec.KindInt)},
		{Name: "sum_opt", Func: exec.Sum, Arg: anyOf("optional_metric")},
		{Name: "cnt_opt", Func: exec.Count, Arg: anyOf("optional_metric")},
		{Name: "sum_const", Func: exec.Sum, Arg: anyOf("const_val")},
		{Name: "sum_absent", Func: exec.Sum, Arg: anyOf("nonexistent_col")},
		{Name: "cnt_absent", Func: exec.Count, Arg: anyOf("nonexistent_col")},
	}

	// 1. Unfiltered: 0 block opens, O(parts) whole-part settlement.
	t.Run("unfiltered", func(t *testing.T) {
		st := agreeCompare(t, snap, aggNode(nil, nil, allAggs...), false, "unfiltered")
		if st.Blocks != 0 || st.CountedByIndex != totalBlocks {
			t.Fatalf("unfiltered: Blocks=%d CountedByIndex=%d, want 0 and %d", st.Blocks, st.CountedByIndex, totalBlocks)
		}
	})

	// 2. Interior time window matching whole parts 1..2: 0 block opens.
	t.Run("interior_time_window", func(t *testing.T) {
		st := agreeCompare(t, snap, aggNode(timeWin(part1Start, part2End), nil, allAggs...), false, "interior")
		if st.Blocks != 0 || st.CountedByIndex != 12 || st.SkippedByTime != 12 {
			t.Fatalf("interior: Blocks=%d CountedByIndex=%d SkippedByTime=%d, want 0, 12, 12",
				st.Blocks, st.CountedByIndex, st.SkippedByTime)
		}
	})

	// 3. Straddling time window cutting mid-block in parts 0 and 3:
	// only the 2 straddling boundary blocks are scanned; all interior blocks settle O(blocks).
	t.Run("straddling_time_window", func(t *testing.T) {
		st := agreeCompare(t, snap, aggNode(timeWin(straddleStart, straddleEnd), nil, allAggs...), false, "straddling")
		if st.Blocks != 2 {
			t.Fatalf("straddling: Blocks=%d, want 2 boundary blocks (stats=%+v)", st.Blocks, st)
		}
		if st.CountedByIndex != 17 {
			t.Fatalf("straddling: CountedByIndex=%d, want 17 interior blocks (stats=%+v)", st.CountedByIndex, st)
		}
	})

	// 4. Out-of-range empty window: NULL for SUM/AVG, 0 for COUNT/COUNT(*).
	t.Run("empty_window", func(t *testing.T) {
		st := agreeCompare(t, snap, aggNode(timeWin(1, 2), nil, allAggs...), false, "empty_window")
		if st.Blocks != 0 {
			t.Fatalf("empty_window: Blocks=%d, want 0", st.Blocks)
		}
		constKeys := []exec.Named{{Name: "k", Expr: exec.Str("fixed")}}
		agreeCompare(t, snap, aggNode(timeWin(1, 2), constKeys, allAggs...), false, "empty_const_key")
		agreeCompare(t, snap, aggNode(nil, constKeys, allAggs...), false, "nonempty_const_key")
	})

	// 5. Filtered query matching whole blocks (region == "r1") uses feedBlockIntMeta
	// to settle SUM/AVG/MIN/MAX without reading integer chunks.
	t.Run("filtered_whole_block_meta", func(t *testing.T) {
		flt := exec.Eq(anyOf("region"), exec.Str("r1"))
		plan := aggNode(flt, nil,
			exec.Agg{Name: "sum_amt", Func: exec.Sum, Arg: anyOf("amount")},
			exec.Agg{Name: "avg_amt", Func: exec.Avg, Arg: anyOf("amount")},
			exec.Agg{Name: "min_amt", Func: exec.Min, Arg: anyOf("amount")},
			exec.Agg{Name: "max_amt", Func: exec.Max, Arg: anyOf("amount")},
			exec.Agg{Name: "cnt_opt", Func: exec.Count, Arg: anyOf("optional_metric")},
			exec.Agg{Name: "sum_opt", Func: exec.Sum, Arg: anyOf("optional_metric")},
		)
		agreeCompare(t, snap, plan, false, "filtered_whole_block_meta")
	})

	// 6. ResultCache enabled on straddling window must agree on cold and warm runs.
	t.Run("result_cache_straddling", func(t *testing.T) {
		cache := exec.NewResultCache(8<<20, nil)
		plan := aggNode(timeWin(straddleStart, straddleEnd), nil, allAggs...)
		ref, err := exec.Run(context.Background(), snap, plan, exec.Options{ScanText: true})
		if err != nil {
			t.Fatal(err)
		}
		wantRows := resultRows(ref)
		for pass := range 2 {
			got, err := exec.Run(context.Background(), snap, plan, exec.Options{ResultCache: cache})
			if err != nil {
				t.Fatalf("pass=%d: %v", pass, err)
			}
			gotRows := resultRows(got)
			if !slices.Equal(wantRows, gotRows) {
				t.Fatalf("pass=%d mismatch:\nwant=%v\ngot=%v", pass, wantRows, gotRows)
			}
		}
	})
}

func TestPartIntSumsMixedTypesAndHasRestFallback(t *testing.T) {
	t.Parallel()
	// Part 0 and Part 1 have KindInt "metric"; Part 2 has KindFloat "metric";
	// Part 3 has KindString numeric "metric".
	s, err := colstore.OpenStore(filepath.Join(t.TempDir(), "store"), colstore.StoreOptions{
		BlockRows:     32,
		BufferBytes:   64 << 10,
		MergeFanIn:    8,
		FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	ts := int64(1_700_000_000_000_000_000)
	load := func(fn func(i int) string) {
		if err := s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
			b := l.Batch()
			for i := range 32 {
				doc := fn(i)
				if err := b.AddJSON([]byte(doc), ts); err != nil {
					return err
				}
				ts += 1_000_000
			}
			b.Bytes = 32 * 48

			return l.Put(b)
		}); err != nil {
			t.Fatal(err)
		}
	}
	load(func(i int) string { return fmt.Sprintf(`{"ts":%d,"metric":%d}`, ts, i*10) })
	load(func(i int) string { return fmt.Sprintf(`{"ts":%d,"metric":%d}`, ts, -i*3) })
	load(func(i int) string { return fmt.Sprintf(`{"ts":%d,"metric":%d.5}`, ts, i) })
	load(func(i int) string { return fmt.Sprintf(`{"ts":%d,"metric":"%d"}`, ts, i+1) })

	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()

	plan := &exec.Aggregate{
		Input: &exec.Scan{},
		Aggs: []exec.Agg{
			{Name: "s", Func: exec.Sum, Arg: anyOf("metric")},
			{Name: "a", Func: exec.Avg, Arg: anyOf("metric")},
			{Name: "c", Func: exec.Count, Arg: anyOf("metric")},
		},
	}
	st := agreeCompare(t, snap, plan, false, "mixed_types")
	if st.CountedByIndex != 2 || st.Blocks != 2 {
		t.Fatalf("mixed_types: CountedByIndex=%d Blocks=%d, want 2 and 2", st.CountedByIndex, st.Blocks)
	}
}

func BenchmarkPartIntSums(b *testing.B) {
	const (
		partsCount    = 4
		blocksPerPart = 32
		blockRows     = 4096
	)
	s, _, _, straddleStart, straddleEnd := buildPartIntSumsStore(b, partsCount, blocksPerPart, blockRows)
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Release()

	unfilteredPlan := &exec.Aggregate{
		Input: &exec.Scan{},
		Aggs: []exec.Agg{
			{Name: "s", Func: exec.Sum, Arg: anyOf("amount")},
			{Name: "a", Func: exec.Avg, Arg: anyOf("amount")},
			{Name: "c", Func: exec.Count, Arg: anyOf("amount")},
		},
	}
	straddlePlan := &exec.Aggregate{
		Input: &exec.Scan{
			Filter: exec.And(
				exec.Ge(exec.Time(), exec.Int(straddleStart)),
				exec.Le(exec.Time(), exec.Int(straddleEnd)),
			),
		},
		Aggs: unfilteredPlan.Aggs,
	}

	b.Run("unfiltered_part_int_sums", func(b *testing.B) {
		var last exec.Stats
		b.ResetTimer()
		for range b.N {
			res, err := exec.Run(context.Background(), snap, unfilteredPlan, exec.Options{Workers: 4})
			if err != nil {
				b.Fatal(err)
			}
			last = res.Stats
		}
		b.ReportMetric(float64(last.Blocks), "blks")
		b.ReportMetric(float64(last.CountedByIndex), "idx-blks")
	})

	b.Run("unfiltered_full_scan", func(b *testing.B) {
		var last exec.Stats
		b.ResetTimer()
		for range b.N {
			res, err := exec.Run(context.Background(), snap, unfilteredPlan, exec.Options{Workers: 4, ScanText: true})
			if err != nil {
				b.Fatal(err)
			}
			last = res.Stats
		}
		b.ReportMetric(float64(last.Blocks), "blks")
	})

	b.Run("straddling_window_block_int_sums", func(b *testing.B) {
		var last exec.Stats
		b.ResetTimer()
		for range b.N {
			res, err := exec.Run(context.Background(), snap, straddlePlan, exec.Options{Workers: 4})
			if err != nil {
				b.Fatal(err)
			}
			last = res.Stats
		}
		b.ReportMetric(float64(last.Blocks), "blks")
		b.ReportMetric(float64(last.CountedByIndex), "idx-blks")
	})

	b.Run("straddling_window_full_scan", func(b *testing.B) {
		var last exec.Stats
		b.ResetTimer()
		for range b.N {
			res, err := exec.Run(context.Background(), snap, straddlePlan, exec.Options{Workers: 4, ScanText: true})
			if err != nil {
				b.Fatal(err)
			}
			last = res.Stats
		}
		b.ReportMetric(float64(last.Blocks), "blks")
	})
}
