package exec_test

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildIntGroupStore(tb testing.TB, partsCount, blocksPerPart, blockRows int, withNulls, withMixed bool) *colstore.Store {
	tb.Helper()
	s, err := colstore.OpenStore(filepath.Join(tb.TempDir(), "store"), colstore.StoreOptions{
		BlockRows:     blockRows,
		BufferBytes:   64 << 20,
		MergeFanIn:    8,
		FlushInterval: -1,
	})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = s.Close() })

	rng := rand.New(rand.NewSource(7777))
	ts := int64(1_700_000_000_000_000_000)
	for pi := range partsCount {
		err := s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
			for bi := range blocksPerPart {
				b := l.Batch()
				nbytes := 0
				blockBase := (pi*blocksPerPart + bi) * 3000
				for i := range blockRows {
					metric := int64(rng.Intn(1000)) - 250
					narrow := int64(rng.Intn(64))
					var wide int64
					switch {
					case i%20 == 0:
						wide = int64(i % 32)
					case i == 0 && bi == 0:
						wide = math.MinInt64
					case i == 1 && bi == 0:
						wide = math.MaxInt64
					default:
						wide = int64(blockBase*2 + rng.Intn(4000))
					}
					var strID int
					if i%16 == 0 {
						strID = i % 32
					} else {
						strID = blockBase + rng.Intn(2500)
					}
					var doc string
					switch {
					case withNulls && pi == partsCount-1 && i%13 == 0:
						doc = fmt.Sprintf(`{"ts":%d,"narrow_id":%d,"metric":%d}`, ts, narrow, metric)
					case withMixed && pi == partsCount-1 && i%29 == 0:
						doc = fmt.Sprintf(`{"ts":%d,"wide_id":"str-%d","narrow_id":%d,"label":"lbl/%07d","metric":%d}`,
							ts, i%5, narrow, strID, metric)
					default:
						doc = fmt.Sprintf(`{"ts":%d,"wide_id":%d,"narrow_id":%d,"label":"lbl/%07d","metric":%d}`,
							ts, wide, narrow, strID, metric)
					}
					if err := b.AddJSON([]byte(doc), ts); err != nil {
						return err
					}
					ts += 1_000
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
			tb.Fatal(err)
		}
	}

	return s
}

func TestOneIntAndIntStringGroupByDifferential(t *testing.T) {
	t.Parallel()
	for _, cfg := range []struct {
		name      string
		withNulls bool
		withMixed bool
	}{
		{"pure_non_null", false, false},
		{"with_nulls_and_mixed_fallback", true, true},
	} {
		t.Run(cfg.name, func(t *testing.T) {
			s := buildIntGroupStore(t, 2, 6, 4096, cfg.withNulls, cfg.withMixed)
			snap, err := s.ReadSnapshot(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer snap.Release()

			plans := []struct {
				name string
				plan exec.Node
			}{
				{
					name: "wide_int_count_desc_topk",
					plan: &exec.Sort{
						Limit: 15,
						By:    []exec.Order{{Column: "c", Desc: true}, {Column: "k"}},
						Input: &exec.Aggregate{
							Input: &exec.Scan{},
							Keys:  []exec.Named{{Name: "k", Expr: anyOf("wide_id")}},
							Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
						},
					},
				},
				{
					name: "wide_int_count_asc_topk",
					plan: &exec.Sort{
						Limit: 15,
						By:    []exec.Order{{Column: "c", Desc: false}, {Column: "k", Desc: true}},
						Input: &exec.Aggregate{
							Input: &exec.Scan{},
							Keys:  []exec.Named{{Name: "k", Expr: exec.Col("wide_id", vec.KindInt)}},
							Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
						},
					},
				},
				{
					name: "narrow_int_count_topk",
					plan: &exec.Sort{
						Limit: 15,
						By:    []exec.Order{{Column: "c", Desc: true}, {Column: "k"}},
						Input: &exec.Aggregate{
							Input: &exec.Scan{},
							Keys:  []exec.Named{{Name: "k", Expr: exec.Col("narrow_id", vec.KindInt)}},
							Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
						},
					},
				},
				{
					name: "wide_int_sum_avg_min_max_topk",
					plan: &exec.Sort{
						Limit: 12,
						By:    []exec.Order{{Column: "c", Desc: true}, {Column: "k"}},
						Input: &exec.Aggregate{
							Input: &exec.Scan{},
							Keys:  []exec.Named{{Name: "k", Expr: exec.Col("wide_id", vec.KindInt)}},
							Aggs: []exec.Agg{
								{Name: "c", Func: exec.Count},
								{Name: "s", Func: exec.Sum, Arg: exec.Col("metric", vec.KindInt)},
								{Name: "a", Func: exec.Avg, Arg: exec.Col("metric", vec.KindInt)},
								{Name: "lo", Func: exec.Min, Arg: exec.Col("metric", vec.KindInt)},
								{Name: "hi", Func: exec.Max, Arg: exec.Col("metric", vec.KindInt)},
							},
						},
					},
				},
				{
					name: "wide_int_filtered",
					plan: &exec.Sort{
						Limit: 10,
						By:    []exec.Order{{Column: "c", Desc: true}, {Column: "k"}},
						Input: &exec.Aggregate{
							Input: &exec.Scan{Filter: exec.Lt(exec.Col("narrow_id", vec.KindInt), exec.Int(20))},
							Keys:  []exec.Named{{Name: "k", Expr: exec.Col("wide_id", vec.KindInt)}},
							Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
						},
					},
				},
				{
					name: "int_string_count_topk",
					plan: &exec.Sort{
						Limit: 15,
						By:    []exec.Order{{Column: "c", Desc: true}, {Column: "k0"}, {Column: "k1"}},
						Input: &exec.Aggregate{
							Input: &exec.Scan{},
							Keys: []exec.Named{
								{Name: "k0", Expr: exec.Col("wide_id", vec.KindInt)},
								{Name: "k1", Expr: exec.Col("label", vec.KindString)},
							},
							Aggs: []exec.Agg{{Name: "c", Func: exec.Count}},
						},
					},
				},
				{
					name: "int_string_filtered_topk",
					plan: &exec.Sort{
						Limit: 10,
						By:    []exec.Order{{Column: "c", Desc: true}, {Column: "k0"}, {Column: "k1"}},
						Input: &exec.Aggregate{
							Input: &exec.Scan{Filter: exec.Gt(exec.Col("metric", vec.KindInt), exec.Int(0))},
							Keys: []exec.Named{
								{Name: "k0", Expr: exec.Col("wide_id", vec.KindInt)},
								{Name: "k1", Expr: exec.Col("label", vec.KindString)},
							},
							Aggs: []exec.Agg{{Name: "c", Func: exec.Count}},
						},
					},
				},
			}

			for _, tc := range plans {
				t.Run(tc.name, func(t *testing.T) {
					ref, err := exec.Run(context.Background(), snap, tc.plan, exec.Options{Workers: 1, ScanText: true})
					if err != nil {
						t.Fatal(err)
					}
					want := resultRows(ref)
					for _, workers := range []int{1, 4} {
						got, err := exec.Run(context.Background(), snap, tc.plan, exec.Options{Workers: workers})
						if err != nil {
							t.Fatalf("workers=%d: %v", workers, err)
						}
						if !slices.Equal(want, resultRows(got)) {
							t.Fatalf("workers=%d mismatch:\nwant=%v\ngot=%v", workers, head(want), head(resultRows(got)))
						}
					}
				})
			}
		})
	}
}

func BenchmarkHighCardIntGroupBy(b *testing.B) {
	s := buildIntGroupStore(b, 4, 16, 16384, false, false)
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Release()

	singleIntPlan := &exec.Sort{
		Limit: 10,
		By:    []exec.Order{{Column: "c", Desc: true}, {Column: "k"}},
		Input: &exec.Aggregate{
			Input: &exec.Scan{},
			Keys:  []exec.Named{{Name: "k", Expr: exec.Col("wide_id", vec.KindInt)}},
			Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
		},
	}
	intStrPlan := &exec.Sort{
		Limit: 10,
		By:    []exec.Order{{Column: "c", Desc: true}, {Column: "k0"}, {Column: "k1"}},
		Input: &exec.Aggregate{
			Input: &exec.Scan{},
			Keys: []exec.Named{
				{Name: "k0", Expr: exec.Col("wide_id", vec.KindInt)},
				{Name: "k1", Expr: exec.Col("label", vec.KindString)},
			},
			Aggs: []exec.Agg{{Name: "c", Func: exec.Count}},
		},
	}

	b.Run("SingleIntCountTopK", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res, err := exec.Run(context.Background(), snap, singleIntPlan, exec.Options{Workers: 8, Forgetful: true})
			if err != nil || res.Rows != 10 {
				b.Fatalf("rows=%d err=%v", res.Rows, err)
			}
		}
	})

	b.Run("IntStringCountTopK", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res, err := exec.Run(context.Background(), snap, intStrPlan, exec.Options{Workers: 8, Forgetful: true})
			if err != nil || res.Rows != 10 {
				b.Fatalf("rows=%d err=%v", res.Rows, err)
			}
		}
	})
}
