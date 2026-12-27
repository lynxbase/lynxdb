package exec_test

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildDictGroupStore(tb testing.TB, partsCount, blocksPerPart, blockRows, uniqPerBlock int, withNulls bool) *colstore.Store {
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

	rng := rand.New(rand.NewSource(1337))
	ts := int64(1_700_000_000_000_000_000)
	for pi := range partsCount {
		err := s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
			for bi := range blocksPerPart {
				b := l.Batch()
				nbytes := 0
				blockBase := (pi*blocksPerPart + bi) * uniqPerBlock
				for i := range blockRows {
					metric := int64(rng.Intn(2000)) - 500
					keep := i % 3
					if withNulls && i%17 == 0 {
						doc := fmt.Sprintf(`{"ts":%d,"keep":%d,"metric":%d}`, ts, keep, metric)
						if err := b.AddJSON([]byte(doc), ts); err != nil {
							return err
						}
						ts += 1_000
						nbytes += len(doc) + 1

						continue
					}
					var id int
					if i%19 == 0 {
						id = i % 37 // global hot keys across blocks/parts
					} else {
						id = blockBase + rng.Intn(uniqPerBlock)
					}
					doc := fmt.Sprintf(`{"ts":%d,"keep":%d,"group_key":"seg/node/%07d","metric":%d}`,
						ts, keep, id, metric)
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

func TestHighCardDictStringGroupByDifferential(t *testing.T) {
	t.Parallel()
	// 2 parts x 6 blocks x 4096 rows, ~1000 unique strings per block -> Codes16 encDict,
	// crosses warm/highCard direct-staging threshold and tests nullable + filtered + top-K.
	s := buildDictGroupStore(t, 2, 6, 4096, 1000, true)
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()

	plans := []struct {
		name    string
		ordered bool
		plan    exec.Node
	}{
		{
			name:    "count_desc_topk",
			ordered: true,
			plan: &exec.Sort{
				Limit: 15,
				By:    []exec.Order{{Column: "c", Desc: true}, {Column: "k"}},
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys:  []exec.Named{{Name: "k", Expr: exec.Col("group_key", vec.KindString)}},
					Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
				},
			},
		},
		{
			name:    "count_asc_topk_ties",
			ordered: true,
			plan: &exec.Sort{
				Limit: 20,
				By:    []exec.Order{{Column: "c", Desc: false}, {Column: "k"}},
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys:  []exec.Named{{Name: "k", Expr: exec.Col("group_key", vec.KindString)}},
					Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
				},
			},
		},
		{
			name:    "filtered_count_desc_topk",
			ordered: true,
			plan: &exec.Sort{
				Limit: 10,
				By:    []exec.Order{{Column: "c", Desc: true}, {Column: "k"}},
				Input: &exec.Aggregate{
					Input: &exec.Scan{Filter: exec.Eq(exec.Col("keep", vec.KindInt), exec.Int(1))},
					Keys:  []exec.Named{{Name: "k", Expr: exec.Col("group_key", vec.KindString)}},
					Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
				},
			},
		},
		{
			name:    "sum_avg_min_max_topk",
			ordered: true,
			plan: &exec.Sort{
				Limit: 12,
				By:    []exec.Order{{Column: "c", Desc: true}, {Column: "k"}},
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys:  []exec.Named{{Name: "k", Expr: exec.Col("group_key", vec.KindString)}},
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
			name:    "filtered_sum_topk",
			ordered: true,
			plan: &exec.Sort{
				Limit: 10,
				By:    []exec.Order{{Column: "c", Desc: true}, {Column: "k"}},
				Input: &exec.Aggregate{
					Input: &exec.Scan{Filter: exec.Eq(exec.Col("keep", vec.KindInt), exec.Int(2))},
					Keys:  []exec.Named{{Name: "k", Expr: exec.Col("group_key", vec.KindString)}},
					Aggs: []exec.Agg{
						{Name: "c", Func: exec.Count},
						{Name: "s", Func: exec.Sum, Arg: exec.Col("metric", vec.KindInt)},
					},
				},
			},
		},
		{
			name:    "distinct_keys_no_aggs",
			ordered: true,
			plan: &exec.Sort{
				Limit: 25,
				By:    []exec.Order{{Column: "k"}},
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys:  []exec.Named{{Name: "k", Expr: exec.Col("group_key", vec.KindString)}},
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
				gotRows := resultRows(got)
				if !tc.ordered {
					slices.Sort(want)
					slices.Sort(gotRows)
				}
				if !slices.Equal(want, gotRows) {
					t.Fatalf("workers=%d mismatch:\nwant=%v\ngot=%v", workers, head(want), head(gotRows))
				}
			}
		})
	}
}

func BenchmarkHighCardDictStringGroupBy(b *testing.B) {
	s := buildDictGroupStore(b, 4, 16, 16384, 3000, false)
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Release()

	countPlan := &exec.Sort{
		Limit: 10,
		By:    []exec.Order{{Column: "c", Desc: true}, {Column: "k"}},
		Input: &exec.Aggregate{
			Input: &exec.Scan{},
			Keys:  []exec.Named{{Name: "k", Expr: exec.Col("group_key", vec.KindString)}},
			Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
		},
	}
	sumPlan := &exec.Sort{
		Limit: 10,
		By:    []exec.Order{{Column: "c", Desc: true}, {Column: "k"}},
		Input: &exec.Aggregate{
			Input: &exec.Scan{},
			Keys:  []exec.Named{{Name: "k", Expr: exec.Col("group_key", vec.KindString)}},
			Aggs: []exec.Agg{
				{Name: "c", Func: exec.Count},
				{Name: "s", Func: exec.Sum, Arg: exec.Col("metric", vec.KindInt)},
			},
		},
	}

	b.Run("CountTopK", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res, err := exec.Run(context.Background(), snap, countPlan, exec.Options{Workers: 8, Forgetful: true})
			if err != nil || res.Rows != 10 {
				b.Fatalf("rows=%d err=%v", res.Rows, err)
			}
		}
	})

	b.Run("SumTopK", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res, err := exec.Run(context.Background(), snap, sumPlan, exec.Options{Workers: 8, Forgetful: true})
			if err != nil || res.Rows != 10 {
				b.Fatalf("rows=%d err=%v", res.Rows, err)
			}
		}
	})
}
