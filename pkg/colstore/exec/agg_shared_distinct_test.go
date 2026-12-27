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

func buildGroupedDistinctStore(tb testing.TB, partsCount, blocksPerPart, blockRows int, withNulls bool) *colstore.Store {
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

	rng := rand.New(rand.NewSource(9001))
	ts := int64(1_700_000_000_000_000_000)
	for pi := range partsCount {
		err := s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
			for bi := range blocksPerPart {
				b := l.Batch()
				nbytes := 0
				blockBase := (pi*blocksPerPart + bi) * 2000
				for i := range blockRows {
					var strID int
					var intKey int64
					if i%16 == 0 {
						strID = i % 48
						intKey = int64(i % 48)
					} else {
						strID = blockBase + rng.Intn(2000)
						intKey = int64(blockBase*2 + rng.Intn(3000))
					}
					d1 := int64(rng.Intn(80_000))
					d2 := int64(rng.Intn(5_000))
					metric := int64(rng.Intn(500)) - 100
					var doc string
					if withNulls && i%19 == 0 {
						doc = fmt.Sprintf(`{"ts":%d,"group_id":%d,"distinct_b":%d,"metric":%d}`, ts, intKey, d2, metric)
					} else {
						doc = fmt.Sprintf(`{"ts":%d,"group_id":%d,"group_str":"grp/key/%07d","distinct_a":%d,"distinct_b":%d,"metric":%d}`,
							ts, intKey, strID, d1, d2, metric)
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

func TestGroupedCountDistinctDifferential(t *testing.T) {
	t.Parallel()
	s := buildGroupedDistinctStore(t, 2, 6, 4096, true)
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
			name: "int_shared_only",
			plan: &exec.Sort{
				Limit: 15,
				By:    []exec.Order{{Column: "d", Desc: true}, {Column: "k"}},
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys:  []exec.Named{{Name: "k", Expr: exec.Col("group_id", vec.KindInt)}},
					Aggs:  []exec.Agg{{Name: "d", Func: exec.CountDistinct, Arg: exec.Col("distinct_a", vec.KindInt)}},
				},
			},
		},
		{
			name: "dict_str_shared_only",
			plan: &exec.Sort{
				Limit: 15,
				By:    []exec.Order{{Column: "d", Desc: true}, {Column: "k"}},
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys:  []exec.Named{{Name: "k", Expr: exec.Col("group_str", vec.KindString)}},
					Aggs:  []exec.Agg{{Name: "d", Func: exec.CountDistinct, Arg: exec.Col("distinct_a", vec.KindInt)}},
				},
			},
		},
		{
			name: "int_mixed_count_sum_distinct",
			plan: &exec.Sort{
				Limit: 15,
				By:    []exec.Order{{Column: "d", Desc: true}, {Column: "k"}},
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys:  []exec.Named{{Name: "k", Expr: exec.Col("group_id", vec.KindInt)}},
					Aggs: []exec.Agg{
						{Name: "c", Func: exec.Count},
						{Name: "s", Func: exec.Sum, Arg: exec.Col("metric", vec.KindInt)},
						{Name: "d", Func: exec.CountDistinct, Arg: exec.Col("distinct_a", vec.KindInt)},
					},
				},
			},
		},
		{
			name: "dict_str_mixed_multi_distinct",
			plan: &exec.Sort{
				Limit: 15,
				By:    []exec.Order{{Column: "da", Desc: true}, {Column: "db", Desc: true}, {Column: "k"}},
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys:  []exec.Named{{Name: "k", Expr: exec.Col("group_str", vec.KindString)}},
					Aggs: []exec.Agg{
						{Name: "c", Func: exec.Count},
						{Name: "da", Func: exec.CountDistinct, Arg: exec.Col("distinct_a", vec.KindInt)},
						{Name: "db", Func: exec.CountDistinct, Arg: exec.Col("distinct_b", vec.KindInt)},
					},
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
			for _, workers := range []int{1, 4, 8} {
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
}

func BenchmarkGroupedCountDistinct(b *testing.B) {
	s := buildGroupedDistinctStore(b, 4, 16, 16384, false)
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Release()

	intPlan := &exec.Sort{
		Limit: 10,
		By:    []exec.Order{{Column: "d", Desc: true}, {Column: "k"}},
		Input: &exec.Aggregate{
			Input: &exec.Scan{},
			Keys:  []exec.Named{{Name: "k", Expr: exec.Col("group_id", vec.KindInt)}},
			Aggs:  []exec.Agg{{Name: "d", Func: exec.CountDistinct, Arg: exec.Col("distinct_a", vec.KindInt)}},
		},
	}
	strPlan := &exec.Sort{
		Limit: 10,
		By:    []exec.Order{{Column: "d", Desc: true}, {Column: "k"}},
		Input: &exec.Aggregate{
			Input: &exec.Scan{},
			Keys:  []exec.Named{{Name: "k", Expr: exec.Col("group_str", vec.KindString)}},
			Aggs:  []exec.Agg{{Name: "d", Func: exec.CountDistinct, Arg: exec.Col("distinct_a", vec.KindInt)}},
		},
	}

	b.Run("IntKeyTopK", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res, err := exec.Run(context.Background(), snap, intPlan, exec.Options{Workers: 8, Forgetful: true})
			if err != nil || res.Rows != 10 {
				b.Fatalf("rows=%d err=%v", res.Rows, err)
			}
		}
	})

	b.Run("DictStringKeyTopK", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res, err := exec.Run(context.Background(), snap, strPlan, exec.Options{Workers: 8, Forgetful: true})
			if err != nil || res.Rows != 10 {
				b.Fatalf("rows=%d err=%v", res.Rows, err)
			}
		}
	})
}
