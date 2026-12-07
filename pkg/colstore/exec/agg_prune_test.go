package exec

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestZeroAggGroupedSkipsWordRowsAndReleasesPartitions(t *testing.T) {
	open := func(t *testing.T, sortKey []string, dict bool, rows int) *colstore.Snapshot {
		t.Helper()
		store, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
			SortKey:       sortKey,
			TimeFields:    []string{"timestamp"},
			MergeFanIn:    -1,
			FlushInterval: -1,
			Part:          part.Options{Dictionary: dict},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		var batch []byte
		for i := 0; i < rows; i++ {
			k := fmt.Sprintf("key-%05d", i%600)
			svc := fmt.Sprintf("svc-%02d", i%5)
			if i%50 == 0 {
				batch = fmt.Appendf(batch, `{"timestamp":%d,"svc":%q}`+"\n", 1_700_000_000_000_000_000+int64(i)*1000, svc)
			} else {
				batch = fmt.Appendf(batch, `{"timestamp":%d,"svc":%q,"k":%q}`+"\n", 1_700_000_000_000_000_000+int64(i)*1000, svc, k)
			}
			if len(batch) >= 64<<10 {
				if _, err := store.Append(batch); err != nil {
					t.Fatal(err)
				}
				batch = batch[:0]
			}
		}
		if len(batch) > 0 {
			if _, err := store.Append(batch); err != nil {
				t.Fatal(err)
			}
		}
		if err := store.Sync(); err != nil {
			t.Fatal(err)
		}
		snap, err := store.ReadSnapshot(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(snap.Release)

		return snap
	}

	collectStrings := func(res *Result, col int) []string {
		out := make([]string, res.Rows)
		for i := 0; i < res.Rows; i++ {
			v := res.Value(i, col)
			if v.Kind == vec.KindString {
				out[i] = string(v.Bytes)
			} else {
				out[i] = "<null>"
			}
		}
		slices.Sort(out)

		return out
	}

	for _, tc := range []struct {
		name    string
		sortKey []string
		dict    bool
		spill   bool
		multi   bool
	}{
		{name: "serial_unsorted"},
		{name: "parallel_cold_partitions", spill: true},
		{name: "part_dictionary_coded", dict: true, spill: true},
		{name: "ordered_sort_key", sortKey: []string{"k"}},
		{name: "multi_key_parallel", spill: true, multi: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.spill {
				prevMax, prevStage, prevSerial := maxTableGroups, stageBudget, serialGroups
				maxTableGroups, stageBudget, serialGroups = 16, 1024, 8
				t.Cleanup(func() {
					maxTableGroups, stageBudget, serialGroups = prevMax, prevStage, prevSerial
				})
			}
			snap := open(t, tc.sortKey, tc.dict, 2000)

			keys := []Named{{Name: "k", Expr: Col("k", KindAny)}}
			if tc.multi {
				keys = append(keys, Named{Name: "svc", Expr: Col("svc", KindAny)})
			}
			zeroPlan := &Aggregate{Input: &Scan{}, Keys: keys}
			countPlan := &Aggregate{
				Input: &Scan{},
				Keys:  keys,
				Aggs:  []Agg{{Name: "c", Func: Count}},
			}

			q, err := compile(snap, zeroPlan)
			if err != nil {
				t.Fatalf("compile zeroPlan: %v", err)
			}
			if q.agg.rows != -1 || len(q.agg.words) != 0 || !q.agg.rowsOnly {
				t.Fatalf("aggPlan = rows:%d words:%d rowsOnly:%v, want -1, 0, true",
					q.agg.rows, len(q.agg.words), q.agg.rowsOnly)
			}

			gotRes, err := Run(context.Background(), snap, zeroPlan, Options{Workers: 4})
			if err != nil {
				t.Fatalf("Run zeroPlan: %v", err)
			}
			wantRes, err := Run(context.Background(), snap, countPlan, Options{Workers: 4})
			if err != nil {
				t.Fatalf("Run countPlan: %v", err)
			}
			if gotRes.Rows != wantRes.Rows {
				t.Fatalf("rows = %d, want %d", gotRes.Rows, wantRes.Rows)
			}
			if !tc.multi {
				got := collectStrings(gotRes, 0)
				want := collectStrings(wantRes, 0)
				if !slices.Equal(got, want) {
					t.Fatalf("keys mismatch: got %d keys, want %d", len(got), len(want))
				}
			}
		})
	}
}

func TestSumWordsFollowAllParts(t *testing.T) {
	store, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{MergeFanIn: -1, FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	plan := &Aggregate{Input: &Scan{}, Keys: []Named{{Name: "k", Expr: Col("k", KindAny)}}, Aggs: []Agg{{Name: "s", Func: Sum, Arg: Col("v", KindAny)}}}
	for _, tc := range []struct {
		doc    string
		floats bool
		total  float64
	}{
		{`{"k":0,"v":1}`, false, 1},
		{`{"k":0,"v":1.5}`, true, 2.5},
		{`{"k":0,"v":"2.25"}`, true, 4.75},
	} {
		if _, err := store.Append([]byte(tc.doc + "\n")); err != nil {
			t.Fatal(err)
		}
		if err := store.Sync(); err != nil {
			t.Fatal(err)
		}
		snap := store.Table().Snapshot()
		defer snap.Release()
		for pass := 0; pass < 2; pass++ {
			q, err := compile(snap, plan)
			if err != nil {
				t.Fatal(err)
			}
			out := q.agg.outs[0]
			if pass == 1 && ((out.countFloat >= 0) != tc.floats || out.countInt < 0) {
				t.Fatalf("sum layout after %s: %+v", tc.doc, out)
			}
			res, err := Run(t.Context(), snap, plan, Options{Workers: 4})
			if err != nil {
				t.Fatal(err)
			}
			v := res.Value(0, 1)
			if tc.floats && (v.Kind != vec.KindFloat || v.Float != tc.total) || !tc.floats && (v.Kind != vec.KindInt || float64(v.Int) != tc.total) {
				t.Fatalf("sum after %s: %+v", tc.doc, v)
			}
		}
	}
}
