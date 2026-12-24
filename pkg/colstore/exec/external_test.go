package exec_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type sliceExternalSource struct {
	paths   []string
	batches []*exec.ExternalBatch
}

func (s *sliceExternalSource) SchemaPaths() []string { return s.paths }

func (s *sliceExternalSource) Scan(_ context.Context, req exec.ExternalScanReq, fn func(int, *exec.ExternalBatch) error) error {
	// Map each source batch's columns (indexed by s.paths) onto req.Paths.
	pathPos := make(map[string]int, len(s.paths))
	for i, p := range s.paths {
		pathPos[p] = i
	}
	for _, b := range s.batches {
		mapped := &exec.ExternalBatch{
			Rows:         b.Rows,
			Times:        b.Times,
			Cols:         make([]vec.Column, len(req.Paths)),
			DictUnsorted: make([]bool, len(req.Paths)),
			ChunkDictID:  make([]uint64, len(req.Paths)),
			Sel:          b.Sel,
			RowGroupID:   b.RowGroupID,
		}
		for dstSlot, p := range req.Paths {
			if srcSlot, ok := pathPos[p]; ok && srcSlot < len(b.Cols) {
				mapped.Cols[dstSlot] = b.Cols[srcSlot]
				if srcSlot < len(b.DictUnsorted) {
					mapped.DictUnsorted[dstSlot] = b.DictUnsorted[srcSlot]
				}
				if srcSlot < len(b.ChunkDictID) {
					mapped.ChunkDictID[dstSlot] = b.ChunkDictID[srcSlot]
				}
			}
		}
		if err := fn(0, mapped); err != nil {
			return err
		}
	}

	return nil
}

// buildUnsortedDictCol builds a vec.Dict string column whose dictionary entries
// are explicitly NOT sorted (insertion order, e.g. "zeta", "alpha", "mu", ...).
func buildUnsortedDictCol(dict []string, codes []int, nullMask []bool) vec.Column {
	var data []byte
	offs := make([]uint32, 1, len(dict)+1)
	for _, s := range dict {
		data = append(data, s...)
		offs = append(offs, uint32(len(data)))
	}
	n := len(codes)
	c := vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Dict,
		Rows:    n,
		Data:    data,
		Offsets: offs,
	}
	var valid vec.Bitmap
	anyNull := false
	for _, isNull := range nullMask {
		if isNull {
			anyNull = true

			break
		}
	}
	if anyNull {
		valid = c.UseValid(n)
	}
	if len(dict) <= 256 {
		c.Codes8 = make([]uint8, n)
		for i, code := range codes {
			if anyNull && nullMask[i] {
				c.Codes8[i] = 0
			} else {
				c.Codes8[i] = uint8(code)
				if anyNull {
					valid.Set(i)
				}
			}
		}
	} else {
		c.Codes16 = make([]uint16, n)
		for i, code := range codes {
			if anyNull && nullMask[i] {
				c.Codes16[i] = 0
			} else {
				c.Codes16[i] = uint16(code)
				if anyNull {
					valid.Set(i)
				}
			}
		}
	}

	return c
}

func buildFlatStringCol(dict []string, codes []int, nullMask []bool) vec.Column {
	n := len(codes)
	c := vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Flat,
		Rows:    n,
		Offsets: make([]uint32, 1, n+1),
	}
	anyNull := false
	for _, isNull := range nullMask {
		if isNull {
			anyNull = true

			break
		}
	}
	var valid vec.Bitmap
	if anyNull {
		valid = c.UseValid(n)
	}
	for i, code := range codes {
		if anyNull && nullMask[i] {
			c.Offsets = append(c.Offsets, uint32(len(c.Data)))

			continue
		}
		c.Data = append(c.Data, dict[code]...)
		c.Offsets = append(c.Offsets, uint32(len(c.Data)))
		if anyNull {
			valid.Set(i)
		}
	}

	return c
}

// TestRunExternalUnsortedDictFilters verifies that unsorted Parquet RLE_DICTIONARY
// columns (both Codes8 and Codes16, with and without nulls) produce identical
// results to Flat columns across =, !=, <, <=, >, >=, IN, LIKE/regex, and AND/OR.
func TestRunExternalUnsortedDictFilters(t *testing.T) {
	// Deliberately unsorted insertion-ordered dictionaries (reverse + interleaved).
	smallDict := []string{"zeta", "alpha", "mu", "delta", "omega", "beta", "gamma", "sigma"}
	largeDict := make([]string, 320)
	for i := range largeDict {
		// Scrambled non-lexicographic order.
		largeDict[i] = fmt.Sprintf("svc-%03d", (i*73+19)%320)
	}

	for _, tc := range []struct {
		name string
		dict []string
		rows int
	}{
		{"codes8", smallDict, 512},
		{"codes16", largeDict, 1024},
	} {
		t.Run(tc.name, func(t *testing.T) {
			codes := make([]int, tc.rows)
			nulls := make([]bool, tc.rows)
			vals := make([]int64, tc.rows)
			times := make([]int64, tc.rows)
			for i := range tc.rows {
				codes[i] = (i * 11) % len(tc.dict)
				nulls[i] = i%17 == 0
				vals[i] = int64(i + 1)
				times[i] = int64(1_700_000_000_000_000_000 + i*1000)
			}

			// Split into 2 batches sharing the same ChunkDictID to verify LUT cache reuse.
			half := tc.rows / 2
			makeSource := func(useDict bool) *sliceExternalSource {
				mkBatch := func(lo, hi int) *exec.ExternalBatch {
					var col vec.Column
					if useDict {
						col = buildUnsortedDictCol(tc.dict, codes[lo:hi], nulls[lo:hi])
					} else {
						col = buildFlatStringCol(tc.dict, codes[lo:hi], nulls[lo:hi])
					}
					vCol := vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: hi - lo, Ints: vals[lo:hi]}

					return &exec.ExternalBatch{
						Rows:         hi - lo,
						Times:        times[lo:hi],
						Cols:         []vec.Column{col, vCol},
						DictUnsorted: []bool{useDict, false},
						ChunkDictID:  []uint64{4242, 0},
						RowGroupID:   99,
					}
				}

				return &sliceExternalSource{
					paths:   []string{"svc", "val"},
					batches: []*exec.ExternalBatch{mkBatch(0, half), mkBatch(half, tc.rows)},
				}
			}

			dictSrc := makeSource(true)
			flatSrc := makeSource(false)

			target := tc.dict[3]
			target2 := tc.dict[len(tc.dict)-1]
			mid := tc.dict[len(tc.dict)/2]

			pat, err := tokenfilter.Glob("*a*")
			if err != nil {
				t.Fatalf("compile glob: %v", err)
			}
			filters := []struct {
				name string
				expr *exec.Expr
			}{
				{"eq_hit", exec.Eq(exec.Col("svc", vec.KindString), exec.Str(target))},
				{"eq_miss", exec.Eq(exec.Col("svc", vec.KindString), exec.Str("nonexistent"))},
				{"ne", exec.Ne(exec.Col("svc", vec.KindString), exec.Str(target))},
				{"lt", exec.Lt(exec.Col("svc", vec.KindString), exec.Str(mid))},
				{"le", exec.Le(exec.Col("svc", vec.KindString), exec.Str(mid))},
				{"gt", exec.Gt(exec.Col("svc", vec.KindString), exec.Str(mid))},
				{"ge", exec.Ge(exec.Col("svc", vec.KindString), exec.Str(mid))},
				{"in", exec.In(exec.Col("svc", vec.KindString), map[string]struct{}{target: {}, target2: {}, "missing": {}})},
				{"match_glob", exec.Match(exec.Col("svc", vec.KindString), pat)},
				{"and_range", exec.And(
					exec.Ge(exec.Col("svc", vec.KindString), exec.Str("b")),
					exec.Lt(exec.Col("svc", vec.KindString), exec.Str("s")),
				)},
			}

			for _, f := range filters {
				t.Run(f.name, func(t *testing.T) {
					plan := &exec.Aggregate{
						Input: &exec.Scan{Filter: f.expr},
						Aggs: []exec.Agg{
							{Name: "cnt", Func: exec.Count},
							{Name: "sum_v", Func: exec.Sum, Arg: exec.Col("val", vec.KindInt)},
						},
					}
					got, err := exec.RunExternal(context.Background(), dictSrc, plan, exec.Options{Workers: 1})
					if err != nil {
						t.Fatalf("dict RunExternal failed: %v", err)
					}
					want, err := exec.RunExternal(context.Background(), flatSrc, plan, exec.Options{Workers: 1})
					if err != nil {
						t.Fatalf("flat RunExternal failed: %v", err)
					}
					if got.Rows != want.Rows {
						t.Fatalf("rows mismatch: got %d want %d", got.Rows, want.Rows)
					}
					for c := range want.Columns {
						gv, wv := got.Value(0, c), want.Value(0, c)
						if gv.Kind != wv.Kind || gv.Int != wv.Int {
							t.Fatalf("col %s mismatch: got %+v want %+v", want.Columns[c].Name, gv, wv)
						}
					}
				})
			}
		})
	}
}

// TestRunExternalPerRowGroupDenseCodeAgg verifies per-row-group dense code
// aggregation (stats count(), sum(x), min(x), max(x) by dict_col) across
// multiple row groups with distinct unsorted dictionaries and nulls.
func TestRunExternalPerRowGroupDenseCodeAgg(t *testing.T) {
	rg1Dict := []string{"payments", "auth", "search", "checkout"}
	rg2Dict := []string{"search", "billing", "payments"} // different order & partial overlap

	buildBatch := func(dict []string, chunkID, rgID uint64, offset int, useDict bool) *exec.ExternalBatch {
		n := 256
		codes := make([]int, n)
		nulls := make([]bool, n)
		vals := make([]int64, n)
		times := make([]int64, n)
		for i := range n {
			codes[i] = (i + offset) % len(dict)
			nulls[i] = i%29 == 0
			vals[i] = int64((i+offset)*3 + 1)
			times[i] = int64(1_700_000_000_000_000_000 + (i+offset)*1000)
		}
		var col vec.Column
		if useDict {
			col = buildUnsortedDictCol(dict, codes, nulls)
		} else {
			col = buildFlatStringCol(dict, codes, nulls)
		}

		return &exec.ExternalBatch{
			Rows:         n,
			Times:        times,
			Cols:         []vec.Column{col, {Kind: vec.KindInt, Layout: vec.Flat, Rows: n, Ints: vals}},
			DictUnsorted: []bool{useDict, false},
			ChunkDictID:  []uint64{chunkID, 0},
			RowGroupID:   rgID,
		}
	}

	makeSrc := func(useDict bool) *sliceExternalSource {
		return &sliceExternalSource{
			paths: []string{"service", "latency"},
			batches: []*exec.ExternalBatch{
				buildBatch(rg1Dict, 101, 1, 0, useDict),
				buildBatch(rg1Dict, 101, 1, 256, useDict), // same ChunkDictID -> accumulates in same dense codeTable
				buildBatch(rg2Dict, 202, 2, 512, useDict), // switches ChunkDictID -> flushes rg1 and starts rg2
			},
		}
	}

	plans := []struct {
		name string
		plan exec.Node
	}{
		{
			name: "count_only",
			plan: &exec.Sort{
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys:  []exec.Named{{Name: "service", Expr: exec.Col("service", vec.KindString)}},
					Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
				},
				By: []exec.Order{{Column: "service"}},
			},
		},
		{
			name: "multi_agg",
			plan: &exec.Sort{
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys:  []exec.Named{{Name: "service", Expr: exec.Col("service", vec.KindString)}},
					Aggs: []exec.Agg{
						{Name: "cnt", Func: exec.Count},
						{Name: "sum_lat", Func: exec.Sum, Arg: exec.Col("latency", vec.KindInt)},
						{Name: "min_lat", Func: exec.Min, Arg: exec.Col("latency", vec.KindInt)},
						{Name: "max_lat", Func: exec.Max, Arg: exec.Col("latency", vec.KindInt)},
					},
				},
				By: []exec.Order{{Column: "service"}},
			},
		},
	}

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			got, err := exec.RunExternal(context.Background(), makeSrc(true), tc.plan, exec.Options{Workers: 1})
			if err != nil {
				t.Fatalf("dict agg failed: %v", err)
			}
			want, err := exec.RunExternal(context.Background(), makeSrc(false), tc.plan, exec.Options{Workers: 1})
			if err != nil {
				t.Fatalf("flat agg failed: %v", err)
			}
			if got.Rows != want.Rows {
				t.Fatalf("rows mismatch: got %d want %d", got.Rows, want.Rows)
			}
			for r := 0; r < want.Rows; r++ {
				for c := range want.Columns {
					gv := got.Value(r, c)
					wv := want.Value(r, c)
					if gv.Kind != wv.Kind || gv.Int != wv.Int || !slices.Equal(gv.Bytes, wv.Bytes) {
						t.Fatalf("row %d col %s mismatch: got %+v want %+v", r, want.Columns[c].Name, gv, wv)
					}
				}
			}
		})
	}
}
