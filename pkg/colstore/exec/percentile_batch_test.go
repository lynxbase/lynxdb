package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

func buildPercentileBatchTable(t *testing.T, write func(w *part.Writer)) *colstore.Table {
	t.Helper()
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{Level: part.LevelFastest})
	write(w)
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

	return tbl
}

func runSingleRowFloats(t *testing.T, snap *colstore.Snapshot, plan *exec.Aggregate) []exec.Value {
	t.Helper()
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2, NoResultReuse: true})
	if err != nil {
		t.Fatalf("exec.Run: %v", err)
	}
	if res.Rows != 1 {
		t.Fatalf("got %d rows, want 1", res.Rows)
	}
	out := make([]exec.Value, len(res.Columns))
	for i := range res.Columns {
		out[i] = res.Value(0, i)
	}

	return out
}

func exactQuantile(vals []float64, q float64) float64 {
	s := append([]float64(nil), vals...)
	sort.Float64s(s)

	return s[min(int(q*float64(len(s))), len(s)-1)]
}

func assertQuantileClose(t *testing.T, name string, got exec.Value, vals []float64, q float64, exact bool) {
	t.Helper()
	if len(vals) == 0 {
		if !got.IsNull() {
			t.Fatalf("%s: got %v, want null", name, got)
		}

		return
	}
	if got.IsNull() {
		t.Fatalf("%s: got null, want value", name)
	}
	want := exactQuantile(vals, q)
	if exact {
		if got.Float != want {
			t.Fatalf("%s (q=%g): got %v, want exact %v", name, q, got.Float, want)
		}

		return
	}
	if math.IsInf(want, 0) {
		if got.Float != want && math.Abs(got.Float) < 1e300 {
			t.Fatalf("%s (q=%g): got %v, want inf-scale %v", name, q, got.Float, want)
		}

		return
	}
	tol := 0.01*math.Abs(want)*(1+1e-9) + 1e-12
	if math.Abs(got.Float-want) > tol {
		t.Fatalf("%s (q=%g): got %v, want %v (diff %.4g > tol %.4g)", name, q, got.Float, want, math.Abs(got.Float-want), tol)
	}
}

func TestPercentileConstNumericBlocks(t *testing.T) {
	t.Parallel()
	const (
		blockRows  = 257 // non-multiple of 4 to exercise loop tails
		manyGroups = 320 // > 256 to exercise direct-mapped cache eviction
	)
	type blockSpec struct {
		intVal    int64
		floatVal  float64
		sparseInt bool
		sparseFlt bool
	}
	specs := []blockSpec{
		{intVal: 9, floatVal: 12.5},
		{intVal: 0, floatVal: 0.0},
		{intVal: -42, floatVal: -3.25, sparseInt: true, sparseFlt: true},
		{intVal: 500, floatVal: 7.0},
		{intVal: 17, floatVal: math.Copysign(0, -1), sparseInt: true},
		{intVal: 9, floatVal: math.NaN()},
	}

	var (
		allInts, filtInts     []float64
		allFloats, filtFloats []float64
		byGrpInt              = map[int64][]float64{}
		byGrpFloat            = map[int64][]float64{}
		byGrpIntFilt          = map[int64][]float64{}
		byGrpFloatFilt        = map[int64][]float64{}
		byManyInt             = map[int64][]float64{}
		byManyFloat           = map[int64][]float64{}
		byManyIntFilt         = map[int64][]float64{}
		byManyFloatFilt       = map[int64][]float64{}
		allIntSum             int64
		allIntCnt             int64
		allFltCnt             int64
	)

	tbl := buildPercentileBatchTable(t, func(w *part.Writer) {
		batch := shred.NewBatch(shred.Options{})
		fI := batch.FieldOfString("ci")
		fF := batch.FieldOfString("cf")
		fG := batch.FieldOfString("g")
		fMG := batch.FieldOfString("mg")
		fFlag := batch.FieldOfString("flag")
		times := make([]int64, blockRows)

		for bi, sp := range specs {
			baseT := int64(bi+1) * 1_000_000
			for r := range blockRows {
				times[r] = baseT + int64(r)
				batch.NextRow()
				g := int64(r % 11)
				mg := int64((bi*blockRows + r) % manyGroups)
				flag := int64(r % 3)
				batch.PutInt(fG, r, g)
				batch.PutInt(fMG, r, mg)
				batch.PutInt(fFlag, r, flag)

				if !sp.sparseInt || r%2 == 0 {
					batch.PutInt(fI, r, sp.intVal)
					fv := float64(sp.intVal)
					allInts = append(allInts, fv)
					allIntSum += sp.intVal
					allIntCnt++
					byGrpInt[g] = append(byGrpInt[g], fv)
					byManyInt[mg] = append(byManyInt[mg], fv)
					if flag == 1 {
						filtInts = append(filtInts, fv)
						byGrpIntFilt[g] = append(byGrpIntFilt[g], fv)
						byManyIntFilt[mg] = append(byManyIntFilt[mg], fv)
					}
				}
				if !sp.sparseFlt || r%2 == 1 {
					v := sp.floatVal
					batch.PutFloat(fF, r, v)
					allFltCnt++
					if !math.IsNaN(v) {
						allFloats = append(allFloats, v)
						byGrpFloat[g] = append(byGrpFloat[g], v)
						byManyFloat[mg] = append(byManyFloat[mg], v)
						if flag == 1 {
							filtFloats = append(filtFloats, v)
							byGrpFloatFilt[g] = append(byGrpFloatFilt[g], v)
							byManyFloatFilt[mg] = append(byManyFloatFilt[mg], v)
						}
					}
				}
			}
			batch.Times = times
			batch.Rows = blockRows
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
			batch.Reset()
		}
	})

	snap := tbl.Snapshot()
	defer snap.Release()

	// Ungrouped integer const blocks with all aggregate types together (including picks/first, HLL, dc, var, perc).
	t.Run("IntConst_AllAggs_Ungrouped", func(t *testing.T) {
		ci := anyOf("ci")
		vals := runSingleRowFloats(t, snap, &exec.Aggregate{
			Input: &exec.Scan{},
			Aggs: []exec.Agg{
				{Name: "cnt", Func: exec.Count, Arg: ci},
				{Name: "sum", Func: exec.Sum, Arg: ci},
				{Name: "min", Func: exec.Min, Arg: ci},
				{Name: "max", Func: exec.Max, Arg: ci},
				{Name: "dc", Func: exec.CountDistinct, Arg: ci},
				{Name: "hll", Func: exec.ApproxDistinct, Arg: ci},
				{Name: "p50", Func: exec.Percentile, Arg: ci, P: 50},
				{Name: "p95", Func: exec.Percentile, Arg: ci, P: 95},
				{Name: "first", Func: exec.First, Arg: ci},
				{Name: "varp", Func: exec.VarPop, Arg: ci},
			},
		})
		if vals[0].Int != allIntCnt {
			t.Fatalf("cnt=%d want %d", vals[0].Int, allIntCnt)
		}
		if vals[1].Int != allIntSum {
			t.Fatalf("sum=%d want %d", vals[1].Int, allIntSum)
		}
		if vals[2].Int != -42 || vals[3].Int != 500 {
			t.Fatalf("min/max=%d/%d want -42/500", vals[2].Int, vals[3].Int)
		}
		if vals[4].Int != 5 {
			t.Fatalf("dc=%d want 5", vals[4].Int)
		}
		if vals[5].Int != 5 {
			t.Fatalf("hll=%d want 5", vals[5].Int)
		}
		assertQuantileClose(t, "ci p50", vals[6], allInts, 0.50, true)
		assertQuantileClose(t, "ci p95", vals[7], allInts, 0.95, true)
		if vals[8].Int != 9 {
			t.Fatalf("first=%d want 9", vals[8].Int)
		}
		if vals[9].IsNull() || vals[9].Float <= 0 {
			t.Fatalf("varp=%v want >0", vals[9])
		}
	})

	// Filtered ungrouped int and float const blocks.
	t.Run("Filtered_Ungrouped", func(t *testing.T) {
		vals := runSingleRowFloats(t, snap, &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.Eq(anyOf("flag"), exec.Int(1))},
			Aggs: []exec.Agg{
				{Name: "ip50", Func: exec.Percentile, Arg: anyOf("ci"), P: 50},
				{Name: "ip99", Func: exec.Percentile, Arg: anyOf("ci"), P: 99},
				{Name: "fp50", Func: exec.Percentile, Arg: anyOf("cf"), P: 50},
				{Name: "fp95", Func: exec.Percentile, Arg: anyOf("cf"), P: 95},
			},
		})
		assertQuantileClose(t, "filt ci p50", vals[0], filtInts, 0.50, true)
		assertQuantileClose(t, "filt ci p99", vals[1], filtInts, 0.99, true)
		assertQuantileClose(t, "filt cf p50", vals[2], filtFloats, 0.50, true)
		assertQuantileClose(t, "filt cf p95", vals[3], filtFloats, 0.95, true)
	})

	// Ungrouped float const blocks (including NaN and -0.0).
	t.Run("FloatConst_AllAggs_Ungrouped", func(t *testing.T) {
		cf := anyOf("cf")
		vals := runSingleRowFloats(t, snap, &exec.Aggregate{
			Input: &exec.Scan{},
			Aggs: []exec.Agg{
				{Name: "cnt", Func: exec.Count, Arg: cf},
				{Name: "p50", Func: exec.Percentile, Arg: cf, P: 50},
				{Name: "p95", Func: exec.Percentile, Arg: cf, P: 95},
				{Name: "hll", Func: exec.ApproxDistinct, Arg: cf},
				{Name: "dc", Func: exec.CountDistinct, Arg: cf},
			},
		})
		if vals[0].Int != allFltCnt {
			t.Fatalf("cnt=%d want %d", vals[0].Int, allFltCnt)
		}
		assertQuantileClose(t, "cf p50", vals[1], allFloats, 0.50, true)
		assertQuantileClose(t, "cf p95", vals[2], allFloats, 0.95, true)
		if vals[3].Int < 4 || vals[4].Int < 4 {
			t.Fatalf("distinct hll=%d dc=%d want >=4", vals[3].Int, vals[4].Int)
		}
	})

	// Grouped const blocks: both <= 256 groups (g) and > 256 groups (mg), unfiltered & filtered.
	for _, tc := range []struct {
		name   string
		key    string
		wantI  map[int64][]float64
		wantF  map[int64][]float64
		filter *exec.Expr
	}{
		{name: "GroupedSmall_Unfiltered", key: "g", wantI: byGrpInt, wantF: byGrpFloat},
		{name: "GroupedSmall_Filtered", key: "g", wantI: byGrpIntFilt, wantF: byGrpFloatFilt, filter: exec.Eq(anyOf("flag"), exec.Int(1))},
		{name: "GroupedMany_Unfiltered", key: "mg", wantI: byManyInt, wantF: byManyFloat},
		{name: "GroupedMany_Filtered", key: "mg", wantI: byManyIntFilt, wantF: byManyFloatFilt, filter: exec.Eq(anyOf("flag"), exec.Int(1))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := exec.Run(context.Background(), snap, &exec.Aggregate{
				Input: &exec.Scan{Filter: tc.filter},
				Keys:  []exec.Named{{Name: "k", Expr: anyOf(tc.key)}},
				Aggs: []exec.Agg{
					{Name: "ip50", Func: exec.Percentile, Arg: anyOf("ci"), P: 50},
					{Name: "ip95", Func: exec.Percentile, Arg: anyOf("ci"), P: 95},
					{Name: "fp50", Func: exec.Percentile, Arg: anyOf("cf"), P: 50},
					{Name: "fp95", Func: exec.Percentile, Arg: anyOf("cf"), P: 95},
					{Name: "dc", Func: exec.CountDistinct, Arg: anyOf("ci")},
				},
			}, exec.Options{Workers: 2, NoResultReuse: true})
			if err != nil {
				t.Fatal(err)
			}
			if res.Rows != len(tc.wantI) {
				t.Fatalf("got %d groups, want %d", res.Rows, len(tc.wantI))
			}
			for row := range res.Rows {
				k := res.Value(row, 0).Int
				assertQuantileClose(t, fmt.Sprintf("%s k=%d ip50", tc.name, k), res.Value(row, 1), tc.wantI[k], 0.50, true)
				assertQuantileClose(t, fmt.Sprintf("%s k=%d ip95", tc.name, k), res.Value(row, 2), tc.wantI[k], 0.95, true)
				assertQuantileClose(t, fmt.Sprintf("%s k=%d fp50", tc.name, k), res.Value(row, 3), tc.wantF[k], 0.50, true)
				assertQuantileClose(t, fmt.Sprintf("%s k=%d fp95", tc.name, k), res.Value(row, 4), tc.wantF[k], 0.95, true)
			}
		})
	}

	// sharedOnly CountDistinct on constant column (t.words == nil).
	t.Run("GroupedMany_SharedOnlyDC", func(t *testing.T) {
		res, err := exec.Run(context.Background(), snap, &exec.Aggregate{
			Input: &exec.Scan{},
			Keys:  []exec.Named{{Name: "k", Expr: anyOf("mg")}},
			Aggs:  []exec.Agg{{Name: "dc", Func: exec.CountDistinct, Arg: anyOf("ci")}},
		}, exec.Options{Workers: 2, NoResultReuse: true})
		if err != nil {
			t.Fatal(err)
		}
		if res.Rows != manyGroups {
			t.Fatalf("got %d groups, want %d", res.Rows, manyGroups)
		}
	})
}

func TestPercentileSmallIntShiftedAndOutlierPaths(t *testing.T) {
	t.Parallel()
	const blockRows = 515 // non-multiple of 4, > sketchHistMin
	rng := rand.New(rand.NewSource(7))

	var (
		exactVals, exactFilt     []float64
		bucketVals               []float64
		shiftedVals, shiftedFilt []float64
		negShiftVals             []float64
		outlierVals, outlierFilt []float64
		bailoutVals              []float64
		floatVals, floatFilt     []float64
		textVals                 []float64
		grpSmall                 = map[int64][]float64{}
		grpSmallFilt             = map[int64][]float64{}
		grpMany                  = map[int64][]float64{}
	)

	tbl := buildPercentileBatchTable(t, func(w *part.Writer) {
		batch := shred.NewBatch(shred.Options{})
		fExact := batch.FieldOfString("small_exact")
		fBucket := batch.FieldOfString("small_bucket")
		fShifted := batch.FieldOfString("shifted")
		fNegShift := batch.FieldOfString("neg_shift")
		fOutlier := batch.FieldOfString("outlier")
		fBailout := batch.FieldOfString("bailout")
		fFloat := batch.FieldOfString("flt")
		fText := batch.FieldOfString("txt")
		fGSmall := batch.FieldOfString("g_small")
		fGMany := batch.FieldOfString("g_many")
		fFlag := batch.FieldOfString("flag")
		times := make([]int64, blockRows)

		for blk := range 4 {
			baseT := int64(blk+1) * 10_000_000
			for r := range blockRows {
				times[r] = baseT + int64(r)
				batch.NextRow()
				gSmall := int64(r % 12)
				gMany := int64(r % 120)
				batch.PutInt(fGSmall, r, gSmall)
				batch.PutInt(fGMany, r, gMany)
				batch.PutInt(fFlag, r, int64(r%2))

				ev := int64(rng.Intn(20)) // includes 0, <= ddExactMax
				batch.PutInt(fExact, r, ev)
				exactVals = append(exactVals, float64(ev))
				grpSmall[gSmall] = append(grpSmall[gSmall], float64(ev))
				grpMany[gMany] = append(grpMany[gMany], float64(ev))
				if r%2 == 1 {
					exactFilt = append(exactFilt, float64(ev))
					grpSmallFilt[gSmall] = append(grpSmallFilt[gSmall], float64(ev))
				}

				bv := int64(rng.Intn(256)) // 0..255, exceeds ddExactMax -> bucket mode
				batch.PutInt(fBucket, r, bv)
				bucketVals = append(bucketVals, float64(bv))

				sv := int64(200 + rng.Intn(230)) // shifted positive span < 256
				batch.PutInt(fShifted, r, sv)
				shiftedVals = append(shiftedVals, float64(sv))
				if r%2 == 1 {
					shiftedFilt = append(shiftedFilt, float64(sv))
				}

				nv := int64(-40 + rng.Intn(90)) // crosses zero, span < 256
				batch.PutInt(fNegShift, r, nv)
				negShiftVals = append(negShiftVals, float64(nv))

				// Starts with 4 small values, rare outliers (< n/16) -> stays in checked histogram.
				ov := int64(rng.Intn(50))
				if r >= 4 && r%80 == 0 {
					ov = 10_000 + int64(r)
				}
				batch.PutInt(fOutlier, r, ov)
				outlierVals = append(outlierVals, float64(ov+1)) // queried as outlier + 1
				if r%2 == 1 {
					outlierFilt = append(outlierFilt, float64(ov+1))
				}

				// Starts with 4 small values, then switches to large values -> triggers bailout to runs.
				var bval int64
				if r < 4 {
					bval = int64(r)
				} else {
					bval = 5000 + int64((r/4)*10)
				}
				batch.PutInt(fBailout, r, bval)
				bailoutVals = append(bailoutVals, float64(bval+1))

				// Mixed floats: NaN, -0.0, +0.0, negative runs, positive runs, +Inf.
				var fv float64
				switch {
				case r%17 == 0:
					fv = math.NaN()
				case r%19 == 0:
					fv = math.Copysign(0, -1)
				case r%23 == 0:
					fv = 0
				case r%5 == 0:
					fv = -float64(1 + (r/10)%30)
				default:
					fv = float64(1+(r/8)%150) * 1.25
				}
				batch.PutFloat(fFloat, r, fv)
				if !math.IsNaN(fv) {
					floatVals = append(floatVals, fv)
					if r%2 == 1 {
						floatFilt = append(floatFilt, fv)
					}
				}

				// Numeric text column.
				tv := int64(rng.Intn(30))
				batch.PutStr(fText, r, fmt.Sprintf("%d", tv))
				textVals = append(textVals, float64(tv))
			}
			batch.Times = times
			batch.Rows = blockRows
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
			batch.Reset()
		}
	})

	snap := tbl.Snapshot()
	defer snap.Release()

	qs := []float64{0, 0.25, 0.5, 0.9, 0.95, 0.99, 1}
	checkExpr := func(name string, expr *exec.Expr, want []float64, exact bool, filter *exec.Expr) {
		t.Run(name, func(t *testing.T) {
			aggs := make([]exec.Agg, len(qs))
			for i, q := range qs {
				aggs[i] = exec.Agg{Name: fmt.Sprintf("p%d", i), Func: exec.Percentile, Arg: expr, P: q * 100}
			}
			vals := runSingleRowFloats(t, snap, &exec.Aggregate{
				Input: &exec.Scan{Filter: filter},
				Aggs:  aggs,
			})
			for i, q := range qs {
				assertQuantileClose(t, name, vals[i], want, q, exact)
			}
		})
	}

	filt := exec.Eq(anyOf("flag"), exec.Int(1))
	checkExpr("SmallExact", anyOf("small_exact"), exactVals, true, nil)
	checkExpr("SmallExactFiltered", anyOf("small_exact"), exactFilt, true, filt)
	checkExpr("SmallBucket", anyOf("small_bucket"), bucketVals, false, nil)
	checkExpr("ShiftedPositive", anyOf("shifted"), shiftedVals, false, nil)
	checkExpr("ShiftedPositiveFiltered", anyOf("shifted"), shiftedFilt, false, filt)
	checkExpr("ShiftedCrossZero", anyOf("neg_shift"), negShiftVals, false, nil)
	checkExpr("ComputedCheckedOutliers", exec.Add(anyOf("outlier"), exec.Int(1)), outlierVals, false, nil)
	checkExpr("ComputedCheckedOutliersFiltered", exec.Add(anyOf("outlier"), exec.Int(1)), outlierFilt, false, filt)
	checkExpr("ComputedCheckedBailout", exec.Add(anyOf("bailout"), exec.Int(1)), bailoutVals, false, nil)
	checkExpr("FloatsWithNaNAndNeg", anyOf("flt"), floatVals, false, nil)
	checkExpr("FloatsWithNaNAndNegFiltered", anyOf("flt"), floatFilt, false, filt)
	checkExpr("NumericText", anyOf("txt"), textVals, true, nil)

	// Grouped small int: dense histogram path (12 groups * 32 <= 1024) and fallback path (120 groups * 32 > 1024).
	for _, tc := range []struct {
		name   string
		key    string
		want   map[int64][]float64
		filter *exec.Expr
	}{
		{name: "GroupedSmallDenseHist", key: "g_small", want: grpSmall},
		{name: "GroupedSmallDenseHistFiltered", key: "g_small", want: grpSmallFilt, filter: filt},
		{name: "GroupedManyFallback", key: "g_many", want: grpMany},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := exec.Run(context.Background(), snap, &exec.Aggregate{
				Input: &exec.Scan{Filter: tc.filter},
				Keys:  []exec.Named{{Name: "k", Expr: anyOf(tc.key)}},
				Aggs: []exec.Agg{
					{Name: "p50", Func: exec.Percentile, Arg: anyOf("small_exact"), P: 50},
					{Name: "p95", Func: exec.Percentile, Arg: anyOf("small_exact"), P: 95},
				},
			}, exec.Options{Workers: 2, NoResultReuse: true})
			if err != nil {
				t.Fatal(err)
			}
			if res.Rows != len(tc.want) {
				t.Fatalf("got %d groups, want %d", res.Rows, len(tc.want))
			}
			for row := range res.Rows {
				k := res.Value(row, 0).Int
				assertQuantileClose(t, fmt.Sprintf("%s k=%d p50", tc.name, k), res.Value(row, 1), tc.want[k], 0.50, true)
				assertQuantileClose(t, fmt.Sprintf("%s k=%d p95", tc.name, k), res.Value(row, 2), tc.want[k], 0.95, true)
			}
		})
	}
}

func TestPercentileConstBlockSkipsDecode(t *testing.T) {
	t.Parallel()
	const blockRows = 16384
	tbl := buildPercentileBatchTable(t, func(w *part.Writer) {
		batch := shred.NewBatch(shred.Options{})
		fI := batch.FieldOfString("sev")
		times := make([]int64, blockRows)
		for blk := range 4 {
			for r := range blockRows {
				times[r] = int64(blk*blockRows + r + 1)
				batch.NextRow()
				batch.PutInt(fI, r, int64(blk*4+1))
			}
			batch.Times = times
			batch.Rows = blockRows
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
			batch.Reset()
		}
	})
	snap := tbl.Snapshot()
	defer snap.Release()

	res, err := exec.Run(context.Background(), snap, &exec.Aggregate{
		Input: &exec.Scan{},
		Aggs: []exec.Agg{
			{Name: "p50", Func: exec.Percentile, Arg: anyOf("sev"), P: 50},
			{Name: "p99", Func: exec.Percentile, Arg: anyOf("sev"), P: 99},
		},
	}, exec.Options{Workers: 1, NoResultReuse: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Value(0, 0).Float; got != 9 {
		t.Fatalf("p50=%v, want 9", got)
	}
	if got := res.Value(0, 1).Float; got != 13 {
		t.Fatalf("p99=%v, want 13", got)
	}
}
