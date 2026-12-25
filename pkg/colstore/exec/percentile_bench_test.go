package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

func buildPercentileBenchSnap(b *testing.B) *colstore.Snapshot {
	b.Helper()
	const (
		numParts      = 4
		blocksPerPart = 16
		blockRows     = 16384
	)
	sevs := [...]int64{1, 5, 9, 13, 17, 21}
	statuses := [...]int64{200, 200, 200, 201, 204, 301, 304, 400, 401, 403, 404, 429}
	svcs := make([]string, 16)
	for i := range svcs {
		svcs[i] = fmt.Sprintf("svc-%02d", i)
	}

	var handles []*colstore.Handle
	rng := rand.New(rand.NewSource(42))
	for pIdx := range numParts {
		var buf bytes.Buffer
		w := part.NewWriter(&buf, part.Options{Level: part.LevelFastest})
		batch := shred.NewBatch(shred.Options{})
		fSvc := batch.FieldOfString("svc")
		fSvcSorted := batch.FieldOfString("svc_sorted")
		fFlag := batch.FieldOfString("flag")
		fSevMix := batch.FieldOfString("sev_mix")
		fConstInt := batch.FieldOfString("const_int")
		fConstIntSparse := batch.FieldOfString("const_int_sparse")
		fConstFloat := batch.FieldOfString("const_float")
		fSmallExact := batch.FieldOfString("small_exact")
		fSmallBucket := batch.FieldOfString("small_bucket")
		fStatus := batch.FieldOfString("status")
		fIntRuns := batch.FieldOfString("int_runs")
		fIntDistinct := batch.FieldOfString("int_distinct")
		fFloatRuns := batch.FieldOfString("float_runs")
		fFloatDistinct := batch.FieldOfString("float_distinct")

		times := make([]int64, blockRows)
		for blk := range blocksPerPart {
			baseT := int64(1_700_000_000_000_000) + int64(pIdx*blocksPerPart+blk)*int64(blockRows)*1000
			// ~43% constant blocks matching OTel 1B SeverityNumber ratio (26801 / 62490).
			mixIsConst := (pIdx*blocksPerPart+blk)%7 < 3
			constSev := sevs[(pIdx*blocksPerPart+blk)%len(sevs)]
			constVal := int64(9)
			constF := 42.5

			var runI int64 = 100_000
			var runF = 12.25
			for r := range blockRows {
				times[r] = baseT + int64(r)*1000
				batch.NextRow()
				batch.PutStr(fSvc, r, svcs[r&15])
				batch.PutStr(fSvcSorted, r, svcs[(r*len(svcs))/blockRows])
				batch.PutInt(fFlag, r, int64(r&1))

				if mixIsConst {
					batch.PutInt(fSevMix, r, constSev)
				} else {
					batch.PutInt(fSevMix, r, sevs[rng.Intn(len(sevs))])
				}
				batch.PutInt(fConstInt, r, constVal)
				if r&1 == 0 {
					batch.PutInt(fConstIntSparse, r, constVal)
				}
				batch.PutFloat(fConstFloat, r, constF)
				batch.PutInt(fSmallExact, r, int64(rng.Intn(24)))
				batch.PutInt(fSmallBucket, r, int64(rng.Intn(200)))
				batch.PutInt(fStatus, r, statuses[rng.Intn(len(statuses))])

				if r&31 == 0 {
					runI = 100_000 + int64(rng.Intn(1000))
					runF = 10.0 + float64(rng.Intn(1000))*0.125
				}
				batch.PutInt(fIntRuns, r, runI)
				batch.PutInt(fIntDistinct, r, 1000+int64(rng.Intn(1_000_000)))
				batch.PutFloat(fFloatRuns, r, runF)
				batch.PutFloat(fFloatDistinct, r, math.Exp(rng.NormFloat64()))
			}
			batch.Times = times
			batch.Rows = blockRows
			if err := w.WriteBatch(batch); err != nil {
				b.Fatal(err)
			}
			batch.Reset()
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
		p, err := part.Open(buf.Bytes())
		if err != nil {
			b.Fatal(err)
		}
		handles = append(handles, colstore.NewHandle(p, nil))
	}
	tbl := colstore.NewTable()
	b.Cleanup(tbl.Close)
	if err := tbl.Apply(handles, nil); err != nil {
		b.Fatal(err)
	}
	snap := tbl.Snapshot()
	b.Cleanup(snap.Release)

	return snap
}

func BenchmarkPercentileSketch(b *testing.B) {
	snap := buildPercentileBenchSnap(b)
	ctx := context.Background()
	opts := exec.Options{Workers: 1, NoResultReuse: true}

	p50p95p99 := func(col string) []exec.Agg {
		e := anyOf(col)
		return []exec.Agg{
			{Name: "p50", Func: exec.Percentile, Arg: e, P: 50},
			{Name: "p95", Func: exec.Percentile, Arg: e, P: 95},
			{Name: "p99", Func: exec.Percentile, Arg: e, P: 99},
		}
	}

	cases := []struct {
		name string
		plan *exec.Aggregate
	}{
		{
			name: "OTelMix_Ungrouped",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs:  p50p95p99("sev_mix"),
			},
		},
		{
			name: "OTelMix_Filtered50pct",
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.Eq(anyOf("flag"), exec.Int(1))},
				Aggs:  p50p95p99("sev_mix"),
			},
		},
		{
			name: "OTelMix_GroupedInterleaved",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{{Name: "svc", Expr: anyOf("svc")}},
				Aggs:  p50p95p99("sev_mix"),
			},
		},
		{
			name: "ConstInt_Ungrouped",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs:  p50p95p99("const_int"),
			},
		},
		{
			name: "ConstInt_Sparse_Ungrouped",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs:  p50p95p99("const_int_sparse"),
			},
		},
		{
			name: "ConstInt_Grouped",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{{Name: "svc", Expr: anyOf("svc")}},
				Aggs:  p50p95p99("const_int"),
			},
		},
		{
			name: "ConstFloat_Ungrouped",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs:  p50p95p99("const_float"),
			},
		},
		{
			name: "ConstFloat_Grouped",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{{Name: "svc", Expr: anyOf("svc")}},
				Aggs:  p50p95p99("const_float"),
			},
		},
		{
			name: "SmallInt_ExactMode",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs:  p50p95p99("small_exact"),
			},
		},
		{
			name: "SmallInt_BucketMode",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs:  p50p95p99("small_bucket"),
			},
		},
		{
			name: "SmallInt_Shifted",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs:  p50p95p99("status"),
			},
		},
		{
			name: "SmallInt_ComputedExpr",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs: []exec.Agg{
					{Name: "p95", Func: exec.Percentile, Arg: exec.Add(anyOf("small_exact"), exec.Int(1)), P: 95},
				},
			},
		},
		{
			name: "GeneralInt_EqualRuns",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs:  p50p95p99("int_runs"),
			},
		},
		{
			name: "GeneralInt_Distinct",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs:  p50p95p99("int_distinct"),
			},
		},
		{
			name: "GeneralFloat_EqualRuns",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs:  p50p95p99("float_runs"),
			},
		},
		{
			name: "GeneralFloat_Distinct",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs:  p50p95p99("float_distinct"),
			},
		},
		{
			name: "GeneralFloat_GroupedRuns",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{{Name: "svc_sorted", Expr: anyOf("svc_sorted")}},
				Aggs:  p50p95p99("float_runs"),
			},
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				res, err := exec.Run(ctx, snap, tc.plan, opts)
				if err != nil {
					b.Fatal(err)
				}
				if res.Rows == 0 {
					b.Fatal("empty result")
				}
			}
		})
	}
}
