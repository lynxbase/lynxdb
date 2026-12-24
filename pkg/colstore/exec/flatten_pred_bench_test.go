package exec_test

import (
	"context"
	"fmt"
	"math/rand"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func buildFlattenBenchDocs(numBlocks, blockRows int) [][]byte {
	r := rand.New(rand.NewSource(249))
	services := []string{"frontend", "checkout", "payment", "inventory", "shipping", "search", "auth", "billing"}
	filler := []string{"alpha", "beta", "gamma", "delta", "service", "worker", "status", "handler", "request", "cache"}
	docs := make([][]byte, numBlocks*blockRows)
	for i := range docs {
		blk := i / blockRows
		in := i % blockRows
		svc := services[in%len(services)]
		if blk%3 == 0 {
			svc = "frontend"
		}
		extra := ""
		if in%10 == 0 {
			extra += " error"
		}
		if in%12 == 0 {
			extra += " timeout"
		}
		if in%20 == 0 {
			extra += " failed"
		}
		body := fmt.Sprintf("%s %s %s %s request %016x payload %08x%s",
			filler[r.Intn(len(filler))], filler[r.Intn(len(filler))],
			filler[r.Intn(len(filler))], filler[r.Intn(len(filler))],
			r.Uint64(), r.Uint32(), extra)
		// Spread timestamps across [1_700_000_000_000_000, +16384*1000) per block
		// so a mid-block window cuts every block when desired.
		ts := int64(1_700_000_000_000_000) + int64(in)*1000 + int64(blk)
		traceID := fmt.Sprintf("%016x%016x", uint64(i%5000+1)*0x9e3779b97f4a7c15, uint64(i%5000+7)*0xbf58476d1ce4e5b9)
		docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"TraceId":%q,"Body":%q}`, ts, svc, traceID, body))
	}

	return docs
}

// BenchmarkFlattenPred measures nested AND/OR filters produced when scan time
// bounds combine with multi-clause where filters, nested word conjunctions,
// nested word disjunctions, and time-bounded fused dc(X) semi-joins.
func BenchmarkFlattenPred(b *testing.B) {
	const (
		blockRows = 16384
		numBlocks = 8
	)
	docs := buildFlattenBenchDocs(numBlocks, blockRows)
	indexedSnap := buildOrBenchSnap(b, docs, part.Options{}, blockRows)
	unindexedSnap := buildOrBenchSnap(b, docs, part.Options{NoWordIndex: true}, blockRows)

	word := func(w string) *exec.Expr { return exec.Match(anyOf("Body"), tokenfilter.Word(w).IgnoreCase()) }
	const (
		// shred parses 16-digit timestamps as microseconds and scales to nanoseconds.
		tMinUs = int64(1_700_000_000_000_000)
		tMin   = tMinUs * 1000
		tMax   = (tMinUs + int64(blockRows)*1000 + int64(numBlocks)) * 1000
		tMid   = (tMinUs + int64(blockRows/2)*1000) * 1000
	)
	fullLo, fullHi := exec.Ge(exec.Time(), exec.Int(tMin)), exec.Lt(exec.Time(), exec.Int(tMax))
	fullLe := exec.Le(exec.Time(), exec.Int(tMax))
	cutLo, cutHi := exec.Ge(exec.Time(), exec.Int(tMin)), exec.Lt(exec.Time(), exec.Int(tMid))
	cutLe := exec.Le(exec.Time(), exec.Int(tMid))
	svcFrontend := exec.Eq(anyOf("ServiceName"), exec.Str("frontend"))

	traceVS := exec.NewValueSet(nil, "bench")
	b.Cleanup(traceVS.Release)
	vsw := traceVS.NewWriter(context.Background(), 0)
	for i := range 256 {
		key := fmt.Sprintf("%016x%016x", uint64(i+1)*0x9e3779b97f4a7c15, uint64(i+7)*0xbf58476d1ce4e5b9)
		if err := vsw.AddBytes([]byte(key)); err != nil {
			b.Fatal(err)
		}
	}
	if err := vsw.Flush(); err != nil {
		b.Fatal(err)
	}
	if err := traceVS.Freeze(context.Background()); err != nil {
		b.Fatal(err)
	}

	cases := []struct {
		name string
		snap *colstore.Snapshot
		plan exec.Node
	}{
		{
			// Q30 shape: scan time bounds wrapping (match AND _time BETWEEN ...).
			name: "q30_full_range_dir_count",
			snap: indexedSnap,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.And(fullLo, fullHi, exec.And(word("error"), fullLo, fullLe))},
				Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
			},
		},
		{
			// Q30 shape where the time range cuts every block.
			name: "q30_partial_time_cut",
			snap: indexedSnap,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.And(cutLo, cutHi, exec.And(word("error"), cutLo, cutLe))},
				Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
			},
		},
		{
			// Scan time bounds wrapping (ServiceName='frontend' AND match(Body, 'error')) on unindexed text.
			name: "nested_and_cost_order_unindexed",
			snap: unindexedSnap,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.And(cutLo, cutHi, exec.And(svcFrontend, word("error")))},
				Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
			},
		},
		{
			// Nested two-word AND separated across outer/inner OpAnd.
			name: "nested_and_two_listed_words",
			snap: indexedSnap,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.And(fullLo, fullHi, word("error"), exec.And(word("timeout"), svcFrontend))},
				Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
			},
		},
		{
			// Nested 3-word OR: Or(Or(w1, w2), w3) on unindexed text.
			name: "nested_or_three_words_unindexed",
			snap: unindexedSnap,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.Or(exec.Or(word("error"), word("timeout")), word("failed"))},
				Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
			},
		},
		{
			// Time-bounded fused dc(TraceId) with InSet inside nested OpAnd.
			name: "nested_and_fused_dc_with_time",
			snap: indexedSnap,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.And(fullLo, fullHi, exec.And(exec.InSet(anyOf("TraceId"), traceVS), svcFrontend))},
				Aggs:  []exec.Agg{{Name: "dc", Func: exec.CountDistinct, Arg: anyOf("TraceId")}},
			},
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			diskB := snapshotDiskBytes(tc.snap)
			res, err := exec.Run(context.Background(), tc.snap, tc.plan, exec.Options{Workers: 1, Forgetful: true})
			if err != nil {
				b.Fatal(err)
			}
			want := res.Value(0, 0).Int
			if want == 0 {
				b.Fatalf("expected non-zero result, got 0 (stats=%+v)", res.Stats)
			}
			b.ReportAllocs()
			cpuBefore := cpuTime()
			var last exec.Stats
			b.ResetTimer()
			for b.Loop() {
				r, err := exec.Run(context.Background(), tc.snap, tc.plan, exec.Options{Workers: 1, Forgetful: true})
				if err != nil {
					b.Fatal(err)
				}
				if r.Value(0, 0).Int != want {
					b.Fatalf("got %d, want %d", r.Value(0, 0).Int, want)
				}
				last = r.Stats
			}
			b.StopTimer()
			cpuDelta := cpuTime() - cpuBefore
			b.ReportMetric(float64(cpuDelta.Nanoseconds())/float64(b.N), "cpu-ns/op")
			b.ReportMetric(float64(diskB), "disk-B")
			b.ReportMetric(float64(last.HeldBytes), "held-B")
			b.ReportMetric(float64(last.CountedByDirectory), "dir-blks")
			b.ReportMetric(float64(last.WordsByList), "list-blks")
			b.ReportMetric(float64(last.WordsByText), "text-blks")
		})
	}
}
