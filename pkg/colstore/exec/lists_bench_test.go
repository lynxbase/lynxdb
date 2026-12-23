package exec_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func buildIssue250BenchDocs(blockRows int) [][]byte {
	// 8 blocks of blockRows rows covering the OTel Q01 workload shapes:
	// - blocks 0-1: unpaged encDict (< 16 KiB templates) WITH "error"
	// - blocks 2-3: unpaged encDict (< 16 KiB templates) WITHOUT "error" while SeverityText="ERROR"
	// - blocks 4-5: uniform-length packed encDict (flagPaged==0) WITH "error"
	// - blocks 6-7: paged encFlat with "error" in 2 rows tied with thousands of 1-row hex/digit tokens
	const numBlocks = 8
	docs := make([][]byte, numBlocks*blockRows)
	for i := range docs {
		blk := i / blockRows
		in := i % blockRows
		tpl := in % 60
		sev := []string{"INFO", "INFO", "WARN", "ERROR"}[i%4]
		var body string
		switch blk {
		case 0, 1:
			if tpl < 6 {
				body = fmt.Sprintf("gateway upstream error handling checkout request template %02d shard %02d path /api/v1/orders/%02d", tpl, tpl%8, tpl)
			} else {
				body = fmt.Sprintf("gateway upstream completed checkout request template %02d shard %02d path /api/v1/orders/%02d", tpl, tpl%8, tpl)
			}
		case 2, 3:
			body = fmt.Sprintf("gateway health probe succeeded cleanly template %02d shard %02d path /api/v1/health/%02d", tpl, tpl%8, tpl)
		case 4, 5:
			if tpl < 6 {
				body = fmt.Sprintf("evt-error-checkout-timeout-worker-%02d-region-eu-west-01-shard-%02d", tpl, tpl%8)
			} else {
				body = fmt.Sprintf("evt-okmsg-checkout-success-worker-%02d-region-eu-west-01-shard-%02d", tpl, tpl%8)
			}
		default:
			if in == 137 || in == 4091 {
				body = fmt.Sprintf("service request error tok%06x val%06d hex%08x", i*17+3, i, uint32(i)*2654435761)
			} else {
				body = fmt.Sprintf("service request ok tok%06x val%06d hex%08x", i*17+3, i, uint32(i)*2654435761)
			}
		}
		docs[i] = []byte(fmt.Sprintf(
			`{"ts":%d,"TraceId":"%016x%016x","SpanId":"%016x","ServiceName":"svc-%02d","SeverityText":"%s","Body":%q}`,
			1_700_000_000_000_000+int64(i)*1000,
			uint64(i+1)*0x9e3779b97f4a7c15, uint64(i+7)*0xbf58476d1ce4e5b9,
			uint64(i+3)*0x94d049bb133111eb,
			blk, sev, body,
		))
	}

	return docs
}

func snapshotDiskBytes(snap *colstore.Snapshot) int64 {
	var total int64
	for _, h := range snap.Parts() {
		total += int64(h.Part.Size())
	}

	return total
}

// BenchmarkWordCountUnpagedDictAndSingletons measures Q01-style ungrouped
// word counts across unpaged compact dicts, packed dicts, 1-2 row singleton
// ties, cross-column SeverityText bleed, and unindexed counted dicts.
func BenchmarkWordCountUnpagedDictAndSingletons(b *testing.B) {
	const blockRows = 16384
	docs := buildIssue250BenchDocs(blockRows)
	indexedSnap := buildOrBenchSnap(b, docs, part.Options{}, blockRows)
	unindexedSnap := buildOrBenchSnap(b, docs[:2*blockRows], part.Options{NoWordIndex: true}, blockRows)

	q01 := &exec.Aggregate{
		Input: &exec.Scan{Filter: exec.Match(anyOf("Body"), tokenfilter.Word("error").IgnoreCase())},
		Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
	}
	sevCount := &exec.Aggregate{
		Input: &exec.Scan{Filter: exec.Match(anyOf("SeverityText"), tokenfilter.Word("error").IgnoreCase())},
		Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
	}

	runCase := func(b *testing.B, snap *colstore.Snapshot, plan exec.Node, forgetful bool) {
		b.Helper()
		diskB := snapshotDiskBytes(snap)
		// Warm up once to verify result and capture steady-state stats.
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4, Forgetful: forgetful})
		if err != nil {
			b.Fatal(err)
		}
		want := res.Value(0, 0).Int
		b.ReportAllocs()
		cpuBefore := cpuTime()
		var last exec.Stats
		b.ResetTimer()
		for b.Loop() {
			r, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4, Forgetful: forgetful})
			if err != nil {
				b.Fatal(err)
			}
			if r.Value(0, 0).Int != want {
				b.Fatalf("count=%d, want %d", r.Value(0, 0).Int, want)
			}
			last = r.Stats
		}
		b.StopTimer()
		cpuDelta := cpuTime() - cpuBefore
		b.ReportMetric(float64(cpuDelta.Nanoseconds())/float64(b.N), "cpu-ns/op")
		b.ReportMetric(float64(diskB), "disk-B")
		b.ReportMetric(float64(last.HeldBytes), "held-B")
		b.ReportMetric(float64(last.CountedByDirectory), "dir-blks")
		b.ReportMetric(float64(last.WordsByText), "text-blks")
		b.ReportMetric(float64(last.SkippedByToken), "skip-tok")
	}

	b.Run("Q01_cold", func(b *testing.B) {
		runCase(b, indexedSnap, q01, true)
	})
	b.Run("Q01_hot", func(b *testing.B) {
		runCase(b, indexedSnap, q01, false)
	})
	b.Run("DecodeCounts_unindexed_Body", func(b *testing.B) {
		runCase(b, unindexedSnap, q01, true)
	})
	b.Run("DecodeCounts_SeverityText", func(b *testing.B) {
		runCase(b, indexedSnap, sevCount, true)
	})
}

// BenchmarkCollidingWordSearch measures count and filtered-projection queries
// on a column where a frequent word shares its token hash with an injected
// colliding word in every block.
func BenchmarkCollidingWordSearch(b *testing.B) {
	const (
		numBlocks = 4
		blockRows = 16384
	)
	docs := make([][]byte, numBlocks*blockRows)
	for i := range docs {
		extra := ""
		switch {
		case i%blockRows == blockRows-1:
			extra = collideB
		case i%16 == 0:
			extra = collideA
		}
		docs[i] = []byte(fmt.Sprintf(
			`{"ts":%d,"Body":"gateway request processed shard=%d seq=%08x trace=%016x %s"}`,
			1_700_000_000_000_000+int64(i)*1000,
			i%32, uint32(i)*2654435761, uint64(i+1)*0x9e3779b97f4a7c15, extra,
		))
	}
	snap := buildOrBenchSnap(b, docs, part.Options{}, blockRows)
	diskB := snapshotDiskBytes(snap)

	wordMatch := exec.Match(anyOf("Body"), tokenfilter.Word(collideA).IgnoreCase())
	countPlan := &exec.Aggregate{
		Input: &exec.Scan{Filter: wordMatch},
		Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
	}
	filterPlan := &exec.Project{
		Input: &exec.Scan{Filter: wordMatch},
		Exprs: []exec.Named{named("ts", num("ts"))},
	}

	runPlan := func(b *testing.B, plan exec.Node, check func(*exec.Result)) {
		b.Helper()
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4})
		if err != nil {
			b.Fatal(err)
		}
		check(res)
		b.ReportAllocs()
		cpuBefore := cpuTime()
		var last exec.Stats
		b.ResetTimer()
		for b.Loop() {
			r, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4})
			if err != nil {
				b.Fatal(err)
			}
			check(r)
			last = r.Stats
		}
		b.StopTimer()
		cpuDelta := cpuTime() - cpuBefore
		b.ReportMetric(float64(cpuDelta.Nanoseconds())/float64(b.N), "cpu-ns/op")
		b.ReportMetric(float64(diskB), "disk-B")
		b.ReportMetric(float64(last.CountedByDirectory), "dir-blks")
		b.ReportMetric(float64(last.WordsByList), "list-blks")
		b.ReportMetric(float64(last.WordsByText), "text-blks")
	}

	b.Run("count", func(b *testing.B) {
		runPlan(b, countPlan, func(r *exec.Result) {
			if r.Value(0, 0).Int != numBlocks*blockRows/16 {
				b.Fatalf("count=%d, want %d", r.Value(0, 0).Int, numBlocks*blockRows/16)
			}
		})
	})
	b.Run("filter_rows", func(b *testing.B) {
		runPlan(b, filterPlan, func(r *exec.Result) {
			if r.Rows != numBlocks*blockRows/16 {
				b.Fatalf("rows=%d, want %d", r.Rows, numBlocks*blockRows/16)
			}
		})
	})
}
