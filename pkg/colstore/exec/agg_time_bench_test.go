package exec_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func buildBlockConstBenchSnap(b *testing.B, blockRows, numBlocks int, straddleAll bool) *colstore.Snapshot {
	b.Helper()
	s, err := colstore.OpenStore(b.TempDir(), colstore.StoreOptions{
		SortKey:       []string{"ServiceName"},
		TimeFields:    []string{"ts"},
		Partition:     366 * 24 * time.Hour,
		BlockRows:     blockRows,
		MergeFanIn:    -1,
		FlushInterval: -1,
		FlushLevel:    part.LevelFastest,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { s.Close() })

	// Base aligned to a 1-hour boundary (microseconds for JSON ts).
	const baseUS = int64(1_700_002_800_000_000)
	orWords := []string{"timeout", "connection", "refused", "reset", "closed", "abort", "error", "failed"}
	var lines []byte
	for blk := 0; blk < numBlocks; blk++ {
		svc := fmt.Sprintf("svc-%02d", blk)
		lines = lines[:0]
		// Every 4th block (or every block when straddleAll) crosses a 1-minute boundary;
		// block 7 and 15 cross a 1-hour boundary.
		var blkStartUS, stepUS int64
		switch {
		case straddleAll:
			blkStartUS = baseUS + int64(blk)*60_000_000 + 30_000_000
			stepUS = 4_000 // ~65s span across 16384 rows -> straddles 2-3 minute buckets
		case blk%4 == 3:
			blkStartUS = baseUS + int64(blk/4)*3_600_000_000 + 3_570_000_000
			stepUS = 4_000 // straddles both 1m and 1h boundaries
		default:
			blkStartUS = baseUS + int64(blk/4)*3_600_000_000 + int64(blk%4)*60_000_000 + 1_000_000
			stepUS = 1_000 // ~16.4s span -> strictly inside one 1m and 1h bucket
		}
		for i := 0; i < blockRows; i++ {
			ts := blkStartUS + int64(i)*stepUS
			tpl := i % 64
			var body string
			switch {
			case tpl == 0:
				body = fmt.Sprintf("checkout error failed to charge card for order tpl%02d shard%02d", tpl, i%8)
			case tpl < 6:
				body = fmt.Sprintf("gateway upstream error handling request tpl%02d shard%02d", tpl, i%8)
			case tpl < 10 && blk%2 == 0:
				body = fmt.Sprintf("gateway upstream failed handling request tpl%02d shard%02d", tpl, i%8)
			case tpl == 11 && blk%3 == 0:
				w := orWords[blk%len(orWords)]
				body = fmt.Sprintf("upstream %s on backend pool tpl%02d shard%02d", w, tpl, i%8)
			default:
				body = fmt.Sprintf("gateway upstream completed request cleanly tpl%02d shard%02d", tpl, i%8)
			}
			lines = fmt.Appendf(lines, `{"ts":%d,"ServiceName":%q,"Body":%q}`+"\n", ts, svc, body)
		}
		if _, err := s.Append(lines); err != nil {
			b.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			b.Fatal(err)
		}
	}
	if err := s.Compact(); err != nil {
		b.Fatal(err)
	}
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(snap.Release)

	return snap
}

func BenchmarkBlockConstGroupCount(b *testing.B) {
	const (
		blockRows = 16384
		numBlocks = 16
	)
	snap := buildBlockConstBenchSnap(b, blockRows, numBlocks, false)
	straddleSnap := buildBlockConstBenchSnap(b, blockRows, numBlocks, true)

	const (
		oneMin  = int64(time.Minute)
		oneHour = int64(time.Hour)
	)
	bodyCol := anyOf("Body")
	svcCol := anyOf("ServiceName")
	word := func(w string) *exec.Expr { return exec.Match(bodyCol, tokenfilter.Word(w).IgnoreCase()) }

	cases := []struct {
		name string
		snap *colstore.Snapshot
		plan exec.Node
	}{
		{
			name: "Q61_error_by_1m",
			snap: snap,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: word("error")},
				Keys:  []exec.Named{{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(oneMin))}},
				Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name: "Q62_error_or_failed_by_svc",
			snap: snap,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.Or(word("error"), word("failed"))},
				Keys:  []exec.Named{{Name: "ServiceName", Expr: svcCol}},
				Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name: "Q63_phrase_by_1m",
			snap: snap,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.Match(bodyCol, tokenfilter.Phrase("failed to charge", 0).IgnoreCase())},
				Keys:  []exec.Named{{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(oneMin))}},
				Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name: "Q64_or8_by_1h",
			snap: snap,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.Or(
					word("timeout"), word("connection"), word("refused"), word("reset"),
					word("closed"), word("abort"), word("error"), word("failed"),
				)},
				Keys: []exec.Named{{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(oneHour))}},
				Aggs: []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name: "error_by_svc_and_1m",
			snap: snap,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: word("error")},
				Keys: []exec.Named{
					{Name: "ServiceName", Expr: svcCol},
					{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(oneMin))},
				},
				Aggs: []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
		{
			name: "OpBin_straddle_1m",
			snap: straddleSnap,
			plan: &exec.Aggregate{
				Input: &exec.Scan{Filter: word("error")},
				Keys:  []exec.Named{{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(oneMin))}},
				Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
			},
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			var raBytes atomic.Int64
			for _, h := range tc.snap.Parts() {
				h.Part.SetReadAhead(func(_, n int) { raBytes.Add(int64(n)) })
				h.Part.ForgetReadAhead()
			}
			raBytes.Store(0)
			coldRes, err := exec.Run(context.Background(), tc.snap, tc.plan, exec.Options{Workers: 4, Forgetful: true})
			if err != nil {
				b.Fatal(err)
			}
			coldRA := raBytes.Load()
			for _, h := range tc.snap.Parts() {
				h.Part.SetReadAhead(nil)
			}
			wantRows := coldRes.Rows

			b.ReportAllocs()
			cpuBefore := cpuTime()
			var last exec.Stats
			b.ResetTimer()
			for b.Loop() {
				r, err := exec.Run(context.Background(), tc.snap, tc.plan, exec.Options{Workers: 4, Forgetful: true})
				if err != nil {
					b.Fatal(err)
				}
				if r.Rows != wantRows {
					b.Fatalf("rows=%d, want %d", r.Rows, wantRows)
				}
				last = r.Stats
			}
			b.StopTimer()
			cpuDelta := cpuTime() - cpuBefore
			b.ReportMetric(float64(cpuDelta.Nanoseconds())/float64(b.N), "cpu-ns/op")
			b.ReportMetric(float64(coldRA), "ra-B")
			b.ReportMetric(float64(last.HeldBytes), "held-B")
			b.ReportMetric(float64(last.CountedByDirectory), "dir-blks")
		})
	}
}
