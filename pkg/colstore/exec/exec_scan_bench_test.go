package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildExecScanBenchSnap(b *testing.B, numParts, blocksPerPart, blockRows int) *colstore.Snapshot {
	b.Helper()
	const (
		oneMin = int64(time.Minute)
		baseNS = int64(1_700_000_000) * int64(time.Second)
	)
	var handles []*colstore.Handle
	for pIdx := range numParts {
		var buf bytes.Buffer
		w := part.NewWriter(&buf, part.Options{
			SortKey: []string{"ServiceName"},
			Level:   part.LevelFastest,
		})
		batch := shred.NewBatch(shred.Options{})
		svc := fmt.Sprintf("svc-%02d", pIdx)
		for blk := range blocksPerPart {
			blkStart := baseNS + int64(blk)*oneMin
			for r := range blockRows {
				ts := blkStart + int64(r)*int64(time.Millisecond)
				body := "gateway upstream completed request cleanly"
				if blk%16 == 0 && r == 0 {
					body = "payment processor authorized checkout transaction"
				}
				doc := fmt.Sprintf(`{"ServiceName":%q,"Body":%q,"n":%d}`, svc, body, blk*blockRows+r)
				if err := batch.AddJSON([]byte(doc), ts); err != nil {
					b.Fatal(err)
				}
			}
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
	b.Cleanup(func() { tbl.Close() })
	if err := tbl.Apply(handles, nil); err != nil {
		b.Fatal(err)
	}
	snap := tbl.Snapshot()
	b.Cleanup(snap.Release)
	return snap
}

func BenchmarkExecScanContention(b *testing.B) {
	const (
		numParts      = 8
		blocksPerPart = 1024
		blockRows     = 8
	)
	snap := buildExecScanBenchSnap(b, numParts, blocksPerPart, blockRows)
	ctx := context.Background()
	workerCounts := []int{1, 4, 8, 16}

	// LS19-like: timechart span=1m count() by ServiceName over 8,192 blocks.
	b.Run("TimechartCountByService", func(b *testing.B) {
		plan := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys: []exec.Named{
				{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(int64(time.Minute)))},
				{Name: "ServiceName", Expr: anyOf("ServiceName")},
			},
			Aggs: []exec.Agg{{Name: "cnt", Func: exec.Count}},
		}
		for _, w := range workerCounts {
			b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
				opts := exec.Options{Workers: w, NoResultReuse: true}
				b.ReportAllocs()
				for b.Loop() {
					res, err := exec.Run(ctx, snap, plan, opts)
					if err != nil {
						b.Fatal(err)
					}
					if res.Rows == 0 {
						b.Fatal("expected rows")
					}
				}
			})
		}
	})

	// Q02-like: directory-counted word scan over 8,192 blocks.
	b.Run("MatchPaymentCount", func(b *testing.B) {
		plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.Match(anyOf("Body"), tokenfilter.Word("payment").IgnoreCase())},
			Aggs:  []exec.Agg{{Name: "cnt", Func: exec.Count}},
		}
		for _, w := range workerCounts {
			b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
				opts := exec.Options{Workers: w, Forgetful: true, NoResultReuse: true}
				b.ReportAllocs()
				for b.Loop() {
					res, err := exec.Run(ctx, snap, plan, opts)
					if err != nil {
						b.Fatal(err)
					}
					if res.Rows != 1 {
						b.Fatalf("rows = %d, want 1", res.Rows)
					}
				}
			})
		}
	})

	// Empty-block Misses marking: every block passes scan admission and
	// evaluates to 0 rows via block stats, calling execution.empty on every
	// block with a fresh condition each iteration.
	b.Run("EmptyBlocksMisses", func(b *testing.B) {
		var iter int64
		for _, w := range workerCounts {
			b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
				opts := exec.Options{Workers: w, NoResultReuse: true}
				b.ReportAllocs()
				for b.Loop() {
					iter++
					plan := &exec.Aggregate{
						Input: &exec.Scan{
							Filter: exec.Gt(exec.Col("n", vec.KindInt), exec.Int(10_000_000+iter)),
						},
						Aggs: []exec.Agg{{Name: "cnt", Func: exec.Count}},
					}
					res, err := exec.Run(ctx, snap, plan, opts)
					if err != nil {
						b.Fatal(err)
					}
					if res.Stats.SkippedByStats != numParts*blocksPerPart {
						b.Fatalf("skippedByStats = %d, want %d", res.Stats.SkippedByStats, numParts*blocksPerPart)
					}
				}
			})
		}
	})
}
