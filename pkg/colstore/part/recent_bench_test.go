package part

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/internal/benchdata"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

func BenchmarkRecentBuild(b *testing.B) {
	const blockRows = 16384
	for _, blocks := range []int{1, 8, 32} {
		rows := blocks * blockRows
		g := benchdata.New(1, max(rows/8, 1))
		lines := g.Append(nil, rows)
		all := shred.NewBatch(shred.Options{TimeField: "time_us"})
		if errs, _ := all.AddNDJSON(lines, 0, shred.Intake{}, nil); len(errs) > 0 {
			b.Fatal(errs[0])
		}
		all.SortBy(blueskyKey)
		batches := make([]*shred.Batch, 0, blocks)
		for from := 0; from < all.Rows; from += blockRows {
			blk := shred.NewBatch(shred.Options{})
			all.CopyRows(blk, from, min(from+blockRows, all.Rows))
			batches = append(batches, blk)
		}

		// Build one base part once for the post-Close RecentSuffix benchmark.
		var base bytes.Buffer
		bw := NewWriter(&base, Options{Ordered: true, SortKey: blueskyKey})
		for _, blk := range batches {
			if err := bw.WriteBatch(blk); err != nil {
				b.Fatal(err)
			}
		}
		if err := bw.Close(); err != nil {
			b.Fatal(err)
		}
		baseBytes := base.Bytes()

		b.Run(fmt.Sprintf("blocks=%d/RecentSuffix", blocks), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				p, err := Open(baseBytes)
				if err != nil {
					b.Fatal(err)
				}
				_, tail, err := p.RecentSuffix()
				if err != nil || len(tail) == 0 {
					b.Fatalf("RecentSuffix: len=%d err=%v", len(tail), err)
				}
			}
		})

		b.Run(fmt.Sprintf("blocks=%d/OnlineTracker", blocks), func(b *testing.B) {
			b.ReportAllocs()
			var dummy bytes.Buffer
			w := NewWriter(&dummy, Options{Ordered: true, SortKey: blueskyKey})
			for _, blk := range batches {
				for _, c := range blk.Columns() {
					if c.Count > 0 {
						w.pathID(c.Path)
					}
				}
			}
			w.rows = uint64(rows)
			maxTs := make([]int64, len(batches))
			for i, blk := range batches {
				for _, ts := range blk.Times {
					if ts > maxTs[i] {
						maxTs[i] = ts
					}
				}
			}
			b.ResetTimer()
			for b.Loop() {
				rt := recentTrackerPool.Get()
				for i, blk := range batches {
					if err := rt.observeBatch(w, blk, int32(i), maxTs[i]); err != nil {
						b.Fatal(err)
					}
				}
				payload, _, fallback, err := rt.encode(w)
				if err != nil || fallback || len(payload) == 0 {
					b.Fatalf("encode: len=%d fallback=%v err=%v", len(payload), fallback, err)
				}
				recentTrackerPool.Put(rt)
			}
			_ = w.Close()
		})
	}
}
