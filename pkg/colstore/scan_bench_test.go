package colstore

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func buildScanContentionSnapshot(b *testing.B, numParts, blocksPerPart, blockRows int) *Snapshot {
	b.Helper()
	const (
		oneMin  = int64(60_000_000_000)
		baseNS  = int64(1_700_000_000) * 1_000_000_000
		gapSpan = int64(10_000_000_000)
	)
	var handles []*Handle
	for pIdx := range numParts {
		var buf bytes.Buffer
		w := part.NewWriter(&buf, part.Options{Level: part.LevelFastest})
		batch := shred.NewBatch(shred.Options{})
		svc := fmt.Sprintf("svc-%02d", pIdx)
		for blk := range blocksPerPart {
			blkStart := baseNS + int64(pIdx*blocksPerPart+blk)*oneMin
			for r := range blockRows {
				ts := blkStart + int64(r)*1_000_000
				if r >= blockRows/2 {
					// Leave a time gap in the middle of each block so a
					// range inside the gap exercises NoneWithin / late counts.
					ts += gapSpan
				}
				body := "gateway upstream request completed cleanly"
				if blk%32 == 0 && r == 0 {
					body = "payment gateway charge succeeded for order"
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
		handles = append(handles, NewHandle(p, nil))
	}
	tbl := NewTable()
	b.Cleanup(func() { tbl.Close() })
	if err := tbl.Apply(handles, nil); err != nil {
		b.Fatal(err)
	}
	snap := tbl.Snapshot()
	b.Cleanup(snap.Release)
	return snap
}

func BenchmarkScanContention(b *testing.B) {
	const (
		numParts      = 8
		blocksPerPart = 1024
		blockRows     = 8
	)
	snap := buildScanContentionSnapshot(b, numParts, blocksPerPart, blockRows)
	ctx := context.Background()
	workerCounts := []int{1, 4, 8, 16}

	b.Run("OpenAll", func(b *testing.B) {
		for _, w := range workerCounts {
			b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
				opts := ScanOptions{Workers: w}
				b.ReportAllocs()
				for b.Loop() {
					st, err := snap.Scan(ctx, opts, func(_ int, _ *part.Part, _ *part.Block) error {
						return nil
					})
					if err != nil {
						b.Fatal(err)
					}
					if st.Blocks != numParts*blocksPerPart {
						b.Fatalf("blocks = %d, want %d", st.Blocks, numParts*blocksPerPart)
					}
				}
			})
		}
	})

	b.Run("SkipByToken", func(b *testing.B) {
		hashes := tokenfilter.AppendHashesLongestFirst(nil, []byte("payment"))
		for _, w := range workerCounts {
			b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
				opts := ScanOptions{
					Workers: w,
					ColumnTokens: []ColumnTokens{{
						Path:   "Body",
						Hashes: hashes,
					}},
				}
				b.ReportAllocs()
				for b.Loop() {
					st, err := snap.Scan(ctx, opts, func(_ int, _ *part.Part, _ *part.Block) error {
						return nil
					})
					if err != nil {
						b.Fatal(err)
					}
					if st.Blocks == 0 || st.SkippedByToken == 0 {
						b.Fatalf("unexpected stats: %+v", st)
					}
				}
			})
		}
	})

	b.Run("SkipByTimeCut", func(b *testing.B) {
		// Construct a snapshot where every block spans [0, 10m] with rows
		// only at 0 and 10m, and scan [2m, 8m] so every block straddles
		// the range and hits p.NoneWithin -> late counter.
		const (
			tParts  = 4
			tBlocks = 1024
			oneMin  = int64(60_000_000_000)
		)
		var handles []*Handle
		for range tParts {
			var buf bytes.Buffer
			w := part.NewWriter(&buf, part.Options{Level: part.LevelFastest})
			batch := shred.NewBatch(shred.Options{})
			for blk := range tBlocks {
				if err := batch.AddJSON([]byte(`{"k":"a"}`), 0); err != nil {
					b.Fatal(err)
				}
				if err := batch.AddJSON([]byte(`{"k":"b"}`), 10*oneMin+int64(blk)); err != nil {
					b.Fatal(err)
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
			handles = append(handles, NewHandle(p, nil))
		}
		tbl := NewTable()
		b.Cleanup(func() { tbl.Close() })
		if err := tbl.Apply(handles, nil); err != nil {
			b.Fatal(err)
		}
		cutSnap := tbl.Snapshot()
		b.Cleanup(cutSnap.Release)

		for _, w := range workerCounts {
			b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
				opts := ScanOptions{
					Workers: w,
					MinTime: 2 * oneMin,
					MaxTime: 8 * oneMin,
				}
				b.ReportAllocs()
				for b.Loop() {
					st, err := cutSnap.Scan(ctx, opts, func(_ int, _ *part.Part, _ *part.Block) error {
						return nil
					})
					if err != nil {
						b.Fatal(err)
					}
					if st.SkippedByTime != tParts*tBlocks {
						b.Fatalf("skippedByTime = %d, want %d", st.SkippedByTime, tParts*tBlocks)
					}
				}
			})
		}
	})

	b.Run("SkewedTail", func(b *testing.B) {
		// Variable-cost blocks with heavy blocks concentrated in the tail
		// (last 128 blocks) to detect tail-straggler imbalance from batching.
		for _, w := range []int{8, 16} {
			b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
				opts := ScanOptions{Workers: w}
				var sink atomic.Uint64
				b.ReportAllocs()
				for b.Loop() {
					st, err := snap.Scan(ctx, opts, func(_ int, _ *part.Part, blk *part.Block) error {
						idx := blk.Index()
						iters := 16
						if idx >= blocksPerPart-16 {
							// Heavy blocks near the tail of each part.
							iters = 16000
						} else if idx%64 == 0 {
							iters = 2000
						}
						x := uint64(idx + 1)
						for range iters {
							x = x*6364136223846793005 + 1442695040888963407
						}
						if x == 0 {
							sink.Add(1)
						}
						return nil
					})
					if err != nil {
						b.Fatal(err)
					}
					if st.Blocks != numParts*blocksPerPart {
						b.Fatalf("blocks = %d, want %d", st.Blocks, numParts*blocksPerPart)
					}
				}
			})
		}
	})

	b.Run("BoundedEarlyStop", func(b *testing.B) {
		for _, w := range []int{8, 16} {
			b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					var bound atomic.Int64
					bound.Store(math.MinInt64)
					var seen atomic.Int64
					opts := ScanOptions{
						Workers: w,
						ByTime:  -1,
						Bound:   &bound,
					}
					_, err := snap.Scan(ctx, opts, func(_ int, _ *part.Part, blk *part.Block) error {
						if seen.Add(1) >= 32 {
							bound.Store(blk.MinTime)
						}
						return nil
					})
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	})
}
