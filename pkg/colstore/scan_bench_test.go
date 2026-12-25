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
	"github.com/lynxbase/lynxdb/pkg/vec"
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

func buildPacedBenchSnapshot(b *testing.B, blocks [][]int64, tags []string) *Snapshot {
	b.Helper()
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{Level: part.LevelFastest})
	batch := shred.NewBatch(shred.Options{})
	for i, times := range blocks {
		tag := "hit"
		if tags != nil {
			tag = tags[i]
		}
		for _, ts := range times {
			doc := fmt.Appendf(nil, `{"n":%d,"tag":%q,"body":"payload-%d-log-entry-data"}`, ts, tag, ts)
			if err := batch.AddJSON(doc, ts); err != nil {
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
	tbl := NewTable()
	b.Cleanup(func() { tbl.Close() })
	if err := tbl.Apply([]*Handle{NewHandle(p, nil)}, nil); err != nil {
		b.Fatal(err)
	}
	snap := tbl.Snapshot()
	b.Cleanup(snap.Release)
	return snap
}

func runPacedBench(b *testing.B, snap *Snapshot, opts ScanOptions, want int, match func(blkIdx int, ts int64) bool, workIters int) {
	b.Helper()
	ctx := context.Background()
	cols := make([]vec.Column, max(opts.Workers, 1))
	found := make([][]int64, max(opts.Workers, 1))
	used := make([]atomic.Bool, max(opts.Workers, 1))
	var totalBlocks, totalWorkers int64
	var sink atomic.Uint64

	b.ReportAllocs()
	for b.Loop() {
		k := newFirstKept(want, opts.ByTime < 0)
		runOpts := opts
		runOpts.Bound = &k.bound
		runOpts.Kept = k.kept
		for i := range used {
			used[i].Store(false)
		}
		st, err := snap.Scan(ctx, runOpts, func(w int, p *part.Part, blk *part.Block) error {
			used[w].Store(true)
			id, _ := p.PathID("n")
			ref, _ := blk.Column(id, vec.KindInt)
			if err := blk.Decode(ref, &cols[w]); err != nil {
				return err
			}
			if workIters > 0 {
				x := uint64(blk.Index() + 1)
				for range workIters {
					x = x*6364136223846793005 + 1442695040888963407
				}
				if x == 0 {
					sink.Add(1)
				}
			}
			idx := blk.Index()
			times := found[w][:0]
			for i := 0; i < blk.Rows; i++ {
				if ts := cols[w].Int(i); match(idx, ts) {
					times = append(times, ts)
				}
			}
			found[w] = times
			if len(times) > 0 {
				k.offer(times)
			}
			return nil
		})
		if err != nil {
			b.Fatal(err)
		}
		totalBlocks += st.Blocks
		for i := range used {
			if used[i].Load() {
				totalWorkers++
			}
		}
	}
	b.ReportMetric(float64(totalBlocks)/float64(b.N), "blocks/op")
	b.ReportMetric(float64(totalWorkers)/float64(b.N), "workers/op")
}

func BenchmarkScanPacedLooseBound(b *testing.B) {
	const (
		top  = int64(1_000_000)
		want = 64
	)
	span := func(from int64, n int) []int64 {
		out := make([]int64, n)
		for i := range n {
			out[i] = from + int64(i)
		}
		return out
	}

	b.Run("FastTighten", func(b *testing.B) {
		blocks := make([][]int64, 0, 260)
		// Block 0: fills want=64 with loose bound 500_000 (alone == true since far=100_000 < first=500_000).
		blk0 := append(span(500_000, 63), top)
		blocks = append(blocks, blk0)
		// Blocks 1..3: tighten bound to >= 990_000.
		for j := range 3 {
			blocks = append(blocks, span(990_000+int64(j)*100, 30))
		}
		// Blocks 4..259: 180+ survive loose bound 500_000, all ruled out by 990_000.
		for j := range 256 {
			last := int64(980_000) - int64(j)*3400
			blocks = append(blocks, span(last-15, 16))
		}
		snap := buildPacedBenchSnapshot(b, blocks, nil)
		all := func(_ int, _ int64) bool { return true }
		for _, w := range []int{16, 32} {
			b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
				runPacedBench(b, snap, ScanOptions{ByTime: -1, Workers: w}, want, all, 2000)
			})
		}
		b.Run("heavy/w=32", func(b *testing.B) {
			runPacedBench(b, snap, ScanOptions{ByTime: -1, Workers: 32}, want, all, 200_000)
		})
	})

	b.Run("SmallCandidates", func(b *testing.B) {
		blocks := make([][]int64, 0, 210)
		blocks = append(blocks, append(span(500_000, 63), top))
		// Only 6 blocks survive loose bound 500_000; blocks 1..3 tighten past 4..6.
		for j := range 3 {
			blocks = append(blocks, span(990_000+int64(j)*100, 30))
		}
		for j := range 3 {
			blocks = append(blocks, span(700_000+int64(j)*1000, 16))
		}
		// 200 older blocks with last < 500_000 so alone == true.
		for j := range 200 {
			blocks = append(blocks, span(100_000+int64(j)*1000, 8))
		}
		snap := buildPacedBenchSnapshot(b, blocks, nil)
		all := func(_ int, _ int64) bool { return true }
		b.Run("w=32", func(b *testing.B) {
			runPacedBench(b, snap, ScanOptions{ByTime: -1, Workers: 32}, want, all, 2000)
		})
	})

	b.Run("WideFirstBlock", func(b *testing.B) {
		blocks := make([][]int64, 0, 260)
		// Block 0 spans [0, top] so units[0].first == 0 <= far -> alone == false.
		blk0 := append([]int64{0}, span(500_000, 63)...)
		blk0 = append(blk0, top)
		blocks = append(blocks, blk0)
		for j := range 3 {
			blocks = append(blocks, span(990_000+int64(j)*100, 30))
		}
		for j := range 256 {
			last := int64(980_000) - int64(j)*3400
			blocks = append(blocks, span(last-15, 16))
		}
		snap := buildPacedBenchSnapshot(b, blocks, nil)
		match := func(_ int, ts int64) bool { return ts > 0 }
		for _, w := range []int{16, 32} {
			b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
				runPacedBench(b, snap, ScanOptions{ByTime: -1, Workers: w}, want, match, 2000)
			})
		}
	})

	b.Run("FalsePositives", func(b *testing.B) {
		blocks := make([][]int64, 0, 260)
		blocks = append(blocks, append(span(500_000, 63), top))
		// Blocks 1..24 pass token filter and decode, but match 0 rows (secondary filter rejects).
		for j := range 24 {
			blocks = append(blocks, span(995_000+int64(j)*100, 16))
		}
		// Blocks 25..28 tighten bound to >= 990_000, ruling out 29..259.
		for j := range 4 {
			blocks = append(blocks, span(990_000+int64(j)*100, 30))
		}
		for j := range 231 {
			last := int64(980_000) - int64(j)*3400
			blocks = append(blocks, span(last-15, 16))
		}
		snap := buildPacedBenchSnapshot(b, blocks, nil)
		match := func(blkIdx int, _ int64) bool { return blkIdx == 0 || blkIdx >= 25 }
		for _, w := range []int{16, 32} {
			b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
				runPacedBench(b, snap, ScanOptions{ByTime: -1, Workers: w}, want, match, 8000)
			})
		}
		b.Run("heavy/w=32", func(b *testing.B) {
			runPacedBench(b, snap, ScanOptions{ByTime: -1, Workers: 32}, want, match, 200_000)
		})
	})

	b.Run("ManyNeeded", func(b *testing.B) {
		blocks := make([][]int64, 0, 2048)
		blocks = append(blocks, append(span(500_000, 63), top))
		// Blocks 1..127 all have last > final bound (~990_500) and each nudges bound up slightly.
		for j := 1; j < 128; j++ {
			ts := make([]int64, 16)
			for r := range 16 {
				ts[r] = 990_000 + int64(j)*10 + int64(r)
			}
			blocks = append(blocks, ts)
		}
		// Blocks 128..2047: half survive loose 500_000, all ruled out by 990_000.
		for j := range 1920 {
			last := int64(980_000) - int64(j)*450
			blocks = append(blocks, span(last-7, 8))
		}
		snap := buildPacedBenchSnapshot(b, blocks, nil)
		match := func(blkIdx int, ts int64) bool {
			if blkIdx == 0 {
				return true
			}
			// Keep 2 rows per block so bound edges up gradually across blocks 1..127.
			return ts%8 == 0
		}
		for _, w := range []int{16, 32} {
			b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
				runPacedBench(b, snap, ScanOptions{ByTime: -1, Workers: w}, want, match, 4000)
			})
		}
	})

	b.Run("ManyNeededWide", func(b *testing.B) {
		blocks := make([][]int64, 0, 2048)
		// Same as ManyNeeded but block 0 spans [0, top] so alone == false.
		blk0 := append([]int64{0}, span(500_000, 63)...)
		blk0 = append(blk0, top)
		blocks = append(blocks, blk0)
		for j := 1; j < 128; j++ {
			ts := make([]int64, 16)
			for r := range 16 {
				ts[r] = 990_000 + int64(j)*10 + int64(r)
			}
			blocks = append(blocks, ts)
		}
		for j := range 1920 {
			last := int64(980_000) - int64(j)*450
			blocks = append(blocks, span(last-7, 8))
		}
		snap := buildPacedBenchSnapshot(b, blocks, nil)
		match := func(blkIdx int, ts int64) bool {
			if blkIdx == 0 {
				return ts > 0
			}
			return ts%8 == 0
		}
		for _, w := range []int{16, 32} {
			b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
				runPacedBench(b, snap, ScanOptions{ByTime: -1, Workers: w}, want, match, 4000)
			})
		}
	})

	b.Run("SparseTokens", func(b *testing.B) {
		const total = 2048
		blocks := make([][]int64, 0, total)
		tags := make([]string, 0, total)
		blocks = append(blocks, append(span(500_000, 63), top))
		tags = append(tags, "hit")
		for j := 1; j < total; j++ {
			last := int64(999_000) - int64(j)*400
			blocks = append(blocks, span(last-15, 16))
			if j%32 == 0 {
				tags = append(tags, "hit")
			} else {
				tags = append(tags, "miss")
			}
		}
		snap := buildPacedBenchSnapshot(b, blocks, tags)
		hashes := tokenfilter.AppendHashes(nil, []byte("hit"))
		all := func(_ int, _ int64) bool { return true }
		for _, w := range []int{16, 32} {
			b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
				runPacedBench(b, snap, ScanOptions{
					ByTime:  -1,
					Workers: w,
					Tokens:  hashes,
				}, want, all, 1000)
			})
		}
	})

	b.Run("LargeQueueLooseBound", func(b *testing.B) {
		// 16,384 blocks in scrambled timestamp order (as in a key-sorted table),
		// so unitQueue has short == true; loose initial bound leaves ~12,000 units,
		// then blocks 1..3 tighten bound past all remaining units.
		const total = 16384
		blocks := make([][]int64, total)
		blocks[0] = append(span(200_000, 63), top)
		blocks[1] = span(995_000, 30)
		blocks[2] = span(996_000, 30)
		blocks[3] = span(997_000, 30)
		for j := 4; j < total; j++ {
			// Deterministic scramble so runs are short (~1-2 blocks each).
			perm := (j*2654435761)%(total-4) + 4
			last := int64(980_000) - int64(perm)*55
			blocks[j] = []int64{last - 10, last}
		}
		snap := buildPacedBenchSnapshot(b, blocks, nil)
		all := func(_ int, _ int64) bool { return true }
		b.Run("w=32", func(b *testing.B) {
			runPacedBench(b, snap, ScanOptions{ByTime: -1, Workers: 32}, want, all, 2000)
		})
	})
}
