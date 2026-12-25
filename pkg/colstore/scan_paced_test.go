package colstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// firstKept keeps the first want times by time of the rows that a scan
// hands it, as a caller of a scan by time does, and moves the bound of the
// scan to the last of them.
type firstKept struct {
	mu     sync.Mutex
	latest bool
	want   int
	// times holds the times kept, the first by time first.
	times []int64
	bound atomic.Int64
}

func newFirstKept(want int, latest bool) *firstKept {
	k := &firstKept{latest: latest, want: want}
	k.bound.Store(math.MaxInt64)
	if latest {
		k.bound.Store(math.MinInt64)
	}

	return k
}

func (k *firstKept) offer(times []int64) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.times = append(k.times, times...)
	slices.Sort(k.times)
	if k.latest {
		slices.Reverse(k.times)
	}
	if len(k.times) >= k.want {
		k.times = k.times[:k.want]
		k.bound.Store(k.times[k.want-1])
	}
}

func (k *firstKept) kept() (have, want int) { return len(k.times), k.want }

// scanFirst scans snap by time for the first want rows of those that keep
// admits by their part and their n, which is their time, and returns their
// times and what the scan counted. Each goroutine waits after a block for a
// time that seed and the block decide, so that the goroutines fall
// differently from seed to seed; seed zero waits for none.
func scanFirst(t *testing.T, snap *Snapshot, opts ScanOptions, want int, keep func(p *part.Part, n int64) bool, seed uint64) ([]int64, ScanStats) {
	t.Helper()
	k := newFirstKept(want, opts.ByTime < 0)
	opts.Bound, opts.Kept = &k.bound, k.kept
	cols := make([]vec.Column, opts.Workers)
	found := make([][]int64, opts.Workers)
	stats, err := snap.Scan(context.Background(), opts, func(w int, p *part.Part, b *part.Block) error {
		id, _ := p.PathID("n")
		ref, ok := b.Column(id, vec.KindInt)
		if !ok {
			return errors.New("no n column")
		}
		if err := b.Decode(ref, &cols[w]); err != nil {
			return err
		}
		times := found[w][:0]
		for i := 0; i < b.Rows; i++ {
			if n := cols[w].Int(i); keep(p, n) {
				times = append(times, n)
			}
		}
		found[w] = times
		if seed != 0 {
			h := (seed + uint64(b.Index())*0x9e3779b97f4a7c15 + uint64(cols[w].Int(0))) * 0xbf58476d1ce4e5b9
			time.Sleep(time.Duration(h>>32%200) * time.Microsecond)
		}
		k.offer(times)

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	return k.times, stats
}

// TestScanByTimeOpensTheSameBlocksHoweverItsGoroutinesFall requires of a
// scan by time whose caller keeps a few rows of each block that the blocks
// it opens do not depend on how long its goroutines take over theirs, that
// they are few more than one goroutine opens, which opens none that the
// rows before it rule out, and that the rows kept are the first of all.
func TestScanByTimeOpensTheSameBlocksHoweverItsGoroutinesFall(t *testing.T) {
	t.Parallel()
	const partRows, blockRows, workers, want = 4000, 50, 8, 60
	tbl := NewTable()
	defer tbl.Close()
	// Parts in the order of time that overlap their neighbours by half, of
	// two tags by turns.
	var handles []*Handle
	tags := map[*part.Part]string{}
	firsts := map[*part.Part]int64{}
	for i := 0; i < 8; i++ {
		tag := "alpha"
		if i%2 == 1 {
			tag = "beta"
		}
		p := makePart(t, i*partRows/2, partRows, blockRows, tag)
		tags[p], firsts[p] = tag, int64(i*partRows/2)
		handles = append(handles, NewHandle(p, nil))
	}
	blocks := int64(len(handles) * partRows / blockRows)
	if err := tbl.Apply(handles, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()
	for _, c := range []struct {
		name   string
		byTime int
		// every is one in how many rows is kept.
		every int64
		tag   string
		// lo and hi bound the times of the scan unless both are zero.
		lo, hi int64
	}{
		{name: "the latest of a few", byTime: -1, every: 13},
		{name: "the earliest of a few", byTime: 1, every: 13},
		{name: "the latest of one in a block", byTime: -1, every: 61},
		{name: "the latest of a few with a token", byTime: -1, every: 13, tag: "beta"},
		{name: "the earliest of a few with a token", byTime: 1, every: 7, tag: "beta"},
		{name: "the latest of a few in a window", byTime: -1, every: 13, lo: 2500, hi: 13_333},
		{name: "the earliest of a few in a window", byTime: 1, every: 13, lo: 2500, hi: 13_333},
		{name: "the latest of fewer than are wanted", byTime: -1, every: 13, lo: 9000, hi: 9200},
		{name: "the latest of all", byTime: -1, every: 1},
		{name: "the earliest of all", byTime: 1, every: 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			keep := func(p *part.Part, n int64) bool {
				return n%c.every == 0 && (c.tag == "" || tags[p] == c.tag) && (c.hi == 0 || (n >= c.lo && n <= c.hi))
			}
			var wanted []int64
			for p, first := range firsts {
				for n := first; n < first+partRows; n++ {
					if keep(p, n) {
						wanted = append(wanted, n)
					}
				}
			}
			slices.Sort(wanted)
			if c.byTime < 0 {
				slices.Reverse(wanted)
			}
			wanted = wanted[:min(want, len(wanted))]
			opts := ScanOptions{ByTime: c.byTime, MinTime: c.lo, MaxTime: c.hi, Workers: 1}
			if c.tag != "" {
				opts.Tokens = tokenfilter.AppendHashes(nil, []byte(c.tag))
			}
			got, least := scanFirst(t, snap, opts, want, keep, 0)
			if !slices.Equal(got, wanted) {
				t.Fatalf("one goroutine keeps %v, want %v", got, wanted)
			}
			opts.Workers = workers
			var first ScanStats
			for seed := uint64(0); seed < 24; seed++ {
				got, stats := scanFirst(t, snap, opts, want, keep, seed)
				if !slices.Equal(got, wanted) {
					t.Fatalf("seed %d: kept %v, want %v", seed, got, wanted)
				}
				if stats.Blocks+stats.SkippedByTime+stats.SkippedByToken != blocks {
					t.Fatalf("seed %d: %+v, which do not add up to the %d blocks", seed, stats, blocks)
				}
				if seed == 0 {
					first = stats
					t.Logf("%d blocks opened, %d by one goroutine", stats.Blocks, least.Blocks)
				}
				// A scan whose first block fills the result goes on as its
				// goroutines fall, within a block for each of them.
				if c.every == 1 {
					if stats.Blocks > least.Blocks+workers {
						t.Fatalf("seed %d: %d blocks opened, one goroutine opens %d", seed, stats.Blocks, least.Blocks)
					}

					continue
				}
				if stats != first {
					t.Fatalf("seed %d: %+v, without waits %+v", seed, stats, first)
				}
			}
			// No round opens more blocks than all before it together or
			// than there are goroutines, and those before the last open
			// only blocks that one goroutine opens as well.
			if most := 2*least.Blocks + workers; first.Blocks > most {
				t.Fatalf("%d blocks opened, one goroutine opens %d, want at most %d", first.Blocks, least.Blocks, most)
			}
		})
	}
}

// TestScanByTimeOpensTheSameBlocksWhereNoneLiesBeyondTheFirst requires the
// same of a scan whose blocks all begin, or all end, at about one time and
// reach differently far, as the blocks of a table kept in the order of a
// key do within a day: no block lies wholly beyond the one that the scan
// takes first, and yet the rows kept rule most of them out.
func TestScanByTimeOpensTheSameBlocksWhereNoneLiesBeyondTheFirst(t *testing.T) {
	t.Parallel()
	const blocks, blockRows, top, workers, want = 48, 80, 4000, 8, 60
	for _, c := range []struct {
		name   string
		byTime int
	}{{"the latest", -1}, {"the earliest", 1}} {
		t.Run(c.name, func(t *testing.T) {
			// Block j holds every (j+1)th time from zero up, or from top
			// down for the earliest.
			var buf bytes.Buffer
			w := part.NewWriter(&buf, part.Options{})
			batch := shred.NewBatch(shred.Options{})
			var wanted []int64
			keep := func(_ *part.Part, n int64) bool { return n%13 == 0 }
			for j := 0; j < blocks; j++ {
				batch.Reset()
				for i := 0; i < blockRows; i++ {
					n := int64(i * (j + 1))
					if c.byTime > 0 {
						n = top - n
					}
					if err := batch.AddJSON(fmt.Appendf(nil, `{"n":%d}`, n), n); err != nil {
						t.Fatal(err)
					}
					if keep(nil, n) {
						wanted = append(wanted, n)
					}
				}
				if err := w.WriteBatch(batch); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			p, err := part.Open(buf.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			tbl := NewTable()
			defer tbl.Close()
			if err := tbl.Apply([]*Handle{NewHandle(p, nil)}, nil); err != nil {
				t.Fatal(err)
			}
			snap := tbl.Snapshot()
			defer snap.Release()
			slices.Sort(wanted)
			if c.byTime < 0 {
				slices.Reverse(wanted)
			}
			wanted = wanted[:want]
			got, least := scanFirst(t, snap, ScanOptions{ByTime: c.byTime, Workers: 1}, want, keep, 0)
			if !slices.Equal(got, wanted) {
				t.Fatalf("one goroutine keeps %v, want %v", got, wanted)
			}
			var first ScanStats
			for seed := uint64(0); seed < 24; seed++ {
				got, stats := scanFirst(t, snap, ScanOptions{ByTime: c.byTime, Workers: workers}, want, keep, seed)
				if !slices.Equal(got, wanted) {
					t.Fatalf("seed %d: kept %v, want %v", seed, got, wanted)
				}
				if seed == 0 {
					first = stats
					t.Logf("%d of %d blocks opened, %d by one goroutine", stats.Blocks, blocks, least.Blocks)
				}
				if stats != first {
					t.Fatalf("seed %d: %+v, without waits %+v", seed, stats, first)
				}
			}
			if most := 2*least.Blocks + workers; first.Blocks > most || first.Blocks == blocks {
				t.Fatalf("%d of %d blocks opened, one goroutine opens %d, want at most %d", first.Blocks, blocks, least.Blocks, most)
			}
		})
	}
}

// TestScanByTimeTakesEveryBlockThatNoBoundRulesOut requires a scan by time
// whose blocks all hold the same times to open each of them.
func TestScanByTimeTakesEveryBlockThatNoBoundRulesOut(t *testing.T) {
	t.Parallel()
	tbl := NewTable()
	defer tbl.Close()
	var handles []*Handle
	for i := 0; i < 12; i++ {
		handles = append(handles, NewHandle(makePart(t, 0, 2, 2, "alpha"), nil))
	}
	if err := tbl.Apply(handles, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()
	all := func(*part.Part, int64) bool { return true }
	for byTime, want := range map[int]string{-1: "[1 1 1]", 1: "[0 0 0]"} {
		got, stats := scanFirst(t, snap, ScanOptions{ByTime: byTime, Workers: 4}, 3, all, 1)
		if fmt.Sprint(got) != want || stats.Blocks != 12 || stats.SkippedByTime != 0 {
			t.Fatalf("by time %d: kept %v from %+v, want %s from 12 blocks", byTime, got, stats, want)
		}
	}
}

// TestScanByTimeOpensOnlyAFirstBlockThatFillsTheResult requires of a scan
// for the latest rows that opens its first block alone, a block that holds
// every row the caller keeps, that it opens that block and no other,
// however its goroutines fall.
func TestScanByTimeOpensOnlyAFirstBlockThatFillsTheResult(t *testing.T) {
	t.Parallel()
	const top, workers, want = 1_000_000, 32, 100
	// span returns n times from from up, kept by keep when match is set.
	matches := map[int64]bool{}
	span := func(from, n int64, match bool) []int64 {
		var times []int64
		for i := int64(0); i < n; i++ {
			times = append(times, from+i)
			if match {
				matches[from+i] = true
			}
		}

		return times
	}
	for _, c := range []struct {
		name string
		// held is the number of the latest rows that the first block the
		// scan opens holds.
		held int64
	}{{"the first block fills the result", 120}} {
		t.Run(c.name, func(t *testing.T) {
			clear(matches)
			// The latest block holds none of the rows; then the block that
			// the scan opens first; then one of rows far back that fill the
			// result; then blocks whose latest row is not kept, every third
			// of which holds kept rows far back; then a block of the rows
			// that follow those of the first; then older blocks.
			blocks := [][]int64{
				span(top-50, 51, false),
				append(span(0, 100, false), span(top-200, c.held, true)...),
				append(span(1000, 199, true), top-300),
			}
			for k := int64(1); k <= 38; k++ {
				blocks = append(blocks, append(span(2000*k+5000, 150, k%3 == 0), top-400-10*k))
			}
			blocks = append(blocks, span(top-1000, 199, true))
			for k := int64(0); k < 60; k++ {
				blocks = append(blocks, span(200_000+k*1000, 150, true))
			}
			var buf bytes.Buffer
			w := part.NewWriter(&buf, part.Options{})
			batch := shred.NewBatch(shred.Options{})
			for _, times := range blocks {
				batch.Reset()
				for _, n := range times {
					tag := "s"
					if matches[n] {
						tag = "s f"
					}
					if err := batch.AddJSON(fmt.Appendf(nil, `{"n":%d,"tag":"%s"}`, n, tag), n); err != nil {
						t.Fatal(err)
					}
				}
				if err := w.WriteBatch(batch); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			p, err := part.Open(buf.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			tbl := NewTable()
			defer tbl.Close()
			if err := tbl.Apply([]*Handle{NewHandle(p, nil)}, nil); err != nil {
				t.Fatal(err)
			}
			snap := tbl.Snapshot()
			defer snap.Release()
			var wanted []int64
			for n := range matches {
				wanted = append(wanted, n)
			}
			slices.Sort(wanted)
			slices.Reverse(wanted)
			wanted = wanted[:want]
			keep := func(_ *part.Part, n int64) bool { return matches[n] }
			opts := ScanOptions{ByTime: -1, Workers: 1, Tokens: tokenfilter.AppendHashes(nil, []byte("f"))}
			got, least := scanFirst(t, snap, opts, want, keep, 0)
			if !slices.Equal(got, wanted) {
				t.Fatalf("one goroutine keeps %v, want %v", got, wanted)
			}
			opts.Workers = workers
			for seed := uint64(0); seed < 8; seed++ {
				got, stats := scanFirst(t, snap, opts, want, keep, seed)
				if !slices.Equal(got, wanted) {
					t.Fatalf("seed %d: kept %v, want %v", seed, got, wanted)
				}
				if stats.Blocks != least.Blocks {
					t.Fatalf("seed %d: %d blocks opened, one goroutine opens %d", seed, stats.Blocks, least.Blocks)
				}
			}
			if c.held >= want && least.Blocks != 1 {
				t.Fatalf("%d blocks opened where the first fills the result", least.Blocks)
			}
			t.Logf("%d blocks opened", least.Blocks)
		})
	}
}

func makeTimeBlocksPart(t *testing.T, blocks [][]int64, tags []string) *Snapshot {
	t.Helper()
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{Level: part.LevelFastest})
	batch := shred.NewBatch(shred.Options{})
	for i, times := range blocks {
		tag := "hit"
		if tags != nil {
			tag = tags[i]
		}
		for _, n := range times {
			if err := batch.AddJSON(fmt.Appendf(nil, `{"n":%d,"tag":%q}`, n, tag), n); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
		batch.Reset()
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	tbl := NewTable()
	t.Cleanup(func() { tbl.Close() })
	if err := tbl.Apply([]*Handle{NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)
	return snap
}

func TestScanByTimeLooseBoundOpensFewBlocks(t *testing.T) {
	t.Parallel()
	const (
		top     = int64(1_000_000)
		workers = 32
		want    = 64
	)
	span := func(from int64, n int) []int64 {
		out := make([]int64, n)
		for i := range n {
			out[i] = from + int64(i)
		}
		return out
	}

	t.Run("newest first alone loose bound", func(t *testing.T) {
		t.Parallel()
		blocks := make([][]int64, 0, 200)
		blocks = append(blocks, append(span(500_000, 63), top))
		for j := range 3 {
			blocks = append(blocks, span(990_000+int64(j)*100, 30))
		}
		for j := range 196 {
			last := int64(980_000) - int64(j)*4500
			blocks = append(blocks, span(last-15, 16))
		}
		snap := makeTimeBlocksPart(t, blocks, nil)
		all := func(*part.Part, int64) bool { return true }
		ref, _ := scanFirst(t, snap, ScanOptions{ByTime: -1, Workers: 1}, want, all, 0)

		for seed := uint64(0); seed < 8; seed++ {
			got, stats := scanFirst(t, snap, ScanOptions{ByTime: -1, Workers: workers}, want, all, seed)
			if !slices.Equal(got, ref) {
				t.Fatalf("seed %d: got %v, want %v", seed, got, ref)
			}
			if stats.Blocks != 4 {
				t.Fatalf("seed %d: opened %d blocks, want 4", seed, stats.Blocks)
			}
			if stats.Blocks+stats.SkippedByTime+stats.SkippedByToken != int64(len(blocks)) {
				t.Fatalf("seed %d: stats %+v do not sum to %d", seed, stats, len(blocks))
			}
		}
	})

	t.Run("newest first wide first block", func(t *testing.T) {
		t.Parallel()
		blocks := make([][]int64, 0, 200)
		blk0 := append([]int64{0}, span(500_000, 63)...)
		blk0 = append(blk0, top)
		blocks = append(blocks, blk0)
		for j := range 3 {
			blocks = append(blocks, span(990_000+int64(j)*100, 30))
		}
		for j := range 196 {
			last := int64(980_000) - int64(j)*4500
			blocks = append(blocks, span(last-15, 16))
		}
		snap := makeTimeBlocksPart(t, blocks, nil)
		keep := func(_ *part.Part, n int64) bool { return n > 0 }
		ref, _ := scanFirst(t, snap, ScanOptions{ByTime: -1, Workers: 1}, want, keep, 0)

		for seed := uint64(0); seed < 8; seed++ {
			got, stats := scanFirst(t, snap, ScanOptions{ByTime: -1, Workers: workers}, want, keep, seed)
			if !slices.Equal(got, ref) {
				t.Fatalf("seed %d: got %v, want %v", seed, got, ref)
			}
			if stats.Blocks != 4 {
				t.Fatalf("seed %d: opened %d blocks, want 4", seed, stats.Blocks)
			}
		}
	})

	t.Run("oldest first alone loose bound", func(t *testing.T) {
		t.Parallel()
		blocks := make([][]int64, 0, 200)
		// Block 0: earliest row at 0, 63 older rows at 500_000..500_062 -> loose bound 500_062.
		blocks = append(blocks, append([]int64{0}, span(500_000, 63)...))
		// Blocks 1..3 tighten bound down to <= 10_000.
		for j := range 3 {
			blocks = append(blocks, span(1_000+int64(j)*100, 30))
		}
		// Blocks 4..199 start from 20_000 up to 900_000 (many <= 500_062, all > 10_000).
		for j := range 196 {
			first := int64(20_000) + int64(j)*4500
			blocks = append(blocks, span(first, 16))
		}
		snap := makeTimeBlocksPart(t, blocks, nil)
		all := func(*part.Part, int64) bool { return true }
		ref, _ := scanFirst(t, snap, ScanOptions{ByTime: 1, Workers: 1}, want, all, 0)

		for seed := uint64(0); seed < 8; seed++ {
			got, stats := scanFirst(t, snap, ScanOptions{ByTime: 1, Workers: workers}, want, all, seed)
			if !slices.Equal(got, ref) {
				t.Fatalf("seed %d: got %v, want %v", seed, got, ref)
			}
			if stats.Blocks != 4 {
				t.Fatalf("seed %d: opened %d blocks, want 4", seed, stats.Blocks)
			}
		}
	})

	t.Run("small candidate tail caps workers", func(t *testing.T) {
		t.Parallel()
		blocks := make([][]int64, 0, 60)
		// Block 0 fills want=64 with loose bound 500_000.
		blocks = append(blocks, append(span(500_000, 63), top))
		// Exactly 7 candidate blocks survive 500_000 (<= slidingSmallCap), none tighten bound.
		for j := range 7 {
			blocks = append(blocks, span(600_000+int64(j)*1000, 8))
		}
		// 52 older blocks below 500_000 so alone == true.
		for j := range 52 {
			blocks = append(blocks, span(100_000+int64(j)*1000, 8))
		}
		snap := makeTimeBlocksPart(t, blocks, nil)
		k := newFirstKept(want, true)
		var maxWorker atomic.Int32
		maxWorker.Store(-1)
		cols := make([]vec.Column, workers)
		stats, err := snap.Scan(context.Background(), ScanOptions{
			ByTime:  -1,
			Workers: workers,
			Bound:   &k.bound,
			Kept:    k.kept,
		}, func(w int, p *part.Part, b *part.Block) error {
			for {
				cur := maxWorker.Load()
				if int32(w) <= cur || maxWorker.CompareAndSwap(cur, int32(w)) {
					break
				}
			}
			id, _ := p.PathID("n")
			ref, _ := b.Column(id, vec.KindInt)
			if err := b.Decode(ref, &cols[w]); err != nil {
				return err
			}
			if b.Index() == 0 {
				var times []int64
				for i := 0; i < b.Rows; i++ {
					times = append(times, cols[w].Int(i))
				}
				k.offer(times)
			}
			time.Sleep(50 * time.Microsecond)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if stats.Blocks != 8 {
			t.Fatalf("opened %d blocks, want 8", stats.Blocks)
		}
		if got := maxWorker.Load(); got >= rampFrom {
			t.Fatalf("max worker id = %d, want < %d for small candidate tail", got, rampFrom)
		}
	})
}

func TestScanByTimeSlidingRampsAndOrdersLazily(t *testing.T) {
	t.Parallel()
	const (
		top     = int64(10_000_000)
		total   = 700 // > 2*orderedAhead to exercise lazy ensureOrdered and sortRest
		workers = 16
		want    = 64
	)
	span := func(from int64, n int) []int64 {
		out := make([]int64, n)
		for i := range n {
			out[i] = from + int64(i)
		}
		return out
	}

	blocks := make([][]int64, total)
	tags := make([]string, total)
	blocks[0] = append(span(100_000, 63), top)
	tags[0] = "hit"
	for j := 1; j < total; j++ {
		perm := (j*2654435761)%(total-1) + 1
		last := int64(9_900_000) - int64(perm)*12_000
		blocks[j] = span(last-7, 8)
		// Every 5th block holds the token, so sliding scan crosses >500 units.
		if perm%5 == 0 {
			tags[j] = "hit"
		} else {
			tags[j] = "miss"
		}
	}
	snap := makeTimeBlocksPart(t, blocks, tags)
	hashes := tokenfilter.AppendHashes(nil, []byte("hit"))
	keep := func(_ *part.Part, n int64) bool { return n == top || n%2 == 0 }
	ref, _ := scanFirst(t, snap, ScanOptions{ByTime: -1, Workers: 1, Tokens: hashes}, want, keep, 0)

	var sawRamp bool
	for seed := uint64(0); seed < 4; seed++ {
		k := newFirstKept(want, true)
		var maxWorker atomic.Int32
		cols := make([]vec.Column, workers)
		stats, err := snap.Scan(context.Background(), ScanOptions{
			ByTime:  -1,
			Workers: workers,
			Tokens:  hashes,
			Bound:   &k.bound,
			Kept:    k.kept,
		}, func(w int, p *part.Part, b *part.Block) error {
			for {
				cur := maxWorker.Load()
				if int32(w) <= cur || maxWorker.CompareAndSwap(cur, int32(w)) {
					break
				}
			}
			id, _ := p.PathID("n")
			ref, _ := b.Column(id, vec.KindInt)
			if err := b.Decode(ref, &cols[w]); err != nil {
				return err
			}
			var times []int64
			for i := 0; i < b.Rows; i++ {
				if n := cols[w].Int(i); keep(p, n) {
					times = append(times, n)
				}
			}
			if seed != 0 {
				time.Sleep(50 * time.Microsecond)
			}
			if len(times) > 0 {
				k.offer(times)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(k.times, ref) {
			t.Fatalf("seed %d: got %v, want %v", seed, k.times, ref)
		}
		if stats.Blocks+stats.SkippedByTime+stats.SkippedByToken != total {
			t.Fatalf("seed %d: stats %+v do not sum to %d", seed, stats, total)
		}
		if maxWorker.Load() >= rampFrom {
			sawRamp = true
		}
	}
	if !sawRamp {
		t.Fatal("expected sliding concurrency to scale above rampFrom on multi-hundred-unit scan")
	}
}

func TestScanByTimeSlidingCancelErrorAndPanicNeverHang(t *testing.T) {
	t.Parallel()
	const (
		top     = int64(1_000_000)
		workers = 16
		want    = 64
	)
	span := func(from int64, n int) []int64 {
		out := make([]int64, n)
		for i := range n {
			out[i] = from + int64(i)
		}
		return out
	}
	blocks := make([][]int64, 0, 40)
	blocks = append(blocks, append(span(500_000, 63), top))
	for j := range 39 {
		blocks = append(blocks, span(900_000+int64(j)*1000, 20))
	}
	snap := makeTimeBlocksPart(t, blocks, nil)

	t.Run("error on initial probe unblocks waiting workers", func(t *testing.T) {
		t.Parallel()
		k := newFirstKept(want, true)
		wantErr := errors.New("boom")
		var opened atomic.Int32
		_, err := snap.Scan(context.Background(), ScanOptions{
			ByTime:  -1,
			Workers: workers,
			Bound:   &k.bound,
			Kept:    k.kept,
		}, func(_ int, _ *part.Part, b *part.Block) error {
			n := opened.Add(1)
			if n == 1 {
				k.offer(span(500_000, want))
				return nil
			}
			if n == 2 {
				// Tighten bound so this worker parks on waitGate.
				k.offer(span(990_000, 10))
				return nil
			}
			time.Sleep(100 * time.Microsecond)
			return wantErr
		})
		if !errors.Is(err, wantErr) {
			t.Fatalf("err = %v, want %v", err, wantErr)
		}
	})

	t.Run("cancel on initial probe unblocks waiting workers", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		k := newFirstKept(want, true)
		var opened atomic.Int32
		_, err := snap.Scan(ctx, ScanOptions{
			ByTime:  -1,
			Workers: workers,
			Bound:   &k.bound,
			Kept:    k.kept,
		}, func(_ int, _ *part.Part, _ *part.Block) error {
			n := opened.Add(1)
			if n == 1 {
				k.offer(span(500_000, want))
				return nil
			}
			if n == 2 {
				k.offer(span(990_000, 10))
				return nil
			}
			time.Sleep(100 * time.Microsecond)
			cancel()
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want %v", err, context.Canceled)
		}
	})

	t.Run("panic on initial probe unblocks waiting workers", func(t *testing.T) {
		t.Parallel()
		k := newFirstKept(want, true)
		var opened atomic.Int32
		_, err := snap.Scan(context.Background(), ScanOptions{
			ByTime:  -1,
			Workers: workers,
			Bound:   &k.bound,
			Kept:    k.kept,
		}, func(_ int, _ *part.Part, _ *part.Block) error {
			n := opened.Add(1)
			if n == 1 {
				k.offer(span(500_000, want))
				return nil
			}
			if n == 2 {
				k.offer(span(990_000, 10))
				return nil
			}
			time.Sleep(100 * time.Microsecond)
			panic("probe panic")
		})
		if err == nil {
			t.Fatal("expected error from worker panic, got nil")
		}
	})
}
