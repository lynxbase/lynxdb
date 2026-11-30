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

// TestScanByTimeGrowsItsRoundsAfterABoundFarBack requires of a scan for the
// latest rows that opens its first block alone, a block that holds fewer
// rows than the caller keeps, and fills the result with rows far back, that
// it opens no more blocks than one goroutine does: the rows of the blocks
// that follow move the bound up and rule out the rest. Where the first
// block holds every row kept, that block is the only one opened.
func TestScanByTimeGrowsItsRoundsAfterABoundFarBack(t *testing.T) {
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
	}{{"the first block fills the result", 120}, {"the first block holds fewer", 97}} {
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
