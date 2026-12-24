package colstore_test

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestScanPrunesAndClampsKeyedMultiDayWindow(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, err := colstore.OpenStore(dir, colstore.StoreOptions{
		FlushInterval: -1,
		SortKey:       []string{"col", "did"},
		TimeField:     "_time",
		Partition:     366 * 24 * time.Hour,
		BlockRows:     512,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Build a 10-day sort-keyed store where almost every block spans all 10 days,
	// so BlockStats [minTime, maxTime] overlaps any 5-minute window on every block,
	// and 1-minute per-block timeCounts is small or sparse across blocks.
	rng := rand.New(rand.NewSource(7))
	base := time.Date(2024, 11, 20, 0, 0, 0, 0, time.UTC)
	const totalRows = 32768
	const spanDays = 10
	winStart := base.Add(5 * 24 * time.Hour)
	winEnd := winStart.Add(5 * time.Minute)

	var sb strings.Builder
	var wantInWindow int
	for i := range totalRows {
		col := fmt.Sprintf("c%02d", i%32)
		did := fmt.Sprintf("did-%05d", i%4096)
		// Place most rows outside [winStart, winEnd), and cluster ~300 rows in
		// the last 20 seconds of [winStart, winEnd) in a subset of keys so
		// paced descending scan should stop early.
		var ts time.Time
		if i%128 == 0 && i%32 < 4 {
			// Concentrated in the last 10 seconds of the window.
			ts = winEnd.Add(-time.Duration(1+rng.Intn(10)) * time.Second)
		} else if i%199 == 0 && i%32 >= 4 && i%32 < 14 {
			// Scattered earlier in the 5-minute window across 10 distinct keys (~20 blocks).
			ts = winStart.Add(time.Duration(rng.Intn(240)) * time.Second)
		} else {
			// Outside the 5-minute window, across the full 10 days.
			off := time.Duration(rng.Intn(spanDays*24*3600)) * time.Second
			ts = base.Add(off)
			if !ts.Before(winStart) && ts.Before(winEnd) {
				ts = ts.Add(10 * time.Minute)
			}
		}
		if !ts.Before(winStart) && ts.Before(winEnd) {
			wantInWindow++
		}
		fmt.Fprintf(&sb, `{"_time":%q,"col":%q,"did":%q}`+"\n", ts.Format(time.RFC3339Nano), col, did)
	}
	if _, err := s.Append([]byte(sb.String())); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}

	snap := s.Table().Snapshot()
	defer snap.Release()
	totalBlocks := 0
	for _, h := range snap.Parts() {
		totalBlocks += h.NumBlocks()
		if !h.Part.HasTimeSlices() {
			t.Fatal("compacted part missing time_slices")
		}
	}

	// 1. Unordered scan over the 5-minute window prunes empty blocks before OpenBlock.
	var matched atomic.Int64
	loNS, hiNS := winStart.UnixNano(), winEnd.UnixNano()-1
	st, err := snap.Scan(context.Background(), colstore.ScanOptions{
		MinTime: loNS,
		MaxTime: hiNS,
		Workers: 4,
	}, func(_ int, p *part.Part, b *part.Block) error {
		id, _ := p.PathID(part.TimePath)
		ref, _ := b.Column(id, vec.KindInt)
		var col vec.Column
		if err := b.Decode(ref, &col); err != nil {
			return err
		}
		var n int64
		for r := range b.Rows {
			ts := col.Int(r)
			if ts >= loNS && ts <= hiNS {
				n++
			}
		}
		matched.Add(n)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if int(matched.Load()) != wantInWindow {
		t.Fatalf("unordered scan matched %d rows, want %d", matched.Load(), wantInWindow)
	}
	if st.Blocks >= int64(totalBlocks)/2 {
		t.Fatalf("expected >50%% blocks pruned by time_slices, opened %d of %d (stats=%+v)", st.Blocks, totalBlocks, st)
	}

	// 2. Descending bounded scan (window5m_tail): clamped 1s bounds allow paced
	// execution to stop early once top-K bound moves above older blocks' u.last.
	var bound atomic.Int64
	bound.Store(math.MinInt64)
	var mu sync.Mutex
	var topTimes []int64
	const limit = 20
	stTail, err := snap.Scan(context.Background(), colstore.ScanOptions{
		MinTime: loNS,
		MaxTime: hiNS,
		ByTime:  -1,
		Bound:   &bound,
		Workers: 4,
		Kept: func() (int, int) {
			mu.Lock()
			defer mu.Unlock()
			return len(topTimes), limit
		},
	}, func(_ int, p *part.Part, b *part.Block) error {
		id, _ := p.PathID(part.TimePath)
		ref, _ := b.Column(id, vec.KindInt)
		var col vec.Column
		if err := b.Decode(ref, &col); err != nil {
			return err
		}
		mu.Lock()
		for r := range b.Rows {
			ts := col.Int(r)
			if ts < loNS || ts > hiNS {
				continue
			}
			topTimes = append(topTimes, ts)
		}
		if len(topTimes) >= limit {
			// Find limit-th newest timestamp.
			for i := 0; i < limit; i++ {
				best := i
				for j := i + 1; j < len(topTimes); j++ {
					if topTimes[j] > topTimes[best] {
						best = j
					}
				}
				topTimes[i], topTimes[best] = topTimes[best], topTimes[i]
			}
			topTimes = topTimes[:limit]
			bMin := topTimes[limit-1]
			for {
				cur := bound.Load()
				if bMin <= cur || bound.CompareAndSwap(cur, bMin) {
					break
				}
			}
		}
		mu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(topTimes) != limit {
		t.Fatalf("tail got %d rows, want %d", len(topTimes), limit)
	}
	if stTail.Limited == 0 {
		t.Fatalf("expected paced ByTime scan to limit older blocks via clamped bounds, stats=%+v", stTail)
	}
}
