package exec_test

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
)

// multiDayKeyedStore builds a 14-day sort-keyed Bluesky-shaped store where
// blocks span >2,000 distinct minutes (forcing per-block SEC_TIME_COUNTS to
// drop 1-minute records and fall back to 1-hour buckets).
func multiDayKeyedStore(tb testing.TB, rows, blockRows int) (*colstore.Store, time.Time, time.Time) {
	tb.Helper()
	dir := filepath.Join(tb.TempDir(), "bluesky14d")
	s, err := colstore.OpenStore(dir, colstore.StoreOptions{
		FlushInterval: -1,
		SortKey:       []string{"kind", "commit.operation", "commit.collection", "did"},
		TimeField:     "time_us",
		Partition:     366 * 24 * time.Hour,
		BlockRows:     blockRows,
	})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = s.Close() })

	rng := rand.New(rand.NewSource(185))
	base := time.Date(2024, 11, 16, 0, 0, 0, 0, time.UTC)
	winStart := time.Date(2024, 11, 28, 12, 0, 0, 0, time.UTC)
	winEnd := winStart.Add(5 * time.Minute)
	const spanSec = 14 * 24 * 3600

	collections := []string{
		"app.bsky.feed.like",
		"app.bsky.feed.post",
		"app.bsky.feed.repost",
		"app.bsky.graph.follow",
	}

	var sb strings.Builder
	sb.Grow(1 << 20)
	flush := func() {
		if sb.Len() == 0 {
			return
		}
		if _, err := s.Append([]byte(sb.String())); err != nil {
			tb.Fatal(err)
		}
		sb.Reset()
	}

	for i := range rows {
		var ts time.Time
		// Put ~1.5% of rows in the 5-minute window, ~5% in the same hour
		// 12:05..12:59 (to exercise hour-bucket false positives), and the rest
		// across all 14 days so every block exceeds maxTimeCountBytes at 1m.
		r := rng.Intn(1000)
		switch {
		case r < 15:
			ts = winStart.Add(time.Duration(rng.Intn(300)) * time.Second).Add(time.Duration(rng.Intn(1000)) * time.Millisecond)
		case r < 65:
			ts = winEnd.Add(time.Duration(rng.Intn(55*60)) * time.Second)
		default:
			ts = base.Add(time.Duration(rng.Intn(spanSec)) * time.Second)
		}
		us := ts.UnixMicro()
		did := fmt.Sprintf("did:plc:user%05d", rng.Intn(4096))
		if i%10 == 0 {
			// Account/identity rows have no commit.collection (tests missing sort-key column).
			fmt.Fprintf(&sb, `{"time_us":%d,"kind":"account","did":%q}`+"\n", us, did)
		} else {
			col := collections[rng.Intn(len(collections))]
			fmt.Fprintf(&sb, `{"time_us":%d,"kind":"commit","did":%q,"commit":{"operation":"create","collection":%q}}`+"\n", us, did, col)
		}
		if sb.Len() >= 1<<20 {
			flush()
		}
	}
	flush()
	if err := s.Sync(); err != nil {
		tb.Fatal(err)
	}
	if err := s.Compact(); err != nil {
		tb.Fatal(err)
	}

	return s, winStart, winEnd
}

func TestTimeSlicesMultiDayKeyedWindows(t *testing.T) {
	t.Parallel()
	// 4096-row blocks over 14 days guarantee >2,000 distinct minutes per block,
	// forcing per-block SEC_TIME_COUNTS to drop 1-minute records (width=3600s).
	s, winStart, winEnd := multiDayKeyedStore(t, 128*1024, 4096)
	snap := s.Table().Snapshot()
	defer snap.Release()

	// Confirm the test fixture actually reproduces coarsened per-block timeCounts.
	coarsened := 0
	totalBlocks := 0
	for _, h := range snap.Parts() {
		totalBlocks += h.NumBlocks()
		for b := range h.NumBlocks() {
			_, w := h.Part.NarrowTimeCounts(b, nil)
			if w > int64(time.Minute) {
				coarsened++
			}
		}
	}
	if coarsened == 0 {
		t.Fatalf("fixture did not reproduce coarsened per-block timeCounts (totalBlocks=%d)", totalBlocks)
	}

	// 1. Ungrouped stats count() over 5-minute window: 0 blocks opened, pure CountedByTime.
	t.Run("window5m_count_ungrouped", func(t *testing.T) {
		plan, err := pplPlan(`source=x | stats count() as n`, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		plan = within(plan, winStart, winEnd)
		want, err := exec.Run(context.Background(), snap, rowRange(plan), exec.Options{})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(context.Background(), snap, plan, exec.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if rendered(got) != rendered(want) {
			t.Fatalf("got:\n%s\nwant:\n%s", rendered(got), rendered(want))
		}
		if got.Stats.Blocks != 0 {
			t.Fatalf("expected 0 blocks opened for minute-aligned stats count(), got %d (%+v)", got.Stats.Blocks, got.Stats)
		}
		if got.Stats.CountedByTime == 0 || got.Stats.CountedByTimePartial != 0 {
			t.Fatalf("expected pure CountedByTime > 0 and CountedByTimePartial == 0, got %+v", got.Stats)
		}
	})

	// 2. Grouped stats count() by commit.collection: opens only multi-collection boundary blocks.
	t.Run("window5m_count_by_collection", func(t *testing.T) {
		plan, err := pplPlan(`source=x | stats count() as n by commit.collection | sort commit.collection`, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		plan = within(plan, winStart, winEnd)
		want, err := exec.Run(context.Background(), snap, rowRange(plan), exec.Options{})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(context.Background(), snap, plan, exec.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if rendered(got) != rendered(want) {
			t.Fatalf("got:\n%s\nwant:\n%s", rendered(got), rendered(want))
		}
		// Only ~4 collection boundary blocks out of 32+ blocks should be opened.
		if got.Stats.Blocks >= int64(totalBlocks)/2 {
			t.Fatalf("expected boundary-only block opens, got %d of %d (%+v)", got.Stats.Blocks, totalBlocks, got.Stats)
		}
		if got.Stats.CountedByTime == 0 || got.Stats.CountedByTimePartial != 0 {
			t.Fatalf("expected pure CountedByTime > 0 and CountedByTimePartial == 0, got %+v", got.Stats)
		}
	})

	// 3. Grouped by sort-key column + 1m span on a coarsened 14-day part.
	t.Run("window5m_count_by_collection_and_1m", func(t *testing.T) {
		plan, err := pplPlan(`source=x | stats count() as n by commit.collection, span(_time, 1m) as t | sort t, commit.collection`, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		plan = within(plan, winStart, winEnd)
		want, err := exec.Run(context.Background(), snap, rowRange(plan), exec.Options{})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(context.Background(), snap, plan, exec.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if rendered(got) != rendered(want) {
			t.Fatalf("got:\n%s\nwant:\n%s", rendered(got), rendered(want))
		}
		if got.Stats.Blocks >= int64(totalBlocks)/2 {
			t.Fatalf("expected boundary-only block opens, got %d of %d (%+v)", got.Stats.Blocks, totalBlocks, got.Stats)
		}
		if got.Stats.CountedByTime == 0 || got.Stats.CountedByTimePartial != 0 {
			t.Fatalf("expected pure CountedByTime > 0 and CountedByTimePartial == 0, got %+v", got.Stats)
		}
	})

	// 4. Untimed filter + stats count() by commit.collection: open blocks still
	// avoid timesWithin _time decodes via lazily cached partTimeWindow.
	t.Run("window5m_count_with_untimed_filter", func(t *testing.T) {
		plan, err := pplPlan(`source=x | where kind = 'commit' | stats count() as n by commit.collection | sort commit.collection`, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		plan = within(plan, winStart, winEnd)
		want, err := exec.Run(context.Background(), snap, rowRange(plan), exec.Options{})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(context.Background(), snap, plan, exec.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if rendered(got) != rendered(want) {
			t.Fatalf("got:\n%s\nwant:\n%s", rendered(got), rendered(want))
		}
		if got.Stats.CountedByTime == 0 || got.Stats.CountedByTimePartial != 0 {
			t.Fatalf("expected zero partial _time decodes, got %+v", got.Stats)
		}
	})

	// 5. Sub-minute window: verifies exact parity and that partial _time decodes
	// report in CountedByTimePartial rather than inflating CountedByTime.
	t.Run("sub_minute_window_partial_stats", func(t *testing.T) {
		subLo := winStart.Add(17 * time.Second)
		subHi := winStart.Add(4*time.Minute + 43*time.Second)
		plan, err := pplPlan(`source=x | stats count() as n by commit.collection | sort commit.collection`, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		plan = within(plan, subLo, subHi)
		want, err := exec.Run(context.Background(), snap, rowRange(plan), exec.Options{})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(context.Background(), snap, plan, exec.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if rendered(got) != rendered(want) {
			t.Fatalf("got:\n%s\nwant:\n%s", rendered(got), rendered(want))
		}
		if got.Stats.CountedByTimePartial == 0 {
			t.Fatalf("expected CountedByTimePartial > 0 on sub-minute straddling blocks, got %+v", got.Stats)
		}
	})

	// 6. window5m_tail: sort - _time | head 100 produces exact parity.
	t.Run("window5m_tail", func(t *testing.T) {
		plan, err := pplPlan(`source=x | sort - _time | head 100 | fields _time, kind, did`, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		plan = within(plan, winStart, winEnd)
		want, err := exec.Run(context.Background(), snap, rowRange(plan), exec.Options{})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(context.Background(), snap, plan, exec.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if rendered(got) != rendered(want) {
			t.Fatalf("got:\n%s\nwant:\n%s", rendered(got), rendered(want))
		}
	})

	// 7. ResultCache parity on time-sliced queries.
	t.Run("result_cache_parity", func(t *testing.T) {
		cache := exec.NewResultCache(8<<20, nil)
		plan, err := pplPlan(`source=x | stats count() as n by commit.collection | sort commit.collection`, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		plan = within(plan, winStart, winEnd)
		want, err := exec.Run(context.Background(), snap, rowRange(plan), exec.Options{})
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			got, err := exec.Run(context.Background(), snap, plan, exec.Options{ResultCache: cache})
			if err != nil {
				t.Fatal(err)
			}
			if rendered(got) != rendered(want) {
				t.Fatalf("cached got:\n%s\nwant:\n%s", rendered(got), rendered(want))
			}
		}
	})
}
