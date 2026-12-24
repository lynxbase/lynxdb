package exec_test

import (
	"context"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
)

func BenchmarkWindow5mKeyedMultiDay(b *testing.B) {
	// 256K rows across 64 blocks (4096 rows/block) spanning 14 days so every
	// block spans >2,000 minutes and coarsens per-block timeCounts to 1 hour.
	s, winStart, winEnd := multiDayKeyedStore(b, 256*1024, 4096)
	snap := s.Table().Snapshot()
	defer snap.Release()

	cases := []struct {
		name string
		ppl  string
	}{
		{"count_ungrouped", `source=x | stats count() as n`},
		{"count_by_collection", `source=x | stats count() as n by commit.collection | sort commit.collection`},
		{"count_with_filter", `source=x | where kind = 'commit' | stats count() as n by commit.collection | sort commit.collection`},
		{"tail_100", `source=x | sort - _time | head 100 | fields _time, kind, did`},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			plan, err := pplPlan(tc.ppl, time.Now())
			if err != nil {
				b.Fatal(err)
			}
			plan = within(plan, winStart, winEnd)
			var lastStats exec.Stats
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				res, err := exec.Run(context.Background(), snap, plan, exec.Options{Forgetful: true})
				if err != nil {
					b.Fatal(err)
				}
				lastStats = res.Stats
			}
			b.ReportMetric(float64(lastStats.Blocks), "blocks/op")
			b.ReportMetric(float64(lastStats.CountedByTime), "counted_by_time/op")
			b.ReportMetric(float64(lastStats.CountedByTimePartial), "counted_partial/op")
			b.ReportMetric(float64(lastStats.SkippedByTime), "skipped_by_time/op")
		})
	}
}
