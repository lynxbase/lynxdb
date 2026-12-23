package columnar

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/query"
)

// BenchmarkNowTimeFilter measures query execution on a 200,000-event multi-partition
// dataset across equivalent earliest=, now() - interval, date_sub(now(), ...),
// curdate(), two-sided window, and control (no time filter) queries.
func BenchmarkNowTimeFilter(b *testing.B) {
	layouts := []struct {
		name    string
		sortKey []string
	}{
		{"default", nil},
		{"keyed", []string{"host"}},
	}

	const totalEvents = 200_000
	now := time.Date(2026, 6, 15, 16, 0, 0, 0, time.UTC)
	// Span 7 days (168 hours) across 14 twelve-hour partitions (14+ blocks).
	span := 7 * 24 * time.Hour
	step := span / totalEvents
	start := now.Add(-span)
	levels := [4]string{"INFO", "WARN", "ERROR", "DEBUG"}
	hosts := [8]string{"web-1", "web-2", "web-3", "web-4", "api-1", "api-2", "api-3", "api-4"}

	var payload bytes.Buffer
	payload.Grow(totalEvents * 96)
	for i := range totalEvents {
		ts := start.Add(time.Duration(i) * step)
		fmt.Fprintf(&payload, `{"ts":%q,"level":%q,"host":%q,"status":%d}`+"\n",
			ts.Format(time.RFC3339Nano),
			levels[i%len(levels)],
			hosts[i%len(hosts)],
			200+(i%5)*100,
		)
	}
	raw := payload.Bytes()

	queries := []struct {
		name string
		ppl  string
	}{
		{"earliest_3h_count", `source=logs earliest=-3h | stats count()`},
		{"now_ge_3h_count", `source=logs | where _time >= now() - interval 3 hour | stats count()`},
		{"now_gt_3h_count", `source=logs | where _time > now() - interval 3 hour | stats count()`},
		{"date_sub_3h_count", `source=logs | where _time > date_sub(now(), interval 3 hour) | stats count()`},
		{"now_window_and_level", `source=logs | where _time > now() - interval 3 hour and _time <= now() - interval 1 hour and level = "ERROR" | stats count() by host`},
		{"date_sub_1mon_count", `source=logs | where _time > date_sub(now(), interval 1 month) | stats count()`},
		{"curdate_count", `source=logs | where _time >= curdate() | stats count()`},
		{"control_level_count", `source=logs | where level = "ERROR" | stats count() by host`},
	}

	compiled := make([]*query.Compiled, len(queries))
	for i, q := range queries {
		c, err := query.Compile(q.ppl)
		if err != nil {
			b.Fatalf("compile %s: %v", q.name, err)
		}
		compiled[i] = c
	}

	ctx := context.Background()
	for _, layout := range layouts {
		b.Run(layout.name, func(b *testing.B) {
			db, err := Open(Config{
				Dir: b.TempDir(),
				Store: colstore.StoreOptions{
					TimeField:     "ts",
					SortKey:       layout.sortKey,
					Partition:     12 * time.Hour,
					BlockRows:     16384,
					BufferBytes:   8 << 20,
					MergeFanIn:    -1,
					FlushInterval: -1,
				},
			})
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = db.Close() })
			if _, err := db.AppendRows("logs", raw, colstore.Intake{}); err != nil {
				b.Fatal(err)
			}
			if err := db.Sync(); err != nil {
				b.Fatal(err)
			}

			for i, q := range queries {
				c := compiled[i]
				b.Run(q.name, func(b *testing.B) {
					b.ReportAllocs()
					var blocks, skipped int64
					var iter int64
					for b.Loop() {
						// Advance the clock slightly each call as real dashboard
						// refreshes do, avoiding artificial part.Misses hits on a
						// frozen timestamp.
						iter++
						clock := now.Add(time.Duration(iter) * time.Nanosecond)
						res, err := Run(ctx, c.Plan, db, Options{Now: clock, Workers: 4})
						if err != nil {
							b.Fatal(err)
						}
						if st, ok := res.Stats(); ok {
							blocks = st.Blocks
							skipped = st.SkippedByTime
						}
					}
					b.ReportMetric(float64(blocks), "blks/op")
					b.ReportMetric(float64(skipped), "skip-time/op")
				})
			}
		})
	}
}
