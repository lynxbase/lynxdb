package columnar

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/query"
)

func buildWindowDedupJoinBenchDB(b *testing.B, rows int) *DB {
	b.Helper()
	cfg := testConfig(b.TempDir())
	cfg.Store.MergeFanIn = -1
	db, err := Open(cfg)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })

	if _, _, err := db.Create("web", Settings{TimeFields: []string{"ts"}}); err != nil {
		b.Fatal(err)
	}

	levels := [4]string{"INFO", "WARN", "ERROR", "DEBUG"}
	statuses := [5]int{200, 200, 200, 404, 500}
	var sb strings.Builder
	const chunk = 10_000
	for i := 0; i < rows; i++ {
		ts := 1_700_000_000_000_000 + int64(i)*1000
		svc := fmt.Sprintf("svc-%02d", i%20)
		lvl := levels[i%len(levels)]
		status := statuses[i%len(statuses)]
		latency := (i*37)%250 + 1
		if i%97 == 0 {
			latency = 900 + (i % 200)
		}
		trace := fmt.Sprintf("trace-%05d", i%20000)
		fmt.Fprintf(&sb, `{"ts":%d,"service":%q,"level":%q,"status":%d,"latency_ms":%d,"trace_id":%q,"path":"/api/v1/items/%d"}`+"\n",
			ts, svc, lvl, status, latency, trace, i%100)
		if (i+1)%chunk == 0 || i == rows-1 {
			if rejected, err := appendTo(db, "web", []byte(sb.String())); err != nil || rejected != 0 {
				b.Fatalf("append web: rejected=%d err=%v", rejected, err)
			}
			sb.Reset()
		}
	}
	if err := db.Sync(); err != nil {
		b.Fatal(err)
	}

	return db
}

func BenchmarkWindowDedupJoin(b *testing.B) {
	db := buildWindowDedupJoinBenchDB(b, 200_000)

	cases := []struct {
		name string
		src  string
	}{
		{
			name: "control_stats_avg",
			src:  `source=web | stats avg(latency_ms) as m by service`,
		},
		{
			name: "control_stats_values",
			src:  `source=web | stats values(level) as lv by service`,
		},
		{
			name: "control_dedup1_count",
			src:  `source=web | dedup service | stats count()`,
		},
		{
			name: "list_by_service",
			src:  `source=web | stats list(level) as lv by service`,
		},
		{
			name: "list_filtered_by_service",
			src:  `source=web status >= 500 | stats list(level) as lv, take(level, 10) as tk by service`,
		},
		{
			name: "eventstats_avg_stats_count",
			src:  `source=web | eventstats avg(latency_ms) as m by service | stats count()`,
		},
		{
			name: "eventstats_where_head20",
			src:  `source=web | eventstats avg(latency_ms) as m by service | where latency_ms > 3 * m | head 20`,
		},
		{
			name: "eventstats_filtered_agg",
			src:  `source=web status >= 500 | eventstats avg(latency_ms) as m by service | where latency_ms > 2 * m | stats count() as c by service`,
		},
		{
			name: "streamstats_count_stats_count",
			src:  `source=web | streamstats count() as rn by service | stats count()`,
		},
		{
			name: "streamstats_filtered_where_stats",
			src:  `source=web status >= 500 | streamstats count() as rn, sum(latency_ms) as s by service | where rn <= 50 | stats count() as c, max(s) as ms by service`,
		},
		{
			name: "streamstats_avg_head20",
			src:  `source=web | streamstats avg(latency_ms) as m by service | head 20`,
		},
		{
			name: "streamstats_window5_stats",
			src:  `source=web | streamstats current=false window=5 sum(latency_ms) as s | stats max(s) as ms`,
		},
		{
			name: "dedup2_service_stats_count",
			src:  `source=web | dedup 2 service | stats count()`,
		},
		{
			name: "dedup2_trace_stats_count",
			src:  `source=web | dedup 2 trace_id | stats count()`,
		},
		{
			name: "dedup2_filtered_stats_avg",
			src:  `source=web status >= 500 | dedup 2 service | stats avg(latency_ms) as m by service`,
		},
		{
			name: "dedup2_service_fields",
			src:  `source=web | dedup 2 service | fields _time, service, latency_ms`,
		},
		{
			name: "join_stats_subsearch_count",
			src:  `source=web | join service [ source=web | stats avg(latency_ms) as m by service ] | stats count()`,
		},
		{
			name: "join_stats_where_head20",
			src:  `source=web | join service [ source=web | stats avg(latency_ms) as m by service ] | where latency_ms > 3 * m | head 20`,
		},
		{
			name: "join_left_stats_avg",
			src:  `source=web | join type=left service [ source=web | stats avg(latency_ms) as m by service ] | stats avg(m) as am by service`,
		},
	}

	ctx := context.Background()
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			c, err := query.Compile(tc.src)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				res, err := Run(ctx, c.Plan, db, Options{})
				if err != nil {
					b.Fatal(err)
				}
				if res.Len() == 0 {
					b.Fatal("empty result")
				}
			}
		})
	}
}
