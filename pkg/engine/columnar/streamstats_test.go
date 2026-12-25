package columnar

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestStreamStatsColumnarMatchesRowOracle(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t.TempDir())
	cfg.Store.MergeFanIn = -1
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	for _, name := range []string{"web", "empty_web"} {
		if _, _, err := db.Create(name, Settings{TimeFields: []string{"ts"}}); err != nil {
			t.Fatal(err)
		}
	}

	// Write across 3 separate parts to verify multi-part snapshot order and
	// cross-part prefix propagation.
	batches := [][]string{
		{
			`{"ts":1700000001000000,"id":1,"service":"api","level":"INFO","status":200,"latency":10,"tag":"b"}`,
			`{"ts":1700000002000000,"id":2,"service":"api","level":"ERROR","status":500,"latency":30,"tag":"a"}`,
			`{"ts":1700000003000000,"id":3,"service":"auth","level":"INFO","status":200,"latency":20,"tag":"c"}`,
			`{"ts":1700000004000000,"id":4,"service":null,"level":"ERROR","status":503,"latency":40,"tag":"z"}`,
		},
		{
			`{"ts":1700000005000000,"id":5,"service":"api","level":"WARN","status":404,"latency":25.5,"tag":"m"}`,
			`{"ts":1700000006000000,"id":6,"service":"auth","level":"ERROR","status":500,"latency":null,"tag":"d"}`,
			`{"ts":1700000007000000,"id":7,"level":"ERROR","status":500,"latency":60,"tag":"e"}`,
			`{"ts":1700000008000000,"id":8,"service":"billing","level":"INFO","status":200,"latency":15,"tag":"k"}`,
		},
		{
			`{"ts":1700000009000000,"id":9,"service":"api","level":"INFO","status":200,"latency":5,"tag":"a"}`,
			`{"ts":1700000010000000,"id":10,"service":"auth","level":"WARN","status":404,"latency":80,"tag":"b"}`,
			`{"ts":1700000011000000,"id":11,"service":"billing","level":"ERROR","status":500,"latency":35,"tag":"y"}`,
			`{"ts":1700000012000000,"id":12,"service":"api","level":"ERROR","status":500,"latency":50,"tag":"z"}`,
		},
	}
	for _, batch := range batches {
		if rejected, err := appendTo(db, "web", []byte(strings.Join(batch, "\n")+"\n")); err != nil || rejected != 0 {
			t.Fatalf("append web: rejected=%d err=%v", rejected, err)
		}
		if err := db.Sync(); err != nil {
			t.Fatal(err)
		}
	}

	cases := []struct {
		name           string
		src            string
		expectColumnar bool
	}{
		{
			name:           "grouped_count_stats_count",
			src:            `source=web | streamstats count() as rn by service | stats count() as c`,
			expectColumnar: true,
		},
		{
			name:           "ungrouped_count_post_filter_stats",
			src:            `source=web | streamstats count() as rn | where rn <= 5 | stats count() as c, max(rn) as mrn`,
			expectColumnar: true,
		},
		{
			name:           "filtered_grouped_where_stats",
			src:            `source=web status >= 400 | streamstats count() as rn, sum(latency) as s by service | where rn <= 2 | stats count() as c, max(s) as ms by service | sort service`,
			expectColumnar: true,
		},
		{
			name:           "current_false_all_aggs_with_float_promotion",
			src:            `source=web | streamstats current=false count() as c, count(latency) as cl, sum(latency) as s, avg(latency) as a, min(latency) as mn, max(latency) as mx by service | stats count() as n, max(c) as mc, max(cl) as mcl, sum(s) as ss, avg(a) as aa, min(mn) as gmn, max(mx) as gmx by service | sort service`,
			expectColumnar: true,
		},
		{
			name:           "multi_key_null_and_missing_keys",
			src:            `source=web | streamstats count() as rn, sum(latency) as s by service, level | stats count() as c, max(rn) as mrn, max(s) as ms by service, level | sort service, level`,
			expectColumnar: true,
		},
		{
			name:           "string_min_max_and_spread",
			src:            `source=web | streamstats min(tag) as tmin, max(tag) as tmax, stddev_samp(latency) as sd, var_pop(latency) as vp by service | stats min(tmin) as a, max(tmax) as b, max(sd) as msd, max(vp) as mvp by service | sort service`,
			expectColumnar: true,
		},
		{
			name:           "filtered_agg_inside_streamstats",
			src:            `source=web | streamstats count(eval(status >= 500)) as errs, sum(latency) as tot by service | stats max(errs) as me, max(tot) as mt by service | sort service`,
			expectColumnar: true,
		},
		{
			name:           "overwrite_input_field",
			src:            `source=web | streamstats sum(latency) as latency, max(latency) as mx by service | stats max(latency) as ml, max(mx) as mm by service | sort service`,
			expectColumnar: true,
		},
		{
			name:           "ungrouped_window_current_true",
			src:            `source=web | streamstats window=3 count() as c, sum(latency) as s, avg(latency) as a, min(latency) as mn, max(latency) as mx | stats max(c) as mc, max(s) as ms, avg(a) as aa, min(mn) as gmn, max(mx) as gmx`,
			expectColumnar: true,
		},
		{
			name:           "ungrouped_window_current_false",
			src:            `source=web | streamstats current=false window=3 count() as c, sum(latency) as s, avg(latency) as a | stats count() as n, max(c) as mc, max(s) as ms, avg(a) as aa`,
			expectColumnar: true,
		},
		{
			name:           "grouped_window_current_false",
			src:            `source=web | streamstats current=false window=2 global=false count() as c, sum(latency) as s, max(tag) as mt by service | stats count() as n, max(c) as mc, max(s) as ms, max(mt) as gmt by service | sort service`,
			expectColumnar: true,
		},
		{
			name:           "head_limit_pushed_below_running_window",
			src:            `source=web | streamstats avg(latency) as m, count() as rn by service | head 5 | fields id, service, rn, m`,
			expectColumnar: false, // TopN(5) runs columnar; StreamStatsIterator runs on 5 rows.
		},
		{
			name:           "head_with_offset_pushed_below_running_window",
			src:            `source=web | streamstats sum(latency) as s, count() as rn by service | head 4 from 3 | fields id, service, rn, s`,
			expectColumnar: false,
		},
		{
			name:           "empty_table",
			src:            `source=empty_web | streamstats count() as rn, sum(latency) as s by service | stats count() as c`,
			expectColumnar: true,
		},
	}

	ctx := context.Background()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := query.Compile(tc.src)
			if err != nil {
				t.Fatalf("compile %q: %v", tc.src, err)
			}
			// Row oracle must run with Workers=1 so snapshot scan order is deterministic.
			wantRes, err := Run(ctx, c.Plan, db, Options{rows: true, Workers: 1})
			if err != nil {
				t.Fatalf("row oracle %q: %v", tc.src, err)
			}
			want := render(wantRes.Maps())

			for _, workers := range []int{1, 8} {
				gotRes, err := Run(ctx, c.Plan, db, Options{Workers: workers})
				if err != nil {
					t.Fatalf("columnar (workers=%d) %q: %v", workers, tc.src, err)
				}
				if gotRes.Columnar != tc.expectColumnar {
					t.Fatalf("workers=%d %q: columnar=%v, want %v", workers, tc.src, gotRes.Columnar, tc.expectColumnar)
				}
				got := render(gotRes.Maps())
				if got != want {
					t.Fatalf("workers=%d %q:\n got  %s\n want %s", workers, tc.src, got, want)
				}
			}
		})
	}
}

func TestStreamStatsMultiBlockSnapshotOrder(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t.TempDir())
	cfg.Store.MergeFanIn = -1
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	if _, _, err := db.Create("events", Settings{TimeFields: []string{"ts"}}); err != nil {
		t.Fatal(err)
	}

	// Insert 30,000 rows across 3 flushes so multiple parts and multiple blocks
	// are processed concurrently across workers in Phase 1 and Phase 3.
	var sb strings.Builder
	for p := 0; p < 3; p++ {
		sb.Reset()
		for i := 0; i < 10_000; i++ {
			id := p*10_000 + i
			svc := fmt.Sprintf("svc-%02d", id%17)
			val := (id*13)%97 + 1
			fmt.Fprintf(&sb, `{"ts":%d,"id":%d,"service":%q,"val":%d}`+"\n",
				1_700_000_000_000_000+int64(id)*1000, id, svc, val)
		}
		if rejected, err := appendTo(db, "events", []byte(sb.String())); err != nil || rejected != 0 {
			t.Fatalf("append part %d: rejected=%d err=%v", p, rejected, err)
		}
		if err := db.Sync(); err != nil {
			t.Fatal(err)
		}
	}

	queries := []string{
		`source=events | streamstats count() as rn, sum(val) as s by service | where rn <= 25 | stats count() as c, sum(s) as ts, max(rn) as mrn by service | sort service`,
		`source=events | streamstats current=false window=5 sum(val) as s | stats count() as c, max(s) as ms, sum(s) as ts`,
		`source=events | streamstats current=false window=4 global=false sum(val) as s by service | where s > 150 | stats count() as c, max(s) as ms by service | sort service`,
	}

	ctx := context.Background()
	for i, src := range queries {
		t.Run(fmt.Sprintf("q%d", i), func(t *testing.T) {
			c, err := query.Compile(src)
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			wantRes, err := Run(ctx, c.Plan, db, Options{rows: true, Workers: 1})
			if err != nil {
				t.Fatalf("oracle: %v", err)
			}
			want := render(wantRes.Maps())

			gotRes, err := Run(ctx, c.Plan, db, Options{Workers: 8})
			if err != nil {
				t.Fatalf("columnar: %v", err)
			}
			if !gotRes.Columnar {
				t.Fatalf("expected columnar=true for %q", src)
			}
			if got := render(gotRes.Maps()); got != want {
				t.Fatalf("mismatch for %q:\n got  %s\n want %s", src, got, want)
			}
		})
	}
}
