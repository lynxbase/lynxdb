package columnar

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestEventStatsColumnarMatchesRowOracle(t *testing.T) {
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

	docs := []string{
		`{"ts":1700000001000000,"id":1,"service":"api","level":"INFO","latency":10,"code":1}`,
		`{"ts":1700000002000000,"id":2,"service":"api","level":"ERROR","latency":30,"code":1.0}`,
		`{"ts":1700000003000000,"id":3,"service":"api","level":"INFO","latency":50,"code":"1"}`,
		`{"ts":1700000004000000,"id":4,"service":"auth","level":"ERROR","latency":100,"code":2}`,
		`{"ts":1700000005000000,"id":5,"service":"auth","level":"INFO","latency":20,"code":2}`,
		`{"ts":1700000006000000,"id":6,"service":null,"level":"ERROR","latency":40,"code":null}`,
		`{"ts":1700000007000000,"id":7,"level":"ERROR","latency":60}`,
		`{"ts":1700000008000000,"id":8,"service":"billing","level":null,"latency":null,"code":3}`,
		`{"ts":1700000009000000,"id":9,"service":"billing","level":"WARN","latency":80,"code":3}`,
	}
	if rejected, err := appendTo(db, "web", []byte(strings.Join(docs, "\n")+"\n")); err != nil || rejected != 0 {
		t.Fatalf("append web: rejected=%d err=%v", rejected, err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name           string
		src            string
		dialect        query.Dialect
		ordered        bool
		expectColumnar bool
	}{
		{
			name:           "grouped_avg_stats_count",
			src:            `source=web | eventstats avg(latency) as m by service | stats count() as c`,
			dialect:        query.DialectPPL,
			expectColumnar: true,
		},
		{
			name:           "grouped_where_head",
			src:            `source=web | eventstats avg(latency) as m by service | where latency > m | head 5 | fields id, service, latency, m`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "grouped_with_null_and_missing_keys",
			src:            `source=web | eventstats avg(latency) as m, count() as c by service | fields id, service, m, c | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "multi_key_with_partial_nulls",
			src:            `source=web | eventstats sum(latency) as s, count() as c by service, level | fields id, service, level, s, c | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "mixed_numeric_string_key",
			src:            `source=web | eventstats sum(latency) as s, count() as c by code | fields id, code, s, c | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "ungrouped_scalar_and_where",
			src:            `source=web | eventstats avg(latency) as m, max(latency) as mx | where latency >= m | fields id, latency, m, mx | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "ungrouped_list_and_values",
			src:            `source=web | eventstats list(level) as lv, values(service) as sv | fields id, lv, sv | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "grouped_list_and_take",
			src:            `source=web | eventstats list(level) as lv, take(level, 2) as tk by service | fields id, service, lv, tk | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "overwrite_single_partition_key",
			src:            `source=web | eventstats count() as service, avg(latency) as m by service | fields id, service, m | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "overwrite_multiple_partition_keys",
			src:            `source=web | eventstats count() as service, sum(latency) as level by service, level | fields id, service, level | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "chained_eventstats",
			src:            `source=web | eventstats avg(latency) as m by service | eventstats max(m) as max_m | fields id, service, m, max_m | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "earliest_timestamp",
			src:            `source=web | eventstats min(_time) as first_ts by service | fields id, service, first_ts | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "empty_table_grouped",
			src:            `source=empty_web | eventstats avg(latency) as m by service | fields id, m`,
			dialect:        query.DialectPPL,
			expectColumnar: true,
		},
		{
			name:           "empty_table_ungrouped",
			src:            `source=empty_web | eventstats avg(latency) as m | fields id, m`,
			dialect:        query.DialectPPL,
			expectColumnar: true,
		},
		{
			name:           "sql_partition_window",
			src:            `SELECT id, service, avg(latency) OVER (PARTITION BY service) AS m, count(*) OVER () AS tot FROM web ORDER BY id`,
			dialect:        query.DialectSQL,
			ordered:        true,
			expectColumnar: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assertRowsEqualColumnar(t, db, tc.src, tc.dialect, query.Policy{}, tc.ordered, tc.expectColumnar)
		})
	}
}

func TestEventStatsGroupCapFallback(t *testing.T) {
	cfg := testConfig(t.TempDir())
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	if _, _, err := db.Create("web", Settings{TimeFields: []string{"ts"}}); err != nil {
		t.Fatal(err)
	}
	var sb strings.Builder
	for i := range 20 {
		fmt.Fprintf(&sb, `{"ts":%d,"id":%d,"service":"svc-%02d","latency":%d}`+"\n",
			1_700_000_000_000_000+int64(i)*1000, i, i%10, i*10)
	}
	if rejected, err := appendTo(db, "web", []byte(sb.String())); err != nil || rejected != 0 {
		t.Fatalf("append: rejected=%d err=%v", rejected, err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	prev := maxEventStatsGroups
	maxEventStatsGroups = 3
	t.Cleanup(func() { maxEventStatsGroups = prev })

	c, err := query.Compile(`source=web | eventstats avg(latency) as m by service | fields id, service, m | sort id`)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	colRes, err := Run(ctx, c.Plan, db, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if colRes.Columnar {
		t.Fatal("expected fallback to row EventStatsIterator when groups exceed cap")
	}
	rowRes, err := Run(ctx, c.Plan, db, Options{rows: true})
	if err != nil {
		t.Fatal(err)
	}
	got := canonicalResultJSON(t, colRes, true)
	want := canonicalResultJSON(t, rowRes, true)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("fallback mismatch:\ngot:  %v\nwant: %v", got, want)
	}
}
