package columnar

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/spill"
)

func canonicalResultJSON(t *testing.T, res *Result, ordered bool) []string {
	t.Helper()
	var lines []string
	var buf []byte
	for i := 0; i < res.Len(); i++ {
		buf = res.AppendJSON(buf[:0], i)
		// Normalize JSON object key order so map-backed row results and
		// columnar results compare byte-identically regardless of key order.
		var obj map[string]any
		if err := json.Unmarshal(buf, &obj); err != nil {
			t.Fatalf("unmarshal row %d (%s): %v", i, buf, err)
		}
		norm, err := json.Marshal(obj)
		if err != nil {
			t.Fatal(err)
		}
		lines = append(lines, string(norm))
	}
	if !ordered {
		sort.Strings(lines)
	}

	return lines
}

func assertRowsEqualColumnar(t *testing.T, db *DB, src string, dialect query.Dialect, policy query.Policy, ordered bool, expectColumnar bool) *Result {
	t.Helper()
	var (
		c   *query.Compiled
		err error
	)
	opts := query.Options{Dialect: dialect}
	if policy.Active() {
		c, err = policy.CompileWith(src, opts)
	} else {
		c, err = query.CompileWith(src, opts)
	}
	if err != nil {
		t.Fatalf("compile %q: %v", src, err)
	}

	ctx := context.Background()
	colRes, err := Run(ctx, c.Plan, db, Options{})
	if err != nil {
		t.Fatalf("columnar Run %q: %v", src, err)
	}
	rowRes, err := Run(ctx, c.Plan, db, Options{rows: true})
	if err != nil {
		t.Fatalf("rows Run %q: %v", src, err)
	}

	if expectColumnar && !colRes.Columnar {
		t.Fatalf("query %q did not run fully columnar (Columnar=false)", src)
	}

	got := canonicalResultJSON(t, colRes, ordered)
	want := canonicalResultJSON(t, rowRes, ordered)
	if len(got) != len(want) {
		t.Fatalf("query %q: row count mismatch: columnar=%d rows=%d\ncol=%v\nrow=%v", src, len(got), len(want), got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("query %q: row %d mismatch:\n  col: %s\n  row: %s", src, i, got[i], want[i])
		}
	}

	return colRes
}

func TestVectorizedLookupDifferentialAndPushdown(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t.TempDir())
	cfg.Store.MergeFanIn = -1
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	for _, name := range []string{"otel_logs", "service_tiers", "dup_tiers", "tier_regions"} {
		if _, _, err := db.Create(name, Settings{TimeFields: []string{"ts"}}); err != nil {
			t.Fatal(err)
		}
	}

	logsDocs := []string{
		`{"ts":1700000001000000,"id":1,"ServiceName":"payment","env":"prod","SeverityNumber":17,"owner":"existing-owner","Body":"pay err","secret":"s1"}`,
		`{"ts":1700000002000000,"id":2,"ServiceName":"payment","env":"staging","SeverityNumber":9,"Body":"pay ok","secret":"s2"}`,
		`{"ts":1700000003000000,"id":3,"ServiceName":"checkout","env":"prod","SeverityNumber":21,"owner":null,"Body":"chk fail","secret":"s3"}`,
		`{"ts":1700000004000000,"id":4,"ServiceName":"auth","env":"prod","SeverityNumber":13,"owner":"left-auth","Body":"auth warn","secret":"s4"}`,
		`{"ts":1700000005000000,"id":5,"ServiceName":"unknown","env":"prod","SeverityNumber":9,"owner":"left-unk","Body":"unk","secret":"s5"}`,
		`{"ts":1700000006000000,"id":6,"ServiceName":null,"env":"prod","SeverityNumber":5,"owner":"left-null","Body":"null svc","secret":"s6"}`,
		`{"ts":1700000007000000,"id":7,"env":"prod","SeverityNumber":5,"Body":"missing svc","secret":"s7"}`,
	}
	// service_tiers: unique keys, includes null payload (auth.tier=null) and null key row.
	tiersDocs := []string{
		`{"ts":1700000000000001,"ServiceName":"payment","env":"prod","tier":"tier0","owner":"team-pay","priority":1,"secret":"dim-s1"}`,
		`{"ts":1700000000000002,"ServiceName":"checkout","env":"prod","tier":"tier0","owner":"team-chk","priority":2,"secret":"dim-s2"}`,
		`{"ts":1700000000000003,"ServiceName":"auth","env":"prod","tier":null,"owner":"team-auth","priority":3,"secret":"dim-s3"}`,
		`{"ts":1700000000000004,"ServiceName":null,"env":"prod","tier":"bad","owner":"bad-owner","priority":99}`,
	}
	// dup_tiers: duplicate ServiceName keys to test first-wins (PPL lookup) vs multi-row (SQL LEFT JOIN).
	dupDocs := []string{
		`{"ts":1700000000000001,"ServiceName":"payment","tier":"first-pay","owner":"first-owner"}`,
		`{"ts":1700000000000002,"ServiceName":"payment","tier":"second-pay","owner":"second-owner"}`,
		`{"ts":1700000000000003,"ServiceName":"checkout","tier":"only-chk","owner":"chk-owner"}`,
	}
	regionsDocs := []string{
		`{"ts":1700000000000001,"tier":"tier0","region":"eu-north-1"}`,
		`{"ts":1700000000000002,"tier":"tier1","region":"us-east-1"}`,
	}
	for name, docs := range map[string][]string{
		"otel_logs":     logsDocs,
		"service_tiers": tiersDocs,
		"dup_tiers":     dupDocs,
		"tier_regions":  regionsDocs,
	} {
		if rejected, err := appendTo(db, name, []byte(strings.Join(docs, "\n")+"\n")); err != nil || rejected != 0 {
			t.Fatalf("append %s: rejected=%d err=%v", name, rejected, err)
		}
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
			name:           "ppl_lookup_replace_absent_target_stats",
			src:            `source=otel_logs | lookup service_tiers ServiceName replace tier | stats count() as cnt by tier | sort - cnt`,
			dialect:        query.DialectPPL,
			expectColumnar: true,
		},
		{
			name:           "ppl_lookup_replace_present_target_preserves_unmatched_and_replaces_with_null",
			src:            `source=otel_logs | lookup service_tiers ServiceName replace owner | fields id, ServiceName, owner | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "ppl_lookup_replace_present_target_matched_null_overwrites_left",
			src:            `source=otel_logs | lookup service_tiers ServiceName replace tier as owner | fields id, ServiceName, owner | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "ppl_lookup_append_present_target_keeps_nonnull_left",
			src:            `source=otel_logs | lookup service_tiers ServiceName append owner | fields id, ServiceName, owner | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "ppl_lookup_append_stats",
			src:            `source=otel_logs | lookup service_tiers ServiceName append owner | stats count() as cnt by owner | sort - cnt`,
			dialect:        query.DialectPPL,
			expectColumnar: true,
		},
		{
			name:           "ppl_lookup_duplicate_keys_first_wins",
			src:            `source=otel_logs | lookup dup_tiers ServiceName replace tier | fields id, ServiceName, tier | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "ppl_lookup_multi_key",
			src:            `source=otel_logs | lookup service_tiers ServiceName, env replace tier, priority | fields id, ServiceName, env, tier, priority | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "ppl_lookup_filter_on_looked_up_column",
			src:            `source=otel_logs | lookup service_tiers ServiceName replace tier | where tier = 'tier0' | stats count() as cnt`,
			dialect:        query.DialectPPL,
			expectColumnar: true,
		},
		{
			name:           "ppl_lookup_chained",
			src:            `source=otel_logs | lookup service_tiers ServiceName replace tier | lookup tier_regions tier replace region | stats count() as cnt by region`,
			dialect:        query.DialectPPL,
			expectColumnar: true,
		},
		{
			name:           "sql_left_join_unique_dim_vectorized",
			src:            `SELECT t.tier, count(*) AS cnt FROM otel_logs l LEFT JOIN service_tiers t ON l.ServiceName = t.ServiceName GROUP BY t.tier`,
			dialect:        query.DialectSQL,
			expectColumnar: true,
		},
		{
			name:           "sql_left_join_three_way_vectorized",
			src:            `SELECT l.id, t.tier, r.region FROM otel_logs l LEFT JOIN service_tiers t ON l.ServiceName = t.ServiceName LEFT JOIN tier_regions r ON t.tier = r.tier ORDER BY l.id`,
			dialect:        query.DialectSQL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "sql_left_join_duplicate_keys_falls_back_cleanly",
			src:            `SELECT l.id, d.tier FROM otel_logs l LEFT JOIN dup_tiers d ON l.ServiceName = d.ServiceName ORDER BY l.id, d.tier`,
			dialect:        query.DialectSQL,
			ordered:        true,
			expectColumnar: false,
		},
		{
			name:           "sql_left_join_is_null_not_pushed_to_right",
			src:            `SELECT l.id, t.tier FROM otel_logs l LEFT JOIN service_tiers t ON l.ServiceName = t.ServiceName WHERE t.tier IS NULL ORDER BY l.id`,
			dialect:        query.DialectSQL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "sql_left_join_strict_right_filter_converts_to_inner",
			src:            `SELECT l.id, t.tier FROM otel_logs l LEFT JOIN service_tiers t ON l.ServiceName = t.ServiceName WHERE t.tier = 'tier0' ORDER BY l.id`,
			dialect:        query.DialectSQL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "ppl_inner_join_stats_subsearch_count",
			src:            `source=otel_logs | join ServiceName [ source=otel_logs | stats avg(SeverityNumber) as avg_sev by ServiceName ] | stats count() as cnt`,
			dialect:        query.DialectPPL,
			expectColumnar: true,
		},
		{
			name:           "ppl_inner_join_stats_subsearch_open_output",
			src:            `source=otel_logs | join ServiceName [ source=otel_logs | stats avg(SeverityNumber) as avg_sev by ServiceName ] | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "ppl_inner_join_stats_subsearch_where_head",
			src:            `source=otel_logs | join ServiceName [ source=otel_logs | stats avg(SeverityNumber) as avg_sev by ServiceName ] | where SeverityNumber >= avg_sev | fields id, ServiceName, avg_sev | sort id | head 3`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "ppl_left_join_stats_subsearch_avg",
			src:            `source=otel_logs | join type=left ServiceName [ source=otel_logs | stats avg(SeverityNumber) as avg_sev by ServiceName ] | stats avg(avg_sev) as m by ServiceName`,
			dialect:        query.DialectPPL,
			expectColumnar: true,
		},
		{
			name:           "ppl_inner_join_overwrite_false",
			src:            `source=otel_logs | join overwrite=false ServiceName [ source=otel_logs | stats avg(SeverityNumber) as avg_sev by ServiceName ] | fields id, ServiceName, avg_sev | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "ppl_inner_join_empty_right",
			src:            `source=otel_logs | join ServiceName [ source=otel_logs | where SeverityNumber > 999 | stats avg(SeverityNumber) as avg_sev by ServiceName ] | stats count() as cnt`,
			dialect:        query.DialectPPL,
			expectColumnar: true,
		},
		{
			name:           "ppl_inner_join_duplicate_keys_falls_back_cleanly",
			src:            `source=otel_logs | join ServiceName [ source=dup_tiers ] | fields id, ServiceName, tier | sort id, tier`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: false,
		},
		{
			name:           "ppl_inner_join_max1_duplicate_keys_vectorized",
			src:            `source=otel_logs | join max=1 ServiceName [ source=dup_tiers | fields ServiceName, tier ] | fields id, ServiceName, tier | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "sql_inner_join_unique_dim_vectorized",
			src:            `SELECT l.id, t.tier FROM otel_logs l INNER JOIN service_tiers t ON l.ServiceName = t.ServiceName ORDER BY l.id`,
			dialect:        query.DialectSQL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "sql_cte_alias_filter_pushdown_and_pruning",
			src:            `WITH e AS (SELECT _time, ServiceName AS svc, Body FROM otel_logs) SELECT count(*) AS cnt FROM e WHERE svc = 'payment'`,
			dialect:        query.DialectSQL,
			expectColumnar: true,
		},
		{
			name:           "sql_materialized_cte_multi_ref_join",
			src:            `WITH t AS MATERIALIZED (SELECT ServiceName, tier, priority FROM service_tiers) SELECT l.id, a.tier, b.priority FROM otel_logs l LEFT JOIN t a ON l.ServiceName = a.ServiceName LEFT JOIN t b ON l.ServiceName = b.ServiceName ORDER BY l.id`,
			dialect:        query.DialectSQL,
			ordered:        true,
			expectColumnar: true,
		},
		{
			name:           "sql_window_and_union_pruned",
			src:            `SELECT ServiceName, count(*) OVER (PARTITION BY ServiceName) AS svc_cnt FROM (SELECT ServiceName FROM otel_logs UNION ALL SELECT ServiceName FROM service_tiers) u`,
			dialect:        query.DialectSQL,
			expectColumnar: false,
		},
		{
			name:           "ppl_eventstats_and_fillnull_pruned",
			src:            `source=otel_logs | fillnull value='none' ServiceName | eventstats count() as svc_cnt by ServiceName | fields id, ServiceName, svc_cnt | sort id`,
			dialect:        query.DialectPPL,
			ordered:        true,
			expectColumnar: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assertRowsEqualColumnar(t, db, tc.src, tc.dialect, query.Policy{}, tc.ordered, tc.expectColumnar)
		})
	}

	t.Run("policy_hidden_fields_preserved_across_lookup_and_cte", func(t *testing.T) {
		pol, err := (query.Policy{}).Narrow("", []string{"secret"})
		if err != nil {
			t.Fatal(err)
		}
		assertRowsEqualColumnar(t, db, `source=otel_logs | lookup service_tiers ServiceName replace secret | fields id, secret | sort id`, query.DialectPPL, pol, true, true)
		assertRowsEqualColumnar(t, db, `SELECT l.id, t.secret FROM otel_logs l LEFT JOIN service_tiers t ON l.ServiceName = t.ServiceName ORDER BY l.id`, query.DialectSQL, pol, true, true)
		assertRowsEqualColumnar(t, db, `WITH e AS (SELECT id, ServiceName AS svc, secret FROM otel_logs) SELECT id, svc, secret FROM e WHERE svc = 'payment' ORDER BY id`, query.DialectSQL, pol, true, false)
	})
}

func TestLookupRowCapAndMemoryLimitFallback(t *testing.T) {
	cfg := testConfig(t.TempDir())
	cfg.Store.MergeFanIn = -1
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	for _, name := range []string{"facts", "dim"} {
		if _, _, err := db.Create(name, Settings{TimeFields: []string{"ts"}}); err != nil {
			t.Fatal(err)
		}
	}

	var factLines, dimLines []string
	for i := 0; i < 50; i++ {
		factLines = append(factLines, fmt.Sprintf(`{"ts":%d,"id":%d,"k":"svc-%04d","val":%d}`, 1700000000000000+i*1000, i, i%200, i))
	}
	for i := 0; i < 200; i++ {
		dimLines = append(dimLines, fmt.Sprintf(`{"ts":%d,"k":"svc-%04d","tier":"tier-%d","payload":"%s"}`, 1700000000000000+i*1000, i, i%5, strings.Repeat("x", 4096)))
	}
	if rejected, err := appendTo(db, "facts", []byte(strings.Join(factLines, "\n")+"\n")); err != nil || rejected != 0 {
		t.Fatalf("append facts: rejected=%d err=%v", rejected, err)
	}
	if rejected, err := appendTo(db, "dim", []byte(strings.Join(dimLines, "\n")+"\n")); err != nil || rejected != 0 {
		t.Fatalf("append dim: rejected=%d err=%v", rejected, err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	t.Run("row_cap_exceeded_falls_back_to_general_join", func(t *testing.T) {
		prev := maxLookupRows
		maxLookupRows = 50
		t.Cleanup(func() { maxLookupRows = prev })

		c, err := query.CompileWith(`source=facts | lookup dim k replace tier | stats count() as cnt by tier`, query.Options{Dialect: query.DialectPPL})
		if err != nil {
			t.Fatal(err)
		}
		res, err := Run(context.Background(), c.Plan, db, Options{})
		if err != nil {
			t.Fatal(err)
		}
		if res.Columnar {
			t.Fatalf("expected fallback to general join when right rows (200) > cap (50)")
		}
		rowRes, err := Run(context.Background(), c.Plan, db, Options{rows: true})
		if err != nil {
			t.Fatal(err)
		}
		got := canonicalResultJSON(t, res, false)
		want := canonicalResultJSON(t, rowRes, false)
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Fatalf("fallback output mismatch:\ngot:  %v\nwant: %v", got, want)
		}
	})

	t.Run("tight_memory_limit_returns_limit_error_without_leak", func(t *testing.T) {
		for _, capBytes := range []int64{128 << 10, 512 << 10, 2 << 20} {
			t.Run(mem.FormatBytesCompact(capBytes), func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				budget := mem.NewBudget(capBytes, cancel)
				ctx = mem.WithBudget(ctx, budget)

				c, err := query.CompileWith(`source=facts | lookup dim k replace payload | stats count() by payload`, query.Options{Dialect: query.DialectPPL})
				if err != nil {
					t.Fatal(err)
				}
				res, err := Run(ctx, c.Plan, db, Options{})
				if capBytes <= 512<<10 {
					var le *mem.LimitError
					if !errors.As(err, &le) {
						t.Fatalf("cap=%s: expected *mem.LimitError, got res=%v err=%v", mem.FormatBytesCompact(capBytes), res != nil, err)
					}
				} else if err != nil {
					t.Fatalf("cap=%s: unexpected error: %v", mem.FormatBytesCompact(capBytes), err)
				}
				if used := budget.Used(); used != 0 {
					t.Fatalf("cap=%s: leaked memory budget bytes: %d", mem.FormatBytesCompact(capBytes), used)
				}
			})
		}
	})

	t.Run("tight_memory_limit_with_spill_store_zero_leak", func(t *testing.T) {
		store := spill.NewLocalStore(spill.Config{Dir: t.TempDir(), MaxBytes: 64 << 20})
		defer store.Close()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		budget := mem.NewBudget(256<<10, cancel)
		ctx = mem.WithBudget(ctx, budget)
		ctx = spill.WithStore(ctx, store)

		c, err := query.CompileWith(`source=facts | lookup dim k replace payload | stats count() by payload`, query.Options{Dialect: query.DialectPPL})
		if err != nil {
			t.Fatal(err)
		}
		_, err = Run(ctx, c.Plan, db, Options{})
		if err != nil {
			var le *mem.LimitError
			if !errors.As(err, &le) {
				t.Fatalf("expected clean fallback or *mem.LimitError, got %v", err)
			}
		}
		if used := budget.Used(); used != 0 {
			t.Fatalf("leaked memory budget bytes: %d", used)
		}
	})
}
