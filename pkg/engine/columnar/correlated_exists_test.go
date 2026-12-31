package columnar

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/spill"
)

func TestAllSemiJoinAndExistsFormsAgree(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(201, 99))
	base := testNow.Add(-1e9).UnixMicro()
	const n = 2000
	traces := make([]string, 300)
	for i := range traces {
		traces[i] = fmt.Sprintf("%016x%016x", rng.Uint64(), rng.Uint64())
	}
	var docs []string
	for i := range n {
		r := rng.IntN(100)
		var svc, tid string
		switch {
		case r < 45:
			svc = "cart"
			tid = traces[rng.IntN(len(traces))]
		case r < 55:
			svc = "payment"
			tid = traces[rng.IntN(60)]
		default:
			svc = "frontend"
			tid = traces[rng.IntN(len(traces))]
		}
		body := "request ok"
		switch rng.IntN(10) {
		case 0:
			body = "request error talking to upstream"
		case 1:
			body = "handler failed with timeout"
		}
		if i%50 == 0 {
			tid = ""
		}
		if i%97 == 0 {
			docs = append(docs, fmt.Sprintf(`{"ts":%d,"id":%d,"ServiceName":%q,"TraceId":null,"Body":%q}`, base+int64(i), i, svc, body))
			continue
		}
		docs = append(docs, fmt.Sprintf(`{"ts":%d,"id":%d,"ServiceName":%q,"TraceId":%q,"Body":%q}`, base+int64(i), i, svc, tid, body))
	}
	tables := testTables{"otel_logs": tableOfOpts(t, part.Options{}, docs...)}

	// All positive forms compute the exact same distinct TraceId count.
	positiveForms := []struct {
		name string
		ppl  string
	}{
		{"in_stats_by", `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') AND TraceId IN [ source=otel_logs | where ServiceName = 'payment' | stats count() by TraceId | fields TraceId ] | stats dc(TraceId) as c`},
		{"in_fields", `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') AND TraceId IN [ source=otel_logs | where ServiceName = 'payment' | fields TraceId ] | stats dc(TraceId) as c`},
		{"in_dedup_fields", `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') AND TraceId IN [ source=otel_logs | where ServiceName = 'payment' | dedup TraceId | fields TraceId ] | stats dc(TraceId) as c`},
		{"dedup_in_count", `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') | dedup TraceId | where TraceId IN [ source=otel_logs | where ServiceName = 'payment' | fields TraceId ] | stats count() as c`},
		{"left_semi_join", `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') | left semi join left=a right=b on a.TraceId = b.TraceId [ source=otel_logs | where ServiceName = 'payment' ] | stats dc(TraceId) as c`},
		{"exists_aliased", `source=otel_logs as a | where a.TraceId != '' AND match(a.Body, 'error failed') | where exists [ source=otel_logs as b | where b.ServiceName = 'payment' AND a.TraceId = b.TraceId ] | stats dc(TraceId) as c`},
		{"exists_swapped", `source=otel_logs as a | where a.TraceId != '' AND a.ServiceName = 'payment' | where exists [ source=otel_logs as b | where b.TraceId != '' AND match(b.Body, 'error failed') AND a.TraceId = b.TraceId ] | stats dc(a.TraceId) as c`},
		{"in_swapped", `source=otel_logs | where TraceId != '' AND ServiceName = 'payment' AND TraceId IN [ source=otel_logs | where TraceId != '' AND match(Body, 'error failed') | fields TraceId ] | stats dc(TraceId) as c`},
		{"semi_swapped", `source=otel_logs | where TraceId != '' AND ServiceName = 'payment' | left semi join left=a right=b on a.TraceId = b.TraceId [ source=otel_logs | where TraceId != '' AND match(Body, 'error failed') ] | stats dc(TraceId) as c`},
	}

	var wantPos int64 = -1
	for _, tc := range positiveForms {
		t.Run(tc.name, func(t *testing.T) {
			res := assertQueriesAgree(t, tables, tc.ppl)
			if !res.Columnar {
				t.Fatalf("%s: expected columnar execution", tc.name)
			}
			got := res.Maps()[0]["c"].AsInt()
			if wantPos < 0 {
				wantPos = got
			} else if got != wantPos {
				t.Fatalf("%s: got %d, want %d", tc.name, got, wantPos)
			}
		})
	}
	if wantPos <= 0 {
		t.Fatalf("expected positive intersection count, got %d", wantPos)
	}

	// Negative forms: NOT EXISTS, left anti join, and NOT IN (with dedup
	// dropping nulls in the subquery) must all agree on non-null outer TraceId.
	negativeForms := []struct {
		name string
		ppl  string
	}{
		{"not_in_dedup", `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') AND TraceId NOT IN [ source=otel_logs | where ServiceName = 'payment' | dedup TraceId | fields TraceId ] | stats dc(TraceId) as c`},
		{"not_exists", `source=otel_logs as a | where a.TraceId != '' AND match(a.Body, 'error failed') | where not exists [ source=otel_logs as b | where b.ServiceName = 'payment' AND a.TraceId = b.TraceId ] | stats dc(TraceId) as c`},
		{"left_anti_join", `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') | left anti join left=a right=b on a.TraceId = b.TraceId [ source=otel_logs | where ServiceName = 'payment' ] | stats dc(TraceId) as c`},
		{"dedup_not_exists_count", `source=otel_logs as a | where a.TraceId != '' AND match(a.Body, 'error failed') | dedup a.TraceId | where not exists [ source=otel_logs as b | where b.ServiceName = 'payment' AND a.TraceId = b.TraceId ] | stats count() as c`},
		{"not_exists_big_sub", `source=otel_logs as a | where a.TraceId != '' AND match(a.Body, 'error failed') | where not exists [ source=otel_logs as b | where b.ServiceName = 'cart' AND a.TraceId = b.TraceId ] | stats dc(TraceId) as c`},
		{"left_anti_big_sub", `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') | left anti join left=a right=b on a.TraceId = b.TraceId [ source=otel_logs | where ServiceName = 'cart' ] | stats dc(TraceId) as c`},
	}
	var wantNegPay, wantNegCart int64 = -1, -1
	for _, tc := range negativeForms {
		t.Run(tc.name, func(t *testing.T) {
			res := assertQueriesAgree(t, tables, tc.ppl)
			if !res.Columnar {
				t.Fatalf("%s: expected columnar execution", tc.name)
			}
			got := res.Maps()[0]["c"].AsInt()
			if tc.name == "not_exists_big_sub" || tc.name == "left_anti_big_sub" {
				if wantNegCart < 0 {
					wantNegCart = got
				} else if got != wantNegCart {
					t.Fatalf("%s: got %d, want %d", tc.name, got, wantNegCart)
				}
				return
			}
			if wantNegPay < 0 {
				wantNegPay = got
			} else if got != wantNegPay {
				t.Fatalf("%s: got %d, want %d", tc.name, got, wantNegPay)
			}
		})
	}
}

func TestCorrelatedExistsAndSemiJoinEdgeCases(t *testing.T) {
	t.Parallel()
	base := testNow.Add(-1e9).UnixMicro()
	docs := []string{
		fmt.Sprintf(`{"ts":%d,"id":1,"grp":"a","k":"0123456789abcdef0123456789abcdef","k2":"x"}`, base+1),
		fmt.Sprintf(`{"ts":%d,"id":2,"grp":"a","k":"00000000000000000000000000000042","k2":"y"}`, base+2),
		fmt.Sprintf(`{"ts":%d,"id":3,"grp":"a","k":"42","k2":"x"}`, base+3),
		fmt.Sprintf(`{"ts":%d,"id":4,"grp":"a","k":42,"k2":"x"}`, base+4),
		fmt.Sprintf(`{"ts":%d,"id":5,"grp":"a","k":42.0,"k2":"y"}`, base+5),
		fmt.Sprintf(`{"ts":%d,"id":6,"grp":"a","k":null,"k2":"x"}`, base+6),
		fmt.Sprintf(`{"ts":%d,"id":7,"grp":"a","k2":"x"}`, base+7), // missing k
		fmt.Sprintf(`{"ts":%d,"id":8,"grp":"a","k":"","k2":"z"}`, base+8),
		fmt.Sprintf(`{"ts":%d,"id":9,"grp":"a","k":true,"k2":"x"}`, base+9),
		fmt.Sprintf(`{"ts":%d,"id":10,"grp":"a","k":"only-a","k2":"x"}`, base+10),
		fmt.Sprintf(`{"ts":%d,"id":11,"grp":"b","k":"0123456789abcdef0123456789abcdef","k2":"x"}`, base+11),
		fmt.Sprintf(`{"ts":%d,"id":12,"grp":"b","k":"42","k2":"x"}`, base+12),
		fmt.Sprintf(`{"ts":%d,"id":13,"grp":"b","k":null,"k2":"x"}`, base+13),
		fmt.Sprintf(`{"ts":%d,"id":14,"grp":"b","k2":"x"}`, base+14), // missing k
		fmt.Sprintf(`{"ts":%d,"id":15,"grp":"b","k":"","k2":"z"}`, base+15),
		fmt.Sprintf(`{"ts":%d,"id":16,"grp":"b","k":true,"k2":"x"}`, base+16),
		fmt.Sprintf(`{"ts":%d,"id":17,"grp":"c","k":100,"k2":"x"}`, base+17),
		fmt.Sprintf(`{"ts":%d,"id":18,"grp":"c","k":"0123456789abcdef0123456789abcdef","k2":"x"}`, base+18),
	}

	for _, partDict := range []bool{false, true} {
		t.Run(fmt.Sprintf("dict_%v", partDict), func(t *testing.T) {
			tables := testTables{"t": tableOfOpts(t, part.Options{Dictionary: partDict}, docs...)}
			queries := []string{
				// Correlated EXISTS & NOT EXISTS with nulls on both sides and mixed types.
				`source=t as x | where x.grp = 'a' AND exists [ source=t as y | where y.grp = 'b' AND x.k = y.k ] | fields id`,
				`source=t as x | where x.grp = 'a' AND not exists [ source=t as y | where y.grp = 'b' AND x.k = y.k ] | fields id`,
				// Swapped equality order (inner = outer).
				`source=t as x | where x.grp = 'a' AND exists [ source=t as y | where y.grp = 'b' AND y.k = x.k ] | fields id`,
				// Search-level exists / not exists (OpenSearch PPL form).
				`source=t as t1 exists [ source=t as t2 | where t2.grp = 'b' AND t1.k = t2.k ] | fields id`,
				`source=t as t1 not exists [ source=t as t2 | where t2.grp = 'b' AND t1.k = t2.k ] | fields id`,
				// Empty inner result: EXISTS -> 0 rows, NOT EXISTS -> all rows including NULLs.
				`source=t as x | where x.grp = 'a' AND exists [ source=t as y | where y.grp = 'none' AND x.k = y.k ] | fields id`,
				`source=t as x | where x.grp = 'a' AND not exists [ source=t as y | where y.grp = 'none' AND x.k = y.k ] | fields id`,
				// Composite multi-key correlated EXISTS / NOT EXISTS.
				`source=t as x | where x.grp = 'a' AND exists [ source=t as y | where y.grp = 'b' AND x.k = y.k AND x.k2 = y.k2 ] | fields id`,
				`source=t as x | where x.grp = 'a' AND not exists [ source=t as y | where y.grp = 'b' AND x.k = y.k AND x.k2 = y.k2 ] | fields id`,
				// Correlated EXISTS inside OR and eval (three-valued context -> still strictly bool!).
				`source=t as x | where x.id = 10 OR exists [ source=t as y | where y.grp = 'b' AND x.k = y.k ] | fields id`,
				`source=t as x | where x.grp = 'a' | eval hit = exists [ source=t as y | where y.grp = 'b' AND x.k = y.k ] | fields id, hit`,
				`source=t as x | where x.grp = 'a' | eval miss = not exists [ source=t as y | where y.grp = 'b' AND x.k = y.k ] | fields id, miss`,
				// Nested correlated EXISTS.
				`source=t as a | where a.grp = 'a' AND exists [ source=t as b | where b.grp = 'b' AND a.k = b.k AND exists [ source=t as c | where c.grp = 'c' AND b.k = c.k ] ] | fields id`,
				// Correlated EXISTS with commands before and after correlation.
				`source=t as a | where a.grp = 'a' AND exists [ source=t as b | where b.grp = 'b' | stats count() as cnt by k | where cnt >= 1 AND a.k = k ] | fields id`,
				`source=t as a | where a.grp = 'a' AND exists [ source=t as b | where a.k = b.k | fields b.grp | where b.grp = 'b' ] | fields id`,
				`source=t as a | where a.grp = 'a' AND exists [ source=t as b | where b.grp = 'b' AND a.k = b.k | head 1 ] | fields id`,
				// Source-name qualification without alias.
				`source=t | where grp = 'a' AND exists [ source=t as b | where b.grp = 'b' AND t.k = b.k ] | fields id`,
				// Left semi and left anti joins on mixed types and nulls (must match join_grace exactly!).
				`source=t | where grp = 'a' | left semi join left=l right=r on l.k = r.k [ source=t | where grp = 'b' ] | fields id`,
				`source=t | where grp = 'a' | left anti join left=l right=r on l.k = r.k [ source=t | where grp = 'b' ] | fields id`,
				`source=t | where grp = 'a' | left semi join left=l right=r on l.k = r.k [ source=t | where grp = 'none' ] | fields id`,
				`source=t | where grp = 'a' | left anti join left=l right=r on l.k = r.k [ source=t | where grp = 'none' ] | fields id`,
				`source=t | where grp = 'a' | left semi join left=l right=r on l.k = r.k [ source=t | where grp = 'b' | stats count() as cnt by k | where cnt >= 1 ] | fields id`,
				`source=t | where grp = 'a' | left semi join left=l right=r on l.k = r.k [ source=t | where grp = 'b' ] | stats dc(k) as d`,
				`source=t | where grp = 'a' | left anti join left=l right=r on l.k = r.k [ source=t | where grp = 'b' ] | stats dc(k) as d`,
				// Dedup filter pushdown & dedup->count edge cases.
				`source=t | where grp = 'a' | dedup k | where k IN [ source=t | where grp = 'b' | fields k ] | stats count() as c`,
				`source=t | where grp = 'a' | dedup k keepempty=true | where k IN [ source=t | where grp = 'b' | fields k ] | stats count() as c`,
				`source=t | where grp = 'a' | dedup 2 k | where k IN [ source=t | where grp = 'b' | fields k ] | stats count() as c`,
				`source=t | where grp = 'a' | dedup k | where id > 2 | stats count() as c`,
				`source=t | where grp = 'a' | dedup k | stats count(k2) as c`,
				`source=t | where grp = 'a' | dedup k | stats count(k) as c`,
			}
			for _, q := range queries {
				assertQueriesAgree(t, tables, q)
			}
		})
	}
}

func TestCorrelatedExistsAndSemiJoinMemoryAndSpill(t *testing.T) {
	t.Parallel()
	base := testNow.Add(-1e9).UnixMicro()
	var docs []string
	for i := range 4000 {
		docs = append(docs, fmt.Sprintf(`{"ts":%d,"svc":"pay","trace":"%032x"}`, base+int64(i), i))
	}
	tables := testTables{"logs": tableOf(t, docs...)}

	t.Run("exists_memory_limit", func(t *testing.T) {
		compiled, err := query.Compile(`source=logs as a | where exists [ source=logs as b | where b.svc = 'pay' AND a.trace = b.trace ] | stats count() as c`)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		budget := mem.NewBudget(64<<10, cancel)
		ctx = mem.WithBudget(ctx, budget)

		_, err = Run(ctx, compiled.Plan, tables, Options{Now: testNow})
		var le *mem.LimitError
		if !errors.As(err, &le) {
			t.Fatalf("err = %v, want *mem.LimitError", err)
		}
		if le.Op != "subquery" {
			t.Fatalf("LimitError.Op = %q, want subquery", le.Op)
		}
		if used := budget.Used(); used != 0 {
			t.Fatalf("budget used after failure = %d, want 0", used)
		}
	})

	t.Run("semi_join_memory_limit", func(t *testing.T) {
		compiled, err := query.Compile(`source=logs | left semi join left=a right=b on a.trace = b.trace [ source=logs | where svc = 'pay' ] | stats count() as c`)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		budget := mem.NewBudget(64<<10, cancel)
		ctx = mem.WithBudget(ctx, budget)

		_, err = Run(ctx, compiled.Plan, tables, Options{Now: testNow})
		var le *mem.LimitError
		if !errors.As(err, &le) {
			t.Fatalf("err = %v, want *mem.LimitError", err)
		}
		if le.Op != "join" {
			t.Fatalf("LimitError.Op = %q, want join", le.Op)
		}
		if used := budget.Used(); used != 0 {
			t.Fatalf("budget used after failure = %d, want 0", used)
		}
	})

	t.Run("semi_join_spill_fallback", func(t *testing.T) {
		store := spill.NewLocalStore(spill.Config{Dir: t.TempDir(), MaxBytes: 64 << 20})

		for _, kind := range []string{"semi", "anti"} {
			ppl := fmt.Sprintf(`source=logs | left %s join left=a right=b on a.trace = b.trace [ source=logs | where svc = 'pay' ] | stats dc(trace) as c`, kind)
			compiled, err := query.Compile(ppl)
			if err != nil {
				t.Fatal(err)
			}
			want, err := Run(context.Background(), compiled.Plan, tables, Options{Now: testNow})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			budget := mem.NewBudget(16<<20, cancel)
			ctx = mem.WithBudget(ctx, budget)
			ctx = spill.WithStore(ctx, store)
			got, err := Run(ctx, compiled.Plan, tables, Options{Now: testNow})
			cancel()
			if err != nil {
				t.Fatalf("%s with spill store: %v", kind, err)
			}
			if got.Maps()[0]["c"].AsInt() != want.Maps()[0]["c"].AsInt() {
				t.Fatalf("%s mismatch: got %v, want %v", kind, got.Maps(), want.Maps())
			}
			if used := budget.Used(); used != 0 {
				t.Fatalf("%s budget leaked %d bytes", kind, used)
			}
			if usage, _ := store.Usage(); usage != 0 {
				t.Fatalf("%s spill store leaked %d bytes", kind, usage)
			}
		}
	})
}

func TestSymmetricSemiJoinExistsAndPartitionedThreshold(t *testing.T) {
	rng := rand.New(rand.NewPCG(701, 709))
	base := testNow.Add(-1e9).UnixMicro()
	const numTraces = 240
	traces := make([]string, numTraces)
	for i := range traces {
		traces[i] = fmt.Sprintf("%016x%016x", rng.Uint64(), rng.Uint64())
	}
	var docs []string
	for i := range 3000 {
		svc := "frontend"
		tid := traces[rng.IntN(numTraces)]
		switch i % 5 {
		case 0:
			svc = "payment"
			tid = traces[rng.IntN(160)]
		case 1:
			svc = "cart"
		}
		body := "request completed ok"
		switch i % 7 {
		case 0:
			body = "request error talking to upstream"
		case 1:
			body = "handler failed with timeout"
		}
		// Include empty TraceId rows on both sides, plus NULL/missing rows.
		if i%11 == 0 {
			tid = ""
		}
		if i%29 == 0 {
			docs = append(docs, fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"TraceId":null,"Body":%q}`, base+int64(i), svc, body))
			continue
		}
		if i%43 == 0 {
			docs = append(docs, fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"Body":%q}`, base+int64(i), svc, body))
			continue
		}
		docs = append(docs, fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"TraceId":%q,"Body":%q}`, base+int64(i), svc, tid, body))
	}
	tables := testTables{"otel_logs": tableOfOpts(t, part.Options{}, docs...)}

	cases := []struct {
		name      string
		dialect   query.Dialect
		q         string
		expectSym bool
	}{
		{
			name:      "sql_exists_nonempty_outer",
			dialect:   query.DialectSQL,
			q:         `SELECT count(*) AS c FROM (SELECT DISTINCT TraceId FROM otel_logs WHERE TraceId <> '' AND Body @@ ts_any(['error', 'failed'])) a WHERE EXISTS (SELECT 1 FROM otel_logs b WHERE b.TraceId = a.TraceId AND b.ServiceName = 'payment')`,
			expectSym: true,
		},
		{
			name:      "sql_exists_nonempty_inner",
			dialect:   query.DialectSQL,
			q:         `SELECT count(*) AS c FROM (SELECT DISTINCT TraceId FROM otel_logs WHERE Body @@ ts_any(['error', 'failed'])) a WHERE EXISTS (SELECT 1 FROM otel_logs b WHERE b.TraceId = a.TraceId AND b.TraceId <> '' AND b.ServiceName = 'payment')`,
			expectSym: true,
		},
		{
			name:      "sql_exists_allow_empty_match",
			dialect:   query.DialectSQL,
			q:         `SELECT count(*) AS c FROM (SELECT DISTINCT TraceId FROM otel_logs WHERE Body @@ ts_any(['error', 'failed'])) a WHERE EXISTS (SELECT 1 FROM otel_logs b WHERE b.TraceId = a.TraceId AND b.ServiceName = 'payment')`,
			expectSym: true,
		},
		{
			name:      "sql_not_exists_with_nulls_and_empty",
			dialect:   query.DialectSQL,
			q:         `SELECT count(*) AS c FROM (SELECT DISTINCT TraceId FROM otel_logs WHERE Body @@ ts_any(['error', 'failed'])) a WHERE NOT EXISTS (SELECT 1 FROM otel_logs b WHERE b.TraceId = a.TraceId AND b.ServiceName = 'payment')`,
			expectSym: false,
		},
		{
			name:      "sql_not_exists_nonempty_outer",
			dialect:   query.DialectSQL,
			q:         `SELECT count(*) AS c FROM (SELECT DISTINCT TraceId FROM otel_logs WHERE TraceId <> '' AND Body @@ ts_any(['error', 'failed'])) a WHERE NOT EXISTS (SELECT 1 FROM otel_logs b WHERE b.TraceId = a.TraceId AND b.ServiceName = 'payment')`,
			expectSym: false,
		},
		{
			name:      "sql_distinct_count_star_keeps_null_group",
			dialect:   query.DialectSQL,
			q:         `SELECT count(*) AS c FROM (SELECT DISTINCT TraceId FROM otel_logs WHERE Body @@ 'error') a`,
			expectSym: false,
		},
		{
			name:      "ppl_in_nonempty_outer",
			dialect:   query.DialectPPL,
			q:         `source=otel_logs (Body=error OR Body=failed) | where TraceId != '' and TraceId IN [ source=otel_logs | where ServiceName = 'payment' | fields TraceId ] | stats dc(TraceId) as c`,
			expectSym: true,
		},
		{
			name:      "ppl_exists_nonempty_outer",
			dialect:   query.DialectPPL,
			q:         `source=otel_logs as a | where a.TraceId != '' AND match(a.Body, 'error failed') | where exists [ source=otel_logs as b | where b.ServiceName = 'payment' AND a.TraceId = b.TraceId ] | stats dc(TraceId) as c`,
			expectSym: true,
		},
		{
			name:      "ppl_left_semi_join_dc",
			dialect:   query.DialectPPL,
			q:         `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') | left semi join left=a right=b on a.TraceId = b.TraceId [ source=otel_logs | where ServiceName = 'payment' ] | stats dc(TraceId) as c`,
			expectSym: true,
		},
		{
			name:      "ppl_not_in_untouched",
			dialect:   query.DialectPPL,
			q:         `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') AND TraceId NOT IN [ source=otel_logs | where ServiceName = 'payment' | dedup TraceId | fields TraceId ] | stats dc(TraceId) as c`,
			expectSym: false,
		},
	}

	oldThresh := valueSetCardinalityThreshold
	t.Cleanup(func() { valueSetCardinalityThreshold = oldThresh })

	for _, thresh := range []int{40_000_000, 20} {
		valueSetCardinalityThreshold = thresh
		for _, tc := range cases {
			t.Run(fmt.Sprintf("thresh_%d/%s", thresh, tc.name), func(t *testing.T) {
				compiled, err := query.CompileWith(tc.q, query.Options{Dialect: tc.dialect})
				if err != nil {
					t.Fatalf("compile: %v", err)
				}
				if tc.expectSym {
					probe := &run{ctx: t.Context(), tables: tables, opts: Options{Now: testNow}}
					optRoot, _ := probe.optimizeWithSnapshots(compiled.Plan.Root)
					probe.release()
					agg, ok := optRoot.(*ir.Aggregate)
					if !ok {
						t.Fatalf("expected *ir.Aggregate root, got:\n%s", ir.Render(&ir.Plan{Root: optRoot}))
					}
					if _, sym := matchSymmetricSemiJoinDC(agg); !sym {
						t.Fatalf("expected matchSymmetricSemiJoinDC to match:\n%s", ir.Render(&ir.Plan{Root: optRoot}))
					}
				}
				got, err := Run(t.Context(), compiled.Plan, tables, Options{Now: testNow})
				if err != nil {
					t.Fatalf("columnar run: %v", err)
				}
				want, err := Run(t.Context(), compiled.Logical, tables, Options{Now: testNow, rows: true, noValueSet: true})
				if err != nil {
					t.Fatalf("row oracle run: %v", err)
				}
				gotVal := got.Maps()[0]["c"].AsInt()
				wantVal := want.Maps()[0]["c"].AsInt()
				if gotVal != wantVal {
					t.Fatalf("got %d, want %d (plan:\n%s)", gotVal, wantVal, ir.Render(compiled.Plan))
				}
			})
		}
	}
}

func TestSymmetricSemiJoinCTEAndDottedComputeExactness(t *testing.T) {
	t.Run("multi_ref_cte_exists_count_distinct", func(t *testing.T) {
		tbl := tableOfOpts(t, part.Options{},
			`{"ts":1,"k":"alpha"}`,
			`{"ts":2,"k":"beta"}`,
			`{"ts":3,"k":"alpha"}`,
		)
		tables := testTables{"main": tbl}
		q := `WITH c AS (SELECT k FROM main WHERE k <> '') SELECT COUNT(DISTINCT a.k) AS cnt FROM c a WHERE EXISTS (SELECT 1 FROM c b WHERE b.k = a.k)`
		compiled, err := query.CompileWith(q, query.Options{Dialect: query.DialectSQL})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		got, err := Run(t.Context(), compiled.Plan, tables, Options{Now: testNow})
		if err != nil {
			t.Fatalf("columnar run: %v", err)
		}
		if got.Maps()[0]["cnt"].AsInt() != 2 {
			t.Fatalf("cnt = %d, want 2", got.Maps()[0]["cnt"].AsInt())
		}
	})

	t.Run("parse_json_parent_object_compute_not_bypassed", func(t *testing.T) {
		outerTbl := tableOfOpts(t, part.Options{},
			`{"ts":1,"raw_json":"{\"b\":\"hello\"}"}`,
		)
		innerTbl := tableOfOpts(t, part.Options{},
			`{"ts":1,"k":"hello"}`,
		)
		tables := testTables{"outer_json": outerTbl, "inner_keys": innerTbl}
		q := `source=outer_json | spath input=raw_json output=a | where a.b IN [ source=inner_keys | where k != '' | fields k ] | stats dc(a.b) as cnt`
		compiled, err := query.CompileWith(q, query.Options{Dialect: query.DialectPPL})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		got, err := Run(t.Context(), compiled.Plan, tables, Options{Now: testNow})
		if err != nil {
			t.Fatalf("columnar run: %v", err)
		}
		if got.Maps()[0]["cnt"].AsInt() != 1 {
			t.Fatalf("cnt = %d, want 1", got.Maps()[0]["cnt"].AsInt())
		}
	})
}

func TestSymmetricSemiJoinPhraseAllAndSparseEncodings(t *testing.T) {
	rng := rand.New(rand.NewPCG(901, 909))
	base := testNow.Add(-1e9).UnixMicro()
	const numTraces = 180

	for _, varLenTrace := range []bool{false, true} {
		modeName := "packed_hex32"
		if varLenTrace {
			modeName = "varlen_text"
		}
		t.Run(modeName, func(t *testing.T) {
			traces := make([]string, numTraces)
			for i := range traces {
				if varLenTrace {
					traces[i] = fmt.Sprintf("trace-key-%04d-%s", i, "abcdef"[:1+i%6])
				} else {
					traces[i] = fmt.Sprintf("%016x%016x", rng.Uint64(), rng.Uint64())
				}
			}
			var docs []string
			for i := range 2400 {
				svc := "frontend"
				tid := traces[rng.IntN(numTraces)]
				switch {
				case i < 500:
					svc = "cart"
					tid = traces[rng.IntN(120)]
				case i >= 2000:
					svc = "payment"
					tid = traces[rng.IntN(90)]
				}
				var body string
				switch i % 11 {
				case 0:
					body = "checkout failed to place order in upstream"
				case 1:
					// Out-of-order decoy containing all four phrase words so
					// preNarrowFusedPost narrows word lists and postFilter rejects.
					body = "order failed when trying to place reservation"
				case 2:
					body = "cart validation failed on order payload"
				case 3:
					body = "cart validation failed on item payload"
				default:
					body = "request completed ok"
				}
				if i%13 == 0 {
					tid = ""
				}
				if i%31 == 0 {
					docs = append(docs, fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"TraceId":null,"Body":%q}`, base+int64(i), svc, body))
					continue
				}
				docs = append(docs, fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"TraceId":%q,"Body":%q}`, base+int64(i), svc, tid, body))
			}
			tables := testTables{"otel_logs": tableOfOpts(t, part.Options{
				SortKey: []string{"ServiceName"},
				Ordered: true,
			}, docs...)}

			queries := []struct {
				name string
				sql  string
			}{
				{
					name: "q86_phrase_payment",
					sql:  `SELECT count(*) AS c FROM (SELECT DISTINCT TraceId FROM otel_logs WHERE TraceId <> '' AND Body @@ ts_phrase('failed', 'to', 'place', 'order')) a WHERE EXISTS (SELECT 1 FROM otel_logs b WHERE b.TraceId = a.TraceId AND b.ServiceName = 'payment')`,
				},
				{
					name: "q88_all_cart",
					sql:  `SELECT count(*) AS c FROM (SELECT DISTINCT TraceId FROM otel_logs WHERE TraceId <> '' AND Body @@ ts_all(['failed', 'order'])) a WHERE EXISTS (SELECT 1 FROM otel_logs b WHERE b.TraceId = a.TraceId AND b.ServiceName = 'cart')`,
				},
				{
					name: "phrase_allow_empty_trace",
					sql:  `SELECT count(*) AS c FROM (SELECT DISTINCT TraceId FROM otel_logs WHERE Body @@ ts_phrase('failed', 'to', 'place', 'order')) a WHERE EXISTS (SELECT 1 FROM otel_logs b WHERE b.TraceId = a.TraceId AND b.ServiceName = 'payment')`,
				},
			}

			oldThresh := valueSetCardinalityThreshold
			t.Cleanup(func() { valueSetCardinalityThreshold = oldThresh })

			for _, thresh := range []int{defaultValueSetCardinalityThreshold, 10} {
				valueSetCardinalityThreshold = thresh
				for _, q := range queries {
					t.Run(fmt.Sprintf("thresh_%d/%s", thresh, q.name), func(t *testing.T) {
						compiled, err := query.CompileWith(q.sql, query.Options{Dialect: query.DialectSQL})
						if err != nil {
							t.Fatalf("compile: %v", err)
						}
						got, err := Run(t.Context(), compiled.Plan, tables, Options{Now: testNow})
						if err != nil {
							t.Fatalf("columnar run: %v", err)
						}
						want, err := Run(t.Context(), compiled.Logical, tables, Options{Now: testNow, rows: true, noValueSet: true})
						if err != nil {
							t.Fatalf("row oracle run: %v", err)
						}
						gotVal := got.Maps()[0]["c"].AsInt()
						wantVal := want.Maps()[0]["c"].AsInt()
						if gotVal != wantVal {
							t.Fatalf("got %d, want %d", gotVal, wantVal)
						}
					})
				}
			}
		})
	}
}
