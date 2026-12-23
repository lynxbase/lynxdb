package database_test

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func openTestDBWithResultCache(t *testing.T, cacheBytes int64) *database.DB {
	t.Helper()
	root := mem.NewRootPool(256 << 20)
	db, err := database.Open(database.Config{
		Dir:              t.TempDir(),
		Partition:        24 * time.Hour,
		FlushInterval:    -1, // explicit Sync controls flush vs unflushed buffer
		ResultCacheBytes: cacheBytes,
		RootPool:         root,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func assertMapsEqual(t *testing.T, label string, got, want []map[string]event.Value) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: rows=%d want=%d\ngot=%v\nwant=%v", label, len(got), len(want), got, want)
	}
	for i := range got {
		if len(got[i]) != len(want[i]) {
			t.Fatalf("%s: row %d fields=%d want=%d", label, i, len(got[i]), len(want[i]))
		}
		for k, wv := range want[i] {
			gv, ok := got[i][k]
			if !ok {
				t.Fatalf("%s: row %d missing field %q", label, i, k)
			}
			if gv.Type() != wv.Type() {
				t.Fatalf("%s: row %d field %q type=%v (%v) want=%v (%v)", label, i, k, gv.Type(), gv, wv.Type(), wv)
			}
			if gv.Type() == event.FieldTypeFloat {
				if math.Abs(gv.AsFloat()-wv.AsFloat()) > 1e-9*max(1.0, math.Abs(wv.AsFloat())) {
					t.Fatalf("%s: row %d field %q = %v want %v", label, i, k, gv.AsFloat(), wv.AsFloat())
				}
			} else if gv.String() != wv.String() {
				t.Fatalf("%s: row %d field %q = %q want %q", label, i, k, gv.String(), wv.String())
			}
		}
	}
}

func TestResultReuse_FreshWritesLateWritesCompactionAndRetention(t *testing.T) {
	db := openTestDBWithResultCache(t, 16<<20)

	// Anchor timestamps inside the default 7d retention window.
	now := time.Now().UTC().Truncate(time.Hour)
	day1 := now.Add(-48 * time.Hour)
	day2 := now.Add(-24 * time.Hour)
	day3 := now.Add(-2 * time.Hour)

	ingestBatch := func(ts time.Time, n int, latBase int, svc string, sync bool) {
		var buf []byte
		for i := range n {
			buf = fmt.Appendf(buf, `{"_time":%d,"service":%q,"latency_ms":%d}`+"\n",
				ts.Add(time.Duration(i)*time.Second).UnixNano(), svc, latBase+i%50)
		}
		if _, err := db.AppendObjects("logs", buf); err != nil {
			t.Fatalf("AppendObjects: %v", err)
		}
		if sync {
			if err := db.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
		}
	}

	ingestBatch(day1, 300, 10, "api", true)
	ingestBatch(day2, 300, 20, "auth", true)
	ingestBatch(day3, 300, 30, "api", true)

	qSrc := `source=logs earliest=-3d | stats count() as n, sum(latency_ms) as s, p95(latency_ms) as p95 by span(_time, 1h) as bucket, service | sort bucket, service`
	c, err := query.Compile(qSrc)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	runBoth := func(label string, at time.Time) (reused, opened int64) {
		t.Helper()
		fresh, err := db.Query(context.Background(), c, database.QueryOptions{Now: at, NoCache: true})
		if err != nil {
			t.Fatalf("%s fresh: %v", label, err)
		}
		cached, err := db.Query(context.Background(), c, database.QueryOptions{Now: at})
		if err != nil {
			t.Fatalf("%s cached: %v", label, err)
		}
		assertMapsEqual(t, label, cached.Maps(), fresh.Maps())
		st, ok := cached.Stats()
		if !ok {
			t.Fatalf("%s: expected columnar stats", label)
		}
		return st.ReusedBlocks, st.Blocks
	}

	// 1. Cold run populates cache; second run reuses all 3 committed parts.
	reused1, _ := runBoth("cold", now)
	if reused1 != 0 {
		t.Fatalf("cold reused=%d want 0", reused1)
	}
	reused2, opened2 := runBoth("warm", now.Add(30*time.Second))
	if reused2 < 3 || opened2 != 0 {
		t.Fatalf("warm: reused=%d opened=%d, want >=3 reused and 0 opened", reused2, opened2)
	}

	// 2. Fresh UNFLUSHED writes in memory buffer must be visible immediately
	// while committed parts are still reused.
	ingestBatch(day3.Add(30*time.Minute), 50, 900, "billing", false)
	reusedUnflushed, openedUnflushed := runBoth("after_unflushed_write", now.Add(time.Minute))
	if reusedUnflushed < 3 || openedUnflushed == 0 {
		t.Fatalf("after unflushed write: reused=%d opened=%d, want >=3 reused and >0 opened", reusedUnflushed, openedUnflushed)
	}

	// 3. Late write landing inside already-cached Day 1 (first unflushed, then flushed).
	ingestBatch(day1.Add(5*time.Minute), 25, 5000, "api", false)
	runBoth("after_late_write_unflushed", now.Add(90*time.Second))
	if err := db.Sync(); err != nil {
		t.Fatalf("Sync late write: %v", err)
	}
	runBoth("after_late_write_flushed", now.Add(2*time.Minute))
	// Subsequent repeat reuses the newly flushed late-write part too!
	reusedAfterLate, openedAfterLate := runBoth("repeat_after_late_write", now.Add(150*time.Second))
	if reusedAfterLate < 4 || openedAfterLate != 0 {
		t.Fatalf("repeat after late write: reused=%d opened=%d, want >=4 reused and 0 opened", reusedAfterLate, openedAfterLate)
	}

	// 4. Compaction invalidates retired parts immediately and next queries stay exact.
	invBefore := db.ResultCacheStats().Invalidations
	if _, _, err := db.Compact("logs"); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if db.ResultCacheStats().Invalidations <= invBefore {
		t.Fatalf("expected Compact to invalidate retired parts, stats=%+v", db.ResultCacheStats())
	}
	runBoth("after_compact_cold", now.Add(3*time.Minute))
	reusedPostCompact, openedPostCompact := runBoth("after_compact_warm", now.Add(210*time.Second))
	if reusedPostCompact == 0 || openedPostCompact != 0 {
		t.Fatalf("after compact warm: reused=%d opened=%d", reusedPostCompact, openedPostCompact)
	}

	// 5. Partition drop (retention) invalidates dropped parts and stays exact.
	invBeforeDrop := db.ResultCacheStats().Invalidations
	parts, err := db.ListPartitions(context.Background(), "logs")
	if err != nil || len(parts) < 2 {
		t.Fatalf("ListPartitions: err=%v len=%d", err, len(parts))
	}
	if _, err := db.DropPartition(context.Background(), "logs", parts[0].Start); err != nil {
		t.Fatalf("DropPartition: %v", err)
	}
	if db.ResultCacheStats().Invalidations <= invBeforeDrop {
		t.Fatalf("expected DropPartition to invalidate dropped part, stats=%+v", db.ResultCacheStats())
	}
	runBoth("after_drop_partition", now.Add(4*time.Minute))
}

func TestResultReuse_PolicyIsolationClockExprsAndSchemaEvolution(t *testing.T) {
	db := openTestDBWithResultCache(t, 16<<20)
	now := time.Now().UTC().Truncate(time.Hour)

	// Ingest part 1 with integer latency_ms.
	var buf1 []byte
	for i := range 200 {
		svc := "alpha"
		if i%2 == 1 {
			svc = "beta"
		}
		buf1 = fmt.Appendf(buf1, `{"_time":%d,"service":%q,"latency_ms":%d,"secret":"s%d"}`+"\n",
			now.Add(-2*time.Hour+time.Duration(i)*time.Second).UnixNano(), svc, 10+i, i)
	}
	if _, err := db.AppendObjects("logs", buf1); err != nil {
		t.Fatalf("AppendObjects 1: %v", err)
	}
	if err := db.Sync(); err != nil {
		t.Fatalf("Sync 1: %v", err)
	}

	// 1. Policy isolation: policyA vs policyB must not cross-contaminate.
	polA, err := (query.Policy{}).Narrow(`service = "alpha"`, []string{"secret"})
	if err != nil {
		t.Fatalf("polA: %v", err)
	}
	polB, err := (query.Policy{}).Narrow(`service = "beta"`, []string{"secret"})
	if err != nil {
		t.Fatalf("polB: %v", err)
	}
	cA, err := polA.Compile(`source=logs | stats count() as n, sum(latency_ms) as s`)
	if err != nil {
		t.Fatalf("compile A: %v", err)
	}
	cB, err := polB.Compile(`source=logs | stats count() as n, sum(latency_ms) as s`)
	if err != nil {
		t.Fatalf("compile B: %v", err)
	}
	resA1, err := db.Query(context.Background(), cA, database.QueryOptions{Now: now})
	if err != nil {
		t.Fatalf("query A1: %v", err)
	}
	resB1, err := db.Query(context.Background(), cB, database.QueryOptions{Now: now})
	if err != nil {
		t.Fatalf("query B1: %v", err)
	}
	refB, err := db.Query(context.Background(), cB, database.QueryOptions{Now: now, NoCache: true})
	if err != nil {
		t.Fatalf("ref B: %v", err)
	}
	assertMapsEqual(t, "policy B isolated from policy A", resB1.Maps(), refB.Maps())
	if resA1.Maps()[0]["s"].AsInt() == resB1.Maps()[0]["s"].AsInt() {
		t.Fatalf("expected different sums for policy A and B: %v vs %v", resA1.Maps(), resB1.Maps())
	}

	// 2. Clock expression inside agg arg (avg(now() - _time)) must NOT return stale value when Now advances.
	cClock, err := query.Compile(`source=logs | eval age = now() - _time | stats avg(age) as avg_age`)
	if err != nil {
		t.Fatalf("compile clock: %v", err)
	}
	rClk1, err := db.Query(context.Background(), cClock, database.QueryOptions{Now: now})
	if err != nil {
		t.Fatalf("clk1: %v", err)
	}
	rClk2, err := db.Query(context.Background(), cClock, database.QueryOptions{Now: now.Add(10 * time.Minute)})
	if err != nil {
		t.Fatalf("clk2: %v", err)
	}
	refClk2, err := db.Query(context.Background(), cClock, database.QueryOptions{Now: now.Add(10 * time.Minute), NoCache: true})
	if err != nil {
		t.Fatalf("refClk2: %v", err)
	}
	assertMapsEqual(t, "clock expression advances with Now", rClk2.Maps(), refClk2.Maps())
	if rClk1.Maps()[0]["avg_age"].String() == rClk2.Maps()[0]["avg_age"].String() {
		t.Fatal("clock expression returned stale cached value")
	}

	// 3. Schema evolution (int -> float): part 1 cached with int-only layout,
	// then part 2 introduces float latency_ms.
	cSum, err := query.Compile(`source=logs | stats sum(latency_ms) as s, avg(latency_ms) as a by service | sort service`)
	if err != nil {
		t.Fatalf("compile sum: %v", err)
	}
	if _, err := db.Query(context.Background(), cSum, database.QueryOptions{Now: now}); err != nil {
		t.Fatalf("sum int-only: %v", err)
	}
	buf2 := fmt.Appendf(nil, `{"_time":%d,"service":"alpha","latency_ms":12.5}`+"\n", now.Add(-30*time.Minute).UnixNano())
	if _, err := db.AppendObjects("logs", buf2); err != nil {
		t.Fatalf("AppendObjects 2: %v", err)
	}
	if err := db.Sync(); err != nil {
		t.Fatalf("Sync 2: %v", err)
	}
	gotEvo, err := db.Query(context.Background(), cSum, database.QueryOptions{Now: now})
	if err != nil {
		t.Fatalf("sum evolved: %v", err)
	}
	refEvo, err := db.Query(context.Background(), cSum, database.QueryOptions{Now: now, NoCache: true})
	if err != nil {
		t.Fatalf("ref evolved: %v", err)
	}
	assertMapsEqual(t, "schema evolution int->float", gotEvo.Maps(), refEvo.Maps())
}
