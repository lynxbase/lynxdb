package exec_test

import (
	"context"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
)

func BenchmarkResultReuse_Dashboard200k(b *testing.B) {
	// Reproduce issue #102: 200,000 events over 3 days across ~14 blocks of 16,384 rows.
	const totalRows = 200_000
	const blockRows = 16384
	start := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	step := (72 * time.Hour) / totalRows
	docs := makeLogDocs(totalRows, start, step)
	end := start.Add(time.Duration(totalRows) * step)

	tbl := buildTable(b, docs, "_time", layout{name: "dashboard200k", blockRows: blockRows, parts: 3})
	snap := tbl.Snapshot()
	defer snap.Release()

	// Sliding window cuts block 0 (leaving interior blocks uncut).
	now1 := end.Add(30 * time.Second)
	now2 := now1.Add(30 * time.Second)
	qSliding := `source=logs | where _time >= now() - interval 71 hour - interval 30 minute | stats p95(latency_ms) as p95, count() as n by span(_time, 1h) as bucket, service`
	plan1 := compileExecPlan(b, qSliding, now1)
	plan2 := compileExecPlan(b, qSliding, now2)
	planClosed := compileExecPlan(b, `source=logs | stats p95(latency_ms) as p95, count() as n by span(_time, 1h) as bucket, service`, now1)

	b.Run("baseline_no_reuse", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			res, err := exec.Run(context.Background(), snap, plan2, exec.Options{})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(res.Stats.Blocks), "blocks/op")
		}
	})

	b.Run("cold_miss_populate", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			cache := exec.NewResultCache(64<<20, nil)
			res, err := exec.Run(context.Background(), snap, plan2, exec.Options{ResultCache: cache})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(res.Stats.Blocks), "blocks/op")
		}
	})

	b.Run("warm_sliding", func(b *testing.B) {
		cache := exec.NewResultCache(64<<20, nil)
		if _, err := exec.Run(context.Background(), snap, plan1, exec.Options{ResultCache: cache}); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			res, err := exec.Run(context.Background(), snap, plan2, exec.Options{ResultCache: cache})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(res.Stats.Blocks), "blocks/op")
			b.ReportMetric(float64(res.Stats.ReusedBlocks), "reused_blocks/op")
		}
	})

	b.Run("warm_closed", func(b *testing.B) {
		cache := exec.NewResultCache(64<<20, nil)
		if _, err := exec.Run(context.Background(), snap, planClosed, exec.Options{ResultCache: cache}); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			res, err := exec.Run(context.Background(), snap, planClosed, exec.Options{ResultCache: cache})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(res.Stats.Blocks), "blocks/op")
			b.ReportMetric(float64(res.Stats.ReusedBlocks), "reused_blocks/op")
		}
	})
}

func BenchmarkResultReuse_ManyParts(b *testing.B) {
	// 32 parts x ~4 blocks = 128 blocks (~200K rows), simulating multi-day dashboard partitions.
	const totalRows = 200_000
	const blockRows = 1600
	start := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	step := (7 * 24 * time.Hour) / totalRows
	docs := makeLogDocs(totalRows, start, step)
	end := start.Add(time.Duration(totalRows) * step)

	tbl := buildTable(b, docs, "_time", layout{name: "manyparts", blockRows: blockRows, parts: 32})
	snap := tbl.Snapshot()
	defer snap.Release()

	now1 := end.Add(time.Minute)
	now2 := now1.Add(30 * time.Second)
	qSliding := `source=logs | where _time >= now() - interval 167 hour | stats p95(latency_ms) as p95, avg(score) as avg_s, count() as n by span(_time, 1h) as bucket, service`
	plan1 := compileExecPlan(b, qSliding, now1)
	plan2 := compileExecPlan(b, qSliding, now2)

	b.Run("baseline_no_reuse", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			res, err := exec.Run(context.Background(), snap, plan2, exec.Options{})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(res.Stats.Blocks), "blocks/op")
		}
	})

	b.Run("cold_miss_populate", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			cache := exec.NewResultCache(64<<20, nil)
			res, err := exec.Run(context.Background(), snap, plan2, exec.Options{ResultCache: cache})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(res.Stats.Blocks), "blocks/op")
		}
	})

	b.Run("warm_sliding", func(b *testing.B) {
		cache := exec.NewResultCache(64<<20, nil)
		if _, err := exec.Run(context.Background(), snap, plan1, exec.Options{ResultCache: cache}); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			res, err := exec.Run(context.Background(), snap, plan2, exec.Options{ResultCache: cache})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(res.Stats.Blocks), "blocks/op")
			b.ReportMetric(float64(res.Stats.ReusedBlocks), "reused_blocks/op")
		}
	})
}

func BenchmarkResultReuse_Timechart(b *testing.B) {
	const totalRows = 200_000
	const blockRows = 16384
	start := time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	step := (72 * time.Hour) / totalRows
	docs := makeLogDocs(totalRows, start, step)
	end := start.Add(time.Duration(totalRows) * step)

	tbl := buildTable(b, docs, "_time", layout{name: "timechart200k", blockRows: blockRows, parts: 3})
	snap := tbl.Snapshot()
	defer snap.Release()

	now1 := end.Add(30 * time.Second)
	now2 := now1.Add(30 * time.Second)
	q := `source=logs | where _time >= now() - interval 71 hour - interval 30 minute | timechart span=1h limit=5 useother=true count() as n by service`
	plan1 := compileExecPlan(b, q, now1)
	plan2 := compileExecPlan(b, q, now2)

	b.Run("baseline_no_reuse", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := exec.Run(context.Background(), snap, plan2, exec.Options{}); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("warm_sliding", func(b *testing.B) {
		cache := exec.NewResultCache(64<<20, nil)
		if _, err := exec.Run(context.Background(), snap, plan1, exec.Options{ResultCache: cache}); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := exec.Run(context.Background(), snap, plan2, exec.Options{ResultCache: cache}); err != nil {
				b.Fatal(err)
			}
		}
	})
}
