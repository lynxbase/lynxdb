package exec_test

import (
	"bytes"
	"context"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/ppl"
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/sql"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func compileTwoIntSQL(t *testing.T, text string) exec.Node {
	t.Helper()
	res, err := sql.Compile(text)
	if err != nil {
		t.Fatalf("sql.Compile(%q): %v", text, err)
	}
	node, err := irplan.Plan(res.Plan, irplan.Options{Now: time.Unix(1_700_010_000, 0)})
	if err != nil {
		t.Fatalf("irplan.Plan(%q): %v", text, err)
	}

	return node
}

func compileTwoIntPPL(t *testing.T, text string) exec.Node {
	t.Helper()
	res, err := ppl.Compile(text)
	if err != nil {
		t.Fatalf("ppl.Compile(%q): %v", text, err)
	}
	node, err := irplan.Plan(res.Plan, irplan.Options{Now: time.Unix(1_700_010_000, 0)})
	if err != nil {
		t.Fatalf("irplan.Plan(%q): %v", text, err)
	}

	return node
}

func buildTwoIntSnapshot(t *testing.T, withMixedBlocks bool) *colstore.Snapshot {
	return buildTwoIntSnapshotSized(t, withMixedBlocks, 2, 8)
}

func buildTwoIntSnapshotSized(t *testing.T, withMixedBlocks bool, numParts, blocksPart int) *colstore.Snapshot {
	t.Helper()
	rng := rand.New(rand.NewPCG(33, 999))
	const rowsBlock = 1024
	var handles []*colstore.Handle
	for pIdx := 0; pIdx < numParts; pIdx++ {
		var buf bytes.Buffer
		w := part.NewWriter(&buf, part.Options{Dictionary: true})
		for b := 0; b < blocksPart; b++ {
			gb := pIdx*blocksPart + b
			batch := shred.NewBatch(shred.Options{})
			times := make([]int64, rowsBlock)
			for r := 0; r < rowsBlock; r++ {
				times[r] = int64(1_700_000_000_000_000_000) + int64(gb*rowsBlock+r)*1_000_000

				// High-cardinality (k0, k1) with repeating winners and a constant block.
				var k0, k1 int64
				switch {
				case gb == 3:
					// All-constant block.
					k0, k1 = 777, 888
				case r%257 == 0:
					k0, k1 = int64(10+r%3), int64(20+r%2)
				default:
					k0 = int64(gb*rowsBlock+r)*13 + int64(rng.IntN(5))
					k1 = int64(rng.IntN(200_000))
				}
				batch.Col("k0", vec.KindInt).AppendInt(r, k0)
				if withMixedBlocks && gb == 5 && r%7 == 0 {
					batch.Col("k1", vec.KindNull).AppendNull(r)
				} else if withMixedBlocks && gb == 6 && r%11 == 0 {
					batch.Col("k1", vec.KindString).AppendBytes(r, []byte("str-k1"))
				} else if withMixedBlocks && gb == 7 && r%9 == 0 {
					batch.Col("k1", vec.KindFloat).AppendFloat(r, 123.5)
				} else {
					batch.Col("k1", vec.KindInt).AppendInt(r, k1)
				}

				// Low-cardinality (a, b) pair to exercise fold == true + serial merge.
				batch.Col("a", vec.KindInt).AppendInt(r, int64(r%16))
				batch.Col("b", vec.KindInt).AppendInt(r, int64((r/16)%8))

				batch.Col("flag", vec.KindInt).AppendInt(r, int64(r&1))
				batch.Col("metric", vec.KindInt).AppendInt(r, int64(1024+(r%10)*128))
				batch.Col("score", vec.KindFloat).AppendFloat(r, float64(r%50)*0.5)
			}
			batch.AppendRows(times, 0)
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		p, err := part.Open(bytes.Clone(buf.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		handles = append(handles, colstore.NewHandle(p, nil))
	}

	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	if err := tbl.Apply(handles, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	return snap
}

func TestTwoIntGroupByExactness(t *testing.T) {
	pureSnap := buildTwoIntSnapshot(t, false)
	mixedSnap := buildTwoIntSnapshot(t, true)
	ctx := context.Background()

	queries := []struct {
		name string
		plan exec.Node
	}{
		{
			name: "sql_two_int_desc",
			plan: compileTwoIntSQL(t, `SELECT k0, k1, COUNT(*) AS c, SUM(flag), AVG(metric) FROM events GROUP BY k0, k1 ORDER BY c DESC LIMIT 10`),
		},
		{
			name: "ppl_two_int_desc",
			plan: compileTwoIntPPL(t, `source=events | stats count() as c, sum(flag), avg(metric) by k0, k1 | sort - c | head 10 | fields k0, k1, c, `+"`sum(flag)`"+`, `+"`avg(metric)`"),
		},
		{
			name: "sql_two_int_asc",
			plan: compileTwoIntSQL(t, `SELECT k0, k1, COUNT(*) AS c, SUM(flag) FROM events GROUP BY k0, k1 ORDER BY c ASC LIMIT 10`),
		},
		{
			name: "sql_fd_pruned_post_after_top",
			plan: compileTwoIntSQL(t, `SELECT k0, k1, k0 + k1 AS ksum, COUNT(*) AS c FROM events GROUP BY k0, k1, k0 + k1 ORDER BY c DESC LIMIT 10`),
		},
		{
			name: "sql_low_card_fold",
			plan: compileTwoIntSQL(t, `SELECT a, b, COUNT(*) AS c, SUM(flag), AVG(metric), MIN(metric), MAX(metric), SUM(score) FROM events GROUP BY a, b ORDER BY a ASC, b ASC`),
		},
		{
			name: "sql_rows_only_high_card",
			plan: compileTwoIntSQL(t, `SELECT k0, k1, COUNT(*) AS c FROM events GROUP BY k0, k1 ORDER BY c DESC LIMIT 15`),
		},
		{
			name: "sql_rows_only_low_card",
			plan: compileTwoIntSQL(t, `SELECT a, b, COUNT(*) AS c FROM events GROUP BY a, b ORDER BY c DESC, a ASC, b ASC LIMIT 20`),
		},
		{
			name: "sql_distinct_zero_stride",
			plan: compileTwoIntSQL(t, `SELECT DISTINCT k0, k1 FROM events ORDER BY k0 ASC, k1 ASC LIMIT 25`),
		},
		{
			name: "sql_order_by_sum",
			plan: compileTwoIntSQL(t, `SELECT k0, k1, SUM(metric) AS s, COUNT(*) AS c FROM events GROUP BY k0, k1 ORDER BY s DESC LIMIT 10`),
		},
		{
			name: "sql_having_filter",
			plan: compileTwoIntSQL(t, `SELECT k0, k1, COUNT(*) AS c, SUM(flag) FROM events GROUP BY k0, k1 HAVING COUNT(*) > 2 ORDER BY k0 ASC, k1 ASC`),
		},
		{
			name: "sql_filtered_scan",
			plan: compileTwoIntSQL(t, `SELECT k0, k1, COUNT(*) AS c, SUM(metric) FROM events WHERE flag = 1 GROUP BY k0, k1 ORDER BY c DESC LIMIT 10`),
		},
		{
			name: "sql_empty_filtered",
			plan: compileTwoIntSQL(t, `SELECT k0, k1, COUNT(*) AS c FROM events WHERE k0 = -999999 GROUP BY k0, k1 ORDER BY c DESC LIMIT 10`),
		},
	}

	for _, snapCase := range []struct {
		name string
		snap *colstore.Snapshot
	}{
		{"pure_int", pureSnap},
		{"mixed_fallback", mixedSnap},
	} {
		for _, tc := range queries {
			t.Run(snapCase.name+"/"+tc.name, func(t *testing.T) {
				want, err := exec.RunNoTwoInt(ctx, snapCase.snap, tc.plan, exec.Options{Workers: 4, Forgetful: true})
				if err != nil {
					t.Fatalf("RunNoTwoInt: %v", err)
				}
				got, err := exec.Run(ctx, snapCase.snap, tc.plan, exec.Options{Workers: 4, Forgetful: true})
				if err != nil {
					t.Fatalf("Run: %v", err)
				}
				assertResultsMatchRowForRow(t, got, want)
			})
		}
	}

	// Verify tight-budget native two-int disk spill matches RunNoTwoInt identically
	// across aggregate shapes, zero-stride DISTINCT, HAVING, and mixed-type fallback
	// after native spill has already started.
	t.Run("native_spill_exactness", func(t *testing.T) {
		spillPureSnap := buildTwoIntSnapshotSized(t, false, 4, 16)
		spillMixedSnap := buildTwoIntSnapshotSized(t, true, 4, 16)
		spillQueries := []struct {
			name string
			snap *colstore.Snapshot
			plan exec.Node
		}{
			{
				name: "pure_top_k_count_sum_avg",
				snap: spillPureSnap,
				plan: compileTwoIntSQL(t, `SELECT k0, k1, COUNT(*) AS c, SUM(flag), AVG(metric) FROM events GROUP BY k0, k1 ORDER BY c DESC LIMIT 10`),
			},
			{
				name: "pure_rows_only",
				snap: spillPureSnap,
				plan: compileTwoIntSQL(t, `SELECT k0, k1, COUNT(*) AS c FROM events GROUP BY k0, k1 ORDER BY c DESC LIMIT 15`),
			},
			{
				name: "pure_distinct_zero_stride",
				snap: spillPureSnap,
				plan: compileTwoIntSQL(t, `SELECT DISTINCT k0, k1 FROM events ORDER BY k0 ASC, k1 ASC LIMIT 25`),
			},
			{
				name: "pure_having",
				snap: spillPureSnap,
				plan: compileTwoIntSQL(t, `SELECT k0, k1, COUNT(*) AS c, SUM(flag) FROM events GROUP BY k0, k1 HAVING COUNT(*) > 2 ORDER BY k0 ASC, k1 ASC`),
			},
			{
				name: "pure_order_by_sum",
				snap: spillPureSnap,
				plan: compileTwoIntSQL(t, `SELECT k0, k1, SUM(metric) AS s, COUNT(*) AS c FROM events GROUP BY k0, k1 ORDER BY s DESC LIMIT 10`),
			},
			{
				name: "mixed_hybrid_after_spill",
				snap: spillMixedSnap,
				plan: compileTwoIntSQL(t, `SELECT k0, k1, COUNT(*) AS c, SUM(flag), AVG(metric) FROM events GROUP BY k0, k1 ORDER BY c DESC LIMIT 10`),
			},
		}
		for _, tc := range spillQueries {
			t.Run(tc.name, func(t *testing.T) {
				store := spill.NewLocalStore(spill.DefaultConfig(t.TempDir()))
				defer store.Close()
				// Tight 2 MiB budget forces native Int2 disk spill across 2 workers.
				budget := mem.NewBudget(2<<20, nil)
				want, err := exec.RunNoTwoInt(ctx, tc.snap, tc.plan, exec.Options{Workers: 2, Forgetful: true})
				if err != nil {
					t.Fatal(err)
				}
				got, err := exec.Run(ctx, tc.snap, tc.plan, exec.Options{Workers: 2, Forgetful: true, Budget: budget, Spill: store})
				if err != nil {
					t.Fatal(err)
				}
				if budget.SpilledBytes() == 0 {
					t.Fatalf("expected non-zero spilled bytes under 2 MiB budget")
				}
				assertResultsMatchRowForRow(t, got, want)
			})
		}
	})

	// Verify ResultCache interaction produces identical results on miss and hit.
	t.Run("result_cache", func(t *testing.T) {
		cache := exec.NewResultCache(8<<20, nil)
		plan := compileTwoIntSQL(t, `SELECT a, b, COUNT(*) AS c, SUM(flag) FROM events GROUP BY a, b ORDER BY a ASC, b ASC`)
		want, err := exec.RunNoTwoInt(ctx, pureSnap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		got1, err := exec.Run(ctx, pureSnap, plan, exec.Options{Workers: 4, ResultCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		got2, err := exec.Run(ctx, pureSnap, plan, exec.Options{Workers: 4, ResultCache: cache})
		if err != nil {
			t.Fatal(err)
		}
		assertResultsMatchRowForRow(t, got1, want)
		assertResultsMatchRowForRow(t, got2, want)
	})
}

func BenchmarkTwoIntGroupBy(b *testing.B) {
	const (
		blocks       = 32
		rowsPerBlock = 32768
	)
	rng := rand.New(rand.NewPCG(33, 2026))
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{Dictionary: true})
	var ts int64 = 1_700_000_000_000_000_000
	for blk := 0; blk < blocks; blk++ {
		batch := shred.NewBatch(shred.Options{})
		times := make([]int64, rowsPerBlock)
		for r := 0; r < rowsPerBlock; r++ {
			// High-cardinality 64-bit integer pair (~99% unique k0, 500k distinct k1).
			k0 := int64(rng.Uint64() >> 1)
			k1 := int64(rng.IntN(500_000))
			if r%50000 == 0 {
				// Seed a small repeating pair so ORDER BY c DESC has a real winner.
				k0 = 42
				k1 = 1001
			}
			batch.Col("k0", vec.KindInt).AppendInt(r, k0)
			batch.Col("k1", vec.KindInt).AppendInt(r, k1)
			batch.Col("flag", vec.KindInt).AppendInt(r, int64(r&1))
			batch.Col("metric", vec.KindInt).AppendInt(r, int64(1024+(r%10)*128))
			times[r] = ts
			ts += 1_000_000
		}
		batch.AppendRows(times, 0)
		if err := w.WriteBatch(batch); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	p, err := part.Open(bytes.Clone(buf.Bytes()))
	if err != nil {
		b.Fatal(err)
	}
	tbl := colstore.NewTable()
	b.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		b.Fatal(err)
	}
	snap := tbl.Snapshot()
	b.Cleanup(snap.Release)

	sqlRes, err := sql.Compile(`SELECT k0, k1, COUNT(*) AS c, SUM(flag), AVG(metric) FROM events GROUP BY k0, k1 ORDER BY c DESC LIMIT 10`)
	if err != nil {
		b.Fatal(err)
	}
	sqlPlan, err := irplan.Plan(sqlRes.Plan, irplan.Options{Now: time.Unix(1_700_010_000, 0)})
	if err != nil {
		b.Fatal(err)
	}
	pplRes, err := ppl.Compile(`source=events | stats count() as c, sum(flag), avg(metric) by k0, k1 | sort - c | head 10 | fields k0, k1, c, ` + "`sum(flag)`" + `, ` + "`avg(metric)`")
	if err != nil {
		b.Fatal(err)
	}
	pplPlan, err := irplan.Plan(pplRes.Plan, irplan.Options{Now: time.Unix(1_700_010_000, 0)})
	if err != nil {
		b.Fatal(err)
	}

	ctx := context.Background()
	for _, tc := range []struct {
		name string
		plan exec.Node
	}{
		{"SQL_TwoInt", sqlPlan},
		{"PPL_TwoInt", pplPlan},
	} {
		b.Run(tc.name+"/TwoIntOff", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				res, err := exec.RunNoTwoInt(ctx, snap, tc.plan, exec.Options{Workers: 4, Forgetful: true})
				if err != nil {
					b.Fatal(err)
				}
				if res.Rows != 10 {
					b.Fatalf("expected 10 rows, got %d", res.Rows)
				}
			}
		})
		b.Run(tc.name+"/TwoIntOn", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				res, err := exec.Run(ctx, snap, tc.plan, exec.Options{Workers: 4, Forgetful: true})
				if err != nil {
					b.Fatal(err)
				}
				if res.Rows != 10 {
					b.Fatalf("expected 10 rows, got %d", res.Rows)
				}
			}
		})
	}

	b.Run("SQL_TwoInt_Spill/GenericSpill", func(b *testing.B) {
		store := spill.NewLocalStore(spill.DefaultConfig(b.TempDir()))
		defer store.Close()
		b.ReportAllocs()
		for b.Loop() {
			budget := mem.NewBudget(24<<20, nil)
			res, err := exec.RunNoTwoInt(ctx, snap, sqlPlan, exec.Options{Workers: 4, Forgetful: true, Budget: budget, Spill: store})
			if err != nil {
				b.Fatal(err)
			}
			if res.Rows != 10 {
				b.Fatalf("expected 10 rows, got %d", res.Rows)
			}
		}
	})
	b.Run("SQL_TwoInt_Spill/NativeTwoIntSpill", func(b *testing.B) {
		store := spill.NewLocalStore(spill.DefaultConfig(b.TempDir()))
		defer store.Close()
		b.ReportAllocs()
		for b.Loop() {
			budget := mem.NewBudget(24<<20, nil)
			res, err := exec.Run(ctx, snap, sqlPlan, exec.Options{Workers: 4, Forgetful: true, Budget: budget, Spill: store})
			if err != nil {
				b.Fatal(err)
			}
			if res.Rows != 10 {
				b.Fatalf("expected 10 rows, got %d", res.Rows)
			}
		}
	})
}
