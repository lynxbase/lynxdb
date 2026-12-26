package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ppl"
	"github.com/lynxbase/lynxdb/pkg/sql"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildSeededLimitSnapshot(t *testing.T) *colstore.Snapshot {
	t.Helper()
	rng := rand.New(rand.NewPCG(18, 2026))
	const (
		numParts   = 3
		blocksPart = 12
		rowsBlock  = 256
	)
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
				// user_id repeats across parts/blocks so multi-block accumulation is verified.
				uid := int64(1000 + rng.IntN(400))
				if r < 6 {
					uid = int64(r) // 0..5 appear in every block, including 0!
				}
				batch.Col("user_id", vec.KindInt).AppendInt(r, uid)

				var phrase string
				switch {
				case r%5 != 0:
					phrase = ""
				default:
					phrase = fmt.Sprintf("p-%02d", rng.IntN(20))
				}
				batch.Col("phrase", vec.KindString).AppendBytes(r, []byte(phrase))

				// Low-cardinality key (< K test): 12 distinct values.
				batch.Col("region", vec.KindInt).AppendInt(r, int64(r%12))

				// Block-clustered string key to test dictionary-head / prefix block skipping.
				batch.Col("grp_str", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("b%02d-k%02d", gb/2, r%4)))

				// Sparse int key with NULLs and missing values.
				switch r % 7 {
				case 0:
					batch.Col("sparse_int", vec.KindNull).AppendNull(r)
				case 1:
					// missing
				default:
					batch.Col("sparse_int", vec.KindInt).AppendInt(r, int64(r%30))
				}

				// Mixed-kind KindAny key.
				switch (gb + r) % 6 {
				case 0:
					batch.Col("mix", vec.KindInt).AppendInt(r, int64(r%15))
				case 1:
					batch.Col("mix", vec.KindFloat).AppendFloat(r, float64(r%15)+0.5)
				case 2:
					batch.Col("mix", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("s-%d", r%10)))
				case 3:
					batch.Col("mix", vec.KindBool).AppendBool(r, r%2 == 0)
				case 4:
					batch.Col("mix", vec.KindNull).AppendNull(r)
				default:
					// missing
				}

				// Aggregate value columns.
				batch.Col("val", vec.KindInt).AppendInt(r, int64(1+rng.IntN(200)))
				if r%3 != 0 {
					batch.Col("flt", vec.KindFloat).AppendFloat(r, float64(1+rng.IntN(100))*0.25)
				}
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

func compileSQLPlan(t *testing.T, text string) exec.Node {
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

func compilePPLPlan(t *testing.T, text string) exec.Node {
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

func rowKeySignature(vals []exec.Value) string {
	var b strings.Builder
	for i, v := range vals {
		if i > 0 {
			b.WriteByte('|')
		}
		switch v.Kind {
		case vec.KindNull, exec.KindAny:
			b.WriteString("NULL")
		case vec.KindBool:
			fmt.Fprintf(&b, "B:%v", v.Bool)
		case vec.KindInt:
			fmt.Fprintf(&b, "I:%d", v.Int)
		case vec.KindFloat:
			fmt.Fprintf(&b, "F:%g", v.Float)
		case vec.KindString:
			fmt.Fprintf(&b, "S:%q", string(v.Bytes))
		default:
			fmt.Fprintf(&b, "V:%x", v.Bytes)
		}
	}

	return b.String()
}

func valuesEqualApprox(a, b exec.Value) bool {
	if a.Kind != b.Kind {
		return false
	}
	switch a.Kind {
	case vec.KindNull, exec.KindAny:
		return true
	case vec.KindBool:
		return a.Bool == b.Bool
	case vec.KindInt:
		return a.Int == b.Int
	case vec.KindFloat:
		if math.IsNaN(a.Float) && math.IsNaN(b.Float) {
			return true
		}
		return math.Abs(a.Float-b.Float) <= 1e-9*max(1.0, math.Abs(b.Float))
	default:
		return bytes.Equal(a.Bytes, b.Bytes)
	}
}

// assertSeededSubsetOfTruth verifies that got has min(limit, full.Rows) unique
// group keys and every returned group's aggregate columns match the full
// unbounded GROUP BY result exactly.
func assertSeededSubsetOfTruth(t *testing.T, got, full *exec.Result, keyCols, limit int) {
	t.Helper()
	wantRows := min(limit, full.Rows)
	if got.Rows != wantRows {
		t.Fatalf("row count mismatch: got %d, want %d (full=%d, limit=%d)", got.Rows, wantRows, full.Rows, limit)
	}
	if len(got.Columns) != len(full.Columns) {
		t.Fatalf("column count mismatch: got %d, want %d", len(got.Columns), len(full.Columns))
	}
	truth := make(map[string][]exec.Value, full.Rows)
	for r := 0; r < full.Rows; r++ {
		row := full.Row(r, nil)
		truth[rowKeySignature(row[:keyCols])] = row
	}
	seen := make(map[string]struct{}, got.Rows)
	for r := 0; r < got.Rows; r++ {
		row := got.Row(r, nil)
		sig := rowKeySignature(row[:keyCols])
		if _, dup := seen[sig]; dup {
			t.Fatalf("duplicate key returned: %s", sig)
		}
		seen[sig] = struct{}{}
		wantRow, ok := truth[sig]
		if !ok {
			t.Fatalf("returned key %s not present in full GROUP BY result", sig)
		}
		for c := keyCols; c < len(row); c++ {
			if !valuesEqualApprox(row[c], wantRow[c]) {
				t.Fatalf("key %s col %d (%s) mismatch: got %#v, want %#v", sig, c, got.Columns[c].Name, row[c], wantRow[c])
			}
		}
	}
}

func TestSeededGroupByLimitExactness(t *testing.T) {
	snap := buildSeededLimitSnapshot(t)
	ctx := context.Background()

	cases := []struct {
		name      string
		limited   exec.Node
		full      exec.Node
		keyCols   int
		limit     int
		wantSkips bool
	}{
		{
			name:    "sql_two_key_limit",
			limited: compileSQLPlan(t, `SELECT user_id, phrase, COUNT(*) FROM events GROUP BY user_id, phrase LIMIT 10`),
			full:    compileSQLPlan(t, `SELECT user_id, phrase, COUNT(*) FROM events GROUP BY user_id, phrase`),
			keyCols: 2,
			limit:   10,
		},
		{
			name:    "ppl_two_key_limit",
			limited: compilePPLPlan(t, `source=events | stats count() as c by user_id, phrase | head 10 | fields user_id, phrase, c`),
			full:    compilePPLPlan(t, `source=events | stats count() as c by user_id, phrase | fields user_id, phrase, c`),
			keyCols: 2,
			limit:   10,
		},
		{
			name:    "sql_multi_agg_sum_avg_min_max",
			limited: compileSQLPlan(t, `SELECT user_id, phrase, COUNT(*), SUM(val), AVG(val), MIN(val), MAX(val), SUM(flt) FROM events GROUP BY user_id, phrase LIMIT 12`),
			full:    compileSQLPlan(t, `SELECT user_id, phrase, COUNT(*), SUM(val), AVG(val), MIN(val), MAX(val), SUM(flt) FROM events GROUP BY user_id, phrase`),
			keyCols: 2,
			limit:   12,
		},
		{
			name:    "sql_single_int_key",
			limited: compileSQLPlan(t, `SELECT user_id, COUNT(*), SUM(val) FROM events GROUP BY user_id LIMIT 15`),
			full:    compileSQLPlan(t, `SELECT user_id, COUNT(*), SUM(val) FROM events GROUP BY user_id`),
			keyCols: 1,
			limit:   15,
		},
		{
			name:      "sql_single_string_key_skips_blocks",
			limited:   compileSQLPlan(t, `SELECT grp_str, COUNT(*) FROM events GROUP BY grp_str LIMIT 5`),
			full:      compileSQLPlan(t, `SELECT grp_str, COUNT(*) FROM events GROUP BY grp_str`),
			keyCols:   1,
			limit:     5,
			wantSkips: true,
		},
		{
			name:    "fewer_groups_than_limit",
			limited: compileSQLPlan(t, `SELECT region, COUNT(*), SUM(val) FROM events GROUP BY region LIMIT 100`),
			full:    compileSQLPlan(t, `SELECT region, COUNT(*), SUM(val) FROM events GROUP BY region`),
			keyCols: 1,
			limit:   100,
		},
		{
			name:    "empty_filtered_result",
			limited: compileSQLPlan(t, `SELECT user_id, phrase, COUNT(*) FROM events WHERE user_id = -999999 GROUP BY user_id, phrase LIMIT 10`),
			full:    compileSQLPlan(t, `SELECT user_id, phrase, COUNT(*) FROM events WHERE user_id = -999999 GROUP BY user_id, phrase`),
			keyCols: 2,
			limit:   10,
		},
		{
			name:    "null_and_missing_group_keys",
			limited: compileSQLPlan(t, `SELECT sparse_int, phrase, COUNT(*), SUM(val) FROM events GROUP BY sparse_int, phrase LIMIT 15`),
			full:    compileSQLPlan(t, `SELECT sparse_int, phrase, COUNT(*), SUM(val) FROM events GROUP BY sparse_int, phrase`),
			keyCols: 2,
			limit:   15,
		},
		{
			name:    "mixed_kind_any_group_key",
			limited: compileSQLPlan(t, `SELECT mix, COUNT(*), SUM(val) FROM events GROUP BY mix LIMIT 12`),
			full:    compileSQLPlan(t, `SELECT mix, COUNT(*), SUM(val) FROM events GROUP BY mix`),
			keyCols: 1,
			limit:   12,
		},
		{
			name:    "computed_group_key",
			limited: compileSQLPlan(t, `SELECT user_id - 1 AS u1, phrase, COUNT(*) FROM events GROUP BY user_id - 1, phrase LIMIT 10`),
			full:    compileSQLPlan(t, `SELECT user_id - 1 AS u1, phrase, COUNT(*) FROM events GROUP BY user_id - 1, phrase`),
			keyCols: 2,
			limit:   10,
		},
		{
			name:    "distinct_limit_zero_stride",
			limited: compileSQLPlan(t, `SELECT DISTINCT user_id, phrase FROM events LIMIT 10`),
			full:    compileSQLPlan(t, `SELECT DISTINCT user_id, phrase FROM events`),
			keyCols: 2,
			limit:   10,
		},
		{
			name:    "filtered_scan_two_key_limit",
			limited: compileSQLPlan(t, `SELECT user_id, phrase, COUNT(*), SUM(val) FROM events WHERE val > 100 GROUP BY user_id, phrase LIMIT 10`),
			full:    compileSQLPlan(t, `SELECT user_id, phrase, COUNT(*), SUM(val) FROM events WHERE val > 100 GROUP BY user_id, phrase`),
			keyCols: 2,
			limit:   10,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			full, err := exec.RunNoSeededLimit(ctx, snap, tc.full, exec.Options{Workers: 4, Forgetful: true})
			if err != nil {
				t.Fatalf("full run: %v", err)
			}
			got, err := exec.Run(ctx, snap, tc.limited, exec.Options{Workers: 4, Forgetful: true})
			if err != nil {
				t.Fatalf("seeded run: %v", err)
			}
			assertSeededSubsetOfTruth(t, got, full, tc.keyCols, tc.limit)
			if tc.wantSkips && got.Stats.SkippedByStats == 0 {
				t.Fatalf("expected SkippedByStats > 0, got 0")
			}
		})
	}
}

func TestSeededGroupByLimitGuards(t *testing.T) {
	snap := buildSeededLimitSnapshot(t)
	ctx := context.Background()

	// Queries with ORDER BY, HAVING, COUNT(DISTINCT), or string MIN/MAX must
	// match RunNoSeededLimit identically.
	orderedQueries := []struct {
		name string
		plan exec.Node
	}{
		{
			name: "order_by_count_desc",
			plan: compileSQLPlan(t, `SELECT user_id, phrase, COUNT(*) AS c FROM events GROUP BY user_id, phrase ORDER BY c DESC, user_id ASC, phrase ASC LIMIT 10`),
		},
		{
			name: "having_filter",
			plan: compileSQLPlan(t, `SELECT user_id, COUNT(*) AS c FROM events GROUP BY user_id HAVING COUNT(*) > 50 ORDER BY user_id ASC LIMIT 10`),
		},
		{
			name: "count_distinct",
			plan: compileSQLPlan(t, `SELECT region, COUNT(DISTINCT user_id) FROM events GROUP BY region ORDER BY region ASC LIMIT 5`),
		},
		{
			name: "string_min_state",
			plan: compileSQLPlan(t, `SELECT region, MIN(phrase) FROM events GROUP BY region ORDER BY region ASC LIMIT 5`),
		},
	}
	for _, tc := range orderedQueries {
		t.Run(tc.name, func(t *testing.T) {
			want, err := exec.RunNoSeededLimit(ctx, snap, tc.plan, exec.Options{Workers: 4, Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			got, err := exec.Run(ctx, snap, tc.plan, exec.Options{Workers: 4, Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			assertResultsMatchRowForRow(t, got, want)
		})
	}

	// Unordered HAVING without ORDER BY must NOT activate seeded limit (otherwise
	// a seeded group failing HAVING could drop result rows below LIMIT).
	t.Run("unordered_having_not_seeded", func(t *testing.T) {
		plan := compileSQLPlan(t, `SELECT user_id, COUNT(*) AS c FROM events GROUP BY user_id HAVING COUNT(*) > 50 LIMIT 5`)
		full := compileSQLPlan(t, `SELECT user_id, COUNT(*) AS c FROM events GROUP BY user_id HAVING COUNT(*) > 50`)
		wantFull, err := exec.RunNoSeededLimit(ctx, snap, full, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		assertSeededSubsetOfTruth(t, got, wantFull, 1, 5)
	})
}

func BenchmarkSeededGroupByLimit(b *testing.B) {
	const (
		blocks       = 64
		rowsPerBlock = 16384
	)
	rng := rand.New(rand.NewPCG(18, 100))
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{Dictionary: true})
	var ts int64 = 1_700_000_000_000_000_000
	for blk := 0; blk < blocks; blk++ {
		batch := shred.NewBatch(shred.Options{})
		times := make([]int64, rowsPerBlock)
		for r := 0; r < rowsPerBlock; r++ {
			// High-cardinality 64-bit integer keys (~200k distinct across 1M rows).
			uid := int64(rng.IntN(200_000)) * 7919
			batch.Col("user_id", vec.KindInt).AppendInt(r, uid)
			var phrase string
			if r%5 == 0 {
				phrase = fmt.Sprintf("query-%03d-%03d", blk%8, rng.IntN(200))
			}
			batch.Col("phrase", vec.KindString).AppendBytes(r, []byte(phrase))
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

	sqlRes, err := sql.Compile(`SELECT user_id, phrase, COUNT(*) FROM events GROUP BY user_id, phrase LIMIT 10`)
	if err != nil {
		b.Fatal(err)
	}
	sqlPlan, err := irplan.Plan(sqlRes.Plan, irplan.Options{Now: time.Unix(1_700_010_000, 0)})
	if err != nil {
		b.Fatal(err)
	}
	pplRes, err := ppl.Compile(`source=events | stats count() as c by user_id, phrase | head 10 | fields user_id, phrase, c`)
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
		{"SQL_TwoKeyLimit", sqlPlan},
		{"PPL_TwoKeyLimit", pplPlan},
	} {
		b.Run(tc.name+"/SeededOff", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := exec.RunNoSeededLimit(ctx, snap, tc.plan, exec.Options{Workers: 4, Forgetful: true}); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(tc.name+"/SeededOn", func(b *testing.B) {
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
}
