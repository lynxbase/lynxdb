package columnar

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func tableOfOpts(t testing.TB, opts part.Options, docs ...string) *colstore.Table {
	t.Helper()
	batch := shred.NewBatch(shred.Options{TimeField: "ts"})
	for _, doc := range docs {
		if err := batch.AddJSON([]byte(doc), 0); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	w := part.NewWriter(&buf, opts)
	if err := w.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	tbl := colstore.NewTable()
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tbl.Close)

	return tbl
}

func renderResult(t testing.TB, res *Result) []string {
	t.Helper()
	rows := res.Maps()
	out := make([]string, len(rows))
	for i, row := range rows {
		keys := make([]string, 0, len(row))
		for k := range row {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		var buf bytes.Buffer
		for j, k := range keys {
			if j > 0 {
				buf.WriteByte(' ')
			}
			b, err := json.Marshal(row[k].Interface())
			if err != nil {
				t.Fatal(err)
			}
			fmt.Fprintf(&buf, "%s=%s", k, b)
		}
		out[i] = buf.String()
	}
	slices.Sort(out)

	return out
}

func assertQueriesAgree(t testing.TB, tables Tables, ppl string) *Result {
	t.Helper()
	compiled, err := query.Compile(ppl)
	if err != nil {
		t.Fatalf("compile %q: %v", ppl, err)
	}
	gotVS, err := Run(context.Background(), compiled.Plan, tables, Options{Now: testNow})
	if err != nil {
		t.Fatalf("ValueSet run %q: %v", ppl, err)
	}
	wantInList, err := Run(context.Background(), compiled.Plan, tables, Options{Now: testNow, noValueSet: true})
	if err != nil {
		t.Fatalf("legacy InList run %q: %v", ppl, err)
	}
	wantRows, err := Run(context.Background(), compiled.Plan, tables, Options{Now: testNow, rows: true})
	if err != nil {
		t.Fatalf("rows run %q: %v", ppl, err)
	}
	a, b, c := renderResult(t, gotVS), renderResult(t, wantInList), renderResult(t, wantRows)
	if !slices.Equal(a, b) {
		t.Fatalf("query %q:\nValueSet (%d rows): %v\nInList   (%d rows): %v", ppl, len(a), a[:min(len(a), 10)], len(b), b[:min(len(b), 10)])
	}
	if !slices.Equal(a, c) {
		t.Fatalf("query %q:\nValueSet (%d rows): %v\nRows     (%d rows): %v", ppl, len(a), a[:min(len(a), 10)], len(c), c[:min(len(c), 10)])
	}

	return gotVS
}

func TestInSubqueryRecognizedAndUnrecognizedForms(t *testing.T) {
	t.Parallel()
	var docs []string
	base := testNow.Add(-1e9).UnixMicro()
	for i := 0; i < 300; i++ {
		svc := fmt.Sprintf("svc-%d", i%5)
		trace := fmt.Sprintf("%032x", i%60)
		docs = append(docs, fmt.Sprintf(`{"ts":%d,"id":%d,"svc":%q,"trace":%q,"n":%d}`, base+int64(i), i, svc, trace, i%7))
	}
	tables := testTables{"logs": tableOfOpts(t, part.Options{SortKey: []string{"svc"}}, docs...)}

	cases := []struct {
		name       string
		ppl        string
		recognized bool
	}{
		{
			name:       "fields",
			ppl:        `source=logs | where trace IN [ source=logs | where svc = 'svc-1' | fields trace ] | stats count() as c`,
			recognized: true,
		},
		{
			name:       "dedup_then_fields",
			ppl:        `source=logs | where trace IN [ source=logs | where svc = 'svc-1' | dedup trace | fields trace ] | stats count() as c`,
			recognized: true,
		},
		{
			name:       "fields_then_dedup",
			ppl:        `source=logs | where trace IN [ source=logs | where svc = 'svc-1' | fields trace | dedup trace ] | stats count() as c`,
			recognized: true,
		},
		{
			name:       "stats_by_then_fields",
			ppl:        `source=logs | where trace IN [ source=logs | where svc = 'svc-1' | stats count() by trace | fields trace ] | stats count() as c`,
			recognized: true,
		},
		{
			name:       "stats_multi_agg_by_then_fields",
			ppl:        `source=logs | where trace IN [ source=logs | where svc = 'svc-1' | stats count() as cnt, sum(n) as tot by trace | fields trace ] | stats dc(trace) as d`,
			recognized: true,
		},
		{
			name:       "unrecognized_having",
			ppl:        `source=logs | where trace IN [ source=logs | stats count() as cnt by trace | where cnt > 4 | fields trace ] | stats count() as c`,
			recognized: false,
		},
		{
			name:       "unrecognized_head",
			ppl:        `source=logs | where trace IN [ source=logs | where svc = 'svc-1' | sort trace | head 10 | fields trace ] | stats count() as c`,
			recognized: false,
		},
		{
			name:       "unrecognized_top_stats",
			ppl:        `source=logs | where trace IN [ source=logs | stats count() as cnt by trace | sort - cnt, trace | head 5 | fields trace ] | stats count() as c`,
			recognized: false,
		},
		{
			name:       "unrecognized_ungrouped_stats",
			ppl:        `source=logs | where n IN [ source=logs | where svc = 'svc-1' | stats max(n) as m | fields m ] | stats count() as c`,
			recognized: false,
		},
		{
			name:       "unrecognized_dedup_other_key",
			ppl:        `source=logs | where trace IN [ source=logs | dedup svc | fields trace ] | stats count() as c`,
			recognized: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			compiled, err := query.Compile(tc.ppl)
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			var sq *ir.Subquery
			ir.WalkPlan(compiled.Plan.Root, func(n ir.Node) bool {
				for _, e := range ir.NodeExprs(n) {
					ir.WalkExpr(e, func(x ir.Expr) bool {
						if s, ok := x.(*ir.Subquery); ok && sq == nil {
							sq = s
						}

						return true
					})
				}

				return true
			})
			if sq == nil {
				t.Fatal("expected subquery in compiled plan")
			}
			_, _, _, gotRec := extractValueSetSubquery(sq.Plan)
			if gotRec != tc.recognized {
				t.Fatalf("extractValueSetSubquery recognized = %v, want %v (plan: %s)", gotRec, tc.recognized, ir.Render(&ir.Plan{Root: sq.Plan}))
			}
			res := assertQueriesAgree(t, tables, tc.ppl)
			if !res.Columnar {
				t.Fatalf("expected columnar execution for %s", tc.name)
			}
		})
	}
}

func TestInSubqueryEdgeCases(t *testing.T) {
	t.Parallel()
	base := testNow.Add(-1e9).UnixMicro()
	docs := []string{
		// Lowercase hex32, uppercase hex32, numeric-looking hex32, other lengths.
		fmt.Sprintf(`{"ts":%d,"id":1,"grp":"hex","k":"0123456789abcdef0123456789abcdef"}`, base+1),
		fmt.Sprintf(`{"ts":%d,"id":2,"grp":"hex","k":"0123456789ABCDEF0123456789ABCDEF"}`, base+2),
		fmt.Sprintf(`{"ts":%d,"id":3,"grp":"hex","k":"00000000000000000000000000000042"}`, base+3),
		fmt.Sprintf(`{"ts":%d,"id":4,"grp":"hex","k":"00000000000000000000000000001e02"}`, base+4),
		fmt.Sprintf(`{"ts":%d,"id":5,"grp":"hex","k":"fedcba9876543210fedcba9876543210"}`, base+5),
		fmt.Sprintf(`{"ts":%d,"id":6,"grp":"short","k":"0123456789abcdef"}`, base+6),
		fmt.Sprintf(`{"ts":%d,"id":7,"grp":"long","k":"0123456789abcdef0123456789abcdef00"}`, base+7),
		// Empty string, null, missing field.
		fmt.Sprintf(`{"ts":%d,"id":8,"grp":"empty","k":""}`, base+8),
		fmt.Sprintf(`{"ts":%d,"id":9,"grp":"nulls","k":null}`, base+9),
		fmt.Sprintf(`{"ts":%d,"id":10,"grp":"missing"}`, base+10),
		// Numeric strings, ints, floats, bools, UTF-8 text.
		fmt.Sprintf(`{"ts":%d,"id":11,"grp":"numstr","k":"42"}`, base+11),
		fmt.Sprintf(`{"ts":%d,"id":12,"grp":"numstr","k":"1.5"}`, base+12),
		fmt.Sprintf(`{"ts":%d,"id":13,"grp":"numstr","k":" 7 "}`, base+13),
		fmt.Sprintf(`{"ts":%d,"id":14,"grp":"mixed","k":42}`, base+14),
		fmt.Sprintf(`{"ts":%d,"id":15,"grp":"mixed","k":100.0}`, base+15),
		fmt.Sprintf(`{"ts":%d,"id":16,"grp":"mixed","k":1.5}`, base+16),
		fmt.Sprintf(`{"ts":%d,"id":17,"grp":"mixed","k":999}`, base+17),
		fmt.Sprintf(`{"ts":%d,"id":18,"grp":"mixed","k":true}`, base+18),
		fmt.Sprintf(`{"ts":%d,"id":19,"grp":"mixed","k":false}`, base+19),
		fmt.Sprintf(`{"ts":%d,"id":20,"grp":"text","k":"hello café"}`, base+20),
		// Duplicates.
		fmt.Sprintf(`{"ts":%d,"id":21,"grp":"hex","k":"0123456789abcdef0123456789abcdef"}`, base+21),
		fmt.Sprintf(`{"ts":%d,"id":22,"grp":"numstr","k":"42"}`, base+22),
	}

	for _, partDict := range []bool{false, true} {
		t.Run(fmt.Sprintf("dict_%v", partDict), func(t *testing.T) {
			tables := testTables{"t": tableOfOpts(t, part.Options{Dictionary: partDict}, docs...)}
			queries := []string{
				// Hex & numeric-looking hex matching strings AND int/float rows.
				`source=t | where k IN [ source=t | where grp = 'hex' | fields k ] | fields id`,
				`source=t | where k NOT IN [ source=t | where grp = 'hex' | fields k ] | fields id`,
				// All-numeric string set: 999 NOT IN ('42', '1.5', ' 7 ') must be true!
				`source=t | where k IN [ source=t | where grp = 'numstr' | fields k ] | fields id`,
				`source=t | where k NOT IN [ source=t | where grp = 'numstr' | fields k ] | fields id`,
				// Empty string in subquery.
				`source=t | where k IN [ source=t | where grp = 'empty' OR grp = 'hex' | fields k ] | fields id`,
				`source=t | where k NOT IN [ source=t | where grp = 'empty' OR grp = 'hex' | fields k ] | fields id`,
				// Subquery with NULLs: IN matches non-null keys; NOT IN returns 0 rows.
				`source=t | where k IN [ source=t | where grp = 'hex' OR grp = 'nulls' | fields k ] | fields id`,
				`source=t | where k NOT IN [ source=t | where grp = 'hex' OR grp = 'nulls' | fields k ] | fields id`,
				`source=t | where k NOT IN [ source=t | where grp = 'hex' OR grp = 'missing' | fields k ] | fields id`,
				// dedup drops nulls by default, so NOT IN still returns non-matching rows!
				`source=t | where k NOT IN [ source=t | where grp = 'hex' OR grp = 'nulls' | dedup k | fields k ] | fields id`,
				// stats by k keeps NULL group by default -> NOT IN returns 0 rows.
				`source=t | where k NOT IN [ source=t | where grp = 'hex' OR grp = 'nulls' | stats count() by k | fields k ] | fields id`,
				// Empty subquery: IN -> 0 rows; NOT IN -> ALL rows including nulls & missing!
				`source=t | where k IN [ source=t | where grp = 'none' | fields k ] | fields id`,
				`source=t | where k NOT IN [ source=t | where grp = 'none' | fields k ] | fields id`,
				// Mixed kinds in subquery (ints, floats, bools).
				`source=t | where k IN [ source=t | where grp = 'mixed' | fields k ] | fields id`,
				`source=t | where k NOT IN [ source=t | where grp = 'mixed' | fields k ] | fields id`,
				// Scalar / 3-valued eval context (not top-level WHERE).
				`source=t | eval m = k IN [ source=t | where grp = 'hex' OR grp = 'nulls' | fields k ] | fields id, m`,
				`source=t | eval m = k NOT IN [ source=t | where grp = 'hex' OR grp = 'nulls' | fields k ] | fields id, m`,
				// Inside OR.
				`source=t | where grp = 'text' OR k IN [ source=t | where grp = 'hex' | fields k ] | fields id`,
				// Above stats (HAVING).
				`source=t | stats count() as c by grp | where grp IN [ source=t | where id <= 10 | fields grp ] | fields grp, c`,
				// Multi-column tuple IN keeps working on existing path.
				`source=t | where (grp, id) IN [ source=t | where grp = 'hex' | fields grp, id ] | fields id`,
			}
			for _, q := range queries {
				assertQueriesAgree(t, tables, q)
			}
		})
	}
}

func TestInSubqueryValueSetMemoryLimit(t *testing.T) {
	t.Parallel()
	base := testNow.Add(-1e9).UnixMicro()
	var docs []string
	for i := 0; i < 4000; i++ {
		docs = append(docs, fmt.Sprintf(`{"ts":%d,"svc":"pay","trace":"%032x"}`, base+int64(i), i))
	}
	tables := testTables{"logs": tableOf(t, docs...)}
	compiled, err := query.Compile(`source=logs | where trace IN [ source=logs | where svc = 'pay' | stats count() by trace | fields trace ] | stats count() as c`)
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
}

func TestInSubqueryCardinalityThreshold(t *testing.T) {
	old := valueSetCardinalityThreshold
	t.Cleanup(func() { valueSetCardinalityThreshold = old })

	base := testNow.Add(-1e9).UnixMicro()
	rng := rand.New(rand.NewPCG(77, 88))
	const total = 600
	var docs []string
	for i := 0; i < total; i++ {
		svc := "a"
		if i%2 == 0 {
			svc = "b"
		}
		var kJSON string
		switch {
		case i%41 == 0:
			kJSON = "null"
		case i%37 == 0:
			kJSON = fmt.Sprintf(`"%032d"`, i%25) // numeric-looking hex32
		case i%29 == 0:
			kJSON = fmt.Sprintf(`%d`, i%25) // int matching numeric-looking hex32
		case i%23 == 0:
			kJSON = `""`
		default:
			kJSON = fmt.Sprintf(`"%016x%016x"`, uint64(i%350), rng.Uint64()&0xF)
		}
		docs = append(docs, fmt.Sprintf(`{"ts":%d,"id":%d,"svc":%q,"flag":%d,"k":%s}`, base+int64(i), i, svc, i%20, kJSON))
	}
	tables := testTables{"t": tableOfOpts(t, part.Options{SortKey: []string{"svc"}}, docs...)}

	queries := []string{
		// Step 1 (outer filtered small <= threshold, inner > threshold):
		`source=t | where flag = 0 AND k IN [ source=t | where svc = 'b' | fields k ] | stats count() as c`,
		`source=t | where flag = 0 AND k NOT IN [ source=t | where svc = 'b' | dedup k | fields k ] | stats count() as c`,
		// Step 2 (both outer filtered AND inner > threshold -> multi-round partitioned semi-join):
		`source=t | where k != '' AND k IN [ source=t | where svc = 'b' | stats count() by k | fields k ] | stats dc(k) as d`,
		`source=t | where k IN [ source=t | where svc = 'b' | fields k ] | fields id`,
		`source=t | where k NOT IN [ source=t | where svc = 'b' | dedup k | fields k ] | fields id`,
		// NOT IN with nulls in inner above threshold must still return 0 rows!
		`source=t | where k NOT IN [ source=t | where svc = 'b' | fields k ] | fields id`,
		// Disjoint non-empty inner above threshold with NOT IN!
		`source=t | where flag = 1 AND k NOT IN [ source=t | where svc = 'b' AND k != '' | dedup k | fields k ] | fields id`,
	}

	for _, threshold := range []int{20, 80, 10000} {
		t.Run(fmt.Sprintf("threshold_%d", threshold), func(t *testing.T) {
			valueSetCardinalityThreshold = threshold
			for _, q := range queries {
				assertQueriesAgree(t, tables, q)
			}
		})
	}
}

func TestInSubqueryDifferentialRandomized(t *testing.T) {
	old := valueSetCardinalityThreshold
	t.Cleanup(func() { valueSetCardinalityThreshold = old })

	rng := rand.New(rand.NewPCG(2026, 20571))
	base := testNow.Add(-1e9).UnixMicro()
	const n = 800
	const hexPool = 120
	hexKeys := make([]string, hexPool)
	const digits = "0123456789abcdef"
	var buf [32]byte
	for i := range hexKeys {
		for j := range buf {
			buf[j] = digits[rng.IntN(16)]
		}
		hexKeys[i] = string(buf[:])
	}

	svcs := []string{"frontend", "payment", "cart", "auth"}
	var docs []string
	for i := 0; i < n; i++ {
		svc := svcs[rng.IntN(len(svcs))]
		tag := rng.IntN(5)
		var field string
		switch r := rng.IntN(20); {
		case r < 10:
			field = fmt.Sprintf(`,"k":%q`, hexKeys[rng.IntN(hexPool)])
		case r == 10:
			field = fmt.Sprintf(`,"k":"%032d"`, rng.IntN(15))
		case r == 11:
			field = fmt.Sprintf(`,"k":"%030x"`, rng.IntN(20)) // 30-char hex
		case r == 12:
			field = fmt.Sprintf(`,"k":%q`, fmt.Sprintf("%032X", rng.IntN(15))) // uppercase hex32
		case r == 13:
			field = fmt.Sprintf(`,"k":"word-%d"`, rng.IntN(25))
		case r == 14:
			field = `,"k":""`
		case r == 15:
			field = fmt.Sprintf(`,"k":%d`, rng.IntN(15))
		case r == 16:
			field = fmt.Sprintf(`,"k":%.1f`, float64(rng.IntN(15))+0.5)
		case r == 17:
			field = `,"k":true`
		case r == 18:
			field = `,"k":null`
		default:
			field = "" // missing
		}
		docs = append(docs, fmt.Sprintf(`{"ts":%d,"id":%d,"svc":%q,"tag":%d%s}`, base+int64(i), i, svc, tag, field))
	}

	configs := []struct {
		name string
		opts part.Options
	}{
		{"default", part.Options{}},
		{"sorted_svc", part.Options{SortKey: []string{"svc"}}},
		{"part_dict", part.Options{Dictionary: true}},
		{"sorted_dict", part.Options{SortKey: []string{"svc"}, Dictionary: true}},
	}
	subForms := []string{
		`source=logs | where svc = 'payment' | fields k`,
		`source=logs | where svc = 'payment' AND k != '' | stats count() by k | fields k`,
		`source=logs | where svc = 'payment' | dedup k | fields k`,
		`source=logs | where svc = 'cart' AND tag < 3 | fields k | dedup k`,
		`source=logs | where svc = 'missing_svc' | fields k`,
		`source=logs | where svc = 'auth' | stats count() as c by k | where c > 1 | fields k`,
	}
	outerTemplates := []string{
		`source=logs | where k %s [ %s ] | fields id`,
		`source=logs | where svc = 'frontend' AND k != '' AND k %s [ %s ] | stats dc(k) as d`,
		`source=logs | where tag = 1 OR k %s [ %s ] | stats count() as c`,
	}

	for _, cfg := range configs {
		t.Run(cfg.name, func(t *testing.T) {
			tables := testTables{"logs": tableOfOpts(t, cfg.opts, docs...)}
			for _, thresh := range []int{40_000_000, 25} {
				valueSetCardinalityThreshold = thresh
				for _, sub := range subForms {
					for _, op := range []string{"IN", "NOT IN"} {
						for _, tmpl := range outerTemplates {
							assertQueriesAgree(t, tables, fmt.Sprintf(tmpl, op, sub))
						}
					}
				}
			}
		})
	}
}

func TestSymmetricSemiJoinSwapAndPartitioned(t *testing.T) {
	old := valueSetCardinalityThreshold
	t.Cleanup(func() { valueSetCardinalityThreshold = old })

	rng := rand.New(rand.NewPCG(284, 2026))
	base := testNow.Add(-1e9).UnixMicro()
	const n = 3000
	const digits = "0123456789abcdef"
	hexPool := make([]string, 600)
	var hbuf [32]byte
	for i := range hexPool {
		for j := range hbuf {
			hbuf[j] = digits[rng.IntN(16)]
		}
		hexPool[i] = string(hbuf[:])
	}

	var docs []string
	for i := 0; i < n; i++ {
		var svc string
		switch r := i % 100; {
		case r < 10:
			svc = "payment"
		case r < 35:
			svc = "frontend"
		default:
			svc = "cart"
		}
		var body string
		switch {
		case i%13 == 0:
			body = "payment failed while charging order"
		case i%5 == 0:
			body = "order failed in downstream service"
		case i%9 == 0:
			body = "payment completed for customer"
		default:
			body = "healthcheck ok"
		}
		var traceField string
		switch {
		case i%97 == 0:
			traceField = `,"trace":null`
		case i%89 == 0:
			traceField = `,"trace":""`
		case i%73 == 0:
			traceField = ""
		default:
			traceField = fmt.Sprintf(`,"trace":%q`, hexPool[rng.IntN(len(hexPool))])
		}
		genTrace := fmt.Sprintf("gen-%04d", rng.IntN(400))
		docs = append(docs, fmt.Sprintf(`{"ts":%d,"svc":%q,"body":%q,"gtrace":%q%s}`,
			base+int64(i), svc, body, genTrace, traceField))
	}

	queries := []string{
		// Q84 shape: frontend AND failed outer vs payment inner.
		`source=logs | where trace != '' AND svc = 'frontend' AND match(body, 'failed') AND trace IN [ source=logs | where trace != '' AND svc = 'payment' | stats count() by trace | fields trace ] | stats dc(trace) as d`,
		// Q86 shape: frontend AND match_phrase outer vs payment inner.
		`source=logs | where trace != '' AND svc = 'frontend' AND match_phrase(body, 'payment failed') AND trace IN [ source=logs | where trace != '' AND svc = 'payment' | stats count() by trace | fields trace ] | stats dc(trace) as d`,
		// Q88 shape: failed AND order outer vs cart inner (hits 64-part intersect at low threshold).
		`source=logs | where trace != '' AND match(body, 'failed') AND match(body, 'order') AND trace IN [ source=logs | where trace != '' AND svc = 'cart' | stats count() by trace | fields trace ] | stats dc(trace) as d`,
		// Q89 shape: payment outer (10%) vs cart inner (65%) -> swaps build/probe.
		`source=logs | where trace != '' AND svc = 'payment' AND trace IN [ source=logs | where trace != '' AND svc = 'cart' | stats count() by trace | fields trace ] | stats dc(trace) as d`,
		// Q90 shape: match(body, 'payment') outer (~18%) vs frontend inner (25%) -> swaps build/probe.
		`source=logs | where trace != '' AND match(body, 'payment') AND trace IN [ source=logs | where trace != '' AND svc = 'frontend' | stats count() by trace | fields trace ] | stats dc(trace) as d`,
		// Empty inner & empty outer short-circuit to 0.
		`source=logs | where svc = 'payment' AND trace IN [ source=logs | where svc = 'missing' | fields trace ] | stats dc(trace) as d`,
		`source=logs | where svc = 'missing' AND trace IN [ source=logs | where svc = 'cart' | fields trace ] | stats dc(trace) as d`,
		// Empty string in join key without != '' filter.
		`source=logs | where svc = 'payment' AND trace IN [ source=logs | where svc = 'cart' | fields trace ] | stats dc(trace) as d`,
		// General (non-hex) string column across swap and partitioned paths.
		`source=logs | where svc = 'payment' AND gtrace IN [ source=logs | where svc = 'cart' | dedup gtrace | fields gtrace ] | stats dc(gtrace) as d`,
		// Post-aggregate eval and having above symmetric semi-join dc.
		`source=logs | where svc = 'payment' AND trace IN [ source=logs | where svc = 'cart' | fields trace ] | stats dc(trace) as d | eval doubled = d * 2 | where doubled > 0 | fields d, doubled`,
	}

	for _, opts := range []part.Options{
		{SortKey: []string{"svc"}},
		{SortKey: []string{"svc"}, Dictionary: true},
	} {
		name := "packed"
		if opts.Dictionary {
			name = "part_dict"
		}
		t.Run(name, func(t *testing.T) {
			tables := testTables{"logs": tableOfOpts(t, opts, docs...)}
			for _, thresh := range []int{40_000_000, 150} {
				valueSetCardinalityThreshold = thresh
				for _, q := range queries {
					res := assertQueriesAgree(t, tables, q)
					// Also verify ScanText agrees.
					compiled, err := query.Compile(q)
					if err != nil {
						t.Fatalf("compile %q: %v", q, err)
					}
					stRes, err := Run(context.Background(), compiled.Plan, tables, Options{Now: testNow, scanText: true})
					if err != nil {
						t.Fatalf("scanText %q: %v", q, err)
					}
					if !slices.Equal(renderResult(t, res), renderResult(t, stRes)) {
						t.Fatalf("query %q (thresh=%d): got %v, scanText %v", q, thresh, renderResult(t, res), renderResult(t, stRes))
					}
				}
			}
		})
	}
}
