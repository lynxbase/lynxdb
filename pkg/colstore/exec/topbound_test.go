package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"sync"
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

func valuesEqualExact(a, b exec.Value) bool {
	if a.Kind != b.Kind {
		return false
	}
	switch a.Kind {
	case vec.KindNull, 0:
		return true
	case vec.KindBool:
		return a.Bool == b.Bool
	case vec.KindInt:
		return a.Int == b.Int
	case vec.KindFloat:
		if math.IsNaN(a.Float) && math.IsNaN(b.Float) {
			return true
		}
		// Preserve exact float bits except -0.0 == +0.0 if order tied.
		return a.Float == b.Float && math.Signbit(a.Float) == math.Signbit(b.Float)
	default:
		return bytes.Equal(a.Bytes, b.Bytes)
	}
}

func assertResultsMatchRowForRow(t *testing.T, got, want *exec.Result) {
	t.Helper()
	if got.Rows != want.Rows {
		t.Fatalf("rows mismatch: got %d, want %d", got.Rows, want.Rows)
	}
	if len(got.Columns) != len(want.Columns) {
		t.Fatalf("column count mismatch: got %d, want %d", len(got.Columns), len(want.Columns))
	}
	for c := range got.Columns {
		if got.Columns[c].Name != want.Columns[c].Name {
			t.Fatalf("col %d name mismatch: got %q, want %q", c, got.Columns[c].Name, want.Columns[c].Name)
		}
	}
	for r := 0; r < got.Rows; r++ {
		gr := got.Row(r, nil)
		wr := want.Row(r, nil)
		for c := range gr {
			if !valuesEqualExact(gr[c], wr[c]) {
				t.Fatalf("row %d col %d (%s) mismatch:\n got:  %#v\n want: %#v\n full got row:  %v\n full want row: %v",
					r, c, got.Columns[c].Name, gr[c], wr[c], gr, wr)
			}
		}
	}
}

func compilePPL(t *testing.T, text string) exec.Node {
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

func compileSQL(t *testing.T, text string) exec.Node {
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

// buildDifferentialSnapshot constructs a multi-part snapshot with overlapping
// bounds, heavy ties, mixed numeric/string/null/NaN/Inf/-0/+0 blocks, and
// large Body payloads.
func buildDifferentialSnapshot(t *testing.T) *colstore.Snapshot {
	t.Helper()
	rng := rand.New(rand.NewPCG(105, 999))
	const (
		numParts   = 3
		blocksPart = 10
		rowsBlock  = 96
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
				// Overlapping timestamps across parts.
				times[r] = int64(1_700_000_000_000_000_000) + int64((b*rowsBlock+r)*1_000_000) + int64(pIdx*500_000)
				batch.Col("id", vec.KindInt).AppendInt(r, int64(gb*rowsBlock+r))

				// Dense int with heavy ties at 21 and 1, plus extremes.
				sev := int64(5 + rng.IntN(12))
				switch {
				case gb%5 == 0 && r%8 == 0:
					sev = 21
				case gb%7 == 0 && r%10 == 0:
					sev = 1
				case gb == 11 && r == 0:
					sev = math.MaxInt64
				case gb == 12 && r == 0:
					sev = math.MinInt64
				}
				batch.Col("sev", vec.KindInt).AppendInt(r, sev)

				// Overlapping time_us values across parts.
				timeUS := int64(1_732_200_000_000_000) + int64(rng.IntN(500_000)) + int64((b%5)*100_000)
				batch.Col("time_us", vec.KindInt).AppendInt(r, timeUS)

				// Service name for filter-before-sort.
				svc := fmt.Sprintf("svc-%d", gb%4)
				if gb%3 == 0 && r%2 == 0 {
					svc = "payment"
				}
				batch.Col("svc", vec.KindString).AppendBytes(r, []byte(svc))

				// Pure non-const string column (rkey-like).
				rkey := fmt.Sprintf("3lb%05d%04d", gb*100+rng.IntN(50), r)
				batch.Col("rkey", vec.KindString).AppendBytes(r, []byte(rkey))

				// Numeric + non-numeric string column for num(str_num).
				switch (gb + r) % 7 {
				case 0:
					batch.Col("str_num", vec.KindString).AppendBytes(r, []byte("not-a-number"))
				case 1:
					batch.Col("str_num", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("%d", 10+rng.IntN(500))))
				case 2:
					batch.Col("str_num", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("%.2f", -50.0+rng.Float64()*100.0)))
				case 3:
					batch.Col("str_num", vec.KindString).AppendBytes(r, []byte(" 42.5 "))
				case 4:
					// Missing on this row.
				case 5:
					batch.Col("str_num", vec.KindNull).AppendNull(r)
				default:
					batch.Col("str_num", vec.KindString).AppendBytes(r, []byte("1000"))
				}

				// Float column covering finite, sparse, const, mixed NaN, all-NaN, +-Inf, -0/+0.
				switch gb % 9 {
				case 0:
					// Finite floats [10, 50]
					batch.Col("flt", vec.KindFloat).AppendFloat(r, 10.0+float64(r%40))
				case 1:
					// Mixed finite + NaN in the same block!
					if r == 7 {
						batch.Col("flt", vec.KindFloat).AppendFloat(r, math.NaN())
					} else {
						batch.Col("flt", vec.KindFloat).AppendFloat(r, 1.0+float64(r%5))
					}
				case 2:
					// All NaN block (distinct NaN payloads -> non-const, minF > maxF)
					bits := uint64(0x7ff8000000000001) + uint64(r%2)
					batch.Col("flt", vec.KindFloat).AppendFloat(r, math.Float64frombits(bits))
				case 3:
					// -0.0 and +0.0
					if r%2 == 0 {
						batch.Col("flt", vec.KindFloat).AppendFloat(r, math.Copysign(0, -1))
					} else {
						batch.Col("flt", vec.KindFloat).AppendFloat(r, 0.0)
					}
				case 4:
					// +-Inf and finite
					switch r % 3 {
					case 0:
						batch.Col("flt", vec.KindFloat).AppendFloat(r, math.Inf(-1))
					case 1:
						batch.Col("flt", vec.KindFloat).AppendFloat(r, math.Inf(1))
					default:
						batch.Col("flt", vec.KindFloat).AppendFloat(r, 42.25)
					}
				case 5:
					// Sparse floats with explicit nulls and missing rows
					switch r % 4 {
					case 0:
						batch.Col("flt", vec.KindFloat).AppendFloat(r, 100.0+float64(r))
					case 1:
						batch.Col("flt", vec.KindNull).AppendNull(r)
					case 2:
						// missing
					default:
						batch.Col("flt", vec.KindFloat).AppendFloat(r, -10.5)
					}
				case 6:
					// Const float
					batch.Col("flt", vec.KindFloat).AppendFloat(r, 77.5)
				case 7:
					// High finite floats
					batch.Col("flt", vec.KindFloat).AppendFloat(r, 500.0+float64(r))
				default:
					// Low finite floats
					batch.Col("flt", vec.KindFloat).AppendFloat(r, -500.0-float64(r))
				}

				// KindAny column mixing ints, floats, numeric strings, text strings,
				// const strings, bools, nulls, missing, and variants.
				switch gb % 8 {
				case 0:
					// Pure ints
					batch.Col("mix", vec.KindInt).AppendInt(r, int64(20+r%15))
				case 1:
					// Pure ints with high values
					batch.Col("mix", vec.KindInt).AppendInt(r, int64(100+r%5))
				case 2:
					// Mix of ints and numeric strings (must NOT skip!)
					if r%5 == 0 {
						batch.Col("mix", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("%d", 500+r)))
					} else {
						batch.Col("mix", vec.KindInt).AppendInt(r, int64(r%10))
					}
				case 3:
					// Mix of floats (including NaN) and non-numeric strings
					switch r % 4 {
					case 0:
						batch.Col("mix", vec.KindFloat).AppendFloat(r, float64(r)*2.5)
					case 1:
						batch.Col("mix", vec.KindFloat).AppendFloat(r, math.NaN())
					case 2:
						batch.Col("mix", vec.KindString).AppendBytes(r, []byte("text-val"))
					default:
						batch.Col("mix", vec.KindNull).AppendNull(r)
					}
				case 4:
					// Const string block
					batch.Col("mix", vec.KindString).AppendBytes(r, []byte("250"))
				case 5:
					// Bools + missing
					if r%3 != 0 {
						batch.Col("mix", vec.KindBool).AppendBool(r, r%2 == 0)
					}
				case 6:
					// Explicit nulls + ints
					if r%2 == 0 {
						batch.Col("mix", vec.KindNull).AppendNull(r)
					} else {
						batch.Col("mix", vec.KindInt).AppendInt(r, 100)
					}
				default:
					// Pure float block
					batch.Col("mix", vec.KindFloat).AppendFloat(r, 100.0+float64(r%3)*0.5)
				}

				// Projected body column.
				body := fmt.Sprintf("body-p%d-b%d-r%d-%032x", pIdx, b, r, rng.Uint64())
				batch.Col("body", vec.KindString).AppendBytes(r, []byte(body))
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

func TestRowTopBoundDifferential(t *testing.T) {
	t.Parallel()
	snap := buildDifferentialSnapshot(t)
	ctx := context.Background()

	runDiff := func(t *testing.T, plan exec.Node) (*exec.Result, *exec.Result) {
		t.Helper()
		want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatalf("RunNoRowTop: %v", err)
		}
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 8, Forgetful: true})
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		assertResultsMatchRowForRow(t, got, want)

		return got, want
	}

	// 1. Direct exec plans covering int, float, time_us, KindAny, string,
	//    NULLS FIRST/LAST, asc/desc, head 1 / 15 / 100 / >total, ties with
	//    and without secondary keys, and filters before sort.
	colSpecs := []struct {
		col  string
		kind vec.Kind
	}{
		{"sev", vec.KindInt},
		{"sev", exec.KindAny},
		{"time_us", vec.KindInt},
		{"flt", vec.KindFloat},
		{"flt", exec.KindAny},
		{"mix", exec.KindAny},
		{"rkey", vec.KindString},
		{"rkey", exec.KindAny},
		{"str_num", exec.KindAny},
	}

	for _, cs := range colSpecs {
		for _, desc := range []bool{false, true} {
			for _, nf := range []bool{false, true} {
				for _, limit := range []int{1, 15, 100, 5000} {
					name := fmt.Sprintf("%s_k%d_desc=%v_nf=%v_lim=%d", cs.col, cs.kind, desc, nf, limit)
					t.Run(name, func(t *testing.T) {
						prj := &exec.Project{
							Input: &exec.Scan{},
							Exprs: []exec.Named{
								{Name: "id", Expr: exec.Col("id", vec.KindInt)},
								{Name: "_time", Expr: exec.Time()},
								{Name: cs.col, Expr: exec.Col(cs.col, cs.kind)},
								{Name: "body", Expr: exec.Col("body", exec.KindAny)},
							},
						}
						plan := &exec.Sort{
							Input: prj,
							By:    []exec.Order{{Column: cs.col, Desc: desc, NullsFirst: nf}},
							Limit: limit,
						}
						runDiff(t, plan)
					})
				}
			}
		}
	}

	// 2. Secondary sort keys (many ties at N-th value with - _time and + svc).
	for _, col := range []string{"sev", "flt", "mix"} {
		for _, desc := range []bool{false, true} {
			for _, nf := range []bool{false, true} {
				name := fmt.Sprintf("secondary_%s_desc=%v_nf=%v", col, desc, nf)
				t.Run(name, func(t *testing.T) {
					prj := &exec.Project{
						Input: &exec.Scan{},
						Exprs: []exec.Named{
							{Name: "id", Expr: exec.Col("id", vec.KindInt)},
							{Name: "_time", Expr: exec.Time()},
							{Name: "svc", Expr: exec.Col("svc", exec.KindAny)},
							{Name: col, Expr: exec.Col(col, exec.KindAny)},
							{Name: "body", Expr: exec.Col("body", exec.KindAny)},
						},
					}
					plan := &exec.Sort{
						Input: prj,
						By: []exec.Order{
							{Column: col, Desc: desc, NullsFirst: nf},
							{Column: "_time", Desc: true},
							{Column: "svc", Desc: false},
						},
						Limit: 30,
					}
					runDiff(t, plan)
				})
			}
		}
	}

	// 3. Filters before sort (including filter returning 0 rows).
	filters := []struct {
		name string
		flt  *exec.Expr
	}{
		{"svc_payment", exec.Eq(exec.Col("svc", exec.KindAny), exec.Str("payment"))},
		{"sev_ge_9", exec.Ge(exec.Col("sev", exec.KindAny), exec.Int(9))},
		{"flt_gt_0", exec.Gt(exec.Col("flt", exec.KindAny), exec.Float(0))},
		{"empty_match", exec.Eq(exec.Col("svc", exec.KindAny), exec.Str("no-such-svc"))},
	}
	for _, fc := range filters {
		for _, col := range []string{"sev", "flt", "mix"} {
			for _, desc := range []bool{false, true} {
				name := fmt.Sprintf("filter_%s_%s_desc=%v", fc.name, col, desc)
				t.Run(name, func(t *testing.T) {
					prj := &exec.Project{
						Input: &exec.Scan{Filter: fc.flt},
						Exprs: []exec.Named{
							{Name: "id", Expr: exec.Col("id", vec.KindInt)},
							{Name: "_time", Expr: exec.Time()},
							{Name: col, Expr: exec.Col(col, exec.KindAny)},
							{Name: "body", Expr: exec.Col("body", exec.KindAny)},
						},
					}
					plan := &exec.Sort{
						Input: prj,
						By:    []exec.Order{{Column: col, Desc: desc}},
						Limit: 25,
					}
					runDiff(t, plan)
				})
			}
		}
	}

	// 4. PPL queries including num(x) casts, whole events, _time, and strings.
	pplQueries := []string{
		`source=x | sort - sev | head 20 | fields id, _time, svc, sev, body`,
		`source=x | sort sev | head 20 | fields id, _time, svc, sev, body`,
		`source=x | sort - sev, - _time | head 20 | fields id, _time, sev, body`,
		`source=x | where svc = 'payment' | sort - sev | head 25 | fields id, svc, sev, body`,
		`source=x | where sev >= 9 | sort - sev | head 10 | fields id, sev, body`,
		`source=x | sort - time_us | head 20 | fields id, time_us, rkey`,
		`source=x | sort - flt | head 20 | fields id, flt, body`,
		`source=x | sort flt | head 20 | fields id, flt, body`,
		`source=x | sort - mix | head 20 | fields id, mix, body`,
		`source=x | sort mix | head 20 | fields id, mix, body`,
		`source=x | sort - num(sev) | head 20 | fields id, sev, body`,
		`source=x | sort num(sev) | head 20 | fields id, sev, body`,
		`source=x | sort - num(flt) | head 20 | fields id, flt, body`,
		`source=x | sort num(flt) | head 20 | fields id, flt, body`,
		`source=x | sort - num(str_num) | head 20 | fields id, str_num, body`,
		`source=x | sort num(str_num) | head 20 | fields id, str_num, body`,
		`source=x | sort - num(mix) | head 20 | fields id, mix, body`,
		`source=x | sort - num(rkey) | head 20 | fields id, rkey`,
		`source=x | sort - num(_time) | head 20 | fields id, _time`,
		`source=x | sort - num(sev) | head 10`,
		`source=x | sort - rkey | head 20 | fields id, rkey, body`,
		`source=x | sort - _time | head 20 | fields id, _time, sev`,
		`source=x | sort _time | head 20 | fields id, _time, sev`,
	}
	for _, q := range pplQueries {
		t.Run("ppl/"+q, func(t *testing.T) {
			runDiff(t, compilePPL(t, q))
		})
	}

	// 5. Empty table (0 parts).
	t.Run("empty_table", func(t *testing.T) {
		emptyTbl := colstore.NewTable()
		defer emptyTbl.Close()
		emptySnap := emptyTbl.Snapshot()
		defer emptySnap.Release()
		plan := compilePPL(t, `source=x | sort - sev | head 10 | fields sev, body`)
		want, err := exec.RunNoRowTop(ctx, emptySnap, plan, exec.Options{Workers: 4})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(ctx, emptySnap, plan, exec.Options{Workers: 4})
		if err != nil {
			t.Fatal(err)
		}
		assertResultsMatchRowForRow(t, got, want)
		if got.Rows != 0 {
			t.Fatalf("expected 0 rows on empty table, got %d", got.Rows)
		}
	})

	// 6. Large int64s (+-2^53, +-2^63) mixed with float64s across blocks.
	t.Run("large_int_float_mix", func(t *testing.T) {
		var buf bytes.Buffer
		w := part.NewWriter(&buf, part.Options{})
		vals := [][]any{
			{float64(1 << 53), float64((1 << 53) + 2), float64(-(1 << 53)), float64(math.Inf(1)), float64(math.Inf(-1)), math.NaN()},
			{int64((1 << 53) - 1), int64(1 << 53), int64((1 << 53) + 1), int64((1 << 53) + 2), int64(math.MaxInt64), int64(math.MinInt64)},
			{int64(-(1 << 53) - 2), int64(-(1 << 53) - 1), int64(-(1 << 53)), int64(-(1 << 53) + 1), int64(math.MaxInt64 - 1), int64(math.MinInt64 + 1)},
			{float64(9223372036854775808.0), float64(-9223372036854775808.0), float64(0.0), math.Copysign(0, -1), float64(100.0), float64(-100.0)},
		}
		id := int64(0)
		for b, rowVals := range vals {
			batch := shred.NewBatch(shred.Options{})
			times := make([]int64, len(rowVals))
			for r, v := range rowVals {
				times[r] = int64(1_700_000_000_000_000_000) + id*1_000_000
				batch.Col("id", vec.KindInt).AppendInt(r, id)
				switch x := v.(type) {
				case int64:
					batch.Col("v", vec.KindInt).AppendInt(r, x)
				case float64:
					batch.Col("v", vec.KindFloat).AppendFloat(r, x)
				}
				batch.Col("blk", vec.KindInt).AppendInt(r, int64(b))
				id++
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
		tbl := colstore.NewTable()
		defer tbl.Close()
		if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
			t.Fatal(err)
		}
		mixSnap := tbl.Snapshot()
		defer mixSnap.Release()
		for _, desc := range []bool{false, true} {
			for _, lim := range []int{1, 3, 6, 12} {
				plan := &exec.Sort{
					Input: &exec.Project{
						Input: &exec.Scan{},
						Exprs: []exec.Named{
							{Name: "id", Expr: exec.Col("id", vec.KindInt)},
							{Name: "v", Expr: exec.Col("v", exec.KindAny)},
							{Name: "blk", Expr: exec.Col("blk", vec.KindInt)},
						},
					},
					By:    []exec.Order{{Column: "v", Desc: desc}},
					Limit: lim,
				}
				want, err := exec.RunNoRowTop(ctx, mixSnap, plan, exec.Options{Workers: 2})
				if err != nil {
					t.Fatal(err)
				}
				got, err := exec.Run(ctx, mixSnap, plan, exec.Options{Workers: 4})
				if err != nil {
					t.Fatal(err)
				}
				assertResultsMatchRowForRow(t, got, want)
			}
		}
	})
}

func TestRowTopBoundSkipsBlocksAndDefersReadAhead(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(105, 228))
	const (
		numParts   = 3
		blocksPart = 16
		rowsBlock  = 512
	)
	var handles []*colstore.Handle
	for pIdx := 0; pIdx < numParts; pIdx++ {
		var buf bytes.Buffer
		w := part.NewWriter(&buf, part.Options{Dictionary: true})
		for b := 0; b < blocksPart; b++ {
			batch := shred.NewBatch(shred.Options{})
			gb := pIdx*blocksPart + b
			times := make([]int64, rowsBlock)
			for r := 0; r < rowsBlock; r++ {
				// Use unique ints per row in non-winning blocks so SeverityNumber
				// chunk is large enough (>= 8 KiB when uncompressed / flat) or
				// track exact spans by offset.
				sev := int64(9 + rng.IntN(9)) // 9..17
				if (gb == 0 || gb == 1 || gb == 5 || gb == 18) && r%10 == 0 {
					sev = 21
				}
				lat := 1.0 + rng.Float64()*9.0
				if (gb == 0 || gb == 1) && r%5 == 0 {
					lat = 999.5 + float64(r)
				}
				svc := fmt.Sprintf("svc-%02d", gb%6)
				body := fmt.Sprintf("trace=%08x-%08x-%08x msg=event-%d-%d-%064x",
					rng.Uint32(), rng.Uint32(), rng.Uint32(), gb, r, rng.Uint64())
				batch.Col("SeverityNumber", vec.KindInt).AppendInt(r, sev)
				batch.Col("latency", vec.KindFloat).AppendFloat(r, lat)
				batch.Col("time_us", vec.KindInt).AppendInt(r, int64(1_732_200_000_000_000)+int64(gb*rowsBlock+r)*200)
				batch.Col("countdown", vec.KindInt).AppendInt(r, int64(10_000_000)-int64(gb*rowsBlock+r))
				batch.Col("ServiceName", vec.KindString).AppendBytes(r, []byte(svc))
				batch.Col("Body", vec.KindString).AppendBytes(r, []byte(body))
				times[r] = int64(1_700_000_000_000_000_000) + int64(gb*rowsBlock+r)*1_000_000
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
	defer tbl.Close()
	if err := tbl.Apply(handles, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()

	// Track every read-ahead call across all parts.
	var mu sync.Mutex
	var aheadCalls int
	var aheadBytes int64
	resetAhead := func() {
		mu.Lock()
		aheadCalls, aheadBytes = 0, 0
		mu.Unlock()
	}
	for _, h := range snap.Parts() {
		h.SetReadAhead(func(_, length int) {
			mu.Lock()
			aheadCalls++
			aheadBytes += int64(length)
			mu.Unlock()
		})
	}

	ctx := context.Background()
	totalBlocks := int64(numParts * blocksPart)

	// 1. Unfiltered int top-N: almost all blocks skipped, minimal read-ahead, exact match.
	t.Run("int_desc_skips_and_defers_body", func(t *testing.T) {
		plan := compilePPL(t, `source=otel | sort - SeverityNumber | head 100 | fields _time, ServiceName, SeverityNumber, Body`)
		resetAhead()
		want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		baseBytes := aheadBytes

		resetAhead()
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		optBytes := aheadBytes

		assertResultsMatchRowForRow(t, got, want)
		if got.Stats.SkippedByStats < totalBlocks-10 {
			t.Fatalf("expected >= %d blocks skipped_by_stats, got %d (blocks=%d)", totalBlocks-10, got.Stats.SkippedByStats, got.Stats.Blocks)
		}
		if got.MatchedAll {
			t.Fatal("expected MatchedAll == false when blocks were skipped by top-N bound")
		}
		// Base ran with Body in opPlace + markScanAhead (from #253), so both
		// skip Body; opt skips SeverityNumber on skipped blocks too.
		if optBytes > baseBytes {
			t.Fatalf("read-ahead bytes regressed: opt=%d > base=%d", optBytes, baseBytes)
		}
	})

	// 2. Filtered int top-N: check bound BEFORE b.Ahead and evalBlock.
	t.Run("filtered_int_skips_before_filter_eval", func(t *testing.T) {
		plan := compilePPL(t, `source=otel | where SeverityNumber >= 9 | sort - SeverityNumber | head 10 | fields _time, ServiceName, SeverityNumber, Body`)
		resetAhead()
		want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		baseCalls, baseBytes := aheadCalls, aheadBytes

		resetAhead()
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		optCalls, optBytes := aheadCalls, aheadBytes

		assertResultsMatchRowForRow(t, got, want)
		if got.Stats.SkippedByStats < totalBlocks-6 {
			t.Fatalf("expected >= %d skipped_by_stats, got %d (blocks=%d)", totalBlocks-6, got.Stats.SkippedByStats, got.Stats.Blocks)
		}
		if optBytes > baseBytes || optCalls > baseCalls {
			t.Fatalf("filtered read-ahead regressed: opt=(%d calls, %d B) vs base=(%d calls, %d B)", optCalls, optBytes, baseCalls, baseBytes)
		}
	})

	// 3. Float DESC top-N skips finite float blocks via flagNoNaN + MaxFloat.
	t.Run("float_desc_skips_blocks", func(t *testing.T) {
		plan := compilePPL(t, `source=otel | sort - latency | head 10 | fields _time, latency, Body`)
		want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		assertResultsMatchRowForRow(t, got, want)
		if got.Stats.SkippedByStats < totalBlocks-6 {
			t.Fatalf("expected float DESC to skip >= %d blocks, got %d", totalBlocks-6, got.Stats.SkippedByStats)
		}
	})

	// 4. num(col) cast top-N skips blocks too.
	t.Run("num_cast_skips_blocks", func(t *testing.T) {
		plan := compilePPL(t, `source=otel | sort - num(SeverityNumber) | head 10 | fields _time, ServiceName, SeverityNumber, Body`)
		want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		assertResultsMatchRowForRow(t, got, want)
		if got.Stats.SkippedByStats < totalBlocks-6 {
			t.Fatalf("expected num(SeverityNumber) to skip >= %d blocks, got %d", totalBlocks-6, got.Stats.SkippedByStats)
		}
	})

	// 5. Monotonic increasing column DESC (e.g. Bluesky time_us) and monotonic
	//    decreasing column ASC scan newest-first and skip almost all blocks.
	for _, tc := range []struct {
		name  string
		query string
	}{
		{"monotonic_inc_desc", `source=otel | sort - time_us | head 100 | fields _time, time_us, ServiceName, Body`},
		{"monotonic_inc_num_desc", `source=otel | sort - num(time_us) | head 10 | fields _time, time_us, ServiceName, Body`},
		{"monotonic_dec_asc", `source=otel | sort countdown | head 100 | fields _time, countdown, ServiceName, Body`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := compilePPL(t, tc.query)
			want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			assertResultsMatchRowForRow(t, got, want)
			if got.Stats.SkippedByStats < totalBlocks-4 {
				t.Fatalf("expected %s to skip >= %d blocks, got %d (blocks=%d)", tc.name, totalBlocks-4, got.Stats.SkippedByStats, got.Stats.Blocks)
			}
		})
	}
}

func TestTopBoundLexicalAndEmptyExcludedStrings(t *testing.T) {
	rng := rand.New(rand.NewPCG(26, 2026))
	const (
		numParts   = 2
		blocksPart = 16
		rowsBlock  = 512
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
				batch.Col("id", vec.KindInt).AppendInt(r, int64(gb*rowsBlock+r))

				// Sparse string column: ~80% "", mix of numeric strings ("2013", "500")
				// and text phrases, plus an all-empty const block and a sparse/null block.
				switch {
				case gb == 5:
					batch.Col("phrase", vec.KindString).AppendBytes(r, []byte(""))
				case gb == 7 && r%5 == 0:
					batch.Col("phrase", vec.KindNull).AppendNull(r)
				case gb == 7 && r%5 == 1:
					// missing
				case gb == 0 && r < 12:
					// Seed early blocks with small lexical phrases and numeric strings.
					switch r % 4 {
					case 0:
						batch.Col("phrase", vec.KindString).AppendBytes(r, []byte("'exis-query"))
					case 1:
						batch.Col("phrase", vec.KindString).AppendBytes(r, []byte("(http://example)"))
					case 2:
						batch.Col("phrase", vec.KindString).AppendBytes(r, []byte("+100"))
					default:
						batch.Col("phrase", vec.KindString).AppendBytes(r, []byte("-5"))
					}
				case r%5 != 0:
					batch.Col("phrase", vec.KindString).AppendBytes(r, []byte(""))
				case r%25 == 0:
					// Numeric strings present in every non-const block so !ref.NonNumeric().
					batch.Col("phrase", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("%d", 2000+gb*10+rng.IntN(100))))
				default:
					batch.Col("phrase", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("phrase-%02d-%03d", gb, rng.IntN(50))))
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
	defer tbl.Close()
	if err := tbl.Apply(handles, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()

	ctx := context.Background()
	totalBlocks := int64(numParts * blocksPart)

	t.Run("sql_lexical_asc_skips_blocks", func(t *testing.T) {
		plan := compileSQL(t, `SELECT phrase FROM events WHERE phrase <> '' ORDER BY phrase LIMIT 10`)
		want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		assertResultsMatchRowForRow(t, got, want)
		// SQL lexical order puts "'exis-query" (0x27) before "-5" (0x2D) and "+100" (0x2B).
		if got.Rows != 10 {
			t.Fatalf("expected 10 rows, got %d", got.Rows)
		}
		if first := string(got.Row(0, nil)[0].Bytes); first != "'exis-query" {
			t.Fatalf("SQL lexical order expected first='exis-query, got %q", first)
		}
		if got.Stats.SkippedByStats < totalBlocks/2 {
			t.Fatalf("expected >= %d blocks skipped, got %d (blocks=%d)", totalBlocks/2, got.Stats.SkippedByStats, got.Stats.Blocks)
		}
	})

	t.Run("sql_lexical_desc_skips_blocks", func(t *testing.T) {
		plan := compileSQL(t, `SELECT phrase FROM events WHERE phrase <> '' ORDER BY phrase DESC LIMIT 10`)
		want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		assertResultsMatchRowForRow(t, got, want)
		if got.Stats.SkippedByStats == 0 {
			t.Fatalf("expected DESC lexical top-N to skip blocks, got 0")
		}
	})

	t.Run("sql_nulls_first_with_not_empty_skips_sparse_safely", func(t *testing.T) {
		plan := compileSQL(t, `SELECT phrase FROM events WHERE phrase <> '' ORDER BY phrase ASC NULLS FIRST LIMIT 10`)
		want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		assertResultsMatchRowForRow(t, got, want)
		if got.Stats.SkippedByStats < totalBlocks/2 {
			t.Fatalf("expected >= %d blocks skipped with excludeNull, got %d", totalBlocks/2, got.Stats.SkippedByStats)
		}
	})

	t.Run("sql_not_eq_empty_preserves_nulls_first", func(t *testing.T) {
		plan := compileSQL(t, `SELECT phrase FROM events WHERE NOT (phrase = '') ORDER BY phrase ASC NULLS FIRST LIMIT 10`)
		want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		assertResultsMatchRowForRow(t, got, want)
	})

	t.Run("ppl_mixed_numeric_strings_preserves_order_and_skips", func(t *testing.T) {
		plan := compilePPL(t, `source=events | where phrase != '' | sort phrase | head 10 | fields phrase`)
		want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		assertResultsMatchRowForRow(t, got, want)
		// PPL mixed sort puts numeric strings ("-5", "+100", "2000"...) before non-numeric strings.
		if first := string(got.Row(0, nil)[0].Bytes); first != "-5" {
			t.Fatalf("PPL mixed order expected first=-5, got %q", first)
		}
		if got.Stats.SkippedByStats < totalBlocks/2 {
			t.Fatalf("expected PPL mixed sort to skip >= %d blocks, got %d", totalBlocks/2, got.Stats.SkippedByStats)
		}
	})

	t.Run("explicit_lexical_order_skips_blocks", func(t *testing.T) {
		plan := &exec.Sort{
			Input: &exec.Project{
				Input: &exec.Scan{Filter: exec.Ne(exec.Col("phrase", exec.KindAny), exec.Str(""))},
				Exprs: []exec.Named{{Name: "phrase", Expr: exec.Col("phrase", exec.KindAny)}},
			},
			By:    []exec.Order{{Column: "phrase", Lexical: true}},
			Limit: 10,
		}
		want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		assertResultsMatchRowForRow(t, got, want)
		if first := string(got.Row(0, nil)[0].Bytes); first != "'exis-query" {
			t.Fatalf("explicit lexical sort expected first='exis-query, got %q", first)
		}
		if got.Stats.SkippedByStats < totalBlocks/2 {
			t.Fatalf("expected explicit lexical sort to skip >= %d blocks, got %d", totalBlocks/2, got.Stats.SkippedByStats)
		}
	})

	t.Run("ppl_desc_mixed_numeric_strings", func(t *testing.T) {
		plan := compilePPL(t, `source=events | where phrase != '' | sort - phrase | head 10 | fields phrase`)
		want, err := exec.RunNoRowTop(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 4, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		assertResultsMatchRowForRow(t, got, want)
		if got.Stats.SkippedByStats == 0 {
			t.Fatalf("expected PPL DESC mixed sort to skip blocks, got 0")
		}
	})
}
