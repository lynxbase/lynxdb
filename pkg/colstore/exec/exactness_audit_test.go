package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/sql"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildPartFromBatch(t *testing.T, batch *shred.Batch) *part.Part {
	t.Helper()
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{Dictionary: true})
	if err := w.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(bytes.Clone(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestPartIntSumsOverflowNullAndMixedParts(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Part 1: pure int64 with MaxInt64 overflow, MinInt64 overflow, all-null col, and mixed_dyn = int64.
	b1 := shred.NewBatch(shred.Options{})
	t1 := []int64{1000, 2000, 3000}
	for r := range 3 {
		b1.Col("hi_ovf", vec.KindInt).AppendInt(r, math.MaxInt64)
		b1.Col("lo_ovf", vec.KindInt).AppendInt(r, math.MinInt64)
		b1.Col("all_null", vec.KindNull).AppendNull(r)
		b1.Col("mixed_dyn", vec.KindInt).AppendInt(r, 100)
	}
	b1.AppendRows(t1, 0)
	p1 := buildPartFromBatch(t, b1)
	if !p1.HasPartIntSums() {
		t.Fatalf("expected p1 to carry SEC_PART_INT_SUMS")
	}

	// Part 2: mixed_dyn holds float64 and numeric/non-numeric strings; all_null stays null.
	b2 := shred.NewBatch(shred.Options{})
	t2 := []int64{4000, 5000, 6000, 7000, 8000, 9000}
	b2.Col("mixed_dyn", vec.KindFloat).AppendFloat(0, 12.5)
	b2.Col("mixed_dyn", vec.KindString).AppendBytes(1, []byte(" 42\t"))
	b2.Col("mixed_dyn", vec.KindString).AppendBytes(2, []byte("+.5"))
	b2.Col("mixed_dyn", vec.KindString).AppendBytes(3, []byte("-.5"))
	b2.Col("mixed_dyn", vec.KindString).AppendBytes(4, []byte("NaN"))
	b2.Col("mixed_dyn", vec.KindString).AppendBytes(5, []byte("Inf"))
	for r := range 6 {
		b2.Col("all_null", vec.KindNull).AppendNull(r)
	}
	b2.AppendRows(t2, 0)
	p2 := buildPartFromBatch(t, b2)

	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{
		colstore.NewHandle(p1, nil),
		colstore.NewHandle(p2, nil),
	}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	plan := &exec.Aggregate{
		Input: &exec.Scan{},
		Aggs: []exec.Agg{
			{Name: "rows", Func: exec.Count},
			{Name: "sum_hi", Func: exec.Sum, Arg: anyOf("hi_ovf")},
			{Name: "avg_hi", Func: exec.Avg, Arg: anyOf("hi_ovf")},
			{Name: "sum_lo", Func: exec.Sum, Arg: anyOf("lo_ovf")},
			{Name: "avg_lo", Func: exec.Avg, Arg: anyOf("lo_ovf")},
			{Name: "sum_null", Func: exec.Sum, Arg: anyOf("all_null")},
			{Name: "avg_null", Func: exec.Avg, Arg: anyOf("all_null")},
			{Name: "cnt_null", Func: exec.Count, Arg: anyOf("all_null")},
			{Name: "sum_mixed", Func: exec.Sum, Arg: anyOf("mixed_dyn")},
			{Name: "avg_mixed", Func: exec.Avg, Arg: anyOf("mixed_dyn")},
			{Name: "cnt_mixed", Func: exec.Count, Arg: anyOf("mixed_dyn")},
		},
	}

	gotFast, err := exec.Run(ctx, snap, plan, exec.Options{})
	if err != nil {
		t.Fatalf("fast run: %v", err)
	}
	gotScan, err := exec.Run(ctx, snap, plan, exec.Options{ScanText: true})
	if err != nil {
		t.Fatalf("scan run: %v", err)
	}
	if !slices.Equal(resultRows(gotFast), resultRows(gotScan)) {
		t.Fatalf("SEC_PART_INT_SUMS mismatch:\nfast=%v\nscan=%v", resultRows(gotFast), resultRows(gotScan))
	}
	// Verify all-null SUM and AVG are NULL, not 0.
	if !gotFast.Value(0, 5).IsNull() || !gotFast.Value(0, 6).IsNull() {
		t.Fatalf("expected NULL for all-null SUM/AVG, got sum=%v avg=%v", gotFast.Value(0, 5), gotFast.Value(0, 6))
	}
	// Verify mixed_dyn summed 3*100 + 12.5 + 42 + 0.5 - 0.5 = 354.5 while ignoring "NaN" and "Inf".
	if got := gotFast.Value(0, 8); got.Kind != vec.KindFloat || got.Float != 354.5 {
		t.Fatalf("sum_mixed = %+v, want float 354.5", got)
	}
}

func TestCountZeroAddNaNInfBoolAndStrings(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	b := shred.NewBatch(shred.Options{})
	times := []int64{1, 2, 3, 4, 5}
	// Pure float column containing finite, NaN, +Inf, -Inf, and missing.
	b.Col("flt", vec.KindFloat).AppendFloat(0, 1.5)
	b.Col("flt", vec.KindFloat).AppendFloat(1, math.NaN())
	b.Col("flt", vec.KindFloat).AppendFloat(2, math.Inf(1))
	b.Col("flt", vec.KindFloat).AppendFloat(3, math.Inf(-1))
	// Pure bool column: x + 0 must be NULL (0 counted), while COUNT(x) counts 3.
	b.Col("bl", vec.KindBool).AppendBool(0, true)
	b.Col("bl", vec.KindBool).AppendBool(1, false)
	b.Col("bl", vec.KindBool).AppendBool(2, true)
	// String column with numeric and non-numeric strings: x + 0 counts only numeric strings (2), COUNT(x) counts 4.
	b.Col("st", vec.KindString).AppendBytes(0, []byte("42"))
	b.Col("st", vec.KindString).AppendBytes(1, []byte(" -3.5 "))
	b.Col("st", vec.KindString).AppendBytes(2, []byte("abc"))
	b.Col("st", vec.KindString).AppendBytes(3, []byte("NaN"))
	b.AppendRows(times, 0)

	p := buildPartFromBatch(t, b)
	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	res, err := sql.Compile(`SELECT COUNT(flt) AS cf, COUNT(flt + 0) AS cf0, COUNT(bl) AS cb, COUNT(bl + 0) AS cb0, COUNT(st) AS cs, COUNT(st + 0) AS cs0 FROM events`)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := irplan.Plan(res.Plan, irplan.Options{Now: time.Unix(1_700_000_000, 0)})
	if err != nil {
		t.Fatal(err)
	}
	got, err := exec.Run(ctx, snap, plan, exec.Options{})
	if err != nil {
		t.Fatal(err)
	}
	want := []int64{4, 4, 3, 0, 4, 2}
	for i, w := range want {
		v := got.Value(0, i)
		if v.Kind != vec.KindInt || v.Int != w {
			t.Fatalf("col %d = %+v, want int %d", i, v, w)
		}
	}
}

func TestPre1970NegativeTimestampCalendarExtraction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	timestamps := []int64{
		math.MinInt64 + 1,
		time.Date(1900, 2, 28, 23, 59, 59, 999_999_999, time.UTC).UnixNano(),
		time.Date(1900, 3, 1, 0, 0, 0, 0, time.UTC).UnixNano(),
		time.Date(1968, 2, 29, 12, 34, 56, 789_123_456, time.UTC).UnixNano(),
		time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC).UnixNano(),
		-86_400_000_000_001,
		-3_600_000_000_001,
		-60_000_000_001,
		-1_000_000_001,
		-1_000_000_000,
		-500_000_000,
		-1,
		0,
		1,
		time.Date(2000, 2, 29, 23, 59, 59, 1, time.UTC).UnixNano(),
	}

	b := shred.NewBatch(shred.Options{})
	for i := range timestamps {
		b.Col("idx", vec.KindInt).AppendInt(i, int64(i))
	}
	b.AppendRows(timestamps, 0)
	p := buildPartFromBatch(t, b)

	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	q := `SELECT idx, EXTRACT(YEAR FROM _time), EXTRACT(MONTH FROM _time), EXTRACT(DAY FROM _time), EXTRACT(HOUR FROM _time), EXTRACT(MINUTE FROM _time), EXTRACT(SECOND FROM _time) FROM events ORDER BY idx ASC`
	res, err := sql.Compile(q)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := irplan.Plan(res.Plan, irplan.Options{Now: time.Unix(1_700_000_000, 0)})
	if err != nil {
		t.Fatal(err)
	}
	got, err := exec.Run(ctx, snap, plan, exec.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Rows != len(timestamps) {
		t.Fatalf("rows = %d, want %d", got.Rows, len(timestamps))
	}
	for i, ns := range timestamps {
		tm := time.Unix(0, ns).UTC()
		want := [6]int64{
			int64(tm.Year()),
			int64(tm.Month()),
			int64(tm.Day()),
			int64(tm.Hour()),
			int64(tm.Minute()),
			int64(tm.Second()),
		}
		for c := range 6 {
			v := got.Value(i, c+1)
			if v.Kind != vec.KindInt || v.Int != want[c] {
				t.Fatalf("row %d (ns=%d, utc=%s) col %d = %+v, want %d",
					i, ns, tm.Format(time.RFC3339Nano), c, v, want[c])
			}
		}
	}
}

func TestStringMinMaxEmptyNullAndLengthTransitions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{Dictionary: true})
	var ts int64 = 1000

	// Block 0: flat strings (high uniqueness) with empty-first, non-empty-first, all-null, and variable lengths.
	b0 := shred.NewBatch(shred.Options{})
	rows0 := []struct {
		g    int64
		s    string
		null bool
	}{
		{1, "", false},
		{1, "abc", false},
		{2, "abc", false},
		{2, "", false},
		{3, "", true},
		{3, "", true},
		{4, "mmmm", false},
		{4, "mm", false},
	}
	t0 := make([]int64, len(rows0))
	for i, r := range rows0 {
		t0[i] = ts
		ts += 100
		b0.Col("g", vec.KindInt).AppendInt(i, r.g)
		if r.null {
			b0.Col("s", vec.KindNull).AppendNull(i)
		} else {
			b0.Col("s", vec.KindString).AppendBytes(i, []byte(r.s))
		}
	}
	b0.AppendRows(t0, 0)
	if err := w.WriteBatch(b0); err != nil {
		t.Fatal(err)
	}

	// Block 1: growing and shrinking updates across block boundaries.
	b1 := shred.NewBatch(shred.Options{})
	rows1 := []struct {
		g    int64
		s    string
		null bool
	}{
		{1, "z", false},
		{2, "ab", false},
		{3, "", true},
		{4, "mmmmmmmmmmmm", false},
		{4, "", false},
		{4, "zzzzzzzzzzzzzzzz", false},
	}
	t1 := make([]int64, len(rows1))
	for i, r := range rows1 {
		t1[i] = ts
		ts += 100
		b1.Col("g", vec.KindInt).AppendInt(i, r.g)
		if r.null {
			b1.Col("s", vec.KindNull).AppendNull(i)
		} else {
			b1.Col("s", vec.KindString).AppendBytes(i, []byte(r.s))
		}
	}
	b1.AppendRows(t1, 0)
	if err := w.WriteBatch(b1); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(bytes.Clone(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	res, err := sql.Compile(`SELECT g, MIN(s) AS mn, MAX(s) AS mx FROM events GROUP BY g ORDER BY g ASC`)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := irplan.Plan(res.Plan, irplan.Options{Now: time.Unix(1_700_000_000, 0)})
	if err != nil {
		t.Fatal(err)
	}
	got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 2})
	if err != nil {
		t.Fatal(err)
	}
	if got.Rows != 4 {
		t.Fatalf("rows = %d, want 4", got.Rows)
	}

	// Group 1: MIN == "", MAX == "z"
	if v := got.Value(0, 1); v.Kind != vec.KindString || string(v.Bytes) != "" {
		t.Fatalf("g=1 min = %+v, want empty string", v)
	}
	if v := got.Value(0, 2); v.Kind != vec.KindString || string(v.Bytes) != "z" {
		t.Fatalf("g=1 max = %+v, want z", v)
	}
	// Group 2: MIN == "", MAX == "abc"
	if v := got.Value(1, 1); v.Kind != vec.KindString || string(v.Bytes) != "" {
		t.Fatalf("g=2 min = %+v, want empty string", v)
	}
	if v := got.Value(1, 2); v.Kind != vec.KindString || string(v.Bytes) != "abc" {
		t.Fatalf("g=2 max = %+v, want abc", v)
	}
	// Group 3: all NULL -> MIN == NULL, MAX == NULL (not "")
	if v := got.Value(2, 1); !v.IsNull() {
		t.Fatalf("g=3 min = %+v, want NULL", v)
	}
	if v := got.Value(2, 2); !v.IsNull() {
		t.Fatalf("g=3 max = %+v, want NULL", v)
	}
	// Group 4: MIN == "", MAX == "zzzzzzzzzzzzzzzz"
	if v := got.Value(3, 1); v.Kind != vec.KindString || string(v.Bytes) != "" {
		t.Fatalf("g=4 min = %+v, want empty string", v)
	}
	if v := got.Value(3, 2); v.Kind != vec.KindString || string(v.Bytes) != "zzzzzzzzzzzzzzzz" {
		t.Fatalf("g=4 max = %+v, want zzzzzzzzzzzzzzzz", v)
	}
}

func TestValueSetHex16BloomUppercaseAndNonHex32(t *testing.T) {
	t.Parallel()
	vs := exec.NewValueSet(nil, "test")
	t.Cleanup(vs.Release)

	const bloomTriggerKeys = 2500
	for i := range bloomTriggerKeys {
		k := fmt.Sprintf("%032x", i+1)
		if err := vs.AddBytes([]byte(k)); err != nil {
			t.Fatal(err)
		}
	}
	upperKey := "0123456789ABCDEF0123456789abcdef"
	lowerTwin := "0123456789abcdef0123456789abcdef"
	nonHex32 := "0123456789abcdef0123456789abcdeg"
	if err := vs.AddBytes([]byte(upperKey)); err != nil {
		t.Fatal(err)
	}
	if err := vs.AddBytes([]byte(nonHex32)); err != nil {
		t.Fatal(err)
	}
	if err := vs.AddBytes(nil); err != nil {
		t.Fatal(err)
	}
	if err := vs.Freeze(context.Background()); err != nil {
		t.Fatal(err)
	}

	if _, ok := vs.LookupBytes([]byte(upperKey)); !ok {
		t.Fatalf("expected uppercase 32-char hex %q to match", upperKey)
	}
	if _, ok := vs.LookupBytes([]byte(lowerTwin)); ok {
		t.Fatalf("lowercase twin %q was never inserted and must not match uppercase key", lowerTwin)
	}
	if _, ok := vs.LookupBytes([]byte(nonHex32)); !ok {
		t.Fatalf("expected 32-char non-hex %q to match", nonHex32)
	}
	if _, ok := vs.LookupBytes(nil); !ok {
		t.Fatalf("expected empty string to match")
	}
	for i := range bloomTriggerKeys {
		k := fmt.Sprintf("%032x", i+1)
		if _, ok := vs.LookupBytes([]byte(k)); !ok {
			t.Fatalf("missing inserted hex key %s", k)
		}
	}
}

func TestSeededLimitMixedFloatIntAndNullParts(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Part 1 seeds 2 keys: int64(42) and NULL.
	b1 := shred.NewBatch(shred.Options{})
	b1.Col("k", vec.KindInt).AppendInt(0, 42)
	b1.Col("v", vec.KindInt).AppendInt(0, 10)
	b1.Col("k", vec.KindNull).AppendNull(1)
	b1.Col("v", vec.KindInt).AppendInt(1, 20)
	b1.Col("k", vec.KindInt).AppendInt(2, 99)
	b1.Col("v", vec.KindInt).AppendInt(2, 30)
	b1.AppendRows([]int64{100, 200, 300}, 0)
	p1 := buildPartFromBatch(t, b1)

	// Part 2 stores whole-number float64(42.0) (must merge into int64(42) group!)
	// plus missing k (must merge into NULL group!).
	b2 := shred.NewBatch(shred.Options{})
	b2.Col("k", vec.KindFloat).AppendFloat(0, 42.0)
	b2.Col("v", vec.KindInt).AppendInt(0, 100)
	b2.Col("v", vec.KindInt).AppendInt(1, 200)
	b2.Col("k", vec.KindFloat).AppendFloat(2, 42.5)
	b2.Col("v", vec.KindInt).AppendInt(2, 300)
	b2.AppendRows([]int64{400, 500, 600}, 0)
	p2 := buildPartFromBatch(t, b2)

	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{
		colstore.NewHandle(p1, nil),
		colstore.NewHandle(p2, nil),
	}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	sres, err := sql.Compile(`SELECT k, COUNT(*) AS c, SUM(v) AS s FROM events GROUP BY k LIMIT 2`)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := irplan.Plan(sres.Plan, irplan.Options{Now: time.Unix(1_700_000_000, 0)})
	if err != nil {
		t.Fatal(err)
	}

	gotSeeded, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 2})
	if err != nil {
		t.Fatalf("seeded run: %v", err)
	}
	fres, err := sql.Compile(`SELECT k, COUNT(*) AS c, SUM(v) AS s FROM events GROUP BY k`)
	if err != nil {
		t.Fatal(err)
	}
	fullPlan, err := irplan.Plan(fres.Plan, irplan.Options{Now: time.Unix(1_700_000_000, 0)})
	if err != nil {
		t.Fatal(err)
	}
	gotFull, err := exec.RunNoSeededLimit(ctx, snap, fullPlan, exec.Options{Workers: 1})
	if err != nil {
		t.Fatalf("full run: %v", err)
	}
	fullMap := make(map[string]string, gotFull.Rows)
	for r := 0; r < gotFull.Rows; r++ {
		kv := gotFull.Value(r, 0)
		keyStr := fmt.Sprintf("%d:%d:%v:%s", kv.Kind, kv.Int, kv.Float, kv.Bytes)
		fullMap[keyStr] = fmt.Sprintf("c=%d s=%d", gotFull.Value(r, 1).Int, gotFull.Value(r, 2).Int)
	}
	if gotSeeded.Rows != 2 {
		t.Fatalf("seeded rows = %d, want 2", gotSeeded.Rows)
	}
	for r := 0; r < gotSeeded.Rows; r++ {
		kv := gotSeeded.Value(r, 0)
		keyStr := fmt.Sprintf("%d:%d:%v:%s", kv.Kind, kv.Int, kv.Float, kv.Bytes)
		gotVal := fmt.Sprintf("c=%d s=%d", gotSeeded.Value(r, 1).Int, gotSeeded.Value(r, 2).Int)
		if wantVal, ok := fullMap[keyStr]; !ok || wantVal != gotVal {
			t.Fatalf("seeded group %s = %s, full aggregate has %s (all=%v)", keyStr, gotVal, wantVal, fullMap)
		}
	}
}

func TestOneIntTailSpillExactness(t *testing.T) {
	t.Parallel()

	// 10,000 distinct non-null int64 keys (> SerialGroups=4096, < TableGroups=16384)
	// with initial repeats so tryOneIntBlock stays in oneIntTable until finishOneIntAggregate.
	const distinctKeys = 10_000
	const totalRows = 10_512
	b := shred.NewBatch(shred.Options{})
	times := make([]int64, totalRows)
	for r := range totalRows {
		times[r] = int64(1_700_000_000_000_000_000) + int64(r)*1000
		var k int64
		if r < 512 {
			k = int64(r % 64)
		} else {
			k = int64(r - 512)
		}
		b.Col("k", vec.KindInt).AppendInt(r, k)
		b.Col("v", vec.KindInt).AppendInt(r, k+1)
	}
	b.AppendRows(times, 0)
	p := buildPartFromBatch(t, b)

	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	plan := &exec.Aggregate{
		Input: &exec.Scan{},
		Keys:  []exec.Named{{Name: "k", Expr: exec.Col("k", vec.KindInt)}},
		Aggs: []exec.Agg{
			{Name: "c", Func: exec.Count},
			{Name: "s", Func: exec.Sum, Arg: exec.Col("v", vec.KindInt)},
		},
	}

	want, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1})
	if err != nil {
		t.Fatalf("baseline: %v", err)
	}
	if want.Rows != distinctKeys {
		t.Fatalf("baseline rows = %d, want %d", want.Rows, distinctKeys)
	}

	// Sweep soft limits around ~700 KiB..1.5 MiB where oneIntTable fits during
	// scan and tail spillOneInt crosses SoftLimit inside finishOneIntAggregate.
	for _, peers := range []int32{4, 5, 6, 7, 8, 10} {
		store := spill.NewLocalStore(spill.DefaultConfig(t.TempDir()))
		root := mem.NewRootPool(16 << 20)
		root.DisableCachePool()
		root.Query.SetLimit(8 << 20)
		root.Query.AddActiveSpillable(peers)

		ctx, cancel := context.WithCancel(context.Background())
		budget := mem.NewBudgetWithPool(8<<20, root.Query, cancel)
		ctx = mem.WithBudget(ctx, budget)
		ctx = spill.WithStore(ctx, store)

		got, err := exec.Run(ctx, snap, plan, exec.Options{
			Workers: 1,
			Budget:  budget,
			Spill:   store,
		})
		budget.Close()
		cancel()
		root.Query.AddActiveSpillable(-peers)
		_ = store.Close()

		if err != nil {
			t.Fatalf("peers=%d: %v", peers, err)
		}
		if got.Rows != distinctKeys {
			t.Fatalf("peers=%d: got %d rows, want %d", peers, got.Rows, distinctKeys)
		}
		assertSpillResultsEqual(t, fmt.Sprintf("peers=%d", peers), want, got, false)
	}
}

func TestGroupWordsWithinNotAndNestedAtLeastExactness(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Build a persistent word-indexed part via colstore.Store so HasGroupWordIndex() is true.
	st, err := colstore.OpenStore(filepath.Join(t.TempDir(), "store"), colstore.StoreOptions{
		BlockRows:     1024,
		BufferBytes:   64 << 10,
		MergeFanIn:    8,
		FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	var ts int64 = 1_700_000_000_000_000_000
	err = st.Load(ctx, 0, 0, func(l *colstore.Loader) error {
		for blk := range 4 {
			b := l.Batch()
			const rows = 1024
			nbytes := 0
			for r := range rows {
				h1 := uint64(blk*rows+r)*0x9e3779b97f4a7c15 + 1
				h2 := h1*0xbf58476d1ce4e5b9 + 7
				var doc string
				switch {
				case r < 400:
					doc = fmt.Sprintf(`{"ts":%d,"other":%d,"msg":"hello w1 w2 w3 w5 upstream worker latency %016x %016x"}`, ts, r, h1, h2)
				case r < 580:
					doc = fmt.Sprintf(`{"ts":%d,"other":%d,"msg":"hello world u1 u2 u3 w5 upstream worker latency %016x %016x"}`, ts, r, h1, h2)
				case r < 600:
					doc = fmt.Sprintf(`{"ts":%d,"other":%d,"msg":"hello world u4 u5 upstream worker latency %016x %016x"}`, ts, r, h1, h2)
				default:
					if blk%2 == 0 {
						doc = fmt.Sprintf(`{"ts":%d,"other":%d,"msg":null}`, ts, r)
					} else {
						doc = fmt.Sprintf(`{"ts":%d,"other":%d}`, ts, r)
					}
				}
				if err := b.AddJSON([]byte(doc), ts); err != nil {
					return err
				}
				ts += 1000
				nbytes += len(doc) + 1
			}
			b.Bytes = nbytes
			if err := l.Put(b); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	snap, err := st.ReadSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(snap.Release)
	if !snap.Parts()[0].HasGroupWordIndex() {
		t.Fatalf("expected GroupWordIndex on persistent part")
	}

	msgCol := anyOf("msg")
	word := func(s string) *exec.Expr {
		return exec.Match(msgCol, tokenfilter.Word(s).IgnoreCase())
	}

	// Case 1: predOr sibling that holds on NULL rows + negated field match (within=true).
	withinNotFilter := exec.And(
		exec.Or(word("absent1"), exec.Not(word("absent2"))),
		exec.Eq(word("world"), exec.Bool(false)),
	)
	// Case 2: nested OpAtLeast (need >= 4) inside outer OpAtLeast (need >= 4).
	innerAtLeast := exec.AtLeast(4, word("u1"), word("u2"), word("u3"), word("u4"), word("u5"))
	outerAtLeast := exec.AtLeast(4, word("w1"), word("w2"), word("w3"), innerAtLeast, word("w5"))

	for _, tc := range []struct {
		name   string
		filter *exec.Expr
		want   int64
	}{
		{"sparse_or_with_within_not", withinNotFilter, 4 * 400},
		{"nested_at_least_need4", outerAtLeast, 4 * 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := &exec.Aggregate{
				Input: &exec.Scan{Filter: tc.filter},
				Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
			}
			gotIdx, err := exec.Run(ctx, snap, plan, exec.Options{})
			if err != nil {
				t.Fatalf("indexed run: %v", err)
			}
			gotRaw, err := exec.Run(ctx, snap, plan, exec.Options{ScanText: true})
			if err != nil {
				t.Fatalf("raw run: %v", err)
			}
			idxCnt := gotIdx.Value(0, 0).Int
			rawCnt := gotRaw.Value(0, 0).Int
			if rawCnt != tc.want || idxCnt != rawCnt {
				t.Fatalf("%s: indexed=%d raw=%d want=%d", tc.name, idxCnt, rawCnt, tc.want)
			}
		})
	}
}

func TestSeededLimitSkippedGroupFloatPromotionExactness(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	b1 := shred.NewBatch(shred.Options{})
	b1.Col("k", vec.KindInt).AppendInt(0, 1)
	b1.Col("v", vec.KindInt).AppendInt(0, 10)
	b1.AppendRows([]int64{100}, 0)
	p1 := buildPartFromBatch(t, b1)

	b2 := shred.NewBatch(shred.Options{})
	b2.Col("k", vec.KindInt).AppendInt(0, 2)
	b2.Col("v", vec.KindFloat).AppendFloat(0, 3.5)
	b2.AppendRows([]int64{200}, 0)
	p2 := buildPartFromBatch(t, b2)

	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{
		colstore.NewHandle(p1, nil),
		colstore.NewHandle(p2, nil),
	}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	sres, err := sql.Compile(`SELECT k, SUM(v) AS s, SUM(v) / 4 AS q FROM events GROUP BY k LIMIT 1`)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := irplan.Plan(sres.Plan, irplan.Options{Now: time.Unix(1_700_000_000, 0)})
	if err != nil {
		t.Fatal(err)
	}
	fres, err := sql.Compile(`SELECT k, SUM(v) AS s, SUM(v) / 4 AS q FROM events GROUP BY k`)
	if err != nil {
		t.Fatal(err)
	}
	fullPlan, err := irplan.Plan(fres.Plan, irplan.Options{Now: time.Unix(1_700_000_000, 0)})
	if err != nil {
		t.Fatal(err)
	}
	wantFull, err := exec.RunNoSeededLimit(ctx, snap, fullPlan, exec.Options{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	wantByKey := make(map[int64]string, wantFull.Rows)
	for i, rowStr := range formatRows(wantFull) {
		wantByKey[wantFull.Value(i, 0).Int] = rowStr
	}

	for _, workers := range []int{1, 2} {
		got, err := exec.Run(ctx, snap, plan, exec.Options{Workers: workers})
		if err != nil {
			t.Fatal(err)
		}
		if got.Rows != 1 {
			t.Fatalf("workers=%d: rows=%d, want 1", workers, got.Rows)
		}
		// Each group preserves its own numeric kind regardless of which group won LIMIT 1:
		// group k=1 saw only integers (KindInt), while group k=2 saw a float (KindFloat).
		wantKind := vec.KindInt
		if got.Value(0, 0).Int == 2 {
			wantKind = vec.KindFloat
		}
		if got.Value(0, 1).Kind != wantKind || got.Value(0, 2).Kind != wantKind {
			t.Fatalf("workers=%d: key=%d expected %s outputs, got s=%+v q=%+v",
				workers, got.Value(0, 0).Int, wantKind, got.Value(0, 1), got.Value(0, 2))
		}
		gotStr := formatRows(got)[0]
		if wantStr := wantByKey[got.Value(0, 0).Int]; gotStr != wantStr {
			t.Fatalf("workers=%d mismatch:\ngot:  %s\nwant: %s", workers, gotStr, wantStr)
		}
	}
}

func TestTopBoundHighBytesEmptyNullsAndMixedLexical(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	var handles []*colstore.Handle
	vals := [][]any{
		{"", "42", "9", "\xff", "\xff\x00", "\xff\xff", "alpha", nil},
		{int64(9), "2", "10", "abc", "\x00", "\xffa", "", float64(9.5)},
	}
	var ts int64 = 1000
	for _, blkVals := range vals {
		b := shred.NewBatch(shred.Options{})
		times := make([]int64, len(blkVals))
		for i, v := range blkVals {
			times[i] = ts
			ts += 10
			b.Col("id", vec.KindInt).AppendInt(i, int64(ts))
			switch x := v.(type) {
			case nil:
				b.Col("s", vec.KindNull).AppendNull(i)
			case string:
				b.Col("s", vec.KindString).AppendBytes(i, []byte(x))
			case int64:
				b.Col("s", vec.KindInt).AppendInt(i, x)
			case float64:
				b.Col("s", vec.KindFloat).AppendFloat(i, x)
			}
		}
		b.AppendRows(times, 0)
		handles = append(handles, colstore.NewHandle(buildPartFromBatch(t, b), nil))
	}

	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	if err := tbl.Apply(handles, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	for _, lexical := range []bool{false, true} {
		for _, desc := range []bool{false, true} {
			for _, nullsFirst := range []bool{false, true} {
				for _, flt := range []*exec.Expr{nil, exec.Ne(anyOf("s"), exec.Str(""))} {
					order := []exec.Order{
						{Column: "s", Desc: desc, NullsFirst: nullsFirst, Lexical: lexical},
						{Column: "id", Desc: false, NullsFirst: false, Lexical: true},
					}
					topPlan := &exec.Sort{
						Input: &exec.Project{
							Input: &exec.Scan{Filter: flt},
							Exprs: []exec.Named{{Name: "s", Expr: anyOf("s")}, {Name: "id", Expr: anyOf("id")}},
						},
						By:    order,
						Limit: 4,
					}
					fullPlan := &exec.Sort{
						Input: &exec.Project{
							Input: &exec.Scan{Filter: flt},
							Exprs: []exec.Named{{Name: "s", Expr: anyOf("s")}, {Name: "id", Expr: anyOf("id")}},
						},
						By: order,
					}
					gotTop, err := exec.Run(ctx, snap, topPlan, exec.Options{Workers: 2})
					if err != nil {
						t.Fatal(err)
					}
					gotFull, err := exec.Run(ctx, snap, fullPlan, exec.Options{Workers: 1, ScanText: true})
					if err != nil {
						t.Fatal(err)
					}
					wantRows := formatRows(gotFull)
					if len(wantRows) > 4 {
						wantRows = wantRows[:4]
					}
					if !slices.Equal(formatRows(gotTop), wantRows) {
						t.Fatalf("lex=%v desc=%v nf=%v flt=%v:\ngot:  %v\nwant: %v",
							lexical, desc, nullsFirst, flt != nil, formatRows(gotTop), wantRows)
					}
				}
			}
		}
	}
}

func TestFuzzyNonTokenPrefixExactness(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	st, err := colstore.OpenStore(filepath.Join(t.TempDir(), "store"), colstore.StoreOptions{
		BlockRows:     512,
		BufferBytes:   4 << 20,
		MergeFanIn:    8,
		FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	var ts int64 = 1_700_000_000_000_000_000
	err = st.Load(ctx, 0, 0, func(l *colstore.Loader) error {
		for blk := range 4 {
			b := l.Batch()
			nbytes := 0
			for r := range 512 {
				h := uint64(blk*512+r)*0x9e3779b97f4a7c15 + 3
				doc := fmt.Sprintf(`{"ts":%d,"msg":"azbc service request %016x %016x"}`, ts, h, h^0x55aa)
				if err := b.AddJSON([]byte(doc), ts); err != nil {
					return err
				}
				ts += 1000
				nbytes += len(doc) + 1
			}
			b.Bytes = nbytes
			if err := l.Put(b); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	snap, err := st.ReadSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(snap.Release)

	for _, pat := range []tokenfilter.Pattern{
		tokenfilter.Fuzzy("a_bc", 1, 2, true),
		tokenfilter.Fuzzy("é_b", 2, 2, true),
	} {
		plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.Match(anyOf("msg"), pat)},
			Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
		}
		gotIdx, err := exec.Run(ctx, snap, plan, exec.Options{})
		if err != nil {
			t.Fatal(err)
		}
		gotRaw, err := exec.Run(ctx, snap, plan, exec.Options{ScanText: true})
		if err != nil {
			t.Fatal(err)
		}
		if gotIdx.Value(0, 0).Int != gotRaw.Value(0, 0).Int {
			t.Fatalf("pat=%v: indexed=%d, raw=%d", pat, gotIdx.Value(0, 0).Int, gotRaw.Value(0, 0).Int)
		}
	}
}

func TestAndWordsLowerFallbackVariantWithinNotExactness(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	st, err := colstore.OpenStore(filepath.Join(t.TempDir(), "store"), colstore.StoreOptions{
		BlockRows:     1024,
		BufferBytes:   4 << 20,
		MergeFanIn:    8,
		FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	var ts int64 = 1_700_000_000_000_000_000
	err = st.Load(ctx, 0, 0, func(l *colstore.Loader) error {
		b := l.Batch()
		nbytes := 0
		for r := range 1024 {
			h := uint64(r)*0x9e3779b97f4a7c15 + 11
			var doc string
			switch {
			case r == 0:
				// KindVariant array row: matches contains(lower(msg), "hello") via
				// lowerFallback, but must be rejected by field within-negation!
				doc = fmt.Sprintf(`{"ts":%d,"host":"web %016x %016x","msg":["HELLO","world"]}`, ts, h, h+1)
			case r%2 == 0:
				doc = fmt.Sprintf(`{"ts":%d,"host":"web %016x %016x","msg":"alpha beta service template trace=%016x"}`, ts, h, h+1, h)
			default:
				doc = fmt.Sprintf(`{"ts":%d,"host":"web %016x %016x","msg":"alpha baz service template trace=%016x"}`, ts, h, h+1, h)
			}
			if err := b.AddJSON([]byte(doc), ts); err != nil {
				return err
			}
			ts += 1000
			nbytes += len(doc) + 1
		}
		b.Bytes = nbytes
		return l.Put(b)
	})
	if err != nil {
		t.Fatal(err)
	}
	snap, err := st.ReadSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(snap.Release)

	msgCol := anyOf("msg")
	hostCol := anyOf("host")
	flt := exec.And(
		exec.Match(hostCol, tokenfilter.Word("web").IgnoreCase()),
		exec.And(
			exec.Eq(exec.Match(msgCol, tokenfilter.Word("baz").IgnoreCase()), exec.Bool(false)),
			exec.Match(exec.Lower(msgCol), tokenfilter.Substring("hello")),
		),
	)
	plan := &exec.Aggregate{
		Input: &exec.Scan{Filter: flt},
		Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
	}
	gotIdx, err := exec.Run(ctx, snap, plan, exec.Options{})
	if err != nil {
		t.Fatal(err)
	}
	gotRaw, err := exec.Run(ctx, snap, plan, exec.Options{ScanText: true})
	if err != nil {
		t.Fatal(err)
	}
	if gotIdx.Value(0, 0).Int != gotRaw.Value(0, 0).Int {
		t.Fatalf("indexed=%d, raw=%d (expected 0)", gotIdx.Value(0, 0).Int, gotRaw.Value(0, 0).Int)
	}
}
