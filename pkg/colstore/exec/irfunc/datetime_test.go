package irfunc

import (
	"math"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func callIRFunc(t *testing.T, name string, args []ir.Expr, vals []exec.Value) exec.Value {
	t.Helper()
	f := ir.MustFunc(name)
	types := make([]ir.Type, len(args))
	for i, a := range args {
		types[i] = a.Type()
	}
	rt, err := f.Check(types)
	if err != nil {
		t.Fatalf("%s.Check: %v", name, err)
	}
	builder, ok := Lookup(name)
	if !ok {
		t.Fatalf("missing %s", name)
	}
	mk, err := builder(&ir.Call{Func: f, Args: args, T: rt}, Env{})
	if err != nil {
		t.Fatalf("builder(%s): %v", name, err)
	}
	out, _ := mk()(vals, nil)
	return out
}

func TestDatetimeFixesS03toS06(t *testing.T) {
	t.Parallel()

	// S03: TIMESTAMPDIFF over >292 years must not saturate.
	t1700 := time.Date(1700, 1, 1, 0, 0, 0, 0, time.UTC)
	t2100 := time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
	if got, ok := diffUnits(t1700, t2100, "day"); !ok || got != 146097 {
		t.Fatalf("diffUnits(1700, 2100, day) = (%d, %v), want (146097, true)", got, ok)
	}
	if got, ok := diffUnits(t2100, t1700, "day"); !ok || got != -146097 {
		t.Fatalf("diffUnits(2100, 1700, day) = (%d, %v), want (-146097, true)", got, ok)
	}
	if got, ok := diffUnits(t1700, t2100, "second"); !ok || got != 146097*86400 {
		t.Fatalf("diffUnits(1700, 2100, second) = (%d, %v), want (%d, true)", got, ok, 146097*86400)
	}

	// S04: FROM_UNIXTIME out of nanosecond range returns null instead of wrapping.
	v := callIRFunc(t, "from_unixtime",
		[]ir.Expr{ir.IntLit(9223372037)},
		[]exec.Value{{Kind: vec.KindInt, Int: 9223372037}},
	)
	if v.Kind != vec.KindNull {
		t.Fatalf("from_unixtime(9223372037) = %+v, want null", v)
	}
	vFmt := callIRFunc(t, "from_unixtime",
		[]ir.Expr{ir.IntLit(9223372037), ir.StringLit("%Y-%m-%d %H:%i:%s")},
		[]exec.Value{{Kind: vec.KindInt, Int: 9223372037}, {Kind: vec.KindString, Bytes: []byte("%Y-%m-%d %H:%i:%s")}},
	)
	if vFmt.Kind != vec.KindString || string(vFmt.Bytes) != "2262-04-11 23:47:17" {
		t.Fatalf("from_unixtime formatted = %+v, want 2262-04-11 23:47:17", vFmt)
	}
	vOk := callIRFunc(t, "from_unixtime",
		[]ir.Expr{ir.IntLit(9223372036)},
		[]exec.Value{{Kind: vec.KindInt, Int: 9223372036}},
	)
	if vOk.Kind != vec.KindInt || vOk.Int != 9223372036*1_000_000_000 {
		t.Fatalf("from_unixtime(9223372036) = %+v, want 9223372036e9", vOk)
	}
	vNaN := callIRFunc(t, "from_unixtime",
		[]ir.Expr{ir.FloatLit(math.NaN())},
		[]exec.Value{{Kind: vec.KindFloat, Float: math.NaN()}},
	)
	if vNaN.Kind != vec.KindNull {
		t.Fatalf("from_unixtime(NaN) = %+v, want null", vNaN)
	}

	// S05: TIMEDIFF preserves dates on string datetime inputs.
	td := callIRFunc(t, "timediff",
		[]ir.Expr{ir.StringLit("1970-01-01 00:00:00"), ir.StringLit("1969-12-31 23:59:59")},
		[]exec.Value{
			{Kind: vec.KindString, Bytes: []byte("1970-01-01 00:00:00")},
			{Kind: vec.KindString, Bytes: []byte("1969-12-31 23:59:59")},
		},
	)
	if td.Kind != vec.KindInt || td.Int != int64(time.Second) {
		t.Fatalf("timediff datetime strings = %+v, want 1s", td)
	}
	tdClock := callIRFunc(t, "timediff",
		[]ir.Expr{ir.StringLit("10:00:00"), ir.StringLit("08:30:00")},
		[]exec.Value{
			{Kind: vec.KindString, Bytes: []byte("10:00:00")},
			{Kind: vec.KindString, Bytes: []byte("08:30:00")},
		},
	)
	if tdClock.Kind != vec.KindInt || tdClock.Int != int64(90*time.Minute) {
		t.Fatalf("timediff clock strings = %+v, want 1h30m", tdClock)
	}

	// S06: TO_SECONDS('2008-10-07') == 63390556800.
	ts := callIRFunc(t, "to_seconds",
		[]ir.Expr{ir.StringLit("2008-10-07")},
		[]exec.Value{{Kind: vec.KindString, Bytes: []byte("2008-10-07")}},
	)
	if ts.Kind != vec.KindInt || ts.Int != 63390556800 {
		t.Fatalf("to_seconds('2008-10-07') = %+v, want 63390556800", ts)
	}

	// S05 symmetry: mixed clock string + datetime string returns null in both orders.
	tdMix1 := callIRFunc(t, "timediff",
		[]ir.Expr{ir.StringLit("2024-01-01 10:00:00"), ir.StringLit("08:00:00")},
		[]exec.Value{
			{Kind: vec.KindString, Bytes: []byte("2024-01-01 10:00:00")},
			{Kind: vec.KindString, Bytes: []byte("08:00:00")},
		},
	)
	tdMix2 := callIRFunc(t, "timediff",
		[]ir.Expr{ir.StringLit("08:00:00"), ir.StringLit("2024-01-01 10:00:00")},
		[]exec.Value{
			{Kind: vec.KindString, Bytes: []byte("08:00:00")},
			{Kind: vec.KindString, Bytes: []byte("2024-01-01 10:00:00")},
		},
	)
	if tdMix1.Kind != vec.KindNull || tdMix2.Kind != vec.KindNull {
		t.Fatalf("mixed timediff = (%+v, %+v), want (null, null)", tdMix1, tdMix2)
	}

	// S04: huge epoch seconds near MaxInt64 must not overflow time.Time internal epoch.
	vHugeFmt := callIRFunc(t, "from_unixtime",
		[]ir.Expr{ir.FloatLit(9223372036854774784.0), ir.StringLit("%Y-%m-%d")},
		[]exec.Value{{Kind: vec.KindFloat, Float: 9223372036854774784.0}, {Kind: vec.KindString, Bytes: []byte("%Y-%m-%d")}},
	)
	if vHugeFmt.Kind != vec.KindNull {
		t.Fatalf("from_unixtime(huge, fmt) = %+v, want null", vHugeFmt)
	}
}
