package irfunc_test

import (
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irfunc"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func sampleConst(fn string, p ir.Param) (any, exec.Value) {
	switch fn {
	case "extract":
		return "year", exec.Value{Kind: vec.KindString, Bytes: []byte("year")}
	case "sha2":
		return int64(256), exec.Value{Kind: vec.KindInt, Int: 256}
	case "tonumber":
		return int64(10), exec.Value{Kind: vec.KindInt, Int: 10}
	case "time_bucket":
		if p.Type.Kind == ir.KindInt {
			return int64(1), exec.Value{Kind: vec.KindInt, Int: 1}
		}

		return "h", exec.Value{Kind: vec.KindString, Bytes: []byte("h")}
	case "date_add", "timestampadd", "timestampdiff":
		return "day", exec.Value{Kind: vec.KindString, Bytes: []byte("day")}
	case "get_format":
		if p.Name == "type" {
			return "DATE", exec.Value{Kind: vec.KindString, Bytes: []byte("DATE")}
		}

		return "ISO", exec.Value{Kind: vec.KindString, Bytes: []byte("ISO")}
	case "week", "yearweek":
		return int64(0), exec.Value{Kind: vec.KindInt, Int: 0}
	case "num_bucket":
		return int64(10), exec.Value{Kind: vec.KindInt, Int: 10}
	case "regexp_extract":
		if p.Type.Kind == ir.KindInt {
			return int64(0), exec.Value{Kind: vec.KindInt, Int: 0}
		}

		return "(a)", exec.Value{Kind: vec.KindString, Bytes: []byte("(a)")}
	case "like":
		if p.Type.Kind == ir.KindBool {
			return true, exec.Value{Kind: vec.KindBool, Bool: true}
		}

		return "a%", exec.Value{Kind: vec.KindString, Bytes: []byte("a%")}
	}
	switch p.Type.Kind {
	case ir.KindInt:
		return int64(1), exec.Value{Kind: vec.KindInt, Int: 1}
	case ir.KindFloat:
		return float64(1), exec.Value{Kind: vec.KindFloat, Float: 1}
	case ir.KindBool:
		return true, exec.Value{Kind: vec.KindBool, Bool: true}
	default:
		return "a", exec.Value{Kind: vec.KindString, Bytes: []byte("a")}
	}
}

func sampleRuntimeVal(fn string, i int, p ir.Param) exec.Value {
	switch fn {
	case "cidrmatch":
		if i == 0 {
			return exec.Value{Kind: vec.KindString, Bytes: []byte("10.0.0.1")}
		}

		return exec.Value{Kind: vec.KindString, Bytes: []byte("10.0.0.0/8")}
	case "json_array_length":
		return exec.Value{Kind: vec.KindString, Bytes: []byte(`[1,2]`)}
	case "json_keys", "json_extract", "json_delete":
		if i == 0 {
			return exec.Value{Kind: vec.KindString, Bytes: []byte(`{"a":1}`)}
		}

		return exec.Value{Kind: vec.KindString, Bytes: []byte("$.a")}
	case "convert_tz":
		if i == 0 {
			return exec.Value{Kind: vec.KindString, Bytes: []byte("2024-01-01 00:00:00")}
		}

		return exec.Value{Kind: vec.KindString, Bytes: []byte("UTC")}
	case "datetime":
		if i == 0 {
			return exec.Value{Kind: vec.KindString, Bytes: []byte("2024-01-01 00:00:00")}
		}

		return exec.Value{Kind: vec.KindString, Bytes: []byte("+00:00")}
	case "date_format", "time_format", "strftime", "ctime":
		if i == 0 {
			return exec.Value{Kind: vec.KindString, Bytes: []byte("2024-01-01 00:00:00")}
		}

		return exec.Value{Kind: vec.KindString, Bytes: []byte("%Y")}
	case "str_to_date", "mktime":
		if i == 0 {
			return exec.Value{Kind: vec.KindString, Bytes: []byte("2024-01-01")}
		}

		return exec.Value{Kind: vec.KindString, Bytes: []byte("%Y-%m-%d")}
	case "conv":
		if i == 0 {
			return exec.Value{Kind: vec.KindString, Bytes: []byte("10")}
		}

		return exec.Value{Kind: vec.KindInt, Int: 10}
	case "period_add", "period_diff":
		return exec.Value{Kind: vec.KindInt, Int: 202401}
	case "dur2sec":
		return exec.Value{Kind: vec.KindString, Bytes: []byte("01:02:03")}
	case "mstime":
		return exec.Value{Kind: vec.KindString, Bytes: []byte("01:02.5")}
	}
	switch p.Type.Kind {
	case ir.KindInt:
		return exec.Value{Kind: vec.KindInt, Int: 2}
	case ir.KindFloat:
		return exec.Value{Kind: vec.KindFloat, Float: 2}
	case ir.KindBool:
		return exec.Value{Kind: vec.KindBool, Bool: true}
	case ir.KindTimestamp:
		return exec.Value{Kind: vec.KindInt, Int: time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC).UnixNano()}
	default:
		return exec.Value{Kind: vec.KindString, Bytes: []byte("abc")}
	}
}

func TestStrictFunctionsReturnNullOnNullArg(t *testing.T) {
	now := time.Date(2025, 1, 15, 12, 0, 0, 0, time.UTC)
	strictCount := 0

	for _, f := range ir.Funcs() {
		if f.Kind != ir.ScalarFunc {
			continue
		}
		builder, hasBuilder := irfunc.Lookup(f.Name)
		// Check 0-arg shape if allowed.
		if f.MinArgs == 0 {
			zeroCall := &ir.Call{Func: f, T: ir.Any}
			if irfunc.Strict(zeroCall) {
				t.Errorf("%s(): 0-arg call must not be strict", f.Name)
			}
		}
		maxArity := len(f.Params)
		if maxArity == 0 {
			continue
		}
		for arity := max(f.MinArgs, 1); arity <= maxArity; arity++ {
			args := make([]ir.Expr, arity)
			vals := make([]exec.Value, arity)
			for i := 0; i < arity; i++ {
				p, _ := f.ParamFor(i)
				if p.Lambda > 0 {
					args[i] = &ir.Lambda{Body: ir.BoolLit(true)}
					continue
				}
				if p.Const {
					litV, ev := sampleConst(f.Name, p)
					args[i] = &ir.Literal{V: litV, T: p.Type}
					vals[i] = ev
				} else {
					args[i] = &ir.FieldRef{Name: p.Name, T: p.Type}
					vals[i] = sampleRuntimeVal(f.Name, i, p)
				}
			}
			call := &ir.Call{Func: f, Args: args, T: ir.Any}
			isStrict := irfunc.Strict(call)

			if !hasBuilder || f.Volatile || f.Nulls != ir.NullStrict ||
				f.Name == "json_set" || f.Name == "json_append" || f.Name == "json_extend" {
				if isStrict {
					t.Errorf("%s (arity %d): unexpectedly marked strict", f.Name, arity)
				}
				continue
			}
			if !isStrict {
				t.Errorf("%s (arity %d): expected strict=true", f.Name, arity)
				continue
			}
			strictCount++

			mk, err := builder(call, irfunc.Env{Now: now})
			if err != nil {
				t.Fatalf("%s (arity %d): build failed: %v", f.Name, arity, err)
			}
			fn := mk()

			for i := 0; i < arity; i++ {
				p, _ := f.ParamFor(i)
				if p.Const {
					// Const args are non-null literals baked at build time.
					continue
				}
				for _, nullVal := range []exec.Value{{Kind: vec.KindNull}, {}} {
					probe := make([]exec.Value, arity)
					copy(probe, vals)
					probe[i] = nullVal
					got, _ := fn(probe, nil)
					if !got.IsNull() {
						t.Errorf("%s (arity %d): arg %d = %v gave non-null %+v", f.Name, arity, i, nullVal.Kind, got)
					}
				}
			}
		}
	}

	if strictCount < 80 {
		t.Fatalf("expected at least 80 strict function call shapes audited, got %d", strictCount)
	}
}

func TestStrictExclusionsAndEdgeCases(t *testing.T) {
	// JSON mutators encode SQL NULL as JSON null and must not be strict.
	for _, name := range []string{"json_set", "json_append", "json_extend"} {
		f := ir.MustFunc(name)
		call := &ir.Call{
			Func: f,
			Args: []ir.Expr{
				&ir.FieldRef{Name: "j", T: ir.String},
				ir.StringLit("$.a"),
				ir.NullLit(),
			},
			T: ir.String,
		}
		if irfunc.Strict(call) {
			t.Errorf("%s must not be marked strict", name)
		}
		b, ok := irfunc.Lookup(name)
		if !ok {
			t.Fatalf("missing builder for %s", name)
		}
		mk, err := b(call, irfunc.Env{})
		if err != nil {
			t.Fatalf("%s build: %v", name, err)
		}
		doc := `{"a":[1]}`
		if name == "json_set" {
			doc = `{"a":1}`
		}
		got, _ := mk()([]exec.Value{
			{Kind: vec.KindString, Bytes: []byte(doc)},
			{Kind: vec.KindString, Bytes: []byte("$.a")},
			{Kind: vec.KindNull},
		}, nil)
		if got.IsNull() {
			t.Errorf("%s with NULL value unexpectedly returned null", name)
		}
	}

	// Volatile functions must never be strict.
	for _, name := range []string{"rand", "sysdate"} {
		f := ir.MustFunc(name)
		call := &ir.Call{Func: f, Args: []ir.Expr{ir.IntLit(1)}, T: ir.Any}
		if irfunc.Strict(call) {
			t.Errorf("volatile %s must not be strict", name)
		}
	}

	// Optional Const parameters with a NULL literal fall back to defaults and
	// must not be strict.
	nullConstCases := []struct {
		name string
		args []ir.Expr
	}{
		{"tonumber", []ir.Expr{&ir.FieldRef{Name: "s", T: ir.String}, ir.NullLit()}},
		{"sha2", []ir.Expr{&ir.FieldRef{Name: "s", T: ir.String}, ir.NullLit()}},
		{"regexp_extract", []ir.Expr{&ir.FieldRef{Name: "s", T: ir.String}, ir.StringLit("(a)"), ir.NullLit()}},
		{"like", []ir.Expr{&ir.FieldRef{Name: "s", T: ir.String}, ir.StringLit("a%"), ir.NullLit()}},
	}
	for _, tc := range nullConstCases {
		call := &ir.Call{Func: ir.MustFunc(tc.name), Args: tc.args, T: ir.Any}
		if irfunc.Strict(call) {
			t.Errorf("%s with NULL const arg must not be strict", tc.name)
		}
	}

	// Cast and Index closures must return null on null or missing arguments.
	for _, to := range []ir.Type{ir.Int, ir.Float, ir.String, ir.Bool, ir.Timestamp, ir.Duration, ir.ArrayOf(ir.Any), ir.Object} {
		mk, err := irfunc.Cast(&ir.Cast{X: &ir.FieldRef{Name: "x", T: ir.Any}, To: to})
		if err != nil {
			t.Fatalf("Cast(%s): %v", to, err)
		}
		fn := mk()
		for _, nullVal := range []exec.Value{{Kind: vec.KindNull}, {}} {
			if got, _ := fn([]exec.Value{nullVal}, nil); !got.IsNull() {
				t.Errorf("Cast(%s) on %v = %+v, want null", to, nullVal.Kind, got)
			}
		}
	}

	idxFn := irfunc.Index(&ir.Index{X: &ir.FieldRef{Name: "x", T: ir.Any}, Key: &ir.FieldRef{Name: "k", T: ir.Any}})()
	for _, pair := range [][2]exec.Value{
		{{Kind: vec.KindNull}, {Kind: vec.KindInt, Int: 0}},
		{{}, {Kind: vec.KindInt, Int: 0}},
		{{Kind: vec.KindString, Bytes: []byte("x")}, {Kind: vec.KindNull}},
		{{Kind: vec.KindString, Bytes: []byte("x")}, {}},
	} {
		if got, _ := idxFn([]exec.Value{pair[0], pair[1]}, nil); !got.IsNull() {
			t.Errorf("Index(%v, %v) = %+v, want null", pair[0].Kind, pair[1].Kind, got)
		}
	}
}
