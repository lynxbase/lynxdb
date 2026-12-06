package irfunc_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irfunc"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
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

func TestAllStrictFunctionsAcrossColumnLayouts(t *testing.T) {
	// Build a table with absent, sparse, const, dict, and flat columns across
	// string, int, float, bool, timestamp, and json-string types, including
	// null, missing, and present rows.
	const rows = 40
	batch := shred.NewBatch(shred.Options{})
	baseTS := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC).UnixNano()
	for i := 0; i < rows; i++ {
		var fields []string
		fields = append(fields,
			fmt.Sprintf(`"id":%d`, i),
			`"const_s":"abc"`,
			`"const_i":2`,
			`"const_f":2.5`,
			`"const_b":true`,
			fmt.Sprintf(`"const_ts":%d`, baseTS),
			fmt.Sprintf(`"dict_s":"d_%d"`, i%3),
			fmt.Sprintf(`"flat_s":"val_%02d"`, i),
			fmt.Sprintf(`"flat_i":%d`, i+1),
			fmt.Sprintf(`"flat_f":%d.25`, i+1),
			fmt.Sprintf(`"flat_b":%t`, i%2 == 0),
			fmt.Sprintf(`"flat_ts":%d`, baseTS+int64(i)*int64(time.Second)),
		)
		// Add nulls on some rows for dict/flat.
		switch {
		case i%5 == 0:
			fields = append(fields,
				fmt.Sprintf(`"sparse_s":"sp_%d"`, i),
				fmt.Sprintf(`"sparse_i":%d`, i+2),
				fmt.Sprintf(`"sparse_f":%d.5`, i+2),
				fmt.Sprintf(`"sparse_b":%t`, i%2 == 0),
				fmt.Sprintf(`"sparse_ts":%d`, baseTS+int64(i)*int64(time.Minute)),
			)
		case i%5 == 1:
			fields = append(fields,
				`"sparse_s":null`,
				`"sparse_i":null`,
				`"sparse_f":null`,
				`"sparse_b":null`,
				`"sparse_ts":null`,
			)
		}
		if err := batch.AddJSON([]byte("{"+strings.Join(fields, ",")+"}"), 0); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	pw := part.NewWriter(&buf, part.Options{})
	if err := pw.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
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
	defer tbl.Close()
	snap := tbl.Snapshot()
	defer snap.Release()

	now := time.Date(2025, 1, 15, 12, 0, 0, 0, time.UTC)
	layouts := []string{"absent", "sparse", "const", "dict", "flat"}
	colFor := func(layout string, pt ir.Type) string {
		if layout == "absent" {
			return "no_such_col"
		}
		switch pt.Kind {
		case ir.KindInt:
			if layout == "dict" {
				return "dict_s"
			}

			return layout + "_i"
		case ir.KindFloat:
			if layout == "dict" {
				return "dict_s"
			}

			return layout + "_f"
		case ir.KindBool:
			if layout == "dict" {
				return "dict_s"
			}

			return layout + "_b"
		case ir.KindTimestamp:
			if layout == "dict" {
				return "dict_s"
			}

			return layout + "_ts"
		default:
			return layout + "_s"
		}
	}
	valEq := func(a, b exec.Value) bool {
		if a.Kind != b.Kind {
			return false
		}
		switch a.Kind {
		case exec.KindAny, vec.KindNull:
			return true
		case vec.KindBool:
			return a.Bool == b.Bool
		case vec.KindInt:
			return a.Int == b.Int
		case vec.KindFloat:
			return a.Float == b.Float || (math.IsNaN(a.Float) && math.IsNaN(b.Float))
		default:
			return bytes.Equal(a.Bytes, b.Bytes)
		}
	}

	tested := 0
	for _, f := range ir.Funcs() {
		if f.Kind != ir.ScalarFunc || len(f.Params) == 0 {
			continue
		}
		builder, ok := irfunc.Lookup(f.Name)
		if !ok {
			continue
		}
		arity := max(f.MinArgs, 1)
		irArgs := make([]ir.Expr, arity)
		for i := 0; i < arity; i++ {
			p, _ := f.ParamFor(i)
			if p.Lambda > 0 {
				irArgs[i] = &ir.Lambda{Body: ir.BoolLit(true)}
			} else if p.Const {
				litV, _ := sampleConst(f.Name, p)
				irArgs[i] = &ir.Literal{V: litV, T: p.Type}
			} else {
				irArgs[i] = &ir.FieldRef{Name: p.Name, T: p.Type}
			}
		}
		call := &ir.Call{Func: f, Args: irArgs, T: ir.Any}
		if !irfunc.Strict(call) {
			continue
		}
		mk, err := builder(call, irfunc.Env{Now: now})
		if err != nil {
			t.Fatalf("%s build: %v", f.Name, err)
		}
		tested++

		for _, layout := range layouts {
			execArgs := make([]*exec.Expr, arity)
			for i := 0; i < arity; i++ {
				p, _ := f.ParamFor(i)
				if p.Const {
					_, ev := sampleConst(f.Name, p)
					execArgs[i] = &exec.Expr{Op: exec.OpLiteral, Value: ev}
				} else if i == 0 {
					execArgs[i] = exec.Col(colFor(layout, p.Type), exec.KindAny)
				} else {
					execArgs[i] = &exec.Expr{Op: exec.OpLiteral, Value: sampleRuntimeVal(f.Name, i, p)}
				}
			}
			strictExpr := exec.Call(mk, execArgs...)
			strictExpr.Strict = true
			eagerExpr := exec.Call(mk, execArgs...)
			eagerExpr.Strict = false

			runPlan := func(e *exec.Expr) *exec.Result {
				res, err := exec.Run(context.Background(), snap, &exec.Project{
					Input: &exec.Scan{},
					Exprs: []exec.Named{
						{Name: "v", Expr: e},
						{Name: "is_null", Expr: exec.IsNull(e)},
						{Name: "is_miss", Expr: exec.IsMissing(e)},
					},
				}, exec.Options{Workers: 1})
				if err != nil {
					t.Fatalf("%s (%s): %v", f.Name, layout, err)
				}

				return res
			}
			got, want := runPlan(strictExpr), runPlan(eagerExpr)
			if got.Rows != want.Rows {
				t.Fatalf("%s (%s): rows %d != %d", f.Name, layout, got.Rows, want.Rows)
			}
			for r := 0; r < got.Rows; r++ {
				gr, wr := got.Row(r, nil), want.Row(r, nil)
				for c := range gr {
					if !valEq(gr[c], wr[c]) {
						t.Fatalf("%s (%s) row %d col %d: strict=%+v eager=%+v", f.Name, layout, r, c, gr[c], wr[c])
					}
				}
			}
		}
	}
	if tested < 80 {
		t.Fatalf("expected >= 80 strict functions tested across layouts, got %d", tested)
	}
}

func TestLikeCaseSensitivityDefault(t *testing.T) {
	b, ok := irfunc.Lookup("like")
	if !ok {
		t.Fatal("missing like builder")
	}
	f := ir.MustFunc("like")
	field := &ir.FieldRef{Name: "s", T: ir.String}
	pat := ir.StringLit("%google%")

	for _, tc := range []struct {
		name  string
		args  []ir.Expr
		input string
		want  bool
	}{
		{"default matches exact case", []ir.Expr{field, pat}, "https://google.com", true},
		{"default rejects different case", []ir.Expr{field, pat}, "https://Google.com", false},
		{"explicit true rejects different case", []ir.Expr{field, pat, ir.BoolLit(true)}, "https://Google.com", false},
		{"explicit false matches different case", []ir.Expr{field, pat, ir.BoolLit(false)}, "https://Google.com", true},
		{"null third arg uses case-sensitive default", []ir.Expr{field, pat, ir.NullLit()}, "https://Google.com", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mk, err := b(&ir.Call{Func: f, Args: tc.args, T: ir.Bool}, irfunc.Env{})
			if err != nil {
				t.Fatalf("build: %v", err)
			}
			fn := mk()
			vals := []exec.Value{{Kind: vec.KindString, Bytes: []byte(tc.input)}, {Kind: vec.KindString, Bytes: []byte("%google%")}}
			if len(tc.args) == 3 {
				vals = append(vals, exec.Value{Kind: vec.KindNull})
			}
			got, _ := fn(vals, nil)
			if got.Kind != vec.KindBool || got.Bool != tc.want {
				t.Fatalf("got %+v, want bool %v", got, tc.want)
			}
		})
	}
}
