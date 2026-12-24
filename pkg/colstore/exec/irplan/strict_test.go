package irplan

import (
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ppl"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestExprStrictFlags(t *testing.T) {
	mustExpr := func(pplText string) *exec.Expr {
		t.Helper()
		res, err := ppl.Compile(pplText)
		if err != nil {
			t.Fatalf("compile %q: %v", pplText, err)
		}
		compute, ok := res.Plan.Root.(*ir.Compute)
		if !ok || len(compute.Assigns) == 0 {
			t.Fatalf("expected Compute root for %q, got %T", pplText, res.Plan.Root)
		}
		e, err := Expr(compute.Assigns[0].Expr, Options{Now: testNow})
		if err != nil {
			t.Fatalf("irplan.Expr %q: %v", pplText, err)
		}

		return e
	}

	strictQueries := []struct {
		name string
		ppl  string
	}{
		{"ascii", `source=logs | eval v = ascii(msg)`},
		{"abs", `source=logs | eval v = abs(status)`},
		{"json_extract_dynamic", `source=logs | eval v = json_extract(msg, host)`},
		{"json_delete", `source=logs | eval v = json_delete(msg, '$.a')`},
		{"cast", `source=logs | eval v = cast(status as string)`},
		{"inlist_scalar", `source=logs | eval v = status in (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17)`},
		{"unix_timestamp_1arg", `source=logs | eval v = unix_timestamp(ts)`},
	}
	for _, tc := range strictQueries {
		t.Run("strict/"+tc.name, func(t *testing.T) {
			e := mustExpr(tc.ppl)
			if e.Op != exec.OpFunc {
				t.Fatalf("got op %v, want OpFunc", e.Op)
			}
			if !e.Strict {
				t.Fatalf("%s: expected Strict=true", tc.name)
			}
		})
	}

	// Direct ir.Index check.
	idxExpr, err := Expr(&ir.Index{X: &ir.FieldRef{Name: "a", T: ir.Any}, Key: ir.IntLit(0), T: ir.Any}, Options{Now: testNow})
	if err != nil {
		t.Fatalf("ir.Index: %v", err)
	}
	if idxExpr.Op != exec.OpFunc || !idxExpr.Strict {
		t.Fatalf("ir.Index: got op=%v strict=%v, want OpFunc strict=true", idxExpr.Op, idxExpr.Strict)
	}

	if lenExpr := mustExpr(`source=logs | eval v = length(msg)`); lenExpr.Op != exec.OpLength {
		t.Fatalf("length(msg): got op=%v, want OpLength", lenExpr.Op)
	}
	if charLenExpr := mustExpr(`source=logs | eval v = char_length(msg)`); charLenExpr.Op != exec.OpLength {
		t.Fatalf("char_length(msg): got op=%v, want OpLength", charLenExpr.Op)
	}
	if jeExpr := mustExpr(`source=logs | eval v = json_extract(msg, '$.a')`); jeExpr.Op != exec.OpJSONExtract {
		t.Fatalf("json_extract(msg, '$.a'): got op=%v, want OpJSONExtract", jeExpr.Op)
	}
	if octExpr := mustExpr(`source=logs | eval v = octet_length(msg)`); octExpr.Op != exec.OpByteLength {
		t.Fatalf("octet_length(msg): got op=%v, want OpByteLength", octExpr.Op)
	}
	if byteExpr := mustExpr(`source=logs | eval v = byte_length(msg)`); byteExpr.Op != exec.OpByteLength {
		t.Fatalf("byte_length(msg): got op=%v, want OpByteLength", byteExpr.Op)
	}
	if lowExpr := mustExpr(`source=logs | eval v = lower(msg)`); lowExpr.Op != exec.OpLower {
		t.Fatalf("lower(msg): got op=%v, want OpLower", lowExpr.Op)
	}
	if upExpr := mustExpr(`source=logs | eval v = upper(msg)`); upExpr.Op != exec.OpUpper {
		t.Fatalf("upper(msg): got op=%v, want OpUpper", upExpr.Op)
	}
	if subExpr := mustExpr(`source=logs | eval v = substr(msg, 1, 4)`); subExpr.Op != exec.OpSubstr {
		t.Fatalf("substr(msg, 1, 4): got op=%v, want OpSubstr", subExpr.Op)
	}
	if subExpr2 := mustExpr(`source=logs | eval v = substring(msg, 2)`); subExpr2.Op != exec.OpSubstr {
		t.Fatalf("substring(msg, 2): got op=%v, want OpSubstr", subExpr2.Op)
	}
	if catExpr := mustExpr(`source=logs | eval v = concat(host, ':', msg)`); catExpr.Op != exec.OpConcat {
		t.Fatalf("concat(host, ':', msg): got op=%v, want OpConcat", catExpr.Op)
	}
	for _, tc := range []struct {
		name string
		args func(ir.Type) []ir.Expr
	}{
		{"lower", func(typ ir.Type) []ir.Expr { return []ir.Expr{&ir.FieldRef{Name: "t", T: typ}} }},
		{"upper", func(typ ir.Type) []ir.Expr { return []ir.Expr{&ir.FieldRef{Name: "t", T: typ}} }},
		{"concat", func(typ ir.Type) []ir.Expr { return []ir.Expr{&ir.FieldRef{Name: "t", T: typ}, ir.StringLit("x")} }},
		{"substring", func(typ ir.Type) []ir.Expr {
			return []ir.Expr{&ir.FieldRef{Name: "t", T: typ}, ir.IntLit(1), ir.IntLit(4)}
		}},
		{"substring", func(typ ir.Type) []ir.Expr {
			return []ir.Expr{&ir.FieldRef{Name: "s", T: ir.String}, &ir.FieldRef{Name: "t", T: typ}}
		}},
	} {
		for _, typ := range []ir.Type{ir.Timestamp, ir.Duration} {
			e, err := Expr(&ir.Call{
				Func: ir.MustFunc(tc.name),
				Args: tc.args(typ),
				T:    ir.String,
			}, Options{Now: testNow})
			if err != nil {
				t.Fatalf("%s(%s): %v", tc.name, typ, err)
			}
			if e.Op != exec.OpFunc || !e.Strict || e.Kind != vec.KindString {
				t.Fatalf("%s(%s): got op=%v strict=%v kind=%v, want OpFunc strict=true KindString", tc.name, typ, e.Op, e.Strict, e.Kind)
			}
		}
	}
	for _, fnName := range []string{"length", "octet_length"} {
		for _, typ := range []ir.Type{ir.Timestamp, ir.Duration} {
			e, err := Expr(&ir.Call{
				Func: ir.MustFunc(fnName),
				Args: []ir.Expr{&ir.FieldRef{Name: "t", T: typ}},
				T:    ir.Int,
			}, Options{Now: testNow})
			if err != nil {
				t.Fatalf("%s(%s): %v", fnName, typ, err)
			}
			if e.Op != exec.OpFunc || !e.Strict || e.Kind != vec.KindInt {
				t.Fatalf("%s(%s): got op=%v strict=%v kind=%v, want OpFunc strict=true KindInt", fnName, typ, e.Op, e.Strict, e.Kind)
			}
		}
	}

	nonStrictQueries := []struct {
		name string
		ppl  string
	}{
		{"json_set", `source=logs | eval v = json_set(msg, '$.a', missing_field)`},
		{"json_append", `source=logs | eval v = json_append(msg, '$.a', missing_field)`},
		{"json_extend", `source=logs | eval v = json_extend(msg, '$.a', missing_field)`},
		{"rand", `source=logs | eval v = rand()`},
		{"sysdate", `source=logs | eval v = sysdate()`},
		{"typeof", `source=logs | eval v = typeof(msg)`},
		{"concat_ws", `source=logs | eval v = concat_ws(',', host, msg)`},
		{"greatest", `source=logs | eval v = max(status, dur)`},
		{"json_valid", `source=logs | eval v = json_valid(msg)`},
		{"json_object", `source=logs | eval v = json_object('k', msg)`},
		{"json_array", `source=logs | eval v = json_array(msg)`},
		{"pi", `source=logs | eval v = pi()`},
		{"e", `source=logs | eval v = e()`},
		{"curdate", `source=logs | eval v = curdate()`},
		{"unix_timestamp_0arg", `source=logs | eval v = unix_timestamp()`},
	}
	for _, tc := range nonStrictQueries {
		t.Run("non_strict/"+tc.name, func(t *testing.T) {
			e := mustExpr(tc.ppl)
			if e.Op == exec.OpFunc && e.Strict {
				t.Fatalf("%s: expected Strict=false", tc.name)
			}
		})
	}
}

func TestStrictEvalNullSemanticsAndJsonMutators(t *testing.T) {
	snap := testSnapshot(t)
	cases := []struct {
		name string
		ppl  string
		want string
	}{
		{
			"isnull_on_strict_absent",
			`source=logs | eval l = length(nope) | where isnull(l) | stats count()`,
			"5",
		},
		{
			"ispresent_on_strict_absent",
			`source=logs | eval l = length(nope) | where ispresent(l) | stats count()`,
			"0",
		},
		{
			"json_set_with_missing_value",
			`source=logs | eval j = json_set('{"a":1}', '$.a', nope) | stats count() by j`,
			`5 {"a":null}`,
		},
		{
			"json_append_with_missing_value",
			`source=logs | eval j = json_append('{"a":[1]}', '$.a', nope) | stats count() by j`,
			`5 {"a":[1,null]}`,
		},
		{
			"json_extend_with_missing_value",
			`source=logs | eval j = json_extend('{"a":[1]}', '$.a', nope) | stats count() by j`,
			`5 {"a":[1,null]}`,
		},
		{
			"if_null_cond_falls_through_in_ppl_case",
			`source=logs | eval v = if(nope = 'x', 'a', 'b') | stats count() by v`,
			"5 b",
		},
		{
			"if_missing_else_is_null_not_missing",
			`source=logs | eval v = if(nope = 'x', 'a', nope) | where isnull(v) and not ispresent(v) | stats count()`,
			"5",
		},
		{
			"case_no_match_is_null_not_missing",
			`source=logs | eval v = case(nope = 'x', 'a') | where isnull(v) and not ispresent(v) | stats count()`,
			"5",
		},
		{
			"coalesce_all_missing_is_null_not_missing",
			`source=logs | eval v = coalesce(nope, also_nope) | where isnull(v) and not ispresent(v) | stats count()`,
			"5",
		},
		{
			"dead_branch_runtime_div_zero_returns_ok",
			`source=logs | eval v = if(false, 1 / 0, 'ok') | stats count() by v`,
			"5 ok",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := answer(t, snap, tc.ppl); got != tc.want {
				t.Fatalf("%s: got %q, want %q", tc.ppl, got, tc.want)
			}
		})
	}

	// Plan-time errors inside dead branches must still fail at plan time.
	t.Run("dead_branch_plan_time_error_still_fails", func(t *testing.T) {
		res, err := ppl.Compile(`source=logs | eval v = if(false, regexp_extract(msg, '['), 'ok')`)
		if err != nil {
			// Rejected already by ppl.Compile.
			return
		}
		if _, err := Plan(res.Plan, Options{Now: testNow}); err == nil {
			t.Fatalf("expected plan-time error for invalid regex in dead branch, got nil")
		}
	})
}
