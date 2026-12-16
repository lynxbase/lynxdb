package exec_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestOpLengthQueriesMatchReference(t *testing.T) {
	t.Parallel()
	baseDocs := [][]byte{
		[]byte(`{"ts":1,"host":"web-01","msg":"hello world","tag":"ok","n":10,"y":99,"z":1,"u":2,"v":3}`),
		[]byte(`{"ts":2,"host":"web-01","msg":"héllo 🚀","tag":"ok","n":-5,"y":1000,"z":0,"u":4,"v":5}`),
		[]byte(`{"ts":3,"host":"web-02","msg":"日本語テスト","tag":"ok","n":0,"y":-1,"z":2,"u":6,"v":7}`),
		[]byte(`{"ts":4,"host":"web-02","msg":"","tag":"ok","n":123456,"y":7,"z":-1,"u":8,"v":9}`),
		[]byte(`{"ts":5,"host":"web-03","msg":null,"tag":"ok","n":42,"y":10,"z":3,"u":10,"v":11}`),
		[]byte(`{"ts":6,"host":"web-03","tag":"ok","n":7,"y":999,"z":4,"u":12,"v":13}`),
		[]byte(`{"ts":7,"host":"db-01","msg":12345,"tag":"ok","n":8,"y":55,"z":5,"u":14,"v":15}`),
		[]byte(`{"ts":8,"host":"db-01","msg":2.0,"tag":"ok","n":9,"y":0,"z":6,"u":16,"v":17}`),
		[]byte(`{"ts":9,"host":"db-01","msg":true,"tag":"ok","n":10,"y":100,"z":7,"u":18,"v":19}`),
		[]byte(`{"ts":10,"host":"db-02","msg":["a","é"],"tag":"ok","n":11,"y":10000,"z":8,"u":20,"v":21}`),
	}
	allDocs := make([][]byte, 0, len(baseDocs)*8)
	for rep := 0; rep < 8; rep++ {
		allDocs = append(allDocs, baseDocs...)
	}
	tbl := buildTable(t, allDocs, "ts", layout{name: "multi", blockRows: 25, parts: 2})
	snap := tbl.Snapshot()
	defer snap.Release()

	refRows := make([]refRow, len(allDocs))
	for i, doc := range allDocs {
		refRows[i] = flatten(t, doc, "ts")
	}

	now := time.Date(2026, 2, 15, 0, 0, 0, 0, time.UTC)
	queries := []struct {
		ppl     string
		ordered bool
	}{
		{`source=logs | stats avg(length(msg)) as a, max(length(msg)) as mx, min(length(msg)) as mn, sum(length(msg)) as sm, count(length(msg)) as cn`, false},
		{`source=logs | stats avg(length(tag)) as a, max(length(tag)) as mx, min(length(tag)) as mn, sum(length(tag)) as sm, var_samp(length(tag)) as vr`, false},
		{`source=logs | where host = 'web-01' or host = 'web-02' | stats avg(length(msg)) as a, max(length(msg)) as mx`, false},
		{`source=logs | where length(msg) > 5 | stats count() as c, avg(length(msg)) as a, max(length(msg)) as mx`, false},
		{`source=logs | where length(host) = 6 | stats count() as c by host`, false},
		{`source=logs | eval l = length(msg) | stats count() as c by l | sort l`, true},
		{`source=logs | eval l = length(tag) | stats count() as c by l`, false},
		{`source=logs | eval s = length(msg) + length(host) | stats sum(s) as total, max(s) as mx`, false},
		{`source=logs | eval ll = length(tostring(length(msg))) | stats sum(ll) as total`, false},
		{`source=logs | eval lm = length(lower(msg)) | stats avg(lm) as a, max(lm) as mx`, false},
		{`source=logs | eval c = if(length(msg) > 4, length(msg), 0) | stats sum(c) as s`, false},
		// Nested evalInt depth-isolation: evalInt(Add) evaluates OpLength(Add) and
		// OpLength(If(Add > 0, ...)) alongside arithmetic siblings.
		{`source=logs | eval r = n + length(y + 1) | stats sum(r) as s, max(r) as mx`, false},
		{`source=logs | eval r = length(if(z + 1 > 1, msg, host)) + (u + v) | stats sum(r) as s, max(r) as mx`, false},
		// Post-aggregation and having over OpLength.
		{`source=logs | stats count() as c by host | eval hl = length(host) | where length(host) >= 5 | sort host`, true},
		// Row projection and sort on OpLength.
		{`source=logs | eval l = length(msg) | sort - l, host | head 12 | fields host, l`, true},
		// Numeric dict OpFunc return-kind propagation + dict gather.
		{`source=logs | stats sum(ascii(host)) as sa, max(ascii(host)) as ma, avg(crc32(host)) as ac`, false},
	}

	for _, tc := range queries {
		t.Run(tc.ppl, func(t *testing.T) {
			plan, err := pplPlan(tc.ppl, now)
			if err != nil {
				t.Fatalf("plan: %v", err)
			}
			for _, workers := range []int{1, 4} {
				check(t, snap, refRows, plan, tc.ordered, workers)
			}
		})
	}

	// Direct exec.Node plans exercising nested evalInt(OpLength(evalInt(...))).
	directPlans := []struct {
		name string
		plan exec.Node
	}{
		{
			name: "nested_length_length",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs: []exec.Agg{{
					Name: "total",
					Func: exec.Sum,
					Arg:  exec.Length(exec.Length(exec.Col("msg", exec.KindAny))),
				}},
			},
		},
		{
			name: "int_add_with_length_of_int_add",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs: []exec.Agg{{
					Name: "total",
					Func: exec.Sum,
					Arg: exec.Add(
						exec.Col("n", vec.KindInt),
						exec.Length(exec.Add(exec.Col("y", vec.KindInt), exec.Int(1))),
					),
				}},
			},
		},
	}
	for _, tc := range directPlans {
		t.Run(tc.name, func(t *testing.T) {
			for _, workers := range []int{1, 4} {
				check(t, snap, refRows, tc.plan, false, workers)
			}
		})
	}
}

func TestOpLengthRowExprAndCharLengthLowering(t *testing.T) {
	t.Parallel()
	// char_length in IR lowers to exec.OpLength just like length.
	charLenFn := &ir.Func{Name: "char_length", Kind: ir.ScalarFunc, Nulls: ir.NullStrict}
	e, err := irplan.Expr(&ir.Call{
		Func: charLenFn,
		Args: []ir.Expr{&ir.FieldRef{Name: "msg", T: ir.String}},
		T:    ir.Int,
	}, irplan.Options{})
	if err != nil {
		t.Fatalf("irplan.Expr(char_length): %v", err)
	}
	if e.Op != exec.OpLength {
		t.Fatalf("char_length lowered to op %v, want OpLength", e.Op)
	}

	// RowExpr evaluation + CSE deduplication on OpLength.
	expr := exec.Add(exec.Length(exec.Col("msg", exec.KindAny)), exec.Length(exec.Col("msg", exec.KindAny)))
	re := exec.NewRowExpr(expr)
	row := mapRow{"msg": {Kind: vec.KindString, Bytes: []byte("héllo🚀")}}
	if got := re.Value(row); got.Kind != vec.KindInt || got.Int != 12 {
		t.Fatalf("RowExpr = %+v, want Int(12)", got)
	}
	if got := re.Value(mapRow{}); got.Kind != vec.KindNull {
		t.Fatalf("RowExpr(missing) = %+v, want KindNull", got)
	}
}

func TestOpLengthRejectsShreddedObject(t *testing.T) {
	t.Parallel()
	tbl := buildTable(t, [][]byte{[]byte(`{"ts":1,"http":{"path":"/a","status":200}}`)}, "ts", layout{name: "one", blockRows: 16, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()

	plan := &exec.Project{
		Input: &exec.Scan{},
		Exprs: []exec.Named{{Name: "l", Expr: exec.Length(exec.Col("http", exec.KindAny))}},
	}
	if _, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1}); !errors.Is(err, exec.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported for shredded object column, got %v", err)
	}
}
