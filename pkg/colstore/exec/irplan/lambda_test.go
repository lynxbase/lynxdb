package irplan

import (
	"bytes"
	"context"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildLambdaTestSnap(t *testing.T, docs []string) *colstore.Snapshot {
	t.Helper()
	batch := shred.NewBatch(shred.Options{})
	for i, d := range docs {
		if err := batch.AddJSON([]byte(d), testNow.UnixNano()+int64(i)*1_000_000); err != nil {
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
	t.Cleanup(tbl.Close)
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)
	return snap
}

func formatExecVal(v exec.Value) string {
	switch v.Kind {
	case vec.KindNull, exec.KindAny:
		return "null"
	case vec.KindBool:
		if v.Bool {
			return "true"
		}
		return "false"
	case vec.KindInt:
		b, _ := variant.AppendJSON(nil, variant.AppendInt(nil, v.Int))
		return string(b)
	case vec.KindFloat:
		b, _ := variant.AppendJSON(nil, variant.AppendFloat(nil, v.Float))
		return string(b)
	case vec.KindString:
		return string(v.Bytes)
	case vec.KindVariant:
		b, err := variant.AppendJSON(nil, v.Bytes)
		if err != nil {
			return "corrupt"
		}
		return string(b)
	default:
		return "?"
	}
}

func TestNativeLambdaHOFs(t *testing.T) {
	snap := buildLambdaTestSnap(t, []string{
		`{"id":1,"thresh":15,"nums":[10,null,20,30,5],"spans":[{"name":"a","dur":30},{"name":"b","dur":10},{"name":"c","dur":30},{"name":"d","dur":null}]}`,
		`{"id":2,"thresh":100,"nums":[],"spans":[]}`,
		`{"id":3,"thresh":10,"nums":null,"spans":"not_an_array"}`,
	})

	px := &ir.LambdaParam{Name: "x", T: ir.Any}
	gtThresh := &ir.Lambda{
		Params: []*ir.LambdaParam{px},
		Body:   &ir.Binary{Op: ir.OpGt, L: px, R: ir.Field("thresh"), T: ir.Bool},
	}

	ps := &ir.LambdaParam{Name: "s", T: ir.Any}
	durExtract := &ir.Call{
		Func: ir.MustFunc("json_extract"),
		Args: []ir.Expr{ps, ir.StringLit("$.dur")},
		T:    ir.Any,
	}
	durKey := &ir.Lambda{
		Params: []*ir.LambdaParam{ps},
		Body:   &ir.Cast{X: durExtract, To: ir.Int},
	}

	numsRef := ir.Field("nums")
	spansRef := ir.Field("spans")

	irPlan := &ir.Plan{
		Root: &ir.Project{
			Names: []string{"id", "cnt", "first_v", "first_i", "asc", "desc"},
			Input: &ir.Sort{
				Keys: []ir.SortKey{{Expr: ir.Field("id")}},
				Input: &ir.Compute{
					Input: &ir.Scan{Sources: []ir.Source{{Name: "logs"}}, Out: ir.OpenSchema()},
					Assigns: []ir.Assign{
						{Name: "cnt", Expr: &ir.Call{Func: ir.MustFunc("array_count"), Args: []ir.Expr{numsRef, gtThresh}, T: ir.Int}},
						{Name: "first_v", Expr: &ir.Call{Func: ir.MustFunc("array_first"), Args: []ir.Expr{numsRef, gtThresh}, T: ir.Any}},
						{Name: "first_i", Expr: &ir.Call{Func: ir.MustFunc("array_first_index"), Args: []ir.Expr{numsRef, gtThresh}, T: ir.Int}},
						{Name: "asc", Expr: &ir.Call{Func: ir.MustFunc("array_sort_by"), Args: []ir.Expr{spansRef, durKey}, T: ir.Any}},
						{Name: "desc", Expr: &ir.Call{Func: ir.MustFunc("array_sort_by"), Args: []ir.Expr{spansRef, durKey, ir.BoolLit(true)}, T: ir.Any}},
					},
				},
			},
		},
	}

	if err := ir.Validate(irPlan); err != nil {
		t.Fatalf("ir.Validate: %v", err)
	}
	plan, err := Plan(irPlan, Options{Now: testNow})
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1})
	if err != nil {
		t.Fatalf("exec.Run: %v", err)
	}
	if res.Rows != 3 {
		t.Fatalf("got %d rows, want 3", res.Rows)
	}

	want := [][]string{
		// Row 1: stability preserves {"name":"a","dur":30} before {"name":"c","dur":30}; NULL key {"name":"d","dur":null} is last in both ASC and DESC!
		{
			"1", "2", "20", "3",
			`[{"name":"b","dur":10},{"name":"a","dur":30},{"name":"c","dur":30},{"name":"d","dur":null}]`,
			`[{"name":"a","dur":30},{"name":"c","dur":30},{"name":"b","dur":10},{"name":"d","dur":null}]`,
		},
		// Row 2: empty arrays
		{"2", "0", "null", "0", "[]", "[]"},
		// Row 3: null / non-array inputs
		{"3", "null", "null", "null", "null", "null"},
	}

	for r := 0; r < 3; r++ {
		row := res.Row(r, nil)
		for c := range want[r] {
			if got := formatExecVal(row[c]); got != want[r][c] {
				t.Fatalf("row %d col %d: got %s, want %s", r, c, got, want[r][c])
			}
		}
	}
}
