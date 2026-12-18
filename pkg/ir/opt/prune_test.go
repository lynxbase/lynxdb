package opt

import (
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ppl"
)

// TestColumnPruningReachesMultiInputAndWindowNodes checks that the columns a
// plan above a Join, Union, Window or FillNull reads reach the scans below it,
// instead of every scan reading every column.
func TestColumnPruningReachesMultiInputAndWindowNodes(t *testing.T) {
	scan := func() *ir.Scan {
		return &ir.Scan{Out: ir.OpenSchema(ir.Column{Name: "ServiceName", Type: ir.String})}
	}
	field := func(name string) ir.Expr { return &ir.FieldRef{Name: name, T: ir.Any} }
	cases := []struct {
		name string
		root ir.Node
		// scans returns the scans whose columns are checked, in order.
		scans func(root ir.Node) []*ir.Scan
		want  []string
	}{
		{
			name: "join left",
			root: &ir.Project{Names: []string{"tier"}, Input: &ir.Join{
				Left: scan(), Right: scan(), Kind: ir.JoinLeft, MaxMatches: 1,
				LeftKeys: []ir.Expr{field("ServiceName")}, RightKeys: []ir.Expr{field("ServiceName")},
			}},
			scans: func(root ir.Node) []*ir.Scan { return []*ir.Scan{root.(*ir.Project).Input.(*ir.Join).Left.(*ir.Scan)} },
			want:  []string{"ServiceName", "_time", "tier"},
		},
		{
			name: "union",
			root: &ir.Project{Names: []string{"tier"}, Input: &ir.Union{Sources: []ir.Node{scan(), scan()}}},
			scans: func(root ir.Node) []*ir.Scan {
				u := root.(*ir.Project).Input.(*ir.Union)
				return []*ir.Scan{u.Sources[0].(*ir.Scan), u.Sources[1].(*ir.Scan)}
			},
			want: []string{"_time", "tier"},
		},
		{
			name: "union by time",
			root: &ir.Project{Names: []string{"tier"}, Input: &ir.Union{Sources: []ir.Node{scan(), scan()}, Mode: ir.UnionByTime}},
			scans: func(root ir.Node) []*ir.Scan {
				u := root.(*ir.Project).Input.(*ir.Union)
				return []*ir.Scan{u.Sources[0].(*ir.Scan), u.Sources[1].(*ir.Scan)}
			},
			want: []string{"_time", "tier"},
		},
		{
			name: "window",
			root: &ir.Project{Names: []string{"cnt"}, Input: &ir.Window{
				Input:       scan(),
				PartitionBy: []ir.NamedExpr{{Name: "ServiceName", Expr: field("ServiceName")}},
				Funcs:       []ir.NamedAgg{{Name: "cnt", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}},
			}},
			scans: func(root ir.Node) []*ir.Scan {
				return []*ir.Scan{root.(*ir.Project).Input.(*ir.Window).Input.(*ir.Scan)}
			},
			want: []string{"ServiceName", "_time"},
		},
		{
			name: "fill null",
			root: &ir.Project{Names: []string{"x"}, Input: &ir.FillNull{
				Input:  scan(),
				Fields: []ir.Assign{{Name: "tier", Expr: &ir.Literal{V: "none", T: ir.String}}},
			}},
			scans: func(root ir.Node) []*ir.Scan {
				return []*ir.Scan{root.(*ir.Project).Input.(*ir.FillNull).Input.(*ir.Scan)}
			},
			want: []string{"_time", "tier", "x"},
		},
	}
	for _, c := range cases {
		root := columnPruning(c.root)
		for _, s := range c.scans(root) {
			if !slices.Equal(s.Columns, c.want) {
				t.Errorf("%s: scan columns = %v, want %v", c.name, s.Columns, c.want)
			}
		}
	}
}

// TestWindowLeavesCallerColumnSetUnchanged checks that pruning through a
// Window does not change the set its parent passed in.
func TestWindowLeavesCallerColumnSetUnchanged(t *testing.T) {
	w := &ir.Window{
		Input:       &ir.Scan{Out: ir.OpenSchema(ir.Column{Name: "ServiceName", Type: ir.String})},
		PartitionBy: []ir.NamedExpr{{Name: "ServiceName", Expr: &ir.FieldRef{Name: "ServiceName", T: ir.Any}}},
		Funcs:       []ir.NamedAgg{{Name: "cnt", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}},
	}
	req := colSet{"cnt": true, "tier": true}
	prune(w, req)
	if !req["cnt"] || !req["tier"] || len(req) != 2 {
		t.Errorf("caller column set = %v, want it unchanged as {cnt tier}", req)
	}
}

// TestColumnPruningKeepsJoinKeysAndQualifiedColumns compiles a join on
// qualified keys and checks that each side's scan keeps the key and the
// qualified column it needs, under the bare column name.
func TestColumnPruningKeepsJoinKeysAndQualifiedColumns(t *testing.T) {
	res, err := ppl.Compile("source = state_country | inner join left=a right=b ON a.name = b.name occupation | stats avg(salary) by span(age, 10) as age_span, b.country")
	if err != nil {
		t.Fatal(err)
	}
	root := columnPruning(res.Plan.Root)
	scans := map[string][]string{}
	ir.WalkPlan(root, func(n ir.Node) bool {
		if s, ok := n.(*ir.Scan); ok && len(s.Sources) > 0 {
			scans[s.Sources[0].Name] = s.Columns
		}
		return true
	})
	want := map[string][]string{
		"state_country": {"name", "age"},
		"occupation":    {"name", "country"},
	}
	for src, cols := range want {
		for _, c := range cols {
			if !slices.Contains(scans[src], c) {
				t.Errorf("%s scan columns = %v, want %q among them", src, scans[src], c)
			}
		}
	}
}
