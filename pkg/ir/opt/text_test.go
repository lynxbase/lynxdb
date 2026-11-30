package opt

import (
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

// textOf maps an index to its text fields; the indexes of a scan are those
// its sources name, and for a star all of them.
type textOf map[string][]string

func (m textOf) Names(sources []ir.Source) []string {
	var out []string
	for _, s := range sources {
		if s.Name != "*" {
			out = append(out, s.Name)
			continue
		}
		for name := range m {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func (m textOf) IsText(index, field string) bool { return slices.Contains(m[index], field) }

func scanOf(names ...string) *ir.Scan {
	s := &ir.Scan{Out: ir.OpenSchema(ir.Column{Name: ir.TimeColumn, Type: ir.Timestamp})}
	for _, name := range names {
		s.Sources = append(s.Sources, ir.Source{Name: name, Pattern: name == "*"})
	}
	return s
}

// choice is field = value with both of its readings.
func choice(field, value string) *ir.IfText {
	return &ir.IfText{
		Field: field,
		Then:  &ir.Search{Mode: ir.SearchWord, Field: field, Pattern: value},
		Else:  &ir.Binary{Op: ir.OpEq, L: ir.Field(field), R: ir.StringLit(value), T: ir.Bool},
	}
}

func TestSettleTextReadsAComparisonAsTheIndexesOfItsScanDo(t *testing.T) {
	indexes := textOf{"logs": {"msg"}, "audit": {"msg", "note"}, "web": nil}
	cond := ir.And(choice("msg", "payment"), choice("host", "db"))
	for _, c := range []struct {
		name    string
		sources []string
		indexes Indexes
		want    string
	}{
		{"a text field and another", []string{"logs"}, indexes,
			"Filter(SEARCH_WORD(msg, \"payment\") AND (host = \"db\"))\n└─ Scan(logs) prune=host = \"db\"\n"},
		{"no text field", []string{"web"}, indexes,
			"Filter((msg = \"payment\") AND (host = \"db\"))\n└─ Scan(web) prune=msg = \"payment\" prune=host = \"db\"\n"},
		{"indexes that agree", []string{"logs", "audit"}, indexes,
			"Filter(SEARCH_WORD(msg, \"payment\") AND (host = \"db\"))\n└─ Scan(logs, audit) prune=host = \"db\"\n"},
		{"an index that is not there", []string{"gone"}, indexes,
			"Filter((msg = \"payment\") AND (host = \"db\"))\n└─ Scan(gone) prune=msg = \"payment\" prune=host = \"db\"\n"},
		{"nothing known of the indexes", []string{"logs"}, nil,
			"Filter((msg = \"payment\") AND (host = \"db\"))\n└─ Scan(logs) prune=msg = \"payment\" prune=host = \"db\"\n"},
		{"indexes that differ", []string{"*"}, indexes,
			"Union(2 inputs)\n" +
				"├─ Filter(SEARCH_WORD(msg, \"payment\") AND (host = \"db\"))\n│  └─ Scan(audit, logs) prune=host = \"db\"\n" +
				"└─ Filter((msg = \"payment\") AND (host = \"db\"))\n   └─ Scan(web) prune=msg = \"payment\" prune=host = \"db\"\n"},
	} {
		plan := &ir.Filter{Input: scanOf(c.sources...), Cond: cond}
		got := ir.Render(&ir.Plan{Root: SettleText(plan, c.indexes)})
		if got != c.want {
			t.Errorf("%s:\n%s\nwant\n%s", c.name, got, c.want)
		}
		if err := ir.Validate(&ir.Plan{Root: SettleText(plan, c.indexes)}); err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
	}
	// Three groups: the indexes that read both fields alike stay together.
	both := &ir.Filter{Input: scanOf("*"), Cond: ir.And(choice("msg", "a"), choice("note", "b"))}
	if u, ok := SettleText(both, indexes).(*ir.Union); !ok || len(u.Sources) != 3 {
		t.Errorf("indexes that read two fields in three ways:\n%s", ir.Render(&ir.Plan{Root: SettleText(both, indexes)}))
	}
}

func TestSettleTextLeavesNoChoiceInAPlan(t *testing.T) {
	indexes := textOf{"logs": {"msg"}}
	inner := &ir.Filter{Input: scanOf("logs"), Cond: choice("msg", "payment")}
	sub := &ir.Subquery{Mode: ir.SubqueryExists, Plan: inner, T: ir.Bool}
	plan := &ir.Aggregate{
		// Rows that are not the events of an index have no text field.
		Input: &ir.Filter{
			Input: &ir.Limit{Input: &ir.Filter{Input: scanOf("logs"), Cond: ir.And(choice("msg", "refund"), sub)}, Count: 10},
			Cond:  choice("msg", "order"),
		},
		Aggs: []ir.NamedAgg{{Name: "n", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}},
	}
	settled := SettleText(plan, indexes)
	want := "Aggregate(n = count())\n" +
		"└─ Filter(msg = \"order\")\n" +
		"   └─ Limit(10)\n" +
		"      └─ Filter(SEARCH_WORD(msg, \"refund\") AND EXISTS(subquery))\n" +
		"         ├─ subquery EXISTS(subquery)\n" +
		"         │  └─ Filter(SEARCH_WORD(msg, \"payment\"))\n" +
		"         │     └─ Scan(logs)\n" +
		"         └─ Scan(logs)\n"
	if got := ir.Render(&ir.Plan{Root: settled}); got != want {
		t.Errorf("settled:\n%s\nwant\n%s", got, want)
	}
	if waitsForText(settled) {
		t.Error("a choice is left, in the plan or in its subquery")
	}
	if waitsForText(plan) != true || ir.Render(&ir.Plan{Root: inner}) != "Filter(IF_TEXT(msg, SEARCH_WORD(msg, \"payment\"), msg = \"payment\"))\n└─ Scan(logs)\n" {
		t.Error("the plan that was settled changed")
	}
	// A plan without a choice is returned as it is.
	if again := SettleText(settled, indexes); again != settled {
		t.Error("a settled plan was rebuilt")
	}
}

// The operators above a scan that splits run in the branches of the union
// where each group of indexes can run them for itself.
func TestSettleTextMovesOperatorsIntoTheBranchesOfASplitScan(t *testing.T) {
	indexes := textOf{"logs": {"msg"}, "web": nil}
	split := func() ir.Node { return &ir.Filter{Input: scanOf("*"), Cond: choice("msg", "payment")} }
	newest := []ir.SortKey{{Expr: &ir.FieldRef{Name: ir.TimeColumn, T: ir.Timestamp}, Desc: true}}
	agg := func(name string, args ...ir.Expr) *ir.AggCall {
		f := ir.MustFunc(name)
		types := make([]ir.Type, len(args))
		for i, a := range args {
			types[i] = a.Type()
		}
		rt, err := f.Check(types)
		if err != nil {
			t.Fatal(err)
		}
		return &ir.AggCall{Func: f, Args: args, T: rt}
	}
	const (
		text  = "Filter(SEARCH_WORD(msg, \"payment\"))"
		whole = "Filter(msg = \"payment\")"
		logs  = "Scan(logs)"
		web   = "Scan(web) prune=msg = \"payment\""
	)
	for _, c := range []struct {
		name string
		plan ir.Node
		want []string
	}{
		{"the first rows of an order", &ir.TopN{Input: split(), Keys: newest, Count: 10, Offset: 5}, []string{
			"TopN(10, _time DESC NULLS LAST, offset=5)",
			"└─ Union(2 inputs)",
			"   ├─ TopN(15, _time DESC NULLS LAST)",
			"   │  └─ " + text,
			"   │     └─ " + logs,
			"   └─ TopN(15, _time DESC NULLS LAST)",
			"      └─ " + whole,
			"         └─ " + web,
		}},
		{"the first rows", &ir.Limit{Input: &ir.Project{Input: split(), Names: []string{"msg"}}, Count: 3}, []string{
			"Limit(3)",
			"└─ Union(2 inputs)",
			"   ├─ Limit(3)",
			"   │  └─ Project(msg)",
			"   │     └─ " + text,
			"   │        └─ " + logs,
			"   └─ Limit(3)",
			"      └─ Project(msg)",
			"         └─ " + whole,
			"            └─ " + web,
		}},
		{"counts by a computed group", &ir.Aggregate{
			Input:  &ir.Compute{Input: split(), Assigns: []ir.Assign{{Name: "kind", Expr: ir.StringLit("x")}}},
			Groups: []ir.NamedExpr{{Name: "kind", Expr: &ir.FieldRef{Name: "kind", T: ir.String}}},
			Aggs:   []ir.NamedAgg{{Name: "n", Agg: agg("count")}, {Name: "top", Agg: agg("max", ir.Field("bytes"))}},
		}, []string{
			"Aggregate(n = sum(n), top = max(top) BY kind)",
			"└─ Union(2 inputs)",
			"   ├─ Aggregate(n = count(), top = max(bytes) BY kind)",
			"   │  └─ Compute(kind = \"x\")",
			"   │     └─ " + text,
			"   │        └─ " + logs,
			"   └─ Aggregate(n = count(), top = max(bytes) BY kind)",
			"      └─ Compute(kind = \"x\")",
			"         └─ " + whole,
			"            └─ " + web,
		}},
		// The distinct values of the indexes are not those of each.
		{"an aggregate that does not merge", &ir.Aggregate{Input: split(), Aggs: []ir.NamedAgg{{Name: "hosts", Agg: agg("distinct_count", ir.Field("host"))}}}, []string{
			"Aggregate(hosts = distinct_count(host))",
			"└─ Union(2 inputs)",
			"   ├─ " + text,
			"   │  └─ " + logs,
			"   └─ " + whole,
			"      └─ " + web,
		}},
		// A sequence of random numbers runs once over the rows of both.
		{"a value that is not the row's alone", &ir.Limit{
			Input: &ir.Compute{Input: split(), Assigns: []ir.Assign{{Name: "r", Expr: &ir.Call{Func: ir.MustFunc("rand"), Args: []ir.Expr{ir.IntLit(7)}, T: ir.Float}}}},
			Count: 3,
		}, []string{
			"Limit(3)",
			"└─ Compute(r = rand(7))",
			"   └─ Union(2 inputs)",
			"      ├─ " + text,
			"      │  └─ " + logs,
			"      └─ " + whole,
			"         └─ " + web,
		}},
		// An order of every row is made of the rows of both.
		{"an order without a bound", &ir.Limit{Input: &ir.Sort{Input: split(), Keys: newest}, Count: 3}, []string{
			"Limit(3)",
			"└─ Sort(_time DESC NULLS LAST)",
			"   └─ Union(2 inputs)",
			"      ├─ " + text,
			"      │  └─ " + logs,
			"      └─ " + whole,
			"         └─ " + web,
		}},
	} {
		settled := SettleText(c.plan, indexes)
		want := ""
		for _, line := range c.want {
			want += line + "\n"
		}
		if got := ir.Render(&ir.Plan{Root: settled}); got != want {
			t.Errorf("%s:\n%s\nwant\n%s", c.name, got, want)
		}
		if err := ir.Validate(&ir.Plan{Root: settled}); err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}
