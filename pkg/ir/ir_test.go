package ir

import (
	"strings"
	"testing"
	"time"
)

func scan() *Scan {
	return &Scan{Sources: []Source{{Name: "main"}}, Out: OpenSchema(
		Column{Name: TimeColumn, Type: Timestamp},
		Column{Name: RawColumn, Type: String},
	)}
}

func call(t *testing.T, name string, args ...Expr) *Call {
	t.Helper()
	f := MustFunc(name)
	types := make([]Type, len(args))
	for i, a := range args {
		types[i] = a.Type()
	}
	rt, err := f.Check(types)
	if err != nil {
		t.Fatalf("check %s: %v", name, err)
	}
	return &Call{Func: f, Args: args, T: rt}
}

func TestUnify(t *testing.T) {
	cases := []struct {
		a, b, want Type
	}{
		{Int, Int, Int},
		{Int, Float, Float},
		{Null, String, String},
		{String, Null, String},
		{String, Int, Any},
		{ArrayOf(Int), ArrayOf(Float), ArrayOf(Float)},
	}
	for _, c := range cases {
		if got := Unify(c.a, c.b); !got.Equal(c.want) {
			t.Errorf("Unify(%s, %s) = %s, want %s", c.a, c.b, got, c.want)
		}
	}
}

func TestAccepts(t *testing.T) {
	if !Float.Accepts(Int) {
		t.Error("float must accept int")
	}
	if Int.Accepts(Float) {
		t.Error("int must not accept float")
	}
	if String.Accepts(Int) {
		t.Error("string must not accept int")
	}
	if !String.Accepts(Any) || !String.Accepts(Null) {
		t.Error("any and null are accepted everywhere")
	}
}

func TestFuncCheck(t *testing.T) {
	if _, err := MustFunc("abs").Check([]Type{String}); err == nil {
		t.Error("abs(string) must be a type error")
	}
	if rt, err := MustFunc("abs").Check([]Type{Int}); err != nil || !rt.Equal(Int) {
		t.Errorf("abs(int) = %s, %v", rt, err)
	}
	if _, err := MustFunc("substring").Check([]Type{String}); err == nil {
		t.Error("substring with one argument must be an arity error")
	}
	if _, err := MustFunc("concat").Check([]Type{String, Int, Any}); err != nil {
		t.Errorf("variadic concat: %v", err)
	}
	if rt, _ := MustFunc("coalesce").Check([]Type{Null, Int, Float}); !rt.Equal(Float) {
		t.Errorf("coalesce result = %s", rt)
	}
}

func TestRegistryInvariants(t *testing.T) {
	for _, f := range Funcs() {
		if f.Doc == "" {
			t.Errorf("%s has no doc", f.Name)
		}
		if f.Category == "" {
			t.Errorf("%s has no category", f.Name)
		}
		if f.Kind == AggregateFunc && f.Nulls != NullSkipped {
			t.Errorf("aggregate %s must skip nulls", f.Name)
		}
		if f.Name != strings.ToLower(f.Name) {
			t.Errorf("%s is not lower case", f.Name)
		}
	}
}

func TestSchemaDerivation(t *testing.T) {
	s := scan()
	c := &Compute{Input: s, Assigns: []Assign{{Name: "x", Expr: IntLit(1)}, {Name: "y", Expr: &Binary{Op: OpAdd, L: &FieldRef{Name: "x", T: Int}, R: IntLit(2), T: Int}}}}
	agg := &Aggregate{Input: c,
		Groups: []NamedExpr{{Name: "y", Expr: &FieldRef{Name: "y", T: Int}}},
		Aggs:   []NamedAgg{{Name: "count()", Agg: &AggCall{Func: MustFunc("count"), T: Int}}},
	}
	got := agg.Schema()
	if got.Open || len(got.Columns) != 2 || got.Columns[0].Name != "y" || got.Columns[1].Name != "count()" {
		t.Fatalf("aggregate schema = %+v", got)
	}
	proj := &Project{Input: agg, Names: []string{"count()"}}
	if names := proj.Schema().Names(); len(names) != 1 || names[0] != "count()" {
		t.Fatalf("project schema = %v", names)
	}
	if err := Validate(&Plan{Root: proj}); err != nil {
		t.Fatal(err)
	}
}

func TestValidateRejectsUnknownColumnAfterAggregate(t *testing.T) {
	agg := &Aggregate{Input: scan(), Aggs: []NamedAgg{{Name: "c", Agg: &AggCall{Func: MustFunc("count"), T: Int}}}}
	f := &Filter{Input: agg, Cond: &Binary{Op: OpGt, L: Field("status"), R: IntLit(1), T: Bool}}
	err := Validate(&Plan{Root: f})
	if err == nil || !strings.Contains(err.Error(), "unknown column status") {
		t.Fatalf("err = %v", err)
	}
}

func TestValidateRejectsMisplacedAggregate(t *testing.T) {
	agg := &AggCall{Func: MustFunc("count"), T: Int}
	c := &Compute{Input: scan(), Assigns: []Assign{{Name: "x", Expr: agg}}}
	if err := Validate(&Plan{Root: c}); err == nil {
		t.Fatal("aggregate inside Compute must be rejected")
	}
	sc := &Compute{Input: scan(), Assigns: []Assign{{Name: "x", Expr: &Call{Func: MustFunc("count"), T: Int}}}}
	if err := Validate(&Plan{Root: sc}); err == nil {
		t.Fatal("aggregate function called as scalar must be rejected")
	}
}

func TestValidateLambdaScope(t *testing.T) {
	x := &LambdaParam{Name: "x", T: Any}
	arr := call(t, "array", IntLit(1), IntLit(2))
	good := call(t, "filter", arr, &Lambda{Params: []*LambdaParam{x}, Body: &Binary{Op: OpGt, L: x, R: IntLit(1), T: Bool}})
	if err := Validate(&Plan{Root: &Compute{Input: scan(), Assigns: []Assign{{Name: "a", Expr: good}}}}); err != nil {
		t.Fatal(err)
	}
	bad := &Compute{Input: scan(), Assigns: []Assign{{Name: "a", Expr: x}}}
	if err := Validate(&Plan{Root: bad}); err == nil {
		t.Fatal("free lambda parameter must be rejected")
	}
}

func TestValidateSlopBelongsToPhrases(t *testing.T) {
	cases := []struct {
		s    *Search
		want string
	}{
		{&Search{Mode: SearchPhrase, Pattern: "failed order", Slop: 2}, ""},
		{&Search{Mode: SearchPhrasePrefix, Pattern: "failed ord", Slop: 1}, ""},
		{&Search{Mode: SearchPhrase, Pattern: "failed order", Slop: -1}, "slop -1 of a phrase search"},
		{&Search{Mode: SearchWord, Pattern: "failed", Slop: 2}, "slop 2 of a word search"},
	}
	for _, c := range cases {
		err := Validate(&Plan{Root: &Filter{Input: scan(), Cond: c.s}})
		if (c.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), c.want)) {
			t.Errorf("%s: err = %v, want %q", c.s, err, c.want)
		}
	}
	if got, want := cases[1].s.String(), `SEARCH_PHRASE_PREFIX(_raw, "failed ord", slop=1)`; got != want {
		t.Errorf("String = %s, want %s", got, want)
	}
}

func TestRewriteExprIsCopyOnWrite(t *testing.T) {
	orig := &Binary{Op: OpAdd, L: IntLit(1), R: Field("a"), T: Any}
	out := RewriteExpr(orig, func(e Expr) Expr {
		if f, ok := e.(*FieldRef); ok && f.Name == "a" {
			return IntLit(2)
		}
		return e
	})
	if orig.R.(*FieldRef).Name != "a" {
		t.Fatal("original mutated")
	}
	if out.String() != "1 + 2" {
		t.Fatalf("rewritten = %s", out)
	}
	same := RewriteExpr(orig, func(e Expr) Expr { return e })
	if same != orig {
		t.Fatal("identity rewrite must return the same pointer")
	}
}

func TestRenameTarget(t *testing.T) {
	cases := []struct{ from, to, name, want string }{
		{"a", "b", "a", "b"},
		{"*_name", "name_*", "first_name", "name_first"},
		{"user.*", "u_*", "user.id", "u_id"},
	}
	for _, c := range cases {
		got, ok := RenameTarget(Rename{From: c.from, To: c.to}, c.name)
		if !ok || got != c.want {
			t.Errorf("RenameTarget(%s->%s, %s) = %q, %v", c.from, c.to, c.name, got, ok)
		}
	}
	if _, ok := RenameTarget(Rename{From: "*_name", To: "x_*"}, "age"); ok {
		t.Error("non-matching rename applied")
	}
}

func TestValidateEditsBelongToFuzzySearches(t *testing.T) {
	cases := []struct {
		s    *Search
		want string
	}{
		{&Search{Mode: SearchFuzzy, Field: "msg", Pattern: "conection", Edits: 1}, ""},
		{&Search{Mode: SearchFuzzy, Pattern: "conection", Edits: 2, PrefixLength: 3, NoSwaps: true}, ""},
		{&Search{Mode: SearchTokenRegex, Field: "msg", Pattern: "c.che"}, ""},
		{&Search{Mode: SearchFuzzy, Pattern: "conection"}, "a fuzzy search within 0 edits"},
		{&Search{Mode: SearchFuzzy, Pattern: "conection", Edits: 3}, "a fuzzy search within 3 edits"},
		{&Search{Mode: SearchFuzzy, Pattern: "conection", Edits: 1, PrefixLength: -1}, "edits of a fuzzy search"},
		{&Search{Mode: SearchWord, Pattern: "conection", Edits: 1}, "edits of a word search"},
		{&Search{Mode: SearchGlob, Pattern: "con*", PrefixLength: 2}, "edits of a glob search"},
		{&Search{Mode: SearchTokenRegex, Pattern: "c.che", NoSwaps: true}, "edits of a token_regex search"},
	}
	for _, c := range cases {
		err := Validate(&Plan{Root: &Filter{Input: scan(), Cond: c.s}})
		if (c.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), c.want)) {
			t.Errorf("%s: err = %v, want %q", c.s, err, c.want)
		}
	}
	if got, want := cases[1].s.String(), `SEARCH_FUZZY(_raw, "conection", edits=2, prefix_length=3, swaps=false)`; got != want {
		t.Errorf("String = %s, want %s", got, want)
	}
	if got, want := cases[2].s.String(), `SEARCH_TOKEN_REGEX(msg, "c.che")`; got != want {
		t.Errorf("String = %s, want %s", got, want)
	}
}

func TestMatchName(t *testing.T) {
	if !MatchName("a*", "abc") || !MatchName("*c", "abc") || !MatchName("a*c", "abc") || MatchName("a*d", "abc") {
		t.Fatal("wildcard matching is wrong")
	}
	if !MatchName("*", "x.y") {
		t.Fatal("* must match dotted names")
	}
}

func TestTimeBoundResolve(t *testing.T) {
	now := time.Date(2026, 3, 18, 15, 42, 7, 0, time.UTC)
	cases := []struct {
		b    *TimeBound
		want time.Time
	}{
		{NowBound(), now},
		{&TimeBound{Steps: []TimeStep{{N: -7, Unit: UnitDay}}}, now.AddDate(0, 0, -7)},
		{&TimeBound{Steps: []TimeStep{{N: 1, Unit: UnitDay}, {Snap: true, Unit: UnitDay}}}, time.Date(2026, 3, 19, 0, 0, 0, 0, time.UTC)},
		{&TimeBound{Steps: []TimeStep{{N: -1, Unit: UnitMonth}, {Snap: true, Unit: UnitMonth}}}, time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)},
		{&TimeBound{Steps: []TimeStep{{Snap: true, Unit: UnitWeek, Weekday: 1}}}, time.Date(2026, 3, 16, 0, 0, 0, 0, time.UTC)},
		{&TimeBound{Steps: []TimeStep{{Snap: true, Unit: UnitQuarter}}}, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)},
	}
	for _, c := range cases {
		if got := c.b.Resolve(now); !got.Equal(c.want) {
			t.Errorf("%s resolved to %s, want %s", c.b, got, c.want)
		}
	}
}

func TestRender(t *testing.T) {
	f := &Filter{Input: scan(), Cond: &Search{Mode: SearchWord, Pattern: "error"}}
	l := &Limit{Input: f, Count: 10}
	want := "Limit(10)\n└─ Filter(SEARCH_WORD(_raw, \"error\"))\n   └─ Scan(main)\n"
	if got := Render(&Plan{Root: l}); got != want {
		t.Fatalf("Render =\n%s\nwant\n%s", got, want)
	}
}

func TestUnionSchemasNullability(t *testing.T) {
	a := ClosedSchema(Column{Name: "x", Type: Int}, Column{Name: "y", Type: String})
	b := ClosedSchema(Column{Name: "x", Type: Float})
	u := UnionSchemas(a, b)
	x, _ := u.Lookup("x")
	y, _ := u.Lookup("y")
	if !x.Type.Equal(Float) || x.Nullable || !y.Nullable {
		t.Fatalf("union = %+v", u)
	}
}

func TestClosedSchemaResolveNestedObjectPrefix(t *testing.T) {
	s := ClosedSchema(
		Column{Name: "commit.record", Type: Object},
		Column{Name: "meta", Type: Any},
		Column{Name: "count", Type: Int},
	)
	for _, okName := range []string{"commit.record", "commit.record.reply", "commit.record.reply.parent.uri", "meta.a.b"} {
		if _, ok := s.Resolve(okName); !ok {
			t.Errorf("Resolve(%q) = false, want true", okName)
		}
	}
	for _, badName := range []string{"commit", "count.sub", "unknown.a"} {
		if _, ok := s.Resolve(badName); ok {
			t.Errorf("Resolve(%q) = true, want false", badName)
		}
	}
}

func TestChartSeriesValidateAndSchema(t *testing.T) {
	agg := &Aggregate{
		Input: scan(),
		Groups: []NamedExpr{
			{Name: "status", Expr: &FieldRef{Name: "status", T: Int}},
		},
		Aggs: []NamedAgg{
			{Name: "c", Agg: &AggCall{Func: MustFunc("count"), T: Int}},
		},
	}
	cs := &ChartSeries{
		Input:    agg,
		Series:   "status",
		Value:    "c",
		Limit:    10,
		UseOther: true,
		UseNull:  true,
		NullStr:  "NULL",
		OtherStr: "OTHER",
	}
	if err := Validate(&Plan{Root: cs}); err != nil {
		t.Fatalf("Validate valid ChartSeries: %v", err)
	}
	col, ok := cs.Schema().Lookup("status")
	if !ok || !col.Type.Equal(String) {
		t.Fatalf("series schema = %+v, want string", col)
	}
	if got := DeriveSchema(cs, agg.Schema()); !got.Columns[0].Type.Equal(String) {
		t.Fatalf("DeriveSchema = %+v, want string series", got)
	}

	bad := []Node{
		&ChartSeries{Input: scan(), Series: "status", Value: "c"},
		&ChartSeries{Input: agg, Series: "status", Value: "c", Limit: -1},
		&ChartSeries{Input: agg, Series: "c", Value: "c"},
		&ChartSeries{Input: agg, Series: "status", Value: "status"},
	}
	for _, n := range bad {
		if err := Validate(&Plan{Root: n}); err == nil {
			t.Errorf("Validate(%s) = nil, want error", n.Label())
		}
	}
}

func TestSQLIRPrimitivesValidateAndRender(t *testing.T) {
	tfScan := &Scan{
		TableFunc: &TableFunc{
			Name:    "parquet",
			URI:     "s3://bucket/data/*.parquet",
			Options: map[string]string{"region": "eu-north-1"},
		},
		Out: OpenSchema(Column{Name: TimeColumn, Type: Timestamp}),
	}
	if err := Validate(&Plan{Root: tfScan}); err != nil {
		t.Fatalf("Validate TableFunc scan: %v", err)
	}
	if !strings.Contains(tfScan.Label(), `parquet("s3://bucket/data/*.parquet", region="eu-north-1")`) {
		t.Fatalf("unexpected TableFunc label: %s", tfScan.Label())
	}
	if err := Validate(&Plan{Root: &Scan{TableFunc: &TableFunc{}, Out: OpenSchema()}}); err == nil {
		t.Fatal("empty TableFunc name must fail validation")
	}

	win := &Window{
		Input:       scan(),
		PartitionBy: []NamedExpr{{Name: "host", Expr: Field("host")}},
		OrderBy:     []SortKey{{Expr: &FieldRef{Name: TimeColumn, T: Timestamp}, Desc: true}},
		Funcs: []NamedAgg{
			{Name: "rn", Agg: &AggCall{Func: MustFunc("row_number"), T: Int}},
			{Name: "rk", Agg: &AggCall{Func: MustFunc("rank"), T: Int}},
			{Name: "drk", Agg: &AggCall{Func: MustFunc("dense_rank"), T: Int}},
			{Name: "nt", Agg: &AggCall{Func: MustFunc("ntile"), Args: []Expr{IntLit(4)}, T: Int}},
			{Name: "prev", Agg: &AggCall{Func: MustFunc("lag"), Args: []Expr{Field("latency"), IntLit(1), IntLit(0)}, T: Any}},
			{Name: "next", Agg: &AggCall{Func: MustFunc("lead"), Args: []Expr{Field("latency")}, T: Any}},
			{Name: "fv", Agg: &AggCall{Func: MustFunc("first_value"), Args: []Expr{Field("latency")}, T: Any}},
			{Name: "lv", Agg: &AggCall{Func: MustFunc("last_value"), Args: []Expr{Field("latency")}, T: Any}},
		},
		Frame: Frame{
			Kind:  FrameBounds,
			Unit:  FrameUnitRows,
			Start: FrameBound{Kind: BoundPreceding, Offset: 3},
			End:   FrameBound{Kind: BoundCurrentRow},
		},
	}
	if err := Validate(&Plan{Root: win}); err != nil {
		t.Fatalf("Validate SQL Window: %v", err)
	}
	if !strings.Contains(win.Label(), "ROWS BETWEEN 3 PRECEDING AND CURRENT ROW") || !strings.Contains(win.Label(), "ORDER BY _time DESC") {
		t.Fatalf("unexpected Window label: %s", win.Label())
	}
	// Verify NodeExprs and RewriteNodeExprs visit Window.OrderBy.
	rewritten := RewriteNodeExprs(win, func(e Expr) Expr {
		if fr, ok := e.(*FieldRef); ok && fr.Name == TimeColumn {
			return &FieldRef{Name: "ts", T: Timestamp}
		}
		return e
	}).(*Window)
	if rewritten.OrderBy[0].Expr.(*FieldRef).Name != "ts" {
		t.Fatalf("RewriteNodeExprs did not rewrite Window.OrderBy")
	}

	// Invalid frame bounds must fail validation.
	badWin := *win
	badWin.Frame.Start = FrameBound{Kind: BoundUnboundedFollowing}
	if err := Validate(&Plan{Root: &badWin}); err == nil {
		t.Fatal("UNBOUNDED FOLLOWING as start must fail validation")
	}
	badWin2 := *win
	badWin2.Frame.Start = FrameBound{Kind: BoundPreceding, Offset: -1}
	if err := Validate(&Plan{Root: &badWin2}); err == nil {
		t.Fatal("negative frame offset must fail validation")
	}

	// With + CTERef validation and rendering.
	ctePlan := &Project{Input: scan(), Names: []string{"host", "status"}}
	withPlan := &With{
		CTEs: []NamedCTE{{Name: "c1", Plan: ctePlan, Materialized: true}},
		Body: &Join{
			Left:           &CTERef{Name: "c1", Out: ctePlan.Schema()},
			Right:          &CTERef{Name: "c1", Out: ctePlan.Schema()},
			Kind:           JoinInner,
			LeftKeys:       []Expr{Field("host")},
			RightKeys:      []Expr{Field("host")},
			LeftQualifier:  "a",
			RightQualifier: "b",
		},
	}
	if err := Validate(&Plan{Root: withPlan}); err != nil {
		t.Fatalf("Validate With: %v", err)
	}
	rendered := Render(&Plan{Root: withPlan})
	if !strings.Contains(rendered, "With(c1)") || !strings.Contains(rendered, "cte c1 [materialized]") || !strings.Contains(rendered, "CTERef(c1)") {
		t.Fatalf("unexpected With render:\n%s", rendered)
	}
	// Unbound CTERef must fail validation.
	if err := Validate(&Plan{Root: &CTERef{Name: "missing", Out: OpenSchema()}}); err == nil {
		t.Fatal("unbound CTERef must fail validation")
	}
}

func TestHigherOrderCollectionFuncsValidate(t *testing.T) {
	inScan := &Scan{
		Sources: []Source{{Name: "traces"}},
		Out: ClosedSchema(
			Column{Name: TimeColumn, Type: Timestamp},
			Column{Name: "nums", Type: ArrayOf(Int)},
			Column{Name: "tags", Type: ArrayOf(String)},
			Column{Name: "flag", Type: Bool},
		),
	}

	px := &LambdaParam{Name: "x", T: Int}
	predInt := &Lambda{
		Params: []*LambdaParam{px},
		Body:   &Binary{Op: OpGt, L: px, R: IntLit(10), T: Bool},
	}

	pt := &LambdaParam{Name: "t", T: String}
	predStr := &Lambda{
		Params: []*LambdaParam{pt},
		Body:   &Binary{Op: OpEq, L: pt, R: StringLit("err"), T: Bool},
	}

	keyInt := &Lambda{
		Params: []*LambdaParam{px},
		Body:   &Unary{Op: OpNeg, X: px, T: Int},
	}

	mustCall := func(name string, args ...Expr) *Call {
		t.Helper()
		fn := MustFunc(name)
		types := make([]Type, len(args))
		for i, a := range args {
			types[i] = a.Type()
		}
		rt, err := fn.Check(types)
		if err != nil {
			t.Fatalf("%s.Check: %v", name, err)
		}
		return &Call{Func: fn, Args: args, T: rt}
	}

	numsRef := &FieldRef{Name: "nums", T: ArrayOf(Int)}
	tagsRef := &FieldRef{Name: "tags", T: ArrayOf(String)}

	cnt := mustCall("array_count", numsRef, predInt)
	if !cnt.Type().Equal(Int) {
		t.Fatalf("array_count type = %s, want int", cnt.Type())
	}
	firstStr := mustCall("array_first", tagsRef, predStr)
	if !firstStr.Type().Equal(String) {
		t.Fatalf("array_first(array<string>) type = %s, want string", firstStr.Type())
	}
	firstIdx := mustCall("array_first_index", numsRef, predInt)
	if !firstIdx.Type().Equal(Int) {
		t.Fatalf("array_first_index type = %s, want int", firstIdx.Type())
	}
	sortAsc := mustCall("array_sort_by", numsRef, keyInt)
	if !sortAsc.Type().Equal(ArrayOf(Int)) {
		t.Fatalf("array_sort_by type = %s, want array<int>", sortAsc.Type())
	}
	sortDesc := mustCall("array_sort_by", numsRef, keyInt, BoolLit(true))
	if !sortDesc.Type().Equal(ArrayOf(Int)) {
		t.Fatalf("array_sort_by(desc) type = %s, want array<int>", sortDesc.Type())
	}

	comp := &Compute{
		Input: inScan,
		Assigns: []Assign{
			{Name: "cnt", Expr: cnt},
			{Name: "first_tag", Expr: firstStr},
			{Name: "first_idx", Expr: firstIdx},
			{Name: "sorted_asc", Expr: sortAsc},
			{Name: "sorted_desc", Expr: sortDesc},
		},
	}
	if err := Validate(&Plan{Root: comp}); err != nil {
		t.Fatalf("Validate valid HOF plan: %v", err)
	}

	// Non-constant 3rd arg to array_sort_by must fail Validate.
	badSort := &Call{
		Func: MustFunc("array_sort_by"),
		Args: []Expr{numsRef, keyInt, &FieldRef{Name: "flag", T: Bool}},
		T:    ArrayOf(Int),
	}
	if err := Validate(&Plan{Root: &Compute{Input: inScan, Assigns: []Assign{{Name: "b", Expr: badSort}}}}); err == nil {
		t.Fatal("array_sort_by with non-constant desc must fail Validate")
	}
}
