package exec

import (
	"regexp"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestExtractCoalesceCompile(t *testing.T) {
	pat := `(?P<method>[A-Z]+) (?P<path>/\S+) (?P<status>\d+) (?P<extra>\w+)?`
	spec := &RegexSpec{Pattern: pat, Re: regexp.MustCompile(pat)}

	t.Run("coalesces_filter_and_agg_drops_unread_groups", func(t *testing.T) {
		src := Col("body", KindAny)
		g1 := Extract(src, spec, 1, false)
		g3 := Extract(src, spec, 3, false)
		plan := &Aggregate{
			Input: &Scan{Filter: Ne(g1, Str("OPTIONS"))},
			Keys: []Named{
				{Name: "m", Expr: Extract(Col("body", KindAny), spec, 1, false)},
				{Name: "s", Expr: g3},
			},
			Aggs: []Agg{{Name: "n", Func: Count}},
		}
		q, err := compile(nil, plan)
		if err != nil {
			t.Fatal(err)
		}
		if len(q.regexGroups) != 1 {
			t.Fatalf("regexGroups = %d, want 1", len(q.regexGroups))
		}
		outs := q.regexGroups[0].outputs
		if len(outs) != 2 {
			t.Fatalf("regexGroup outputs = %d, want 2 (unread groups 2 and 4 should be omitted)", len(outs))
		}
		if outs[0].group != 1 || outs[1].group != 3 {
			t.Fatalf("groups = [%d, %d], want [1, 3]", outs[0].group, outs[1].group)
		}
		// Structural CSE must have merged both group-1 references into one *sexpr.
		if q.agg.keys[0].refs < 2 {
			t.Fatalf("group 1 refs = %d, want >= 2", q.agg.keys[0].refs)
		}
	})

	t.Run("separates_emptyOnMiss_and_sources", func(t *testing.T) {
		plan := &Project{
			Input: &Scan{},
			Exprs: []Named{
				{Name: "a", Expr: Extract(Col("body", KindAny), spec, 1, false)},
				{Name: "b", Expr: Extract(Col("body", KindAny), spec, 2, true)},
				{Name: "c", Expr: Extract(Col("other", KindAny), spec, 1, false)},
			},
		}
		q, err := compile(nil, plan)
		if err != nil {
			t.Fatal(err)
		}
		if len(q.regexGroups) != 3 {
			t.Fatalf("regexGroups = %d, want 3", len(q.regexGroups))
		}
	})

	t.Run("branch_isolation_and_parentMemo", func(t *testing.T) {
		src := Col("body", KindAny)
		cond := Eq(Col("status", KindAny), Int(500))
		plan := &Aggregate{
			Input: &Scan{Filter: Ne(Extract(src, spec, 1, false), Str("HEAD"))},
			Keys: []Named{
				{Name: "x", Expr: If(cond, Extract(src, spec, 1, false), Extract(src, spec, 2, false))},
			},
			Aggs: []Agg{{Name: "n", Func: Count}},
		}
		q, err := compile(nil, plan)
		if err != nil {
			t.Fatal(err)
		}
		// Branch 0 has group 1; then-branch has its own group 1 linked via parentMemo;
		// else-branch has its own group 2 (unlinked).
		if len(q.regexGroups) != 3 {
			t.Fatalf("regexGroups = %d, want 3", len(q.regexGroups))
		}
		ifExpr := q.agg.keys[0]
		if ifExpr.args[1].parentMemo == nil {
			t.Fatal("then-branch group 1 should link parentMemo to top-level group 1")
		}
		if ifExpr.args[2].parentMemo != nil {
			t.Fatal("else-branch group 2 should not link parentMemo")
		}
	})

	t.Run("condition_distinguishes_extract_params", func(t *testing.T) {
		k1, ok1 := condition(nil, Eq(Extract(Col("body", KindAny), spec, 1, false), Str("GET")))
		k2, ok2 := condition(nil, Eq(Extract(Col("body", KindAny), spec, 2, false), Str("GET")))
		k3, ok3 := condition(nil, Eq(Extract(Col("body", KindAny), spec, 1, true), Str("GET")))
		if !ok1 || !ok2 || !ok3 {
			t.Fatalf("condition ok = (%v, %v, %v), want all true", ok1, ok2, ok3)
		}
		if string(k1) == string(k2) || string(k1) == string(k3) || string(k2) == string(k3) {
			t.Fatalf("conditions collided: k1=%q k2=%q k3=%q", k1, k2, k3)
		}
	})
}

func TestExtractEmptyDictColumn(t *testing.T) {
	pat := `(?P<a>\w+)-(?P<b>\w+)`
	spec := &RegexSpec{Pattern: pat, Re: regexp.MustCompile(pat)}

	for _, emptyOnMiss := range []bool{false, true} {
		name := "null_on_miss"
		if emptyOnMiss {
			name = "empty_on_miss"
		}
		t.Run(name, func(t *testing.T) {
			plan := &Project{
				Input: &Scan{},
				Exprs: []Named{
					{Name: "a", Expr: Extract(Col("body", KindAny), spec, 1, emptyOnMiss)},
					{Name: "b", Expr: Extract(Col("body", KindAny), spec, 2, emptyOnMiss)},
				},
			}
			q, err := compile(nil, plan)
			if err != nil {
				t.Fatal(err)
			}
			x := &execution{q: q}
			w := newWorker(x)
			defer w.release()
			const rows = 16
			w.rows = rows
			w.blockGen++
			// Inject an all-null vec.Dict column (DictLen() == 0).
			pathIdx := q.rowExprs[0].args[0].path
			slot := pathIdx*kindSlots + int(vec.KindString) - 1
			w.state[slot] = slotDecoded
			w.cols[slot] = vec.Column{
				Kind:    vec.KindString,
				Layout:  vec.Dict,
				Rows:    rows,
				Valid:   make(vec.Bitmap, vec.BitmapWords(rows)),
				Offsets: []uint32{0},
				Codes8:  make([]uint8, rows),
			}
			for i, e := range q.rowExprs {
				o, err := w.operand(e, rows, nil)
				if err != nil {
					t.Fatalf("col %d: %v", i, err)
				}
				if !emptyOnMiss {
					if !o.empty() {
						t.Fatalf("col %d: expected empty operand, got %+v", i, o)
					}
					continue
				}
				c := o.cols[vec.KindString]
				if c == nil || c.Layout != vec.Const || c.Rows != rows || c.Valid != nil || len(c.Bytes(0)) != 0 {
					t.Fatalf("col %d: expected dense Const empty string, got %+v", i, c)
				}
			}
		})
	}
}
