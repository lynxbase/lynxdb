package exec

import (
	"bytes"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// query.use returns UsePresence when a filter path reads neither values nor
// words (even under scanText), and wantedAhead returns UsePresence for
// non-filter paths that do not read values.
func TestQueryUsePresence(t *testing.T) {
	t.Parallel()
	cases := []struct {
		agg    *aggPlan
		dedup  *dedupPlan
		rowTop *rowTopPlan
	}{
		{nil, nil, nil},
		{&aggPlan{}, nil, nil},
		{nil, &dedupPlan{}, nil},
		{nil, nil, &rowTopPlan{}},
	}
	for _, tc := range cases {
		q := &query{
			paths:    []string{"p", "v", "w", "b", "post_p", "post_v"},
			values:   []bool{false, true, false, true, false, true},
			words:    []bool{false, false, true, true, false, false},
			filtered: 4,
			agg:      tc.agg,
			dedup:    tc.dedup,
			rowTop:   tc.rowTop,
		}
		for _, scanText := range []bool{false, true} {
			use, early := q.use(0, scanText)
			if use != part.UsePresence || early {
				t.Fatalf("agg=%v dedup=%v scanText=%v: use(0)=(%d, %v), want (%d, false)",
					tc.agg != nil, tc.dedup != nil, scanText, use, early, part.UsePresence)
			}
			use, early = q.use(1, scanText)
			if use != part.UseValues || early {
				t.Fatalf("agg=%v dedup=%v scanText=%v: use(1)=(%d, %v), want (%d, false)",
					tc.agg != nil, tc.dedup != nil, scanText, use, early, part.UseValues)
			}
		}
		w := &worker{
			q: q,
			x: &execution{},
			scratch: &scratch{
				pathID: []uint32{10, 11, 12, 13, 14, 15},
				pathOK: []bool{true, true, true, true, true, true},
			},
		}
		wants := w.wantedAhead(nil)
		got := map[uint32]part.Use{}
		for _, want := range wants {
			got[want.ID] = want.Use
		}
		if got[10] != part.UsePresence || got[14] != part.UsePresence || got[15] != part.UseValues {
			t.Fatalf("wantedAhead uses=%v, want 10=UsePresence 14=UsePresence 15=UseValues", got)
		}
	}
}

func TestCompiledPresencePathsUsePresence(t *testing.T) {
	t.Parallel()
	batch := shred.NewBatch(shred.Options{})
	for _, doc := range []string{
		`{"ts":1,"leaf":"a","reply":{"parent":{"uri":"u1","cid":"c1"}}}`,
		`{"ts":2}`,
	} {
		if err := batch.AddJSON([]byte(doc), 0); err != nil {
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
	t.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)

	notNull := func(path string) *Expr {
		col := Col(path, KindAny)
		return Not(Or(IsNull(col), IsMissing(col)))
	}
	assertUse := func(t *testing.T, plan Node, want map[string]part.Use) {
		t.Helper()
		q, err := compile(snap, plan)
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		w := newWorker(&execution{q: q})
		defer w.release()
		for i, name := range q.paths {
			w.pathID[i], w.pathOK[i] = p.PathID(name)
		}
		wants := w.wantedAhead(nil)
		got := map[string]part.Use{}
		for _, want := range wants {
			got[p.Paths()[want.ID]] = want.Use
		}
		for path, exp := range want {
			if got[path] != exp {
				t.Fatalf("path %q: got Use=%d, want %d (all=%v)", path, got[path], exp, got)
			}
		}
	}

	t.Run("leaf presence filter", func(t *testing.T) {
		plan := &Aggregate{
			Input: &Scan{Filter: notNull("leaf")},
			Aggs:  []Agg{{Name: "n", Func: Count}},
		}
		assertUse(t, plan, map[string]part.Use{"leaf": part.UsePresence})
	})

	t.Run("object member presence filter", func(t *testing.T) {
		plan := &Aggregate{
			Input: &Scan{Filter: notNull("reply")},
			Aggs:  []Agg{{Name: "n", Func: Count}},
		}
		assertUse(t, plan, map[string]part.Use{
			"reply.parent.uri": part.UsePresence,
			"reply.parent.cid": part.UsePresence,
		})
	})

	t.Run("presence plus value read", func(t *testing.T) {
		plan := &Aggregate{
			Input: &Scan{Filter: notNull("leaf")},
			Keys:  []Named{{Name: "leaf", Expr: Col("leaf", KindAny)}},
			Aggs:  []Agg{{Name: "n", Func: Count}},
		}
		assertUse(t, plan, map[string]part.Use{"leaf": part.UseValues})
	})

	t.Run("scalar presence eval", func(t *testing.T) {
		plan := &Project{
			Input: &Scan{},
			Exprs: []Named{
				{Name: "has_leaf", Expr: notNull("leaf")},
				{Name: "has_reply", Expr: notNull("reply")},
				{Name: "ts", Expr: Col("ts", vec.KindInt)},
			},
		}
		assertUse(t, plan, map[string]part.Use{
			"leaf":             part.UsePresence,
			"reply.parent.uri": part.UsePresence,
			"reply.parent.cid": part.UsePresence,
			"ts":               part.UseValues,
		})
	})
}
