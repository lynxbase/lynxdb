package exec

import (
	"bytes"
	"maps"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestRowWantedAheadPaths(t *testing.T) {
	t.Parallel()
	batch := shred.NewBatch(shred.Options{TimeField: "ts"})
	for _, doc := range []string{
		`{"ts":1,"svc":"frontend","sev":17,"coll":"post","rkey":"rk1","did":"d1","trace":"t1","body":"error timeout","nested":{"a":"v1","b":2}}`,
		`{"ts":2,"svc":"backend","sev":9,"coll":"like","rkey":"rk2","did":"d2","nested":"scalar"}`,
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

	type wantSplit struct {
		early  map[string]part.Use
		filter map[string]part.Use
		post   map[string]part.Use
	}
	inspect := func(t *testing.T, plan Node) wantSplit {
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
		paths := p.Paths()
		toMap := func(ws []part.Want) map[string]part.Use {
			m := map[string]part.Use{}
			for _, wt := range ws {
				m[paths[wt.ID]] = wt.Use
			}

			return m
		}

		return wantSplit{
			early:  toMap(wants[:w.early]),
			filter: toMap(wants[w.early:w.filtered]),
			post:   toMap(wants[w.filtered:]),
		}
	}

	cases := []struct {
		name string
		plan Node
		want wantSplit
	}{
		{
			name: "head with value filter and fields",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{Filter: And(Ge(Col("sev", KindAny), Int(21)), Eq(Col("svc", KindAny), Str("frontend")))},
					Exprs: []Named{
						{Name: part.TimePath, Expr: Time()},
						{Name: "svc", Expr: Col("svc", KindAny)},
						{Name: "sev", Expr: Col("sev", KindAny)},
						{Name: "body", Expr: Col("body", KindAny)},
					},
				},
				Limit: 100,
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{"sev": part.UseValues, "svc": part.UseValues},
				post:   map[string]part.Use{"sev": part.UseValues, "svc": part.UseValues, part.TimePath: part.UseValues, "body": part.UseValues},
			},
		},
		{
			name: "sort head excludes opPlace projections",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{Filter: Eq(Col("coll", KindAny), Str("post"))},
					Exprs: []Named{
						{Name: part.TimePath, Expr: Time()},
						{Name: "did", Expr: Col("did", KindAny)},
						{Name: "rkey", Expr: Col("rkey", KindAny)},
						{Name: "body", Expr: Col("body", KindAny)},
					},
				},
				By:    []Order{{Column: "rkey", Desc: true}},
				Limit: 100,
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{"coll": part.UseValues},
				post:   map[string]part.Use{"rkey": part.UseValues},
			},
		},
		{
			name: "sort head column filtered and sorted stays while opPlace excluded",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{Filter: Ge(Col("sev", KindAny), Int(9))},
					Exprs: []Named{
						{Name: part.TimePath, Expr: Time()},
						{Name: "svc", Expr: Col("svc", KindAny)},
						{Name: "sev", Expr: Col("sev", KindAny)},
						{Name: "body", Expr: Col("body", KindAny)},
					},
				},
				By:    []Order{{Column: "sev", Desc: true}},
				Limit: 10,
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{"sev": part.UseValues},
				post:   map[string]part.Use{"sev": part.UseValues},
			},
		},
		{
			name: "sort head word filter on late-projected column stays UseLists",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{Filter: Match(Col("body", KindAny), tokenfilter.Word("error").IgnoreCase())},
					Exprs: []Named{
						{Name: part.TimePath, Expr: Time()},
						{Name: "body", Expr: Col("body", KindAny)},
					},
				},
				By:    []Order{{Column: part.TimePath, Desc: true}},
				Limit: 100,
			},
			want: wantSplit{
				early:  map[string]part.Use{"body": part.UseLists},
				filter: map[string]part.Use{},
				post:   map[string]part.Use{part.TimePath: part.UseValues},
			},
		},
		{
			name: "unbounded word filter on projected column stays UseBoth",
			plan: &Project{
				Input: &Scan{Filter: Match(Col("body", KindAny), tokenfilter.Word("error").IgnoreCase())},
				Exprs: []Named{
					{Name: "body", Expr: Col("body", KindAny)},
				},
			},
			want: wantSplit{
				early:  map[string]part.Use{"body": part.UseBoth},
				filter: map[string]part.Use{},
				post:   map[string]part.Use{},
			},
		},
		{
			name: "sort head presence filter on late-projected column stays UsePresence",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{Filter: notNull("body")},
					Exprs: []Named{
						{Name: part.TimePath, Expr: Time()},
						{Name: "body", Expr: Col("body", KindAny)},
					},
				},
				By:    []Order{{Column: part.TimePath, Desc: true}},
				Limit: 100,
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{"body": part.UsePresence},
				post:   map[string]part.Use{part.TimePath: part.UseValues},
			},
		},
		{
			name: "dedup head keeps only filter time and dedup key",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{Filter: And(Ge(Col("sev", KindAny), Int(17)), notNull("trace"))},
					Exprs: []Named{
						{Name: part.TimePath, Expr: Time()},
						{Name: "svc", Expr: Col("svc", KindAny)},
						{Name: "trace", Expr: Col("trace", KindAny)},
						{Name: "body", Expr: Col("body", KindAny)},
					},
				},
				By:    []Order{{Column: part.TimePath, Desc: true}},
				Limit: 10,
				Dedup: &Dedup{Keys: []*Expr{Col("trace", KindAny)}, Count: 1},
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{"sev": part.UseValues, "trace": part.UseValues},
				post:   map[string]part.Use{"trace": part.UseValues, part.TimePath: part.UseValues},
			},
		},
		{
			name: "fields with rest under sort head",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{Filter: Eq(Col("svc", KindAny), Str("frontend"))},
					Exprs: []Named{{Name: part.TimePath, Expr: Time()}},
					Rest:  true,
				},
				By:    []Order{{Column: part.TimePath, Desc: true}},
				Limit: 20,
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{"svc": part.UseValues},
				post:   map[string]part.Use{part.TimePath: part.UseValues},
			},
		},
		{
			name: "fields with rest without sort",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{Filter: Eq(Col("svc", KindAny), Str("frontend"))},
					Rest:  true,
				},
				Limit: 20,
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{"svc": part.UseValues},
				post:   map[string]part.Use{},
			},
		},
		{
			name: "nested object projection under sort head excludes object and members",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{Filter: Eq(Col("svc", KindAny), Str("frontend"))},
					Exprs: []Named{
						{Name: part.TimePath, Expr: Time()},
						{Name: "nested", Expr: Col("nested", KindAny)},
					},
					Rest:  true,
					Under: []string{part.TimePath, "nested"},
				},
				By:    []Order{{Column: part.TimePath, Desc: true}},
				Limit: 20,
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{"svc": part.UseValues},
				post:   map[string]part.Use{part.TimePath: part.UseValues},
			},
		},
		{
			name: "nested object projection without sort keeps scalar path only",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{Filter: Eq(Col("svc", KindAny), Str("frontend"))},
					Exprs: []Named{
						{Name: part.TimePath, Expr: Time()},
						{Name: "nested", Expr: Col("nested", KindAny)},
					},
					Rest:  true,
					Under: []string{part.TimePath, "nested"},
				},
				Limit: 20,
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{"svc": part.UseValues},
				post:   map[string]part.Use{part.TimePath: part.UseValues, "nested": part.UseValues},
			},
		},
		{
			name: "nested object presence filter under sort head keeps UsePresence on members",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{Filter: notNull("nested")},
					Exprs: []Named{
						{Name: part.TimePath, Expr: Time()},
						{Name: "nested", Expr: Col("nested", KindAny)},
					},
					Rest:  true,
					Under: []string{part.TimePath, "nested"},
				},
				By:    []Order{{Column: part.TimePath, Desc: true}},
				Limit: 20,
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{"nested": part.UsePresence, "nested.a": part.UsePresence, "nested.b": part.UsePresence},
				post:   map[string]part.Use{part.TimePath: part.UseValues},
			},
		},
		{
			name: "eval reading projected column keeps that column and excludes sibling opPlace",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{Filter: Eq(Col("svc", KindAny), Str("frontend"))},
					Exprs: []Named{
						{Name: part.TimePath, Expr: Time()},
						{Name: "sev", Expr: Col("sev", KindAny)},
						{Name: "body", Expr: Col("body", KindAny)},
						{Name: "sev_plus", Expr: Add(Col("sev", vec.KindInt), Int(1))},
					},
				},
				By:    []Order{{Column: part.TimePath, Desc: true}},
				Limit: 20,
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{"svc": part.UseValues},
				post:   map[string]part.Use{part.TimePath: part.UseValues, "sev": part.UseValues},
			},
		},
		{
			name: "eval match reading projected column keeps that column in wants",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{Filter: Eq(Col("svc", KindAny), Str("frontend"))},
					Exprs: []Named{
						{Name: part.TimePath, Expr: Time()},
						{Name: "body", Expr: Col("body", KindAny)},
						{Name: "has_err", Expr: Match(Col("body", KindAny), tokenfilter.Word("error").IgnoreCase())},
					},
				},
				By:    []Order{{Column: part.TimePath, Desc: true}},
				Limit: 20,
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{"svc": part.UseValues},
				post:   map[string]part.Use{part.TimePath: part.UseValues, "body": part.UseValues},
			},
		},
		{
			name: "presence eval reading late-projected column stays UsePresence",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{},
					Exprs: []Named{
						{Name: part.TimePath, Expr: Time()},
						{Name: "body", Expr: Col("body", KindAny)},
						{Name: "has_body", Expr: notNull("body")},
					},
				},
				By:    []Order{{Column: part.TimePath, Desc: true}},
				Limit: 20,
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{},
				post:   map[string]part.Use{part.TimePath: part.UseValues, "body": part.UsePresence},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := inspect(t, tc.plan)
			if !maps.Equal(got.early, tc.want.early) {
				t.Errorf("early = %v, want %v", got.early, tc.want.early)
			}
			if !maps.Equal(got.filter, tc.want.filter) {
				t.Errorf("filter = %v, want %v", got.filter, tc.want.filter)
			}
			if !maps.Equal(got.post, tc.want.post) {
				t.Errorf("post = %v, want %v", got.post, tc.want.post)
			}
		})
	}
}
