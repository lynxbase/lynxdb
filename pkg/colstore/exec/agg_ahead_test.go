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

func TestAggWantedAheadPaths(t *testing.T) {
	t.Parallel()
	batch := shred.NewBatch(shred.Options{TimeField: "ts"})
	for _, doc := range []string{
		`{"ts":1,"msg":"error timeout","n":10,"m":5,"k":"a","url":"https://a.example/1","nested":{"a":"v1","b":2}}`,
		`{"ts":2,"msg":"ok request","n":20,"m":8,"k":"b","url":"https://b.example/2"}`,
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
			name: "word filter and numeric filter read by avg",
			plan: &Aggregate{
				Input: &Scan{Filter: And(
					Match(Col("msg", KindAny), tokenfilter.Word("error").IgnoreCase()),
					Ge(Col("n", KindAny), Int(0)),
				)},
				Aggs: []Agg{{Name: "a", Func: Avg, Arg: Col("n", KindAny)}},
			},
			want: wantSplit{
				early:  map[string]part.Use{"msg": part.UseLists},
				filter: map[string]part.Use{"n": part.UseValues},
				post:   map[string]part.Use{"n": part.UseValues},
			},
		},
		{
			name: "word filter and numeric filter not read by count",
			plan: &Aggregate{
				Input: &Scan{Filter: And(
					Match(Col("msg", KindAny), tokenfilter.Word("error").IgnoreCase()),
					Ge(Col("n", KindAny), Int(0)),
				)},
				Aggs: []Agg{{Name: "c", Func: Count}},
			},
			want: wantSplit{
				early:  map[string]part.Use{"msg": part.UseCounts},
				filter: map[string]part.Use{"n": part.UseValues},
				post:   map[string]part.Use{},
			},
		},
		{
			name: "numeric filter read by avg alongside sibling agg and key",
			plan: &Aggregate{
				Input: &Scan{Filter: Ge(Col("n", KindAny), Int(0))},
				Keys:  []Named{{Name: "k", Expr: Col("k", KindAny)}},
				Aggs: []Agg{
					{Name: "a", Func: Avg, Arg: Col("n", KindAny)},
					{Name: "s", Func: Sum, Arg: Col("m", KindAny)},
				},
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{"n": part.UseValues},
				post:   map[string]part.Use{"n": part.UseValues, "m": part.UseValues, "k": part.UseValues},
			},
		},
		{
			name: "value filter with presence-only count keeps post UsePresence",
			plan: &Aggregate{
				Input: &Scan{Filter: Ge(Col("n", KindAny), Int(0))},
				Aggs:  []Agg{{Name: "c", Func: Count, Arg: Col("n", KindAny)}},
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{"n": part.UseValues},
				post:   map[string]part.Use{"n": part.UsePresence},
			},
		},
		{
			name: "value filter with earliest keeps post UsePresence and time UseValues",
			plan: &Aggregate{
				Input: &Scan{Filter: Ge(Col("n", KindAny), Int(0))},
				Aggs:  []Agg{{Name: "e", Func: Earliest, Arg: Col("n", KindAny)}},
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{"n": part.UseValues},
				post:   map[string]part.Use{"n": part.UsePresence, part.TimePath: part.UseValues},
			},
		},
		{
			name: "length filter with byte_length agg keeps post UseLengths",
			plan: &Aggregate{
				Input: &Scan{Filter: Ne(Col("url", KindAny), Str(""))},
				Keys:  []Named{{Name: "k", Expr: Col("k", KindAny)}},
				Aggs:  []Agg{{Name: "l", Func: Avg, Arg: ByteLength(Col("url", KindAny))}},
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{"url": part.UseLengths},
				post:   map[string]part.Use{"url": part.UseLengths, "k": part.UseValues},
			},
		},
		{
			name: "word filter with byte_length agg keeps early UseLists and post UseLengths",
			plan: &Aggregate{
				Input: &Scan{Filter: Match(Col("msg", KindAny), tokenfilter.Word("error").IgnoreCase())},
				Aggs:  []Agg{{Name: "l", Func: Avg, Arg: ByteLength(Col("msg", KindAny))}},
			},
			want: wantSplit{
				early:  map[string]part.Use{"msg": part.UseLists},
				filter: map[string]part.Use{},
				post:   map[string]part.Use{"msg": part.UseLengths},
			},
		},
		{
			name: "prefix word filter with count stays early UseCounts",
			plan: &Aggregate{
				Input: &Scan{Filter: Match(Col("msg", KindAny), tokenfilter.Prefix("erro").IgnoreCase())},
				Aggs:  []Agg{{Name: "c", Func: Count}},
			},
			want: wantSplit{
				early:  map[string]part.Use{"msg": part.UseCounts},
				filter: map[string]part.Use{},
				post:   map[string]part.Use{},
			},
		},
		{
			name: "word filter on column grouped by stays early UseBoth without post duplicate",
			plan: &Aggregate{
				Input: &Scan{Filter: Match(Col("msg", KindAny), tokenfilter.Word("error").IgnoreCase())},
				Keys:  []Named{{Name: "msg", Expr: Col("msg", KindAny)}},
				Aggs:  []Agg{{Name: "c", Func: Count}},
			},
			want: wantSplit{
				early:  map[string]part.Use{"msg": part.UseBoth},
				filter: map[string]part.Use{},
				post:   map[string]part.Use{},
			},
		},
		{
			name: "streamstats above filter with aggregate includes filter column in post",
			plan: &Aggregate{
				Input: &StreamStats{
					Input: &Scan{Filter: Ge(Col("n", KindAny), Int(0))},
					Aggs:  []Agg{{Name: "rs", Func: Sum, Arg: Col("n", vec.KindInt)}},
				},
				Aggs: []Agg{{Name: "a", Func: Avg, Arg: Col("n", KindAny)}},
			},
			want: wantSplit{
				early:  map[string]part.Use{},
				filter: map[string]part.Use{"n": part.UseValues},
				post:   map[string]part.Use{"n": part.UseValues},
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
