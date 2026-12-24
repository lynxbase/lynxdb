package exec_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func upperFunc() func() exec.Func {
	return func() exec.Func {
		return func(args []exec.Value, buf []byte) (exec.Value, []byte) {
			if len(args) == 0 || args[0].Kind != vec.KindString {
				return exec.Value{Kind: vec.KindNull}, buf
			}
			out := bytes.ToUpper(args[0].Bytes)
			buf = append(buf[:0], out...)

			return exec.Value{Kind: vec.KindString, Bytes: buf}, buf
		}
	}
}

func TestConstGroupKeys(t *testing.T) {
	t.Parallel()
	aggs := []exec.Agg{
		{Name: "rows", Func: exec.Count},
		{Name: "sum_n", Func: exec.Sum, Arg: anyOf("n")},
		{Name: "users", Func: exec.CountDistinct, Arg: str("user")},
		{Name: "approx_msg", Func: exec.ApproxDistinct, Arg: anyOf("msg")},
		{Name: "p90_score", Func: exec.Percentile, Arg: exec.Col("score", vec.KindFloat), P: 90},
		{Name: "spread_n", Func: exec.Stdev, Arg: num("n")},
	}
	picked := []exec.Agg{
		{Name: "rows", Func: exec.Count},
		{Name: "latest_msg", Func: exec.Latest, Arg: str("msg")},
		{Name: "earliest_id", Func: exec.Earliest, Arg: num("id")},
		{Name: "max_big_id", Func: exec.ArgMax, Arg: num("id"), By: num("big")},
	}
	nullExpr := &exec.Expr{Op: exec.OpLiteral}
	kindNullExpr := &exec.Expr{Op: exec.OpLiteral, Value: exec.Value{Kind: vec.KindNull}}
	variantExpr := &exec.Expr{Op: exec.OpLiteral, Value: exec.Value{Kind: vec.KindVariant, Bytes: []byte{0x07, 0, 0, 0, 0}}}
	negZero := math.Copysign(0, -1)
	created := exec.And(exec.Eq(str("kind"), exec.Str("commit")), exec.Eq(str("op"), exec.Str("create")))
	emptyFilter := exec.Eq(str("kind"), exec.Str("nope"))

	upperStrict := &exec.Expr{Op: exec.OpFunc, NewFunc: upperFunc(), Strict: true, Args: []*exec.Expr{exec.Str("hi")}}
	upperStrictNull := &exec.Expr{Op: exec.OpFunc, NewFunc: upperFunc(), Strict: true, Args: []*exec.Expr{nullExpr}}

	plans := map[string]struct {
		plan   exec.Node
		sorted bool
	}{
		"const first": {
			&exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{named("one", exec.Int(1)), named("user", anyOf("user"))},
				Aggs:  aggs,
			},
			false,
		},
		"const middle": {
			&exec.Aggregate{
				Input: &exec.Scan{Filter: created},
				Keys:  []exec.Named{named("coll", anyOf("coll")), named("tag", exec.Str("fixed")), named("op", anyOf("op"))},
				Aggs:  aggs,
			},
			false,
		},
		"const last": {
			&exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{named("user", str("user")), named("one", exec.Int(1))},
				Aggs:  aggs[:2],
			},
			false,
		},
		"multiple consts interleaved": {
			&exec.Aggregate{
				Input: &exec.Scan{},
				Keys: []exec.Named{
					named("c1", exec.Int(1)),
					named("coll", anyOf("coll")),
					named("c2", exec.Str("")),
					named("op", anyOf("op")),
					named("c3", exec.Bool(true)),
				},
				Aggs: aggs[:3],
			},
			false,
		},
		"top k sort by agg": {
			&exec.Sort{
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys:  []exec.Named{named("one", exec.Int(1)), named("user", anyOf("user"))},
					Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
				},
				By:    []exec.Order{{Column: "c", Desc: true}, {Column: "user"}},
				Limit: 10,
			},
			true,
		},
		"top k sort by const first": {
			&exec.Sort{
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys:  []exec.Named{named("one", exec.Int(1)), named("user", anyOf("user"))},
					Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
				},
				By:    []exec.Order{{Column: "one"}, {Column: "c", Desc: true}, {Column: "user"}},
				Limit: 10,
			},
			true,
		},
		"top k with project and total": {
			&exec.Sort{
				Input: &exec.Project{
					Input: &exec.Aggregate{
						Input: &exec.Scan{},
						Keys:  []exec.Named{named("one", exec.Int(1)), named("coll", anyOf("coll"))},
						Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
					},
					Exprs: []exec.Named{
						named("one", anyOf("one")),
						named("plus", exec.Add(anyOf("one"), exec.Int(4))),
						named("coll", anyOf("coll")),
						named("c", anyOf("c")),
						named("all_rows", exec.Total(anyOf("c"))),
					},
				},
				By:    []exec.Order{{Column: "c", Desc: true}, {Column: "coll"}},
				Limit: 3,
			},
			true,
		},
		"project total of const key": {
			&exec.Project{
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys:  []exec.Named{named("one", exec.Int(2)), named("coll", anyOf("coll"))},
					Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
				},
				Exprs: []exec.Named{
					named("one", anyOf("one")),
					named("coll", anyOf("coll")),
					named("sum_one", exec.Total(anyOf("one"))),
				},
			},
			false,
		},
		"having on const and agg match": {
			&exec.Sort{
				Input: &exec.Filter{
					Input: &exec.Aggregate{
						Input: &exec.Scan{},
						Keys:  []exec.Named{named("one", exec.Int(1)), named("coll", anyOf("coll"))},
						Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
					},
					Cond: exec.And(exec.Eq(anyOf("one"), exec.Int(1)), exec.Gt(anyOf("c"), exec.Int(10))),
				},
				By:    []exec.Order{{Column: "c", Desc: true}, {Column: "coll"}},
				Limit: 5,
			},
			true,
		},
		"having on const mismatch": {
			&exec.Filter{
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys:  []exec.Named{named("one", exec.Int(1)), named("coll", anyOf("coll"))},
					Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
				},
				Cond: exec.Eq(anyOf("one"), exec.Int(2)),
			},
			false,
		},
		"picked values and early project": {
			&exec.Project{
				Input: &exec.Aggregate{
					Input: &exec.Scan{Filter: created},
					Keys:  []exec.Named{named("one", exec.Int(1)), named("coll", anyOf("coll"))},
					Aggs:  picked,
				},
				Exprs: []exec.Named{
					named("one", anyOf("one")),
					named("coll", anyOf("coll")),
					named("up", exec.Call(upperFunc(), anyOf("latest_msg"))),
					named("earliest_id", anyOf("earliest_id")),
					named("max_big_id", anyOf("max_big_id")),
				},
			},
			false,
		},
		"all constant value kinds": {
			&exec.Aggregate{
				Input: &exec.Scan{Filter: created},
				Keys: []exec.Named{
					named("i", exec.Int(-42)),
					named("fw", exec.Float(1.0)),
					named("fnz", exec.Float(negZero)),
					named("ff", exec.Float(1.5)),
					named("b", exec.Bool(false)),
					named("s", exec.Str("alpha")),
					named("se", exec.Str("")),
					named("n0", nullExpr),
					named("n1", kindNullExpr),
					named("v", variantExpr),
					named("coll", anyOf("coll")),
				},
				Aggs: aggs[:1],
			},
			false,
		},
		"compound constant expressions": {
			&exec.Aggregate{
				Input: &exec.Scan{Filter: created},
				Keys: []exec.Named{
					named("add", exec.Add(exec.Int(1), exec.Int(2))),
					named("cond", exec.If(exec.Bool(true), exec.Str("a"), exec.Str("b"))),
					named("isn", exec.IsNull(nullExpr)),
					named("ism", exec.IsMissing(nullExpr)),
					named("up", upperStrict),
					named("upnull", upperStrictNull),
					named("coll", anyOf("coll")),
				},
				Aggs: aggs[:2],
			},
			false,
		},
		"keys only mixed": {
			&exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{named("one", exec.Int(1)), named("kind", anyOf("kind"))},
			},
			false,
		},
		"const only single": {
			&exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{named("one", exec.Int(1))},
				Aggs:  aggs,
			},
			false,
		},
		"const only two keys filtered": {
			&exec.Aggregate{
				Input: &exec.Scan{Filter: created},
				Keys:  []exec.Named{named("one", exec.Int(1)), named("tag", exec.Str("ok"))},
				Aggs:  picked,
			},
			false,
		},
		"const only keys only": {
			&exec.Aggregate{
				Input: &exec.Scan{Filter: created},
				Keys:  []exec.Named{named("one", exec.Int(1))},
			},
			false,
		},
		"const only no matching rows": {
			&exec.Aggregate{
				Input: &exec.Scan{Filter: emptyFilter},
				Keys:  []exec.Named{named("one", exec.Int(1))},
				Aggs:  aggs,
			},
			false,
		},
		"const only count no matching rows": {
			&exec.Aggregate{
				Input: &exec.Scan{Filter: emptyFilter},
				Keys:  []exec.Named{named("one", exec.Int(1))},
				Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
			},
			false,
		},
		"const only keys only no matching rows": {
			&exec.Aggregate{
				Input: &exec.Scan{Filter: emptyFilter},
				Keys:  []exec.Named{named("one", exec.Int(1))},
			},
			false,
		},
		"mixed no matching rows": {
			&exec.Aggregate{
				Input: &exec.Scan{Filter: emptyFilter},
				Keys:  []exec.Named{named("one", exec.Int(1)), named("coll", anyOf("coll"))},
				Aggs:  aggs[:2],
			},
			false,
		},
	}

	for name, c := range plans {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			checkLayouts(t, 2000, c.plan, c.sorted)
		})
	}

	eachLayout(t, 2000, func(t *testing.T, snap *colstore.Snapshot, workers int) {
		// FirstRow picks by snapshot row order, so compare against snapshotRefRows
		// across arrival and ordered layouts alike.
		t.Run("first row with rest", func(t *testing.T) {
			snapRows := snapshotRefRows(t, snap)
			plan := &exec.Sort{
				Input: &exec.Project{
					Input: &exec.Aggregate{
						Input: &exec.Scan{Filter: created},
						Keys:  []exec.Named{named("one", exec.Int(1)), named("coll", anyOf("coll"))},
						Aggs:  []exec.Agg{{Name: "row", Func: exec.FirstRow, Arg: exec.Time()}},
					},
					Exprs: []exec.Named{named("one", anyOf("one")), named("coll", anyOf("coll")), named("row", anyOf("row"))},
					Rest:  true,
				},
				By: []exec.Order{{Column: "coll"}},
			}
			check(t, snap, snapRows, plan, true, workers)
		})
	})
}

func TestConstGroupKeysEmptySnapshot(t *testing.T) {
	t.Parallel()
	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	snap := tbl.Snapshot()
	defer snap.Release()

	for _, c := range []struct {
		name     string
		plan     exec.Node
		wantRows int
		wantCols int
	}{
		{
			name: "const only count returns 0 rows",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{named("one", exec.Int(1))},
				Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
			},
			wantRows: 0,
			wantCols: 2,
		},
		{
			name: "mixed const and variable returns 0 rows",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{named("one", exec.Int(1)), named("host", anyOf("host"))},
				Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
			},
			wantRows: 0,
			wantCols: 3,
		},
		{
			name: "ungrouped count still returns 1 row of 0",
			plan: &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
			},
			wantRows: 1,
			wantCols: 1,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			res, err := exec.Run(context.Background(), snap, c.plan, exec.Options{Workers: 2})
			if err != nil {
				t.Fatal(err)
			}
			if res.Rows != c.wantRows || len(res.Columns) != c.wantCols {
				t.Fatalf("got %d rows x %d cols, want %d rows x %d cols", res.Rows, len(res.Columns), c.wantRows, c.wantCols)
			}
			if c.wantRows == 1 && res.Value(0, 0).Int != 0 {
				t.Fatalf("ungrouped count = %v, want 0", res.Value(0, 0))
			}
		})
	}
}

func TestConstGroupKeysSpilled(t *testing.T) {
	t.Parallel()
	bounds := exec.DefaultLimits()
	bounds.TableGroups, bounds.SerialGroups = 32, 64
	docs := synthDocs(4000, 7)
	rows := referenceRows(t, docs, "ts")
	tbl := buildTable(t, docs, "ts", layout{name: "arrival", blockRows: 200, parts: 2})
	snap := tbl.Snapshot()
	defer snap.Release()

	aggs := []exec.Agg{
		{Name: "c", Func: exec.Count},
		{Name: "sum_n", Func: exec.Sum, Arg: anyOf("n")},
		{Name: "distinct_op", Func: exec.CountDistinct, Arg: str("op")},
	}
	base := &exec.Aggregate{
		Input: &exec.Scan{},
		Keys:  []exec.Named{named("one", exec.Int(1)), named("user", anyOf("user")), named("tag", exec.Str("s"))},
		Aggs:  aggs,
	}
	topK := &exec.Sort{
		Input: base,
		By:    []exec.Order{{Column: "c", Desc: true}, {Column: "user"}},
		Limit: 10,
	}
	reference(rows, base, false).run(t, snap, base, 4, bounds)
	reference(rows, topK, true).run(t, snap, topK, 4, bounds)
}

func TestConstGroupKeysFastPaths(t *testing.T) {
	t.Parallel()
	t.Run("coded groups", func(t *testing.T) {
		docs := codedDocs(16000, 2800)
		rows := referenceRows(t, docs, "ts")
		tbl := codedTable(t, docs, 1024, []codedPart{{shared: true}})
		snap := tbl.Snapshot()
		defer snap.Release()

		if codes, _ := blockForms(t, snap, "acct"); codes == 0 {
			t.Fatal("test table did not store acct as part dictionary codes")
		}

		plan := &exec.Sort{
			Input: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{named("one", exec.Int(1)), named("acct", anyOf("acct"))},
				Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
			},
			By:    []exec.Order{{Column: "c", Desc: true}, {Column: "acct"}},
			Limit: 10,
		}
		check(t, snap, rows, plan, true, 4)
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4})
		if err != nil {
			t.Fatal(err)
		}
		if res.Stats.AggregatedByCode == 0 {
			t.Fatalf("expected coded groups fast path (AggregatedByCode > 0), got %+v", res.Stats)
		}
	})

	t.Run("part counts", func(t *testing.T) {
		docs := synthDocs(3000, 2)
		rows := referenceRows(t, docs, "ts")
		tbl := buildTable(t, docs, "ts", layout{name: "arrival", blockRows: 256, parts: 2})
		snap := tbl.Snapshot()
		defer snap.Release()

		plan := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys:  []exec.Named{named("one", exec.Int(1)), named("coll", anyOf("coll"))},
			Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 2)
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2})
		if err != nil {
			t.Fatal(err)
		}
		if res.Stats.CountedByIndex == 0 {
			t.Fatalf("expected Part.Counts fast path (CountedByIndex > 0), got %+v", res.Stats)
		}
	})

	t.Run("ordered aggregation", func(t *testing.T) {
		docs := synthDocs(4000, 5)
		rows := referenceRows(t, docs, "ts")
		tbl := buildTable(t, docs, "ts", layout{name: "ordered", blockRows: 128, parts: 2, sortKey: []string{"kind", "op", "coll", "user"}})
		snap := tbl.Snapshot()
		defer snap.Release()

		eq := func(path, v string) *exec.Expr { return exec.Eq(str(path), exec.Str(v)) }
		posts := exec.And(eq("kind", "commit"), eq("op", "create"), eq("coll", "feed.post"))
		absent := exec.And(eq("kind", "commit"), eq("op", "create"), eq("coll", "nope"))

		for _, c := range []struct {
			name   string
			plan   exec.Node
			sorted bool
		}{
			{
				name: "mixed const and sort key with top k",
				plan: &exec.Sort{
					Input: &exec.Aggregate{
						Input: &exec.Scan{Filter: posts},
						Keys:  []exec.Named{named("one", exec.Int(1)), named("user", anyOf("user"))},
						Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}, {Name: "sum_n", Func: exec.Sum, Arg: num("n")}},
					},
					By:    []exec.Order{{Column: "c", Desc: true}, {Column: "user"}},
					Limit: 8,
				},
				sorted: true,
			},
			{
				name: "const only with distinct non-empty",
				plan: &exec.Aggregate{
					Input: &exec.Scan{Filter: posts},
					Keys:  []exec.Named{named("one", exec.Int(1))},
					Aggs:  []exec.Agg{{Name: "users", Func: exec.CountDistinct, Arg: str("user")}, {Name: "c", Func: exec.Count}},
				},
			},
			{
				name: "const only with distinct empty",
				plan: &exec.Aggregate{
					Input: &exec.Scan{Filter: absent},
					Keys:  []exec.Named{named("one", exec.Int(1))},
					Aggs:  []exec.Agg{{Name: "users", Func: exec.CountDistinct, Arg: str("user")}, {Name: "c", Func: exec.Count}},
				},
			},
		} {
			t.Run(c.name, func(t *testing.T) {
				check(t, snap, rows, c.plan, c.sorted, 4)
				res, err := exec.Run(context.Background(), snap, c.plan, exec.Options{Workers: 4})
				if err != nil {
					t.Fatal(err)
				}
				if !res.Stats.Ordered {
					t.Fatalf("expected ordered aggregation (Ordered=true), got %+v", res.Stats)
				}
			})
		}
	})

	t.Run("byTime", func(t *testing.T) {
		docs := synthDocs(4000, 3)
		rows := referenceRows(t, docs, "ts")
		tbl := buildTable(t, docs, "ts", layout{name: "arrival", blockRows: 256, parts: 2})
		snap := tbl.Snapshot()
		defer snap.Release()

		const hour = int64(3_600_000_000_000)
		plan := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys:  []exec.Named{named("one", exec.Int(1)), named("bucket", exec.Bin(exec.Time(), exec.Int(hour)))},
			Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
		}
		check(t, snap, rows, plan, false, 2)
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2})
		if err != nil {
			t.Fatal(err)
		}
		if res.Stats.CountedByTime == 0 {
			t.Fatalf("expected byTime fast path (CountedByTime > 0), got %+v", res.Stats)
		}
	})

	t.Run("planLeast", func(t *testing.T) {
		docs := make([][]byte, 4000)
		for i := range docs {
			docs[i] = fmt.Appendf(nil, `{"ts":%d,"user":"u%03d"}`, 1_700_000_000_000_000+int64(i)*1_000_000, i%200)
		}
		rows := referenceRows(t, docs, "ts")
		tbl := buildTable(t, docs, "ts", layout{name: "arrival", blockRows: 64, parts: 1})
		snap := tbl.Snapshot()
		defer snap.Release()

		plan := &exec.Sort{
			Input: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{named("one", exec.Int(1)), named("user", anyOf("user"))},
				Aggs:  []exec.Agg{{Name: "first", Func: exec.Min, Arg: exec.Time()}},
			},
			By:    []exec.Order{{Column: "first"}, {Column: "user"}},
			Limit: 5,
		}
		check(t, snap, rows, plan, true, 2)
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2})
		if err != nil {
			t.Fatal(err)
		}
		if res.Stats.SkippedByTime == 0 {
			t.Fatalf("expected planLeast to skip blocks (SkippedByTime > 0), got %+v", res.Stats)
		}
	})

	t.Run("directoryCount", func(t *testing.T) {
		r := rand.New(rand.NewSource(23))
		docs := make([][]byte, 8192)
		for i := range docs {
			docs[i] = diffDoc(r, i, len(docs))
		}
		rows := referenceRows(t, docs, "ts")
		snap := diffStore(t, docs, nil, "asasasc", false, 4096)

		for _, word := range []string{"error", "absentwordxyz"} {
			plan := &exec.Aggregate{
				Input: &exec.Scan{Filter: exec.Match(anyOf("msg"), tokenfilter.Word(word).IgnoreCase())},
				Keys:  []exec.Named{named("one", exec.Int(1))},
				Aggs:  []exec.Agg{{Name: "c", Func: exec.Count}},
			}
			check(t, snap, rows, plan, false, 2)
			res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2})
			if err != nil {
				t.Fatal(err)
			}
			if word == "error" && res.Stats.CountedByDirectory == 0 {
				t.Fatalf("expected directoryCount fast path (CountedByDirectory > 0), got %+v", res.Stats)
			}
			if word == "absentwordxyz" && res.Rows != 0 {
				t.Fatalf("absent word with const key returned %d rows, want 0", res.Rows)
			}
		}
	})
}

func TestConstGroupKeysChartSeries(t *testing.T) {
	t.Parallel()
	var docs [][]byte
	for i := 0; i < 600; i++ {
		ts := 1_700_000_000_000_000 + int64(i)*1_000_000
		host := fmt.Sprintf("h%d", i%3)
		if i%6 == 0 {
			docs = append(docs, fmt.Appendf(nil, `{"ts":%d,"host":%q,"u":"u%d"}`, ts, host, i%17))
			continue
		}
		svc := fmt.Sprintf("svc-%02d", i%10)
		docs = append(docs, fmt.Appendf(nil, `{"ts":%d,"host":%q,"svc":%q,"u":"u%d"}`, ts, host, svc, i%17))
	}
	tbl := buildTable(t, docs, "ts", layout{name: "arrival", blockRows: 100, parts: 2})
	snap := tbl.Snapshot()
	defer snap.Release()

	t.Run("const row key with variable series uses Part.Counts", func(t *testing.T) {
		for _, useNull := range []bool{true, false} {
			plan := &exec.Sort{
				By: []exec.Order{{Column: "svc", NullsFirst: true}},
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys: []exec.Named{
						named("one", exec.Int(1)),
						named("svc", anyOf("svc")),
					},
					Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
					Chart: &exec.ChartSeries{
						SeriesKey: 1,
						ValueAgg:  0,
						Limit:     4,
						UseOther:  true,
						UseNull:   useNull,
						NullStr:   "NULL",
						OtherStr:  "OTHER",
						Format:    castStringFunc(t, ir.Any),
					},
				},
			}
			res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2})
			if err != nil {
				t.Fatalf("usenull=%v: %v", useNull, err)
			}
			if res.Stats.CountedByIndex == 0 {
				t.Fatalf("usenull=%v: expected Part.Counts fast path (CountedByIndex > 0), got %+v", useNull, res.Stats)
			}
			var total int64
			hasNull := false
			for i := 0; i < res.Rows; i++ {
				if v := res.Value(i, 0); v.Kind != vec.KindInt || v.Int != 1 {
					t.Fatalf("row %d col 0 = %v, want 1", i, v)
				}
				lbl := string(res.Value(i, 1).Bytes)
				if lbl == "NULL" {
					hasNull = true
				}
				total += res.Value(i, 2).Int
			}
			wantTotal := int64(600)
			if !useNull {
				wantTotal = 500
			}
			if total != wantTotal || hasNull != useNull {
				t.Fatalf("usenull=%v: total=%d hasNull=%v, want total=%d hasNull=%v", useNull, total, hasNull, wantTotal, useNull)
			}
		}
	})

	t.Run("const row key with variable series and distinct", func(t *testing.T) {
		plan := &exec.Sort{
			By: []exec.Order{{Column: "svc", NullsFirst: true}},
			Input: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{named("one", exec.Int(1)), named("svc", anyOf("svc"))},
				Aggs:  []exec.Agg{{Name: "dc", Func: exec.CountDistinct, Arg: str("u")}},
				Chart: &exec.ChartSeries{
					SeriesKey: 1,
					ValueAgg:  0,
					Limit:     3,
					UseOther:  true,
					UseNull:   false,
					NullStr:   "NULL",
					OtherStr:  "OTHER",
					Format:    castStringFunc(t, ir.Any),
				},
			},
		}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2})
		if err != nil {
			t.Fatal(err)
		}
		if res.Rows != 4 {
			t.Fatalf("got %d rows, want 4 (3 top + OTHER)", res.Rows)
		}
		for i := 0; i < res.Rows; i++ {
			if v := res.Value(i, 0); v.Kind != vec.KindInt || v.Int != 1 {
				t.Fatalf("row %d col 0 = %v, want 1", i, v)
			}
		}
	})

	t.Run("variable row key with const series", func(t *testing.T) {
		for _, c := range []struct {
			name      string
			series    *exec.Expr
			useNull   bool
			wantLabel string
			wantRows  int
			wantZero  bool
		}{
			{"int const", exec.Int(7), true, "7", 3, false},
			{"whole float preserves .0", exec.Float(1.0), true, "1.0", 3, false},
			{"string const", exec.Str("fixed"), true, "fixed", 3, false},
			{"null with usenull=true", &exec.Expr{Op: exec.OpLiteral}, true, "NULL", 3, false},
			{"null with usenull=false drops all", &exec.Expr{Op: exec.OpLiteral}, false, "", 0, true},
		} {
			t.Run(c.name, func(t *testing.T) {
				plan := &exec.Sort{
					By: []exec.Order{{Column: "host"}},
					Input: &exec.Aggregate{
						Input: &exec.Scan{},
						Keys:  []exec.Named{named("host", anyOf("host")), named("s", c.series)},
						Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
						Chart: &exec.ChartSeries{
							SeriesKey: 1,
							ValueAgg:  0,
							Limit:     1,
							UseOther:  true,
							UseNull:   c.useNull,
							NullStr:   "NULL",
							OtherStr:  "OTHER",
							Format:    castStringFunc(t, ir.Any),
						},
					},
				}
				res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2})
				if err != nil {
					t.Fatal(err)
				}
				if res.Rows != c.wantRows {
					t.Fatalf("got %d rows, want %d", res.Rows, c.wantRows)
				}
				if c.wantZero && res.Stats.Blocks != 0 {
					t.Fatalf("expected 0 scanned blocks for dropped const null series, got %d", res.Stats.Blocks)
				}
				var gotHosts []string
				for i := 0; i < res.Rows; i++ {
					gotHosts = append(gotHosts, string(res.Value(i, 0).Bytes))
					sVal := res.Value(i, 1)
					if sVal.Kind != vec.KindString || string(sVal.Bytes) != c.wantLabel {
						t.Fatalf("row %d series = %v, want %q", i, sVal, c.wantLabel)
					}
					if res.Value(i, 2).Int != 200 {
						t.Fatalf("row %d count = %d, want 200", i, res.Value(i, 2).Int)
					}
				}
				if c.wantRows > 0 && !slices.Equal(gotHosts, []string{"h0", "h1", "h2"}) {
					t.Fatalf("hosts = %v, want [h0 h1 h2]", gotHosts)
				}
			})
		}
	})

	t.Run("const series missing formatter returns ErrUnsupported", func(t *testing.T) {
		plan := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys:  []exec.Named{named("host", anyOf("host")), named("s", exec.Int(1))},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
			Chart: &exec.ChartSeries{SeriesKey: 1, ValueAgg: 0},
		}
		if _, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1}); !errors.Is(err, exec.ErrUnsupported) {
			t.Fatalf("err = %v, want ErrUnsupported", err)
		}
	})

	t.Run("both row and series keys constant", func(t *testing.T) {
		for _, c := range []struct {
			name     string
			filter   *exec.Expr
			wantRows int
		}{
			{"non-empty", nil, 1},
			{"empty", exec.Eq(str("host"), exec.Str("nope")), 0},
		} {
			t.Run(c.name, func(t *testing.T) {
				plan := &exec.Aggregate{
					Input: &exec.Scan{Filter: c.filter},
					Keys:  []exec.Named{named("r", exec.Int(1)), named("s", exec.Float(2.0))},
					Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
					Chart: &exec.ChartSeries{
						SeriesKey: 1,
						ValueAgg:  0,
						UseNull:   true,
						NullStr:   "NULL",
						Format:    castStringFunc(t, ir.Any),
					},
				}
				res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2})
				if err != nil {
					t.Fatal(err)
				}
				if res.Rows != c.wantRows {
					t.Fatalf("got %d rows, want %d", res.Rows, c.wantRows)
				}
				if c.wantRows == 1 {
					if res.Value(0, 0).Int != 1 || string(res.Value(0, 1).Bytes) != "2.0" || res.Value(0, 2).Int != 600 {
						t.Fatalf("got row %v, want [1 \"2.0\" 600]", res.Row(0, nil))
					}
				}
			})
		}
	})
}
