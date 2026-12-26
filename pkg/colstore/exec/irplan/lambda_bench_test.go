package irplan_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ppl"
	"github.com/lynxbase/lynxdb/pkg/sql"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type benchLambdaRow struct {
	nums      exec.Value
	tags      exec.Value
	events    exec.Value
	threshold exec.Value
}

func (r *benchLambdaRow) Field(path string) exec.Value {
	switch path {
	case "nums":
		return r.nums
	case "tags":
		return r.tags
	case "events":
		return r.events
	case "threshold":
		return r.threshold
	default:
		return exec.Value{}
	}
}

func (r *benchLambdaRow) Values(fn func(exec.Value) bool) {
	if !fn(r.nums) || !fn(r.tags) || !fn(r.events) {
		return
	}
	fn(r.threshold)
}

func buildBenchLambdaRow() *benchLambdaRow {
	var nb []byte
	nb, mark := variant.BeginArray(nb)
	for i := int64(0); i < 16; i++ {
		nb = variant.AppendInt(nb, (i*17)%100)
	}
	nb = variant.End(nb, mark)

	tagSamples := []string{
		"env:prod", "region:us-east-1", "svc:checkout", "err_timeout",
		"host:node-07", "tier:critical", "err_conn_reset", "az:use1-a",
		"version:v2.14.0", "protocol:grpc", "err_upstream_503", "retry:2",
	}
	var tb []byte
	tb, mark = variant.BeginArray(tb)
	for _, s := range tagSamples {
		tb = variant.AppendStr(tb, s)
	}
	tb = variant.End(tb, mark)

	var eb []byte
	eb, mark = variant.BeginArray(eb)
	for i := 0; i < 8; i++ {
		name := "rpc.call"
		status := int64(200)
		if i == 5 {
			name = "exception"
			status = 503
		} else if i == 2 {
			status = 500
		}
		var ob []byte
		ob, omark := variant.BeginObject(ob)
		ob = variant.AppendKeyStr(ob, "duration_ms")
		ob = variant.AppendFloat(ob, float64(i+1)*12.5)
		ob = variant.AppendKeyStr(ob, "name")
		ob = variant.AppendStr(ob, name)
		ob = variant.AppendKeyStr(ob, "status")
		ob = variant.AppendInt(ob, status)
		ob = variant.End(ob, omark)
		eb = append(eb, ob...)
	}
	eb = variant.End(eb, mark)

	return &benchLambdaRow{
		nums:      exec.Value{Kind: vec.KindVariant, Bytes: nb},
		tags:      exec.Value{Kind: vec.KindVariant, Bytes: tb},
		events:    exec.Value{Kind: vec.KindVariant, Bytes: eb},
		threshold: exec.Value{Kind: vec.KindInt, Int: 50},
	}
}

func compilePPLComputedExpr(b *testing.B, exprText string) *exec.RowExpr {
	b.Helper()
	res, err := ppl.Compile("source=logs | eval out = " + exprText)
	if err != nil {
		b.Fatalf("ppl.Compile(%q): %v", exprText, err)
	}
	comp, ok := res.Plan.Root.(*ir.Compute)
	if !ok || len(comp.Assigns) == 0 {
		b.Fatalf("unexpected root %T for %q", res.Plan.Root, exprText)
	}
	ee, err := irplan.Expr(comp.Assigns[0].Expr, irplan.Options{Now: time.Unix(1_700_000_000, 0)})
	if err != nil {
		b.Fatalf("irplan.Expr(%q): %v", exprText, err)
	}
	return exec.NewRowExpr(ee)
}

func BenchmarkLambdaRow(b *testing.B) {
	row := buildBenchLambdaRow()
	cases := []struct {
		name string
		expr string
	}{
		{"ForallNums", `forall(nums, x -> x >= 0)`},
		{"FilterNumsClosure", `filter(nums, x -> x > threshold)`},
		{"TransformNumsIndexed", `transform(nums, (x, i) -> x * 2 + i)`},
		{"ReduceNums", `reduce(nums, 0, (acc, x) -> acc + x)`},
		{"FilterStrings", `filter(tags, t -> like(t, 'err_%'))`},
		{"TransformStrings", `transform(tags, t -> concat('svc:', t))`},
		{"ReduceStrings", `reduce(tags, '', (acc, t) -> concat(acc, ',', t))`},
		{"ExistsObjects", `exists(events, e -> json_extract(e, '$.name') = 'exception')`},
		{"FilterObjects", `filter(events, e -> cast(json_extract(e, '$.status') as int) >= 500)`},
		{"TransformObjects", `transform(events, e -> json_extract(e, '$.name'))`},
		{"ReduceObjects", `reduce(events, 0.0, (acc, e) -> acc + cast(json_extract(e, '$.duration_ms') as float))`},
	}

	var sink exec.Value
	for _, tc := range cases {
		re := compilePPLComputedExpr(b, tc.expr)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				sink = re.Value(row)
			}
		})
	}
	_ = sink
}

func buildBenchLambdaSnapshot(tb testing.TB, nRows int) *colstore.Snapshot {
	tb.Helper()
	base := time.Unix(1_700_000_000, 0)
	batch := shred.NewBatch(shred.Options{})
	for i := 0; i < nRows; i++ {
		ts := base.Add(time.Duration(i) * time.Millisecond).UnixNano()
		thresh := 30 + (i % 40)
		var doc string
		if i%4 == 0 {
			// Dense trace row with nested events array and numeric latencies.
			evName := "rpc.ok"
			st := 200
			if i%12 == 0 {
				evName = "exception"
				st = 503
			}
			doc = fmt.Sprintf(
				`{"id":%d,"threshold":%d,"nums":[10,25,40,55,70,85,15,95],"tags":["env:prod","svc:api","err_%d"],"events":[{"name":"auth","status":200,"duration_ms":4.5},{"name":"db.query","status":200,"duration_ms":18.2},{"name":%q,"status":%d,"duration_ms":142.7}]}`,
				i, thresh, i%5, evName, st,
			)
		} else {
			// Sparse log row without events array (75% of rows, realistic mixed OTel table).
			doc = fmt.Sprintf(
				`{"id":%d,"threshold":%d,"nums":[5,15,35,65,20,80],"tags":["env:prod","svc:worker"]}`,
				i, thresh,
			)
		}
		if err := batch.AddJSON([]byte(doc), ts); err != nil {
			tb.Fatal(err)
		}
	}
	var buf bytes.Buffer
	pw := part.NewWriter(&buf, part.Options{})
	if err := pw.WriteBatch(batch); err != nil {
		tb.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		tb.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		tb.Fatal(err)
	}
	tbl := colstore.NewTable()
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(tbl.Close)
	snap := tbl.Snapshot()
	tb.Cleanup(snap.Release)
	return snap
}

func BenchmarkLambdaColumnar(b *testing.B) {
	snap := buildBenchLambdaSnapshot(b, 2000)
	now := time.Unix(1_700_010_000, 0)
	queries := []struct {
		name string
		ppl  string
	}{
		{"WhereExistsObjects", `source=logs | where exists(events, e -> json_extract(e, '$.name') = 'exception') | stats count()`},
		{"ProjectTransformObjects", `source=logs | eval names = transform(events, e -> json_extract(e, '$.name')) | fields names`},
		{"ProjectFilterNumsClosure", `source=logs | eval hi = filter(nums, x -> x > threshold) | fields hi`},
		{"StatsReduceObjects", `source=logs | eval tot = reduce(events, 0.0, (acc, e) -> acc + cast(json_extract(e, '$.duration_ms') as float)) | stats sum(tot)`},
	}

	ctx := context.Background()
	for _, tc := range queries {
		compiled, err := ppl.Compile(tc.ppl)
		if err != nil {
			b.Fatalf("compile %s: %v", tc.name, err)
		}
		plan, err := irplan.Plan(compiled.Plan, irplan.Options{Now: now})
		if err != nil {
			b.Fatalf("plan %s: %v", tc.name, err)
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				res, err := exec.Run(ctx, snap, plan, exec.Options{Workers: 1})
				if err != nil {
					b.Fatal(err)
				}
				if res.Rows == 0 {
					b.Fatal("empty result")
				}
			}
		})
	}
}

func compileSQLComputedExpr(b *testing.B, exprText string) *exec.RowExpr {
	b.Helper()
	res, err := sql.Compile("SELECT " + exprText + " AS out FROM logs")
	if err != nil {
		b.Fatalf("sql.Compile(%q): %v", exprText, err)
	}
	proj, ok := res.Plan.Root.(*ir.Project)
	if !ok {
		b.Fatalf("unexpected SQL root %T for %q", res.Plan.Root, exprText)
	}
	comp, ok := proj.Input.(*ir.Compute)
	if !ok || len(comp.Assigns) == 0 {
		b.Fatalf("no Compute node in SQL plan for %q", exprText)
	}
	ee, err := irplan.Expr(comp.Assigns[0].Expr, irplan.Options{Now: time.Unix(1_700_000_000, 0)})
	if err != nil {
		b.Fatalf("irplan.Expr(%q): %v", exprText, err)
	}
	return exec.NewRowExpr(ee)
}

func BenchmarkLambdaSQLNative(b *testing.B) {
	row := buildBenchLambdaRow()
	cases := []struct {
		name string
		expr string
	}{
		{"CountObjects", `array_count(events, e -> (e->>'status')::INT >= 500)`},
		{"FirstObjects", `array_first(events, e -> e.name = 'exception')`},
		{"FirstIndexObjects", `array_first_index(events, e -> e.name = 'exception')`},
		{"SortByObjectsDesc", `array_sort_by(events, e -> (e->>'duration_ms')::FLOAT, true)`},
	}

	var sink exec.Value
	for _, tc := range cases {
		re := compileSQLComputedExpr(b, tc.expr)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				sink = re.Value(row)
			}
		})
	}
	_ = sink
}
