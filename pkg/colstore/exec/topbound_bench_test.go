package exec

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildBenchTopNSnapshot(b *testing.B, blocks, rowsPerBlock int) *colstore.Snapshot {
	b.Helper()
	rng := rand.New(rand.NewPCG(105, 42))
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{Dictionary: true})
	var ts int64 = 1_700_000_000_000_000_000
	for blk := 0; blk < blocks; blk++ {
		batch := shred.NewBatch(shred.Options{})
		times := make([]int64, rowsPerBlock)
		for r := 0; r < rowsPerBlock; r++ {
			sev := int64(5 + rng.IntN(13)) // 5..17
			if blk < 2 && r%32 == 0 {
				sev = 21
			}
			lat := 1.0 + rng.Float64()*50.0
			if blk < 2 && r%32 == 0 {
				lat = 900.0 + float64(r)
			}
			svc := fmt.Sprintf("svc-%02d", blk%8)
			rkey := fmt.Sprintf("3lb%05d%05d", blk, r)
			trace := fmt.Sprintf("tr-%016x", rng.Uint64())
			body := fmt.Sprintf("event blk=%d row=%d trace=%016x", blk, r, rng.Uint64())
			batch.Col("sev", vec.KindInt).AppendInt(r, sev)
			batch.Col("lat", vec.KindFloat).AppendFloat(r, lat)
			batch.Col("svc", vec.KindString).AppendBytes(r, []byte(svc))
			batch.Col("rkey", vec.KindString).AppendBytes(r, []byte(rkey))
			batch.Col("trace", vec.KindString).AppendBytes(r, []byte(trace))
			batch.Col("body", vec.KindString).AppendBytes(r, []byte(body))
			times[r] = ts
			ts += 1_000_000
		}
		batch.AppendRows(times, 0)
		if err := w.WriteBatch(batch); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	p, err := part.Open(bytes.Clone(buf.Bytes()))
	if err != nil {
		b.Fatal(err)
	}
	tbl := colstore.NewTable()
	b.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		b.Fatal(err)
	}
	snap := tbl.Snapshot()
	b.Cleanup(snap.Release)

	return snap
}

func BenchmarkSkipByTopBound(b *testing.B) {
	snap := buildBenchTopNSnapshot(b, 8, 1024)
	p := snap.Parts()[0].Part
	var blk part.Block
	if err := p.OpenBlock(4, &blk); err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		col   string
		kind  vec.Kind
		worst Value
	}{
		{"IntSkip", "sev", vec.KindInt, Value{Kind: vec.KindInt, Int: 21}},
		{"IntAnySkip", "sev", KindAny, Value{Kind: vec.KindInt, Int: 21}},
		{"FloatSkip", "lat", vec.KindFloat, Value{Kind: vec.KindFloat, Float: 900.0}},
		{"StringSkip", "rkey", vec.KindString, Value{Kind: vec.KindString, Bytes: []byte("3lb0000700000")}},
		{"StringAnySkip", "rkey", KindAny, Value{Kind: vec.KindString, Bytes: []byte("3lb0000700000")}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			plan := &Sort{
				Input: &Project{
					Input: &Scan{},
					Exprs: []Named{
						{Name: tc.col, Expr: Col(tc.col, tc.kind)},
						{Name: "body", Expr: Col("body", KindAny)},
					},
				},
				By:    []Order{{Column: tc.col, Desc: true}},
				Limit: 100,
			}
			q, err := compile(snap, plan)
			if err != nil {
				b.Fatal(err)
			}
			x := &execution{q: q, ords: map[uint64]int{p.CacheID(): 0}, rowTop: newRowTopState(q)}
			x.rowTop.snap.Store(newTopBoundSnap(tc.worst, 1<<16, false))
			w := newWorker(x)
			defer w.release()
			w.open(p, &blk)

			b.ReportAllocs()
			b.ResetTimer()
			skipped := 0
			for b.Loop() {
				skip, err := x.skipByTopBound(w)
				if err != nil {
					b.Fatal(err)
				}
				if skip {
					skipped++
				}
			}
			if skipped == 0 {
				b.Fatal("expected block to be skipped")
			}
		})
	}
}

func BenchmarkFilterByTopBound(b *testing.B) {
	const rows = 16384
	rng := rand.New(rand.NewPCG(105, 777))
	var buf bytes.Buffer
	wtr := part.NewWriter(&buf, part.Options{})
	batch := shred.NewBatch(shred.Options{})
	times := make([]int64, rows)
	for r := 0; r < rows; r++ {
		batch.Col("sev", vec.KindInt).AppendInt(r, int64(rng.IntN(1000)))
		batch.Col("lat", vec.KindFloat).AppendFloat(r, rng.Float64()*1000.0)
		batch.Col("dict_s", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("k%03d", rng.IntN(200))))
		batch.Col("flat_s", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("tr-%016x", rng.Uint64())))
		times[r] = int64(r)
	}
	batch.AppendRows(times, 0)
	if err := wtr.WriteBatch(batch); err != nil {
		b.Fatal(err)
	}
	if err := wtr.Close(); err != nil {
		b.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		b.Fatal(err)
	}
	tbl := colstore.NewTable()
	defer tbl.Close()
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		b.Fatal(err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()
	var blk part.Block
	if err := p.OpenBlock(0, &blk); err != nil {
		b.Fatal(err)
	}

	sel := make([]uint32, 0, rows/4)
	for r := 0; r < rows; r += 4 {
		sel = append(sel, uint32(r))
	}

	for _, tc := range []struct {
		name  string
		col   string
		kind  vec.Kind
		worst Value
		idx   []uint32
	}{
		{"IntDense1pct", "sev", vec.KindInt, Value{Kind: vec.KindInt, Int: 990}, nil},
		{"IntDense10pct", "sev", vec.KindInt, Value{Kind: vec.KindInt, Int: 900}, nil},
		{"IntIndexed1pct", "sev", vec.KindInt, Value{Kind: vec.KindInt, Int: 990}, sel},
		{"FloatDense1pct", "lat", vec.KindFloat, Value{Kind: vec.KindFloat, Float: 990.0}, nil},
		{"FloatIndexed1pct", "lat", vec.KindFloat, Value{Kind: vec.KindFloat, Float: 990.0}, sel},
		{"StringDictDense1pct", "dict_s", vec.KindString, Value{Kind: vec.KindString, Bytes: []byte("k198")}, nil},
		{"StringFlatDense1pct", "flat_s", vec.KindString, Value{Kind: vec.KindString, Bytes: []byte("tr-fd00000000000000")}, nil},
		{"StringFlatIndexed1pct", "flat_s", vec.KindString, Value{Kind: vec.KindString, Bytes: []byte("tr-fd00000000000000")}, sel},
	} {
		b.Run(tc.name, func(b *testing.B) {
			plan := &Sort{
				Input: &Project{
					Input: &Scan{},
					Exprs: []Named{{Name: tc.col, Expr: Col(tc.col, tc.kind)}},
				},
				By:    []Order{{Column: tc.col, Desc: true}},
				Limit: 100,
			}
			q, err := compile(snap, plan)
			if err != nil {
				b.Fatal(err)
			}
			x := &execution{q: q, ords: map[uint64]int{p.CacheID(): 0}, rowTop: newRowTopState(q)}
			x.rowTop.snap.Store(newTopBoundSnap(tc.worst, 1<<44, false))
			w := newWorker(x)
			defer w.release()
			w.open(p, &blk)
			// Pre-decode so the benchmark isolates the mask + index extraction.
			if _, err := w.column(q.rowTop.path, tc.kind); err != nil {
				b.Fatal(err)
			}
			n := rows
			if tc.idx != nil {
				n = len(tc.idx)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, _, _, err := w.filterByTopBound(n, tc.idx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkTopNBoundScan(b *testing.B) {
	snap := buildBenchTopNSnapshot(b, 64, 4096)
	ctx := context.Background()
	cases := []struct {
		name string
		plan Node
	}{
		{
			name: "IntDescHead100",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{},
					Exprs: []Named{
						{Name: "_time", Expr: Time()},
						{Name: "svc", Expr: Col("svc", KindAny)},
						{Name: "sev", Expr: Col("sev", KindAny)},
						{Name: "body", Expr: Col("body", KindAny)},
					},
				},
				By:    []Order{{Column: "sev", Desc: true}},
				Limit: 100,
			},
		},
		{
			name: "FilteredIntDescHead10",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{Filter: Ge(Col("sev", KindAny), Int(9))},
					Exprs: []Named{
						{Name: "_time", Expr: Time()},
						{Name: "svc", Expr: Col("svc", KindAny)},
						{Name: "sev", Expr: Col("sev", KindAny)},
						{Name: "body", Expr: Col("body", KindAny)},
					},
				},
				By:    []Order{{Column: "sev", Desc: true}},
				Limit: 10,
			},
		},
		{
			name: "FloatDescHead100",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{},
					Exprs: []Named{
						{Name: "_time", Expr: Time()},
						{Name: "lat", Expr: Col("lat", KindAny)},
						{Name: "body", Expr: Col("body", KindAny)},
					},
				},
				By:    []Order{{Column: "lat", Desc: true}},
				Limit: 100,
			},
		},
		{
			name: "StringDescHead100",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{},
					Exprs: []Named{
						{Name: "_time", Expr: Time()},
						{Name: "rkey", Expr: Col("rkey", KindAny)},
						{Name: "body", Expr: Col("body", KindAny)},
					},
				},
				By:    []Order{{Column: "rkey", Desc: true}},
				Limit: 100,
			},
		},
		{
			name: "RandomStringDescHead100",
			plan: &Sort{
				Input: &Project{
					Input: &Scan{},
					Exprs: []Named{
						{Name: "_time", Expr: Time()},
						{Name: "trace", Expr: Col("trace", KindAny)},
						{Name: "body", Expr: Col("body", KindAny)},
					},
				},
				By:    []Order{{Column: "trace", Desc: true}},
				Limit: 100,
			},
		},
	}

	for _, tc := range cases {
		b.Run(tc.name+"/BoundOn", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := Run(ctx, snap, tc.plan, Options{Workers: 4, Forgetful: true}); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(tc.name+"/BoundOff", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := RunNoRowTop(ctx, snap, tc.plan, Options{Workers: 4, Forgetful: true}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkLexicalStringTopBound(b *testing.B) {
	const (
		blocks       = 64
		rowsPerBlock = 16384
	)
	rng := rand.New(rand.NewPCG(26, 100))
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{Dictionary: true})
	var ts int64 = 1_700_000_000_000_000_000
	for blk := 0; blk < blocks; blk++ {
		batch := shred.NewBatch(shred.Options{})
		times := make([]int64, rowsPerBlock)
		for r := 0; r < rowsPerBlock; r++ {
			var phrase string
			switch {
			case blk == 0 && r < 20:
				if r%2 == 0 {
					phrase = fmt.Sprintf("'exis-%02d", r)
				} else {
					phrase = fmt.Sprintf("%d", -10+r)
				}
			case r%5 != 0:
				phrase = ""
			case r%250 == 0:
				// Numeric string present in every block so !ref.NonNumeric().
				phrase = fmt.Sprintf("%d", 2000+blk*10+rng.IntN(50))
			default:
				phrase = fmt.Sprintf("query-%03d-%03d", blk, rng.IntN(200))
			}
			batch.Col("phrase", vec.KindString).AppendBytes(r, []byte(phrase))
			times[r] = ts
			ts += 1_000_000
		}
		batch.AppendRows(times, 0)
		if err := w.WriteBatch(batch); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	p, err := part.Open(bytes.Clone(buf.Bytes()))
	if err != nil {
		b.Fatal(err)
	}
	tbl := colstore.NewTable()
	b.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		b.Fatal(err)
	}
	snap := tbl.Snapshot()
	b.Cleanup(snap.Release)

	ctx := context.Background()
	cases := []struct {
		name    string
		lexical bool
	}{
		{"SQL_Lexical", true},
		{"PPL_Mixed", false},
	}
	for _, tc := range cases {
		plan := &Sort{
			Input: &Project{
				Input: &Scan{Filter: Ne(Col("phrase", KindAny), Str(""))},
				Exprs: []Named{{Name: "phrase", Expr: Col("phrase", KindAny)}},
			},
			By:    []Order{{Column: "phrase", Lexical: tc.lexical}},
			Limit: 10,
		}
		b.Run(tc.name+"/BoundOff", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := RunNoRowTop(ctx, snap, plan, Options{Workers: 4, Forgetful: true}); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(tc.name+"/BoundOn", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				res, err := Run(ctx, snap, plan, Options{Workers: 4, Forgetful: true})
				if err != nil {
					b.Fatal(err)
				}
				if res.Stats.SkippedByStats == 0 {
					b.Fatal("expected blocks skipped by top bound")
				}
			}
		})
	}
}
