package exec

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildBenchPart(tb testing.TB, numBlocks, blockRows int, shared bool, docFn func(blk, row int) string) (*part.Part, *colstore.Snapshot) {
	tb.Helper()
	var buf bytes.Buffer
	opts := part.Options{Dictionary: shared}
	w := part.NewWriter(&buf, opts)
	if shared {
		all := shred.NewBatch(shred.Options{TimeField: "ts"})
		for blk := range numBlocks {
			for row := range blockRows {
				if err := all.AddJSON([]byte(docFn(blk, row)), 0); err != nil {
					tb.Fatal(err)
				}
			}
		}
		w.Share([]shred.Run{{Batch: all, From: 0, To: all.Rows}})
		block := shred.NewBatch(shred.Options{})
		for off := 0; off < all.Rows; off += blockRows {
			block.Reset()
			all.CopyRows(block, off, min(off+blockRows, all.Rows))
			if err := w.WriteBatch(block); err != nil {
				tb.Fatal(err)
			}
		}
	} else {
		block := shred.NewBatch(shred.Options{TimeField: "ts"})
		for blk := range numBlocks {
			block.Reset()
			for row := range blockRows {
				if err := block.AddJSON([]byte(docFn(blk, row)), 0); err != nil {
					tb.Fatal(err)
				}
			}
			if err := w.WriteBatch(block); err != nil {
				tb.Fatal(err)
			}
		}
	}
	if err := w.Close(); err != nil {
		tb.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		tb.Fatal(err)
	}
	tbl := colstore.NewTable()
	tb.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		tb.Fatal(err)
	}
	snap := tbl.Snapshot()
	tb.Cleanup(snap.Release)

	return p, snap
}

func BenchmarkEvalBlockSettled(b *testing.B) {
	const blockRows = 16384
	p, snap := buildBenchPart(b, 1, blockRows, false, func(_, row int) string {
		pfx := "aaa"
		if row&1 == 1 {
			pfx = "zzz"
		}

		return fmt.Sprintf(`{"ts":%d,"sev":%d,"svc":"checkout-api","body":"%s request handled ok status %d"}`,
			1_700_000_000_000_000+int64(row)*1000, 1+(row%24), pfx, row%100)
	})

	cases := []struct {
		name   string
		filter *Expr
	}{
		{"int_gt_all", Gt(&Expr{Op: OpColumn, Path: "sev", Kind: vec.KindInt}, Int(0))},
		{"str_ne_empty_const", Ne(&Expr{Op: OpColumn, Path: "svc", Kind: vec.KindString}, Str(""))},
		{"not_match_token_ruled_out", Not(Match(&Expr{Op: OpColumn, Path: "body", Kind: vec.KindString}, tokenfilter.Word("cache")))},
		{"str_ne_token_ruled_out", Ne(&Expr{Op: OpColumn, Path: "body", Kind: vec.KindString}, Str("cache_miss_rare"))},
	}

	var blk part.Block
	if err := p.OpenBlock(0, &blk); err != nil {
		b.Fatal(err)
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			q, err := compile(snap, &Aggregate{Input: &Scan{Filter: tc.filter}, Aggs: []Agg{{Name: "n", Func: Count}}})
			if err != nil {
				b.Fatal(err)
			}
			x := &execution{q: q}
			wk := newWorker(x)
			defer wk.release()

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				wk.open(p, &blk)
				v, _, err := wk.evalBlock()
				if err != nil || v == none {
					b.Fatalf("evalBlock = (%v, %v)", v, err)
				}
			}
		})
	}
}

func makeBenchDictColumn(dictSize, rows int) vec.Column {
	rng := rand.New(rand.NewPCG(42, uint64(dictSize)))
	var data []byte
	offsets := make([]uint32, 0, dictSize+1)
	for i := range dictSize {
		offsets = append(offsets, uint32(len(data)))
		if dictSize == 1 {
			// All-empty single-entry dictionary (like ScopeName == "").
		} else {
			data = fmt.Appendf(data, "val-%06d-trace", i)
		}
	}
	offsets = append(offsets, uint32(len(data)))
	c := vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Dict,
		Rows:    rows,
		Offsets: offsets,
		Data:    data,
	}
	if dictSize <= 256 {
		c.Codes8 = make([]uint8, rows)
		for i := range rows {
			c.Codes8[i] = uint8(rng.IntN(dictSize))
		}
	} else {
		c.Codes16 = make([]uint16, rows)
		for i := range rows {
			c.Codes16[i] = uint16(rng.IntN(dictSize))
		}
	}

	return c
}

func BenchmarkEvalDict(b *testing.B) {
	const rows = 16384
	q := &query{depth: 4}
	x := &execution{q: q}
	wk := newWorker(x)
	defer wk.release()
	wk.rows = rows

	for _, dictSize := range []int{1, 16, 64, 256, 4096} {
		col := makeBenchDictColumn(dictSize, rows)
		mid := dictSize / 2
		target := col.DictValue(mid)

		preds := []struct {
			name string
			p    *pred
		}{
			{"OpNe", &pred{kind: predStr, op: OpNe, lit: Str(string(target)).Value}},
			{"OpGe", &pred{kind: predStr, op: OpGe, lit: Str(string(target)).Value}},
			{"OpLt", &pred{kind: predStr, op: OpLt, lit: Str(string(target)).Value}},
			{"OpMatch", &pred{kind: predStr, op: OpMatch, pat: tokenfilter.Substring("000001")}},
		}
		for _, pc := range preds {
			b.Run(fmt.Sprintf("%s/dict=%d", pc.name, dictSize), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					_ = wk.evalDict(pc.p, &col, 0)
				}
			})
		}
	}
}

func makeSharedDictPart(tb testing.TB, dictSize, numBlocks, blockRows int) (*part.Part, *colstore.Snapshot) {
	tb.Helper()
	rng := rand.New(rand.NewPCG(7, uint64(dictSize)))
	const alpha = "0123456789abcdefghijklmnopqrstuvwxyz"
	vals := make([]string, dictSize)
	for i := range dictSize {
		if dictSize <= 256 {
			// Incompressible uniform-length strings ensure shared part dictionary beats
			// per-block dictionaries while total < 16384 stays below sharedTrialValues.
			buf := make([]byte, 180)
			for j := range buf {
				buf[j] = alpha[rng.IntN(len(alpha))]
			}
			vals[i] = fmt.Sprintf("did:plc:%08x%s", i, buf)
		} else {
			vals[i] = fmt.Sprintf("did:plc:%08x%08x", i, rng.Uint32())
		}
	}
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{Dictionary: true, NoTokenFilter: true})
	all := shred.NewBatch(shred.Options{TimeField: "ts"})
	rowIdx := 0
	for range numBlocks {
		for range blockRows {
			v := vals[rowIdx%dictSize]
			if rowIdx >= dictSize {
				v = vals[rng.IntN(dictSize)]
			}
			doc := fmt.Sprintf(`{"ts":%d,"acct":%q}`, 1_700_000_000_000_000+int64(rowIdx)*1000, v)
			if err := all.AddJSON([]byte(doc), 0); err != nil {
				tb.Fatal(err)
			}
			rowIdx++
		}
	}
	w.Share([]shred.Run{{Batch: all, From: 0, To: all.Rows}})
	block := shred.NewBatch(shred.Options{})
	for off := 0; off < all.Rows; off += blockRows {
		block.Reset()
		all.CopyRows(block, off, min(off+blockRows, all.Rows))
		if err := w.WriteBatch(block); err != nil {
			tb.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		tb.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		tb.Fatal(err)
	}
	tbl := colstore.NewTable()
	tb.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		tb.Fatal(err)
	}
	snap := tbl.Snapshot()
	tb.Cleanup(snap.Release)

	return p, snap
}

func BenchmarkEvalCodes(b *testing.B) {
	for _, tc := range []struct {
		name      string
		dictSize  int
		numBlocks int
		blockRows int
	}{
		{"dict=15", 15, 15, 1024},
		{"dict=64", 64, 15, 1024},
		{"dict=256", 256, 15, 1024},
		{"dict=4096", 4096, 4, 16384},
		{"dict=65536", 65536, 16, 16384},
		{"dict=100000", 100000, 24, 16384},
	} {
		p, snap := makeSharedDictPart(b, tc.dictSize, tc.numBlocks, tc.blockRows)
		pid, ok := p.PathID("acct")
		if !ok {
			b.Fatalf("missing acct path")
		}
		d, hasDict := p.Dictionary(pid)
		if !hasDict {
			b.Fatalf("%s: writer did not produce a shared part dictionary", tc.name)
		}
		midVal, err := d.Value(nil, uint32(d.Len()/2))
		if err != nil {
			b.Fatal(err)
		}
		var blk part.Block
		if err := p.OpenBlock(0, &blk); err != nil {
			b.Fatal(err)
		}
		ref, ok := blk.Column(pid, vec.KindString)
		if !ok || !ref.Shared() {
			b.Fatalf("%s: block 0 acct not shared", tc.name)
		}

		preds := []struct {
			name   string
			filter *Expr
		}{
			{"OpMatch", Match(&Expr{Op: OpColumn, Path: "acct", Kind: vec.KindString}, tokenfilter.Substring("0000"))},
			{"OpMatchMixed", Match(&Expr{Op: OpColumn, Path: "acct", Kind: vec.KindString}, tokenfilter.Substring("00000001"))},
			{"OpNe", Ne(&Expr{Op: OpColumn, Path: "acct", Kind: vec.KindString}, Str(string(midVal)))},
			{"OpGe", Ge(&Expr{Op: OpColumn, Path: "acct", Kind: vec.KindString}, Str(string(midVal)))},
		}

		for _, pc := range preds {
			b.Run(tc.name+"/"+pc.name, func(b *testing.B) {
				q, err := compile(snap, &Aggregate{Input: &Scan{Filter: pc.filter}, Aggs: []Agg{{Name: "n", Func: Count}}})
				if err != nil {
					b.Fatal(err)
				}
				x := &execution{q: q}
				defer x.release()
				wk := newWorker(x)
				defer wk.release()
				// Warm up verdicts across all blocks so we measure steady-state evalCodes.
				for bi := range p.NumBlocks() {
					var btmp part.Block
					if err := p.OpenBlock(bi, &btmp); err != nil {
						b.Fatal(err)
					}
					wk.open(p, &btmp)
					r2, _ := btmp.Column(pid, vec.KindString)
					if _, err := wk.evalCodes(q.filter, d, r2, 0); err != nil {
						b.Fatal(err)
					}
				}
				wk.open(p, &blk)
				// Pre-decode rowCodes once so we isolate evalCodes verdict evaluation.
				if _, _, err := wk.rowCodes(q.filter.path, ref, d); err != nil {
					b.Fatal(err)
				}

				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					if _, err := wk.evalCodes(q.filter, d, ref, 0); err != nil {
						b.Fatal(err)
					}
				}
			})
		}

		// Also benchmark anyCodes for OpMatchAny on this shared dictionary.
		b.Run(tc.name+"/anyCodes", func(b *testing.B) {
			filter := MatchAny(tokenfilter.Substring("0000"))
			q, err := compile(snap, &Aggregate{Input: &Scan{Filter: filter}, Aggs: []Agg{{Name: "n", Func: Count}}})
			if err != nil {
				b.Fatal(err)
			}
			x := &execution{q: q}
			defer x.release()
			wk := newWorker(x)
			defer wk.release()
			m := make([]uint8, tc.blockRows)
			for bi := range p.NumBlocks() {
				var btmp part.Block
				if err := p.OpenBlock(bi, &btmp); err != nil {
					b.Fatal(err)
				}
				wk.open(p, &btmp)
				r2, _ := btmp.Column(pid, vec.KindString)
				if _, err := wk.anyCodes(q.filter, r2, m[:btmp.Rows]); err != nil {
					b.Fatal(err)
				}
			}
			wk.open(p, &blk)

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				clear(m[:blk.Rows])
				if _, err := wk.anyCodes(q.filter, ref, m[:blk.Rows]); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
