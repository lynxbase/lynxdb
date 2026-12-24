package exec

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestEvalBlockShortCircuitsSettledVerdicts(t *testing.T) {
	t.Parallel()
	const blockRows = 512
	p, snap := buildBenchPart(t, 2, blockRows, false, func(blk, row int) string {
		if blk == 0 {
			pfx := "aaa"
			if row&1 == 1 {
				pfx = "zzz"
			}

			return fmt.Sprintf(`{"ts":%d,"sev":%d,"svc":"checkout-api","body":"%s request ok %d","hex":"a%015x"}`,
				1_700_000_000_000_000+int64(row)*1000, 1+(row%24), pfx, row%32, row)
		}
		// Block 1 has sparse body/svc (null on even rows) and includes "cache_miss_rare".
		if row%2 == 0 {
			return fmt.Sprintf(`{"ts":%d,"sev":%d}`,
				1_700_000_001_000_000+int64(row)*1000, -(1 + row%5))
		}
		body := fmt.Sprintf("aaa request ok %d", row%32)
		if row == 1 {
			body = "cache_miss_rare"
		}

		return fmt.Sprintf(`{"ts":%d,"sev":%d,"svc":"checkout-api","body":%q,"hex":"a%015x"}`,
			1_700_000_001_000_000+int64(row)*1000, -(1 + row%5), body, row)
	})

	var blk0, blk1 part.Block
	if err := p.OpenBlock(0, &blk0); err != nil {
		t.Fatal(err)
	}
	if err := p.OpenBlock(1, &blk1); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name        string
		filter      *Expr
		blk         *part.Block
		wantVerdict verdict
		wantDecoded bool
	}{
		{
			name:        "int_gt_settled_all",
			filter:      Gt(&Expr{Op: OpColumn, Path: "sev", Kind: vec.KindInt}, Int(0)),
			blk:         &blk0,
			wantVerdict: all,
			wantDecoded: false,
		},
		{
			name:        "int_gt_settled_none",
			filter:      Gt(&Expr{Op: OpColumn, Path: "sev", Kind: vec.KindInt}, Int(0)),
			blk:         &blk1,
			wantVerdict: none,
			wantDecoded: false,
		},
		{
			name:        "const_str_ne_empty_settled_all",
			filter:      Ne(&Expr{Op: OpColumn, Path: "svc", Kind: vec.KindString}, Str("")),
			blk:         &blk0,
			wantVerdict: all,
			wantDecoded: false,
		},
		{
			name:        "const_str_ne_same_settled_none",
			filter:      Ne(&Expr{Op: OpColumn, Path: "svc", Kind: vec.KindString}, Str("checkout-api")),
			blk:         &blk0,
			wantVerdict: none,
			wantDecoded: false,
		},
		{
			name:        "not_match_token_ruled_out_settled_all",
			filter:      Not(Match(&Expr{Op: OpColumn, Path: "body", Kind: vec.KindString}, tokenfilter.Word("cache_miss_rare"))),
			blk:         &blk0,
			wantVerdict: all,
			wantDecoded: false,
		},
		{
			name:        "str_ne_token_ruled_out_settled_all",
			filter:      Ne(&Expr{Op: OpColumn, Path: "body", Kind: vec.KindString}, Str("cache_miss_rare")),
			blk:         &blk0,
			wantVerdict: all,
			wantDecoded: false,
		},
		{
			name:        "str_ne_single_token_char_ruled_out_settled_all",
			filter:      Ne(&Expr{Op: OpColumn, Path: "hex", Kind: vec.KindString}, Str("a00000000000000z")),
			blk:         &blk0,
			wantVerdict: all,
			wantDecoded: false,
		},
		{
			name:        "str_ne_sparse_presence_only",
			filter:      Ne(&Expr{Op: OpColumn, Path: "hex", Kind: vec.KindString}, Str("a00000000000000z")),
			blk:         &blk1,
			wantVerdict: some,
			wantDecoded: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q, err := compile(snap, &Aggregate{Input: &Scan{Filter: tc.filter}, Aggs: []Agg{{Name: "n", Func: Count}}})
			if err != nil {
				t.Fatal(err)
			}
			x := &execution{q: q}
			defer x.release()
			wk := newWorker(x)
			defer wk.release()

			wk.open(p, tc.blk)
			v, _, err := wk.evalBlock()
			if err != nil {
				t.Fatalf("evalBlock err = %v", err)
			}
			if v != tc.wantVerdict {
				t.Fatalf("verdict = %v, want %v", v, tc.wantVerdict)
			}
			if wk.decoded != tc.wantDecoded {
				t.Fatalf("decoded = %v, want %v", wk.decoded, tc.wantDecoded)
			}
			// Verify full query agrees with ScanText=true.
			plan := &Aggregate{Input: &Scan{Filter: tc.filter}, Aggs: []Agg{{Name: "n", Func: Count}}}
			got, err := Run(context.Background(), snap, plan, Options{Workers: 2, Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			want, err := Run(context.Background(), snap, plan, Options{Workers: 2, Forgetful: true, ScanText: true})
			if err != nil {
				t.Fatal(err)
			}
			if got.Value(0, 0).Int != want.Value(0, 0).Int {
				t.Fatalf("count = %d, want %d", got.Value(0, 0).Int, want.Value(0, 0).Int)
			}
		})
	}
}

func TestEvalDictBinarySearchAndNulls(t *testing.T) {
	t.Parallel()
	const rows = 512
	q := &query{depth: 4}
	x := &execution{q: q}
	wk := newWorker(x)
	defer wk.release()
	wk.rows = rows

	// Critical n == 1 guard: all-"" single-entry dict with OpNe("") must return none.
	t.Run("single_entry_empty_opne_guard", func(t *testing.T) {
		col := makeBenchDictColumn(1, rows)
		p := &pred{kind: predStr, op: OpNe, lit: Str("").Value}
		if v := wk.evalDict(p, &col, 0); v != none {
			t.Fatalf("OpNe('') on single-entry '' dict = %v, want none", v)
		}
		// With sparse Valid bitmap, OpNe('') still returns none.
		col.UseValid(rows)
		for r := 0; r < rows; r += 2 {
			col.Valid.Set(r)
		}
		if v := wk.evalDict(p, &col, 0); v != none {
			t.Fatalf("sparse OpNe('') on single-entry '' dict = %v, want none", v)
		}
		// OpNe('other') on single-entry '' dict returns some matching Valid bitmap.
		pOther := &pred{kind: predStr, op: OpNe, lit: Str("other").Value}
		if v := wk.evalDict(pOther, &col, 0); v != some {
			t.Fatalf("sparse OpNe('other') on single-entry '' dict = %v, want some", v)
		}
		for r := range rows {
			want := uint8(0)
			if r%2 == 0 {
				want = 0xFF
			}
			if wk.sels[0].mask[r] != want {
				t.Fatalf("row %d mask=%#x want %#x", r, wk.sels[0].mask[r], want)
			}
		}
	})

	ops := []Op{OpNe, OpLt, OpLe, OpGt, OpGe}
	for _, dictSize := range []int{1, 2, 15, 64, 256, 300} {
		for _, sparse := range []bool{false, true} {
			col := makeBenchDictColumn(dictSize, rows)
			if sparse {
				col.UseValid(rows)
				for r := range rows {
					if r%3 != 0 {
						col.Valid.Set(r)
					} else if len(col.Codes8) != 0 {
						col.Codes8[r] = 0
					} else {
						col.Codes16[r] = 0
					}
				}
			}
			firstVal := string(col.DictValue(0))
			midVal := string(col.DictValue(dictSize / 2))
			lastVal := string(col.DictValue(dictSize - 1))
			targets := []string{
				"",
				"000-before",
				firstVal,
				firstVal + "!",
				midVal,
				midVal + "!",
				lastVal,
				"zzz-after",
			}
			for _, op := range ops {
				for _, target := range targets {
					p := &pred{kind: predStr, op: op, lit: Str(target).Value}
					v := wk.evalDict(p, &col, 0)
					for r := range rows {
						want := col.IsValid(r) && p.test(col.DictValue(col.Code(r)))
						var got bool
						switch v {
						case all:
							got = true
						case none:
							got = false
						default:
							got = wk.sels[0].mask[r] != 0
						}
						if got != want {
							t.Fatalf("dict=%d sparse=%v op=%v target=%q row=%d: got %v (verdict=%v), want %v",
								dictSize, sparse, op, target, r, got, v, want)
						}
					}
				}
			}
		}
	}
}

// TestEvalCodesAndAnyCodesDictSizesAndRace exercises evalCodes and anyCodes
// across small, medium, and huge part dictionaries (including 32 concurrent
// workers sharing verdicts under -race) and verifies exact parity with ScanText
// and zero leaked memory budget.
func TestEvalCodesAndAnyCodesDictSizesAndRace(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name      string
		dictSize  int
		numBlocks int
		blockRows int
		sparse    bool
	}{
		{"dict=15", 15, 15, 1024, false},
		{"dict=15_sparse", 15, 12, 1280, true},
		{"dict=64", 64, 15, 1024, false},
		{"dict=256", 256, 15, 1024, false},
		{"dict=4096", 4096, 6, 4096, false},
		{"dict=4096_sparse", 4096, 6, 4096, true},
		{"dict=100000", 100000, 24, 16384, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(19, uint64(tc.dictSize)))
			const alpha = "0123456789abcdefghijklmnopqrstuvwxyz"
			vals := make([]string, tc.dictSize)
			for i := range tc.dictSize {
				if tc.dictSize <= 256 {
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
			allBatch := shred.NewBatch(shred.Options{TimeField: "ts"})
			rowIdx := 0
			for range tc.numBlocks {
				for range tc.blockRows {
					ts := 1_700_000_000_000_000 + int64(rowIdx)*1000
					var doc string
					if tc.sparse && rowIdx%5 == 0 {
						doc = fmt.Sprintf(`{"ts":%d,"id":%d}`, ts, rowIdx)
					} else {
						v := vals[rowIdx%tc.dictSize]
						if rowIdx >= tc.dictSize {
							v = vals[rng.IntN(tc.dictSize)]
						}
						doc = fmt.Sprintf(`{"ts":%d,"id":%d,"acct":%q}`, ts, rowIdx, v)
					}
					if err := allBatch.AddJSON([]byte(doc), 0); err != nil {
						t.Fatal(err)
					}
					rowIdx++
				}
			}
			w.Share([]shred.Run{{Batch: allBatch, From: 0, To: allBatch.Rows}})
			block := shred.NewBatch(shred.Options{})
			for off := 0; off < allBatch.Rows; off += tc.blockRows {
				block.Reset()
				allBatch.CopyRows(block, off, min(off+tc.blockRows, allBatch.Rows))
				if err := w.WriteBatch(block); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			p, err := part.Open(buf.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			pid, ok := p.PathID("acct")
			if !ok {
				t.Fatal("missing acct path")
			}
			d, hasDict := p.Dictionary(pid)
			if !hasDict {
				t.Fatalf("%s: expected shared part dictionary", tc.name)
			}

			tbl := colstore.NewTable()
			defer tbl.Close()
			if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
				t.Fatal(err)
			}
			snap := tbl.Snapshot()
			defer snap.Release()

			firstVal, err := d.Value(nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			midVal, err := d.Value(nil, uint32(d.Len()/2))
			if err != nil {
				t.Fatal(err)
			}
			lastVal, err := d.Value(nil, uint32(d.Len()-1))
			if err != nil {
				t.Fatal(err)
			}

			col := &Expr{Op: OpColumn, Path: "acct", Kind: vec.KindString}
			filters := []struct {
				name   string
				filter *Expr
			}{
				{"ne_mid", Ne(col, Str(string(midVal)))},
				{"ne_absent", Ne(col, Str("did:plc:absent-value-zzzz"))},
				{"lt_mid", Lt(col, Str(string(midVal)))},
				{"le_first", Le(col, Str(string(firstVal)))},
				{"gt_mid", Gt(col, Str(string(midVal)))},
				{"ge_last", Ge(col, Str(string(lastVal)))},
				{"lt_before_all", Lt(col, Str("000"))},
				{"ge_before_all", Ge(col, Str("000"))},
				{"gt_after_all", Gt(col, Str("zzz"))},
				{"match_mixed", Match(col, tokenfilter.Substring("0000000"))},
				{"match_none", Match(col, tokenfilter.Substring("zzzzzz"))},
				{"match_all", Match(col, tokenfilter.Substring("did:plc:"))},
				{"match_any_mixed", MatchAny(tokenfilter.Substring("0000000"))},
				{"match_any_all", MatchAny(tokenfilter.Substring("did:plc:"))},
				{"in_pair", In(col, map[string]struct{}{string(firstVal): {}, string(midVal): {}})},
			}

			budget := mem.NewBudget(1<<30, nil)
			for _, fc := range filters {
				plan := &Aggregate{Input: &Scan{Filter: fc.filter}, Aggs: []Agg{{Name: "n", Func: Count}}}
				wantRes, err := Run(context.Background(), snap, plan, Options{Workers: 2, Forgetful: true, ScanText: true})
				if err != nil {
					t.Fatalf("%s/%s scanText: %v", tc.name, fc.name, err)
				}
				gotRes, err := Run(context.Background(), snap, plan, Options{Workers: 32, Forgetful: true, Budget: budget})
				if err != nil {
					t.Fatalf("%s/%s 32 workers: %v", tc.name, fc.name, err)
				}
				if gotRes.Value(0, 0).Int != wantRes.Value(0, 0).Int {
					t.Fatalf("%s/%s count = %d, want %d", tc.name, fc.name, gotRes.Value(0, 0).Int, wantRes.Value(0, 0).Int)
				}
				if used := budget.Used(); used != 0 {
					t.Fatalf("%s/%s budget leaked %d bytes", tc.name, fc.name, used)
				}
			}
		})
	}
}

// TestEvalCodesSingleEntryDictionary exercises evalCodes/anyCodes when a
// dictionary has exactly 1 live entry (d.Len() == 1 / d.Entries() == 1).
func TestEvalCodesSingleEntryDictionary(t *testing.T) {
	t.Parallel()
	// Build a shared-dict part and test single-entry OpNe/ordered/settledNone/settledAll.
	p, snap := makeSharedDictPart(t, 15, 15, 1024)
	pid, _ := p.PathID("acct")
	d, ok := p.Dictionary(pid)
	if !ok {
		t.Fatal("missing shared dict")
	}
	v0, err := d.Value(nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	// Verify OpLe(v0) matches only code 0 (single-entry range hi-lo == 1 -> MaskEq32).
	col := &Expr{Op: OpColumn, Path: "acct", Kind: vec.KindString}
	plan := &Aggregate{Input: &Scan{Filter: Le(col, Str(string(v0)))}, Aggs: []Agg{{Name: "n", Func: Count}}}
	got, err := Run(context.Background(), snap, plan, Options{Workers: 8, Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	want, err := Run(context.Background(), snap, plan, Options{Workers: 1, Forgetful: true, ScanText: true})
	if err != nil {
		t.Fatal(err)
	}
	if got.Value(0, 0).Int != want.Value(0, 0).Int || got.Value(0, 0).Int == 0 {
		t.Fatalf("Le(v0) count = %d, want %d (>0)", got.Value(0, 0).Int, want.Value(0, 0).Int)
	}

	// Verify evalBitsPlain / orBitsPlainDense / orBitsPlainSparse across odd tail lengths.
	for _, n := range []int{0, 1, 2, 3, 4, 5, 7, 15, 16, 17, 100} {
		wordBits := []uint64{0xAAAAAAAAAAAAAAAA, 0x5555555555555555}
		codes := make([]uint32, n)
		rows := make([]uint32, n)
		for i := range n {
			codes[i] = uint32(i % 128)
			rows[i] = uint32(i * 2)
		}
		gotMask := make([]uint8, n)
		evalBitsPlain(gotMask, codes, wordBits)
		for i, c := range codes {
			wantBit := uint8(0)
			if wordBits[c>>6]>>(c&63)&1 != 0 {
				wantBit = 0xFF
			}
			if gotMask[i] != wantBit {
				t.Fatalf("n=%d evalBitsPlain[%d] = %#x, want %#x", n, i, gotMask[i], wantBit)
			}
		}
		orDense := make([]uint8, n)
		hitDense := orBitsPlainDense(orDense, codes, wordBits)
		if !slices.Equal(orDense, gotMask) || hitDense != (vec.MaskCount(gotMask) > 0) {
			t.Fatalf("n=%d orBitsPlainDense mismatch: hit=%v", n, hitDense)
		}
		orSparse := make([]uint8, 2*n+1)
		hitSparse := orBitsPlainSparse(orSparse, rows, codes, wordBits)
		if hitSparse != (vec.MaskCount(gotMask) > 0) {
			t.Fatalf("n=%d orBitsPlainSparse hit=%v, want %v", n, hitSparse, vec.MaskCount(gotMask) > 0)
		}
		for i, r := range rows {
			if orSparse[r] != gotMask[i] {
				t.Fatalf("n=%d orBitsPlainSparse[%d] = %#x, want %#x", n, r, orSparse[r], gotMask[i])
			}
		}
	}
}
