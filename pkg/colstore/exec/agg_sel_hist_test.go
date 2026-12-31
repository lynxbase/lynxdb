package exec

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildDictHistTestSnapshot(t *testing.T, dict bool, rows int) (*colstore.Snapshot, func()) {
	t.Helper()
	var buf bytes.Buffer
	rng := rand.New(rand.NewSource(42))
	levels := []string{"DEBUG", "INFO", "WARN", "ERROR", "FATAL"}
	scopes := []string{"auth", "billing", "catalog", "dispatch", "edge", "ingest", "query", "worker"}
	words := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta"}
	for i := range rows {
		w1 := words[rng.Intn(len(words))]
		w2 := words[rng.Intn(len(words))]
		sev := levels[rng.Intn(len(levels))]
		scope := scopes[rng.Intn(len(scopes))]
		// Mix missing values on ~10% of rows to exercise nullable dictionary paths.
		switch i % 19 {
		case 0:
			fmt.Fprintf(&buf, `{"_time":%d,"scope":%q,"const_tag":"v1","body":"%s %s msg-%d"}`+"\n",
				1700000000+i, scope, w1, w2, i%100)
		case 1:
			fmt.Fprintf(&buf, `{"_time":%d,"level":%q,"const_tag":"v1","body":"%s %s msg-%d"}`+"\n",
				1700000000+i, sev, w1, w2, i%100)
		case 2:
			fmt.Fprintf(&buf, `{"_time":%d,"const_tag":"v1","body":"%s %s msg-%d"}`+"\n",
				1700000000+i, w1, w2, i%100)
		default:
			fmt.Fprintf(&buf, `{"_time":%d,"level":%q,"scope":%q,"const_tag":"v1","body":"%s %s msg-%d"}`+"\n",
				1700000000+i, sev, scope, w1, w2, i%100)
		}
	}
	opts := colstore.StoreOptions{
		Part: part.Options{
			Dictionary: dict,
		},
	}
	s, err := colstore.OpenStore(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(buf.Bytes()); err != nil {
		_ = s.Close()
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		_ = s.Close()
		t.Fatal(err)
	}
	if err := s.Compact(); err != nil {
		_ = s.Close()
		t.Fatal(err)
	}
	snap := s.Table().Snapshot()
	return snap, func() {
		snap.Release()
		_ = s.Close()
	}
}

func TestHistogramSelDirectMatchesToIndexes(t *testing.T) {
	const rows = 4096
	rng := rand.New(rand.NewSource(99))

	// Construct synthetic 1-key and 2-key dictionary columns (Codes8, Codes16,
	// partShared) with non-null and nullable combinations and compare
	// histogramSel directly against the legacy toIndexes + codes + Histogram16 path.
	makeBitmap := func(density float64) vec.Bitmap {
		bm := make(vec.Bitmap, vec.BitmapWords(rows))
		for r := range rows {
			if rng.Float64() < density {
				bm.Set(r)
			}
		}
		return bm
	}
	allSet := make(vec.Bitmap, vec.BitmapWords(rows))
	allSet.SetAll(rows)
	empty := make(vec.Bitmap, vec.BitmapWords(rows))
	single := make(vec.Bitmap, vec.BitmapWords(rows))
	single.Set(rows - 1)

	bitmaps := []struct {
		name string
		bm   vec.Bitmap
	}{
		{"empty", empty},
		{"single_last", single},
		{"sparse_2pct", makeBitmap(0.02)},
		{"medium_35pct", makeBitmap(0.35)},
		{"dense_90pct", makeBitmap(0.90)},
		{"all_set", allSet},
	}

	makeDictCol8 := func(card int, nullable bool) *vec.Column {
		codes := make([]uint8, rows)
		var data []byte
		offs := []uint32{0}
		for i := range card {
			data = fmt.Appendf(data, "v%02d", i)
			offs = append(offs, uint32(len(data)))
		}
		var valid vec.Bitmap
		if nullable {
			valid = make(vec.Bitmap, vec.BitmapWords(rows))
		}
		for r := range rows {
			if nullable && rng.Intn(7) == 0 {
				codes[r] = 0
			} else {
				codes[r] = uint8(rng.Intn(card))
				if nullable {
					valid.Set(r)
				}
			}
		}
		return &vec.Column{
			Kind:    vec.KindString,
			Rows:    rows,
			Layout:  vec.Dict,
			Codes8:  codes,
			Data:    data,
			Offsets: offs,
			Valid:   valid,
		}
	}

	makeDictCol16 := func(card int, nullable bool) *vec.Column {
		codes := make([]uint16, rows)
		var data []byte
		offs := []uint32{0}
		for i := range card {
			data = fmt.Appendf(data, "w%03d", i)
			offs = append(offs, uint32(len(data)))
		}
		var valid vec.Bitmap
		if nullable {
			valid = make(vec.Bitmap, vec.BitmapWords(rows))
		}
		for r := range rows {
			if nullable && rng.Intn(9) == 0 {
				codes[r] = 0
			} else {
				codes[r] = uint16(rng.Intn(card))
				if nullable {
					valid.Set(r)
				}
			}
		}
		return &vec.Column{
			Kind:    vec.KindString,
			Rows:    rows,
			Layout:  vec.Dict,
			Codes16: codes,
			Data:    data,
			Offsets: offs,
			Valid:   valid,
		}
	}

	check := func(t *testing.T, name string, parts []keyPart, domain int) {
		t.Helper()
		for _, bmCase := range bitmaps {
			sel := &selection{kind: selBits, bits: bmCase.bm}
			idx := bmCase.bm.AppendSet(nil)

			// Compute reference histogram using codes() + vec.Histogram16.
			ref := &aggWorker{
				s: &aggScratch{parts: make([]keyPart, len(parts))},
			}
			copy(ref.s.parts, parts)
			wantHist := make([]uint32, max(domain, 256))
			if len(idx) > 0 {
				vec.Histogram16(wantHist, ref.codes(len(idx), idx))
			}

			// Compute histogramSel counts without touching the group table by
			// verifying internal hist contents via a lightweight plan.
			arena := mem.NewArena()
			defer arena.Free()
			got := &aggWorker{
				plan:   &aggPlan{rows: -1, group: -1, init: []int64{0}},
				s:      &aggScratch{parts: make([]keyPart, len(parts))},
				table:  vec.NewByteTable(arena),
				stride: 1,
			}
			copy(got.s.parts, parts)
			defer got.table.Release()

			if !got.histogramSel(sel, domain) {
				t.Fatalf("%s/%s: histogramSel(selBits) returned false, want true", name, bmCase.name)
			}
			for code := range domain {
				if got.s.hist[code] != wantHist[code] {
					t.Fatalf("%s/%s: selBits code %d count = %d, want %d", name, bmCase.name, code, got.s.hist[code], wantHist[code])
				}
			}

			mask := make([]uint8, rows)
			vec.MaskFromBitmap(mask, bmCase.bm)
			maskSel := &selection{kind: selMask, mask: mask}
			if !got.histogramSel(maskSel, domain) {
				t.Fatalf("%s/%s: histogramSel(selMask) returned false, want true", name, bmCase.name)
			}
			for code := range domain {
				if got.s.hist[code] != wantHist[code] {
					t.Fatalf("%s/%s: selMask code %d count = %d, want %d", name, bmCase.name, code, got.s.hist[code], wantHist[code])
				}
			}
		}
	}

	c8 := makeDictCol8(12, false)
	c8Null := makeDictCol8(12, true)
	c8Second := makeDictCol8(9, false)
	c8SecondNull := makeDictCol8(9, true)
	c16 := makeDictCol16(300, false)
	c16Null := makeDictCol16(300, true)

	check(t, "1key_codes8_nonnull", []keyPart{{mode: partDict, kind: vec.KindString, col: c8, card: 12, absent: tagNull}}, 12)
	check(t, "1key_codes8_nullable", []keyPart{{mode: partDict, kind: vec.KindString, col: c8Null, card: 13, nullable: true, absent: tagNull}}, 13)
	check(t, "1key_codes16_nonnull", []keyPart{{mode: partDict, kind: vec.KindString, col: c16, card: 300, absent: tagNull}}, 300)
	check(t, "1key_codes16_nullable", []keyPart{{mode: partDict, kind: vec.KindString, col: c16Null, card: 301, nullable: true, absent: tagNull}}, 301)
	check(t, "2key_codes8_nonnull", []keyPart{
		{mode: partDict, kind: vec.KindString, col: c8, card: 12, absent: tagNull},
		{mode: partDict, kind: vec.KindString, col: c8Second, card: 9, absent: tagNull},
	}, 12*9)
	check(t, "2key_codes8_left_null", []keyPart{
		{mode: partDict, kind: vec.KindString, col: c8Null, card: 13, nullable: true, absent: tagNull},
		{mode: partDict, kind: vec.KindString, col: c8Second, card: 9, absent: tagNull},
	}, 13*9)
	check(t, "2key_codes8_right_null", []keyPart{
		{mode: partDict, kind: vec.KindString, col: c8, card: 12, absent: tagNull},
		{mode: partDict, kind: vec.KindString, col: c8SecondNull, card: 10, nullable: true, absent: tagNull},
	}, 12*10)
	check(t, "2key_codes8_both_null", []keyPart{
		{mode: partDict, kind: vec.KindString, col: c8Null, card: 13, nullable: true, absent: tagNull},
		{mode: partDict, kind: vec.KindString, col: c8SecondNull, card: 10, nullable: true, absent: tagNull},
	}, 13*10)
	check(t, "2key_codes8_with_const", []keyPart{
		{mode: partConst, kind: vec.KindString, val: []byte("v1"), card: 1, absent: tagNull},
		{mode: partDict, kind: vec.KindString, col: c8Null, card: 13, nullable: true, absent: tagNull},
		{mode: partDict, kind: vec.KindString, col: c8Second, card: 9, absent: tagNull},
	}, 13*9)

	var pbuf bytes.Buffer
	pw := part.NewWriter(&pbuf, part.Options{Dictionary: true})
	all := shred.NewBatch(shred.Options{})
	ids := make([]string, 2500)
	for i := range ids {
		ids[i] = fmt.Sprintf("did:plc:%016x", uint64(i+1)*0x9e3779b97f4a7c15)
	}
	for r := range 60000 {
		_ = all.AddJSON(fmt.Appendf(nil, `{"ts":%d,"acct":%q}`, r, ids[int(rng.ExpFloat64()*400)%2500]), int64(r))
	}
	pw.Share([]shred.Run{{Batch: all, From: 0, To: all.Rows}})
	for row := 0; row < all.Rows; row += 2048 {
		b := shred.NewBatch(shred.Options{})
		all.CopyRows(b, row, min(row+2048, all.Rows))
		if err := pw.WriteBatch(b); err != nil {
			t.Fatal(err)
		}
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	realPart, err := part.Open(pbuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	acctID, _ := realPart.PathID("acct")
	realDict0, ok0 := realPart.Dictionary(acctID)
	if !ok0 {
		t.Fatal("expected part dictionary on acct")
	}
	realDict1 := realDict0
	card0, card1 := 7, 11
	shared0 := make([]uint32, rows)
	shared1 := make([]uint32, rows)
	for r := range rows {
		shared0[r] = uint32(rng.Intn(card0))
		shared1[r] = uint32(rng.Intn(card1))
	}
	check(t, "2key_shared", []keyPart{
		{mode: partShared, kind: vec.KindString, dict: realDict0, codes: shared0, card: card0, absent: tagNull},
		{mode: partShared, kind: vec.KindString, dict: realDict1, codes: shared1, card: card1, absent: tagNull},
	}, card0*card1)
	check(t, "2key_mixed_shared_codes16", []keyPart{
		{mode: partShared, kind: vec.KindString, dict: realDict0, codes: shared0, card: card0, absent: tagNull},
		{mode: partDict, kind: vec.KindString, col: c16Null, card: 301, nullable: true, absent: tagNull},
	}, card0*301)
}

func TestHistogramSelEndToEndParity(t *testing.T) {
	for _, dict := range []bool{false, true} {
		name := "block_dict"
		if dict {
			name = "part_dict"
		}
		t.Run(name, func(t *testing.T) {
			snap, cleanup := buildDictHistTestSnapshot(t, dict, 20000)
			defer cleanup()

			filters := []*Expr{
				Or(Match(Col("body", KindAny), tokenfilter.Word("alpha").IgnoreCase()),
					Match(Col("body", KindAny), tokenfilter.Word("beta").IgnoreCase())),
				And(Match(Col("body", KindAny), tokenfilter.Word("gamma").IgnoreCase()),
					Match(Col("body", KindAny), tokenfilter.Word("delta").IgnoreCase())),
			}
			keySets := [][]Named{
				{{Name: "level", Expr: Col("level", KindAny)}},
				{{Name: "level", Expr: Col("level", KindAny)}, {Name: "scope", Expr: Col("scope", KindAny)}},
				{{Name: "const_tag", Expr: Col("const_tag", KindAny)}, {Name: "level", Expr: Col("level", KindAny)}, {Name: "scope", Expr: Col("scope", KindAny)}},
			}
			for fi, filter := range filters {
				for ki, keys := range keySets {
					plan := &Aggregate{
						Input: &Scan{Filter: filter},
						Keys:  keys,
						Aggs:  []Agg{{Name: "c", Func: Count}},
					}
					got, err := Run(context.Background(), snap, plan, Options{Workers: 4})
					if err != nil {
						t.Fatalf("f=%d k=%d Run: %v", fi, ki, err)
					}
					// Adding an extra column sum disables rowsOnly and forces the
					// reference non-histogramSel path for exact differential comparison.
					refPlan := &Aggregate{
						Input: &Scan{Filter: filter},
						Keys:  keys,
						Aggs:  []Agg{{Name: "c", Func: Count}, {Name: "s", Func: Sum, Arg: Col("_time", vec.KindInt)}},
					}
					want, err := Run(context.Background(), snap, refPlan, Options{Workers: 1})
					if err != nil {
						t.Fatalf("f=%d k=%d ref Run: %v", fi, ki, err)
					}
					if got.Rows != want.Rows {
						t.Fatalf("f=%d k=%d groups = %d, want %d", fi, ki, got.Rows, want.Rows)
					}
					extractCounts := func(res *Result) map[string]int64 {
						out := make(map[string]int64, res.Rows)
						colByName := make(map[string]*Column, len(res.Columns))
						for i := range res.Columns {
							colByName[res.Columns[i].Name] = &res.Columns[i]
						}
						cntCol := colByName["c"]
						for row := range res.Rows {
							var k string
							for _, kn := range keys {
								col := colByName[kn.Name]
								if col.Valid() != nil && !col.Valid().Get(row) {
									k += "<null>|"
								} else {
									k += string(col.Bytes(row)) + "|"
								}
							}
							out[k] = cntCol.Ints()[row]
						}
						return out
					}
					wantMap := extractCounts(want)
					gotMap := extractCounts(got)
					if len(gotMap) != len(wantMap) {
						t.Fatalf("f=%d k=%d unique keys = %d, want %d", fi, ki, len(gotMap), len(wantMap))
					}
					for k, wv := range wantMap {
						if gv, ok := gotMap[k]; !ok || gv != wv {
							t.Fatalf("f=%d k=%d key %s count = %d (ok=%v), want %d", fi, ki, k, gv, ok, wv)
						}
					}
				}
			}
		})
	}
}

func BenchmarkFilteredDictHistogram(b *testing.B) {
	const rows = 16384
	rng := rand.New(rand.NewSource(7))
	codes0 := make([]uint8, rows)
	codes1 := make([]uint8, rows)
	var data0, data1 []byte
	offs0, offs1 := []uint32{0}, []uint32{0}
	for i := range 8 {
		data0 = fmt.Appendf(data0, "k0_%02d", i)
		offs0 = append(offs0, uint32(len(data0)))
	}
	for i := range 16 {
		data1 = fmt.Appendf(data1, "k1_%02d", i)
		offs1 = append(offs1, uint32(len(data1)))
	}
	for r := range rows {
		codes0[r] = uint8(rng.Intn(8))
		codes1[r] = uint8(rng.Intn(16))
	}
	col0 := &vec.Column{Kind: vec.KindString, Rows: rows, Layout: vec.Dict, Codes8: codes0, Data: data0, Offsets: offs0}
	col1 := &vec.Column{Kind: vec.KindString, Rows: rows, Layout: vec.Dict, Codes8: codes1, Data: data1, Offsets: offs1}

	for _, pct := range []int{5, 25, 50} {
		bm := make(vec.Bitmap, vec.BitmapWords(rows))
		for r := range rows {
			if rng.Intn(100) < pct {
				bm.Set(r)
			}
		}
		sel := &selection{kind: selBits, bits: bm}
		for _, nKeys := range []int{1, 2} {
			var parts []keyPart
			domain := 8
			if nKeys == 1 {
				parts = []keyPart{{mode: partDict, kind: vec.KindString, col: col0, card: 8, absent: tagNull}}
			} else {
				domain = 8 * 16
				parts = []keyPart{
					{mode: partDict, kind: vec.KindString, col: col0, card: 8, absent: tagNull},
					{mode: partDict, kind: vec.KindString, col: col1, card: 16, absent: tagNull},
				}
			}
			b.Run(fmt.Sprintf("%dkey_sel%dpct/histogramSel", nKeys, pct), func(b *testing.B) {
				b.ReportAllocs()
				arena := mem.NewArena()
				defer arena.Free()
				a := &aggWorker{
					plan:   &aggPlan{rows: 0, group: -1, init: []int64{0}},
					s:      &aggScratch{parts: parts},
					table:  vec.NewByteTable(arena),
					stride: 1,
				}
				defer a.table.Release()
				for b.Loop() {
					if !a.histogramSel(sel, domain) {
						b.Fatal("histogramSel returned false")
					}
				}
			})
			b.Run(fmt.Sprintf("%dkey_sel%dpct/toIndexes_codes_hist16", nKeys, pct), func(b *testing.B) {
				b.ReportAllocs()
				arena := mem.NewArena()
				defer arena.Free()
				a := &aggWorker{
					plan:   &aggPlan{rows: 0, group: -1, init: []int64{0}},
					s:      &aggScratch{parts: parts},
					table:  vec.NewByteTable(arena),
					stride: 1,
				}
				defer a.table.Release()
				hist := make([]uint32, 256)
				var idx []uint32
				for b.Loop() {
					idx = bm.AppendSet(idx[:0])
					clear(hist[:domain])
					vec.Histogram16(hist, a.codes(len(idx), idx))
					a.emitHistogram(hist[:domain])
				}
			})
		}
	}
}
