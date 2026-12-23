package exec_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// wideLogDocs generates structured OpenTelemetry-like logs with many small
// (< 16 KiB) block-dictionary attributes sharing noPath, sparse and dense
// constant columns, a shared-dictionary hex trace_id, an indexed multi-page
// body column, and an indexed variant array column.
func wideLogDocs(n int) [][]byte {
	sev := []string{"DEBUG", "INFO", "INFO", "INFO", "WARN", "ERROR"}
	services := []string{"checkout", "payments", "inventory", "shipping", "gateway", "auth"}
	regions := []string{"us-east-1", "us-west-2", "eu-west-1", "ap-south-1"}
	filler := strings.Repeat("telemetry ", 10)
	docs := make([][]byte, n)
	for i := range docs {
		var sb strings.Builder
		fmt.Fprintf(&sb, `{"ts":%d,"id":%d,"severity":"%s","service":"%s","region":"%s"`,
			1_700_000_000_000_000+int64(i)*1000, i, sev[i%len(sev)], services[i%len(services)], regions[i%len(regions)])
		fmt.Fprintf(&sb, `,"dense_const":"cluster-prod","all_match":"prefix-val-%c"`, 'a'+i%5)
		if i%4 == 0 {
			sb.WriteString(`,"sparse_const":"canary-only"`)
		}
		if i%3 == 0 {
			fmt.Fprintf(&sb, `,"sparse_all":"sprefix-val-%c"`, 'a'+i%4)
		}
		// 18 small block-dictionary attributes (dense and sparse) sharing noPath.
		for k := range 12 {
			fmt.Fprintf(&sb, `,"attr_%02d":"a%02d-v%c"`, k, k, 'a'+(i+k)%7)
		}
		for k := range 6 {
			if (i+k)%3 == 0 {
				fmt.Fprintf(&sb, `,"sattr_%02d":"sa%02d-v%c"`, k, k, 'a'+(i+k)%5)
			}
		}
		// Fixed-length 32-char hex trace_id (candidates for part shared dict).
		fmt.Fprintf(&sb, `,"trace_id":"%016x%016x"`, uint64(i%512)*0x9e3779b97f4a7c15+1, uint64(i%256)*0xbf58476d1ce4e5b9+3)
		// Multi-page indexed body (~140 bytes/row -> > 2 MiB over 16,384 rows).
		// Place phrase matches only in the first 3,000 rows of each block so
		// later text pages are skipped by WordIndex + TextOf.
		in := i % 16384
		var msg string
		switch {
		case in < 3000 && in%120 == 17:
			msg = fmt.Sprintf("failed to place order for sku %08x %s", uint64(i)*2654435761, filler)
		case in < 3000 && in%150 == 31:
			// Contains the words out of order (candidates pass WordIndex, fail phrase).
			msg = fmt.Sprintf("order place to failed retry %08x %s", uint64(i)*2654435761, filler)
		case i%5 == 0:
			msg = fmt.Sprintf("handled request to place item %08x %s", uint64(i)*2654435761, filler)
		case i%7 == 0:
			msg = fmt.Sprintf("downstream failed with timeout %08x %s", uint64(i)*2654435761, filler)
		case i%11 == 0:
			msg = fmt.Sprintf("alphaonly token on row %08x %s", uint64(i)*2654435761, filler)
		case i%13 == 0:
			msg = fmt.Sprintf("betaonly token on row %08x %s", uint64(i)*2654435761, filler)
		default:
			msg = fmt.Sprintf("completed normal order processing %08x %s", uint64(i)*2654435761, filler)
		}
		fmt.Fprintf(&sb, `,"body":%q`, msg)
		if i%500 == 9 {
			sb.WriteString(`,"tags":["nested phrase match","other"]`)
		} else {
			fmt.Fprintf(&sb, `,"tags":["tag-%d","item-%08x"]`, i%8, uint64(i)*0x9e3779b9)
		}
		sb.WriteByte('}')
		docs[i] = []byte(sb.String())
	}

	return docs
}

func TestEvalAnyOptimizationsParityAndPruning(t *testing.T) {
	t.Parallel()
	const blockRows = 16384
	docs := wideLogDocs(blockRows)
	rows := referenceRows(t, docs, "ts")
	tbl := buildTable(t, docs, "ts", layout{name: "wide", blockRows: blockRows, parts: 1, shared: true})
	snap := tbl.Snapshot()
	defer snap.Release()

	anyWord := func(s string) *exec.Expr { return exec.MatchAny(tokenfilter.Word(s).IgnoreCase()) }
	anyPhrase := func(s string) *exec.Expr { return exec.MatchAny(tokenfilter.Phrase(s, 0)) }
	countPlan := func(f *exec.Expr) *exec.Aggregate {
		return &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
	}

	cases := []struct {
		name   string
		filter *exec.Expr
	}{
		{"single word in small dict", anyWord("error")},
		{"case sensitive word", exec.MatchAny(tokenfilter.Word("ERROR"))},
		{"sparse phrase via word index", anyPhrase("failed to place order")},
		{"phrase candidates with zero phrase hits", anyPhrase("order to place failed")},
		{"empty word index intersection", anyPhrase("alphaonly betaonly")},
		{"dense phrase fallback", anyPhrase("handled request")},
		{"phrase inside variant column", anyPhrase("nested phrase match")},
		{"prefix without tokens", exec.MatchAny(tokenfilter.Prefix("err"))},
		{"dense dict all entries match", exec.MatchAny(tokenfilter.Prefix("prefix-val-"))},
		{"sparse dict all entries match", exec.MatchAny(tokenfilter.Prefix("sprefix-val-"))},
		{"dense const match", anyWord("cluster-prod")},
		{"sparse const match", anyWord("canary-only")},
		{"two MatchAny AND", exec.And(anyWord("error"), anyPhrase("failed to place order"))},
		{"two MatchAny OR", exec.Or(anyPhrase("failed to place order"), anyWord("canary-only"))},
		{"NOT MatchAny", exec.Not(anyPhrase("failed to place order"))},
		{"numbered and unnumbered MatchAny AND", exec.And(anyWord("42"), anyWord("error"))},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			check(t, snap, rows, countPlan(tc.filter), true, 1)
			idPlan := &exec.Sort{
				Input: &exec.Project{Input: &exec.Scan{Filter: tc.filter}, Exprs: []exec.Named{named("id", num("id"))}},
				By:    []exec.Order{{Column: "id"}},
			}
			check(t, snap, rows, idPlan, true, 2)
		})
	}

	// Verify WordIndex narrowing skips unread text pages on sparse multi-word phrase.
	t.Run("sparse phrase skips body text pages", func(t *testing.T) {
		res, err := exec.Run(context.Background(), snap, countPlan(anyPhrase("failed to place order")), exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		if res.Stats.TextPagesRead == 0 || res.Stats.TextPagesSkipped == 0 {
			t.Fatalf("expected WordIndex TextOf to read some and skip some pages, got %+v", res.Stats)
		}
	})

	// Verify ruled-out shared dictionary columns are excluded from AheadSearch.
	t.Run("ruled-out shared dict excluded from read-ahead", func(t *testing.T) {
		tbl2 := codedTable(t, accountDocs(24000), 4096, []codedPart{{shared: true, unfiltered: true}})
		snap2 := tbl2.Snapshot()
		defer snap2.Release()
		p := snap2.Parts()[0].Part
		var askedBytes atomic.Int64
		p.SetReadAhead(func(_, n int) { askedBytes.Add(int64(n)) })

		// "moon" cannot appear in did:plc:* packed dictionaries (acct, peer),
		// so both shared columns are ruled out before AheadSearch.
		p.ForgetReadAhead()
		askedBytes.Store(0)
		ruledRes, err := exec.Run(context.Background(), snap2, countPlan(exec.MatchAny(tokenfilter.Word("moon"))), exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		if ruledRes.Stats.ColumnsRuledOutByDictionary == 0 {
			t.Fatalf("expected shared dictionaries ruled out, got %+v", ruledRes.Stats)
		}
		ruledAsked := askedBytes.Load()

		// Substring "ab" can appear in did:plc:* so acct and peer stay candidates
		// and are advised by AheadSearch.
		p.ForgetReadAhead()
		askedBytes.Store(0)
		keptRes, err := exec.Run(context.Background(), snap2, countPlan(exec.MatchAny(tokenfilter.Substring("ab"))), exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		if keptRes.Stats.ColumnsFilteredByCode == 0 {
			t.Fatalf("expected shared dictionaries filtered by code, got %+v", keptRes.Stats)
		}
		keptAsked := askedBytes.Load()
		if ruledAsked >= keptAsked {
			t.Fatalf("ruled-out shared dicts advised %d bytes vs %d when kept; expected exclusion", ruledAsked, keptAsked)
		}
	})

	// Verify empty WordIndex intersection skips reading any text pages of body.
	t.Run("empty word index intersection skips text", func(t *testing.T) {
		res, err := exec.Run(context.Background(), snap, countPlan(anyPhrase("alphaonly betaonly")), exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		if res.Value(0, 0).Int != 0 {
			t.Fatalf("expected 0 matches, got %d", res.Value(0, 0).Int)
		}
		if res.Stats.WordsByList == 0 || res.Stats.TextPagesRead != 0 {
			t.Fatalf("expected WordsByList > 0 and TextPagesRead == 0, got %+v", res.Stats)
		}
	})

	// Verify shared small-column WordIndex settles frequent words without
	// searching small columns, while case-sensitive fallback still coalesces
	// read-ahead across the ~20 small candidate columns.
	t.Run("coalesced read-ahead on wide logs", func(t *testing.T) {
		var mu sync.Mutex
		var asks [][2]int
		for _, h := range snap.Parts() {
			h.Part.SetReadAhead(func(off, n int) {
				mu.Lock()
				asks = append(asks, [2]int{off, off + n})
				mu.Unlock()
			})
			h.Part.ForgetReadAhead()
		}
		listedRes, err := exec.Run(context.Background(), snap, countPlan(anyWord("error")), exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		if listedRes.Stats.ColumnsSearched != 0 || listedRes.Stats.CountedByDirectory != 1 {
			t.Fatalf("expected listed small-column word answered from directory with 0 columns searched, got %+v", listedRes.Stats)
		}

		asks = asks[:0]
		for _, h := range snap.Parts() {
			h.Part.ForgetReadAhead()
		}
		res, err := exec.Run(context.Background(), snap, countPlan(exec.MatchAny(tokenfilter.Word("ERROR"))), exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		if res.Stats.ColumnsSearched < 15 {
			t.Fatalf("expected at least 15 small noPath columns searched for case-sensitive fallback, got %+v", res.Stats)
		}
		if len(asks) == 0 || int64(len(asks)) >= res.Stats.ColumnsSearched {
			t.Fatalf("got %d read-ahead requests for %d searched columns; expected coalescing: %v",
				len(asks), res.Stats.ColumnsSearched, asks)
		}
	})
}

// TestEvalAnySkipsCodesOnZeroHitDictColumns proves that evalAny never reads or
// verifies the codes section of an encDict column whose dictionary entries
// contain zero matches, while still catching corruption in the dictionary head.
func TestEvalAnySkipsCodesOnZeroHitDictColumns(t *testing.T) {
	t.Parallel()
	const blockRows = 4096
	docs := make([][]byte, blockRows)
	for i := range docs {
		docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"sev":"%s","miss_dict":"alpha_%c","other":"beta_%c"}`,
			1_700_000_000_000_000+int64(i)*1000,
			[]string{"INFO", "INFO", "INFO", "ERROR"}[i%4],
			'a'+i%8, 'a'+i%6))
	}
	var buf bytes.Buffer
	// Disable WordIndex so evalAny exercises the block-dictionary entry-scan path.
	w := part.NewWriter(&buf, part.Options{NoWordIndex: true})
	batch := shred.NewBatch(shred.Options{TimeField: "ts"})
	for _, doc := range docs {
		if err := batch.AddJSON(doc, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.WriteBatch(batch); err != nil || w.Close() != nil {
		t.Fatal("write part failed")
	}
	rawBytes := buf.Bytes()
	p, err := part.Open(rawBytes)
	if err != nil {
		t.Fatal(err)
	}
	var blk part.Block
	if err := p.OpenBlock(0, &blk); err != nil {
		t.Fatal(err)
	}
	missID, ok := p.PathID("miss_dict")
	if !ok {
		t.Fatal("missing miss_dict path")
	}
	missRef, ok := blk.Column(missID, vec.KindString)
	if !ok || !missRef.Dict() {
		t.Fatalf("expected encDict for miss_dict, got ok=%v ref=%+v", ok, missRef)
	}
	var asked [][2]int
	p.SetReadAhead(func(off, n int) { asked = append(asked, [2]int{off, off + n}) })
	p.ForgetReadAhead()
	asked = asked[:0]
	blk.AheadSearch([]*part.ColumnRef{missRef}, false, false)
	if len(asked) != 1 {
		t.Fatalf("expected 1 head span, got %v", asked)
	}
	headSpan := asked[0]
	asked = asked[:0]
	var codes vec.Column
	if _, ok, err := blk.DecodeCodes(missRef, &codes); err != nil || !ok {
		t.Fatalf("DecodeCodes: ok=%v err=%v", ok, err)
	}
	if len(asked) != 1 {
		t.Fatalf("expected 1 codes span, got %v", asked)
	}
	codesSpan := asked[0]

	runCount := func(data []byte, word string) (int64, error) {
		op, err := part.Open(data)
		if err != nil {
			return 0, err
		}
		tbl := colstore.NewTable()
		defer tbl.Close()
		if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(op, nil)}, nil); err != nil {
			return 0, err
		}
		snap := tbl.Snapshot()
		defer snap.Release()
		plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.MatchAny(tokenfilter.Word(word).IgnoreCase())},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			return 0, err
		}

		return res.Value(0, 0).Int, nil
	}

	// Flipping a byte in miss_dict's codes does not affect searching "error"
	// because miss_dict has 0 matching entries and its codes are never read.
	badCodes := bytes.Clone(rawBytes)
	badCodes[codesSpan[1]-1] ^= 0x40
	got, err := runCount(badCodes, "error")
	if err != nil {
		t.Fatalf("searching 'error' failed when non-matching dict codes were corrupted: %v", err)
	}
	if got != blockRows/4 {
		t.Fatalf("got %d matches, want %d", got, blockRows/4)
	}
	// Searching a word matching all entries of dense miss_dict returns all
	// without reading codes either.
	gotAll, err := runCount(badCodes, "alpha")
	if err != nil || gotAll != blockRows {
		t.Fatalf("all-entries match on dense dict: got=%d err=%v, want %d nil", gotAll, err, blockRows)
	}
	// Searching a word matching only one entry of miss_dict must read codes and
	// catch corruption.
	if _, err := runCount(badCodes, "alpha_a"); !errors.Is(err, part.ErrCorrupt) {
		t.Fatalf("searching 'alpha_a' with corrupted codes = %v, want ErrCorrupt", err)
	}
	// Flipping a byte in miss_dict's dictionary head must fail even for "error".
	badHead := bytes.Clone(rawBytes)
	badHead[headSpan[1]-1] ^= 0x40
	if _, err := runCount(badHead, "error"); !errors.Is(err, part.ErrCorrupt) {
		t.Fatalf("searching 'error' with corrupted dict head = %v, want ErrCorrupt", err)
	}
}

// TestEvalAnyIndexedDictPhrase tests WordIndex narrowing in evalAny on a
// paged, word-indexed dictionary column (x.Entries() == true).
func TestEvalAnyIndexedDictPhrase(t *testing.T) {
	t.Parallel()
	// 2200 distinct dictionary entries (~1.1 KiB each -> > 2.4 MiB raw -> 2+ pages
	// with >= 1024 entries/page) repeated across 5000 rows so the column encodes
	// as a multi-page indexed encDict.
	const entries = 2200
	const blockRows = 5000
	dictVals := make([]string, entries)
	for e := range dictVals {
		var sb strings.Builder
		switch {
		case e < 12:
			fmt.Fprintf(&sb, "failed to place order template %04d ", e)
		case e < 24:
			fmt.Fprintf(&sb, "order place to failed template %04d ", e)
		case e%3 == 0:
			fmt.Fprintf(&sb, "alphaentry common template %04d ", e)
		case e%3 == 1:
			fmt.Fprintf(&sb, "betaentry common template %04d ", e)
		default:
			fmt.Fprintf(&sb, "znormal entry template %04d ", e)
		}
		for k := range 110 {
			fmt.Fprintf(&sb, "tok%02d%04x ", k, uint32((e+1)*(k+3)*2654435761)&0xffff)
		}
		dictVals[e] = sb.String()
	}
	docs := make([][]byte, blockRows)
	for i := range docs {
		// Repeat entry 0 every 16 rows so dictBuilder.sampleAllDistinct returns false.
		e := i % entries
		if i%16 == 0 {
			e = 0
		}
		docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"id":%d,"tmpl":%q}`,
			1_700_000_000_000_000+int64(i)*1000, i, dictVals[e]))
	}
	tbl := buildTable(t, docs, "ts", layout{name: "dict", blockRows: blockRows, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()

	// Confirm tmpl is a paged, indexed encDict column.
	p := snap.Parts()[0].Part
	var blk part.Block
	if err := p.OpenBlock(0, &blk); err != nil {
		t.Fatal(err)
	}
	tid, _ := p.PathID("tmpl")
	tref, ok := blk.Column(tid, vec.KindString)
	if !ok || !tref.Dict() || !tref.Paged() {
		t.Fatalf("expected paged encDict for tmpl, got ok=%v ref=%+v", ok, tref)
	}
	x, err := blk.Words(tref)
	if err != nil || x == nil || !x.Entries() {
		t.Fatalf("expected entry-based WordIndex on tmpl, got x=%v err=%v", x, err)
	}

	anyPhrase := func(s string) *exec.Expr { return exec.MatchAny(tokenfilter.Phrase(s, 0)) }
	countPlan := func(f *exec.Expr) *exec.Aggregate {
		return &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
	}

	for _, tc := range []struct {
		name           string
		phrase         string
		wantPagesRead  bool
		wantPagesSkip  bool
		wantEmptyByLst bool
	}{
		{"sparse dict phrase hits", "failed to place order", true, true, false},
		{"sparse dict phrase zero hits", "place to order failed", true, true, false},
		{"empty dict intersection", "alphaentry betaentry", false, false, true},
		{"dense dict phrase fallback", "common template", false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := anyPhrase(tc.phrase)
			res, err := exec.Run(context.Background(), snap, countPlan(f), exec.Options{Workers: 1, Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			raw, err := exec.Run(context.Background(), snap, countPlan(f), exec.Options{Workers: 1, Forgetful: true, ScanText: true})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(resultRows(res), resultRows(raw)) {
				t.Fatalf("got %v, ScanText got %v", resultRows(res), resultRows(raw))
			}
			if tc.wantPagesRead && (res.Stats.TextPagesRead == 0 || (tc.wantPagesSkip && res.Stats.TextPagesSkipped == 0)) {
				t.Fatalf("expected partial page reads, got %+v", res.Stats)
			}
			if tc.wantEmptyByLst && (res.Stats.WordsByList == 0 || res.Stats.TextPagesRead != 0) {
				t.Fatalf("expected empty list pruning without text reads, got %+v", res.Stats)
			}
		})
	}
}

func BenchmarkEvalAnyWideLogs(b *testing.B) {
	const blocks = 8
	const blockRows = 16384
	docs := wideLogDocs(blocks * blockRows)
	tbl := buildTable(b, docs, "ts", layout{name: "bench", blockRows: blockRows, parts: 1, shared: true})
	snap := tbl.Snapshot()
	defer snap.Release()

	queries := []struct {
		name   string
		filter *exec.Expr
	}{
		{"word_error", exec.MatchAny(tokenfilter.Word("error").IgnoreCase())},
		{"phrase_order", exec.MatchAny(tokenfilter.Phrase("failed to place order", 0))},
		{"phrase_empty_intersection", exec.MatchAny(tokenfilter.Phrase("alphaonly betaonly", 0))},
	}

	for _, q := range queries {
		plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: q.filter},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
		b.Run(q.name+"/hot", func(b *testing.B) {
			// Warm up once.
			if _, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true}); err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			var last exec.Stats
			for range b.N {
				res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
				if err != nil {
					b.Fatal(err)
				}
				last = res.Stats
			}
			b.ReportMetric(float64(last.HeldBytes), "held_B")
			b.ReportMetric(float64(last.ColumnsSearched), "cols_searched")
			b.ReportMetric(float64(last.TextPagesRead), "pages_read")
			b.ReportMetric(float64(last.TextPagesSkipped), "pages_skipped")
		})
		b.Run(q.name+"/cold_advise", func(b *testing.B) {
			var asks, askBytes atomic.Int64
			for _, h := range snap.Parts() {
				h.Part.SetReadAhead(func(_, n int) {
					asks.Add(1)
					askBytes.Add(int64(n))
				})
			}
			b.ResetTimer()
			for range b.N {
				for _, h := range snap.Parts() {
					h.Part.ForgetReadAhead()
				}
				asks.Store(0)
				askBytes.Store(0)
				if _, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true}); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(asks.Load()), "advise_calls")
			b.ReportMetric(float64(askBytes.Load()), "advise_B")
		})
	}
}
