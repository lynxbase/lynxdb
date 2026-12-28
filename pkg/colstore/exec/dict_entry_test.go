package exec_test

import (
	"bytes"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildDictEntryTestSnap(t *testing.T, docs [][]byte, opts part.Options, blockRows int) *colstore.Snapshot {
	t.Helper()
	s, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
		TimeFields:    []string{"ts"},
		BlockRows:     blockRows,
		MergeFanIn:    -1,
		FlushInterval: -1,
		FlushLevel:    part.LevelFastest,
		Part:          opts,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	half := len(docs) / 2
	for _, chunk := range [][][]byte{docs[:half], docs[half:]} {
		var lines []byte
		for _, doc := range chunk {
			lines = append(append(lines, doc...), '\n')
		}
		if _, err := s.Append(lines); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	snap, err := s.ReadSnapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(snap.Release)

	return snap
}

func TestDictEntryBooleanFiltersAgreeWithText(t *testing.T) {
	t.Parallel()
	const blockRows = 4096
	r := rand.New(rand.NewSource(2810))
	filler := []string{"alpha", "beta", "gamma", "delta", "service", "worker", "status"}
	docs := make([][]byte, 4*blockRows)
	for i := range docs {
		blk := i / blockRows
		var entry int
		if r.Intn(2) == 0 {
			entry = r.Intn(40)
		} else {
			entry = r.Intn(600)
		}
		body := fmt.Sprintf("tmpl %04d %s payload %08x", entry, filler[entry%len(filler)], entry*2654435761)
		if entry%5 == 0 {
			body += " error"
		}
		if entry%7 == 0 {
			body += " failed"
		}
		if entry%11 == 0 {
			body += " charge"
		}
		if entry%13 == 0 {
			body += " cache"
		}
		if blk%2 == 0 {
			if entry%17 == 0 {
				body += " order"
			}
			if entry%19 == 0 {
				body += " payment"
			}
		} else if entry%17 == 1 && entry%7 != 0 {
			body += " order"
		}
		if entry == 37 {
			body += " rareneedle"
		}

		// Sparse encDict column with nulls, missing values, and integer types.
		sparseField := ""
		switch i % 9 {
		case 0:
			sparseField = ""
		case 1:
			sparseField = `,"sbody":null`
		case 2:
			sparseField = `,"sbody":42`
		default:
			sparseField = fmt.Sprintf(`,"sbody":%q`, body)
		}

		// Small counted encDict column (<= 80 entries).
		sm := r.Intn(80)
		small := fmt.Sprintf("small_%02d", sm)
		if sm%3 == 0 {
			small += " error"
		}
		if sm%5 == 0 {
			small += " failed"
		}
		if sm%7 == 0 {
			small += " charge"
		}
		if sm%11 == 0 {
			small += " cache"
		}

		// Flat column for matchNotSelected.
		flat := fmt.Sprintf("flat %s %016x %08x", filler[r.Intn(len(filler))], r.Uint64(), r.Uint32())
		if i%40 == 0 {
			flat += " rarehit"
		}
		if i%3 == 0 {
			flat += " exclude"
		}
		sparseFlat := ""
		if i%4 != 0 {
			sparseFlat = fmt.Sprintf(`,"sflat":%q`, flat)
		}

		// Secondary columns for multi_match.
		extra := ""
		switch blk {
		case 0:
			if i%64 == 0 {
				extra = `,"err_details":"failed order retry","details":"order ok"`
			}
		case 1:
			if i%32 == 0 {
				extra = `,"err_details":"timeout","details":"healthy"`
			}
		case 2:
			if i%16 == 0 {
				extra = fmt.Sprintf(`,"err_details":"case %d failed","details":"case %d order"`, i%20, i%25)
			}
		}

		docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"svc":"s%d","body":%q,"small":%q,"flat":%q%s%s%s}`,
			1_700_000_000_000_000+int64(i)*1000, blk%2, body, small, flat, sparseField, sparseFlat, extra))
	}

	w := func(col, word string) *exec.Expr {
		return exec.Match(anyOf(col), tokenfilter.Word(word).IgnoreCase())
	}
	pfx := func(col, p string) *exec.Expr {
		return exec.Match(anyOf(col), tokenfilter.Prefix(p).IgnoreCase())
	}
	notField := func(col, word string) *exec.Expr {
		return exec.Eq(w(col, word), exec.Bool(false))
	}
	timeMid := exec.Ge(exec.Time(), exec.Int(1_700_000_000_000_000+int64(blockRows+500)*1000))

	filters := []struct {
		name string
		expr *exec.Expr
	}{
		{"q09_msm2_body", exec.AtLeast(2, w("body", "error"), w("body", "failed"), w("body", "charge"), w("body", "cache"))},
		{"msm3_6word_body", exec.AtLeast(3, w("body", "error"), w("body", "failed"), w("body", "charge"), w("body", "cache"), w("body", "order"), w("body", "payment"))},
		{"msm2_with_unlisted", exec.AtLeast(2, w("body", "error"), w("body", "rareneedle"), w("body", "charge"), w("body", "missingword"))},
		{"msm2_sparse_body", exec.AtLeast(2, w("sbody", "error"), w("sbody", "failed"), w("sbody", "charge"), w("sbody", "cache"))},
		{"msm2_sparse_with_not_logical", exec.AtLeast(2, w("sbody", "error"), exec.Not(w("sbody", "cache")), w("sbody", "failed"))},
		{"msm2_counted_small", exec.AtLeast(2, w("small", "error"), w("small", "failed"), w("small", "charge"), w("small", "cache"))},
		{"msm_nested", exec.AtLeast(2, exec.And(w("body", "error"), w("body", "failed")), exec.Or(w("body", "charge"), pfx("body", "pay")), notField("body", "cache"))},
		{"q28_and_not_field", exec.And(w("body", "error"), notField("body", "cache"))},
		{"q28_and_not_logical", exec.And(w("body", "error"), exec.Not(w("body", "cache")))},
		{"q28_sparse_and_not_field", exec.And(w("sbody", "error"), notField("sbody", "cache"))},
		{"q28_sparse_not_logical_only", exec.And(exec.Not(w("sbody", "error")), exec.Not(w("sbody", "failed")))},
		{"q28_sparse_not_field_only", exec.And(notField("sbody", "error"), notField("sbody", "failed"))},
		{"q29_and_and_not", exec.And(w("body", "error"), w("body", "failed"), notField("body", "charge"))},
		{"q29_with_time", exec.And(timeMid, w("body", "error"), w("body", "failed"), notField("body", "charge"))},
		{"q29_unlisted_neg", exec.And(w("body", "error"), notField("body", "rareneedle"))},
		{"or_mixed_body", exec.Or(w("body", "error"), pfx("body", "pay"), notField("body", "cache"))},
		{"or_sparse_logical_not", exec.Or(w("sbody", "error"), exec.Not(w("sbody", "failed")))},
		{"multi_match_best_fields", exec.Or(
			exec.And(w("body", "failed"), w("body", "order")),
			exec.And(w("err_details", "failed"), w("err_details", "order")),
			exec.And(w("details", "failed"), w("details", "order")),
		)},
		{"multi_match_cross_fields", exec.And(
			exec.Or(w("body", "failed"), w("err_details", "failed"), w("details", "failed")),
			exec.Or(w("body", "order"), w("err_details", "order"), w("details", "order")),
		)},
		{"flat_not_selected_within", exec.And(w("flat", "rarehit"), notField("flat", "exclude"))},
		{"flat_not_selected_logical", exec.And(w("flat", "rarehit"), exec.Not(w("flat", "exclude")))},
		{"sflat_not_selected_within", exec.And(w("flat", "rarehit"), notField("sflat", "exclude"))},
		{"sflat_not_selected_logical", exec.And(w("flat", "rarehit"), exec.Not(w("sflat", "exclude")))},
		{"cross_dict_not_selected_within", exec.And(w("flat", "rarehit"), notField("sbody", "cache"))},
		{"cross_dict_not_selected_logical", exec.And(w("flat", "rarehit"), exec.Not(w("sbody", "cache")))},
	}

	for _, mode := range []struct {
		name string
		opts part.Options
	}{
		{"indexed", part.Options{}},
		{"unindexed", part.Options{NoWordIndex: true}},
		{"partdict", part.Options{Dictionary: true}},
	} {
		snap := buildDictEntryTestSnap(t, docs, mode.opts, blockRows)
		t.Run(mode.name, func(t *testing.T) {
			for _, tc := range filters {
				t.Run(tc.name, func(t *testing.T) {
					scan := &exec.Scan{Filter: tc.expr}
					plans := []struct {
						name string
						node exec.Node
					}{
						{"count", &exec.Aggregate{Input: scan, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}},
						{"grouped", &exec.Aggregate{Input: scan, Keys: []exec.Named{named("svc", anyOf("svc"))}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}},
						{"project", &exec.Project{Input: scan, Exprs: []exec.Named{named("ts", num("ts"))}}},
					}
					for _, pl := range plans {
						gotRes, err := exec.Run(t.Context(), snap, pl.node, exec.Options{Workers: 1, Forgetful: true})
						if err != nil {
							t.Fatalf("%s indexed err: %v", pl.name, err)
						}
						wantRes, err := exec.Run(t.Context(), snap, pl.node, exec.Options{Workers: 1, Forgetful: true, ScanText: true})
						if err != nil {
							t.Fatalf("%s scanText err: %v", pl.name, err)
						}
						got, want := resultRows(gotRes), resultRows(wantRes)
						slices.Sort(got)
						slices.Sort(want)
						if !slices.Equal(got, want) {
							t.Fatalf("%s mismatch: got %d rows (%v), want %d rows (%v)", pl.name, len(got), got[:min(5, len(got))], len(want), want[:min(5, len(want))])
						}
					}
				})
			}
		})
	}
}

// TestDictEntrySkipsCodesWhenEmptyOrCounted verifies that entry-space boolean
// evaluation never touches dictionary row codes when zero entries survive or
// when the dictionary stores per-entry counts (flagCounts).
func TestDictEntrySkipsCodesWhenEmptyOrCounted(t *testing.T) {
	t.Parallel()
	const rows = 4096
	r := rand.New(rand.NewSource(282))
	batch := shred.NewBatch(shred.Options{TimeField: "ts"})
	for i := range rows {
		// Uncounted dict (~400 entries) where "alpha" and "beta" never co-occur
		// in the same entry.
		e := r.Intn(400)
		if i%2 == 0 {
			e = r.Intn(30)
		}
		var body string
		if e%2 == 0 {
			body = fmt.Sprintf("even_entry_%04d alpha payload %08x", e, e*2654435761)
		} else {
			body = fmt.Sprintf("odd_entry_%04d beta payload %08x", e, e*2246822519)
		}
		// Counted dict (<= 50 entries) with overlapping words.
		s := r.Intn(50)
		small := fmt.Sprintf("s%02d", s)
		if s%2 == 0 {
			small += " error"
		}
		if s%3 == 0 {
			small += " failed"
		}
		if s%5 == 0 {
			small += " charge"
		}
		line := fmt.Sprintf(`{"ts":%d,"body":%q,"small":%q}`, 1_700_000_000_000_000+int64(i)*1000, body, small)
		if err := batch.AddJSON([]byte(line), 0); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{})
	if err := w.WriteBatch(batch); err != nil || w.Close() != nil {
		t.Fatal("write part failed")
	}
	raw := buf.Bytes()
	p, err := part.Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	var blk part.Block
	if err := p.OpenBlock(0, &blk); err != nil {
		t.Fatal(err)
	}

	// Locate and corrupt BOTH body and small codes sections so any call to
	// DecodeCodes or CountDictCodes would fail with ErrCorrupt.
	corrupted := slices.Clone(raw)
	for _, colName := range []string{"body", "small"} {
		id, ok := p.PathID(colName)
		if !ok {
			t.Fatalf("missing path %s", colName)
		}
		ref, ok := blk.Column(id, vec.KindString)
		if !ok || !ref.Dict() {
			t.Fatalf("%s want encDict", colName)
		}
		if colName == "small" && !ref.Counted() {
			t.Fatalf("small want counted encDict")
		}
		var asked [][2]int
		p.SetReadAhead(func(off, n int) { asked = append(asked, [2]int{off, off + n}) })
		p.ForgetReadAhead()
		if colName == "small" {
			blk.Ahead([]part.Want{{ID: id, Use: part.UseCounts}})
			asked = asked[:0]
		}
		var tmp vec.Column
		if _, _, err := blk.DecodeCodes(ref, &tmp); err != nil {
			t.Fatalf("DecodeCodes(%s): %v", colName, err)
		}
		p.SetReadAhead(nil)
		if len(asked) == 0 {
			t.Fatalf("expected codes readAhead for %s", colName)
		}
		codesSpan := asked[0]
		corrupted[codesSpan[0]] ^= 0xFF
		corrupted[codesSpan[1]-1] ^= 0xFF
	}
	blk.ReleaseBlock()

	openSnap := func(data []byte) (*colstore.Table, *colstore.Snapshot) {
		t.Helper()
		op, err := part.Open(data)
		if err != nil {
			t.Fatal(err)
		}
		tbl := colstore.NewTable()
		if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(op, nil)}, nil); err != nil {
			t.Fatal(err)
		}

		return tbl, tbl.Snapshot()
	}

	goodTbl, goodSnap := openSnap(raw)
	defer goodSnap.Release()
	defer goodTbl.Close()

	badTbl, badSnap := openSnap(corrupted)
	defer badSnap.Release()
	defer badTbl.Close()

	word := func(col, s string) *exec.Expr {
		return exec.Match(anyOf(col), tokenfilter.Word(s).IgnoreCase())
	}
	queries := []*exec.Expr{
		// Zero surviving entries in uncounted encDict: must never unpack codes.
		exec.And(word("body", "alpha"), word("body", "beta")),
		exec.AtLeast(2, word("body", "alpha"), word("body", "beta")),
		// Non-zero surviving entries in counted encDict: must sum DecodeCounts.
		exec.AtLeast(2, word("small", "error"), word("small", "failed"), word("small", "charge")),
		exec.And(word("small", "error"), exec.Eq(word("small", "failed"), exec.Bool(false))),
		exec.Or(word("small", "error"), word("small", "charge")),
	}
	for i, f := range queries {
		plan := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
		want, err := exec.Run(t.Context(), goodSnap, plan, exec.Options{Workers: 1, Forgetful: true, ScanText: true})
		if err != nil {
			t.Fatalf("query %d baseline: %v", i, err)
		}
		got, err := exec.Run(t.Context(), badSnap, plan, exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			t.Fatalf("query %d unexpectedly read codes: %v", i, err)
		}
		if !slices.Equal(resultRows(got), resultRows(want)) {
			t.Fatalf("query %d got %v, want %v", i, resultRows(got), resultRows(want))
		}
	}
}

// TestMatchNotSelectedSkipsTextPages verifies that an unlisted negated match
// (predNot{within: true}) after a selective filter tests only the surviving
// rows and skips untouched text pages on a paged flat column.
func TestMatchNotSelectedSkipsTextPages(t *testing.T) {
	t.Parallel()
	const blockRows = 4096
	r := rand.New(rand.NewSource(283))
	docs := make([][]byte, 2*blockRows)
	pad := "padding_token_alpha padding_token_beta padding_token_gamma padding_token_delta"
	for i := range docs {
		rare := "common"
		if i%blockRows == 100 || i%blockRows == 101 {
			rare = "veryrare"
		}
		exc := ""
		if i%2 == 0 {
			exc = " exclude"
		}
		docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"tag":%q,"msg":"%s row %016x %016x%s"}`,
			1_700_000_000_000_000+int64(i)*1000, rare, pad, r.Uint64(), r.Uint64(), exc))
	}
	snap := buildDictEntryTestSnap(t, docs, part.Options{NoWordIndex: true}, blockRows)
	filter := exec.And(
		exec.Eq(anyOf("tag"), exec.Str("veryrare")),
		exec.Eq(exec.Match(anyOf("msg"), tokenfilter.Word("exclude").IgnoreCase()), exec.Bool(false)),
	)
	plan := &exec.Aggregate{Input: &exec.Scan{Filter: filter}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
	got, err := exec.Run(t.Context(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	want, err := exec.Run(t.Context(), snap, plan, exec.Options{Workers: 1, Forgetful: true, ScanText: true})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(resultRows(got), resultRows(want)) {
		t.Fatalf("got %v, want %v", resultRows(got), resultRows(want))
	}
	if got.Stats.TextPagesSkipped == 0 {
		t.Fatalf("expected matchNotSelected to skip untouched text pages, got stats=%+v", got.Stats)
	}
}

func TestDictEntryOrInequalityPreservesPriorMatches(t *testing.T) {
	t.Parallel()
	docs := make([][]byte, 0, 8)
	for i := range 4 {
		docs = append(docs,
			[]byte(fmt.Sprintf(`{"ts":%d,"s":"a"}`, 1_700_000_000_000_000+int64(i*2)*1000)),
			[]byte(fmt.Sprintf(`{"ts":%d,"s":"b"}`, 1_700_000_000_000_000+int64(i*2+1)*1000)),
		)
	}
	snap := buildDictEntryTestSnap(t, docs, part.Options{}, 64)

	filters := []struct {
		name   string
		filter *exec.Expr
	}{
		{"ne_a_or_ne_b", exec.Or(exec.Ne(anyOf("s"), exec.Str("a")), exec.Ne(anyOf("s"), exec.Str("b")))},
		{"ne_b_or_ne_a", exec.Or(exec.Ne(anyOf("s"), exec.Str("b")), exec.Ne(anyOf("s"), exec.Str("a")))},
		{"eq_a_or_ne_a", exec.Or(exec.Eq(anyOf("s"), exec.Str("a")), exec.Ne(anyOf("s"), exec.Str("a")))},
		{"at_least_1_ne", exec.AtLeast(1, exec.Ne(anyOf("s"), exec.Str("a")), exec.Ne(anyOf("s"), exec.Str("b")))},
	}
	for _, tc := range filters {
		t.Run(tc.name, func(t *testing.T) {
			plan := &exec.Aggregate{Input: &exec.Scan{Filter: tc.filter}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
			got, err := exec.Run(t.Context(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			want, err := exec.Run(t.Context(), snap, plan, exec.Options{Workers: 1, Forgetful: true, ScanText: true})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(resultRows(got), resultRows(want)) {
				t.Fatalf("got %v, want %v", resultRows(got), resultRows(want))
			}
		})
	}
}
