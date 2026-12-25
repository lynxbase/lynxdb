package exec_test

import (
	"context"
	"fmt"
	"math/rand"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func verifyDictEntryBenchSnap(b *testing.B, snap *colstore.Snapshot, indexed bool) {
	b.Helper()
	for _, h := range snap.Parts() {
		p := h.Part
		bodyID, ok := p.PathID("body")
		if !ok {
			b.Fatal("missing body path")
		}
		smallID, ok := p.PathID("small")
		if !ok {
			b.Fatal("missing small path")
		}
		flatID, ok := p.PathID("flat")
		if !ok {
			b.Fatal("missing flat path")
		}
		var blk part.Block
		for i := range p.NumBlocks() {
			if err := p.OpenBlock(i, &blk); err != nil {
				b.Fatal(err)
			}
			bodyRef, ok := blk.Column(bodyID, vec.KindString)
			if !ok || !bodyRef.Dict() || bodyRef.Counted() {
				b.Fatalf("block %d: body want uncounted encDict, got ok=%v dict=%v counted=%v", i, ok, ok && bodyRef.Dict(), ok && bodyRef.Counted())
			}
			if indexed {
				x, err := blk.Words(bodyRef)
				if err != nil || x == nil || !x.Entries() {
					b.Fatalf("block %d: body want entry WordIndex, got x=%v err=%v", i, x, err)
				}
			}
			smallRef, ok := blk.Column(smallID, vec.KindString)
			if !ok || !smallRef.Dict() || !smallRef.Counted() {
				b.Fatalf("block %d: small want counted encDict, got ok=%v dict=%v counted=%v", i, ok, ok && smallRef.Dict(), ok && smallRef.Counted())
			}
			flatRef, ok := blk.Column(flatID, vec.KindString)
			if !ok || flatRef.Dict() {
				b.Fatalf("block %d: flat want encFlat, got ok=%v dict=%v", i, ok, ok && flatRef.Dict())
			}
		}
		blk.ReleaseBlock()
	}
}

func buildDictEntryBenchDocs(numBlocks, blockRows int) [][]byte {
	totalRows := numBlocks * blockRows
	docs := make([][]byte, totalRows)
	r := rand.New(rand.NewSource(281))
	filler := []string{"alpha", "beta", "gamma", "delta", "service", "worker", "status", "handler", "request", "timeout", "trace"}
	for i := range docs {
		blk := i / blockRows
		// Cluster ~1,500 distinct OTel-style Body templates per 16,384-row block
		// with Zipf-like repeats so every block encodes Body as encDict with
		// WordIndex over entries (x.Entries() == true).
		var entry int
		if r.Intn(2) == 0 {
			entry = r.Intn(80)
		} else {
			entry = r.Intn(1500)
		}
		body := fmt.Sprintf("template %04d %s %s service payload details entry %08x %08x",
			entry, filler[entry%len(filler)], filler[(entry/3)%len(filler)], entry*2654435761, entry*2246822519)
		if entry%7 == 0 {
			body += " error"
		}
		if entry%11 == 0 {
			body += " failed"
		}
		if entry%13 == 0 {
			body += " charge"
		}
		if entry%17 == 0 {
			body += " cache"
		}
		// Only half the blocks have entries combining failed+order or 3+ words.
		if blk%2 == 0 {
			if entry%19 == 0 {
				body += " order"
			}
			if entry%23 == 0 {
				body += " payment"
			}
		} else {
			// Disjoint entries for failed and order on odd blocks so entry-space
			// AND settles to empty without unpacking Codes16.
			if entry%19 == 1 && entry%11 != 0 {
				body += " order"
			}
			if entry%23 == 1 && entry%7 != 0 && entry%11 != 0 {
				body += " payment"
			}
		}

		// Small counted dictionary (<= 180 entries) to exercise DecodeCounts.
		smallEntry := r.Intn(180)
		small := fmt.Sprintf("svc_%03d msg %s", smallEntry, filler[smallEntry%len(filler)])
		if smallEntry%5 == 0 {
			small += " error"
		}
		if smallEntry%7 == 0 {
			small += " failed"
		}
		if smallEntry%11 == 0 {
			small += " charge"
		}
		if smallEntry%13 == 0 {
			small += " cache"
		}

		// Flat high-cardinality column to exercise matchNotSelected.
		flat := fmt.Sprintf("%s %s %s %s request %016x payload %08x",
			filler[r.Intn(len(filler))], filler[r.Intn(len(filler))],
			filler[r.Intn(len(filler))], filler[r.Intn(len(filler))],
			r.Uint64(), r.Uint32())
		if i%64 == 0 {
			flat += " rarehit"
		}
		if i%3 == 0 {
			flat += " exclude"
		}

		// Secondary columns for multi_match: absent in most blocks, present
		// without matching words in some, and matching in one block.
		extra := ""
		switch {
		case blk == 0 && i%128 == 0:
			extra = `,"err_details":"failed order retry","details":"order completed"`
		case blk == 2 && i%64 == 0:
			extra = `,"err_details":"timeout retry","details":"ok"`
		}

		docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"body":%q,"small":%q,"flat":%q%s}`,
			1_700_000_000_000_000+int64(i)*1000, body, small, flat, extra))
	}

	return docs
}

func BenchmarkDictEntryWordFilters(b *testing.B) {
	const (
		blockRows = 16384
		numBlocks = 12
	)
	docs := buildDictEntryBenchDocs(numBlocks, blockRows)
	indexedSnap := buildOrBenchSnap(b, docs, part.Options{}, blockRows)
	unindexedSnap := buildOrBenchSnap(b, docs, part.Options{NoWordIndex: true}, blockRows)
	verifyDictEntryBenchSnap(b, indexedSnap, true)
	verifyDictEntryBenchSnap(b, unindexedSnap, false)

	w := func(col, word string) *exec.Expr {
		return exec.Match(anyOf(col), tokenfilter.Word(word).IgnoreCase())
	}
	notField := func(col, word string) *exec.Expr {
		return exec.Eq(w(col, word), exec.Bool(false))
	}
	countOf := func(f *exec.Expr) exec.Node {
		return &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
	}
	projOf := func(f *exec.Expr) exec.Node {
		return &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}}
	}

	q09Filter := exec.AtLeast(2, w("body", "error"), w("body", "failed"), w("body", "charge"), w("body", "cache"))
	msm6Filter := exec.AtLeast(3, w("body", "error"), w("body", "failed"), w("body", "charge"), w("body", "cache"), w("body", "order"), w("body", "payment"))
	smallMsm4Filter := exec.AtLeast(2, w("small", "error"), w("small", "failed"), w("small", "charge"), w("small", "cache"))
	mmBestFields := exec.Or(
		exec.And(w("body", "failed"), w("body", "order")),
		exec.And(w("err_details", "failed"), w("err_details", "order")),
		exec.And(w("details", "failed"), w("details", "order")),
	)
	mmCrossFields := exec.And(
		exec.Or(w("body", "failed"), w("err_details", "failed"), w("details", "failed")),
		exec.Or(w("body", "order"), w("err_details", "order"), w("details", "order")),
	)
	q28Filter := exec.And(w("body", "error"), notField("body", "cache"))
	q29Filter := exec.And(w("body", "error"), w("body", "failed"), notField("body", "charge"))
	flatNotSel := exec.And(w("flat", "rarehit"), notField("flat", "exclude"))

	cases := []struct {
		name string
		snap *colstore.Snapshot
		plan exec.Node
	}{
		{"q09_msm2_indexed_count", indexedSnap, countOf(q09Filter)},
		{"q09_msm2_indexed_project", indexedSnap, projOf(q09Filter)},
		{"msm3_6word_indexed_count", indexedSnap, countOf(msm6Filter)},
		{"msm3_6word_indexed_project", indexedSnap, projOf(msm6Filter)},
		{"msm3_6word_unindexed_count", unindexedSnap, countOf(msm6Filter)},
		{"msm2_4word_counted_dict", indexedSnap, countOf(smallMsm4Filter)},
		{"multi_match_best_fields_count", indexedSnap, countOf(mmBestFields)},
		{"multi_match_cross_fields_count", indexedSnap, countOf(mmCrossFields)},
		{"multi_match_cross_fields_project", indexedSnap, projOf(mmCrossFields)},
		{"q28_and_not_indexed_count", indexedSnap, countOf(q28Filter)},
		{"q28_and_not_indexed_project", indexedSnap, projOf(q28Filter)},
		{"q28_and_not_unindexed_count", unindexedSnap, countOf(q28Filter)},
		{"q29_and_and_not_indexed_count", indexedSnap, countOf(q29Filter)},
		{"flat_match_not_selected_count", unindexedSnap, countOf(flatNotSel)},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var last exec.Stats
			for b.Loop() {
				res, err := exec.Run(context.Background(), tc.snap, tc.plan, exec.Options{Workers: 1, Forgetful: true})
				if err != nil {
					b.Fatal(err)
				}
				last = res.Stats
			}
			b.ReportMetric(float64(last.HeldBytes), "held-B")
			b.ReportMetric(float64(last.WordsByList), "lists/op")
			b.ReportMetric(float64(last.WordsByText), "text/op")
		})
	}
}
