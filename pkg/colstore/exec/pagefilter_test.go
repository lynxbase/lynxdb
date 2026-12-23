package exec_test

import (
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func buildPageFilterExecTable(t *testing.T) *colstore.Table {
	t.Helper()
	const blocks = 3
	const rowsPerBlock = 16384
	rng := rand.New(rand.NewSource(123))

	common := strings.Fields(
		"the be to of and a in that have i it for not on with he as you do at this but his by from they we say her she or an will my one all would there their what so up out if about who get which go me when make can like time no just him know take people into year your good some could them see other than then now look only come its over think also back after use two how our work first well way even new want because any these give day most us today morning night music news world",
	)
	vocab := make([]string, 10000)
	for i := range vocab {
		vocab[i] = fmt.Sprintf("tok%05d", i)
	}
	// 1200 long dictionary entries (>pageValues and >1.5 MiB raw -> ~6-page encDict)
	// with realistic text + rare words so WordIndex leaves rare tokens unlisted.
	dictEntries := make([]string, 1200)
	for i := range dictEntries {
		var sb strings.Builder
		fmt.Fprintf(&sb, "love the entry%04d ", i)
		for range 4 {
			fmt.Fprintf(&sb, "%s ", vocab[rng.Intn(len(vocab))])
		}
		for range 180 {
			sb.WriteString(common[rng.Intn(len(common))])
			sb.WriteByte(' ')
		}
		if i == 5 {
			sb.WriteString("the dictquasar ")
		}
		if i == 1180 {
			sb.WriteString("dictpulsar ")
		}
		dictEntries[i] = sb.String()
	}

	docs := make([][]byte, 0, blocks*rowsPerBlock)
	baseTime := int64(1700000000) * 1e9
	for blk := range blocks {
		for r := range rowsPerBlock {
			var txt strings.Builder
			if r%3 == 0 {
				txt.WriteString("love ")
			}
			for k := range 10 {
				if k > 0 {
					txt.WriteByte(' ')
				}
				txt.WriteString(common[rng.Intn(len(common))])
			}
			for range 4 {
				txt.WriteByte(' ')
				u := rng.Float64()
				txt.WriteString(vocab[int(u*u*u*u*float64(len(vocab)))])
			}
			if blk == 0 && (r == 900 || r == 905) {
				txt.WriteString(" the earthquake")
			}
			if blk == 0 && r == 15000 {
				txt.WriteString(" tsunami")
			}
			if blk == 1 && r == 12000 {
				txt.WriteString(" hurricane")
			}
			dictIdx := r % len(dictEntries)
			if r == rowsPerBlock/64 {
				dictIdx = 0
			}
			var doc strings.Builder
			fmt.Fprintf(&doc, `{"ts":%d,"text":%q,"dict":%q`, baseTime+int64(blk*rowsPerBlock+r)*1000, txt.String(), dictEntries[dictIdx])
			if r%2 == 0 {
				var sp strings.Builder
				sp.WriteString(txt.String())
				if blk == 2 && r == 1000 {
					sp.WriteString(" meteor")
				}
				fmt.Fprintf(&doc, `,"sparse":%q,"sparse_peer":%d`, sp.String(), r)
			}
			var vtxt strings.Builder
			vtxt.WriteString(txt.String())
			if blk == 1 && r == 15500 {
				vtxt.WriteString(" comet")
			}
			fmt.Fprintf(&doc, `,"tags":["feed",%q]}`, vtxt.String())
			docs = append(docs, []byte(doc.String()))
		}
	}

	return buildTable(t, docs, "ts", layout{name: "pf", blockRows: rowsPerBlock, parts: 1, shared: true})
}

func TestPageFilterDifferentialAndStats(t *testing.T) {
	tbl := buildPageFilterExecTable(t)
	snap := tbl.Snapshot()
	defer snap.Release()

	textCol := exec.Col("text", exec.KindAny)
	sparseCol := exec.Col("sparse", exec.KindAny)
	dictCol := exec.Col("dict", exec.KindAny)

	countPlan := func(f *exec.Expr) *exec.Aggregate {
		return &exec.Aggregate{
			Input: &exec.Scan{Filter: f},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		}
	}

	cases := []struct {
		name             string
		filter           *exec.Expr
		wantSkip         bool
		wantZeroPages    bool
		wantDirCount     bool
		checkSmallHeld   bool
		checkLessAdvised bool
	}{
		{
			name:             "rare_unlisted_word_flat",
			filter:           exec.Match(textCol, tokenfilter.Word("earthquake").IgnoreCase()),
			wantSkip:         true,
			checkSmallHeld:   true,
			checkLessAdvised: true,
		},
		{
			name:             "rare_unlisted_word_sparse",
			filter:           exec.Match(sparseCol, tokenfilter.Word("meteor").IgnoreCase()),
			wantSkip:         true,
			checkSmallHeld:   true,
			checkLessAdvised: true,
		},
		{
			name:             "rare_unlisted_word_dict",
			filter:           exec.Match(dictCol, tokenfilter.Word("dictquasar").IgnoreCase()),
			wantSkip:         true,
			checkSmallHeld:   true,
			checkLessAdvised: true,
		},
		{
			name:     "mixed_listed_and_unlisted_phrase_flat",
			filter:   exec.Match(textCol, tokenfilter.Phrase("the earthquake", 0)),
			wantSkip: true,
		},
		{
			name:     "mixed_listed_and_unlisted_phrase_dict",
			filter:   exec.Match(dictCol, tokenfilter.Phrase("the dictquasar", 0)),
			wantSkip: true,
		},
		{
			name:     "two_unlisted_words_on_distant_pages_phrase",
			filter:   exec.Match(textCol, tokenfilter.Phrase("earthquake tsunami", 0)),
			wantSkip: true,
		},
		{
			name: "or_two_unlisted_words",
			filter: exec.Or(
				exec.Match(textCol, tokenfilter.Word("earthquake").IgnoreCase()),
				exec.Match(textCol, tokenfilter.Word("hurricane").IgnoreCase()),
			),
			wantSkip:       true,
			checkSmallHeld: true,
		},
		{
			name: "or_listed_and_unlisted_words",
			filter: exec.Or(
				exec.Match(textCol, tokenfilter.Word("love").IgnoreCase()),
				exec.Match(textCol, tokenfilter.Word("earthquake").IgnoreCase()),
			),
			wantSkip:       true,
			checkSmallHeld: true,
		},
		{
			name:           "free_text_rare_word_flat",
			filter:         exec.MatchAny(tokenfilter.Word("hurricane").IgnoreCase()),
			wantSkip:       true,
			checkSmallHeld: true,
		},
		{
			name:           "free_text_rare_word_variant",
			filter:         exec.MatchAny(tokenfilter.Word("comet").IgnoreCase()),
			wantSkip:       true,
			checkSmallHeld: true,
		},
		{
			name:           "free_text_rare_word_dict",
			filter:         exec.MatchAny(tokenfilter.Word("dictpulsar").IgnoreCase()),
			wantSkip:       true,
			checkSmallHeld: true,
		},
		{
			name:     "free_text_mixed_listed_and_unlisted_phrase",
			filter:   exec.MatchAny(tokenfilter.Phrase("the earthquake", 0)),
			wantSkip: true,
		},
		{
			name:          "control_listed_word",
			filter:        exec.Match(textCol, tokenfilter.Word("love").IgnoreCase()),
			wantZeroPages: true,
			wantDirCount:  true,
		},
	}

	type runOut struct {
		res      *exec.Result
		pfAdvise int64
	}
	pfRuns := make([]runOut, len(cases))
	// Drain any pooled full-column scratch buffers from earlier tests before
	// running page-filtered queries, so HeldBytes reflects streaming memory.
	runtime.GC()
	runtime.GC()
	for i, tc := range cases {
		plan := countPlan(tc.filter)
		var pfAdvise atomic.Int64
		for _, h := range snap.Parts() {
			h.Part.SetReadAhead(func(_, n int) { pfAdvise.Add(int64(n)) })
			h.Part.ForgetReadAhead()
		}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		pfRuns[i] = runOut{res: res, pfAdvise: pfAdvise.Load()}
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := countPlan(tc.filter)
			res := pfRuns[i].res
			pfAdvise := pfRuns[i].pfAdvise
			var rawAdvise atomic.Int64
			for _, h := range snap.Parts() {
				h.Part.SetReadAhead(func(_, n int) { rawAdvise.Add(int64(n)) })
				h.Part.ForgetReadAhead()
			}
			raw, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true, ScanText: true})
			if err != nil {
				t.Fatal(err)
			}
			for _, h := range snap.Parts() {
				h.Part.SetReadAhead(nil)
			}

			if !slices.Equal(resultRows(res), resultRows(raw)) {
				t.Fatalf("count mismatch: got %v, ScanText got %v", resultRows(res), resultRows(raw))
			}

			// Also verify exact row-level projection parity (ts values).
			rowPlan := &exec.Project{
				Input: &exec.Scan{Filter: tc.filter},
				Exprs: []exec.Named{{Name: "ts", Expr: exec.Col("ts", exec.KindAny)}},
			}
			gotRows, err := exec.Run(context.Background(), snap, rowPlan, exec.Options{Workers: 1, Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			wantRows, err := exec.Run(context.Background(), snap, rowPlan, exec.Options{Workers: 1, Forgetful: true, ScanText: true})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(resultRows(gotRows), resultRows(wantRows)) {
				t.Fatalf("row projection mismatch: got %d rows, want %d rows", gotRows.Rows, wantRows.Rows)
			}

			if tc.wantSkip && res.Stats.TextPagesSkipped == 0 {
				t.Fatalf("expected TextPagesSkipped > 0, got stats=%+v", res.Stats)
			}
			if tc.wantZeroPages && res.Stats.TextPagesRead != 0 {
				t.Fatalf("expected TextPagesRead == 0, got stats=%+v", res.Stats)
			}
			if tc.wantDirCount && res.Stats.CountedByDirectory == 0 {
				t.Fatalf("expected CountedByDirectory > 0, got stats=%+v", res.Stats)
			}
			if tc.checkSmallHeld && res.Stats.HeldBytes*4 >= raw.Stats.HeldBytes {
				t.Fatalf("expected HeldBytes (%d) << ScanText HeldBytes (%d)", res.Stats.HeldBytes, raw.Stats.HeldBytes)
			}
			if tc.checkLessAdvised && pfAdvise >= rawAdvise.Load() {
				t.Fatalf("expected cold advised bytes (%d) < ScanText (%d)", pfAdvise, rawAdvise.Load())
			}
		})
	}
}
