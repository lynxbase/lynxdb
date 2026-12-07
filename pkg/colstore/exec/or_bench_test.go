package exec_test

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func buildOrBenchSnap(b *testing.B, docs [][]byte, opts part.Options, blockRows int) *colstore.Snapshot {
	b.Helper()
	s, err := colstore.OpenStore(b.TempDir(), colstore.StoreOptions{
		TimeFields:    []string{"ts"},
		BlockRows:     blockRows,
		MergeFanIn:    -1,
		FlushInterval: -1,
		FlushLevel:    part.LevelFastest,
		Part:          opts,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { s.Close() })
	half := len(docs) / 2
	for _, chunk := range [][][]byte{docs[:half], docs[half:]} {
		var lines []byte
		for _, doc := range chunk {
			lines = append(append(lines, doc...), '\n')
		}
		if _, err := s.Append(lines); err != nil {
			b.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			b.Fatal(err)
		}
	}
	if err := s.Compact(); err != nil {
		b.Fatal(err)
	}
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(snap.Release)

	return snap
}

// BenchmarkOrWordSearch measures multi-term OR word queries on both compacted
// word-indexed stores (single-survivor and multi-survivor encDict and flat
// blocks) and unindexed stores (NoWordIndex, rare ~1.5% selectivity), plus
// single-word, AND, phrase, and 2-word rare OR regression guardrails.
func BenchmarkOrWordSearch(b *testing.B) {
	const (
		blockRows = 16384
		numBlocks = 12
		totalRows = blockRows * numBlocks
	)
	words8 := []string{"payment", "exception", "refused", "send", "confirmation", "email", "expected", "deadline"}
	filler := []string{"alpha", "beta", "gamma", "delta", "service", "worker", "status", "handler", "request", "cache", "timeout"}
	r := rand.New(rand.NewSource(101))

	// Compacted OTel-like corpus:
	// - "flat": flat log bodies with 8 query words; ~65% of blocks hold 1 word
	//   (single-survivor directoryCount peeling), ~25% hold 2-3 words, ~10% hold none.
	// - "dict": paged encDict log templates (~1500 templates/block) with same distribution.
	// - "rare": flat log bodies where all 8 words are rare (~0.2% each, ~1.5% total)
	//   so all 8 survive token filters in every block (mirrors unindexed Q08/Q32).
	docs := make([][]byte, totalRows)
	for i := range docs {
		blk := i / blockRows
		var flatExtra strings.Builder
		switch {
		case blk < 8:
			// Single-survivor blocks (8 of 12 = 67%).
			if i%50 == 0 {
				flatExtra.WriteByte(' ')
				flatExtra.WriteString(words8[blk%len(words8)])
			}
		case blk < 11:
			// Multi-survivor blocks (2-3 listed words).
			if i%50 == 0 {
				flatExtra.WriteByte(' ')
				flatExtra.WriteString(words8[blk%len(words8)])
			}
			if i%60 == 0 {
				flatExtra.WriteByte(' ')
				flatExtra.WriteString(words8[(blk+1)%len(words8)])
			}
		}
		var rareExtra string
		if i%64 == 0 {
			rareExtra = " " + words8[(i/64)%len(words8)]
		}
		entry := i % 1500
		dictBody := fmt.Sprintf("template %04d %s %s service payload details entry %08x %08x",
			entry, filler[entry%len(filler)], filler[(entry/3)%len(filler)], entry*2654435761, entry*2246822519)
		if blk < 8 && entry%40 == 0 {
			dictBody += " " + words8[blk%len(words8)]
		} else if blk >= 8 && blk < 11 {
			if entry%40 == 0 {
				dictBody += " " + words8[blk%len(words8)]
			}
			if entry%55 == 0 {
				dictBody += " " + words8[(blk+1)%len(words8)]
			}
		}
		docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"flat":"%s %s %s %s %s %s request %016x payload %08x%s","dict":%q,"rare":"%s %s %s %s %s %s request %016x payload %08x%s"}`,
			1_700_000_000_000_000+int64(i)*1000,
			filler[r.Intn(len(filler))], filler[r.Intn(len(filler))], filler[r.Intn(len(filler))],
			filler[r.Intn(len(filler))], filler[r.Intn(len(filler))], filler[r.Intn(len(filler))],
			r.Uint64(), r.Uint32(), flatExtra.String(),
			dictBody,
			filler[r.Intn(len(filler))], filler[r.Intn(len(filler))], filler[r.Intn(len(filler))],
			filler[r.Intn(len(filler))], filler[r.Intn(len(filler))], filler[r.Intn(len(filler))],
			r.Uint64(), r.Uint32(), rareExtra))
	}

	indexedSnap := buildOrBenchSnap(b, docs, part.Options{}, blockRows)
	unindexedSnap := buildOrBenchSnap(b, docs, part.Options{NoWordIndex: true}, blockRows)

	word := func(col, w string) *exec.Expr { return exec.Match(anyOf(col), tokenfilter.Word(w).IgnoreCase()) }
	orAll := func(col string) *exec.Expr {
		args := make([]*exec.Expr, len(words8))
		for i, w := range words8 {
			args[i] = word(col, w)
		}

		return exec.Or(args...)
	}
	tLo := exec.Ge(exec.Time(), exec.Int(0))
	tHi := exec.Le(exec.Time(), exec.Int(1_900_000_000_000_000_000))

	cases := []struct {
		name string
		snap *colstore.Snapshot
		plan exec.Node
	}{
		{
			name: "indexed_dict_8word_OR_count",
			snap: indexedSnap,
			plan: &exec.Aggregate{Input: &exec.Scan{Filter: exec.And(exec.And(tLo, tHi), orAll("dict"))}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}},
		},
		{
			name: "indexed_flat_8word_OR_count",
			snap: indexedSnap,
			plan: &exec.Aggregate{Input: &exec.Scan{Filter: exec.And(exec.And(tLo, tHi), orAll("flat"))}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}},
		},
		{
			name: "indexed_dict_8word_OR_project",
			snap: indexedSnap,
			plan: &exec.Project{Input: &exec.Scan{Filter: orAll("dict")}, Exprs: []exec.Named{named("ts", num("ts"))}},
		},
		{
			name: "unindexed_flat_8word_OR_count",
			snap: unindexedSnap,
			plan: &exec.Aggregate{Input: &exec.Scan{Filter: orAll("rare")}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}},
		},
		{
			name: "unindexed_dict_8word_OR_count",
			snap: unindexedSnap,
			plan: &exec.Aggregate{Input: &exec.Scan{Filter: orAll("dict")}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}},
		},
		{
			name: "guard_indexed_single_word",
			snap: indexedSnap,
			plan: &exec.Aggregate{Input: &exec.Scan{Filter: word("dict", "payment")}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}},
		},
		{
			name: "guard_unindexed_2word_rare_OR",
			snap: unindexedSnap,
			plan: &exec.Aggregate{Input: &exec.Scan{Filter: exec.Or(word("rare", "payment"), word("rare", "exception"))}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}},
		},
		{
			name: "guard_indexed_2word_AND",
			snap: indexedSnap,
			plan: &exec.Aggregate{Input: &exec.Scan{Filter: exec.And(word("flat", "payment"), word("flat", "service"))}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}},
		},
		{
			name: "guard_indexed_phrase",
			snap: indexedSnap,
			plan: &exec.Aggregate{Input: &exec.Scan{Filter: exec.Match(anyOf("dict"), tokenfilter.Word("service payload").IgnoreCase())}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}},
		},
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
			b.ReportMetric(float64(last.CountedByDirectory), "dir-blks")
		})
	}
}
