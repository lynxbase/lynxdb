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

// BenchmarkOrWordSearchPostings uses the mixed-type messages from the
// differential tests. Both blocks contain overlapping lists for the common
// words. The mixed case also needs a text scan for an unlisted word.
func BenchmarkOrWordSearchPostings(b *testing.B) {
	const blockRows = 4096
	r := rand.New(rand.NewSource(23))
	docs := make([][]byte, 2*blockRows)
	for i := range docs {
		docs[i] = diffDoc(r, i, len(docs))
	}
	word := func(s string) *exec.Expr {
		return exec.Match(anyOf("msg"), tokenfilter.Word(s).IgnoreCase())
	}
	common, other := word("error"), word("failed")
	for _, store := range []struct {
		name string
		opts part.Options
	}{
		{"indexed", part.Options{}},
		{"unindexed", part.Options{NoWordIndex: true}},
	} {
		b.Run(store.name, func(b *testing.B) {
			snap := buildOrBenchSnap(b, docs, store.opts, blockRows)
			for _, tc := range []struct {
				name   string
				filter *exec.Expr
			}{
				{"word", common},
				{"not", exec.Not(common)},
				{"field_not", exec.Eq(common, exec.Bool(false))},
				{"and", exec.And(common, other)},
				{"and_not", exec.And(common, exec.Not(other))},
				{"and_field_not", exec.And(common, exec.Eq(other, exec.Bool(false)))},
				{"or", exec.Or(common, other)},
				{"mixed", exec.And(common, word("w6"))},
				{"phrase", word("error failed")},
			} {
				scan := &exec.Scan{Filter: tc.filter}
				count := &exec.Aggregate{Input: scan, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
				project := &exec.Project{Input: scan, Exprs: []exec.Named{named("ts", num("ts"))}}
				b.Run(tc.name+"/count", func(b *testing.B) { benchPostings(b, snap, count) })
				b.Run(tc.name+"/project", func(b *testing.B) { benchPostings(b, snap, project) })
			}
		})
	}
	b.Run("sparse", func(b *testing.B) {
		const rows = 16384
		snap := buildOrBenchSnap(b, conjunctionDocs(rows), part.Options{}, rows)
		scan := &exec.Scan{Filter: exec.And(word("connection"), word("red"))}
		b.Run("count", func(b *testing.B) {
			benchPostings(b, snap, &exec.Aggregate{Input: scan, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}})
		})
		b.Run("project", func(b *testing.B) {
			benchPostings(b, snap, &exec.Project{Input: scan, Exprs: []exec.Named{named("ts", num("ts"))}})
		})
	})
}

func benchPostings(b *testing.B, snap *colstore.Snapshot, plan exec.Node) {
	opts := exec.Options{Workers: 1, Forgetful: true}
	var stats exec.Stats
	before := cpuTime()
	for b.Loop() {
		res, err := exec.Run(b.Context(), snap, plan, opts)
		if err != nil {
			b.Fatal(err)
		}
		stats = res.Stats
	}
	cpu := cpuTime() - before
	b.ReportMetric(cpu.Seconds()*1e3/float64(b.N), "cpu-ms/op")
	b.ReportMetric(float64(stats.HeldBytes), "held-B")
	b.ReportMetric(float64(stats.RowsMatched), "rows/op")
	b.ReportMetric(float64(stats.CountedByDirectory), "dir-blks")
	b.ReportMetric(float64(stats.WordsByList), "lists/op")
	b.ReportMetric(float64(stats.WordsByText), "text/op")
}

func conjunctionDocs(blockRows int) [][]byte {
	// The shortest token is rare in the first block and common in the
	// second. The last bitmap ends in a partial word.
	docs := make([][]byte, 2*blockRows-5)
	r := rand.New(rand.NewSource(375))
	for i := range docs {
		a, b := i%53 == 0, i%3 != 0
		if i >= blockRows {
			a, b = b, a
		}
		msg := "service"
		if a {
			msg += " red"
		}
		if b {
			msg += " connection"
		}
		if i%2 == 0 {
			msg += " error"
		}
		if i%5 != 0 {
			msg += " failed"
		}
		other := "processed"
		if i%7 < 3 {
			other = "failed"
		}
		field := fmt.Sprintf(`,"detail":"task %s request %016x payload %016x"`, other, r.Uint64(), r.Uint64())
		switch i % 11 {
		case 0:
			field = ""
		case 1:
			field = `,"detail":null`
		case 2:
			field = `,"detail":123`
		}
		docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"msg":"%s request %016x payload %016x","template":"entry %04d task %s completed with response code %04d"%s}`,
			1_700_000_000_000_000+int64(i)*1000, msg, r.Uint64(), r.Uint64(), i%700, other, i%700, field))
	}

	return docs
}
