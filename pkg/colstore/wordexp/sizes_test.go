package wordexp

import (
	"encoding/binary"
	"fmt"
	"slices"
	"testing"
	"time"
)

// TestPostingSizes prints the size of per-block postings for several
// thresholds, as a share of the bytes LynxDB stores for the same rows.
func TestPostingSizes(t *testing.T) {
	s := testStore(t)
	base := float64(s.PartBytes)
	ts := []int{1, 2, 4, 8, 16, 32, 64, 164, 1638}
	type acc struct {
		keys, pairs, rowPairs, value, valueRaw, row, idsValue, union int
	}
	uni := make([]acc, len(ts))
	bi := make([]acc, len(ts))
	var bd builder
	var allPairs, allRowPairs, distinct, once int
	partOf := map[int][]map[uint64]bool{}
	_ = partOf
	unions := make([][]map[uint64]bool, len(ts))
	for i := range unions {
		unions[i] = make([]map[uint64]bool, len(s.Parts))
		for p := range unions[i] {
			unions[i][p] = map[uint64]bool{}
		}
	}
	partIndex := map[*Block]int{}
	for p, pp := range s.Parts {
		for _, b := range s.Blocks {
			if b.Part == pp {
				partIndex[b] = p
			}
		}
	}
	var raw, lists []byte
	measure := func(b *Block, tk *Tokens, T int, a *acc, union map[uint64]bool) {
		ks := tk.sortedBy(func(k int) bool { return int(tk.Rows[k]) >= T })
		a.keys += len(ks)
		for _, k := range ks {
			a.pairs += len(tk.List(k))
			a.rowPairs += int(tk.Rows[k])
			union[tk.Hashes[k]] = true
		}
		n := b.Values()
		raw = section(raw[:0], tk, ks, n, tk.List, &lists)
		a.valueRaw += len(raw)
		a.value += len(compress(nil, raw))
		// The same lists keyed by numbers in a part-wide sorted list of
		// hashes: here the number of each key among this block's keys,
		// which bounds the gaps from below.
		ids := raw[:0:0]
		ids = binary.AppendUvarint(ids, uint64(len(ks)))
		for range ks {
			ids = binary.AppendUvarint(ids, 1)
		}
		ids = append(ids, raw[uvarintLen(uint64(len(ks)))+8*len(ks):]...)
		a.idsValue += len(compress(nil, ids))
		if b.Dict() {
			raw = section(raw[:0], tk, ks, b.Rows, func(k int) []uint32 { return bd.rowsOf(b, tk.List(k)) }, &lists)
			a.row += len(compress(nil, raw))
		} else {
			a.row += len(compress(nil, raw))
		}
	}
	for _, b := range s.Blocks {
		bd.tz.gather(b, &bd.tk, nil)
		bd.tz.gather(b, &bd.bg, appendBigrams)
		allPairs += bd.tk.Pairs
		allRowPairs += bd.tk.RowPairs
		distinct += len(bd.tk.Hashes)
		for _, r := range bd.tk.Rows {
			if r == 1 {
				once++
			}
		}
		for i, T := range ts {
			measure(b, &bd.tk, T, &uni[i], unions[i][partIndex[b]])
			if T >= 16 {
				measure(b, &bd.bg, T, &bi[i], map[uint64]bool{})
			}
		}
	}
	t.Logf("store %d B; %d blocks; distinct tokens per block %.0f, held by one row %.0f%%; value-token pairs %d, row-token pairs %d",
		s.PartBytes, len(s.Blocks), float64(distinct)/float64(len(s.Blocks)), 100*float64(once)/float64(distinct), allPairs, allRowPairs)
	pct := func(n int) string { return fmt.Sprintf("%5.2f%%", 100*float64(n)/base) }
	t.Logf("%6s %8s %9s %9s %12s %10s %10s %10s", "T", "keys/blk", "rowpairs", "valpairs", "value-level", "row-level", "part-ids", "raw")
	for i, T := range ts {
		a := uni[i]
		u := 0
		for _, m := range unions[i] {
			u += len(m)
		}
		t.Logf("%6d %8.0f %8.1f%% %8.1f%% %12s %10s %10s %10s  (part key lists %d keys = %s)", T, float64(a.keys)/float64(len(s.Blocks)),
			100*float64(a.rowPairs)/float64(allRowPairs), 100*float64(a.pairs)/float64(allPairs),
			pct(a.value), pct(a.row), pct(a.idsValue+8*u), pct(a.valueRaw), u, pct(8*u))
	}
	for i, T := range ts {
		if T < 16 {
			continue
		}
		a := bi[i]
		t.Logf("bigrams T %5d: keys/blk %.0f value-level %s row-level %s", T, float64(a.keys)/float64(len(s.Blocks)), pct(a.value), pct(a.row))
	}
	_ = slices.Sort[[]int]
}

// TestPageSizes prints what cutting Body into smaller zstd frames costs.
func TestPageSizes(t *testing.T) {
	s := testStore(t)
	base := float64(s.PartBytes)
	actual := 0
	for _, b := range s.Blocks {
		actual += b.Layout.Size
	}
	var scratch []byte
	for _, size := range []int{1 << 16, 4096, 2048, 1024, 512, 256} {
		flat, dict := 0, 0
		for _, b := range s.Blocks {
			var p Pages
			p, scratch = cutPages(b, size, scratch)
			if b.Dict() {
				dict += p.Bytes()
			} else {
				flat += p.Bytes()
			}
		}
		t.Logf("pages of %5d values: flat blocks %9d B, dictionary entries %9d B, together %9d B = %.2f%% of the store (Body chunks today %d B)",
			size, flat, dict, flat+dict, 100*float64(flat+dict)/base, actual)
	}
}

// TestTemplateSizes prints the size of template columns under each rule.
func TestTemplateSizes(t *testing.T) {
	s := testStore(t)
	base := float64(s.PartBytes)
	for _, rule := range []int{RuleToken, RuleEnds, RuleRuns} {
		tm := BuildTemplates(s, rule)
		codes, hist, dicts, n := tm.Sizes()
		t.Logf("rule %d: %d templates in %d parts; codes %d B = %.2f%%, histograms %d B = %.2f%%, dictionaries %d B = %.2f%%; build %.0f ns/row",
			rule, n, len(s.Parts), codes, 100*float64(codes)/base, hist, 100*float64(hist)/base, dicts, 100*float64(dicts)/base,
			float64(tm.BuildNanos)/float64(s.Rows))
	}
}

// TestDigitTokens prints how many distinct tokens with a digit each part
// holds, and the size of their sorted list, whole and as letter runs of
// four letters or more.
func TestDigitTokens(t *testing.T) {
	s := testStore(t)
	base := float64(s.PartBytes)
	var all, runs int
	var nAll, nRuns int
	for _, p := range s.Parts {
		seen := map[string]bool{}
		letters := map[string]bool{}
		for _, b := range s.Blocks {
			if b.Part != p {
				continue
			}
			for v := 0; v < b.Values(); v++ {
				low := appendLowerASCII(nil, b.Data[b.Offsets[v]:b.Offsets[v+1]])
				for _, tok := range templateTokens(nil, low) {
					if !hasDigit(string(tok)) {
						continue
					}
					seen[string(tok)] = true
					start := -1
					for i := 0; i <= len(tok); i++ {
						letter := i < len(tok) && tok[i] >= 'a' && tok[i] <= 'z'
						if letter && start < 0 {
							start = i
						}
						if !letter && start >= 0 {
							if i-start >= 4 {
								letters[string(tok[start:i])] = true
							}
							start = -1
						}
					}
				}
			}
		}
		pack := func(m map[string]bool) int {
			keys := make([]string, 0, len(m))
			for k := range m {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			var raw []byte
			for _, k := range keys {
				raw = append(append(raw, k...), '\n')
			}

			return len(compress(nil, raw))
		}
		all += pack(seen)
		runs += pack(letters)
		nAll += len(seen)
		nRuns += len(letters)
	}
	t.Logf("distinct tokens with a digit: %d, %d B = %.2f%%; their letter runs of 4 or more: %d, %d B = %.3f%%",
		nAll, all, 100*float64(all)/base, nRuns, runs, 100*float64(runs)/base)
}

// TestBuildCost builds every structure on one goroutine and prints its
// time per row and its size, as a share of the store.
func TestBuildCost(t *testing.T) {
	s := testStore(t)
	base := float64(s.PartBytes)
	rows := float64(s.Rows)
	single := func() int {
		n := 0
		var scratch []byte
		for _, b := range s.Blocks {
			var p Pages
			p, scratch = cutPages(b, 1<<16, scratch)
			n += p.Bytes()
		}

		return n
	}
	start := time.Now()
	one := single()
	t.Logf("one zstd frame of text per block: %.0f ns/row, %d B", float64(time.Since(start).Nanoseconds())/rows, one)
	for _, c := range []struct {
		o     IndexOpts
		pages int
	}{
		{IndexOpts{T: 16}, 0},
		{IndexOpts{T: 4}, 0},
		{IndexOpts{T: 2}, 0},
		{IndexOpts{T: 2, BigramT: 64}, 0},
		{IndexOpts{T: 16, PageFilters: true}, 1024},
		{IndexOpts{T: 4, PageFilters: true}, 1024},
		{IndexOpts{T: 4, PageFilters: true}, 2048},
		{IndexOpts{T: 2, BigramT: 64, PageFilters: true}, 1024},
	} {
		p := BuildPipe(s, c.o, c.pages, 1)
		dir, lists := p.IndexBytes()
		t.Logf("T %d bigrams %d pages %d filters %v: index %.0f ns/row %d B = %.2f%% (dir %d lists %d); pages %.0f ns/row %d B (+%d B); page filters %d B = %.2f%%",
			c.o.T, c.o.BigramT, c.pages, c.o.PageFilters, float64(p.BuildNanos)/rows, dir+lists, 100*float64(dir+lists)/base, dir, lists,
			float64(p.PageNanos)/rows, p.PageBytes(), p.PageBytes()-one, p.FilterBytes(), 100*float64(p.FilterBytes())/base)
	}
	tm := BuildTemplates(s, RuleToken)
	codes, hist, dicts, n := tm.Sizes()
	t.Logf("templates: %d, %.0f ns/row; codes %d hist %d dictionaries and runs %d = %.2f%%", n, float64(tm.BuildNanos)/rows, codes, hist, dicts,
		100*float64(codes+hist+dicts)/base)
}
