package wordexp

import (
	"encoding/binary"
	"fmt"
	"slices"
	"testing"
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
