package wordexp

import (
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// Tokens is every distinct token of one block with the values that hold
// it, a value being a row of a flat block or an entry of a dictionary
// block.
type Tokens struct {
	// ValueRows is the rows of each value: 1 for a row, the rows coded with
	// an entry.
	ValueRows []uint32
	Hashes    []uint64
	// Rows is the rows that hold each token.
	Rows []uint32
	// Lists holds the values of token i at Lists[Starts[i]:Starts[i+1]], in
	// ascending order.
	Starts []uint32
	Lists  []uint32
	// Pairs is the (value, token) pairs and RowPairs the (row, token) pairs.
	Pairs, RowPairs int
}

// tokenizer gathers the tokens of blocks and reuses its memory between them.
type tokenizer struct {
	slots   []int32
	last    []int32
	hashes  []uint64
	scratch []uint64
	pairs   []uint64 // token<<32 | value
	counts  []uint32
}

func (t *tokenizer) find(h uint64, out *Tokens) int {
	mask := uint64(len(t.slots) - 1)
	for i := (h ^ h>>29) & mask; ; i = (i + 1) & mask {
		s := t.slots[i]
		if s == 0 {
			if 2*(len(out.Hashes)+1) > len(t.slots) {
				t.grow(out)

				return t.find(h, out)
			}
			out.Hashes = append(out.Hashes, h)
			t.last = append(t.last, -1)
			t.slots[i] = int32(len(out.Hashes))

			return len(out.Hashes) - 1
		}
		if out.Hashes[s-1] == h {
			return int(s - 1)
		}
	}
}

func (t *tokenizer) grow(out *Tokens) {
	t.slots = make([]int32, max(4096, 2*len(t.slots)))
	mask := uint64(len(t.slots) - 1)
	for k, h := range out.Hashes {
		i := (h ^ h>>29) & mask
		for t.slots[i] != 0 {
			i = (i + 1) & mask
		}
		t.slots[i] = int32(k + 1)
	}
}

// gather fills out with the tokens of the block, or with what emit, when
// set, appends for each value in place of its token hashes.
func (t *tokenizer) gather(b *Block, out *Tokens, emit func(dst, scratch []uint64, text []byte) ([]uint64, []uint64)) {
	n := b.Values()
	out.ValueRows = sized(out.ValueRows, n)
	if b.Dict() {
		clear(out.ValueRows)
		for _, c := range b.Codes {
			out.ValueRows[c]++
		}
	} else {
		for i := range out.ValueRows {
			out.ValueRows[i] = 1
		}
	}
	if len(t.slots) == 0 {
		t.slots = make([]int32, 4096)
	}
	clear(t.slots)
	out.Hashes, t.last, t.pairs = out.Hashes[:0], t.last[:0], t.pairs[:0]
	for v := 0; v < n; v++ {
		text := b.Data[b.Offsets[v]:b.Offsets[v+1]]
		if emit != nil {
			t.hashes, t.scratch = emit(t.hashes[:0], t.scratch, text)
		} else {
			t.hashes = tokenfilter.AppendHashes(t.hashes[:0], text)
		}
		for _, h := range t.hashes {
			k := t.find(h, out)
			if t.last[k] != int32(v) {
				t.last[k] = int32(v)
				t.pairs = append(t.pairs, uint64(k)<<32|uint64(v))
			}
		}
	}
	// Group the pairs by token; within a token the values stay ascending.
	m := len(out.Hashes)
	t.counts = sized(t.counts, m+1)
	clear(t.counts)
	for _, p := range t.pairs {
		t.counts[p>>32+1]++
	}
	out.Starts = sized(out.Starts, m+1)
	out.Starts[0] = 0
	for i := 1; i <= m; i++ {
		out.Starts[i] = out.Starts[i-1] + t.counts[i]
	}
	copy(t.counts, out.Starts[:m])
	out.Lists = sized(out.Lists, len(t.pairs))
	out.Rows = sized(out.Rows, m)
	clear(out.Rows)
	for _, p := range t.pairs {
		k, v := p>>32, uint32(p)
		out.Lists[t.counts[k]] = v
		t.counts[k]++
		out.Rows[k] += out.ValueRows[v]
	}
	out.Pairs = len(t.pairs)
	out.RowPairs = 0
	for _, r := range out.Rows {
		out.RowPairs += int(r)
	}
}

// List returns the values of token k.
func (t *Tokens) List(k int) []uint32 { return t.Lists[t.Starts[k]:t.Starts[k+1]] }

// sortedBy returns the token numbers in ascending order of their hashes.
func (t *Tokens) sortedBy(keep func(k int) bool) []int {
	var ks []int
	for k := range t.Hashes {
		if keep(k) {
			ks = append(ks, k)
		}
	}
	slices.SortFunc(ks, func(a, b int) int {
		switch {
		case t.Hashes[a] < t.Hashes[b]:
			return -1
		case t.Hashes[a] > t.Hashes[b]:
			return 1
		}

		return 0
	})

	return ks
}

// WordRows returns the rows of the store that hold each word.
func WordRows(s *Store, words []string) map[string]int {
	hashes := make(map[uint64]string, len(words))
	for _, w := range words {
		hashes[tokenfilter.AppendHashes(nil, []byte(w))[0]] = w
	}
	out := make(map[string]int, len(words))
	var tz tokenizer
	var tk Tokens
	for _, b := range s.Blocks {
		tz.gather(b, &tk, nil)
		for k, h := range tk.Hashes {
			if w, ok := hashes[h]; ok {
				out[w] += int(tk.Rows[k])
			}
		}
	}

	return out
}
