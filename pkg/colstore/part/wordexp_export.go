package part

import (
	"encoding/binary"
	"math/bits"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Accessors for the word search experiments in package wordexp.

// ColumnLayout describes how a column is stored in its block.
type ColumnLayout struct {
	Enc   uint8
	Flags uint8
	// Size is the bytes of the column's chunk; for a flat column Lengths,
	// Values and Suffix split it into the value lengths, the section of the
	// values and the word-row postings after them, for a dictionary into
	// the lengths and the section of the entries and their codes after.
	Size, Lengths, Values, Suffix int
	// Raw is the decoded size of the values section.
	Raw int
}

// Flat reports a column stored as one value per present row.
func (l ColumnLayout) Flat() bool { return l.Enc == encFlat }

// WordRows reports a flat column with word-row postings after its values.
func (l ColumnLayout) WordRows() bool { return l.Flags&flagWordRows != 0 }

// Layout returns how ref is stored in b.
func (b *Block) Layout(ref *ColumnRef) ColumnLayout {
	l := ColumnLayout{Enc: ref.enc, Flags: ref.flags, Size: int(ref.length)}
	if ref.enc != encFlat && ref.enc != encDict || ref.flags&flagSparse != 0 {
		return l
	}
	chunk := b.data[ref.off : ref.off+ref.length]
	values := ref.Count
	if ref.enc == encDict {
		// The entries: their number, lengths and bytes; Suffix is then the
		// counts and codes after them.
		size, n := binary.Uvarint(chunk)
		if n <= 0 {
			return l
		}
		chunk, values = chunk[n:], int(size)
	}
	rest, ok := skipInts(chunk, values)
	if !ok {
		return l
	}
	l.Lengths = len(chunk) - len(rest)
	after, raw, ok := skipBlob(rest)
	if !ok {
		return l
	}
	l.Values, l.Raw = len(rest)-len(after), int(raw)
	l.Suffix = len(after)

	return l
}

// ColumnFilterBytes returns the bytes of the token filters of block i of p
// that hold the tokens of the column with this path and kind alone.
func (p *Part) ColumnFilterBytes(i int, pathID uint32, kind vec.Kind) int {
	if len(p.groups) == 0 {
		return 0
	}
	g, first, end := p.blockFilters(i)
	f, own := p.columnFilter(first, end, pathID, kind)
	if !own {
		return 0
	}

	return p.filterBlocks(g, f) * tokenfilter.BlockBytes
}

// BlockFilterBytes returns the bytes of every token filter of block i of p.
func (p *Part) BlockFilterBytes(i int) int {
	if len(p.groups) == 0 {
		return 0
	}
	g, first, end := p.blockFilters(i)
	n := 0
	for f := first; f < end; f++ {
		n += p.filterBlocks(g, f) * tokenfilter.BlockBytes
	}

	return n
}

// FilterEntries calls fn with the path id and kind of every filter of block i.
func (p *Part) FilterEntries(i int, fn func(pathID uint32, kind vec.Kind, bytes int)) {
	if len(p.groups) == 0 {
		return
	}
	g, first, end := p.blockFilters(i)
	for f := first; f < end; f++ {
		e := p.filters[f*filterEntrySize:]
		fn(binary.LittleEndian.Uint32(e), vec.Kind(e[4]), p.filterBlocks(g, f)*tokenfilter.BlockBytes)
	}
}

// DecodeCodes decodes the codes of a dictionary column of b into dst
// without its entries, and returns the number of entries; a column of
// another form, or a sparse one, reports false.
func (b *Block) DecodeCodes(ref *ColumnRef, dst *vec.Column) (int, bool) {
	if ref.enc != encDict || ref.flags&flagSparse != 0 {
		return 0, false
	}
	chunk := b.data[ref.off : ref.off+ref.length]
	size, n := binary.Uvarint(chunk)
	if n <= 0 || size < 2 || size > maxDictSize {
		return 0, false
	}
	rest, ok := skipInts(chunk[n:], int(size))
	if ok {
		rest, _, ok = skipBlob(rest)
	}
	if ok && ref.flags&flagCounts != 0 {
		rest, ok = skipCounts(rest, int(size))
	}
	if !ok || len(rest) == 0 {
		return 0, false
	}
	mode, codes := rest[0], rest[1:]
	width := uint(bits.Len64(size - 1))
	dst.Layout, dst.Rows = vec.Dict, b.Rows
	if size <= 256 {
		dst.Codes8, dst.Codes16 = grow(dst.Codes8, b.Rows), dst.Codes16[:0]

		return int(size), readCodes(dst.Codes8, codes, mode, width, int(size), unpack8)
	}
	dst.Codes8, dst.Codes16 = dst.Codes8[:0], grow(dst.Codes16, b.Rows)

	return int(size), readCodes(dst.Codes16, codes, mode, width, int(size), unpack16)
}

// Chunk returns the bytes of ref in b.
func (b *Block) Chunk(ref *ColumnRef) []byte { return b.data[ref.off : ref.off+ref.length] }
