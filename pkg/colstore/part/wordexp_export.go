package part

import (
	"encoding/binary"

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
	// values and the word-row postings after them.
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
	if ref.enc != encFlat || ref.flags&flagSparse != 0 {
		return l
	}
	chunk := b.data[ref.off : ref.off+ref.length]
	rest, ok := skipInts(chunk, ref.Count)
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
