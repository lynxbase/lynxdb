package wordexp

import (
	"encoding/binary"
	"math/bits"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// A posting list holds ascending value numbers below n as gaps in varints,
// or as a bitmap of n bits when that is smaller.
const (
	listGaps   = 0
	listBitmap = 1
)

func appendList(dst []byte, list []uint32, n int) []byte {
	gaps := 0
	prev := -1
	for _, v := range list {
		gaps += uvarintLen(uint64(int(v) - prev - 1))
		prev = int(v)
	}
	if bitmap := (n + 7) / 8; bitmap < gaps {
		dst = binary.AppendUvarint(dst, uint64(len(list))<<1|listBitmap)
		at := len(dst)
		dst = append(dst, make([]byte, bitmap)...)
		for _, v := range list {
			dst[at+int(v>>3)] |= 1 << (v & 7)
		}

		return dst
	}
	dst = binary.AppendUvarint(dst, uint64(len(list))<<1|listGaps)
	prev = -1
	for _, v := range list {
		dst = binary.AppendUvarint(dst, uint64(int(v)-prev-1))
		prev = int(v)
	}

	return dst
}

func uvarintLen(x uint64) int { return (bits.Len64(x|1) + 6) / 7 }

// orList sets in bm the bits of the list at the start of src, a list of
// values below n.
func orList(bm []uint64, src []byte, n int) {
	head, k := binary.Uvarint(src)
	src = src[k:]
	count := int(head >> 1)
	if head&1 == listBitmap {
		for i := 0; i < (n+7)/8; i++ {
			bm[i>>3] |= uint64(src[i]) << (8 * (i & 7))
		}

		return
	}
	v := -1
	for ; count > 0; count-- {
		gap, k := binary.Uvarint(src)
		src = src[k:]
		v += int(gap) + 1
		bm[v>>6] |= 1 << (v & 63)
	}
}

// bigram is the hash of two adjacent tokens.
func bigram(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a^0x9e3779b97f4a7c15, b|1)

	return hi ^ lo ^ b
}

// appendBigrams appends the bigram of every two adjacent tokens of text.
func appendBigrams(dst, scratch []uint64, text []byte) ([]uint64, []uint64) {
	scratch = tokenfilter.AppendHashes(scratch[:0], text)
	for i := 1; i < len(scratch); i++ {
		dst = append(dst, bigram(scratch[i-1], scratch[i]))
	}

	return dst, scratch
}

// Index is the postings of one block: for the tokens held by at least T of
// its rows, sorted by hash, the values that hold them. Dir, kept as it is,
// holds the hashes and the sizes of the lists, so that a term is classified
// without decoding; Lists is the zstd frame of the lists.
type Index struct {
	Dir      []byte
	Lists    []byte
	ListsRaw int
	Keys     int
	BiKeys   int
	// RowLevel marks lists of rows in a dictionary block.
	RowLevel bool
}

// Bytes returns the size of the index.
func (ix *Index) Bytes() int { return len(ix.Dir) + len(ix.Lists) }

// IndexOpts chooses what an index holds.
type IndexOpts struct {
	// T is the fewest rows of a token with a list.
	T int
	// RowLevel lists the rows of a dictionary block instead of its entries.
	RowLevel bool
	// BigramT, when not zero, adds the pairs of adjacent tokens held by at
	// least BigramT rows.
	BigramT int
	// PageFilters gives every page a token filter of the tokens without a
	// list, in place of the block's filter.
	PageFilters bool
}

// section appends the section of the lists of the tokens ks of tk:
// count, hashes, list sizes, lists.
func section(dst []byte, tk *Tokens, ks []int, n int, list func(k int) []uint32, scratch *[]byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(ks)))
	for _, k := range ks {
		dst = binary.LittleEndian.AppendUint64(dst, tk.Hashes[k])
	}
	lists := (*scratch)[:0]
	for _, k := range ks {
		before := len(lists)
		lists = appendList(lists, list(k), n)
		dst = binary.AppendUvarint(dst, uint64(len(lists)-before))
	}
	*scratch = lists

	return append(dst, lists...)
}

// appendDir appends the directory of the tokens ks of tk to dir and their
// lists to lists.
func appendDir(dir, lists []byte, tk *Tokens, ks []int, n int, list func(k int) []uint32) ([]byte, []byte) {
	dir = binary.AppendUvarint(dir, uint64(len(ks)))
	for _, k := range ks {
		dir = binary.LittleEndian.AppendUint64(dir, tk.Hashes[k])
	}
	for _, k := range ks {
		before := len(lists)
		lists = appendList(lists, list(k), n)
		dir = binary.AppendUvarint(dir, uint64(len(lists)-before))
	}

	return dir, lists
}

// builder builds the indexes of blocks and reuses its memory.
type builder struct {
	tz      tokenizer
	tk, bg  Tokens
	raw     []byte
	lists   []byte
	rowList []uint32
	mark    []bool
}

// rowsOf returns the rows of a dictionary block whose entry is in list.
func (bd *builder) rowsOf(b *Block, list []uint32) []uint32 {
	bd.mark = sized(bd.mark, b.Values())
	clear(bd.mark)
	for _, v := range list {
		bd.mark[v] = true
	}
	out := bd.rowList[:0]
	for r, c := range b.Codes {
		if bd.mark[c] {
			out = append(out, uint32(r))
		}
	}
	bd.rowList = out

	return out
}

// build returns the index of the block.
func (bd *builder) build(b *Block, o IndexOpts) Index {
	bd.tz.gather(b, &bd.tk, nil)
	n := b.Values()
	rowLevel := o.RowLevel && b.Dict()
	if rowLevel {
		n = b.Rows
	}
	list := func(tk *Tokens) func(k int) []uint32 {
		return func(k int) []uint32 {
			if rowLevel {
				return bd.rowsOf(b, tk.List(k))
			}

			return tk.List(k)
		}
	}
	ix := Index{RowLevel: rowLevel}
	ks := bd.tk.sortedBy(func(k int) bool { return int(bd.tk.Rows[k]) >= o.T })
	ix.Keys = len(ks)
	var dir []byte
	dir, bd.lists = appendDir(dir, bd.lists[:0], &bd.tk, ks, n, list(&bd.tk))
	if o.BigramT > 0 {
		bd.tz.gather(b, &bd.bg, appendBigrams)
		ks = bd.bg.sortedBy(func(k int) bool { return int(bd.bg.Rows[k]) >= o.BigramT })
		ix.BiKeys = len(ks)
		dir, bd.lists = appendDir(dir, bd.lists, &bd.bg, ks, n, list(&bd.bg))
	} else {
		dir = binary.AppendUvarint(dir, 0)
	}
	ix.Dir, ix.ListsRaw = dir, len(bd.lists)
	if len(bd.lists) > 0 {
		ix.Lists = compress(nil, bd.lists)
	}

	return ix
}

// pageFilter is the token filter of one page.
type pageFilter struct {
	cells int
	data  []byte
}

// pageFilters returns the filters of the pages of size values of the
// block last built, each of the tokens of the page without a list.
func (bd *builder) pageFilters(b *Block, o IndexOpts, size int) []pageFilter {
	tk := &bd.tk
	pages := (b.Values() + size - 1) / size
	byPage := make([][]uint64, pages)
	for k, h := range tk.Hashes {
		if int(tk.Rows[k]) >= o.T {
			continue
		}
		last := -1
		for _, v := range tk.List(k) {
			if pg := int(v) / size; pg != last {
				byPage[pg] = append(byPage[pg], h)
				last = pg
			}
		}
	}
	out := make([]pageFilter, pages)
	var sc tokenfilter.Scratch
	for pg, hs := range byPage {
		if len(hs) == 0 {
			continue
		}
		cells := tokenfilter.Cells(len(hs), 1)
		blocks := tokenfilter.Blocks(len(hs), cells, tokenfilter.ColumnFalse)
		out[pg] = pageFilter{cells: cells, data: tokenfilter.AppendFilter(nil, hs, cells, blocks, &sc)}
	}

	return out
}

// dir is the parsed directory of one kind of key of an index.
type dir struct {
	hashes []byte
	starts []uint32
}

// find returns the place of the list of h among the lists.
func (d *dir) find(h uint64) (lo, hi uint32, ok bool) {
	n := len(d.hashes) / 8
	a, b := 0, n
	for a < b {
		mid := int(uint(a+b) >> 1)
		if binary.LittleEndian.Uint64(d.hashes[8*mid:]) < h {
			a = mid + 1
		} else {
			b = mid
		}
	}
	if a == n || binary.LittleEndian.Uint64(d.hashes[8*a:]) != h {
		return 0, 0, false
	}

	return d.starts[a], d.starts[a+1], true
}

// readDir parses a directory whose lists start at base among the lists.
func readDir(src []byte, d *dir, base uint32) ([]byte, uint32) {
	count, k := binary.Uvarint(src)
	src = src[k:]
	d.hashes = src[:8*count]
	src = src[8*count:]
	d.starts = sized(d.starts, int(count)+1)
	d.starts[0] = base
	for i := 0; i < int(count); i++ {
		size, k := binary.Uvarint(src)
		src = src[k:]
		d.starts[i+1] = d.starts[i] + uint32(size)
	}

	return src, d.starts[count]
}

// mayContain probes the Body token filter of the block for one hash.
func mayContain(b *Block, h uint64) bool {
	var hs [1]uint64
	hs[0] = h
	may, err := b.Part.MayContainTokensIn(b.Index, b.PathID, vec.KindString, hs[:])
	if err != nil {
		panic(err)
	}

	return may
}
