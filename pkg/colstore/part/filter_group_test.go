package part

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// stripedWriter returns a writer that gives a block one filter for all its
// columns and whose filter groups take group blocks, whatever the size of
// their filters, and have stripes stripes.
func stripedWriter(buf *bytes.Buffer, opts Options, group, stripes int) *Writer {
	w := NewWriter(buf, opts)
	w.groupBlocks, w.groupBytes, w.fixedStripes, w.columnBytes = group, 1<<40, stripes, math.MaxInt

	return w
}

// filterSize returns the number of filter blocks of the first filter of
// block i of p, zero for a part without filters.
func filterSize(p *Part, i int) int {
	if len(p.groups) == 0 {
		return 0
	}
	g, f, _ := p.blockFilters(i)

	return p.filterBlocks(g, f)
}

// blockFilterSize returns the total number of filter blocks across all filters
// of block i of p.
func blockFilterSize(p *Part, i int) int {
	if len(p.groups) == 0 {
		return 0
	}
	n := 0
	for g, f, end := p.blockFilters(i); f < end; f++ {
		n += p.filterBlocks(g, f)
	}

	return n
}

// tokensOf returns the distinct token and prefix hashes of the string values of docs.
func tokensOf(t testing.TB, docs []string) []uint64 {
	t.Helper()
	var set tokenfilter.Set
	var hashes []uint64
	for _, d := range docs {
		var v any
		if err := json.Unmarshal([]byte(d), &v); err != nil {
			t.Fatal(err)
		}
		for _, s := range stringsIn(v, nil) {
			hashes = tokenfilter.AppendHashesWithPrefixes(hashes[:0], []byte(s))
			set.Add(hashes)
		}
	}

	return append([]uint64(nil), set.Keys()...)
}

// ownFilters builds for every block of p the filter of the tokens of its
// rows, on its own and with the cells of its filter in p, and returns it
// with those tokens and its cells.
func ownFilters(t testing.TB, p *Part) (filters [][]byte, tokens [][]uint64, cells []int) {
	t.Helper()
	docs, _ := readAll(t, p)
	var s tokenfilter.Scratch
	for i, at := 0, 0; i < p.NumBlocks(); i++ {
		rows, _, _ := p.BlockStats(i)
		keys := tokensOf(t, docs[at:at+rows])
		at += rows
		_, f, _ := p.blockFilters(i)
		n := p.filterCells(f)
		own := tokenfilter.AppendFilter(nil, keys, n, tokenfilter.Blocks(len(keys), n, tokenfilter.SharedFalse), &s)
		if len(own) != filterSize(p, i)*tokenfilter.BlockBytes || n != tokenfilter.Cells(len(keys), n) {
			t.Fatalf("block %d: a filter of %d blocks in %d cells for %d tokens, on its own %d bytes",
				i, filterSize(p, i), n, len(keys), len(own))
		}
		filters, tokens, cells = append(filters, own), append(tokens, keys), append(cells, n)
	}

	return filters, tokens, cells
}

// sameAnswers requires every block of p to hold, in pieces, the filter that
// its rows make on their own, and to answer lookups of its tokens and of
// random ones as that filter does.
func sameAnswers(t testing.TB, p *Part, r *rand.Rand) {
	t.Helper()
	filters, tokens, cells := ownFilters(t, p)
	for g, run := range groupRuns(p) {
		e := p.index[run[1]*indexEntrySize:]
		end := binary.LittleEndian.Uint64(e[20:]) + uint64(binary.LittleEndian.Uint32(e[28:]))
		want := end
		if p.groups[g].size >= filterAligned {
			want = (end + filterPage - 1) &^ (filterPage - 1)
		}
		if p.groups[g].off != want {
			t.Fatalf("group %d of %d bytes starts at %d, its blocks end at %d", g, p.groups[g].size, p.groups[g].off, end)
		}
	}
	var b Block
	for i, own := range filters {
		g, f, end := p.blockFilters(i)
		got, ok := p.appendFilter(nil, g, f, make(vec.Bitmap, vec.BitmapWords(g.pages())))
		hasOnlyShared := true
		for k := f + 1; k < end; k++ {
			ek := p.filters[k*filterEntrySize:]
			if binary.LittleEndian.Uint32(ek) != noPath || (vec.Kind(ek[4]) != vec.KindInt && ek[6]&filterNgram == 0) {
				hasOnlyShared = false
			}
		}
		if !ok || !bytes.Equal(got, own) || !hasOnlyShared || binary.LittleEndian.Uint32(p.filters[f*filterEntrySize:]) != noPath || vec.Kind(p.filters[f*filterEntrySize+4]) != 0 {
			t.Fatalf("block %d: the pieces make another filter than the block's own (intact %v)", i, ok)
		}
		if err := p.OpenBlock(i, &b); err != nil {
			t.Fatal(err)
		}
		hashes := tokens[i]
		for n := 0; n < 500; n++ {
			hashes = append(hashes, r.Uint64())
		}
		for _, h := range hashes {
			want := tokenfilter.MayContain(own, h, cells[i])
			if may, err := p.MayContainToken(i, h); may != want || err != nil {
				t.Fatalf("block %d, hash %x: %v, %v; its own filter says %v", i, h, may, err, want)
			}
			if may, err := b.MayContainToken(h); may != want || err != nil {
				t.Fatalf("block %d, hash %x: the opened block says %v, %v, want %v", i, h, may, err, want)
			}
		}
	}
}

// wordySource returns an ordered part of rows rows in blocks of blockRows
// whose services start with the letter of src, so that sources do not
// interleave, and whose rows hold words distinct words for the first
// service and as many more for every later one, so that the filters of its
// blocks differ in size.
func wordySource(t testing.TB, r *rand.Rand, src, rows, blockRows, words, group, stripes int) *Part {
	t.Helper()
	all := shred.NewBatch(shred.Options{})
	for seq := 0; seq < rows; seq++ {
		svc := r.Intn(20)
		doc := fmt.Appendf(nil, `{"src":%d,"seq":%d,"svc":"%c%02d","level":%d,"msg":"`, src, seq, 'a'+src, svc, r.Intn(6))
		for k := 0; k < words*(1+svc); k++ {
			doc = strconv.AppendUint(append(doc, 'w'), r.Uint64()>>24, 36)
			doc = append(doc, ' ')
		}
		if err := all.AddJSON(append(doc, `"}`...), int64(r.Intn(1000))); err != nil {
			t.Fatal(err)
		}
	}
	all.SortBy(mergeKey)
	var buf bytes.Buffer
	w := stripedWriter(&buf, Options{Ordered: true, SortKey: mergeKey}, group, stripes)
	block := shred.NewBatch(shred.Options{})
	for from := 0; from < all.Rows; from += blockRows {
		block.Reset()
		all.CopyRows(block, from, min(from+blockRows, all.Rows))
		if err := w.WriteBatch(block); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}

	return p
}

// groupRuns returns the first and the last block of every filter group of p.
func groupRuns(p *Part) [][2]int {
	runs := make([][2]int, len(p.groups))
	for i := p.NumBlocks() - 1; i >= 0; i-- {
		runs[binary.LittleEndian.Uint32(p.index[i*indexEntrySize+32:])][0] = i
	}
	for i := 0; i < p.NumBlocks(); i++ {
		runs[binary.LittleEndian.Uint32(p.index[i*indexEntrySize+32:])][1] = i
	}

	return runs
}

// mergeStriped merges srcs into a part with filter groups of group blocks
// and stripes stripes, and returns it with the number of blocks it copied.
func mergeStriped(t testing.TB, srcs []*Part, blockRows int, opts Options, group, stripes int) (*Part, int) {
	t.Helper()
	opts.Ordered, opts.SortKey = true, mergeKey
	var buf bytes.Buffer
	w := stripedWriter(&buf, opts, group, stripes)
	if err := Merge(w, srcs, blockRows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}

	return p, w.copied
}

func TestStripedFiltersAnswerAsEachBlocksOwnFilter(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(3))
	for _, tc := range []struct{ group, stripes, blocks int }{
		{1, 1, 3},
		{3, 4, 10},
		{4, 16, 8},
		{5, 8, 4},
		{2, 128, 5},
		{filterGroupBlocks, filterStripes, 12},
	} {
		const blockRows = 60
		var srcs []*Part
		total := 0
		for src := 0; src < 2; src++ {
			p := wordySource(t, r, src, tc.blocks*blockRows-src*blockRows/2, blockRows, 3, tc.group, tc.stripes)
			if want := (tc.blocks + tc.group - 1) / tc.group; len(p.groups) != want || p.NumBlocks() != tc.blocks {
				t.Fatalf("%+v: %d groups for %d blocks, want %d", tc, len(p.groups), p.NumBlocks(), want)
			}
			sameAnswers(t, p, r)
			srcs = append(srcs, p)
			total += p.NumBlocks()
		}

		// Copied blocks land in groups cut elsewhere than in their sources.
		copied, n := mergeStriped(t, srcs, blockRows, Options{}, tc.group+1, tc.stripes)
		if n != total || copied.NumBlocks() != total {
			t.Fatalf("%+v: %d of %d blocks copied into %d", tc, n, total, copied.NumBlocks())
		}
		sameAnswers(t, copied, r)

		again, n := mergeStriped(t, srcs, 2*blockRows, Options{Codec: CodecLZ4}, tc.group, tc.stripes)
		if n != 0 || again.NumBlocks() >= total {
			t.Fatalf("%+v: %d blocks copied into the %d of a part of another codec", tc, n, again.NumBlocks())
		}
		sameAnswers(t, again, r)
		if again.Rows != copied.Rows {
			t.Fatalf("%+v: %d rows encoded again, %d copied", tc, again.Rows, copied.Rows)
		}
	}
}

// groupStripes requires the stripes of every group of p to cut the cells of
// each filter of its blocks evenly, in at least half the stripes that want
// allows for the least cells of a block's filters, and returns how many
// groups have each number of stripes.
func groupStripes(t testing.TB, p *Part, want func(cells int) int) map[int]int {
	t.Helper()
	counts := map[int]int{}
	for g := range p.groups {
		counts[int(p.groups[g].stripes)]++
	}
	for i := 0; i < p.NumBlocks(); i++ {
		g, f, end := p.blockFilters(i)
		least := math.MaxInt
		for ; f < end; f++ {
			cells := p.filterCells(f)
			if cells%int(g.stripes) != 0 {
				t.Fatalf("block %d: %d stripes cut a filter of %d cells", i, g.stripes, cells)
			}
			least = min(least, cells)
		}
		if most := want(least); most > 2*int(g.stripes) {
			t.Fatalf("block %d: filters that %d stripes divide lie in %d stripes", i, most, g.stripes)
		}
	}

	return counts
}

// A filter is copied into a group whose stripes divide its cells: the group
// being built when its stripes do, and another otherwise.
func TestMergeCopiesFiltersIntoGroupsWhoseStripesDivideThem(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(4))
	const blockRows = 60
	srcs := []*Part{wordySource(t, r, 0, 12*blockRows, blockRows, 1, 3, 8), wordySource(t, r, 1, 12*blockRows, blockRows, 1, 5, 2)}
	cells := map[int]int{}
	for _, p := range srcs {
		for i := 0; i < p.NumBlocks(); i++ {
			_, f, _ := p.blockFilters(i)
			cells[p.filterCells(f)]++
		}
	}
	if cells[2] == 0 || cells[2] == 24 {
		t.Fatalf("filters by their cells: %v; the test needs two and more", cells)
	}
	// Four stripes take the filters of four cells or more, and those of two
	// get two.
	got, copied := mergeStriped(t, srcs, blockRows, Options{}, 4, 4)
	if copied != 24 {
		t.Fatalf("%d of 24 blocks copied into a part of four stripes", copied)
	}
	sameAnswers(t, got, r)
	counts := groupStripes(t, got, func(cells int) int { return min(cells, 4) })
	if counts[4] == 0 || counts[2] == 0 || len(counts) != 2 {
		t.Fatalf("groups by their stripes: %v; the test needs four stripes and two", counts)
	}

	// Two stripes cut every filter.
	got, copied = mergeStriped(t, srcs, blockRows, Options{}, 4, 2)
	if copied != 24 {
		t.Fatalf("%d of 24 blocks copied into a part of two stripes", copied)
	}
	sameAnswers(t, got, r)
	if counts = groupStripes(t, got, func(int) int { return 2 }); counts[2] != len(got.groups) {
		t.Fatalf("groups by their stripes: %v, want all of two", counts)
	}

	// A writer that is free to choose gives every block the most stripes.
	got, copied = mergeStriped(t, srcs, blockRows, Options{}, 4, 0)
	if copied != 24 {
		t.Fatalf("%d of 24 blocks copied", copied)
	}
	sameAnswers(t, got, r)
	groupStripes(t, got, func(cells int) int { return min(cells, filterStripes) })
}

// A copied filter gets checksums of its own in the destination, so damage
// in the source must stop the copy and not pass for sound from then on.
func TestMergeFailsOnDamagedFiltersItWouldCopy(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(8))
	// The pieces of the later filters span several pages.
	const blockRows, words, group, stripes = 60, 40, 3, 4
	srcs := []*Part{wordySource(t, r, 0, 7*blockRows, blockRows, words, group, stripes), wordySource(t, r, 1, 2*blockRows, blockRows, words, group, stripes)}
	if piece := filterSize(srcs[0], 6) * tokenfilter.BlockBytes / stripes; piece < 2*filterPage {
		t.Fatalf("pieces of %d bytes", piece)
	}
	for trial := 0; trial < 40; trial++ {
		g := &srcs[0].groups[r.Intn(len(srcs[0].groups))]
		at := g.off + uint64(r.Intn(int(g.size)))
		bit := byte(1) << r.Intn(8)
		srcs[0].data[at] ^= bit

		var buf bytes.Buffer
		w := stripedWriter(&buf, Options{Ordered: true, SortKey: mergeKey}, group+1, stripes)
		if err := Merge(w, srcs, blockRows); err != ErrCorrupt {
			t.Fatalf("trial %d: copying a filter with byte %d damaged: %v", trial, at, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("trial %d: closing the writer of a failed merge: %v", trial, err)
		}
		// Blocks that are encoded again get filters from their rows.
		if trial == 0 {
			again, copied := mergeStriped(t, srcs, 2*blockRows, Options{Codec: CodecLZ4}, group, stripes)
			if copied != 0 {
				t.Fatalf("%d blocks copied into a part of another codec", copied)
			}
			sameAnswers(t, again, r)
		}
		srcs[0].data[at] ^= bit
	}
	if _, copied := mergeStriped(t, srcs, blockRows, Options{}, group+1, stripes); copied != 9 {
		t.Fatalf("%d of 9 intact blocks copied", copied)
	}
}

// A group closes early once its filters reach the size a writer may hold.
func TestFilterGroupsCloseAtTheirSizeBound(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(10))
	const blockRows, stripes, bound = 60, 4, 48 << 10
	src := wordySource(t, r, 0, 40*blockRows, blockRows, 3, 2, stripes)
	var buf bytes.Buffer
	w := stripedWriter(&buf, Options{Ordered: true, SortKey: mergeKey}, 8, stripes)
	// The bound of a group is the share of groupBytes that its stripes are
	// of those of a large block.
	w.groupBytes = bound * filterStripes / stripes
	if err := Merge(w, []*Part{src}, blockRows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	sameAnswers(t, p, r)
	sizes := make([]int, len(p.groups))
	blocks := make([]int, len(p.groups))
	last := make([]int, len(p.groups))
	for i := 0; i < p.NumBlocks(); i++ {
		g := binary.LittleEndian.Uint32(p.index[i*indexEntrySize+32:])
		last[g] = blockFilterSize(p, i) * tokenfilter.BlockBytes
		sizes[g] += last[g]
		blocks[g]++
	}
	early, full := 0, 0
	for g := range sizes {
		switch final := g == len(sizes)-1; {
		case blocks[g] > 8 || sizes[g]-last[g] >= bound:
			t.Fatalf("group %d went on to %d blocks and %d bytes of filters", g, blocks[g], sizes[g])
		case blocks[g] == 8:
			full++
		case sizes[g] >= bound:
			early++
		case !final:
			t.Fatalf("group %d closed at %d blocks and %d bytes of filters", g, blocks[g], sizes[g])
		}
	}
	if early == 0 || full == 0 {
		t.Fatalf("%d groups closed for their size and %d for their blocks; the test needs both", early, full)
	}
}

// A part with block data of its own reads column chunks and filter pages
// from it and everything else from the bytes it was opened on.
func TestPartReadsChunksFromItsBlockData(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(9))
	whole := wordySource(t, r, 0, 11*60, 60, 3, 3, 8)
	want, _ := readAll(t, whole)
	// One copy keeps the column chunks and the filter groups only, the
	// other all but them.
	chunks := make([]byte, len(whole.data))
	rest := append([]byte(nil), whole.data...)
	for i := 0; i < whole.NumBlocks(); i++ {
		e := whole.index[i*indexEntrySize:]
		start := binary.LittleEndian.Uint64(e[20:])
		end := start + uint64(binary.LittleEndian.Uint32(e[28:]))
		copy(chunks[start:end], rest[start:end])
		clear(rest[start:end])
	}
	for i := range whole.groups {
		g := &whole.groups[i]
		copy(chunks[g.off:g.off+g.size], rest[g.off:g.off+g.size])
		clear(rest[g.off : g.off+g.size])
		if g.wordDirsLen > 0 {
			copy(chunks[g.wordDirsOff:g.wordDirsOff+g.wordDirsLen], rest[g.wordDirsOff:g.wordDirsOff+g.wordDirsLen])
			clear(rest[g.wordDirsOff : g.wordDirsOff+g.wordDirsLen])
		}
		if g.wordListsLen > 0 {
			copy(chunks[g.wordListsOff:g.wordListsOff+g.wordListsLen], rest[g.wordListsOff:g.wordListsOff+g.wordListsLen])
			clear(rest[g.wordListsOff : g.wordListsOff+g.wordListsLen])
		}
	}
	if whole.HasTimeSlices() {
		if err := whole.ensureTimeSlices(); err != nil {
			t.Fatal(err)
		}
		if d := whole.timeSlices.Load(); d != nil && d.bodyLen > 0 {
			copy(chunks[d.bodyOff:d.bodyOff+d.bodyLen], rest[d.bodyOff:d.bodyOff+d.bodyLen])
			clear(rest[d.bodyOff : d.bodyOff+d.bodyLen])
		}
	}
	whole.SetBlockData(chunks[:len(chunks)-1])
	if _, err := whole.MayContainToken(0, 1); err != nil {
		t.Fatalf("block data of another length took the place of the part's: %v", err)
	}
	p, err := Open(rest)
	if err != nil {
		t.Fatal(err)
	}
	p.SetBlockData(chunks)
	if got, _ := readAll(t, p); !reflect.DeepEqual(got, want) {
		t.Fatal("rows read from the block data differ")
	}
	sameAnswers(t, p, r)
	var buf bytes.Buffer
	w := stripedWriter(&buf, Options{Ordered: true, SortKey: mergeKey}, 4, 8)
	if err := Merge(w, []*Part{p}, 60); err != nil || w.Close() != nil || w.copied != p.NumBlocks() {
		t.Fatalf("%d of %d blocks copied: %v", w.copied, p.NumBlocks(), err)
	}
	merged, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := readAll(t, merged); !reflect.DeepEqual(got, want) {
		t.Fatal("rows copied from the block data differ")
	}
}

// probe locates what a lookup of hash in filter f of group g reads, as
// offsets in the part's data: the first filter block of its cell, and the
// pages from page to end that hold the cell, each beginning with its
// checksum.
func (p *Part) probe(g *filterGroup, f int, hash uint64) (block, page, end uint64) {
	n, size := p.cellOf(g, f, hash)
	first, last := n/pageBlocks, (n+size-1)/pageBlocks
	page = g.off + first*filterPage

	return page + (1+n%pageBlocks)*tokenfilter.BlockBytes, page, g.off + min((last+1)*filterPage, g.size)
}

// probeOf is Part.probe for the first filter of block i.
func probeOf(p *Part, i int, hash uint64) (block, page, end uint64) {
	g, f, _ := p.blockFilters(i)

	return p.probe(g, f, hash)
}

// wordBatch returns a batch of rows documents that hold words distinct
// words each and pad random characters that make one token, with the number
// of distinct tokens in it.
func wordBatch(t testing.TB, r *rand.Rand, rows, words, pad int) (*shred.Batch, int) {
	t.Helper()
	batch := shred.NewBatch(shred.Options{})
	var docs []string
	var doc []byte
	for i := 0; i < rows; i++ {
		doc = append(doc[:0], `{"m":"`...)
		for k := 0; k < words; k++ {
			doc = strconv.AppendUint(append(doc, 'w'), uint64(i*words+k), 36)
			doc = append(doc, ' ')
		}
		doc = append(doc, `","sig":"`...)
		for k := 0; k < pad; k++ {
			doc = append(doc, "0123456789abcdef"[r.Intn(16)])
		}
		doc = append(doc, `"}`...)
		if err := batch.AddJSON(doc, int64(i)); err != nil {
			t.Fatal(err)
		}
		docs = append(docs, string(doc))
	}

	return batch, len(tokensOf(t, docs))
}

// repeatedBlocks writes batch as every one of blocks blocks, each with one
// filter for all its columns.
func repeatedBlocks(t testing.TB, batch *shred.Batch, blocks int, opts Options) *Part {
	t.Helper()
	var buf bytes.Buffer
	w := NewWriter(&buf, opts)
	// Pages come only with filters; the parts compared here differ in filters.
	w.columnBytes, w.pagedFrom = math.MaxInt, math.MaxInt
	for i := 0; i < blocks; i++ {
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}

	return p
}

// Striping costs the room of a filter block for the checksum of a page,
// what fills the file up to the page a group starts on, four bytes of index
// per block and a table of groups, which blocks of the benchmark's size do
// not notice.
func TestStripedFiltersTakeTheSpaceOfSeparateOnes(t *testing.T) {
	t.Parallel()
	batch, tokens := wordBatch(t, rand.New(rand.NewSource(2)), 16385, 4, 200)
	const blocks = 5
	striped := repeatedBlocks(t, batch, blocks, Options{})
	bare := repeatedBlocks(t, batch, blocks, Options{NoTokenFilter: true})

	// A filter of the same cells behind its block, with a checksum per
	// page.
	_, f, _ := striped.blockFilters(0)
	cells := striped.filterCells(f)
	natural := cells * tokenfilter.Blocks(tokens, cells, tokenfilter.SharedFalse) * tokenfilter.BlockBytes
	if size := filterSize(striped, 0) * tokenfilter.BlockBytes; size != natural {
		t.Fatalf("a filter of %d bytes takes %d striped", natural, size)
	}
	separate := bare.Size() + blocks*(natural+4*((natural+filterPage-1)/filterPage)-4)
	growth := float64(striped.Size()-separate) / float64(separate)
	t.Logf("%d blocks of %d tokens: %d bytes striped, %d with separate filters of %d bytes, %+.3f%%",
		blocks, tokens, striped.Size(), separate, natural, 100*growth)
	if growth > 0.005 {
		t.Fatalf("striping grows the part by %.3f%%", 100*growth)
	}
}

// readWindow is the kernel's default read-ahead: a fault on a page of a
// mapped file that is not in memory reads the window around it, half of it
// before the page.
const (
	readWindow = 128 << 10
	kernelPage = 4096
)

// fileReads plays token lookups against a mapped part of which no page is in
// memory.
type fileReads struct {
	cached map[uint64]bool
	// pages are the pages of the file that the lookups read, and faults
	// counts those for which the kernel reads from the file.
	pages  map[uint64]bool
	faults int
}

func newFileReads() *fileReads {
	return &fileReads{cached: map[uint64]bool{}, pages: map[uint64]bool{}}
}

// lookup reads what looking hash up in every filter of blocks first to last
// of p reads.
func (f *fileReads) lookup(p *Part, hash uint64, first, last int) {
	const half = readWindow / kernelPage / 2
	for i := first; i <= last; i++ {
		for g, filter, end := p.blockFilters(i); filter < end; filter++ {
			_, page, pageEnd := p.probe(g, filter, hash)
			for at := page / kernelPage; at <= (pageEnd-1)/kernelPage; at++ {
				f.pages[at] = true
				if f.cached[at] {
					continue
				}
				f.faults++
				for near := max(at, half) - half; near < at+half; near++ {
					f.cached[near] = true
				}
			}
		}
	}
}

// windows returns how many windows of readWindow bytes, counted from the
// start of the file, hold a page that the lookups read.
func (f *fileReads) windows() int {
	seen := map[uint64]bool{}
	for page := range f.pages {
		seen[page*kernelPage/readWindow] = true
	}

	return len(seen)
}

// Looking a token up in every block of a group reads the pages of one
// stripe, which lie side by side in the file and are asked for at once: one
// read of the file a group for one token, in one or two windows, and three
// for three tokens. A filter stored behind its block takes a read for every
// block and token.
func TestTokenLookupReadsOneStripeOfEveryGroup(t *testing.T) {
	t.Parallel()
	batch, tokens := wordBatch(t, rand.New(rand.NewSource(1)), 2000, 40, 0)
	const blocks = 90
	p := repeatedBlocks(t, batch, blocks, Options{})
	runs := groupRuns(p)
	if tokens < 80000 || len(runs) < 2 || runs[0][1] >= filterGroupBlocks-1 {
		t.Fatalf("%d tokens a block, groups %v: the first is to close for its size", tokens, runs)
	}
	r := rand.New(rand.NewSource(7))
	const lookups = 500
	var one, three struct{ pages, faults, windows int }
	for n := 0; n < lookups; n++ {
		hashes := [3]uint64{r.Uint64(), r.Uint64(), r.Uint64()}
		for g, run := range runs {
			for i := run[0]; i <= run[1]; i++ {
				// A cell lies in one page or in two side by side.
				block, page, end := probeOf(p, i, hashes[0])
				if page%kernelPage != 0 || end-page > 2*kernelPage || block < page+tokenfilter.BlockBytes || block >= end {
					t.Fatalf("block %d: cell at %d of the pages %d..%d", i, block, page, end)
				}
			}
			// A stripe need not start or end on a page.
			stripe := int(p.groups[g].stripe+pageBlocks-1)/pageBlocks + 1
			reads := newFileReads()
			reads.lookup(p, hashes[0], run[0], run[1])
			if reads.faults != 1 || len(reads.pages) > stripe || reads.windows() > 2 {
				t.Fatalf("one token in the %d blocks of group %d: %d reads of the file for %d pages in %d windows, a stripe has %d pages",
					run[1]-run[0]+1, g, reads.faults, len(reads.pages), reads.windows(), stripe)
			}
			one.pages, one.faults, one.windows = one.pages+len(reads.pages), one.faults+reads.faults, one.windows+reads.windows()
			reads.lookup(p, hashes[1], run[0], run[1])
			reads.lookup(p, hashes[2], run[0], run[1])
			if reads.faults > 3 || len(reads.pages) > 3*stripe || reads.windows() > 6 {
				t.Fatalf("three tokens in the %d blocks of group %d: %d reads of the file for %d pages in %d windows, a stripe has %d pages",
					run[1]-run[0]+1, g, reads.faults, len(reads.pages), reads.windows(), stripe)
			}
			three.pages, three.faults, three.windows = three.pages+len(reads.pages), three.faults+reads.faults, three.windows+reads.windows()
		}
	}
	per := float64(lookups * len(runs))
	t.Logf("groups of %d and %d blocks, stripes of %d filter blocks: a group gives one token %.1f pages in %.2f reads and %.2f windows of %d KiB, three tokens %.1f pages in %.2f reads and %.2f windows",
		runs[0][1]+1, runs[1][1]-runs[1][0]+1, p.groups[0].stripe, float64(one.pages)/per, float64(one.faults)/per, float64(one.windows)/per,
		readWindow>>10, float64(three.pages)/per, float64(three.faults)/per, float64(three.windows)/per)
}

// BenchmarkMayContainToken probes three tokens against every block of a part
// of 320 blocks whose filters hold 80000 tokens each.
func BenchmarkMayContainToken(b *testing.B) {
	batch, _ := wordBatch(b, rand.New(rand.NewSource(1)), 2000, 40, 0)
	p := repeatedBlocks(b, batch, 320, Options{})
	hashes := tokenfilter.AppendHashes(nil, []byte("absent w7zzzzzzz missing"))
	if len(hashes) != 3 {
		b.Fatalf("%d tokens", len(hashes))
	}
	blocks := p.NumBlocks()
	b.ResetTimer()
	for b.Loop() {
		for i := 0; i < blocks; i++ {
			for _, h := range hashes {
				if _, err := p.MayContainToken(i, h); err != nil {
					b.Fatal(err)
				}
			}
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*blocks*len(hashes)), "ns/probe")
}

// In every stripe of a group the pieces of one column's filters lie side by
// side, block after block: looking a token up in a column reads, over the
// blocks of a group, a run of pages a fraction of the stripe long.
func TestColumnLookupReadsItsPiecesSideBySide(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(3))
	word := func() string {
		b := make([]byte, 6+r.Intn(6))
		for i := range b {
			b[i] = byte('a' + r.Intn(26))
		}

		return string(b)
	}
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{})
	batch := shred.NewBatch(shred.Options{})
	const blocks, rows = 40, 600
	for i := 0; i < blocks*rows; i++ {
		doc := fmt.Sprintf(`{"a":"%s %s %s %s %s %s","b":"%s %s %s %s %s %s","c":"%s %s %s %s %s %s","n":%d}`,
			word(), word(), word(), word(), word(), word(), word(), word(), word(), word(), word(), word(),
			word(), word(), word(), word(), word(), word(), i)
		if err := batch.AddJSON([]byte(doc), int64(i)); err != nil {
			t.Fatal(err)
		}
		if batch.Rows == rows {
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
			batch.Reset()
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	a, _ := p.PathID("a")
	if !p.OwnFilter(0, a, vec.KindString) || !p.OwnFilter(blocks-1, a, vec.KindString) {
		t.Fatal("the column has no filter of its own to look up in")
	}
	for g, run := range groupRuns(p) {
		if run[1]-run[0] < 8 {
			continue
		}
		group := &p.groups[g]
		stripe := int(group.stripe+pageBlocks-1) / pageBlocks
		for n := 0; n < 200; n++ {
			hash := r.Uint64()
			pages := map[uint64]bool{}
			for i := run[0]; i <= run[1]; i++ {
				_, first, end := p.blockFilters(i)
				f, own := p.columnFilter(first, end, a, vec.KindString)
				if !own {
					t.Fatalf("block %d has no filter for the column", i)
				}
				_, page, _ := p.probe(group, f, hash)
				pages[page] = true
			}
			lo, hi := ^uint64(0), uint64(0)
			for page := range pages {
				lo, hi = min(lo, page), max(hi, page)
			}
			// Three columns share the stripe, and a run of pieces need
			// not start or end on a page.
			if span := int(hi-lo)/filterPage + 1; span > stripe/2+1 || len(pages) != span {
				t.Fatalf("group %d of %d blocks: a token of one column reads %d pages over %d, a stripe has %d",
					g, run[1]-run[0]+1, len(pages), span, stripe)
			}
		}
	}
}

// TestColumnLookupsAskForTheirPagesAhead requires that lookups of a token in
// one column, block after block of a mapped part, find every page they read
// asked for beforehand, in one request for each group, and that the
// requests run groups ahead of the lookups.
func TestColumnLookupsAskForTheirPagesAhead(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(5))
	word := func() string {
		b := make([]byte, 6+r.Intn(6))
		for i := range b {
			b[i] = byte('a' + r.Intn(26))
		}

		return string(b)
	}
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{})
	w.groupBlocks = 4
	batch := shred.NewBatch(shred.Options{})
	const blocks, rows = 48, 600
	for i := 0; i < blocks*rows; i++ {
		doc := fmt.Sprintf(`{"a":"%s %s %s %s %s %s","b":"%s %s %s %s %s %s","n":%d}`,
			word(), word(), word(), word(), word(), word(), word(), word(), word(), word(), word(), word(), i)
		if err := batch.AddJSON([]byte(doc), int64(i)); err != nil {
			t.Fatal(err)
		}
		if batch.Rows == rows {
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
			batch.Reset()
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	groups := len(p.groups)
	if groups < aheadGroups+3 {
		t.Fatalf("%d groups, too few to look ahead of", groups)
	}
	var asked [][2]uint64
	p.SetReadAhead(func(off, n int) { asked = append(asked, [2]uint64{uint64(off), uint64(off + n)}) })
	a, _ := p.PathID("a")
	for round := range 2 {
		asked = asked[:0]
		hash := r.Uint64()
		for i := 0; i < blocks; i++ {
			gi := p.groupOf(i)
			_, first, end := p.blockFilters(i)
			f, own := p.columnFilter(first, end, a, vec.KindString)
			if !own {
				t.Fatalf("block %d has no filter for the column", i)
			}
			_, page, pageEnd := p.probe(&p.groups[gi], f, hash)
			if _, err := p.MayContainTokensIn(i, a, vec.KindString, []uint64{hash}); err != nil {
				t.Fatal(err)
			}
			covered := false
			for _, span := range asked {
				covered = covered || (span[0] <= page && pageEnd <= span[1])
			}
			if !covered {
				t.Fatalf("round %d: block %d of group %d reads a page that was not asked for", round, i, gi)
			}
			// The requests stay ahead of the group being read.
			if want := min(gi+aheadGroups, groups-1) + 1; len(asked) != want {
				t.Fatalf("round %d: %d requests when block %d of group %d was read, want %d", round, len(asked), i, gi, want)
			}
		}
		for _, span := range asked {
			if span[1]-span[0] > uint64(blocks)*filterPage {
				t.Fatalf("a request of %d bytes for the pieces of one column in a group", span[1]-span[0])
			}
		}
		// A part that let go of its pages asks for them again.
		p.ForgetReadAhead()
	}
}

// TestMayContainAnyTokenInAsksForAllHashesAhead verifies that multi-hash
// MayContainAnyTokenIn advises every hash's stripe pages ahead (deduplicated
// by stripe per group) and agrees with per-hash MayContainTokenIn.
func TestMayContainAnyTokenInAsksForAllHashesAhead(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(11))
	word := func() string {
		b := make([]byte, 6+r.Intn(6))
		for i := range b {
			b[i] = byte('a' + r.Intn(26))
		}

		return string(b)
	}
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{})
	w.groupBlocks = 4
	batch := shred.NewBatch(shred.Options{})
	const blocks, rows = 48, 600
	for i := 0; i < blocks*rows; i++ {
		doc := fmt.Sprintf(`{"a":"%s %s %s %s %s %s","b":"%s %s %s %s %s %s","n":%d}`,
			word(), word(), word(), word(), word(), word(), word(), word(), word(), word(), word(), word(), i)
		if err := batch.AddJSON([]byte(doc), int64(i)); err != nil {
			t.Fatal(err)
		}
		if batch.Rows == rows {
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
			batch.Reset()
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	a, _ := p.PathID("a")
	hashes := make([]uint64, 8)
	for i := range hashes {
		hashes[i] = r.Uint64()
	}
	// Duplicate the first hash to check stripe deduplication.
	hashes = append(hashes, hashes[0])

	var asked [][2]uint64
	p.SetReadAhead(func(off, n int) { asked = append(asked, [2]uint64{uint64(off), uint64(off + n)}) })
	for i := 0; i < blocks; i++ {
		gi := p.groupOf(i)
		_, first, end := p.blockFilters(i)
		f, own := p.columnFilter(first, end, a, vec.KindString)
		if !own {
			t.Fatalf("block %d has no own filter for column a", i)
		}
		got, err := p.MayContainAnyTokenIn(i, a, vec.KindString, hashes)
		if err != nil {
			t.Fatal(err)
		}
		want := false
		for _, h := range hashes {
			_, page, pageEnd := p.probe(&p.groups[gi], f, h)
			covered := false
			for _, span := range asked {
				covered = covered || (span[0] <= page && pageEnd <= span[1])
			}
			if !covered {
				t.Fatalf("block %d of group %d: hash %x page [%d,%d) was not advised", i, gi, h, page, pageEnd)
			}
			may, err := p.MayContainTokenIn(i, a, vec.KindString, h)
			if err != nil {
				t.Fatal(err)
			}
			want = want || may
		}
		if got != want {
			t.Fatalf("block %d: MayContainAnyTokenIn=%v, per-hash OR=%v", i, got, want)
		}
	}
}

// BenchmarkMayContainAnyTokenIn compares an 8-word same-column OR probe via
// batched MayContainAnyTokenIn against 8 separate MayContainTokensIn calls.
func BenchmarkMayContainAnyTokenIn(b *testing.B) {
	r := rand.New(rand.NewSource(7))
	batch := shred.NewBatch(shred.Options{})
	for i := 0; i < 2000; i++ {
		doc := fmt.Sprintf(`{"body":"w%d w%d w%d w%d w%d w%d","svc":"s%d","host":"h%d","n":%d}`,
			r.Intn(50000), r.Intn(50000), r.Intn(50000), r.Intn(50000), r.Intn(50000), r.Intn(50000),
			i%20, i%50, i)
		if err := batch.AddJSON([]byte(doc), int64(i)); err != nil {
			b.Fatal(err)
		}
	}
	p := repeatedBlocks(b, batch, 320, Options{})
	bodyID, ok := p.PathID("body")
	if !ok {
		b.Fatal("missing body path")
	}
	hashes := tokenfilter.AppendHashes(nil, []byte("absent1 absent2 absent3 absent4 absent5 absent6 absent7 absent8"))
	if len(hashes) != 8 {
		b.Fatalf("got %d hashes, want 8", len(hashes))
	}
	singles := make([][]uint64, len(hashes))
	for i, h := range hashes {
		singles[i] = []uint64{h}
	}
	blocks := p.NumBlocks()
	b.Run("batched", func(b *testing.B) {
		for b.Loop() {
			for i := 0; i < blocks; i++ {
				if _, err := p.MayContainAnyTokenIn(i, bodyID, vec.KindString, hashes); err != nil {
					b.Fatal(err)
				}
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*blocks), "ns/block")
	})
	b.Run("separate", func(b *testing.B) {
		for b.Loop() {
			for i := 0; i < blocks; i++ {
				for _, s := range singles {
					may, err := p.MayContainTokensIn(i, bodyID, vec.KindString, s)
					if err != nil {
						b.Fatal(err)
					}
					if may {
						break
					}
				}
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*blocks), "ns/block")
	})
}

type indexed512CacheKey struct {
	nBlocks     int
	groupBlocks int
	groupBytes  int
}

type indexed512CacheEntry struct {
	once sync.Once
	raw  []byte
	err  error
}

var indexed512PartCache sync.Map

// buildIndexed512BlockPart writes nBlocks identical-schema blocks with two
// indexed text columns ("body" and "message") using opts, memoizing the
// immutable encoded bytes across tests with identical parameters.
func buildIndexed512BlockPart(tb testing.TB, nBlocks int, opts Options) []byte {
	tb.Helper()
	key := indexed512CacheKey{
		nBlocks:     nBlocks,
		groupBlocks: opts.FilterGroupBlocks,
		groupBytes:  opts.FilterGroupBytes,
	}
	v, _ := indexed512PartCache.LoadOrStore(key, &indexed512CacheEntry{})
	entry := v.(*indexed512CacheEntry)
	entry.once.Do(func() {
		r := rand.New(rand.NewSource(221))
		words := []string{"error", "warn", "timeout", "retry", "connect", "closed", "ok", "auth"}
		b := shred.NewBatch(shred.Options{})
		for i := range 256 {
			var body, msg strings.Builder
			if i%2 == 0 {
				body.WriteString("error ")
			}
			fmt.Fprintf(&body, "%s %s svc-%d req-%06x ", words[i%len(words)], words[(i*3)%len(words)], i%16, r.Uint32())
			for k := range 12 {
				fmt.Fprintf(&body, "b%02d_%04x ", k, (i*13+k*7)&0xfff)
			}
			fmt.Fprintf(&msg, "%s msg-%d trace-%06x ", words[(i+1)%len(words)], i%32, r.Uint32())
			for k := range 12 {
				fmt.Fprintf(&msg, "m%02d_%04x ", k, (i*17+k*5)&0xfff)
			}
			doc := fmt.Sprintf(`{"k":"k%04d","body":%q,"message":%q}`, i, body.String(), msg.String())
			if err := b.AddJSON([]byte(doc), int64(i+1)); err != nil {
				entry.err = err

				return
			}
		}
		var buf bytes.Buffer
		w := NewWriter(&buf, opts)
		w.pagedFrom, w.columnBytes, w.pageBytes = 4096, 1024, 4096
		for range nBlocks {
			if err := w.WriteBatch(b); err != nil {
				entry.err = err

				return
			}
		}
		if err := w.Close(); err != nil {
			entry.err = err

			return
		}
		entry.raw = buf.Bytes()
	})
	if entry.err != nil {
		tb.Fatal(entry.err)
	}

	return entry.raw
}

func TestCompact512BlockSingleGroupAndCoLocatedWordIndex(t *testing.T) {
	t.Parallel()
	const nBlocks = 512

	// 1. Tier-1+ compaction defaults pack all 512 blocks into 1 contiguous filter group.
	compactRaw := buildIndexed512BlockPart(t, nBlocks, Options{
		FilterGroupBlocks: CompactFilterGroupBlocks,
		FilterGroupBytes:  CompactFilterGroupBytes,
	})
	p, err := Open(compactRaw)
	if err != nil {
		t.Fatal(err)
	}
	if p.NumBlocks() != nBlocks {
		t.Fatalf("NumBlocks = %d, want %d", p.NumBlocks(), nBlocks)
	}
	if len(p.groups) != 1 {
		t.Fatalf("compacted 512-block part has %d filter groups, want 1", len(p.groups))
	}
	if p.IncompatFlags()&IncompatGroupWordIndex == 0 {
		t.Fatal("expected IncompatGroupWordIndex set")
	}
	g := &p.groups[0]
	if g.wordDirsLen == 0 || g.wordListsLen == 0 {
		t.Fatalf("empty group word index runs: dirs=%d lists=%d", g.wordDirsLen, g.wordListsLen)
	}
	if g.wordDirsOff != g.off+g.size || g.wordListsOff != g.wordDirsOff+g.wordDirsLen {
		t.Fatalf("group runs not contiguous behind FilterGroup: fg=[%d,+%d) dirs=[%d,+%d) lists=[%d,+%d)",
			g.off, g.size, g.wordDirsOff, g.wordDirsLen, g.wordListsOff, g.wordListsLen)
	}
	bodyID, ok := p.PathID("body")
	if !ok {
		t.Fatal("missing body path")
	}
	msgID, ok := p.PathID("message")
	if !ok {
		t.Fatal("missing message path")
	}
	_, bodyCol := g.findWordCol(bodyID, vec.KindString)
	_, msgCol := g.findWordCol(msgID, vec.KindString)
	if bodyCol == nil || msgCol == nil {
		t.Fatalf("missing groupWordCol: body=%v msg=%v", bodyCol, msgCol)
	}

	// Verify GroupWordDirs is strictly contiguous by (pathID, kind, blockIdx).
	var blk Block
	prevBodyEnd := bodyCol.dirsOff
	prevMsgEnd := msgCol.dirsOff
	for bi := range nBlocks {
		if err := p.OpenBlock(bi, &blk); err != nil {
			t.Fatal(err)
		}
		bref, ok := blk.Column(bodyID, vec.KindString)
		if !ok || bref.index == 0 {
			t.Fatalf("block %d: missing indexed body", bi)
		}
		if uint64(bref.wordDirOff) != prevBodyEnd {
			t.Fatalf("block %d: body wordDirOff=%d, want contiguous %d", bi, bref.wordDirOff, prevBodyEnd)
		}
		prevBodyEnd += uint64(bref.indexDir)

		mref, ok := blk.Column(msgID, vec.KindString)
		if !ok || mref.index == 0 {
			t.Fatalf("block %d: missing indexed message", bi)
		}
		if uint64(mref.wordDirOff) != prevMsgEnd {
			t.Fatalf("block %d: message wordDirOff=%d, want contiguous %d", bi, mref.wordDirOff, prevMsgEnd)
		}
		prevMsgEnd += uint64(mref.indexDir)
	}
	if prevBodyEnd != bodyCol.dirsOff+bodyCol.dirsLen || prevMsgEnd != msgCol.dirsOff+msgCol.dirsLen {
		t.Fatalf("dirs span mismatch: body=%d/%d msg=%d/%d",
			prevBodyEnd, bodyCol.dirsOff+bodyCol.dirsLen, prevMsgEnd, msgCol.dirsOff+msgCol.dirsLen)
	}

	// Local SetReadAhead: UseCounts on body across all 512 blocks issues 1 readAhead call.
	var asked [][2]int
	p.SetReadAhead(func(off, n int) { asked = append(asked, [2]int{off, off + n}) })
	p.ForgetReadAhead()
	wantBodyDirs := [2]int{int(g.wordDirsOff + bodyCol.dirsOff), int(g.wordDirsOff + bodyCol.dirsOff + bodyCol.dirsLen)}
	totalErrRows := 0
	for bi := range nBlocks {
		if err := p.OpenBlock(bi, &blk); err != nil {
			t.Fatal(err)
		}
		blk.Ahead([]Want{{ID: bodyID, Use: UseCounts}})
		ref, _ := blk.Column(bodyID, vec.KindString)
		var x WordIndex
		if ok, err := blk.WordIndex(ref, &x); err != nil || !ok {
			t.Fatalf("block %d WordIndex: ok=%v err=%v", bi, ok, err)
		}
		if wi, found := x.Find([]byte("error")); found {
			totalErrRows += x.Rows(wi)
		}
	}
	if totalErrRows == 0 {
		t.Fatal("expected positive error count")
	}
	if len(asked) != 1 || asked[0] != wantBodyDirs {
		t.Fatalf("512-block UseCounts local readAhead = %v, want single [%v]", asked, wantBodyDirs)
	}

	// AheadWordDirs(0, msgID) advises message's GroupWordDirs in 1 call.
	asked = asked[:0]
	p.AheadWordDirs(0, msgID)
	wantMsgDirs := [2]int{int(g.wordDirsOff + msgCol.dirsOff), int(g.wordDirsOff + msgCol.dirsOff + msgCol.dirsLen)}
	if len(asked) != 1 || asked[0] != wantMsgDirs {
		t.Fatalf("AheadWordDirs(0, msgID) = %v, want single [%v]", asked, wantMsgDirs)
	}

	// Verify AddUsage accounts for every byte with zero unaccounted regions.
	var u Usage
	if err := p.AddUsage(&u, anyPath); err != nil {
		t.Fatal(err)
	}
	var sum int64
	for name, n := range u.Regions {
		if n < 0 || (n != 0 && (name == "blocks.unaccounted" || name == "directories.unaccounted" || name == "footer.unparsed")) {
			t.Fatalf("region %s = %d", name, n)
		}
		sum += n
	}
	for k, c := range u.Columns {
		sum += c.ChunkBytes + c.DirectoryBytes + c.FilterBytes
		var secSum int64
		for sname, a := range c.Sections {
			if sname == "unparsed" {
				t.Fatalf("col %v unparsed=%d", k, a.Bytes)
			}
			secSum += a.Bytes
		}
		if secSum != c.ChunkBytes {
			t.Fatalf("col %v sections=%d != chunkBytes=%d", k, secSum, c.ChunkBytes)
		}
	}
	if sum != int64(p.Size()) {
		t.Fatalf("AddUsage total=%d != Part.Size=%d", sum, p.Size())
	}

	// 2. Tier-0 defaults keep 128-block groups (4 groups for 512 blocks).
	tier0Raw := buildIndexed512BlockPart(t, nBlocks, Options{})
	tp, err := Open(tier0Raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(tp.groups) != 4 {
		t.Fatalf("Tier-0 512-block part has %d filter groups, want 4", len(tp.groups))
	}

	// 3. FilterGroupBytes > 24 MiB unlocks 256 stripes when filter blocks justify it.
	var wideBuf bytes.Buffer
	wideW := NewWriter(&wideBuf, Options{
		FilterGroupBlocks: CompactFilterGroupBlocks,
		FilterGroupBytes:  32 << 20,
	})
	if wideW.maxStripes() != maxFilterStripes {
		t.Fatalf("maxStripes for 32 MiB = %d, want %d", wideW.maxStripes(), maxFilterStripes)
	}
	if err := wideW.Close(); err != nil {
		t.Fatal(err)
	}
}
