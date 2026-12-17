package part

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// wantPostings returns, by word, the rows of a decoded column (the entries
// of a dictionary) whose strings hold it, and the rows of each.
func wantPostings(c *vec.Column, kind vec.Kind, rows int) (ids map[string][]uint32, holders map[string]int) {
	ids, holders = map[string][]uint32{}, map[string]int{}
	add := func(id uint32, value []byte, weight int) {
		var ws []string
		words := func(s []byte) {
			_, spans := tokenfilter.AppendHashesSpans(nil, nil, s)
			for k := 0; k < len(spans); k += 2 {
				ws = append(ws, string(tokenfilter.AppendFolded(nil, s[spans[k]:spans[k+1]])))
			}
		}
		if kind == vec.KindVariant {
			variant.ForEachString(value, words)
		} else {
			words(value)
		}
		slices.Sort(ws)
		for _, w := range slices.Compact(ws) {
			ids[w] = append(ids[w], id)
			holders[w] += weight
		}
	}
	if c.Layout == vec.Dict {
		weights := make([]int, c.DictLen())
		for r := 0; r < rows; r++ {
			if c.IsValid(r) {
				weights[c.Code(r)]++
			}
		}
		for e := 0; e < c.DictLen(); e++ {
			add(uint32(e), c.DictValue(e), weights[e])
		}

		return ids, holders
	}
	for r := 0; r < rows; r++ {
		if c.IsValid(r) {
			add(uint32(r), c.Bytes(r), 1)
		}
	}

	return ids, holders
}

// checkIndexes requires every indexed column of p to list exactly the values
// that hold each word with at least T rows, T its own, and to list no word
// of fewer rows; it returns the indexed columns by path.
func checkIndexes(t *testing.T, p *Part) map[string]int {
	t.Helper()
	found := map[string]int{}
	var b Block
	var x WordIndex
	for i := 0; i < p.NumBlocks(); i++ {
		if err := p.OpenBlock(i, &b); err != nil {
			t.Fatal(err)
		}
		for _, ref := range b.Columns() {
			ok, err := b.WordIndex(&ref, &x)
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				continue
			}
			name := p.Paths()[ref.PathID]
			found[name]++
			var c vec.Column
			if err := b.Decode(&ref, &c); err != nil {
				t.Fatal(err)
			}
			if c.Layout == vec.Dict {
				var codes vec.Column
				n, ok, err := b.DecodeCodes(&ref, &codes)
				if !ok || err != nil || n != c.DictLen() || !slices.Equal(codes.Codes8, c.Codes8) ||
					!slices.Equal(codes.Codes16, c.Codes16) || !slices.Equal(codes.Valid, c.Valid) {
					t.Fatalf("%s block %d: codes alone %v %v, %d entries of %d", name, i, ok, err, n, c.DictLen())
				}
			}
			ids, holders := wantPostings(&c, ref.Kind, b.Rows)
			least := 1 << 30
			var prev []byte
			for w := 0; w < x.Words(); w++ {
				word := x.AppendWord(w, nil)
				if w > 0 && bytes.Compare(prev, word) >= 0 {
					t.Fatalf("%s block %d: directory out of order", name, i)
				}
				if at, ok := x.Find(word); !ok || at != w {
					t.Fatalf("%s block %d: word %d, %q, found at %d %v", name, i, w, word, at, ok)
				}
				prev = word
				got, err := x.AppendList(w, nil)
				if err != nil {
					t.Fatal(err)
				}
				want, rows := ids[string(word)], holders[string(word)]
				if !slices.Equal(got, want) || x.Rows(w) != rows {
					t.Fatalf("%s block %d word %d: %d values (%d rows), want %d (%d)", name, i, w, len(got), x.Rows(w), len(want), rows)
				}
				least = min(least, x.Rows(w))
			}
			// A hash of two words lists neither.
			hashes := map[uint64]int{}
			for h := range holders {
				hashes[tokenfilter.AppendHashes(nil, []byte(h))[0]]++
			}
			for h, n := range holders {
				if hashes[tokenfilter.AppendHashes(nil, []byte(h))[0]] > 1 || len(h) > maxWordBytes {
					if _, listed := x.Find([]byte(h)); listed {
						t.Fatalf("%s block %d: %q is listed", name, i, h)
					}

					continue
				}
				if _, listed := x.Find([]byte(h)); n > least && !listed && x.Words() > 0 {
					t.Fatalf("%s block %d: a word of %d rows has no list, one of %d has", name, i, n, least)
				}
			}
		}
	}

	return found
}

func TestIndexesListTheValuesOfFrequentWords(t *testing.T) {
	t.Parallel()
	docs := pagedDocs(20000)
	p := buildTuned(t, docs, 16384, Options{}, smallPages)
	found := checkIndexes(t, p)
	for _, want := range []string{"text", "dict", "sparse", "arr"} {
		if found[want] == 0 {
			t.Errorf("%s has no index; indexed: %v", want, found)
		}
	}
	// The whole column still decodes.
	got, _ := readAll(t, p)
	for i := range docs {
		if !sameJSON(t, got[i], docs[i]) {
			t.Fatalf("row %d\n got  %s\n want %s", i, got[i], docs[i])
		}
	}
}

// adversarialDocs returns documents whose text resists an index: tokens that
// never repeat, base64 and hex runs, values of a megabyte, a vocabulary larger
// than the block, as the only column or beside others.
func adversarialDocs(kind string, n int) []string {
	r := rand.New(rand.NewSource(int64(len(kind))))
	random := func(k int) []byte {
		b := make([]byte, k)
		r.Read(b)

		return b
	}
	docs := make([]string, n)
	for i := range docs {
		var text string
		switch kind {
		case "unique":
			text = fmt.Sprintf("tok%d other%d x%dy", i, i*7, i*13)
		case "base64":
			text = base64.StdEncoding.EncodeToString(random(60))
		case "hex":
			text = hex.EncodeToString(random(40)) + " " + hex.EncodeToString(random(16))
		case "huge":
			text = "start " + strings.Repeat(fmt.Sprintf("w%d ", r.Intn(1<<20)), 1+r.Intn(3))
			if i%4000 == 0 {
				text += base64.StdEncoding.EncodeToString(random(1 << 20))
			}
		case "vocabulary":
			var b strings.Builder
			for k := 0; k < 20; k++ {
				fmt.Fprintf(&b, "v%d ", r.Intn(200000))
			}
			text = b.String()
		}
		docs[i] = fmt.Sprintf(`{"text":%q}`, text)
		if kind == "vocabulary" && i%2 == 0 {
			// Text first in the block, then columns that grow it.
			docs[i] = fmt.Sprintf(`{"text":%q,"a":%d,"b":%q,"c":%d}`, text, r.Int63(), hex.EncodeToString(random(8)), i)
		}
	}

	return docs
}

// The lists and directories of a block never take more than its share of
// the block's bytes, whatever the text.
func TestIndexesKeepToTheirShareOfTheBlock(t *testing.T) {
	t.Parallel()
	// A block of each kind under the race detector, where no goroutines
	// meet; two elsewhere.
	blocks := 2
	if raceDetector {
		blocks = 1
	}
	for _, kind := range []string{"unique", "base64", "hex", "huge", "vocabulary"} {
		docs := adversarialDocs(kind, 16384*blocks)
		p := buildPart(t, docs, 16384, Options{})
		var b Block
		var x WordIndex
		for i := 0; i < p.NumBlocks(); i++ {
			if err := p.OpenBlock(i, &b); err != nil {
				t.Fatal(err)
			}
			index, chunks := 0, 0
			for _, ref := range b.Columns() {
				chunks += ref.Size()
				if ok, err := b.WordIndex(&ref, &x); ok && err == nil {
					index += int(ref.index)
				}
			}
			// The share is of the block before its indexes.
			if before := chunks - index; index > before/indexShare+indexTrailer {
				t.Errorf("%s block %d: index %d bytes of a block of %d, more than 1/%d", kind, i, index, before, indexShare)
			}
		}
		checkIndexes(t, p)
	}
}

// Damage to an index, or to the front or the codes of a dictionary read
// without its entries, fails the read of what it damages and no other.
func TestDamagedIndexesFail(t *testing.T) {
	t.Parallel()
	p := buildTuned(t, pagedDocs(20000), 16384, Options{}, smallPages)
	var b Block
	var target ColumnRef
	block := 0
	for ; block < p.NumBlocks() && target.index == 0; block++ {
		if err := p.OpenBlock(block, &b); err != nil {
			t.Fatal(err)
		}
		for _, ref := range b.Columns() {
			if ref.index > 0 && ref.enc == encDict {
				target = ref
			}
		}
	}
	if target.index == 0 {
		t.Fatal("no indexed dictionary")
	}
	block--
	at := b.start + int(target.off)
	words, lists, _, _ := target.indexShape(b.data[target.off : target.off+target.length+target.index])
	cases := []struct {
		name string
		at   int
	}{
		{"lists", at + int(target.length) + lists/2},
		{"directory", at + int(target.length) + lists + 3},
		{"trailer", at + int(target.length+target.index) - 1},
		{"codes", at + int(target.head) + 1},
		{"front", at + int(target.front) - 1},
	}
	for _, c := range cases {
		data := slices.Clone(p.data)
		data[c.at] ^= 0x10
		q, err := Open(data)
		if err != nil {
			t.Fatal(err)
		}
		var b Block
		if err := q.OpenBlock(block, &b); err != nil {
			t.Fatal(err)
		}
		ref, ok := b.Column(target.PathID, target.Kind)
		if !ok {
			t.Fatalf("%s: column gone", c.name)
		}
		x, ixErr := b.Words(ref)
		var listErr error
		if ixErr == nil {
			for w := 0; w < words && listErr == nil; w++ {
				_, listErr = x.AppendList(w, nil)
			}
		}
		var codes, values vec.Column
		_, _, codesErr := b.DecodeCodes(ref, &codes)
		valuesErr := b.Decode(ref, &values)
		// The trailer holds the checksum of the directory. The codes of a
		// dictionary that every row holds take its number of entries from
		// the index, those of a sparse one from the front with the rows.
		read := map[string][]string{"lists": {"lists"}, "directory": {"directory", "codes"}, "trailer": {"directory", "codes"},
			"codes": {"codes", "values"}, "front": {"values"}}[c.name]
		if ref.flags&flagSparse != 0 {
			read = map[string][]string{"lists": {"lists"}, "directory": {"directory"}, "trailer": {"directory"},
				"codes": {"codes", "values"}, "front": {"codes", "values"}}[c.name]
		}
		for name, failed := range map[string]bool{"lists": listErr != nil, "directory": ixErr != nil, "codes": codesErr != nil, "values": valuesErr != nil} {
			if name == "lists" && ixErr != nil {
				continue
			}
			if failed != slices.Contains(read, name) {
				t.Errorf("damaged %s: %s read failed %v", c.name, name, failed)
			}
		}
	}
}

// templatedDocs returns lines of a few templates with numbers of their own,
// whose rows hold few sets of the frequent words: the case of groups.
func templatedDocs(n int) []string {
	r := rand.New(rand.NewSource(8))
	templates := []string{
		"Failed password for invalid user admin from host %d port %d ssh2",
		"Accepted publickey for root from host %d port %d",
		"Connection closed by authenticating user git host %d port %d preauth",
		"Received disconnect from host %d port %d disconnected by user",
		"pam unix sshd session opened for user deploy by uid %d pid %d",
		"error maximum authentication attempts exceeded for user oracle host %d port %d",
	}
	docs := make([]string, n)
	for i := range docs {
		t := templates[min(int(r.ExpFloat64()*1.5), len(templates)-1)]
		docs[i] = fmt.Sprintf(`{"line":%q}`, fmt.Sprintf(t, r.Intn(1<<20), r.Intn(1<<16))+fmt.Sprintf(" req%d", i))
	}

	return docs
}

// A block of templated lines lists its words over groups of rows, which
// list more of them than lists over rows would, and answer as exactly.
func TestIndexesGroupTemplatedRows(t *testing.T) {
	t.Parallel()
	p := buildPart(t, templatedDocs(16384*2), 16384, Options{})
	grouped := 0
	var b Block
	for i := 0; i < p.NumBlocks(); i++ {
		if err := p.OpenBlock(i, &b); err != nil {
			t.Fatal(err)
		}
		for _, ref := range b.Columns() {
			if x, err := b.Words(&ref); err == nil && x != nil && x.groups > 0 {
				grouped++
				if x.groups > b.Rows/8 {
					t.Errorf("block %d: %d groups of %d rows", i, x.groups, b.Rows)
				}
			}
		}
	}
	if grouped == 0 {
		t.Fatal("no block lists over groups")
	}
	checkIndexes(t, p)
}

// Merges keep lists over groups: a block that a merge copies keeps its
// index byte for byte, and one that it encodes again groups its rows anew.
func TestMergesKeepIndexesOverGroups(t *testing.T) {
	t.Parallel()
	key := []string{"src"}
	build := func(src string) *Part {
		all := shred.NewBatch(shred.Options{})
		for i, d := range templatedDocs(16384) {
			doc := strings.Replace(d, "{", fmt.Sprintf(`{"src":%q,`, src), 1)
			if err := all.AddJSON([]byte(doc), int64(i)); err != nil {
				t.Fatal(err)
			}
		}
		all.SortBy(key)
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true, SortKey: key})
		if err := w.WriteBatch(all); err != nil || w.Close() != nil {
			t.Fatal("write failed")
		}
		p, err := Open(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}

		return p
	}
	// index returns the bytes of the index of the line column of block i
	// of p and whether it ranges over groups.
	index := func(p *Part, i int) ([]byte, bool) {
		var b Block
		if err := p.OpenBlock(i, &b); err != nil {
			t.Fatal(err)
		}
		id, _ := p.PathID("line")
		ref, ok := b.Column(id, vec.KindString)
		if !ok || ref.index == 0 {
			return nil, false
		}
		x, err := b.Words(ref)
		if err != nil {
			t.Fatal(err)
		}

		return b.data[ref.off+ref.length : ref.off+ref.length+ref.index], x.groups > 0
	}
	srcs := []*Part{build("a"), build("b")}
	want, grouped := index(srcs[0], 0)
	if !grouped {
		t.Fatal("the sources list over rows, so the test checks nothing")
	}
	for _, blockRows := range []int{16384, 8192} {
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true, SortKey: key})
		if err := Merge(w, srcs, blockRows); err != nil || w.Close() != nil {
			t.Fatal("merge failed")
		}
		copied := w.copied > 0
		if copied != (blockRows == 16384) {
			t.Fatalf("blocks of %d rows: %d copied", blockRows, w.copied)
		}
		m, err := Open(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		got, grouped := index(m, 0)
		if !grouped {
			t.Errorf("blocks of %d rows: the merge lists over rows", blockRows)
		}
		if copied && !bytes.Equal(got, want) {
			t.Error("a copied block's index differs from its source's")
		}
		checkIndexes(t, m)
	}
}

// A writer whose buffers for the indexes of words grew past what the pool
// keeps is not pooled: they are counted with the others.
func TestWritersWithLargeIndexBuffersAreNotPooled(t *testing.T) {
	t.Parallel()
	var b writerBuffers
	if !writerPool.Reset(&b) {
		t.Fatal("empty buffers are not kept")
	}
	b.ix.pairTokens = make([]uint32, 0, maxWriterBytes/4+1)
	if writerPool.Reset(&b) {
		t.Fatalf("buffers holding %d bytes of token pairs are kept", 4*cap(b.ix.pairTokens))
	}
}

// A list decodes only into ascending ids below its universe: a gap that
// wraps the sum of a run, padding bits past the universe and low bits that
// do not order their bucket are corrupt, whatever the checksums say.
func TestListsOutsideTheirUniverseAreCorrupt(t *testing.T) {
	t.Parallel()
	const universe = 64
	runs := binary.AppendUvarint(nil, 2)
	runs = binary.AppendUvarint(binary.AppendUvarint(runs, 3), 0)
	runs = binary.AppendUvarint(binary.AppendUvarint(runs, math.MaxUint64-1), 0)
	bitmap := make([]byte, (universe-4+7)/8)
	bitmap[len(bitmap)-1] = 1 << 5
	ef := appendList(nil, []uint32{17, 18}, universe, listEF)
	if low := efLow(2, universe); low != 5 {
		t.Fatalf("low bits %d", low)
	}
	setBits := func(list []byte, at, n int, v uint32) {
		for k := range n {
			b := 8 + at + k
			list[b>>3] = list[b>>3]&^(1<<(b&7)) | byte(v>>k&1)<<(b&7)
		}
	}
	setBits(ef, 0, 5, 18)
	setBits(ef, 5, 5, 17)
	for _, c := range []struct {
		name     string
		list     []byte
		form     uint16
		universe int
	}{
		{"runs", runs, listRuns, universe},
		{"bitmap", bitmap, listBitmap, universe - 4},
		{"elias-fano", ef, listEF, universe},
	} {
		if ids, err := readList(nil, c.list, c.form, c.universe); err != ErrCorrupt {
			t.Errorf("%s: read %v, %v", c.name, ids, err)
		}
	}
}

// An index whose trailer names a universe other than the rows of its block
// is corrupt, also under a checksum that covers it.
func TestIndexesOfAnotherUniverseAreCorrupt(t *testing.T) {
	t.Parallel()
	p := buildTuned(t, pagedDocs(20000), 16384, Options{}, smallPages)
	var b Block
	for k := 0; k < p.NumBlocks(); k++ {
		if err := p.OpenBlock(k, &b); err != nil {
			t.Fatal(err)
		}
		for _, ref := range b.Columns() {
			if ref.index == 0 || ref.enc != encFlat {
				continue
			}
			data := slices.Clone(p.data)
			ixb := data[b.start+int(ref.off+ref.length) : b.start+int(ref.off+ref.length+ref.index)]
			_, lists, _, _ := ref.indexShape(ixb)
			tr := ixb[len(ixb)-indexTrailer:]
			binary.LittleEndian.PutUint32(tr[12:], uint32(b.Rows+1))
			binary.LittleEndian.PutUint32(tr[24:], crc32.Checksum(ixb[lists:len(ixb)-4], castagnoli))
			q, err := Open(data)
			if err != nil {
				t.Fatal(err)
			}
			var c Block
			if err := q.OpenBlock(k, &c); err != nil {
				t.Fatal(err)
			}
			bad, _ := c.Column(ref.PathID, ref.Kind)
			if _, err := c.WordIndex(bad, new(WordIndex)); err != ErrCorrupt {
				t.Fatalf("an index over %d rows of a block of %d: %v", b.Rows+1, b.Rows, err)
			}

			return
		}
	}
	t.Fatal("no indexed flat column")
}

func TestUnlistedSummary(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(11))
	var s UnlistedSummary
	words := []string{
		"a", "ab", "abc", "abcd", "abcdef", "0", "0042", "café", "ошибка", "日本語",
		strings.Repeat("x", 300),
	}
	for range 500 {
		buf := make([]byte, 8)
		r.Read(buf)
		words = append(words, hex.EncodeToString(buf))
	}
	for _, w := range words {
		s.Add([]byte(w))
	}
	var raw [unlistedSummarySize]byte
	s.put(raw[:])
	var rt UnlistedSummary
	rt.readFrom(raw[:])
	if rt != s {
		t.Fatal("UnlistedSummary roundtrip mismatch")
	}
	// Every prefix of every added word must match (zero false negatives).
	for _, w := range words {
		for k := 1; k <= len(w); k++ {
			if !rt.MayMatchPrefix([]byte(w[:k])) {
				t.Fatalf("false negative for prefix %q of %q", w[:k], w)
			}
		}
	}
	// Hex-only unlisted summary must reject English letter prefixes with g-z.
	var hexOnly UnlistedSummary
	for range 10000 {
		buf := make([]byte, 8)
		r.Read(buf)
		hexOnly.Add([]byte(hex.EncodeToString(buf)))
	}
	for _, miss := range []string{"charg", "conn", "error", "timeout", "lock", "zzz", "g", "z"} {
		if hexOnly.MayMatchPrefix([]byte(miss)) {
			t.Errorf("hex-only summary matched %q", miss)
		}
	}
	var sat UnlistedSummary
	sat.AddAll()
	for _, p := range []string{"a", "charg", "日本語", strings.Repeat("z", 100)} {
		if !sat.MayMatchPrefix([]byte(p)) {
			t.Errorf("saturated summary rejected %q", p)
		}
	}
}

func TestWordIndexFindPrefixAndRange(t *testing.T) {
	t.Parallel()
	// 1. Complete index (small vocabulary of 40 words across 3 buckets -> complete=true).
	const nRows = 4096
	vocab := make([]string, 40)
	for i := range vocab {
		switch {
		case i < 10:
			vocab[i] = fmt.Sprintf("alpha%02d", i)
		case i < 20:
			vocab[i] = fmt.Sprintf("charge%02d", i-10)
		case i < 30:
			vocab[i] = fmt.Sprintf("conn%02d", i-20)
		default:
			vocab[i] = fmt.Sprintf("zebra%02d", i-30)
		}
	}
	completeDocs := make([]string, nRows)
	r := rand.New(rand.NewSource(17))
	for i := range completeDocs {
		w1 := vocab[r.Intn(len(vocab))]
		w2 := vocab[r.Intn(len(vocab))]
		w3 := vocab[r.Intn(len(vocab))]
		w4 := vocab[r.Intn(len(vocab))]
		completeDocs[i] = fmt.Sprintf(`{"text":"%s %s %s %s %s"}`, w1, w2, w3, w4, strings.Repeat("common ", 8))
	}
	lowThreshold := func(w *Writer) { w.pagedFrom, w.columnBytes = 4096, 1024 }
	p := buildTuned(t, completeDocs, nRows, Options{Codec: CodecNone}, lowThreshold)
	var b Block
	var x WordIndex
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	id, _ := p.PathID("text")
	ref, ok := b.Column(id, vec.KindString)
	if !ok {
		t.Fatal("missing text column")
	}
	if ok, err := b.WordIndex(ref, &x); err != nil || !ok {
		t.Fatalf("WordIndex: ok=%v err=%v", ok, err)
	}
	if !x.Complete() {
		t.Fatalf("expected complete index, got complete=%v hasSummary=%v (words=%d)", x.Complete(), x.hasSummary, x.Words())
	}
	if !x.CanSettlePrefix([]byte("anything")) {
		t.Fatal("complete index must settle any prefix")
	}
	// Verify FindPrefix and AppendRange against brute-force over all words.
	allWords := make([]string, x.Words())
	for i := range allWords {
		allWords[i] = string(x.AppendWord(i, nil))
	}
	checkPrefix := func(t *testing.T, x *WordIndex, all []string, prefix string) {
		t.Helper()
		lo, hi := x.FindPrefix([]byte(prefix))
		wantLo, wantHi := len(all), len(all)
		for i, w := range all {
			if strings.HasPrefix(w, prefix) {
				if wantLo == len(all) {
					wantLo = i
				}
				wantHi = i + 1
			}
		}
		if wantLo == len(all) {
			if lo != hi {
				t.Fatalf("prefix %q: got [%d,%d), want empty", prefix, lo, hi)
			}
		} else if lo != wantLo || hi != wantHi {
			t.Fatalf("prefix %q: got [%d,%d), want [%d,%d)", prefix, lo, hi, wantLo, wantHi)
		}
		got, err := x.AppendRange(lo, hi, nil)
		if err != nil {
			t.Fatal(err)
		}
		// Compare against union of AppendList for each i in [lo, hi).
		seen := map[uint32]struct{}{}
		for i := lo; i < hi; i++ {
			ids, err := x.AppendList(i, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, v := range ids {
				seen[v] = struct{}{}
			}
		}
		want := make([]uint32, 0, len(seen))
		for v := range seen {
			want = append(want, v)
		}
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("prefix %q: AppendRange len=%d, want len=%d", prefix, len(got), len(want))
		}
	}
	for _, pre := range []string{
		"", "a", "alpha", "alpha00", "alpha09", "alpha1", "b", "c", "charg", "charge", "charge05",
		"comm", "conn", "conn0", "conn09", "d", "padd", "z", "zebra", "zebra09", "zz",
		"a\xff", "\xff", strings.Repeat("a", maxWordBytes+1),
	} {
		checkPrefix(t, &x, allWords, pre)
	}
	// Check exact bucket boundaries.
	for _, idx := range []int{0, 15, 16, 17, 31, 32, len(allWords) - 1} {
		if idx < len(allWords) {
			checkPrefix(t, &x, allWords, allWords[idx])
		}
	}

	// 2. Grouped templated index + incomplete summary (high-cardinality hex/req tokens omitted).
	gp := buildPart(t, templatedDocs(16384), 16384, Options{})
	if err := gp.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	gid, _ := gp.PathID("line")
	gref, ok := b.Column(gid, vec.KindString)
	if !ok {
		t.Fatal("missing line column")
	}
	if ok, err := b.WordIndex(gref, &x); err != nil || !ok || x.groups == 0 {
		t.Fatalf("expected grouped WordIndex, ok=%v err=%v groups=%d", ok, err, x.groups)
	}
	if x.Complete() || !x.hasSummary {
		t.Fatalf("expected incomplete grouped index with summary, complete=%v hasSummary=%v", x.Complete(), x.hasSummary)
	}
	gWords := make([]string, x.Words())
	for i := range gWords {
		gWords[i] = string(x.AppendWord(i, nil))
	}
	for _, pre := range []string{"a", "auth", "conn", "disc", "err", "fail", "p", "pass", "port", "ssh", "u", "zzzz"} {
		checkPrefix(t, &x, gWords, pre)
	}
	// Omitted req tokens must NOT be ruled out by summary; absent prefix with 'z' MUST be ruled out.
	if x.CanSettlePrefix([]byte("req")) {
		t.Error("incomplete index falsely settled prefix of omitted req* tokens")
	}
	if !x.CanSettlePrefix([]byte("zzzz")) {
		t.Error("summary failed to rule out absent prefix zzzz")
	}

	// 3. Overflow: hash-colliding words and >255-byte words are captured in summary.
	const collideA, collideB = "collidea00a04aa0", "9j2fjxoz16zw9ruj"
	longWord := "longprefix" + strings.Repeat("q", 260)
	overDocs := make([]string, nRows)
	for i := range overDocs {
		extra := ""
		switch i {
		case 1:
			extra = collideA
		case 2:
			extra = collideB
		case 3:
			extra = longWord
		}
		overDocs[i] = fmt.Sprintf(`{"text":"%s %s %s %s %s"}`,
			vocab[r.Intn(10)], vocab[10+r.Intn(10)], vocab[20+r.Intn(10)], extra, strings.Repeat("pad ", 12))
	}
	op := buildTuned(t, overDocs, nRows, Options{Codec: CodecNone}, lowThreshold)
	if err := op.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	oid, _ := op.PathID("text")
	oref, _ := b.Column(oid, vec.KindString)
	if ok, err := b.WordIndex(oref, &x); err != nil || !ok {
		t.Fatalf("overflow WordIndex: ok=%v err=%v", ok, err)
	}
	if x.Complete() || !x.hasSummary {
		t.Fatalf("overflow index must be incomplete with summary: complete=%v hasSummary=%v", x.Complete(), x.hasSummary)
	}
	for _, omitted := range []string{collideA[:6], collideB[:6], longWord[:8]} {
		if x.CanSettlePrefix([]byte(omitted)) {
			t.Errorf("overflow summary falsely ruled out %q", omitted)
		}
	}
	if !x.CanSettlePrefix([]byte("zzz")) {
		t.Error("overflow summary failed to rule out zzz")
	}
}

func TestDamagedUnlistedSummaryAndLegacyIndex(t *testing.T) {
	t.Parallel()
	p := buildPart(t, templatedDocs(16384), 16384, Options{})
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	id, _ := p.PathID("line")
	ref, _ := b.Column(id, vec.KindString)
	if ref.index == 0 {
		t.Fatal("expected indexed line column")
	}

	// Flipping a byte in the 80-byte summary fails the directory CRC.
	corruptSummary := slices.Clone(p.data)
	sumAt := b.start + int(ref.off+ref.length+ref.index) - indexTrailer - unlistedSummarySize/2
	corruptSummary[sumAt] ^= 0x01
	q, err := Open(corruptSummary)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	badRef, _ := b.Column(id, vec.KindString)
	if _, err := b.WordIndex(badRef, new(WordIndex)); err != ErrCorrupt {
		t.Fatalf("damaged summary returned %v, want ErrCorrupt", err)
	}

	// Setting both flagIndexComplete and flagIndexSummary fails even with a valid CRC.
	bothFlags := slices.Clone(p.data)
	ixb := bothFlags[b.start+int(ref.off+ref.length) : b.start+int(ref.off+ref.length+ref.index)]
	_, lists, _, _ := ref.indexShape(ixb)
	tr := ixb[len(ixb)-indexTrailer:]
	raw := binary.LittleEndian.Uint32(tr[16:])
	binary.LittleEndian.PutUint32(tr[16:], raw|flagIndexComplete|flagIndexSummary)
	binary.LittleEndian.PutUint32(tr[24:], crc32.Checksum(ixb[lists:len(ixb)-4], castagnoli))
	q2, err := Open(bothFlags)
	if err != nil {
		t.Fatal(err)
	}
	if err := q2.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	badRef2, _ := b.Column(id, vec.KindString)
	if _, err := b.WordIndex(badRef2, new(WordIndex)); err != ErrCorrupt {
		t.Fatalf("conflicting index flags returned %v, want ErrCorrupt", err)
	}

	// Legacy WordIndex (flags == 0, no summary) opens cleanly and refuses prefix settlement.
	var x WordIndex
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	// Build a complete index first, then clear flagIndexComplete and recompute CRC.
	docs := make([]string, 4096)
	r := rand.New(rand.NewSource(19))
	words := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"}
	for i := range docs {
		docs[i] = fmt.Sprintf(`{"text":"%s %s %s %s %s"}`,
			words[r.Intn(len(words))], words[r.Intn(len(words))], words[r.Intn(len(words))], words[r.Intn(len(words))],
			strings.Repeat("payload ", 12))
	}
	cp := buildTuned(t, docs, 4096, Options{Codec: CodecNone}, func(w *Writer) { w.pagedFrom, w.columnBytes = 4096, 1024 })
	if err := cp.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	cid, _ := cp.PathID("text")
	cref, _ := b.Column(cid, vec.KindString)
	if ok, err := b.WordIndex(cref, &x); err != nil || !ok || !x.Complete() {
		t.Fatalf("expected complete WordIndex: ok=%v err=%v complete=%v", ok, err, x.Complete())
	}
	legacy := slices.Clone(cp.data)
	lixb := legacy[b.start+int(cref.off+cref.length) : b.start+int(cref.off+cref.length+cref.index)]
	_, llists, _, _ := cref.indexShape(lixb)
	ltr := lixb[len(lixb)-indexTrailer:]
	binary.LittleEndian.PutUint32(ltr[16:], binary.LittleEndian.Uint32(ltr[16:])&indexGroupsMask)
	binary.LittleEndian.PutUint32(ltr[24:], crc32.Checksum(lixb[llists:len(lixb)-4], castagnoli))
	lp, err := Open(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if err := lp.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	lref, _ := b.Column(cid, vec.KindString)
	if ok, err := b.WordIndex(lref, &x); err != nil || !ok {
		t.Fatalf("legacy WordIndex: ok=%v err=%v", ok, err)
	}
	if x.Complete() || x.CanSettlePrefix([]byte("zzz")) {
		t.Fatalf("legacy index must not settle prefixes: complete=%v canSettle=%v", x.Complete(), x.CanSettlePrefix([]byte("zzz")))
	}
}

func BenchmarkWordIndexFindPrefix(b *testing.B) {
	p := buildPart(b, templatedDocs(16384), 16384, Options{})
	var blk Block
	if err := p.OpenBlock(0, &blk); err != nil {
		b.Fatal(err)
	}
	id, _ := p.PathID("line")
	ref, _ := blk.Column(id, vec.KindString)
	var x WordIndex
	if ok, err := blk.WordIndex(ref, &x); err != nil || !ok {
		b.Fatalf("WordIndex: ok=%v err=%v", ok, err)
	}
	for _, tc := range []struct {
		name   string
		prefix []byte
	}{
		{"miss", []byte("zzzz")},
		{"single", []byte("passw")},
		{"multi", []byte("d")},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				x.FindPrefix(tc.prefix)
			}
		})
	}
}

func BenchmarkWordIndexAppendRange(b *testing.B) {
	p := buildPart(b, templatedDocs(16384), 16384, Options{})
	var blk Block
	if err := p.OpenBlock(0, &blk); err != nil {
		b.Fatal(err)
	}
	id, _ := p.PathID("line")
	ref, _ := blk.Column(id, vec.KindString)
	var x WordIndex
	if ok, err := blk.WordIndex(ref, &x); err != nil || !ok {
		b.Fatalf("WordIndex: ok=%v err=%v", ok, err)
	}
	lo, hi := x.FindPrefix([]byte("d"))
	if hi-lo < 2 {
		b.Fatalf("expected multi-word prefix range, got [%d,%d)", lo, hi)
	}
	var dst []uint32
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var err error
		dst, err = x.AppendRange(lo, hi, dst[:0])
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkUnlistedSummaryMayMatch(b *testing.B) {
	var s UnlistedSummary
	r := rand.New(rand.NewSource(7))
	for range 10000 {
		buf := make([]byte, 8)
		r.Read(buf)
		s.Add([]byte(hex.EncodeToString(buf)))
	}
	hit, miss := []byte("dead"), []byte("charg")
	b.Run("miss", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			s.MayMatchPrefix(miss)
		}
	})
	b.Run("hit", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			s.MayMatchPrefix(hit)
		}
	})
}

func TestWordIndexOrWords(t *testing.T) {
	t.Parallel()
	paged := buildTuned(t, pagedDocs(16384), 16384, Options{}, smallPages)
	grouped := buildPart(t, templatedDocs(4096), 4096, Options{})
	for _, tc := range []struct {
		name    string
		p       *Part
		col     string
		grouped bool
		entries bool
	}{
		{"flat", paged, "text", false, false},
		{"dict", paged, "dict", false, true},
		{"grouped", grouped, "line", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var blk Block
			if err := tc.p.OpenBlock(0, &blk); err != nil {
				t.Fatal(err)
			}
			id, ok := tc.p.PathID(tc.col)
			if !ok {
				t.Fatalf("missing %s column", tc.col)
			}
			ref, ok := blk.Column(id, vec.KindString)
			if !ok {
				t.Fatalf("missing %s ref", tc.col)
			}
			var x WordIndex
			if ok, err := blk.WordIndex(ref, &x); err != nil || !ok {
				t.Fatalf("WordIndex: ok=%v err=%v", ok, err)
			}
			if (x.groups != 0) != tc.grouped || x.Entries() != tc.entries {
				t.Fatalf("groups=%d entries=%v, want grouped=%v entries=%v", x.groups, x.Entries(), tc.grouped, tc.entries)
			}
			if x.Words() < 4 {
				t.Fatalf("too few listed words: %d", x.Words())
			}
			ids := []int{0, x.Words() / 3, (2 * x.Words()) / 3, x.Words() - 1}
			want := make(vec.Bitmap, vec.BitmapWords(x.Universe()))
			// Pre-populate one bit to verify OrWords preserves existing bits.
			want.Set(0)
			for _, wi := range ids {
				rows, err := x.AppendList(wi, nil)
				if err != nil {
					t.Fatal(err)
				}
				for _, r := range rows {
					want.Set(int(r))
				}
			}
			got := make(vec.Bitmap, vec.BitmapWords(x.Universe()))
			got.Set(0)
			if err := x.OrWords(ids, got); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("OrWords mismatch: got count %d, want %d", got.Count(), want.Count())
			}
		})
	}
}
