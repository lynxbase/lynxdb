package part

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/lynxbase/lynxdb/internal/benchdata"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/mem"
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
			// Words longer than maxWordBytes get no list; words sharing a token
			// hash get lists of their own.
			for h, n := range holders {
				if len(h) > maxWordBytes {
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
	var tx WordIndex
	if ok, err := b.WordIndex(&target, &tx); err != nil || !ok {
		t.Fatalf("WordIndex: ok=%v err=%v", ok, err)
	}
	words := tx.Words()
	dirS, dirE := testWordIndexDirSpan(p, &b, &target)
	var listsAt int
	if tx.Sections() >= 2 {
		s0, e0 := tx.listSectionAbsSpan(0)
		listsAt = int((s0 + e0) / 2)
	} else {
		lS, lE := testWordIndexListsSpan(p, &b, &target)
		listsAt = (lS + lE) / 2
	}
	cases := []struct {
		name string
		at   int
	}{
		{"lists", listsAt},
		{"directory", dirS + 3},
		{"trailer", dirE - 1},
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
	// index returns the directory and lists bytes of the line column of block i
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
		dirStart, dirEnd := testWordIndexDirSpan(p, &b, ref)
		var out []byte
		if x.Sections() >= 2 {
			totalSecs := x.Sections()
			if x.groups > 0 {
				totalSecs++
			}
			for k := range totalSecs {
				sOff, sEnd := x.listSectionAbsSpan(k)
				out = append(out, p.data[sOff:sEnd]...)
			}
		} else {
			lOff, lEnd := testWordIndexListsSpan(p, &b, ref)
			out = append(out, p.data[lOff:lEnd]...)
		}
		// Directory bytes (mask out secTable offsets and CRCs that depend on
		// GroupWordLists layout when comparing across different filter groups).
		dirCopy := slices.Clone(p.data[dirStart:dirEnd])
		if x.Sections() >= 2 {
			tr := dirCopy[len(dirCopy)-indexTrailer:]
			words := int(binary.LittleEndian.Uint32(tr[0:]))
			wordBytes := int(binary.LittleEndian.Uint32(tr[8:]))
			rawGroups := binary.LittleEndian.Uint32(tr[16:])
			flags := rawGroups &^ indexGroupsMask
			groups := int(rawGroups & indexGroupsMask)
			universe := int(binary.LittleEndian.Uint32(tr[12:]))
			wordSecBytes := (words + 1) / 2
			bucketsBytes := ((words + wordBucket - 1) / wordBucket) * 4
			secTableStart := wordBytes + words*wordEntry + wordSecBytes + bucketsBytes
			secTableEnd := len(dirCopy) - dirTailBytesForFlags(flags, groups, universe)
			secTable := dirCopy[secTableStart:secTableEnd]
			totalSecs := int(secTable[0])
			if groups > 0 {
				totalSecs++
			}
			for k := range totalSecs {
				binary.LittleEndian.PutUint32(secTable[1+k*12:], 0)
			}
			binary.LittleEndian.PutUint32(tr[20:], 0)
			binary.LittleEndian.PutUint32(tr[24:], 0)
		}
		out = append(out, dirCopy...)

		return out, x.groups > 0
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
			dirStart, dirEnd := testWordIndexDirSpan(p, &b, &ref)
			dirBuf := data[dirStart:dirEnd]
			tr := dirBuf[len(dirBuf)-indexTrailer:]
			binary.LittleEndian.PutUint32(tr[12:], uint32(b.Rows+1))
			binary.LittleEndian.PutUint32(tr[24:], crc32.Checksum(dirBuf[:len(dirBuf)-4], castagnoli))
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
	var raw [unlistedSummaryV2Total]byte
	s.put(raw[:])
	var rt UnlistedSummary
	rt.readFrom(raw[:])
	if rt != s {
		t.Fatal("UnlistedSummary v2 roundtrip mismatch")
	}
	// Legacy 120-byte summary reads back base+ext fields and disables v2.
	var v1Raw [unlistedSummaryFullSize]byte
	s.put(v1Raw[:])
	var v1RT UnlistedSummary
	v1RT.readFrom(v1Raw[:])
	if v1RT.lenMask != s.lenMask || v1RT.trigram3 != s.trigram3 || v1RT.hasV2 {
		t.Fatal("legacy 120-byte UnlistedSummary read mismatch")
	}
	// Legacy 80-byte summary reads back base fields and saturates extended fields.
	var legacyRaw [unlistedSummarySize]byte
	s.put(legacyRaw[:])
	var legacyRT UnlistedSummary
	legacyRT.readFrom(legacyRaw[:])
	if legacyRT.lenMask != s.lenMask || legacyRT.anyChar != s.anyChar || legacyRT.lastChar != ^uint64(0) || legacyRT.hasV2 {
		t.Fatal("legacy 80-byte UnlistedSummary read mismatch")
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

	// 3. Overflow: >255-byte words are captured in summary, while words
	// sharing a token hash get lists of their own when they fit the budget.
	const collideA, collideB = "collidea00a04aa0", "9j2fjxoz16zw9ruj"
	longWord := "longprefix" + strings.Repeat("q", 260)
	overDocs := make([]string, nRows)
	for i := range overDocs {
		extra := ""
		switch {
		case i == 3:
			extra = longWord
		case i%2 == 0:
			extra = collideA
		case i%3 == 0:
			extra = collideB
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
	for _, w := range []string{collideA, collideB} {
		if _, listed := x.Find([]byte(w)); !listed {
			t.Errorf("colliding word %q was not listed", w)
		}
	}
	if x.CanSettlePrefix([]byte(longWord[:8])) {
		t.Errorf("overflow summary falsely ruled out %q", longWord[:8])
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
	dirStart, dirEnd := testWordIndexDirSpan(p, &b, ref)
	sumAt := dirEnd - indexTrailer - unlistedSummarySize/2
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
	dirBuf := bothFlags[dirStart:dirEnd]
	tr := dirBuf[len(dirBuf)-indexTrailer:]
	raw := binary.LittleEndian.Uint32(tr[16:])
	binary.LittleEndian.PutUint32(tr[16:], raw|flagIndexComplete|flagIndexSummary)
	binary.LittleEndian.PutUint32(tr[24:], crc32.Checksum(dirBuf[:len(dirBuf)-4], castagnoli))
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
	ldirStart, ldirEnd := testWordIndexDirSpan(cp, &b, cref)
	ldirBuf := legacy[ldirStart:ldirEnd]
	ltr := ldirBuf[len(ldirBuf)-indexTrailer:]
	binary.LittleEndian.PutUint32(ltr[16:], binary.LittleEndian.Uint32(ltr[16:])&indexGroupsMask)
	binary.LittleEndian.PutUint32(ltr[24:], crc32.Checksum(ldirBuf[:len(ldirBuf)-4], castagnoli))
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

// Encode each deterministic fixture once. Corruption tests must have
// their own copy of the encoded bytes.
func cachedIndexPart(build func() (*shred.Batch, error)) func(testing.TB) []byte {
	encode := sync.OnceValues(func() ([]byte, error) {
		batch, err := build()
		if err != nil {
			return nil, err
		}
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Level: LevelCompact})
		if err := w.WriteBatch(batch); err != nil {
			return nil, err
		}
		if err := w.Close(); err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	})
	return func(t testing.TB) []byte {
		t.Helper()
		raw, err := encode()
		if err != nil {
			t.Fatal(err)
		}
		return bytes.Clone(raw)
	}
}

// buildMultiSectionOTelPart builds a 16K-row OTel-shaped part whose flat body
// column produces a multi-section (S >= 4) Zstd-compressed WordIndex.
var buildMultiSectionOTelPart = cachedIndexPart(func() (*shred.Batch, error) {
	const rows = 16384
	batch := shred.NewBatch(shred.Options{})
	rng := rand.New(rand.NewSource(101))
	base := int64(1_700_000_000e9)
	var sb strings.Builder
	for i := range rows {
		sb.Reset()
		sb.WriteString(`{"body":"`)
		for k := range 8 {
			w := (i/16 + k*7 + rng.Intn(4)) % 256
			fmt.Fprintf(&sb, "tok%03d ", w)
		}
		if i%3 == 0 {
			sb.WriteString("error ")
		}
		if i%5 == 0 {
			sb.WriteString("failed ")
		}
		if i%7 == 0 {
			sb.WriteString("timeout ")
		}
		for range 16 {
			fmt.Fprintf(&sb, "%016x ", rng.Uint64())
		}
		sb.WriteString(`"}`)
		if err := batch.AddJSON([]byte(sb.String()), base+int64(i)*1_000_000); err != nil {
			return nil, err
		}
	}
	return batch, nil
})

// buildGroupedMultiSectionPart builds a 16K-row templated part whose grouped
// WordIndex has enough distinct listed words over groups to partition into
// S >= 2 mini-sections plus a dedicated group-codes section.
var buildGroupedMultiSectionPart = cachedIndexPart(func() (*shred.Batch, error) {
	const rows = 16384
	const nTemplates = 1200
	rng := rand.New(rand.NewSource(202))
	templates := make([]string, nTemplates)
	for i := range templates {
		var sb strings.Builder
		fmt.Fprintf(&sb, "tpl%04d ", i)
		for k := range 8 {
			fmt.Fprintf(&sb, "gw%03d ", (i*7+k*31+i/10)%300)
		}
		templates[i] = sb.String()
	}
	batch := shred.NewBatch(shred.Options{})
	base := int64(1_700_000_000e9)
	var sb strings.Builder
	for i := range rows {
		sb.Reset()
		sb.WriteString(`{"line":"`)
		// Skewed template choice so word row counts span many distinct tiers
		// while keeping distinct row-word sets (groups) well below rows/4.
		tpl := int(math.Pow(rng.Float64(), 1.6) * float64(nTemplates))
		if tpl >= nTemplates {
			tpl = nTemplates - 1
		}
		sb.WriteString(templates[tpl])
		fmt.Fprintf(&sb, "req%d ", i)
		for range 16 {
			fmt.Fprintf(&sb, "%016x ", rng.Uint64())
		}
		sb.WriteString(`"}`)
		if err := batch.AddJSON([]byte(sb.String()), base+int64(i)*1_000_000); err != nil {
			return nil, err
		}
	}
	return batch, nil
})

func TestWordIndexMiniSectionsParityAndFrequencyOrder(t *testing.T) {
	t.Parallel()
	// 1. Flat 16K-row OTel-shaped multi-section (S >= 4) part.
	raw := buildMultiSectionOTelPart(t)
	p, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	if p.CompatFlags()&CompatIndexDirLen == 0 {
		t.Fatalf("expected CompatIndexDirLen set, got compatFlags=%#x", p.CompatFlags())
	}
	checkIndexes(t, p)

	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	id, _ := p.PathID("body")
	ref, ok := b.Column(id, vec.KindString)
	if !ok || ref.index == 0 || ref.indexDir == 0 {
		t.Fatalf("unexpected body ref: ok=%v index=%d indexDir=%d", ok, ref.index, ref.indexDir)
	}
	var x WordIndex
	if ok, err := b.WordIndex(ref, &x); err != nil || !ok {
		t.Fatalf("WordIndex: ok=%v err=%v", ok, err)
	}
	if x.Sections() < 4 {
		t.Fatalf("expected >= 4 mini-sections on 16K OTel block, got %d", x.Sections())
	}
	// Verify descending frequency tier ordering: min rows in section k >= max rows in section k+1.
	minRows := make([]int, x.Sections())
	maxRows := make([]int, x.Sections())
	for k := range minRows {
		minRows[k] = math.MaxInt
	}
	for w := range x.Words() {
		sec := x.wordSection(w)
		r := x.Rows(w)
		minRows[sec] = min(minRows[sec], r)
		maxRows[sec] = max(maxRows[sec], r)
	}
	for k := 0; k+1 < x.Sections(); k++ {
		if minRows[k] < maxRows[k+1] {
			t.Fatalf("section %d minRows=%d < section %d maxRows=%d (not frequency-ordered)",
				k, minRows[k], k+1, maxRows[k+1])
		}
	}
	// Verify AppendRange and OrWords across words spanning multiple sections.
	lo, hi := x.FindPrefix([]byte("tok0"))
	if hi-lo < 10 {
		t.Fatalf("expected >= 10 words matching prefix tok0, got [%d,%d)", lo, hi)
	}
	gotRange, err := x.AppendRange(lo, hi, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantBM := make(vec.Bitmap, vec.BitmapWords(x.Universe()))
	var ids []int
	for w := lo; w < hi; w++ {
		ids = append(ids, w)
		rows, err := x.AppendList(w, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rows {
			wantBM.Set(int(r))
		}
	}
	if !slices.Equal(gotRange, wantBM.AppendSet(nil)) {
		t.Fatalf("AppendRange mismatch across sections: got %d rows, want %d", len(gotRange), wantBM.Count())
	}
	gotBM := make(vec.Bitmap, vec.BitmapWords(x.Universe()))
	if err := x.OrWords(ids, gotBM); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(gotBM, wantBM) {
		t.Fatalf("OrWords mismatch across sections: got %d rows, want %d", gotBM.Count(), wantBM.Count())
	}
	// Verify exact AddUsage accounting including multi-section RawBytes.
	var u Usage
	if err := p.AddUsage(&u, anyPath); err != nil {
		t.Fatal(err)
	}
	bodyU := u.Columns[ColumnKey{Path: "body", Kind: vec.KindString}]
	if bodyU.Sections["index.directory"].Bytes != int64(ref.indexDir) {
		t.Fatalf("usage index.directory=%d, want %d", bodyU.Sections["index.directory"].Bytes, ref.indexDir)
	}
	if bodyU.Sections["index.lists"].Bytes+bodyU.Sections["index.directory"].Bytes != int64(ref.index) {
		t.Fatalf("usage lists+dir=%d, want %d",
			bodyU.Sections["index.lists"].Bytes+bodyU.Sections["index.directory"].Bytes, ref.index)
	}
	if err := x.buildSectionOffs(); err != nil {
		t.Fatal(err)
	}
	var wantRaw int64
	for k := range x.Sections() {
		wantRaw += int64(x.secDescs[k].rawLen)
	}
	if bodyU.Sections["index.lists"].RawBytes != wantRaw {
		t.Fatalf("usage index.lists.RawBytes=%d, want %d", bodyU.Sections["index.lists"].RawBytes, wantRaw)
	}

	// 2. Grouped multi-section block (S >= 2 + dedicated group-codes section).
	gRaw := buildGroupedMultiSectionPart(t)
	gp, err := Open(gRaw)
	if err != nil {
		t.Fatal(err)
	}
	checkIndexes(t, gp)
	if err := gp.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	gid, _ := gp.PathID("line")
	gref, ok := b.Column(gid, vec.KindString)
	if !ok || gref.index == 0 {
		t.Fatalf("missing grouped line column: ok=%v gref=%+v", ok, gref)
	}
	if ok, err := b.WordIndex(gref, &x); err != nil || !ok {
		t.Fatalf("grouped WordIndex: ok=%v err=%v", ok, err)
	}
	if x.groups == 0 || x.Sections() < 2 || !x.hasCodesSec {
		t.Fatalf("expected grouped multi-section index, got groups=%d S=%d hasCodesSec=%v",
			x.groups, x.Sections(), x.hasCodesSec)
	}
	// Verify OrWords and AppendRange on grouped multi-section block.
	glo, ghi := x.FindPrefix([]byte("gw"))
	if ghi-glo < 4 {
		t.Fatalf("expected >= 4 grouped words matching gw, got [%d,%d)", glo, ghi)
	}
	gRange, err := x.AppendRange(glo, ghi, nil)
	if err != nil {
		t.Fatal(err)
	}
	gWant := make(vec.Bitmap, vec.BitmapWords(x.Universe()))
	var gIDs []int
	for w := glo; w < ghi; w++ {
		gIDs = append(gIDs, w)
		rows, err := x.AppendList(w, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rows {
			gWant.Set(int(r))
		}
	}
	if !slices.Equal(gRange, gWant.AppendSet(nil)) {
		t.Fatalf("grouped AppendRange mismatch: got %d, want %d", len(gRange), gWant.Count())
	}
	gGot := make(vec.Bitmap, vec.BitmapWords(x.Universe()))
	if err := x.OrWords(gIDs, gGot); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(gGot, gWant) {
		t.Fatalf("grouped OrWords mismatch: got %d, want %d", gGot.Count(), gWant.Count())
	}

	// 3. Small S == 1 block has flagIndexSections clear and Sections() == 1.
	smallDocs := make([]string, 4096)
	smallWords := []string{"alpha", "beta", "gamma", "delta"}
	for i := range smallDocs {
		smallDocs[i] = fmt.Sprintf(`{"text":"%s %s row%d %s"}`,
			smallWords[i%4], smallWords[(i*3)%4], i, strings.Repeat("pad ", 8+i%4))
	}
	sp := buildTuned(t, smallDocs, 4096, Options{Codec: CodecNone}, func(w *Writer) {
		w.pagedFrom, w.columnBytes = 4096, 1024
	})
	if err := sp.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	sid, _ := sp.PathID("text")
	sref, _ := b.Column(sid, vec.KindString)
	if ok, err := b.WordIndex(sref, &x); err != nil || !ok {
		t.Fatalf("small WordIndex: ok=%v err=%v", ok, err)
	}
	if x.Sections() != 1 || x.secCount != 0 {
		t.Fatalf("expected S==1 on small block, got Sections=%d secCount=%d", x.Sections(), x.secCount)
	}
	checkIndexes(t, sp)

	// 4. Realistic benchdata Bluesky 32K multi-block store parity + zero unaccounted usage.
	bsData := benchdata.New(1, 5000).Append(nil, 32768)
	bsRaw := encodeNDJSON(t, bsData, 16384, Options{
		Ordered: true, SortKey: []string{"kind", "commit.operation", "commit.collection", "did"},
	}, "time_us")
	bsp, err := Open(bsRaw)
	if err != nil {
		t.Fatal(err)
	}
	checkIndexes(t, bsp)
	var bsu Usage
	if err := bsp.AddUsage(&bsu, anyPath); err != nil {
		t.Fatal(err)
	}
	if bsu.Regions["directories.unaccounted"] != 0 || bsu.Regions["blocks.unaccounted"] != 0 {
		t.Fatalf("unexpected unaccounted bytes in Bluesky usage: %+v", bsu.Regions)
	}
}

func TestWordIndexMiniSectionCorruptionIsolation(t *testing.T) {
	t.Parallel()
	raw := buildMultiSectionOTelPart(t)
	p, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	id, _ := p.PathID("body")
	ref, _ := b.Column(id, vec.KindString)
	var x WordIndex
	if ok, err := b.WordIndex(ref, &x); err != nil || !ok || x.Sections() < 4 {
		t.Fatalf("expected multi-section index, ok=%v err=%v S=%d", ok, err, x.Sections())
	}

	// Pick one word in section 0 and one word in section 2.
	wordSec0, wordSec2 := -1, -1
	for w := range x.Words() {
		switch x.wordSection(w) {
		case 0:
			if wordSec0 < 0 {
				wordSec0 = w
			}
		case 2:
			if wordSec2 < 0 {
				wordSec2 = w
			}
		}
	}
	if wordSec0 < 0 || wordSec2 < 0 {
		t.Fatalf("missing words in section 0 (%d) or 2 (%d)", wordSec0, wordSec2)
	}
	wantSec0, err := x.AppendList(wordSec0, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Corrupt a byte strictly inside section 2.
	sec2Off, sec2End := x.listSectionAbsSpan(2)
	bad := slices.Clone(raw)
	bad[(sec2Off+sec2End)/2] ^= 0x55
	q, err := Open(bad)
	if err != nil {
		t.Fatal(err)
	}
	var qb Block
	if err := q.OpenBlock(0, &qb); err != nil {
		t.Fatal(err)
	}
	qref, _ := qb.Column(id, vec.KindString)
	var qx WordIndex
	if ok, err := qb.WordIndex(qref, &qx); err != nil || !ok {
		t.Fatalf("WordIndex open should succeed with corrupt section 2: ok=%v err=%v", ok, err)
	}
	gotSec0, err := qx.AppendList(wordSec0, nil)
	if err != nil || !slices.Equal(gotSec0, wantSec0) {
		t.Fatalf("reading uncorrupted section 0 failed: err=%v len=%d want=%d", err, len(gotSec0), len(wantSec0))
	}
	if _, err := qx.AppendList(wordSec2, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("reading corrupted section 2 returned %v, want ErrCorrupt", err)
	}

	// Corrupt a wordSec nibble to an out-of-range section index (with valid dirCRC).
	// Use a grouped block with S < 16 so section index 15 is strictly out of range.
	gRaw := buildGroupedMultiSectionPart(t)
	gp, err := Open(gRaw)
	if err != nil {
		t.Fatal(err)
	}
	if err := gp.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	gid, _ := gp.PathID("line")
	gref, _ := b.Column(gid, vec.KindString)
	if ok, err := b.WordIndex(gref, &x); err != nil || !ok || x.Sections() >= maxListSections {
		t.Fatalf("expected grouped index with 2 <= S < 16, ok=%v err=%v S=%d", ok, err, x.Sections())
	}
	// Corrupt dedicated group-codes section: directory counts still work, list read fails.
	codesOff, codesEnd := x.listSectionAbsSpan(x.Sections())
	badCodes := slices.Clone(gRaw)
	badCodes[(codesOff+codesEnd)/2] ^= 0x33
	gcp, err := Open(badCodes)
	if err != nil {
		t.Fatal(err)
	}
	if err := gcp.OpenBlock(0, &qb); err != nil {
		t.Fatal(err)
	}
	gcref, _ := qb.Column(gid, vec.KindString)
	if ok, err := qb.WordIndex(gcref, &qx); err != nil || !ok {
		t.Fatalf("grouped WordIndex open should succeed with corrupt codes section: ok=%v err=%v", ok, err)
	}
	if qx.Rows(0) <= 0 {
		t.Fatalf("expected valid directory row count, got %d", qx.Rows(0))
	}
	if _, err := qx.AppendList(0, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("reading list with corrupt group-codes section returned %v, want ErrCorrupt", err)
	}

	// Out-of-range nibble in wordSec (with recomputed dirCRC) must fail buildSectionOffs with ErrCorrupt.
	badNibble := slices.Clone(gRaw)
	dirStart, dirEnd := testWordIndexDirSpan(gp, &b, gref)
	dirBuf := badNibble[dirStart:dirEnd]
	wordBytes := int(binary.LittleEndian.Uint32(dirBuf[len(dirBuf)-indexTrailer+8:]))
	words := int(binary.LittleEndian.Uint32(dirBuf[len(dirBuf)-indexTrailer:]))
	wordSecOff := wordBytes + words*wordEntry
	dirBuf[wordSecOff] = 0xff // section 15 >= x.Sections()
	binary.LittleEndian.PutUint32(dirBuf[len(dirBuf)-4:], crc32.Checksum(dirBuf[:len(dirBuf)-4], castagnoli))
	gnp, err := Open(badNibble)
	if err != nil {
		t.Fatal(err)
	}
	if err := gnp.OpenBlock(0, &qb); err != nil {
		t.Fatal(err)
	}
	gnref, _ := qb.Column(gid, vec.KindString)
	if ok, err := qb.WordIndex(gnref, &qx); err != nil || !ok {
		t.Fatalf("WordIndex open failed before list read: ok=%v err=%v", ok, err)
	}
	if _, err := qx.AppendList(0, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("out-of-range wordSec nibble returned %v, want ErrCorrupt", err)
	}
}

func TestWordIndexMiniSectionsConcurrent(t *testing.T) {
	t.Parallel()
	raw := buildMultiSectionOTelPart(t)
	p, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	id, _ := p.PathID("body")
	var baseBlk Block
	if err := p.OpenBlock(0, &baseBlk); err != nil {
		t.Fatal(err)
	}
	baseRef, _ := baseBlk.Column(id, vec.KindString)
	var baseX WordIndex
	if ok, err := baseBlk.WordIndex(baseRef, &baseX); err != nil || !ok || baseX.Sections() < 4 {
		t.Fatalf("expected multi-section index, ok=%v err=%v S=%d", ok, err, baseX.Sections())
	}
	// Precompute expected posting lists for one word per section.
	secWord := make([]int, baseX.Sections())
	for k := range secWord {
		secWord[k] = -1
	}
	for w := range baseX.Words() {
		sec := baseX.wordSection(w)
		if secWord[sec] < 0 {
			secWord[sec] = w
		}
	}
	want := make([][]uint32, baseX.Sections())
	for k, w := range secWord {
		got, err := baseX.AppendList(w, nil)
		if err != nil {
			t.Fatal(err)
		}
		want[k] = got
	}

	for range 3 {
		p.Recheck()
		var wg sync.WaitGroup
		for g := range baseX.Sections() {
			wg.Add(1)
			go func(sec int) {
				defer wg.Done()
				var b Block
				if err := p.OpenBlock(0, &b); err != nil {
					t.Errorf("OpenBlock: %v", err)

					return
				}
				ref, _ := b.Column(id, vec.KindString)
				var x WordIndex
				if ok, err := b.WordIndex(ref, &x); err != nil || !ok {
					t.Errorf("WordIndex: ok=%v err=%v", ok, err)

					return
				}
				got, err := x.AppendList(secWord[sec], nil)
				if err != nil || !slices.Equal(got, want[sec]) {
					t.Errorf("sec %d: err=%v len=%d want=%d", sec, err, len(got), len(want[sec]))
				}
				b.Release()
			}(g)
		}
		wg.Wait()
	}
}

func TestWordIndexMiniSectionBudget(t *testing.T) {
	t.Parallel()
	raw := buildMultiSectionOTelPart(t)
	p, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	id, _ := p.PathID("body")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	budget := mem.NewBudget(1<<20, cancel)
	ctx = mem.WithBudget(ctx, budget)

	var b Block
	b.SetContext(ctx)
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	ref, _ := b.Column(id, vec.KindString)
	x, err := b.Words(ref)
	if err != nil || x == nil || x.Sections() < 4 {
		t.Fatalf("Words: x=%v err=%v", x, err)
	}
	if budget.Used() != 0 {
		t.Fatalf("directory open charged %d bytes, want 0", budget.Used())
	}
	hotIdx, ok := x.Find([]byte("error"))
	if !ok {
		t.Fatal("error not listed")
	}
	if _, err := x.AppendList(hotIdx, nil); err != nil {
		t.Fatal(err)
	}
	usedOne := budget.Used()
	var totalRaw int64
	for k := range x.Sections() {
		totalRaw += int64(x.secDescs[k].rawLen)
	}
	if usedOne <= 0 || usedOne >= totalRaw/2 {
		t.Fatalf("single-section budget Used=%d, want (0, %d) (totalRaw=%d)", usedOne, totalRaw/2, totalRaw)
	}
	b.Release()
	if budget.Used() != 0 {
		t.Fatalf("budget.Used()=%d after Block.Release, want 0", budget.Used())
	}

	// Tight budget smaller than a single section must return *mem.LimitError.
	tightCtx, tightCancel := context.WithCancel(context.Background())
	defer tightCancel()
	tightBudget := mem.NewBudget(128, tightCancel)
	tightCtx = mem.WithBudget(tightCtx, tightBudget)
	var tb Block
	tb.SetContext(tightCtx)
	if err := p.OpenBlock(0, &tb); err != nil {
		t.Fatal(err)
	}
	tref, _ := tb.Column(id, vec.KindString)
	tx, err := tb.Words(tref)
	if err != nil {
		t.Fatal(err)
	}
	_, err = tx.AppendList(hotIdx, nil)
	tb.Release()
	var limitErr *mem.LimitError
	if !errors.As(err, &limitErr) {
		t.Fatalf("tight budget AppendList returned %v, want *mem.LimitError", err)
	}
	if tightBudget.Used() != 0 {
		t.Fatalf("tightBudget.Used()=%d after Release, want 0", tightBudget.Used())
	}
}

func TestLegacyWordIndexAndCopyBlockUpgrade(t *testing.T) {
	t.Parallel()
	// 1. Existing legacy v1 fixtures (without CompatIndexDirLen) open, read, and account cleanly.
	for _, name := range []string{"format1_plain.part", "format1_dict.part"} {
		raw, err := os.ReadFile(filepath.Join("testdata", name))
		if err != nil {
			t.Fatal(err)
		}
		lp, err := Open(raw)
		if err != nil {
			t.Fatalf("%s: Open: %v", name, err)
		}
		if lp.CompatFlags()&CompatIndexDirLen != 0 {
			t.Fatalf("%s unexpectedly sets CompatIndexDirLen", name)
		}
		checkIndexes(t, lp)
		var u Usage
		if err := lp.AddUsage(&u, anyPath); err != nil {
			t.Fatalf("%s: AddUsage: %v", name, err)
		}
		if u.Regions["directories.unaccounted"] != 0 || u.Regions["blocks.unaccounted"] != 0 {
			t.Fatalf("%s: unaccounted bytes %+v", name, u.Regions)
		}
	}

	// 2. Merging a legacy inline part (without IncompatGroupWordIndex or
	// CompatIndexDirLen) through copyBlock upgrades it to co-located
	// IncompatGroupWordIndex cleanly.
	srcPart := buildTuned(t, pagedDocs(16384), 16384, Options{Ordered: true, SortKey: []string{"ts"}}, smallPages)
	legacyRaw := convertToLegacyInlinePart(t, srcPart.data, false)
	lp, err := Open(legacyRaw)
	if err != nil {
		t.Fatalf("Open legacy part: %v", err)
	}
	if lp.CompatFlags()&CompatIndexDirLen != 0 || lp.IncompatFlags()&IncompatGroupWordIndex != 0 {
		t.Fatalf("legacy part unexpectedly sets compat/incompat flags: %#x / %#x", lp.CompatFlags(), lp.IncompatFlags())
	}
	checkIndexes(t, lp)

	var out bytes.Buffer
	w := NewWriter(&out, Options{Ordered: true, SortKey: []string{"ts"}})
	if err := Merge(w, []*Part{lp}, 16384); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if w.copied == 0 {
		t.Fatal("expected copyBlock fast path during legacy merge")
	}
	mp, err := Open(out.Bytes())
	if err != nil {
		t.Fatalf("Open merged part: %v", err)
	}
	if mp.CompatFlags()&CompatIndexDirLen == 0 || mp.IncompatFlags()&IncompatGroupWordIndex == 0 {
		t.Fatalf("merged part missing flags: compat=%#x incompat=%#x", mp.CompatFlags(), mp.IncompatFlags())
	}
	checkIndexes(t, mp)
	var b Block
	if err := mp.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	indexedFound := 0
	for _, ref := range b.Columns() {
		if ref.index > 0 {
			indexedFound++
			if ref.indexDir < indexTrailer || ref.indexDir > ref.index {
				t.Fatalf("upgraded column has invalid indexDir=%d index=%d", ref.indexDir, ref.index)
			}
		}
	}
	if indexedFound == 0 {
		t.Fatal("merged part has no indexed columns")
	}
	var mu Usage
	if err := mp.AddUsage(&mu, anyPath); err != nil {
		t.Fatal(err)
	}
	if mu.Regions["directories.unaccounted"] != 0 || mu.Regions["blocks.unaccounted"] != 0 {
		t.Fatalf("merged legacy part has unaccounted bytes: %+v", mu.Regions)
	}
}

func testWordIndexDirSpan(p *Part, b *Block, ref *ColumnRef) (start, end int) {
	if p.hasGroupWordIndex() {
		g := &p.groups[p.groupOf(b.index)]
		start = int(g.wordDirsOff) + int(ref.wordDirOff)

		return start, start + int(ref.indexDir)
	}
	end = b.start + int(ref.off+ref.length+ref.index)
	if ref.indexDir > 0 {
		return end - int(ref.indexDir), end
	}

	return b.start + int(ref.off+ref.length), end
}

func testWordIndexListsSpan(p *Part, b *Block, ref *ColumnRef) (start, end int) {
	if p.hasGroupWordIndex() {
		g := &p.groups[p.groupOf(b.index)]
		start = int(g.wordListsOff) + int(ref.wordListsOff)

		return start, start + int(ref.wordListsLen)
	}
	start = b.start + int(ref.off+ref.length)

	return start, start + int(ref.index-ref.indexDir)
}

// convertToLegacyInlinePart rewrites a single-group IncompatGroupWordIndex part
// back into a valid legacy inline LXPT v1 part (with WordIndex bytes trailing
// each column chunk and 20-byte groupEntry records in SEC_FILTERS).
func convertToLegacyInlinePart(t *testing.T, raw []byte, keepCompatIndexDirLen bool) []byte {
	t.Helper()
	p, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	if !p.hasGroupWordIndex() || len(p.groups) != 1 {
		t.Fatalf("expected 1-group IncompatGroupWordIndex part, got has=%v groups=%d", p.hasGroupWordIndex(), len(p.groups))
	}
	var out []byte
	out = append(out, raw[:headerSize]...)
	var newDirs []byte
	newIndex := slices.Clone(p.index)
	for bi := range p.NumBlocks() {
		e := p.index[bi*indexEntrySize:]
		bStart := binary.LittleEndian.Uint64(e[20:])
		bLen := binary.LittleEndian.Uint32(e[28:])
		if scores := p.bm25Block(bi); len(scores) > 0 {
			bLen = scores[0].off
		}
		oldBlock := raw[bStart : bStart+uint64(bLen)]
		var b Block
		if err := p.OpenBlock(bi, &b); err != nil {
			t.Fatal(err)
		}
		dir, err := p.directory(bi, e)
		if err != nil {
			t.Fatal(err)
		}
		n, head := binary.Uvarint(dir)
		ents := slices.Clone(dir[head : head+int(n)*dirEntrySize])
		oldStats := dir[head+int(n)*dirEntrySize:]

		// Copy block body and append each flagIndexed column's [lists][dir] right
		// after its chunk, shifting subsequent chunks.
		newBlock := slices.Clone(oldBlock)
		var newStats []byte
		var shift uint32
		type idxPatch struct {
			j           int
			off, length uint32
		}
		var patches []idxPatch
		for j := range int(n) {
			ent := ents[j*dirEntrySize:]
			oldOff := binary.LittleEndian.Uint32(ent[24:])
			binary.LittleEndian.PutUint32(ent[24:], uint32(len(newStats)))
			ref := b.col(j)
			if ref.bad {
				t.Fatalf("block %d col %d: bad col", bi, j)
			}
			origOff := binary.LittleEndian.Uint32(ent[12:])
			origLen := binary.LittleEndian.Uint32(ent[16:])
			if ref.flags&flagIndexed == 0 {
				patches = append(patches, idxPatch{j: j, off: origOff + shift, length: origLen})
				sz := statSize(oldStats, oldOff, ref.Kind, ref.enc, ref.flags, ref.extFlags, true, true)
				newStats = append(newStats, oldStats[oldOff:int(oldOff)+sz]...)

				continue
			}
			// Reconstruct inline [lists][legacy dir].
			var x WordIndex
			if ok, err := b.WordIndex(ref, &x); err != nil || !ok {
				t.Fatalf("WordIndex: ok=%v err=%v", ok, err)
			}
			dirS, dirE := testWordIndexDirSpan(p, &b, ref)
			origDir := raw[dirS:dirE]
			var listsBuf, legacyDir []byte
			if x.secCount >= 2 {
				totalSecs := int(x.secCount)
				if x.hasCodesSec {
					totalSecs++
				}
				for k := range totalSecs {
					sOff, sEnd := x.listSectionAbsSpan(k)
					listsBuf = append(listsBuf, raw[sOff:sEnd]...)
				}
				// Shrink 12-byte secTable entries back to legacy 8-byte entries.
				tr := origDir[len(origDir)-indexTrailer:]
				words := int(binary.LittleEndian.Uint32(tr[0:]))
				wordBytes := int(binary.LittleEndian.Uint32(tr[8:]))
				rawGroups := binary.LittleEndian.Uint32(tr[16:])
				flags := rawGroups &^ indexGroupsMask
				wordSecBytes := (words + 1) / 2
				bucketsBytes := ((words + wordBucket - 1) / wordBucket) * 4
				secTableStart := wordBytes + words*wordEntry + wordSecBytes + bucketsBytes
				universe := int(binary.LittleEndian.Uint32(tr[12:]))
				groups := int(rawGroups & indexGroupsMask)
				tailBytes := dirTailBytesForFlags(flags, groups, universe)
				secTableEnd := len(origDir) - tailBytes
				legacyDir = append(legacyDir, origDir[:secTableStart]...)
				legacySecStart := len(legacyDir)
				legacyDir = append(legacyDir, byte(x.secCount))
				for k := range totalSecs {
					sl := binary.LittleEndian.Uint32(origDir[secTableStart+1+k*12+4:])
					scrc := binary.LittleEndian.Uint32(origDir[secTableStart+1+k*12+8:])
					legacyDir = binary.LittleEndian.AppendUint32(legacyDir, sl)
					legacyDir = binary.LittleEndian.AppendUint32(legacyDir, scrc)
				}
				secTableCRC := crc32.Checksum(legacyDir[legacySecStart:], castagnoli)
				legacyDir = append(legacyDir, origDir[secTableEnd:]...)
				ltr := legacyDir[len(legacyDir)-indexTrailer:]
				binary.LittleEndian.PutUint32(ltr[20:], secTableCRC)
				binary.LittleEndian.PutUint32(ltr[24:], crc32.Checksum(legacyDir[:len(legacyDir)-4], castagnoli))
			} else {
				lS, lE := testWordIndexListsSpan(p, &b, ref)
				listsBuf = raw[lS:lE]
				legacyDir = origDir
			}
			inlineIdx := append(append([]byte(nil), listsBuf...), legacyDir...)
			insertAt := int(origOff + shift + origLen)
			newBlock = slices.Insert(newBlock, insertAt, inlineIdx...)
			patches = append(patches, idxPatch{j: j, off: origOff + shift, length: origLen + uint32(len(inlineIdx))})
			shift += uint32(len(inlineIdx))

			prefixLen := statSize(oldStats, oldOff, ref.Kind, ref.enc, ref.flags&^(flagIndexed|flagStringBounds), ref.extFlags&^validExtFlags, true, true)
			newStats = append(newStats, oldStats[oldOff:int(oldOff)+prefixLen]...)
			newStats = binary.AppendUvarint(newStats, uint64(len(inlineIdx)))
			if keepCompatIndexDirLen {
				newStats = binary.AppendUvarint(newStats, uint64(len(legacyDir)))
			}
			if ref.flags&flagStringBounds != 0 {
				newStats = binary.LittleEndian.AppendUint64(newStats, ref.minStrPrefix)
				newStats = binary.LittleEndian.AppendUint64(newStats, ref.maxStrPrefix)
				newStats = append(newStats, ref.strMeta)
			}
		}
		for _, pt := range patches {
			ent := ents[pt.j*dirEntrySize:]
			binary.LittleEndian.PutUint32(ent[12:], pt.off)
			binary.LittleEndian.PutUint32(ent[16:], pt.length)
		}
		var blkDir []byte
		blkDir = binary.AppendUvarint(blkDir, n)
		blkDir = append(blkDir, ents...)
		blkDir = append(blkDir, newStats...)
		ne := newIndex[bi*indexEntrySize:]
		binary.LittleEndian.PutUint64(ne[20:], uint64(len(out)))
		binary.LittleEndian.PutUint32(ne[28:], uint32(len(newBlock)))
		binary.LittleEndian.PutUint32(ne[40:], uint32(len(newDirs)))
		binary.LittleEndian.PutUint32(ne[44:], uint32(len(blkDir)))
		binary.LittleEndian.PutUint32(ne[48:], crc32.Checksum(blkDir, castagnoli))
		out = append(out, newBlock...)
		newDirs = append(newDirs, blkDir...)
	}

	// Copy single filter group bytes verbatim behind the blocks.
	g := &p.groups[0]
	if g.size >= filterAligned {
		pad := (-uint64(len(out))) & (filterPage - 1)
		out = append(out, make([]byte, pad)...)
	}
	newGroupOff := uint64(len(out))
	out = append(out, raw[g.off:g.off+g.size]...)

	newDirsOff := uint64(len(out))
	out = append(out, newDirs...)

	// Rebuild SEC_FILTERS with legacy 20-byte groupEntry and other TLV sections.
	oldFooter := raw[p.footerOff : p.footerOff+p.footerLen]
	descs, err := parseSectionTable(oldFooter, nil)
	if err != nil {
		t.Fatal(err)
	}
	var fb tlvFooterBuilder
	for _, d := range descs {
		switch d.id {
		case secBlockIndex:
			fb.addRaw(secBlockIndex, secRequired, newIndex)
		case secFilters:
			var filtBuf []byte
			filtBuf = binary.AppendUvarint(filtBuf, uint64(len(p.filters)/filterEntrySize))
			filtBuf = binary.AppendUvarint(filtBuf, 1)
			filtBuf = append(filtBuf, p.filters...)
			filtBuf = binary.LittleEndian.AppendUint64(filtBuf, newGroupOff)
			filtBuf = binary.LittleEndian.AppendUint64(filtBuf, g.size)
			filtBuf = binary.LittleEndian.AppendUint32(filtBuf, uint32(g.stripes))
			fb.addRaw(secFilters, 0, filtBuf)
		case secTotals:
			var totals []byte
			totals = binary.AppendUvarint(totals, p.Rows)
			totals = binary.AppendUvarint(totals, p.RawBytes)
			totals = binary.AppendUvarint(totals, zigzag(p.MinTime))
			totals = binary.AppendUvarint(totals, zigzag(p.MaxTime))
			totals = binary.AppendUvarint(totals, newDirsOff)
			totals = binary.AppendUvarint(totals, uint64(len(newDirs)))
			fb.addRaw(secTotals, secRequired, totals)
		case secTimeSlices, secBM25Stats, secPartWordCounts:
			// Legacy parts precede SEC_TIME_SLICES, BM25 suffixes, and SEC_PART_WORD_COUNTS.
			continue
		default:
			payload := oldFooter[d.off : d.off+d.storedLen]
			fb.sections = append(fb.sections, footerSection{
				id: d.id, flags: d.flags, rawLen: d.rawLen, payload: payload,
			})
			if d.flags&secZstd != 0 {
				fb.anyZstd = true
			}
		}
	}
	newFooter := fb.finish(nil)
	footerOff := uint64(len(out))
	out = append(out, newFooter...)
	eof := footerOff + uint64(len(newFooter)) + trailerSize
	compat := p.compatFlags &^ CompatTimeSlices
	if !keepCompatIndexDirLen {
		compat &^= CompatIndexDirLen
	}
	var tr [trailerSize]byte
	encodeTrailerV1(tr[:], trailerV1{
		footerOff:       footerOff,
		footerLen:       uint64(len(newFooter)),
		hotTailOff:      computeHotTailOff(newDirsOff, footerOff, eof),
		compatFlags:     compat,
		incompatFlags:   p.incompatFlags &^ IncompatGroupWordIndex,
		footerCRC:       crc32.Checksum(newFooter, castagnoli),
		tokenUnicodeVer: p.tokenUnicodeVer,
		dirsCRC:         crc32.Checksum(newDirs, castagnoli),
	})
	out = append(out, tr[:]...)

	return out
}

// TestGroupWordListsSectionTierOrderingAndCopyBlock verifies that multi-section
// (S >= 4) posting lists across multiple blocks of a filter group are laid out
// contiguously by (pathID, kind, sectionTier, blockIdx) in GroupWordLists, and
// that copyBlock merges two multi-section parts into one group without
// re-compressing while preserving every word, list, and Usage invariant.
func TestGroupWordListsSectionTierOrderingAndCopyBlock(t *testing.T) {
	t.Parallel()
	buildSrc := func(partKey string, baseTS int64) *Part {
		r := rand.New(rand.NewSource(baseTS))
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{
			Ordered: true,
			SortKey: []string{"part"},
		})
		for bi := range 3 {
			b := shred.NewBatch(shred.Options{})
			for i := range 16384 {
				var sb strings.Builder
				sb.WriteString("error ")
				if i%3 == 0 {
					sb.WriteString("timeout ")
				}
				fmt.Fprintf(&sb, "tok%03d tok%03d tok%03d svc%d ", i%300, (i*7+bi)%300, (i*13+r.Intn(50))%300, i%25)
				for k := range 4 {
					fmt.Fprintf(&sb, "u%06x ", (i*31+k*997+bi*17)&0xfffff)
				}
				doc := fmt.Sprintf(`{"part":%q,"body":%q}`, partKey, sb.String())
				if err := b.AddJSON([]byte(doc), baseTS+int64(bi*20000+i)); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.WriteBatch(b); err != nil {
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

	s0 := buildSrc("a", 1_000_000)
	s1 := buildSrc("b", 2_000_000)

	var out bytes.Buffer
	w := NewWriter(&out, Options{
		Ordered:           true,
		SortKey:           []string{"part"},
		FilterGroupBlocks: CompactFilterGroupBlocks,
		FilterGroupBytes:  CompactFilterGroupBytes,
	})
	if err := Merge(w, []*Part{s0, s1}, 16384); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if w.copied != 6 {
		t.Fatalf("copied=%d, want 6", w.copied)
	}
	mp, err := Open(out.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if len(mp.groups) != 1 {
		t.Fatalf("merged groups=%d, want 1", len(mp.groups))
	}
	bodyID, _ := mp.PathID("body")
	g := &mp.groups[0]
	_, col := g.findWordCol(bodyID, vec.KindString)
	if col == nil {
		t.Fatal("missing body groupWordCol")
	}

	// Collect per-block WordIndex section descriptors and verify strictly
	// ascending, gap-free (sectionTier, blockIdx) placement in GroupWordLists.
	xs := make([]WordIndex, mp.NumBlocks())
	maxTier := 0
	for bi := range mp.NumBlocks() {
		var blk Block
		if err := mp.OpenBlock(bi, &blk); err != nil {
			t.Fatal(err)
		}
		ref, _ := blk.Column(bodyID, vec.KindString)
		if ok, err := blk.WordIndex(ref, &xs[bi]); err != nil || !ok {
			t.Fatalf("block %d WordIndex: ok=%v err=%v", bi, ok, err)
		}
		if xs[bi].Sections() < 4 {
			t.Fatalf("block %d expected >= 4 mini-sections, got %d", bi, xs[bi].Sections())
		}
		maxTier = max(maxTier, xs[bi].Sections())
	}
	cursor := col.listsOff
	for tier := range maxTier {
		for bi := range mp.NumBlocks() {
			if tier >= xs[bi].Sections() {
				continue
			}
			d := xs[bi].secDescs[tier]
			if uint64(d.off) != cursor {
				t.Fatalf("tier %d block %d: off=%d, want contiguous %d", tier, bi, d.off, cursor)
			}
			cursor += uint64(d.storedLen)
		}
	}
	for bi := range mp.NumBlocks() {
		if !xs[bi].hasCodesSec {
			continue
		}
		d := xs[bi].secDescs[xs[bi].Sections()]
		if uint64(d.off) != cursor {
			t.Fatalf("codes tier block %d: off=%d, want contiguous %d", bi, d.off, cursor)
		}
		cursor += uint64(d.storedLen)
	}
	if cursor != col.listsOff+col.listsLen {
		t.Fatalf("tier cursor ended at %d, want %d", cursor, col.listsOff+col.listsLen)
	}

	checkIndexes(t, mp)
	var u Usage
	if err := mp.AddUsage(&u, anyPath); err != nil {
		t.Fatal(err)
	}
	if u.Regions["blocks.unaccounted"] != 0 || u.Regions["directories.unaccounted"] != 0 || u.Regions["footer.unparsed"] != 0 {
		t.Fatalf("unaccounted bytes in merged multi-section part: %+v", u.Regions)
	}
}

func TestWordIndexListSingleAndDigitTieBreak(t *testing.T) {
	t.Parallel()

	// Build a flat paged block where "error" and "panic" appear in 1 row each,
	// tied with thousands of 1-row digit/hex tokens that exceed the WordIndex
	// budget. Non-digit words must be admitted ahead of digit-bearing ties and
	// stored inline via listSingle (0 bytes in lists).
	const rows = 4096
	batch := shred.NewBatch(shred.Options{})
	for r := range rows {
		var body string
		switch r {
		case 137:
			body = fmt.Sprintf("service request error tok%06x val%06d", r*17+3, r)
		case 2049:
			body = fmt.Sprintf("service request panic tok%06x val%06d", r*17+3, r)
		default:
			body = fmt.Sprintf("service request ok tok%06x val%06d hex%08x", r*17+3, r, r*2654435761)
		}
		if err := batch.AddJSON([]byte(fmt.Sprintf(`{"body":%q}`, body)), int64(r)*1000); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{})
	if err := w.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	checkIndexes(t, p)

	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	bodyID, ok := p.PathID("body")
	if !ok {
		t.Fatal("missing body path")
	}
	ref, ok := b.Column(bodyID, vec.KindString)
	if !ok {
		t.Fatal("missing body column")
	}
	var x WordIndex
	if ok, err := b.WordIndex(ref, &x); err != nil || !ok {
		t.Fatalf("WordIndex: ok=%v err=%v", ok, err)
	}
	if x.Complete() {
		t.Fatal("expected digit-bearing 1-row tokens to be omitted under budget")
	}

	wantSingle := map[string]uint32{"error": 137, "panic": 2049}
	var singleIDs []int
	for word, wantRow := range wantSingle {
		idx, found := x.Find([]byte(word))
		if !found {
			t.Fatalf("expected non-digit 1-row word %q to be listed ahead of digit ties", word)
		}
		if x.Rows(idx) != 1 {
			t.Fatalf("%q: Rows=%d, want 1", word, x.Rows(idx))
		}
		meta := binary.LittleEndian.Uint16(x.meta[idx*wordEntry+2:])
		if meta>>14 != listSingle {
			t.Fatalf("%q: form=%d, want listSingle (%d)", word, meta>>14, listSingle)
		}
		if x.ListBytes(idx, idx+1) != 0 {
			t.Fatalf("%q: ListBytes=%d, want 0", word, x.ListBytes(idx, idx+1))
		}
		got, err := x.AppendList(idx, nil)
		if err != nil || !slices.Equal(got, []uint32{wantRow}) {
			t.Fatalf("%q: AppendList=(%v, %v), want [%d]", word, got, err, wantRow)
		}
		singleIDs = append(singleIDs, idx)
	}
	// Reading listSingle words with groups==0 must not decompress lists at all.
	if x.groups == 0 && (x.read || x.secLoaded != 0) {
		t.Fatalf("AppendList on listSingle unexpectedly loaded lists (read=%v secLoaded=%x)", x.read, x.secLoaded)
	}
	bits := make(vec.Bitmap, vec.BitmapWords(x.Universe()))
	if err := x.OrWords(singleIDs, bits); err != nil {
		t.Fatalf("OrWords(listSingle): %v", err)
	}
	if x.groups == 0 && (x.read || x.secLoaded != 0) {
		t.Fatalf("OrWords on listSingle unexpectedly loaded lists (read=%v secLoaded=%x)", x.read, x.secLoaded)
	}
	if !bits.Get(137) || !bits.Get(2049) || bits.Count() != 2 {
		t.Fatalf("OrWords(listSingle) unexpected bitmap count=%d", bits.Count())
	}

	// Standalone EncodeWordIndexSplit: all-singleton postings (0 raw list bytes),
	// 1-template dict with rows > 1, and > maxListBytes fallback to listRuns.
	in := WordIndexSplitInput{
		Universe: 20000,
		Complete: true,
		Postings: []WordPosting{
			{Word: []byte("alpha"), IDs: []uint32{42}, Rows: 500},
			{Word: []byte("beta"), IDs: []uint32{16383}, Rows: 1},
			{Word: []byte("gamma"), IDs: []uint32{16384}, Rows: 1},
		},
	}
	lists, dir, err := EncodeWordIndexSplit(nil, nil, in, nil)
	if err != nil {
		t.Fatalf("EncodeWordIndexSplit: %v", err)
	}
	var sx WordIndex
	if err := DecodeWordDir(dir, in.Universe, true, &sx); err != nil {
		t.Fatalf("DecodeWordDir: %v", err)
	}
	// alpha and beta are inline listSingle and work even before DecodeWordLists.
	if got, err := sx.AppendList(0, nil); err != nil || !slices.Equal(got, []uint32{42}) || sx.Rows(0) != 500 {
		t.Fatalf("alpha before DecodeWordLists: ids=%v rows=%d err=%v", got, sx.Rows(0), err)
	}
	if got, err := sx.AppendList(1, nil); err != nil || !slices.Equal(got, []uint32{16383}) || sx.Rows(1) != 1 {
		t.Fatalf("beta before DecodeWordLists: ids=%v rows=%d err=%v", got, sx.Rows(1), err)
	}
	if got, err := sx.AppendRange(0, 2, nil); err != nil || !slices.Equal(got, []uint32{42, 16383}) {
		t.Fatalf("AppendRange(0,2) before DecodeWordLists: ids=%v err=%v", got, err)
	}
	// gamma (ID 16384 > maxListBytes) uses listRuns and needs DecodeWordLists.
	if _, err := sx.AppendList(2, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("gamma before DecodeWordLists: err=%v, want ErrCorrupt", err)
	}
	if err := DecodeWordLists(&sx, lists); err != nil {
		t.Fatalf("DecodeWordLists: %v", err)
	}
	if got, err := sx.AppendList(2, nil); err != nil || !slices.Equal(got, []uint32{16384}) {
		t.Fatalf("gamma after DecodeWordLists: ids=%v err=%v", got, err)
	}

	// All-listSingle postings produce a valid 1-byte empty lists blob.
	allSingle := WordIndexSplitInput{
		Universe: 100,
		Complete: true,
		Postings: []WordPosting{
			{Word: []byte("one"), IDs: []uint32{7}, Rows: 10},
			{Word: []byte("two"), IDs: []uint32{99}, Rows: 20},
		},
	}
	sLists, sDir, err := EncodeWordIndexSplit(nil, nil, allSingle, nil)
	if err != nil {
		t.Fatalf("EncodeWordIndexSplit(allSingle): %v", err)
	}
	var ax WordIndex
	if err := DecodeWordDir(sDir, allSingle.Universe, true, &ax); err != nil {
		t.Fatalf("DecodeWordDir(allSingle): %v", err)
	}
	if err := DecodeWordLists(&ax, sLists); err != nil {
		t.Fatalf("DecodeWordLists(allSingle): %v", err)
	}
	if got, err := ax.AppendRange(0, 2, nil); err != nil || !slices.Equal(got, []uint32{7, 99}) {
		t.Fatalf("allSingle AppendRange: ids=%v err=%v", got, err)
	}

	// Forged out-of-range listSingle ID (>= universe) must fail with ErrCorrupt.
	badDir := slices.Clone(sDir)
	wordBytes := int(binary.LittleEndian.Uint32(badDir[len(badDir)-indexTrailer+8:]))
	binary.LittleEndian.PutUint16(badDir[wordBytes+2:], listSingle<<14|uint16(allSingle.Universe))
	binary.LittleEndian.PutUint32(badDir[len(badDir)-4:], crc32.Checksum(badDir[:len(badDir)-4], castagnoli))
	var bx WordIndex
	if err := DecodeWordDir(badDir, allSingle.Universe, true, &bx); err != nil {
		t.Fatalf("DecodeWordDir(badDir): %v", err)
	}
	if _, err := bx.AppendList(0, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("out-of-range listSingle AppendList: err=%v, want ErrCorrupt", err)
	}
	if _, err := bx.AppendRange(0, 2, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("out-of-range listSingle AppendRange: err=%v, want ErrCorrupt", err)
	}
	if err := bx.OrWords([]int{0}, make(vec.Bitmap, vec.BitmapWords(allSingle.Universe))); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("out-of-range listSingle OrWords: err=%v, want ErrCorrupt", err)
	}
}
