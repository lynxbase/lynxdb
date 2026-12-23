package part

import (
	"bytes"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Two words of one token hash, made by cancelling the second eight bytes of
// the hash of one against the other, plus a five-word colliding set.
const collideA, collideB = "collidea00a04aa0", "9j2fjxoz16zw9ruj"

var collideFive = []string{
	"collidea00a04aa0", "9j2fjxoz16zw9ruj", "2jix1cyp0y44fgze", "gdc0bl6d1jla7zl5", "nurqf18t9ivr8jeg",
}

// directoryWords are words that a directory of words tells apart by their
// bytes: prefixes of each other, eight and nine bytes, numbers alike in
// their first eight bytes, sixteen and seventeen bytes alike in sixteen,
// folded bytes longer or shorter than the word, the longest word listed and
// one byte more, and more than a bucket holds.
var directoryWords = func() []string {
	words := []string{"err", "error", "errors", "ERROR", "abcdefgh", "abcdefghi", "abcdefgx", "ẞig", "Ⱥpex",
		"İstanbul", "istanbul", "ΣΑΣ", "σας", strings.Repeat("w", maxWordBytes), strings.Repeat("v", maxWordBytes+1),
		"1700000000003", "1700000000005", "17000000000031", "abcdefghijklmnop", "abcdefghijklmnopq", "abcdefghijklmnopz"}
	for i := range 60 {
		words = append(words, fmt.Sprintf("w%03d", i))
	}

	return words
}()

// wordDocs returns n documents whose text holds the directory's words, the
// first 15 most often, identifiers that make a budget for their lists, and
// what extra adds to row i.
func wordDocs(n int, extra func(i int) string) []string {
	r := rand.New(rand.NewSource(9))
	docs := make([]string, n)
	for i := range docs {
		var b strings.Builder
		for range 6 + r.Intn(10) {
			k := r.Intn(15)
			if r.Intn(2) == 0 {
				k = r.Intn(len(directoryWords))
			}
			b.WriteString(directoryWords[k])
			b.WriteByte(' ')
		}
		for range 12 {
			fmt.Fprintf(&b, "%x ", r.Uint64())
		}
		if extra != nil {
			b.WriteString(extra(i))
		}
		docs[i] = fmt.Sprintf(`{"text":%q}`, b.String())
	}

	return docs
}

// The directory finds each listed word by its folded bytes and no other
// bytes: not a prefix of a word, a word with a byte more, a word of
// another case or a word too long for a list.
func TestDirectoryFindsWordsByTheirBytes(t *testing.T) {
	t.Parallel()
	p := buildTuned(t, wordDocs(8192, nil), 4096, Options{}, smallPages)
	if found := checkIndexes(t, p); found["text"] == 0 {
		t.Fatalf("text has no index: %v", found)
	}
	var b Block
	listed := map[string]bool{}
	for i := range p.NumBlocks() {
		if err := p.OpenBlock(i, &b); err != nil {
			t.Fatal(err)
		}
		x := textWords(t, p, &b)
		for _, w := range directoryWords {
			word := tokenfilter.AppendFolded(nil, []byte(w))
			at, ok := x.Find(word)
			if ok && !bytes.Equal(x.AppendWord(at, nil), word) {
				t.Fatalf("%q found as %q", word, x.AppendWord(at, nil))
			}
			listed[string(word)] = listed[string(word)] || ok
		}
		for _, absent := range []string{"", "a", "erro", "errorz", "abcdefg", "abcdefghij", "ERROR", "zzzzzzzz", "w0", "w0600",
			"1700000000004", "170000000000", "abcdefghijklmnopa", "abcdefghijklmno",
			strings.Repeat("v", maxWordBytes+1)} {
			if _, ok := x.Find([]byte(absent)); ok {
				t.Errorf("block %d lists %q", i, absent)
			}
		}
	}
	for _, w := range []string{"error", "abcdefgh", "abcdefghi", "ßig", "ⱥpex", "İstanbul", "istanbul", "σασ", "σας",
		strings.Repeat("w", maxWordBytes), "1700000000003", "17000000000031", "abcdefghijklmnop", "abcdefghijklmnopq"} {
		if !listed[w] {
			t.Errorf("%q is listed in no block", w)
		}
	}
}

// Words of a column that share a token hash in a block each get a list of
// their own, holding only their own rows.
func TestWordsOfOneHashGetListsOfTheirOwn(t *testing.T) {
	t.Parallel()
	wantHash := tokenfilter.AppendHashes(nil, []byte(collideFive[0]))[0]
	for _, w := range collideFive[1:] {
		if got := tokenfilter.AppendHashes(nil, []byte(w))[0]; got != wantHash {
			t.Fatalf("%q and %q hash apart", collideFive[0], w)
		}
	}
	for _, c := range []struct {
		name   string
		extra  func(i int) string
		listed map[string]bool
	}{
		{"both", func(i int) string {
			switch {
			case i%3 == 0:
				return collideA
			case i%5 == 0:
				return collideB
			}

			return ""
		}, map[string]bool{collideA: true, collideB: true}},
		{"one", func(i int) string {
			if i%3 == 0 {
				return collideB
			}

			return ""
		}, map[string]bool{collideA: false, collideB: true}},
		{"five", func(i int) string {
			return collideFive[i%len(collideFive)]
		}, map[string]bool{
			collideFive[0]: true, collideFive[1]: true, collideFive[2]: true,
			collideFive[3]: true, collideFive[4]: true,
		}},
	} {
		p := buildTuned(t, wordDocs(8192, c.extra), 4096, Options{}, smallPages)
		checkIndexes(t, p)
		var b Block
		for i := range p.NumBlocks() {
			if err := p.OpenBlock(i, &b); err != nil {
				t.Fatal(err)
			}
			x := textWords(t, p, &b)
			for word, want := range c.listed {
				_, ok := x.Find([]byte(word))
				if ok != want {
					t.Errorf("%s block %d: %s listed %v, want %v", c.name, i, word, ok, want)
				}
			}
		}
	}
}

// textWords returns the index of the words of the column text of the open
// block b of p.
func textWords(t *testing.T, p *Part, b *Block) *WordIndex {
	t.Helper()
	id := slices.Index(p.Paths(), "text")
	ref, ok := b.Column(uint32(id), vec.KindString)
	if id < 0 || !ok {
		t.Fatal("no column text")
	}
	x, err := b.Words(ref)
	if err != nil || x == nil {
		t.Fatalf("text has no index: %v", err)
	}

	return x
}

// The writer keeps distinct folded words that share one hash at separate
// places, keeps one word in two cases at the same place, and marks only words
// longer than maxWordBytes unlisted without disturbing short words of the same
// hash.
func TestWriterTellsTheWordsOfOneHashApart(t *testing.T) {
	t.Parallel()
	longA := "x" + strings.Repeat("y", maxWordBytes)
	longB := "p" + strings.Repeat("q", maxWordBytes)
	for _, c := range []struct {
		text     string
		places   []uint32
		unlisted []bool
	}{
		{"abc abc", []uint32{0, 0}, []bool{false}},
		{"abc ABC", []uint32{0, 0}, []bool{false}},
		{"abc abd", []uint32{0, 1}, []bool{false, false}},
		{"abc abd ABC ABD", []uint32{0, 1, 0, 1}, []bool{false, false}},
		{"abc abcd", []uint32{0, 1}, []bool{false, false}},
		{"abcdefgh ABCDEFGH", []uint32{0, 0}, []bool{false}},
		{"abcdefgh abcdefgx", []uint32{0, 1}, []bool{false, false}},
		{"abcdefghij ABCDEFGHIJ", []uint32{0, 0}, []bool{false}},
		{"abcdefghij abcdefghik", []uint32{0, 1}, []bool{false, false}},
		{"abcdefghi abcdefgh", []uint32{0, 1}, []bool{false, false}},
		{"İx İx", []uint32{0, 0}, []bool{false}},
		{"İx ix", []uint32{0, 1}, []bool{false, false}},
		{"Kx KX", []uint32{0, 0}, []bool{false}},
		{"ẞig ßIG", []uint32{0, 0}, []bool{false}},
		{"σας ΣΑΣ", []uint32{0, 1}, []bool{false, false}},
		{"ΣΑΣ σασ", []uint32{0, 0}, []bool{false}},
		{longA + " z " + longA + " Z", []uint32{0, 1, 0, 1}, []bool{true, false}},
		{"z " + longA + " Z " + longB, []uint32{0, 1, 0, 1}, []bool{false, true}},
		{"abcdefghij abcdefghij", []uint32{0, 0}, []bool{false}},
		{"abcdefghij abcdefghij ABCDEFGHIJ", []uint32{0, 0, 0}, []bool{false}},
		{"abcdefghij abcdefghij abcdefghik", []uint32{0, 0, 1}, []bool{false, false}},
		{"abcdefghi ABCDEFGHI", []uint32{0, 0}, []bool{false}},
		{"σύστημαΑΒΓ σύστημαΑΒΓ ΣΎΣΤΗΜΑαβγ", []uint32{0, 0, 0}, []bool{false}},
		{"σύστημαΑΒΓ σύστημαΑΒΔ", []uint32{0, 1}, []bool{false, false}},
	} {
		w := NewWriter(new(bytes.Buffer), Options{})
		w.ix.collecting = true
		w.collectWords()
		text := []byte(c.text)
		// Every token of the text takes one hash, as tokens that collide do.
		_, spans := tokenfilter.AppendHashesSpans(nil, nil, text)
		hashes := make([]uint64, len(spans)/2)
		for i := range hashes {
			hashes[i] = 42
		}
		set := &w.ix.wordSet
		places := w.addWords(set, hashes, spans, text, nil)
		reps := set.appendReps(nil)
		if !slices.Equal(places, c.places) {
			t.Errorf("%q: places %v, want %v", c.text, places, c.places)
		}
		if len(reps) != len(c.unlisted) {
			t.Errorf("%q: %d reps (%+v), want %d", c.text, len(reps), reps, len(c.unlisted))

			continue
		}
		for i, want := range c.unlisted {
			if reps[i].unlisted != want {
				t.Errorf("%q: rep[%d].unlisted = %v, want %v", c.text, i, reps[i].unlisted, want)
			}
		}
	}
}

// Many distinct words forced onto a single hash all receive distinct places
// and remain listed, and an unbounded spans mismatch still marks all of them
// unlisted.
func TestWordSetHandlesManyCollidingWordsAndUnbounded(t *testing.T) {
	t.Parallel()
	w := NewWriter(new(bytes.Buffer), Options{})
	w.ix.collecting = true
	w.collectWords()
	const n = 512
	var b strings.Builder
	for i := range n {
		fmt.Fprintf(&b, "tok%04d ", i)
	}
	text := []byte(b.String())
	_, spans := tokenfilter.AppendHashesSpans(nil, nil, text)
	hashes := make([]uint64, len(spans)/2)
	for i := range hashes {
		hashes[i] = 42
	}
	set := &w.ix.wordSet
	p1 := w.addWords(set, hashes, spans, text, nil)
	p2 := w.addWords(set, hashes, spans, text, nil)
	if !slices.Equal(p1, p2) {
		t.Fatalf("second pass places differ from first")
	}
	reps := set.appendReps(nil)
	if len(reps) != n {
		t.Fatalf("got %d reps, want %d", len(reps), n)
	}
	for i, r := range reps {
		if r.unlisted {
			t.Fatalf("rep[%d] unexpectedly unlisted", i)
		}
		want := fmt.Sprintf("tok%04d", i)
		if got := string(w.ix.words[r.at : r.at+uint32(r.n)]); got != want {
			t.Fatalf("rep[%d] = %q, want %q", i, got, want)
		}
	}
	// An unbounded call (mismatched spans) marks both primary and extra slots unlisted.
	w.addWords(set, []uint64{42}, nil, text[:7], nil)
	reps = set.appendReps(nil)
	for i, r := range reps {
		if !r.unlisted {
			t.Fatalf("after unbounded call, rep[%d] still listed", i)
		}
	}
}

// A word set that was never used, or was reset, has every slot clear, which
// lets reset leave the slots of a set without keys as they are: over sets
// that grow, take tokens of one hash and are reset with and without keys.
func TestResetWordSetsHaveClearSlots(t *testing.T) {
	t.Parallel()
	clearSlots := func(s *wordSet) bool {
		return s.extraCount == 0 &&
			!slices.ContainsFunc(s.slots, func(sl wordSlot) bool { return sl != wordSlot{} }) &&
			!slices.ContainsFunc(s.extra, func(sl wordSlot) bool { return sl != wordSlot{} })
	}
	w := NewWriter(new(bytes.Buffer), Options{})
	w.ix.collecting = true
	w.collectWords()
	set := &w.ix.wordSet
	if !clearSlots(set) {
		t.Fatal("a new set has a slot filled")
	}
	r := rand.New(rand.NewSource(9))
	for round := range 50 {
		var b strings.Builder
		for range r.Intn(3000) {
			fmt.Fprintf(&b, "w%d ", r.Intn(5000))
		}
		text := []byte(b.String())
		hashes, spans := tokenfilter.AppendHashesSpans(nil, nil, text)
		if round%5 == 0 {
			for i := range hashes {
				hashes[i] = 42
			}
		}
		w.addWords(set, hashes, spans, text, nil)
		if len(set.keys) == 0 != clearSlots(set) {
			t.Fatalf("round %d: %d keys, slots clear %v", round, len(set.keys), clearSlots(set))
		}
		w.collectWords()
		if len(set.keys) != 0 || !clearSlots(set) {
			t.Fatalf("round %d: after reset %d keys, slots clear %v", round, len(set.keys), clearSlots(set))
		}
		// A set reset without keys stays clear.
		w.collectWords()
		if !clearSlots(set) {
			t.Fatalf("round %d: a second reset leaves a slot filled", round)
		}
	}
}
