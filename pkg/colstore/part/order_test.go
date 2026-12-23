package part

import (
	"bytes"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

// alikeWords returns distinct words without a zero byte, of lengths
// around 8 and 16, many of them prefixes of others or alike in their first
// 8 or 16 bytes, with bytes at and above 0x80.
func alikeWords(r *rand.Rand) [][]byte {
	alphabets := [][]byte{[]byte("ab"), []byte("a\x7f\x80\xff"), []byte("09az\xc3\xa9"), {1, 2, 0x7f, 0x80, 0x81, 0xfe, 0xff}}
	alpha := alphabets[r.Intn(len(alphabets))]
	lengths := []int{1, 7, 8, 9, 15, 16, 17, 24, 25, 40}
	gen := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = alpha[r.Intn(len(alpha))]
		}

		return b
	}
	seen := map[string]bool{}
	var out [][]byte
	add := func(b []byte) {
		if len(b) == 0 || len(b) > maxWordBytes || seen[string(b)] {
			return
		}
		seen[string(b)] = true
		out = append(out, b)
	}
	root := gen(40)
	for range 1 + r.Intn(60) {
		switch r.Intn(4) {
		case 0:
			add(gen(lengths[r.Intn(len(lengths))]))
		case 1:
			// A prefix of the root.
			add(slices.Clone(root[:lengths[r.Intn(len(lengths))]]))
		case 2:
			// The root changed at one byte, around 8 and 16.
			b := slices.Clone(root[:lengths[r.Intn(len(lengths))]])
			at := []int{0, 6, 7, 8, 9, 14, 15, 16, 17, 23}[r.Intn(10)]
			if at < len(b) {
				b[at] = alpha[r.Intn(len(alpha))]
			}
			add(b)
		default:
			// A prefix of the root and more.
			add(append(slices.Clone(root[:lengths[r.Intn(len(lengths))]]), gen(1+r.Intn(10))...))
		}
	}

	return out
}

// The writer's sort of the words of a try, by two integer keys and then
// their bytes, orders words as bytes.Compare does, and its common prefix,
// eight bytes at a time, is the bytes that two words start with alike.
func TestSortedWordsFollowByteOrder(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(43))
	naive := func(a, b []byte) int {
		n := 0
		for n < len(a) && n < len(b) && a[n] == b[n] {
			n++
		}

		return n
	}
	trials := 20000
	if raceDetector {
		trials = 2000
	}
	for trial := range trials {
		words := alikeWords(r)
		w := NewWriter(new(bytes.Buffer), Options{})
		w.resetIndexes()
		ix := &w.ix
		// Words of an earlier column come first, as in a block.
		ix.words = append(ix.words, "earlier column"...)
		ix.reps = append(ix.reps, wordRep{head: 1, next: 2, at: 0, n: 3})
		c := &indexColumn{keysFrom: len(ix.reps)}
		for _, word := range words {
			at := len(ix.words)
			ix.words = append(ix.words, word...)
			ix.reps = append(ix.reps, wordRep{head: headOf(word), at: uint32(at), n: uint8(len(word))})
		}
		order := make([]int32, len(words))
		for i := range order {
			order[i] = int32(i)
		}
		r.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
		// As columnIndex reads the eight after the head of priced words.
		for _, i := range order {
			if rep := &ix.reps[c.keysFrom+int(i)]; rep.n > 8 {
				rep.next = headOf(ix.words[rep.at+8 : rep.at+uint32(rep.n)])
			}
		}
		got := w.sortWords(c, order)
		want := slices.Clone(order)
		slices.SortFunc(want, func(a, b int32) int { return bytes.Compare(words[a], words[b]) })
		if !slices.Equal(got, want) {
			for k := range got {
				if got[k] != want[k] {
					t.Fatalf("trial %d at %d: %q before %q, want %q", trial, k, words[got[k]], words[got[min(k+1, len(got)-1)]], words[want[k]])
				}
			}
		}
		for k := 1; k < len(got); k++ {
			a, b := words[got[k-1]], words[got[k]]
			if p, q := commonPrefix(a, b), naive(a, b); p != q {
				t.Fatalf("common prefix of %q and %q: %d, want %d", a, b, p, q)
			}
		}
		a, b := words[r.Intn(len(words))], words[r.Intn(len(words))]
		if p, q := commonPrefix(a, b), naive(a, b); p != q {
			t.Fatalf("common prefix of %q and %q: %d, want %d", a, b, p, q)
		}
	}
}

// Words of such sets, as tokens of a block whose lists take every word,
// are each found by the directory's lookup at their place, and their
// prefixes and extensions that the block does not hold are not found.
func TestDirectoryFindsWordsOfLongCommonPrefixes(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(47))
	letters := []string{"a", "b", "z", "0", "9", "é", "ÿ", "ā", "ω", "日"}
	root := make([]string, 30)
	for i := range root {
		root[i] = letters[r.Intn(len(letters))]
	}
	var vocab []string
	seen := map[string]bool{}
	for len(vocab) < 120 {
		n := []int{1, 3, 4, 5, 8, 9, 12, 16, 17, 20, 30}[r.Intn(11)]
		w := strings.Join(root[:min(n, len(root))], "")
		switch r.Intn(3) {
		case 0:
			w += letters[r.Intn(len(letters))]
		case 1:
			b := []rune(w)
			b[r.Intn(len(b))] = []rune(letters[r.Intn(len(letters))])[0]
			w = string(b)
		}
		if !seen[w] {
			seen[w] = true
			vocab = append(vocab, w)
		}
	}
	docs := make([]string, 8192)
	for i := range docs {
		var b strings.Builder
		for range 10 + r.Intn(10) {
			b.WriteString(vocab[r.Intn(len(vocab))])
			b.WriteByte(' ')
		}
		// Identifiers of one row each, which make the budget large.
		for range 16 {
			fmt.Fprintf(&b, "%x ", r.Uint64())
		}
		docs[i] = fmt.Sprintf(`{"text":%q}`, b.String())
	}
	p := buildTuned(t, docs, 4096, Options{}, smallPages)
	if found := checkIndexes(t, p); found["text"] == 0 {
		t.Fatalf("no index: %v", found)
	}
	var b Block
	listed := 0
	for i := range p.NumBlocks() {
		if err := p.OpenBlock(i, &b); err != nil {
			t.Fatal(err)
		}
		x := textWords(t, p, &b)
		for _, w := range vocab {
			if _, ok := x.Find([]byte(w)); ok {
				listed++
			} else {
				t.Errorf("block %d: %q has no list", i, w)
			}
			for _, absent := range []string{w[:len(w)-1], w + "q", w + "é"} {
				if !seen[absent] && absent != "" {
					if _, ok := x.Find([]byte(absent)); ok {
						t.Errorf("block %d lists %q", i, absent)
					}
				}
			}
		}
	}
	t.Logf("%d words of %d listed over %d blocks", listed, len(vocab), p.NumBlocks())
}

// TestSortWordsIncrementalPrefixes checks that incremental prefix sorting
// across growing, shrinking, and repeated searchLists tries produces the exact
// same byte order as sorting each prefix from scratch.
func TestSortWordsIncrementalPrefixes(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(91))
	for trial := range 200 {
		words := alikeWords(r)
		if len(words) < 4 {
			continue
		}
		w := NewWriter(new(bytes.Buffer), Options{})
		w.resetIndexes()
		ix := &w.ix
		ix.words = append(ix.words, "earlier"...)
		ix.reps = append(ix.reps, wordRep{head: 1, next: 2, at: 0, n: 3})
		c := &indexColumn{keysFrom: len(ix.reps)}
		for _, word := range words {
			at := len(ix.words)
			ix.words = append(ix.words, word...)
			ix.reps = append(ix.reps, wordRep{head: headOf(word), at: uint32(at), n: uint8(len(word))})
		}
		ix.tokens = make([]indexToken, len(words))
		order := make([]int32, len(words))
		for i := range order {
			order[i] = int32(i)
		}
		r.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
		for _, i := range order {
			if rep := &ix.reps[c.keysFrom+int(i)]; rep.n > 8 {
				rep.next = headOf(ix.words[rep.at+8 : rep.at+uint32(rep.n)])
			}
		}
		ix.order = order
		w.initOrderSort()
		n := len(order)
		keeps := []int{n / 3, n / 2, n / 4, n / 4, (3 * n) / 4, n / 2, n, (2 * n) / 3}
		for step, keep := range keeps {
			if keep == 0 {
				continue
			}
			got := slices.Clone(w.sortWords(c, ix.order[:keep]))
			want := slices.Clone(ix.order[:keep])
			slices.SortFunc(want, func(a, b int32) int { return bytes.Compare(words[a], words[b]) })
			if !slices.Equal(got, want) {
				t.Fatalf("trial %d step %d (keep=%d/%d): got %v, want %v", trial, step, keep, n, got, want)
			}
		}
		ix.sortedReady = false
	}
}
