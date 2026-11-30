package tokenfilter

import (
	"math/rand"
	"os"
	"testing"
)

// A Words matcher finds a word exactly where Word(w).IgnoreCase() does.
func TestWordsAgreeWithWord(t *testing.T) {
	r := rand.New(rand.NewSource(5))
	pieces := []string{"error", "Error", "ERR", "err", "or", "a", "b1", "200", "2000", "x", "é", "K", "İ",
		"東", " ", "  ", "-", "_", ".", "=", "\xff", "\x00", "eRRor", "errors", "aé", "1"}
	words := []string{"error", "err", "or", "a", "b1", "200", "x", "errors", "1", "e"}
	ws := NewWords(words)
	pats := make([]Pattern, len(words))
	for j, w := range words {
		pats[j] = Word(w).IgnoreCase()
		if got, ok := pats[j].ASCIIWord(); !ok || got != w {
			t.Fatalf("ASCIIWord of %q: %q %v", w, got, ok)
		}
	}
	for range 200000 {
		var v []byte
		for k := r.Intn(12); k > 0; k-- {
			v = append(v, pieces[r.Intn(len(pieces))]...)
		}
		got := ws.Holds(v, 0)
		for j := range words {
			if want := pats[j].Match(v); want != (got>>j&1 == 1) {
				t.Fatalf("%q in %q: Words says %v, Word says %v", words[j], v, !want, want)
			}
		}
	}
	for _, p := range []Pattern{Word("Error"), Word("two words").IgnoreCase(), Prefix("err").IgnoreCase(), Word("café").IgnoreCase()} {
		if w, ok := p.ASCIIWord(); ok {
			t.Errorf("%q is no ASCII word", w)
		}
	}
}

func TestWordsListHolders(t *testing.T) {
	ws := NewWords([]string{"error", "timeout"})
	values := []string{"an error", "ok", "TIMEOUT!", "errors", "", "x error timeout"}
	var data []byte
	offsets := []uint32{0}
	for _, v := range values {
		data = append(data, v...)
		offsets = append(offsets, uint32(len(data)))
	}
	if got := ws.AppendHolders(nil, offsets, data); len(got) != 3 || got[0] != 0 || got[1] != 2 || got[2] != 5 {
		t.Fatalf("holders %v, want [0 2 5]", got)
	}
}

// benchValues returns log-like values: words of a vocabulary, ids and
// numbers, about 80 bytes each.
func benchValues(n int) ([]uint32, []byte) {
	r := rand.New(rand.NewSource(9))
	vocab := []string{"failed", "to", "send", "order", "confirmation", "email", "service", "expected", "200", "got",
		"500", "request", "connection", "refused", "payment", "charge", "card", "cache", "user", "id", "timeout"}
	var data []byte
	offsets := []uint32{0}
	for range n {
		for k := 0; k < 10; k++ {
			if k > 0 {
				data = append(data, ' ')
			}
			if r.Intn(5) == 0 {
				data = append(data, []byte("a1b2c3d4")...)
			} else {
				data = append(data, vocab[r.Intn(len(vocab))]...)
			}
		}
		offsets = append(offsets, uint32(len(data)))
	}

	return offsets, data
}

// BenchmarkWords compares one pass for k rare words with a pass per word.
func BenchmarkWords(b *testing.B) {
	offsets, data := benchValues(16384)
	all := []string{"deadline", "exception", "refusedx", "paymentx", "sendx", "emailx", "expectedx", "confirmationx"}
	if os.Getenv("WORDS_FREQUENT") != "" {
		all = []string{"failed", "send", "order", "email", "service", "expected", "request", "connection"}
	}
	for _, k := range []int{1, 2, 3, 4, 8} {
		words := all[:k]
		b.Run("one pass/"+string(rune('0'+k)), func(b *testing.B) {
			ws := NewWords(words)
			b.SetBytes(int64(len(data)))
			var dst []uint32
			for b.Loop() {
				dst = ws.AppendHolders(dst[:0], offsets, data)
			}
		})
		b.Run("per word/"+string(rune('0'+k)), func(b *testing.B) {
			pats := make([]Pattern, k)
			for j, w := range words {
				pats[j] = Word(w).IgnoreCase()
			}
			b.SetBytes(int64(len(data)))
			var dst []uint32
			for b.Loop() {
				for _, p := range pats {
					dst = p.AppendMatches(dst[:0], offsets, data)
				}
			}
		})
	}
}
