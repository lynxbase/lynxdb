package tokenfilter

import (
	"math/rand"
	"slices"
	"strings"
	"testing"
)

// foldedTexts are texts of every kind of token: ASCII in any case, the two
// runes that fold to ASCII in some tokens alone, scripts whose lowercase
// differs in length, combining marks, digits outside ASCII, and bytes that
// are not UTF-8.
var foldedTexts = []string{
	"GET /api/v1/orders 200 OK", "Kİ İstanbul KELVIN Kx", "STRASSE Straße ẞ", "ΣΑΣ σας ς", "ǅemal ǄEMAL džemal",
	"Ⱥb ⱥb ȺB", "İSTANBUL'da Ünal", "café café", "١٢٣ ٤٥ abc٦", "日本語 テキスト", "a\xffb c\xc3", "😀word 𝐀𝐁", "",
	"abcdefgh abcdefghi ABCDEFGHIJKLMNOPQRSTUVWXYZ", "foo_bar-baz.qux", "x1y2z3 007 42",
}

// The hasher bounds the tokens of a text as a walk of its runes does, and
// gives the hashes it gives without bounds; each token, folded, hashes as
// it hashes.
func TestFoldedSpansHashAsTheTokens(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	runes := []rune("aZk9İKßσΣǅ日é́ -_/.\x00")
	texts := slices.Clone(foldedTexts)
	for range 2000 {
		var b strings.Builder
		for range r.Intn(40) {
			b.WriteRune(runes[r.Intn(len(runes))])
		}
		if r.Intn(10) == 0 {
			b.WriteByte(0xff)
		}
		texts = append(texts, b.String())
	}
	for _, text := range texts {
		checkSpans(t, []byte(text))
	}
}

func checkSpans(t *testing.T, text []byte) {
	t.Helper()
	hashes, spans := AppendHashesSpans(nil, nil, text)
	if want := AppendHashes(nil, text); !slices.Equal(hashes, want) {
		t.Fatalf("%q: hashes differ from AppendHashes", text)
	}
	if want := referenceSpans(text); !slices.Equal(spans, want) {
		t.Fatalf("%q: spans %v, reference %v", text, spans, want)
	}
	for k, h := range hashes {
		token := text[spans[2*k]:spans[2*k+1]]
		folded := AppendFolded(nil, token)
		if got := hashToken(folded); got != h {
			t.Fatalf("%q: token %d, %q, folds to bytes of another hash", text, k, token)
		}
		// The writer takes a token that is its word's bytes for that word.
		if again := AppendFolded(nil, folded); !slices.Equal(again, folded) {
			t.Fatalf("%q: token %d folds to %q, which folds to %q", text, k, folded, again)
		}
	}
}

// referenceSpans bounds the tokens of text one rune at a time.
func referenceSpans(text []byte) []uint32 {
	var spans []uint32
	for _, token := range splitTokens(nil, text) {
		from := cap(text) - cap(token)
		spans = append(spans, uint32(from), uint32(from+len(token)))
	}

	return spans
}

func FuzzFoldedSpans(f *testing.F) {
	for _, s := range foldedTexts {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, text []byte) { checkSpans(t, text) })
}

// A whole word gives the folded bytes of its token, and a pattern the
// folded bytes of the tokens whose hashes it gives.
func TestPatternsGiveTheirFoldedWords(t *testing.T) {
	for _, w := range []string{"error", "ERROR", "İstanbul", "Kx", "Straße", "ΣΑΣ", "ǅemal", "abcdefgh", "abcdefghi", "١٢٣"} {
		p := Word(w).IgnoreCase()
		h, ok := p.Token()
		word, wok := p.AppendWord(nil)
		if !ok || !wok || hashToken(word) != h {
			t.Errorf("%q: token %v, word %q %v", w, ok, word, wok)
		}
	}
	for _, p := range []Pattern{Word("failed to place order").IgnoreCase(), Prefix("alpha err"), Substring("İSTANBUL ünal x")} {
		hashes, words := p.Tokens(nil), p.AppendTokenWords(nil)
		if len(hashes) != len(words) {
			t.Fatalf("%d hashes, %d words", len(hashes), len(words))
		}
		for i := range hashes {
			if hashToken(words[i]) != hashes[i] {
				t.Errorf("token %d, %q, hashes otherwise", i, words[i])
			}
		}
	}
	if _, ok := Prefix("erro").IgnoreCase().AppendWord(nil); ok {
		t.Error("a prefix gives a word")
	}
}

// FoldsTo tells a token from another as their folded bytes do.
func TestFoldsToComparesFoldedBytes(t *testing.T) {
	r := rand.New(rand.NewSource(2))
	runes := []rune("aZk9İKßσΣǅ日é")
	var tokens [][]byte
	for _, text := range foldedTexts {
		_, spans := AppendHashesSpans(nil, nil, []byte(text))
		for k := 0; k < len(spans); k += 2 {
			tokens = append(tokens, []byte(text)[spans[k]:spans[k+1]])
		}
	}
	for range 3000 {
		var b []byte
		for range 1 + r.Intn(20) {
			if r.Intn(3) == 0 {
				b = append(b, string(runes[r.Intn(len(runes))])...)
			} else {
				b = append(b, "abcdefghXYZ0123"[r.Intn(15)])
			}
		}
		if _, spans := AppendHashesSpans(nil, nil, b); len(spans) == 2 && spans[0] == 0 && int(spans[1]) == len(b) {
			tokens = append(tokens, b)
		}
	}
	for i, a := range tokens {
		word := AppendFolded(nil, a)
		for _, b := range []([]byte){a, tokens[(i+1)%len(tokens)], tokens[r.Intn(len(tokens))]} {
			if got, want := FoldsTo(b, word), slices.Equal(AppendFolded(nil, b), word); got != want {
				t.Fatalf("%q against the word of %q: %v, want %v", b, a, got, want)
			}
		}
	}
}
