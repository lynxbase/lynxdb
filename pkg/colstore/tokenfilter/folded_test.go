package tokenfilter

import (
	"bytes"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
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
	t.Parallel()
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
	t.Parallel()
	for _, w := range []string{"error", "ERROR", "İstanbul", "Kx", "Straße", "ΣΑΣ", "ǅemal", "abcdefgh", "abcdefghi", "١٢٣"} {
		p := Word(w).IgnoreCase()
		hashes := AppendHashes(nil, p.needle)
		word, ok := p.AppendWord(nil)
		if !ok || len(hashes) != 1 || hashToken(word) != hashes[0] {
			t.Errorf("%q: word %q %v, hashes %x", w, word, ok, hashes)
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

func TestPatternsGiveTheirFoldedPrefixes(t *testing.T) {
	t.Parallel()
	globDead, err := Glob("dead*")
	if err != nil {
		t.Fatal(err)
	}
	globWild, err := Glob("dead*lock")
	if err != nil {
		t.Fatal(err)
	}
	globLead, err := Glob("*dead")
	if err != nil {
		t.Fatal(err)
	}
	want := []struct {
		p      Pattern
		prefix string
		ik     bool
	}{
		{Prefix("erro").IgnoreCase(), "erro", false},
		{Prefix("ERROR").IgnoreCase(), "error", false},
		{globDead, "dead", false},
		{PhrasePrefix("charg", 0), "charg", false},
		{Prefix("café").IgnoreCase(), "café", false},
		{Prefix("ist").IgnoreCase(), "ist", true},
		{Prefix("kel").IgnoreCase(), "kel", true},
		{Prefix("İst").IgnoreCase(), "ist", true},
		{Prefix("Kel").IgnoreCase(), "kel", true},
		{Prefix("istü").IgnoreCase(), "istü", false},
		{Prefix("İstü").IgnoreCase(), "istü", false},
	}
	for _, c := range want {
		got, ok := c.p.AppendPrefix(nil)
		if !ok || string(got) != c.prefix || c.p.PrefixHasIK() != c.ik {
			t.Errorf("prefix(%q): got %q ok=%v ik=%v, want %q ok=true ik=%v", c.prefix, got, ok, c.p.PrefixHasIK(), c.prefix, c.ik)
		}
	}
	for _, p := range []Pattern{
		Word("error").IgnoreCase(),
		Substring("erro").IgnoreCase(),
		Prefix("erro"),
		Prefix("alpha err").IgnoreCase(),
		PhrasePrefix("alpha err", 0),
		globWild,
		globLead,
		Prefix("").IgnoreCase(),
		Prefix("a\xffb").IgnoreCase(),
	} {
		if got, ok := p.AppendPrefix(nil); ok {
			t.Errorf("unexpected prefix %q for %+v", got, p)
		}
	}
}

// FoldsTo tells a token from another as their folded bytes do.
func TestFoldsToComparesFoldedBytes(t *testing.T) {
	t.Parallel()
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

// foldRunes is AppendFolded rune by rune, without the hasher's tables:
// every rune lowercased, but U+0130 and U+212A in a token whose other runes
// lowercase into ASCII.
func foldRunes(token []byte) []byte {
	ascii := true
	for _, r := range string(token) {
		if r >= utf8.RuneSelf && unicode.ToLower(r) >= utf8.RuneSelf {
			ascii = false
		}
	}
	var out []byte
	for _, r := range string(token) {
		if !ascii || !foldsToASCII(r) {
			r = unicode.ToLower(r)
		}
		out = utf8.AppendRune(out, r)
	}

	return out
}

// checkFoldedToken checks the folds of one token: the tables against the
// rune-by-rune fold, the fold against the hash, folding twice, and the
// query's word against the matcher.
func checkFoldedToken(t *testing.T, token []byte) {
	t.Helper()
	hashes, spans := AppendHashesSpans(nil, nil, token)
	if len(hashes) != 1 || spans[0] != 0 || int(spans[1]) != len(token) {
		return
	}
	got, want := AppendFolded(nil, token), foldRunes(token)
	if !bytes.Equal(got, want) {
		t.Fatalf("%q (%U) folds to %q, rune by rune %q", token, []rune(string(token)), got, want)
	}
	if hashToken(got) != hashes[0] {
		t.Fatalf("%q folds to bytes of another hash", token)
	}
	if again := AppendFolded(nil, got); !bytes.Equal(again, got) {
		t.Fatalf("%q folds to %q, which folds to %q", token, got, again)
	}
	if !FoldsTo(got, got) || !FoldsTo(token, got) {
		t.Fatalf("%q or its fold %q does not fold to %q", token, got, got)
	}
	p := Word(string(token)).IgnoreCase()
	word, ok := p.AppendWord(nil)
	if !ok {
		t.Fatalf("%q gives no word", token)
	}
	if match := p.Match(token); match != bytes.Equal(word, got) {
		t.Fatalf("%q: the query's word %q, the writer's %q, the matcher says %v", token, word, got, match)
	}
}

// Every rune that is part of a token folds through the tables as it folds
// rune by rune, alone and beside runes that make a token wide or keep it
// ASCII, with U+0130 and U+212A beside it; the fold hashes as the token,
// folds to itself, and the query's word for the token is the writer's
// exactly when the matcher finds the token in itself.
func TestTablesFoldEveryRuneAsRuneByRune(t *testing.T) {
	t.Parallel()
	contexts := [][2]string{{"", ""}, {"é", ""}, {"", "é"}, {"x", ""}, {"", "x"}, {"İ", ""}, {"", "K"},
		{"İé", ""}, {"K", "ö"}, {"abcdefg", ""}, {"", "abcdefgh"}, {"日", "Ⱥ"}}
	// Under the race detector, which this test of one goroutine gains
	// nothing from, each rune alone.
	if raceDetector {
		contexts = contexts[:1]
	}
	runes := 0
	for r := rune(0x80); r <= unicode.MaxRune; r++ {
		if !IsTokenRune(r) || r >= 0xD800 && r <= 0xDFFF {
			continue
		}
		runes++
		var tables []byte
		tables = appendLowered(tables, utf8.AppendRune(nil, r))
		if want := utf8.AppendRune(nil, unicode.ToLower(r)); !bytes.Equal(tables, want) {
			t.Fatalf("%U lowers to %q through the tables, %q by unicode.ToLower", r, tables, want)
		}
		for _, c := range contexts {
			checkFoldedToken(t, []byte(c[0]+string(r)+c[1]))
		}
	}
	t.Logf("%d runes", runes)
}
