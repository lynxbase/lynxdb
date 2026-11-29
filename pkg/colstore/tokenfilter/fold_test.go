package tokenfilter

import (
	"math/rand"
	"slices"
	"testing"
	"unicode/utf8"
)

// foldAlphabet mixes the runes whose case forms differ in length or leave
// ASCII (U+0130, U+0131, U+212A, the long s, the capital sharp s) with plain
// letters, digits, separators, a combining mark and a byte that is not UTF-8.
var foldAlphabet = []string{
	"a", "i", "k", "s", "I", "K", "S", "x", "1",
	"İ", "ı", "K", "ſ", "ẞ", "ß", "é", "É", "ö", "я", "Я", "東",
	" ", "-", "_", ".", "́", "\xff",
}

func randomText(r *rand.Rand, n int) []byte {
	var b []byte
	for range n {
		b = append(b, foldAlphabet[r.Intn(len(foldAlphabet))]...)
	}

	return b
}

// A word of one token matches a text exactly when its hash is among the
// text's token hashes, so a list of the rows that hold a token answers for
// the text matcher.
func TestWordMatchesWhereItsHashIs(t *testing.T) {
	r := rand.New(rand.NewSource(11))
	checked := 0
	for range 300000 {
		text := randomText(r, r.Intn(10))
		var needle []byte
		if tokens := splitTokens(nil, text); len(tokens) > 0 && r.Intn(2) == 0 {
			needle = append(needle, tokens[r.Intn(len(tokens))]...)
		} else {
			needle = randomText(r, 1+r.Intn(4))
		}
		p := Word(string(needle)).IgnoreCase()
		if len(splitTokens(nil, p.needle)) != 1 || !utf8.Valid(p.needle) || !tokenRuneAt(p.needle, 0) || !tokenRuneBefore(p.needle, len(p.needle)) {
			continue
		}
		checked++
		held := slices.Contains(AppendHashes(nil, text), AppendHashes(nil, p.needle)[0])
		if got := p.Match(text); got != held {
			t.Fatalf("Word(%q) on %q: match %v, hash held %v", needle, text, got, held)
		}
	}
	if checked < 50000 {
		t.Fatalf("only %d single-token needles checked", checked)
	}
}

// Every token a pattern reports is held by every text it matches, so a
// filter that lacks one rules the text out correctly.
func TestPatternTokensAreHeldWhereItMatches(t *testing.T) {
	r := rand.New(rand.NewSource(12))
	for range 300000 {
		text := randomText(r, r.Intn(12))
		needle := randomText(r, 1+r.Intn(6))
		var p Pattern
		switch r.Intn(4) {
		case 0:
			p = Word(string(needle))
		case 1:
			p = Prefix(string(needle))
		case 2:
			p = Substring(string(needle))
		default:
			p = Word(string(needle))
		}
		if r.Intn(4) != 0 {
			p = p.IgnoreCase()
		}
		if !p.Match(text) {
			continue
		}
		held := AppendHashes(nil, text)
		for _, h := range p.Tokens(nil) {
			if !slices.Contains(held, h) {
				t.Fatalf("pattern %q (fold %v) matches %q, which lacks one of its tokens", p.needle, p.fold, text)
			}
		}
	}
}
