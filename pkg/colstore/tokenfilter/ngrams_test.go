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

func TestCanonRuneUnifiesAllCaseFoldings(t *testing.T) {
	t.Parallel()
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if r >= 0xD800 && r <= 0xDFFF {
			continue
		}
		isTok := tokenRune(r)
		lo := unicode.ToLower(r)
		if tokenRune(lo) != isTok {
			t.Fatalf("U+%04X: tokenRune=%v, but ToLower U+%04X has tokenRune=%v", r, isTok, lo, tokenRune(lo))
		}
		if f := unicode.SimpleFold(r); f != r && tokenRune(f) != isTok {
			if !foldCrossesSeparator(r) {
				t.Fatalf("U+%04X: unexpected SimpleFold token boundary crossing to U+%04X", r, f)
			}
		}
		if !isTok {
			continue
		}
		cr := canonRune(r)
		if !tokenRune(cr) {
			t.Fatalf("U+%04X: canonRune=U+%04X is not a tokenRune", r, cr)
		}
		if cr != canonRune(lo) {
			t.Fatalf("U+%04X: canonRune=U+%04X != canonRune(ToLower U+%04X)=U+%04X", r, cr, lo, canonRune(lo))
		}
		if f := unicode.SimpleFold(r); tokenRune(f) && cr != canonRune(f) {
			t.Fatalf("U+%04X: canonRune=U+%04X != canonRune(SimpleFold U+%04X)=U+%04X", r, cr, f, canonRune(f))
		}
		if r < utf8.RuneSelf && cr != rune(asciiFold[r]) {
			t.Fatalf("ASCII %q: canonRune=%q, want %q", r, cr, asciiFold[r])
		}
	}
	// Spot-check tricky cross-ASCII/Unicode equivalences.
	for _, pair := range [][2]rune{
		{'i', '\u0130'}, // İ
		{'I', '\u0130'},
		{'k', '\u212a'}, // Kelvin sign K
		{'K', '\u212a'},
		{'s', '\u017f'}, // long s ſ
		{'S', '\u017f'},
		{'\u00b5', '\u03bc'}, // micro µ and Greek small mu μ
		{'\u00b5', '\u039c'}, // micro µ and Greek capital Mu Μ
		{'\u00df', '\u1e9e'}, // ß and ẞ
	} {
		if canonRune(pair[0]) != canonRune(pair[1]) {
			t.Fatalf("canonRune(U+%04X)=U+%04X != canonRune(U+%04X)=U+%04X",
				pair[0], canonRune(pair[0]), pair[1], canonRune(pair[1]))
		}
	}
}

func TestNgramCollectorMatchesFoldedTokensAndHandlesOverflow(t *testing.T) {
	t.Parallel()
	samples := []string{
		"connection pool exhausted after 30000ms",
		"Deadlock detected in worker_04: TraceId=4bf92f3577b34da6a3ce929d0e0e4736",
		"İSTANBUL café \u212aelvin ma\u017fk-data \u039csecStra\u1e9ee",
		"short a bb ccc dddd eeeee",
		"invalid\xffutf8\xc3end\x80startdeadlock",
	}
	var fromText, fromWords NgramCollector
	for _, s := range samples {
		text := []byte(s)
		fromText.Reset(0)
		fromText.AddText(text)

		fromWords.Reset(0)
		_, spans := AppendHashesSpans(nil, nil, text)
		for i := 0; i+1 < len(spans); i += 2 {
			tok := text[spans[i]:spans[i+1]]
			folded := AppendFolded(nil, tok)
			if w, ok := FoldedWord(tok); ok {
				fromWords.AddASCIIWord(w, len(tok))
			} else {
				fromWords.AddFoldedToken(folded)
			}
		}

		gotText := slices.Clone(fromText.Keys())
		gotWords := slices.Clone(fromWords.Keys())
		slices.Sort(gotText)
		slices.Sort(gotWords)
		if !slices.Equal(gotText, gotWords) {
			t.Fatalf("%q: AddText keys (%d) != AddASCIIWord/AddFoldedToken keys (%d)", s, len(gotText), len(gotWords))
		}
		if fromText.Chars() != fromWords.Chars() {
			t.Fatalf("%q: ByteMask mismatch: %v vs %v", s, fromText.Chars(), fromWords.Chars())
		}
	}

	// Verify overflow falls back to exact ByteMask tracking while clearing keys.
	var capped NgramCollector
	capped.Reset(4)
	capped.AddText([]byte("0123456789abcdef DEADBEEF"))
	if !capped.Overflowed() {
		t.Fatal("expected NgramCollector to overflow limit=4")
	}
	if len(capped.Keys()) != 0 {
		t.Fatalf("expected 0 keys after overflow, got %d", len(capped.Keys()))
	}
	mask := capped.Chars()
	for _, b := range []byte("0123456789abcdef") {
		if !mask.HasByte(b) {
			t.Fatalf("missing hex byte %q in overflow mask", b)
		}
	}
	for _, b := range []byte("ghijklmnopqrstuvwxyz") {
		if mask.HasByte(b) {
			t.Fatalf("unexpected non-hex byte %q in overflow mask", b)
		}
	}
}

func TestPatternNgramsAndBranchesNeverProduceFalseNegatives(t *testing.T) {
	t.Parallel()
	mustPat := func(p Pattern, err error) Pattern {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return p
	}

	patterns := []struct {
		name string
		pat  Pattern
	}{
		{"sub_ascii", Substring("eadloc")},
		{"sub_icase_ascii", Substring("EaDlOc").IgnoreCase()},
		{"sub_short", Substring("abc").IgnoreCase()},
		{"sub_multiword", Substring("pool exhaus").IgnoreCase()},
		{"sub_kelvin_icase", Substring("kelvin caf\u00e9").IgnoreCase()},
		{"sub_istanbul_icase", Substring("istanbul\u00e9").IgnoreCase()},
		{"sub_exact_kelvin", Substring("\u212aelvin")},
		{"sub_partial_utf8", Substring("\xa9deadlock\xc3")},
		{"word_ascii", Word("deadlock").IgnoreCase()},
		{"prefix_ascii", Prefix("exha").IgnoreCase()},
		{"prefix_long", Prefix("exhaust").IgnoreCase()},
		{"phrase", Phrase("connection exhausted", 0)},
		{"phrase_prefix", PhrasePrefix("connection exhaust", 0)},
		{"glob_mid", mustPat(Glob("*eadloc*"))},
		{"glob_suffix", mustPat(Glob("*tion"))},
		{"glob_multi", mustPat(Glob("co*nect*on"))},
		{"glob_sep", mustPat(Glob("*deadlock-detected*"))},
		{"glob_unicode", mustPat(Glob("*caf\u00e9s*"))},
		{"fuzzy", Fuzzy("deadlock", 1, 0, false)},
		{"fuzzy_swap", Fuzzy("connection", 1, 0, true)},
		{"token_re", mustPat(TokenRegexp(".*eadloc.*"))},
		{"token_re_alt", mustPat(TokenRegexp("deadlock|exhausted"))},
		{"re_plain", mustPat(Regexp("eadloc"))},
		{"re_icase_token", mustPat(Regexp("(?i)token"))},
		{"re_icase_mask", mustPat(Regexp("(?i)mask-data"))},
		{"re_like_multi", mustPat(Regexp("(?s)^.*pool.*exhaus.*$"))},
		{"re_charclass", mustPat(Regexp(`[Gg]ood (morning|night)`))},
		{"re_alt", mustPat(Regexp(`(deadlock|exhausted)`))},
		{"re_plus_wrap", mustPat(Regexp(`z(abc)+d`))},
		{"re_repeat4", mustPat(Regexp(`a{4,6}`))},
		{"re_unicode", mustPat(Regexp(`(?i)caf\x{e9}s`))},
		{"re_ypogegrammeni", mustPat(Regexp(`(?i)αβιγdefg`))},
	}

	// Verify short patterns (<4 bytes) and pure word/prefix/phrase/fuzzy emit no
	// redundant n-gram probes.
	for _, name := range []string{"sub_short", "word_ascii", "prefix_ascii", "prefix_long", "phrase", "phrase_prefix", "fuzzy"} {
		for _, tc := range patterns {
			if tc.name == name {
				if got := tc.pat.NgramHashes(nil); len(got) != 0 {
					t.Fatalf("%s: expected 0 NgramHashes, got %d", name, len(got))
				}
				if got := tc.pat.CharHashes(nil); len(got) != 0 {
					t.Fatalf("%s: expected 0 CharHashes, got %d", name, len(got))
				}
			}
		}
	}

	// Verify expected n-gram extraction on key substring/glob/regex patterns.
	for _, name := range []string{
		"sub_ascii", "sub_icase_ascii", "sub_multiword", "glob_mid", "glob_suffix",
		"glob_multi", "glob_sep", "token_re", "re_plain", "re_icase_token",
		"re_icase_mask", "re_like_multi", "re_charclass", "re_plus_wrap", "re_repeat4", "re_ypogegrammeni",
	} {
		for _, tc := range patterns {
			if tc.name == name && len(tc.pat.NgramHashes(nil)) == 0 {
				t.Fatalf("%s: expected non-empty NgramHashes", name)
			}
		}
	}
	for _, name := range []string{"token_re_alt", "re_alt", "re_charclass", "fuzzy", "fuzzy_swap"} {
		for _, tc := range patterns {
			if tc.name == name && len(tc.pat.Branches()) < 2 {
				t.Fatalf("%s: expected >=2 Branches(), got %d", name, len(tc.pat.Branches()))
			}
		}
	}

	pieces := []string{
		"deadlock", "DEADLOCK", "xeadlocy", "deadlcok", "daedlock", "xdeadlock", "deadlockx",
		"pool exhausted", "POOL_EXHAUSTED",
		"connection", "conncetion", "conenction", "conection", "xconnection", "connectionx", "action", "coXXnectYYon", "deadlock-detected",
		"Good morning", "good night", "TOKEN", "to\u212aen", "\u212aelvin CAF\u00c9",
		"İSTANBUL\u00c9", "ma\u017fk-data", "MASK-DATA", "zabcd", "zabcabcd",
		"aaaa", "aaaaaa", "CAF\u00c9S", "caf\u00e9s", "\xc3\xa9deadlock\xc3\xa9",
		"αβ\u0345γdefg", "αβιγdefg",
		" ", "-", "_", "/", "\n", "\xff", "4bf92f3577b34da6",
	}
	rng := rand.New(rand.NewSource(42))
	var col NgramCollector
	for trial := range 3000 {
		var b strings.Builder
		for i, k := 0, 1+rng.Intn(5); i < k; i++ {
			b.WriteString(pieces[rng.Intn(len(pieces))])
		}
		text := []byte(b.String())

		col.Reset(0)
		col.AddText(text)
		docNgrams := col.Keys()
		docChars := col.Chars().AppendHashes(nil)
		docHashes := AppendHashes(nil, text)
		docPrefixes := AppendHashesWithPrefixes(nil, text)

		for _, tc := range patterns {
			if !tc.pat.Match(text) {
				continue
			}
			for _, h := range tc.pat.NgramHashes(nil) {
				if !slices.Contains(docNgrams, h) {
					t.Fatalf("trial %d (%s): matched %q, missing required NgramHash %x", trial, tc.name, text, h)
				}
			}
			for _, ch := range tc.pat.CharHashes(nil) {
				if !slices.Contains(docChars, ch) {
					t.Fatalf("trial %d (%s): matched %q, missing required CharHash %x", trial, tc.name, text, ch)
				}
			}
			if branches := tc.pat.Branches(); len(branches) > 0 {
				anyBranch := false
				for _, br := range branches {
					ok := true
					for _, h := range br.Hashes {
						if !slices.Contains(docHashes, h) {
							ok = false
							break
						}
					}
					if ok {
						for _, h := range br.Prefixes {
							if !slices.Contains(docPrefixes, h) {
								ok = false
								break
							}
						}
					}
					if ok {
						for _, h := range br.Ngrams {
							if !slices.Contains(docNgrams, h) {
								ok = false
								break
							}
						}
					}
					if ok {
						for _, ch := range br.Chars {
							if !slices.Contains(docChars, ch) {
								ok = false
								break
							}
						}
					}
					if ok {
						anyBranch = true
						break
					}
				}
				if !anyBranch {
					t.Fatalf("trial %d (%s): matched %q, but no regex branch passed probe check", trial, tc.name, text)
				}
			}
		}
	}
}

func TestFuzzyBranchesExhaustiveEdits(t *testing.T) {
	t.Parallel()
	applySingleEdits := func(w string) []string {
		out := []string{w}
		for i := 0; i <= len(w); i++ {
			out = append(out, w[:i]+"X"+w[i:])
			if i < len(w) {
				out = append(out, w[:i]+w[i+1:])
				out = append(out, w[:i]+"Z"+w[i+1:])
			}
			if i+1 < len(w) {
				out = append(out, w[:i]+string(w[i+1])+string(w[i])+w[i+2:])
			}
		}
		return out
	}

	cases := []struct {
		word  string
		edits int
		swaps bool
	}{
		{"deadlock", 1, false},
		{"connection", 1, false},
		{"connection", 1, true},
		{"synchronization", 2, false},
		{"synchronization", 2, true},
	}

	var col NgramCollector
	for _, tc := range cases {
		pat := Fuzzy(tc.word, tc.edits, 0, tc.swaps)
		branches := pat.Branches()
		if len(branches) != tc.edits+1 {
			t.Fatalf("%s edits=%d swaps=%v: branches=%d, want %d", tc.word, tc.edits, tc.swaps, len(branches), tc.edits+1)
		}
		cands := applySingleEdits(tc.word)
		if tc.edits == 2 {
			var two []string
			for _, c1 := range cands {
				two = append(two, applySingleEdits(c1)...)
			}
			cands = two
		}
		for _, cand := range cands {
			text := []byte("prefix " + strings.ToUpper(cand[:len(cand)/2]) + cand[len(cand)/2:] + " suffix")
			if !pat.Match(text) {
				continue
			}
			col.Reset(0)
			col.AddText(text)
			docNgrams := col.Keys()
			docChars := col.Chars().AppendHashes(nil)
			anyOK := false
			for _, br := range branches {
				ok := true
				for _, h := range br.Ngrams {
					if !slices.Contains(docNgrams, h) {
						ok = false
						break
					}
				}
				if ok {
					for _, ch := range br.Chars {
						if !slices.Contains(docChars, ch) {
							ok = false
							break
						}
					}
				}
				if ok {
					anyOK = true
					break
				}
			}
			if !anyOK {
				t.Fatalf("%s edits=%d swaps=%v: matched %q, but all %d branches rejected", tc.word, tc.edits, tc.swaps, text, len(branches))
			}
		}
	}
}

func BenchmarkNgramCollector(b *testing.B) {
	line := bytes.Repeat([]byte("2026-04-01T12:00:00Z ERROR worker_04 connection pool exhausted waiting for database slot "), 4)
	b.Run("AddText", func(b *testing.B) {
		var c NgramCollector
		b.SetBytes(int64(len(line)))
		b.ReportAllocs()
		for b.Loop() {
			c.Reset(32768)
			c.AddText(line)
		}
	})
	b.Run("AddTextOverflow", func(b *testing.B) {
		var c NgramCollector
		c.Reset(16)
		c.AddText([]byte("0123456789abcdefghijklmnopqrstuvwxyz"))
		b.SetBytes(int64(len(line)))
		b.ReportAllocs()
		for b.Loop() {
			c.AddText(line)
		}
	})
}
