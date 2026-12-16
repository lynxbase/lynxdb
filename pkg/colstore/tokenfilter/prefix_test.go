package tokenfilter

import (
	"bytes"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

// TestAppendHashesWithPrefixesMatchesReference checks that
// AppendHashesWithPrefixes emits every token hash plus the 4-byte prefix hash
// of every token whose folded form has at least MinPrefixLen bytes, across
// ASCII, Unicode, U+0130/U+212A, combining marks, and invalid UTF-8.
func TestAppendHashesWithPrefixesMatchesReference(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(3))
	runes := []rune("aZk9İKßσΣǅ日é́ -_/.\x00")
	texts := slices.Clone(foldedTexts)
	texts = append(texts,
		"a", "ab", "abc", "abcd", "abcde", "abcdef", "abcdefg", "abcdefgh", "abcdefghi",
		"123", "1234", "12345678", "123456789",
		"a bb ccc dddd eeeee ffffff ggggggg hhhhhhhh iiiiiiiii",
		"deadlock connection chargeback 7925976 0042",
		"İst İstanbul İstanbulü Kel Kelvin Kelvinü",
		"café CAFÉBAR ошибка ОШИБКА 日本語 テキスト",
		"😀abcd 𝐀𝐁𝐂𝐃",
	)
	for range 3000 {
		var b strings.Builder
		for range r.Intn(48) {
			b.WriteRune(runes[r.Intn(len(runes))])
		}
		if r.Intn(10) == 0 {
			b.WriteByte(0xff)
		}
		texts = append(texts, b.String())
	}
	for _, text := range texts {
		checkHashesWithPrefixes(t, []byte(text))
	}
}

func checkHashesWithPrefixes(t *testing.T, text []byte) {
	t.Helper()
	got := AppendHashesWithPrefixes(nil, text)
	toks, spans := AppendHashesSpans(nil, nil, text)
	want := make([]uint64, 0, len(toks)*2)
	for k, h := range toks {
		want = append(want, h)
		folded := AppendFolded(nil, text[spans[2*k]:spans[2*k+1]])
		if len(folded) >= MinPrefixLen {
			ph := PrefixHash(folded)
			want = append(want, ph)
			// Verify PrefixHashWord matches PrefixHash when first 8 bytes are loaded.
			var head [8]byte
			copy(head[:], folded)
			if gotWord := PrefixHashWord(uint64(head[0]) | uint64(head[1])<<8 | uint64(head[2])<<16 | uint64(head[3])<<24); gotWord != ph {
				t.Fatalf("%q: PrefixHashWord=%x, want %x", folded, gotWord, ph)
			}
		}
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("%q: AppendHashesWithPrefixes got %d hashes %x, want %d hashes %x", text, len(got), got, len(want), want)
	}
}

func FuzzAppendHashesWithPrefixes(f *testing.F) {
	for _, s := range foldedTexts {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, text []byte) { checkHashesWithPrefixes(t, text) })
}

// TestPatternPrefixHashesSoundness checks that whenever p.Match(text) is
// true, every hash returned by p.PrefixHashes is emitted by
// AppendHashesWithPrefixes(nil, text) (zero false negatives).
func TestPatternPrefixHashesSoundness(t *testing.T) {
	t.Parallel()
	mustGlob := func(s string) Pattern {
		p, err := Glob(s)
		if err != nil {
			t.Fatal(err)
		}

		return p
	}
	patterns := []struct {
		name      string
		p         Pattern
		wantCount int
	}{
		{"prefix4", Prefix("dead").IgnoreCase(), 1},
		{"prefix5", Prefix("charg").IgnoreCase(), 1},
		{"prefixUpper", Prefix("CONN").IgnoreCase(), 1},
		{"prefixShort3", Prefix("err").IgnoreCase(), 0},
		{"prefixShort1", Prefix("a").IgnoreCase(), 0},
		{"prefixCaseSens", Prefix("Dead"), 1},
		{"prefixCaseSensIK", Prefix("İsta"), 0},
		{"prefixCaseSensK", Prefix("Kelv"), 0},
		{"prefixFoldIK", Prefix("İsta").IgnoreCase(), 1},
		{"prefixFoldNonASCII", Prefix("café").IgnoreCase(), 1},
		{"prefixMultiNonASCII_IK", Prefix("café ista").IgnoreCase(), 0},
		{"prefixMultiNonASCII_OK", Prefix("café dead").IgnoreCase(), 1},
		{"phrasePrefix1", PhrasePrefix("charg", 0), 1},
		{"phrasePrefix2", PhrasePrefix("connection charg", 0), 1},
		{"phrasePrefixShort", PhrasePrefix("connection ch", 0), 0},
		{"phrasePrefixNonASCII", PhrasePrefix("café istü", 0), 1},
		{"globPrefix", mustGlob("dead*"), 1},
		{"globMidWild", mustGlob("charg*ing"), 1},
		{"globMidQ", mustGlob("conn?pool"), 1},
		{"globLeadWild", mustGlob("*dead"), 0},
		{"globShortLead", mustGlob("ab*cd"), 0},
		{"globNonASCII", mustGlob("ista*ü"), 1},
		{"word", Word("deadlock").IgnoreCase(), 0},
		{"substringSingle", Substring("dead").IgnoreCase(), 0},
		{"substringMulti", Substring("foo dead").IgnoreCase(), 1},
	}
	corpus := []string{
		"deadlock detected while updating order 7925976",
		"connection reset by peer charging card",
		"Connection ChargBack in progress",
		"Deadlock in ConnPool",
		"café İstanbul cafébar café deadlock",
		"café istanbulü Kelvinü",
		"İstanbul Kelvin İstaXü",
		"a ab abc abcd err error erro",
		"foo deadlock bar",
		"charging chargeback charged",
		"ошибка подключения к базе данных",
		"日本語テスト",
	}
	for _, tc := range patterns {
		got := tc.p.PrefixHashes(nil)
		if len(got) != tc.wantCount {
			t.Errorf("%s: PrefixHashes returned %d hashes, want %d", tc.name, len(got), tc.wantCount)
		}
		for _, text := range corpus {
			if !tc.p.Match([]byte(text)) {
				continue
			}
			emitted := AppendHashesWithPrefixes(nil, []byte(text))
			for _, h := range got {
				if !slices.Contains(emitted, h) {
					t.Fatalf("%s: false negative on %q (missing prefix hash %x)", tc.name, text, h)
				}
			}
		}
	}
}

// TestNumberHashDistribution checks that sequential integers spread evenly
// across filter cells (high 32 bits used by Block) and remain distinct from
// exact and prefix hashes.
func TestNumberHashDistribution(t *testing.T) {
	t.Parallel()
	const cells = 64
	var counts [cells]int
	seen := make(map[uint64]struct{}, 10000)
	for i := uint64(0); i < 10000; i++ {
		h := NumberHash(i)
		if _, dup := seen[h]; dup {
			t.Fatalf("duplicate NumberHash at %d", i)
		}
		seen[h] = struct{}{}
		counts[Block(h, cells)]++
	}
	for c, n := range counts {
		if n < 80 || n > 250 {
			t.Errorf("cell %d got %d of 10000 sequential numbers (mean %.1f)", c, n, 10000.0/cells)
		}
	}
	// Domain separation: 4-char token hash != prefix hash != number hash.
	tok := AppendHashes(nil, []byte("1234"))[0]
	pre := PrefixHash([]byte("1234"))
	num := NumberHash(1234)
	if tok == pre || tok == num || pre == num {
		t.Fatalf("domain collision: tok=%x pre=%x num=%x", tok, pre, num)
	}
}

func BenchmarkAppendHashesWithPrefixes(b *testing.B) {
	line := []byte(`{"ts":"2026-03-02T06:00:01Z","level":"error","service":"checkout-api","trace_id":"deadbeef0123456789abcdef01234567","message":"deadlock detected while updating order 7925976: connection reset by peer"}`)
	var dst []uint64
	b.Run("tokens_only", func(b *testing.B) {
		b.SetBytes(int64(len(line)))
		b.ReportAllocs()
		for b.Loop() {
			dst = AppendHashes(dst[:0], line)
		}
	})
	b.Run("with_prefixes", func(b *testing.B) {
		b.SetBytes(int64(len(line)))
		b.ReportAllocs()
		for b.Loop() {
			dst = AppendHashesWithPrefixes(dst[:0], line)
		}
	})
	b.Run("number_hash", func(b *testing.B) {
		var sink uint64
		b.ReportAllocs()
		for i := uint64(0); b.Loop(); i++ {
			sink ^= NumberHash(i)
		}
		if sink == 1 && bytes.Equal(line, nil) {
			b.Fatal("unreachable")
		}
	})
}
