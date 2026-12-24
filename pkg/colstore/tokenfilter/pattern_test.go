package tokenfilter

import (
	"bytes"
	"math/rand"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"unsafe"
)

func TestPatternBoundaries(t *testing.T) {
	t.Parallel()
	cases := []struct {
		p    Pattern
		text string
		want bool
	}{
		{Word("love"), "I love it", true},
		{Word("love"), "love", true},
		{Word("love"), "glove", false},
		{Word("love"), "lovely", false},
		{Word("love"), "lovely love.", true},
		{Word("love"), "Love", false},
		{Word("love"), "love_letters", true},
		{Word("love"), "люблюlove", false},
		{Word("love"), "love😀", true},
		{Word("love"), "\xfflove\xff", true},
		{Word("Good morning"), "Good morning!", true},
		{Word("Good morning"), "Good  morning", false},
		{Word("Good morning"), "Good mornings", false},
		{Word("Good morning"), "aGood morning", false},
		{Word("доброе утро"), "всем доброе утро.", true},
		{Word("доброе утро"), "недоброе утро", false},
		{Word("(error)"), "x(error)y", true},
		{Prefix("crypto"), "cryptocurrency", true},
		{Prefix("crypto"), "the crypto", true},
		{Prefix("crypto"), "anticrypto", false},
		{Prefix("crypto"), "anticrypto #cryptography", true},
		{Substring("ware"), "software", true},
		{Substring("ware"), "war e", false},
		{Substring(""), "anything", false},
		{Word(""), "", false},
	}
	for _, c := range cases {
		if got := c.p.Match([]byte(c.text)); got != c.want {
			t.Errorf("%q in %q: %v, want %v", c.p.needle, c.text, got, c.want)
		}
	}
}

func TestPatternTokensAreHeldByEveryMatch(t *testing.T) {
	t.Parallel()
	hashes := func(words ...string) []uint64 {
		var out []uint64
		for _, w := range words {
			out = AppendHashes(out, []byte(w))
		}

		return out
	}
	cases := []struct {
		p    Pattern
		want []uint64
	}{
		{Word("Good morning"), hashes("morning", "good")},
		{Word("did:plc:abcdef"), hashes("abcdef", "did", "plc")},
		{Prefix("crypto"), nil},
		{Prefix("big crypto"), hashes("big")},
		{Prefix("crypto "), hashes("crypto")},
		{Substring("ware"), nil},
		{Substring("soft ware house"), hashes("ware")},
		{Substring(" ware "), hashes("ware")},
		{Substring("a b"), nil},
	}
	for _, c := range cases {
		if got := c.p.Tokens(nil); len(got)+len(c.want) != 0 && !reflect.DeepEqual(got, c.want) {
			t.Errorf("tokens of %q: %v, want %v", c.p.needle, got, c.want)
		}
	}
	if got := Word("x y").Tokens([]uint64{7}); len(got) != 3 || got[0] != 7 {
		t.Errorf("Tokens must keep what dst holds: %v", got)
	}
}

func TestAppendMatchesAgreesWithMatchPerValue(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(5))
	words := []string{"love", "glove", "lovely", "ware", "software", "crypto", "cryptography", "Good", "morning", "x", "é", "утро", "lo", "ve"}
	seps := []string{" ", "", ", ", "-", "\n", "_"}
	patterns := []Pattern{Word("love"), Word("Good morning"), Prefix("crypto"), Substring("ware"), Substring("ve lo"), Word("x"), Word("утро"), Substring("e")}
	for round := 0; round < 200; round++ {
		var data []byte
		offsets := []uint32{0}
		// Values start past the beginning of data, as dictionary pages do.
		if round%2 == 1 {
			data = append(data, "love ware crypto"...)
			offsets[0] = uint32(len(data))
		}
		var values []string
		for i, n := 0, r.Intn(60); i < n; i++ {
			var b strings.Builder
			for j, m := 0, r.Intn(6); j < m; j++ {
				b.WriteString(words[r.Intn(len(words))])
				b.WriteString(seps[r.Intn(len(seps))])
			}
			values = append(values, b.String())
			data = append(data, b.String()...)
			offsets = append(offsets, uint32(len(data)))
		}
		data = append(data, " love Good morning"...)
		for _, p := range patterns {
			var want []uint32
			for i, v := range values {
				if p.Match([]byte(v)) {
					want = append(want, uint32(i))
				}
			}
			if got := p.AppendMatches(nil, offsets, data); !reflect.DeepEqual(got, want) {
				t.Fatalf("round %d, %q over %q: %v, want %v", round, p.needle, values, got, want)
			}
		}
	}
}

func TestPatternAgreesWithRegexp(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(11))
	alphabet := []string{"a", "b", "A", " ", ".", "é", "1", "_"}
	tokenFirst := regexp.MustCompile(`^[\p{L}\p{N}]`)
	tokenLast := regexp.MustCompile(`[\p{L}\p{N}]$`)
	for round := 0; round < 3000; round++ {
		var text, needle strings.Builder
		for i, n := 0, r.Intn(14); i < n; i++ {
			text.WriteString(alphabet[r.Intn(len(alphabet))])
		}
		for i, n := 0, 1+r.Intn(3); i < n; i++ {
			needle.WriteString(alphabet[r.Intn(len(alphabet))])
		}
		s, n := text.String(), needle.String()
		var word, prefix bool
		for i := 0; i+len(n) <= len(s); i++ {
			if s[i:i+len(n)] != n {
				continue
			}
			// Two token runes side by side across an end of the needle
			// mean that end is inside a token.
			startInside := tokenFirst.MatchString(n) && tokenLast.MatchString(s[:i])
			endInside := tokenLast.MatchString(n) && tokenFirst.MatchString(s[i+len(n):])
			word = word || !startInside && !endInside
			prefix = prefix || !startInside
		}
		if got := Word(n).Match([]byte(s)); got != word {
			t.Fatalf("Word(%q) in %q: %v, want %v", n, s, got, word)
		}
		if got := Prefix(n).Match([]byte(s)); got != prefix {
			t.Fatalf("Prefix(%q) in %q: %v, want %v", n, s, got, prefix)
		}
		if got := Substring(n).Match([]byte(s)); got != strings.Contains(s, n) {
			t.Fatalf("Substring(%q) in %q: %v", n, s, got)
		}
	}
}

func TestIgnoreCaseMatchesEitherCase(t *testing.T) {
	t.Parallel()
	cases := []struct {
		p    Pattern
		text string
		want bool
	}{
		{Word("love").IgnoreCase(), "I LOVE it", true},
		{Word("LoVe").IgnoreCase(), "love", true},
		{Word("love").IgnoreCase(), "GLOVE", false},
		{Word("love").IgnoreCase(), "Lovely LOVE.", true},
		{Word("good morning").IgnoreCase(), "GOOD Morning!", true},
		{Word("good morning").IgnoreCase(), "good  morning", false},
		{Prefix("Crypto").IgnoreCase(), "CRYPTOcurrency", true},
		{Prefix("crypto").IgnoreCase(), "antiCrypto", false},
		{Substring("WARE").IgnoreCase(), "SoftWare", true},
		{Substring("a-b").IgnoreCase(), "xA-By", true},
		// Only letters fold: '@' and '`' differ by the bit that separates
		// the cases of a letter.
		{Substring("a@b").IgnoreCase(), "a`b", false},
		{Substring("[x]").IgnoreCase(), "{X}", false},
		{Substring("[x]").IgnoreCase(), "[X]", true},
		{Substring("x1").IgnoreCase(), "X\x11", false},
		{Word("утро").IgnoreCase(), "Доброе УТРО всем", true},
		{Word("УТРО").IgnoreCase(), "доброе утро", true},
		{Word("утро").IgnoreCase(), "утром", false},
		{Substring("éTÉ").IgnoreCase(), "l'Été", true},
		{Substring("x").IgnoreCase(), "\xff\xfeX", true},
		{Substring("").IgnoreCase(), "x", false},
	}
	for _, c := range cases {
		if got := c.p.Match([]byte(c.text)); got != c.want {
			t.Errorf("%q in %q ignoring case: %v, want %v", c.p.needle, c.text, got, c.want)
		}
	}
	// Case folding leaves the tokens a block filter is asked for unchanged.
	if a, b := Word("Good Morning").Tokens(nil), Word("good morning").IgnoreCase().Tokens(nil); !reflect.DeepEqual(a, b) {
		t.Errorf("tokens %v and %v", a, b)
	}
}

func TestIgnoreCaseAgreesWithLoweredText(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(23))
	alphabet := []string{"a", "A", "b", "B", "z", "Z", "@", "`", "[", "{", " ", ".", "1", "é", "É", "д", "Д", "_"}
	for round := 0; round < 4000; round++ {
		var text, needle strings.Builder
		for i, n := 0, r.Intn(40); i < n; i++ {
			text.WriteString(alphabet[r.Intn(len(alphabet))])
		}
		for i, n := 0, 1+r.Intn(4); i < n; i++ {
			needle.WriteString(alphabet[r.Intn(len(alphabet))])
		}
		s, n := text.String(), needle.String()
		low, lowNeedle := strings.ToLower(s), strings.ToLower(n)
		for _, pair := range [][2]Pattern{
			{Word(n).IgnoreCase(), Word(lowNeedle)},
			{Prefix(n).IgnoreCase(), Prefix(lowNeedle)},
			{Substring(n).IgnoreCase(), Substring(lowNeedle)},
		} {
			if got, want := pair[0].Match([]byte(s)), pair[1].Match([]byte(low)); got != want {
				t.Fatalf("%q in %q ignoring case: %v, want %v", n, s, got, want)
			}
		}
	}
}

func TestIgnoreCaseAppendMatchesAgreesWithMatch(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(29))
	words := []string{"Love", "LOVE", "glove", "Lovely", "WARE", "softWare", "Crypto", "cryptoGraphy", "GOOD", "morning", "Утро", "утро", "x"}
	seps := []string{" ", "", ", ", "-", "\n"}
	patterns := []Pattern{
		Word("love").IgnoreCase(), Word("good MORNING").IgnoreCase(), Prefix("crypto").IgnoreCase(),
		Substring("ware").IgnoreCase(), Word("УТРО").IgnoreCase(), Substring("e l").IgnoreCase(), Word("x").IgnoreCase(),
	}
	for round := 0; round < 200; round++ {
		var data []byte
		offsets := []uint32{0}
		if round%2 == 1 {
			data = append(data, "LOVE ware Crypto"...)
			offsets[0] = uint32(len(data))
		}
		var values []string
		for i, n := 0, r.Intn(60); i < n; i++ {
			var b strings.Builder
			for j, m := 0, r.Intn(7); j < m; j++ {
				b.WriteString(words[r.Intn(len(words))])
				b.WriteString(seps[r.Intn(len(seps))])
			}
			values = append(values, b.String())
			data = append(data, b.String()...)
			offsets = append(offsets, uint32(len(data)))
		}
		data = append(data, " Love Good Morning утро"...)
		for _, p := range patterns {
			var want []uint32
			for i, v := range values {
				if p.Match([]byte(v)) {
					want = append(want, uint32(i))
				}
			}
			if got := p.AppendMatches(nil, offsets, data); !reflect.DeepEqual(got, want) {
				t.Fatalf("round %d, %q over %q: %v, want %v", round, p.needle, values, got, want)
			}
		}
	}
}

func TestIndexFoldFindsNeedlesAtEveryOffset(t *testing.T) {
	t.Parallel()
	needles := []string{"a", "ab", "needle", "0123456789abcdefghij", "x-y", "9"}
	for _, n := range needles {
		p := Substring(n).IgnoreCase()
		for size := 0; size < 70; size++ {
			for at := 0; at+len(n) <= size; at++ {
				text := bytes.Repeat([]byte{'.'}, size)
				copy(text[at:], strings.ToUpper(n))
				if got := indexFold(text, p.needle, p.foldMask); got != at {
					t.Fatalf("%q at %d of %d bytes: found at %d", n, at, size, got)
				}
			}
			if got := indexFold(bytes.Repeat([]byte{'.'}, size), p.needle, p.foldMask); got != -1 {
				t.Fatalf("%q found at %d in text without it", n, got)
			}
		}
	}
}

func TestTokenHashesComeLongestFirstAndAgreeWithAppendHashes(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(31))
	pieces := []string{"a", "bb", "ccc", "Dddd", "ééé", "утро", "1", "22", " ", "-", ":", "\xff", "_", "😀"}
	for round := 0; round < 2000; round++ {
		var text strings.Builder
		for i, n := 0, r.Intn(12); i < n; i++ {
			text.WriteString(pieces[r.Intn(len(pieces))])
		}
		in := []byte(text.String())
		plain := AppendHashes(nil, in)
		ordered := AppendHashesLongestFirst(nil, in)
		tokens := splitTokens(nil, in)
		if len(tokens) != len(plain) || len(ordered) != len(plain) {
			t.Fatalf("%q: %d tokens, %d hashes in order, %d longest first", in, len(tokens), len(plain), len(ordered))
		}
		for i, token := range tokens {
			if one := AppendHashes(nil, token); len(one) != 1 || one[0] != plain[i] {
				t.Fatalf("%q: token %d is %q, which hashes to %v, not %v", in, i, token, one, plain[i])
			}
		}
		// The same hashes, and no token before a longer one.
		count := map[uint64]int{}
		for _, h := range plain {
			count[h]++
		}
		for _, h := range ordered {
			count[h]--
		}
		for h, n := range count {
			if n != 0 {
				t.Fatalf("%q: hash %x differs by %d between the two orders", in, h, n)
			}
		}
		lengths := map[uint64]int{}
		for _, token := range tokens {
			lengths[AppendHashes(nil, token)[0]] = len(token)
		}
		for i := 1; i < len(ordered); i++ {
			if lengths[ordered[i-1]] < lengths[ordered[i]] {
				t.Fatalf("%q: a token of %d bytes comes before one of %d", in, lengths[ordered[i-1]], lengths[ordered[i]])
			}
		}
	}
}

// indexFoldRef is a simple byte-by-byte reference implementation of indexFold.
func indexFoldRef(text, needle, mask []byte) int {
	n := len(needle)
	if n == 0 || n > len(text) {
		return -1
	}
	for i := 0; i+n <= len(text); i++ {
		ok := true
		for j := 0; j < n; j++ {
			if text[i+j]|mask[j] != needle[j] {
				ok = false

				break
			}
		}
		if ok {
			return i
		}
	}

	return -1
}

func TestPatternPaddingAndPickFoldPair(t *testing.T) {
	t.Parallel()
	// foldA, foldB, and foldSkip fit inside Pattern's existing 3-byte bool
	// padding (total size stays 96 bytes on 64-bit platforms).
	if unsafe.Sizeof(uintptr(0)) == 8 && unsafe.Sizeof(Pattern{}) != 96 {
		t.Fatalf("Pattern size = %d, want 96", unsafe.Sizeof(Pattern{}))
	}

	cases := []struct {
		needle   string
		wantA    byte
		wantB    byte
		wantSkip bool
	}{
		{"expected", 'x', 'p', false},
		{"service", 'v', 'c', false},
		{"connection", 'c', 'c', false},
		{"deadline", 'd', 'l', false},
		{"error_timeout", '_', 'm', true},
		{"status=503", '=', 'u', true},
		{"POST /", '/', 'p', true},
		{"user@host", '@', 'u', true},
		{"charg", 'g', 'c', false},
		{"tion", 'n', 'i', false},
		{"nnec", 'c', 'n', false},
	}
	for _, tc := range cases {
		p := Substring(tc.needle).IgnoreCase()
		if p.foldA == p.foldB {
			t.Fatalf("%q: foldA == foldB == %d", tc.needle, p.foldA)
		}
		gotA, gotB := p.needle[p.foldA], p.needle[p.foldB]
		if gotA != tc.wantA || gotB != tc.wantB || p.foldSkip != tc.wantSkip {
			t.Errorf("%q: got (%q@%d, %q@%d, skip=%v), want (%q, %q, skip=%v)",
				tc.needle, gotA, p.foldA, gotB, p.foldB, p.foldSkip, tc.wantA, tc.wantB, tc.wantSkip)
		}
	}

	// Tie-breaking by wider byte distance |a - b|.
	p := Substring("aeaeaea").IgnoreCase()
	if p.foldA != 0 || p.foldB != 6 {
		t.Errorf("tie distance on %q: got (%d, %d), want (0, 6)", p.needle, p.foldA, p.foldB)
	}

	// Needles longer than 256 bytes clamp anchor selection to [:256].
	longNeedle := strings.Repeat("a", 260) + "z"
	lp := Substring(longNeedle).IgnoreCase()
	if int(lp.foldA) >= 256 || int(lp.foldB) >= 256 || lp.foldA == lp.foldB {
		t.Errorf("long needle anchors out of range: (%d, %d)", lp.foldA, lp.foldB)
	}
}

func TestIndexFoldParityExhaustive(t *testing.T) {
	t.Parallel()
	needles := []string{
		"a", "z", "=", "@", "9",
		"ab", "a=", "_x", "@@",
		"error", "expected", "deadline", "service", "connection",
		"error_timeout", "status=503", "POST /", "dense:colon",
		"charg", "tion", "nnec", "a@b", "[x]",
		strings.Repeat("ab", 130) + "xyz",
	}
	r := rand.New(rand.NewSource(47))

	// Cover text lengths 0..512, unaligned starts 0..31, overlapping matches,
	// non-letter fold edge cases (@/`, [/{), and dense IndexByte cutover.
	for _, rawNeedle := range needles {
		p := Substring(rawNeedle).IgnoreCase()
		for _, size := range []int{0, 1, 2, 7, 8, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 255, 256, 260, 320, 512} {
			if size < len(rawNeedle) {
				buf := make([]byte, size)
				if got := p.index(buf, 0); got != -1 {
					t.Fatalf("%q in %dB: got %d, want -1", rawNeedle, size, got)
				}

				continue
			}
			positions := []int{0, size - len(rawNeedle)}
			for _, off := range []int{1, 7, 8, 15, 16, 31, 32, 63, 64, 127, 128, size / 2, size - len(rawNeedle) - 1} {
				if off >= 0 && off+len(rawNeedle) <= size {
					positions = append(positions, off)
				}
			}
			for _, at := range positions {
				alignOff := r.Intn(32)
				raw := make([]byte, alignOff+size)
				text := raw[alignOff:]
				fill := byte(':')
				if p.foldSkip {
					fill = p.needle[p.foldA]
				}
				for i := range text {
					if i%3 == 0 {
						text[i] = fill
					} else {
						text[i] = byte('a' + (i*7)%26)
					}
				}
				for j := 0; j < len(p.needle); j++ {
					c := p.needle[j]
					if c >= 'a' && c <= 'z' && (at+j)%2 == 0 {
						c -= 0x20
					}
					text[at+j] = c
				}
				want := indexFoldRef(text, p.needle, p.foldMask)
				if got := p.index(text, 0); got != want {
					t.Fatalf("p.index(%q) size=%d at=%d align=%d: got %d, want %d", rawNeedle, size, at, alignOff, got, want)
				}
				if got := indexFold(text, p.needle, p.foldMask); got != want {
					t.Fatalf("indexFold(%q) size=%d at=%d: got %d, want %d", rawNeedle, size, at, got, want)
				}
				if len(p.needle) >= 2 {
					if got := indexFold2SWAR(text, p.needle, p.foldMask, p.foldA, p.foldB); got != want {
						t.Fatalf("indexFold2SWAR(%q) size=%d at=%d: got %d, want %d", rawNeedle, size, at, got, want)
					}
				}
			}
		}
	}

	var data []byte
	offsets := []uint32{0}
	for i := 0; i < 600; i++ {
		if i%5 == 0 {
			data = append(data, "STATUS=503 POST /api ERROR_TIMEOUT Connection Expected "...)
		} else if i%3 == 0 {
			data = append(data, "a:b:c:d:e:f:g:h:i:j:k:l:m:n:o:p:q:r:s:t:u:v:w:x:y:z "...)
		} else {
			data = append(data, "alpha beta gamma delta epsilon zeta eta theta "...)
		}
		offsets = append(offsets, uint32(len(data)))
	}
	for _, rawNeedle := range []string{"a", "=", "ab", "status=503", "POST /", "error_timeout", "connection", "expected", "dense:colon", "absent"} {
		for _, p := range []Pattern{
			Substring(rawNeedle).IgnoreCase(),
			Word(rawNeedle).IgnoreCase(),
			Prefix(rawNeedle).IgnoreCase(),
		} {
			var want []uint32
			for i := 0; i < len(offsets)-1; i++ {
				if p.Match(data[offsets[i]:offsets[i+1]]) {
					want = append(want, uint32(i))
				}
			}
			got := p.AppendMatches(nil, offsets, data)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("AppendMatches(%q) got %d hits, want %d hits", rawNeedle, len(got), len(want))
			}
		}
	}
}

func FuzzIndexFoldParity(f *testing.F) {
	f.Add([]byte("Status=503 ERROR_TIMEOUT connection expected deadline"), []byte("error_timeout"), uint8(0))
	f.Add([]byte("::::::::::::::::::::::::::::::dense:colon"), []byte("dense:colon"), uint8(7))
	f.Add([]byte("a`b {X} [X] POST /api/v1"), []byte("POST /"), uint8(15))
	f.Add(make([]byte, 512), []byte("ab"), uint8(31))
	f.Fuzz(func(t *testing.T, raw, rawNeedle []byte, alignByte uint8) {
		if len(rawNeedle) == 0 || len(rawNeedle) > 300 {
			return
		}
		needleBytes := make([]byte, len(rawNeedle))
		for i, c := range rawNeedle {
			needleBytes[i] = c & 0x7F
		}
		p := Substring(string(needleBytes)).IgnoreCase()
		off := int(alignByte) & 31
		if off > len(raw) {
			off = 0
		}
		text := raw[off:]
		if len(text) > 512 {
			text = text[:512]
		}
		want := indexFoldRef(text, p.needle, p.foldMask)
		if got := p.index(text, 0); got != want {
			t.Fatalf("p.index(%q) in %dB (align=%d): got %d, want %d", p.needle, len(text), off, got, want)
		}
		if len(p.needle) == 1 && p.foldMask[0] != 0 {
			if got := indexFold1SWAR(text, p.needle[0]); got != want {
				t.Fatalf("indexFold1SWAR(%q): got %d, want %d", p.needle, got, want)
			}
		} else if len(p.needle) >= 2 {
			if got := indexFold2SWAR(text, p.needle, p.foldMask, p.foldA, p.foldB); got != want {
				t.Fatalf("indexFold2SWAR(%q): got %d, want %d", p.needle, got, want)
			}
		}
		if len(text) > 0 {
			offsets := []uint32{0}
			for pos := 0; pos < len(text); {
				step := int(text[pos]&31) + 1
				if pos+step > len(text) {
					step = len(text) - pos
				}
				pos += step
				offsets = append(offsets, uint32(pos))
			}
			var wantEntries []uint32
			for i := 0; i < len(offsets)-1; i++ {
				if indexFoldRef(text[offsets[i]:offsets[i+1]], p.needle, p.foldMask) >= 0 {
					wantEntries = append(wantEntries, uint32(i))
				}
			}
			gotEntries := p.AppendMatches(nil, offsets, text)
			if len(gotEntries) != len(wantEntries) {
				t.Fatalf("AppendMatches(%q): got %v, want %v", p.needle, gotEntries, wantEntries)
			}
			for i := range wantEntries {
				if gotEntries[i] != wantEntries[i] {
					t.Fatalf("AppendMatches(%q)[%d]: got %d, want %d", p.needle, i, gotEntries[i], wantEntries[i])
				}
			}
		}
	})
}
