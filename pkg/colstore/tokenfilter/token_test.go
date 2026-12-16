package tokenfilter

import (
	"bytes"
	"math/rand"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

func mustGlob(tb testing.TB, pattern string) Pattern {
	tb.Helper()
	p, err := Glob(pattern)
	if err != nil {
		tb.Fatal(err)
	}

	return p
}

func mustTokenRegexp(tb testing.TB, expr string) Pattern {
	tb.Helper()
	p, err := TokenRegexp(expr)
	if err != nil {
		tb.Fatal(err)
	}

	return p
}

func TestGlobMatchesATokenFromStartToEnd(t *testing.T) {
	t.Parallel()
	cases := []struct {
		glob, text string
		want       bool
	}{
		{"c?che", "the cache is cold", true},
		{"c?che", "CACHE", true},
		{"c?che", "caches", false},
		{"c?che", "cche", false},
		{"c?che", "c che", false},
		{"c?che", "c-che", false},
		{"c?che", "xcache", false},
		{"*tion", "connection refused", true},
		{"*tion", "Connection", true},
		{"*tion", "connections", false},
		{"*tion", "tion", true},
		{"*tion", "nationalization", true},
		{"*tion", "national", false},
		{"*nnec*", "reconnecting", true},
		{"*nnec*", "nnec", true},
		{"*nnec*", "nne c", false},
		{"charg*", "charged", true},
		{"charg*", "recharge", false},
		{"te?t*ing", "testing", true},
		{"te?t*ing", "textbooking", true},
		{"te?t*ing", "testin", false},
		{"a*b*c", "aXbYc", true},
		{"a*b*c", "abcbc", true},
		{"a*b*c", "abcb", false},
		{"a**b", "ab", true},
		{"???", "to the end", true},
		{"???", "to it", false},
		{"*", "x", true},
		{"*", " - ", false},
		{"?", "", false},
		{"gr??e", "GRÖSSE", false},
		{"gr??e", "Größe", true},
		{"gr*e", "GRÖSSE", true},
		{"*ö?e", "größe", true},
		{"ут*", "доброе УТРО", true},
		{"*тро", "доброе УТРО", true},
		{"у?ро", "утро", true},
		{"у?ро", "утром", false},
		// A token that is ASCII but for the Kelvin sign keeps it.
		{"k?", "Kb", false},
		{"?b", "Kb", true},
		{"*b", "Kb", true},
		// A separator in the pattern stands between two tokens.
		{"web-0?", "host web-01 is up", true},
		{"web-0?", "host web01 is up", false},
		{"api/v?/users*", "GET /api/v1/users/7", true},
		{"error", "an ERROR here", true},
		{"error", "errors", false},
	}
	for _, c := range cases {
		if got := mustGlob(t, c.glob).Match([]byte(c.text)); got != c.want {
			t.Errorf("%q in %q: %v, want %v", c.glob, c.text, got, c.want)
		}
	}
}

// loweredTokens returns the tokens of text as a test of one token compares
// them with pattern: with their ASCII letters lowered, and every letter
// when the pattern, lowered, holds one outside ASCII.
func loweredTokens(pattern string, text []byte) [][]byte {
	if !isASCII(appendLower(nil, []byte(pattern))) {
		return splitTokens(nil, appendLower(nil, text))
	}
	var out [][]byte
	for _, token := range splitTokens(nil, text) {
		out = append(out, bytes.Map(func(r rune) rune {
			if r >= 'A' && r <= 'Z' {
				r += 'a' - 'A'
			}

			return r
		}, token))
	}

	return out
}

// referenceGlob reports whether a token of text, lowered, matches the glob
// as a regular expression matches it.
func referenceGlob(glob string, text []byte) bool {
	var b strings.Builder
	b.WriteString("(?s)^")
	for _, r := range string(appendLower(nil, []byte(glob))) {
		switch r {
		case '*':
			b.WriteString(".*")
		case '?':
			b.WriteString(".")
		default:
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	b.WriteString("$")
	re := regexp.MustCompile(b.String())
	for _, token := range loweredTokens(glob, text) {
		if re.Match(token) {
			return true
		}
	}

	return false
}

var tokenVocab = []string{
	"a", "ab", "abc", "cache", "CACHE", "caches", "connection", "Connection", "connect", "nation", "tion", "x1", "200",
	"größe", "GRÖSSE", "Größe", "öl", "ÖL", "утро", "УТРО", "утром", "k", "K", "kb", "Kb", "i", "İ", "ök",
	"Ⱥ", "ⱥb", "\U0001d4b3x", "東京",
}

// randomGlob puts wildcards in the place of runes of a word of vocab.
func randomGlob(r *rand.Rand, vocab []string) string {
	var b strings.Builder
	for _, c := range vocab[r.Intn(len(vocab))] {
		switch r.Intn(6) {
		case 0:
			b.WriteByte('?')
		case 1:
			b.WriteByte('*')
		case 2:
			b.WriteString("*")
			b.WriteRune(c)
		default:
			b.WriteRune(c)
		}
	}
	if r.Intn(4) == 0 {
		b.WriteByte('*')
	}

	return b.String()
}

func TestGlobAgreesWithARegexpOnEachToken(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(23))
	matched, tested := 0, 0
	for round := 0; round < 60000; round++ {
		vocab := tokenVocab[:2+r.Intn(len(tokenVocab)-1)]
		glob := randomGlob(r, vocab)
		if !strings.ContainsAny(glob, "*?") {
			continue
		}
		text := randomPhraseText(r, vocab, r.Intn(8))
		if round%5 == 0 {
			text = randomText(r, r.Intn(12))
		}
		got, want := mustGlob(t, glob).Match(text), referenceGlob(glob, text)
		if got != want {
			t.Fatalf("%q in %q: %v, want %v", glob, text, got, want)
		}
		tested++
		if got {
			matched++
		}
	}
	if matched < 5000 || tested-matched < 5000 {
		t.Fatalf("%d of %d texts matched", matched, tested)
	}
}

func TestTokenRegexpMatchesATokenFromStartToEnd(t *testing.T) {
	t.Parallel()
	cases := []struct {
		expr, text string
		want       bool
	}{
		{"c.che", "the cache is cold", true},
		{"c.che", "CACHE", true},
		{"c.che", "caches", false},
		{"c.che", "c che", false},
		{"c.che", "c-che", false},
		{"c.che", "xcache", false},
		{"conn(ect|ection)s?", "connections", true},
		{"conn(ect|ection)s?", "disconnect", false},
		{"[0-9]{3}", "got 500", true},
		{"[0-9]{3}", "got 5000", false},
		{"[a-z]+ing", "Reconnecting now", true},
		{"[a-z]+ing", "ing", false},
		{".*", "x", true},
		{".*", "--", false},
		{"a|b", "c b", true},
		{"foo-bar", "foo-bar", false},
		{"gr.+e", "GRÖSSE", true},
		{"ут.о", "УТРО", true},
		// A letter that has one case only is searched as it is written.
		{"[İ].*", "Straße İstanbul K", true},
		{"[İ]stanbul", "İSTANBUL", true},
		{"[İ].*", "istanbul", false},
		{"", "anything", false},
	}
	for _, c := range cases {
		if got := mustTokenRegexp(t, c.expr).Match([]byte(c.text)); got != c.want {
			t.Errorf("/%s/ in %q: %v, want %v", c.expr, c.text, got, c.want)
		}
	}
	if _, err := TokenRegexp("a("); err == nil {
		t.Error("an expression that does not parse compiled")
	}
}

func referenceTokenRegexp(expr string, text []byte) bool {
	re := regexp.MustCompile("(?i)^(?:" + expr + ")$")
	for _, token := range splitTokens(nil, text) {
		if re.Match(token) {
			return true
		}
	}

	return false
}

var tokenExprs = []string{
	"c.che", "conn.*", ".*tion", "[a-z]+", "[0-9]+", "a.?c?", "(ab|kb)c?", "gr..?e", ".*ö.*", "ут.*", ".+k", "k.", "..",
	"x[0-9]", "nation|cache|200", "[^a]+", "\\pL+", "c[a-z]*s", "i", "ö[lk]",
}

func TestTokenRegexpAgreesWithTheLibraryOnEachToken(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(29))
	patterns := make([]Pattern, len(tokenExprs))
	for i, expr := range tokenExprs {
		patterns[i] = mustTokenRegexp(t, expr)
	}
	matched := 0
	for round := 0; round < 40000; round++ {
		i := r.Intn(len(tokenExprs))
		text := randomPhraseText(r, tokenVocab, r.Intn(8))
		if round%5 == 0 {
			text = randomText(r, r.Intn(12))
		}
		got, want := patterns[i].Match(text), referenceTokenRegexp(tokenExprs[i], text)
		if got != want {
			t.Fatalf("/%s/ in %q: %v, want %v", tokenExprs[i], text, got, want)
		}
		if got {
			matched++
		}
	}
	if matched < 5000 || matched > 35000 {
		t.Fatalf("%d texts matched", matched)
	}
}

func TestFuzzyCountsEdits(t *testing.T) {
	t.Parallel()
	cases := []struct {
		word   string
		edits  int
		prefix int
		swaps  bool
		text   string
		want   bool
	}{
		{"connection", 1, 0, true, "a connection here", true},
		{"connection", 1, 0, true, "conection", true},
		{"connection", 1, 0, true, "connnection", true},
		{"connection", 1, 0, true, "connecti0n", true},
		{"connection", 1, 0, true, "connectoin", true},
		{"connection", 1, 0, false, "connectoin", false},
		{"connection", 2, 0, false, "connectoin", true},
		{"connection", 1, 0, true, "conecton", false},
		{"connection", 2, 0, true, "conecton", true},
		{"connection", 2, 0, true, "conectn", false},
		{"connection", 1, 0, true, "CONNECTIONS", true},
		{"connection", 1, 0, true, "connect ion", false},
		{"connection", 1, 3, true, "xonnection", false},
		{"connection", 1, 3, true, "conection", true},
		{"connection", 1, 0, true, "xonnection", true},
		{"connection", 2, 9, true, "connectiox", true},
		{"connection", 2, 9, true, "connectixn", false},
		{"connection", 2, 10, true, "connection", true},
		{"connection", 2, 10, true, "connections", true},
		{"connection", 2, 10, true, "connectionless", false},
		{"connection", 0, 0, true, "conection", false},
		{"connection", 0, 0, true, "Connection", true},
		{"ab", 1, 0, true, "ba", true},
		{"ab", 1, 0, true, "b", true},
		{"ab", 1, 0, true, "abc", true},
		{"ab", 1, 0, true, "bca", false},
		// A swap is not edited again: ca to abc is three edits.
		{"ca", 2, 0, true, "abc", false},
		{"a", 1, 0, true, "b", true},
		{"a", 1, 0, true, "-", false},
		{"größe", 1, 0, true, "Grösse", false},
		{"größe", 2, 0, true, "Grösse", true},
		{"größe", 1, 0, true, "grße", true},
		{"größe", 2, 0, true, "grosse", false},
		{"größe", 1, 0, true, "GROßE", true},
		{"утро", 1, 0, true, "УТРОМ", true},
		{"утро", 1, 0, true, "урто", true},
		{"утро", 1, 2, true, "итро", false},
		{"cafe", 1, 0, true, "café", true},
		{"", 2, 0, true, "anything", false},
	}
	for _, c := range cases {
		if got := Fuzzy(c.word, c.edits, c.prefix, c.swaps).Match([]byte(c.text)); got != c.want {
			t.Errorf("%q~%d prefix %d swaps %v in %q: %v, want %v", c.word, c.edits, c.prefix, c.swaps, c.text, got, c.want)
		}
	}
}

// referenceDistance returns the edits between a and b by the table of
// distances.
func referenceDistance(a, b []rune, swaps bool) int {
	d := make([][]int, len(a)+1)
	for i := range d {
		d[i] = make([]int, len(b)+1)
		d[i][0] = i
	}
	for j := range d[0] {
		d[0][j] = j
	}
	for i := 1; i <= len(a); i++ {
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			d[i][j] = min(d[i-1][j-1]+cost, d[i-1][j]+1, d[i][j-1]+1)
			if swaps && i > 1 && j > 1 && a[i-1] == b[j-2] && a[i-2] == b[j-1] {
				d[i][j] = min(d[i][j], d[i-2][j-2]+1)
			}
		}
	}

	return d[len(a)][len(b)]
}

func referenceFuzzy(word string, edits, prefix int, swaps bool, text []byte) bool {
	w := []rune(string(appendLower(nil, []byte(word))))
	prefix = min(prefix, len(w))
	for _, token := range loweredTokens(word, text) {
		tok := []rune(string(token))
		if len(tok) < prefix || string(tok[:prefix]) != string(w[:prefix]) {
			continue
		}
		if referenceDistance(w[prefix:], tok[prefix:], swaps) <= edits {
			return true
		}
	}

	return false
}

// mutate returns word with up to n characters put in, taken out, replaced
// or exchanged.
func mutate(r *rand.Rand, word string, n int) string {
	runes := []rune(word)
	letters := []rune("abcnoktix1öкİK")
	for ; n > 0 && len(runes) > 0; n-- {
		i := r.Intn(len(runes))
		switch r.Intn(4) {
		case 0:
			runes = append(runes[:i], append([]rune{letters[r.Intn(len(letters))]}, runes[i:]...)...)
		case 1:
			runes = append(runes[:i], runes[i+1:]...)
		case 2:
			runes[i] = letters[r.Intn(len(letters))]
		default:
			if i+1 < len(runes) {
				runes[i], runes[i+1] = runes[i+1], runes[i]
			}
		}
	}

	return string(runes)
}

func TestFuzzyAgreesWithTheTableOfDistances(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(31))
	long := strings.Repeat("abcdefghij", 7)
	words := append([]string{long, long[:64], long[:65], "sixtyfour" + long[:55]}, tokenVocab...)
	matched, tested := 0, 0
	for round := 0; round < 80000; round++ {
		word := words[r.Intn(len(words))]
		edits, prefix, swaps := r.Intn(3), r.Intn(4)*r.Intn(2), r.Intn(2) == 0
		var text []byte
		for i, n := 0, r.Intn(4); i < n; i++ {
			text = append(text, mutate(r, words[r.Intn(len(words))], r.Intn(4))...)
			text = append(text, ' ')
		}
		text = append(text, mutate(r, word, r.Intn(4))...)
		got, want := Fuzzy(word, edits, prefix, swaps).Match(text), referenceFuzzy(word, edits, prefix, swaps, text)
		if got != want {
			t.Fatalf("%q~%d prefix %d swaps %v in %q: %v, want %v", word, edits, prefix, swaps, text, got, want)
		}
		tested++
		if got {
			matched++
		}
	}
	if matched < 10000 || tested-matched < 10000 {
		t.Fatalf("%d of %d texts matched", matched, tested)
	}
}

func tokenPatterns(tb testing.TB) []Pattern {
	return []Pattern{
		mustGlob(tb, "c?che"), mustGlob(tb, "*tion"), mustGlob(tb, "*nnec*"), mustGlob(tb, "a*"), mustGlob(tb, "??"),
		mustGlob(tb, "*"), mustGlob(tb, "gr*e"), mustGlob(tb, "ут?о"), mustGlob(tb, "c*n*n"), mustGlob(tb, "a*-a*"),
		mustTokenRegexp(tb, "c.che"), mustTokenRegexp(tb, "[0-9]+"), mustTokenRegexp(tb, ".*tion"),
		mustTokenRegexp(tb, "conn(ect|ection)"), mustTokenRegexp(tb, "a-b"), mustTokenRegexp(tb, "гр|ут.*"),
		Fuzzy("connection", 1, 0, true), Fuzzy("connection", 2, 3, false), Fuzzy("cache", 1, 0, true),
		Fuzzy("größe", 1, 0, true), Fuzzy("ab", 1, 1, true), Fuzzy("утро", 2, 0, true),
	}
}

func TestTokenTestsAppendMatchesAgreeWithMatchPerValue(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(37))
	patterns := tokenPatterns(t)
	matched := make([]int, len(patterns))
	for round := 0; round < 300; round++ {
		var data []byte
		offsets := []uint32{0}
		// Values start past the beginning of data, as dictionary pages do.
		if round%2 == 1 {
			data = append(data, "cache connection nation"...)
			offsets[0] = uint32(len(data))
		}
		var values [][]byte
		for i, n := 0, r.Intn(60); i < n; i++ {
			v := randomPhraseText(r, tokenVocab, r.Intn(7))
			// A value that ends in a token runs into the next one.
			v = bytes.TrimRight(v, " ,-\n_= \xff")
			values = append(values, v)
			data = append(data, v...)
			offsets = append(offsets, uint32(len(data)))
		}
		data = append(data, "cache connection nation"...)
		for k, p := range patterns {
			var want []uint32
			for i, v := range values {
				if p.Match(v) {
					want = append(want, uint32(i))
				}
			}
			matched[k] += len(want)
			if got := p.AppendMatches(nil, offsets, data); !reflect.DeepEqual(got, want) {
				t.Fatalf("round %d, pattern %d over %q: %v, want %v", round, k, values, got, want)
			}
		}
	}
	for k, n := range matched {
		// No token holds the separator of the two patterns that ask for one.
		if never := k == 14; (n == 0) != never {
			t.Errorf("pattern %d matched %d values", k, n)
		}
	}
}

func TestTokenTestsWithinAdmitEveryTextThatMatches(t *testing.T) {
	t.Parallel()
	sets := setsOf("cx", "a", "c", "h", "e", " ", "n", "a", "t", "i", "o", "n")
	for _, c := range []struct {
		p    Pattern
		want bool
	}{
		{mustGlob(t, "c?che"), true},
		{mustGlob(t, "*tion"), true},
		{mustGlob(t, "*sion"), false},
		{mustGlob(t, "??"), true},
		{mustTokenRegexp(t, "c.che"), true},
		{mustTokenRegexp(t, "c.chx"), false},
		{mustTokenRegexp(t, "a-b"), false},
		{Fuzzy("cache", 1, 0, true), true},
		{Fuzzy("cache", 1, 2, true), true},
		{Fuzzy("nation", 1, 2, true), true},
		{Fuzzy("motion", 1, 2, true), false},
	} {
		if got := c.p.Within(sets); got != c.want {
			t.Errorf("within: %v, want %v", got, c.want)
		}
	}
}

// A layout of bytes that a matching text can have is not ruled out, also
// for a pattern that reads the text lowered, whose anchor is no byte string
// of the text as it stands.
func TestTokenTestsWithinAdmitEveryLayoutThatHoldsAMatch(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(41))
	alphabet := []byte("abAB1:- .\xc3\xa9\x89")
	patterns := append(tokenPatterns(t), mustGlob(t, "a?"), mustGlob(t, "*b"), mustGlob(t, "é?"), mustGlob(t, "*é"),
		mustGlob(t, "aé*"), mustGlob(t, "?b1"), Fuzzy("abé", 1, 1, true), Fuzzy("ab1", 1, 2, true), Fuzzy("éa", 1, 0, false),
		mustTokenRegexp(t, "a.b"), mustTokenRegexp(t, "[é]b"), mustTokenRegexp(t, "é+a"), mustTokenRegexp(t, "ab1?"))
	held, ruledOut := 0, 0
	for round := 0; round < 6000; round++ {
		sets := make([]ByteSet, 1+r.Intn(7))
		for i := range sets {
			for k := 0; k <= r.Intn(3); k++ {
				sets[i].Add(alphabet[r.Intn(len(alphabet))])
			}
		}
		p := patterns[r.Intn(len(patterns))]
		matched := false
		for try := 0; try < 100 && !matched; try++ {
			drawn := make([]byte, len(sets))
			for i := range drawn {
				for {
					if b := alphabet[r.Intn(len(alphabet))]; sets[i].Has(b) {
						drawn[i] = b

						break
					}
				}
			}
			matched = p.Match(drawn)
		}
		within := p.Within(sets)
		if matched && !within {
			t.Fatalf("round %d: a text of the layout holds a pattern that the layout rules out", round)
		}
		if matched {
			held++
		}
		if !within {
			ruledOut++
		}
	}
	if held < 300 || ruledOut < 300 {
		t.Fatalf("%d layouts held a match and %d were ruled out", held, ruledOut)
	}
}

func TestTokenTestKeysTellPatternsApart(t *testing.T) {
	t.Parallel()
	patterns := append(tokenPatterns(t), Word("cache").IgnoreCase(), Prefix("cache").IgnoreCase(),
		mustRegexp(t, "c.che"), Fuzzy("cache", 2, 0, true), Fuzzy("cache", 1, 1, true), Fuzzy("cache", 1, 0, false))
	seen := map[string]int{}
	for i, p := range patterns {
		key := string(p.AppendKey(nil))
		if j, ok := seen[key]; ok {
			t.Errorf("patterns %d and %d share a key", j, i)
		}
		seen[key] = i
	}
	if a, b := mustGlob(t, "C?CHE").AppendKey(nil), mustGlob(t, "c?che").AppendKey(nil); !bytes.Equal(a, b) {
		t.Error("two spellings of one glob have different keys")
	}
}

func TestTokenTestsReportNoTokens(t *testing.T) {
	t.Parallel()
	for i, p := range tokenPatterns(t) {
		if tokens := p.Tokens(nil); len(tokens) != 0 {
			t.Errorf("pattern %d reports tokens %v", i, tokens)
		}
		if _, ok := p.AppendWord(nil); ok {
			t.Errorf("pattern %d is taken for one word", i)
		}
		if _, ok := p.Number(); ok {
			t.Errorf("pattern %d is taken for a number", i)
		}
	}
}

// BenchmarkTokenTests compares the tests of one token with the regular
// expressions over the whole text that stood in for them.
func BenchmarkTokenTests(b *testing.B) {
	offsets, data := benchValues(16384)
	for _, c := range []struct {
		name string
		p    Pattern
	}{
		{"glob/inside", mustGlob(b, "*nnec*")},
		{"glob/ending", mustGlob(b, "*tion")},
		{"glob/one", mustGlob(b, "c?che")},
		{"glob/absent", mustGlob(b, "c?chy")},
		{"glob/no literal", mustGlob(b, "?????")},
		{"glob as regexp/ending", mustRegexp(b, globRegexp("*tion"))},
		{"glob as regexp/one", mustRegexp(b, globRegexp("c?che"))},
		{"regexp/literal", mustTokenRegexp(b, "c.che")},
		{"regexp/no literal", mustTokenRegexp(b, "[a-z]{5}[0-9]")},
		{"regexp over text/literal", mustRegexp(b, `(?i)(?:^|[^a-z0-9])c[a-z0-9]che(?:[^a-z0-9]|$)`)},
		{"fuzzy/1", Fuzzy("connection", 1, 0, true)},
		{"fuzzy/2", Fuzzy("connection", 2, 0, true)},
		{"fuzzy/2 absent", Fuzzy("kannektian", 2, 0, true)},
		{"fuzzy/2 prefix", Fuzzy("connection", 2, 3, true)},
	} {
		b.Run(c.name, func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			var dst []uint32
			for b.Loop() {
				dst = c.p.AppendMatches(dst[:0], offsets, data)
			}
			b.ReportMetric(float64(len(dst)), "values")
		})
	}
}
