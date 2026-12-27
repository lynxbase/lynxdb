package tokenfilter

import (
	"bytes"
	"math/rand"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
)

func TestPhraseMatchesWordsInOrder(t *testing.T) {
	t.Parallel()
	cases := []struct {
		p    Pattern
		text string
		want bool
	}{
		{Phrase("expected 200 got 500", 0), "post to email service expected 200, got 500", true},
		{Phrase("expected 200, got 500", 0), "expected 200 got 500", true},
		{Phrase("expected 200 got 500", 0), "EXPECTED\t200 --- Got\n500!", true},
		{Phrase("expected 200 got 500", 0), "expected 200 got 5000", false},
		{Phrase("expected 200 got 500", 0), "unexpected 200 got 500", false},
		{Phrase("expected 200 got 500", 0), "expected 200 and got 500", false},
		{Phrase("expected 200 got 500", 0), "got 500 expected 200", false},
		{Phrase("expected 200 got 500", 0), "expected 200 got", false},
		{Phrase("expected 200 got 500", 0), "200 got 500", false},
		{Phrase("a b", 0), "a b", true},
		{Phrase("a b", 0), "a", false},
		{Phrase("a b", 0), "", false},
		{Phrase("a b", 0), "ab", false},
		{Phrase("a b", 0), "a a b", true},
		{Phrase("a a b", 0), "a b a a a b", true},
		{Phrase("a a b", 0), "a b a b", false},
		{Phrase("to be or not to be", 0), "To be, or not to be: that is the question", true},
		{Phrase("to be or not to be", 0), "to be or to be not", false},
		{Phrase("did plc abc", 0), "at://did:plc:abc/app.bsky.feed.post", true},
		{Phrase("good morning", 0), "Good\u00a0morning—all", true},
		{Phrase("good morning", 0), "good😀morning", true},
		{Phrase("good morning", 0), "good\xffmorning", true},
		{Phrase("good morning", 0), "goodámorning", false},
		{Phrase("доброе утро", 0), "Всем ДОБРОЕ, утро.", true},
		{Phrase("доброе утро", 0), "недоброе утро", false},
		{Phrase("доброе утро", 0), "доброе утром", false},
		{Phrase("error größe", 0), "ERROR: GRÖSSE", false},
		{Phrase("error größe", 0), "Error (Größe)", true},
		{Phrase("größe error", 0), "GRÖßE - error", true},
		{Phrase("größe error", 0), "größen error", false},
		// A token that is ASCII but for the Kelvin sign keeps it, and so is
		// not the word kb, while one with another letter outside ASCII
		// lowers it.
		{Phrase("kb größe", 0), "\u212ab größe", false},
		{Phrase("kb größe", 0), "KB Größe", true},
		{Phrase("größe öl\u212a", 0), "größe ÖLK", true},
		{Phrase("  ", 0), "anything", false},
		{Phrase("love", 0), "I LOVE it", true},
		{Phrase("love", 0), "glove", false},
	}
	for _, c := range cases {
		if got := c.p.Match([]byte(c.text)); got != c.want {
			t.Errorf("%q: %v, want %v", c.text, got, c.want)
		}
	}
}

func TestPhrasePrefixLetsTheLastWordGoOn(t *testing.T) {
	t.Parallel()
	cases := []struct {
		query, text string
		want        bool
	}{
		{"connection ref", "Connection refused", true},
		{"connection ref", "connection: REFUSED", true},
		{"connection ref", "connection ref", true},
		{"connection ref", "connections refused", false},
		{"connection ref", "connection xrefused", false},
		{"connection ref", "connection", false},
		{"alexander mil", "Alexander Milne", true},
		{"alexander mil", "Alexander A. Milne", false},
		{"утро до", "Утро доброе", true},
		{"утро до", "утро недоброе", false},
		{"error grö", "error GRÖßE", true},
		{"error grö", "error gross", false},
		{"größe err", "Größe: errors", true},
		{"größe k", "größe \u212aelvin", false},
		{"öl grö", "ÖL größe", true},
		{"cry", "the cryptography", true},
		{"cry", "decrypt", false},
	}
	for _, c := range cases {
		if got := PhrasePrefix(c.query, 0).Match([]byte(c.text)); got != c.want {
			t.Errorf("%q in %q: %v, want %v", c.query, c.text, got, c.want)
		}
	}
}

func TestPhraseSlopCountsMoves(t *testing.T) {
	t.Parallel()
	cases := []struct {
		query string
		slop  int
		text  string
		want  bool
	}{
		{"failed order", 2, "failed to place order", true},
		{"failed order", 1, "failed to place order", false},
		{"failed order", 2, "order failed", true},
		{"failed order", 1, "order failed", false},
		{"failed order", 2, "failed a b c order", false},
		{"failed order", 2, "order x failed", false},
		{"failed order", 3, "order x failed", true},
		{"a b c", 2, "a c b", true},
		{"a b c", 1, "a c b", false},
		{"a b c", 2, "c b a", false},
		{"a b c", 4, "c b a", true},
		{"a b c", 1, "a x b c", true},
		{"a b c", 1, "a x b x c", false},
		{"a b c", 2, "a x b x c", true},
		// A word takes a token of its own.
		{"a a", 5, "a", false},
		{"a a", 5, "a b", false},
		{"a a", 0, "a a", true},
		{"a a", 1, "a x a", true},
		{"a a", 0, "a x a", false},
		{"a b a", 2, "a b", false},
		{"a b a", 2, "b a a", true},
		{"a b a", 1, "b a a", false},
		{"alan milne", 2, "Alan Alexander Milne", true},
		{"alan milne", 2, "Milne, Alan", true},
		{"alan milne", 2, "Alan x y z Milne", false},
		{"утро доброе", 2, "Доброе утро", true},
		{"утро доброе", 1, "Доброе утро", false},
		// Of several anchors, one has the other word within the slop.
		{"failed order", 1, "order a b c failed d e f order g failed x order", true},
		{"failed order", 1, "order a b c failed d e f order g h failed", false},
		{"failed order", 100, "order a b c failed", true},
		{"failed order", 100, "failed a b c d e f g h i j k l m n o p q r s t u v w x y z order", true},
		{"failed order", 24, "failed a b c d e f g h i j k l m n o p q r s t u v w x y z order", false},
		{"failed order", 25, "failed a b c d e f g h i j k l m n o p q r s t u v w x y z order", false},
		{"failed order", 26, "failed a b c d e f g h i j k l m n o p q r s t u v w x y z order", true},
	}
	for _, c := range cases {
		if got := Phrase(c.query, c.slop).Match([]byte(c.text)); got != c.want {
			t.Errorf("%q~%d in %q: %v, want %v", c.query, c.slop, c.text, got, c.want)
		}
	}
	prefixes := []struct {
		query string
		slop  int
		text  string
		want  bool
	}{
		{"alan mil", 2, "Alan Alexander Milne", true},
		{"alan mil", 2, "Milne, Alan", true},
		{"alan mil", 0, "Alan Alexander Milne", false},
		// The token fail is the first word and may not be the last too.
		{"fail fa", 3, "fail", false},
		{"fail fa", 3, "fail x fast", true},
		{"fail fa", 0, "fail failed", true},
		{"fail fa", 2, "failed fail", true},
		{"fail fa", 1, "failed fail", false},
		// A token with the Kelvin sign is the word kö and does not start
		// with k, so the token it leaves has to be the last word.
		{"kö k", 2, "kö \u212aö", true},
		{"kö k", 1, "kö \u212aö", false},
		{"kö kö k", 3, "kö \u212aö \u212aö", true},
		{"kö kö k", 3, "\u212aö kö \u212aö", true},
		{"kö kö k", 2, "\u212aö kö \u212aö", true},
		{"kö kö k", 1, "\u212aö kö \u212aö", false},
	}
	for _, c := range prefixes {
		if got := PhrasePrefix(c.query, c.slop).Match([]byte(c.text)); got != c.want {
			t.Errorf("prefix %q~%d in %q: %v, want %v", c.query, c.slop, c.text, got, c.want)
		}
	}
}

// phraseWords returns the folded words of a query.
func phraseWords(query string) [][]byte {
	var words [][]byte
	for _, t := range splitTokens(nil, []byte(query)) {
		words = append(words, AppendFolded(nil, appendLower(nil, t)))
	}

	return words
}

// referencePhrase is what a phrase matches, stated on the tokens of the
// text: it tries every choice of a token for each word.
func referencePhrase(query string, slop int, prefix bool, text []byte) bool {
	words := phraseWords(query)
	if len(words) == 0 {
		return false
	}
	tokens := splitTokens(nil, text)
	is := func(j int, token []byte) bool {
		if prefix && j == len(words)-1 {
			return Prefix(string(words[j])).IgnoreCase().Match(token)
		}

		return Word(string(words[j])).IgnoreCase().Match(token)
	}
	taken := make([]bool, len(tokens))
	var place func(j, lo, hi int) bool
	place = func(j, lo, hi int) bool {
		if j == len(words) {
			return true
		}
		for p, token := range tokens {
			if taken[p] || !is(j, token) {
				continue
			}
			nlo, nhi := min(lo, p-j), max(hi, p-j)
			if j == 0 {
				nlo, nhi = p, p
			}
			if nhi-nlo > slop {
				continue
			}
			taken[p] = true
			ok := place(j+1, nlo, nhi)
			taken[p] = false
			if ok {
				return true
			}
		}

		return false
	}

	return place(0, 0, 0)
}

// randomPhraseText joins words of vocab by separators.
func randomPhraseText(r *rand.Rand, vocab []string, n int) []byte {
	seps := []string{" ", " ", ", ", "-", "\n", "_", "  ", "\u00a0", "\xff", "=", ""}
	var b bytes.Buffer
	for i := 0; i < n; i++ {
		b.WriteString(vocab[r.Intn(len(vocab))])
		b.WriteString(seps[r.Intn(len(seps))])
	}

	return b.Bytes()
}

// phraseSlops holds slops whose matches read the tokens around an anchor
// and, from 31 on for a phrase of four words, the whole text.
var phraseSlops = []int{1, 1, 2, 2, 3, 4, 5, 7, 29, 30, 31, 100}

var phraseVocab = []string{
	"a", "b", "A", "ab", "abc", "fail", "failed", "FAIL", "order", "Order", "x", "200", "20",
	"größe", "GRÖSSE", "Größe", "öl", "ÖL", "утро", "УТРО", "k", "\u212a", "kb", "\u212ab", "i", "İ", "ö\u212a", "ök",
	"kö", "\u212aö",
}

func TestPhraseAgreesWithEveryChoiceOfTokens(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(11))
	matched := map[bool]int{}
	for round := 0; round < 60000; round++ {
		vocab := phraseVocab[:2+r.Intn(len(phraseVocab)-1)]
		var query []string
		for i, n := 0, 1+r.Intn(4); i < n; i++ {
			query = append(query, vocab[r.Intn(len(vocab))])
		}
		q := strings.Join(query, " ")
		slop, prefix := 0, r.Intn(3) == 0
		if r.Intn(2) == 0 {
			slop = phraseSlops[r.Intn(len(phraseSlops))]
		}
		text := randomPhraseText(r, vocab, r.Intn(9)+r.Intn(2)*r.Intn(8))
		p := Phrase(q, slop)
		if prefix {
			p = PhrasePrefix(q, slop)
		}
		got, want := p.Match(text), referencePhrase(q, slop, prefix, text)
		if got != want {
			t.Fatalf("%q~%d prefix=%v in %q: %v, want %v", q, slop, prefix, text, got, want)
		}
		if got && len(query) > 1 {
			matched[slop != 0]++
		}
	}
	if matched[false] < 500 || matched[true] < 500 {
		t.Fatalf("too few texts matched: %d in order, %d with slop", matched[false], matched[true])
	}
}

func FuzzPhrase(f *testing.F) {
	f.Add("failed order", "failed to place order", uint8(2), false)
	f.Add("a a", "a x a", uint8(1), false)
	f.Add("fail fa", "failed fail", uint8(2), true)
	f.Add("größe k", "GRÖSSE \u212aelvin", uint8(0), true)
	f.Add("İ x", "i\u0307 x", uint8(0), false)
	f.Fuzz(func(t *testing.T, query, text string, slop uint8, prefix bool) {
		if len(phraseWords(query)) > 5 || len(splitTokens(nil, []byte(text))) > 12 {
			t.Skip()
		}
		n := 0
		if slop != 0 {
			n = phraseSlops[int(slop)%len(phraseSlops)]
		}
		p := Phrase(query, n)
		if prefix {
			p = PhrasePrefix(query, n)
		}
		got := p.Match([]byte(text))
		if want := referencePhrase(query, n, prefix, []byte(text)); got != want {
			t.Fatalf("%q~%d prefix=%v in %q: %v, want %v", query, n, prefix, text, got, want)
		}
		if got {
			checkPhraseTokens(t, p, []byte(text))
		}
	})
}

// checkPhraseTokens fails when text, which holds p, lacks a token of p.
func checkPhraseTokens(t *testing.T, p Pattern, text []byte) {
	t.Helper()
	have := AppendHashes(nil, text)
	for _, h := range p.Tokens(nil) {
		if !slices.Contains(have, h) {
			t.Fatalf("%q holds the phrase and lacks one of its tokens", text)
		}
	}
}

func TestPhraseTokensAreHeldWhereItMatches(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(13))
	matched := 0
	for round := 0; round < 40000; round++ {
		vocab := phraseVocab[:2+r.Intn(len(phraseVocab)-1)]
		q := vocab[r.Intn(len(vocab))] + " " + vocab[r.Intn(len(vocab))] + " " + vocab[r.Intn(len(vocab))]
		p := Phrase(q, r.Intn(3))
		if round%3 == 0 {
			p = PhrasePrefix(q, r.Intn(3))
		}
		text := randomPhraseText(r, vocab, r.Intn(8))
		if p.Match(text) {
			matched++
			checkPhraseTokens(t, p, text)
		}
	}
	if matched < 1000 {
		t.Fatalf("only %d texts matched", matched)
	}
}

func TestPhraseTokensAreItsWholeWords(t *testing.T) {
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
		{Phrase("Good morning", 0), hashes("morning", "good")},
		{Phrase("to be or not to be", 3), hashes("not", "to", "be", "or")},
		{PhrasePrefix("big crypto", 0), hashes("big")},
		{PhrasePrefix("big big", 0), hashes("big")},
		{Phrase("Größe ERROR", 0), hashes("größe", "error")},
	}
	for _, c := range cases {
		if got := c.p.Tokens(nil); !reflect.DeepEqual(got, c.want) {
			t.Errorf("tokens %v, want %v", got, c.want)
		}
	}
	if got, want := Phrase("Good morning", 0).AppendTokenWords(nil), [][]byte{[]byte("morning"), []byte("good")}; !reflect.DeepEqual(got, want) {
		t.Errorf("token words %q, want %q", got, want)
	}
	if n := Phrase("Good morning", 0).LongestToken(); n != len("morning") {
		t.Errorf("longest token %d", n)
	}
}

func TestPhraseOfOneWordIsTheWord(t *testing.T) {
	t.Parallel()
	if w, ok := Phrase(" Error! ", 2).AppendWord(nil); !ok || string(w) != "error" {
		t.Errorf("a phrase of one word gives the word %q, %v", w, ok)
	}
	if _, ok := Phrase("error failed", 0).AppendWord(nil); ok {
		t.Error("a phrase of two words is no single word")
	}
	if _, ok := Phrase("200 500", 0).Number(); ok {
		t.Error("a phrase of numbers is no number")
	}
	if _, ok := Phrase("error failed", 0).ASCIIWord(); ok {
		t.Error("a phrase is no ASCII word")
	}
	if !PhrasePrefix("Cry", 0).Match([]byte("the CRYPTO")) || PhrasePrefix("cry", 0).Match([]byte("decrypt")) {
		t.Error("a prefix phrase of one word is the prefix")
	}
}

func TestPhraseKeysTellPhrasesApart(t *testing.T) {
	t.Parallel()
	patterns := []Pattern{
		Phrase("a b", 0), Phrase("a b", 1), PhrasePrefix("a b", 0), Phrase("b a", 0), Phrase("a b c", 0),
		Phrase("ab", 0), Phrase("a bc", 0), Phrase("ab c", 0), Word("a b"), Word("a b").IgnoreCase(), Substring("a b"),
	}
	seen := map[string]int{}
	for i, p := range patterns {
		key := string(p.AppendKey(nil))
		if j, dup := seen[key]; dup {
			t.Errorf("patterns %d and %d share a key", j, i)
		}
		seen[key] = i
	}
	if a, b := Phrase("Good,  MORNING", 0).AppendKey(nil), Phrase("good morning", 0).AppendKey(nil); !bytes.Equal(a, b) {
		t.Error("two spellings of one phrase have different keys")
	}
}

func TestPhraseAppendMatchesAgreesWithMatchPerValue(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(17))
	patterns := []Pattern{
		Phrase("fail order", 0), Phrase("a b", 0), Phrase("a a", 0), Phrase("a b", 2), Phrase("order fail", 3),
		PhrasePrefix("order fa", 0), PhrasePrefix("a fa", 1), Phrase("größe fail", 0), Phrase("утро größe", 0),
		Phrase("утро größe", 2), PhrasePrefix("fail ут", 0), Phrase("200 20", 0), Phrase("order fail a", 40),
		Phrase("größe a", 100), PhrasePrefix("a b a", 3),
	}
	for round := 0; round < 400; round++ {
		var data []byte
		offsets := []uint32{0}
		// Values start past the beginning of data, as dictionary pages do.
		if round%2 == 1 {
			data = append(data, "fail order a b"...)
			offsets[0] = uint32(len(data))
		}
		var values [][]byte
		for i, n := 0, r.Intn(60); i < n; i++ {
			v := randomPhraseText(r, phraseVocab, r.Intn(7))
			values = append(values, v)
			data = append(data, v...)
			offsets = append(offsets, uint32(len(data)))
		}
		data = append(data, " order fail a b"...)
		for k, p := range patterns {
			var want []uint32
			for i, v := range values {
				if p.Match(v) {
					want = append(want, uint32(i))
				}
			}
			if got := p.AppendMatches(nil, offsets, data); !reflect.DeepEqual(got, want) {
				t.Fatalf("round %d, pattern %d over %q: %v, want %v", round, k, values, got, want)
			}
		}
	}
}

func TestPhraseWithinAdmitsEveryTextThatMatches(t *testing.T) {
	t.Parallel()
	sets := setsOf("ef", "ar", "ir", "ol", " r", "ot", "ir", "md", "ee", "r ")
	for _, c := range []struct {
		p    Pattern
		want bool
	}{
		{Phrase("fail order", 0), true},
		{Phrase("fail orders", 0), false},
		{Phrase("xx yyyyy", 0), false},
		{Phrase("утро доброе", 0), true},
	} {
		if got := c.p.Within(sets); got != c.want {
			t.Errorf("within: %v, want %v", got, c.want)
		}
	}
}

// BenchmarkPhrase compares a phrase of words with the byte string that a
// phrase was before and with the regular expression that stood in for one.
func BenchmarkPhrase(b *testing.B) {
	offsets, data := benchValues(16384)
	for _, c := range []struct {
		name string
		p    Pattern
	}{
		{"literal", Word("expected 200 got 500").IgnoreCase()},
		{"phrase", Phrase("expected 200 got 500", 0)},
		{"absent", Phrase("expected 200 got 404", 0)},
		{"short words", Phrase("to id 200", 0)},
		{"prefix", PhrasePrefix("expected 200 got 5", 0)},
		{"slop", Phrase("expected got", 2)},
		{"regexp", mustRegexp(b, `(?i)(?:^|[^a-z0-9])expected[^a-z0-9]+200[^a-z0-9]+got[^a-z0-9]+500(?:[^a-z0-9]|$)`)},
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

func mustRegexp(tb testing.TB, expr string) Pattern {
	tb.Helper()
	p, err := Regexp(expr)
	if err != nil {
		tb.Fatal(err)
	}

	return p
}

func TestPhraseSloppyMatcherZeroAllocsAndConcurrent(t *testing.T) {
	cases := []struct {
		name string
		pat  Pattern
		hits [][]byte
		miss [][]byte
	}{
		{
			name: "two_word_slop2",
			pat:  Phrase("failed order", 2),
			hits: [][]byte{
				[]byte("service failed to place order in queue"),
				[]byte("service order failed in queue"),
				[]byte("retry failed order immediately"),
			},
			miss: [][]byte{
				[]byte("service failed a b c order in queue"),
				[]byte("order retry failed immediately"),
				[]byte("prefix failedx order"),
			},
		},
		{
			name: "two_word_anchor_second_slop3",
			pat:  Phrase("err connection", 3),
			hits: [][]byte{
				[]byte("err during pool connection reset"),
				[]byte("connection timeout err detected"),
			},
			miss: [][]byte{
				[]byte("err a b c d connection"),
				[]byte("connection a b c err"),
			},
		},
		{
			name: "two_word_prefix_slop2",
			pat:  PhrasePrefix("failed ord", 2),
			hits: [][]byte{
				[]byte("failed to process ordering"),
				[]byte("orders failed now"),
			},
			miss: [][]byte{
				[]byte("failed a b c orders"),
				[]byte("orders x failed"),
			},
		},
		{
			name: "three_word_slop2",
			pat:  Phrase("alpha beta gamma", 2),
			hits: [][]byte{
				[]byte("alpha x beta y gamma"),
				[]byte("alpha gamma beta"),
			},
			miss: [][]byte{
				[]byte("gamma beta alpha"),
				[]byte("alpha x y z beta gamma"),
			},
		},
		{
			name: "shared_word_slop2",
			pat:  Phrase("retry retry", 2),
			hits: [][]byte{
				[]byte("retry backoff retry"),
				[]byte("retry a b retry"),
			},
			miss: [][]byte{
				[]byte("single retry only"),
				[]byte("retry a b c retry"),
			},
		},
	}

	// Verify Matcher parity across concurrent workers under -race.
	for _, tc := range cases {
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				m := tc.pat.Matcher()
				defer m.Close()
				for range 64 {
					for _, text := range tc.hits {
						if !m.Match(text) {
							t.Errorf("%s: Matcher missed %q", tc.name, text)
						}
					}
					for _, text := range tc.miss {
						if m.Match(text) {
							t.Errorf("%s: Matcher false positive on %q", tc.name, text)
						}
					}
				}
			}()
		}
		wg.Wait()
	}

	// Verify zero heap allocations per candidate on warmed Matcher for both
	// 2-word fast path and 3-word / shared general paths.
	for _, tc := range cases {
		m := tc.pat.Matcher()
		sample := tc.miss[0]
		_ = m.Match(sample)
		allocs := testing.AllocsPerRun(100, func() {
			_ = m.Match(sample)
		})
		m.Close()
		if allocs != 0 {
			t.Errorf("%s: Matcher.Match allocs/run = %.1f, want 0", tc.name, allocs)
		}
	}
}

func BenchmarkPhraseSloppyNear(b *testing.B) {
	candidates := [][]byte{
		[]byte("2025-09-23T10:15:00Z service=checkout worker=12 failed to commit payment transaction before order timeout"),
		[]byte("2025-09-23T10:15:01Z service=checkout worker=13 failed to place order in shard 4"),
		[]byte("2025-09-23T10:15:02Z service=checkout worker=14 order failed after retry budget exhausted"),
		[]byte("2025-09-23T10:15:03Z service=checkout worker=15 batch order queued without failure then failed later after five words"),
	}
	benches := []struct {
		name string
		pat  Pattern
	}{
		{"two_word_slop2_match", Phrase("failed order", 2)},
		{"two_word_slop2_matcher", Phrase("failed order", 2)},
		{"three_word_slop2_matcher", Phrase("failed payment order", 2)},
		{"shared_word_slop2_matcher", Phrase("failed failed", 2)},
	}
	for _, tc := range benches {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			useMatcher := strings.HasSuffix(tc.name, "_matcher")
			var m Matcher
			if useMatcher {
				m = tc.pat.Matcher()
				defer m.Close()
			}
			hits := 0
			for i := 0; b.Loop(); i++ {
				txt := candidates[i&3]
				if useMatcher {
					if m.Match(txt) {
						hits++
					}
				} else if tc.pat.Match(txt) {
					hits++
				}
			}
			if hits < 0 {
				b.Fatal("unreachable")
			}
		})
	}
}
