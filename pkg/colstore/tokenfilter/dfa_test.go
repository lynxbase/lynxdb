package tokenfilter

import (
	"math/rand"
	"regexp"
	"regexp/syntax"
	"slices"
	"strings"
	"testing"
)

func automatonOf(t *testing.T, expr string) *automaton {
	t.Helper()
	tree, err := syntax.Parse(expr, syntax.Perl)
	if err != nil {
		t.Fatalf("%s: %v", expr, err)
	}

	return newAutomaton(tree)
}

func TestAutomatonAgreesWithTheLibrary(t *testing.T) {
	t.Parallel()
	exprs := []string{
		`\d{5}`, `[Gg]ood (morning|night)`, `(?i)crypto\w*`, `^abc`, `abc$`, `^abc$`, `^$`, `a.c`, `(?s)a.c`, `a.*c`, `x*`,
		`(ab|cd)+e`, `[^a-c]x`, `\p{Greek}+z`, `(?i)stra\x{df}e`, `(?i)k`, `(?i)s1`, `\x{e9}+a`, `a{2,4}b`, `(a|b)*abb`,
		`[\x{4e00}-\x{9fff}]{2}`, `\x{fffd}`, `a|^b|c$`, `(^a|b)c`, `a(b$|c)`, `(?i)[k-s]+z`, `\w+@\w+\.com`, `\s\S\s`,
		`^(a|b)$`, `(a$)|(^b)`, `(?U)a+b`, `a*?b`, `[[:upper:]][[:lower:]]+ `, `(|a)b`, `()`, `a()b`, `\Aab\z`, `$^`, `\z\A`, `(?:$|^)`,
		`\b`, `\B`, `\babc\b`, `\ba\b`, `a\Bb`, `\Babc\B`, `\b(a|b|cd)\b`, `(?i)\b(abc|good|crypto)\b`, `\b[0-9]{4,6}\b`,
		`(?m)^`, `(?m)$`, `(?m)^$`, `(?m)^abc`, `(?m)abc$`, `(?m)^abc$`, `(?m)^a\b`, `(?m)\ba$`, `\b(?m)^a`, `(?m)a$\b`,
		`\b\A`, `\B\z`, `\A\b`, `a\b\z`, `(?i)(?:^|[^a-z0-9])abc[^a-z0-9]+d`, `(?i)\bk\b`, `(?i)\bs\b`,
	}
	pieces := []string{
		"a", "b", "c", "d", "e", "x", "z", "G", "g", "K", "k", "K", "ß", "é", "É", "α", "Ω", "中", "文",
		"\xff", "\xc3", "\n", " ", "1", "5", "12345", "@", ".", "com", "abc", "good morning", "Good night", "Crypto9", "s", "S", "ſ", "Straße", "�",
	}
	r := rand.New(rand.NewSource(11))
	texts := make([][]byte, 20000)
	for i := range texts {
		var text strings.Builder
		for j, n := 0, 1+r.Intn(9); j < n; j++ {
			text.WriteString(pieces[r.Intn(len(pieces))])
		}
		texts[i] = []byte(text.String())
	}
	for _, expr := range exprs {
		a := automatonOf(t, expr)
		if a == nil {
			t.Fatalf("%s has no automaton", expr)
		}
		re := regexp.MustCompile(expr)
		c := newStates(a)
		if got, decided := c.match(nil); !decided || got != re.Match(nil) {
			t.Fatalf("%s on empty: %v (decided %v), the library says %v", expr, got, decided, re.Match(nil))
		}
		matches := 0
		for _, text := range texts {
			got, decided := c.match(text)
			if want := re.Match(text); !decided || got != want {
				t.Fatalf("%s on %q: %v (decided %v), the library says %v", expr, text, got, decided, want)
			}
			if got {
				matches++
			}
		}
		if len(c.sets) >= c.limit {
			t.Errorf("%s filled the cache with %d states", expr, len(c.sets))
		}
		t.Logf("%-28s %5d of %d texts match; %d states, %d classes of runes", expr, matches, len(texts), len(c.sets)-1, c.classes)
	}
}

func TestAutomatonHandlesWordAndLineAssertions(t *testing.T) {
	t.Parallel()
	texts := []string{
		"", "foo", "a foo b", "afoob", "x\nfoo\ny", "foo\n", "\nfoo", "\n", "\n\n",
		"ab", "a b", " ", "a", "aa", "éfoo", "fooé", "foo_bar", "_foo_", "1234", "12345", "a1234b",
	}
	for _, expr := range []string{
		`\bfoo\b`, `(?m)^foo`, `(?m)foo$`, `(?m)^foo$`, `(?m)^$`, `a\Bb`, `\b`, `\B`, `\b\d{4,6}\b`,
	} {
		a := automatonOf(t, expr)
		if a == nil {
			t.Fatalf("%s has no automaton", expr)
		}
		c := newStates(a)
		p, err := Regexp(expr)
		if err != nil {
			t.Fatal(err)
		}
		re := regexp.MustCompile(expr)
		for _, text := range texts {
			want := re.MatchString(text)
			if got, decided := c.match([]byte(text)); !decided || got != want {
				t.Errorf("%s automaton on %q: (%v, %v), want (%v, true)", expr, text, got, decided, want)
			}
			if got := p.Match([]byte(text)); got != want {
				t.Errorf("%s pattern on %q: %v, want %v", expr, text, got, want)
			}
		}
	}
}

func TestRegexpAnswersWhenTheAutomatonIsFull(t *testing.T) {
	t.Parallel()
	const expr = `(a|b)*a(a|b){14}c`
	p, err := Regexp(expr)
	if err != nil {
		t.Fatal(err)
	}
	re := regexp.MustCompile(expr)
	r := rand.New(rand.NewSource(3))
	undecided := 0
	c := p.states()
	defer p.release(c)
	for range 400 {
		text := make([]byte, 300)
		for i := range text {
			text[i] = "ab"[r.Intn(2)]
		}
		if r.Intn(2) == 0 {
			text[100+r.Intn(100)] = 'c'
		}
		if _, decided := c.match(text); !decided {
			undecided++
		}
		if got, want := p.Match(text), re.Match(text); got != want {
			t.Fatalf("%q: %v, the library says %v", text, got, want)
		}
	}
	if undecided == 0 || len(c.sets) != c.limit {
		t.Fatalf("the automaton decided every text with %d states, so the test met no full cache", len(c.sets))
	}
}

func BenchmarkRegexpWithoutLiteral(b *testing.B) {
	text := []byte(strings.Repeat("the quick brown fox jumps over the lazy dog 1234 times, said no one éver ", 4))
	for _, expr := range []string{`\d{5}`, `[A-Z][a-z]+ [A-Z][a-z]+`, `(?i)(error|warn)ing\d`} {
		p, err := Regexp(expr)
		if err != nil {
			b.Fatal(err)
		}
		re := regexp.MustCompile(expr)
		b.Run("automaton "+expr, func(b *testing.B) {
			b.SetBytes(int64(len(text)))
			for b.Loop() {
				if p.Match(text) {
					b.Fatal("match")
				}
			}
		})
		b.Run("matcher "+expr, func(b *testing.B) {
			m := p.Matcher()
			defer m.Close()
			b.SetBytes(int64(len(text)))
			for b.Loop() {
				if m.Match(text) {
					b.Fatal("match")
				}
			}
		})
		b.Run("library "+expr, func(b *testing.B) {
			b.SetBytes(int64(len(text)))
			for b.Loop() {
				if re.Match(text) {
					b.Fatal("match")
				}
			}
		})
	}
}

func TestAutomatonBoundsItsTablesForManyClassesOfRunes(t *testing.T) {
	t.Parallel()
	a := automatonOf(t, `(\p{L}|\p{N})+\p{Greek}{3}\p{Han}`)
	if a == nil {
		t.Fatal("no automaton")
	}
	c := newStates(a)
	if c.classes < 500 {
		t.Fatalf("the expression tells only %d classes of runes apart", c.classes)
	}
	if c.wide != nil {
		t.Fatal("wide table was allocated eagerly before any non-ASCII rune")
	}
	if bytes := 4 * c.limit * (1 << 7); c.limit < 8 || bytes > maxTableBytes {
		t.Fatalf("ASCII-only budget: %d states may take %d bytes", c.limit, bytes)
	}
	// Pure ASCII input keeps wide nil.
	if got, decided := c.match([]byte("plain ascii log line 12345")); !decided || got {
		t.Fatalf("ASCII match = (%v, %v), want (false, true)", got, decided)
	}
	if c.wide != nil {
		t.Fatal("wide table was allocated on pure-ASCII input")
	}
	// First non-ASCII rune allocates wide lazily and shrinks limit to fit budget.
	if got, decided := c.match([]byte("αβγ中")); !decided || got {
		t.Fatalf("non-ASCII match = (%v, %v), want (false, true)", got, decided)
	}
	if c.wide == nil {
		t.Fatal("wide table was not allocated on non-ASCII input")
	}
	if bytes := 4 * c.limit * (1<<7 + c.classes); c.limit < 8 || bytes > maxTableBytes {
		t.Fatalf("%d states of %d classes may take %d bytes", c.limit, c.classes, bytes)
	}
}

func TestAutomatonLazyWideOverflowFallsBackCleanly(t *testing.T) {
	t.Parallel()
	// High ASCII state growth plus many non-ASCII classes: pure ASCII grows past
	// the combined ASCII+wide limit, so a subsequent non-ASCII rune must fall back
	// without allocating beyond maxTableBytes.
	const expr = `(a|b)*a(a|b){10}(\p{L}|\p{N})\p{Greek}\p{Han}`
	a := automatonOf(t, expr)
	if a == nil {
		t.Fatal("no automaton")
	}
	c := newStates(a)
	wideLimit := max(8, min(maxStates, maxTableBytes/(4*(1<<7+c.classes))))
	r := rand.New(rand.NewSource(5))
	for range 2000 {
		if len(c.sets) > wideLimit || len(c.sets) >= c.limit {
			break
		}
		buf := make([]byte, 64)
		for i := range buf {
			buf[i] = "ab"[r.Intn(2)]
		}
		c.match(buf)
	}
	if len(c.sets) <= wideLimit {
		t.Fatalf("only reached %d states, want > wideLimit=%d", len(c.sets), wideLimit)
	}
	if c.wide != nil {
		t.Fatal("wide table allocated during ASCII-only warmup")
	}
	if len(c.sets) > wideLimit {
		if _, decided := c.match([]byte("aaaaα中")); decided {
			t.Fatal("expected stateFull fallback when len(sets) exceeds wideLimit")
		}
		if c.wide != nil {
			t.Fatal("wide table allocated despite exceeding budget")
		}
	}
	// Pure ASCII texts remain decidable even after wide fallback.
	if got, decided := c.match([]byte("ababababab")); !decided || got {
		t.Fatalf("ASCII match after wide fallback = (%v, %v), want (false, true)", got, decided)
	}
}

// FuzzRegexp requires that a pattern answers as the library does for any
// expression the library takes.
func FuzzRegexp(f *testing.F) {
	for _, seed := range [][2]string{
		{`\d{5}`, "a 12345 b"}, {`[Gg]ood (morning|night)`, "Good night"}, {`(?i)crypto\w*`, "CRYPTOk"}, {`^a$|b\z`, "a\nb"},
		{`(?i)stra\x{df}e`, "STRAẞE"}, {`(?s)a.c`, "a\nc"}, {`\bfoo\b`, "a foo"}, {`(?m)^x$`, "a\nx\n"}, {`a*?`, ""},
		{`(a|b)*abb`, "abababb"}, {`[^\x00-\x7f]+`, "hé\xff"}, {`(?i)k\x{17f}`, "Ks"}, {`x{2,}y?$`, "xxxy"},
	} {
		f.Add(seed[0], seed[1])
	}
	f.Fuzz(func(t *testing.T, expr, text string) {
		if len(expr) > 64 || len(text) > 256 {
			return
		}
		re, err := regexp.Compile(expr)
		if err != nil {
			return
		}
		p, err := Regexp(expr)
		if err != nil {
			t.Fatalf("%q compiles for the library and not here: %v", expr, err)
		}
		want := re.MatchString(text)
		if got := p.Match([]byte(text)); got != want {
			t.Fatalf("%q on %q: %v, the library says %v (needle %q)", expr, text, got, want, p.needle)
		}
		// The same text between two others, as one run of values.
		data := []byte("left " + text + " right")
		offsets := []uint32{0, 5, uint32(5 + len(text)), uint32(len(data))}
		got := p.AppendMatches(nil, offsets, data)
		var wanted []uint32
		for i := range 3 {
			if re.Match(data[offsets[i]:offsets[i+1]]) {
				wanted = append(wanted, uint32(i))
			}
		}
		if !slices.Equal(got, wanted) {
			t.Fatalf("%q over the run around %q: %v, the library says %v (needle %q)", expr, text, got, wanted, p.needle)
		}
		if want {
			has := AppendHashes(nil, []byte(text))
			for _, token := range p.Tokens(nil) {
				if !slices.Contains(has, token) {
					t.Fatalf("%q matches %q, which lacks a token the pattern requires (needle %q)", expr, text, p.needle)
				}
			}
			hasPfx := AppendHashesWithPrefixes(nil, []byte(text))
			for _, pfx := range p.PrefixHashes(nil) {
				if !slices.Contains(hasPfx, pfx) {
					t.Fatalf("%q matches %q, which lacks a prefix hash the pattern requires", expr, text)
				}
			}
			var col NgramCollector
			col.Reset(0)
			col.AddText([]byte(text))
			docNgrams := col.Keys()
			docChars := col.Chars().AppendHashes(nil)
			for _, h := range p.NgramHashes(nil) {
				if !slices.Contains(docNgrams, h) {
					t.Fatalf("%q matches %q, which lacks required n-gram %x", expr, text, h)
				}
			}
			for _, ch := range p.CharHashes(nil) {
				if !slices.Contains(docChars, ch) {
					t.Fatalf("%q matches %q, which lacks required char %x", expr, text, ch)
				}
			}
			if branches := p.Branches(); len(branches) > 0 {
				anyBranch := false
				for _, br := range branches {
					ok := true
					for _, h := range br.Hashes {
						if !slices.Contains(has, h) {
							ok = false

							break
						}
					}
					if ok {
						for _, h := range br.Prefixes {
							if !slices.Contains(hasPfx, h) {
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
					t.Fatalf("%q matches %q, but no ProbeBranch matched", expr, text)
				}
			}
		}
	})
}
