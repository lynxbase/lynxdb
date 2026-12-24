package tokenfilter

import (
	"math/rand"
	"regexp"
	"regexp/syntax"
	"slices"
	"strings"
	"testing"
	"unicode"
)

func TestRegexpFindsTheLiteralEveryMatchHolds(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		expr, needle string
		fold         bool
	}{
		{`error`, "error", false},
		{`error \d+ in (\w+)`, "error ", false},
		// A class of the two cases of a letter is that letter in any case.
		{`[Gg]ood (morning|night)`, "good ", true},
		{`[Gx]ood (morning|night)`, "ood ", false},
		{`(connection reset)+ by peer`, "connection reset", false},
		{`a{2,3}timeout`, "timeout", false},
		{`(timeout){0,3}`, "", false},
		{`foo|bar`, "", false},
		{`\d{5}`, "", false},
		{`x*`, "", false},
		{`^GET /api/v[12]/users\b`, "GET /api/v", false},
		{`(?i)error`, "error", true},
		{`(?i)crypto\w*`, "crypto", true},
		// k and s have forms outside ASCII, which a needle cannot stand for.
		{`(?i)token`, "to", true},
		{`(?i)mask-data`, "-data", true},
		{`(?i)caf\x{e9} au lait`, " au lait", true},
		{`caf\x{e9} au lait`, "caf\u00e9 au lait", false},
		{`(?i)id=42 `, "id=42 ", true},
		// The replacement rune matches bytes that are not UTF-8.
		{"ab\ufffdcde", "cde", false},
	} {
		p, err := Regexp(c.expr)
		if err != nil {
			t.Fatalf("%s: %v", c.expr, err)
		}
		if string(p.needle) != c.needle || (p.fold != c.fold && c.needle != "") {
			t.Errorf("%s: needle %q, any case %v; want %q, %v", c.expr, p.needle, p.fold, c.needle, c.fold)
		}
	}
	if _, err := Regexp(`(`); err == nil {
		t.Error("an expression that does not compile was taken")
	}
}

func TestRegexpAgreesWithTheStandardLibrary(t *testing.T) {
	t.Parallel()
	exprs := []string{
		`error`, `err(or)? 5\d\d`, `(?i)error`, `(?i)token=\w+`, `(?i)kelvin`, `[Gg]ood (morning|night)`,
		`\d{3}`, `^GET `, `done$`, `a b c`, ` b `, `(?i) B `, `(ab)+c`, `\bid=\d+\b`, `(?i)stra\x{df}e`, `caf\x{e9}`,
		`(?s)error.*done`, `one two|three`,
	}
	pieces := []string{
		"error", "Error", "ERROR 503", "err 500", "token=abc", "TOKEN=x", "\u212aelvin", "kelvin", "Good morning", "good night",
		"GET ", "done", "a b c", " B ", "ab", "c", "id=42", "id=x", "Stra\u00dfe", "caf\u00e9", "one two", "three", " ", "\n", "123", "-", "\xff",
	}
	r := rand.New(rand.NewSource(7))
	var data []byte
	offsets := []uint32{0}
	var values [][]byte
	for range 3000 {
		var text strings.Builder
		for i, n := 0, r.Intn(6); i < n; i++ {
			text.WriteString(pieces[r.Intn(len(pieces))])
		}
		values = append(values, []byte(text.String()))
		data = append(data, text.String()...)
		offsets = append(offsets, uint32(len(data)))
	}
	for _, expr := range exprs {
		p, err := Regexp(expr)
		if err != nil {
			t.Fatalf("%s: %v", expr, err)
		}
		re := regexp.MustCompile(expr)
		tokens := p.Tokens(nil)
		var want []uint32
		for i, v := range values {
			matches := re.Match(v)
			if got := p.Match(v); got != matches {
				t.Fatalf("%s on %q: %v, the library says %v", expr, v, got, matches)
			}
			if !matches {
				continue
			}
			want = append(want, uint32(i))
			has := AppendHashes(nil, v)
			for _, token := range tokens {
				if !slices.Contains(has, token) {
					t.Fatalf("%s matches %q, which lacks a token the pattern requires", expr, v)
				}
			}
		}
		if len(want) == 0 || len(want) == len(values) {
			t.Fatalf("%s matches %d of %d values, which tests nothing", expr, len(want), len(values))
		}
		if got := p.AppendMatches(nil, offsets, data); !slices.Equal(got, want) {
			t.Fatalf("%s over the run: %d values, want %d", expr, len(got), len(want))
		}
		if got := p.AppendMatches(nil, offsets[:1], data); len(got) != 0 {
			t.Fatalf("%s over no values gives %v", expr, got)
		}
	}
}

func TestRegexpRequiresTheWholeTokensOfItsLiteral(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		expr   string
		tokens []string
	}{
		{`connection reset by peer \d+`, []string{"reset", "peer", "by"}},
		{`error`, nil},
		{` error `, []string{"error"}},
		{`(?i)Deadline Exceeded: `, []string{"exceeded"}},
		{`(?i)Deadline Exceeded`, nil},
		{`(?i)code: Deadline Exceeded: `, []string{"deadline", "exceeded"}},
		{`^error$`, []string{"error"}},
		{`(?m)^error$`, []string{"error"}},
		{`\berror\b`, nil},
		{`(?i)^token$`, nil},
		{`^token$`, []string{"token"}},
		{`^foo+$`, nil},
		{`\d+`, nil},
	} {
		p, err := Regexp(c.expr)
		if err != nil {
			t.Fatal(err)
		}
		var want []uint64
		for _, token := range c.tokens {
			want = AppendHashes(want, []byte(token))
		}
		if got := p.Tokens(nil); !slices.Equal(got, want) {
			t.Errorf("%s requires %d tokens, want %v", c.expr, len(got), c.tokens)
		}
	}
}

func TestRegexpBranchTokensAndBoundarySubtlety(t *testing.T) {
	t.Parallel()
	hashOf := func(s string) uint64 { return AppendHashes(nil, []byte(s))[0] }

	// Bounded alternations with short and normal whole tokens extract per-branch Hashes.
	for _, tc := range []struct {
		expr       string
		wantHashes [][]uint64
	}{
		{`(?m)^(GET|POST|PUT) `, [][]uint64{{hashOf("get")}, {hashOf("post")}, {hashOf("put")}}},
		{`(?m)^(ERROR|WARN|FATAL)$`, [][]uint64{{hashOf("error")}, {hashOf("warn")}, {hashOf("fatal")}}},
		{`(?i)(?:^|[^\pL\pN])(error|warn|fatal)(?:$|[^\pL\pN])`, [][]uint64{{hashOf("error")}, {hashOf("warn")}, {hashOf("fatal")}}},
		{`(?i)(?:^|\s)(err|bug|bad)(?:$|\s)`, [][]uint64{{hashOf("err")}, {hashOf("bug")}, {hashOf("bad")}}},
		{`(connection reset by peer|deadline exceeded timeout)`, [][]uint64{{hashOf("reset"), hashOf("by")}, {hashOf("exceeded")}}},
		{`(?:^|\s)(POST|TOKEN)(?:$|\s)`, [][]uint64{{hashOf("post")}, {hashOf("token")}}},
		{`a (foo|bar) b`, [][]uint64{{hashOf("foo")}, {hashOf("bar")}}},
	} {
		p, err := Regexp(tc.expr)
		if err != nil {
			t.Fatalf("%s: %v", tc.expr, err)
		}
		branches := p.Branches()
		if len(branches) != len(tc.wantHashes) {
			t.Fatalf("%s: got %d branches, want %d", tc.expr, len(branches), len(tc.wantHashes))
		}
		for i, want := range tc.wantHashes {
			if !slices.Equal(branches[i].Hashes, want) {
				t.Errorf("%s branch %d: Hashes = %x, want %x", tc.expr, i, branches[i].Hashes, want)
			}
		}
	}

	// RE2 \b is ASCII-only ([0-9A-Za-z_]) and [^a-z0-9] matches Unicode letters
	// like U+00E9 ('é'), so neither may emit whole-token Hashes; they must keep
	// Ngrams and match "\u00e9error" without false negatives.
	for _, tc := range []struct {
		expr    string
		sample  string
		wantBra int
	}{
		{`\b(ERROR|WARN|FATAL)\b`, "\u00e9ERROR", 3},
		{`(?i)\b(error|warn|fatal)\b`, "\u00e9error", 3},
		{`(?i)(?:^|[^a-z0-9])(error|warn|fatal)(?:$|[^a-z0-9])`, "\u00e9error\u00e9", 3},
		{`(?i)(?:^|\s)(post|token)(?:$|\s)`, "po\u017ft", 2},
	} {
		p, err := Regexp(tc.expr)
		if err != nil {
			t.Fatalf("%s: %v", tc.expr, err)
		}
		if !p.Match([]byte(tc.sample)) {
			t.Fatalf("%s did not match %q", tc.expr, tc.sample)
		}
		branches := p.Branches()
		if len(branches) != tc.wantBra {
			t.Fatalf("%s: got %d branches, want %d", tc.expr, len(branches), tc.wantBra)
		}
		for i, br := range branches {
			if len(br.Hashes) != 0 {
				t.Errorf("%s branch %d unexpectedly emitted whole-token Hashes %x", tc.expr, i, br.Hashes)
			}
			if len(br.Ngrams) == 0 {
				t.Errorf("%s branch %d lost Ngrams", tc.expr, i)
			}
		}
	}

	// (?m)^error extracts a 4-byte prefix hash.
	p, err := Regexp(`(?m)^error`)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := p.PrefixHashes(nil), []uint64{PrefixHash([]byte("erro"))}; !slices.Equal(got, want) {
		t.Errorf("(?m)^error PrefixHashes = %x, want %x", got, want)
	}

	// Repeating alternations do not falsely anchor branch edges.
	rep, err := Regexp(`^(foo|bar)+$`)
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Tokens(nil)) != 0 || len(rep.Branches()) != 0 {
		t.Errorf("^(foo|bar)+$ unexpectedly emitted tokens/branches: tokens=%x branches=%+v", rep.Tokens(nil), rep.Branches())
	}

	// >16 branches cap stays bounded.
	many, err := Regexp(`(?m)^(a1|a2|a3|a4|a5|a6|a7|a8|a9|b1|b2|b3|b4|b5|b6|b7|b8)$`)
	if err != nil {
		t.Fatal(err)
	}
	if len(many.Branches()) != 0 {
		t.Errorf("17-branch alternation should not emit Branches, got %d", len(many.Branches()))
	}
}

func TestFoldHashSafeAndCharClassSeparators(t *testing.T) {
	t.Parallel()
	// Verify foldHashSafe across all Unicode code points: every safe rune's
	// SimpleFold orbit must produce identical AppendHashes output.
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if r >= 0xD800 && r <= 0xDFFF {
			continue
		}
		if !foldHashSafe(r) {
			continue
		}
		want := AppendHashes(nil, []byte(string(r)))
		if len(want) != 1 {
			t.Fatalf("foldHashSafe(U+%04X) = true, but AppendHashes produced %d hashes", r, len(want))
		}
		for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
			got := AppendHashes(nil, []byte(string(f)))
			if !slices.Equal(got, want) {
				t.Fatalf("foldHashSafe(U+%04X) = true, but SimpleFold U+%04X hashes differently", r, f)
			}
		}
	}

	// Verify charClassAllSeparators against brute-force tokenRune checks.
	for _, tc := range []struct {
		expr string
		want bool
	}{
		{`\s`, true},
		{`[:/=_\-\., ]`, true},
		{`[^\pL\pN]`, true},
		{`[^a-z0-9]`, false},
		{`\W`, false},
		{`\D`, false},
		{`\w`, false},
		{`[0-9]`, false},
	} {
		re, err := syntax.Parse(tc.expr, syntax.Perl)
		if err != nil {
			t.Fatalf("%s: %v", tc.expr, err)
		}
		if got := charClassAllSeparators(re.Rune); got != tc.want {
			t.Errorf("charClassAllSeparators(%s) = %v, want %v", tc.expr, got, tc.want)
		}
	}
}
