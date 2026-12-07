package regex_test

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/regex"
)

func refReplaceFirst(re *regexp.Regexp, src []byte, template string) []byte {
	m := re.FindSubmatchIndex(src)
	if m == nil {
		return src
	}
	var out []byte
	out = append(out, src[:m[0]]...)
	out = re.Expand(out, []byte(template), src, m)
	out = append(out, src[m[1]:]...)

	return out
}

func TestReplacerMatchesStdlib(t *testing.T) {
	patterns := []string{
		// Tier A: literals
		`trace`, `\.`, `http://`, `é`, `a`, `foo`,
		// Tier B: char classes (Q28 + common classes + edge cases)
		`[\x00-\x7F]+`, `[\x{80}-\x{7FF}]+`, `[\x{80}-\x{FFFF}]+`,
		`[\x00-\x7F]`, `[\x{80}-\x{7FF}]`, `[\x{80}-\x{FFFF}]`,
		`[\x00-\x7F]+?`, `[\x{80}-\x{7FF}]+?`,
		`[0-9]+`, `\s+`, `[^a-zA-Z0-9]+`, `[^\x00-\x7F]+`, `(?i)[a-z]+`,
		`(?i)k+`, `(?i)s+`, `.`, `.+`, `(?s).+`, `[\x{4E00}-\x{9FFF}]+`,
		// Tier C: anchored & unanchored linear patterns (Q29 + logs)
		`^https?://(?:www\.)?([^/]+)/.*$`,
		`(?s)^https?://(?:www\.)?([^/]+)/.*$`,
		`^https?://([^/:]+)`,
		`^/([^/]+)/([^/]+)/([^/]+)$`,
		`^$`,
		`([a-z]+)-([0-9a-f]{2})([0-9a-f]{2})`,
		`([a-z]+)-([0-9a-f]{2})[0-9a-f]+`,
		`timeout after (\d+)ms waiting`,
		`(\w+) (\w+) (\w+)`,
		`/(\w+)/(\w+)/(\w+)`,
		// Tier D: general RE2 (zero-width, alternations, assertions, flags, duplicate names)
		`a*`, `[\x00-\x7F]*`, `^`, `$`, `(?:)`, `\bfoo\b`, `(?m)^line`, `(?m)end$`,
		`[Gg]ood (morning|night)`,
		`(?P<kind>connection|timeout|failed) .+/(?P<svc>user_\w+)/(?P<ep>\w+)`,
		`(?P<x>foo)|(?P<x>bar)`,
		`(a|ab)`, `(ab|a)`, `a*?b`, `(x)?y`, `(?i)stra\x{df}e`, `(?i)kelvin`,
		`\x{fffd}+`,
	}

	repls := []string{
		``, `X`, `tr`, `$0`, `$1`, `${1}`, `$1-$2`, `\1:\2`, `\$1`, `\\`, `$$`,
		`${kind}:${svc}:${ep}`, `${x}`, `$9`, `$01`, `${unclosed`, `a\b`, `end\`,
	}

	inputs := []string{
		``, `a`, `aaa`, `b`, `ab`, `abc`, `trace-ab123456`, `trace-00ff99-extra`,
		`http://www.yandex.ru/search/result?a=1`,
		`https://yandex.ru/path/item`,
		`http://www./foo`,
		`http://www./`,
		`http://www.a/`,
		`http://www.a/b/c`,
		`http://www.a/b\nc`,
		`http://www.a\nb/c`,
		`https://news.yandex.ru/yandsearch?text=новости+дня+россии&id=123`,
		`android-app://com.mobile.browser/open/1`,
		`ftp://www.example.com/file`,
		`http://www.example.com`,
		`новости дня россии`,
		`日本語テスト🚀✨`,
		`foo.bar.baz`,
		`a foo b foobar foo`,
		"line1\nline2\nline3 end\nend",
		`Good night and good morning`,
		`timeout after 42ms waiting for db`,
		`failed req /api/user_42/checkout done`,
		`bar and foo`,
		`STRASSE Straße kelvin Kelvin ſong`,
		`y xy xxy`,
		// Invalid UTF-8 sequences: lone continuation, truncated 2/3/4-byte, overlong, 0xFF/0xFE
		"\x80", "\xff\xfe", "abc\xffdef", "\xc3\x28", "\xe2\x82\x28", "\xf0\x28\x8c\xbc",
		"\xf0\x9f\x9a\x80", "\xe2\x82\xf0\x9f\x9a\x80", "\xc2\x80\xf0\x9f\x9a\x80",
		"http://www.\xff/a\xfe", "http://www.тест\xff/path",
		"\xc0\xaf", "\xed\xa0\x80", "a\x00b\xff\x80🚀é€",
	}

	var st regex.State
	var dst []byte

	for _, pat := range patterns {
		re := regexp.MustCompile(pat)
		for _, firstOnly := range []bool{false, true} {
			for _, repl := range repls {
				rc, err := regex.CompileReplacer(pat, repl, firstOnly)
				if err != nil {
					t.Fatalf("CompileReplacer(%q, %q, %v): %v", pat, repl, firstOnly, err)
				}
				tmpl := regex.ReplacementTemplate(repl)
				for _, in := range inputs {
					src := []byte(in)
					var want []byte
					if firstOnly {
						want = refReplaceFirst(re, src, tmpl)
					} else {
						want = re.ReplaceAll(src, []byte(tmpl))
					}

					// Test Replace
					got, nextDst, _ := rc.Replace(dst[:0], src, &st)
					dst = nextDst
					if !bytes.Equal(got, want) {
						t.Fatalf("Replace pat=%q repl=%q first=%v in=%q:\n got=%q\nwant=%q",
							pat, repl, firstOnly, in, got, want)
					}

					// Test AppendReplace (with non-empty prefix in dst)
					prefix := []byte("PFX:")
					appended := rc.AppendReplace(append(dst[:0], prefix...), src, &st)
					dst = appended
					if !bytes.Equal(appended[len(prefix):], want) {
						t.Fatalf("AppendReplace pat=%q repl=%q first=%v in=%q:\n got=%q\nwant=%q",
							pat, repl, firstOnly, in, appended[len(prefix):], want)
					}
				}
			}
		}
	}
}

func TestExtractMatchesStdlib(t *testing.T) {
	patterns := []string{
		`^https?://(?:www\.)?([^/]+)/.*$`,
		`(?<pfx>[a-z]+)-(?<hi>[0-9a-f]{2})(?<mid>[0-9a-f]{2})`,
		`(?<kind>connection|timeout|failed) .+/(?<svc>user_\w+)/(?<ep>\w+)`,
		`(?<w1>\w+) (?<w2>\w+) (?<w3>\w+)`,
		`/(?<root>\w+)/(?<ver>\w+)/(?<res>\w+)`,
		`timeout after (\d+)ms waiting`,
		`(?i)([a-z]+) (\d+)`,
		`(a)?(b)?c`,
		`(a|ab)(b|bc)`,
		`\b(\w+)\b`,
		`(?m)^(\w+):(\d+)$`,
		`^$`,
		`a*`,
		`[\x00-\x7F]+`,
		`[\x{80}-\x{7FF}]+`,
		`(?P<x>foo)|(?P<x>bar)`,
		`(){0}`,
		`a(x){0}b`,
		`(x){0}(y)`,
	}
	inputs := []string{
		``, `a`, `ab`, `abc`, `c`, `ac`, `bc`, `trace-ab1234`, `xx-00-trace-ff0123`,
		`http://www.yandex.ru/search?q=1`, `http://www./foo`, `http://www.a/b\nc`,
		`failed request to /api/v1/user_99/login`, `connection ok /user_1/home`,
		`one two three four`, `/api/v1/users`, `timeout after 123ms waiting`,
		"foo:1\nbar:22\nbaz:333", "hello world", "bar", "foo", "Кirill 123",
		"\xff\xfe trace-ab12", "тест",
	}

	var st regex.State
	for _, pat := range patterns {
		re := regexp.MustCompile(pat)
		prog, err := regex.Compile(pat)
		if err != nil {
			t.Fatalf("Compile(%q): %v", pat, err)
		}
		for _, in := range inputs {
			src := []byte(in)
			if got, want := prog.Match(src, &st), re.Match(src); got != want {
				t.Fatalf("Match(%q, %q) = %v, want %v", pat, in, got, want)
			}
			gs, ge, gok := prog.FindIndex(src, &st)
			widx := re.FindIndex(src)
			if gok != (widx != nil) || (gok && (gs != widx[0] || ge != widx[1])) {
				t.Fatalf("FindIndex(%q, %q) = (%d,%d,%v), want %v", pat, in, gs, ge, gok, widx)
			}
			gotSub := prog.FindSubmatch(src, &st)
			wantSub := re.FindSubmatchIndex(src)
			if !slices.Equal(gotSub, wantSub) {
				t.Fatalf("FindSubmatch(%q, %q) = %v, want %v", pat, in, gotSub, wantSub)
			}
		}
	}
}

func TestPikeVMFallbackLargeInput(t *testing.T) {
	// Construct a pattern with alternation + large input to exceed maxBitStateBits
	// and exercise the zero-alloc PikeVM fallback.
	pat := `(foo|bar|baz)[a-z]+-(\d{3,5})`
	re := regexp.MustCompile(pat)
	prog, err := regex.Compile(pat)
	if err != nil {
		t.Fatal(err)
	}
	rc, err := regex.CompileReplacer(pat, `$1:$2`, false)
	if err != nil {
		t.Fatal(err)
	}

	big := []byte(strings.Repeat("0123456789 ", 25000) + "barxyz-98765" + strings.Repeat(" ____", 1000))
	var st regex.State
	got := prog.FindSubmatch(big, &st)
	want := re.FindSubmatchIndex(big)
	if !slices.Equal(got, want) {
		t.Fatalf("PikeVM FindSubmatch = %v, want %v", got, want)
	}

	res, _, _ := rc.Replace(nil, big, &st)
	wantRepl := re.ReplaceAll(big, []byte(`$1:$2`))
	if !bytes.Equal(res, wantRepl) {
		t.Fatalf("PikeVM Replace mismatch (got len %d, want len %d)", len(res), len(wantRepl))
	}

	// Verify 0 allocs after warmup even on PikeVM fallback.
	var dst []byte
	dst = rc.AppendReplace(dst[:0], big, &st)
	allocs := testing.AllocsPerRun(5, func() {
		_ = prog.FindSubmatch(big, &st)
		dst = rc.AppendReplace(dst[:0], big, &st)
	})
	if allocs != 0 {
		t.Fatalf("PikeVM allocs/op = %.1f, want 0", allocs)
	}
}

func TestZeroAllocsHotPaths(t *testing.T) {
	cases := []struct {
		name      string
		pat, repl string
		first     bool
		input     string
	}{
		{"Q28_ASCII", `[\x00-\x7F]+`, ``, false, `http://news.example01.com/2026/02/article-slug-columnar-engine/item-0001234?ref=home`},
		{"Q28_Cyrillic", `[\x00-\x7F]+`, ``, false, `http://news.yandex.ru/yandsearch?text=новости+дня+россии&id=0001234`},
		{"Q28_2Byte", `[\x{80}-\x{7FF}]+`, ``, false, `новостидняроссии`},
		{"Q28_BMP", `[\x{80}-\x{FFFF}]+`, ``, false, `новостидняроссии🚀`},
		{"Q29_Match", `^https?://(?:www\.)?([^/]+)/.*$`, `$1`, false, `http://www.yandex.ru/search/result-0001234/page?lr=213`},
		{"Q29_Miss", `^https?://(?:www\.)?([^/]+)/.*$`, `$1`, false, `android-app://com.mobile.browser/open/0001234`},
		{"Literal", `trace`, `tr`, false, `trace-ab123456-trace`},
		{"Capture", `([a-z]+)-([0-9a-f]{2})[0-9a-f]+`, `$1-$2`, false, `trace-ab123456`},
		{"General", `[Gg]ood (morning|night)`, `$1!`, false, `Good night world`},
		{"ReplaceFirst", `([a-z]+)-([0-9a-f]{2})`, `\1:\2`, true, `trace-ab123456`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rc, err := regex.CompileReplacer(tc.pat, tc.repl, tc.first)
			if err != nil {
				t.Fatal(err)
			}
			src := []byte(tc.input)
			var st regex.State
			dst := make([]byte, 0, 256)
			// Warmup
			dst = rc.AppendReplace(dst[:0], src, &st)
			_, dst, _ = rc.Replace(dst[:0], src, &st)

			allocs := testing.AllocsPerRun(100, func() {
				dst = rc.AppendReplace(dst[:0], src, &st)
			})
			if allocs != 0 {
				t.Fatalf("AppendReplace %s: %.2f allocs/op, want 0", tc.name, allocs)
			}
			allocs = testing.AllocsPerRun(100, func() {
				_, dst, _ = rc.Replace(dst[:0], src, &st)
			})
			if allocs != 0 {
				t.Fatalf("Replace %s: %.2f allocs/op, want 0", tc.name, allocs)
			}
		})
	}
}

func FuzzRegexpReplace(f *testing.F) {
	seeds := [][3]string{
		{`[\x00-\x7F]+`, ``, `http://news.yandex.ru/тест`},
		{`[\x{80}-\x{7FF}]+`, ``, "тест\xff🚀"},
		{`[\x{80}-\x{FFFF}]+`, ``, "тест\xff\xf0\x9f\x9a\x80"},
		{`^https?://(?:www\.)?([^/]+)/.*$`, `$1`, `http://www./foo`},
		{`^https?://(?:www\.)?([^/]+)/.*$`, `$1`, "http://www.a/b\nc"},
		{`([a-z]+)-([0-9a-f]{2})`, `\1:\2`, `trace-ab12`},
		{`a*`, `X`, `aba`},
		{`(?i)k+`, `K`, "kK\u212a"},
		{`(?i)s+`, `S`, "sS\u017f"},
		{`(?m)^a`, `B`, "a\na"},
		{`\bfoo\b`, `bar`, `a foo foobar`},
		{`(?P<a>x)|(?P<a>y)`, `${a}`, `xy`},
		{`[^/]+`, `X`, "a\nb/c\xff"},
	}
	for _, s := range seeds {
		f.Add(s[0], s[1], s[2], false)
		f.Add(s[0], s[1], s[2], true)
	}
	f.Fuzz(func(t *testing.T, pat, repl, text string, firstOnly bool) {
		if len(pat) > 64 || len(repl) > 32 || len(text) > 256 {
			return
		}
		re, err := regexp.Compile(pat)
		if err != nil {
			return
		}
		rc, err := regex.CompileReplacer(pat, repl, firstOnly)
		if err != nil {
			t.Fatalf("CompileReplacer(%q) failed while stdlib succeeded: %v", pat, err)
		}
		src := []byte(text)
		tmpl := regex.ReplacementTemplate(repl)
		var want []byte
		if firstOnly {
			want = refReplaceFirst(re, src, tmpl)
		} else {
			want = re.ReplaceAll(src, []byte(tmpl))
		}
		var st regex.State
		got, dst, _ := rc.Replace(nil, src, &st)
		if !bytes.Equal(got, want) {
			t.Fatalf("Replace(%q, %q, first=%v, %q): got %q, want %q", pat, repl, firstOnly, text, got, want)
		}
		app := rc.AppendReplace(dst[:0], src, &st)
		if !bytes.Equal(app, want) {
			t.Fatalf("AppendReplace(%q, %q, first=%v, %q): got %q, want %q", pat, repl, firstOnly, text, app, want)
		}
	})
}

func FuzzRegexpExtract(f *testing.F) {
	seeds := [][2]string{
		{`^https?://(?:www\.)?([^/]+)/.*$`, `http://www.yandex.ru/a`},
		{`([a-z]+)-([0-9a-f]{2})([0-9a-f]{2})`, `trace-ab1234`},
		{`(?<kind>connection|timeout|failed) .+/(?<svc>user_\w+)/(?<ep>\w+)`, `failed /api/user_1/go`},
		{`(?i)([k-s]+)(\d*)`, "\u212a\u017f12"},
		{`(a|ab)(b|bc)`, `abc`},
		{`a*`, `ba`},
		{`(?m)^(\w+)$`, "a\nb\n"},
		{`[^/]+`, "a\xff/b"},
	}
	for _, s := range seeds {
		f.Add(s[0], s[1])
	}
	f.Fuzz(func(t *testing.T, pat, text string) {
		if len(pat) > 64 || len(text) > 256 {
			return
		}
		re, err := regexp.Compile(pat)
		if err != nil {
			return
		}
		prog, err := regex.Compile(pat)
		if err != nil {
			t.Fatalf("Compile(%q) failed while stdlib succeeded: %v", pat, err)
		}
		src := []byte(text)
		var st regex.State
		if got, want := prog.Match(src, &st), re.Match(src); got != want {
			t.Fatalf("Match(%q, %q) = %v, want %v", pat, text, got, want)
		}
		gotSub := prog.FindSubmatch(src, &st)
		wantSub := re.FindSubmatchIndex(src)
		if !slices.Equal(gotSub, wantSub) {
			t.Fatalf("FindSubmatch(%q, %q) = %v, want %v", pat, text, gotSub, wantSub)
		}
	})
}

// --- Microbenchmarks (single-goroutine AND parallel scaling vs stdlib) ---

func BenchmarkMicroReplace(b *testing.B) {
	asciiURL := "http://news.example01.com/2026/02/article-slug-columnar-engine/item-0001234?ref=home"
	cyrURL := "http://news.yandex.ru/yandsearch?text=новости+дня+россии&id=0001234&p=17"
	cyrRem := "новостидняроссии"
	q29WWW := "http://www.yandex.ru/search/result-0001234/page?lr=213&clid=9582"
	q29NoWWW := "https://site07.example.org/blog/2026/post-0001234/comments"
	q29Miss := "android-app://com.mobile.browser/open/0001234?src=feed"

	cases := []struct {
		name      string
		pat, repl string
		first     bool
		input     string
	}{
		{"Q28_ASCII_on_ASCIIURL", `[\x00-\x7F]+`, ``, false, asciiURL},
		{"Q28_ASCII_on_CyrURL", `[\x00-\x7F]+`, ``, false, cyrURL},
		{"Q28_ASCII_on_Empty", `[\x00-\x7F]+`, ``, false, ``},
		{"Q28_2Byte_on_CyrRem", `[\x{80}-\x{7FF}]+`, ``, false, cyrRem},
		{"Q28_2Byte_on_ASCIIURL", `[\x{80}-\x{7FF}]+`, ``, false, asciiURL},
		{"Q28_BMP_on_CyrRem", `[\x{80}-\x{FFFF}]+`, ``, false, cyrRem},
		{"Q29_on_WWW", `^https?://(?:www\.)?([^/]+)/.*$`, `$1`, false, q29WWW},
		{"Q29_on_HTTPS", `^https?://(?:www\.)?([^/]+)/.*$`, `$1`, false, q29NoWWW},
		{"Q29_on_Miss", `^https?://(?:www\.)?([^/]+)/.*$`, `$1`, false, q29Miss},
		{"Q29_on_Empty", `^https?://(?:www\.)?([^/]+)/.*$`, `$1`, false, ``},
		{"Lit_trace_to_tr", `trace`, `tr`, false, `trace-ab12345678`},
		{"Lit_dot_delete", `\.`, ``, false, `api.v1.prod.example.com`},
		{"Gen_GoodMorning", `[Gg]ood (morning|night)`, `$1`, false, `Good morning everyone today`},
		{"Gen_Timeout", `timeout after (\d+)ms waiting`, `to=$1`, false, `error: timeout after 450ms waiting for backend`},
		{"Cap_Pair", `([a-z]+)-([0-9a-f]{2})[0-9a-f]+`, `$1-$2`, false, `trace-ab12345678`},
		{"Cap_First", `([a-z]+)-([0-9a-f]{2})`, `\1:\2`, true, `trace-ab12345678`},
	}

	for _, tc := range cases {
		re := regexp.MustCompile(tc.pat)
		tmpl := regex.ReplacementTemplate(tc.repl)
		rc, err := regex.CompileReplacer(tc.pat, tc.repl, tc.first)
		if err != nil {
			b.Fatal(err)
		}
		src := []byte(tc.input)

		b.Run(tc.name+"/stdlib/S1", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if tc.first {
					_ = refReplaceFirst(re, src, tmpl)
				} else {
					_ = re.ReplaceAllString(tc.input, tmpl)
				}
			}
		})
		b.Run(tc.name+"/engine/S1", func(b *testing.B) {
			var st regex.State
			dst := make([]byte, 0, 256)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dst = rc.AppendReplace(dst[:0], src, &st)
			}
			_ = dst
		})
		b.Run(tc.name+"/stdlib/Parallel", func(b *testing.B) {
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if tc.first {
						_ = refReplaceFirst(re, src, tmpl)
					} else {
						_ = re.ReplaceAllString(tc.input, tmpl)
					}
				}
			})
		})
		b.Run(tc.name+"/engine/Parallel", func(b *testing.B) {
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				var st regex.State
				dst := make([]byte, 0, 256)
				for pb.Next() {
					dst = rc.AppendReplace(dst[:0], src, &st)
				}
				_ = dst
			})
		})
	}
}

func BenchmarkMicroExtract(b *testing.B) {
	cases := []struct {
		name  string
		pat   string
		input string
	}{
		{"Q29_Domain", `^https?://(?:www\.)?([^/]+)/.*$`, `http://www.yandex.ru/search/result-0001234/page?lr=213`},
		{"Trace3Groups", `(?<pfx>[a-z]+)-(?<hi>[0-9a-f]{2})(?<mid>[0-9a-f]{2})`, `trace-ab12345678`},
		{"LogPartialHit", `(?<kind>connection|timeout|failed) .+/(?<svc>user_\w+)/(?<ep>\w+)`, `failed request to /api/v1/user_42/checkout`},
		{"LogPartialMiss", `(?<kind>connection|timeout|failed) .+/(?<svc>user_\w+)/(?<ep>\w+)`, `200 OK GET /healthz latency=1ms`},
		{"TimeoutMs", `timeout after (\d+)ms waiting`, `warn: timeout after 350ms waiting on pool`},
	}

	for _, tc := range cases {
		re := regexp.MustCompile(tc.pat)
		prog, err := regex.Compile(tc.pat)
		if err != nil {
			b.Fatal(err)
		}
		src := []byte(tc.input)
		b.Run(tc.name+"/stdlib/S1", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_ = re.FindSubmatchIndex(src)
			}
		})
		b.Run(tc.name+"/engine/S1", func(b *testing.B) {
			var st regex.State
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = prog.FindSubmatch(src, &st)
			}
		})
	}
}

func TestRandomASCIIAndUTF8Differential(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 99))
	pieces := []string{
		"http://", "https://", "www.", "yandex.ru", "/", "?", "a", "b", "c", "1", "2",
		"trace-", "ab12", "\n", " ", "новости", "é", "€", "🚀", "\xff", "\x80", "\xc3", "\xe2\x82", "\xf0\x9f",
	}
	texts := make([][]byte, 1000)
	for i := range texts {
		var sb strings.Builder
		n := rng.IntN(10)
		for range n {
			sb.WriteString(pieces[rng.IntN(len(pieces))])
		}
		texts[i] = []byte(sb.String())
	}

	pats := []struct {
		pat, repl string
		first     bool
	}{
		{`[\x00-\x7F]+`, ``, false},
		{`[\x{80}-\x{7FF}]+`, ``, false},
		{`[\x{80}-\x{FFFF}]+`, ``, false},
		{`[\x{80}-\x{7FF}]+`, `Z`, false},
		{`[\x{80}-\x{FFFF}]+`, `Z`, true},
		{`^https?://(?:www\.)?([^/]+)/.*$`, `$1`, false},
		{`([a-z]+)-([0-9a-f]{2})`, `$1:$2`, false},
		{`[^/\n]+`, `X`, false},
		{`(?i)a+`, `A`, false},
		{`a*`, `_`, false},
	}

	var st regex.State
	var dst []byte
	for _, tc := range pats {
		re := regexp.MustCompile(tc.pat)
		rc, err := regex.CompileReplacer(tc.pat, tc.repl, tc.first)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := regex.ReplacementTemplate(tc.repl)
		for idx, src := range texts {
			var want []byte
			if tc.first {
				want = refReplaceFirst(re, src, tmpl)
			} else {
				want = re.ReplaceAll(src, []byte(tmpl))
			}
			got, nextDst, _ := rc.Replace(dst[:0], src, &st)
			dst = nextDst
			if !bytes.Equal(got, want) {
				t.Fatalf("case %v row %d (%q): got %q, want %q", tc, idx, src, got, want)
			}
			app := rc.AppendReplace(dst[:0], src, &st)
			dst = app
			if !bytes.Equal(app, want) {
				t.Fatalf("AppendReplace case %v row %d (%q): got %q, want %q", tc, idx, src, app, want)
			}
		}
	}
	_ = fmt.Sprint(st.HeldBytes())
}
