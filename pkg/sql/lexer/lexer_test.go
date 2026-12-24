package lexer

import (
	"strings"
	"testing"
)

func TestTokenizeBasics(t *testing.T) {
	src := "SELECT a, \"b.c\", `d``e`, 'hi''there', E'line1\\n\\t\\x41\\u0042', 42, 0xFF, 1.5e-3, .5, $1, $foo, ? FROM t;"
	toks, errs := Tokenize(src)
	if len(errs) != 0 {
		t.Fatalf("unexpected lex errors: %v", errs)
	}
	type want struct {
		kind   Kind
		raw    string
		value  string
		quoted bool
	}
	expected := []want{
		{Ident, "SELECT", "SELECT", false},
		{Ident, "a", "a", false},
		{Comma, ",", "", false},
		{Ident, `"b.c"`, "b.c", true},
		{Comma, ",", "", false},
		{Ident, "`d``e`", "d`e", true},
		{Comma, ",", "", false},
		{String, "'hi''there'", "hi'there", false},
		{Comma, ",", "", false},
		{String, `E'line1\n\t\x41\u0042'`, "line1\n\tAB", false},
		{Comma, ",", "", false},
		{Int, "42", "42", false},
		{Comma, ",", "", false},
		{Int, "0xFF", "0xFF", false},
		{Comma, ",", "", false},
		{Float, "1.5e-3", "1.5e-3", false},
		{Comma, ",", "", false},
		{Float, ".5", ".5", false},
		{Comma, ",", "", false},
		{Param, "$1", "1", false},
		{Comma, ",", "", false},
		{Param, "$foo", "foo", false},
		{Comma, ",", "", false},
		{Question, "?", "", false},
		{Ident, "FROM", "FROM", false},
		{Ident, "t", "t", false},
		{Semicolon, ";", "", false},
		{EOF, "", "", false},
	}
	if len(toks) != len(expected) {
		t.Fatalf("got %d tokens, want %d: %+v", len(toks), len(expected), toks)
	}
	for i, w := range expected {
		got := toks[i]
		if got.Kind != w.kind || got.Raw != w.raw || got.Value != w.value || got.Quoted != w.quoted {
			t.Errorf("tok[%d] = {%v, raw=%q, val=%q, quoted=%v}, want {%v, raw=%q, val=%q, quoted=%v}",
				i, got.Kind, got.Raw, got.Value, got.Quoted, w.kind, w.raw, w.value, w.quoted)
		}
	}
}

func TestTokenizeOperators(t *testing.T) {
	src := ":: -> ->> => || != <> <= >= <=> @@@ @@ ## + - * / % = < > ( ) [ ] , . ; : ?"
	toks, errs := Tokenize(src)
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %v", errs)
	}
	want := []Kind{
		DoubleColon, Arrow, ArrowText, FatArrow, Concat, NotEq, NotEq, Le, Ge, NullSafeEq,
		MatchOp, AtAt, HashHash, Plus, Minus, Star, Slash, Percent, Eq, Lt, Gt,
		LParen, RParen, LBracket, RBracket, Comma, Dot, Semicolon, Colon, Question, EOF,
	}
	if len(toks) != len(want) {
		t.Fatalf("got %d tokens, want %d", len(toks), len(want))
	}
	for i, k := range want {
		if toks[i].Kind != k {
			t.Errorf("tok[%d].Kind = %v, want %v (raw=%q)", i, toks[i].Kind, k, toks[i].Raw)
		}
	}
}

func TestTokenizeCommentsAndPositions(t *testing.T) {
	src := "-- line comment\nSELECT /* outer /* nested */ comment */\n  x /* inline */ FROM t"
	toks, errs := Tokenize(src)
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %v", errs)
	}
	if len(toks) != 5 {
		t.Fatalf("got %d tokens, want 5: %+v", len(toks), toks)
	}
	if toks[0].Pos.Line != 2 || toks[0].Pos.Col != 1 {
		t.Errorf("SELECT pos = %+v, want line 2 col 1", toks[0].Pos)
	}
	if toks[1].Raw != "x" || toks[1].Pos.Line != 3 || toks[1].Pos.Col != 3 {
		t.Errorf("x = %+v, want line 3 col 3", toks[1])
	}
	if toks[2].Raw != "FROM" || toks[2].Pos.Line != 3 || toks[2].Pos.Col != 18 {
		t.Errorf("FROM = %+v, want line 3 col 18", toks[2])
	}
}

func TestTokenIs(t *testing.T) {
	toks, errs := Tokenize(`select SELECT "SELECT" bm25 BM25 try_cast 123`)
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %v", errs)
	}
	if !toks[0].Is("SELECT") {
		t.Errorf("lowercase select should match SELECT")
	}
	if !toks[1].Is("SELECT") {
		t.Errorf("uppercase SELECT should match SELECT")
	}
	if toks[2].Is("SELECT") {
		t.Errorf("quoted \"SELECT\" must not match Is(SELECT)")
	}
	if !toks[3].Is("BM25") || !toks[4].Is("BM25") {
		t.Errorf("bm25/BM25 should match BM25")
	}
	if toks[3].Is("BM26") {
		t.Errorf("bm25 must not match BM26")
	}
	if !toks[5].Is("TRY_CAST") {
		t.Errorf("try_cast should match TRY_CAST")
	}
	if toks[6].Is("123") {
		t.Errorf("Int token must not match Is")
	}
}

func TestTokenizeBackslashInStandardSQLString(t *testing.T) {
	src := `REGEXP_REPLACE(Referer, '^https?://(?:www\.)?([^/]+)/.*$', '\1')`
	toks, errs := Tokenize(src)
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %v", errs)
	}
	if toks[4].Kind != String || toks[4].Value != `^https?://(?:www\.)?([^/]+)/.*$` {
		t.Errorf("pattern = %q", toks[4].Value)
	}
	if toks[6].Kind != String || toks[6].Value != `\1` {
		t.Errorf("replacement = %q, want \\1", toks[6].Value)
	}
}

func TestTokenizeErrors(t *testing.T) {
	cases := []struct {
		name string
		src  string
		want string
	}{
		{"unterminated string", "SELECT 'abc", "unterminated string literal"},
		{"unterminated escape string", "SELECT E'abc\\", "unterminated string literal"},
		{"unterminated double quote", `SELECT "abc`, "unterminated quoted identifier"},
		{"unterminated backtick", "SELECT `abc", "unterminated quoted identifier"},
		{"unterminated block comment", "SELECT /* outer /* inner */", "unterminated block comment"},
		{"invalid hex", "SELECT 0x", "invalid hexadecimal literal"},
		{"invalid param", "SELECT $ ", "expected parameter"},
		{"invalid utf8 bare", "SELECT \xff", "invalid UTF-8"},
		{"invalid utf8 in string", "SELECT 'a\xffb'", "invalid UTF-8"},
		{"invalid utf8 in comment", "SELECT /* \xff */ 1", "invalid UTF-8"},
		{"invalid utf8 in line comment", "-- \xff\nSELECT 1", "invalid UTF-8"},
		{"invalid utf8 in quoted ident", "SELECT \"a\xffb\"", "invalid UTF-8"},
		{"unexpected char", "SELECT ~1", "unexpected character"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, errs := Tokenize(tc.src)
			if len(errs) == 0 {
				t.Fatalf("expected error containing %q, got none", tc.want)
			}
			if !strings.Contains(errs[0].Msg, tc.want) {
				t.Errorf("err = %q, want substring %q", errs[0].Msg, tc.want)
			}
		})
	}
}

func TestTokenizeMaxTokensLimit(t *testing.T) {
	src := strings.Repeat("1+", 20) + "1"
	_, errs := AppendTokensLimit(nil, src, 10)
	if len(errs) == 0 || !strings.Contains(errs[0].Msg, "maximum token limit") {
		t.Fatalf("expected token limit error, got %v", errs)
	}
}

func TestTokenizeUnicodeMultiline(t *testing.T) {
	src := "SELECT 'héllo\nworld', \"col😀\""
	toks, errs := Tokenize(src)
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %v", errs)
	}
	if toks[1].Value != "héllo\nworld" {
		t.Errorf("string value = %q", toks[1].Value)
	}
	if toks[1].End.Line != 2 || toks[1].End.Col != 7 {
		t.Errorf("string end = %+v, want 2:7", toks[1].End)
	}
	if toks[3].Value != "col😀" || !toks[3].Quoted {
		t.Errorf("quoted ident = %+v", toks[3])
	}
}

func TestCompactTokensParity(t *testing.T) {
	inputs := []string{
		`SELECT a, "b.c", ` + "`d``e`" + `, 'hi''there', E'line1\n\t\x41', 42, 0xFF, 1.5e-3, .5, $1, $foo, ? FROM t;`,
		`-- comment\nSELECT /* nested /* block */ */ body @@@ 'err', data::JSON->'a'->>'b' FROM app-*`,
		`SELECT 'unterminated`,
	}
	for _, src := range inputs {
		full, fullErrs := Tokenize(src)
		comp, unesc, compErrs := AppendCompactTokensLimit(nil, nil, src, DefaultMaxTokens)
		if len(fullErrs) != len(compErrs) {
			t.Fatalf("src=%q: fullErrs=%d compErrs=%d", src, len(fullErrs), len(compErrs))
		}
		if len(full) != len(comp) {
			t.Fatalf("src=%q: full=%d comp=%d", src, len(full), len(comp))
		}
		for i := range full {
			ft := full[i]
			ct := comp[i]
			if ft.Kind != ct.Kind || ft.Quoted != ct.Quoted || ft.KW != ct.KW ||
				ft.Pos != ct.StartPos() || ft.End != ct.EndPos() ||
				ft.Raw != ct.Raw(src) || ft.Value != ct.Value(src, unesc) {
				t.Errorf("src=%q tok[%d]: full=%+v compact={kind=%v raw=%q val=%q pos=%v end=%v quoted=%v kw=%v}",
					src, i, ft, ct.Kind, ct.Raw(src), ct.Value(src, unesc), ct.StartPos(), ct.EndPos(), ct.Quoted, ct.KW)
			}
		}
	}
}
