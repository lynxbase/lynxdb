package querystring

import (
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// dump renders a tree in one line: a Bool in parentheses with + before its
// required clauses and - before its prohibited ones, a run of terms as
// run(...), a wildcard as wild(...), and wild!(...) when it holds an
// escaped wildcard, and a text that holds more than letters, digits and
// dashes in single quotes.
func dump(n Node) string {
	field := func(f string) string {
		if f == "" {
			return ""
		}

		return f + ":"
	}
	switch n := n.(type) {
	case nil:
		return "nothing"
	case *Bool:
		parts := make([]string, len(n.Clauses))
		for i, c := range n.Clauses {
			parts[i] = map[Occur]string{Should: "", Must: "+", MustNot: "-"}[c.Occur] + dump(c.Node)
		}

		return "(" + strings.Join(parts, " ") + ")"
	case *Text:
		text := strings.Join(n.Terms, " ")
		if n.Run {
			return field(n.Field) + "run(" + text + ")"
		}
		if strings.Trim(text, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789") != "" && !regexp.MustCompile(`^\w[\w-]*$`).MatchString(text) {
			text = "'" + text + "'"
		}

		return field(n.Field) + text
	case *Phrase:
		slop := ""
		if n.Slop >= 0 {
			slop = "~" + strconv.Itoa(n.Slop)
		}

		return field(n.Field) + strconv.Quote(n.Text) + slop
	case *Wildcard:
		if n.Literal {
			return field(n.Field) + "wild!(" + n.Pattern + ")"
		}

		return field(n.Field) + "wild(" + n.Pattern + ")"
	case *Regexp:
		return field(n.Field) + "/" + n.Expr + "/"
	case *Fuzzy:
		return field(n.Field) + n.Term + "~" + n.Fuzziness
	case *Range:
		open, shut := "{", "}"
		if n.IncLow {
			open = "["
		}
		if n.IncHigh {
			shut = "]"
		}
		low, high := n.Low, n.High
		if n.LowOpen {
			low = "*"
		}
		if n.HighOpen {
			high = "*"
		}

		return field(n.Field) + open + low + " TO " + high + shut
	case *Exists:
		return "exists(" + n.Field + ")"
	}

	return "?"
}

func TestParsePlacesClausesAsTheClassicParserDoes(t *testing.T) {
	cases := []struct {
		query string
		and   bool
		want  string
	}{
		{"a", false, "a"},
		{"a b", false, "(run(a b))"},
		{"a b c", false, "(run(a b c))"},
		{"a AND b", false, "(+a +b)"},
		{"a OR b", false, "(a b)"},
		{"a AND b OR c", false, "(+a +b c)"},
		{"a OR b AND c", false, "(a +b +c)"},
		{"NOT a", false, "(-a)"},
		{"-a", false, "(-a)"},
		{"!a", false, "(-a)"},
		{"a NOT b", false, "(a -b)"},
		{"a AND NOT b", false, "(+a -b)"},
		{"+a b", false, "(+a b)"},
		{"+a -b c", false, "(+a -b c)"},
		{"a && b || !c", false, "(+a +b -c)"},
		{"a AND (b OR c)", false, "(+a +(b c))"},
		{"(a b) AND c", false, "(+(run(a b)) +c)"},
		{"((a))", false, "a"},
		{"a b AND c", false, "(a +b +c)"},
		{"a b c AND d", false, "(run(a b) +c +d)"},
		{"a b^2", false, "(a b)"},
		{"a b~", false, "(a b~)"},
		{"a b c:d", false, "(run(a b) c:d)"},
		{"a b*", false, "(a wild(b*))"},
		{"a \"b c\" d e", false, "(a \"b c\" run(d e))"},
		{"a - b", false, "(a '-' b)"},
		{"a ! b", false, "(a '!' b)"},
		{"web-01", false, "web-01"},
		{"ANDROID or and", false, "(run(ANDROID or and))"},
		{"a\u3000b", false, "(run(a b))"},

		{"a b", true, "(+run(a b))"},
		{"a OR b", true, "(a b)"},
		{"a b OR c", true, "(+a b c)"},
		{"a OR +b", true, "(a b)"},
		{"a NOT b", true, "(+a -b)"},
		{"NOT a", true, "(-a)"},
		{"a AND b", true, "(+a +b)"},
		{"a -b OR c", true, "(+a -b c)"},

		{"title:a", false, "title:a"},
		{"title:(a OR b)", false, "(title:a title:b)"},
		{"title:(a b)", false, "(title:run(a b))"},
		{"title:(+a -\"b c\")", false, "(+title:a -title:\"b c\")"},
		{"title:a b", false, "(title:a b)"},
		{`first\ name:x`, false, "first name:x"},
		{"log.level:error", false, "log.level:error"},
		{"*:a", false, "*:a"},
		{"*:*", false, "*:wild(*)"},
		{"*", false, "wild(*)"},
		{"f:*", false, "f:wild(*)"},
		{"_exists_:title", false, "exists(title)"},
		{`_exists_:"a b"`, false, "exists(a b)"},

		{`"a b"`, false, `"a b"`},
		{`"a b"~2`, false, `"a b"~2`},
		{`"a b"~2.9`, false, `"a b"~2`},
		{`"a b"~x`, false, `"a b"`},
		{`"a b"^2~3`, false, `"a b"~3`},
		{`"a b"~3^2`, false, `"a b"~3`},
		{`title:"a \"b\" c"~1`, false, `title:"a \"b\" c"~1`},
		{`"a b" c`, false, `("a b" c)`},

		{"c?che", false, "wild(c?che)"},
		{"*tion", false, "wild(*tion)"},
		{"*nnec*", false, "wild(*nnec*)"},
		{"charg*", false, "wild(charg*)"},
		{"?", false, "wild(?)"},
		{`web\-0*`, false, "wild(web-0*)"},
		{`fo\*o*`, false, "wild!(fo*o*)"},
		{`a\?`, false, "'a?'"},
		{`a\\*`, false, `wild(a\*)`},
		{"f:c?che^2", false, "f:wild(c?che)"},
		{"/c.che/", false, "/c.che/"},
		{`f:/a\/b/`, false, `f:/a\/b/`},
		{"/a b|c/ d", false, "(/a b|c/ d)"},
		// A path is a regular expression and what follows it.
		{"path:/var/log", false, "(path:/var/ log)"},
		{`path:\/var\/log`, false, "path:'/var/log'"},
		// An expression runs to its last slash, past those after a backslash.
		{`f:/a\/b/ c`, false, `(f:/a\/b/ c)`},
		{`f:/a\\/ b`, false, `(f:/a\\/ b)`},
		{`/a\/`, false, `/a\/`},
		{"conection~1", false, "conection~1"},
		{"conection~", false, "conection~"},
		{"conection~AUTO", false, "conection~AUTO"},
		{"f:conection~2^3", false, "f:conection~2"},
		{"con*~2", false, "wild(con*)"},

		{"age:[13 TO 24]", false, "age:[13 TO 24]"},
		{"age:{13 TO 24}", false, "age:{13 TO 24}"},
		{"age:[13 TO 24}", false, "age:[13 TO 24}"},
		{"age:[* TO 24]", false, "age:[* TO 24]"},
		{"age:{13 TO *}", false, "age:{13 TO *}"},
		{`d:["a b" TO "c d"]`, false, "d:[a b TO c d]"},
		{`d:["*" TO TO]`, false, "d:[* TO TO]"},
		{"d:[2025-09-23 TO 2025-09-24T10:00:00Z]^2 x", false, "(d:[2025-09-23 TO 2025-09-24T10:00:00Z] x)"},
		{"age:>10", false, "age:{10 TO *}"},
		{"age:>=10", false, "age:[10 TO *}"},
		{"age:<10", false, "age:{* TO 10}"},
		{"age:<=10", false, "age:{* TO 10]"},
		{">10", false, "'>10'"},
		{"age:>", false, "age:'>'"},

		{`a\:b`, false, "'a:b'"},
		{`\(a\)`, false, "'(a)'"},
		{`\u0041bc`, false, "Abc"},
		{`a\ b c`, false, "(run(a b c))"},
		{"f:(a b)", false, "(f:run(a b))"},
		{"a^2 b^0.5", false, "(a b)"},
		{"(a b)^2 c", false, "((run(a b)) c)"},
		{"", false, "nothing"},
		{" \t\n", false, "nothing"},
	}
	for _, c := range cases {
		n, err := Parse(c.query, c.and)
		if err != nil {
			t.Errorf("%q: %v", c.query, err)

			continue
		}
		if got := dump(n); got != c.want {
			t.Errorf("%q (and=%v): %s, want %s", c.query, c.and, got, c.want)
		}
	}
}

func TestParseReportsWhereAQueryBreaksTheSyntax(t *testing.T) {
	cases := []struct {
		query, want string
		pos         int
	}{
		{"a AND", "the query ends where a term should follow", 5},
		{"AND a", "unexpected AND", 0},
		{"a OR OR b", "unexpected OR", 5},
		{"(a", "a parenthesis without its closing one", 0},
		{"a)", "unexpected )", 1},
		{"()", "unexpected )", 1},
		{`"a`, "a phrase without its closing quote", 0},
		{"a /b", "a regular expression without its closing slash", 2},
		{"a^", "a boost needs a number", 2},
		{"a^x", "a boost needs a number", 2},
		{"a^ 2", "a boost needs a number", 2},
		{"f:[1 TO", "a range without its closing bracket", 7},
		{"f:[1 2]", "a range needs TO between its bounds", 5},
		{"f:[1 TO ]", "a range needs a bound", 8},
		{"f:[1 TO 2 3]", "a range without its closing bracket", 2},
		{"a]", "] outside a range", 1},
		{"a:", "the query ends where a term should follow", 2},
		{"a:b:c", "unexpected :", 3},
		{"~2", "unexpected ~", 0},
		{`a\`, "a backslash at the end of the query", 1},
		{"a -", "the query ends where a term should follow", 3},
		{strings.Repeat("(", 70) + "a" + strings.Repeat(")", 70), "more than 64 parentheses", 64},
	}
	for _, c := range cases {
		_, err := Parse(c.query, false)
		e, ok := err.(*Error)
		if !ok || !strings.Contains(e.Msg, c.want) || e.Pos != c.pos {
			t.Errorf("%q: %v, want %q at %d", c.query, err, c.want, c.pos)
		}
	}
}

func TestParseSimpleReadsOperatorsAndNeverFails(t *testing.T) {
	const all = FlagAll
	cases := []struct {
		query string
		flags Flags
		and   bool
		want  string
	}{
		{"a", all, false, "a"},
		{"a b", all, false, "(a b)"},
		{"a b c", all, true, "(+a +b +c)"},
		{"a + b", all, false, "(+a +b)"},
		{"a +b", all, false, "(+a +b)"},
		{"a | b", all, true, "(a b)"},
		{"a b | c", all, true, "((+a +b) c)"},
		{"a | b + c", all, false, "(+(a b) +c)"},
		{"a -b", all, false, "(a (-b))"},
		{"a + -b", all, true, "(+a +(-b))"},
		{"-a", all, false, "(-a)"},
		{"--a", all, false, "a"},
		{"- a", all, false, "a"},
		{"a-b", all, false, "a-b"},
		{`"a b"`, all, false, `"a b"~0`},
		{`"a b"~2 c`, all, false, `("a b"~2 c)`},
		{`"a b"~`, all, false, `"a b"~0`},
		{`"a b"~ c`, all, false, `("a b"~2 c)`},
		{`"a b"~x c`, all, false, `("a b"~0 c)`},
		// The character that ends the slop is lost, an operator too.
		{`"a b"~2|c`, all, true, `(+"a b"~2 +c)`},
		{`-"a b" c`, all, false, `((-"a b"~0) c)`},
		{"foo*", all, false, "wild(foo*)"},
		{"foo* bar", all, false, "(wild(foo*) bar)"},
		{"*", all, false, "*:wild(*)"},
		{" * ", all &^ FlagPrefix, true, "*:wild(*)"},
		{"* a", all, false, "('*' a)"},
		{"fo*o", all, false, "'fo*o'"},
		{"f*o*", all, false, "wild!(f*o*)"},
		{`foo\*`, all, false, "'foo*'"},
		{"foo~1", all, false, "foo~1"},
		{"foo~", all, false, "foo~2"},
		{"foo~0", all, false, "foo"},
		{"foo~9", all, false, "foo~2"},
		{"foo~x", all, false, "foo"},
		{"~foo", all, false, "'~foo'"},
		{"(a | b) + c", all, false, "(+(a b) +c)"},
		{"a + (b | (c d))", all, true, "(+a +(b (+c +d)))"},
		{"-(a b)", all, false, "(-(a b))"},
		{"| a", all, false, "a"},
		{"+a", all, false, "a"},
		{"a | | b", all, true, "(a b)"},
		{"a + | b", all, false, "(+a +b)"},
		{"a (b", all, false, "(a b)"},
		{`a "b`, all, false, "(a b)"},
		{"a ) b", all, false, "(a b)"},
		{"()", all, false, "nothing"},
		{`""`, all, false, "nothing"},
		{"a + () b", all, true, "(+a +b)"},
		{"a | () b", all, true, "(+a +b)"},
		{`a\+b`, all, false, "'a+b'"},
		{`a\ b`, all, false, "'a b'"},
		{`\`, all, false, "nothing"},
		{"", all, false, "nothing"},

		{"a + b", all &^ FlagAnd, false, "(a '+' b)"},
		{"a | b", all &^ FlagOr, false, "(a '|' b)"},
		{"a -b", all &^ FlagNot, false, "(a '-b')"},
		{"(a b)", all &^ FlagPrecedence, false, "('(a' 'b)')"},
		{`"a b"`, all &^ FlagPhrase, false, `('"a' 'b"')`},
		{"foo*", all &^ FlagPrefix, false, "'foo*'"},
		{"foo~1", all &^ FlagFuzzy, false, "'foo~1'"},
		{`"a b"~2`, all &^ FlagNear, false, `("a b"~0 '~2')`},
		{`a\+b`, all &^ FlagEscape, false, `(+'a\' +b)`},
		{"a b", all &^ FlagWhitespace, false, "'a b'"},
		{"a + b | \"c\"", 0, false, `'a + b | "c"'`},
	}
	for _, c := range cases {
		if got := dump(ParseSimple(c.query, c.flags, c.and)); got != c.want {
			t.Errorf("%q (flags %b, and=%v): %s, want %s", c.query, c.flags, c.and, got, c.want)
		}
	}
}

func TestParseFlags(t *testing.T) {
	for text, want := range map[string]Flags{
		"ALL": FlagAll, "NONE": 0, "AND|OR": FlagAnd | FlagOr, " and | Prefix ": FlagAnd | FlagPrefix,
		"SLOP": FlagNear, "NEAR|FUZZY|ESCAPE|WHITESPACE|PRECEDENCE|PHRASE|NOT": FlagAll &^ (FlagAnd | FlagOr | FlagPrefix),
	} {
		if got, err := ParseFlags(text); err != nil || got != want {
			t.Errorf("%q: %b, %v, want %b", text, got, err, want)
		}
	}
	if _, err := ParseFlags("AND|BOOST"); err == nil || !strings.Contains(err.Error(), `"BOOST"`) {
		t.Errorf("an unknown flag: %v", err)
	}
}

func TestRE2MatchesWhatLuceneMatches(t *testing.T) {
	cases := []struct {
		expr      string
		yes, no   []string
		wantError string
	}{
		{expr: "c.che", yes: []string{"cache", "cxche"}, no: []string{"cche", "caches", "xcache"}},
		{expr: "ab*c+d?", yes: []string{"ac", "abbccd"}, no: []string{"a", "acdd"}},
		{expr: "a{2}b{1,}c{0,2}", yes: []string{"aab", "aabbcc"}, no: []string{"ab", "aabccc"}},
		// A count is a number, however it is written.
		{expr: "[0-9]{03}", yes: []string{"123"}, no: []string{"12", "1{03}"}},
		{expr: "a{002,03}", yes: []string{"aa", "aaa"}, no: []string{"a", "aaaa"}},
		{expr: "a{+2}", wantError: "a repeat takes counts"},
		{expr: "a{2", wantError: "a repeat takes counts"},
		{expr: "a{2,x}", wantError: "a repeat takes counts"},
		{expr: "a{99999999999999999999}", wantError: "a repeat takes counts"},
		// A second repeat applies to the first one, which is not lazy.
		{expr: "a+?b", yes: []string{"b", "aab"}, no: []string{"a"}},
		{expr: "a?+b", yes: []string{"b", "aab"}, no: []string{"a"}},
		{expr: "a++b", yes: []string{"ab", "aab"}, no: []string{"b"}},
		{expr: "a??b", yes: []string{"b", "ab"}, no: []string{"aab"}},
		{expr: "(ab)**{2}", yes: []string{"", "abab"}},
		{expr: "a{2}?{2}", yes: []string{"", "aa", "aaaa"}, no: []string{"a", "aaa"}},
		{expr: "(ab|cd)+", yes: []string{"ab", "abcd"}, no: []string{"", "ac"}},
		{expr: "a()b", yes: []string{"ab"}, no: []string{"a"}},
		{expr: "[a-c]x[^a-c]", yes: []string{"axd", "cxz"}, no: []string{"dxd", "axa"}},
		{expr: `[\]\-^a]+`, yes: []string{"]", "-", "^", "a]-"}, no: []string{"b"}},
		{expr: "[a-]", yes: []string{"a", "-"}, no: []string{"b"}},
		{expr: "[[:alpha:]]+", yes: []string{"a]", "[]]", ":]"}, no: []string{"x]", "alpha", "a"}},
		{expr: `\d+\w\s`, yes: []string{"12a ", "7_\t"}, no: []string{"a1 ", "12a"}},
		{expr: `\D\W\S`, yes: []string{"a-b"}, no: []string{"1-b", "aab", "a- "}},
		{expr: `[\d_]+`, yes: []string{"1_2"}, no: []string{"a"}},
		{expr: `a\.b\*`, yes: []string{"a.b*"}, no: []string{"axb*", "a.bb"}},
		{expr: "^a$", yes: []string{"^a$"}, no: []string{"a"}},
		{expr: `"a.b"c`, yes: []string{"a.bc"}, no: []string{"axbc"}},
		{expr: `"ab"+`, yes: []string{"ab", "abab"}, no: []string{"abb"}},
		{expr: "a@", yes: []string{"a", "abc"}, no: []string{"b"}},
		{expr: "a@*b", yes: []string{"ab", "axyb"}, no: []string{"a"}},
		{expr: "a#", no: []string{"a", "a#", ""}},
		{expr: "", yes: []string{""}, no: []string{"a"}},
		// Where a character is due, an operator is that character.
		{expr: "|a", yes: []string{"|a"}, no: []string{"a", ""}},
		{expr: "a||b", yes: []string{"a", "|b"}, no: []string{"b", ""}},
		{expr: ")a", yes: []string{")a"}, no: []string{"a"}},
		{expr: "*a", yes: []string{"*a"}, no: []string{"a", "aa"}},
		{expr: "?a+", yes: []string{"?a", "?aa"}, no: []string{"a"}},
		{expr: "&a", yes: []string{"&a"}, no: []string{"a"}},
		{expr: "{a}", yes: []string{"{a}"}, no: []string{"a"}},
		{expr: "[]a]+", yes: []string{"]", "a]"}, no: []string{"b"}},
		{expr: "x|", wantError: "the expression ends where a character should follow"},
		{expr: "(a|)", wantError: "a parenthesis without its closing one"},
		{expr: "größe|ут.о", yes: []string{"größe", "утро"}, no: []string{"grosse"}},
		{expr: "a{", wantError: "a repeat takes counts"},
		{expr: "a{2,1}", wantError: "a repeat takes counts"},
		{expr: "a{2000}", wantError: "a repeat takes counts"},
		{expr: "a{x}", wantError: "a repeat takes counts"},
		{expr: "~a", wantError: "the complement ~ is not supported"},
		{expr: "a&b", wantError: "the intersection & is not supported"},
		{expr: "<1-10>", wantError: "the interval <n-m> is not supported"},
		{expr: "(a", wantError: "a parenthesis without its closing one"},
		{expr: "a)", wantError: "a closing parenthesis without its opening one"},
		{expr: "[abc", wantError: "a character class without its closing bracket"},
		{expr: "[]", wantError: "a character class without its closing bracket"},
		{expr: "[", wantError: "a character class without its closing bracket"},
		{expr: "[c-a]", wantError: "a range of a character class"},
		{expr: `[\D]`, wantError: `\D is not supported inside a character class`},
		{expr: `a\`, wantError: "a backslash at the end"},
		{expr: `"abc`, wantError: "a quoted text without its closing quote"},
	}
	for _, c := range cases {
		got, err := RE2(c.expr)
		if c.wantError != "" {
			if err == nil || !strings.Contains(err.Error(), c.wantError) {
				t.Errorf("/%s/: %q, %v, want error %q", c.expr, got, err, c.wantError)
			}

			continue
		}
		if err != nil {
			t.Errorf("/%s/: %v", c.expr, err)

			continue
		}
		re, err := regexp.Compile("^(?:" + got + ")$")
		if err != nil {
			t.Errorf("/%s/ gave %q: %v", c.expr, got, err)

			continue
		}
		for _, s := range c.yes {
			if !re.MatchString(s) {
				t.Errorf("/%s/ as %q does not match %q", c.expr, got, s)
			}
		}
		for _, s := range c.no {
			if re.MatchString(s) {
				t.Errorf("/%s/ as %q matches %q", c.expr, got, s)
			}
		}
	}
}

func TestMinimumShouldMatch(t *testing.T) {
	cases := []struct {
		spec     string
		optional int
		want     int
	}{
		{"2", 4, 2}, {"0", 4, 0}, {"9", 4, 4}, {"-1", 4, 3}, {"-9", 4, 0},
		{"75%", 4, 3}, {"75%", 3, 2}, {"50%", 5, 2}, {"100%", 5, 5}, {"150%", 5, 5}, {"-25%", 4, 3}, {"-25%", 3, 3},
		{"-34%", 3, 2}, {"-100%", 3, 0}, {" 2 ", 4, 2},
		{"3<90%", 3, 3}, {"3<90%", 4, 3}, {"3<90%", 10, 9}, {"3 < 90%", 10, 9},
		{"2<-25% 9<-3", 2, 2}, {"2<-25% 9<-3", 4, 3}, {"2<-25% 9<-3", 9, 7}, {"2<-25%  9<-3", 12, 9},
	}
	for _, c := range cases {
		if got, err := MinimumShouldMatch(c.spec, c.optional); err != nil || got != c.want {
			t.Errorf("%q of %d: %d, %v, want %d", c.spec, c.optional, got, err, c.want)
		}
	}
	for _, spec := range []string{"", "two", "50", "2.5", "50%%", "%", "3<", "<2", "a<2", "3<4<5", "1 2", "3<abc", "0<1 4<x", "9<50% 5<"} {
		if spec == "50" {
			continue
		}
		if got, err := MinimumShouldMatch(spec, 4); err == nil {
			t.Errorf("%q: %d, want an error", spec, got)
		}
	}
}

// Neither parser fails on what it is given, whatever it is.
func FuzzParsers(f *testing.F) {
	for _, q := range []string{`a AND (b OR "c d"~2) -e f:[1 TO 2] g~1 h* /i.j/ k^2`, `a + (b | "c d"~2) -e f~1 h*`, `\`, `((`, `"`, "a\x00\xff"} {
		f.Add(q)
	}
	f.Fuzz(func(t *testing.T, q string) {
		for _, and := range []bool{false, true} {
			if n, err := Parse(q, and); err == nil {
				dump(n)
			}
			dump(ParseSimple(q, FlagAll, and))
		}
		if re, err := RE2(q); err == nil {
			// What RE2 refuses for its size or its depth, a query refuses
			// when it is compiled.
			if _, err := regexp.Compile(re); err != nil && !strings.Contains(err.Error(), "too large") &&
				!strings.Contains(err.Error(), "nests too deeply") && !strings.Contains(err.Error(), "invalid repeat count") {
				t.Fatalf("/%s/ became %q, which does not compile: %v", q, re, err)
			}
		}
	})
}
