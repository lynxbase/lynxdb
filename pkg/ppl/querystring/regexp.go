package querystring

import (
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

// RE2 translates a regular expression in the syntax of Lucene, which
// OpenSearch reads between the slashes of a query, into RE2 syntax that
// matches the same strings from their start to their end.
//
// Lucene has no anchors, so ^ and $ are text there. It reads "text" as
// that text, @ as any string and # as no string. Its complement ~, its
// intersection & and its numeric intervals <1-10> have no form in RE2 and
// are refused by name.
func RE2(expr string) (string, error) {
	t := &regexpTranslator{in: expr}
	if !utf8.ValidString(expr) {
		t.fail("the text is not UTF-8")
	}
	t.union()
	if t.err == nil && t.at < len(t.in) {
		t.fail("unexpected %q", t.in[t.at:t.at+1])
	}
	if t.err != nil {
		return "", t.err
	}

	return t.out.String(), nil
}

type regexpTranslator struct {
	in  string
	at  int
	out strings.Builder
	err *Error
	// depth counts the parentheses that are open.
	depth int
}

func (t *regexpTranslator) fail(format string, args ...any) {
	if t.err == nil {
		t.err = errorf(t.at, "regular expression: "+format, args...)
	}
}

func (t *regexpTranslator) more() bool { return t.err == nil && t.at < len(t.in) }

func (t *regexpTranslator) peek() rune {
	r, _ := utf8.DecodeRuneInString(t.in[t.at:])

	return r
}

func (t *regexpTranslator) next() rune {
	r, size := utf8.DecodeRuneInString(t.in[t.at:])
	t.at += size

	return r
}

func (t *regexpTranslator) union() {
	for {
		t.concat()
		if !t.more() || t.peek() != '|' {
			return
		}
		t.next()
		t.out.WriteByte('|')
	}
}

func (t *regexpTranslator) concat() {
	for t.more() {
		switch t.peek() {
		case '|':
			return
		case ')':
			if t.depth == 0 {
				t.fail("a closing parenthesis without its opening one; escape one that is text as \\)")
			}

			return
		case '&':
			t.fail("the intersection & is not supported; escape an ampersand that is text as \\&")

			return
		}
		t.repeat()
	}
}

// maxRepeat is the largest count RE2 takes in braces.
const maxRepeat = 1000

func (t *regexpTranslator) repeat() {
	start := t.out.Len()
	t.simple()
	// group puts what a second repeat applies to in parentheses: RE2 reads
	// a+? as a lazy a+, and refuses a**.
	repeated := false
	group := func() {
		if repeated {
			operand := t.out.String()[start:]
			rest := t.out.String()[:start]
			t.out.Reset()
			t.out.WriteString(rest + "(?:" + operand + ")")
		}
		repeated = true
	}
	for t.more() {
		switch t.peek() {
		case '?', '*', '+':
			group()
			t.out.WriteRune(t.next())
		case '{':
			open := t.at
			t.next()
			end := strings.IndexByte(t.in[t.at:], '}')
			if end < 0 {
				t.fail("a repeat without its closing brace; escape a brace that is text as \\{")

				return
			}
			low, high, ranged := strings.Cut(t.in[t.at:t.at+end], ",")
			n, err := strconv.Atoi(low)
			m := n
			if ranged && high != "" && err == nil {
				m, err = strconv.Atoi(high)
			}
			if err != nil || n < 0 || m < n || m > maxRepeat {
				t.at = open
				t.fail("a repeat takes counts from 0 to %d, as {2}, {2,} or {2,5}", maxRepeat)

				return
			}
			group()
			t.out.WriteString(t.in[open : t.at+end+1])
			t.at += end + 1
		default:
			return
		}
	}
}

// classes maps the letter after a backslash to the characters it stands
// for, as a range of a character class.
var classes = map[rune]string{'d': `0-9`, 's': ` \t\n\r`, 'w': `A-Za-z0-9_`}

func (t *regexpTranslator) simple() {
	switch r := t.next(); r {
	case '.':
		t.out.WriteByte('.')
	case '@':
		t.out.WriteString("(?:.*)")
	case '#':
		// No string at all.
		t.out.WriteString(`[^\x{0}-\x{10FFFF}]`)
	case '~':
		t.at--
		t.fail("the complement ~ is not supported; escape a tilde that is text as \\~")
	case '<':
		t.at--
		t.fail("the interval <n-m> is not supported; escape an angle bracket that is text as \\<")
	case '"':
		end := strings.IndexByte(t.in[t.at:], '"')
		if end < 0 {
			t.at--
			t.fail("a quoted text without its closing quote; escape a quote that is text as \\\"")

			return
		}
		t.out.WriteString("(?:" + regexp.QuoteMeta(t.in[t.at:t.at+end]) + ")")
		t.at += end + 1
	case '(':
		t.out.WriteString("(?:")
		if t.more() && t.peek() != ')' {
			t.depth++
			t.union()
			t.depth--
		}
		if !t.more() || t.next() != ')' {
			t.fail("a parenthesis without its closing one")
		}
		t.out.WriteByte(')')
	case '[':
		t.class()
	case '\\':
		if !t.more() {
			t.fail("a backslash at the end")

			return
		}
		c := t.next()
		if set, ok := classes[c|0x20]; ok && c < utf8.RuneSelf {
			not := ""
			if c < 'a' {
				not = "^"
			}
			t.out.WriteString("[" + not + set + "]")

			return
		}
		t.out.WriteString(regexp.QuoteMeta(string(c)))
	case '?', '*', '+':
		t.at--
		t.fail("%q repeats nothing; escape one that is text as \\%c", r, r)
	default:
		t.out.WriteString(regexp.QuoteMeta(string(r)))
	}
}

// class translates a character class after its opening bracket.
func (t *regexpTranslator) class() {
	open := t.at - 1
	t.out.WriteByte('[')
	if t.more() && t.peek() == '^' {
		t.next()
		t.out.WriteByte('^')
	}
	// char reads one character of the class, or the characters a backslash
	// and a letter stand for.
	char := func() (rune, string, bool) {
		c := t.next()
		if c != '\\' {
			return c, "", true
		}
		if !t.more() {
			return 0, "", false
		}
		c = t.next()
		if set, ok := classes[c]; ok {
			return 0, set, true
		}
		if _, ok := classes[c|0x20]; ok && c < utf8.RuneSelf {
			t.at = open
			t.fail("\\%c is not supported inside a character class", c)

			return 0, "", false
		}

		return c, "", true
	}
	quote := func(c rune) string {
		if strings.ContainsRune(`\]^-[`, c) {
			return `\` + string(c)
		}

		return string(c)
	}
	empty := true
	for t.more() && t.peek() != ']' {
		c, set, ok := char()
		if !ok {
			break
		}
		empty = false
		if set != "" {
			t.out.WriteString(set)

			continue
		}
		t.out.WriteString(quote(c))
		if t.at+1 < len(t.in) && t.in[t.at] == '-' && t.in[t.at+1] != ']' {
			t.next()
			end, set, ok := char()
			if !ok || set != "" || end < c {
				t.at = open
				t.fail("a range of a character class needs two characters in their order")

				return
			}
			t.out.WriteString("-" + quote(end))
		}
	}
	if !t.more() || empty {
		t.at = open
		t.fail("a character class without characters or without its closing bracket; escape a bracket that is text as \\[")

		return
	}
	t.next()
	t.out.WriteByte(']')
}
