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
// that text, @ as any string and # as no string, and where a character is
// due it takes any one, an operator too, as that character. Its complement
// ~, its intersection & and its numeric intervals <1-10> have no form in
// RE2 and are refused by name.
func RE2(expr string) (string, error) {
	if expr == "" {
		return "", nil
	}
	t := &regexpTranslator{in: expr}
	if !utf8.ValidString(expr) {
		t.fail("the text is not UTF-8")
	}
	t.union()
	if t.more() {
		t.fail("a closing parenthesis without its opening one; escape one that is text as \\)")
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
	t.concat()
	for t.more() && t.peek() == '|' {
		t.next()
		t.out.WriteByte('|')
		t.concat()
	}
}

// concat translates the expressions that stand one after another, of
// which there is one at least, up to a bar or a closing parenthesis.
func (t *regexpTranslator) concat() {
	for {
		t.repeat()
		if !t.more() {
			return
		}
		switch t.peek() {
		case '|', ')':
			return
		case '&':
			t.fail("the intersection & is not supported; escape an ampersand that is text as \\&")

			return
		}
	}
}

// maxRepeat is the largest count RE2 takes in braces.
const maxRepeat = 1000

// count reads the digits of a repeat count, and reports whether there are
// any.
func (t *regexpTranslator) count() (int, bool) {
	start := t.at
	for t.more() && t.peek() >= '0' && t.peek() <= '9' {
		t.next()
	}
	n, err := strconv.Atoi(t.in[start:t.at])
	if err != nil && t.at > start {
		// More digits than a count has.
		n = maxRepeat + 1
	}

	return n, t.at > start
}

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
			// Repeats of one kind are one of them, and of several kinds
			// any number: (a+)? and (a?)+ are a*.
			op := t.next()
			for t.more() && strings.ContainsRune("?*+", t.peek()) {
				if t.next() != op {
					op = '*'
				}
			}
			group()
			t.out.WriteRune(op)
		case '{':
			open := t.at
			t.next()
			// The counts are written again from their numbers: RE2 reads
			// {03} as text.
			n, ok := t.count()
			text := strconv.Itoa(n)
			if ok && t.more() && t.peek() == ',' {
				t.next()
				text += ","
				if m, bounded := t.count(); bounded {
					ok = m >= n && m <= maxRepeat
					text += strconv.Itoa(m)
				}
			}
			if !ok || n > maxRepeat || !t.more() || t.next() != '}' {
				t.at = open
				t.fail("a repeat takes counts from 0 to %d, as {2}, {2,} or {2,5}; escape a brace that is text as \\{", maxRepeat)

				return
			}
			group()
			t.out.WriteString("{" + text + "}")
		default:
			return
		}
	}
}

// classes maps the letter after a backslash to the characters it stands
// for, as a range of a character class.
var classes = map[rune]string{'d': `0-9`, 's': ` \t\n\r`, 'w': `A-Za-z0-9_`}

// simple translates one expression that nothing follows or repeats yet. A
// character that is an operator elsewhere is text here.
func (t *regexpTranslator) simple() {
	if !t.more() {
		t.fail("the expression ends where a character should follow")

		return
	}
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
			t.union()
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
	// The first character belongs to the class, a closing bracket too.
	for first := true; t.more() && (first || t.peek() != ']'); first = false {
		c, set, ok := char()
		if !ok {
			break
		}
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
	if !t.more() {
		t.at = open
		t.fail("a character class without its closing bracket; escape a bracket that is text as \\[")

		return
	}
	t.next()
	t.out.WriteByte(']')
}
