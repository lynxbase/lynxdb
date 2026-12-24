package tokenfilter

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

// glob is a wildcard pattern over one token: a star stands for any run of
// its runes, a question mark for one, and every other byte for itself.
type glob struct {
	// pat is the pattern in lowercase, without a star next to a star, and
	// mask has 0x20 under each of its ASCII letters, which match either
	// case.
	pat, mask []byte
}

// Glob matches the wildcard pattern where a token of a text matches it from
// its start to its end, in any letter case: a star stands for any run of
// letters and digits, a question mark for one of them. A pattern that holds
// a separator matches a run of tokens with that separator between them.
func Glob(pattern string) (Pattern, error) {
	if !strings.ContainsAny(pattern, "*?") {
		return Word(pattern).IgnoreCase(), nil
	}
	if !tokenRunes(strings.NewReplacer("*", "", "?", "").Replace(pattern)) {
		return Regexp(globRegexp(pattern))
	}
	for strings.Contains(pattern, "**") {
		pattern = strings.ReplaceAll(pattern, "**", "*")
	}
	if prefix, star := strings.CutSuffix(pattern, "*"); star && prefix != "" && !strings.ContainsAny(prefix, "*?") {
		return Prefix(prefix).IgnoreCase(), nil
	}
	g := &glob{pat: appendLower(nil, []byte(pattern))}
	g.mask = make([]byte, len(g.pat))
	for i, c := range g.pat {
		if c >= 'a' && c <= 'z' {
			g.mask[i] = 0x20
		}
	}
	lower := string(g.pat)
	t := newTokenTest('g', lower)
	t.glob, t.lower = g, !isASCII(g.pat)
	// A star takes any number of bytes, each other byte of the pattern one.
	t.shortest = len(g.pat) - strings.Count(lower, "*")
	if t.shortest == len(g.pat) {
		t.longest = t.shortest
	}
	t.anchorOn(longestRun(lower, "*?"))
	// The anchor alone decides for a pattern that is the anchor between
	// stars, or after one.
	switch literal := string(t.anchor.needle); {
	case literal == "":
	case lower == "*"+literal+"*":
		t.inside = true
	case lower == "*"+literal:
		t.ending = true
	}
	t.initWordPattern()

	return Pattern{token: t}, nil
}

// globRegexp returns the regular expression that matches, in any case, a
// run of tokens that a wildcard pattern matches from its start to its end:
// a star stands for any letters and digits, a question mark for one.
func globRegexp(glob string) string {
	const token, boundary = `[\pL\pN]`, `[^\pL\pN]`
	var b strings.Builder
	b.WriteString("(?i)(?:^|" + boundary + ")")
	for _, r := range glob {
		switch r {
		case '*':
			b.WriteString(token + "*")
		case '?':
			b.WriteString(token)
		default:
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	b.WriteString("(?:$|" + boundary + ")")

	return b.String()
}

// match reports whether token, one token of a text, matches the pattern.
func (g *glob) match(token []byte) bool {
	p, t := 0, 0
	// star is where the last star of the pattern met stands, and mark the
	// end of the runes it has taken.
	star, mark := -1, 0
	for t < len(token) {
		if p < len(g.pat) {
			switch c := g.pat[p]; {
			case c == '*':
				star, mark = p, t
				p++

				continue
			case c == '?':
				p++
				t += runeLen(token[t:])

				continue
			case token[t]|g.mask[p] == c:
				p++
				t++

				continue
			}
		}
		if star < 0 {
			return false
		}
		// The star takes one more rune, and the rest is matched again.
		mark += runeLen(token[mark:])
		p, t = star+1, mark
	}
	for p < len(g.pat) && g.pat[p] == '*' {
		p++
	}

	return p == len(g.pat)
}

// runeLen returns the length of the rune that b starts with.
func runeLen(b []byte) int {
	if b[0] < utf8.RuneSelf {
		return 1
	}
	_, size := utf8.DecodeRune(b)

	return size
}
