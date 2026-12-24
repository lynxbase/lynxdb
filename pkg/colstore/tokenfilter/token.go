package tokenfilter

import (
	"encoding/binary"
	"math/bits"
	"regexp"
	"regexp/syntax"
	"strings"
	"sync"
)

// tokenTest is what a pattern of Glob, TokenRegexp or Fuzzy matches: a text
// one of whose tokens passes a test as a whole, in any letter case.
//
// A text is searched for the anchor, a byte string that every passing token
// holds, and only the token around it is tested, so a search costs about
// what a search for the anchor does. A test without an anchor reads every
// token of the text.
//
// A wildcard pattern and a word to be near ignore case as a pattern of
// IgnoreCase does: an ASCII letter of theirs matches both of its cases, and
// when they hold a letter outside ASCII the text is lowered first.
type tokenTest struct {
	// One of glob, re and fuzzy is set, and auto answers for re where it
	// can.
	glob   *glob
	re     *regexp.Regexp
	auto   *automaton
	reInfo *regexpInfo
	reMeta *tokenRegexpMeta
	fuzzy  *fuzzy
	wp     WordPatternInfo
	// anchor finds the bytes that every passing token holds; its needle is
	// empty when the test names none.
	anchor Pattern
	// inside is set when every token that holds the anchor passes, and
	// ending when every token that ends with it does.
	inside, ending bool
	// lower is set for a test that reads a text lowered.
	lower bool
	// shortest and longest bound the bytes of an ASCII token that passes;
	// longest is 0 for a test that bounds none.
	shortest, longest int
	// never is set for a test that no token passes.
	never bool
	// key tells the test from every other, for AppendKey.
	key []byte
	// scratches holds what a test reuses between tokens, one per goroutine
	// at work.
	scratches sync.Pool
}

// tokenScratch is what a test of tokens reuses between them: the runes of
// a token, and the automaton states of an expression.
type tokenScratch struct {
	runes  []rune
	states *states
}

func newTokenTest(kind byte, source string, params ...int) *tokenTest {
	t := &tokenTest{key: append([]byte{kind}, source...)}
	for _, p := range params {
		t.key = binary.AppendUvarint(t.key, uint64(p))
	}
	t.scratches.New = func() any { return new(tokenScratch) }

	return t
}

func (t *tokenTest) scratch() *tokenScratch {
	s := t.scratches.Get().(*tokenScratch)
	if t.auto != nil && s.states == nil {
		s.states = newStates(t.auto)
	}

	return s
}

// anchorOn makes literal, lowercase letters and digits, the anchor of the
// test: ASCII ones in a text as it stands, any in a lowered one.
func (t *tokenTest) anchorOn(literal string) {
	switch {
	case literal == "":
	case t.lower:
		t.anchor = Substring(literal)
	default:
		t.anchor = Substring(literal).IgnoreCase()
	}
}

// passes reports whether token, one token of a text, passes the test.
func (t *tokenTest) passes(token []byte, s *tokenScratch) bool {
	switch {
	case t.glob != nil:
		return t.glob.match(token)
	case t.fuzzy != nil:
		return t.fuzzy.near(token, s)
	}
	if s.states != nil {
		if matched, decided := s.states.match(token); decided {
			return matched
		}
	}

	return t.re.Match(token)
}

// around reports whether the token of text that holds the anchor found at
// text[at:] passes, and where a search for the next token to test goes on.
func (t *tokenTest) around(text []byte, at int, s *tokenScratch) (bool, int) {
	end := at + len(t.anchor.needle)
	switch {
	case t.inside:
		return true, end
	case t.ending:
		return !tokenRuneAt(text, end), at + 1
	}
	to := tokenEnd(text, end)

	return t.passes(text[tokenStart(text, at):to], s), to
}

// any reports whether a token of text passes, reading every one.
func (t *tokenTest) any(text []byte, s *tokenScratch) bool {
	if passed, ascii := t.anyASCII(text, s); ascii {
		return passed
	}
	for i := tokenStartAfter(text, 0); i < len(text); {
		end := tokenEnd(text, i)
		if t.passes(text[i:end], s) {
			return true
		}
		i = tokenStartAfter(text, end)
	}

	return false
}

// anyASCII reports whether a token of text passes, and whether text is
// ASCII, which alone it answers for. It finds where the tokens start and
// end 64 bytes at a time, from one bit for each byte that tells whether it
// is a letter or a digit, and tests the tokens of a length that may pass.
func (t *tokenTest) anyASCII(text []byte, s *tokenScratch) (passed, ascii bool) {
	// start is where the token in progress starts, and inToken whether the
	// byte before the window is one of a token.
	start, inToken := 0, uint64(0)
	for i := 0; i < len(text); i += 64 {
		var alnum uint64
		for j := 0; j < 64 && i+j < len(text); j += 8 {
			var w uint64
			if rem := len(text) - i - j; rem >= 8 {
				w = binary.LittleEndian.Uint64(text[i+j:])
			} else {
				w = loadTail(text, rem)
			}
			if w&highBits != 0 {
				return false, false
			}
			folded := w | lowBits*0x20
			letter := ge(folded, 'a') &^ ge(folded, 'z'+1)
			// The zero bytes that pad a short tail are separators.
			bytes := (letter | ge(w, '0')&^ge(w, '9'+1)) >> 7
			alnum |= bytes * 0x0102040810204080 >> 56 << j
		}
		// A bit of edges marks a byte that starts a token, or the first one
		// after a token, in turn.
		for edges := alnum ^ (alnum<<1 | inToken); edges != 0; edges &= edges - 1 {
			at := i + bits.TrailingZeros64(edges)
			if inToken ^= 1; inToken != 0 {
				start = at

				continue
			}
			if n := at - start; n >= t.shortest && (t.longest == 0 || n <= t.longest) && t.passes(text[start:at], s) {
				return true, true
			}
		}
		inToken = alnum >> 63
	}
	if inToken != 0 {
		if n := len(text) - start; n >= t.shortest && (t.longest == 0 || n <= t.longest) {
			return t.passes(text[start:], s), true
		}
	}

	return false, true
}

// match reports whether a token of text passes the test.
func (t *tokenTest) match(text []byte) bool {
	if t.never {
		return false
	}
	if t.lower {
		// Lowering keeps token runes token runes, so the tokens of the
		// lowered text are those of the original, lowered.
		buf := lowered.Get().(*[]byte)
		defer lowered.Put(buf)
		*buf = appendLower((*buf)[:0], text)
		text = *buf
	}
	s := t.scratch()
	defer t.scratches.Put(s)
	if len(t.anchor.needle) == 0 {
		return t.any(text, s)
	}
	for at := 0; ; {
		if at = t.anchor.index(text, at); at < 0 {
			return false
		}
		passed, next := t.around(text, at, s)
		if passed {
			return true
		}
		at = next
	}
}

// appendMatches appends to dst, in ascending order, every i for which a
// token of the value data[offsets[i]:offsets[i+1]] passes the test. A test
// with an anchor searches the values for it as one run of bytes, where the
// text is not lowered.
func (t *tokenTest) appendMatches(dst, offsets []uint32, data []byte) []uint32 {
	n := len(offsets) - 1
	if n <= 0 || t.never {
		return dst
	}
	if t.lower {
		for i := 0; i < n; i++ {
			if t.match(data[offsets[i]:offsets[i+1]]) {
				dst = append(dst, uint32(i))
			}
		}

		return dst
	}
	s := t.scratch()
	defer t.scratches.Put(s)
	if len(t.anchor.needle) == 0 {
		for i := 0; i < n; i++ {
			if t.any(data[offsets[i]:offsets[i+1]], s) {
				dst = append(dst, uint32(i))
			}
		}

		return dst
	}
	data = data[:offsets[n]]
	for pos, entry := int(offsets[0]), 0; entry < n; {
		at := t.anchor.index(data, pos)
		if at < 0 {
			break
		}
		entry = advanceEntry(offsets, entry, n, at)
		lo, hi := int(offsets[entry]), int(offsets[entry+1])
		// An anchor that runs past the end of its value is not in it.
		if at+len(t.anchor.needle) > hi {
			pos = at + 1

			continue
		}
		passed, next := t.around(data[lo:hi], at-lo, s)
		if !passed {
			pos = lo + next

			continue
		}
		dst = append(dst, uint32(entry))
		pos = hi
		entry++
	}

	return dst
}

// longestRun returns the longest run of bytes of text, letters and digits,
// that holds none of breaks: the first of the longest.
func longestRun(text, breaks string) string {
	best := ""
	for from := 0; from <= len(text); {
		to := from
		for to < len(text) && strings.IndexByte(breaks, text[to]) < 0 {
			to++
		}
		if to-from > len(best) {
			best = text[from:to]
		}
		from = to + 1
	}

	return best
}

// tokenRunes reports whether every rune of text is a token rune.
func tokenRunes(text string) bool {
	for _, r := range text {
		if !tokenRune(r) {
			return false
		}
	}

	return true
}

// TokenRegexp matches the regular expression expr, in RE2 syntax, against
// each token of a text from the token's start to its end, in any letter
// case as RE2 folds it. A string that every match holds, when the
// expression has one, finds the tokens to test.
func TokenRegexp(expr string) (Pattern, error) {
	whole := "(?i)^(?:" + expr + ")$"
	re, err := regexp.Compile(whole)
	if err != nil {
		return Pattern{}, err
	}
	tree, err := syntax.Parse(whole, syntax.Perl)
	if err != nil {
		return Pattern{}, err
	}
	t := newTokenTest('r', expr)
	t.re, t.auto = re, newAutomaton(tree)
	switch needle, fold := requiredLiteral(tree); {
	case !tokenRunes(needle):
		// No token holds a separator.
		t.never = true
	case needle == "":
	case fold:
		// ASCII, found in either case.
		t.anchor = Substring(needle).IgnoreCase()
	default:
		// What the expression spells in one case only, as it is.
		t.anchor = Substring(needle)
	}
	if !t.never {
		t.reInfo = analyzeTokenRegexpInfo(tree)
		t.reMeta = analyzeTokenRegexp(tree)
	}
	t.initWordPattern()

	return Pattern{token: t}, nil
}
