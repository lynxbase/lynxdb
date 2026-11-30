package querystring

import (
	"fmt"
	"strconv"
	"strings"
)

// Flags selects the operators that ParseSimple reads; the characters of an
// operator that is left out are text.
type Flags uint16

// The operators of the simple syntax, as OpenSearch names their flags.
const (
	// FlagAnd is the plus that requires the clauses on both its sides.
	FlagAnd Flags = 1 << iota
	// FlagNot is the minus that negates the clause after it.
	FlagNot
	// FlagOr is the bar between alternatives.
	FlagOr
	// FlagPrefix is the star that ends the start of a word.
	FlagPrefix
	// FlagPhrase is the quotes around a phrase.
	FlagPhrase
	// FlagPrecedence is the parentheses.
	FlagPrecedence
	// FlagEscape is the backslash before a character that is text.
	FlagEscape
	// FlagWhitespace is the white space between terms.
	FlagWhitespace
	// FlagFuzzy is the tilde and number after a word.
	FlagFuzzy
	// FlagNear is the tilde and number after a phrase.
	FlagNear

	// FlagAll is every operator.
	FlagAll Flags = 1<<iota - 1
)

var flagNames = map[string]Flags{
	"ALL": FlagAll, "NONE": 0, "AND": FlagAnd, "NOT": FlagNot, "OR": FlagOr, "PREFIX": FlagPrefix, "PHRASE": FlagPhrase,
	"PRECEDENCE": FlagPrecedence, "ESCAPE": FlagEscape, "WHITESPACE": FlagWhitespace, "FUZZY": FlagFuzzy,
	"NEAR": FlagNear, "SLOP": FlagNear,
}

// ParseFlags reads flags as the flags option of simple_query_string gives
// them: names joined by bars, such as "AND|OR|PREFIX".
func ParseFlags(text string) (Flags, error) {
	var f Flags
	for _, name := range strings.Split(text, "|") {
		v, ok := flagNames[strings.ToUpper(strings.TrimSpace(name))]
		if !ok {
			return 0, fmt.Errorf("unknown flag %q", strings.TrimSpace(name))
		}
		f |= v
	}

	return f, nil
}

// MaxSimpleEdits is the most edits the tilde of a word asks for; a larger
// number counts as this many.
const MaxSimpleEdits = 2

// ParseSimple parses a query in the syntax of simple_query_string, reading
// the operators of flags. With and set, clauses that no operator joins are
// required. It returns nil for a query without text, and a star alone
// matches everything.
func ParseSimple(query string, flags Flags, and bool) Node {
	if strings.TrimSpace(query) == "*" {
		// A star alone is every event.
		return &Wildcard{Field: "*", Pattern: "*"}
	}
	s := &simple{q: query, flags: flags, joined: Should}
	if and {
		s.joined = Must
	}

	return s.parse(0, len(query), 0)
}

// simple reads a query the way Lucene's simple query parser does: a
// character at a time, with every operator a single character that is
// ignored where it has nothing to apply to.
type simple struct {
	q      string
	flags  Flags
	joined Occur
}

// level is the query read so far between two parentheses: top is its
// tree, pending the operator met since the last clause and last the one
// that joined the clauses of top.
type level struct {
	top               Node
	pending, last     Occur
	isPending, isLast bool
	not               int
}

func (s *simple) has(f Flags) bool { return s.flags&f != 0 }

func (s *simple) parse(from, to, depth int) Node {
	var l level
	for i := from; i < to; {
		c := s.q[i]
		switch {
		case c == '(' && s.has(FlagPrecedence):
			i = s.group(&l, i, to, depth)
		case c == ')' && s.has(FlagPrecedence):
			// A parenthesis that closes nothing.
			i++
		case c == '"' && s.has(FlagPhrase):
			i = s.phrase(&l, i, to)
		case c == '+' && s.has(FlagAnd):
			if !l.isPending && l.top != nil {
				l.pending, l.isPending = Must, true
			}
			i++
		case c == '|' && s.has(FlagOr):
			if !l.isPending && l.top != nil {
				l.pending, l.isPending = Should, true
			}
			i++
		case c == '-' && s.has(FlagNot):
			// Two of them undo each other, and one counts for the clause
			// right after it alone.
			l.not++
			i++

			continue
		case s.space(c):
			i++
		default:
			i = s.token(&l, i, to)
		}
		l.not = 0
	}

	return l.top
}

func (s *simple) space(c byte) bool {
	return (c == ' ' || c == '\t' || c == '\n' || c == '\r') && s.has(FlagWhitespace)
}

// ends reports whether the character at i ends a term.
func (s *simple) ends(i int) bool {
	c := s.q[i]

	return c == '"' && s.has(FlagPhrase) || c == '|' && s.has(FlagOr) || c == '+' && s.has(FlagAnd) ||
		(c == '(' || c == ')') && s.has(FlagPrecedence) || s.space(c)
}

// add puts a clause in the tree of l. Clauses joined by one operator are
// the clauses of one Bool, and another operator makes that Bool the first
// clause of a new one.
func (l *level) add(n Node, joined Occur) {
	if n == nil {
		return
	}
	if l.not%2 == 1 {
		n = &Bool{Clauses: []Clause{{Occur: MustNot, Node: n}}}
	}
	if l.top == nil {
		l.top = n
	} else {
		if !l.isPending {
			l.pending = joined
		}
		b, ok := l.top.(*Bool)
		if !l.isLast || l.last != l.pending || !ok {
			b = &Bool{Clauses: []Clause{{Occur: l.pending, Node: l.top}}}
		}
		b.Clauses = append(b.Clauses, Clause{Occur: l.pending, Node: n})
		l.top, l.last, l.isLast = b, l.pending, true
	}
	l.isPending = false
}

// maxSimpleDepth bounds the parentheses inside one another; deeper ones
// are text.
const maxSimpleDepth = 64

// group reads a query in parentheses that open at i, and returns where the
// reading goes on.
func (s *simple) group(l *level, i, to, depth int) int {
	start := i + 1
	open, escaped := 1, false
	end := start
	for ; end < to; end++ {
		if !escaped {
			switch c := s.q[end]; {
			case c == '\\' && s.has(FlagEscape):
				escaped = true

				continue
			case c == '(':
				open++
			case c == ')':
				open--
			}
			if open == 0 {
				break
			}
		}
		escaped = false
	}
	switch {
	case end == to || depth >= maxSimpleDepth:
		// A parenthesis that nothing closes is left out.
		return start
	case end == start:
		l.isPending = false

		return end + 1
	}
	l.add(s.parse(start, end, depth+1), s.joined)

	return end + 1
}

// phrase reads a phrase whose quote opens at i.
func (s *simple) phrase(l *level, i, to int) int {
	start := i + 1
	var text strings.Builder
	escaped, near := false, false
	end := start
	for ; end < to; end++ {
		if !escaped {
			c := s.q[end]
			if c == '\\' && s.has(FlagEscape) {
				escaped = true

				continue
			}
			if c == '"' {
				// A tilde after the quote and something after the tilde
				// give the phrase a slop.
				if end+1 < to && s.q[end+1] == '~' && s.has(FlagNear) {
					end++
					near = end+1 < to
				}

				break
			}
		}
		escaped = false
		text.WriteByte(s.q[end])
	}
	switch {
	case end == to:
		// A quote that nothing closes is left out.
		return start
	case end == start:
		l.isPending = false

		return end + 1
	}
	slop := 0
	if near {
		// The character that ends the number goes with it, whatever it is.
		slop, end = s.number(end, to)
	}
	l.add(&Phrase{Text: text.String(), Slop: slop}, s.joined)

	return end + 1
}

// number reads the number after the tilde at i, up to the end of the term,
// and returns it with where the reading goes on. A tilde without a number
// stands for 2, and what is no number for 0.
func (s *simple) number(i, to int) (int, int) {
	end := i + 1
	for end < to && !s.ends(end) {
		end++
	}
	text := s.q[i+1 : end]
	if text == "" {
		return 2, end
	}
	n, err := strconv.Atoi(text)
	if err != nil || n < 0 {
		n = 0
	}

	return n, end
}

// token reads a term that starts at i: a word, the start of words when it
// ends in a star, or a word to be near when a tilde follows it.
func (s *simple) token(l *level, i, to int) int {
	var text strings.Builder
	escaped, prefix, fuzzy := false, false, false
	end := i
	for ; end < to; end++ {
		if !escaped {
			c := s.q[end]
			if c == '\\' && s.has(FlagEscape) {
				escaped, prefix = true, false

				continue
			}
			if s.ends(end) {
				break
			}
			if text.Len() > 0 && c == '~' && s.has(FlagFuzzy) {
				fuzzy = true

				break
			}
			prefix = text.Len() > 0 && c == '*' && s.has(FlagPrefix)
		}
		escaped = false
		text.WriteByte(s.q[end])
	}
	if text.Len() == 0 {
		return max(end, i+1)
	}
	word := text.String()
	switch {
	case fuzzy:
		var edits int
		edits, end = s.number(end, to)
		if edits = min(edits, MaxSimpleEdits); edits == 0 {
			l.add(&Text{Terms: []string{word}}, s.joined)
		} else {
			l.add(&Fuzzy{Term: word, Fuzziness: strconv.Itoa(edits)}, s.joined)
		}
	case prefix:
		l.add(&Wildcard{Pattern: word, Literal: strings.ContainsAny(word[:len(word)-1], "*?")}, s.joined)
	default:
		l.add(&Text{Terms: []string{word}}, s.joined)
	}

	return end
}
