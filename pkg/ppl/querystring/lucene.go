package querystring

import (
	"strconv"
	"strings"
	"unicode/utf8"
)

// ExistsField is the field name that asks whether the field its value
// names holds a value.
const ExistsField = "_exists_"

type kind uint8

const (
	kEOF kind = iota
	kAnd
	kOr
	kNot
	kPlus
	kMinus
	// kBareOp is a plus, a minus or an exclamation mark before white space,
	// which is the text of a term.
	kBareOp
	kLParen
	kRParen
	kColon
	kStar
	kCaret
	kNumber
	kQuoted
	kTerm
	kFuzzy
	kPrefix
	kWild
	kRegexp
	kRangeIn
	kRangeEx
	kRangeTo
	kRangeInEnd
	kRangeExEnd
	kRangeQuoted
	kRangeText
)

var kindNames = [...]string{
	kEOF: "the end of the query", kAnd: "AND", kOr: "OR", kNot: "NOT", kPlus: "+", kMinus: "-", kBareOp: "an operator",
	kLParen: "(", kRParen: ")", kColon: ":", kStar: "*", kCaret: "^", kNumber: "a number", kQuoted: "a phrase",
	kTerm: "a term", kFuzzy: "~", kPrefix: "a prefix", kWild: "a wildcard", kRegexp: "a regular expression",
	kRangeIn: "[", kRangeEx: "{", kRangeTo: "TO", kRangeInEnd: "]", kRangeExEnd: "}", kRangeQuoted: "a quoted bound",
	kRangeText: "a bound",
}

// token is a piece of a query: text is what the query spells it with.
type token struct {
	kind kind
	text string
	pos  int
}

func isSpace(r rune) bool {
	return r == ' ' || r == '\t' || r == '\n' || r == '\r' || r == '　'
}

// startsTerm reports whether r can start a term without a backslash.
func startsTerm(r rune) bool {
	return !isSpace(r) && !strings.ContainsRune(`+-!():^[]"{}~*?\/`, r)
}

// inTerm reports whether r can go on a term without a backslash.
func inTerm(r rune) bool { return startsTerm(r) || r == '-' || r == '+' }

// lex splits a query into tokens. After a caret it reads a number, and
// between the brackets of a range the bounds, as the classic parser does.
func lex(q string) ([]token, error) {
	var out []token
	const (
		inQuery = iota
		inBoost
		inBounds
	)
	state := inQuery
	for i := 0; i < len(q); {
		r, size := utf8.DecodeRuneInString(q[i:])
		if state != inBoost && isSpace(r) {
			i += size

			continue
		}
		at := i
		switch state {
		case inBoost:
			for i < len(q) && (q[i] >= '0' && q[i] <= '9' || q[i] == '.') {
				i++
			}
			if _, err := strconv.ParseFloat(q[at:i], 64); err != nil {
				return nil, errorf(at, "a boost needs a number after ^")
			}
			out = append(out, token{kNumber, q[at:i], at})
			state = inQuery

			continue
		case inBounds:
			switch {
			case r == ']' || r == '}':
				k := kRangeInEnd
				if r == '}' {
					k = kRangeExEnd
				}
				out = append(out, token{k, q[i : i+1], at})
				i++
				state = inQuery
			case r == '"':
				end := closingQuote(q, i+1)
				if end < 0 {
					return nil, errorf(at, "a quoted bound without its closing quote")
				}
				out = append(out, token{kRangeQuoted, q[at : end+1], at})
				i = end + 1
			default:
				for i < len(q) && !isSpace(rune(q[i])) && q[i] != ']' && q[i] != '}' {
					i++
				}
				k := kRangeText
				if q[at:i] == "TO" {
					k = kRangeTo
				}
				out = append(out, token{k, q[at:i], at})
			}

			continue
		}
		switch r {
		case '(', ')', ':':
			out = append(out, token{map[rune]kind{'(': kLParen, ')': kRParen, ':': kColon}[r], q[i : i+1], at})
			i++
		case '^':
			out = append(out, token{kCaret, "^", at})
			i++
			state = inBoost
		case '[', '{':
			k := kRangeIn
			if r == '{' {
				k = kRangeEx
			}
			out = append(out, token{k, q[i : i+1], at})
			i++
			state = inBounds
		case '"':
			end := closingQuote(q, i+1)
			if end < 0 {
				return nil, errorf(at, "a phrase without its closing quote")
			}
			out = append(out, token{kQuoted, q[at : end+1], at})
			i = end + 1
		case '/':
			// The expression runs to the last slash that it can: past the
			// slashes after a backslash, up to the first one without.
			end := -1
			for e := i + 1; e < len(q); e++ {
				if q[e] == '/' {
					if end = e; q[e-1] != '\\' {
						break
					}
				}
			}
			if end < 0 {
				return nil, errorf(at, "a regular expression without its closing slash; escape a slash that is text as \\/")
			}
			out = append(out, token{kRegexp, q[at : end+1], at})
			i = end + 1
		case '~':
			i++
			for i < len(q) {
				c, n := utf8.DecodeRuneInString(q[i:])
				if !inTerm(c) {
					break
				}
				i += n
			}
			out = append(out, token{kFuzzy, q[at:i], at})
		case '+', '-', '!':
			k := map[rune]kind{'+': kPlus, '-': kMinus, '!': kNot}[r]
			i++
			if next, _ := utf8.DecodeRuneInString(q[i:]); i < len(q) && isSpace(next) {
				k = kBareOp
			}
			out = append(out, token{k, q[at:i], at})
		case ']', '}':
			return nil, errorf(at, "%c outside a range", r)
		default:
			end, wildcards, trailing, err := word(q, i)
			if err != nil {
				return nil, err
			}
			text := q[i:end]
			k := kTerm
			switch {
			case wildcards == 0:
				switch text {
				case "AND", "&&":
					k = kAnd
				case "OR", "||":
					k = kOr
				case "NOT":
					k = kNot
				}
			case text == "*":
				k = kStar
			case wildcards == 1 && trailing:
				k = kPrefix
			default:
				k = kWild
			}
			out = append(out, token{k, text, at})
			i = end
		}
	}
	switch state {
	case inBoost:
		return nil, errorf(len(q), "a boost needs a number after ^")
	case inBounds:
		return nil, errorf(len(q), "a range without its closing bracket")
	}

	return append(out, token{kEOF, "", len(q)}), nil
}

// closingQuote returns where the quote that closes a text starting at
// q[from] stands, or -1.
func closingQuote(q string, from int) int {
	for i := from; i < len(q); i++ {
		switch q[i] {
		case '\\':
			i++
		case '"':
			return i
		}
	}

	return -1
}

// word returns where the term or wildcard pattern that starts at q[from]
// ends, how many wildcards it holds, and whether it ends in a star after
// other characters.
func word(q string, from int) (end, wildcards int, trailing bool, err error) {
	i := from
	for i < len(q) {
		r, size := utf8.DecodeRuneInString(q[i:])
		star := false
		switch {
		case r == '\\':
			if i+size >= len(q) {
				return 0, 0, false, errorf(i, "a backslash at the end of the query")
			}
			_, escaped := utf8.DecodeRuneInString(q[i+size:])
			size += escaped
		case r == '*' || r == '?':
			wildcards++
			star = r == '*' && i > from
		case i == from && !startsTerm(r), i > from && !inTerm(r):
			return i, wildcards, trailing, nil
		}
		trailing = star
		i += size
	}

	return i, wildcards, trailing, nil
}

// unescape returns text without the backslashes that make its characters
// plain ones; \uXXXX is the character of that code.
func unescape(text string) string {
	if !strings.Contains(text, `\`) {
		return text
	}
	var b strings.Builder
	for i := 0; i < len(text); i++ {
		if text[i] != '\\' || i+1 == len(text) {
			b.WriteByte(text[i])

			continue
		}
		i++
		if text[i] == 'u' && i+4 < len(text) {
			if code, err := strconv.ParseUint(text[i+1:i+5], 16, 16); err == nil {
				b.WriteRune(rune(code))
				i += 4

				continue
			}
		}
		b.WriteByte(text[i])
	}

	return b.String()
}

// pattern returns the wildcard pattern of a term, and whether the term
// escapes a star or a question mark, which then stands for itself.
func pattern(text string) (string, bool) {
	literal := false
	for i := 0; i+1 < len(text); i++ {
		if text[i] == '\\' {
			i++
			literal = literal || text[i] == '*' || text[i] == '?'
		}
	}

	return unescape(text), literal
}

// Parse parses a query in the syntax of query_string. With and set, clauses
// that no operator joins are required, as with a default operator of AND.
// It returns nil for a query without text.
func Parse(query string, and bool) (Node, error) {
	n, _, err := ParseWithBoosts(query, and)
	return n, err
}

// ParseWithBoosts also returns the multipliers attached to clauses and
// subqueries with ^. The map is nil for queries without explicit boosts.
func ParseWithBoosts(query string, and bool) (Node, map[Node]float64, error) {
	if strings.TrimSpace(query) == "" {
		return nil, nil, nil
	}
	tokens, err := lex(query)
	if err != nil {
		return nil, nil, err
	}
	p := &parser{tokens: tokens, and: and}
	n, err := p.query("")
	if err != nil {
		return nil, nil, err
	}
	if t := p.peek(0); t.kind != kEOF {
		return nil, nil, errorf(t.pos, "unexpected %s", kindNames[t.kind])
	}

	return n, p.boosts, nil
}

type parser struct {
	tokens     []token
	at         int
	and        bool
	depth      int
	multiplier float64
	boosts     map[Node]float64
}

// maxDepth bounds the parentheses inside one another.
const maxDepth = 64

func (p *parser) peek(n int) token {
	if p.at+n >= len(p.tokens) {
		return p.tokens[len(p.tokens)-1]
	}

	return p.tokens[p.at+n]
}

func (p *parser) next() token {
	t := p.peek(0)
	if p.at < len(p.tokens)-1 {
		p.at++
	}

	return t
}

func (p *parser) accept(k kind) bool {
	if p.peek(0).kind != k {
		return false
	}
	p.next()

	return true
}

// What stands between two clauses, and before one.
const (
	joinNone = iota
	joinAnd
	joinOr
)

const (
	modNone = iota
	modRequired
	modProhibited
)

// add appends a clause the way the classic parser places it: an AND before
// it makes the clause before required and an OR, under a default of AND,
// optional, unless that clause is prohibited.
func (p *parser) add(clauses []Clause, join, mod int, n Node) []Clause {
	if last := len(clauses) - 1; last >= 0 && clauses[last].Occur != MustNot {
		switch {
		case join == joinAnd:
			clauses[last].Occur = Must
		case join == joinOr && p.and:
			clauses[last].Occur = Should
		}
	}
	occur := Should
	switch {
	case mod == modProhibited:
		occur = MustNot
	case p.and:
		// A plus after an OR does not make its clause required.
		if join != joinOr {
			occur = Must
		}
	case mod == modRequired || join == joinAnd:
		occur = Must
	}

	return append(clauses, Clause{Occur: occur, Node: n})
}

// runAhead reports whether the next tokens are terms with white space
// alone between them, which are analysed as one text: two terms, and after
// them nothing that binds the second one to itself.
func (p *parser) runAhead() bool {
	return p.peek(0).kind == kTerm && p.peek(1).kind == kTerm && p.endsRun(p.peek(2).kind)
}

func (p *parser) endsRun(k kind) bool {
	switch k {
	case kColon, kStar, kFuzzy, kCaret, kAnd, kOr:
		return false
	}

	return true
}

// run reads the terms of a run into one text.
func (p *parser) run(field string) Node {
	terms := []string{unescape(p.next().text), unescape(p.next().text)}
	for p.peek(0).kind == kTerm && p.endsRun(p.peek(1).kind) {
		terms = append(terms, unescape(p.next().text))
	}

	return &Text{Field: field, Terms: terms, Run: true}
}

// query reads clauses up to a closing parenthesis or the end.
func (p *parser) query(field string) (Node, error) {
	var clauses []Clause
	// alone is the first clause when nothing modifies it, which a query of
	// that one clause is.
	var alone Node
	for first := true; ; first = false {
		if p.runAhead() {
			occur := Should
			if p.and {
				occur = Must
			}
			clauses = append(clauses, Clause{Occur: occur, Node: p.run(field)})

			continue
		}
		join, mod := joinNone, modNone
		if !first {
			switch p.peek(0).kind {
			case kEOF, kRParen:
				if len(clauses) == 1 && alone != nil {
					return alone, nil
				}

				return &Bool{Clauses: clauses}, nil
			case kAnd:
				p.next()
				join = joinAnd
			case kOr:
				p.next()
				join = joinOr
			}
		}
		switch p.peek(0).kind {
		case kPlus:
			p.next()
			mod = modRequired
		case kMinus, kNot:
			p.next()
			mod = modProhibited
		}
		n, err := p.clause(field)
		if err != nil {
			return nil, err
		}
		if p.multiplier != 0 {
			if p.boosts == nil {
				p.boosts = make(map[Node]float64)
			}
			if prior, ok := p.boosts[n]; ok {
				p.multiplier *= prior
			}
			p.boosts[n] = p.multiplier
			p.multiplier = 0
		}
		clauses = p.add(clauses, join, mod, n)
		if first && mod == modNone {
			alone = n
		}
	}
}

// clause reads a term or a query in parentheses, with the field before it
// when it names one.
func (p *parser) clause(field string) (Node, error) {
	switch {
	case p.peek(0).kind == kTerm && p.peek(1).kind == kColon:
		field = unescape(p.next().text)
		p.next()
	case p.peek(0).kind == kStar && p.peek(1).kind == kColon:
		field = "*"
		p.next()
		p.next()
	}
	if open := p.peek(0); open.kind == kLParen {
		p.next()
		if p.depth++; p.depth > maxDepth {
			return nil, errorf(open.pos, "more than %d parentheses inside one another", maxDepth)
		}
		n, err := p.query(field)
		if err != nil {
			return nil, err
		}
		p.depth--
		if !p.accept(kRParen) {
			return nil, errorf(open.pos, "a parenthesis without its closing one")
		}
		if err := p.boost(); err != nil {
			return nil, err
		}

		return n, nil
	}

	return p.term(field)
}

// boost records a multiplier for the clause whose suffix is being parsed.
func (p *parser) boost() error {
	if !p.accept(kCaret) {
		return nil
	}
	t := p.next()
	if t.kind != kNumber {
		return errorf(t.pos, "a boost needs a number after ^")
	}
	v, err := strconv.ParseFloat(t.text, 64)
	if err != nil || v <= 0 {
		return errorf(t.pos, "a boost must be a positive number")
	}
	p.multiplier = v

	return nil
}

// suffix reads what may follow a term or a phrase, a boost and a tilde
// with what it holds in either order, and returns the tilde's token.
func (p *parser) suffix() (token, error) {
	var tilde token
	if p.peek(0).kind == kFuzzy {
		tilde = p.next()
	}
	if err := p.boost(); err != nil {
		return tilde, err
	}
	if tilde.kind == kEOF && p.peek(0).kind == kFuzzy {
		tilde = p.next()
	}

	return tilde, nil
}

func (p *parser) term(field string) (Node, error) {
	t := p.next()
	switch t.kind {
	case kRangeIn, kRangeEx:
		return p.bounds(field, t)
	case kQuoted:
		tilde, err := p.suffix()
		if err != nil {
			return nil, err
		}
		text := unescape(t.text[1 : len(t.text)-1])
		if field == ExistsField {
			return &Exists{Field: text}, nil
		}
		slop := -1
		if tilde.kind == kFuzzy {
			// A number that does not parse leaves the default, and one with
			// a fraction counts as its whole part.
			if f, err := strconv.ParseFloat(tilde.text[1:], 64); err == nil && f >= 0 {
				slop = int(min(f, 1<<30))
			}
		}

		return &Phrase{Field: field, Text: text, Slop: slop}, nil
	case kTerm, kBareOp, kStar, kPrefix, kWild, kRegexp:
	case kEOF:
		return nil, errorf(t.pos, "the query ends where a term should follow")
	default:
		return nil, errorf(t.pos, "unexpected %s", kindNames[t.kind])
	}
	tilde, err := p.suffix()
	if err != nil {
		return nil, err
	}
	switch t.kind {
	case kStar, kPrefix, kWild:
		w := &Wildcard{Field: field}
		w.Pattern, w.Literal = pattern(t.text)

		return w, nil
	case kRegexp:
		return &Regexp{Field: field, Expr: t.text[1 : len(t.text)-1]}, nil
	}
	text := unescape(t.text)
	switch {
	case t.kind == kBareOp:
		text = text[:1]
	case tilde.kind == kFuzzy:
		return &Fuzzy{Field: field, Term: text, Fuzziness: tilde.text[1:]}, nil
	case field == ExistsField:
		return &Exists{Field: text}, nil
	case field != "" && len(text) > 1 && (text[0] == '>' || text[0] == '<'):
		// A comparison after a field is a range open at one end.
		r := &Range{Field: field, LowOpen: text[0] == '<', HighOpen: text[0] == '>'}
		bound, inclusive := strings.CutPrefix(text[1:], "=")
		if bound == "" {
			break
		}
		if r.Low, r.IncLow = bound, inclusive; r.LowOpen {
			r.Low, r.IncLow, r.High, r.IncHigh = "", false, bound, inclusive
		}

		return r, nil
	}

	return &Text{Field: field, Terms: []string{text}}, nil
}

// bounds reads a range after its opening bracket.
func (p *parser) bounds(field string, open token) (Node, error) {
	r := &Range{Field: field, IncLow: open.kind == kRangeIn}
	bound := func() (string, bool, error) {
		switch t := p.next(); t.kind {
		case kRangeQuoted:
			return unescape(t.text[1 : len(t.text)-1]), false, nil
		case kRangeText, kRangeTo:
			return unescape(t.text), t.text == "*", nil
		default:
			return "", false, errorf(t.pos, "a range needs a bound, found %s", kindNames[t.kind])
		}
	}
	var err error
	if r.Low, r.LowOpen, err = bound(); err != nil {
		return nil, err
	}
	if t := p.next(); t.kind != kRangeTo {
		return nil, errorf(t.pos, "a range needs TO between its bounds")
	}
	if r.High, r.HighOpen, err = bound(); err != nil {
		return nil, err
	}
	switch t := p.next(); t.kind {
	case kRangeInEnd:
		r.IncHigh = true
	case kRangeExEnd:
	default:
		return nil, errorf(open.pos, "a range without its closing bracket")
	}

	return r, p.boost()
}
