// Package querystring parses the query languages of OpenSearch's
// query_string and simple_query_string functions into one tree of clauses.
//
// Parse reads the syntax of the Lucene classic query parser as OpenSearch
// extends it: terms, "phrases" with ~N, field:value, AND, OR, NOT, + and -,
// parentheses, * and ? wildcards, /regular expressions/, term~N, ranges in
// [a TO b] and {a TO b}, the one-sided ranges field:>=a, _exists_:field
// and ^boost. As that parser does, it gives the clauses of a query a place
// each, required, optional or prohibited, rather than a precedence: an
// operator changes the clause before it and the one after.
//
// ParseSimple reads the syntax of the Lucene simple query parser: +, |, -,
// "phrases", term*, term~N, "phrase"~N and parentheses. It has no syntax
// errors: what it cannot read as an operator is text.
//
// Neither splits text into tokens. A Text holds what the query said, and
// the caller analyses it for the fields it searches.
package querystring

import "fmt"

// Occur says how a clause of a Bool takes part in a match.
type Occur uint8

const (
	// Should is a clause that may match.
	Should Occur = iota
	// Must is a clause that has to match.
	Must
	// MustNot is a clause that has to not match.
	MustNot
)

// Node is one clause of a query: a *Bool, *Text, *Phrase, *Wildcard,
// *Regexp, *Fuzzy, *Range or *Exists.
type Node interface{ node() }

// Clause is a node of a Bool and its part in a match.
type Clause struct {
	Occur Occur
	Node  Node
}

// Bool matches when every Must clause does, no MustNot clause does and,
// where it has no Must clause, a Should clause does. A Bool of MustNot
// clauses alone matches what none of them matches.
type Bool struct {
	Clauses []Clause
}

// Text is the terms that stood one after another with nothing but white
// space between them, most often one. The caller splits each into tokens,
// which the default operator joins. With Run set there are two terms or
// more, and where they search one field their tokens take the place of the
// Text in its Bool.
type Text struct {
	// Field is the field the query names for the text, "" for none and "*"
	// for every field; the other nodes hold it too.
	Field string
	Terms []string
	Run   bool
}

// Phrase is a quoted text. Slop is the number after its tilde, and -1
// without one.
type Phrase struct {
	Field string
	Text  string
	Slop  int
}

// Wildcard is a term with a star or a question mark. Pattern holds them
// where they are wildcards; Literal is set when the term also escapes one,
// which no token matches. A star alone asks for a field that holds a
// value.
type Wildcard struct {
	Field   string
	Pattern string
	Literal bool
}

// Regexp is a term between slashes, in the syntax of Lucene's regular
// expressions.
type Regexp struct {
	Field string
	Expr  string
}

// Fuzzy is a term followed by a tilde. Fuzziness is what the query wrote
// after the tilde, and empty for a tilde alone.
type Fuzzy struct {
	Field     string
	Term      string
	Fuzziness string
}

// Range is the values from Low to High. A bound is open when the query
// gave a star or nothing for it, and takes part when it is inclusive.
type Range struct {
	Field             string
	Low, High         string
	LowOpen, HighOpen bool
	IncLow, IncHigh   bool
}

// Exists matches where a field holds a value.
type Exists struct {
	Field string
}

func (*Bool) node()     {}
func (*Text) node()     {}
func (*Phrase) node()   {}
func (*Wildcard) node() {}
func (*Regexp) node()   {}
func (*Fuzzy) node()    {}
func (*Range) node()    {}
func (*Exists) node()   {}

// Error is a query that does not follow the syntax, at a byte of it.
type Error struct {
	Pos int
	Msg string
}

func (e *Error) Error() string { return fmt.Sprintf("%s at character %d", e.Msg, e.Pos+1) }

func errorf(pos int, format string, args ...any) *Error {
	return &Error{Pos: pos, Msg: fmt.Sprintf(format, args...)}
}
