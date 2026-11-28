package wordexp

import (
	"strings"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// Op is the kind of a query node.
type Op uint8

const (
	// OpTerm matches a whole token, SEARCH_WORD.
	OpTerm Op = iota
	// OpPrefix matches a token that starts with Word, SEARCH_PREFIX.
	OpPrefix
	// OpSubstr matches Word anywhere, like '%Word%'.
	OpSubstr
	// OpRegex matches the regular expression Word.
	OpRegex
	// OpPhrase matches the tokens Words one after another.
	OpPhrase
	// OpFuzzy matches a token within edit distance K of Word.
	OpFuzzy
	OpAnd
	OpOr
	OpNot
	// OpAtLeast matches when K of Args do.
	OpAtLeast
)

// Q is a filter over Body.
type Q struct {
	Op   Op
	Word string
	// Core, for a regular expression, is letters that every token it
	// matches holds in a row.
	Core  string
	Words []string
	K     int
	Args  []*Q
}

func Term(w string) *Q         { return &Q{Op: OpTerm, Word: w} }
func Prefix(w string) *Q       { return &Q{Op: OpPrefix, Word: w} }
func Substr(w string) *Q       { return &Q{Op: OpSubstr, Word: w} }
func Regex(re string) *Q       { return &Q{Op: OpRegex, Word: re} }
func Fuzzy(w string, k int) *Q { return &Q{Op: OpFuzzy, Word: w, K: k} }
func And(a ...*Q) *Q           { return &Q{Op: OpAnd, Args: a} }
func Or(a ...*Q) *Q            { return &Q{Op: OpOr, Args: a} }
func Not(a *Q) *Q              { return &Q{Op: OpNot, Args: []*Q{a}} }
func AtLeast(k int, a ...*Q) *Q {
	return &Q{Op: OpAtLeast, K: k, Args: a}
}

// Phrase is the phrase node of the words of s.
func Phrase(s string) *Q { return &Q{Op: OpPhrase, Words: strings.Fields(s)} }

func terms(s string) []*Q {
	var out []*Q
	for _, w := range strings.Fields(s) {
		out = append(out, Term(w))
	}

	return out
}

// AllOf is match(Body, s, operator='AND').
func AllOf(s string) *Q { return And(terms(s)...) }

// AnyOf is match(Body, s).
func AnyOf(s string) *Q { return Or(terms(s)...) }

const (
	rxStart = "(?:^|[^a-z0-9])"
	rxEnd   = "(?:[^a-z0-9]|$)"
)

// PhraseAsToday is the phrase as the SearchBench adapter writes it today: a
// match of every word and a regular expression for their order.
func PhraseAsToday(s string) *Q {
	ws := strings.Fields(s)

	return And(append(terms(s), Regex("(?i)"+rxStart+strings.Join(ws, "[^a-z0-9]+")+rxEnd))...)
}

// Query is one query of the workload: Today is the filter LynxDB runs,
// Native the same filter in the nodes a word index answers directly, and
// Ref the count of the DuckDB reference over the 10M slice.
type Query struct {
	ID     string
	Class  string
	Today  *Q
	Native *Q
	Ref    int
}

var or8 = "payment exception refused send confirmation email expected deadline"

func pairs(ws ...string) *Q {
	var out []*Q
	for i, a := range ws {
		for _, b := range ws[i+1:] {
			out = append(out, And(Term(a), Term(b)))
		}
	}

	return Or(out...)
}

// Workload is the count queries of SearchBench over Body. Q22 has no
// LynxDB form and runs only where a variant resolves fuzzy terms.
var Workload = []Query{
	{ID: "Q01", Class: "term hi", Today: Term("error"), Ref: 1050294},
	{ID: "Q02", Class: "term lo", Today: Term("payment"), Ref: 17504},
	{ID: "Q03", Class: "and 2", Today: AllOf("failed order"), Ref: 826852},
	{ID: "Q04", Class: "and 4", Today: AllOf("failed charge card cache"), Ref: 480411},
	{ID: "Q05", Class: "and 8", Today: AllOf("failed send order confirmation email service expected post"), Ref: 10890},
	{ID: "Q06", Class: "or 2", Today: AnyOf("error failed"), Ref: 1541429},
	{ID: "Q07", Class: "or 4", Today: AnyOf("connection request conversion post"), Ref: 743956},
	{ID: "Q08", Class: "or 8", Today: AnyOf(or8), Ref: 126337},
	{ID: "Q09", Class: "min 2 of 4", Today: pairs("error", "failed", "charge", "cache"),
		Native: AtLeast(2, terms("error failed charge cache")...), Ref: 979117},
	{ID: "Q10", Class: "phrase 2", Today: PhraseAsToday("place order"), Native: Phrase("place order"), Ref: 359777},
	{ID: "Q11", Class: "phrase 4", Today: PhraseAsToday("failed to place order"), Native: Phrase("failed to place order"), Ref: 359777},
	{ID: "Q12", Class: "phrase 8", Today: PhraseAsToday("post to email service expected 200 got 500"),
		Native: Phrase("post to email service expected 200 got 500"), Ref: 10890},
	{ID: "Q14", Class: "phrase or term", Today: Or(PhraseAsToday("failed to place order"), Term("charge")),
		Native: Or(Phrase("failed to place order"), Term("charge")), Ref: 930421},
	{ID: "Q15", Class: "phrase and term", Today: And(append(PhraseAsToday("failed to place order").Args, Term("charge"))...),
		Native: And(Phrase("failed to place order"), Term("charge")), Ref: 68630},
	{ID: "Q16", Class: "prefix hi", Today: Prefix("charg"), Ref: 639274},
	{ID: "Q17", Class: "prefix hi", Today: Prefix("ord"), Ref: 894577},
	{ID: "Q18", Class: "prefix mid", Today: Prefix("conn"), Ref: 276881},
	{ID: "Q19", Class: "wildcard c.che", Today: &Q{Op: OpRegex, Word: "(?i)" + rxStart + "c[a-z0-9]che" + rxEnd, Core: "che"}, Ref: 539170},
	{ID: "Q22", Class: "fuzzy 1", Native: Fuzzy("connection", 1), Ref: 276256},
	{ID: "Q26", Class: "suffix %tion", Today: &Q{Op: OpRegex, Word: "(?i)tion" + rxEnd, Core: "tion"}, Ref: 1181664},
	{ID: "Q27", Class: "infix %nnec%", Today: Substr("nnec"), Ref: 276532},
	{ID: "Q28", Class: "and not", Today: And(Term("error"), Not(Term("cache"))), Ref: 569883},
	{ID: "Q29", Class: "or and not", Today: And(AnyOf("error failed"), Not(Term("charge"))), Ref: 1061011},
}

// Pattern returns the LynxDB pattern of a leaf, as irplan builds it.
func (q *Q) Pattern() tokenfilter.Pattern {
	switch q.Op {
	case OpTerm:
		return tokenfilter.Word(q.Word).IgnoreCase()
	case OpPrefix:
		return tokenfilter.Prefix(q.Word).IgnoreCase()
	case OpSubstr:
		return tokenfilter.Substring(q.Word).IgnoreCase()
	case OpRegex:
		p, err := tokenfilter.Regexp(q.Word)
		if err != nil {
			panic(err)
		}

		return p
	}
	panic("no pattern")
}

var opNames = [...]string{"term", "prefix", "substr", "regex", "phrase", "fuzzy", "and", "or", "not", "atleast"}

func (o Op) String() string { return opNames[o] }

// String writes the node in a compact form.
func (q *Q) String() string {
	switch q.Op {
	case OpTerm:
		return q.Word
	case OpPrefix:
		return q.Word + "*"
	case OpSubstr:
		return "%" + q.Word + "%"
	case OpRegex:
		return "/" + q.Word + "/"
	case OpPhrase:
		return `"` + strings.Join(q.Words, " ") + `"`
	case OpFuzzy:
		return q.Word + "~"
	}
	var parts []string
	for _, a := range q.Args {
		parts = append(parts, a.String())
	}
	switch q.Op {
	case OpAnd:
		return "(" + strings.Join(parts, " AND ") + ")"
	case OpOr:
		return "(" + strings.Join(parts, " OR ") + ")"
	case OpNot:
		return "NOT " + parts[0]
	}

	return "atleast(" + strings.Join(parts, ",") + ")"
}
