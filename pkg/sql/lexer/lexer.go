// Package lexer implements a zero-copy, zero-dependency SQL tokenizer.
//
// Token text and unescaped values without escape sequences slice directly into
// the input string. Keywords are emitted as unquoted Ident tokens so
// non-reserved keywords remain valid unquoted column and table names wherever
// the grammar permits.
package lexer

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Kind identifies the lexical class of a Token.
type Kind uint8

const (
	EOF Kind = iota
	Illegal
	Ident        // unquoted identifier/keyword, or quoted "..." / `...` with Quoted=true
	String       // '...' or E'...' string literal
	Int          // integer or hex literal (0x...)
	Float        // decimal or scientific notation literal
	Param        // $1 or $name parameter
	LParen       // (
	RParen       // )
	LBracket     // [
	RBracket     // ]
	Comma        // ,
	Dot          // .
	Semicolon    // ;
	Colon        // :
	DoubleColon  // ::
	Question     // ?
	Plus         // +
	Minus        // -
	Star         // *
	Slash        // /
	Percent      // %
	Eq           // =
	NotEq        // != or <>
	Lt           // <
	Le           // <=
	Gt           // >
	Ge           // >=
	NullSafeEq   // <=>
	Concat       // ||
	Arrow        // ->
	ArrowText    // ->>
	FatArrow     // =>
	MatchOp      // @@@
	AtAt         // @@
	HashHash     // ##
	Tilde        // ~
	TildeStar    // ~*
	NotTilde     // !~
	NotTildeStar // !~*
)

var kindNames = [...]string{
	EOF:          "end of query",
	Illegal:      "illegal token",
	Ident:        "identifier",
	String:       "string",
	Int:          "integer",
	Float:        "number",
	Param:        "parameter",
	LParen:       "'('",
	RParen:       "')'",
	LBracket:     "'['",
	RBracket:     "']'",
	Comma:        "','",
	Dot:          "'.'",
	Semicolon:    "';'",
	Colon:        "':'",
	DoubleColon:  "'::'",
	Question:     "'?'",
	Plus:         "'+'",
	Minus:        "'-'",
	Star:         "'*'",
	Slash:        "'/'",
	Percent:      "'%'",
	Eq:           "'='",
	NotEq:        "'!='",
	Lt:           "'<'",
	Le:           "'<='",
	Gt:           "'>'",
	Ge:           "'>='",
	NullSafeEq:   "'<=>'",
	Concat:       "'||'",
	Arrow:        "'->'",
	ArrowText:    "'->>'",
	FatArrow:     "'=>'",
	MatchOp:      "'@@@'",
	AtAt:         "'@@'",
	HashHash:     "'##'",
	Tilde:        "'~'",
	TildeStar:    "'~*'",
	NotTilde:     "'!~'",
	NotTildeStar: "'!~*'",
}

// String returns a human-readable description of k.
func (k Kind) String() string {
	if int(k) < len(kindNames) {
		return kindNames[k]
	}
	return "token"
}

// Keyword identifies a recognized SQL keyword on an unquoted Ident token.
// Keywords remain Kind==Ident so non-reserved keywords stay valid identifiers.
type Keyword uint8

const (
	KWNone Keyword = iota
	KWAll
	KWAnalyze
	KWAnd
	KWAnti
	KWArray
	KWAs
	KWAsc
	KWBetween
	KWBM25
	KWBy
	KWCase
	KWCast
	KWCharacter
	KWCross
	KWCurrent
	KWDate
	KWDesc
	KWDescribe
	KWDistinct
	KWDouble
	KWElse
	KWEnd
	KWEscape
	KWExcept
	KWExclude
	KWExists
	KWExplain
	KWExtract
	KWFalse
	KWFetch
	KWFilter
	KWFirst
	KWFollowing
	KWFor
	KWFormat
	KWFrom
	KWFull
	KWGroup
	KWGroups
	KWHaving
	KWILike
	KWIn
	KWInner
	KWIntersect
	KWInterval
	KWInto
	KWIs
	KWJoin
	KWLast
	KWLeft
	KWLike
	KWLimit
	KWMatch
	KWMatchPhrase
	KWMaterialized
	KWNatural
	KWNot
	KWNull
	KWNulls
	KWOffset
	KWOn
	KWOr
	KWOrder
	KWOuter
	KWOver
	KWPartition
	KWPreceding
	KWPrecision
	KWQualify
	KWRange
	KWRecursive
	KWRegexp
	KWReplace
	KWRight
	KWRlike
	KWRow
	KWRows
	KWScore
	KWSelect
	KWSemi
	KWShow
	KWSymmetric
	KWTable
	KWTables
	KWThen
	KWTime
	KWTimestamp
	KWTimestamptz
	KWTrue
	KWTryCast
	KWUnbounded
	KWUnion
	KWUsing
	KWUUID
	KWVarying
	KWWhen
	KWWhere
	KWWindow
	KWWith
	KWWithin
	KWWithout
	KWZone
)

var keywordNames = [...]string{
	KWAll:          "ALL",
	KWAnalyze:      "ANALYZE",
	KWAnd:          "AND",
	KWAnti:         "ANTI",
	KWArray:        "ARRAY",
	KWAs:           "AS",
	KWAsc:          "ASC",
	KWBetween:      "BETWEEN",
	KWBM25:         "BM25",
	KWBy:           "BY",
	KWCase:         "CASE",
	KWCast:         "CAST",
	KWCharacter:    "CHARACTER",
	KWCross:        "CROSS",
	KWCurrent:      "CURRENT",
	KWDate:         "DATE",
	KWDesc:         "DESC",
	KWDescribe:     "DESCRIBE",
	KWDistinct:     "DISTINCT",
	KWDouble:       "DOUBLE",
	KWElse:         "ELSE",
	KWEnd:          "END",
	KWEscape:       "ESCAPE",
	KWExcept:       "EXCEPT",
	KWExclude:      "EXCLUDE",
	KWExists:       "EXISTS",
	KWExplain:      "EXPLAIN",
	KWExtract:      "EXTRACT",
	KWFalse:        "FALSE",
	KWFetch:        "FETCH",
	KWFilter:       "FILTER",
	KWFirst:        "FIRST",
	KWFollowing:    "FOLLOWING",
	KWFor:          "FOR",
	KWFormat:       "FORMAT",
	KWFrom:         "FROM",
	KWFull:         "FULL",
	KWGroup:        "GROUP",
	KWGroups:       "GROUPS",
	KWHaving:       "HAVING",
	KWILike:        "ILIKE",
	KWIn:           "IN",
	KWInner:        "INNER",
	KWIntersect:    "INTERSECT",
	KWInterval:     "INTERVAL",
	KWInto:         "INTO",
	KWIs:           "IS",
	KWJoin:         "JOIN",
	KWLast:         "LAST",
	KWLeft:         "LEFT",
	KWLike:         "LIKE",
	KWLimit:        "LIMIT",
	KWMatch:        "MATCH",
	KWMatchPhrase:  "MATCH_PHRASE",
	KWMaterialized: "MATERIALIZED",
	KWNatural:      "NATURAL",
	KWNot:          "NOT",
	KWNull:         "NULL",
	KWNulls:        "NULLS",
	KWOffset:       "OFFSET",
	KWOn:           "ON",
	KWOr:           "OR",
	KWOrder:        "ORDER",
	KWOuter:        "OUTER",
	KWOver:         "OVER",
	KWPartition:    "PARTITION",
	KWPreceding:    "PRECEDING",
	KWPrecision:    "PRECISION",
	KWQualify:      "QUALIFY",
	KWRange:        "RANGE",
	KWRecursive:    "RECURSIVE",
	KWRegexp:       "REGEXP",
	KWReplace:      "REPLACE",
	KWRight:        "RIGHT",
	KWRlike:        "RLIKE",
	KWRow:          "ROW",
	KWRows:         "ROWS",
	KWScore:        "SCORE",
	KWSelect:       "SELECT",
	KWSemi:         "SEMI",
	KWShow:         "SHOW",
	KWSymmetric:    "SYMMETRIC",
	KWTable:        "TABLE",
	KWTables:       "TABLES",
	KWThen:         "THEN",
	KWTime:         "TIME",
	KWTimestamp:    "TIMESTAMP",
	KWTimestamptz:  "TIMESTAMPTZ",
	KWTrue:         "TRUE",
	KWTryCast:      "TRY_CAST",
	KWUnbounded:    "UNBOUNDED",
	KWUnion:        "UNION",
	KWUsing:        "USING",
	KWUUID:         "UUID",
	KWVarying:      "VARYING",
	KWWhen:         "WHEN",
	KWWhere:        "WHERE",
	KWWindow:       "WINDOW",
	KWWith:         "WITH",
	KWWithin:       "WITHIN",
	KWWithout:      "WITHOUT",
	KWZone:         "ZONE",
}

// String returns the uppercase SQL keyword spelling of kw.
func (kw Keyword) String() string {
	if int(kw) < len(keywordNames) {
		return keywordNames[kw]
	}
	return ""
}

// eqUpper compares raw (known same length as upper) against ASCII uppercase
// upper without regard to case.
func eqUpper(raw, upper string) bool {
	for i := 0; i < len(upper); i++ {
		c := raw[i]
		k := upper[i]
		if c == k {
			continue
		}
		if c >= 'a' && c <= 'z' && c-('a'-'A') == k {
			continue
		}
		return false
	}
	return true
}

// lookupKeyword classifies an unquoted ASCII identifier into a Keyword in O(1)
// without allocation. Identifiers longer than 12 bytes or shorter than 2 bytes
// return KWNone immediately.
func lookupKeyword(s string) Keyword {
	switch len(s) {
	case 2:
		switch s[0] | 0x20 {
		case 'a':
			if s[1]|0x20 == 's' {
				return KWAs
			}
		case 'b':
			if s[1]|0x20 == 'y' {
				return KWBy
			}
		case 'i':
			switch s[1] | 0x20 {
			case 'n':
				return KWIn
			case 's':
				return KWIs
			}
		case 'o':
			switch s[1] | 0x20 {
			case 'n':
				return KWOn
			case 'r':
				return KWOr
			}
		}
	case 3:
		switch s[0] | 0x20 {
		case 'a':
			if eqUpper(s, "AND") {
				return KWAnd
			}
			if eqUpper(s, "ALL") {
				return KWAll
			}
			if eqUpper(s, "ASC") {
				return KWAsc
			}
		case 'e':
			if eqUpper(s, "END") {
				return KWEnd
			}
		case 'f':
			if eqUpper(s, "FOR") {
				return KWFor
			}
		case 'n':
			if eqUpper(s, "NOT") {
				return KWNot
			}
		case 'r':
			if eqUpper(s, "ROW") {
				return KWRow
			}
		}
	case 4:
		switch s[0] | 0x20 {
		case 'a':
			if eqUpper(s, "ANTI") {
				return KWAnti
			}
		case 'b':
			if eqUpper(s, "BM25") {
				return KWBM25
			}
		case 'c':
			if eqUpper(s, "CASE") {
				return KWCase
			}
			if eqUpper(s, "CAST") {
				return KWCast
			}
		case 'd':
			if eqUpper(s, "DESC") {
				return KWDesc
			}
			if eqUpper(s, "DATE") {
				return KWDate
			}
		case 'e':
			if eqUpper(s, "ELSE") {
				return KWElse
			}
		case 'f':
			if eqUpper(s, "FROM") {
				return KWFrom
			}
			if eqUpper(s, "FULL") {
				return KWFull
			}
		case 'i':
			if eqUpper(s, "INTO") {
				return KWInto
			}
		case 'j':
			if eqUpper(s, "JOIN") {
				return KWJoin
			}
		case 'l':
			if eqUpper(s, "LIKE") {
				return KWLike
			}
			if eqUpper(s, "LEFT") {
				return KWLeft
			}
			if eqUpper(s, "LAST") {
				return KWLast
			}
		case 'n':
			if eqUpper(s, "NULL") {
				return KWNull
			}
		case 'o':
			if eqUpper(s, "OVER") {
				return KWOver
			}
		case 'r':
			if eqUpper(s, "ROWS") {
				return KWRows
			}
		case 's':
			if eqUpper(s, "SEMI") {
				return KWSemi
			}
			if eqUpper(s, "SHOW") {
				return KWShow
			}
		case 't':
			if eqUpper(s, "TRUE") {
				return KWTrue
			}
			if eqUpper(s, "THEN") {
				return KWThen
			}
			if eqUpper(s, "TIME") {
				return KWTime
			}
		case 'u':
			if eqUpper(s, "UUID") {
				return KWUUID
			}
		case 'w':
			if eqUpper(s, "WHEN") {
				return KWWhen
			}
			if eqUpper(s, "WITH") {
				return KWWith
			}
		case 'z':
			if eqUpper(s, "ZONE") {
				return KWZone
			}
		}
	case 5:
		switch s[0] | 0x20 {
		case 'a':
			if eqUpper(s, "ARRAY") {
				return KWArray
			}
		case 'c':
			if eqUpper(s, "CROSS") {
				return KWCross
			}
		case 'f':
			if eqUpper(s, "FALSE") {
				return KWFalse
			}
			if eqUpper(s, "FIRST") {
				return KWFirst
			}
			if eqUpper(s, "FETCH") {
				return KWFetch
			}
		case 'g':
			if eqUpper(s, "GROUP") {
				return KWGroup
			}
		case 'i':
			if eqUpper(s, "ILIKE") {
				return KWILike
			}
			if eqUpper(s, "INNER") {
				return KWInner
			}
		case 'l':
			if eqUpper(s, "LIMIT") {
				return KWLimit
			}
		case 'm':
			if eqUpper(s, "MATCH") {
				return KWMatch
			}
		case 'n':
			if eqUpper(s, "NULLS") {
				return KWNulls
			}
		case 'o':
			if eqUpper(s, "ORDER") {
				return KWOrder
			}
			if eqUpper(s, "OUTER") {
				return KWOuter
			}
		case 'r':
			if eqUpper(s, "RIGHT") {
				return KWRight
			}
			if eqUpper(s, "RANGE") {
				return KWRange
			}
			if eqUpper(s, "RLIKE") {
				return KWRlike
			}
		case 's':
			if eqUpper(s, "SCORE") {
				return KWScore
			}
		case 't':
			if eqUpper(s, "TABLE") {
				return KWTable
			}
		case 'u':
			if eqUpper(s, "UNION") {
				return KWUnion
			}
			if eqUpper(s, "USING") {
				return KWUsing
			}
		case 'w':
			if eqUpper(s, "WHERE") {
				return KWWhere
			}
		}
	case 6:
		switch s[0] | 0x20 {
		case 'd':
			if eqUpper(s, "DOUBLE") {
				return KWDouble
			}
		case 'e':
			if eqUpper(s, "EXISTS") {
				return KWExists
			}
			if eqUpper(s, "EXCEPT") {
				return KWExcept
			}
			if eqUpper(s, "ESCAPE") {
				return KWEscape
			}
		case 'f':
			if eqUpper(s, "FILTER") {
				return KWFilter
			}
			if eqUpper(s, "FORMAT") {
				return KWFormat
			}
		case 'g':
			if eqUpper(s, "GROUPS") {
				return KWGroups
			}
		case 'h':
			if eqUpper(s, "HAVING") {
				return KWHaving
			}
		case 'o':
			if eqUpper(s, "OFFSET") {
				return KWOffset
			}
		case 'r':
			if eqUpper(s, "REGEXP") {
				return KWRegexp
			}
		case 's':
			if eqUpper(s, "SELECT") {
				return KWSelect
			}
		case 't':
			if eqUpper(s, "TABLES") {
				return KWTables
			}
		case 'w':
			if eqUpper(s, "WINDOW") {
				return KWWindow
			}
			if eqUpper(s, "WITHIN") {
				return KWWithin
			}
		}
	case 7:
		switch s[0] | 0x20 {
		case 'a':
			if eqUpper(s, "ANALYZE") {
				return KWAnalyze
			}
		case 'b':
			if eqUpper(s, "BETWEEN") {
				return KWBetween
			}
		case 'c':
			if eqUpper(s, "CURRENT") {
				return KWCurrent
			}
		case 'e':
			if eqUpper(s, "EXPLAIN") {
				return KWExplain
			}
			if eqUpper(s, "EXTRACT") {
				return KWExtract
			}
			if eqUpper(s, "EXCLUDE") {
				return KWExclude
			}
		case 'n':
			if eqUpper(s, "NATURAL") {
				return KWNatural
			}
		case 'q':
			if eqUpper(s, "QUALIFY") {
				return KWQualify
			}
		case 'r':
			if eqUpper(s, "REPLACE") {
				return KWReplace
			}
		case 'v':
			if eqUpper(s, "VARYING") {
				return KWVarying
			}
		case 'w':
			if eqUpper(s, "WITHOUT") {
				return KWWithout
			}
		}
	case 8:
		switch s[0] | 0x20 {
		case 'd':
			if eqUpper(s, "DISTINCT") {
				return KWDistinct
			}
			if eqUpper(s, "DESCRIBE") {
				return KWDescribe
			}
		case 'i':
			if eqUpper(s, "INTERVAL") {
				return KWInterval
			}
		case 't':
			if eqUpper(s, "TRY_CAST") {
				return KWTryCast
			}
		}
	case 9:
		switch s[0] | 0x20 {
		case 'c':
			if eqUpper(s, "CHARACTER") {
				return KWCharacter
			}
		case 'f':
			if eqUpper(s, "FOLLOWING") {
				return KWFollowing
			}
		case 'i':
			if eqUpper(s, "INTERSECT") {
				return KWIntersect
			}
		case 'p':
			if eqUpper(s, "PARTITION") {
				return KWPartition
			}
			if eqUpper(s, "PRECEDING") {
				return KWPreceding
			}
			if eqUpper(s, "PRECISION") {
				return KWPrecision
			}
		case 'r':
			if eqUpper(s, "RECURSIVE") {
				return KWRecursive
			}
		case 's':
			if eqUpper(s, "SYMMETRIC") {
				return KWSymmetric
			}
		case 't':
			if eqUpper(s, "TIMESTAMP") {
				return KWTimestamp
			}
		case 'u':
			if eqUpper(s, "UNBOUNDED") {
				return KWUnbounded
			}
		}
	case 11:
		if eqUpper(s, "TIMESTAMPTZ") {
			return KWTimestamptz
		}
	case 12:
		switch s[0] | 0x20 {
		case 'm':
			if eqUpper(s, "MATERIALIZED") {
				return KWMaterialized
			}
			if eqUpper(s, "MATCH_PHRASE") {
				return KWMatchPhrase
			}
		}
	}
	return KWNone
}

// Pos is a source position in the SQL input.
type Pos struct {
	Offset int // 0-based byte offset
	Line   int // 1-based line number
	Col    int // 1-based rune column
}

// String formats p as "line:col".
func (p Pos) String() string {
	return strconv.Itoa(p.Line) + ":" + strconv.Itoa(p.Col)
}

// Token is a single lexical token. Pointer-bearing fields are grouped first
// so the GC pointer bitmap covers only Raw and Value.
type Token struct {
	Raw    string // zero-copy slice of input
	Value  string // unescaped text for strings/quoted idents; aliases Raw when no escape exists
	Pos    Pos
	End    Pos
	Kind   Kind
	Quoted bool    // true for "..." and `...` identifiers
	KW     Keyword // pre-classified SQL keyword for unquoted Ident tokens
}

// Is reports whether t is an unquoted Ident matching ASCII uppercase kw.
func (t Token) Is(kw string) bool {
	if t.Kind != Ident || t.Quoted || len(t.Raw) != len(kw) {
		return false
	}
	return eqUpper(t.Raw, kw)
}

// Error is a lexical error with source span.
type Error struct {
	Pos Pos
	End Pos
	Msg string
}

func (e *Error) Error() string {
	return e.Pos.String() + ": " + e.Msg
}

// DefaultMaxTokens bounds the number of tokens emitted by Tokenize and
// AppendTokens when no custom limit is supplied.
const DefaultMaxTokens = 65536

// Tokenize splits src into tokens terminated by an EOF token.
func Tokenize(src string) ([]Token, []*Error) {
	return AppendTokens(nil, src)
}

// AppendTokens appends the tokens of src to dst, allowing callers to reuse
// token buffers across parses. It enforces DefaultMaxTokens.
func AppendTokens(dst []Token, src string) ([]Token, []*Error) {
	return AppendTokensLimit(dst, src, DefaultMaxTokens)
}

// AppendTokensLimit appends the tokens of src to dst, aborting with a lexical
// error if more than maxTokens non-EOF tokens are encountered.
func AppendTokensLimit(dst []Token, src string, maxTokens int) ([]Token, []*Error) {
	est := len(src)/3 + 16
	if maxTokens > 0 && est > maxTokens+1 {
		est = maxTokens + 1
	}
	if cap(dst)-len(dst) < est {
		grown := make([]Token, len(dst), len(dst)+est)
		copy(grown, dst)
		dst = grown
	}
	base := len(dst)
	toks := dst
	n := len(src)
	off := 0
	line := 1
	col := 1
	var errs []*Error

	for {
		// Fast ASCII whitespace skip: all SQL tokens start with bytes > ' '.
		for off < n {
			c := src[off]
			if c > ' ' {
				break
			}
			if c == ' ' || c == '\t' || c == '\r' || c == '\f' || c == '\v' {
				off++
				col++
				continue
			}
			if c == '\n' {
				off++
				line++
				col = 1
				continue
			}
			break
		}
		if off >= n {
			p := Pos{Offset: off, Line: line, Col: col}
			toks = append(toks, Token{Kind: EOF, Pos: p, End: p})
			return toks, errs
		}

		c := src[off]

		// Handle comments before reserving a token slot.
		if c == '-' && off+1 < n && src[off+1] == '-' {
			off += 2
			col += 2
			l := scanner{src: src, off: off, line: line, col: col, errs: errs}
			l.skipLineComment()
			off, line, col, errs = l.off, l.line, l.col, l.errs
			continue
		}
		if c == '/' && off+1 < n && src[off+1] == '*' {
			l := scanner{src: src, off: off, line: line, col: col, errs: errs}
			l.skipBlockComment()
			off, line, col, errs = l.off, l.line, l.col, l.errs
			continue
		}

		if maxTokens > 0 && len(toks)-base >= maxTokens {
			p := Pos{Offset: off, Line: line, Col: col}
			errs = append(errs, &Error{
				Pos: p,
				End: p,
				Msg: "query exceeds maximum token limit of " + strconv.Itoa(maxTokens),
			})
			toks = append(toks, Token{Kind: EOF, Pos: p, End: p})
			return toks, errs
		}

		// Reserve next slot without zero-copying an 88-byte Token{}.
		ti := len(toks)
		if ti == cap(toks) {
			grown := make([]Token, ti+1, ti*2+16)
			copy(grown, toks)
			toks = grown
		} else {
			toks = toks[:ti+1]
		}
		tok := &toks[ti]
		start := Pos{Offset: off, Line: line, Col: col}
		cls := charClass[c]

		if cls&clsIdentStart != 0 {
			if (c == 'E' || c == 'e') && off+1 < n && src[off+1] == '\'' {
				l := scanner{src: src, base: base, off: off, line: line, col: col, toks: toks, errs: errs}
				l.escapeString(tok, start)
				off, line, col, errs = l.off, l.line, l.col, l.errs
				continue
			}
			i := off + 1
			for i < n && charClass[src[i]]&clsIdentPart != 0 {
				i++
			}
			col += i - off
			off = i
			raw := src[start.Offset:i]
			tok.Kind = Ident
			tok.Raw = raw
			tok.Value = raw
			tok.Pos = start
			tok.End = Pos{Offset: i, Line: line, Col: col}
			tok.Quoted = false
			tok.KW = lookupKeyword(raw)
			continue
		}

		if cls&clsDigit != 0 {
			i := off + 1
			for i < n && charClass[src[i]]&clsDigit != 0 {
				i++
			}
			if i >= n || (src[i] != '.' && src[i] != 'e' && src[i] != 'E' &&
				(c != '0' || i != off+1 || (src[i] != 'x' && src[i] != 'X'))) {
				col += i - off
				off = i
				raw := src[start.Offset:i]
				tok.Kind = Int
				tok.Raw = raw
				tok.Value = raw
				tok.Pos = start
				tok.End = Pos{Offset: i, Line: line, Col: col}
				tok.Quoted = false
				tok.KW = KWNone
				continue
			}
			l := scanner{src: src, base: base, off: off, line: line, col: col, toks: toks, errs: errs}
			l.number(tok, start)
			off, line, col, errs = l.off, l.line, l.col, l.errs
			continue
		}

		// Fast path for single-character punctuation that never prefixes a
		// multi-character operator.
		if k := pureSinglePunct[c]; k != EOF {
			off++
			col++
			tok.Kind = k
			tok.Raw = src[start.Offset:off]
			tok.Value = ""
			tok.Pos = start
			tok.End = Pos{Offset: off, Line: line, Col: col}
			tok.Quoted = false
			tok.KW = KWNone
			continue
		}

		// Fast path for single-line ASCII SQL string literals without escapes.
		if c == '\'' {
			body := off + 1
			i := body
			fast := false
			for i < n {
				sc := src[i]
				if sc == '\'' {
					if i+1 < n && src[i+1] == '\'' {
						break
					}
					col += i + 1 - off
					off = i + 1
					tok.Kind = String
					tok.Raw = src[start.Offset:off]
					tok.Value = src[body:i]
					tok.Pos = start
					tok.End = Pos{Offset: off, Line: line, Col: col}
					tok.Quoted = false
					tok.KW = KWNone
					fast = true
					break
				}
				if sc == '\n' || sc >= utf8.RuneSelf {
					break
				}
				i++
			}
			if fast {
				continue
			}
			l := scanner{src: src, base: base, off: off, line: line, col: col, toks: toks, errs: errs}
			l.sqlStringSlow(tok, start)
			off, line, col, errs = l.off, l.line, l.col, l.errs
			continue
		}

		l := scanner{src: src, base: base, off: off, line: line, col: col, toks: toks, errs: errs}
		l.nextSlow(tok, start)
		off, line, col, errs = l.off, l.line, l.col, l.errs
	}
}

type scanner struct {
	src  string
	base int
	off  int
	line int
	col  int
	toks []Token
	errs []*Error
}

func (l *scanner) pos() Pos {
	return Pos{Offset: l.off, Line: l.line, Col: l.col}
}

func (l *scanner) peekByte(n int) byte {
	idx := l.off + n
	if idx < len(l.src) {
		return l.src[idx]
	}
	return 0
}

func (l *scanner) advanceASCII(n int) {
	l.off += n
	l.col += n
}

func (l *scanner) emit(tok *Token, kind Kind, start Pos, value string) {
	tok.Kind = kind
	tok.Raw = l.src[start.Offset:l.off]
	tok.Value = value
	tok.Pos = start
	tok.End = Pos{Offset: l.off, Line: l.line, Col: l.col}
	tok.KW = KWNone
}

func (l *scanner) emitPunct(tok *Token, kind Kind, start Pos) {
	tok.Kind = kind
	tok.Raw = l.src[start.Offset:l.off]
	tok.Value = ""
	tok.Pos = start
	tok.End = Pos{Offset: l.off, Line: l.line, Col: l.col}
	tok.Quoted = false
	tok.KW = KWNone
}

func (l *scanner) skipLineComment() {
	src := l.src
	n := len(src)
	for l.off < n {
		c := src[l.off]
		if c == '\n' {
			return
		}
		if c < utf8.RuneSelf {
			l.off++
			l.col++
			continue
		}
		r, size := utf8.DecodeRuneInString(src[l.off:])
		if r == utf8.RuneError && size == 1 {
			p := l.pos()
			l.off++
			l.col++
			l.errs = append(l.errs, &Error{Pos: p, End: l.pos(), Msg: "invalid UTF-8 encoding in comment"})
			continue
		}
		l.off += size
		l.col++
	}
}

func (l *scanner) skipBlockComment() {
	start := l.pos()
	src := l.src
	n := len(src)
	l.off += 2
	l.col += 2
	depth := 1
	for l.off < n && depth > 0 {
		c := src[l.off]
		if c == '/' && l.off+1 < n && src[l.off+1] == '*' {
			depth++
			l.off += 2
			l.col += 2
			continue
		}
		if c == '*' && l.off+1 < n && src[l.off+1] == '/' {
			depth--
			l.off += 2
			l.col += 2
			continue
		}
		if c == '\n' {
			l.off++
			l.line++
			l.col = 1
			continue
		}
		if c < utf8.RuneSelf {
			l.off++
			l.col++
			continue
		}
		r, size := utf8.DecodeRuneInString(src[l.off:])
		if r == utf8.RuneError && size == 1 {
			p := l.pos()
			l.off++
			l.col++
			l.errs = append(l.errs, &Error{Pos: p, End: l.pos(), Msg: "invalid UTF-8 encoding in comment"})
			continue
		}
		l.off += size
		l.col++
	}
	if depth > 0 {
		l.errs = append(l.errs, &Error{Pos: start, End: l.pos(), Msg: "unterminated block comment"})
	}
}

// ASCII character class bitmask table.
const (
	clsIdentStart = 1 << iota
	clsIdentPart
	clsDigit
	clsHex
)

var charClass = func() (t [256]uint8) {
	for c := 'a'; c <= 'z'; c++ {
		t[c] |= clsIdentStart | clsIdentPart
		t[c-'a'+'A'] |= clsIdentStart | clsIdentPart
	}
	for c := '0'; c <= '9'; c++ {
		t[c] |= clsIdentPart | clsDigit | clsHex
	}
	for c := 'a'; c <= 'f'; c++ {
		t[c] |= clsHex
		t[c-'a'+'A'] |= clsHex
	}
	t['_'] |= clsIdentStart | clsIdentPart
	return t
}()

// pureSinglePunct maps characters that are always 1-byte tokens (never prefix
// a multi-character operator or float).
var pureSinglePunct = [256]Kind{
	'(': LParen,
	')': RParen,
	'[': LBracket,
	']': RBracket,
	',': Comma,
	';': Semicolon,
	'?': Question,
	'+': Plus,
	'*': Star,
	'/': Slash,
	'%': Percent,
}

var singlePunct = [256]Kind{
	'(': LParen,
	')': RParen,
	'[': LBracket,
	']': RBracket,
	',': Comma,
	'.': Dot,
	';': Semicolon,
	':': Colon,
	'?': Question,
	'+': Plus,
	'-': Minus,
	'*': Star,
	'/': Slash,
	'%': Percent,
	'=': Eq,
	'<': Lt,
	'>': Gt,
}

func (l *scanner) nextSlow(tok *Token, start Pos) {
	src := l.src
	c := src[l.off]
	switch c {
	case '"', '`':
		l.quotedIdent(tok, c, start)
		return
	case '.':
		if charClass[l.peekByte(1)]&clsDigit != 0 && !l.prevAllowsMember() {
			l.number(tok, start)
			return
		}
		l.off++
		l.col++
		l.emitPunct(tok, Dot, start)
		return
	case '$':
		l.param(tok, start)
		return
	}

	// Multi-character operators (longest match first).
	d := l.peekByte(1)
	switch c {
	case ':':
		if d == ':' {
			l.advanceASCII(2)
			l.emitPunct(tok, DoubleColon, start)
			return
		}
	case '-':
		if d == '>' {
			if l.peekByte(2) == '>' {
				l.advanceASCII(3)
				l.emitPunct(tok, ArrowText, start)
				return
			}
			l.advanceASCII(2)
			l.emitPunct(tok, Arrow, start)
			return
		}
	case '=':
		if d == '>' {
			l.advanceASCII(2)
			l.emitPunct(tok, FatArrow, start)
			return
		}
	case '!':
		if d == '=' {
			l.advanceASCII(2)
			l.emitPunct(tok, NotEq, start)
			return
		}
		if d == '~' {
			if l.peekByte(2) == '*' {
				l.advanceASCII(3)
				l.emitPunct(tok, NotTildeStar, start)
				return
			}
			l.advanceASCII(2)
			l.emitPunct(tok, NotTilde, start)
			return
		}
	case '~':
		if d == '*' {
			l.advanceASCII(2)
			l.emitPunct(tok, TildeStar, start)
			return
		}
		l.advanceASCII(1)
		l.emitPunct(tok, Tilde, start)
		return
	case '<':
		switch d {
		case '>':
			l.advanceASCII(2)
			l.emitPunct(tok, NotEq, start)
			return
		case '=':
			if l.peekByte(2) == '>' {
				l.advanceASCII(3)
				l.emitPunct(tok, NullSafeEq, start)
				return
			}
			l.advanceASCII(2)
			l.emitPunct(tok, Le, start)
			return
		}
	case '>':
		if d == '=' {
			l.advanceASCII(2)
			l.emitPunct(tok, Ge, start)
			return
		}
	case '|':
		if d == '|' {
			l.advanceASCII(2)
			l.emitPunct(tok, Concat, start)
			return
		}
	case '@':
		if d == '@' {
			if l.peekByte(2) == '@' {
				l.advanceASCII(3)
				l.emitPunct(tok, MatchOp, start)
				return
			}
			l.advanceASCII(2)
			l.emitPunct(tok, AtAt, start)
			return
		}
	case '#':
		if d == '#' {
			l.advanceASCII(2)
			l.emitPunct(tok, HashHash, start)
			return
		}
	}

	if k := singlePunct[c]; k != EOF {
		l.advanceASCII(1)
		l.emitPunct(tok, k, start)
		return
	}

	if c < utf8.RuneSelf {
		l.advanceASCII(1)
		l.errs = append(l.errs, &Error{Pos: start, End: l.pos(), Msg: fmt.Sprintf("unexpected character %q", rune(c))})
		l.emitPunct(tok, Illegal, start)
		return
	}

	r, size := utf8.DecodeRuneInString(src[l.off:])
	l.off += size
	l.col++
	if r == utf8.RuneError && size == 1 {
		l.errs = append(l.errs, &Error{Pos: start, End: l.pos(), Msg: "invalid UTF-8 encoding"})
	} else {
		l.errs = append(l.errs, &Error{Pos: start, End: l.pos(), Msg: fmt.Sprintf("unexpected character %q", r)})
	}
	l.emitPunct(tok, Illegal, start)
}

func (l *scanner) prevAllowsMember() bool {
	if len(l.toks)-2 < l.base {
		return false
	}
	prev := &l.toks[len(l.toks)-2]
	if prev.End.Offset != l.off {
		return false
	}
	switch prev.Kind {
	case Ident, RParen, RBracket:
		return true
	}
	return false
}

func (l *scanner) param(tok *Token, start Pos) {
	src := l.src
	n := len(src)
	i := l.off + 1
	if i < n && charClass[src[i]]&clsDigit != 0 {
		for i < n && charClass[src[i]]&clsDigit != 0 {
			i++
		}
		l.advanceASCII(i - l.off)
		tok.Quoted = false
		l.emit(tok, Param, start, src[start.Offset+1:l.off])
		return
	}
	if i < n && charClass[src[i]]&clsIdentStart != 0 {
		for i < n && charClass[src[i]]&clsIdentPart != 0 {
			i++
		}
		l.advanceASCII(i - l.off)
		tok.Quoted = false
		l.emit(tok, Param, start, src[start.Offset+1:l.off])
		return
	}
	l.advanceASCII(1)
	l.errs = append(l.errs, &Error{Pos: start, End: l.pos(), Msg: "expected parameter number or name after '$'"})
	l.emitPunct(tok, Illegal, start)
}

func (l *scanner) number(tok *Token, start Pos) {
	src := l.src
	n := len(src)
	i := l.off

	// Hex literal: 0x... / 0X...
	if src[i] == '0' && i+1 < n && (src[i+1] == 'x' || src[i+1] == 'X') {
		j := i + 2
		for j < n && charClass[src[j]]&clsHex != 0 {
			j++
		}
		if j == i+2 {
			l.advanceASCII(2)
			l.errs = append(l.errs, &Error{Pos: start, End: l.pos(), Msg: "invalid hexadecimal literal"})
			l.emitPunct(tok, Illegal, start)
			return
		}
		l.advanceASCII(j - l.off)
		raw := src[start.Offset:l.off]
		tok.Quoted = false
		l.emit(tok, Int, start, raw)
		return
	}

	isFloat := false
	for i < n && charClass[src[i]]&clsDigit != 0 {
		i++
	}
	if i < n && src[i] == '.' {
		if (i+1 < n && charClass[src[i+1]]&clsDigit != 0) ||
			(i > l.off && (i+1 >= n || charClass[src[i+1]]&clsIdentStart == 0)) {
			isFloat = true
			i++
			for i < n && charClass[src[i]]&clsDigit != 0 {
				i++
			}
		}
	}
	if i < n && (src[i] == 'e' || src[i] == 'E') {
		j := i + 1
		if j < n && (src[j] == '+' || src[j] == '-') {
			j++
		}
		if j < n && charClass[src[j]]&clsDigit != 0 {
			isFloat = true
			for j < n && charClass[src[j]]&clsDigit != 0 {
				j++
			}
			i = j
		}
	}

	l.advanceASCII(i - l.off)
	raw := src[start.Offset:l.off]
	tok.Quoted = false
	if isFloat {
		l.emit(tok, Float, start, raw)
		return
	}
	l.emit(tok, Int, start, raw)
}

func (l *scanner) sqlStringSlow(tok *Token, start Pos) {
	src := l.src
	n := len(src)
	body := l.off + 1
	l.off++
	l.col++

	var buf []byte
	hasEsc := false
	for l.off < n {
		c := src[l.off]
		if c == '\'' {
			if l.off+1 < n && src[l.off+1] == '\'' {
				if !hasEsc {
					hasEsc = true
					buf = make([]byte, 0, l.off-body+16)
					buf = append(buf, src[body:l.off]...)
				}
				buf = append(buf, '\'')
				l.off += 2
				l.col += 2
				continue
			}
			endBody := l.off
			l.off++
			l.col++
			tok.Quoted = false
			if !hasEsc {
				l.emit(tok, String, start, src[body:endBody])
			} else {
				l.emit(tok, String, start, string(buf))
			}
			return
		}
		if c == '\n' {
			if hasEsc {
				buf = append(buf, '\n')
			}
			l.off++
			l.line++
			l.col = 1
			continue
		}
		if c < utf8.RuneSelf {
			if hasEsc {
				buf = append(buf, c)
			}
			l.off++
			l.col++
			continue
		}
		r, size := utf8.DecodeRuneInString(src[l.off:])
		if r == utf8.RuneError && size == 1 {
			p := l.pos()
			l.off++
			l.col++
			l.errs = append(l.errs, &Error{Pos: p, End: l.pos(), Msg: "invalid UTF-8 encoding in string literal"})
			if hasEsc {
				buf = utf8.AppendRune(buf, utf8.RuneError)
			}
			continue
		}
		if hasEsc {
			buf = append(buf, src[l.off:l.off+size]...)
		}
		l.off += size
		l.col++
	}
	l.errs = append(l.errs, &Error{Pos: start, End: l.pos(), Msg: "unterminated string literal"})
	l.emitPunct(tok, Illegal, start)
}

// escapeString scans a PostgreSQL/ClickHouse E'...' string with C-style
// backslash escapes and ” quote escapes.
func (l *scanner) escapeString(tok *Token, start Pos) {
	src := l.src
	n := len(src)
	l.off += 2
	l.col += 2
	body := l.off

	i := body
	for i < n {
		c := src[i]
		if c == '\'' && (i+1 >= n || src[i+1] != '\'') {
			l.advanceASCII(i + 1 - l.off)
			tok.Quoted = false
			l.emit(tok, String, start, src[body:i])
			return
		}
		if c == '\\' || c == '\'' || c == '\n' || c >= utf8.RuneSelf {
			break
		}
		i++
	}

	var buf strings.Builder
	for l.off < n {
		c := src[l.off]
		if c == '\'' {
			if l.off+1 < n && src[l.off+1] == '\'' {
				buf.WriteByte('\'')
				l.off += 2
				l.col += 2
				continue
			}
			l.off++
			l.col++
			tok.Quoted = false
			l.emit(tok, String, start, buf.String())
			return
		}
		if c == '\\' {
			if l.off+1 >= n {
				break
			}
			next := src[l.off+1]
			switch next {
			case 'n':
				buf.WriteByte('\n')
				l.off += 2
				l.col += 2
			case 't':
				buf.WriteByte('\t')
				l.off += 2
				l.col += 2
			case 'r':
				buf.WriteByte('\r')
				l.off += 2
				l.col += 2
			case 'b':
				buf.WriteByte('\b')
				l.off += 2
				l.col += 2
			case 'f':
				buf.WriteByte('\f')
				l.off += 2
				l.col += 2
			case '0':
				buf.WriteByte(0)
				l.off += 2
				l.col += 2
			case '\\', '\'', '"':
				buf.WriteByte(next)
				l.off += 2
				l.col += 2
			case 'x':
				if v, consumed, ok := parseHexEscape(src[l.off+2:], 2); ok {
					buf.WriteByte(byte(v))
					l.off += 2 + consumed
					l.col += 2 + consumed
				} else {
					buf.WriteByte('x')
					l.off += 2
					l.col += 2
				}
			case 'u':
				if v, consumed, ok := parseHexEscape(src[l.off+2:], 4); ok && consumed == 4 {
					buf.WriteRune(rune(v))
					l.off += 6
					l.col += 6
				} else {
					buf.WriteByte('u')
					l.off += 2
					l.col += 2
				}
			case 'U':
				if v, consumed, ok := parseHexEscape(src[l.off+2:], 8); ok && consumed == 8 {
					buf.WriteRune(rune(v))
					l.off += 10
					l.col += 10
				} else {
					buf.WriteByte('U')
					l.off += 2
					l.col += 2
				}
			default:
				if next == '\n' {
					buf.WriteByte('\n')
					l.off += 2
					l.line++
					l.col = 1
				} else if next < utf8.RuneSelf {
					buf.WriteByte(next)
					l.off += 2
					l.col += 2
				} else {
					r, size := utf8.DecodeRuneInString(src[l.off+1:])
					buf.WriteRune(r)
					l.off += 1 + size
					l.col += 2
				}
			}
			continue
		}
		if c == '\n' {
			buf.WriteByte('\n')
			l.off++
			l.line++
			l.col = 1
			continue
		}
		if c < utf8.RuneSelf {
			buf.WriteByte(c)
			l.off++
			l.col++
			continue
		}
		r, size := utf8.DecodeRuneInString(src[l.off:])
		if r == utf8.RuneError && size == 1 {
			p := l.pos()
			l.off++
			l.col++
			l.errs = append(l.errs, &Error{Pos: p, End: l.pos(), Msg: "invalid UTF-8 encoding in string literal"})
			buf.WriteRune(utf8.RuneError)
			continue
		}
		buf.WriteString(src[l.off : l.off+size])
		l.off += size
		l.col++
	}
	l.errs = append(l.errs, &Error{Pos: start, End: l.pos(), Msg: "unterminated string literal"})
	l.emitPunct(tok, Illegal, start)
}

func parseHexEscape(s string, maxDigits int) (uint32, int, bool) {
	if len(s) == 0 {
		return 0, 0, false
	}
	limit := min(len(s), maxDigits)
	var v uint32
	consumed := 0
	for i := 0; i < limit; i++ {
		d, ok := hexDigit(s[i])
		if !ok {
			break
		}
		v = v<<4 | d
		consumed++
	}
	if consumed == 0 {
		return 0, 0, false
	}
	return v, consumed, true
}

func hexDigit(c byte) (uint32, bool) {
	switch {
	case c >= '0' && c <= '9':
		return uint32(c - '0'), true
	case c >= 'a' && c <= 'f':
		return uint32(c - 'a' + 10), true
	case c >= 'A' && c <= 'F':
		return uint32(c - 'A' + 10), true
	}
	return 0, false
}

// quotedIdent scans a "..." or `...` quoted identifier with doubled-quote
// escaping ("" or “).
func (l *scanner) quotedIdent(tok *Token, q byte, start Pos) {
	src := l.src
	n := len(src)
	body := l.off + 1
	i := body
	for i < n {
		c := src[i]
		if c == q {
			if i+1 < n && src[i+1] == q {
				break
			}
			l.advanceASCII(i + 1 - l.off)
			tok.Quoted = true
			l.emit(tok, Ident, start, src[body:i])
			return
		}
		if c == '\n' || c >= utf8.RuneSelf {
			break
		}
		i++
	}
	l.quotedIdentSlow(tok, q, start)
}

func (l *scanner) quotedIdentSlow(tok *Token, q byte, start Pos) {
	src := l.src
	n := len(src)
	body := l.off + 1
	l.off++
	l.col++

	var buf []byte
	hasEsc := false
	for l.off < n {
		c := src[l.off]
		if c == q {
			if l.off+1 < n && src[l.off+1] == q {
				if !hasEsc {
					hasEsc = true
					buf = make([]byte, 0, l.off-body+16)
					buf = append(buf, src[body:l.off]...)
				}
				buf = append(buf, q)
				l.off += 2
				l.col += 2
				continue
			}
			endBody := l.off
			l.off++
			l.col++
			tok.Quoted = true
			if !hasEsc {
				l.emit(tok, Ident, start, src[body:endBody])
			} else {
				l.emit(tok, Ident, start, string(buf))
			}
			return
		}
		if c == '\n' {
			if hasEsc {
				buf = append(buf, '\n')
			}
			l.off++
			l.line++
			l.col = 1
			continue
		}
		if c < utf8.RuneSelf {
			if hasEsc {
				buf = append(buf, c)
			}
			l.off++
			l.col++
			continue
		}
		r, size := utf8.DecodeRuneInString(src[l.off:])
		if r == utf8.RuneError && size == 1 {
			p := l.pos()
			l.off++
			l.col++
			l.errs = append(l.errs, &Error{Pos: p, End: l.pos(), Msg: "invalid UTF-8 encoding in quoted identifier"})
			if hasEsc {
				buf = utf8.AppendRune(buf, utf8.RuneError)
			}
			continue
		}
		if hasEsc {
			buf = append(buf, src[l.off:l.off+size]...)
		}
		l.off += size
		l.col++
	}
	l.errs = append(l.errs, &Error{Pos: start, End: l.pos(), Msg: "unterminated quoted identifier"})
	l.emitPunct(tok, Illegal, start)
}
