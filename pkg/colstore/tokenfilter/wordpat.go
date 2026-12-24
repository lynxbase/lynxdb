package tokenfilter

import (
	"bytes"
	"regexp/syntax"
	"unicode/utf8"
)

// WordPatternKind identifies a non-exact, non-prefix single-token Pattern
// that a block's WordIndex can evaluate directly over folded directory words.
type WordPatternKind uint8

const (
	WordPatNone WordPatternKind = iota
	WordPatGlob
	WordPatSubstring
	WordPatFuzzy
	WordPatRegexp
)

// WordPatternInfo describes the folded-token matching properties of a
// single-token Pattern for WordIndex directory scanning and UnlistedSummary
// pruning.
type WordPatternInfo struct {
	Kind WordPatternKind
	// Literal holds the folded pattern bytes for Glob, the folded needle for
	// Substring, or the folded target word for Fuzzy.
	Literal []byte
	// Prefix is a guaranteed folded leading prefix safe for FindPrefix range
	// narrowing over a WordIndex directory.
	Prefix []byte
	// SummaryPrefix is the full guaranteed folded ASCII prefix for
	// UnlistedSummary checks on ASCII-only blocks (may extend past Prefix for
	// TokenRegexp when 'k' or 's' appears).
	SummaryPrefix []byte
	// Suffix is a guaranteed folded trailing suffix (when non-empty).
	Suffix []byte
	// Anchor is the longest required folded literal substring (when non-empty).
	Anchor []byte
	// Literals holds required folded ASCII literal runs for TokenRegexp.
	Literals [][]byte
	// MinBytes and MaxBytes bound matching token byte length on ASCII tokens
	// (MaxBytes == 0 means unbounded).
	MinBytes int
	MaxBytes int
	// Fuzzy parameters when Kind == WordPatFuzzy.
	Edits       int
	PrefixRunes int
	Swaps       bool
	// Glob fast-path flags when Kind == WordPatGlob.
	Inside bool
	Ending bool
	// ASCII reports whether the pattern's literal bytes are all ASCII.
	ASCII bool
	// HasIK reports whether non-ASCII directory words require falling back to
	// raw text (ASCII patterns with 'i'/'k', and all TokenRegexp patterns).
	HasIK bool
	// Never is true when no token can ever match the pattern.
	Never bool
}

// IsWordPattern reports whether p is a non-exact, non-prefix single-token
// pattern that a WordIndex directory can settle.
func (p Pattern) IsWordPattern() bool {
	_, ok := p.WordPattern()

	return ok
}

// WordPatternHasIK reports whether p requires falling back to raw text when
// matching against non-ASCII words in a WordIndex.
func (p Pattern) WordPatternHasIK() bool {
	info, ok := p.WordPattern()

	return ok && info.HasIK
}

// initWordPattern precomputes t.wp once at pattern construction time so
// WordPattern() is an O(1) field load with zero per-block scanning.
func (t *tokenTest) initWordPattern() {
	if t.never {
		t.wp = WordPatternInfo{Kind: WordPatRegexp, Never: true}

		return
	}
	if g := t.glob; g != nil {
		pat := g.pat
		pfxEnd := bytes.IndexAny(pat, "*?")
		if pfxEnd < 0 {
			pfxEnd = len(pat)
		}
		var suffix []byte
		if t.ending {
			suffix = t.anchor.needle
		} else if len(pat) > 0 && pat[len(pat)-1] != '*' && pat[len(pat)-1] != '?' {
			end := len(pat)
			start := end
			for start > 0 && pat[start-1] != '*' && pat[start-1] != '?' {
				start--
			}
			suffix = pat[start:end]
		}
		ascii := !t.lower
		t.wp = WordPatternInfo{
			Kind:          WordPatGlob,
			Literal:       pat,
			Prefix:        pat[:pfxEnd],
			SummaryPrefix: pat[:pfxEnd],
			Suffix:        suffix,
			Anchor:        t.anchor.needle,
			MinBytes:      t.shortest,
			MaxBytes:      t.longest,
			Inside:        t.inside,
			Ending:        t.ending,
			ASCII:         ascii,
			HasIK:         ascii && bytes.ContainsAny(pat, "ik"),
		}

		return
	}
	if f := t.fuzzy; f != nil {
		// A non-ASCII fuzzy pattern containing 'i' or 'k' lowers text via
		// appendLower (folding İ->i, K->k everywhere), while WordIndex keeps
		// İ/K unfolded in otherwise-ASCII tokens; stay on raw text.
		if t.lower && bytes.ContainsAny(f.word, "ik") {
			return
		}
		var pfx []byte
		if len(f.head) > 0 && tokenRunes(string(f.head)) {
			pfx = f.head
		}
		t.wp = WordPatternInfo{
			Kind:          WordPatFuzzy,
			Literal:       f.word,
			Prefix:        pfx,
			SummaryPrefix: pfx,
			MinBytes:      max(t.shortest, 1),
			MaxBytes:      t.longest,
			Edits:         f.edits,
			PrefixRunes:   f.headRunes,
			Swaps:         f.swaps,
			ASCII:         f.ascii,
			HasIK:         f.ascii && bytes.ContainsAny(f.word, "ik"),
		}

		return
	}
	if t.re != nil {
		m := t.reMeta
		if m == nil || !m.allFoldCase {
			return
		}
		t.wp = WordPatternInfo{
			Kind:          WordPatRegexp,
			Prefix:        m.safePrefix,
			SummaryPrefix: m.prefix,
			Suffix:        m.suffix,
			Anchor:        t.anchor.needle,
			Literals:      m.literals,
			MinBytes:      m.minBytes,
			MaxBytes:      m.maxBytes,
			ASCII:         m.ascii,
			HasIK:         true,
		}
	}
}

// WordPatternPtr returns a pointer to p's precomputed WordPatternInfo when p
// is a token-test pattern (Glob, Fuzzy, TokenRegexp), avoiding copying the
// struct on hot per-block directory probes.
func (p *Pattern) WordPatternPtr() (*WordPatternInfo, bool) {
	if t := p.token; t != nil && t.wp.Kind != WordPatNone {
		return &t.wp, true
	}

	return nil, false
}

// WordPattern returns the single-token directory matching metadata for p when
// p is a non-exact, non-prefix pattern whose semantics are completely decided
// by testing individual tokens in folded form.
func (p Pattern) WordPattern() (WordPatternInfo, bool) {
	if t := p.token; t != nil {
		return t.wp, t.wp.Kind != WordPatNone
	}
	// Plain case-insensitive Substring whose needle is strictly one token
	// (all token runes, no separators) matches a text iff some token contains
	// the folded needle.
	if p.phrase != nil || p.re != nil || !p.fold || p.wordStart || p.wordEnd || len(p.needle) == 0 || !utf8.Valid(p.needle) {
		return WordPatternInfo{}, false
	}
	if !allTokenRunes(p.needle) {
		return WordPatternInfo{}, false
	}
	ascii := p.foldMask != nil

	return WordPatternInfo{
		Kind:     WordPatSubstring,
		Literal:  p.needle,
		Anchor:   p.needle,
		MinBytes: len(p.needle),
		ASCII:    ascii,
		HasIK:    ascii && bytes.ContainsAny(p.needle, "ik"),
	}, true
}

func allTokenRunes(b []byte) bool {
	for i := 0; i < len(b); {
		if c := b[i]; c < utf8.RuneSelf {
			if asciiFold[c] == 0 {
				return false
			}
			i++

			continue
		}
		r, sz := utf8.DecodeRune(b[i:])
		if !tokenRune(r) {
			return false
		}
		i += sz
	}

	return len(b) > 0
}

// WordMatcher tests folded tokens from a WordIndex directory against a
// single-token Pattern while reusing per-goroutine scratch across words.
type WordMatcher struct {
	p       Pattern
	scratch *tokenScratch
}

// WordMatcher returns a reusable folded-word matcher for p. Call Close when
// done to return any pooled scratch.
func (p Pattern) WordMatcher() WordMatcher {
	m := WordMatcher{p: p}
	if p.token != nil {
		m.scratch = p.token.scratch()
	}

	return m
}

// Close returns any pooled scratch held by m.
func (m *WordMatcher) Close() {
	if m.scratch != nil {
		m.p.token.scratches.Put(m.scratch)
		m.scratch = nil
	}
}

// MatchWord reports whether foldedWord, one folded token as AppendFolded
// produces it, matches m's pattern.
func (m *WordMatcher) MatchWord(foldedWord []byte) bool {
	p := &m.p
	if t := p.token; t != nil {
		if t.never {
			return false
		}

		return t.passes(foldedWord, m.scratch)
	}
	if p.phrase != nil || p.re != nil || !p.fold || len(p.needle) == 0 {
		return false
	}
	switch {
	case p.wordStart && p.wordEnd:
		return bytes.Equal(foldedWord, p.needle)
	case p.wordStart:
		return bytes.HasPrefix(foldedWord, p.needle)
	default:
		return bytes.Contains(foldedWord, p.needle)
	}
}

// MatchWord reports whether foldedWord, one folded token as AppendFolded
// produces it, matches p.
func (p Pattern) MatchWord(foldedWord []byte) bool {
	m := p.WordMatcher()
	ok := m.MatchWord(foldedWord)
	m.Close()

	return ok
}

type tokenRegexpMeta struct {
	allFoldCase bool
	ascii       bool
	minBytes    int
	maxBytes    int // 0 means unbounded
	prefix      []byte
	safePrefix  []byte // truncated before 'k'/'s' for FindPrefix safety under RE2 (?i)
	suffix      []byte
	literals    [][]byte
}

func analyzeTokenRegexp(tree *syntax.Regexp) *tokenRegexpMeta {
	allFold := checkAllFoldCase(tree)
	if !allFold {
		return &tokenRegexpMeta{allFoldCase: false}
	}
	b := extractTokenReBound(tree)
	if b.impossible {
		return &tokenRegexpMeta{allFoldCase: true, minBytes: 1, maxBytes: 1}
	}
	maxB := 0
	if b.maxLen >= 0 {
		maxB = b.maxLen
	}
	safe := b.prefix
	for i, c := range safe {
		if c == 'k' || c == 's' {
			safe = safe[:i]

			break
		}
	}
	var lits [][]byte
	for _, l := range b.lits {
		if len(l) > 0 {
			lits = append(lits, l)
		}
	}
	if len(b.prefix) > 0 && !containsBytesSlice(lits, b.prefix) {
		lits = append(lits, b.prefix)
	}
	if len(b.suffix) > 0 && !containsBytesSlice(lits, b.suffix) {
		lits = append(lits, b.suffix)
	}

	return &tokenRegexpMeta{
		allFoldCase: true,
		ascii:       !b.hasNonASCII,
		minBytes:    b.minLen,
		maxBytes:    maxB,
		prefix:      b.prefix,
		safePrefix:  safe,
		suffix:      b.suffix,
		literals:    lits,
	}
}

func containsBytesSlice(list [][]byte, x []byte) bool {
	for _, e := range list {
		if bytes.Equal(e, x) {
			return true
		}
	}

	return false
}

func checkAllFoldCase(re *syntax.Regexp) bool {
	switch re.Op {
	case syntax.OpLiteral, syntax.OpCharClass:
		return re.Flags&syntax.FoldCase != 0
	default:
		for _, sub := range re.Sub {
			if !checkAllFoldCase(sub) {
				return false
			}
		}

		return true
	}
}

type tokenReBound struct {
	impossible  bool
	hasNonASCII bool
	exact       bool
	minLen      int
	maxLen      int // -1 means unbounded
	prefix      []byte
	suffix      []byte
	lits        [][]byte
}

func extractTokenReBound(re *syntax.Regexp) tokenReBound {
	switch re.Op {
	case syntax.OpNoMatch:
		return tokenReBound{impossible: true}
	case syntax.OpEmptyMatch, syntax.OpBeginLine, syntax.OpEndLine,
		syntax.OpBeginText, syntax.OpEndText, syntax.OpWordBoundary, syntax.OpNoWordBoundary:
		return tokenReBound{exact: true, minLen: 0, maxLen: 0}
	case syntax.OpLiteral:
		if len(re.Rune) == 0 {
			return tokenReBound{exact: true, minLen: 0, maxLen: 0}
		}
		asciiTok := true
		hasNonASCII := false
		for _, r := range re.Rune {
			if r >= utf8.RuneSelf {
				hasNonASCII = true
				asciiTok = false

				break
			}
			if asciiFold[r] == 0 {
				asciiTok = false
			}
		}
		if !asciiTok {
			return tokenReBound{hasNonASCII: hasNonASCII, minLen: len(re.Rune), maxLen: len(re.Rune)}
		}
		buf := make([]byte, len(re.Rune))
		for i, r := range re.Rune {
			buf[i] = asciiFold[r]
		}

		return tokenReBound{
			exact:  true,
			minLen: len(buf),
			maxLen: len(buf),
			prefix: buf,
			suffix: buf,
			lits:   [][]byte{buf},
		}
	case syntax.OpCharClass:
		if sym, ok := singleRegCharClass(re.Rune); ok && !sym.isSep && sym.canon < utf8.RuneSelf && asciiFold[sym.canon] != 0 {
			buf := []byte{asciiFold[sym.canon]}

			return tokenReBound{exact: true, minLen: 1, maxLen: 1, prefix: buf, suffix: buf, lits: [][]byte{buf}}
		}

		return tokenReBound{minLen: 1, maxLen: 1}
	case syntax.OpAnyCharNotNL, syntax.OpAnyChar:
		return tokenReBound{minLen: 1, maxLen: 1}
	case syntax.OpCapture:
		return extractTokenReBound(re.Sub[0])
	case syntax.OpStar:
		sub := extractTokenReBound(re.Sub[0])

		return tokenReBound{hasNonASCII: sub.hasNonASCII, minLen: 0, maxLen: -1}
	case syntax.OpQuest:
		sub := extractTokenReBound(re.Sub[0])
		if sub.impossible {
			return tokenReBound{exact: true, minLen: 0, maxLen: 0}
		}

		return tokenReBound{hasNonASCII: sub.hasNonASCII, minLen: 0, maxLen: sub.maxLen}
	case syntax.OpPlus:
		sub := extractTokenReBound(re.Sub[0])
		if sub.impossible {
			return sub
		}

		return tokenReBound{
			hasNonASCII: sub.hasNonASCII,
			minLen:      sub.minLen,
			maxLen:      -1,
			prefix:      sub.prefix,
			suffix:      sub.suffix,
			lits:        sub.lits,
		}
	case syntax.OpRepeat:
		sub := extractTokenReBound(re.Sub[0])
		if re.Min == 0 {
			if sub.impossible || re.Max == 0 {
				return tokenReBound{exact: true, minLen: 0, maxLen: 0}
			}
			maxL := -1
			if re.Max > 0 && sub.maxLen >= 0 {
				maxL = re.Max * sub.maxLen
			}

			return tokenReBound{hasNonASCII: sub.hasNonASCII, minLen: 0, maxLen: maxL}
		}
		if sub.impossible {
			return sub
		}
		minL := re.Min * sub.minLen
		maxL := -1
		if re.Max >= 0 && sub.maxLen >= 0 {
			maxL = re.Max * sub.maxLen
		}
		if sub.exact && re.Min == re.Max && re.Min <= 8 {
			rep := bytes.Repeat(sub.prefix, re.Min)

			return tokenReBound{exact: true, minLen: len(rep), maxLen: len(rep), prefix: rep, suffix: rep, lits: [][]byte{rep}}
		}

		return tokenReBound{
			hasNonASCII: sub.hasNonASCII,
			minLen:      minL,
			maxLen:      maxL,
			prefix:      sub.prefix,
			suffix:      sub.suffix,
			lits:        sub.lits,
		}
	case syntax.OpConcat:
		acc := tokenReBound{exact: true}
		for _, s := range re.Sub {
			b := extractTokenReBound(s)
			if b.impossible {
				return b
			}
			acc.hasNonASCII = acc.hasNonASCII || b.hasNonASCII
			acc.minLen += b.minLen
			if acc.maxLen < 0 || b.maxLen < 0 {
				acc.maxLen = -1
			} else {
				acc.maxLen += b.maxLen
			}
			joined := len(acc.suffix) > 0 && len(b.prefix) > 0
			var merged []byte
			if joined {
				merged = make([]byte, len(acc.suffix)+len(b.prefix))
				copy(merged, acc.suffix)
				copy(merged[len(acc.suffix):], b.prefix)
			}
			if acc.exact {
				acc.prefix = append(bytes.Clone(acc.prefix), b.prefix...)
			}
			if b.exact {
				acc.suffix = append(bytes.Clone(acc.suffix), b.suffix...)
			} else {
				acc.suffix = b.suffix
			}
			acc.exact = acc.exact && b.exact
			if acc.exact {
				acc.lits = [][]byte{acc.prefix}
			} else {
				if joined {
					acc.lits = append(acc.lits, merged)
				}
				acc.lits = append(acc.lits, b.lits...)
			}
		}

		return acc
	case syntax.OpAlternate:
		have := false
		var acc tokenReBound
		for _, s := range re.Sub {
			b := extractTokenReBound(s)
			if b.impossible {
				continue
			}
			if !have {
				acc = b
				have = true

				continue
			}
			acc.hasNonASCII = acc.hasNonASCII || b.hasNonASCII
			acc.exact = false
			acc.lits = nil
			acc.minLen = min(acc.minLen, b.minLen)
			if acc.maxLen < 0 || b.maxLen < 0 {
				acc.maxLen = -1
			} else {
				acc.maxLen = max(acc.maxLen, b.maxLen)
			}
			acc.prefix = commonPrefixBytes(acc.prefix, b.prefix)
			acc.suffix = commonSuffixBytes(acc.suffix, b.suffix)
		}
		if !have {
			return tokenReBound{impossible: true}
		}

		return acc
	default:
		return tokenReBound{minLen: 0, maxLen: -1}
	}
}

func commonPrefixBytes(a, b []byte) []byte {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	if i == 0 {
		return nil
	}

	return a[:i]
}

func commonSuffixBytes(a, b []byte) []byte {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[len(a)-1-i] == b[len(b)-1-i] {
		i++
	}
	if i == 0 {
		return nil
	}

	return a[len(a)-i:]
}
