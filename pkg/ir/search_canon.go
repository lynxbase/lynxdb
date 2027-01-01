package ir

import (
	"regexp/syntax"
	"strings"
	"unicode"
	"unicode/utf8"
)

// MaxTokenRegexAlternationBranches bounds how many alternation branches of a
// SearchTokenRegex ExpandTokenRegexAlternation will expand into an OR tree.
const MaxTokenRegexAlternationBranches = 16

const (
	maxTokenRegexRepeatCount = 16
	maxTokenRegexRepeatBytes = 32
)

// CanonicalizeSearch rewrites a single Search predicate into an equivalent
// stronger SearchMode when one exists (for example SearchTokenRegex("conn.*")
// to SearchPrefix("conn"), SearchGlob("conn*") to SearchPrefix("conn"), or a
// single-token SearchPhrase with any slop to SearchWord). It always returns a
// single Search node (never expanding alternations or splitting multi-token
// words) so 1-to-1 callers such as BM25 clauses preserve exact clause counts.
func CanonicalizeSearch(s *Search) (*Search, bool) {
	if s == nil {
		return nil, false
	}
	switch s.Mode {
	case SearchTokenRegex:
		return canonicalizeTokenRegex(s)
	case SearchGlob:
		return canonicalizeGlobSearch(s)
	case SearchPhrase:
		if tokens := splitTokenRunes(s.Pattern); len(tokens) == 1 {
			return &Search{Mode: SearchWord, Field: s.Field, Pattern: tokens[0]}, true
		}
	case SearchPhrasePrefix:
		if tokens := splitTokenRunes(s.Pattern); len(tokens) == 1 {
			return &Search{Mode: SearchPrefix, Field: s.Field, Pattern: tokens[0]}, true
		}
	case SearchWord:
		tokens := splitTokenRunes(s.Pattern)
		if len(tokens) == 0 {
			return s, false
		}
		unique := dedupTokenRunes(tokens)
		norm := strings.Join(unique, " ")
		if norm != s.Pattern {
			return &Search{Mode: SearchWord, Field: s.Field, Pattern: norm}, true
		}
	}
	return s, false
}

// ExpandTokenRegexAlternation expands a SearchTokenRegex whose expression
// expands into 2..maxBranches branches (including prefix-factored alternations
// produced by regexp/syntax.Parse, such as "conn.*|charg.*"), where every
// branch canonicalizes to SearchWord, SearchPrefix, or SearchGlob.
func ExpandTokenRegexAlternation(s *Search, maxBranches int) ([]*Search, bool) {
	if s == nil || s.Mode != SearchTokenRegex || maxBranches < 2 {
		return nil, false
	}
	tree, err := parseTokenRegexTree(s.Pattern)
	if err != nil {
		return nil, false
	}
	branches, ok := expandTokenRegexNode(tree, maxBranches)
	if !ok || len(branches) < 2 {
		return nil, false
	}
	out := make([]*Search, 0, len(branches))
	for _, items := range branches {
		items = stripOuterTokenAnchors(items)
		if len(items) == 0 {
			return nil, false
		}
		cand, ok := canonicalizeTokenRegexItems(s.Field, items)
		if !ok {
			return nil, false
		}
		out = append(out, cand)
	}
	return out, true
}

// SplitSearchWord splits a multi-token SearchWord into deduplicated
// single-token SearchWord nodes.
func SplitSearchWord(s *Search) ([]*Search, bool) {
	if s == nil || s.Mode != SearchWord {
		return nil, false
	}
	unique := dedupTokenRunes(splitTokenRunes(s.Pattern))
	if len(unique) <= 1 {
		return nil, false
	}
	out := make([]*Search, len(unique))
	for i, tok := range unique {
		out[i] = &Search{Mode: SearchWord, Field: s.Field, Pattern: tok}
	}
	return out, true
}

// IsTokenRune reports whether r is a token rune (Unicode letter or digit),
// matching colstore/tokenfilter.IsTokenRune.
func IsTokenRune(r rune) bool {
	return r != utf8.RuneError && (unicode.IsLetter(r) || unicode.IsDigit(r))
}

func isSingleToken(s string) bool {
	if s == "" || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if !IsTokenRune(r) {
			return false
		}
	}
	return true
}

func splitTokenRunes(s string) []string {
	var out []string
	start := -1
	for i := 0; i < len(s); {
		r, sz := utf8.DecodeRuneInString(s[i:])
		if r != utf8.RuneError && (unicode.IsLetter(r) || unicode.IsDigit(r)) {
			if start < 0 {
				start = i
			}
		} else if start >= 0 {
			out = append(out, s[start:i])
			start = -1
		}
		i += sz
	}
	if start >= 0 {
		out = append(out, s[start:])
	}
	return out
}

// ASCIILowerFolded returns s with ASCII uppercase letters lowered when s is
// pure ASCII, and leaves non-ASCII strings unchanged so tokens such as
// U+0130 ('İ') or U+212A ('K') never collide with ASCII 'i' or 'k'.
func ASCIILowerFolded(s string) string {
	hasUpper := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= utf8.RuneSelf {
			return s
		}
		if c >= 'A' && c <= 'Z' {
			hasUpper = true
		}
	}
	if !hasUpper {
		return s
	}
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + ('a' - 'A')
		}
	}
	return string(b)
}

func dedupTokenRunes(tokens []string) []string {
	if len(tokens) <= 1 {
		return tokens
	}
	seen := make(map[string]struct{}, len(tokens))
	out := make([]string, 0, len(tokens))
	for _, tok := range tokens {
		key := ASCIILowerFolded(tok)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, tok)
	}
	return out
}

func collapseStars(pat string) string {
	if !strings.Contains(pat, "**") {
		return pat
	}
	var b strings.Builder
	b.Grow(len(pat))
	prevStar := false
	for i := 0; i < len(pat); i++ {
		c := pat[i]
		if c == '*' {
			if prevStar {
				continue
			}
			prevStar = true
		} else {
			prevStar = false
		}
		b.WriteByte(c)
	}
	return b.String()
}

func canonicalizeGlobSearch(s *Search) (*Search, bool) {
	pat := collapseStars(s.Pattern)
	if !strings.ContainsAny(pat, "*?") {
		if isSingleToken(pat) {
			return &Search{Mode: SearchWord, Field: s.Field, Pattern: pat}, true
		}
		return s, false
	}
	if prefix, star := strings.CutSuffix(pat, "*"); star && prefix != "" && !strings.ContainsAny(prefix, "*?") && isSingleToken(prefix) {
		return &Search{Mode: SearchPrefix, Field: s.Field, Pattern: prefix}, true
	}
	if pat != s.Pattern {
		return &Search{Mode: SearchGlob, Field: s.Field, Pattern: pat}, true
	}
	return s, false
}

func canonicalizeTokenRegex(s *Search) (*Search, bool) {
	tree, err := parseTokenRegexTree(s.Pattern)
	if err != nil {
		return s, false
	}
	branches, ok := expandTokenRegexNode(tree, 1)
	if !ok || len(branches) != 1 {
		return s, false
	}
	items := stripOuterTokenAnchors(branches[0])
	if len(items) == 0 {
		return s, false
	}
	return canonicalizeTokenRegexItems(s.Field, items)
}

func parseTokenRegexTree(pat string) (*syntax.Regexp, error) {
	if pat == "" {
		return nil, &syntax.Error{Code: syntax.ErrInvalidPerlOp}
	}
	return syntax.Parse("(?i)^(?:"+pat+")$", syntax.Perl)
}

// expandTokenRegexNode expands concatenations, captures, and alternations into
// at most maxBranches flat item sequences so prefix-factored ASTs produced by
// regexp/syntax.Parse (e.g. conn.*|charg.* -> c(?:onn.*|harg.*)) are recovered
// accurately while preserving interior anchors for rejection.
func expandTokenRegexNode(re *syntax.Regexp, maxBranches int) ([][]*syntax.Regexp, bool) {
	switch re.Op {
	case syntax.OpEmptyMatch:
		return [][]*syntax.Regexp{{}}, true
	case syntax.OpCapture:
		return expandTokenRegexNode(re.Sub[0], maxBranches)
	case syntax.OpAlternate:
		var out [][]*syntax.Regexp
		for _, sub := range re.Sub {
			part, ok := expandTokenRegexNode(sub, maxBranches-len(out))
			if !ok {
				return nil, false
			}
			out = append(out, part...)
			if len(out) > maxBranches {
				return nil, false
			}
		}
		return out, len(out) > 0
	case syntax.OpConcat:
		acc := [][]*syntax.Regexp{{}}
		for _, sub := range re.Sub {
			part, ok := expandTokenRegexNode(sub, maxBranches)
			if !ok || len(part) == 0 {
				return nil, false
			}
			if len(acc)*len(part) > maxBranches {
				return nil, false
			}
			if len(part) == 1 {
				for i := range acc {
					acc[i] = append(acc[i], part[0]...)
				}
				continue
			}
			next := make([][]*syntax.Regexp, 0, len(acc)*len(part))
			for _, prefix := range acc {
				for _, suffix := range part {
					row := make([]*syntax.Regexp, 0, len(prefix)+len(suffix))
					row = append(row, prefix...)
					row = append(row, suffix...)
					next = append(next, row)
				}
			}
			acc = next
		}
		return acc, true
	default:
		return [][]*syntax.Regexp{{re}}, true
	}
}

func flattenTokenConcat(re *syntax.Regexp, dst *[]*syntax.Regexp) {
	switch re.Op {
	case syntax.OpEmptyMatch:
		return
	case syntax.OpCapture:
		flattenTokenConcat(re.Sub[0], dst)
	case syntax.OpConcat:
		for _, sub := range re.Sub {
			flattenTokenConcat(sub, dst)
		}
	default:
		*dst = append(*dst, re)
	}
}

func isTokenBeginAnchor(re *syntax.Regexp) bool {
	return re.Op == syntax.OpBeginText || re.Op == syntax.OpBeginLine
}

func isTokenEndAnchor(re *syntax.Regexp) bool {
	return re.Op == syntax.OpEndText || re.Op == syntax.OpEndLine
}

func stripOuterTokenAnchors(items []*syntax.Regexp) []*syntax.Regexp {
	for len(items) > 0 && isTokenBeginAnchor(items[0]) {
		items = items[1:]
	}
	for len(items) > 0 && isTokenEndAnchor(items[len(items)-1]) {
		items = items[:len(items)-1]
	}
	return items
}

func canonicalizeTokenRegexItems(field string, items []*syntax.Regexp) (*Search, bool) {
	var glob []byte
	for _, item := range items {
		switch item.Op {
		case syntax.OpLiteral:
			fold := item.Flags&syntax.FoldCase != 0
			for _, r := range item.Rune {
				b, ok := safeTokenRegexLitByte(r, fold)
				if !ok {
					return nil, false
				}
				glob = append(glob, b)
			}
		case syntax.OpCharClass:
			b, ok := singleSafeTokenCharClass(item.Rune)
			if !ok {
				return nil, false
			}
			glob = append(glob, b)
		case syntax.OpAnyCharNotNL, syntax.OpAnyChar:
			glob = append(glob, '?')
		case syntax.OpStar:
			if !isAnyCharNode(item.Sub[0]) {
				return nil, false
			}
			glob = append(glob, '*')
		case syntax.OpPlus:
			if !isAnyCharNode(item.Sub[0]) {
				return nil, false
			}
			glob = append(glob, '?', '*')
		case syntax.OpRepeat:
			if isAnyCharNode(item.Sub[0]) {
				if item.Min < 0 || item.Min > maxTokenRegexRepeatCount {
					return nil, false
				}
				switch item.Max {
				case -1:
					for range item.Min {
						glob = append(glob, '?')
					}
					glob = append(glob, '*')
				case item.Min:
					for range item.Min {
						glob = append(glob, '?')
					}
				default:
					return nil, false
				}
				continue
			}
			if item.Min >= 1 && item.Min == item.Max && item.Min <= maxTokenRegexRepeatCount {
				lit, ok := extractSafeTokenRegexLiteral(item.Sub[0])
				if !ok || len(lit) == 0 || len(lit)*item.Min > maxTokenRegexRepeatBytes {
					return nil, false
				}
				for range item.Min {
					glob = append(glob, lit...)
				}
				continue
			}
			return nil, false
		default:
			return nil, false
		}
	}
	pat := collapseStars(string(glob))
	if pat == "" {
		return nil, false
	}
	if !strings.ContainsAny(pat, "*?") {
		return &Search{Mode: SearchWord, Field: field, Pattern: pat}, true
	}
	if prefix, star := strings.CutSuffix(pat, "*"); star && prefix != "" && !strings.ContainsAny(prefix, "*?") {
		return &Search{Mode: SearchPrefix, Field: field, Pattern: prefix}, true
	}
	return &Search{Mode: SearchGlob, Field: field, Pattern: pat}, true
}

func isAnyCharNode(re *syntax.Regexp) bool {
	for re.Op == syntax.OpCapture {
		re = re.Sub[0]
	}
	return re.Op == syntax.OpAnyCharNotNL || re.Op == syntax.OpAnyChar
}

func extractSafeTokenRegexLiteral(re *syntax.Regexp) ([]byte, bool) {
	var items []*syntax.Regexp
	flattenTokenConcat(re, &items)
	var out []byte
	for _, item := range items {
		switch item.Op {
		case syntax.OpLiteral:
			fold := item.Flags&syntax.FoldCase != 0
			for _, r := range item.Rune {
				b, ok := safeTokenRegexLitByte(r, fold)
				if !ok {
					return nil, false
				}
				out = append(out, b)
			}
		case syntax.OpCharClass:
			b, ok := singleSafeTokenCharClass(item.Rune)
			if !ok {
				return nil, false
			}
			out = append(out, b)
		default:
			return nil, false
		}
	}
	return out, len(out) > 0
}

// safeTokenRegexLitByte returns the lowercase ASCII byte for r when RE2 (?i)
// SimpleFold and tokenfilter ASCII folding match the exact same set of runes.
// Non-ASCII runes, separators (including '_'), case-sensitive ASCII letters,
// 'k'/'K' (Kelvin sign U+212A), and 's'/'S' (long s U+017F) are rejected.
func safeTokenRegexLitByte(r rune, foldCase bool) (byte, bool) {
	if r >= '0' && r <= '9' {
		return byte(r), true
	}
	if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') {
		if !foldCase {
			return 0, false
		}
		low := byte(r | 0x20)
		if low == 'k' || low == 's' {
			return 0, false
		}
		return low, true
	}
	return 0, false
}

// singleSafeTokenCharClass recognizes a character class matching exactly one
// safe ASCII digit or one safe case-folded ASCII letter pair ([aA], excluding
// k/K and s/S).
func singleSafeTokenCharClass(ranges []rune) (byte, bool) {
	if len(ranges) == 2 && ranges[0] == ranges[1] && ranges[0] >= '0' && ranges[0] <= '9' {
		return byte(ranges[0]), true
	}
	if len(ranges) == 4 &&
		ranges[0] == ranges[1] && ranges[2] == ranges[3] &&
		ranges[0] >= 'A' && ranges[0] <= 'Z' && ranges[2] == ranges[0]+32 {
		low := byte(ranges[2])
		if low == 'k' || low == 's' {
			return 0, false
		}
		return low, true
	}
	return 0, false
}
