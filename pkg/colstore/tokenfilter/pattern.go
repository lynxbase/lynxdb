package tokenfilter

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"regexp"
	"slices"
	"sort"
	"sync"
	"unicode"
	"unicode/utf8"
	"unsafe"
)

// Pattern is a byte string searched in text, with its ends optionally
// required to fall on token boundaries, and with or without regard to
// letter case, or a regular expression, or a phrase of words, or a test
// that one token passes.
type Pattern struct {
	// phrase or token, when set, decides a match, and the fields below are
	// unused.
	phrase *phrase
	token  *tokenTest

	// re, when set, decides a match; the needle is then a string that
	// every match holds, or empty when the expression requires none. auto
	// answers for re faster where it can.
	re     *regexp.Regexp
	auto   *automaton
	reInfo *regexpInfo

	needle []byte
	// startInToken and endInToken say whether the needle's first and last
	// runes are token runes; only then does a boundary need a look outside.
	startInToken, endInToken bool
	wordStart, wordEnd       bool
	// fold marks a pattern that ignores case; its needle is lowercase, and
	// foldMask has 0x20 under each ASCII letter of an all-ASCII needle and
	// is nil for any other. foldA and foldB store the two rarest distinct
	// byte positions in needle[:min(len(needle), 256)] inside struct padding;
	// foldSkip marks when needle[foldA] is a rare non-letter byte suited to
	// adaptive bytes.IndexByte skipping.
	fold     bool
	foldA    uint8
	foldB    uint8
	foldSkip bool
	foldMask []byte
}

func newPattern(needle string, wordStart, wordEnd bool) Pattern {
	p := Pattern{needle: []byte(needle), wordStart: wordStart, wordEnd: wordEnd}
	p.startInToken = tokenRuneAt(p.needle, 0)
	p.endInToken = tokenRuneBefore(p.needle, len(p.needle))

	return p
}

// Word matches needle where no letter or digit adjoins it: a token, or a
// phrase of tokens with the separators between them.
func Word(needle string) Pattern { return newPattern(needle, true, true) }

// Prefix matches needle where a token starts with it.
func Prefix(needle string) Pattern { return newPattern(needle, true, false) }

// Substring matches needle anywhere.
func Substring(needle string) Pattern { return newPattern(needle, false, false) }

// ExactSubstring returns the raw byte needle of an exact-case, unanchored
// Substring pattern (not a phrase, token test, regex, or case-folded pattern),
// and reports whether p is one.
func (p Pattern) ExactSubstring() ([]byte, bool) {
	if p.phrase != nil || p.token != nil || p.re != nil || p.fold || p.wordStart || p.wordEnd || len(p.needle) == 0 {
		return nil, false
	}

	return p.needle, true
}

// IgnoreCase returns the pattern that matches without regard to letter
// case: an ASCII letter of the needle matches both of its cases, any other
// letter the runes with the same lowercase form.
// AppendKey appends bytes that two patterns share only when they match the
// same texts.
func (p Pattern) AppendKey(dst []byte) []byte {
	var flags byte
	if p.wordStart {
		flags |= 1
	}
	if p.wordEnd {
		flags |= 2
	}
	if p.fold {
		flags |= 4
	}
	source := ""
	if p.re != nil {
		flags |= 8
		source = p.re.String()
	}
	ph := p.phrase
	if ph != nil {
		flags |= 16
		if ph.prefix {
			flags |= 32
		}
	}
	if p.token != nil {
		flags |= 64
		source = string(p.token.key)
	}
	dst = binary.AppendUvarint(append(dst, flags), uint64(len(p.needle)))
	dst = binary.AppendUvarint(append(dst, p.needle...), uint64(len(source)))
	dst = append(dst, source...)
	if ph != nil {
		dst = binary.AppendUvarint(dst, uint64(ph.slop))
		dst = binary.AppendUvarint(dst, uint64(len(ph.words)))
		for _, w := range ph.words {
			dst = append(binary.AppendUvarint(dst, uint64(len(w.text))), w.text...)
		}
	}

	return dst
}

// Number returns the number that a pattern for a whole word of digits
// spells, which a search of every field also looks for among numbers.
func (p Pattern) Number() (n int64, ok bool) {
	if p.re != nil || !p.wordStart || !p.wordEnd || len(p.needle) == 0 || len(p.needle) > 18 {
		return 0, false
	}
	for _, c := range p.needle {
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int64(c-'0')
	}

	return n, true
}

func (p Pattern) IgnoreCase() Pattern {
	p.fold = true
	p.needle = appendLower(nil, p.needle)
	ascii := true
	for _, c := range p.needle {
		ascii = ascii && c < utf8.RuneSelf
	}
	if ascii {
		p.foldMask = make([]byte, len(p.needle))
		for i, c := range p.needle {
			if c >= 'a' && c <= 'z' {
				p.foldMask[i] = 0x20
			}
		}
		p.foldA, p.foldB, p.foldSkip = pickFoldPair(p.needle, p.foldMask)
	}

	return p
}

// foldSkipMinRarity is the minimum byteRarity score required for a non-letter
// anchor byte (mask == 0) to start on the adaptive bytes.IndexByte fast skip
// (includes digits '3'..'9', ':', '/', '=', '@', and rare punctuation while
// excluding spaces, quotes, commas, dots, hyphens, underscores, and '0'..'2').
const foldSkipMinRarity = 48

// pickFoldPair selects the two rarest distinct byte positions in
// needle[:min(len(needle), 256)] using byteRarity, breaking ties by wider
// byte separation |a - b|. The rarer position is returned in foldA (preferring
// mask == 0 on equal score); foldSkip is true when foldA is a rare non-letter
// byte suitable for adaptive bytes.IndexByte skipping.
func pickFoldPair(needle, mask []byte) (foldA, foldB uint8, foldSkip bool) {
	m := min(len(needle), 256)
	if m < 2 {
		return 0, 0, false
	}
	s1, s2 := -1, -1
	var first1, last1, first2, last2 int
	for i := 0; i < m; i++ {
		s := int(byteRarity[needle[i]])
		switch {
		case s > s1:
			s2, first2, last2 = s1, first1, last1
			s1, first1, last1 = s, i, i
		case s == s1:
			last1 = i
		case s > s2:
			s2, first2, last2 = s, i, i
		case s == s2:
			last2 = i
		}
	}
	var a, b int
	if first1 != last1 {
		a, b = first1, last1
		if mask[a] != 0 && mask[b] == 0 {
			a, b = b, a
		}
	} else {
		a = first1
		if a-first2 >= last2-a {
			b = first2
		} else {
			b = last2
		}
	}
	skip := mask[a] == 0 && byteRarity[needle[a]] >= foldSkipMinRarity

	return uint8(a), uint8(b), skip
}

// appendLower appends text with every rune in lowercase; bytes that are not
// valid UTF-8 are kept.
func appendLower(dst, text []byte) []byte {
	for i := 0; i < len(text); {
		c := text[i]
		if c < utf8.RuneSelf {
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			dst = append(dst, c)
			i++

			continue
		}
		r, size := utf8.DecodeRune(text[i:])
		if r == utf8.RuneError && size == 1 {
			dst = append(dst, c)
		} else {
			dst = utf8.AppendRune(dst, unicode.ToLower(r))
		}
		i += size
	}

	return dst
}

// index returns the first position at or after from where the needle occurs
// in text, or -1.
func (p Pattern) index(text []byte, from int) int {
	var i int
	if p.foldMask != nil {
		i = indexFoldPair(text[from:], p.needle, p.foldMask, p.foldA, p.foldB, p.foldSkip)
	} else {
		i = bytes.Index(text[from:], p.needle)
	}
	if i < 0 {
		return -1
	}

	return from + i
}

// indexFold returns the first position where needle, lowercase ASCII with
// mask marking its letters, occurs in text in any letter case, or -1.
func indexFold(text, needle, mask []byte) int {
	foldA, foldB, foldSkip := pickFoldPair(needle, mask)

	return indexFoldPair(text, needle, mask, foldA, foldB, foldSkip)
}

func indexFoldPair(text, needle, mask []byte, foldA, foldB uint8, foldSkip bool) int {
	n := len(needle)
	if n == 0 || n > len(text) {
		return -1
	}
	if n == 1 {
		if mask[0] == 0 {
			return bytes.IndexByte(text, needle[0])
		}

		return indexFold1(text, needle[0])
	}
	if foldSkip {
		return indexFoldSkip(text, needle, mask, foldA, foldB)
	}
	if pos, ok := indexFoldWide(text, needle, mask, foldA, foldB); ok {
		return pos
	}

	return indexFold2SWAR(text, needle, mask, foldA, foldB)
}

// indexFold1 finds the first byte in text matching lowercase ASCII letter c in
// either letter case.
func indexFold1(text []byte, c byte) int {
	if pos, ok := indexFold1Wide(text, c); ok {
		return pos
	}

	return indexFold1SWAR(text, c)
}

func indexFold1SWAR(text []byte, c byte) int {
	n := len(text)
	target := lowBits * uint64(c)
	base := unsafe.Pointer(unsafe.SliceData(text))
	i := 0
	for ; i+32 <= n; i += 32 {
		p := unsafe.Add(base, i)
		d0 := (binary.LittleEndian.Uint64((*[8]byte)(p)[:]) | fold20) ^ target
		h0 := (d0 - lowBits) &^ d0 & highBits
		d1 := (binary.LittleEndian.Uint64((*[8]byte)(unsafe.Add(p, 8))[:]) | fold20) ^ target
		h1 := (d1 - lowBits) &^ d1 & highBits
		d2 := (binary.LittleEndian.Uint64((*[8]byte)(unsafe.Add(p, 16))[:]) | fold20) ^ target
		h2 := (d2 - lowBits) &^ d2 & highBits
		d3 := (binary.LittleEndian.Uint64((*[8]byte)(unsafe.Add(p, 24))[:]) | fold20) ^ target
		h3 := (d3 - lowBits) &^ d3 & highBits
		if h0|h1|h2|h3 != 0 {
			if h0 != 0 {
				return i + bits.TrailingZeros64(h0)>>3
			}
			if h1 != 0 {
				return i + 8 + bits.TrailingZeros64(h1)>>3
			}
			if h2 != 0 {
				return i + 16 + bits.TrailingZeros64(h2)>>3
			}

			return i + 24 + bits.TrailingZeros64(h3)>>3
		}
	}
	for ; i+8 <= n; i += 8 {
		d := (binary.LittleEndian.Uint64((*[8]byte)(unsafe.Add(base, i))[:]) | fold20) ^ target
		if h := (d - lowBits) &^ d & highBits; h != 0 {
			return i + bits.TrailingZeros64(h)>>3
		}
	}
	for ; i < n; i++ {
		if text[i]|0x20 == c {
			return i
		}
	}

	return -1
}

// indexFoldSkip scans for a rare non-letter anchor byte via bytes.IndexByte,
// verifying the second anchor and full needle on hits, and adaptively cuts
// over to indexFold2 if false positives become dense.
func indexFoldSkip(text, needle, mask []byte, foldA, foldB uint8) int {
	n := len(needle)
	a, b := int(foldA), int(foldB)
	ca := needle[a]
	cb, mb := needle[b], mask[b]
	hay := text[a : len(text)-n+a+1]
	fails := 0
	off := 0
	for off < len(hay) {
		idx := bytes.IndexByte(hay[off:], ca)
		if idx < 0 {
			return -1
		}
		pos := off + idx
		if text[pos+b]|mb == cb && (n == 2 || equalFold(text[pos:pos+n], needle, mask)) {
			return pos
		}
		fails++
		off = pos + 1
		if fails >= 4+off>>5 {
			if off >= len(hay) {
				return -1
			}
			rel, ok := indexFoldWide(text[off:], needle, mask, foldA, foldB)
			if !ok {
				rel = indexFold2SWAR(text[off:], needle, mask, foldA, foldB)
			}
			if rel >= 0 {
				return off + rel
			}

			return -1
		}
	}

	return -1
}

// indexFold2SWAR is the 4x-unrolled bounds-check-free SWAR rare-pair scanner
// used on scalar builds, short slices, and pre-AVX/GODEBUG=simd=0 fallbacks.
func indexFold2SWAR(text, needle, mask []byte, foldA, foldB uint8) int {
	n := len(needle)
	limit := len(text) - n + 1
	a, b := int(foldA), int(foldB)
	na, nb := lowBits*uint64(needle[a]), lowBits*uint64(needle[b])
	ma, mb := lowBits*uint64(mask[a]), lowBits*uint64(mask[b])
	base := unsafe.Pointer(unsafe.SliceData(text))
	baseA := unsafe.Add(base, a)
	baseB := unsafe.Add(base, b)
	i := 0
	for ; i+32 <= limit; i += 32 {
		pA := unsafe.Add(baseA, i)
		pB := unsafe.Add(baseB, i)

		d0 := ((binary.LittleEndian.Uint64((*[8]byte)(pA)[:]) | ma) ^ na) |
			((binary.LittleEndian.Uint64((*[8]byte)(pB)[:]) | mb) ^ nb)
		h0 := (d0 - lowBits) &^ d0 & highBits

		d1 := ((binary.LittleEndian.Uint64((*[8]byte)(unsafe.Add(pA, 8))[:]) | ma) ^ na) |
			((binary.LittleEndian.Uint64((*[8]byte)(unsafe.Add(pB, 8))[:]) | mb) ^ nb)
		h1 := (d1 - lowBits) &^ d1 & highBits

		d2 := ((binary.LittleEndian.Uint64((*[8]byte)(unsafe.Add(pA, 16))[:]) | ma) ^ na) |
			((binary.LittleEndian.Uint64((*[8]byte)(unsafe.Add(pB, 16))[:]) | mb) ^ nb)
		h2 := (d2 - lowBits) &^ d2 & highBits

		d3 := ((binary.LittleEndian.Uint64((*[8]byte)(unsafe.Add(pA, 24))[:]) | ma) ^ na) |
			((binary.LittleEndian.Uint64((*[8]byte)(unsafe.Add(pB, 24))[:]) | mb) ^ nb)
		h3 := (d3 - lowBits) &^ d3 & highBits

		if h0|h1|h2|h3 != 0 {
			for ; h0 != 0; h0 &= h0 - 1 {
				at := i + bits.TrailingZeros64(h0)>>3
				if n == 2 || equalFold(text[at:at+n], needle, mask) {
					return at
				}
			}
			for ; h1 != 0; h1 &= h1 - 1 {
				at := i + 8 + bits.TrailingZeros64(h1)>>3
				if n == 2 || equalFold(text[at:at+n], needle, mask) {
					return at
				}
			}
			for ; h2 != 0; h2 &= h2 - 1 {
				at := i + 16 + bits.TrailingZeros64(h2)>>3
				if n == 2 || equalFold(text[at:at+n], needle, mask) {
					return at
				}
			}
			for ; h3 != 0; h3 &= h3 - 1 {
				at := i + 24 + bits.TrailingZeros64(h3)>>3
				if n == 2 || equalFold(text[at:at+n], needle, mask) {
					return at
				}
			}
		}
	}
	for ; i+8 <= limit; i += 8 {
		d := ((binary.LittleEndian.Uint64((*[8]byte)(unsafe.Add(baseA, i))[:]) | ma) ^ na) |
			((binary.LittleEndian.Uint64((*[8]byte)(unsafe.Add(baseB, i))[:]) | mb) ^ nb)
		for found := (d - lowBits) &^ d & highBits; found != 0; found &= found - 1 {
			at := i + bits.TrailingZeros64(found)>>3
			if n == 2 || equalFold(text[at:at+n], needle, mask) {
				return at
			}
		}
	}
	ca, cb := needle[a], needle[b]
	fa, fb := mask[a], mask[b]
	for ; i < limit; i++ {
		if text[i+a]|fa == ca && text[i+b]|fb == cb && (n == 2 || equalFold(text[i:i+n], needle, mask)) {
			return i
		}
	}

	return -1
}

// equalFold reports whether text equals needle once the bits under mask are
// set, which lowers ASCII capitals at the needle's letters and nothing else.
// Kept within the compiler's inline budget (cost <= 80) so hot verifiers
// (verifyNEON16, verifyAnyAt, indexFoldAVX*) inline it directly.
func equalFold(text, needle, mask []byte) bool {
	i := 0
	for ; i+8 <= len(needle); i += 8 {
		if binary.LittleEndian.Uint64(text[i:])|binary.LittleEndian.Uint64(mask[i:]) != binary.LittleEndian.Uint64(needle[i:]) {
			return false
		}
	}
	for ; i < len(needle); i++ {
		if text[i]|mask[i] != needle[i] {
			return false
		}
	}

	return true
}

// lowered holds the buffers that matching a needle with letters outside
// ASCII lowers text into.
var lowered = sync.Pool{New: func() any { return new([]byte) }}

func tokenRune(r rune) bool {
	return r != utf8.RuneError && (unicode.IsLetter(r) || unicode.IsDigit(r))
}

// IsTokenRune reports whether r is part of a token and not a separator.
func IsTokenRune(r rune) bool { return tokenRune(r) }

func tokenRuneAt(text []byte, i int) bool {
	if i >= len(text) {
		return false
	}
	if c := text[i]; c < utf8.RuneSelf {
		return asciiFold[c] != 0
	}
	r, _ := utf8.DecodeRune(text[i:])

	return tokenRune(r)
}

func tokenRuneBefore(text []byte, i int) bool {
	if i <= 0 {
		return false
	}
	if c := text[i-1]; c < utf8.RuneSelf {
		return asciiFold[c] != 0
	}
	r, _ := utf8.DecodeLastRune(text[:i])

	return tokenRune(r)
}

// bounded reports whether the needle found at text[at:] meets the pattern's
// boundary rules.
func (p *Pattern) bounded(text []byte, at int) bool {
	if p.wordStart && p.startInToken && tokenRuneBefore(text, at) {
		return false
	}

	return !p.wordEnd || !p.endInToken || !tokenRuneAt(text, at+len(p.needle))
}

// Matcher holds per-goroutine scratch for repeated Pattern.Match calls without
// touching sync.Pool on every value. Acquire with Pattern.Matcher and release
// with Close when the batch ends.
type Matcher struct {
	p       Pattern
	st      *states
	lowered *[]byte
	near    *nearScratch
}

// Matcher returns a reusable matcher for repeated evaluations of p on one
// goroutine. Call Close when finished to return pooled state.
func (p Pattern) Matcher() Matcher {
	m := Matcher{p: p}
	if p.re != nil {
		m.st = p.states()
	} else if p.phrase != nil {
		if p.phrase.lower {
			m.lowered = lowered.Get().(*[]byte)
		}
		if p.phrase.slop != 0 && !p.phrase.fastTwo() {
			m.near = nearScratches.Get().(*nearScratch)
		}
	} else if p.token == nil && p.fold && p.foldMask == nil {
		m.lowered = lowered.Get().(*[]byte)
	}

	return m
}

// Close releases any pooled scratch held by m.
func (m *Matcher) Close() {
	if m.st != nil {
		m.p.release(m.st)
		m.st = nil
	}
	if m.lowered != nil {
		lowered.Put(m.lowered)
		m.lowered = nil
	}
	if m.near != nil {
		nearScratches.Put(m.near)
		m.near = nil
	}
}

// Match reports whether text holds the pattern, reusing m's scratch state.
func (m *Matcher) Match(text []byte) bool {
	p := &m.p
	if p.phrase != nil {
		return p.phrase.matchWith(text, m.lowered, m.near)
	}
	if p.token != nil {
		return p.token.match(text)
	}
	if p.re != nil {
		if len(p.needle) != 0 && p.index(text, 0) < 0 {
			return false
		}

		return p.matchRegexp(m.st, text)
	}
	if len(p.needle) == 0 {
		return false
	}
	if m.lowered != nil {
		*m.lowered = appendLower((*m.lowered)[:0], text)
		text = *m.lowered
	}
	for pos := 0; ; pos++ {
		if pos = p.index(text, pos); pos < 0 {
			return false
		}
		if p.bounded(text, pos) {
			return true
		}
	}
}

// Match reports whether text holds the pattern.
func (p Pattern) Match(text []byte) bool {
	if p.phrase != nil {
		return p.phrase.match(text)
	}
	if p.token != nil {
		return p.token.match(text)
	}
	if p.re != nil {
		if len(p.needle) != 0 && p.index(text, 0) < 0 {
			return false
		}
		c := p.states()
		defer p.release(c)

		return p.matchRegexp(c, text)
	}
	if len(p.needle) == 0 {
		return false
	}
	if p.fold && p.foldMask == nil {
		// Lowering keeps token runes token runes, so boundaries hold in
		// the lowered text as they do in the original.
		buf := lowered.Get().(*[]byte)
		defer lowered.Put(buf)
		*buf = appendLower((*buf)[:0], text)
		text = *buf
	}
	for pos := 0; ; pos++ {
		if pos = p.index(text, pos); pos < 0 {
			return false
		}
		if p.bounded(text, pos) {
			return true
		}
	}
}

// AppendMatches appends to dst, in ascending order, every i for which the
// value data[offsets[i]:offsets[i+1]] holds the pattern. It searches the
// values as one run of bytes, so its cost follows their total size and not
// their number.
func (p Pattern) AppendMatches(dst, offsets []uint32, data []byte) []uint32 {
	n := len(offsets) - 1
	if p.phrase != nil {
		return p.phrase.appendMatches(dst, offsets, data)
	}
	if p.token != nil {
		return p.token.appendMatches(dst, offsets, data)
	}
	if p.re != nil {
		return p.appendRegexpMatches(dst, offsets, data)
	}
	if n <= 0 || len(p.needle) == 0 {
		return dst
	}
	if p.fold && p.foldMask == nil {
		for i := 0; i < n; i++ {
			if p.Match(data[offsets[i]:offsets[i+1]]) {
				dst = append(dst, uint32(i))
			}
		}

		return dst
	}
	end := int(offsets[n])
	buf := data[:end]
	needle := p.needle
	nlen := len(needle)
	checkBounds := (p.wordStart && p.startInToken) || (p.wordEnd && p.endInToken)
	if mask := p.foldMask; mask != nil {
		if !p.foldSkip && nlen >= 2 {
			if out, ok := p.appendMatchesFoldWide(dst, offsets, data, n, checkBounds); ok {
				return out
			}
		}
		foldA, foldB, foldSkip := p.foldA, p.foldB, p.foldSkip
		for pos, entry := int(offsets[0]), 0; entry < n; {
			rel := indexFoldPair(buf[pos:], needle, mask, foldA, foldB, foldSkip)
			if rel < 0 {
				break
			}
			at := pos + rel
			entry = advanceEntry(offsets, entry, n, at)
			lo, hi := int(offsets[entry]), int(offsets[entry+1])
			// A needle that runs past the end of its value is no match.
			if at+nlen <= hi && (!checkBounds || p.bounded(data[lo:hi], at-lo)) {
				dst = append(dst, uint32(entry))
				pos = hi
				entry++

				continue
			}
			pos = at + 1
		}

		return dst
	}
	for pos, entry := int(offsets[0]), 0; entry < n; {
		rel := bytes.Index(buf[pos:], needle)
		if rel < 0 {
			break
		}
		at := pos + rel
		entry = advanceEntry(offsets, entry, n, at)
		lo, hi := int(offsets[entry]), int(offsets[entry+1])
		// A needle that runs past the end of its value is no match.
		if at+nlen <= hi && (!checkBounds || p.bounded(data[lo:hi], at-lo)) {
			dst = append(dst, uint32(entry))
			pos = hi
			entry++

			continue
		}
		pos = at + 1
	}

	return dst
}

// Tokens appends the hashes of the tokens that every text holding the
// pattern has, which a block's filter can rule out, longest token first.
func (p Pattern) Tokens(dst []uint64) []uint64 {
	return appendLongestFirst(dst, p.tokens())
}

// PrefixHashes appends the MinPrefixLen-byte prefix hashes required by any
// text holding p, which a token filter carrying prefix hashes can rule out.
func (p Pattern) PrefixHashes(dst []uint64) []uint64 {
	if p.phrase != nil {
		if p.phrase.prefix && len(p.phrase.words) > 0 {
			if last := p.phrase.words[len(p.phrase.words)-1].text; len(last) >= MinPrefixLen {
				dst = append(dst, PrefixHash(last))
			}
		}

		return dst
	}
	if p.token != nil {
		if p.token.glob != nil {
			pat := p.token.glob.pat
			end := bytes.IndexAny(pat, "*?")
			if end < 0 {
				end = len(pat)
			}
			if end >= MinPrefixLen {
				dst = append(dst, PrefixHash(pat[:end]))
			}
		}

		return dst
	}
	if p.re != nil {
		if p.reInfo != nil && len(p.reInfo.prefixes) > 0 {
			return append(dst, p.reInfo.prefixes...)
		}

		return dst
	}
	if !p.endInToken || p.wordEnd || pieceAfter(p.needle) != 0 {
		return dst
	}
	tokens := splitTokens(nil, p.needle)
	if len(tokens) == 0 {
		return dst
	}
	last := tokens[len(tokens)-1]
	if len(tokens) == 1 && (!p.wordStart || !p.startInToken || pieceBefore(p.needle) != 0) {
		return dst
	}
	if !p.fold {
		for i := 0; i < len(last); {
			r, sz := utf8.DecodeRune(last[i:])
			if foldsToASCII(r) {
				return dst
			}
			i += sz
		}
		last = appendLower(nil, last)
	} else if p.foldMask == nil && len(tokens) > 1 && isASCII(last) && bytes.ContainsAny(last, "ik") {
		return dst
	}
	if len(last) >= MinPrefixLen {
		dst = append(dst, PrefixHash(last))
	}

	return dst
}

// oneToken reports whether a text holds the pattern exactly when it holds
// one token, the pattern's own: whether it is a whole word of one token that
// ignores case.
func (p Pattern) oneToken() bool {
	if p.re != nil || p.phrase != nil || p.token != nil || !p.fold || !p.wordStart || !p.wordEnd ||
		!p.startInToken || !p.endInToken || !utf8.Valid(p.needle) {
		return false
	}
	if tokens := splitTokens(nil, p.needle); len(tokens) != 1 || len(tokens[0]) != len(p.needle) {
		return false
	}

	return len(AppendHashes(nil, p.needle)) == 1
}

// onePrefix reports whether a text holds the pattern exactly when one of its
// tokens starts with the pattern's single token, ignoring case.
func (p Pattern) onePrefix() bool {
	if p.re != nil || p.phrase != nil || p.token != nil || !p.fold || !p.wordStart || p.wordEnd ||
		!p.startInToken || !p.endInToken || !utf8.Valid(p.needle) {
		return false
	}
	if tokens := splitTokens(nil, p.needle); len(tokens) != 1 || len(tokens[0]) != len(p.needle) {
		return false
	}

	return len(AppendHashes(nil, p.needle)) == 1
}

// LongestToken returns the length in bytes of the longest token that
// Tokens reports, 0 when it reports none.
func (p Pattern) LongestToken() int {
	n := 0
	for _, t := range p.tokens() {
		n = max(n, len(t))
	}

	return n
}

// tokens returns the tokens of the needle that every text holding the
// pattern has.
func (p Pattern) tokens() [][]byte {
	if p.phrase != nil {
		return p.phrase.tokens()
	}
	if p.re != nil && p.reInfo != nil && len(p.reInfo.tokens) > 0 {
		return slices.Clone(p.reInfo.tokens)
	}
	tokens := splitTokens(nil, p.needle)
	// A token at an end of the needle may be a piece of a longer one.
	if p.endInToken && !p.wordEnd && len(tokens) > 0 {
		tokens = tokens[:len(tokens)-1]
	}
	if p.startInToken && !p.wordStart && len(tokens) > 0 {
		tokens = tokens[1:]
	}
	// Bytes at an end of the needle that are a piece of a rune may join
	// the bytes of the text beside it into a letter, which lengthens the
	// token next to them there.
	if n := pieceBefore(p.needle); n > 0 && len(tokens) > 0 && cap(p.needle)-cap(tokens[0]) == n {
		tokens = tokens[1:]
	}
	if n := pieceAfter(p.needle); n > 0 && len(tokens) > 0 {
		last := tokens[len(tokens)-1]
		if cap(p.needle)-cap(last)+len(last) == len(p.needle)-n {
			tokens = tokens[:len(tokens)-1]
		}
	}
	if p.fold && p.foldMask == nil {
		// A needle with a letter outside ASCII matches lowered text, in
		// which U+0130 and U+212A are an i and a k; a token of the text
		// that is ASCII apart from them keeps them, so an ASCII token of
		// the needle with an i or a k may be missing from the text.
		tokens = slices.DeleteFunc(tokens, func(t []byte) bool {
			return isASCII(t) && bytes.ContainsAny(t, "ik")
		})
	}

	return tokens
}

// pieceBefore returns the continuation bytes that b starts with, the end of
// a rune whose start would lie before b.
func pieceBefore(b []byte) int {
	n := 0
	for n < len(b) && n < utf8.UTFMax-1 && b[n]&0xC0 == 0x80 {
		n++
	}

	return n
}

// pieceAfter returns the bytes that b ends with that start a rune and do not
// finish it.
func pieceAfter(b []byte) int {
	for k := 1; k < utf8.UTFMax && k <= len(b); k++ {
		c := b[len(b)-k]
		if c&0xC0 == 0x80 {
			continue
		}
		if c >= 0xC2 && c <= 0xF4 && !utf8.FullRune(b[len(b)-k:]) {
			return k
		}

		return 0
	}

	return 0
}

func isASCII(b []byte) bool {
	for _, c := range b {
		if c >= utf8.RuneSelf {
			return false
		}
	}

	return true
}

// AppendHashesLongestFirst appends the hash of every token of text, the
// longest token first: a long token is in fewer blocks than a short one, so
// filters probed in this order rule a block out with fewer probes.
func AppendHashesLongestFirst(dst []uint64, text []byte) []uint64 {
	return appendLongestFirst(dst, splitTokens(nil, text))
}

// splitTokens appends the tokens of text, in order, as AppendHashes sees
// them.
func splitTokens(dst [][]byte, text []byte) [][]byte {
	start := -1
	for i := 0; i < len(text); {
		size := 1
		isToken := false
		if c := text[i]; c < utf8.RuneSelf {
			isToken = asciiFold[c] != 0
		} else {
			var r rune
			r, size = utf8.DecodeRune(text[i:])
			isToken = tokenRune(r)
		}
		switch {
		case isToken && start < 0:
			start = i
		case !isToken && start >= 0:
			dst = append(dst, text[start:i])
			start = -1
		}
		i += size
	}
	if start >= 0 {
		dst = append(dst, text[start:])
	}

	return dst
}

func appendLongestFirst(dst []uint64, tokens [][]byte) []uint64 {
	sort.SliceStable(tokens, func(i, j int) bool { return len(tokens[i]) > len(tokens[j]) })
	for _, token := range tokens {
		dst = AppendHashes(dst, token)
	}

	return dst
}
