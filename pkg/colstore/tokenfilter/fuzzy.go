package tokenfilter

import (
	"math/bits"
	"unicode/utf8"
)

// MaxFuzzyEdits is the most edits a pattern of Fuzzy allows.
const MaxFuzzyEdits = 2

// fuzzy is a word that a token is within a number of edits of. An edit
// puts in, takes out or replaces one character, or with swaps set
// exchanges two characters that stand next to each other, which a match
// then does not edit again.
type fuzzy struct {
	// word is the full lowered UTF-8 bytes of the target word, head the
	// lowered bytes that a token starts with (of headRunes runes), and tail
	// the runes of the rest of the word, which the rest of the token is
	// within edits of.
	word      []byte
	head      []byte
	headRunes int
	tail      []rune
	edits     int
	swaps     bool
	// ascii is set for a tail of ASCII, which the bytes of an ASCII token
	// are compared with as they stand.
	ascii bool
	// at holds, for a tail of at most 64 runes, the places of each of its
	// runes: those of an ASCII rune in low, of the i-th other one of wide
	// in high.
	low  [utf8.RuneSelf]uint64
	wide []rune
	high []uint64
	// set marks the runes of the tail, by setOf.
	set       uint64
	branches  []ProbeBranch
	branchArr [MaxFuzzyEdits + 1]ProbeBranch
	hashArr   [24]uint64
}

// Fuzzy matches where a token of a text starts with the first prefix
// characters of word and goes on within edits edits of the rest of it, in
// any letter case. An edit puts in, takes out or replaces a character, and
// with swaps it also exchanges two neighbours, as the restricted distance
// of Damerau and Levenshtein counts it. Edits above MaxFuzzyEdits count as
// that many.
func Fuzzy(word string, edits, prefix int, swaps bool) Pattern {
	lower := appendLower(nil, []byte(word))
	runes := []rune(string(lower))
	edits = min(max(edits, 0), MaxFuzzyEdits)
	prefix = min(max(prefix, 0), len(runes))
	if len(runes) == 0 {
		return Pattern{}
	}
	if edits == 0 {
		return Word(word).IgnoreCase()
	}
	f := &fuzzy{word: lower, head: []byte(string(runes[:prefix])), headRunes: prefix, tail: runes[prefix:], edits: edits, swaps: swaps, ascii: isASCII(lower)}
	for i, r := range f.tail {
		f.ascii = f.ascii && r < utf8.RuneSelf
		f.set |= setOf(r)
		if len(f.tail) > 64 {
			continue
		}
		if r < utf8.RuneSelf {
			f.low[r] |= 1 << i

			continue
		}
		k := 0
		for k < len(f.wide) && f.wide[k] != r {
			k++
		}
		if k == len(f.wide) {
			f.wide, f.high = append(f.wide, r), append(f.high, 0)
		}
		f.high[k] |= 1 << i
	}
	f.branches = buildFuzzyBranches(f)
	flag := 0
	if swaps {
		flag = 1
	}
	t := newTokenTest('f', string(lower), edits, prefix, flag)
	t.fuzzy, t.lower = f, !isASCII(lower)
	// An ASCII token has a byte for each character.
	t.shortest, t.longest = len(runes)-edits, len(runes)+edits
	// A token that passes starts with the head.
	if tokenRunes(string(f.head)) {
		t.anchorOn(string(f.head))
	}
	t.initWordPattern()

	return Pattern{token: t}
}

// buildFuzzyBranches partitions an ASCII token tail into edits+1 disjoint
// segments (separated by a 1-byte guard when adjacent transpositions are
// enabled). By the pigeonhole principle, any token within edits edit operations
// preserves at least one segment verbatim, so its 4-byte n-grams must appear.
func buildFuzzyBranches(f *fuzzy) []ProbeBranch {
	if f == nil || !f.ascii || f.edits <= 0 || !tokenRunes(string(f.word)) {
		return nil
	}
	tail := f.word[len(f.head):]
	parts := f.edits + 1
	if parts < 2 || parts > maxRegexpBranches {
		return nil
	}
	gap := 0
	if f.swaps {
		gap = 1
	}
	usable := len(tail) - f.edits*gap
	if usable < parts*MinNgramLen {
		return nil
	}
	baseLen := usable / parts
	extra := usable % parts
	var branches []ProbeBranch
	if parts <= len(f.branchArr) {
		branches = f.branchArr[:0]
	} else {
		branches = make([]ProbeBranch, 0, parts)
	}
	pool := f.hashArr[:]
	used := 0
	pos := 0
	for i := range parts {
		segLen := baseLen
		if i < extra {
			segLen++
		}
		seg := tail[pos : pos+segLen]
		pos += segLen + gap
		var mask ByteMask
		ngBase := pool[used:used]
		ngrams := appendDistinctNgrams(ngBase, seg, &mask, 0)
		if len(ngrams) == 0 {
			return nil
		}
		if len(ngrams) <= cap(ngBase) {
			used += len(ngrams)
			ngrams = ngrams[:len(ngrams):len(ngrams)]
		}
		chBase := pool[used:used]
		chars := mask.AppendHashes(chBase)
		if len(chars) <= cap(chBase) {
			used += len(chars)
			chars = chars[:len(chars):len(chars)]
		}
		branches = append(branches, ProbeBranch{
			Ngrams: ngrams,
			Chars:  chars,
		})
	}

	return branches
}

// setOf returns the bit that marks r in a set of runes: one of its own for
// each ASCII letter and digit, and one of the others, which several runes
// share, for any other rune.
func setOf(r rune) uint64 {
	if r < utf8.RuneSelf {
		return 1 << asciiSet[r]
	}

	return 1 << (36 + uint32(r)%28)
}

// asciiSet numbers the lowercase ASCII letters and the digits from 0.
var asciiSet = func() (t [utf8.RuneSelf]uint8) {
	for c := byte('a'); c <= 'z'; c++ {
		t[c] = c - 'a'
	}
	for c := byte('0'); c <= '9'; c++ {
		t[c] = 26 + c - '0'
	}

	return t
}()

// places returns the places of r in the tail.
func (f *fuzzy) places(r rune) uint64 {
	if r < utf8.RuneSelf {
		return f.low[r]
	}
	for k, w := range f.wide {
		if w == r {
			return f.high[k]
		}
	}

	return 0
}

// near reports whether token, one token of a text, starts with the head
// and goes on within the edits of the tail.
func (f *fuzzy) near(token []byte, s *tokenScratch) bool {
	// An edit changes the length by one rune, of one to four bytes.
	n := f.headRunes + len(f.tail)
	if len(token) < n-f.edits || len(token) > utf8.UTFMax*(n+f.edits) {
		return false
	}
	if f.ascii && isASCII(token) {
		if len(token) > n+f.edits || len(token) < len(f.head) {
			return false
		}
		for i, c := range f.head {
			if asciiFold[token[i]] != c {
				return false
			}
		}
		rest := token[len(f.head):]
		// Each edit puts at most one rune in the token that the tail does
		// not hold.
		var set uint64
		for _, c := range rest {
			set |= 1 << asciiSet[asciiFold[c]]
		}
		if bits.OnesCount64(set&^f.set) > f.edits {
			return false
		}
		if len(f.tail) > 64 {
			s.runes = s.runes[:0]
			for _, c := range rest {
				s.runes = append(s.runes, rune(asciiFold[c]))
			}

			return f.far(s.runes) <= f.edits
		}

		return f.distanceASCII(rest) <= f.edits
	}
	// The letters outside ASCII of a text that is not lowered are none of
	// the word's, whatever their case.
	s.runes = s.runes[:0]
	for i := 0; i < len(token); {
		if c := token[i]; c < utf8.RuneSelf {
			s.runes = append(s.runes, rune(asciiFold[c]))
			i++

			continue
		}
		r, size := utf8.DecodeRune(token[i:])
		s.runes = append(s.runes, r)
		i += size
	}
	if len(s.runes) < f.headRunes || string(s.runes[:f.headRunes]) != string(f.head) {
		return false
	}
	s.runes = s.runes[f.headRunes:]
	if n := len(s.runes) - len(f.tail); n > f.edits || -n > f.edits {
		return false
	}
	if len(f.tail) > 64 {
		return f.far(s.runes) <= f.edits
	}

	return f.distance(s.runes) <= f.edits
}

// The distances below come from the bit vectors of Hyyrö (2003), which
// hold a column of the table of distances as the differences between its
// cells: one step for each character of the text, whatever the length of
// the word.

// fuzzyState is a column of the table of distances between the tail and
// the text read so far.
type fuzzyState struct {
	vp, vn, d0, last uint64
	dist             int
}

func (f *fuzzy) start() fuzzyState {
	return fuzzyState{vp: ^uint64(0), dist: len(f.tail)}
}

// step moves the column past a character of the text that stands at the
// places pm of the tail.
func (f *fuzzy) step(c *fuzzyState, pm uint64) {
	top := uint64(1) << (len(f.tail) - 1)
	var swap uint64
	if f.swaps {
		swap = (^c.d0 & pm) << 1 & c.last
	}
	c.d0 = (pm&c.vp + c.vp) ^ c.vp | pm | c.vn | swap
	hp := c.vn | ^(c.d0 | c.vp)
	hn := c.d0 & c.vp
	if hp&top != 0 {
		c.dist++
	}
	if hn&top != 0 {
		c.dist--
	}
	hp = hp<<1 | 1
	c.vp = hn<<1 | ^(c.d0 | hp)
	c.vn = hp & c.d0
	c.last = pm
}

// distanceASCII returns the distance between the tail, of at most 64
// runes, and text, ASCII letters and digits in either case.
func (f *fuzzy) distanceASCII(text []byte) int {
	if len(f.tail) == 0 {
		return len(text)
	}
	c := f.start()
	for _, b := range text {
		f.step(&c, f.low[asciiFold[b]])
	}

	return c.dist
}

// distance returns the distance between the tail, of at most 64 runes, and
// text.
func (f *fuzzy) distance(text []rune) int {
	if len(f.tail) == 0 {
		return len(text)
	}
	c := f.start()
	for _, r := range text {
		f.step(&c, f.places(r))
	}

	return c.dist
}

// far returns the distance between the tail and text by the table of
// distances, row by row, for a tail longer than a bit vector.
func (f *fuzzy) far(text []rune) int {
	m := len(text)
	before, row, next := make([]int, m+1), make([]int, m+1), make([]int, m+1)
	for j := range row {
		row[j] = j
	}
	for i, a := range f.tail {
		next[0] = i + 1
		for j, b := range text {
			cost := 1
			if a == b {
				cost = 0
			}
			next[j+1] = min(row[j]+cost, row[j+1]+1, next[j]+1)
			if f.swaps && i > 0 && j > 0 && a == text[j-1] && f.tail[i-1] == b {
				next[j+1] = min(next[j+1], before[j-1]+1)
			}
		}
		before, row, next = row, next, before
	}

	return row[m]
}
