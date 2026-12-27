package tokenfilter

import (
	"bytes"
	"math"
	"slices"
	"sort"
	"sync"
	"unicode"
	"unicode/utf8"
)

// phrase is what a pattern of Phrase or PhrasePrefix matches: words that are
// tokens of a text one after another, or within slop moves of that.
//
// A text is searched for one word, the anchor, as a byte string, and only
// where that word stands are the tokens around it compared with the other
// words, so a search costs about what a search for the anchor does.
type phrase struct {
	words  []phraseWord
	slop   int
	prefix bool
	// lower is set for a phrase with no ASCII word. A word with a letter
	// outside ASCII has other bytes in another case, so the text is lowered
	// first and every word is then compared byte for byte.
	lower bool
	// anchor finds the word numbered at: the longest that bytes compare,
	// and the last word of a prefix phrase only when no other does.
	anchor Pattern
	at     int
	// wide is set when a word is compared by folding a token, whose ends
	// are then looked for in the text.
	wide bool
	// heads holds the first word of each list of positions that a match
	// with slop keeps, one list per distinct word; shared is set when one
	// token may be two words of the phrase, which a match gives one.
	heads  []int
	shared bool
	// before and after are the tokens on each side of an anchor that a
	// match with slop through it may take. They are zero for a slop that
	// makes them, with the anchor, more than nearTokens, and the whole text
	// is then read once.
	before, after int
}

// nearTokens is the most tokens around an anchor that a match with slop
// reads in place of the whole text. Anchors close to one another share
// tokens, each read once per anchor, so the bound keeps a text of many
// anchors from costing more than a small multiple of its length.
const nearTokens = 64

// phraseWord is one word of a phrase: the folded bytes of a token, as
// AppendFolded gives them.
type phraseWord struct {
	text []byte
	// mask is set for a word that bytes compare, with 0x20 under each
	// letter that matches either case. It is nil for a word with a letter
	// outside ASCII in a text that is not lowered, whose tokens are folded
	// to be compared.
	mask []byte
	// list numbers the list of positions of the word.
	list int
}

// Phrase matches the words of text, its runs of letters and digits, where
// they are tokens of a value one after another, in any letter case and
// whatever separates them there.
//
// With slop the words may stand out of place. Each word j of the phrase
// takes a token of its own, at position p(j) among the tokens of the value,
// and the value matches when the largest p(j)-j is at most slop more than
// the smallest, as a sloppy phrase of Lucene does: a word moved by one
// position costs 1, two neighbours in the other order cost 2.
//
// A token is a word of the phrase when a search for the word alone finds it
// (Word(w).IgnoreCase()), so a block holds a match only if it holds every
// word.
func Phrase(text string, slop int) Pattern { return newPhrase(text, slop, false) }

// PhrasePrefix is Phrase whose last word also matches a token that starts
// with it, as Prefix(w).IgnoreCase() does.
func PhrasePrefix(text string, slop int) Pattern { return newPhrase(text, slop, true) }

func newPhrase(text string, slop int, prefix bool) Pattern {
	tokens := splitTokens(nil, []byte(text))
	switch {
	case len(tokens) == 0:
		return Pattern{}
	case len(tokens) == 1 && prefix:
		return Prefix(string(tokens[0])).IgnoreCase()
	case len(tokens) == 1:
		return Word(string(tokens[0])).IgnoreCase()
	}
	ph := &phrase{
		words:  make([]phraseWord, len(tokens)),
		slop:   min(max(slop, 0), math.MaxInt32),
		prefix: prefix,
		lower:  true,
		at:     -1,
	}
	for j, t := range tokens {
		ph.words[j].text = AppendFolded(nil, appendLower(nil, t))
		ph.lower = ph.lower && !isASCII(ph.words[j].text)
	}
	last := len(tokens) - 1
	for j := range ph.words {
		w := &ph.words[j]
		if ph.lower || isASCII(w.text) {
			w.mask = make([]byte, len(w.text))
			for i, c := range w.text {
				if !ph.lower && c >= 'a' && c <= 'z' {
					w.mask[i] = 0x20
				}
			}
			// A whole word says more than the start of one.
			if (!prefix || j != last) && (ph.at < 0 || len(w.text) > len(ph.words[ph.at].text)) {
				ph.at = j
			}
		} else {
			ph.wide = true
		}
		w.list = len(ph.heads)
		if !prefix || j != last {
			if k := slices.IndexFunc(ph.words[:j], func(o phraseWord) bool { return bytes.Equal(o.text, w.text) }); k >= 0 {
				w.list, ph.shared = ph.words[k].list, true

				continue
			}
		}
		ph.heads = append(ph.heads, j)
	}
	if prefix {
		// A token that is a word of the phrase is the last word too when
		// that word starts it.
		for _, w := range ph.words[:last] {
			ph.shared = ph.shared || bytes.HasPrefix(w.text, ph.words[last].text)
		}
	}
	switch {
	case ph.at < 0:
		ph.at = last
		ph.anchor = Prefix(string(ph.words[last].text)).IgnoreCase()
	case ph.lower:
		ph.anchor = Word(string(ph.words[ph.at].text))
	default:
		ph.anchor = Word(string(ph.words[ph.at].text)).IgnoreCase()
	}
	// The word j of a match stands at most slop away from where the anchor
	// puts it, j-at tokens from the anchor.
	if ph.slop != 0 && len(tokens)+2*ph.slop <= nearTokens {
		ph.before, ph.after = ph.at+ph.slop, last-ph.at+ph.slop
	}

	return Pattern{phrase: ph}
}

// is reports whether token, one token of a text, is the word.
func (w *phraseWord) is(token []byte) bool {
	if w.mask != nil {
		return len(token) == len(w.text) && equalFold(token, w.text, w.mask)
	}

	return FoldsTo(token, w.text)
}

// starts reports whether token, one token of a text, starts with the word.
func (w *phraseWord) starts(token []byte) bool {
	if w.mask != nil {
		return len(token) >= len(w.text) && equalFold(token[:len(w.text)], w.text, w.mask)
	}

	return lowerStarts(token, w.text)
}

// lowerStarts reports whether text starts with word once its runes are
// lowered, as a pattern with a letter outside ASCII lowers what it searches.
func lowerStarts(text, word []byte) bool {
	var buf [utf8.UTFMax]byte
	for len(word) > 0 {
		if len(text) == 0 {
			return false
		}
		if c := text[0]; c < utf8.RuneSelf {
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			if c != word[0] {
				return false
			}
			text, word = text[1:], word[1:]

			continue
		}
		r, size := utf8.DecodeRune(text)
		if r == utf8.RuneError && size == 1 {
			return false
		}
		n := utf8.EncodeRune(buf[:], unicode.ToLower(r))
		if !bytes.HasPrefix(word, buf[:n]) {
			return false
		}
		text, word = text[size:], word[n:]
	}

	return true
}

// tokenStartAfter returns where the first token of text[i:] starts,
// len(text) when it holds none.
func tokenStartAfter(text []byte, i int) int {
	for i < len(text) {
		if c := text[i]; c < utf8.RuneSelf {
			if asciiFold[c] != 0 {
				return i
			}
			i++

			continue
		}
		r, size := utf8.DecodeRune(text[i:])
		if tokenRune(r) {
			return i
		}
		i += size
	}

	return i
}

// tokenEndBefore returns where the last token of text[:i] ends, 0 when it
// holds none.
func tokenEndBefore(text []byte, i int) int {
	for i > 0 {
		if c := text[i-1]; c < utf8.RuneSelf {
			if asciiFold[c] != 0 {
				return i
			}
			i--

			continue
		}
		r, size := utf8.DecodeLastRune(text[:i])
		if tokenRune(r) {
			return i
		}
		i -= size
	}

	return 0
}

// tokenEnd returns where the token that starts at i ends.
func tokenEnd(text []byte, i int) int {
	for i < len(text) {
		if c := text[i]; c < utf8.RuneSelf {
			if asciiFold[c] == 0 {
				return i
			}
			i++

			continue
		}
		r, size := utf8.DecodeRune(text[i:])
		if !tokenRune(r) {
			return i
		}
		i += size
	}

	return i
}

// tokenStart returns where the token that ends at i starts.
func tokenStart(text []byte, i int) int {
	for i > 0 {
		if c := text[i-1]; c < utf8.RuneSelf {
			if asciiFold[c] == 0 {
				return i
			}
			i--

			continue
		}
		r, size := utf8.DecodeLastRune(text[:i])
		if !tokenRune(r) {
			return i
		}
		i -= size
	}

	return 0
}

// fastTwo reports whether ph is a 2-word distinct-token sloppy phrase whose
// bounded window fits in nearTokens, eligible for register-only matching.
func (ph *phrase) fastTwo() bool {
	return len(ph.words) == 2 && !ph.shared && ph.before+ph.after != 0
}

// match reports whether text holds the phrase.
func (ph *phrase) match(text []byte) bool {
	return ph.matchWith(text, nil, nil)
}

// matchWith reports whether text holds the phrase, reusing optional caller
// scratch buffers when non-nil.
func (ph *phrase) matchWith(text []byte, low *[]byte, s *nearScratch) bool {
	if ph.lower {
		// Lowering keeps token runes token runes, so the tokens of the
		// lowered text are those of the original, lowered.
		if low == nil {
			low = lowered.Get().(*[]byte)
			defer lowered.Put(low)
		}
		*low = appendLower((*low)[:0], text)
		text = *low
	}
	var ownedNear *nearScratch
	if ph.slop != 0 && s == nil && !ph.fastTwo() {
		ownedNear = nearScratches.Get().(*nearScratch)
		s = ownedNear
		defer nearScratches.Put(ownedNear)
	}
	for at := 0; ; at++ {
		if at = ph.anchor.index(text, at); at < 0 {
			return false
		}
		if ph.slop != 0 {
			if found, final := ph.nearAnchor(text, at, s); found || final {
				return found
			}

			continue
		}
		if from, to, ok := ph.span(text, at); ok && ph.whole(text, from, to) {
			return true
		}
	}
}

// span returns the bytes text[from:to] that the words of the phrase take
// around the anchor found at text[at:], with separators and nothing else
// between one word and the next, and reports whether they are there. What
// adjoins the span is left to whole.
//
// It reads nothing outside the span but the separators next to it, so in
// a run of values it finds the span of a value that holds the phrase as it
// does in the value alone, unless a word is compared by its token, whose
// ends the bytes of the next value would move.
func (ph *phrase) span(text []byte, at int) (from, to int, ok bool) {
	from = at
	for j := ph.at - 1; j >= 0; j-- {
		end := tokenEndBefore(text, from)
		if end == 0 || end == from {
			return 0, 0, false
		}
		w := &ph.words[j]
		if w.mask == nil {
			if from = tokenStart(text, end); !FoldsTo(text[from:end], w.text) {
				return 0, 0, false
			}

			continue
		}
		if from = end - len(w.text); from < 0 || !equalFold(text[from:end], w.text, w.mask) {
			return 0, 0, false
		}
	}
	to = at + len(ph.words[ph.at].text)
	for j := ph.at + 1; j < len(ph.words); j++ {
		start := tokenStartAfter(text, to)
		if start == to || start == len(text) {
			return 0, 0, false
		}
		w := &ph.words[j]
		switch {
		case w.mask != nil:
			if to = start + len(w.text); to > len(text) || !equalFold(text[start:to], w.text, w.mask) {
				return 0, 0, false
			}
		case ph.prefix && j == len(ph.words)-1:
			return from, start, lowerStarts(text[start:], w.text)
		default:
			if to = tokenEnd(text, start); !FoldsTo(text[start:to], w.text) {
				return 0, 0, false
			}
		}
	}

	return from, to, true
}

// whole reports whether the span text[from:to] of the words of the phrase
// starts a token and, unless the last word is a prefix, ends one.
func (ph *phrase) whole(text []byte, from, to int) bool {
	return !tokenRuneBefore(text, from) && (ph.prefix || !tokenRuneAt(text, to))
}

// nearScratch holds what a match with slop reuses between texts: occ, the
// positions of the tokens that each list's word matches, ascending, at, the
// place in its list of each word of the phrase, and taken, the positions
// that words of the phrase were given.
type nearScratch struct {
	occ   [][]uint32
	at    []int
	taken []uint32
}

var nearScratches = sync.Pool{New: func() any { return new(nearScratch) }}

// nearTwoAnchor handles 2-word distinct-token sloppy phrases with zero
// allocations by stepping directly up to slop+1 tokens in the forward order
// direction and slop-1 tokens in the transposed direction around the anchor.
func (ph *phrase) nearTwoAnchor(text []byte, at int) bool {
	if !ph.anchor.bounded(text, at) {
		return false
	}
	anchorEnd := at + len(ph.words[ph.at].text)
	if ph.prefix && ph.at == 1 {
		anchorEnd = tokenEnd(text, at)
	}
	other := &ph.words[1-ph.at]
	otherPrefix := ph.prefix && ph.at == 0
	fwd, bwd := ph.slop+1, ph.slop-1
	if ph.at == 1 {
		fwd, bwd = ph.slop-1, ph.slop+1
	}
	for step, i := 0, tokenStartAfter(text, anchorEnd); step < fwd && i < len(text); step++ {
		end := tokenEnd(text, i)
		tok := text[i:end]
		if otherPrefix {
			if other.starts(tok) {
				return true
			}
		} else if other.is(tok) {
			return true
		}
		i = tokenStartAfter(text, end)
	}
	for step, end := 0, tokenEndBefore(text, at); step < bwd && end > 0; step++ {
		start := tokenStart(text, end)
		tok := text[start:end]
		if otherPrefix {
			if other.starts(tok) {
				return true
			}
		} else if other.is(tok) {
			return true
		}
		end = tokenEndBefore(text, start)
	}

	return false
}

// nearAnchor reports whether text holds the words of the phrase within its
// slop, in a match that takes the anchor found at text[at:], and whether
// that answers for every other anchor of the text too, as it does when it
// read the whole text.
func (ph *phrase) nearAnchor(text []byte, at int, s *nearScratch) (found, final bool) {
	if ph.fastTwo() {
		return ph.nearTwoAnchor(text, at), false
	}
	if ph.before+ph.after == 0 {
		return ph.near(text, math.MaxInt, s), true
	}
	if !ph.anchor.bounded(text, at) {
		return false, false
	}
	// The tokens that a match through this anchor may take start up to
	// before tokens back.
	tokens := ph.after + 1
	for n := 0; n < ph.before; n++ {
		end := tokenEndBefore(text, at)
		if end == 0 {
			break
		}
		at = tokenStart(text, end)
		tokens++
	}

	return ph.near(text[at:], tokens, s), false
}

// near reports whether the first limit tokens of text hold the words of
// the phrase within its slop.
func (ph *phrase) near(text []byte, limit int, s *nearScratch) bool {
	if s == nil {
		s = nearScratches.Get().(*nearScratch)
		defer nearScratches.Put(s)
	}
	if cap(s.occ) < len(ph.heads) {
		s.occ = make([][]uint32, len(ph.heads))
	}
	occ := s.occ[:len(ph.heads)]
	for l := range occ {
		occ[l] = occ[l][:0]
	}
	last := len(ph.words) - 1
	pos := uint32(0)
	for i := tokenStartAfter(text, 0); i < len(text) && int(pos) < limit; pos++ {
		end := tokenEnd(text, i)
		token := text[i:end]
		for l, j := range ph.heads {
			w := &ph.words[j]
			if (ph.prefix && j == last && w.starts(token)) || ((!ph.prefix || j != last) && w.is(token)) {
				occ[l] = append(occ[l], pos)
			}
		}
		i = tokenStartAfter(text, end)
	}
	for _, list := range occ {
		if len(list) == 0 {
			return false
		}
	}
	// Each word stands at a token of its list, the first one at the start.
	// The word whose token is the furthest back for its place in the phrase
	// sets the base, and when the others are within the slop of it the
	// phrase is found. If not, no later token of the others brings them
	// nearer to that base, so the word moves on to its next token.
	if cap(s.at) < len(ph.words) {
		s.at = make([]int, len(ph.words))
	} else {
		s.at = s.at[:len(ph.words)]
		clear(s.at)
	}
	for {
		base, far, behind := math.MaxInt, math.MinInt, 0
		for j := range ph.words {
			p := int(occ[ph.words[j].list][s.at[j]]) - j
			if p < base {
				base, behind = p, j
			}
			far = max(far, p)
		}
		if far-base <= ph.slop && (!ph.shared || ph.apart(occ, base, s)) {
			return true
		}
		if s.at[behind]++; s.at[behind] == len(occ[ph.words[behind].list]) {
			return false
		}
	}
}

// apart reports whether every word can take a token of its own within the
// slop of base: word j one at a position from base+j to base+j+slop.
//
// The last word of a prefix phrase may take a token of another word's list
// and need not match every token of it, so each token of its range is tried
// for it in turn, until the other words find theirs among the rest. A try
// in which no other word came upon that token fails for the others alone,
// and ends the search.
func (ph *phrase) apart(occ [][]uint32, base int, s *nearScratch) bool {
	n := len(ph.words)
	if !ph.prefix {
		s.taken = s.taken[:0]
		ok, _ := ph.place(occ, base, n, s)

		return ok
	}
	n--
	list, from := occ[ph.words[n].list], base+n
	for i := sort.Search(len(list), func(i int) bool { return int(list[i]) >= from }); i < len(list) && int(list[i]) <= from+ph.slop; i++ {
		s.taken = append(s.taken[:0], list[i])
		if ok, met := ph.place(occ, base, n, s); ok || !met {
			return ok
		}
	}

	return false
}

// place gives each of the first n words in turn the first token of its
// range that is not in s.taken, and reports whether every one got a token,
// and whether one came upon a token that s.taken held before.
//
// The words that share a list ask for ranges that begin and end later one
// after another, so the first free token for each in turn finds tokens for
// all of them whenever there are any.
func (ph *phrase) place(occ [][]uint32, base, n int, s *nearScratch) (ok, met bool) {
	held := len(s.taken)
	for j := 0; j < n; j++ {
		list := occ[ph.words[j].list]
		from := base + j
		i := sort.Search(len(list), func(i int) bool { return int(list[i]) >= from })
		for ; i < len(list); i++ {
			k := slices.Index(s.taken, list[i])
			if k < 0 {
				break
			}
			met = met || k < held
		}
		if i == len(list) || int(list[i]) > from+ph.slop {
			return false, met
		}
		s.taken = append(s.taken, list[i])
	}

	return true, met
}

// appendMatches appends to dst, in ascending order, every i for which the
// value data[offsets[i]:offsets[i+1]] holds the phrase. Where the text is
// not lowered it searches the values for the anchor as one run of bytes,
// and looks up the value of an anchor only once the words around it are
// there, when span can tell that in the run.
func (ph *phrase) appendMatches(dst, offsets []uint32, data []byte) []uint32 {
	n := len(offsets) - 1
	if n <= 0 {
		return dst
	}
	var near *nearScratch
	if ph.slop != 0 && !ph.fastTwo() {
		near = nearScratches.Get().(*nearScratch)
		defer nearScratches.Put(near)
	}
	if ph.lower {
		low := lowered.Get().(*[]byte)
		defer lowered.Put(low)
		for i := 0; i < n; i++ {
			if ph.matchWith(data[offsets[i]:offsets[i+1]], low, near) {
				dst = append(dst, uint32(i))
			}
		}

		return dst
	}
	data = data[:offsets[n]]
	inRun := ph.slop == 0 && !ph.wide
	for pos, entry := int(offsets[0]), 0; entry < n; {
		at := ph.anchor.index(data, pos)
		if at < 0 {
			break
		}
		pos = at + 1
		from, to, ok := 0, 0, false
		if inRun {
			if from, to, ok = ph.span(data, at); !ok {
				continue
			}
		}
		entry += sort.Search(n-entry-1, func(k int) bool { return int(offsets[entry+k+1]) > at })
		lo, hi := int(offsets[entry]), int(offsets[entry+1])
		// An anchor that runs past the end of its value is not in it.
		if at+len(ph.anchor.needle) > hi {
			continue
		}
		value := data[lo:hi]
		final := false
		switch {
		case ph.slop != 0:
			ok, final = ph.nearAnchor(value, at-lo, near)
		case inRun:
			ok = from >= lo && to <= hi && ph.whole(value, from-lo, to-lo)
		default:
			if from, to, ok = ph.span(value, at-lo); ok {
				ok = ph.whole(value, from, to)
			}
		}
		if ok {
			dst = append(dst, uint32(entry))
		} else if !final {
			// Another anchor of the value may have the words around it.
			continue
		}
		pos = hi
		entry++
	}

	return dst
}

// tokens returns the words of the phrase that every text holding it has as
// whole tokens, each once.
func (ph *phrase) tokens() [][]byte {
	tokens := make([][]byte, 0, len(ph.heads))
	for _, j := range ph.heads {
		if !ph.prefix || j != len(ph.words)-1 {
			tokens = append(tokens, ph.words[j].text)
		}
	}

	return tokens
}
