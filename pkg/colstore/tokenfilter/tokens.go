// Package tokenfilter splits text into case-folded search tokens and tests
// whether a block may contain one, using a filter of the hashes of its
// tokens.
package tokenfilter

import (
	"encoding/binary"
	"math/bits"
	"sync"
	"sync/atomic"
	"unicode"
	"unicode/utf8"
)

// A token is a maximal run of letters and digits, hashed over its case-folded
// UTF-8 bytes in little-endian 8-byte words: h = seed, h = mum(h ^ word) for
// every full word, then once more for the zero-padded remainder, which cannot
// collide with content because token bytes are never zero.
//
// Folding follows the matcher (Pattern.IgnoreCase), so that a token's hash is
// among a text's hashes exactly when the word matches it. Every rune folds to
// its simple lowercase form, except U+0130 (İ) and U+212A (the Kelvin sign),
// whose lowercase forms are the ASCII i and k: the matcher folds them only for
// a needle that holds a letter outside ASCII, so they fold only in a token
// that keeps a letter outside ASCII once folded, and otherwise stay as they are.
const (
	hashSeed = 14695981039346656037
	hashMul  = 0x9e3779b97f4a7c15

	// MinPrefixLen is the shortest folded token prefix in bytes indexed in a
	// token filter.
	MinPrefixLen = 4

	// MinNgramLen is the shortest canonical folded token substring in bytes
	// indexed in an n-gram filter.
	MinNgramLen = 4

	prefix4Seed = 0x517cc1b727220a95
	ngram4Seed  = 0x94d049bb133111eb
	charSeed    = 0xd6e8feb86659fd93
	numberSeed  = 0x2545f4914f6cdd1d
	numberMul   = 0xbf58476d1ce4e5b9

	lowBits  = 0x0101010101010101
	highBits = 0x8080808080808080
)

// PrefixHash returns the filter hash for the first MinPrefixLen folded bytes
// of prefix, or 0 if prefix is shorter than MinPrefixLen.
func PrefixHash(prefix []byte) uint64 {
	if len(prefix) < MinPrefixLen {
		return 0
	}

	return prefix4Hash(uint64(binary.LittleEndian.Uint32(prefix)))
}

// PrefixHashWord returns the filter hash for the first MinPrefixLen folded
// bytes stored in the low 32 bits of head (little-endian).
func PrefixHashWord(head uint64) uint64 {
	return prefix4Hash(uint64(uint32(head)))
}

func prefix4Hash(first4 uint64) uint64 {
	return mum(prefix4Seed^first4, hashMul)
}

// NumberHash returns the filter hash for a non-negative integer value.
func NumberHash(n uint64) uint64 {
	return mum(mum(numberSeed^n, hashMul), numberMul)
}

// mum folds the 128-bit product of a and b into 64 bits.
func mum(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)

	return hi ^ lo
}

// ge sets the high bit of every byte of an ASCII word that is at least n;
// forcing the high bits on first keeps each borrow inside its own byte.
func ge(x, n uint64) uint64 {
	return ((x | highBits) - lowBits*n) & highBits
}

// asciiFold maps an ASCII byte to its lowercase form, or 0 for a separator.
var asciiFold = func() (t [utf8.RuneSelf]byte) {
	for c := byte('0'); c <= '9'; c++ {
		t[c] = c
	}
	for c := byte('a'); c <= 'z'; c++ {
		t[c] = c
		t[c-'a'+'A'] = c
	}

	return t
}()

// A fold entry packs a rune's case-folded UTF-8 bytes, first byte lowest,
// under their count in the next byte; zero marks a separator. foldASCII marks
// the entries of the two runes that fold to ASCII only in some tokens. The
// tables of entries are built from unicode.ToLower, fold2 as the program
// starts and fold3 when it first meets a rune of three bytes, so they follow
// the Unicode tables of the Go release that built it, as a query's
// lowercasing does.
const (
	foldBytes = 0x00FFFFFF
	foldShift = 24
	foldCount = 0x7
	foldASCII = 1 << 31
)

// foldsToASCII reports whether a rune outside ASCII has an ASCII lowercase
// form: U+0130 and U+212A, the only two.
func foldsToASCII(r rune) bool { return r == 0x130 || r == 0x212A }

func packFold(r rune) uint32 {
	if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
		return 0
	}
	var buf [utf8.UTFMax]byte
	n := utf8.EncodeRune(buf[:], unicode.ToLower(r))
	if n > 3 {
		return 0
	}
	e := uint32(buf[0]) | uint32(buf[1])<<8 | uint32(buf[2])<<16 | uint32(n)<<foldShift
	if foldsToASCII(r) {
		e |= foldASCII
	}

	return e
}

// fold2 covers the runes encoded in two bytes: Latin supplements, Greek,
// Cyrillic, Armenian, Hebrew and Arabic.
var fold2 = func() (t [1 << 11]uint32) {
	for r := rune(utf8.RuneSelf); r < 1<<11; r++ {
		t[r] = packFold(r)
	}

	return t
}()

// fold3 covers the rest of the basic multilingual plane and is built on the
// first three-byte rune, since most log text never has one.
var (
	fold3     atomic.Pointer[[1 << 16]uint32]
	fold3Once sync.Once
)

func loadFold3() *[1 << 16]uint32 {
	if t := fold3.Load(); t != nil {
		return t
	}
	fold3Once.Do(func() {
		t := new([1 << 16]uint32)
		for r := rune(1 << 11); r < 1<<16; r++ {
			if r < 0xD800 || r > 0xDFFF {
				t[r] = packFold(r)
			}
		}
		fold3.Store(t)
	})

	return fold3.Load()
}

// loadTail returns the last rem bytes of text, rem between 1 and 8, as a
// zero-padded word.
func loadTail(text []byte, rem int) uint64 {
	if len(text) >= 8 {
		return binary.LittleEndian.Uint64(text[len(text)-8:]) >> (8 * uint(8-rem))
	}
	p := text[len(text)-rem:]
	switch {
	case rem >= 4:
		return uint64(binary.LittleEndian.Uint32(p)) | uint64(binary.LittleEndian.Uint32(p[rem-4:]))<<(8*uint(rem-4))
	case rem >= 2:
		return uint64(binary.LittleEndian.Uint16(p)) | uint64(binary.LittleEndian.Uint16(p[rem-2:]))<<(8*uint(rem-2))
	}

	return uint64(p[0])
}

// HashSingleASCIIToken hashes a non-empty string known to consist solely of
// ASCII token bytes ([0-9a-zA-Z]), returning its folded token hash and
// optional MinPrefixLen-byte prefix hash identically to AppendHashesWithPrefixes.
func HashSingleASCIIToken(text []byte) (tokHash, prefixHash uint64, hasPrefix bool) {
	if len(text) == 0 {
		return 0, 0, false
	}
	var h uint64 = hashSeed
	i := 0
	if len(text) >= 8 {
		w := foldWord(binary.LittleEndian.Uint64(text))
		prefixHash = prefix4Hash(uint64(uint32(w)))
		hasPrefix = true
		h = mum(h^w, hashMul)
		i = 8
		for ; i+8 <= len(text); i += 8 {
			w = foldWord(binary.LittleEndian.Uint64(text[i:]))
			h = mum(h^w, hashMul)
		}
	}
	var acc uint64
	if rem := len(text) - i; rem > 0 {
		acc = foldWord(loadTail(text[i:], rem))
		if i == 0 && rem >= MinPrefixLen {
			prefixHash = prefix4Hash(uint64(uint32(acc)))
			hasPrefix = true
		}
	}
	tokHash = mum(h^acc, hashMul)

	return tokHash, prefixHash, hasPrefix
}

// AppendHashes appends the hash of every token of text to dst.
func AppendHashes(dst []uint64, text []byte) []uint64 { return appendHashes(dst, text, nil, false) }

// AppendHashesWithPrefixes appends the hash of every token of text to dst,
// together with the MinPrefixLen-byte prefix hash of every token whose folded
// form is at least MinPrefixLen bytes long.
func AppendHashesWithPrefixes(dst []uint64, text []byte) []uint64 {
	return appendHashes(dst, text, nil, true)
}

// AppendHashesSpans is AppendHashes that also appends to spans the start
// and the end of each token in text, a pair for each hash.
func AppendHashesSpans(dst []uint64, spans []uint32, text []byte) ([]uint64, []uint32) {
	sp := spanSink{out: spans}
	dst = appendHashes(dst, text, &sp, false)

	return dst, sp.out
}

// spanSink collects the spans of tokens as they are hashed: from is where
// the token in progress starts.
type spanSink struct {
	out  []uint32
	from int
}

// end closes the token in progress at to.
func (sp *spanSink) end(to int) { sp.out = append(sp.out, uint32(sp.from), uint32(to)) }

// appendHashes is AppendHashes, keeping the spans of the tokens in sp when
// it is not nil and emitting MinPrefixLen-byte prefix hashes when withPrefix
// is set.
func appendHashes(dst []uint64, text []byte, sp *spanSink, withPrefix bool) []uint64 {
	// The token in progress: h has absorbed its full words, acc holds the
	// n%8 bytes after them. While n < 8, acc holds the token's first n folded
	// bytes in little-endian order, so emitting the 4-byte prefix hash on the
	// first 8-byte flush (n < 8) or at token end (4 <= n < 8) captures every
	// token of length >= 4 exactly once.
	var (
		h      uint64 = hashSeed
		acc    uint64
		n      uint
		marked bool
	)
	start, spanStart := len(dst), 0
	if sp != nil {
		spanStart = len(sp.out)
	}
	// A short value that is a single token, such as a level or a status
	// code, needs no scanning.
	if len(text) > 0 && len(text) < 8 {
		if w := loadTail(text, len(text)); w&highBits == 0 {
			folded := w | lowBits*0x20
			letter := ge(folded, 'a') &^ ge(folded, 'z'+1)
			if letter|ge(w, '0')&^ge(w, '9'+1) == highBits>>(8*uint(8-len(text))) {
				if sp != nil {
					sp.from = 0
					sp.end(len(text))
				}
				fw := w | letter>>2
				dst = append(dst, mum(hashSeed^fw, hashMul))
				if withPrefix && len(text) >= MinPrefixLen {
					dst = append(dst, prefix4Hash(uint64(uint32(fw))))
				}

				return dst
			}
		}
	}
	for i := 0; i < len(text); {
		var w uint64
		step := 8
		if i+8 <= len(text) {
			w = binary.LittleEndian.Uint64(text[i:])
		} else {
			step = len(text) - i
			w = loadTail(text, step)
		}
		if w&highBits != 0 {
			// Walk up to the last byte of this window that is outside ASCII.
			limit := i + (bits.Len64(w&highBits)+7)>>3
			var m bool
			dst, i, h, acc, n, m = appendRunes(dst, text, i, limit, h, acc, n, sp, withPrefix)
			marked = marked || m

			continue
		}
		at := i
		i += step

		folded := w | lowBits*0x20
		letter := ge(folded, 'a') &^ ge(folded, 'z'+1)
		alnum := letter | ge(w, '0')&^ge(w, '9'+1)
		w |= letter >> 2

		if alnum == highBits {
			if n == 0 && sp != nil {
				sp.from = at
			}
			k := (n & 7) * 8
			word := acc | w<<k
			if withPrefix && n < 8 {
				dst = append(dst, prefix4Hash(uint64(uint32(word))))
			}
			h = mum(h^word, hashMul)
			// A shift by 64 when k is 0 must give 0, hence the two steps.
			acc = (w >> 1) >> (63 - k)
			n += 8

			continue
		}
		if alnum&0x80 == 0 && n != 0 {
			dst = append(dst, mum(h^acc, hashMul))
			if withPrefix && n >= MinPrefixLen && n < 8 {
				dst = append(dst, prefix4Hash(uint64(uint32(acc))))
			}
			if sp != nil {
				sp.end(at)
			}
			h, acc, n = hashSeed, 0, 0
		}
		// Walking the first and last bytes of each run through two masks
		// keeps one token's bookkeeping off the next one's path.
		starts := alnum &^ (alnum << 8)
		ends := alnum &^ (alnum >> 8)
		for starts != 0 {
			first := uint(bits.TrailingZeros64(starts)) &^ 7
			last := uint(bits.TrailingZeros64(ends)) &^ 7
			starts &= starts - 1
			ends &= ends - 1
			if n == 0 && sp != nil {
				sp.from = at + int(first>>3)
			}
			run := last - first + 8
			seg := (w >> first) & (^uint64(0) >> (64 - run))
			k := (n & 7) * 8
			acc |= seg << k
			if k+run >= 64 {
				if withPrefix && n < 8 {
					dst = append(dst, prefix4Hash(uint64(uint32(acc))))
				}
				h = mum(h^acc, hashMul)
				acc = (seg >> 1) >> (63 - k)
			}
			n += run >> 3
			if last == 56 {
				// The run reaches the end of the word and may go on.
				break
			}
			dst = append(dst, mum(h^acc, hashMul))
			if withPrefix && n >= MinPrefixLen && n < 8 {
				dst = append(dst, prefix4Hash(uint64(uint32(acc))))
			}
			if sp != nil {
				sp.end(at + int(last>>3) + 1)
			}
			h, acc, n = hashSeed, 0, 0
		}
	}
	if n != 0 {
		dst = append(dst, mum(h^acc, hashMul))
		if withPrefix && n >= MinPrefixLen && n < 8 {
			dst = append(dst, prefix4Hash(uint64(uint32(acc))))
		}
		if sp != nil {
			sp.end(len(text))
		}
	}
	if marked {
		// Rare: whether U+0130 or U+212A folds depends on the rest of its
		// token, which the scan above does not keep.
		if sp != nil {
			sp.out = sp.out[:spanStart]
		}

		return appendHashesSlowly(dst[:start], text, sp, withPrefix)
	}

	return dst
}

// appendHashesSlowly is AppendHashes one rune at a time, with the folding
// of U+0130 and U+212A decided per token, keeping spans in sp as
// appendHashes does.
func appendHashesSlowly(dst []uint64, text []byte, sp *spanSink, withPrefix bool) []uint64 {
	var folded, kept []byte
	wide := false
	flush := func(to int) {
		if len(folded) == 0 {
			return
		}
		token := folded
		if !wide {
			token = kept
		}
		dst = append(dst, hashToken(token))
		if withPrefix && len(token) >= MinPrefixLen {
			dst = append(dst, PrefixHash(token))
		}
		if sp != nil {
			sp.end(to)
		}
		folded, kept, wide = folded[:0], kept[:0], false
	}
	for i := 0; i < len(text); {
		at := i
		r, size := utf8.DecodeRune(text[i:])
		i += size
		if r == utf8.RuneError || !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			flush(at)

			continue
		}
		lower := unicode.ToLower(r)
		if utf8.RuneLen(lower) > 3 && r < 1<<16 {
			// As packFold: no rune of the basic plane folds to four bytes,
			// and one that did would be a separator.
			flush(at)

			continue
		}
		if len(folded) == 0 && sp != nil {
			sp.from = at
		}
		folded = utf8.AppendRune(folded, lower)
		if foldsToASCII(r) {
			kept = utf8.AppendRune(kept, r)

			continue
		}
		kept = utf8.AppendRune(kept, lower)
		wide = wide || lower >= utf8.RuneSelf
	}
	flush(len(text))

	return dst
}

// hashToken returns the hash of one folded token.
func hashToken(token []byte) uint64 {
	h := uint64(hashSeed)
	for ; len(token) >= 8; token = token[8:] {
		h = mum(h^binary.LittleEndian.Uint64(token), hashMul)
	}
	var tail uint64
	for k, c := range token {
		tail |= uint64(c) << (8 * uint(k))
	}

	return mum(h^tail, hashMul)
}

// appendRunes continues the token (h, acc, n) over text[i:], one byte or
// rune at a time, until the next eight bytes are ASCII again, keeping
// spans in sp as appendHashes does. It reports whether it met U+0130 or
// U+212A.
func appendRunes(dst []uint64, text []byte, i, limit int, h, acc uint64, n uint, sp *spanSink, withPrefix bool) ([]uint64, int, uint64, uint64, uint, bool) {
	marked := false
	for {
		if i >= limit {
			if i+8 > len(text) {
				break
			}
			w := binary.LittleEndian.Uint64(text[i:]) & highBits
			if w == 0 {
				break
			}
			limit = i + (bits.Len64(w)+7)>>3
		}
		at := i
		c := text[i]
		var entry uint32
		switch {
		case c < utf8.RuneSelf:
			i++
			if f := asciiFold[c]; f != 0 {
				entry = uint32(f) | 1<<foldShift
			}
		case c >= 0xC2 && c <= 0xDF && i+1 < len(text) && text[i+1]&0xC0 == 0x80:
			entry = fold2[uint32(c&0x1F)<<6|uint32(text[i+1]&0x3F)]
			i += 2
		case c >= 0xE0 && c <= 0xEF && i+2 < len(text) && text[i+1]&0xC0 == 0x80 && text[i+2]&0xC0 == 0x80:
			r := uint32(c&0x0F)<<12 | uint32(text[i+1]&0x3F)<<6 | uint32(text[i+2]&0x3F)
			// Overlong forms and surrogates are invalid: one separator byte.
			if r < 1<<11 || r >= 0xD800 && r <= 0xDFFF {
				i++

				break
			}
			entry = loadFold3()[r]
			i += 3
		default:
			r, size := utf8.DecodeRune(text[i:])
			i += size
			if r == utf8.RuneError || !unicode.IsLetter(r) && !unicode.IsDigit(r) {
				break
			}
			var buf [utf8.UTFMax]byte
			m := uint(utf8.EncodeRune(buf[:], unicode.ToLower(r)))
			seg := uint64(binary.LittleEndian.Uint32(buf[:]))
			k := (n & 7) * 8
			acc |= seg << k
			if k+8*m >= 64 {
				if withPrefix && n < 8 {
					dst = append(dst, prefix4Hash(uint64(uint32(acc))))
				}
				h = mum(h^acc, hashMul)
				acc = (seg >> 1) >> (63 - k)
			}
			if n == 0 && sp != nil {
				sp.from = at
			}
			n += m

			continue
		}
		if entry == 0 {
			if n != 0 {
				dst = append(dst, mum(h^acc, hashMul))
				if withPrefix && n >= MinPrefixLen && n < 8 {
					dst = append(dst, prefix4Hash(uint64(uint32(acc))))
				}
				if sp != nil {
					sp.end(at)
				}
				h, acc, n = hashSeed, 0, 0
			}

			continue
		}
		marked = marked || entry&foldASCII != 0
		seg, m := uint64(entry&foldBytes), uint(entry>>foldShift)&foldCount
		k := (n & 7) * 8
		acc |= seg << k
		if k+8*m >= 64 {
			if withPrefix && n < 8 {
				dst = append(dst, prefix4Hash(uint64(uint32(acc))))
			}
			h = mum(h^acc, hashMul)
			acc = (seg >> 1) >> (63 - k)
		}
		if n == 0 && sp != nil {
			sp.from = at
		}
		n += m
	}

	return dst, i, h, acc, n, marked
}

// Set collects distinct token hashes.
type Set struct {
	slots []uint64
	keys  []uint64
}

// Reset empties the set and keeps its memory.
func (s *Set) Reset() {
	if len(s.keys) == 0 {
		return
	}
	if 8*len(s.keys) < len(s.slots) {
		mask := uint64(len(s.slots) - 1)
		for _, h := range s.keys {
			for i := h & mask; s.slots[i] != 0; i = (i + 1) & mask {
				s.slots[i] = 0
			}
		}
		s.keys = s.keys[:0]

		return
	}
	clear(s.slots)
	s.keys = s.keys[:0]
}

// Keys returns the distinct hashes added since the last Reset.
func (s *Set) Keys() []uint64 { return s.keys }

// Add inserts every hash in hashes.
func (s *Set) Add(hashes []uint64) {
	for _, h := range hashes {
		s.AddOne(h)
	}
}

// AddOne inserts a single hash into the set.
func (s *Set) AddOne(h uint64) {
	// Zero marks an empty slot.
	if h == 0 {
		h = 1
	}
	if 2*(len(s.keys)+1) > len(s.slots) {
		s.grow()
	}
	mask := uint64(len(s.slots) - 1)
	for i := h & mask; ; i = (i + 1) & mask {
		if s.slots[i] == h {
			return
		}
		if s.slots[i] == 0 {
			s.slots[i] = h
			s.keys = append(s.keys, h)

			return
		}
	}
}

func (s *Set) grow() {
	size := max(1024, 2*len(s.slots))
	s.slots = make([]uint64, size)
	mask := uint64(size - 1)
	for _, h := range s.keys {
		i := h & mask
		for s.slots[i] != 0 {
			i = (i + 1) & mask
		}
		s.slots[i] = h
	}
}
