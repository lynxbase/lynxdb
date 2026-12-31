package tokenfilter

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"regexp/syntax"
	"slices"
	"sync"
	"sync/atomic"
	"unicode"
	"unicode/utf8"
)

// NgramHash returns the filter hash for the first MinNgramLen canonical folded
// bytes of gram, or 0 if gram is shorter than MinNgramLen.
func NgramHash(gram []byte) uint64 {
	if len(gram) < MinNgramLen {
		return 0
	}

	return ngram4Hash(uint64(binary.LittleEndian.Uint32(gram)))
}

// NgramHashWord returns the filter hash for a 4-byte little-endian canonical
// folded n-gram.
func NgramHashWord(gram4 uint32) uint64 {
	return ngram4Hash(uint64(gram4))
}

func ngram4Hash(w uint64) uint64 {
	return mum(ngram4Seed^w, hashMul)
}

// CharHash returns the filter hash for one canonical folded token byte.
func CharHash(b byte) uint64 {
	return mum(mum(charSeed^uint64(b), hashMul), numberMul)
}

// ByteMask is a 256-bit set of canonical folded token bytes seen in a column.
type ByteMask [4]uint64

const (
	asciiAlnumLo = uint64(0x3ff) << '0'
	asciiAlnumHi = uint64(0x3ffffff) << ('a' - 64)
)

// AddByte records b in m.
func (m *ByteMask) AddByte(b byte) {
	m[b>>6] |= uint64(1) << (b & 63)
}

// HasByte reports whether b is in m.
func (m ByteMask) HasByte(b byte) bool {
	return m[b>>6]&(uint64(1)<<(b&63)) != 0
}

// IsEmpty reports whether no byte is set in m.
func (m ByteMask) IsEmpty() bool {
	return (m[0] | m[1] | m[2] | m[3]) == 0
}

// AllASCIIAlnum reports whether m already holds all 36 lowercase ASCII letters
// and digits.
func (m ByteMask) AllASCIIAlnum() bool {
	return m[0]&asciiAlnumLo == asciiAlnumLo && m[1]&asciiAlnumHi == asciiAlnumHi
}

// Merge adds every byte of other to m.
func (m *ByteMask) Merge(other ByteMask) {
	m[0] |= other[0]
	m[1] |= other[1]
	m[2] |= other[2]
	m[3] |= other[3]
}

// Count returns the number of distinct bytes in m.
func (m ByteMask) Count() int {
	return bits.OnesCount64(m[0]) + bits.OnesCount64(m[1]) + bits.OnesCount64(m[2]) + bits.OnesCount64(m[3])
}

// AppendHashes appends CharHash(b) for each set byte b in m to dst.
func (m ByteMask) AppendHashes(dst []uint64) []uint64 {
	for w := range m {
		for bits64 := m[w]; bits64 != 0; bits64 &= bits64 - 1 {
			b := byte(w<<6 + bits.TrailingZeros64(bits64))
			dst = append(dst, CharHash(b))
		}
	}

	return dst
}

// foldCrossesSeparator reports whether r's SimpleFold cycle crosses between
// token runes and separators (the Greek iota / ypogegrammeni cycle: U+0345,
// U+0399, U+03B9, U+1FBE).
func foldCrossesSeparator(r rune) bool {
	return r == 0x0345 || r == 0x0399 || r == 0x03B9 || r == 0x1FBE
}

// canonRune maps a token rune r to the smallest lowercase token rune in its
// case-equivalence class under both unicode.ToLower and unicode.SimpleFold.
// This unifies exact, IgnoreCase, lower(), Glob, and RE2 (?i) case folding
// (including U+0130 -> 'i', U+212A -> 'k', U+017F -> 's', and U+03BC/U+039C -> U+00B5).
func canonRune(r rune) rune {
	r = unicode.ToLower(r)
	if r < utf8.RuneSelf {
		return r
	}
	var queue [16]rune
	n := 1
	queue[0] = r
	best := r
	add := func(x rune) {
		if x < 0 {
			return
		}
		for i := 0; i < n; i++ {
			if queue[i] == x {
				return
			}
		}
		if n < len(queue) {
			queue[n] = x
			n++
		}
	}
	for i := 0; i < n; i++ {
		cur := queue[i]
		lo := unicode.ToLower(cur)
		if tokenRune(lo) && lo < best {
			best = lo
		}
		add(lo)
		if f := unicode.SimpleFold(cur); f != cur {
			add(f)
		}
	}

	return best
}

func packCanon(r rune) uint32 {
	if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
		return 0
	}
	if r < 1<<16 && utf8.RuneLen(unicode.ToLower(r)) > 3 {
		return 0
	}
	var buf [utf8.UTFMax]byte
	n := utf8.EncodeRune(buf[:], canonRune(r))
	if n > 3 {
		return 0
	}

	return uint32(buf[0]) | uint32(buf[1])<<8 | uint32(buf[2])<<16 | uint32(n)<<foldShift
}

var canon2 = func() (t [1 << 11]uint32) {
	for r := rune(utf8.RuneSelf); r < 1<<11; r++ {
		t[r] = packCanon(r)
	}

	return t
}()

var (
	canon3     atomic.Pointer[[1 << 16]uint32]
	canon3Once sync.Once
)

func loadCanon3() *[1 << 16]uint32 {
	if t := canon3.Load(); t != nil {
		return t
	}
	canon3Once.Do(func() {
		t := new([1 << 16]uint32)
		for r := rune(1 << 11); r < 1<<16; r++ {
			if r < 0xD800 || r > 0xDFFF {
				t[r] = packCanon(r)
			}
		}
		canon3.Store(t)
	})

	return canon3.Load()
}

// appendCanon appends the canonical folded bytes of a single token (containing
// only token runes) to dst.
func appendCanon(dst, token []byte) []byte {
	if fold := foldedASCII(dst, token); fold != nil {
		return fold
	}
	for i := 0; i < len(token); {
		c := token[i]
		if c < utf8.RuneSelf {
			if f := asciiFold[c]; f != 0 {
				dst = append(dst, f)
			}
			i++

			continue
		}
		if c >= 0xC2 && c <= 0xDF && i+1 < len(token) && token[i+1]&0xC0 == 0x80 {
			if entry := canon2[uint32(c&0x1F)<<6|uint32(token[i+1]&0x3F)]; entry != 0 {
				n := int(entry>>foldShift) & foldCount
				dst = append(dst, byte(entry), byte(entry>>8), byte(entry>>16))[:len(dst)+n]
			}
			i += 2

			continue
		}
		if c >= 0xE0 && c <= 0xEF && i+2 < len(token) && token[i+1]&0xC0 == 0x80 && token[i+2]&0xC0 == 0x80 {
			r := uint32(c&0x0F)<<12 | uint32(token[i+1]&0x3F)<<6 | uint32(token[i+2]&0x3F)
			if r >= 1<<11 && (r < 0xD800 || r > 0xDFFF) {
				if entry := loadCanon3()[r]; entry != 0 {
					n := int(entry>>foldShift) & foldCount
					dst = append(dst, byte(entry), byte(entry>>8), byte(entry>>16))[:len(dst)+n]
				}
				i += 3

				continue
			}
		}
		r, size := utf8.DecodeRune(token[i:])
		i += size
		if tokenRune(r) {
			dst = utf8.AppendRune(dst, canonRune(r))
		}
	}

	return dst
}

// NgramCollector collects distinct 4-byte canonical token n-gram hashes up to a
// cardinality bound, along with the ByteMask of all canonical token bytes seen.
// Once the distinct 4-gram count exceeds limit (when limit > 0), it stops
// hashing 4-grams and tracks only the ByteMask.
//
// Slots are tagged by a 32-bit generation counter so Reset is O(1) without
// zeroing the 64K-entry hash table between columns or after overflow.
type NgramCollector struct {
	slots    []uint64
	gens     []uint32
	keys     []uint64
	gen      uint32
	chars    ByteMask
	limit    int
	overflow bool
	canonBuf []byte
}

// Reset clears the collector for a new column or block with the given distinct
// 4-gram cap (0 means unbounded).
func (c *NgramCollector) Reset(limit int) {
	c.bumpGen()
	c.keys = c.keys[:0]
	c.chars = ByteMask{}
	c.limit = limit
	c.overflow = false
}

func (c *NgramCollector) bumpGen() {
	c.gen++
	if c.gen == 0 {
		clear(c.gens)
		c.gen = 1
	}
}

// Overflowed reports whether distinct 4-grams exceeded the collector's limit.
func (c *NgramCollector) Overflowed() bool { return c.overflow }

// Keys returns the distinct 4-gram hashes collected when !Overflowed().
func (c *NgramCollector) Keys() []uint64 { return c.keys }

// Chars returns the mask of all canonical token bytes seen.
func (c *NgramCollector) Chars() ByteMask { return c.chars }

// HasData reports whether any token byte or n-gram was recorded.
func (c *NgramCollector) HasData() bool {
	return len(c.keys) > 0 || (c.overflow && !c.chars.IsEmpty())
}

// CapBytes returns the approximate heap capacity retained by c.
func (c *NgramCollector) CapBytes() int {
	return 8*(cap(c.slots)+cap(c.keys)) + 4*cap(c.gens) + cap(c.canonBuf)
}

func (c *NgramCollector) addHash(h uint64) {
	if c.overflow {
		return
	}
	if h == 0 {
		h = 1
	}
	if 2*(len(c.keys)+1) > len(c.slots) {
		c.grow()
	}
	mask := uint64(len(c.slots) - 1)
	gen := c.gen
	for i := h & mask; ; i = (i + 1) & mask {
		if c.gens[i] != gen {
			c.gens[i] = gen
			c.slots[i] = h
			c.keys = append(c.keys, h)
			if c.limit > 0 && len(c.keys) > c.limit {
				c.overflow = true
				c.bumpGen()
				c.keys = c.keys[:0]
			}

			return
		}
		if c.slots[i] == h {
			return
		}
	}
}

func (c *NgramCollector) grow() {
	size := max(2048, 2*len(c.slots))
	if c.limit > 0 && size < 2*c.limit && len(c.slots) >= 4096 {
		// Jump directly to the steady-state 2*limit table (64K slots for 32K limit)
		// to skip intermediate rehashes on large columns.
		size = 1 << bits.Len(uint(2*c.limit-1))
	}
	c.slots = make([]uint64, size)
	c.gens = make([]uint32, size)
	c.gen = 1
	mask := uint64(size - 1)
	for _, h := range c.keys {
		i := h & mask
		for c.gens[i] == 1 {
			i = (i + 1) & mask
		}
		c.gens[i] = 1
		c.slots[i] = h
	}
}

func (c *NgramCollector) addGram(w uint32) {
	if !c.overflow {
		c.addHash(NgramHashWord(w))
	}
}

// Merge absorbs the collected n-grams and characters from other into c.
func (c *NgramCollector) Merge(other *NgramCollector) {
	c.MergeRaw(other.overflow, other.chars, other.keys)
}

// MergeRaw absorbs pre-collected n-gram keys or overflow character state into c.
func (c *NgramCollector) MergeRaw(overflow bool, chars ByteMask, keys []uint64) {
	c.chars.Merge(chars)
	if c.overflow {
		return
	}
	if overflow {
		c.overflow = true
		c.bumpGen()
		c.keys = c.keys[:0]

		return
	}
	for _, h := range keys {
		c.addHash(h)
		if c.overflow {
			return
		}
	}
}

// AddASCIIWord records a folded ASCII token of length n (1 <= n <= 8) packed
// little-endian in head.
func (c *NgramCollector) AddASCIIWord(head uint64, n int) {
	if !c.chars.AllASCIIAlnum() {
		m0, m1 := c.chars[0], c.chars[1]
		for k := 0; k < n; k++ {
			b := byte(head >> (8 * uint(k)))
			if b < 64 {
				m0 |= uint64(1) << b
			} else {
				m1 |= uint64(1) << (b - 64)
			}
		}
		c.chars[0], c.chars[1] = m0, m1
	}
	if c.overflow || n < MinNgramLen {
		return
	}
	for k := 0; k <= n-MinNgramLen; k++ {
		c.addHash(NgramHashWord(uint32(head >> (8 * uint(k)))))
		if c.overflow {
			return
		}
	}
}

// AddFoldedToken records a single token (containing only token runes, such as a
// word from AppendFolded).
func (c *NgramCollector) AddFoldedToken(word []byte) {
	if len(word) == 0 {
		return
	}
	if isASCIILowerToken(word) {
		c.addASCIITokenBytes(word)

		return
	}
	c.canonBuf = appendCanon(c.canonBuf[:0], word)
	c.addCanonicalTokenBytes(c.canonBuf)
}

// AddCharsFromFolded updates the collector's ByteMask from a contiguous stream
// of already-folded token runes (such as w.ix.words[wordsFrom:]) after 4-gram
// collection has overflowed.
func (c *NgramCollector) AddCharsFromFolded(words []byte) {
	m0, m1 := c.chars[0], c.chars[1]
	i := 0
	for i < len(words) {
		if m0&asciiAlnumLo == asciiAlnumLo && m1&asciiAlnumHi == asciiAlnumHi {
			for ; i+64 <= len(words); i += 64 {
				u := binary.LittleEndian.Uint64(words[i:]) |
					binary.LittleEndian.Uint64(words[i+8:]) |
					binary.LittleEndian.Uint64(words[i+16:]) |
					binary.LittleEndian.Uint64(words[i+24:]) |
					binary.LittleEndian.Uint64(words[i+32:]) |
					binary.LittleEndian.Uint64(words[i+40:]) |
					binary.LittleEndian.Uint64(words[i+48:]) |
					binary.LittleEndian.Uint64(words[i+56:])
				if u&highBits != 0 {
					break
				}
			}
			for ; i+8 <= len(words); i += 8 {
				if binary.LittleEndian.Uint64(words[i:])&highBits != 0 {
					break
				}
			}
		} else {
			for ; i+8 <= len(words); i += 8 {
				w := binary.LittleEndian.Uint64(words[i:])
				if w&highBits != 0 {
					break
				}
				for range 8 {
					bit := uint64(1) << (w & 63)
					hi := (w >> 6) & 1
					m0 |= bit & (hi - 1)
					m1 |= bit & -hi
					w >>= 8
				}
				if m0&asciiAlnumLo == asciiAlnumLo && m1&asciiAlnumHi == asciiAlnumHi {
					break
				}
			}
		}
		if i >= len(words) {
			break
		}
		if ch := words[i]; ch < utf8.RuneSelf {
			if f := asciiFold[ch]; f != 0 {
				bit := uint64(1) << (f & 63)
				hi := uint64((f >> 6) & 1)
				m0 |= bit & (hi - 1)
				m1 |= bit & -hi
			}
			i++

			continue
		}
		c.chars[0], c.chars[1] = m0, m1
		var prev uint32
		i, _, _ = c.addRunes(words, i, i+1, prev, 0)
		m0, m1 = c.chars[0], c.chars[1]
	}
	c.chars[0], c.chars[1] = m0, m1
}

func isASCIILowerToken(b []byte) bool {
	i := 0
	var high uint64
	for ; i+8 <= len(b); i += 8 {
		high |= binary.LittleEndian.Uint64(b[i:])
	}
	for ; i < len(b); i++ {
		high |= uint64(b[i])
	}

	return high&highBits == 0
}

func (c *NgramCollector) addASCIITokenBytes(b []byte) {
	if !c.chars.AllASCIIAlnum() {
		m0, m1 := c.chars[0], c.chars[1]
		for _, ch := range b {
			if ch < 64 {
				m0 |= uint64(1) << ch
			} else {
				m1 |= uint64(1) << (ch - 64)
			}
		}
		c.chars[0], c.chars[1] = m0, m1
	}
	c.addTokenGrams(b)
}

func (c *NgramCollector) addCanonicalTokenBytes(b []byte) {
	m0, m1, m2, m3 := c.chars[0], c.chars[1], c.chars[2], c.chars[3]
	for _, ch := range b {
		switch ch >> 6 {
		case 0:
			m0 |= uint64(1) << (ch & 63)
		case 1:
			m1 |= uint64(1) << (ch & 63)
		case 2:
			m2 |= uint64(1) << (ch & 63)
		default:
			m3 |= uint64(1) << (ch & 63)
		}
	}
	c.chars = ByteMask{m0, m1, m2, m3}
	c.addTokenGrams(b)
}

func (c *NgramCollector) addTokenGrams(b []byte) {
	if c.overflow || len(b) < MinNgramLen {
		return
	}
	i := 0
	for ; i+8 <= len(b); i += 4 {
		w := binary.LittleEndian.Uint64(b[i:])
		c.addHash(NgramHashWord(uint32(w)))
		c.addHash(NgramHashWord(uint32(w >> 8)))
		c.addHash(NgramHashWord(uint32(w >> 16)))
		c.addHash(NgramHashWord(uint32(w >> 24)))
		if c.overflow {
			return
		}
	}
	for ; i+MinNgramLen <= len(b); i++ {
		c.addHash(NgramHashWord(binary.LittleEndian.Uint32(b[i:])))
		if c.overflow {
			return
		}
	}
}

// AddText scans arbitrary UTF-8 text, splits it into tokens exactly as
// AppendHashes does, and records all canonical 4-grams and token bytes.
func (c *NgramCollector) AddText(text []byte) {
	if len(text) == 0 {
		return
	}
	if c.overflow {
		c.addCharsOnly(text)

		return
	}
	// Fast path for a short single-token ASCII value.
	if len(text) < 8 {
		if w := loadTail(text, len(text)); w&highBits == 0 {
			folded := w | lowBits*0x20
			letter := ge(folded, 'a') &^ ge(folded, 'z'+1)
			if letter|ge(w, '0')&^ge(w, '9'+1) == highBits>>(8*uint(8-len(text))) {
				c.AddASCIIWord(w|letter>>2, len(text))

				return
			}
		}
	}

	// prev holds the last min(n, 3) canonical bytes of the current token at
	// bits [16..23] (most recent), [8..15], and [0..7] (3 bytes ago).
	var (
		prev uint32
		n    int
	)
	pushByte := func(b byte) {
		c.chars[b>>6] |= uint64(1) << (b & 63)
		if n >= 3 && !c.overflow {
			c.addGram(prev | uint32(b)<<24)
		}
		prev = (prev >> 8) | uint32(b)<<16
		n++
	}

	for i := 0; i < len(text); {
		if c.overflow {
			c.addCharsOnly(text[i:])

			return
		}
		var w uint64
		step := 8
		if i+8 <= len(text) {
			w = binary.LittleEndian.Uint64(text[i:])
		} else {
			step = len(text) - i
			w = loadTail(text, step)
		}
		if w&highBits != 0 {
			limit := i + (bits.Len64(w&highBits)+7)>>3
			i, prev, n = c.addRunes(text, i, limit, prev, n)

			continue
		}
		i += step

		folded := w | lowBits*0x20
		letter := ge(folded, 'a') &^ ge(folded, 'z'+1)
		alnum := letter | ge(w, '0')&^ge(w, '9'+1)
		fw := w | letter>>2

		if alnum == highBits {
			for k := uint(0); k < 8; k++ {
				b := byte(fw >> (8 * k))
				c.chars[b>>6] |= uint64(1) << (b & 63)
			}
			if n >= 3 {
				c.addGram(prev | uint32(fw)<<24)
			}
			if n >= 2 {
				c.addGram((prev >> 8) | uint32(fw)<<16)
			}
			if n >= 1 {
				c.addGram((prev >> 16) | uint32(fw)<<8)
			}
			c.addGram(uint32(fw))
			c.addGram(uint32(fw >> 8))
			c.addGram(uint32(fw >> 16))
			c.addGram(uint32(fw >> 24))
			c.addGram(uint32(fw >> 32))
			prev = uint32(fw >> 40)
			n += 8

			continue
		}
		for k := 0; k < step; k++ {
			if (alnum>>(8*uint(k)))&0x80 != 0 {
				pushByte(byte(fw >> (8 * uint(k))))
			} else {
				prev, n = 0, 0
			}
		}
	}
}

func (c *NgramCollector) addRunes(text []byte, i, limit int, prev uint32, n int) (int, uint32, int) {
	pushByte := func(b byte) {
		c.chars[b>>6] |= uint64(1) << (b & 63)
		if n >= 3 && !c.overflow {
			c.addGram(prev | uint32(b)<<24)
		}
		prev = (prev >> 8) | uint32(b)<<16
		n++
	}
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
		ch := text[i]
		var entry uint32
		switch {
		case ch < utf8.RuneSelf:
			i++
			if f := asciiFold[ch]; f != 0 {
				pushByte(f)
			} else {
				prev, n = 0, 0
			}

			continue
		case ch >= 0xC2 && ch <= 0xDF && i+1 < len(text) && text[i+1]&0xC0 == 0x80:
			entry = canon2[uint32(ch&0x1F)<<6|uint32(text[i+1]&0x3F)]
			i += 2
		case ch >= 0xE0 && ch <= 0xEF && i+2 < len(text) && text[i+1]&0xC0 == 0x80 && text[i+2]&0xC0 == 0x80:
			r := uint32(ch&0x0F)<<12 | uint32(text[i+1]&0x3F)<<6 | uint32(text[i+2]&0x3F)
			if r < 1<<11 || r >= 0xD800 && r <= 0xDFFF {
				i++

				break
			}
			entry = loadCanon3()[r]
			i += 3
		default:
			r, size := utf8.DecodeRune(text[i:])
			i += size
			if !tokenRune(r) {
				break
			}
			var buf [utf8.UTFMax]byte
			m := utf8.EncodeRune(buf[:], canonRune(r))
			for k := 0; k < m; k++ {
				pushByte(buf[k])
			}

			continue
		}
		if entry == 0 {
			prev, n = 0, 0

			continue
		}
		m := int(entry>>foldShift) & foldCount
		pushByte(byte(entry))
		if m >= 2 {
			pushByte(byte(entry >> 8))
		}
		if m >= 3 {
			pushByte(byte(entry >> 16))
		}
	}

	return i, prev, n
}

func (c *NgramCollector) addCharsOnly(text []byte) {
	m0, m1 := c.chars[0], c.chars[1]
	i := 0
	for i < len(text) {
		if m0&asciiAlnumLo == asciiAlnumLo && m1&asciiAlnumHi == asciiAlnumHi {
			for ; i+64 <= len(text); i += 64 {
				u := binary.LittleEndian.Uint64(text[i:]) |
					binary.LittleEndian.Uint64(text[i+8:]) |
					binary.LittleEndian.Uint64(text[i+16:]) |
					binary.LittleEndian.Uint64(text[i+24:]) |
					binary.LittleEndian.Uint64(text[i+32:]) |
					binary.LittleEndian.Uint64(text[i+40:]) |
					binary.LittleEndian.Uint64(text[i+48:]) |
					binary.LittleEndian.Uint64(text[i+56:])
				if u&highBits != 0 {
					break
				}
			}
			for ; i+8 <= len(text); i += 8 {
				if binary.LittleEndian.Uint64(text[i:])&highBits != 0 {
					break
				}
			}
		} else {
			for ; i+8 <= len(text); i += 8 {
				w := binary.LittleEndian.Uint64(text[i:])
				if w&highBits != 0 {
					break
				}
				folded := w | lowBits*0x20
				letter := ge(folded, 'a') &^ ge(folded, 'z'+1)
				alnum := letter | ge(w, '0')&^ge(w, '9'+1)
				fw := w | letter>>2
				for mask := alnum; mask != 0; {
					k := uint(bits.TrailingZeros64(mask)) &^ 7
					b := (fw >> k) & 0x7f
					bit := uint64(1) << (b & 63)
					hi := (b >> 6) & 1
					m0 |= bit & (hi - 1)
					m1 |= bit & -hi
					mask &= mask - 1
				}
				if m0&asciiAlnumLo == asciiAlnumLo && m1&asciiAlnumHi == asciiAlnumHi {
					break
				}
			}
		}
		if i >= len(text) {
			break
		}
		if ch := text[i]; ch < utf8.RuneSelf {
			if f := asciiFold[ch]; f != 0 {
				bit := uint64(1) << (f & 63)
				hi := uint64((f >> 6) & 1)
				m0 |= bit & (hi - 1)
				m1 |= bit & -hi
			}
			i++

			continue
		}
		c.chars[0], c.chars[1] = m0, m1
		var prev uint32
		i, _, _ = c.addRunes(text, i, i+1, prev, 0)
		m0, m1 = c.chars[0], c.chars[1]
	}
	c.chars[0], c.chars[1] = m0, m1
}

// ProbeBranch holds the filter hashes required by one alternative branch of a
// regular expression.
type ProbeBranch struct {
	Hashes   []uint64
	Prefixes []uint64
	Ngrams   []uint64
	Chars    []uint64
}

const (
	maxRegexpBranches  = 16
	maxCharClassExpand = 16
	maxAltWords        = 8
	minAltWordLen      = 3
)

type regexpInfo struct {
	tokens   [][]byte // folded whole tokens required by every branch, longest first
	prefixes []uint64
	ngrams   []uint64
	chars    []uint64
	branches []ProbeBranch
	altWords *Words
}

type regSym struct {
	r        rune // representative rune (used for AppendFolded when hashSafe and ASCII literal when asciiSub)
	canon    rune // canonical folded rune for n-grams (0 when isSep)
	isSep    bool // guaranteed !tokenRune for every rune this symbol matches
	hashSafe bool // guaranteed single AppendHashes folding matching r
	asciiSub bool // guaranteed ASCII byte matchable case-insensitively by Words
}

type regRun struct {
	runes      []regSym
	boundLeft  bool // guaranteed non-token boundary immediately before runes[0]
	boundRight bool // guaranteed non-token boundary immediately after runes[len-1]
}

type regAlt struct {
	runs           []regRun
	exactWhole     bool
	exactLeft      bool
	exactRight     bool
	startsBoundary bool // guaranteed non-token boundary at the start of this alt
	endsBoundary   bool // guaranteed non-token boundary at the end of this alt
}

func foldHashSafe(r rune) bool {
	if r < utf8.RuneSelf {
		if asciiFold[r] == 0 {
			return false
		}
		lo := r | 0x20

		return lo != 'k' && lo != 's'
	}
	if !tokenRune(r) || foldsToASCII(r) {
		return false
	}
	lo := unicode.ToLower(r)
	for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
		if !tokenRune(f) || foldsToASCII(f) || unicode.ToLower(f) != lo {
			return false
		}
	}

	return true
}

func rangeHasTokenRune(lo, hi rune) bool {
	if hi < utf8.RuneSelf {
		for r := lo; r <= hi; r++ {
			if asciiFold[r] != 0 {
				return true
			}
		}

		return false
	}
	if lo < utf8.RuneSelf {
		for r := lo; r < utf8.RuneSelf; r++ {
			if asciiFold[r] != 0 {
				return true
			}
		}
		lo = utf8.RuneSelf
	}

	return rangeOverlapsTable(lo, hi, unicode.Letter) || rangeOverlapsTable(lo, hi, unicode.Digit)
}

func rangeOverlapsTable(lo, hi rune, rt *unicode.RangeTable) bool {
	if lo <= 0xFFFF {
		lo16 := uint16(lo)
		hi16 := uint16(min(hi, 0xFFFF))
		r16 := rt.R16
		i, j := 0, len(r16)
		for i < j {
			m := int(uint(i+j) >> 1)
			if r16[m].Hi < lo16 {
				i = m + 1
			} else {
				j = m
			}
		}
		for ; i < len(r16) && r16[i].Lo <= hi16; i++ {
			r := r16[i]
			if r.Stride == 1 {
				return true
			}
			first := r.Lo
			if first < lo16 {
				rem := (lo16 - first) % r.Stride
				if rem == 0 {
					first = lo16
				} else if uint32(lo16)+uint32(r.Stride-rem) <= uint32(r.Hi) {
					first = lo16 + (r.Stride - rem)
				} else {
					continue
				}
			}
			if first <= hi16 && first <= r.Hi {
				return true
			}
		}
	}
	if hi > 0xFFFF {
		lo32 := uint32(max(lo, 0x10000))
		hi32 := uint32(hi)
		r32 := rt.R32
		i, j := 0, len(r32)
		for i < j {
			m := int(uint(i+j) >> 1)
			if r32[m].Hi < lo32 {
				i = m + 1
			} else {
				j = m
			}
		}
		for ; i < len(r32) && r32[i].Lo <= hi32; i++ {
			r := r32[i]
			if r.Stride == 1 {
				return true
			}
			first := r.Lo
			if first < lo32 {
				rem := (lo32 - first) % r.Stride
				if rem == 0 {
					first = lo32
				} else if uint64(lo32)+uint64(r.Stride-rem) <= uint64(r.Hi) {
					first = lo32 + (r.Stride - rem)
				} else {
					continue
				}
			}
			if first <= hi32 && first <= r.Hi {
				return true
			}
		}
	}

	return false
}

func charClassAllSeparators(pairs []rune) bool {
	if len(pairs) == 0 {
		return false
	}
	for i := 0; i+1 < len(pairs); i += 2 {
		lo, hi := pairs[i], pairs[i+1]
		if hi < lo {
			continue
		}
		if rangeHasTokenRune(lo, hi) {
			return false
		}
	}

	return true
}

func analyzeRegexp(tree *syntax.Regexp) *regexpInfo {
	return analyzeRegexpOpts(tree, true)
}

func analyzeTokenRegexpInfo(tree *syntax.Regexp) *regexpInfo {
	return analyzeRegexpOpts(tree, false)
}

func analyzeRegexpOpts(tree *syntax.Regexp, omitCoveredSingle bool) *regexpInfo {
	alts := extractRegAlts(tree)
	if len(alts) == 0 {
		return nil
	}

	// Build optional multi-literal Slim Teddy prefilter for 2..maxAltWords
	// alternations where every branch has a >=minAltWordLen ASCII literal.
	var altWords *Words
	if omitCoveredSingle && len(alts) >= 2 && len(alts) <= maxAltWords {
		needles := make([]string, 0, len(alts))
		allASCII := true
		for _, alt := range alts {
			lit := longestASCIISub(alt.runs)
			if len(lit) < minAltWordLen {
				allASCII = false

				break
			}
			if !slices.Contains(needles, lit) {
				needles = append(needles, lit)
			}
		}
		if allASCII && len(needles) >= 1 {
			altWords = NewSubstrings(needles)
		}
	}

	branches := make([]ProbeBranch, 0, len(alts))
	branchTokens := make([][][]byte, 0, len(alts))
	allPrunable := true
	omitCovered := omitCoveredSingle || len(alts) >= 2
	for _, alt := range alts {
		toks, hashes, prefixes, ngrams, mask := runsToProbes(alt.runs, omitCovered)
		if len(hashes) == 0 && len(prefixes) == 0 && len(ngrams) == 0 {
			allPrunable = false

			break
		}
		var chars []uint64
		if len(ngrams) > 0 {
			chars = mask.AppendHashes(nil)
		}
		branchTokens = append(branchTokens, toks)
		branches = append(branches, ProbeBranch{
			Hashes:   hashes,
			Prefixes: prefixes,
			Ngrams:   ngrams,
			Chars:    chars,
		})
	}
	if !allPrunable {
		if altWords != nil {
			return &regexpInfo{altWords: altWords}
		}

		return nil
	}
	if len(branches) == 1 {
		return &regexpInfo{
			tokens:   branchTokens[0],
			prefixes: branches[0].Prefixes,
			ngrams:   branches[0].Ngrams,
			chars:    branches[0].Chars,
		}
	}

	// Probes required by every branch are mandatory for the entire expression.
	commonTokens := slices.Clone(branchTokens[0])
	for _, bt := range branchTokens[1:] {
		commonTokens = slices.DeleteFunc(commonTokens, func(tok []byte) bool {
			return !slices.ContainsFunc(bt, func(other []byte) bool { return bytes.Equal(tok, other) })
		})
	}
	commonPrefixes := slices.Clone(branches[0].Prefixes)
	for _, b := range branches[1:] {
		commonPrefixes = slices.DeleteFunc(commonPrefixes, func(h uint64) bool {
			return !slices.Contains(b.Prefixes, h)
		})
	}
	commonNgrams := slices.Clone(branches[0].Ngrams)
	for _, b := range branches[1:] {
		commonNgrams = slices.DeleteFunc(commonNgrams, func(h uint64) bool {
			return !slices.Contains(b.Ngrams, h)
		})
	}
	var commonChars []uint64
	if len(commonNgrams) > 0 {
		commonChars = slices.Clone(branches[0].Chars)
		for _, b := range branches[1:] {
			commonChars = slices.DeleteFunc(commonChars, func(h uint64) bool {
				return !slices.Contains(b.Chars, h)
			})
		}
	}

	// If any branch adds nothing beyond the common probes, the OR of branches
	// cannot prune any block beyond the common probes themselves.
	if len(commonTokens) > 0 || len(commonPrefixes) > 0 || len(commonNgrams) > 0 {
		commonHashes := make([]uint64, 0, len(commonTokens))
		for _, tok := range commonTokens {
			commonHashes = AppendHashes(commonHashes, tok)
		}
		redundant := false
		for _, b := range branches {
			extra := false
			for _, h := range b.Hashes {
				if !slices.Contains(commonHashes, h) {
					extra = true

					break
				}
			}
			if !extra {
				for _, h := range b.Prefixes {
					if !slices.Contains(commonPrefixes, h) {
						extra = true

						break
					}
				}
			}
			if !extra {
				for _, h := range b.Ngrams {
					if !slices.Contains(commonNgrams, h) {
						extra = true

						break
					}
				}
			}
			if !extra {
				redundant = true

				break
			}
		}
		if redundant {
			branches = nil
		}
	}

	return &regexpInfo{
		tokens:   commonTokens,
		prefixes: commonPrefixes,
		ngrams:   commonNgrams,
		chars:    commonChars,
		branches: branches,
		altWords: altWords,
	}
}

func extractRegAlts(re *syntax.Regexp) []regAlt {
	switch re.Op {
	case syntax.OpNoMatch:
		return nil
	case syntax.OpEmptyMatch, syntax.OpWordBoundary, syntax.OpNoWordBoundary:
		// RE2 \b/\B is ASCII-only ([0-9A-Za-z_]), whereas tokenfilter defines
		// tokens over Unicode letters and digits ("\u00e9error" matches \berror\b
		// while tokenizing as "\u00e9error"), so \b is not a tokenfilter boundary.
		return []regAlt{{exactWhole: true, exactLeft: true, exactRight: true}}
	case syntax.OpBeginText, syntax.OpBeginLine:
		return []regAlt{{exactWhole: true, exactLeft: true, exactRight: true, endsBoundary: true}}
	case syntax.OpEndText, syntax.OpEndLine:
		return []regAlt{{exactWhole: true, exactLeft: true, exactRight: true, startsBoundary: true}}
	case syntax.OpLiteral:
		return literalRegAlt(re.Rune, re.Flags&syntax.FoldCase != 0)
	case syntax.OpCharClass:
		if sym, ok := singleRegCharClass(re.Rune); ok {
			return []regAlt{{
				runs:           []regRun{{runes: []regSym{sym}}},
				exactWhole:     true,
				exactLeft:      true,
				exactRight:     true,
				startsBoundary: sym.isSep,
				endsBoundary:   sym.isSep,
			}}
		}
		if charClassAllSeparators(re.Rune) {
			return []regAlt{{startsBoundary: true, endsBoundary: true}}
		}

		return []regAlt{{}}
	case syntax.OpCapture:
		return extractRegAlts(re.Sub[0])
	case syntax.OpPlus:
		return repeatRegAlts(extractRegAlts(re.Sub[0]), 1, -1)
	case syntax.OpRepeat:
		if re.Min == 0 {
			return []regAlt{{}}
		}

		return repeatRegAlts(extractRegAlts(re.Sub[0]), re.Min, re.Max)
	case syntax.OpConcat:
		cur := []regAlt{{exactWhole: true, exactLeft: true, exactRight: true}}
		for _, sub := range re.Sub {
			next := extractRegAlts(sub)
			if len(next) == 0 {
				return nil
			}
			if len(cur)*len(next) > maxRegexpBranches {
				// Collapse the sub-alternation to its shared boundary properties
				// so surrounding literals and boundaries remain intact.
				next = []regAlt{collapseRegAlts(next)}
			}
			merged := make([]regAlt, 0, len(cur)*len(next))
			for _, a := range cur {
				for _, b := range next {
					merged = append(merged, concatRegAlt(a, b))
				}
			}
			cur = merged
		}

		return cur
	case syntax.OpAlternate:
		var out []regAlt
		for _, sub := range re.Sub {
			alts := extractRegAlts(sub)
			if len(alts) == 0 {
				continue
			}
			if len(out)+len(alts) > maxRegexpBranches {
				return []regAlt{collapseRegAlts(append(out, alts...))}
			}
			out = append(out, alts...)
		}
		if len(out) == 0 {
			return nil
		}
		if len(out) > 1 && allNonTokenAlts(out) {
			return []regAlt{collapseRegAlts(out)}
		}

		return out
	default:
		return []regAlt{{}}
	}
}

func allNonTokenAlts(alts []regAlt) bool {
	for _, a := range alts {
		for _, run := range a.runs {
			for _, sym := range run.runes {
				if !sym.isSep {
					return false
				}
			}
		}
	}

	return true
}

func literalRegAlt(runes []rune, fold bool) []regAlt {
	if len(runes) == 0 {
		return []regAlt{{exactWhole: true, exactLeft: true, exactRight: true}}
	}
	isGap := func(r rune) bool {
		return r == utf8.RuneError || (fold && foldCrossesSeparator(r))
	}
	var runs []regRun
	hasGap := false
	for start := 0; start < len(runes); {
		if isGap(runes[start]) {
			hasGap = true
			start++

			continue
		}
		end := start
		for end < len(runes) && !isGap(runes[end]) {
			end++
		}
		syms := make([]regSym, end-start)
		for i, r := range runes[start:end] {
			asciiSub := r < utf8.RuneSelf && (!fold || (r|0x20 != 'k' && r|0x20 != 's'))
			if !tokenRune(r) {
				syms[i] = regSym{r: r, isSep: true, asciiSub: asciiSub}
			} else {
				hashSafe := !foldsToASCII(r)
				if fold {
					hashSafe = foldHashSafe(r)
				}
				syms[i] = regSym{
					r:        r,
					canon:    canonRune(r),
					hashSafe: hashSafe,
					asciiSub: asciiSub,
				}
			}
		}
		runs = append(runs, regRun{runes: syms})
		start = end
	}
	startBound := !isGap(runes[0]) && !tokenRune(runes[0])
	endBound := !isGap(runes[len(runes)-1]) && !tokenRune(runes[len(runes)-1])
	if !hasGap {
		return []regAlt{{
			runs:           runs,
			exactWhole:     true,
			exactLeft:      true,
			exactRight:     true,
			startsBoundary: startBound,
			endsBoundary:   endBound,
		}}
	}

	return []regAlt{{
		runs:           runs,
		exactWhole:     false,
		exactLeft:      !isGap(runes[0]),
		exactRight:     !isGap(runes[len(runes)-1]),
		startsBoundary: startBound,
		endsBoundary:   endBound,
	}}
}

func singleRegCharClass(pairs []rune) (regSym, bool) {
	if len(pairs) == 0 {
		return regSym{}, false
	}
	total := 0
	var (
		wantCanon rune
		wantLower rune
		wantASCII byte
		wantTok   bool
		hashSafe  = true
		asciiSub  = true
		have      bool
	)
	for i := 0; i+1 < len(pairs); i += 2 {
		lo, hi := pairs[i], pairs[i+1]
		if hi < lo || int(hi-lo)+1 > maxCharClassExpand-total {
			return regSym{}, false
		}
		for r := lo; r <= hi; r++ {
			if r == utf8.RuneError {
				return regSym{}, false
			}
			total++
			isTok := tokenRune(r)
			var c rune
			if isTok {
				c = canonRune(r)
			} else {
				c = r
			}
			rl := unicode.ToLower(r)
			var ab byte
			if r < utf8.RuneSelf {
				ab = byte(r)
				if ab >= 'A' && ab <= 'Z' {
					ab += 'a' - 'A'
				}
			}
			if !have {
				wantCanon, wantLower, wantASCII, wantTok, have = c, rl, ab, isTok, true
				hashSafe = isTok && !foldsToASCII(r)
				asciiSub = r < utf8.RuneSelf
			} else {
				if c != wantCanon || isTok != wantTok {
					return regSym{}, false
				}
				if !isTok || foldsToASCII(r) || rl != wantLower {
					hashSafe = false
				}
				if r >= utf8.RuneSelf || ab != wantASCII {
					asciiSub = false
				}
			}
		}
	}
	if !have {
		return regSym{}, false
	}
	if !wantTok {
		return regSym{r: wantCanon, isSep: true, asciiSub: asciiSub}, true
	}

	return regSym{
		r:        wantLower,
		canon:    wantCanon,
		hashSafe: hashSafe,
		asciiSub: asciiSub,
	}, true
}

func repeatRegAlts(alts []regAlt, minRep, maxRep int) []regAlt {
	if len(alts) == 0 {
		return nil
	}
	if minRep == 1 && maxRep == 1 {
		return alts
	}
	allStart, allEnd := true, true
	for _, a := range alts {
		allStart = allStart && a.startsBoundary
		allEnd = allEnd && a.endsBoundary
	}
	if minRep >= 2 && len(alts) == 1 && alts[0].exactWhole && len(alts[0].runs) == 1 {
		times := min(minRep, 8)
		base := alts[0].runs[0]
		rep := make([]regSym, 0, len(base.runes)*times)
		for range times {
			rep = append(rep, base.runes...)
		}
		if maxRep == minRep && minRep <= 8 {
			return []regAlt{{
				runs:           []regRun{{runes: rep, boundLeft: base.boundLeft, boundRight: base.boundRight}},
				exactWhole:     true,
				exactLeft:      true,
				exactRight:     true,
				startsBoundary: alts[0].startsBoundary,
				endsBoundary:   alts[0].endsBoundary,
			}}
		}

		return []regAlt{{
			runs: []regRun{
				{runes: rep, boundLeft: base.boundLeft},
				{runes: slices.Clone(rep), boundRight: base.boundRight},
			},
			exactWhole:     false,
			exactLeft:      true,
			exactRight:     true,
			startsBoundary: alts[0].startsBoundary,
			endsBoundary:   alts[0].endsBoundary,
		}}
	}
	if len(alts) == 1 {
		a := alts[0]
		runs := cloneRegRuns(a.runs)
		if len(runs) == 1 {
			first := runs[0]
			last := regRun{runes: slices.Clone(first.runes), boundRight: first.boundRight}
			first.boundRight = false
			runs = []regRun{first, last}
		} else if len(runs) > 1 {
			runs[0].boundRight = false
			runs[len(runs)-1].boundLeft = false
		}

		return []regAlt{{
			runs:           runs,
			exactWhole:     false,
			exactLeft:      a.exactLeft,
			exactRight:     a.exactRight,
			startsBoundary: a.startsBoundary,
			endsBoundary:   a.endsBoundary,
		}}
	}
	out := make([]regAlt, len(alts))
	for i, a := range alts {
		runs := cloneRegRuns(a.runs)
		out[i] = regAlt{
			runs:           runs,
			exactWhole:     false,
			exactLeft:      false,
			exactRight:     false,
			startsBoundary: allStart,
			endsBoundary:   allEnd,
		}
	}

	return out
}

func concatRegAlt(a, b regAlt) regAlt {
	if len(a.runs) == 0 && len(b.runs) == 0 {
		sb := a.startsBoundary
		if a.exactWhole {
			sb = sb || b.startsBoundary
		}
		eb := b.endsBoundary
		if b.exactWhole {
			eb = eb || a.endsBoundary
		}
		ew := a.exactWhole && b.exactWhole

		return regAlt{
			exactWhole:     ew,
			exactLeft:      ew,
			exactRight:     ew,
			startsBoundary: sb,
			endsBoundary:   eb,
		}
	}
	if len(a.runs) == 0 {
		runs := cloneRegRuns(b.runs)
		if b.exactLeft && a.endsBoundary {
			runs[0].boundLeft = true
		}
		sb := a.startsBoundary
		if a.exactWhole {
			sb = sb || b.startsBoundary
		}

		return regAlt{
			runs:           runs,
			exactWhole:     a.exactWhole && b.exactWhole,
			exactLeft:      a.exactWhole && b.exactLeft,
			exactRight:     b.exactRight,
			startsBoundary: sb,
			endsBoundary:   b.endsBoundary,
		}
	}
	if len(b.runs) == 0 {
		runs := cloneRegRuns(a.runs)
		if a.exactRight && b.startsBoundary {
			runs[len(runs)-1].boundRight = true
		}
		eb := b.endsBoundary
		if b.exactWhole {
			eb = eb || a.endsBoundary
		}

		return regAlt{
			runs:           runs,
			exactWhole:     a.exactWhole && b.exactWhole,
			exactLeft:      a.exactLeft,
			exactRight:     a.exactRight && b.exactWhole,
			startsBoundary: a.startsBoundary,
			endsBoundary:   eb,
		}
	}
	runs := cloneRegRuns(a.runs)
	if a.exactRight && b.exactLeft {
		last := len(runs) - 1
		runs[last].runes = append(runs[last].runes, b.runs[0].runes...)
		runs[last].boundRight = b.runs[0].boundRight
		for _, r := range b.runs[1:] {
			runs = append(runs, regRun{
				runes:      slices.Clone(r.runes),
				boundLeft:  r.boundLeft,
				boundRight: r.boundRight,
			})
		}
	} else {
		if a.exactRight && b.startsBoundary {
			runs[len(runs)-1].boundRight = true
		}
		for i, r := range b.runs {
			nr := regRun{
				runes:      slices.Clone(r.runes),
				boundLeft:  r.boundLeft,
				boundRight: r.boundRight,
			}
			if i == 0 && b.exactLeft && a.endsBoundary {
				nr.boundLeft = true
			}
			runs = append(runs, nr)
		}
	}

	return regAlt{
		runs:           runs,
		exactWhole:     a.exactWhole && b.exactWhole,
		exactLeft:      a.exactLeft,
		exactRight:     b.exactRight,
		startsBoundary: a.startsBoundary,
		endsBoundary:   b.endsBoundary,
	}
}

func collapseRegAlts(alts []regAlt) regAlt {
	if len(alts) == 0 {
		return regAlt{}
	}
	allStart, allEnd := true, true
	for _, a := range alts {
		allStart = allStart && a.startsBoundary
		allEnd = allEnd && a.endsBoundary
	}

	return regAlt{
		startsBoundary: allStart,
		endsBoundary:   allEnd,
	}
}

func cloneRegRuns(runs []regRun) []regRun {
	if len(runs) == 0 {
		return nil
	}
	out := make([]regRun, len(runs))
	for i, r := range runs {
		out[i] = regRun{
			runes:      slices.Clone(r.runes),
			boundLeft:  r.boundLeft,
			boundRight: r.boundRight,
		}
	}

	return out
}

func longestASCIISub(runs []regRun) string {
	var best []byte
	var cur []byte
	for _, run := range runs {
		cur = cur[:0]
		for _, sym := range run.runes {
			if !sym.asciiSub {
				if len(cur) > len(best) {
					best = append(best[:0], cur...)
				}
				cur = cur[:0]

				continue
			}
			b := byte(sym.r)
			if b >= 'A' && b <= 'Z' {
				b += 'a' - 'A'
			}
			cur = append(cur, b)
		}
		if len(cur) > len(best) {
			best = append(best[:0], cur...)
		}
	}

	return string(best)
}

func runsToProbes(runs []regRun, omitCovered bool) (wholeToks [][]byte, hashes, prefixes, ngrams []uint64, mask ByteMask) {
	var (
		foldBuf  []byte
		canonBuf []byte
	)
	for _, run := range runs {
		for start := 0; start < len(run.runes); {
			if run.runes[start].isSep {
				start++

				continue
			}
			end := start
			for end < len(run.runes) && !run.runes[end].isSep {
				end++
			}
			seg := run.runes[start:end]
			leftOK := start > 0 || run.boundLeft
			rightOK := end < len(run.runes) || run.boundRight

			allHashSafe := true
			for _, sym := range seg {
				if !sym.hashSafe {
					allHashSafe = false

					break
				}
			}

			if omitCovered && leftOK && rightOK && allHashSafe {
				foldBuf = foldBuf[:0]
				for _, sym := range seg {
					foldBuf = utf8.AppendRune(foldBuf, unicode.ToLower(sym.r))
				}
				if len(foldBuf) > 0 && !slices.ContainsFunc(wholeToks, func(w []byte) bool { return bytes.Equal(w, foldBuf) }) {
					wholeToks = append(wholeToks, slices.Clone(foldBuf))
				}
				start = end

				continue
			}

			skipLeading := 0
			if omitCovered && leftOK {
				// Check whether the leading MinPrefixLen folded bytes are hashSafe.
				foldBuf = foldBuf[:0]
				prefixOK := true
				for _, sym := range seg {
					if !sym.hashSafe {
						prefixOK = false

						break
					}
					foldBuf = utf8.AppendRune(foldBuf, unicode.ToLower(sym.r))
					if len(foldBuf) >= MinPrefixLen {
						break
					}
				}
				if prefixOK && len(foldBuf) >= MinPrefixLen {
					ph := PrefixHash(foldBuf[:MinPrefixLen])
					if ph != 0 && !slices.Contains(prefixes, ph) {
						prefixes = append(prefixes, ph)
					}
					// If the first MinPrefixLen canonical bytes equal folded bytes,
					// PrefixHash already covers the first 4-gram.
					canonBuf = canonBuf[:0]
					for _, sym := range seg {
						canonBuf = utf8.AppendRune(canonBuf, sym.canon)
						if len(canonBuf) >= MinPrefixLen {
							break
						}
					}
					if len(canonBuf) >= MinPrefixLen && bytes.Equal(canonBuf[:MinPrefixLen], foldBuf[:MinPrefixLen]) {
						skipLeading = 1
					}
				}
			}

			// Extract canonical 4-grams from non-whole-token runs.
			canonBuf = canonBuf[:0]
			segSkip := skipLeading
			flush := func() {
				if len(canonBuf) >= MinNgramLen {
					ngrams = appendDistinctNgrams(ngrams, canonBuf, &mask, segSkip)
				}
				canonBuf = canonBuf[:0]
				segSkip = 0
			}
			for _, sym := range seg {
				r := sym.canon
				if !tokenRune(r) || (r < 1<<16 && utf8.RuneLen(unicode.ToLower(r)) > 3) {
					flush()

					continue
				}
				canonBuf = utf8.AppendRune(canonBuf, r)
			}
			flush()
			start = end
		}
	}

	if len(wholeToks) > 0 {
		// Sort longest-first, matching Pattern.Tokens and AppendTokenWords order.
		slices.SortStableFunc(wholeToks, func(a, b []byte) int {
			return len(b) - len(a)
		})
		for _, tok := range wholeToks {
			hashes = AppendHashes(hashes, tok)
		}
	}

	return wholeToks, hashes, prefixes, ngrams, mask
}

// appendDistinctNgrams appends deduplicated 4-byte n-gram hashes from canonTok
// (skipping the first skipLeading grams, e.g. 1 when PrefixHashes already
// covers canonTok[:4]), placing non-overlapping stride-4 grams first so early
// probes test independent substrings, and records bytes in mask.
func appendDistinctNgrams(dst []uint64, canonTok []byte, mask *ByteMask, skipLeading int) []uint64 {
	if len(canonTok) < MinNgramLen {
		return dst
	}
	for _, b := range canonTok {
		mask.AddByte(b)
	}
	add := func(h uint64) {
		if h != 0 && !slices.Contains(dst, h) {
			dst = append(dst, h)
		}
	}
	end := len(canonTok) - MinNgramLen
	start := skipLeading
	if start > end {
		return dst
	}
	// First: non-overlapping 4-grams starting from start and end.
	for i := start; i <= end; i += MinNgramLen {
		add(NgramHash(canonTok[i : i+MinNgramLen]))
	}
	add(NgramHash(canonTok[end : end+MinNgramLen]))
	// Remaining overlapping 4-grams.
	for i := start; i <= end; i++ {
		if (i-start)%MinNgramLen != 0 && i != end {
			add(NgramHash(canonTok[i : i+MinNgramLen]))
		}
	}

	return dst
}

// NgramHashes appends the 4-byte canonical token n-gram hashes required by any
// text matching p that are not already covered as whole tokens by p.Tokens or
// as single-token prefixes by p.PrefixHashes.
func (p Pattern) NgramHashes(dst []uint64) []uint64 {
	ngrams, _ := p.ngramAndCharHashes(dst, nil, false)

	return ngrams
}

// CharHashes appends the 1-byte canonical character hashes required by any text
// matching p whenever p also requires at least one 4-byte n-gram (used to probe
// high-entropy columns whose 4-gram filter overflowed to character hashes).
func (p Pattern) CharHashes(dst []uint64) []uint64 {
	_, chars := p.ngramAndCharHashes(nil, dst, true)

	return chars
}

// Branches returns the per-branch token, prefix, n-gram, and character probes
// of a regular expression with 2..maxRegexpBranches alternatives when every
// branch requires at least one filter probe beyond the shared common probes.
func (p Pattern) Branches() []ProbeBranch {
	if p.token != nil {
		if p.token.reInfo != nil {
			return p.token.reInfo.branches
		}
		if p.token.fuzzy != nil {
			return p.token.fuzzy.branches
		}
	}
	if p.reInfo != nil {
		return p.reInfo.branches
	}

	return nil
}

func (p Pattern) ngramAndCharHashes(dstNgrams, dstChars []uint64, wantChars bool) ([]uint64, []uint64) {
	if p.phrase != nil {
		return dstNgrams, dstChars
	}
	if p.token != nil {
		if p.token.never || p.token.fuzzy != nil {
			return dstNgrams, dstChars
		}
		if p.token.reInfo != nil {
			dstNgrams = append(dstNgrams, p.token.reInfo.ngrams...)
			if wantChars {
				dstChars = append(dstChars, p.token.reInfo.chars...)
			}

			return dstNgrams, dstChars
		}
		if p.token.glob != nil {
			pat := p.token.glob.pat
			var mask ByteMask
			var canonBuf []byte
			baseLen := len(dstNgrams)
			firstSeg := true
			for start := 0; start < len(pat); {
				if pat[start] == '*' || pat[start] == '?' {
					firstSeg = false
					start++

					continue
				}
				end := start
				for end < len(pat) && pat[end] != '*' && pat[end] != '?' {
					end++
				}
				canonBuf = appendCanon(canonBuf[:0], pat[start:end])
				skip := 0
				if firstSeg && end >= MinPrefixLen && bytes.Equal(canonBuf, pat[start:end]) && len(p.PrefixHashes(nil)) > 0 {
					skip = 1
				}
				dstNgrams = appendDistinctNgrams(dstNgrams, canonBuf, &mask, skip)
				firstSeg = false
				start = end
			}
			if wantChars && len(dstNgrams) > baseLen {
				dstChars = mask.AppendHashes(dstChars)
			}
		}

		return dstNgrams, dstChars
	}
	if p.re != nil {
		if p.reInfo == nil || len(p.reInfo.ngrams) == 0 {
			return dstNgrams, dstChars
		}
		// Omit n-grams of tokens already probed as whole tokens by p.Tokens().
		whole := p.tokens()
		if len(whole) == 0 {
			dstNgrams = append(dstNgrams, p.reInfo.ngrams...)
			if wantChars {
				dstChars = append(dstChars, p.reInfo.chars...)
			}

			return dstNgrams, dstChars
		}
		var covered []uint64
		var coveredMask ByteMask
		var buf []byte
		for _, w := range whole {
			buf = appendCanon(buf[:0], w)
			covered = appendDistinctNgrams(covered, buf, &coveredMask, 0)
		}
		added := false
		for _, h := range p.reInfo.ngrams {
			if !slices.Contains(covered, h) {
				dstNgrams = append(dstNgrams, h)
				added = true
			}
		}
		if wantChars && added {
			dstChars = append(dstChars, p.reInfo.chars...)
		}

		return dstNgrams, dstChars
	}

	// Plain byte pattern (Substring, Word, Prefix).
	if len(p.needle) == 0 {
		return dstNgrams, dstChars
	}
	clean := trimPartialRunes(p.needle)
	if len(clean) < MinNgramLen {
		return dstNgrams, dstChars
	}
	allTokens := splitTokens(nil, clean)
	if len(allTokens) == 0 {
		return dstNgrams, dstChars
	}
	// A single-token Prefix (such as Glob("erro*") -> Prefix("erro").IgnoreCase())
	// is already handled in the main word+prefix filter stripe without touching
	// the n-gram filter stripe.
	if len(allTokens) == 1 && p.wordStart && !p.wordEnd && len(p.PrefixHashes(nil)) > 0 {
		return dstNgrams, dstChars
	}
	whole := p.tokens()
	hasPrefix := len(p.PrefixHashes(nil)) > 0
	var (
		mask     ByteMask
		canonBuf []byte
		baseLen  = len(dstNgrams)
	)
	for idx, tok := range allTokens {
		if slices.ContainsFunc(whole, func(w []byte) bool {
			return len(w) == len(tok) && &w[0] == &tok[0]
		}) {
			continue
		}
		canonBuf = appendCanon(canonBuf[:0], tok)
		if len(canonBuf) < MinNgramLen {
			continue
		}
		skip := 0
		if hasPrefix && idx == len(allTokens)-1 {
			// PrefixHashes already covers the leading 4 bytes of the trailing
			// prefix token when its folded bytes equal canonical bytes.
			if isASCII(tok) && !bytes.ContainsAny(tok, "ikIK") {
				skip = 1
			}
		}
		dstNgrams = appendDistinctNgrams(dstNgrams, canonBuf, &mask, skip)
	}
	if wantChars && len(dstNgrams) > baseLen {
		dstChars = mask.AppendHashes(dstChars)
	}

	return dstNgrams, dstChars
}

// trimPartialRunes strips leading UTF-8 continuation bytes and trailing
// incomplete UTF-8 multi-byte sequences that could merge with adjacent bytes in
// the searched text.
func trimPartialRunes(b []byte) []byte {
	before := pieceBefore(b)
	if before >= len(b) {
		return nil
	}
	b = b[before:]
	after := pieceAfter(b)
	if after >= len(b) {
		return nil
	}

	return b[:len(b)-after]
}
