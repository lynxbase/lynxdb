package tokenfilter

import (
	"bytes"
	"encoding/binary"
	"sort"
	"unicode"
	"unicode/utf8"
)

// FoldedWord returns the folded bytes of token, one token of a text as
// AppendHashesSpans bounds it, as one word, little-endian, when they are eight
// ASCII bytes or fewer.
func FoldedWord(token []byte) (uint64, bool) {
	if len(token) == 0 || len(token) > 8 {
		return 0, false
	}
	w := loadTail(token, len(token))
	if w&highBits != 0 {
		return 0, false
	}

	return foldWord(w), true
}

// AppendFolded appends to dst the bytes that the hash of token, one token of
// a text as AppendHashesSpans bounds it, is taken over: its runes lowercased, but
// for U+0130 and U+212A in a token whose other runes lowercase into ASCII.
func AppendFolded(dst, token []byte) []byte {
	// A token of ASCII, as most are, folds eight bytes at a time.
	if fold := foldedASCII(dst, token); fold != nil {
		return fold
	}
	ascii := true
	for i := 0; i < len(token) && ascii; {
		if token[i] < utf8.RuneSelf {
			i++

			continue
		}
		r, size := utf8.DecodeRune(token[i:])
		i += size
		ascii = unicode.ToLower(r) < utf8.RuneSelf
	}
	if !ascii {
		return appendLowered(dst, token)
	}
	for i := 0; i < len(token); {
		if c := token[i]; c < utf8.RuneSelf {
			dst = append(dst, asciiFold[c])
			i++

			continue
		}
		r, size := utf8.DecodeRune(token[i:])
		i += size
		if !foldsToASCII(r) {
			r = unicode.ToLower(r)
		}
		dst = utf8.AppendRune(dst, r)
	}

	return dst
}

// appendLowered appends token with every rune lowercased, as the hasher
// lowers it: through its tables for runes of two and three bytes.
func appendLowered(dst, token []byte) []byte {
	for i := 0; i < len(token); {
		c := token[i]
		var entry uint32
		size := 0
		switch {
		case c < utf8.RuneSelf:
			dst = append(dst, asciiFold[c])
			i++

			continue
		case c >= 0xC2 && c <= 0xDF && i+1 < len(token) && token[i+1]&0xC0 == 0x80:
			entry, size = fold2[uint32(c&0x1F)<<6|uint32(token[i+1]&0x3F)], 2
		case c >= 0xE0 && c <= 0xEF && i+2 < len(token) && token[i+1]&0xC0 == 0x80 && token[i+2]&0xC0 == 0x80:
			if r := uint32(c&0x0F)<<12 | uint32(token[i+1]&0x3F)<<6 | uint32(token[i+2]&0x3F); r >= 1<<11 && (r < 0xD800 || r > 0xDFFF) {
				entry, size = loadFold3()[r], 3
			}
		}
		if entry != 0 {
			n := int(entry>>foldShift) & foldCount
			dst = append(dst, byte(entry), byte(entry>>8), byte(entry>>16))[:len(dst)+n]
			i += size

			continue
		}
		r, size := utf8.DecodeRune(token[i:])
		i += size
		dst = utf8.AppendRune(dst, unicode.ToLower(r))
	}

	return dst
}

// foldedASCII appends the folded bytes of token to dst when it is ASCII,
// and returns nil otherwise.
func foldedASCII(dst, token []byte) []byte {
	i, high := 0, uint64(0)
	for ; i+8 <= len(token); i += 8 {
		high |= binary.LittleEndian.Uint64(token[i:])
	}
	for _, c := range token[i:] {
		high |= uint64(c)
	}
	if high&highBits != 0 {
		return nil
	}
	at := len(dst)
	dst = append(dst, token...)
	out := dst[at:]
	for i = 0; i+8 <= len(out); i += 8 {
		binary.LittleEndian.PutUint64(out[i:], foldWord(binary.LittleEndian.Uint64(out[i:])))
	}
	for ; i < len(out); i++ {
		out[i] = asciiFold[out[i]]
	}

	return dst
}

// AppendWord appends to dst the folded bytes of the one token that a text
// holds exactly when it holds the pattern, a whole word of one token that
// ignores case, and reports whether there is one.
func (p Pattern) AppendWord(dst []byte) ([]byte, bool) {
	if !p.oneToken() {
		return dst, false
	}

	return AppendFolded(dst, p.needle), true
}

// AppendPrefix appends to dst the folded bytes of the single token prefix that
// a text holds when one of its tokens starts with it, ignoring case, and
// reports whether p is such a prefix pattern.
func (p Pattern) AppendPrefix(dst []byte) ([]byte, bool) {
	if !p.onePrefix() {
		return dst, false
	}

	return AppendFolded(dst, p.needle), true
}

// PrefixHasIK reports whether p is an all-ASCII case-insensitive prefix
// containing 'i' or 'k'. In a WordIndex, non-ASCII words containing U+0130 (İ)
// or U+212A (K) alongside another non-ASCII rune fold to 'i' or 'k' even
// though an ASCII-only matcher does not fold them.
func (p Pattern) PrefixHasIK() bool {
	return p.foldMask != nil && bytes.ContainsAny(p.needle, "ik")
}

// AppendTokenWords appends to dst the folded bytes of each token whose hash
// Tokens gives, in its order.
func (p Pattern) AppendTokenWords(dst [][]byte) [][]byte {
	tokens := p.tokens()
	sort.SliceStable(tokens, func(i, j int) bool { return len(tokens[i]) > len(tokens[j]) })
	for _, token := range tokens {
		dst = append(dst, AppendFolded(nil, token))
	}

	return dst
}

// FoldsTo reports whether token, one token of a text as AppendHashesSpans
// bounds it, folds to the bytes word: whether it is the token that AppendFolded
// gave word for. An ASCII token is folded and compared eight bytes at a
// time.
func FoldsTo(token, word []byte) bool {
	if len(token) == len(word) {
		i := 0
		for ; i+8 <= len(token); i += 8 {
			w := binary.LittleEndian.Uint64(token[i:])
			if w&highBits != 0 {
				break
			}
			if foldWord(w) != binary.LittleEndian.Uint64(word[i:]) {
				return false
			}
		}
		if i+8 > len(token) {
			if rest := len(token) - i; rest == 0 {
				return true
			} else if w := loadTail(token[i:], rest); w&highBits == 0 {
				return foldWord(w) == loadTail(word[i:], rest)
			}
		}
	}
	if isASCII(token) {
		return false
	}
	var buf [64]byte

	return bytes.Equal(AppendFolded(buf[:0], token), word)
}

// FoldASCII returns w, eight bytes of ASCII, little-endian, with their
// letters lowercased.
func FoldASCII(w uint64) uint64 { return foldWord(w) }

// foldWord lowercases the ASCII letters of a word of ASCII bytes.
func foldWord(w uint64) uint64 {
	folded := w | lowBits*0x20
	letter := ge(folded, 'a') &^ ge(folded, 'z'+1)

	return w | letter>>2
}
