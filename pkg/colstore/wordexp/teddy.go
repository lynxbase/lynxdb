package wordexp

import (
	"encoding/binary"
	"math/bits"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// teddy finds which of up to 64 ASCII words occur in a text as whole
// tokens, in any letter case. As Teddy does (Hyperscan, NSDI'19), it maps
// the first three bytes at a position to the set of words that may start
// there with one table per byte, ANDs the sets and verifies what remains.
// Without the byte shuffles of SIMD the tables are read one byte at a time.
// With starts set, only positions where a token may start are tried; they
// come eight bytes at a time from SWAR masks.
type teddy struct {
	t     [3][256]uint64
	words [][]byte
	// masks has 0x20 under each letter of a word, for equalFold.
	masks [][]byte
	all   uint64
}

func newTeddy(words []string) *teddy {
	td := &teddy{}
	if len(words) > 64 {
		panic("teddy: more than 64 words")
	}
	for j, w := range words {
		lw := []byte(w)
		mask := make([]byte, len(lw))
		for i, c := range lw {
			if c >= 'A' && c <= 'Z' {
				lw[i] = c + 'a' - 'A'
			}
			if lw[i] >= 'a' && lw[i] <= 'z' {
				mask[i] = 0x20
			}
			if lw[i] >= utf8.RuneSelf {
				panic("teddy: a word outside ASCII")
			}
		}
		td.words = append(td.words, lw)
		td.masks = append(td.masks, mask)
		td.all |= 1 << j
		for k := range td.t {
			if k >= len(lw) {
				for c := range td.t[k] {
					td.t[k][c] |= 1 << j
				}

				continue
			}
			c := lw[k]
			td.t[k][c] |= 1 << j
			if c >= 'a' && c <= 'z' {
				td.t[k][c-'a'+'A'] |= 1 << j
			}
		}
	}

	return td
}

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

func tokenAt(text []byte, i int) bool {
	if i >= len(text) {
		return false
	}
	if c := text[i]; c < utf8.RuneSelf {
		return c >= '0' && c <= '9' || c|0x20 >= 'a' && c|0x20 <= 'z'
	}
	r, _ := utf8.DecodeRune(text[i:])

	return tokenfilter.IsTokenRune(r)
}

func tokenBefore(text []byte, i int) bool {
	if i <= 0 {
		return false
	}
	if c := text[i-1]; c < utf8.RuneSelf {
		return c >= '0' && c <= '9' || c|0x20 >= 'a' && c|0x20 <= 'z'
	}
	r, _ := utf8.DecodeLastRune(text[:i])

	return tokenfilter.IsTokenRune(r)
}

// verify returns the words of cand that occur as whole tokens at i.
func (td *teddy) verify(text []byte, i int, cand uint64) uint64 {
	var found uint64
	for ; cand != 0; cand &= cand - 1 {
		j := bits.TrailingZeros64(cand)
		w := td.words[j]
		if i+len(w) <= len(text) && equalFold(text[i:i+len(w)], w, td.masks[j]) &&
			!tokenBefore(text, i) && !tokenAt(text, i+len(w)) {
			found |= 1 << j
		}
	}

	return found
}

func (td *teddy) at(text []byte, i int) uint64 {
	m := td.t[0][text[i]]
	if i+1 < len(text) {
		m &= td.t[1][text[i+1]]
	} else {
		m &= td.t[1][0]
	}
	if i+2 < len(text) {
		m &= td.t[2][text[i+2]]
	} else {
		m &= td.t[2][0]
	}

	return m
}

// scan returns the words that occur in text, trying every position.
func (td *teddy) scan(text []byte) uint64 {
	var found uint64
	n := len(text)
	i := 0
	for ; i+2 < n; i++ {
		m := td.t[0][text[i]] & td.t[1][text[i+1]] & td.t[2][text[i+2]] &^ found
		if m != 0 {
			if found |= td.verify(text, i, m); found == td.all {
				return found
			}
		}
	}
	for ; i < n; i++ {
		if m := td.at(text, i) &^ found; m != 0 {
			found |= td.verify(text, i, m)
		}
	}

	return found
}

// scanStarts returns the words that occur in text, trying only positions
// that start a token: an ASCII letter or digit after a byte that is not
// one. A byte outside ASCII counts as a separator here, which can only add
// positions; verify decides the true boundaries.
func (td *teddy) scanStarts(text []byte) uint64 {
	var found uint64
	n := len(text)
	var prev uint64 // 0x80 when the byte before the window is a letter or digit
	for i := 0; i < n; i += 8 {
		var w uint64
		if i+8 <= n {
			w = binary.LittleEndian.Uint64(text[i:])
		} else {
			var buf [8]byte
			copy(buf[:], text[i:])
			w = binary.LittleEndian.Uint64(buf[:])
		}
		ascii := ^w & highBits
		folded := w | lowBits*0x20
		letter := ge(folded, 'a') &^ ge(folded, 'z'+1)
		alnum := (letter | ge(w, '0')&^ge(w, '9'+1)) & ascii
		starts := alnum &^ (alnum<<8 | prev)
		prev = alnum >> 56
		for ; starts != 0; starts &= starts - 1 {
			at := i + bits.TrailingZeros64(starts)>>3
			if m := td.at(text, at) &^ found; m != 0 {
				if found |= td.verify(text, at, m); found == td.all {
					return found
				}
			}
		}
	}

	return found
}

const (
	lowBits  = 0x0101010101010101
	highBits = 0x8080808080808080
)

// ge sets the high bit of every byte of an ASCII word that is at least c.
func ge(x, c uint64) uint64 { return ((x | highBits) - lowBits*c) & highBits }
