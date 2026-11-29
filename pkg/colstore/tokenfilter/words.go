package tokenfilter

import (
	"encoding/binary"
	"math/bits"
)

// MaxWords is the most words a Words matcher takes.
const MaxWords = 64

// Words finds, in one pass over a value, which of up to MaxWords words it
// holds, each matched as Word(w).IgnoreCase() matches it: a token of ASCII
// letters and digits in any case, with no letter or digit beside it.
//
// As Teddy does (Hyperscan, NSDI'19), the first three bytes at a position
// select the words that may start there through one table per byte, and the
// survivors are compared. Only positions where a token may start are tried:
// an ASCII letter or digit after a byte that is not one, found eight bytes at
// a time. A byte outside ASCII counts as a separator there, which only adds
// positions; the comparison checks the true boundaries. On values of log text
// one pass for three words or more is faster than a pass per word.
type Words struct {
	t     [3][256]uint64
	words [][]byte
	// masks has 0x20 under each letter of a word, for equalFold.
	masks [][]byte
	all   uint64
}

// ASCIIWord returns the word of a pattern that a Words matcher can take: a
// whole token of ASCII letters and digits matched without regard to case.
func (p Pattern) ASCIIWord() (string, bool) {
	if p.re != nil || !p.fold || p.foldMask == nil || !p.wordStart || !p.wordEnd || len(p.needle) == 0 {
		return "", false
	}
	for _, c := range p.needle {
		if asciiFold[c] != c {
			return "", false
		}
	}

	return string(p.needle), true
}

// NewWords returns the matcher of words, each lowercase ASCII letters and
// digits as ASCIIWord returns them; it panics for more than MaxWords.
func NewWords(words []string) *Words {
	if len(words) > MaxWords {
		panic("tokenfilter: more than MaxWords words")
	}
	ws := &Words{}
	for j, w := range words {
		lw := []byte(w)
		mask := make([]byte, len(lw))
		for i, c := range lw {
			if c >= 'a' && c <= 'z' {
				mask[i] = 0x20
			}
		}
		ws.words = append(ws.words, lw)
		ws.masks = append(ws.masks, mask)
		ws.all |= 1 << j
		for k := range ws.t {
			if k >= len(lw) {
				// A word shorter than three bytes matches whatever follows
				// it in the table; the comparison checks its end.
				for c := range ws.t[k] {
					ws.t[k][c] |= 1 << j
				}

				continue
			}
			c := lw[k]
			ws.t[k][c] |= 1 << j
			if c >= 'a' && c <= 'z' {
				ws.t[k][c-'a'+'A'] |= 1 << j
			}
		}
	}

	return ws
}

// verify returns the words of cand that occur as whole tokens at i.
func (ws *Words) verify(text []byte, i int, cand uint64) uint64 {
	var found uint64
	for ; cand != 0; cand &= cand - 1 {
		j := bits.TrailingZeros64(cand)
		w := ws.words[j]
		if i+len(w) <= len(text) && equalFold(text[i:i+len(w)], w, ws.masks[j]) &&
			!tokenRuneBefore(text, i) && !tokenRuneAt(text, i+len(w)) {
			found |= 1 << j
		}
	}

	return found
}

// candidates narrows m, the words that may start at i by its first byte, by
// the next two bytes.
func (ws *Words) candidates(text []byte, i int, m uint64) uint64 {
	if i+2 < len(text) {
		return m & ws.t[1][text[i+1]] & ws.t[2][text[i+2]]
	}
	// Past the end the tables read a zero byte, which only words shorter
	// than three bytes accept.
	if i+1 < len(text) {
		return m & ws.t[1][text[i+1]] & ws.t[2][0]
	}

	return m & ws.t[1][0] & ws.t[2][0]
}

// Holds returns the words that value holds, bit j for word j; it stops
// once it has found them all, or every word of stop.
func (ws *Words) Holds(value []byte, stop uint64) uint64 {
	var found uint64
	n := len(value)
	var prev uint64 // 0x80 when the byte before the window is a letter or digit
	for i := 0; i < n; i += 8 {
		var w uint64
		if i+8 <= n {
			w = binary.LittleEndian.Uint64(value[i:])
		} else {
			w = loadTail(value, n-i)
		}
		ascii := ^w & highBits
		folded := w | lowBits*0x20
		letter := ge(folded, 'a') &^ ge(folded, 'z'+1)
		// The zero bytes that pad a short tail are separators.
		alnum := (letter | ge(w, '0')&^ge(w, '9'+1)) & ascii
		starts := alnum &^ (alnum<<8 | prev)
		prev = alnum >> 56
		for ; starts != 0; starts &= starts - 1 {
			at := i + bits.TrailingZeros64(starts)>>3
			m := ws.t[0][value[at]] &^ found
			if m == 0 {
				continue
			}
			if m = ws.candidates(value, at, m); m != 0 {
				if found |= ws.verify(value, at, m); found == ws.all || found&stop != 0 {
					return found
				}
			}
		}
	}

	return found
}

// AppendHolders appends to dst, in ascending order, every i for which the
// value data[offsets[i]:offsets[i+1]] holds one of the words.
func (ws *Words) AppendHolders(dst, offsets []uint32, data []byte) []uint32 {
	for i := 0; i+1 < len(offsets); i++ {
		if ws.Holds(data[offsets[i]:offsets[i+1]], ws.all) != 0 {
			dst = append(dst, uint32(i))
		}
	}

	return dst
}
