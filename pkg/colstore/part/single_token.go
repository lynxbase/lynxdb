package part

import (
	"bytes"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// singleTokenMetaSize is the encoded size of per-block single-token
	// metadata appended at the end of a flagSingleToken column's directory
	// statistics: one little-endian uint64 packing:
	//   bits  0..35: folded ASCII token character mask ('0'..'9' in 0..9, 'a'..'z' in 10..35)
	//   bits 36..49: tokMin (14 bits, 1..16383; lower bound on non-empty token length)
	//   bits 50..63: tokMax (14 bits, 1..16383; 16383 means unbounded >= 16383)
	singleTokenMetaSize = 8

	singleTokenCharMaskBits = 36
	singleTokenCharMaskAll  = uint64(1)<<singleTokenCharMaskBits - 1
	singleTokenLenBits      = 14
	singleTokenLenCap       = (1 << singleTokenLenBits) - 1
	singleTokenMinShift     = 36
	singleTokenMaxShift     = 50
	singleTokenUpperBit     = uint64(1) << 63

	validExtFlags = flagSingleToken | flagSingleTokenLower
)

// singleTokenBit maps each ASCII token byte to its bit in the 36-bit folded
// character mask (with singleTokenUpperBit set for 'A'..'Z'), or 0 for any
// separator or non-ASCII byte.
var singleTokenBit = func() (t [256]uint64) {
	for c := byte('0'); c <= '9'; c++ {
		t[c] = uint64(1) << uint(c-'0')
	}
	for c := byte('a'); c <= 'z'; c++ {
		bit := uint64(1) << uint(10+(c-'a'))
		t[c] = bit
		t[c-'a'+'A'] = bit | singleTokenUpperBit
	}

	return t
}()

// singleTokenLowerBit maps each lowercase ASCII token byte ('0'..'9', 'a'..'z')
// to its bit in the 36-bit folded character mask, or 0 for all other bytes.
var singleTokenLowerBit = func() (t [256]uint64) {
	for c := byte('0'); c <= '9'; c++ {
		t[c] = uint64(1) << uint(c-'0')
	}
	for c := byte('a'); c <= 'z'; c++ {
		t[c] = uint64(1) << uint(10+(c-'a'))
	}

	return t
}()

// scanSingleTokenBytes checks whether s consists solely of ASCII token bytes
// ([0-9a-zA-Z]) and returns the union of singleTokenBit over s.
func scanSingleTokenBytes(s []byte) (uint64, bool) {
	var mask uint64
	i := 0
	for ; i+4 <= len(s); i += 4 {
		w := s[i : i+4 : i+4]
		b0 := singleTokenBit[w[0]]
		b1 := singleTokenBit[w[1]]
		b2 := singleTokenBit[w[2]]
		b3 := singleTokenBit[w[3]]
		if b0 == 0 || b1 == 0 || b2 == 0 || b3 == 0 {
			return 0, false
		}
		mask |= b0 | b1 | b2 | b3
	}
	for ; i < len(s); i++ {
		b := singleTokenBit[s[i]]
		if b == 0 {
			return 0, false
		}
		mask |= b
	}

	return mask, true
}

func packSingleTokenMeta(charMask uint64, minLen, maxLen int) uint64 {
	lo := min(minLen, singleTokenLenCap)
	hi := min(maxLen, singleTokenLenCap)

	return (charMask & singleTokenCharMaskAll) |
		uint64(lo)<<singleTokenMinShift |
		uint64(hi)<<singleTokenMaxShift
}

func unpackSingleTokenMeta(meta uint64) (charMask uint64, tokMin, tokMax int, ok bool) {
	charMask = meta & singleTokenCharMaskAll
	tokMin = int((meta >> singleTokenMinShift) & singleTokenLenCap)
	tokMax = int((meta >> singleTokenMaxShift) & singleTokenLenCap)
	ok = charMask != 0 && tokMin >= 1 && tokMin <= tokMax

	return charMask, tokMin, tokMax, ok
}

// singleTokenAcc tracks whether every non-empty string value in a block
// consists of a single ASCII token, accumulating length bounds, folded
// character mask, and exactLower status.
type singleTokenAcc struct {
	mask     uint64
	minLen   int
	maxLen   int
	nonEmpty bool
	failed   bool
}

func (a *singleTokenAcc) add(s []byte) {
	if a.failed || len(s) == 0 {
		return
	}
	m, ok := scanSingleTokenBytes(s)
	if !ok {
		a.failed = true

		return
	}
	a.mask |= m
	if !a.nonEmpty {
		a.minLen, a.maxLen, a.nonEmpty = len(s), len(s), true
	} else {
		if len(s) < a.minLen {
			a.minLen = len(s)
		}
		if len(s) > a.maxLen {
			a.maxLen = len(s)
		}
	}
}

func (a *singleTokenAcc) ok() bool {
	return !a.failed && a.nonEmpty
}

func (a *singleTokenAcc) exactLower() bool {
	return a.ok() && a.mask&singleTokenUpperBit == 0
}

func (a *singleTokenAcc) apply(ent *dirEntry) {
	if !a.ok() || ent.kind != vec.KindString || ent.enc == encConst {
		return
	}
	ent.extFlags |= flagSingleToken
	if a.mask&singleTokenUpperBit == 0 {
		ent.extFlags |= flagSingleTokenLower
	}
	ent.singleTokenMeta = packSingleTokenMeta(a.mask&singleTokenCharMaskAll, a.minLen, a.maxLen)
}

// scanSingleTokenColumn scans c and reports single-token metadata when every
// non-empty value of c is a single ASCII token. Multi-word text columns reject
// on the first separator byte of their first value.
func scanSingleTokenColumn(c *shred.Column) singleTokenAcc {
	var acc singleTokenAcc
	if c.Kind != vec.KindString {
		acc.failed = true

		return acc
	}
	for i := 0; i < c.Count; i++ {
		acc.add(c.Bytes(i))
		if acc.failed {
			return acc
		}
	}

	return acc
}

// SingleToken reports whether c is a non-constant string column whose every
// non-empty value consists of a single ASCII token ([0-9a-zA-Z]+).
func (c *ColumnRef) SingleToken() bool {
	return !c.bad && c.Kind == vec.KindString && c.extFlags&flagSingleToken != 0
}

// SingleTokenLower reports whether c is a SingleToken column whose every
// non-empty value is strictly lowercase ASCII ([0-9a-z]+), making
// case-insensitive whole-word matches identical to exact byte equality.
func (c *ColumnRef) SingleTokenLower() bool {
	return c.SingleToken() && c.extFlags&flagSingleTokenLower != 0
}

// SingleTokenBounds returns the token length bounds and 36-bit folded ASCII
// character mask of a SingleToken column. When tokMax == singleTokenLenCap
// (16383), the upper length is unbounded.
func (c *ColumnRef) SingleTokenBounds() (tokMin, tokMax int, charMask uint64, ok bool) {
	if !c.SingleToken() {
		return 0, 0, 0, false
	}
	charMask, tokMin, tokMax, ok = unpackSingleTokenMeta(c.singleTokenMeta)

	return tokMin, tokMax, charMask, ok
}

// MayHoldWords reports whether a SingleToken column may hold a value matching
// the required folded whole words and/or folded token prefix. Returns true for
// non-SingleToken columns.
func (c *ColumnRef) MayHoldWords(words [][]byte, prefix []byte) bool {
	if !c.SingleToken() {
		return true
	}
	charMask := c.singleTokenMeta & singleTokenCharMaskAll
	tokMin := int((c.singleTokenMeta >> singleTokenMinShift) & singleTokenLenCap)
	tokMax := int((c.singleTokenMeta >> singleTokenMaxShift) & singleTokenLenCap)

	if len(words) > 1 {
		// Every non-empty value holds exactly one token and zero separators.
		return false
	}
	if len(words) == 1 {
		w := words[0]
		if len(w) < tokMin || (tokMax < singleTokenLenCap && len(w) > tokMax) {
			return false
		}
		for _, b := range w {
			bit := singleTokenLowerBit[b]
			if bit == 0 || charMask&bit == 0 {
				return false
			}
		}
	}
	if len(prefix) > 0 {
		if tokMax < singleTokenLenCap && len(prefix) > tokMax {
			return false
		}
		for _, b := range prefix {
			bit := singleTokenLowerBit[b]
			if bit == 0 || charMask&bit == 0 {
				return false
			}
		}
	}

	return true
}

// MayHoldMatch extends MayHoldWords with an exact-case substring check for
// unanchored Substring patterns (e.g. contains(col, sub)).
func (c *ColumnRef) MayHoldMatch(words [][]byte, prefix, exactSub []byte) bool {
	if !c.MayHoldWords(words, prefix) {
		return false
	}
	if len(exactSub) == 0 || !c.SingleToken() {
		return true
	}
	charMask := c.singleTokenMeta & singleTokenCharMaskAll
	tokMax := int((c.singleTokenMeta >> singleTokenMaxShift) & singleTokenLenCap)
	if tokMax < singleTokenLenCap && len(exactSub) > tokMax {
		return false
	}
	lowerOnly := c.extFlags&flagSingleTokenLower != 0
	for _, b := range exactSub {
		bit := singleTokenBit[b]
		if bit == 0 || charMask&bit == 0 {
			return false
		}
		if lowerOnly && bit&singleTokenUpperBit != 0 {
			return false
		}
	}

	return true
}

// MayEqualBytes reports whether c may hold a string equal to want, using
// per-block constant values, string prefix bounds, and single-token metadata.
func (c *ColumnRef) MayEqualBytes(want []byte) bool {
	if c.Const() {
		return bytes.Equal(c.ConstBytes(), want)
	}
	if c.HasStringBounds() {
		lit := MakeStrPrefix(want)
		if cLo, _ := CompareStrPrefix(c.MinStrPrefix(), lit); cLo > 0 {
			return false
		}
		if cHi, _ := CompareStrPrefix(c.MaxStrPrefix(), lit); cHi < 0 {
			return false
		}
	}
	if len(want) == 0 || !c.SingleToken() {
		return true
	}
	charMask := c.singleTokenMeta & singleTokenCharMaskAll
	tokMin := int((c.singleTokenMeta >> singleTokenMinShift) & singleTokenLenCap)
	tokMax := int((c.singleTokenMeta >> singleTokenMaxShift) & singleTokenLenCap)
	if len(want) < tokMin || (tokMax < singleTokenLenCap && len(want) > tokMax) {
		return false
	}
	lowerOnly := c.extFlags&flagSingleTokenLower != 0
	for _, b := range want {
		bit := singleTokenBit[b]
		if bit == 0 || charMask&bit == 0 {
			return false
		}
		if lowerOnly && bit&singleTokenUpperBit != 0 {
			return false
		}
	}

	return true
}
