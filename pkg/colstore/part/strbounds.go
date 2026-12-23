package part

import (
	"encoding/binary"
	"strconv"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// strBoundsSize is the encoded size of per-block string prefix bounds:
	// 8-byte minPrefix + 8-byte maxPrefix + 1-byte meta.
	strBoundsSize = 17

	// strMetaHasNumeric is bit 7 of the 1-byte string bounds metadata.
	// Bits 0..6 encode maxTag*10 + minTag (0..99), where each tag is
	// min(len(s), 9): 0..8 for exact lengths and 9 for strings > 8 bytes.
	strMetaHasNumeric uint8 = 0x80
	strMetaTagMask    uint8 = 0x7F
	strMetaMaxTags    uint8 = 100
)

// StrPrefix is an order-preserving 8-byte prefix summary of a byte string.
// Prefix holds the first min(len(s), 8) bytes in big-endian order, zero-padded
// on the right; Tag holds min(len(s), 9), distinguishing exact lengths 0..8
// from strings longer than 8 bytes (tag 9).
//
// Ordered lexicographically by (Prefix, Tag), MakeStrPrefix is monotone with
// respect to bytes.Compare:
//   - a < b implies MakeStrPrefix(a) <= MakeStrPrefix(b),
//   - MakeStrPrefix(a) < MakeStrPrefix(b) implies a < b strictly,
//   - MakeStrPrefix(a) == MakeStrPrefix(b) with Tag <= 8 implies a == b.
type StrPrefix struct {
	Prefix uint64
	Tag    uint8
}

// MakeStrPrefix computes the order-preserving 8-byte prefix summary of s.
func MakeStrPrefix(s []byte) StrPrefix {
	n := len(s)
	if n >= 8 {
		tag := uint8(8)
		if n > 8 {
			tag = 9
		}

		return StrPrefix{Prefix: binary.BigEndian.Uint64(s), Tag: tag}
	}
	var pfx uint64
	for i := 0; i < n; i++ {
		pfx |= uint64(s[i]) << (56 - 8*uint(i))
	}

	return StrPrefix{Prefix: pfx, Tag: uint8(n)}
}

// CompareStrPrefix compares two prefix summaries. When cmp != 0, exact is true
// and the underlying strings strictly share that order. When cmp == 0, exact is
// true iff both strings have length <= 8 and are therefore byte-identical; when
// exact is false, both strings share their first 8 bytes and exceed 8 bytes.
func CompareStrPrefix(a, b StrPrefix) (cmp int, exact bool) {
	if a.Prefix != b.Prefix {
		if a.Prefix < b.Prefix {
			return -1, true
		}

		return 1, true
	}
	if a.Tag != b.Tag {
		if a.Tag < b.Tag {
			return -1, true
		}

		return 1, true
	}

	return 0, a.Tag <= 8
}

func packStrMeta(minTag, maxTag uint8, hasNumeric bool) uint8 {
	m := maxTag*10 + minTag
	if hasNumeric {
		m |= strMetaHasNumeric
	}

	return m
}

func unpackStrMeta(meta uint8) (minTag, maxTag uint8, hasNumeric, ok bool) {
	tags := meta & strMetaTagMask
	if tags >= strMetaMaxTags {
		return 0, 0, false, false
	}

	return tags % 10, tags / 10, meta&strMetaHasNumeric != 0, true
}

// IsNumericText reports whether s parses as a number under PPL sort/comparison
// rules (optional ASCII whitespace around a decimal int64 or finite float64).
// It matches exec.numberText exactly without allocating on non-numeric inputs.
func IsNumericText(s []byte) bool {
	if len(s) == 0 {
		return false
	}
	// Every byte that can start a numeric string ('\t'=9, '\n'=10, '\r'=13,
	// ' '=32, '+'=43, '-'=45, '.'=46, '0'..'9'=48..57) is <= '9'.
	if s[0] > '9' {
		return false
	}
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\t' || s[0] == '\n' || s[0] == '\r') {
		s = s[1:]
	}
	for len(s) > 0 && (s[len(s)-1] == ' ' || s[len(s)-1] == '\t' || s[len(s)-1] == '\n' || s[len(s)-1] == '\r') {
		s = s[:len(s)-1]
	}
	if len(s) == 0 || len(s) > 64 {
		return false
	}

	// Single pass over the trimmed bytes validates decimal integer and float
	// syntax without calling strconv.ParseFloat on invalid strings (such as
	// ISO dates, UUIDs, IPs, or base32 TIDs), avoiding NumError allocations.
	i := 0
	if s[0] == '-' || s[0] == '+' {
		i = 1
	}
	mantDigits := 0
	expDigits := 0
	seenDot := false
	seenExp := false
	for ; i < len(s); i++ {
		c := s[i]
		if c >= '0' && c <= '9' {
			if seenExp {
				expDigits++
			} else {
				mantDigits++
			}

			continue
		}
		switch c {
		case '.':
			if seenDot || seenExp {
				return false
			}
			seenDot = true
		case 'e', 'E':
			if seenExp || mantDigits == 0 {
				return false
			}
			seenExp = true
		case '+', '-':
			if !seenExp || (s[i-1] != 'e' && s[i-1] != 'E') {
				return false
			}
		default:
			return false
		}
	}
	if mantDigits == 0 {
		return false
	}
	if !seenExp {
		// Valid decimal syntax with <= 64 bytes always fits in finite float64
		// (magnitude < 10^64 << MaxFloat64).
		return true
	}
	if expDigits == 0 {
		return false
	}
	// Only scientific notation can overflow float64 range (e.g. 1e309).
	_, err := strconv.ParseFloat(unsafe.String(unsafe.SliceData(s), len(s)), 64)

	return err == nil
}

// strBoundsAcc accumulates per-block string prefix bounds and numeric presence
// in a single pass using register comparisons (monotonicity of MakeStrPrefix
// ensures min/max of prefixes equals the prefixes of the min/max strings).
type strBoundsAcc struct {
	minPfx, maxPfx uint64
	minTag, maxTag uint8
	hasNum         bool
	set            bool
}

func (a *strBoundsAcc) add(s []byte) {
	p := MakeStrPrefix(s)
	if !a.set {
		a.minPfx, a.minTag = p.Prefix, p.Tag
		a.maxPfx, a.maxTag = p.Prefix, p.Tag
		a.set = true
	} else {
		if p.Prefix < a.minPfx || (p.Prefix == a.minPfx && p.Tag < a.minTag) {
			a.minPfx, a.minTag = p.Prefix, p.Tag
		}
		if p.Prefix > a.maxPfx || (p.Prefix == a.maxPfx && p.Tag > a.maxTag) {
			a.maxPfx, a.maxTag = p.Prefix, p.Tag
		}
	}
	if !a.hasNum && IsNumericText(s) {
		a.hasNum = true
	}
}

func (a *strBoundsAcc) apply(ent *dirEntry) {
	if !a.set || ent.kind != vec.KindString || ent.enc == encConst {
		return
	}
	ent.flags |= flagStringBounds
	ent.minStrPfx = a.minPfx
	ent.maxStrPfx = a.maxPfx
	ent.strMeta = packStrMeta(a.minTag, a.maxTag, a.hasNum)
}
