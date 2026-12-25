package manifest

import (
	"crypto/rand"
	"sync"
	"time"
)

const crockfordAlphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

var (
	ulidMu   sync.Mutex
	ulidLast uint64
	ulidRand [10]byte
)

// NewULID returns a lexicographically sortable, monotonic 26-character
// Crockford Base32 ULID stamped with the current UTC millisecond time.
func NewULID() string {
	return NewULIDAt(uint64(max(0, time.Now().UTC().UnixMilli())))
}

// NewULIDAt returns a monotonic 26-character ULID for timestamp ms (Unix
// milliseconds). Calls within the same millisecond increment the 80-bit
// randomness component so generated keys sort strictly monotonically.
func NewULIDAt(ms uint64) string {
	ulidMu.Lock()
	var entropy [10]byte
	if ms <= ulidLast {
		ms = ulidLast
		if !incEntropy(&ulidRand) {
			ms++
			ulidLast = ms
			fillRand(ulidRand[:])
		}
		entropy = ulidRand
	} else {
		ulidLast = ms
		fillRand(ulidRand[:])
		entropy = ulidRand
	}
	ulidMu.Unlock()

	var raw [16]byte
	raw[0] = byte(ms >> 40)
	raw[1] = byte(ms >> 32)
	raw[2] = byte(ms >> 24)
	raw[3] = byte(ms >> 16)
	raw[4] = byte(ms >> 8)
	raw[5] = byte(ms)
	copy(raw[6:], entropy[:])

	return encodeULID(raw)
}

// IsValidULID reports whether s is a valid 26-character Crockford Base32 ULID.
func IsValidULID(s string) bool {
	if len(s) != 26 {
		return false
	}
	// First character encodes top 3 bits of 48-bit timestamp (must be '0'..'7').
	if s[0] < '0' || s[0] > '7' {
		return false
	}
	for i := range len(s) {
		if !isCrockfordChar(s[i]) {
			return false
		}
	}

	return true
}

// ULIDTimestampMs extracts the 48-bit UTC millisecond timestamp encoded in the
// leading 10 Crockford Base32 characters of a valid 26-character ULID.
func ULIDTimestampMs(s string) (int64, bool) {
	if !IsValidULID(s) {
		return 0, false
	}
	var ms uint64
	for i := 0; i < 10; i++ {
		v, ok := decodeCrockfordChar(s[i])
		if !ok {
			return 0, false
		}
		ms = (ms << 5) | uint64(v)
	}

	return int64(ms), true
}

func decodeCrockfordChar(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'A' && c <= 'H':
		return 10 + (c - 'A'), true
	case c == 'J' || c == 'K':
		return 18 + (c - 'J'), true
	case c == 'M' || c == 'N':
		return 20 + (c - 'M'), true
	case c >= 'P' && c <= 'T':
		return 22 + (c - 'P'), true
	case c >= 'V' && c <= 'Z':
		return 27 + (c - 'V'), true
	default:
		return 0, false
	}
}

func isCrockfordChar(c byte) bool {
	switch {
	case c >= '0' && c <= '9':
		return true
	case c >= 'A' && c <= 'H':
		return true
	case c == 'J' || c == 'K' || c == 'M' || c == 'N':
		return true
	case c >= 'P' && c <= 'T':
		return true
	case c >= 'V' && c <= 'Z':
		return true
	default:
		return false
	}
}

func incEntropy(b *[10]byte) bool {
	for i := len(b) - 1; i >= 0; i-- {
		b[i]++
		if b[i] != 0 {
			return true
		}
	}

	return false
}

func fillRand(dst []byte) {
	_, _ = rand.Read(dst)
}

func encodeULID(id [16]byte) string {
	var out [26]byte
	// 48-bit timestamp (id[0..5]) -> out[0..9]
	out[0] = crockfordAlphabet[(id[0]&224)>>5]
	out[1] = crockfordAlphabet[id[0]&31]
	out[2] = crockfordAlphabet[(id[1]&248)>>3]
	out[3] = crockfordAlphabet[((id[1]&7)<<2)|((id[2]&192)>>6)]
	out[4] = crockfordAlphabet[(id[2]&62)>>1]
	out[5] = crockfordAlphabet[((id[2]&1)<<4)|((id[3]&240)>>4)]
	out[6] = crockfordAlphabet[((id[3]&15)<<1)|((id[4]&128)>>7)]
	out[7] = crockfordAlphabet[(id[4]&124)>>2]
	out[8] = crockfordAlphabet[((id[4]&3)<<3)|((id[5]&224)>>5)]
	out[9] = crockfordAlphabet[id[5]&31]

	// 80-bit entropy (id[6..15]) -> out[10..25]
	out[10] = crockfordAlphabet[(id[6]&248)>>3]
	out[11] = crockfordAlphabet[((id[6]&7)<<2)|((id[7]&192)>>6)]
	out[12] = crockfordAlphabet[(id[7]&62)>>1]
	out[13] = crockfordAlphabet[((id[7]&1)<<4)|((id[8]&240)>>4)]
	out[14] = crockfordAlphabet[((id[8]&15)<<1)|((id[9]&128)>>7)]
	out[15] = crockfordAlphabet[(id[9]&124)>>2]
	out[16] = crockfordAlphabet[((id[9]&3)<<3)|((id[10]&224)>>5)]
	out[17] = crockfordAlphabet[id[10]&31]
	out[18] = crockfordAlphabet[(id[11]&248)>>3]
	out[19] = crockfordAlphabet[((id[11]&7)<<2)|((id[12]&192)>>6)]
	out[20] = crockfordAlphabet[(id[12]&62)>>1]
	out[21] = crockfordAlphabet[((id[12]&1)<<4)|((id[13]&240)>>4)]
	out[22] = crockfordAlphabet[((id[13]&15)<<1)|((id[14]&128)>>7)]
	out[23] = crockfordAlphabet[(id[14]&124)>>2]
	out[24] = crockfordAlphabet[((id[14]&3)<<3)|((id[15]&224)>>5)]
	out[25] = crockfordAlphabet[id[15]&31]

	return string(out[:])
}
