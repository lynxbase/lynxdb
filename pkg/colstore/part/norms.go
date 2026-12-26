package part

import "math/bits"

// EncodeNorm maps a field length to Lucene's byte4 norm. The first 24
// codes aren't needed by positive int32 lengths, so use them to extend
// the exact range through 40. Lengths beyond int32 saturate.
func EncodeNorm(dl uint32) uint8 {
	if dl <= 40 {
		return uint8(dl)
	}
	v := min(dl, 1<<31-1) - 24
	shift := bits.Len32(v) - 4
	return uint8(24 + (shift+1)*8 + int(v>>shift&7))
}

// DecodeNorm returns the lower end of n's length interval. Rounding down
// keeps the score computed with a minimum norm an admissible upper bound.
func DecodeNorm(n uint8) uint32 {
	if n <= 40 {
		return uint32(n)
	}
	v := uint32(n) - 24
	return 24 + (8|v&7)<<(v>>3-1)
}
