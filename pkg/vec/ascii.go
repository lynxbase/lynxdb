package vec

import "encoding/binary"

const (
	asciiHighBit64 = 0x8080808080808080
	// SWAR range-check biases for bytes known to have bit 7 clear (<= 0x7F):
	// adding (0x80 - lo) sets bit 7 iff b >= lo, and adding (0x80 - (hi+1))
	// sets bit 7 iff b > hi, without carry between lanes.
	asciiUpperLoBias64 = 0x3F3F3F3F3F3F3F3F // 0x80 - 'A'
	asciiUpperHiBias64 = 0x2525252525252525 // 0x80 - ('Z' + 1)
	asciiLowerLoBias64 = 0x1F1F1F1F1F1F1F1F // 0x80 - 'a'
	asciiLowerHiBias64 = 0x0505050505050505 // 0x80 - ('z' + 1)
)

// IsASCII reports whether every byte in src is < 0x80.
func IsASCII(src []byte) bool {
	n := len(src)
	i, ok := isASCIIWide(src)
	if !ok {
		return false
	}
	for ; i+32 <= n; i += 32 {
		w0 := binary.LittleEndian.Uint64(src[i:])
		w1 := binary.LittleEndian.Uint64(src[i+8:])
		w2 := binary.LittleEndian.Uint64(src[i+16:])
		w3 := binary.LittleEndian.Uint64(src[i+24:])
		if (w0|w1|w2|w3)&asciiHighBit64 != 0 {
			return false
		}
	}
	for ; i+8 <= n; i += 8 {
		if binary.LittleEndian.Uint64(src[i:])&asciiHighBit64 != 0 {
			return false
		}
	}
	for ; i < n; i++ {
		if src[i] >= 0x80 {
			return false
		}
	}

	return true
}

// LowerASCIIBytes copies src into dst[:len(src)], folding ASCII 'A'..'Z' to
// 'a'..'z'. It returns true if every byte in src is < 0x80, or false if any
// non-ASCII byte is encountered (leaving dst contents unspecified). Caller
// must provide len(dst) >= len(src); dst and src may alias at the same base.
func LowerASCIIBytes(dst, src []byte) bool {
	n := len(src)
	if n == 0 {
		return true
	}
	dst = dst[:n]
	i, ok := lowerASCIIWide(dst, src)
	if !ok {
		return false
	}
	for ; i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(src[i:])
		if w&asciiHighBit64 != 0 {
			return false
		}
		m := ((w + asciiUpperLoBias64) &^ (w + asciiUpperHiBias64)) & asciiHighBit64
		binary.LittleEndian.PutUint64(dst[i:], w|(m>>2))
	}
	for ; i < n; i++ {
		c := src[i]
		if c >= 0x80 {
			return false
		}
		if c-'A' < 26 {
			c |= 0x20
		}
		dst[i] = c
	}

	return true
}

// UpperASCIIBytes copies src into dst[:len(src)], folding ASCII 'a'..'z' to
// 'A'..'Z'. It returns true if every byte in src is < 0x80, or false if any
// non-ASCII byte is encountered (leaving dst contents unspecified). Caller
// must provide len(dst) >= len(src); dst and src may alias at the same base.
func UpperASCIIBytes(dst, src []byte) bool {
	n := len(src)
	if n == 0 {
		return true
	}
	dst = dst[:n]
	i, ok := upperASCIIWide(dst, src)
	if !ok {
		return false
	}
	for ; i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(src[i:])
		if w&asciiHighBit64 != 0 {
			return false
		}
		m := ((w + asciiLowerLoBias64) &^ (w + asciiLowerHiBias64)) & asciiHighBit64
		binary.LittleEndian.PutUint64(dst[i:], w^(m>>2))
	}
	for ; i < n; i++ {
		c := src[i]
		if c >= 0x80 {
			return false
		}
		if c-'a' < 26 {
			c &^= 0x20
		}
		dst[i] = c
	}

	return true
}

// CombineCodes8 stores codes0[i]*stride + codes1[i] into dst[i] for every
// element in codes0. Caller must ensure len(dst) >= len(codes0),
// len(codes1) >= len(codes0), and codes0[i]*stride + codes1[i] <= 255.
// dst may alias codes0 or codes1 at the same base.
func CombineCodes8(dst, codes0, codes1 []uint8, stride uint8) {
	n := len(codes0)
	if n == 0 {
		return
	}
	dst = dst[:n]
	codes1 = codes1[:n]
	i := combineCodes8Wide(dst, codes0, codes1, stride)
	for ; i+4 <= n; i += 4 {
		dst[i] = codes0[i]*stride + codes1[i]
		dst[i+1] = codes0[i+1]*stride + codes1[i+1]
		dst[i+2] = codes0[i+2]*stride + codes1[i+2]
		dst[i+3] = codes0[i+3]*stride + codes1[i+3]
	}
	for ; i < n; i++ {
		dst[i] = codes0[i]*stride + codes1[i]
	}
}
