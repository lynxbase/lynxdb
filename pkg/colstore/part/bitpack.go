package part

import (
	"encoding/binary"
	"math/bits"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// appendPacked appends rank[code] for every code, each in width bits.
func appendPacked(dst []byte, codes, rank []uint32, width uint) []byte {
	var acc uint64
	var filled uint
	for _, code := range codes {
		v := uint64(rank[code])
		acc |= v << filled
		filled += width
		if filled >= 64 {
			dst = binary.LittleEndian.AppendUint64(dst, acc)
			filled -= 64
			// The part of v that did not fit starts the next word.
			acc = v >> (width - filled)
		}
	}
	for ; filled > 0; filled -= min(filled, 8) {
		dst = append(dst, byte(acc))
		acc >>= 8
	}

	return dst
}

// packedSize returns the bytes that n values of width bits take.
func packedSize(n int, width uint) int { return (n*int(width) + 7) / 8 }

// unpack8 reads len(dst) values of width bits, at most 8, from src, which
// holds exactly packedSize bytes, and reports whether all are below size.
func unpack8(dst []uint8, src []byte, width uint, size int) bool {
	const lanes = 0x0101010101010101
	mask := uint64(1)<<width - 1
	// A value at or above size carries into the top bit of its byte, which
	// works while a byte cannot overflow: for values below 128.
	add := uint64(0x80-min(size, 0x80)) * lanes
	var over uint64
	i, off := 0, 0
	// Eight values take width bytes, so every group starts on a byte.
	for ; i+8 <= len(dst) && off+8 <= len(src); i, off = i+8, off+int(width) {
		word := binary.LittleEndian.Uint64(src[off:])
		out := word & mask
		out |= (word >> width & mask) << 8
		out |= (word >> (2 * width) & mask) << 16
		out |= (word >> (3 * width) & mask) << 24
		out |= (word >> (4 * width) & mask) << 32
		out |= (word >> (5 * width) & mask) << 40
		out |= (word >> (6 * width) & mask) << 48
		out |= (word >> (7 * width) & mask) << 56
		binary.LittleEndian.PutUint64(dst[i:], out)
		over |= out + add
	}
	var tail [24]byte
	copy(tail[:], src[off:])
	for bit := uint(0); i < len(dst); i, bit = i+1, bit+width {
		v := uint64(binary.LittleEndian.Uint16(tail[bit>>3:])) >> (bit & 7) & mask
		dst[i] = uint8(v)
		over |= v + add
	}
	if width < 8 {
		return over&(0x80*lanes) == 0
	}
	if size < 256 {
		for _, v := range dst {
			if int(v) >= size {
				return false
			}
		}
	}

	return true
}

// unpack16 reads len(dst) values of width bits, 9 to 16, from src, which
// holds exactly packedSize bytes, and reports whether all are below size.
func unpack16(dst []uint16, src []byte, width uint, size int) bool {
	mask := uint64(1)<<width - 1
	limit := uint64(size)
	validMask := ^uint64(0)
	i := 0
	switch {
	case width == 16:
		for ; i+4 <= len(dst); i += 4 {
			word := binary.LittleEndian.Uint64(src[i*2:])
			v0 := word & 0xffff
			v1 := (word >> 16) & 0xffff
			v2 := (word >> 32) & 0xffff
			v3 := word >> 48
			dst[i] = uint16(v0)
			dst[i+1] = uint16(v1)
			dst[i+2] = uint16(v2)
			dst[i+3] = uint16(v3)
			if limit < 65536 {
				validMask &= (v0 - limit) & (v1 - limit) & (v2 - limit) & (v3 - limit)
			}
		}
	case width <= 14:
		w2, w3, w4 := 2*width, 3*width, 4*width
		bit := uint(0)
		for ; i+4 <= len(dst); i, bit = i+4, bit+w4 {
			pos := int(bit >> 3)
			if pos+8 > len(src) {
				break
			}
			word := binary.LittleEndian.Uint64(src[pos:]) >> (bit & 7)
			v0 := word & mask
			v1 := (word >> width) & mask
			v2 := (word >> w2) & mask
			v3 := (word >> w3) & mask
			dst[i] = uint16(v0)
			dst[i+1] = uint16(v1)
			dst[i+2] = uint16(v2)
			dst[i+3] = uint16(v3)
			validMask &= (v0 - limit) & (v1 - limit) & (v2 - limit) & (v3 - limit)
		}
	default: // width == 15: 3 values = 45 bits, fits in one 64-bit load at any bit offset 0..7.
		w2, w3 := 2*width, 3*width
		bit := uint(0)
		for ; i+3 <= len(dst); i, bit = i+3, bit+w3 {
			pos := int(bit >> 3)
			if pos+8 > len(src) {
				break
			}
			word := binary.LittleEndian.Uint64(src[pos:]) >> (bit & 7)
			v0 := word & mask
			v1 := (word >> width) & mask
			v2 := (word >> w2) & mask
			dst[i] = uint16(v0)
			dst[i+1] = uint16(v1)
			dst[i+2] = uint16(v2)
			validMask &= (v0 - limit) & (v1 - limit) & (v2 - limit)
		}
	}
	if i < len(dst) {
		var tail [16]byte
		origin := (uint(i) * width) >> 3
		copy(tail[:], src[origin:])
		for ; i < len(dst); i++ {
			bit := uint(i)*width - origin*8
			v := uint64(binary.LittleEndian.Uint32(tail[bit>>3:])) >> (bit & 7) & mask
			dst[i] = uint16(v)
			validMask &= v - limit
		}
	}

	return validMask>>63 != 0
}

// findPacked8 appends to dst every index in 0..count-1 whose width-bit (1..8)
// packed code equals code, validating all codes are below size without writing
// an intermediate unpacked slice.
func findPacked8(dst []uint32, src []byte, count int, width uint, size int, code uint32) ([]uint32, bool) {
	const (
		lanes   = 0x0101010101010101
		highBit = 0x8080808080808080
		low7    = 0x7f7f7f7f7f7f7f7f
	)
	start := len(dst)
	mask := uint64(1)<<width - 1
	needle := uint64(uint8(code)) * lanes
	var over uint64
	i, off := 0, 0
	switch {
	case width == 8:
		add8 := uint64(256-size) * lanes
		checkRange := size < 256
		for ; i+8 <= count; i, off = i+8, off+8 {
			out := binary.LittleEndian.Uint64(src[off:])
			if checkRange {
				over |= out & highBit & ((out & low7) + add8)
			}
			diff := out ^ needle
			zero := ^(((diff & low7) + low7) | diff) & highBit
			if zero != 0 {
				for zero != 0 {
					lane := bits.TrailingZeros64(zero) >> 3
					dst = append(dst, uint32(i+lane))
					zero &= zero - 1
				}
			}
		}
	default:
		add := uint64(0x80-size) * lanes
		w2, w3, w4, w5, w6, w7 := 2*width, 3*width, 4*width, 5*width, 6*width, 7*width
		for ; i+8 <= count && off+8 <= len(src); i, off = i+8, off+int(width) {
			word := binary.LittleEndian.Uint64(src[off:])
			out := word & mask
			out |= (word >> width & mask) << 8
			out |= (word >> w2 & mask) << 16
			out |= (word >> w3 & mask) << 24
			out |= (word >> w4 & mask) << 32
			out |= (word >> w5 & mask) << 40
			out |= (word >> w6 & mask) << 48
			out |= (word >> w7 & mask) << 56
			over |= out + add
			diff := out ^ needle
			zero := ^(((diff & low7) + low7) | diff) & highBit
			if zero != 0 {
				for zero != 0 {
					lane := bits.TrailingZeros64(zero) >> 3
					dst = append(dst, uint32(i+lane))
					zero &= zero - 1
				}
			}
		}
	}
	if i < count {
		var tail [24]byte
		copy(tail[:], src[off:])
		limit := uint64(size)
		want := uint64(code)
		for bit := uint(0); i < count; i, bit = i+1, bit+width {
			v := uint64(binary.LittleEndian.Uint16(tail[bit>>3:])) >> (bit & 7) & mask
			if v >= limit {
				return dst[:start], false
			}
			if v == want {
				dst = append(dst, uint32(i))
			}
		}
	}
	if over&highBit != 0 {
		return dst[:start], false
	}

	return dst, true
}

// findPacked16 appends to dst every index in 0..count-1 whose width-bit (9..16)
// packed code equals code, validating all codes are below size without writing
// an intermediate unpacked slice.
func findPacked16(dst []uint32, src []byte, count int, width uint, size int, code uint32) ([]uint32, bool) {
	const (
		lanes16 = 0x0001000100010001
		high16  = 0x8000800080008000
	)
	start := len(dst)
	mask := uint64(1)<<width - 1
	limit := uint64(size)
	want := uint64(code)
	needle := want * lanes16
	validMask := ^uint64(0)
	i := 0
	switch {
	case width == 16:
		checkRange := limit < 65536
		for ; i+4 <= count; i += 4 {
			word := binary.LittleEndian.Uint64(src[i*2:])
			if checkRange {
				v0 := word & 0xffff
				v1 := (word >> 16) & 0xffff
				v2 := (word >> 32) & 0xffff
				v3 := word >> 48
				validMask &= (v0 - limit) & (v1 - limit) & (v2 - limit) & (v3 - limit)
			}
			diff := word ^ needle
			if (diff-lanes16)&^diff&high16 != 0 {
				if word&0xffff == want {
					dst = append(dst, uint32(i))
				}
				if (word>>16)&0xffff == want {
					dst = append(dst, uint32(i+1))
				}
				if (word>>32)&0xffff == want {
					dst = append(dst, uint32(i+2))
				}
				if word>>48 == want {
					dst = append(dst, uint32(i+3))
				}
			}
		}
	case width <= 14:
		w2, w3, w4 := 2*width, 3*width, 4*width
		bit := uint(0)
		for ; i+4 <= count; i, bit = i+4, bit+w4 {
			pos := int(bit >> 3)
			if pos+8 > len(src) {
				break
			}
			word := binary.LittleEndian.Uint64(src[pos:]) >> (bit & 7)
			v0 := word & mask
			v1 := (word >> width) & mask
			v2 := (word >> w2) & mask
			v3 := (word >> w3) & mask
			validMask &= (v0 - limit) & (v1 - limit) & (v2 - limit) & (v3 - limit)
			pack := v0 | v1<<16 | v2<<32 | v3<<48
			diff := pack ^ needle
			if (diff-lanes16)&^diff&high16 != 0 {
				if v0 == want {
					dst = append(dst, uint32(i))
				}
				if v1 == want {
					dst = append(dst, uint32(i+1))
				}
				if v2 == want {
					dst = append(dst, uint32(i+2))
				}
				if v3 == want {
					dst = append(dst, uint32(i+3))
				}
			}
		}
	default: // width == 15
		w2, w3 := 2*width, 3*width
		nonMatch := (want ^ 1) << 48
		bit := uint(0)
		for ; i+3 <= count; i, bit = i+3, bit+w3 {
			pos := int(bit >> 3)
			if pos+8 > len(src) {
				break
			}
			word := binary.LittleEndian.Uint64(src[pos:]) >> (bit & 7)
			v0 := word & mask
			v1 := (word >> width) & mask
			v2 := (word >> w2) & mask
			validMask &= (v0 - limit) & (v1 - limit) & (v2 - limit)
			pack := v0 | v1<<16 | v2<<32 | nonMatch
			diff := pack ^ needle
			if (diff-lanes16)&^diff&high16 != 0 {
				if v0 == want {
					dst = append(dst, uint32(i))
				}
				if v1 == want {
					dst = append(dst, uint32(i+1))
				}
				if v2 == want {
					dst = append(dst, uint32(i+2))
				}
			}
		}
	}
	if i < count {
		var tail [16]byte
		origin := (uint(i) * width) >> 3
		copy(tail[:], src[origin:])
		for ; i < count; i++ {
			bit := uint(i)*width - origin*8
			v := uint64(binary.LittleEndian.Uint32(tail[bit>>3:])) >> (bit & 7) & mask
			validMask &= v - limit
			if v == want {
				dst = append(dst, uint32(i))
			}
		}
	}
	if validMask>>63 == 0 {
		return dst[:start], false
	}

	return dst, true
}

// countPacked8 sums table[v] for count values of width bits (1..8) packed in
// src without writing an intermediate codes slice, reporting whether every
// value is below len(table).
func countPacked8(src []byte, count int, width uint, table []uint8) (int, bool) {
	limit := uint64(len(table))
	mask := uint64(1)<<width - 1
	w2, w3, w4, w5, w6, w7 := 2*width, 3*width, 4*width, 5*width, 6*width, 7*width
	var c0, c1, c2, c3 int
	i, off := 0, 0
	for ; i+8 <= count && off+8 <= len(src); i, off = i+8, off+int(width) {
		word := binary.LittleEndian.Uint64(src[off:])
		v0 := word & mask
		v1 := (word >> width) & mask
		v2 := (word >> w2) & mask
		v3 := (word >> w3) & mask
		v4 := (word >> w4) & mask
		v5 := (word >> w5) & mask
		v6 := (word >> w6) & mask
		v7 := (word >> w7) & mask
		if v0 >= limit || v1 >= limit || v2 >= limit || v3 >= limit ||
			v4 >= limit || v5 >= limit || v6 >= limit || v7 >= limit {
			return 0, false
		}
		c0 += int(table[v0]) + int(table[v4])
		c1 += int(table[v1]) + int(table[v5])
		c2 += int(table[v2]) + int(table[v6])
		c3 += int(table[v3]) + int(table[v7])
	}
	var tail [24]byte
	copy(tail[:], src[off:])
	for bit := uint(0); i < count; i, bit = i+1, bit+width {
		v := uint64(binary.LittleEndian.Uint16(tail[bit>>3:])) >> (bit & 7) & mask
		if v >= limit {
			return 0, false
		}
		c0 += int(table[v])
	}

	return c0 + c1 + c2 + c3, true
}

// countPacked16 sums table[v] for count values of width bits (9..16) packed in
// src without writing an intermediate codes slice, reporting whether every
// value is below len(table).
func countPacked16(src []byte, count int, width uint, table []uint8) (int, bool) {
	limit := uint64(len(table))
	mask := uint64(1)<<width - 1
	var c0, c1, c2, c3 int
	i := 0
	if width <= 14 {
		// Four values of <= 14 bits span at most 56 bits; with <= 7 bit offset
		// all four always fit inside one 64-bit little-endian load.
		w2, w3, w4 := 2*width, 3*width, 4*width
		bit := uint(0)
		for ; i+4 <= count; i, bit = i+4, bit+w4 {
			pos := int(bit >> 3)
			if pos+8 > len(src) {
				break
			}
			word := binary.LittleEndian.Uint64(src[pos:]) >> (bit & 7)
			v0 := word & mask
			v1 := (word >> width) & mask
			v2 := (word >> w2) & mask
			v3 := (word >> w3) & mask
			if v0 >= limit || v1 >= limit || v2 >= limit || v3 >= limit {
				return 0, false
			}
			c0 += int(table[v0])
			c1 += int(table[v1])
			c2 += int(table[v2])
			c3 += int(table[v3])
		}
	} else {
		for ; i < count; i++ {
			bit := uint(i) * width
			pos := int(bit >> 3)
			if pos+4 > len(src) {
				break
			}
			v := uint64(binary.LittleEndian.Uint32(src[pos:])) >> (bit & 7) & mask
			if v >= limit {
				return 0, false
			}
			c0 += int(table[v])
		}
	}
	if i == count {
		return c0 + c1 + c2 + c3, true
	}
	var tail [16]byte
	origin := (uint(i) * width) >> 3
	copy(tail[:], src[origin:])
	for ; i < count; i++ {
		bit := uint(i)*width - origin*8
		v := uint64(binary.LittleEndian.Uint32(tail[bit>>3:])) >> (bit & 7) & mask
		if v >= limit {
			return 0, false
		}
		c0 += int(table[v])
	}

	return c0 + c1 + c2 + c3, true
}

// spread copies src, which holds one value per set bit of valid, to the
// positions of those bits in dst.
func spread[T any](dst, src []T, valid vec.Bitmap) {
	k := 0
	for wi, w := range valid {
		base := wi << 6
		if w == ^uint64(0) {
			copy(dst[base:base+64], src[k:k+64])
			k += 64

			continue
		}
		for w != 0 {
			start := bits.TrailingZeros64(w)
			run := bits.TrailingZeros64(^(w >> uint(start)))
			copy(dst[base+start:base+start+run], src[k:k+run])
			k += run
			if start+run == 64 {
				break
			}
			w &^= 1<<uint(start+run) - 1
		}
	}
}
