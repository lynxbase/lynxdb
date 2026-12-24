package vec

import "encoding/binary"

// MaskNot stores the inverse of src into dst.
func MaskNot(dst, src []uint8) {
	n := len(src)
	dst = dst[:n]
	i := maskNotWide(dst, src)
	for ; i+8 <= n; i += 8 {
		binary.LittleEndian.PutUint64(dst[i:], ^binary.LittleEndian.Uint64(src[i:]))
	}
	for ; i < n; i++ {
		dst[i] = ^src[i]
	}
}

// MaskLookup8 stores table[codes[i]] into dst[i]; table holds a mask byte
// per code and must cover every code.
func MaskLookup8(dst, codes, table []uint8) {
	n := len(codes)
	dst = dst[:n]
	i := maskLookup8Wide(dst, codes, table)
	if i == n {
		return
	}
	if len(table) >= 256 {
		t := (*[256]uint8)(table)
		for ; i+4 <= n; i += 4 {
			dst[i] = t[codes[i]]
			dst[i+1] = t[codes[i+1]]
			dst[i+2] = t[codes[i+2]]
			dst[i+3] = t[codes[i+3]]
		}
		for ; i < n; i++ {
			dst[i] = t[codes[i]]
		}

		return
	}
	for ; i+4 <= n; i += 4 {
		dst[i] = table[codes[i]]
		dst[i+1] = table[codes[i+1]]
		dst[i+2] = table[codes[i+2]]
		dst[i+3] = table[codes[i+3]]
	}
	for ; i < n; i++ {
		dst[i] = table[codes[i]]
	}
}

// MaskLookup16 is MaskLookup8 for 16-bit codes.
func MaskLookup16(dst []uint8, codes []uint16, table []uint8) {
	n := len(codes)
	dst = dst[:n]
	i := 0
	if len(table) >= 65536 {
		t := (*[65536]uint8)(table)
		for ; i+4 <= n; i += 4 {
			dst[i] = t[codes[i]]
			dst[i+1] = t[codes[i+1]]
			dst[i+2] = t[codes[i+2]]
			dst[i+3] = t[codes[i+3]]
		}
		for ; i < n; i++ {
			dst[i] = t[codes[i]]
		}

		return
	}
	for ; i+4 <= n; i += 4 {
		dst[i] = table[codes[i]]
		dst[i+1] = table[codes[i+1]]
		dst[i+2] = table[codes[i+2]]
		dst[i+3] = table[codes[i+3]]
	}
	for ; i < n; i++ {
		dst[i] = table[codes[i]]
	}
}

// MaskLookup32 is MaskLookup8 for 32-bit codes; table holds a mask byte per
// code and must cover every code in codes.
func MaskLookup32(dst []uint8, codes []uint32, table []uint8) {
	n := len(codes)
	dst = dst[:n]
	i := maskLookup32Wide(dst, codes, table)
	if i == n {
		return
	}
	if len(table) == 256 {
		t := (*[256]uint8)(table)
		for ; i+4 <= n; i += 4 {
			dst[i] = t[uint8(codes[i])]
			dst[i+1] = t[uint8(codes[i+1])]
			dst[i+2] = t[uint8(codes[i+2])]
			dst[i+3] = t[uint8(codes[i+3])]
		}
		for ; i < n; i++ {
			dst[i] = t[uint8(codes[i])]
		}

		return
	}
	for ; i+4 <= n; i += 4 {
		dst[i] = table[codes[i]]
		dst[i+1] = table[codes[i+1]]
		dst[i+2] = table[codes[i+2]]
		dst[i+3] = table[codes[i+3]]
	}
	for ; i < n; i++ {
		dst[i] = table[codes[i]]
	}
}

// MaskFromBitmap selects in mask the rows whose bit in b is set.
func MaskFromBitmap(mask []uint8, b Bitmap) {
	n := len(mask)
	i := 0
	for ; i+8 <= n; i += 8 {
		binary.LittleEndian.PutUint64(mask[i:], spread[uint8(b[i>>6]>>(uint(i)&63))])
	}
	for ; i < n; i++ {
		mask[i] = uint8(0) - uint8(b[i>>6]>>(uint(i)&63)&1)
	}
}

// MaskFromIndexes selects in mask exactly the rows listed in idx.
func MaskFromIndexes(mask []uint8, idx []uint32) {
	clear(mask)
	for _, i := range idx {
		mask[i] = 0xFF
	}
}

// IndexesAndMask keeps, in place, the positions of idx that mask selects.
func IndexesAndMask(idx []uint32, mask []uint8) []uint32 {
	n := 0
	for _, i := range idx {
		idx[n] = i
		n += int(mask[i] & 1)
	}

	return idx[:n]
}

// IndexesAndBitmap keeps, in place, the positions of idx whose bit in b is
// set.
func IndexesAndBitmap(idx []uint32, b Bitmap) []uint32 {
	n := 0
	for _, i := range idx {
		idx[n] = i
		n += int(b[i>>6] >> (i & 63) & 1)
	}

	return idx[:n]
}

// Histogram16 adds the number of occurrences of each code to counts, which
// must cover every code.
func Histogram16(counts []uint32, codes []uint16) {
	for _, c := range codes {
		counts[c]++
	}
}

// CountLookup8 returns the sum of table[codes[i]] across codes; table holds 0
// or 1 per code and must cover every code.
func CountLookup8(codes, table []uint8) int {
	var c0, c1, c2, c3 int
	if len(table) >= 256 {
		t := (*[256]uint8)(table)
		for ; len(codes) >= 4; codes = codes[4:] {
			c0 += int(t[codes[0]])
			c1 += int(t[codes[1]])
			c2 += int(t[codes[2]])
			c3 += int(t[codes[3]])
		}
		for _, code := range codes {
			c0 += int(t[code])
		}

		return c0 + c1 + c2 + c3
	}
	for ; len(codes) >= 4; codes = codes[4:] {
		c0 += int(table[codes[0]])
		c1 += int(table[codes[1]])
		c2 += int(table[codes[2]])
		c3 += int(table[codes[3]])
	}
	for _, code := range codes {
		c0 += int(table[code])
	}

	return c0 + c1 + c2 + c3
}

// CountLookup16 is CountLookup8 for 16-bit codes.
func CountLookup16(codes []uint16, table []uint8) int {
	var c0, c1, c2, c3 int
	if len(table) >= 65536 {
		t := (*[65536]uint8)(table)
		for ; len(codes) >= 4; codes = codes[4:] {
			c0 += int(t[codes[0]])
			c1 += int(t[codes[1]])
			c2 += int(t[codes[2]])
			c3 += int(t[codes[3]])
		}
		for _, code := range codes {
			c0 += int(t[code])
		}

		return c0 + c1 + c2 + c3
	}
	for ; len(codes) >= 4; codes = codes[4:] {
		c0 += int(table[codes[0]])
		c1 += int(table[codes[1]])
		c2 += int(table[codes[2]])
		c3 += int(table[codes[3]])
	}
	for _, code := range codes {
		c0 += int(table[code])
	}

	return c0 + c1 + c2 + c3
}
