package part

import (
	"encoding/binary"
	"math/bits"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	hexLow   = uint64('0') * 0x0101010101010101
	hexSplit = uint64(0x80-10) * 0x0101010101010101
	hexGap   = uint64('a' - '0' - 10)
)

var hexDigitVal = func() (t [256]uint8) {
	for i := range t {
		t[i] = 0xFF
	}
	for c := byte('0'); c <= '9'; c++ {
		t[c] = c - '0'
	}
	for c := byte('a'); c <= 'f'; c++ {
		t[c] = 10 + (c - 'a')
	}

	return t
}()

// ParseHex32 parses a 32-byte lowercase hexadecimal string into its canonical
// packed 16-byte representation: character j (0..15) occupies nibble j of lo
// (bits 4*j..4*j+3) and character 16+j occupies nibble j of hi. Uppercase hex
// digits and strings of any other length return ok == false.
func ParseHex32(b []byte) (lo, hi uint64, ok bool) {
	if len(b) != 32 {
		return 0, 0, false
	}
	_ = b[31]
	w0 := binary.LittleEndian.Uint64(b[0:])
	w1 := binary.LittleEndian.Uint64(b[8:])
	w2 := binary.LittleEndian.Uint64(b[16:])
	w3 := binary.LittleEndian.Uint64(b[24:])
	const (
		m80  = uint64(0x8080808080808080)
		dLo  = uint64(0x5050505050505050)
		dHi  = uint64(0x4646464646464646)
		aLo  = uint64(0x1F1F1F1F1F1F1F1F)
		aHi  = uint64(0x1919191919191919)
		m0F  = uint64(0x0F0F0F0F0F0F0F0F)
		m00F = uint64(0x00FF00FF00FF00FF)
		m000 = uint64(0x0000FFFF0000FFFF)
	)
	if (w0|w1|w2|w3)&m80 != 0 {
		return 0, 0, false
	}
	a0 := ((w0 + aLo) &^ (w0 + aHi)) & m80
	a1 := ((w1 + aLo) &^ (w1 + aHi)) & m80
	a2 := ((w2 + aLo) &^ (w2 + aHi)) & m80
	a3 := ((w3 + aLo) &^ (w3 + aHi)) & m80
	ok0 := (((w0 + dLo) &^ (w0 + dHi)) & m80) | a0
	ok1 := (((w1 + dLo) &^ (w1 + dHi)) & m80) | a1
	ok2 := (((w2 + dLo) &^ (w2 + dHi)) & m80) | a2
	ok3 := (((w3 + dLo) &^ (w3 + dHi)) & m80) | a3
	if (ok0 & ok1 & ok2 & ok3) != m80 {
		return 0, 0, false
	}
	// Each valid byte in 'a'..'f' has a* bit 7 set; (a>>7)|(a>>4) adds 9 to
	// its low nibble (0x01..0x06 -> 10..15) without multiplication.
	v0 := (w0 & m0F) + ((a0 >> 7) | (a0 >> 4))
	v0 = (v0 | (v0 >> 4)) & m00F
	v0 = (v0 | (v0 >> 8)) & m000
	v1 := (w1 & m0F) + ((a1 >> 7) | (a1 >> 4))
	v1 = (v1 | (v1 >> 4)) & m00F
	v1 = (v1 | (v1 >> 8)) & m000
	v2 := (w2 & m0F) + ((a2 >> 7) | (a2 >> 4))
	v2 = (v2 | (v2 >> 4)) & m00F
	v2 = (v2 | (v2 >> 8)) & m000
	v3 := (w3 & m0F) + ((a3 >> 7) | (a3 >> 4))
	v3 = (v3 | (v3 >> 4)) & m00F
	v3 = (v3 | (v3 >> 8)) & m000

	return uint64(uint32(v0|(v0>>16))) | uint64(uint32(v1|(v1>>16)))<<32,
		uint64(uint32(v2|(v2>>16))) | uint64(uint32(v3|(v3>>16)))<<32,
		true
}

// FormatHex32Array formats a canonical packed 16-byte hex value back into its
// 32-byte lowercase ASCII hexadecimal representation.
func FormatHex32Array(lo, hi uint64) [32]byte {
	var out [32]byte
	binary.LittleEndian.PutUint64(out[0:], spellRuns(uint32(lo), hexLow, hexSplit, hexGap))
	binary.LittleEndian.PutUint64(out[8:], spellRuns(uint32(lo>>32), hexLow, hexSplit, hexGap))
	binary.LittleEndian.PutUint64(out[16:], spellRuns(uint32(hi), hexLow, hexSplit, hexGap))
	binary.LittleEndian.PutUint64(out[24:], spellRuns(uint32(hi>>32), hexLow, hexSplit, hexGap))

	return out
}

// FormatHex32 appends the 32-byte lowercase ASCII hexadecimal representation
// of (lo, hi) to dst.
func FormatHex32(dst []byte, lo, hi uint64) []byte {
	arr := FormatHex32Array(lo, hi)

	return append(dst, arr[:]...)
}

func hexOrderWord(w uint64) uint64 {
	w = (w&0x0F0F0F0F0F0F0F0F)<<4 | (w>>4)&0x0F0F0F0F0F0F0F0F

	return bits.ReverseBytes64(w)
}

// CompareHex16 compares two canonical packed hex values in the same order as
// bytes.Compare on their 32-byte lowercase ASCII strings.
func CompareHex16(a, b [2]uint64) int {
	if a[0] != b[0] {
		ao, bo := hexOrderWord(a[0]), hexOrderWord(b[0])
		if ao < bo {
			return -1
		}

		return 1
	}
	if a[1] != b[1] {
		ao, bo := hexOrderWord(a[1]), hexOrderWord(b[1])
		if ao < bo {
			return -1
		}

		return 1
	}

	return 0
}

// Hex16Column holds a decoded 32-character lowercase hexadecimal string column
// in packed [2]uint64 form, optionally alongside empty string values.
//
// For Layout == vec.Const, Values has length 1 (or 0 when HasEmpty is set) and
// every valid row holds that single value.
// For Layout == vec.Flat, Values has length Rows indexed by row number; when
// Empty is non-nil, Empty.Get(r) marks valid rows holding "" instead of Values[r].
// For Layout == vec.Dict, Values holds the unique non-empty dictionary entries
// and Codes8 or Codes16 holds row-indexed codes. When HasEmpty is set, code 0
// is "" and code c >= 1 addresses Values[c-1].
// Valid is nil when every row holds a value.
type Hex16Column struct {
	Layout   vec.Layout
	Rows     int
	Values   [][2]uint64
	Codes8   []uint8
	Codes16  []uint16
	Valid    vec.Bitmap
	Empty    vec.Bitmap
	HasEmpty bool

	scratch   [][2]uint64
	emptyBits vec.Bitmap
	col       vec.Column
}

// Code returns the dictionary code of row r for a Dict layout column.
func (c *Hex16Column) Code(r int) int {
	if len(c.Codes8) != 0 {
		return int(c.Codes8[r])
	}

	return int(c.Codes16[r])
}

// IsValid reports whether row r holds a value.
func (c *Hex16Column) IsValid(r int) bool {
	return c.Valid == nil || c.Valid.Get(r)
}

// Retained returns the heap bytes retained by reusable buffers on c.
func (c *Hex16Column) Retained() int {
	return 16*(cap(c.Values)+cap(c.scratch)) + 8*cap(c.emptyBits) + c.col.Retained()
}

// Hex16Rows holds packed 16-byte lowercase hex values decoded densely for a
// caller-supplied ascending list of valid row or dictionary-entry indices.
// When HasEmpty is true, Empty[k] != 0 marks that item k holds "" instead of
// Values[k].
type Hex16Rows struct {
	Values   [][2]uint64
	Empty    []uint8
	HasEmpty bool
}

// Retained returns the heap bytes retained by reusable buffers on r.
func (r *Hex16Rows) Retained() int {
	return 16*cap(r.Values) + cap(r.Empty)
}

// DecodePackedHex16Values decodes the distinct or flat non-null, non-empty
// values of a 32-character lowercase hex string column directly into dst
// without decoding dictionary codes or scattering sparse rows. hasEmpty reports
// whether at least one valid row in the block holds "". It reports ok == false
// when ref is not stored as a compatible packed or constant lowercase hex32
// column.
func (b *Block) DecodePackedHex16Values(ref *ColumnRef, dst [][2]uint64) (vals [][2]uint64, hasEmpty, ok bool, err error) {
	if ref.bad {
		return dst[:0], false, false, ErrCorrupt
	}
	if ref.Kind != vec.KindString || ref.flags&flagPaged != 0 {
		return dst[:0], false, false, nil
	}
	if ref.enc == encConst {
		if len(ref.constVal) == 0 {
			return dst[:0], ref.Count > 0, true, nil
		}
		lo, hi, hexOK := ParseHex32(ref.constVal)
		if !hexOK {
			return dst[:0], false, false, nil
		}
		if ref.Count == 0 {
			return dst[:0], false, true, nil
		}
		dst = grow(dst, 1)
		dst[0] = [2]uint64{lo, hi}

		return dst, false, true, nil
	}
	if ref.enc != encFlat && ref.enc != encDict {
		return dst[:0], false, false, nil
	}
	if ref.enc == encDict && ref.head > 0 {
		head, err := b.span(ref.off, ref.head)
		if err != nil {
			return dst[:0], false, false, err
		}
		body, _, rawLen, empty, _, secOK, err := packedHexSection(ref, head)
		if err != nil || !secOK {
			return dst[:0], false, false, err
		}
		if b.data != nil {
			if !b.checkedHead(ref, head) {
				return dst[:0], false, false, ErrCorrupt
			}
		} else {
			head, err = b.headSpan(ref)
			if err != nil {
				return dst[:0], false, false, err
			}
			body, _, rawLen, empty, _, secOK, err = packedHexSection(ref, head)
			if err != nil || !secOK {
				return dst[:0], false, false, ErrCorrupt
			}
		}
		out, hexOK, err := decodePackedHex16Body(dst, body, rawLen)
		if err != nil || !hexOK {
			return out[:0], false, false, err
		}

		return out, empty > 0, true, nil
	}
	whole, err := b.span(ref.off, ref.length)
	if err != nil {
		return dst[:0], false, false, err
	}
	body, _, rawLen, empty, _, secOK, err := packedHexSection(ref, whole)
	if err != nil || !secOK {
		return dst[:0], false, false, err
	}
	b.ahead(ref)
	if b.data != nil {
		if !b.checked(ref, whole) {
			return dst[:0], false, false, ErrCorrupt
		}
	} else {
		whole, err = b.chunk(ref)
		if err != nil {
			return dst[:0], false, false, err
		}
		body, _, rawLen, empty, _, secOK, err = packedHexSection(ref, whole)
		if err != nil || !secOK {
			return dst[:0], false, false, ErrCorrupt
		}
	}
	out, hexOK, err := decodePackedHex16Body(dst, body, rawLen)
	if err != nil || !hexOK {
		return out[:0], false, false, err
	}

	return out, empty > 0, true, nil
}

// DecodePackedHex16 decodes a 32-character lowercase hex string column directly
// into dst without expanding 32-byte ASCII strings. It reports ok == false when
// ref is not stored as a compatible packed or constant lowercase hex32 column.
func (b *Block) DecodePackedHex16(ref *ColumnRef, dst *Hex16Column) (bool, error) {
	if ref.bad {
		return false, ErrCorrupt
	}
	if ref.Kind != vec.KindString || ref.flags&flagPaged != 0 {
		return false, nil
	}
	sparse := ref.flags&flagSparse != 0
	if ref.enc == encConst {
		isEmpty := len(ref.constVal) == 0
		var lo, hi uint64
		if !isEmpty {
			var ok bool
			lo, hi, ok = ParseHex32(ref.constVal)
			if !ok {
				return false, nil
			}
		}
		dst.Layout, dst.Rows = vec.Const, b.Rows
		dst.Codes8, dst.Codes16, dst.Valid, dst.Empty = nil, nil, nil, nil
		dst.HasEmpty = isEmpty
		if isEmpty {
			dst.Values = dst.Values[:0]
		} else {
			dst.Values = grow(dst.Values, 1)
			dst.Values[0] = [2]uint64{lo, hi}
		}
		if sparse {
			whole, err := b.chunk(ref)
			if err != nil {
				return false, err
			}
			if _, err := b.readColPresence(ref, whole, ref.Count, &dst.col); err != nil {
				return false, err
			}
			dst.Valid = dst.col.Valid
		}

		return true, nil
	}
	if ref.enc != encFlat && ref.enc != encDict {
		return false, nil
	}
	whole, err := b.span(ref.off, ref.length)
	if err != nil {
		return false, err
	}
	body, lengthsSrc, rawLen, empty, entries, ok, err := packedHexSection(ref, whole)
	if err != nil || !ok {
		return false, err
	}
	b.ahead(ref)
	if b.data != nil {
		if !b.checked(ref, whole) {
			return false, ErrCorrupt
		}
	} else {
		whole, err = b.chunk(ref)
		if err != nil {
			return false, err
		}
		body, lengthsSrc, rawLen, empty, entries, ok, err = packedHexSection(ref, whole)
		if err != nil || !ok {
			return false, ErrCorrupt
		}
	}

	if ref.enc == encDict {
		vals, hexOK, err := decodePackedHex16Body(dst.Values, body, rawLen)
		if err != nil || !hexOK {
			return false, err
		}
		dst.Values = vals
		dst.Layout, dst.Rows = vec.Dict, b.Rows
		dst.Empty, dst.HasEmpty = nil, empty > 0
		dst.col.Kind, dst.col.Rows, dst.col.Layout, dst.col.Valid = ref.Kind, b.Rows, vec.Dict, nil
		dst.col.Codes8, dst.col.Codes16 = dst.col.Codes8[:0], dst.col.Codes16[:0]
		if sparse {
			if _, err := b.readColPresence(ref, whole, ref.Count, &dst.col); err != nil {
				return false, err
			}
		}
		if err := b.readDictCodes(whole[ref.head:], uint64(entries), ref.Count, sparse, b.Rows, &dst.col); err != nil {
			return false, err
		}
		dst.Codes8, dst.Codes16, dst.Valid = dst.col.Codes8, dst.col.Codes16, dst.col.Valid

		return true, nil
	}

	// encFlat
	if empty == 0 {
		dst.Empty, dst.HasEmpty = nil, false
		if !sparse {
			vals, hexOK, err := decodePackedHex16Body(dst.Values, body, rawLen)
			if err != nil || !hexOK {
				return false, err
			}
			if len(vals) != b.Rows {
				return false, ErrCorrupt
			}
			dst.Values = vals
			dst.Layout, dst.Rows = vec.Flat, b.Rows
			dst.Codes8, dst.Codes16, dst.Valid = nil, nil, nil

			return true, nil
		}

		packed, hexOK, err := decodePackedHex16Body(dst.scratch, body, rawLen)
		if err != nil || !hexOK {
			return false, err
		}
		dst.scratch = packed
		if len(packed) != ref.Count {
			return false, ErrCorrupt
		}
		dst.col.Valid = nil
		if _, err := b.readColPresence(ref, whole, ref.Count, &dst.col); err != nil {
			return false, err
		}
		dst.Values = grow(dst.Values, b.Rows)
		clear(dst.Values)
		spread(dst.Values, packed, dst.col.Valid)
		dst.Layout, dst.Rows = vec.Flat, b.Rows
		dst.Codes8, dst.Codes16, dst.Valid = nil, nil, dst.col.Valid

		return true, nil
	}

	// encFlat with empty strings mixed among 32-byte lowercase hex strings.
	packed, hexOK, err := decodePackedHex16Body(dst.scratch, body, rawLen)
	if err != nil || !hexOK {
		return false, err
	}
	dst.scratch = packed
	lens, _, err := readInts(b.d.ints, lengthsSrc, ref.Count, b.d)
	if err != nil {
		return false, err
	}
	b.d.ints = lens
	dst.col.Valid = nil
	if sparse {
		if _, err := b.readColPresence(ref, whole, ref.Count, &dst.col); err != nil {
			return false, err
		}
	}
	dst.Values = grow(dst.Values, b.Rows)
	dst.emptyBits = grow(dst.emptyBits, vec.BitmapWords(b.Rows))
	clear(dst.emptyBits)
	k := 0
	if !sparse {
		for r, l := range lens[:b.Rows] {
			switch l {
			case 0:
				dst.emptyBits.Set(r)
				dst.Values[r] = [2]uint64{}
			case 32:
				if k >= len(packed) {
					return false, ErrCorrupt
				}
				dst.Values[r] = packed[k]
				k++
			default:
				return false, nil
			}
		}
	} else {
		clear(dst.Values)
		v := 0
		for i, word := range dst.col.Valid {
			for ; word != 0; word &= word - 1 {
				r := i<<6 | bits.TrailingZeros64(word)
				if r >= b.Rows || v >= ref.Count {
					return false, ErrCorrupt
				}
				switch lens[v] {
				case 0:
					dst.emptyBits.Set(r)
				case 32:
					if k >= len(packed) {
						return false, ErrCorrupt
					}
					dst.Values[r] = packed[k]
					k++
				default:
					return false, nil
				}
				v++
			}
		}
		if v != ref.Count {
			return false, ErrCorrupt
		}
	}
	if k != len(packed) {
		return false, ErrCorrupt
	}
	dst.Layout, dst.Rows = vec.Flat, b.Rows
	dst.Codes8, dst.Codes16, dst.Valid = nil, nil, dst.col.Valid
	dst.Empty, dst.HasEmpty = dst.emptyBits, true

	return true, nil
}

// DecodePackedHex16Rows decodes only the requested ascending valid row indices
// (for encFlat) or dictionary entry indices (for encDict) from a 32-character
// lowercase hex blobPacked column directly into dst without expanding ASCII
// strings or touching unselected rows. It reports ok == false when ref is not
// stored in a compatible packed lowercase hex32 format.
func (b *Block) DecodePackedHex16Rows(ref *ColumnRef, ids []uint32, dst *Hex16Rows) (bool, error) {
	if ref.bad {
		return false, ErrCorrupt
	}
	if ref.Kind != vec.KindString || (ref.enc != encFlat && ref.enc != encDict) || ref.flags&flagPaged != 0 {
		return false, nil
	}
	var (
		body       []byte
		lengthsSrc []byte
		rawLen     int
		empty      int
		texts      int
		ok         bool
	)
	if ref.enc == encDict && ref.head > 0 {
		head, err := b.span(ref.off, ref.head)
		if err != nil {
			return false, err
		}
		body, lengthsSrc, rawLen, empty, texts, ok, err = packedHexSection(ref, head)
		if err != nil || !ok {
			return false, err
		}
		if b.data != nil {
			if !b.checkedHead(ref, head) {
				return false, ErrCorrupt
			}
		} else {
			head, err = b.headSpan(ref)
			if err != nil {
				return false, err
			}
			body, lengthsSrc, rawLen, empty, texts, ok, err = packedHexSection(ref, head)
			if err != nil || !ok {
				return false, ErrCorrupt
			}
		}
	} else {
		whole, err := b.span(ref.off, ref.length)
		if err != nil {
			return false, err
		}
		body, lengthsSrc, rawLen, empty, texts, ok, err = packedHexSection(ref, whole)
		if err != nil || !ok {
			return false, err
		}
		b.ahead(ref)
		if b.data != nil {
			if !b.checked(ref, whole) {
				return false, ErrCorrupt
			}
		} else {
			whole, err = b.chunk(ref)
			if err != nil {
				return false, err
			}
			body, lengthsSrc, rawLen, empty, texts, ok, err = packedHexSection(ref, whole)
			if err != nil || !ok {
				return false, ErrCorrupt
			}
		}
	}
	var dec packedHexDecoder
	hexOK, err := dec.init(body, rawLen)
	if err != nil || !hexOK {
		return false, err
	}
	dst.HasEmpty = false
	if len(ids) == 0 {
		dst.Values = dst.Values[:0]
		dst.Empty = dst.Empty[:0]

		return true, nil
	}
	dst.Values = grow(dst.Values, len(ids))
	vals := dst.Values

	if ref.enc == encDict {
		if empty == 0 {
			if dec.direct {
				codes := dec.codes
				limit := uint32(dec.count)
				for k, id := range ids {
					if (k > 0 && id <= ids[k-1]) || id >= limit {
						return false, ErrCorrupt
					}
					off := int(id) * 16
					vals[k] = [2]uint64{
						binary.LittleEndian.Uint64(codes[off:]),
						binary.LittleEndian.Uint64(codes[off+8:]),
					}
				}

				return true, nil
			}
			for k, id := range ids {
				if (k > 0 && id <= ids[k-1]) || int(id) >= dec.count {
					return false, ErrCorrupt
				}
				v, err := dec.at(int(id))
				if err != nil {
					return false, err
				}
				vals[k] = v
			}

			return true, nil
		}
		// encDict with empty == 1: entry 0 is "", entry c >= 1 is packed slot c-1.
		dst.Empty = grow(dst.Empty, len(ids))
		clear(dst.Empty)
		for k, id := range ids {
			if (k > 0 && id <= ids[k-1]) || int(id) >= texts {
				return false, ErrCorrupt
			}
			if id == 0 {
				dst.Empty[k] = 1
				dst.HasEmpty = true
				vals[k] = [2]uint64{}

				continue
			}
			v, err := dec.at(int(id) - empty)
			if err != nil {
				return false, err
			}
			vals[k] = v
		}

		return true, nil
	}

	// encFlat
	sparse := ref.flags&flagSparse != 0
	var valid vec.Bitmap
	if sparse {
		if err := b.DecodePresence(ref, &b.present); err != nil {
			return false, err
		}
		valid = b.present.Valid
	}
	if empty == 0 {
		if !sparse && dec.direct {
			codes := dec.codes
			limit := uint32(dec.count)
			if dec.count != b.Rows {
				return false, ErrCorrupt
			}
			for k, id := range ids {
				if (k > 0 && id <= ids[k-1]) || id >= limit {
					return false, ErrCorrupt
				}
				off := int(id) * 16
				vals[k] = [2]uint64{
					binary.LittleEndian.Uint64(codes[off:]),
					binary.LittleEndian.Uint64(codes[off+8:]),
				}
			}

			return true, nil
		}
		if (!sparse && dec.count != b.Rows) || (sparse && dec.count != ref.Count) {
			return false, ErrCorrupt
		}
		v, prevRow := 0, 0
		for k, id := range ids {
			if (k > 0 && id <= ids[k-1]) || int(id) >= b.Rows {
				return false, ErrCorrupt
			}
			valIdx := int(id)
			if valid != nil {
				v += bitsBetween(valid, prevRow, valIdx)
				prevRow = valIdx
				valIdx = v
			}
			if valIdx >= dec.count {
				return false, ErrCorrupt
			}
			hv, err := dec.at(valIdx)
			if err != nil {
				return false, err
			}
			vals[k] = hv
		}

		return true, nil
	}

	// encFlat with mixed empty strings and 32-byte lowercase hex strings.
	lens, _, err := readInts(b.d.ints, lengthsSrc, ref.Count, b.d)
	if err != nil {
		return false, err
	}
	b.d.ints = lens
	dst.Empty = grow(dst.Empty, len(ids))
	clear(dst.Empty)
	v, prevRow := 0, 0
	scanned, slotIdx := 0, 0
	for k, id := range ids {
		if (k > 0 && id <= ids[k-1]) || int(id) >= b.Rows {
			return false, ErrCorrupt
		}
		valIdx := int(id)
		if valid != nil {
			v += bitsBetween(valid, prevRow, valIdx)
			prevRow = valIdx
			valIdx = v
		}
		if valIdx >= ref.Count {
			return false, ErrCorrupt
		}
		for ; scanned < valIdx; scanned++ {
			switch lens[scanned] {
			case 0:
			case 32:
				slotIdx++
			default:
				return false, nil
			}
		}
		switch lens[valIdx] {
		case 0:
			dst.Empty[k] = 1
			dst.HasEmpty = true
			vals[k] = [2]uint64{}
		case 32:
			if slotIdx >= dec.count {
				return false, ErrCorrupt
			}
			hv, err := dec.at(slotIdx)
			if err != nil {
				return false, err
			}
			vals[k] = hv
			slotIdx++
		default:
			return false, nil
		}
		scanned = valIdx + 1
	}

	return true, nil
}

// packedHexSection locates the blobPacked section body of an encFlat or
// encDict string column, returning ok == false if it is not blobPacked.
func packedHexSection(ref *ColumnRef, whole []byte) (body, lengthsSrc []byte, rawLen, empty, texts int, ok bool, err error) {
	if ref.enc == encDict {
		dict, ok := skipInlinePresence(ref, whole[:ref.head])
		if !ok {
			return nil, nil, 0, 0, 0, false, ErrCorrupt
		}
		size, n := binary.Uvarint(dict)
		if n <= 0 || size < 2 || size > maxDictSize {
			return nil, nil, 0, 0, 0, false, ErrCorrupt
		}
		b, rest, rl, ok := packedSection(dict[n:], int(size))
		if !ok {
			return nil, nil, 0, 0, 0, false, nil
		}
		if ref.flags&flagCounts != 0 {
			rest, ok = skipCounts(rest, int(size))
		}
		if !ok || len(rest) != 0 {
			return nil, nil, 0, 0, 0, false, ErrCorrupt
		}
		stride, used := binary.Uvarint(b)
		if used <= 0 || stride == 0 || len(b) <= used {
			return nil, nil, 0, 0, 0, false, ErrCorrupt
		}
		if b[used]&packedExceptions != 0 {
			return nil, nil, 0, 0, 0, false, nil
		}
		if uint64(rl)%stride != 0 {
			return nil, nil, 0, 0, 0, false, ErrCorrupt
		}
		if stride != 32 {
			return nil, nil, 0, 0, 0, false, nil
		}
		count := rl / 32
		if count > int(size) || int(size)-count > 1 {
			return nil, nil, 0, 0, 0, false, ErrCorrupt
		}

		return b, nil, rl, int(size) - count, int(size), true, nil
	}

	chunk, ok := skipInlinePresence(ref, whole)
	if !ok {
		return nil, nil, 0, 0, 0, false, ErrCorrupt
	}
	lengths := chunk
	chunk, ok = skipInts(chunk, ref.Count)
	if !ok {
		return nil, nil, 0, 0, 0, false, ErrCorrupt
	}
	head, n := binary.Uvarint(chunk)
	if n <= 0 || head&3 != blobPacked {
		return nil, nil, 0, 0, 0, false, nil
	}
	size := head >> 2
	rl, m := binary.Uvarint(chunk[n:])
	if m <= 0 || size > uint64(len(chunk)-n-m) || rl > maxSectionSize {
		return nil, nil, 0, 0, 0, false, ErrCorrupt
	}
	b := chunk[n+m : n+m+int(size)]
	stride, used := binary.Uvarint(b)
	if used <= 0 || stride == 0 || len(b) <= used {
		return nil, nil, 0, 0, 0, false, ErrCorrupt
	}
	if b[used]&packedExceptions != 0 {
		return nil, nil, 0, 0, 0, false, nil
	}
	if rl%stride != 0 {
		return nil, nil, 0, 0, 0, false, ErrCorrupt
	}
	if stride != 32 {
		return nil, nil, 0, 0, 0, false, nil
	}
	count := int(rl / 32)
	if count > ref.Count {
		return nil, nil, 0, 0, 0, false, ErrCorrupt
	}

	return b, lengths, int(rl), ref.Count - count, ref.Count, true, nil
}

type packedHexDecoder struct {
	codes         []byte
	count         int
	n             int
	bitsPerString int
	direct        bool
	tmplLo        uint64
	tmplHi        uint64
	symNib        [1 << maxPackedBits]uint8
	varPos        [32]uint8
	varBase       [32]uint8
	varWidth      [32]uint8
	numVar        int
}

func (d *packedHexDecoder) init(body []byte, rawLen int) (bool, error) {
	stride64, used := binary.Uvarint(body)
	if used <= 0 || stride64 != 32 || len(body)-used < 1 {
		return false, ErrCorrupt
	}
	if body[used]&packedExceptions != 0 {
		return false, nil
	}
	if rawLen%32 != 0 {
		return false, ErrCorrupt
	}
	count := rawLen / 32
	n := int(body[used])
	src := body[used+1:]
	if n < 1 || n > 1<<maxPackedBits || len(src) < n+3*32 {
		return false, ErrCorrupt
	}
	symbols, template, positions, codes := src[:n], src[n:n+32], src[n+32:n+96], src[n+96:]

	// Verify every symbol in the alphabet is lowercase hex [0-9a-f].
	for i, c := range symbols {
		nib := hexDigitVal[c]
		if nib == 0xFF {
			return false, nil
		}
		d.symNib[i] = nib
	}

	// Check whether all 32 positions are full 4-bit standard hex codes 0..15.
	direct := n == 16 && string(symbols) == "0123456789abcdef"
	bitsPerString := 0
	var tmplLo, tmplHi uint64
	numVar := 0
	for p := 0; p < 32; p++ {
		base, width := positions[2*p], positions[2*p+1]
		if width == 0 {
			direct = false
			nib := hexDigitVal[template[p]]
			if nib == 0xFF {
				return false, nil
			}
			if p < 16 {
				tmplLo |= uint64(nib) << (4 * uint(p))
			} else {
				tmplHi |= uint64(nib) << (4 * uint(p-16))
			}

			continue
		}
		if width > maxPackedBits || int(base) >= n {
			return false, ErrCorrupt
		}
		if base != 0 || width != 4 {
			direct = false
		}
		d.varPos[numVar] = uint8(p)
		d.varBase[numVar] = base
		d.varWidth[numVar] = width
		numVar++
		bitsPerString += int(width)
	}
	if bitsPerString == 0 {
		return false, ErrCorrupt
	}
	if need := (uint64(count)*uint64(bitsPerString) + 7) / 8; uint64(len(codes)) < need {
		return false, ErrCorrupt
	}

	d.codes = codes
	d.count = count
	d.n = n
	d.bitsPerString = bitsPerString
	d.direct = direct
	d.tmplLo = tmplLo
	d.tmplHi = tmplHi
	d.numVar = numVar

	return true, nil
}

func (d *packedHexDecoder) at(i int) ([2]uint64, error) {
	if d.direct {
		off := i * 16

		return [2]uint64{
			binary.LittleEndian.Uint64(d.codes[off:]),
			binary.LittleEndian.Uint64(d.codes[off+8:]),
		}, nil
	}
	lo, hi := d.tmplLo, d.tmplHi
	bitPos := i * d.bitsPerString
	for k := 0; k < d.numVar; k++ {
		w := uint(d.varWidth[k])
		code := uint8(packedBits(d.codes, bitPos)&((uint64(1)<<w)-1)) + d.varBase[k]
		if int(code) >= d.n {
			return [2]uint64{}, ErrCorrupt
		}
		nib := uint64(d.symNib[code])
		p := d.varPos[k]
		if p < 16 {
			lo |= nib << (4 * uint(p))
		} else {
			hi |= nib << (4 * uint(p-16))
		}
		bitPos += int(w)
	}

	return [2]uint64{lo, hi}, nil
}

// decodePackedHex16Body decodes a blobPacked section body of 32-byte lowercase
// hex strings directly into canonical [2]uint64 values. It returns ok == false
// when any symbol or template byte is outside lowercase [0-9a-f].
func decodePackedHex16Body(dst [][2]uint64, body []byte, rawLen int) ([][2]uint64, bool, error) {
	var dec packedHexDecoder
	ok, err := dec.init(body, rawLen)
	if err != nil || !ok {
		return dst[:0], false, err
	}

	dst = grow(dst, dec.count)
	if dec.direct {
		// Each 32-char lowercase hex string is already stored as 16 contiguous
		// little-endian bytes with 4-bit nibbles matching ParseHex32.
		codes := dec.codes
		for i := 0; i < dec.count; i++ {
			off := i * 16
			dst[i] = [2]uint64{
				binary.LittleEndian.Uint64(codes[off:]),
				binary.LittleEndian.Uint64(codes[off+8:]),
			}
		}

		return dst, true, nil
	}

	// General packed lowercase-hex path (constant positions or subset alphabet).
	for i := 0; i < dec.count; i++ {
		v, err := dec.at(i)
		if err != nil {
			return dst[:0], false, err
		}
		dst[i] = v
	}

	return dst, true, nil
}
