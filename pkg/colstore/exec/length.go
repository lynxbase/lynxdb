package exec

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"math"
	"math/bits"
	"strconv"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	highBit64 = 0x8080808080808080
	lsb64     = 0x0101010101010101
)

// hasHighBit reports whether b contains any non-ASCII byte (>= 0x80).
func hasHighBit(b []byte) bool {
	n := len(b)
	i := 0
	for ; i+32 <= n; i += 32 {
		w0 := binary.LittleEndian.Uint64(b[i:])
		w1 := binary.LittleEndian.Uint64(b[i+8:])
		w2 := binary.LittleEndian.Uint64(b[i+16:])
		w3 := binary.LittleEndian.Uint64(b[i+24:])
		if (w0|w1|w2|w3)&highBit64 != 0 {
			return true
		}
	}
	for ; i+8 <= n; i += 8 {
		if binary.LittleEndian.Uint64(b[i:])&highBit64 != 0 {
			return true
		}
	}
	for ; i < n; i++ {
		if b[i] >= utf8.RuneSelf {
			return true
		}
	}

	return false
}

// countRunes returns the number of UTF-8 runes in b, matching utf8.RuneCount(b)
// identically on both valid and invalid UTF-8 sequences.
func countRunes(b []byte) int64 {
	n := len(b)
	i := 0
	for ; i+32 <= n; i += 32 {
		w0 := binary.LittleEndian.Uint64(b[i:])
		w1 := binary.LittleEndian.Uint64(b[i+8:])
		w2 := binary.LittleEndian.Uint64(b[i+16:])
		w3 := binary.LittleEndian.Uint64(b[i+24:])
		if (w0|w1|w2|w3)&highBit64 != 0 {
			return countRunesNonASCII(b, i)
		}
	}
	for ; i+8 <= n; i += 8 {
		if binary.LittleEndian.Uint64(b[i:])&highBit64 != 0 {
			return countRunesNonASCII(b, i)
		}
	}
	for ; i < n; i++ {
		if b[i] >= utf8.RuneSelf {
			return int64(i) + int64(utf8.RuneCount(b[i:]))
		}
	}

	return int64(n)
}

// countRunesNonASCII validates and counts UTF-8 runes in b starting at byte
// offset i (where b[:i] is pure ASCII) using 8-byte SWAR non-continuation byte
// counting, falling back to utf8.RuneCount on any invalid UTF-8 sequence.
func countRunesNonASCII(b []byte, i int) int64 {
	n := len(b)
	runes := int64(i)
	var prev, prevE0, prevED, prevF0, prevF4 uint64
	for ; i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(b[i:])
		if prev == 0 && w&highBit64 == 0 {
			runes += 8

			continue
		}
		w6, w5, w4, w3, w2, w1 := w>>6, w>>5, w>>4, w>>3, w>>2, w>>1
		b7 := (w >> 7) & lsb64
		cont := b7 &^ w6
		b76 := b7 & w6
		lead2 := b76 &^ w5
		b765 := b76 & w5
		lead3 := b765 &^ w4
		b7654 := b765 & w4
		lead4 := b7654 &^ w3
		badHi := b7654 & w3

		lead34 := lead3 | lead4
		lead234 := lead2 | lead34
		expected := prev | (lead234 << 8) | (lead34 << 16) | (lead4 << 24)
		if expected != cont || badHi != 0 {
			return int64(utf8.RuneCount(b))
		}

		// Reject invalid leads 0xC0..0xC1 and 0xF5..0xF7 and check the
		// second-byte range restrictions for 0xE0, 0xED, 0xF0, and 0xF4.
		w10 := w1 | w
		w210 := w2 | w10
		badC0C1 := lead2 &^ (w4 | w3 | w2 | w1)
		badF5F7 := lead4 & w2 & w10
		eqE0 := lead3 &^ (w3 | w210)
		eqED := lead3 & w3 & w2 &^ w1 & w
		eqF0 := lead4 &^ w210
		eqF4 := lead4 & w2 &^ w10
		w54 := w5 | w4
		bad2 := (((eqE0 << 8) | prevE0) &^ w5) |
			(((eqED << 8) | prevED) & w5) |
			(((eqF0 << 8) | prevF0) &^ w54) |
			(((eqF4 << 8) | prevF4) & w54)
		if (badC0C1 | badF5F7 | bad2) != 0 {
			return int64(utf8.RuneCount(b))
		}

		runes += 8 - int64(bits.OnesCount64(cont))
		prev = (lead234 >> 56) | ((lead34 >> 48) & 0x0101) | ((lead4 >> 40) & 0x010101)
		prevE0, prevED, prevF0, prevF4 = eqE0>>56, eqED>>56, eqF0>>56, eqF4>>56
	}
	if prev != 0 {
		// Step back to the start of the incomplete rune straddling the end of
		// the last 8-byte word; b[:j] is already proven valid UTF-8.
		j := i - 1
		for (b[j] & 0xC0) == 0x80 {
			j--
		}

		return runes - 1 + int64(utf8.RuneCount(b[j:]))
	}
	for k := i; k < n; k++ {
		if b[k] >= utf8.RuneSelf {
			return runes + int64(k-i) + int64(utf8.RuneCount(b[k:]))
		}
	}

	return runes + int64(n-i)
}

func lengthInt(n int64) int64 {
	var u uint64
	d := int64(1)
	if n < 0 {
		d = 2
		u = uint64(-n)
	} else {
		u = uint64(n)
	}
	for u >= 10 {
		u /= 10
		d++
	}

	return d
}

// lengthFloat returns the rune length of the IR canonical string form of f
// (matching irfunc.appendFloat, which appends ".0" to whole finite floats).
func lengthFloat(f float64) int64 {
	var buf [32]byte
	b := strconv.AppendFloat(buf[:0], f, 'g', -1, 64)
	if !math.IsInf(f, 0) && !math.IsNaN(f) &&
		bytes.IndexByte(b, 'e') < 0 && bytes.IndexByte(b, '.') < 0 {
		return int64(len(b) + 2)
	}

	return int64(len(b))
}

func plainVariant(x any) any {
	switch t := x.(type) {
	case json.Number:
		if n, err := t.Int64(); err == nil {
			return n
		}
		if f, err := t.Float64(); err == nil {
			return f
		}

		return t.String()
	case []any:
		for i, e := range t {
			t[i] = plainVariant(e)
		}
	case map[string]any:
		for k, e := range t {
			t[k] = plainVariant(e)
		}
	}

	return x
}

// lengthVariant returns the rune length (or UTF-8 byte length when byteLen is
// set) of a variant value's canonical IR text form, matching irfunc.
func lengthVariant(b []byte, byteLen bool) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	text, err := variant.AppendJSON(nil, b)
	if err != nil {
		return 0, false
	}
	dec := json.NewDecoder(bytes.NewReader(text))
	dec.UseNumber()
	var x any
	if dec.Decode(&x) != nil {
		return 0, false
	}
	if b[0] == 0x06 || b[0] == 0x07 {
		j, err := json.Marshal(plainVariant(x))
		if err != nil {
			return 0, true
		}
		if byteLen {
			return int64(len(j)), true
		}

		return countRunes(j), true
	}
	switch v := x.(type) {
	case nil:
		return 0, false
	case bool:
		if v {
			return 4, true
		}

		return 5, true
	case string:
		if byteLen {
			return int64(len(v)), true
		}

		return countRunes([]byte(v)), true
	case json.Number:
		if n, err := v.Int64(); err == nil {
			return lengthInt(n), true
		}
		if f, err := v.Float64(); err == nil {
			return lengthFloat(f), true
		}
		if byteLen {
			return int64(len(v.String())), true
		}

		return countRunes([]byte(v.String())), true
	}

	return 0, false
}

// lengthValue returns the rune length of v's canonical text form, or false when
// v is null or missing.
func lengthValue(v Value) (int64, bool) {
	switch v.Kind {
	case vec.KindString:
		return countRunes(v.Bytes), true
	case vec.KindInt:
		return lengthInt(v.Int), true
	case vec.KindFloat:
		return lengthFloat(v.Float), true
	case vec.KindBool:
		if v.Bool {
			return 4, true
		}

		return 5, true
	case vec.KindVariant:
		return lengthVariant(v.Bytes, false)
	}

	return 0, false
}

// byteLengthValue returns the UTF-8 byte length of v's canonical text form, or
// false when v is null or missing.
func byteLengthValue(v Value) (int64, bool) {
	switch v.Kind {
	case vec.KindString:
		return int64(len(v.Bytes)), true
	case vec.KindInt:
		return lengthInt(v.Int), true
	case vec.KindFloat:
		return lengthFloat(v.Float), true
	case vec.KindBool:
		if v.Bool {
			return 4, true
		}

		return 5, true
	case vec.KindVariant:
		return lengthVariant(v.Bytes, true)
	}

	return 0, false
}

// lengthDictEntries computes the rune or byte length of each entry of a Dict
// string column in s.ints[1] and reports whether every entry has the same
// length.
func lengthDictEntries(s *scalarOut, src *vec.Column, byteLen bool) (entryLen []int64, allEqual bool) {
	entries := src.DictLen()
	entryLen = sized(s.ints[1], entries)
	s.ints[1] = entryLen
	offs, data := src.Offsets[:entries+1], src.Data
	if byteLen || !hasHighBit(data) {
		first := int64(offs[1] - offs[0])
		entryLen[0] = first
		allEqual = true
		for code := 1; code < entries; code++ {
			l := int64(offs[code+1] - offs[code])
			entryLen[code] = l
			if l != first {
				allEqual = false
			}
		}

		return entryLen, allEqual
	}
	first := countRunes(data[offs[0]:offs[1]])
	entryLen[0] = first
	allEqual = true
	for code := 1; code < entries; code++ {
		l := countRunes(data[offs[code]:offs[code+1]])
		entryLen[code] = l
		if l != first {
			allEqual = false
		}
	}

	return entryLen, allEqual
}

// lengthFlatStrings fills out[0:n] with rune or UTF-8 byte counts of a Flat
// string column, returning the output validity bitmap (nil when all rows are
// valid) and whether zero rows produced a value.
func lengthFlatStrings(
	out []int64,
	dstCol *vec.Column,
	src *vec.Column,
	gather bool,
	n int,
	idx []uint32,
	byteLen bool,
) (outValid vec.Bitmap, empty bool) {
	offs, data := src.Offsets, src.Data
	srcValid := src.Valid != nil
	ascii := byteLen || ((!gather || n >= src.Rows/2) && !hasHighBit(data))

	if ascii {
		switch {
		case !gather:
			offs := offs[:n+1]
			out := out[:n]
			i := 0
			for ; i+3 < n; i += 4 {
				os := offs[i : i+5 : i+5]
				ds := out[i : i+4 : i+4]
				ds[0] = int64(os[1] - os[0])
				ds[1] = int64(os[2] - os[1])
				ds[2] = int64(os[3] - os[2])
				ds[3] = int64(os[4] - os[3])
			}
			for ; i < n; i++ {
				out[i] = int64(offs[i+1] - offs[i])
			}

			return src.Valid, false
		case !srcValid:
			sel := idx[:n]
			out := out[:n]
			i := 0
			for ; i+3 < n; i += 4 {
				ss := sel[i : i+4 : i+4]
				ds := out[i : i+4 : i+4]
				r0, r1, r2, r3 := ss[0], ss[1], ss[2], ss[3]
				ds[0] = int64(offs[r0+1] - offs[r0])
				ds[1] = int64(offs[r1+1] - offs[r1])
				ds[2] = int64(offs[r2+1] - offs[r2])
				ds[3] = int64(offs[r3+1] - offs[r3])
			}
			for ; i < n; i++ {
				r := sel[i]
				out[i] = int64(offs[r+1] - offs[r])
			}

			return nil, false
		default:
			dstValid := dstCol.UseValid(n)
			sv := src.Valid
			validCount := 0
			for j, r := range idx[:n] {
				if sv[r>>6]&(1<<(r&63)) != 0 {
					out[j] = int64(offs[r+1] - offs[r])
					dstValid[j>>6] |= 1 << (uint(j) & 63)
					validCount++
				} else {
					out[j] = 0
				}
			}
			if validCount == 0 {
				return nil, true
			}
			if validCount < n {
				return dstValid, false
			}

			return nil, false
		}
	}

	switch {
	case !gather && !srcValid:
		for i := 0; i < n; i++ {
			out[i] = countRunes(data[offs[i]:offs[i+1]])
		}

		return nil, false
	case !gather:
		clear(out)
		sv := src.Valid
		words := vec.BitmapWords(n)
		for wi := 0; wi < words; wi++ {
			word := sv[wi]
			if word == 0 {
				continue
			}
			base := wi << 6
			for ; word != 0; word &= word - 1 {
				j := base + bits.TrailingZeros64(word)
				if j >= n {
					break
				}
				out[j] = countRunes(data[offs[j]:offs[j+1]])
			}
		}

		return src.Valid, false
	case !srcValid:
		for j, r := range idx[:n] {
			out[j] = countRunes(data[offs[r]:offs[r+1]])
		}

		return nil, false
	default:
		dstValid := dstCol.UseValid(n)
		sv := src.Valid
		validCount := 0
		for j, r := range idx[:n] {
			if sv[r>>6]&(1<<(r&63)) != 0 {
				out[j] = countRunes(data[offs[r]:offs[r+1]])
				dstValid[j>>6] |= 1 << (uint(j) & 63)
				validCount++
			} else {
				out[j] = 0
			}
		}
		if validCount == 0 {
			return nil, true
		}
		if validCount < n {
			return dstValid, false
		}

		return nil, false
	}
}

// evalLength evaluates OpLength and OpByteLength into a KindInt operand using
// length-only storage decoding (for OpByteLength on string-only columns) and
// layout-specific fast paths (Const, Dict with equal-length Const collapse and
// code gather, and Flat with offset differences).
func (w *worker) evalLength(e *sexpr, n int, idx []uint32) (operand, error) {
	if n == 0 {
		return operand{dense: true, computed: true}, nil
	}
	byteLen := e.op == OpByteLength
	if byteLen && e.args[0].op == OpColumn {
		arg := e.args[0]
		hasStr := arg.kinds&kindBit(vec.KindString) != 0 && w.has(arg.path, vec.KindString)
		hasOther := false
		for kind := vec.KindBool; kind <= vec.KindVariant; kind++ {
			if kind != vec.KindString && arg.kinds&kindBit(kind) != 0 && w.has(arg.path, kind) {
				hasOther = true

				break
			}
		}
		if !hasStr && !hasOther {
			return operand{dense: true, computed: true}, nil
		}
		if hasStr && !hasOther && w.useLengths(arg.path) {
			lc, err := w.stringLengths(arg.path)
			if err != nil {
				return operand{}, err
			}
			if lc != nil {
				o := operand{dense: false, computed: true}
				o.cols[vec.KindInt] = lc

				return o, nil
			}
		}
	}
	srcOp, err := w.operand(e.args[0], n, idx)
	if err != nil {
		return operand{}, err
	}
	if srcOp.emptyNonNull() {
		return operand{dense: true, computed: true}, nil
	}
	s := &w.outs[e.slot]
	only := srcOp.onlyNonNull()
	gather := idx != nil && !srcOp.dense

	if src := srcOp.cols[vec.KindString]; src != nil && only == src {
		switch src.Layout {
		case vec.Const:
			if src.DictLen() == 0 {
				return operand{dense: true, computed: true}, nil
			}
			if byteLen {
				s.constInt[0] = int64(len(src.DictValue(0)))
			} else {
				s.constInt[0] = countRunes(src.DictValue(0))
			}
			if src.Valid == nil {
				s.dict = vec.Column{Kind: vec.KindInt, Layout: vec.Const, Rows: n, Ints: s.constInt[:]}
				o := operand{dense: true, computed: true}
				o.cols[vec.KindInt] = &s.dict

				return o, nil
			}
			s.dict = vec.Column{Kind: vec.KindInt, Layout: vec.Const, Rows: src.Rows, Valid: src.Valid, Ints: s.constInt[:]}
			o := operand{dense: srcOp.dense, computed: true}
			o.cols[vec.KindInt] = &s.dict

			return o, nil
		case vec.Dict:
			entries := src.DictLen()
			if entries == 0 {
				return operand{dense: true, computed: true}, nil
			}
			if entries < n {
				entryLen, allEqual := lengthDictEntries(s, src, byteLen)
				if allEqual {
					s.constInt[0] = entryLen[0]
					if src.Valid == nil {
						s.dict = vec.Column{Kind: vec.KindInt, Layout: vec.Const, Rows: n, Ints: s.constInt[:]}
						o := operand{dense: true, computed: true}
						o.cols[vec.KindInt] = &s.dict

						return o, nil
					}
					s.dict = vec.Column{Kind: vec.KindInt, Layout: vec.Const, Rows: src.Rows, Valid: src.Valid, Ints: s.constInt[:]}
					o := operand{dense: srcOp.dense, computed: true}
					o.cols[vec.KindInt] = &s.dict

					return o, nil
				}
				dstCol := &s.row.cols[vec.KindInt]
				out := sized(dstCol.Ints, n)
				dstCol.Ints = out
				outValid, empty := gatherDictNumeric(out, dstCol, src, srcOp.dense, entryLen, nil, false, 0, n, idx)
				if empty {
					return operand{dense: true, computed: true}, nil
				}
				s.dict = vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: n, Valid: outValid, Ints: out}
				o := operand{dense: true, computed: true}
				o.cols[vec.KindInt] = &s.dict

				return o, nil
			}
			// Sparse selection with fewer rows than dictionary entries: count
			// only the selected rows.
			dstCol := &s.row.cols[vec.KindInt]
			out := sized(dstCol.Ints, n)
			dstCol.Ints = out
			offs := src.Offsets
			if src.Valid == nil {
				if byteLen {
					for j := 0; j < n; j++ {
						r := j
						if gather {
							r = int(idx[j])
						}
						code := src.Code(r)
						out[j] = int64(offs[code+1] - offs[code])
					}
				} else {
					for j := 0; j < n; j++ {
						r := j
						if gather {
							r = int(idx[j])
						}
						out[j] = countRunes(src.DictValue(src.Code(r)))
					}
				}
				s.dict = vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: n, Ints: out}
				o := operand{dense: true, computed: true}
				o.cols[vec.KindInt] = &s.dict

				return o, nil
			}
			dstValid := dstCol.UseValid(n)
			validCount := 0
			for j := 0; j < n; j++ {
				r := j
				if gather {
					r = int(idx[j])
				}
				if src.Valid.Get(r) {
					if byteLen {
						code := src.Code(r)
						out[j] = int64(offs[code+1] - offs[code])
					} else {
						out[j] = countRunes(src.DictValue(src.Code(r)))
					}
					dstValid.Set(j)
					validCount++
				} else {
					out[j] = 0
				}
			}
			if validCount == 0 {
				return operand{dense: true, computed: true}, nil
			}
			var outValid vec.Bitmap
			if validCount < n {
				outValid = dstValid
			}
			s.dict = vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: n, Valid: outValid, Ints: out}
			o := operand{dense: true, computed: true}
			o.cols[vec.KindInt] = &s.dict

			return o, nil
		default:
			dstCol := &s.row.cols[vec.KindInt]
			out := sized(dstCol.Ints, n)
			dstCol.Ints = out
			outValid, empty := lengthFlatStrings(out, dstCol, src, gather, n, idx, byteLen)
			if empty {
				return operand{dense: true, computed: true}, nil
			}
			s.dict = vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: n, Valid: outValid, Ints: out}
			o := operand{dense: true, computed: true}
			o.cols[vec.KindInt] = &s.dict

			return o, nil
		}
	}

	// Single-kind non-string scalar fast path.
	if only != nil && only.Kind != vec.KindVariant {
		if only.Layout == vec.Const {
			var l int64
			switch only.Kind {
			case vec.KindInt:
				l = lengthInt(only.Ints[0])
			case vec.KindFloat:
				l = lengthFloat(only.Floats[0])
			case vec.KindBool:
				if only.Bools.Get(0) {
					l = 4
				} else {
					l = 5
				}
			}
			s.constInt[0] = l
			if only.Valid == nil {
				s.dict = vec.Column{Kind: vec.KindInt, Layout: vec.Const, Rows: n, Ints: s.constInt[:]}
				o := operand{dense: true, computed: true}
				o.cols[vec.KindInt] = &s.dict

				return o, nil
			}
			s.dict = vec.Column{Kind: vec.KindInt, Layout: vec.Const, Rows: only.Rows, Valid: only.Valid, Ints: s.constInt[:]}
			o := operand{dense: srcOp.dense, computed: true}
			o.cols[vec.KindInt] = &s.dict

			return o, nil
		}
	}

	// General path for mixed-kind columns, non-const non-strings, and variants.
	dstCol := &s.row.cols[vec.KindInt]
	out := sized(dstCol.Ints, n)
	dstCol.Ints = out
	dstValid := dstCol.UseValid(n)
	validCount := 0
	for j := 0; j < n; j++ {
		r := j
		if gather {
			r = int(idx[j])
		}
		var l int64
		var ok bool
		if byteLen {
			l, ok = byteLengthValue(srcOp.at(r))
		} else {
			l, ok = lengthValue(srcOp.at(r))
		}
		if ok {
			out[j] = l
			dstValid.Set(j)
			validCount++
		} else {
			out[j] = 0
		}
	}
	if validCount == 0 {
		return operand{dense: true, computed: true}, nil
	}
	var outValid vec.Bitmap
	if validCount < n {
		outValid = dstValid
	}
	s.dict = vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: n, Valid: outValid, Ints: out}
	o := operand{dense: true, computed: true}
	o.cols[vec.KindInt] = &s.dict

	return o, nil
}

// evalLengthInt computes OpLength or OpByteLength for evalInt callers
// (predInts, integer arithmetic, memoized shared expressions, and row gather).
// When out is nil (unmemoized caller), it may return a direct slice into a
// length-only buffer to avoid copying. Callers only invoke this when e.ints is
// true, meaning e.args[0] is OpColumn, OpLiteral, or an integer subtree (never
// calling w.operand).
func (w *worker) evalLengthInt(e *sexpr, out []int64, n int, idx []uint32, depth int) ([]int64, []uint8, error) {
	alloc := func() []int64 {
		if out != nil {
			return out
		}
		out = sized(w.ints[depth], n)
		w.ints[depth] = out

		return out
	}
	byteLen := e.op == OpByteLength
	arg := e.args[0]
	switch {
	case arg.op == OpLiteral:
		out = alloc()
		var l int64
		var ok bool
		if byteLen {
			l, ok = byteLengthValue(arg.lit)
		} else {
			l, ok = lengthValue(arg.lit)
		}
		if !ok {
			clear(out)
			valid := sized(w.valids[depth], n)
			w.valids[depth] = valid
			clear(valid)

			return out, valid, nil
		}
		for i := range out {
			out[i] = l
		}

		return out, nil, nil
	case arg.op != OpColumn:
		a, va, err := w.evalInt(arg, n, idx, depth+1)
		if err != nil {
			return nil, nil, err
		}
		out = alloc()
		for i, v := range a[:n] {
			out[i] = lengthInt(v)
		}

		return out, va, nil
	}

	// OpColumn: check whether only KindString is present in this block.
	hasStr := arg.kinds&kindBit(vec.KindString) != 0 && w.has(arg.path, vec.KindString)
	hasOther := false
	for kind := vec.KindBool; kind <= vec.KindVariant; kind++ {
		if kind != vec.KindString && arg.kinds&kindBit(kind) != 0 && w.has(arg.path, kind) {
			hasOther = true

			break
		}
	}
	if !hasStr && !hasOther {
		out = alloc()
		clear(out)
		valid := sized(w.valids[depth], n)
		w.valids[depth] = valid
		clear(valid)

		return out, valid, nil
	}
	if hasStr && !hasOther {
		if byteLen && w.useLengths(arg.path) {
			lc, err := w.stringLengths(arg.path)
			if err != nil {
				return nil, nil, err
			}
			if lc != nil {
				var valid []uint8
				if lc.Valid != nil {
					valid = sized(w.valids[depth], n)
					w.valids[depth] = valid
					if idx == nil {
						vec.MaskFromBitmap(valid, lc.Valid)
					} else {
						sv := lc.Valid
						allValid := true
						for j, r := range idx[:n] {
							m := uint8(0) - uint8(sv[r>>6]>>(r&63)&1)
							valid[j] = m
							if m == 0 {
								allValid = false
							}
						}
						if allValid {
							valid = nil
						}
					}
				}
				switch {
				case lc.Layout == vec.Const:
					out = alloc()
					l := lc.Ints[0]
					for i := range out {
						out[i] = l
					}

					return out, valid, nil
				case idx == nil && out == nil:
					return lc.Ints[:n], valid, nil
				case idx == nil:
					copy(out, lc.Ints[:n])

					return out, valid, nil
				default:
					out = alloc()[:n]
					src := lc.Ints
					sel := idx[:n]
					i := 0
					for ; i+3 < n; i += 4 {
						ss := sel[i : i+4 : i+4]
						ds := out[i : i+4 : i+4]
						ds[0] = src[ss[0]]
						ds[1] = src[ss[1]]
						ds[2] = src[ss[2]]
						ds[3] = src[ss[3]]
					}
					for ; i < n; i++ {
						out[i] = src[sel[i]]
					}

					return out, valid, nil
				}
			}
		}
		src, err := w.column(arg.path, vec.KindString)
		if err != nil {
			return nil, nil, err
		}
		out = alloc()
		if src == nil {
			clear(out)
			valid := sized(w.valids[depth], n)
			w.valids[depth] = valid
			clear(valid)

			return out, valid, nil
		}

		return out, w.evalLengthStringInt(&w.outs[e.slot], src, out, n, idx, depth, byteLen), nil
	}

	// Mixed-kind or non-string column: decode present kinds directly without
	// entering w.operand.
	var o operand
	for kind := vec.KindBool; kind <= vec.KindVariant; kind++ {
		if arg.kinds&kindBit(kind) == 0 {
			continue
		}
		c, err := w.column(arg.path, kind)
		if err != nil {
			return nil, nil, err
		}
		o.cols[kind] = c
	}
	out = alloc()
	valid := sized(w.valids[depth], n)
	w.valids[depth] = valid
	allValid := true
	for j := 0; j < n; j++ {
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		var l int64
		var ok bool
		if byteLen {
			l, ok = byteLengthValue(o.at(r))
		} else {
			l, ok = lengthValue(o.at(r))
		}
		if ok {
			out[j] = l
			valid[j] = 0xFF
		} else {
			out[j] = 0
			valid[j] = 0
			allValid = false
		}
	}
	if allValid {
		return out, nil, nil
	}

	return out, valid, nil
}

func (w *worker) evalLengthStringInt(s *scalarOut, src *vec.Column, out []int64, n int, idx []uint32, depth int, byteLen bool) []uint8 {
	var valid []uint8
	if src.Valid != nil {
		valid = sized(w.valids[depth], n)
		w.valids[depth] = valid
		if idx == nil {
			vec.MaskFromBitmap(valid, src.Valid)
		} else {
			sv := src.Valid
			allValid := true
			for j, r := range idx[:n] {
				m := uint8(0) - uint8(sv[r>>6]>>(r&63)&1)
				valid[j] = m
				if m == 0 {
					allValid = false
				}
			}
			if allValid {
				valid = nil
			}
		}
	}

	switch src.Layout {
	case vec.Const:
		if src.DictLen() == 0 {
			clear(out)
			valid = sized(w.valids[depth], n)
			w.valids[depth] = valid
			clear(valid)

			return valid
		}
		var l int64
		if byteLen {
			l = int64(len(src.DictValue(0)))
		} else {
			l = countRunes(src.DictValue(0))
		}
		for i := range out {
			out[i] = l
		}

		return valid
	case vec.Dict:
		entries := src.DictLen()
		if entries == 0 {
			clear(out)
			valid = sized(w.valids[depth], n)
			w.valids[depth] = valid
			clear(valid)

			return valid
		}
		if entries < n {
			entryLen, allEqual := lengthDictEntries(s, src, byteLen)
			if allEqual {
				l := entryLen[0]
				for i := range out {
					out[i] = l
				}

				return valid
			}
			if len(src.Codes8) != 0 {
				var lut [256]int64
				copy(lut[:], entryLen)
				codes := src.Codes8
				if idx == nil {
					c := codes[:n]
					i := 0
					for ; i+4 <= n; i += 4 {
						out[i] = lut[c[i]]
						out[i+1] = lut[c[i+1]]
						out[i+2] = lut[c[i+2]]
						out[i+3] = lut[c[i+3]]
					}
					for ; i < n; i++ {
						out[i] = lut[c[i]]
					}
				} else {
					sel := idx[:n]
					i := 0
					for ; i+4 <= n; i += 4 {
						out[i] = lut[codes[sel[i]]]
						out[i+1] = lut[codes[sel[i+1]]]
						out[i+2] = lut[codes[sel[i+2]]]
						out[i+3] = lut[codes[sel[i+3]]]
					}
					for ; i < n; i++ {
						out[i] = lut[codes[sel[i]]]
					}
				}

				return valid
			}
			codes := src.Codes16
			switch {
			case idx == nil && src.Valid == nil:
				c := codes[:n]
				i := 0
				for ; i+4 <= n; i += 4 {
					out[i] = entryLen[c[i]]
					out[i+1] = entryLen[c[i+1]]
					out[i+2] = entryLen[c[i+2]]
					out[i+3] = entryLen[c[i+3]]
				}
				for ; i < n; i++ {
					out[i] = entryLen[c[i]]
				}
			case idx == nil:
				sv := src.Valid
				for i := 0; i < n; i++ {
					if sv[i>>6]&(1<<(uint(i)&63)) != 0 {
						out[i] = entryLen[codes[i]]
					} else {
						out[i] = 0
					}
				}
			case src.Valid == nil:
				sel := idx[:n]
				i := 0
				for ; i+4 <= n; i += 4 {
					out[i] = entryLen[codes[sel[i]]]
					out[i+1] = entryLen[codes[sel[i+1]]]
					out[i+2] = entryLen[codes[sel[i+2]]]
					out[i+3] = entryLen[codes[sel[i+3]]]
				}
				for ; i < n; i++ {
					out[i] = entryLen[codes[sel[i]]]
				}
			default:
				sv := src.Valid
				for j, r := range idx[:n] {
					if sv[r>>6]&(1<<(r&63)) != 0 {
						out[j] = entryLen[codes[r]]
					} else {
						out[j] = 0
					}
				}
			}

			return valid
		}
		offs := src.Offsets
		for j := 0; j < n; j++ {
			r := j
			if idx != nil {
				r = int(idx[j])
			}
			if src.IsValid(r) {
				if byteLen {
					code := src.Code(r)
					out[j] = int64(offs[code+1] - offs[code])
				} else {
					out[j] = countRunes(src.DictValue(src.Code(r)))
				}
			} else {
				out[j] = 0
			}
		}

		return valid
	default:
		offs, data := src.Offsets, src.Data
		ascii := byteLen || ((idx == nil || n >= src.Rows/2) && !hasHighBit(data))
		if ascii {
			if idx == nil {
				i := 0
				for ; i+4 <= n; i += 4 {
					o0, o1, o2, o3, o4 := offs[i], offs[i+1], offs[i+2], offs[i+3], offs[i+4]
					out[i] = int64(o1 - o0)
					out[i+1] = int64(o2 - o1)
					out[i+2] = int64(o3 - o2)
					out[i+3] = int64(o4 - o3)
				}
				for ; i < n; i++ {
					out[i] = int64(offs[i+1] - offs[i])
				}

				return valid
			}
			sel := idx[:n]
			i := 0
			for ; i+4 <= n; i += 4 {
				r0, r1, r2, r3 := sel[i], sel[i+1], sel[i+2], sel[i+3]
				out[i] = int64(offs[r0+1] - offs[r0])
				out[i+1] = int64(offs[r1+1] - offs[r1])
				out[i+2] = int64(offs[r2+1] - offs[r2])
				out[i+3] = int64(offs[r3+1] - offs[r3])
			}
			for ; i < n; i++ {
				r := sel[i]
				out[i] = int64(offs[r+1] - offs[r])
			}

			return valid
		}
		switch {
		case idx == nil && src.Valid == nil:
			for i := 0; i < n; i++ {
				out[i] = countRunes(data[offs[i]:offs[i+1]])
			}
		case idx == nil:
			clear(out)
			sv := src.Valid
			words := vec.BitmapWords(n)
			for wi := 0; wi < words; wi++ {
				word := sv[wi]
				if word == 0 {
					continue
				}
				base := wi << 6
				for ; word != 0; word &= word - 1 {
					j := base + bits.TrailingZeros64(word)
					if j >= n {
						break
					}
					out[j] = countRunes(data[offs[j]:offs[j+1]])
				}
			}
		case src.Valid == nil:
			for j, r := range idx[:n] {
				out[j] = countRunes(data[offs[r]:offs[r+1]])
			}
		default:
			sv := src.Valid
			for j, r := range idx[:n] {
				if sv[r>>6]&(1<<(r&63)) != 0 {
					out[j] = countRunes(data[offs[r]:offs[r+1]])
				} else {
					out[j] = 0
				}
			}
		}

		return valid
	}
}
