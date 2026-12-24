package exec

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const maxCartesianConcatBytes = 64 << 10

func caseASCIIBytes(dst, src []byte, upper bool) bool {
	if upper {
		return vec.UpperASCIIBytes(dst, src)
	}

	return vec.LowerASCIIBytes(dst, src)
}

// appendChangeCase appends src folded to lower or upper case into dst, using
// SIMD/SWAR ASCII folding on the common path and falling back to UTF-8 rune
// mapping (replacing invalid bytes with U+FFFD) when any byte >= 0x80 appears.
func appendChangeCase(dst, src []byte, upper bool) []byte {
	if len(src) == 0 {
		return dst
	}
	start := len(dst)
	dst = slices.Grow(dst, len(src))[:start+len(src)]
	if caseASCIIBytes(dst[start:], src, upper) {
		return dst
	}

	return appendChangeCaseUTF8(dst[:start], src, upper)
}

func appendChangeCaseUTF8(dst, src []byte, upper bool) []byte {
	from, fn := byte('A'), unicode.ToLower
	if upper {
		from, fn = 'a', unicode.ToUpper
	}
	for i := 0; i < len(src); i++ {
		c := src[i]
		if c >= utf8.RuneSelf {
			s := unsafe.String(unsafe.SliceData(src[i:]), len(src)-i)
			for _, r := range s {
				dst = utf8.AppendRune(dst, fn(r))
			}

			return dst
		}
		if c-from < 26 {
			c ^= 0x20
		}
		dst = append(dst, c)
	}

	return dst
}

// saturateFloatToInt64 matches irfunc.toInt: NaN gives 0 and out-of-range
// floats saturate to int64 bounds.
func saturateFloatToInt64(f float64) int64 {
	switch {
	case f != f:
		return 0
	case f >= 1<<63:
		return math.MaxInt64
	case f < -(1 << 63):
		return math.MinInt64
	}

	return int64(f)
}

func parseIntDecimal(s string) (int64, bool) {
	if s == "" {
		return 0, false
	}
	digits := s
	if digits[0] == '+' || digits[0] == '-' {
		digits = digits[1:]
	}
	if digits == "" {
		return 0, false
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)

	return n, err == nil
}

// scalarNumInt interprets v as an int64 matching irfunc.numInt semantics.
func scalarNumInt(v Value) (int64, bool) {
	switch v.Kind {
	case vec.KindInt:
		return v.Int, true
	case vec.KindFloat:
		if math.IsNaN(v.Float) || math.IsInf(v.Float, 0) {
			return 0, false
		}

		return saturateFloatToInt64(v.Float), true
	case vec.KindBool:
		return int64(btoi(v.Bool)), true
	case vec.KindString:
		s := strings.TrimSpace(unsafe.String(unsafe.SliceData(v.Bytes), len(v.Bytes)))
		if n, ok := parseIntDecimal(s); ok {
			return n, true
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return saturateFloatToInt64(f), true
		}
	case vec.KindVariant:
		if len(v.Bytes) == 0 || v.Bytes[0] == 0x00 || v.Bytes[0] == 0x06 || v.Bytes[0] == 0x07 {
			return 0, false
		}
		text, err := variant.AppendJSON(nil, v.Bytes)
		if err != nil {
			return 0, false
		}
		dec := json.NewDecoder(bytes.NewReader(text))
		dec.UseNumber()
		var x any
		if dec.Decode(&x) != nil {
			return 0, false
		}
		switch t := x.(type) {
		case bool:
			return int64(btoi(t)), true
		case string:
			return scalarNumInt(Value{Kind: vec.KindString, Bytes: []byte(t)})
		case json.Number:
			if n, err := t.Int64(); err == nil {
				return n, true
			}
			if f, err := t.Float64(); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
				return saturateFloatToInt64(f), true
			}
		}
	}

	return 0, false
}

// isVariantNull reports whether v is a null, missing, or variant-null scalar.
func isStrictNull(v Value) bool {
	if v.IsNull() {
		return true
	}
	if v.Kind == vec.KindVariant && (len(v.Bytes) == 0 || v.Bytes[0] == 0x00) {
		return true
	}

	return false
}

func evalCaseValue(arg Value, buf []byte, upper bool) (Value, []byte) {
	text, buf, ok := appendCanonicalText(arg, buf, true)
	if !ok {
		return Value{}, buf
	}
	start := len(buf)
	buf = appendChangeCase(buf, text, upper)

	return Value{Kind: vec.KindString, Bytes: buf[start:]}, buf
}

func evalConcatValue(args []Value, buf []byte) (Value, []byte) {
	start := len(buf)
	for _, v := range args {
		if v.Kind == vec.KindString {
			buf = append(buf, v.Bytes...)

			continue
		}
		before := len(buf)
		text, nextBuf, ok := appendCanonicalText(v, buf, true)
		if !ok {
			return Value{}, buf[:start]
		}
		// appendCanonicalText returns a subslice of v.Bytes without appending
		// to buf for embedded variant strings (tag 0x05).
		if len(nextBuf) == before && len(text) > 0 {
			buf = append(nextBuf, text...)
		} else {
			buf = nextBuf
		}
	}

	return Value{Kind: vec.KindString, Bytes: buf[start:]}, buf
}

func evalSubstrValue(args []Value, buf []byte) (Value, []byte) {
	for _, v := range args {
		if isStrictNull(v) {
			return Value{}, buf
		}
	}
	text, buf, ok := appendCanonicalText(args[0], buf, true)
	if !ok {
		return Value{}, buf
	}
	startVal, ok := scalarNumInt(args[1])
	if !ok {
		return Value{}, buf
	}
	if startVal == 0 {
		return Value{Kind: vec.KindString}, buf
	}
	ascii := vec.IsASCII(text)
	var count int64
	if ascii {
		count = int64(len(text))
	} else {
		count = countRunes(text)
	}
	var from int64
	if startVal > 0 {
		from = startVal - 1
	} else {
		from = count + startVal
	}
	if from < 0 || from >= count {
		return Value{Kind: vec.KindString}, buf
	}
	to := count
	if len(args) > 2 {
		l, ok := scalarNumInt(args[2])
		if !ok {
			return Value{}, buf
		}
		if l < 0 {
			return Value{Kind: vec.KindString}, buf
		}
		if from+l < to {
			to = from + l
		}
		// Match irfunc/row-engine signed int64 overflow check.
		if to < from {
			return Value{}, buf
		}
	}
	if ascii {
		return Value{Kind: vec.KindString, Bytes: text[from:to]}, buf
	}
	sub, buf := sliceRunes(buf, text, from, to)

	return Value{Kind: vec.KindString, Bytes: sub}, buf
}

// sliceRunes extracts runes [from, to) from UTF-8 bytes s, replacing any
// invalid UTF-8 bytes inside the slice with U+FFFD to match irfunc.
func sliceRunes(dst, s []byte, from, to int64) ([]byte, []byte) {
	if from >= to {
		return nil, dst
	}
	str := unsafe.String(unsafe.SliceData(s), len(s))
	i, byteStart, byteEnd := int64(0), -1, len(s)
	for off := range str {
		if i == from {
			byteStart = off
		}
		if i == to {
			byteEnd = off

			break
		}
		i++
	}
	if byteStart < 0 {
		byteStart = len(s)
	}
	sub := s[byteStart:byteEnd]
	if !utf8.Valid(sub) {
		at := len(dst)
		subStr := unsafe.String(unsafe.SliceData(sub), len(sub))
		for _, r := range subStr {
			dst = utf8.AppendRune(dst, r)
		}

		return dst[at:], dst
	}

	return sub, dst
}

// substrASCIIBounds computes the [lo, hi) byte slice bounds for an ASCII string
// of length count. ok is false on signed int64 length overflow (NULL).
func substrASCIIBounds(count, startVal int64, hasLen bool, lenVal int64) (lo, hi int64, ok bool) {
	if startVal == 0 {
		return 0, 0, true
	}
	var from int64
	if startVal > 0 {
		from = startVal - 1
	} else {
		from = count + startVal
	}
	if from < 0 || from >= count {
		return 0, 0, true
	}
	to := count
	if hasLen {
		if lenVal < 0 {
			return 0, 0, true
		}
		if from+lenVal < to {
			to = from + lenVal
		}
		if to < from {
			return 0, 0, false
		}
	}

	return from, to, true
}

// denseConstValue returns the single constant Value of op when every selected
// row holds that same non-null value.
func denseConstValue(expr *sexpr, op *operand) (Value, bool) {
	if expr.op == OpLiteral {
		if isStrictNull(expr.lit) {
			return Value{}, false
		}

		return expr.lit, true
	}
	only := op.onlyNonNull()
	if only == nil || only.Layout != vec.Const || only.Valid != nil || op.cols[vec.KindNull] != nil {
		return Value{}, false
	}
	if only.Kind == vec.KindString && only.DictLen() == 0 {
		return Value{}, false
	}
	v := op.at(0)
	if isStrictNull(v) {
		return Value{}, false
	}

	return v, true
}

// zeroInvalidCodes8 clears codes[j] to 0 wherever valid.Get(j) is false so
// downstream vec.Histogram8 can subtract missing counts from hist[0].
func zeroInvalidCodes8(codes []uint8, valid vec.Bitmap, n, validCount int, maskBuf []uint8) []uint8 {
	if validCount > n-n/8 {
		words := vec.BitmapWords(n)
		for wi := 0; wi < words; wi++ {
			inv := ^valid[wi]
			if wi == words-1 {
				if rem := uint(n) & 63; rem != 0 {
					inv &= (uint64(1) << rem) - 1
				}
			}
			base := wi << 6
			for ; inv != 0; inv &= inv - 1 {
				codes[base+bits.TrailingZeros64(inv)] = 0
			}
		}

		return maskBuf
	}
	mask := sized(maskBuf, n)
	vec.MaskFromBitmap(mask, valid)
	vec.MaskAnd(codes[:n], codes[:n], mask[:n])

	return mask
}

// intersectBitmaps writes the bitwise AND of the provided validity bitmaps into
// dst (length vec.BitmapWords(n)), returning (dst, validCount).
func intersectBitmaps(dst vec.Bitmap, n int, idx []uint32, bitmaps []vec.Bitmap, dense []bool) (vec.Bitmap, int) {
	words := vec.BitmapWords(n)
	dst = sized(dst, words)
	for i := range dst {
		dst[i] = ^uint64(0)
	}
	if rem := uint(n) & 63; rem != 0 {
		dst[words-1] = (uint64(1) << rem) - 1
	}
	for k, bm := range bitmaps {
		if bm == nil {
			continue
		}
		if idx == nil || dense[k] {
			for wi := 0; wi < words; wi++ {
				dst[wi] &= bm[wi]
			}

			continue
		}
		for wi := 0; wi < words; wi++ {
			w := dst[wi]
			if w == 0 {
				continue
			}
			base := wi << 6
			var keep uint64
			for ; w != 0; w &= w - 1 {
				bit := uint(bits.TrailingZeros64(w))
				r := idx[base+int(bit)]
				if bm[r>>6]&(1<<(r&63)) != 0 {
					keep |= 1 << bit
				}
			}
			dst[wi] = keep
		}
	}
	count := 0
	for _, w := range dst {
		count += bits.OnesCount64(w)
	}

	return dst, count
}

// evalCase evaluates OpLower and OpUpper natively across Const, Dict, and Flat
// string columns using SIMD ASCII case-folding with per-string UTF-8 fallback.
func (w *worker) evalCase(e *sexpr, n int, idx []uint32) (operand, error) {
	if n == 0 {
		return operand{dense: true, computed: true}, nil
	}
	srcOp, err := w.operand(e.args[0], n, idx)
	if err != nil {
		return operand{}, err
	}
	if srcOp.emptyNonNull() {
		return operand{dense: true, computed: true}, nil
	}

	upper := e.op == OpUpper
	s := &w.outs[e.slot]
	only := srcOp.onlyNonNull()
	canAliasSrc := e.args[0].op == OpColumn || !e.memoize

	if src := srcOp.cols[vec.KindString]; src != nil && only == src {
		switch src.Layout {
		case vec.Const:
			if src.DictLen() == 0 {
				return operand{dense: true, computed: true}, nil
			}
			s.dictData = appendChangeCase(s.dictData[:0], src.DictValue(0), upper)
			s.dictOffs = append(s.dictOffs[:0], 0, uint32(len(s.dictData)))
			if src.Valid == nil {
				s.dict = vec.Column{
					Kind:    vec.KindString,
					Layout:  vec.Const,
					Rows:    n,
					Offsets: s.dictOffs[:2],
					Data:    s.dictData,
				}
				o := operand{dense: true, computed: true}
				o.cols[vec.KindString] = &s.dict

				return o, nil
			}
			outValid := src.Valid
			if !canAliasSrc {
				outValid = vec.Bitmap(sized(s.bools, len(src.Valid)))
				copy(outValid, src.Valid)
				s.bools = outValid
			}
			s.dict = vec.Column{
				Kind:    vec.KindString,
				Layout:  vec.Const,
				Rows:    src.Rows,
				Valid:   outValid,
				Offsets: s.dictOffs[:2],
				Data:    s.dictData,
			}
			o := operand{dense: srcOp.dense, computed: true}
			o.cols[vec.KindString] = &s.dict

			return o, nil

		case vec.Dict:
			entries := src.DictLen()
			if entries == 0 {
				return operand{dense: true, computed: true}, nil
			}
			if entries < n {
				return w.evalCaseDict(s, src, srcOp.dense, canAliasSrc, upper, n, idx)
			}

			return w.evalCaseStringRows(s, src, srcOp.dense, upper, n, idx)

		default: // vec.Flat
			gather := idx != nil && !srcOp.dense
			if !gather {
				return w.evalCaseFlatContiguous(s, src, srcOp.dense, canAliasSrc, upper, n)
			}

			return w.evalCaseStringRows(s, src, srcOp.dense, upper, n, idx)
		}
	}

	return w.evalCaseGeneral(s, &srcOp, upper, n, idx)
}

func (w *worker) evalCaseDict(
	s *scalarOut,
	src *vec.Column,
	srcDense, canAliasSrc, upper bool,
	n int,
	idx []uint32,
) (operand, error) {
	entries := src.DictLen()
	entCol := &s.ent.cols[vec.KindString]
	entCol.Kind, entCol.Layout, entCol.Rows, entCol.Valid = vec.KindString, vec.Flat, entries, nil

	offs, data := src.Offsets, src.Data
	startOff, endOff := offs[0], offs[entries]
	raw := data[startOff:endOff]
	entCol.Data = sized(entCol.Data, len(raw))
	if caseASCIIBytes(entCol.Data, raw, upper) {
		var outOffs []uint32
		if startOff == 0 && canAliasSrc {
			outOffs = offs[:entries+1]
		} else {
			outOffs = sized(entCol.Offsets, entries+1)
			if startOff == 0 {
				copy(outOffs, offs[:entries+1])
			} else {
				for i := 0; i <= entries; i++ {
					outOffs[i] = offs[i] - startOff
				}
			}
			entCol.Offsets = outOffs
		}
		ent := vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Flat,
			Rows:    entries,
			Offsets: outOffs,
			Data:    entCol.Data,
		}

		return w.compactStringDict(s, src, srcDense, &ent, false, nil, n, idx)
	}

	entOffs := sized(entCol.Offsets, entries+1)
	entData := entCol.Data[:0]
	for code := 0; code < entries; code++ {
		if code&1023 == 0 {
			if err := w.x.check(); err != nil {
				return operand{}, err
			}
		}
		entOffs[code] = uint32(len(entData))
		entData = appendChangeCase(entData, data[offs[code]:offs[code+1]], upper)
		if uint64(len(entData)) > math.MaxUint32 {
			entCol.Offsets, entCol.Data = entOffs, entData

			return operand{}, errComputedStrings
		}
	}
	entOffs[entries] = uint32(len(entData))
	entCol.Offsets, entCol.Data = entOffs, entData

	return w.compactStringDict(s, src, srcDense, entCol, false, nil, n, idx)
}

func (w *worker) evalCaseFlatContiguous(
	s *scalarOut,
	src *vec.Column,
	srcDense, canAliasSrc, upper bool,
	n int,
) (operand, error) {
	c := &s.row.cols[vec.KindString]
	offs, data := src.Offsets, src.Data
	startOff, endOff := offs[0], offs[n]
	raw := data[startOff:endOff]
	c.Data = sized(c.Data, len(raw))
	if caseASCIIBytes(c.Data, raw, upper) {
		var outOffs []uint32
		if startOff == 0 && canAliasSrc {
			outOffs = offs[:n+1]
		} else {
			outOffs = sized(c.Offsets, n+1)
			if startOff == 0 {
				copy(outOffs, offs[:n+1])
			} else {
				for i := 0; i <= n; i++ {
					outOffs[i] = offs[i] - startOff
				}
			}
			c.Offsets = outOffs
		}
		outValid := src.Valid
		if outValid != nil && (!canAliasSrc || n < src.Rows) {
			words := vec.BitmapWords(n)
			outValid = vec.Bitmap(sized(s.bools, words))
			copy(outValid, src.Valid[:words])
			if rem := uint(n) & 63; rem != 0 {
				outValid[words-1] &= (uint64(1) << rem) - 1
			}
			s.bools = outValid
		}
		s.dict = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Flat,
			Rows:    n,
			Valid:   outValid,
			Offsets: outOffs,
			Data:    c.Data,
		}
		o := operand{dense: srcDense || n != src.Rows, computed: true}
		o.cols[vec.KindString] = &s.dict

		return o, nil
	}

	// Mixed ASCII + UTF-8 fallback: preserve byte-length changes per row.
	outOffs := sized(c.Offsets, n+1)
	outData := c.Data[:0]
	if src.Valid == nil {
		for j := 0; j < n; j++ {
			if j&1023 == 0 {
				if err := w.x.check(); err != nil {
					return operand{}, err
				}
			}
			outOffs[j] = uint32(len(outData))
			outData = appendChangeCase(outData, data[offs[j]:offs[j+1]], upper)
			if uint64(len(outData)) > math.MaxUint32 {
				c.Offsets, c.Data = outOffs, outData

				return operand{}, errComputedStrings
			}
		}
		outOffs[n] = uint32(len(outData))
		c.Offsets, c.Data = outOffs, outData
		s.dict = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Flat,
			Rows:    n,
			Offsets: outOffs,
			Data:    outData,
		}
		o := operand{dense: srcDense || n != src.Rows, computed: true}
		o.cols[vec.KindString] = &s.dict

		return o, nil
	}

	vld := src.Valid
	words := vec.BitmapWords(n)
	filled := 0
	validCount := 0
	for wi := 0; wi < words; wi++ {
		if wi&15 == 0 {
			if err := w.x.check(); err != nil {
				return operand{}, err
			}
		}
		word := vld[wi]
		if word == 0 {
			continue
		}
		baseRow := wi << 6
		for ; word != 0; word &= word - 1 {
			j := baseRow + bits.TrailingZeros64(word)
			if j >= n {
				break
			}
			end := uint32(len(outData))
			for r := filled; r <= j; r++ {
				outOffs[r] = end
			}
			filled = j + 1
			validCount++
			outData = appendChangeCase(outData, data[offs[j]:offs[j+1]], upper)
			if uint64(len(outData)) > math.MaxUint32 {
				c.Offsets, c.Data = outOffs, outData

				return operand{}, errComputedStrings
			}
		}
	}
	end := uint32(len(outData))
	for r := filled; r <= n; r++ {
		outOffs[r] = end
	}
	c.Offsets, c.Data = outOffs, outData
	if validCount == 0 {
		return operand{dense: true, computed: true}, nil
	}
	var outValid vec.Bitmap
	if validCount < n {
		outValid = vld
		if !canAliasSrc {
			outValid = vec.Bitmap(sized(s.bools, words))
			copy(outValid, vld[:words])
			s.bools = outValid
		}
	}
	s.dict = vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Flat,
		Rows:    n,
		Valid:   outValid,
		Offsets: outOffs,
		Data:    outData,
	}
	o := operand{dense: srcDense || n != src.Rows, computed: true}
	o.cols[vec.KindString] = &s.dict

	return o, nil
}

func (w *worker) evalCaseStringRows(
	s *scalarOut,
	src *vec.Column,
	srcDense, upper bool,
	n int,
	idx []uint32,
) (operand, error) {
	c := &s.row.cols[vec.KindString]
	outOffs := sized(c.Offsets, n+1)
	gather := idx != nil && !srcDense
	flat := src.Layout == vec.Flat
	offs, data := src.Offsets, src.Data

	// Estimate output bytes to avoid reallocations on ASCII inputs.
	var estBytes uint64
	if flat && src.Valid == nil && gather {
		for _, r := range idx[:n] {
			estBytes += uint64(offs[r+1] - offs[r])
		}
	} else if flat && src.Valid == nil {
		estBytes = uint64(offs[n] - offs[0])
	}
	outData := c.Data[:0]
	if estBytes > 0 && estBytes <= math.MaxUint32 {
		outData = slices.Grow(outData, int(estBytes))
	}

	var outValid vec.Bitmap
	validCount := 0
	if src.Valid != nil {
		outValid = vec.Bitmap(sized(s.bools, vec.BitmapWords(n)))
		clear(outValid)
		s.bools = outValid
	}
	filled := 0
	for j := 0; j < n; j++ {
		if j&1023 == 0 {
			if err := w.x.check(); err != nil {
				return operand{}, err
			}
		}
		r := j
		if gather {
			r = int(idx[j])
		}
		if src.Valid != nil && !src.Valid.Get(r) {
			continue
		}
		if outValid != nil {
			outValid[j>>6] |= 1 << (uint(j) & 63)
		}
		validCount++
		end := uint32(len(outData))
		for k := filled; k <= j; k++ {
			outOffs[k] = end
		}
		filled = j + 1
		var v []byte
		if flat {
			v = data[offs[r]:offs[r+1]]
		} else {
			v = src.Bytes(r)
		}
		outData = appendChangeCase(outData, v, upper)
		if uint64(len(outData)) > math.MaxUint32 {
			c.Offsets, c.Data = outOffs, outData

			return operand{}, errComputedStrings
		}
	}
	end := uint32(len(outData))
	for k := filled; k <= n; k++ {
		outOffs[k] = end
	}
	c.Offsets, c.Data = outOffs, outData
	if validCount == 0 {
		return operand{dense: true, computed: true}, nil
	}
	if validCount == n {
		outValid = nil
	}
	s.dict = vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Flat,
		Rows:    n,
		Valid:   outValid,
		Offsets: outOffs,
		Data:    outData,
	}
	o := operand{dense: true, computed: true}
	o.cols[vec.KindString] = &s.dict

	return o, nil
}

func (w *worker) evalCaseGeneral(
	s *scalarOut,
	srcOp *operand,
	upper bool,
	n int,
	idx []uint32,
) (operand, error) {
	gather := idx != nil && !srcOp.dense
	var fb flatStrOut
	fb.begin(s, n, true, true)
	buf := s.buf
	for j := 0; j < n; j++ {
		if j&1023 == 0 {
			if err := w.x.check(); err != nil {
				return operand{}, err
			}
		}
		r := j
		if gather {
			r = int(idx[j])
		}
		text, nextBuf, ok := appendCanonicalText(srcOp.at(r), buf[:0], true)
		buf = nextBuf
		if !ok {
			continue
		}
		start := len(buf)
		buf = appendChangeCase(buf, text, upper)
		fb.put(j, buf[start:])
	}
	s.buf = buf

	return fb.finish()
}

// evalSubstr evaluates OpSubstr natively across Const, Dict, and Flat columns.
func (w *worker) evalSubstr(e *sexpr, n int, idx []uint32) (operand, error) {
	if n == 0 {
		return operand{dense: true, computed: true}, nil
	}
	base := len(w.opers)
	defer func() { w.opers = w.opers[:base] }()
	for _, a := range e.args {
		o, err := w.operand(a, n, idx)
		if err != nil {
			return operand{}, err
		}
		if o.emptyNonNull() {
			return operand{dense: true, computed: true}, nil
		}
		w.opers = append(w.opers, o)
	}
	args := w.opers[base:]
	s := &w.outs[e.slot]
	hasLen := len(args) > 2

	startConst, startOK := denseConstValue(e.args[1], &args[1])
	var lenConst Value
	lenOK := !hasLen
	if hasLen {
		lenConst, lenOK = denseConstValue(e.args[2], &args[2])
	}

	// All-Const O(1) fast path.
	if startOK && lenOK {
		if s0Const, ok0 := denseConstValue(e.args[0], &args[0]); ok0 {
			var vals [3]Value
			vals[0], vals[1] = s0Const, startConst
			if hasLen {
				vals[2] = lenConst
			}
			v, nextBuf := evalSubstrValue(vals[:len(args)], s.dictData[:0])
			if v.IsNull() {
				return operand{dense: true, computed: true}, nil
			}
			if len(nextBuf) == 0 && len(v.Bytes) > 0 {
				nextBuf = append(nextBuf, v.Bytes...)
			} else if len(v.Bytes) > 0 && &v.Bytes[0] != &nextBuf[0] {
				nextBuf = append(nextBuf[:0], v.Bytes...)
			} else {
				nextBuf = nextBuf[:len(v.Bytes)]
			}
			s.dictData = nextBuf
			s.dictOffs = append(s.dictOffs[:0], 0, uint32(len(s.dictData)))
			s.dict = vec.Column{
				Kind:    vec.KindString,
				Layout:  vec.Const,
				Rows:    n,
				Offsets: s.dictOffs[:2],
				Data:    s.dictData,
			}
			o := operand{dense: true, computed: true}
			o.cols[vec.KindString] = &s.dict

			return o, nil
		}
	}

	only := args[0].onlyNonNull()
	src := args[0].cols[vec.KindString]
	if startOK && lenOK && src != nil && only == src {
		startVal, ok1 := scalarNumInt(startConst)
		if !ok1 {
			return operand{dense: true, computed: true}, nil
		}
		var lenVal int64
		lenIntOK := true
		if hasLen {
			lenVal, lenIntOK = scalarNumInt(lenConst)
		}
		if lenIntOK {
			canAliasSrc := e.args[0].op == OpColumn || !e.memoize
			if startVal == 0 || (hasLen && lenVal < 0) {
				return emitConstEmptyString(s, src, args[0].dense, canAliasSrc, n), nil
			}
			switch src.Layout {
			case vec.Const:
				if src.DictLen() == 0 {
					return operand{dense: true, computed: true}, nil
				}
				v0 := src.DictValue(0)
				ascii := vec.IsASCII(v0)
				var res []byte
				if ascii {
					lo, hi, ok := substrASCIIBounds(int64(len(v0)), startVal, hasLen, lenVal)
					if !ok {
						return operand{dense: true, computed: true}, nil
					}
					res = v0[lo:hi]
					s.dictData = append(s.dictData[:0], res...)
				} else {
					lo, hi, ok := substrASCIIBounds(countRunes(v0), startVal, hasLen, lenVal)
					if !ok {
						return operand{dense: true, computed: true}, nil
					}
					sub, nextBuf := sliceRunes(s.dictData[:0], v0, lo, hi)
					if len(nextBuf) == 0 && len(sub) > 0 {
						nextBuf = append(nextBuf, sub...)
					} else {
						nextBuf = nextBuf[:len(sub)]
					}
					s.dictData = nextBuf
				}
				s.dictOffs = append(s.dictOffs[:0], 0, uint32(len(s.dictData)))
				if src.Valid == nil {
					s.dict = vec.Column{
						Kind:    vec.KindString,
						Layout:  vec.Const,
						Rows:    n,
						Offsets: s.dictOffs[:2],
						Data:    s.dictData,
					}
					o := operand{dense: true, computed: true}
					o.cols[vec.KindString] = &s.dict

					return o, nil
				}
				outValid := src.Valid
				if !canAliasSrc {
					outValid = vec.Bitmap(sized(s.bools, len(src.Valid)))
					copy(outValid, src.Valid)
					s.bools = outValid
				}
				s.dict = vec.Column{
					Kind:    vec.KindString,
					Layout:  vec.Const,
					Rows:    src.Rows,
					Valid:   outValid,
					Offsets: s.dictOffs[:2],
					Data:    s.dictData,
				}
				o := operand{dense: args[0].dense, computed: true}
				o.cols[vec.KindString] = &s.dict

				return o, nil

			case vec.Dict:
				entries := src.DictLen()
				if entries == 0 {
					return operand{dense: true, computed: true}, nil
				}
				if entries < n {
					return w.evalSubstrDict(s, src, args[0].dense, startVal, hasLen, lenVal, n, idx)
				}

				return w.evalSubstrStringRows(s, src, args[0].dense, startVal, hasLen, lenVal, n, idx)

			default: // vec.Flat
				return w.evalSubstrStringRows(s, src, args[0].dense, startVal, hasLen, lenVal, n, idx)
			}
		}
	}

	return w.evalSubstrGeneral(s, args, n, idx)
}

func (w *worker) evalSubstrDict(
	s *scalarOut,
	src *vec.Column,
	srcDense bool,
	startVal int64,
	hasLen bool,
	lenVal int64,
	n int,
	idx []uint32,
) (operand, error) {
	entries := src.DictLen()
	entCol := &s.ent.cols[vec.KindString]
	entCol.Kind, entCol.Layout, entCol.Rows, entCol.Valid = vec.KindString, vec.Flat, entries, nil
	entOffs := sized(entCol.Offsets, entries+1)
	entData := entCol.Data[:0]

	offs, data := src.Offsets, src.Data
	allASCII := vec.IsASCII(data[offs[0]:offs[entries]])
	var entValid vec.Bitmap
	validCount := 0
	for code := 0; code < entries; code++ {
		if code&1023 == 0 {
			if err := w.x.check(); err != nil {
				return operand{}, err
			}
		}
		entOffs[code] = uint32(len(entData))
		v := data[offs[code]:offs[code+1]]
		if allASCII || vec.IsASCII(v) {
			lo, hi, ok := substrASCIIBounds(int64(len(v)), startVal, hasLen, lenVal)
			if !ok {
				if entValid == nil {
					entValid = entCol.UseValid(entries)
					for prev := 0; prev < code; prev++ {
						entValid.Set(prev)
					}
				}

				continue
			}
			validCount++
			if entValid != nil {
				entValid.Set(code)
			}
			entData = append(entData, v[lo:hi]...)
		} else {
			lo, hi, ok := substrASCIIBounds(countRunes(v), startVal, hasLen, lenVal)
			if !ok {
				if entValid == nil {
					entValid = entCol.UseValid(entries)
					for prev := 0; prev < code; prev++ {
						entValid.Set(prev)
					}
				}

				continue
			}
			validCount++
			if entValid != nil {
				entValid.Set(code)
			}
			before := len(entData)
			sub, nextData := sliceRunes(entData, v, lo, hi)
			if len(nextData) == before && len(sub) > 0 {
				entData = append(nextData, sub...)
			} else {
				entData = nextData
			}
		}
		if uint64(len(entData)) > math.MaxUint32 {
			entCol.Offsets, entCol.Data = entOffs, entData

			return operand{}, errComputedStrings
		}
	}
	entOffs[entries] = uint32(len(entData))
	entCol.Offsets, entCol.Data = entOffs, entData
	if validCount == 0 {
		return operand{dense: true, computed: true}, nil
	}
	if validCount < entries {
		entCol.Valid = entValid
	}

	return w.compactStringDict(s, src, srcDense, entCol, false, nil, n, idx)
}

func (w *worker) evalSubstrStringRows(
	s *scalarOut,
	src *vec.Column,
	srcDense bool,
	startVal int64,
	hasLen bool,
	lenVal int64,
	n int,
	idx []uint32,
) (operand, error) {
	flat := src.Layout == vec.Flat
	gather := idx != nil && !srcDense
	offs, data := src.Offsets, src.Data

	// Check whether constant positive bounds are overflow-free.
	posConst := startVal > 0 && (!hasLen || (startVal-1+lenVal >= startVal-1))
	fromConst := uint64(0)
	endConst := uint64(0)
	if posConst {
		fromConst = uint64(startVal - 1)
		if hasLen {
			endConst = fromConst + uint64(lenVal)
		}
	}

	// Fast path: contiguous dense flat ASCII strings with overflow-free bounds.
	if flat && !gather && src.Valid == nil && posConst && vec.IsASCII(data[offs[0]:offs[n]]) {
		var fb flatStrOut
		fb.begin(s, n, true, false)
		_ = offs[n]
		j := 0
		if hasLen {
			for ; j < n && fb.dictMode; j++ {
				if j&1023 == 0 {
					if err := w.x.check(); err != nil {
						return operand{}, err
					}
				}
				lo, hi := offs[j], offs[j+1]
				ln := uint64(hi - lo)
				if fromConst >= ln {
					fb.put(j, nil)

					continue
				}
				end := min(endConst, ln)
				fb.put(j, data[lo+uint32(fromConst):lo+uint32(end)])
			}
			if j < n && !fb.long {
				c := fb.flatCol
				outOffs := c.Offsets
				_ = outOffs[n]
				// Bound remaining bytes to size outData once without per-row append checks.
				remMax := uint64(offs[n] - offs[j])
				if capBound := uint64(n-j) * uint64(lenVal); capBound < remMax {
					remMax = capBound
				}
				pos := len(c.Data)
				outBuf := slices.Grow(c.Data, int(min(remMax, uint64(math.MaxInt32))))
				outBuf = outBuf[:pos+int(min(remMax, uint64(math.MaxInt32)))]
				from32 := uint32(fromConst)
				lo := offs[j]
				for j < n {
					if err := w.x.check(); err != nil {
						return operand{}, err
					}
					limit := min(j+4096, n)
					for ; j < limit; j++ {
						outOffs[j] = uint32(pos)
						hi := offs[j+1]
						ln := uint64(hi - lo)
						if fromConst < ln {
							end := min(endConst, ln)
							chunk := uint32(end - fromConst)
							srcOff := lo + from32
							switch chunk {
							case 8:
								binary.LittleEndian.PutUint64(outBuf[pos:], binary.LittleEndian.Uint64(data[srcOff:]))
								pos += 8
							case 4:
								binary.LittleEndian.PutUint32(outBuf[pos:], binary.LittleEndian.Uint32(data[srcOff:]))
								pos += 4
							default:
								pos += copy(outBuf[pos:], data[srcOff:srcOff+chunk])
							}
						}
						lo = hi
					}
				}
				c.Data = outBuf[:pos]
				fb.filled = n
				fb.validCount = n
			}
		} else {
			for ; j < n && fb.dictMode; j++ {
				if j&1023 == 0 {
					if err := w.x.check(); err != nil {
						return operand{}, err
					}
				}
				lo, hi := offs[j], offs[j+1]
				ln := uint64(hi - lo)
				if fromConst >= ln {
					fb.put(j, nil)

					continue
				}
				fb.put(j, data[lo+uint32(fromConst):hi])
			}
			if j < n && !fb.long {
				c := fb.flatCol
				outOffs := c.Offsets
				_ = outOffs[n]
				outData := slices.Grow(c.Data, int(offs[n]-offs[j]))
				for ; j < n; j++ {
					if j&1023 == 0 {
						if err := w.x.check(); err != nil {
							return operand{}, err
						}
					}
					outOffs[j] = uint32(len(outData))
					lo, hi := offs[j], offs[j+1]
					ln := uint64(hi - lo)
					if fromConst < ln {
						outData = append(outData, data[lo+uint32(fromConst):hi]...)
					}
				}
				c.Data = outData
				fb.filled = n
				fb.validCount = n
			}
		}

		return fb.finish()
	}

	allASCII := flat && !gather && vec.IsASCII(data[offs[0]:offs[n]])
	var fb flatStrOut
	fb.begin(s, n, true, true)
	tmpBuf := s.buf
	for j := 0; j < n; j++ {
		if j&1023 == 0 {
			if err := w.x.check(); err != nil {
				return operand{}, err
			}
		}
		r := j
		if gather {
			r = int(idx[j])
		}
		if src.Valid != nil && !src.Valid.Get(r) {
			continue
		}
		var v []byte
		if flat {
			v = data[offs[r]:offs[r+1]]
		} else {
			v = src.Bytes(r)
		}
		if allASCII || vec.IsASCII(v) {
			lo, hi, ok := substrASCIIBounds(int64(len(v)), startVal, hasLen, lenVal)
			if !ok {
				continue
			}
			fb.put(j, v[lo:hi])
		} else {
			lo, hi, ok := substrASCIIBounds(countRunes(v), startVal, hasLen, lenVal)
			if !ok {
				continue
			}
			sub, nextBuf := sliceRunes(tmpBuf[:0], v, lo, hi)
			tmpBuf = nextBuf
			fb.put(j, sub)
		}
	}
	s.buf = tmpBuf

	return fb.finish()
}

func (w *worker) evalSubstrGeneral(s *scalarOut, args []operand, n int, idx []uint32) (operand, error) {
	var fb flatStrOut
	fb.begin(s, n, true, true)
	buf := s.buf
	var vals [3]Value
	k := len(args)
	for j := 0; j < n; j++ {
		if j&1023 == 0 {
			if err := w.x.check(); err != nil {
				return operand{}, err
			}
		}
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		nullArg := false
		for i := 0; i < k; i++ {
			if args[i].dense {
				vals[i] = args[i].at(j)
			} else {
				vals[i] = args[i].at(r)
			}
			if isStrictNull(vals[i]) {
				nullArg = true

				break
			}
		}
		if nullArg {
			continue
		}
		v, nextBuf := evalSubstrValue(vals[:k], buf[:0])
		buf = nextBuf
		if v.IsNull() {
			continue
		}
		fb.put(j, v.Bytes)
	}
	s.buf = buf

	return fb.finish()
}

type concatArgKind uint8

const (
	concatConst concatArgKind = iota
	concatDict
	concatFlat
	concatGeneral
)

type concatArg struct {
	kind       concatArgKind
	col        *vec.Column
	dense      bool
	constStart int
	constEnd   int
}

// evalConcat evaluates OpConcat natively across all-Const, single-Dict,
// dual/triple-Codes8-Dict (with SIMD CombineCodes8), and zero-boxing Flat.
func (w *worker) evalConcat(e *sexpr, n int, idx []uint32) (operand, error) {
	if n == 0 {
		return operand{dense: true, computed: true}, nil
	}
	base := len(w.opers)
	defer func() { w.opers = w.opers[:base] }()
	for _, a := range e.args {
		o, err := w.operand(a, n, idx)
		if err != nil {
			return operand{}, err
		}
		if o.emptyNonNull() {
			return operand{dense: true, computed: true}, nil
		}
		w.opers = append(w.opers, o)
	}
	args := w.opers[base:]
	k := len(args)
	s := &w.outs[e.slot]

	var stackSpecs [16]concatArg
	specs := stackSpecs[:0]
	if k > len(stackSpecs) {
		specs = make([]concatArg, 0, k)
	}

	constBuf := s.buf[:0]
	allStrOrConst := true
	hasNullableConst := false
	numNonConst := 0
	var dictPos [4]int
	numDicts := 0
	allDictsCodes8 := true
	dictProd := 1

	for i := 0; i < k; i++ {
		if e.args[i].op == OpLiteral {
			v := e.args[i].lit
			start := len(constBuf)
			before := start
			text, nextBuf, ok := appendCanonicalText(v, constBuf, true)
			if !ok {
				s.buf = nextBuf[:0]

				return operand{dense: true, computed: true}, nil
			}
			if len(nextBuf) == before && len(text) > 0 {
				constBuf = append(nextBuf, text...)
			} else {
				constBuf = nextBuf
			}
			specs = append(specs, concatArg{kind: concatConst, dense: true, constStart: start, constEnd: len(constBuf)})

			continue
		}
		only := args[i].onlyNonNull()
		if only != nil && (only.Layout == vec.Const || (only.Kind == vec.KindString && only.Layout == vec.Dict && only.DictLen() == 1)) {
			if only.Kind == vec.KindString && only.DictLen() == 0 {
				s.buf = constBuf[:0]

				return operand{dense: true, computed: true}, nil
			}
			var v Value
			switch only.Kind {
			case vec.KindBool:
				v = Value{Kind: vec.KindBool, Bool: only.Bool(0)}
			case vec.KindInt:
				v = Value{Kind: vec.KindInt, Int: only.Int(0)}
			case vec.KindFloat:
				v = Value{Kind: vec.KindFloat, Float: only.Float(0)}
			case vec.KindString, vec.KindVariant:
				v = Value{Kind: only.Kind, Bytes: only.DictValue(0)}
			}
			start := len(constBuf)
			before := start
			text, nextBuf, ok := appendCanonicalText(v, constBuf, true)
			if !ok {
				s.buf = nextBuf[:0]

				return operand{dense: true, computed: true}, nil
			}
			if len(nextBuf) == before && len(text) > 0 {
				constBuf = append(nextBuf, text...)
			} else {
				constBuf = nextBuf
			}
			if only.Valid != nil {
				hasNullableConst = true
			}
			specs = append(specs, concatArg{kind: concatConst, col: only, dense: args[i].dense, constStart: start, constEnd: len(constBuf)})

			continue
		}
		numNonConst++
		if only != nil && only.Kind == vec.KindString {
			switch only.Layout {
			case vec.Dict:
				if only.DictLen() == 0 {
					s.buf = constBuf[:0]

					return operand{dense: true, computed: true}, nil
				}
				if numDicts < len(dictPos) {
					dictPos[numDicts] = i
				}
				numDicts++
				if len(only.Codes8) == 0 {
					allDictsCodes8 = false
				} else if dictProd <= maxMergedDictEntries {
					dictProd *= only.DictLen()
				}
				specs = append(specs, concatArg{kind: concatDict, col: only, dense: args[i].dense})
			default: // vec.Flat
				specs = append(specs, concatArg{kind: concatFlat, col: only, dense: args[i].dense})
			}

			continue
		}
		allStrOrConst = false
		specs = append(specs, concatArg{kind: concatGeneral, dense: args[i].dense})
	}
	s.buf = constBuf

	// Case 0: All arguments are constants (O(1) single evaluation per block).
	if numNonConst == 0 {
		return w.evalConcatAllConst(s, specs, constBuf, hasNullableConst, n, idx)
	}

	// Case 1: Single Dict + Constants with DictLen < n.
	if allStrOrConst && numNonConst == 1 && numDicts == 1 {
		dk := dictPos[0]
		if specs[dk].col.DictLen() < n {
			return w.evalConcatSingleDict(s, specs, constBuf, dk, hasNullableConst, n, idx)
		}
	}

	// Case 2: Dual Codes8 Dicts + Constants with D0*D1 <= 256 && < n.
	if allStrOrConst && numNonConst == 2 && numDicts == 2 && allDictsCodes8 && dictProd <= maxMergedDictEntries && dictProd < n {
		return w.evalConcatDualDict(s, specs, constBuf, dictPos[0], dictPos[1], hasNullableConst, n, idx)
	}

	// Case 2b: Triple Codes8 Dicts + Constants with D0*D1*D2 <= 256 && < n.
	if allStrOrConst && numNonConst == 3 && numDicts == 3 && allDictsCodes8 && dictProd <= maxMergedDictEntries && dictProd < n && !hasNullableConst {
		if o, ok, err := w.evalConcatTripleDict(s, specs, constBuf, dictPos[0], dictPos[1], dictPos[2], n, idx); err != nil || ok {
			return o, err
		}
	}

	// Case 3: Zero-boxing Flat string kernel (all args are Const/Dict/Flat strings).
	if allStrOrConst {
		return w.evalConcatFlat(s, specs, constBuf, n, idx)
	}

	// Case 4: General fallback (non-string or mixed-kind columns).
	return w.evalConcatGeneral(s, args, n, idx)
}

func (w *worker) evalConcatAllConst(
	s *scalarOut,
	specs []concatArg,
	constBuf []byte,
	hasNullableConst bool,
	n int,
	idx []uint32,
) (operand, error) {
	var total uint64
	for i := range specs {
		total += uint64(specs[i].constEnd - specs[i].constStart)
	}
	if total > math.MaxUint32 {
		return operand{}, errComputedStrings
	}
	var outValid vec.Bitmap
	if hasNullableConst {
		var bmStack [16]vec.Bitmap
		var dnStack [16]bool
		bms := bmStack[:0]
		dns := dnStack[:0]
		for i := range specs {
			if specs[i].col != nil && specs[i].col.Valid != nil {
				bms = append(bms, specs[i].col.Valid)
				dns = append(dns, specs[i].dense)
			}
		}
		var validCount int
		s.bools, validCount = intersectBitmaps(s.bools, n, idx, bms, dns)
		if validCount == 0 {
			return operand{dense: true, computed: true}, nil
		}
		if validCount < n {
			outValid = s.bools
		}
	}
	outData := sized(s.dictData, int(total))
	pos := 0
	for i := range specs {
		pos += copy(outData[pos:], constBuf[specs[i].constStart:specs[i].constEnd])
	}
	s.dictData = outData
	s.dictOffs = append(s.dictOffs[:0], 0, uint32(len(outData)))
	s.dict = vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Const,
		Rows:    n,
		Valid:   outValid,
		Offsets: s.dictOffs[:2],
		Data:    s.dictData,
	}
	o := operand{dense: true, computed: true}
	o.cols[vec.KindString] = &s.dict

	return o, nil
}

func concatConstSpan(dst, constBuf []byte, specs []concatArg) []byte {
	for i := range specs {
		dst = append(dst, constBuf[specs[i].constStart:specs[i].constEnd]...)
	}

	return dst
}

func (w *worker) evalConcatSingleDict(
	s *scalarOut,
	specs []concatArg,
	constBuf []byte,
	dk int,
	hasNullableConst bool,
	n int,
	idx []uint32,
) (operand, error) {
	src := specs[dk].col
	srcDense := specs[dk].dense
	entries := src.DictLen()

	var preLen, sufLen uint64
	for i := 0; i < dk; i++ {
		preLen += uint64(specs[i].constEnd - specs[i].constStart)
	}
	for i := dk + 1; i < len(specs); i++ {
		sufLen += uint64(specs[i].constEnd - specs[i].constStart)
	}

	offs, data := src.Offsets, src.Data
	rawLen := uint64(offs[entries] - offs[0])
	totalBytes := rawLen + uint64(entries)*(preLen+sufLen)
	if totalBytes > math.MaxUint32 {
		return operand{}, errComputedStrings
	}

	var preStack, sufStack [64]byte
	pre := concatConstSpan(preStack[:0], constBuf, specs[:dk])
	suf := concatConstSpan(sufStack[:0], constBuf, specs[dk+1:])

	outOffs := sized(s.dictOffs, entries+1)
	outData := sized(s.dictData, int(totalBytes))
	pos := 0
	for code := 0; code < entries; code++ {
		outOffs[code] = uint32(pos)
		pos += copy(outData[pos:], pre)
		pos += copy(outData[pos:], data[offs[code]:offs[code+1]])
		pos += copy(outData[pos:], suf)
	}
	outOffs[entries] = uint32(pos)
	s.dictOffs, s.dictData = outOffs, outData

	if !hasNullableConst && ((idx != nil && !srcDense) || n == src.Rows) {
		// Prepending/appending fixed strings is injective, so code mapping and
		// validity are preserved directly without scanning rows.
		s.dict = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Dict,
			Rows:    src.Rows,
			Valid:   src.Valid,
			Offsets: outOffs,
			Data:    outData,
			Codes8:  src.Codes8,
			Codes16: src.Codes16,
		}
		o := operand{dense: srcDense, computed: true}
		o.cols[vec.KindString] = &s.dict

		return o, nil
	}

	// Nullable constant argument: intersect validity bitmaps and zero invalid codes.
	var bmStack [16]vec.Bitmap
	var dnStack [16]bool
	bms := bmStack[:0]
	dns := dnStack[:0]
	for i := range specs {
		if specs[i].col != nil && specs[i].col.Valid != nil {
			bms = append(bms, specs[i].col.Valid)
			dns = append(dns, specs[i].dense)
		}
	}
	var validCount int
	s.bools, validCount = intersectBitmaps(s.bools, n, idx, bms, dns)
	if validCount == 0 {
		return operand{dense: true, computed: true}, nil
	}
	var outValid vec.Bitmap
	if validCount < n {
		outValid = s.bools
	}
	gather := idx != nil && !srcDense
	if len(src.Codes8) != 0 {
		dstCodes := sized(s.codes, n)
		s.codes = dstCodes
		if !gather {
			copy(dstCodes, src.Codes8[:n])
		} else {
			for j, r := range idx[:n] {
				dstCodes[j] = src.Codes8[r]
			}
		}
		if outValid != nil {
			s.valid[2] = zeroInvalidCodes8(dstCodes, outValid, n, validCount, s.valid[2])
		}
		s.dict = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Dict,
			Rows:    n,
			Valid:   outValid,
			Offsets: outOffs,
			Data:    outData,
			Codes8:  dstCodes,
		}
	} else {
		dstCodes := sized(s.codes16, n)
		s.codes16 = dstCodes
		for j := 0; j < n; j++ {
			if outValid != nil && !outValid.Get(j) {
				dstCodes[j] = 0

				continue
			}
			r := j
			if gather {
				r = int(idx[j])
			}
			dstCodes[j] = src.Codes16[r]
		}
		s.dict = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Dict,
			Rows:    n,
			Valid:   outValid,
			Offsets: outOffs,
			Data:    outData,
			Codes16: dstCodes,
		}
	}
	o := operand{dense: true, computed: true}
	o.cols[vec.KindString] = &s.dict

	return o, nil
}

func (w *worker) evalConcatDualDict(
	s *scalarOut,
	specs []concatArg,
	constBuf []byte,
	k0, k1 int,
	hasNullableConst bool,
	n int,
	idx []uint32,
) (operand, error) {
	d0, d1 := specs[k0].col, specs[k1].col
	dense0, dense1 := specs[k0].dense, specs[k1].dense
	D0, D1 := d0.DictLen(), d1.DictLen()
	prod := D0 * D1

	var preStack, midStack, sufStack [64]byte
	pre := concatConstSpan(preStack[:0], constBuf, specs[:k0])
	mid := concatConstSpan(midStack[:0], constBuf, specs[k0+1:k1])
	suf := concatConstSpan(sufStack[:0], constBuf, specs[k1+1:])
	constLen := uint64(len(pre) + len(mid) + len(suf))

	offs0, data0 := d0.Offsets, d0.Data
	offs1, data1 := d1.Offsets, d1.Data
	raw0 := uint64(offs0[D0] - offs0[0])
	raw1 := uint64(offs1[D1] - offs1[0])
	cartBytes := uint64(D1)*raw0 + uint64(D0)*raw1 + uint64(prod)*constLen

	gather0 := idx != nil && !dense0
	gather1 := idx != nil && !dense1

	// Fast path: direct Cartesian dictionary + SIMD CombineCodes8 (no hash table,
	// no per-row pair discovery).
	if !gather0 && !gather1 && !hasNullableConst && cartBytes <= maxCartesianConcatBytes {
		var outValid vec.Bitmap
		validCount := n
		if d0.Valid != nil || d1.Valid != nil {
			bms := [2]vec.Bitmap{d0.Valid, d1.Valid}
			dns := [2]bool{true, true}
			s.bools, validCount = intersectBitmaps(s.bools, n, nil, bms[:], dns[:])
			if validCount == 0 {
				return operand{dense: true, computed: true}, nil
			}
			if validCount < n {
				outValid = s.bools
			}
		}

		outOffs := sized(s.dictOffs, prod+1)
		outData := sized(s.dictData, int(cartBytes))
		pos := 0
		entry := 0
		for c0 := 0; c0 < D0; c0++ {
			s0 := data0[offs0[c0]:offs0[c0+1]]
			for c1 := 0; c1 < D1; c1++ {
				outOffs[entry] = uint32(pos)
				pos += copy(outData[pos:], pre)
				pos += copy(outData[pos:], s0)
				pos += copy(outData[pos:], mid)
				pos += copy(outData[pos:], data1[offs1[c1]:offs1[c1+1]])
				pos += copy(outData[pos:], suf)
				entry++
			}
		}
		outOffs[prod] = uint32(pos)
		s.dictOffs, s.dictData = outOffs, outData

		outCodes := sized(s.codes, n)
		s.codes = outCodes
		vec.CombineCodes8(outCodes, d0.Codes8[:n], d1.Codes8[:n], uint8(D1))
		if outValid != nil {
			s.valid[2] = zeroInvalidCodes8(outCodes, outValid, n, validCount, s.valid[2])
		}
		s.dict = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Dict,
			Rows:    n,
			Valid:   outValid,
			Offsets: outOffs,
			Data:    outData,
			Codes8:  outCodes,
		}
		o := operand{dense: true, computed: true}
		o.cols[vec.KindString] = &s.dict

		return o, nil
	}

	// Compact occurring-pairs path (when gathering, nullable consts, or large strings).
	outCodes := sized(s.codes, n)
	s.codes = outCodes
	codes0, codes1 := d0.Codes8, d1.Codes8

	var seen [maxMergedDictEntries]uint16
	var pair0, pair1 [maxMergedDictEntries]uint8
	numPairs := 0
	var outValid vec.Bitmap

	hasValid := d0.Valid != nil || d1.Valid != nil || hasNullableConst
	if !hasValid {
		for j := 0; j < n; j++ {
			if j&1023 == 0 {
				if err := w.x.check(); err != nil {
					return operand{}, err
				}
			}
			r0, r1 := j, j
			if gather0 {
				r0 = int(idx[j])
			}
			if gather1 {
				r1 = int(idx[j])
			}
			c0, c1 := codes0[r0], codes1[r1]
			key := int(c0)*D1 + int(c1)
			slot := seen[key]
			if slot == 0 {
				pair0[numPairs] = c0
				pair1[numPairs] = c1
				numPairs++
				slot = uint16(numPairs)
				seen[key] = slot
			}
			outCodes[j] = uint8(slot - 1)
		}
	} else {
		var bmStack [16]vec.Bitmap
		var dnStack [16]bool
		bms := bmStack[:0]
		dns := dnStack[:0]
		for i := range specs {
			if specs[i].col != nil && specs[i].col.Valid != nil {
				bms = append(bms, specs[i].col.Valid)
				dns = append(dns, specs[i].dense)
			}
		}
		var validCount int
		s.bools, validCount = intersectBitmaps(s.bools, n, idx, bms, dns)
		if validCount == 0 {
			return operand{dense: true, computed: true}, nil
		}
		vld := s.bools
		for j := 0; j < n; j++ {
			if j&1023 == 0 {
				if err := w.x.check(); err != nil {
					return operand{}, err
				}
			}
			if !vld.Get(j) {
				outCodes[j] = 0

				continue
			}
			r0, r1 := j, j
			if gather0 {
				r0 = int(idx[j])
			}
			if gather1 {
				r1 = int(idx[j])
			}
			c0, c1 := codes0[r0], codes1[r1]
			key := int(c0)*D1 + int(c1)
			slot := seen[key]
			if slot == 0 {
				pair0[numPairs] = c0
				pair1[numPairs] = c1
				numPairs++
				slot = uint16(numPairs)
				seen[key] = slot
			}
			outCodes[j] = uint8(slot - 1)
		}
		if validCount < n {
			outValid = vld
		}
	}
	if numPairs == 0 {
		return operand{dense: true, computed: true}, nil
	}

	var totalBytes uint64
	for p := 0; p < numPairs; p++ {
		c0, c1 := pair0[p], pair1[p]
		totalBytes += constLen + uint64(offs0[c0+1]-offs0[c0]) + uint64(offs1[c1+1]-offs1[c1])
	}
	if totalBytes > math.MaxUint32 {
		return operand{}, errComputedStrings
	}
	outOffs := sized(s.dictOffs, numPairs+1)
	outData := sized(s.dictData, int(totalBytes))
	pos := 0
	for p := 0; p < numPairs; p++ {
		c0, c1 := pair0[p], pair1[p]
		outOffs[p] = uint32(pos)
		pos += copy(outData[pos:], pre)
		pos += copy(outData[pos:], data0[offs0[c0]:offs0[c0+1]])
		pos += copy(outData[pos:], mid)
		pos += copy(outData[pos:], data1[offs1[c1]:offs1[c1+1]])
		pos += copy(outData[pos:], suf)
	}
	outOffs[numPairs] = uint32(pos)
	s.dictOffs, s.dictData = outOffs, outData

	if numPairs == 1 {
		s.dict = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Const,
			Rows:    n,
			Valid:   outValid,
			Offsets: outOffs[:2],
			Data:    outData,
		}
	} else {
		s.dict = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Dict,
			Rows:    n,
			Valid:   outValid,
			Offsets: outOffs,
			Data:    outData,
			Codes8:  outCodes,
		}
	}
	o := operand{dense: true, computed: true}
	o.cols[vec.KindString] = &s.dict

	return o, nil
}

func (w *worker) evalConcatTripleDict(
	s *scalarOut,
	specs []concatArg,
	constBuf []byte,
	k0, k1, k2 int,
	n int,
	idx []uint32,
) (operand, bool, error) {
	if idx != nil && (!specs[k0].dense || !specs[k1].dense || !specs[k2].dense) {
		return operand{}, false, nil
	}
	d0, d1, d2 := specs[k0].col, specs[k1].col, specs[k2].col
	D0, D1, D2 := d0.DictLen(), d1.DictLen(), d2.DictLen()
	prod := D0 * D1 * D2

	var sPre, sM1, sM2, sSuf [64]byte
	pre := concatConstSpan(sPre[:0], constBuf, specs[:k0])
	m1 := concatConstSpan(sM1[:0], constBuf, specs[k0+1:k1])
	m2 := concatConstSpan(sM2[:0], constBuf, specs[k1+1:k2])
	suf := concatConstSpan(sSuf[:0], constBuf, specs[k2+1:])
	constLen := uint64(len(pre) + len(m1) + len(m2) + len(suf))

	offs0, data0 := d0.Offsets, d0.Data
	offs1, data1 := d1.Offsets, d1.Data
	offs2, data2 := d2.Offsets, d2.Data
	raw0 := uint64(offs0[D0] - offs0[0])
	raw1 := uint64(offs1[D1] - offs1[0])
	raw2 := uint64(offs2[D2] - offs2[0])
	cartBytes := uint64(D1*D2)*raw0 + uint64(D0*D2)*raw1 + uint64(D0*D1)*raw2 + uint64(prod)*constLen
	if cartBytes > maxCartesianConcatBytes {
		return operand{}, false, nil
	}

	var outValid vec.Bitmap
	validCount := n
	if d0.Valid != nil || d1.Valid != nil || d2.Valid != nil {
		bms := [3]vec.Bitmap{d0.Valid, d1.Valid, d2.Valid}
		dns := [3]bool{true, true, true}
		s.bools, validCount = intersectBitmaps(s.bools, n, nil, bms[:], dns[:])
		if validCount == 0 {
			return operand{dense: true, computed: true}, true, nil
		}
		if validCount < n {
			outValid = s.bools
		}
	}

	outOffs := sized(s.dictOffs, prod+1)
	outData := sized(s.dictData, int(cartBytes))
	pos := 0
	entry := 0
	for c0 := 0; c0 < D0; c0++ {
		v0 := data0[offs0[c0]:offs0[c0+1]]
		for c1 := 0; c1 < D1; c1++ {
			v1 := data1[offs1[c1]:offs1[c1+1]]
			for c2 := 0; c2 < D2; c2++ {
				outOffs[entry] = uint32(pos)
				pos += copy(outData[pos:], pre)
				pos += copy(outData[pos:], v0)
				pos += copy(outData[pos:], m1)
				pos += copy(outData[pos:], v1)
				pos += copy(outData[pos:], m2)
				pos += copy(outData[pos:], data2[offs2[c2]:offs2[c2+1]])
				pos += copy(outData[pos:], suf)
				entry++
			}
		}
	}
	outOffs[prod] = uint32(pos)
	s.dictOffs, s.dictData = outOffs, outData

	outCodes := sized(s.codes, n)
	s.codes = outCodes
	vec.CombineCodes8(outCodes, d0.Codes8[:n], d1.Codes8[:n], uint8(D1))
	vec.CombineCodes8(outCodes, outCodes, d2.Codes8[:n], uint8(D2))
	if outValid != nil {
		s.valid[2] = zeroInvalidCodes8(outCodes, outValid, n, validCount, s.valid[2])
	}
	s.dict = vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Dict,
		Rows:    n,
		Valid:   outValid,
		Offsets: outOffs,
		Data:    outData,
		Codes8:  outCodes,
	}
	o := operand{dense: true, computed: true}
	o.cols[vec.KindString] = &s.dict

	return o, true, nil
}

func (w *worker) evalConcatFlat(
	s *scalarOut,
	specs []concatArg,
	constBuf []byte,
	n int,
	idx []uint32,
) (operand, error) {
	hasValid := false
	for i := range specs {
		if specs[i].col != nil && specs[i].col.Valid != nil {
			hasValid = true

			break
		}
	}
	var outValid vec.Bitmap
	validCount := n
	if hasValid {
		var bmStack [16]vec.Bitmap
		var dnStack [16]bool
		bms := bmStack[:0]
		dns := dnStack[:0]
		for i := range specs {
			if specs[i].col != nil && specs[i].col.Valid != nil {
				bms = append(bms, specs[i].col.Valid)
				dns = append(dns, specs[i].dense)
			}
		}
		s.bools, validCount = intersectBitmaps(s.bools, n, idx, bms, dns)
		if validCount == 0 {
			return operand{dense: true, computed: true}, nil
		}
		if validCount < n {
			outValid = s.bools
		}
	}

	// Pass 1: exact total output bytes so outData is sized once with 0 reallocs.
	var totalBytes uint64
	for i := range specs {
		sp := &specs[i]
		switch sp.kind {
		case concatConst:
			totalBytes += uint64(validCount) * uint64(sp.constEnd-sp.constStart)
		case concatFlat:
			offs := sp.col.Offsets
			gather := idx != nil && !sp.dense
			switch {
			case outValid == nil && !gather:
				totalBytes += uint64(offs[n] - offs[0])
			case outValid == nil:
				for _, r := range idx[:n] {
					totalBytes += uint64(offs[r+1] - offs[r])
				}
			case !gather:
				words := vec.BitmapWords(n)
				for wi := 0; wi < words; wi++ {
					word := outValid[wi]
					base := wi << 6
					for ; word != 0; word &= word - 1 {
						j := base + bits.TrailingZeros64(word)
						totalBytes += uint64(offs[j+1] - offs[j])
					}
				}
			default:
				words := vec.BitmapWords(n)
				for wi := 0; wi < words; wi++ {
					word := outValid[wi]
					base := wi << 6
					for ; word != 0; word &= word - 1 {
						r := idx[base+bits.TrailingZeros64(word)]
						totalBytes += uint64(offs[r+1] - offs[r])
					}
				}
			}
		case concatDict:
			c := sp.col
			offs := c.Offsets
			gather := idx != nil && !sp.dense
			if outValid == nil {
				if !gather {
					if len(c.Codes8) != 0 {
						for _, code := range c.Codes8[:n] {
							totalBytes += uint64(offs[uint32(code)+1] - offs[code])
						}
					} else {
						for _, code := range c.Codes16[:n] {
							totalBytes += uint64(offs[uint32(code)+1] - offs[code])
						}
					}
				} else {
					if len(c.Codes8) != 0 {
						codes := c.Codes8
						for _, r := range idx[:n] {
							code := codes[r]
							totalBytes += uint64(offs[uint32(code)+1] - offs[code])
						}
					} else {
						codes := c.Codes16
						for _, r := range idx[:n] {
							code := codes[r]
							totalBytes += uint64(offs[uint32(code)+1] - offs[code])
						}
					}
				}
			} else {
				words := vec.BitmapWords(n)
				for wi := 0; wi < words; wi++ {
					word := outValid[wi]
					base := wi << 6
					for ; word != 0; word &= word - 1 {
						j := base + bits.TrailingZeros64(word)
						r := j
						if gather {
							r = int(idx[j])
						}
						code := c.Code(r)
						totalBytes += uint64(offs[code+1] - offs[code])
					}
				}
			}
		}
	}
	if totalBytes > math.MaxUint32 {
		return operand{}, errComputedStrings
	}

	c := &s.row.cols[vec.KindString]
	outOffs := sized(c.Offsets, n+1)
	outData := sized(c.Data, int(totalBytes))
	c.Offsets, c.Data = outOffs, outData
	pos := 0

	// Pass 2: direct zero-boxing copy into pre-sized outData.
	if outValid == nil {
		// Specialize common 3-arg dense non-null concat(flat/dict, const, flat/dict)
		// and 2-arg dense non-null concat(flat/dict, const) to eliminate per-row arg dispatch.
		if idx == nil && len(specs) == 3 && specs[1].kind == concatConst &&
			specs[0].kind == concatFlat && specs[2].kind == concatFlat {
			mid := constBuf[specs[1].constStart:specs[1].constEnd]
			o0, d0 := specs[0].col.Offsets, specs[0].col.Data
			o2, d2 := specs[2].col.Offsets, specs[2].col.Data
			_ = outOffs[n]
			_ = o0[n]
			_ = o2[n]
			p0, p2 := o0[0], o2[0]
			if len(mid) == 1 {
				sep := mid[0]
				for j := 0; j < n; j++ {
					outOffs[j] = uint32(pos)
					n0, n2 := o0[j+1], o2[j+1]
					pos += copy(outData[pos:], d0[p0:n0])
					outData[pos] = sep
					pos++
					pos += copy(outData[pos:], d2[p2:n2])
					p0, p2 = n0, n2
				}
			} else {
				for j := 0; j < n; j++ {
					outOffs[j] = uint32(pos)
					n0, n2 := o0[j+1], o2[j+1]
					pos += copy(outData[pos:], d0[p0:n0])
					pos += copy(outData[pos:], mid)
					pos += copy(outData[pos:], d2[p2:n2])
					p0, p2 = n0, n2
				}
			}
			outOffs[n] = uint32(pos)
			s.dict = vec.Column{
				Kind:    vec.KindString,
				Layout:  vec.Flat,
				Rows:    n,
				Offsets: outOffs,
				Data:    outData,
			}
			o := operand{dense: true, computed: true}
			o.cols[vec.KindString] = &s.dict

			return o, nil
		}

		for j := 0; j < n; j++ {
			if j&1023 == 0 {
				if err := w.x.check(); err != nil {
					return operand{}, err
				}
			}
			outOffs[j] = uint32(pos)
			for i := range specs {
				sp := &specs[i]
				switch sp.kind {
				case concatConst:
					pos += copy(outData[pos:], constBuf[sp.constStart:sp.constEnd])
				case concatFlat:
					r := j
					if idx != nil && !sp.dense {
						r = int(idx[j])
					}
					offs := sp.col.Offsets
					pos += copy(outData[pos:], sp.col.Data[offs[r]:offs[r+1]])
				case concatDict:
					r := j
					if idx != nil && !sp.dense {
						r = int(idx[j])
					}
					code := sp.col.Code(r)
					offs := sp.col.Offsets
					pos += copy(outData[pos:], sp.col.Data[offs[code]:offs[code+1]])
				}
			}
		}
		outOffs[n] = uint32(pos)
	} else {
		filled := 0
		words := vec.BitmapWords(n)
		for wi := 0; wi < words; wi++ {
			if wi&15 == 0 {
				if err := w.x.check(); err != nil {
					return operand{}, err
				}
			}
			word := outValid[wi]
			if word == 0 {
				continue
			}
			base := wi << 6
			for ; word != 0; word &= word - 1 {
				j := base + bits.TrailingZeros64(word)
				end := uint32(pos)
				for r := filled; r <= j; r++ {
					outOffs[r] = end
				}
				filled = j + 1
				for i := range specs {
					sp := &specs[i]
					switch sp.kind {
					case concatConst:
						pos += copy(outData[pos:], constBuf[sp.constStart:sp.constEnd])
					case concatFlat:
						r := j
						if idx != nil && !sp.dense {
							r = int(idx[j])
						}
						offs := sp.col.Offsets
						pos += copy(outData[pos:], sp.col.Data[offs[r]:offs[r+1]])
					case concatDict:
						r := j
						if idx != nil && !sp.dense {
							r = int(idx[j])
						}
						code := sp.col.Code(r)
						offs := sp.col.Offsets
						pos += copy(outData[pos:], sp.col.Data[offs[code]:offs[code+1]])
					}
				}
			}
		}
		end := uint32(pos)
		for r := filled; r <= n; r++ {
			outOffs[r] = end
		}
	}

	s.dict = vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Flat,
		Rows:    n,
		Valid:   outValid,
		Offsets: outOffs,
		Data:    outData,
	}
	o := operand{dense: true, computed: true}
	o.cols[vec.KindString] = &s.dict

	return o, nil
}

func (w *worker) evalConcatGeneral(s *scalarOut, args []operand, n int, idx []uint32) (operand, error) {
	var fb flatStrOut
	fb.begin(s, n, true, true)
	buf := s.buf
	base := len(w.vals)
	vals := w.values(len(args))
	defer func() { w.vals = w.vals[:base] }()

	for j := 0; j < n; j++ {
		if j&1023 == 0 {
			if err := w.x.check(); err != nil {
				return operand{}, err
			}
		}
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		nullArg := false
		for i := range args {
			if args[i].dense {
				vals[i] = args[i].at(j)
			} else {
				vals[i] = args[i].at(r)
			}
			if isStrictNull(vals[i]) {
				nullArg = true

				break
			}
		}
		if nullArg {
			continue
		}
		v, nextBuf := evalConcatValue(vals, buf[:0])
		buf = nextBuf
		if v.IsNull() {
			continue
		}
		fb.put(j, v.Bytes)
	}
	s.buf = buf

	return fb.finish()
}
