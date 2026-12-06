package exec

import (
	"encoding/binary"
	"math"
	"math/bits"
	"strconv"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// regexGroup coalesces OpExtract nodes in the same evaluation context that
// share a source expression, pattern, and miss behavior so the regular
// expression runs once per row or dictionary entry across all captured groups.
type regexGroup struct {
	src         *sexpr
	spec        *RegexSpec
	emptyOnMiss bool
	outputs     []regexGroupOut
}

type regexGroupOut struct {
	group int
	slot  int
}

type regexGroupState struct {
	blockGen  uint64
	selGen    uint64
	fullBlock bool
	n         int
	idxPtr    *uint32
	outs      []operand
}

// extractText returns the text representation of v for regex extraction,
// appending formatted non-string scalars into buf without copying strings.
func extractText(v Value, buf []byte) ([]byte, []byte, bool) {
	switch v.Kind {
	case vec.KindString:
		return v.Bytes, buf, true
	case vec.KindInt:
		start := len(buf)
		buf = strconv.AppendInt(buf, v.Int, 10)

		return buf[start:], buf, true
	case vec.KindFloat:
		start := len(buf)
		buf = strconv.AppendFloat(buf, v.Float, 'g', -1, 64)

		return buf[start:], buf, true
	case vec.KindBool:
		start := len(buf)
		buf = strconv.AppendBool(buf, v.Bool)

		return buf[start:], buf, true
	case vec.KindVariant:
		if len(v.Bytes) == 0 || v.Bytes[0] == 0x00 {
			return nil, buf, false
		}
		if v.Bytes[0] == 0x05 {
			u, n := binary.Uvarint(v.Bytes[1:])
			if n <= 0 || u > uint64(len(v.Bytes)-1-n) {
				return nil, buf, false
			}

			return v.Bytes[1+n : 1+n+int(u)], buf, true
		}
		start := len(buf)
		out, err := variant.AppendJSON(buf, v.Bytes)
		if err != nil {
			return nil, buf, false
		}

		return out[start:], out, true
	}

	return nil, buf, false
}

// evalExtractValue computes a single OpExtract node for one scalar value,
// used by post-aggregation projections and RowExpr.
func evalExtractValue(spec *RegexSpec, group int, emptyOnMiss bool, arg Value, buf []byte) (Value, []byte) {
	text, buf, ok := extractText(arg, buf)
	if !ok {
		if emptyOnMiss {
			return Value{Kind: vec.KindString}, buf
		}

		return Value{Kind: vec.KindNull}, buf
	}
	var m []int
	if group == 0 {
		m = spec.Re.FindIndex(text)
	} else {
		m = spec.Re.FindSubmatchIndex(text)
	}
	if m == nil {
		if emptyOnMiss {
			return Value{Kind: vec.KindString}, buf
		}

		return Value{Kind: vec.KindNull}, buf
	}
	gi := group * 2
	if gi+1 >= len(m) || m[gi] < 0 {
		return Value{Kind: vec.KindString}, buf
	}
	start := len(buf)
	buf = append(buf, text[m[gi]:m[gi+1]]...)

	return Value{Kind: vec.KindString, Bytes: buf[start:]}, buf
}

// evalExtract evaluates e's coalesced regexGroup once per block or selection,
// populating every sibling output slot simultaneously.
func (w *worker) evalExtract(e *sexpr, n int, idx []uint32) (operand, error) {
	if n == 0 {
		return operand{dense: true, computed: true}, nil
	}
	gid := e.extractGroup
	st := &w.regexGroups[gid]
	if st.blockGen == w.blockGen {
		if st.fullBlock || (st.selGen == w.selGen && st.n == n && st.idxPtr == unsafe.SliceData(idx)) {
			return st.outs[e.extractOut], nil
		}
	}
	if e.parentMemo != nil {
		pg := e.parentMemo.extractGroup
		if pst := &w.regexGroups[pg]; pst.blockGen == w.blockGen && pst.fullBlock {
			return pst.outs[e.parentMemo.extractOut], nil
		}
	}

	g := &w.q.regexGroups[gid]
	srcOp, err := w.operand(g.src, n, idx)
	if err != nil {
		return operand{}, err
	}
	st.outs = fit(st.outs, len(g.outputs))
	full := idx == nil && n == w.rows

	only := srcOp.onlyNonNull()
	src := srcOp.cols[vec.KindString]
	if srcOp.emptyNonNull() || (src != nil && only == src && src.Layout == vec.Dict && src.DictLen() == 0) {
		if !g.emptyOnMiss {
			for oi := range g.outputs {
				st.outs[oi] = operand{dense: true, computed: true}
			}
		} else {
			for oi, out := range g.outputs {
				s := &w.outs[out.slot]
				s.dictOffs = append(s.dictOffs[:0], 0, 0)
				s.dictData = s.dictData[:0]
				s.dict = vec.Column{
					Kind:    vec.KindString,
					Layout:  vec.Const,
					Rows:    n,
					Offsets: s.dictOffs[:2],
				}
				o := operand{dense: !full, computed: true}
				o.cols[vec.KindString] = &s.dict
				st.outs[oi] = o
			}
		}
		st.blockGen, st.selGen, st.fullBlock, st.n, st.idxPtr = w.blockGen, w.selGen, full, n, unsafe.SliceData(idx)

		return st.outs[e.extractOut], nil
	}

	switch {
	case src != nil && only == src && src.DictLen() > 0 && (src.Layout == vec.Const || (src.Layout == vec.Dict && src.DictLen() < n)):
		err = w.evalExtractDict(g, st, src, srcOp.dense, n, idx)
	case src != nil && only == src:
		err = w.evalExtractStringRows(g, st, src, srcOp.dense, n, idx)
	default:
		err = w.evalExtractGeneral(g, st, &srcOp, n, idx)
	}
	if err != nil {
		return operand{}, err
	}
	if full {
		for oi := range st.outs {
			if !st.outs[oi].empty() && !fullBlockOperand(&st.outs[oi], w.rows) {
				full = false

				break
			}
		}
		if full {
			for oi := range st.outs {
				if !st.outs[oi].empty() {
					st.outs[oi].dense = false
				}
			}
		}
	}
	st.blockGen, st.selGen, st.fullBlock, st.n, st.idxPtr = w.blockGen, w.selGen, full, n, unsafe.SliceData(idx)

	return st.outs[e.extractOut], nil
}

func (w *worker) evalExtractDict(g *regexGroup, st *regexGroupState, src *vec.Column, srcDense bool, n int, idx []uint32) error {
	entries := src.DictLen()
	outs := g.outputs
	re := g.spec.Re
	emptyOnMiss := g.emptyOnMiss
	wholeOnly := len(outs) == 1 && outs[0].group == 0

	for _, out := range outs {
		w.outs[out.slot].ent.begin(entries)
	}
	offs, data := src.Offsets, src.Data
	for code := 0; code < entries; code++ {
		v := data[offs[code]:offs[code+1]]
		var m []int
		if wholeOnly {
			m = re.FindIndex(v)
		} else {
			m = re.FindSubmatchIndex(v)
		}
		if m == nil {
			if emptyOnMiss {
				for _, out := range outs {
					w.outs[out.slot].ent.put(code, Value{Kind: vec.KindString})
				}
			}

			continue
		}
		for _, out := range outs {
			gi := out.group * 2
			if gi+1 < len(m) && m[gi] >= 0 {
				w.outs[out.slot].ent.put(code, Value{Kind: vec.KindString, Bytes: v[m[gi]:m[gi+1]]})
			} else {
				w.outs[out.slot].ent.put(code, Value{Kind: vec.KindString})
			}
		}
	}
	for oi, out := range outs {
		s := &w.outs[out.slot]
		res, err := s.ent.finish()
		if err != nil {
			return err
		}
		o, err := w.compactStringDict(s, src, srcDense, res.cols[vec.KindString], emptyOnMiss, nil, n, idx)
		if err != nil {
			return err
		}
		st.outs[oi] = o
	}

	return nil
}

func (w *worker) evalExtractStringRows(g *regexGroup, st *regexGroupState, src *vec.Column, srcDense bool, n int, idx []uint32) error {
	outs := g.outputs
	re := g.spec.Re
	emptyOnMiss := g.emptyOnMiss
	wholeOnly := len(outs) == 1 && outs[0].group == 0
	flat := src.Layout == vec.Flat
	offs, data := src.Offsets, src.Data

	for _, out := range outs {
		w.outs[out.slot].row.begin(n)
	}

	matchRow := func(j int, v []byte) {
		var m []int
		if wholeOnly {
			m = re.FindIndex(v)
		} else {
			m = re.FindSubmatchIndex(v)
		}
		if m == nil {
			if emptyOnMiss {
				for _, out := range outs {
					w.outs[out.slot].row.put(j, Value{Kind: vec.KindString})
				}
			}

			return
		}
		for _, out := range outs {
			gi := out.group * 2
			if gi+1 < len(m) && m[gi] >= 0 {
				w.outs[out.slot].row.put(j, Value{Kind: vec.KindString, Bytes: v[m[gi]:m[gi+1]]})
			} else {
				w.outs[out.slot].row.put(j, Value{Kind: vec.KindString})
			}
		}
	}

	if !emptyOnMiss && src.Valid != nil && (srcDense || idx == nil) {
		words := vec.BitmapWords(n)
		vld := src.Valid
		for wi := 0; wi < words; wi++ {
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
				var v []byte
				if flat {
					v = data[offs[j]:offs[j+1]]
				} else {
					v = src.Bytes(j)
				}
				matchRow(j, v)
			}
		}
	} else {
		for j := 0; j < n; j++ {
			r := j
			if !srcDense && idx != nil {
				r = int(idx[j])
			}
			if src.Valid != nil && !src.Valid.Get(r) {
				if emptyOnMiss {
					for _, out := range outs {
						w.outs[out.slot].row.put(j, Value{Kind: vec.KindString})
					}
				}

				continue
			}
			var v []byte
			if flat {
				v = data[offs[r]:offs[r+1]]
			} else {
				v = src.Bytes(r)
			}
			matchRow(j, v)
		}
	}

	for oi, out := range outs {
		o, err := w.outs[out.slot].row.finish()
		if err != nil {
			return err
		}
		st.outs[oi] = o
	}

	return nil
}

func (w *worker) evalExtractGeneral(g *regexGroup, st *regexGroupState, srcOp *operand, n int, idx []uint32) error {
	outs := g.outputs
	re := g.spec.Re
	emptyOnMiss := g.emptyOnMiss
	wholeOnly := len(outs) == 1 && outs[0].group == 0
	for _, out := range outs {
		w.outs[out.slot].row.begin(n)
	}
	buf := w.outs[outs[0].slot].buf
	for j := 0; j < n; j++ {
		r := j
		if !srcOp.dense && idx != nil {
			r = int(idx[j])
		}
		text, nextBuf, ok := extractText(srcOp.at(r), buf[:0])
		buf = nextBuf
		if !ok {
			if emptyOnMiss {
				for _, out := range outs {
					w.outs[out.slot].row.put(j, Value{Kind: vec.KindString})
				}
			}

			continue
		}
		var m []int
		if wholeOnly {
			m = re.FindIndex(text)
		} else {
			m = re.FindSubmatchIndex(text)
		}
		if m == nil {
			if emptyOnMiss {
				for _, out := range outs {
					w.outs[out.slot].row.put(j, Value{Kind: vec.KindString})
				}
			}

			continue
		}
		for _, out := range outs {
			gi := out.group * 2
			if gi+1 < len(m) && m[gi] >= 0 {
				w.outs[out.slot].row.put(j, Value{Kind: vec.KindString, Bytes: text[m[gi]:m[gi+1]]})
			} else {
				w.outs[out.slot].row.put(j, Value{Kind: vec.KindString})
			}
		}
	}
	w.outs[outs[0].slot].buf = buf
	for oi, out := range outs {
		o, err := w.outs[out.slot].row.finish()
		if err != nil {
			return err
		}
		st.outs[oi] = o
	}

	return nil
}

// compactStringDict builds a compact vec.Const or vec.Dict string column from
// per-entry string results entCol (length src.DictLen(), nil when every entry
// yielded null) and the optional absent value for rows where src.Valid is 0.
// Invalid rows receive code 0 so aggWorker.histogram can subtract missing
// counts from hist[0].
func (w *worker) compactStringDict(
	s *scalarOut,
	src *vec.Column,
	srcDense bool,
	entCol *vec.Column,
	absentValid bool,
	absentBytes []byte,
	n int,
	idx []uint32,
) (operand, error) {
	entries := src.DictLen()
	srcValid := src.Valid != nil
	gather := idx != nil && !srcDense
	outRows := n
	outDense := true
	if !gather && n == src.Rows {
		outDense = srcDense
	}

	remap := sized(w.dictRemap, entries)
	w.dictRemap = remap
	dictData := s.dictData[:0]
	dictOffs := append(s.dictOffs[:0], 0)

	useHT := entries > 8
	var ht []uint32
	var htMask uint64
	if useHT {
		need := max(32, 2*(entries+1))
		htSize := 1 << bits.Len(uint(need-1))
		ht = sized(w.dictHT, htSize)
		clear(ht)
		w.dictHT = ht
		htMask = uint64(htSize - 1)
	}

	intern := func(v []byte) (uint32, bool) {
		u := len(dictOffs) - 1
		if !useHT {
			for i := 0; i < u; i++ {
				if string(dictData[dictOffs[i]:dictOffs[i+1]]) == string(v) {
					return uint32(i), true
				}
			}
			if uint64(len(dictData))+uint64(len(v)) > math.MaxUint32 {
				return 0, false
			}
			dictData = append(dictData, v...)
			dictOffs = append(dictOffs, uint32(len(dictData)))

			return uint32(u), true
		}
		slot := vec.Hash(v) & htMask
		for {
			entry := ht[slot]
			if entry == 0 {
				if uint64(len(dictData))+uint64(len(v)) > math.MaxUint32 {
					return 0, false
				}
				dictData = append(dictData, v...)
				dictOffs = append(dictOffs, uint32(len(dictData)))
				ht[slot] = uint32(u + 1)

				return uint32(u), true
			}
			code := int(entry - 1)
			if string(dictData[dictOffs[code]:dictOffs[code+1]]) == string(v) {
				return uint32(code), true
			}
			slot = (slot + 1) & htMask
		}
	}

	allEntriesValid := entCol != nil && entCol.Valid == nil
	switch {
	case entCol == nil:
		clear(remap)
	case entCol.Valid == nil:
		offs, data := entCol.Offsets, entCol.Data
		for code := 0; code < entries; code++ {
			c, ok := intern(data[offs[code]:offs[code+1]])
			if !ok {
				return operand{}, errComputedStrings
			}
			remap[code] = c + 1
		}
	default:
		offs, data, vld := entCol.Offsets, entCol.Data, entCol.Valid
		for code := 0; code < entries; code++ {
			if !vld.Get(code) {
				remap[code] = 0

				continue
			}
			c, ok := intern(data[offs[code]:offs[code+1]])
			if !ok {
				return operand{}, errComputedStrings
			}
			remap[code] = c + 1
		}
	}
	var absentCode uint32
	if srcValid && absentValid {
		var ok bool
		if absentCode, ok = intern(absentBytes); !ok {
			return operand{}, errComputedStrings
		}
	}
	s.dictData, s.dictOffs = dictData, dictOffs
	u := len(dictOffs) - 1
	if u == 0 {
		return operand{dense: true, computed: true}, nil
	}
	if u > 1<<16 {
		return materializeDictStrings(s, src, srcDense, entCol, absentValid, absentBytes, n, idx)
	}
	if u == 1 {
		return compactConstString(s, src, srcDense, remap, allEntriesValid, srcValid, absentValid, outRows, outDense, gather, idx)
	}
	// When every entry produced a valid string, absent rows stay null, and the
	// source is already Codes8 without meaningful dictionary shrinkage, reuse
	// src's code vector and validity bitmap without scanning rows or allocating
	// a new code buffer.
	noShrink := u == entries || (len(src.Codes8) != 0 && u*2 > entries)
	if src.Layout == vec.Dict && allEntriesValid && noShrink && (!srcValid || !absentValid) && (gather || n == src.Rows) {
		s.dictData, s.dictOffs = s.dictData[:0], s.dictOffs[:0]
		s.dict = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Dict,
			Rows:    src.Rows,
			Valid:   src.Valid,
			Offsets: entCol.Offsets,
			Data:    entCol.Data,
			Codes8:  src.Codes8,
			Codes16: src.Codes16,
		}
		o := operand{dense: srcDense, computed: true}
		o.cols[vec.KindString] = &s.dict

		return o, nil
	}

	allOutValid := allEntriesValid && (!srcValid || absentValid)
	if allOutValid {
		return compactDenseDict(s, src, remap, absentCode, srcValid, u, outRows, outDense, gather, idx)
	}

	return compactNullableDict(s, src, remap, absentCode, srcValid, absentValid, u, outRows, outDense, gather, idx)
}

func compactConstString(
	s *scalarOut,
	src *vec.Column,
	srcDense bool,
	remap []uint32,
	allEntriesValid, srcValid, absentValid bool,
	outRows int,
	outDense, gather bool,
	idx []uint32,
) (operand, error) {
	if allEntriesValid && (!srcValid || absentValid) {
		s.dict = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Const,
			Rows:    outRows,
			Offsets: s.dictOffs[:2],
			Data:    s.dictData,
		}
		o := operand{dense: outDense, computed: true}
		o.cols[vec.KindString] = &s.dict

		return o, nil
	}
	if allEntriesValid && srcValid && !absentValid && !gather && outRows == src.Rows {
		s.dict = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Const,
			Rows:    src.Rows,
			Valid:   src.Valid,
			Offsets: s.dictOffs[:2],
			Data:    s.dictData,
		}
		o := operand{dense: srcDense, computed: true}
		o.cols[vec.KindString] = &s.dict

		return o, nil
	}
	words := vec.BitmapWords(outRows)
	dstValid := vec.Bitmap(sized(s.bools, words))
	s.bools = dstValid
	validCount := 0
	switch {
	case allEntriesValid && srcValid && !absentValid:
		clear(dstValid)
		for j := 0; j < outRows; j++ {
			r := j
			if gather {
				r = int(idx[j])
			}
			if src.Valid.Get(r) {
				dstValid[j>>6] |= 1 << (uint(j) & 63)
				validCount++
			}
		}
	case src.Layout == vec.Const:
		// Only absent rows are valid (remap[0] == 0 and absentValid == true).
		if !gather {
			for wi := 0; wi < words; wi++ {
				dstValid[wi] = ^src.Valid[wi]
			}
			if rem := uint(outRows) & 63; rem != 0 {
				dstValid[words-1] &= (uint64(1) << rem) - 1
			}
			validCount = dstValid.Count()
		} else {
			clear(dstValid)
			for j, r := range idx[:outRows] {
				if !src.Valid.Get(int(r)) {
					dstValid[j>>6] |= 1 << (uint(j) & 63)
					validCount++
				}
			}
		}
	case len(src.Codes8) != 0 && !gather && !srcValid:
		var validMap [256]uint8
		for i, m := range remap {
			if m != 0 {
				validMap[i] = 1
			}
		}
		srcCodes := src.Codes8[:outRows]
		fullWords := outRows >> 6
		for wi := 0; wi < fullWords; wi++ {
			base := wi << 6
			sc := srcCodes[base : base+64]
			var word uint64
			for k := uint(0); k < 64; k++ {
				word |= uint64(validMap[sc[k]]) << k
			}
			dstValid[wi] = word
			validCount += bits.OnesCount64(word)
		}
		if rem := outRows & 63; rem != 0 {
			base := fullWords << 6
			var word uint64
			for k := uint(0); k < uint(rem); k++ {
				word |= uint64(validMap[srcCodes[base+int(k)]]) << k
			}
			dstValid[fullWords] = word
			validCount += bits.OnesCount64(word)
		}
	default:
		clear(dstValid)
		for j := 0; j < outRows; j++ {
			r := j
			if gather {
				r = int(idx[j])
			}
			if srcValid && !src.Valid.Get(r) {
				if absentValid {
					dstValid[j>>6] |= 1 << (uint(j) & 63)
					validCount++
				}

				continue
			}
			if remap[src.Code(r)] != 0 {
				dstValid[j>>6] |= 1 << (uint(j) & 63)
				validCount++
			}
		}
	}
	if validCount == 0 {
		return operand{dense: true, computed: true}, nil
	}
	var outValid vec.Bitmap
	if validCount < outRows {
		outValid = dstValid
	}
	s.dict = vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Const,
		Rows:    outRows,
		Valid:   outValid,
		Offsets: s.dictOffs[:2],
		Data:    s.dictData,
	}
	o := operand{dense: outDense, computed: true}
	o.cols[vec.KindString] = &s.dict

	return o, nil
}

func compactDenseDict(
	s *scalarOut,
	src *vec.Column,
	remap []uint32,
	absentCode uint32,
	srcValid bool,
	u, outRows int,
	outDense, gather bool,
	idx []uint32,
) (operand, error) {
	if u <= 256 {
		dstCodes := sized(s.codes, outRows)
		s.codes = dstCodes
		ac := uint8(absentCode)
		switch {
		case src.Layout == vec.Const:
			c0 := uint8(remap[0] - 1)
			for j := 0; j < outRows; j++ {
				r := j
				if gather {
					r = int(idx[j])
				}
				if src.Valid.Get(r) {
					dstCodes[j] = c0
				} else {
					dstCodes[j] = ac
				}
			}
		case len(src.Codes8) != 0:
			var map8 [256]uint8
			for i, m := range remap {
				map8[i] = uint8(m - 1)
			}
			srcCodes := src.Codes8
			switch {
			case !srcValid && !gather:
				for j, sc := range srcCodes[:outRows] {
					dstCodes[j] = map8[sc]
				}
			case !srcValid:
				for j, r := range idx[:outRows] {
					dstCodes[j] = map8[srcCodes[r]]
				}
			case !gather:
				for j, sc := range srcCodes[:outRows] {
					if src.Valid.Get(j) {
						dstCodes[j] = map8[sc]
					} else {
						dstCodes[j] = ac
					}
				}
			default:
				for j, r := range idx[:outRows] {
					if src.Valid.Get(int(r)) {
						dstCodes[j] = map8[srcCodes[r]]
					} else {
						dstCodes[j] = ac
					}
				}
			}
		default:
			srcCodes := src.Codes16
			switch {
			case !srcValid && !gather:
				for j, sc := range srcCodes[:outRows] {
					dstCodes[j] = uint8(remap[sc] - 1)
				}
			case !srcValid:
				for j, r := range idx[:outRows] {
					dstCodes[j] = uint8(remap[srcCodes[r]] - 1)
				}
			case !gather:
				for j, sc := range srcCodes[:outRows] {
					if src.Valid.Get(j) {
						dstCodes[j] = uint8(remap[sc] - 1)
					} else {
						dstCodes[j] = ac
					}
				}
			default:
				for j, r := range idx[:outRows] {
					if src.Valid.Get(int(r)) {
						dstCodes[j] = uint8(remap[srcCodes[r]] - 1)
					} else {
						dstCodes[j] = ac
					}
				}
			}
		}
		s.dict = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Dict,
			Rows:    outRows,
			Offsets: s.dictOffs,
			Data:    s.dictData,
			Codes8:  dstCodes,
		}
		o := operand{dense: outDense, computed: true}
		o.cols[vec.KindString] = &s.dict

		return o, nil
	}

	dstCodes := sized(s.codes16, outRows)
	s.codes16 = dstCodes
	ac := uint16(absentCode)
	if len(src.Codes8) != 0 {
		srcCodes := src.Codes8
		for j := 0; j < outRows; j++ {
			r := j
			if gather {
				r = int(idx[j])
			}
			if srcValid && !src.Valid.Get(r) {
				dstCodes[j] = ac
			} else {
				dstCodes[j] = uint16(remap[srcCodes[r]] - 1)
			}
		}
	} else {
		srcCodes := src.Codes16
		switch {
		case !srcValid && !gather:
			for j, sc := range srcCodes[:outRows] {
				dstCodes[j] = uint16(remap[sc] - 1)
			}
		case !srcValid:
			for j, r := range idx[:outRows] {
				dstCodes[j] = uint16(remap[srcCodes[r]] - 1)
			}
		case !gather:
			for j, sc := range srcCodes[:outRows] {
				if src.Valid.Get(j) {
					dstCodes[j] = uint16(remap[sc] - 1)
				} else {
					dstCodes[j] = ac
				}
			}
		default:
			for j, r := range idx[:outRows] {
				if src.Valid.Get(int(r)) {
					dstCodes[j] = uint16(remap[srcCodes[r]] - 1)
				} else {
					dstCodes[j] = ac
				}
			}
		}
	}
	s.dict = vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Dict,
		Rows:    outRows,
		Offsets: s.dictOffs,
		Data:    s.dictData,
		Codes16: dstCodes,
	}
	o := operand{dense: outDense, computed: true}
	o.cols[vec.KindString] = &s.dict

	return o, nil
}

func compactNullableDict(
	s *scalarOut,
	src *vec.Column,
	remap []uint32,
	absentCode uint32,
	srcValid, absentValid bool,
	u, outRows int,
	outDense, gather bool,
	idx []uint32,
) (operand, error) {
	words := vec.BitmapWords(outRows)
	dstValid := vec.Bitmap(sized(s.bools, words))
	s.bools = dstValid
	validCount := 0

	if u <= 256 {
		dstCodes := sized(s.codes, outRows)
		s.codes = dstCodes
		if len(src.Codes8) != 0 {
			var codeMap, validMap [256]uint8
			for i, m := range remap {
				if m != 0 {
					codeMap[i] = uint8(m - 1)
					validMap[i] = 1
				}
			}
			srcCodes := src.Codes8
			switch {
			case !gather && !srcValid:
				fullWords := outRows >> 6
				for wi := 0; wi < fullWords; wi++ {
					base := wi << 6
					sc := srcCodes[base : base+64]
					dc := dstCodes[base : base+64]
					var word uint64
					for k := uint(0); k < 64; k++ {
						c := sc[k]
						dc[k] = codeMap[c]
						word |= uint64(validMap[c]) << k
					}
					dstValid[wi] = word
					validCount += bits.OnesCount64(word)
				}
				if rem := outRows & 63; rem != 0 {
					base := fullWords << 6
					var word uint64
					for k := uint(0); k < uint(rem); k++ {
						c := srcCodes[base+int(k)]
						dstCodes[base+int(k)] = codeMap[c]
						word |= uint64(validMap[c]) << k
					}
					dstValid[fullWords] = word
					validCount += bits.OnesCount64(word)
				}
			case !gather && srcValid && !absentValid:
				svAll := src.Valid
				fullWords := outRows >> 6
				for wi := 0; wi < fullWords; wi++ {
					base := wi << 6
					sc := srcCodes[base : base+64]
					dc := dstCodes[base : base+64]
					sv := svAll[wi]
					var word uint64
					for k := uint(0); k < 64; k++ {
						c := sc[k]
						m := uint8(0) - uint8((sv>>k)&1)
						dc[k] = codeMap[c] & m
						word |= uint64(validMap[c]) << k
					}
					word &= sv
					dstValid[wi] = word
					validCount += bits.OnesCount64(word)
				}
				if rem := outRows & 63; rem != 0 {
					base := fullWords << 6
					sv := svAll[fullWords]
					var word uint64
					for k := uint(0); k < uint(rem); k++ {
						c := srcCodes[base+int(k)]
						m := uint8(0) - uint8((sv>>k)&1)
						dstCodes[base+int(k)] = codeMap[c] & m
						word |= uint64(validMap[c]) << k
					}
					word &= sv
					dstValid[fullWords] = word
					validCount += bits.OnesCount64(word)
				}
			default:
				clear(dstValid)
				ac := uint8(absentCode)
				for j := 0; j < outRows; j++ {
					r := j
					if gather {
						r = int(idx[j])
					}
					if srcValid && !src.Valid.Get(r) {
						if absentValid {
							dstCodes[j] = ac
							dstValid[j>>6] |= 1 << (uint(j) & 63)
							validCount++
						} else {
							dstCodes[j] = 0
						}

						continue
					}
					sc := srcCodes[r]
					if validMap[sc] != 0 {
						dstCodes[j] = codeMap[sc]
						dstValid[j>>6] |= 1 << (uint(j) & 63)
						validCount++
					} else {
						dstCodes[j] = 0
					}
				}
			}
		} else {
			clear(dstValid)
			ac := uint8(absentCode)
			srcCodes := src.Codes16
			for j := 0; j < outRows; j++ {
				r := j
				if gather {
					r = int(idx[j])
				}
				if srcValid && !src.Valid.Get(r) {
					if absentValid {
						dstCodes[j] = ac
						dstValid[j>>6] |= 1 << (uint(j) & 63)
						validCount++
					} else {
						dstCodes[j] = 0
					}

					continue
				}
				if m := remap[srcCodes[r]]; m != 0 {
					dstCodes[j] = uint8(m - 1)
					dstValid[j>>6] |= 1 << (uint(j) & 63)
					validCount++
				} else {
					dstCodes[j] = 0
				}
			}
		}
		if validCount == 0 {
			return operand{dense: true, computed: true}, nil
		}
		var outValid vec.Bitmap
		if validCount < outRows {
			outValid = dstValid
		}
		s.dict = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Dict,
			Rows:    outRows,
			Valid:   outValid,
			Offsets: s.dictOffs,
			Data:    s.dictData,
			Codes8:  dstCodes,
		}
		o := operand{dense: outDense, computed: true}
		o.cols[vec.KindString] = &s.dict

		return o, nil
	}

	clear(dstValid)
	dstCodes := sized(s.codes16, outRows)
	s.codes16 = dstCodes
	ac := uint16(absentCode)
	for j := 0; j < outRows; j++ {
		r := j
		if gather {
			r = int(idx[j])
		}
		if srcValid && !src.Valid.Get(r) {
			if absentValid {
				dstCodes[j] = ac
				dstValid[j>>6] |= 1 << (uint(j) & 63)
				validCount++
			} else {
				dstCodes[j] = 0
			}

			continue
		}
		if m := remap[src.Code(r)]; m != 0 {
			dstCodes[j] = uint16(m - 1)
			dstValid[j>>6] |= 1 << (uint(j) & 63)
			validCount++
		} else {
			dstCodes[j] = 0
		}
	}
	if validCount == 0 {
		return operand{dense: true, computed: true}, nil
	}
	var outValid vec.Bitmap
	if validCount < outRows {
		outValid = dstValid
	}
	s.dict = vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Dict,
		Rows:    outRows,
		Valid:   outValid,
		Offsets: s.dictOffs,
		Data:    s.dictData,
		Codes16: dstCodes,
	}
	o := operand{dense: outDense, computed: true}
	o.cols[vec.KindString] = &s.dict

	return o, nil
}

func materializeDictStrings(
	s *scalarOut,
	src *vec.Column,
	srcDense bool,
	entCol *vec.Column,
	absentValid bool,
	absentBytes []byte,
	n int,
	idx []uint32,
) (operand, error) {
	b := &s.row
	b.begin(n)
	for j := 0; j < n; j++ {
		r := j
		if !srcDense && idx != nil {
			r = int(idx[j])
		}
		if !src.IsValid(r) {
			if absentValid {
				b.put(j, Value{Kind: vec.KindString, Bytes: absentBytes})
			}

			continue
		}
		code := 0
		if src.Layout != vec.Const {
			code = src.Code(r)
		}
		if entCol != nil && entCol.IsValid(code) {
			b.put(j, Value{Kind: vec.KindString, Bytes: entCol.Data[entCol.Offsets[code]:entCol.Offsets[code+1]]})
		}
	}

	return b.finish()
}
