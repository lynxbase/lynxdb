package exec

import (
	"math"
	"math/bits"

	"github.com/lynxbase/lynxdb/pkg/colstore/regex"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func ensureReplacer(spec *ReplaceSpec) (*regex.Replacer, error) {
	if spec.Replacer != nil {
		return spec.Replacer, nil
	}

	return regex.CompileReplacer(spec.Pattern, spec.Replacement, spec.FirstOnly)
}

// evalReplaceValue computes one OpRegexpReplace node for a single scalar value,
// used by post-aggregation projections, RowExpr, and constant folding.
func evalReplaceValue(spec *ReplaceSpec, rc *regex.Replacer, arg Value, buf []byte, st *regex.State) (Value, []byte) {
	text, buf, ok := appendCanonicalText(arg, buf, true)
	if !ok {
		return Value{Kind: vec.KindNull}, buf
	}
	if len(text) < rc.MinInputLen() {
		return Value{Kind: vec.KindString, Bytes: text}, buf
	}
	if spec != nil && spec.onCall != nil {
		spec.onCall()
	}
	res, nextBuf, _ := rc.Replace(buf, text, st)

	return Value{Kind: vec.KindString, Bytes: res}, nextBuf
}

// evalRegexpReplace evaluates OpRegexpReplace natively across Const, Dict, and
// Flat string columns using worker-local regex state and single-pass Const/Dict
// output collapsing.
func (w *worker) evalRegexpReplace(e *sexpr, n int, idx []uint32) (operand, error) {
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

	s := &w.outs[e.slot]
	spec := e.replace
	rc := e.replacer
	reState := &w.reState
	only := srcOp.onlyNonNull()
	gather := idx != nil && !srcOp.dense
	canAliasSrc := e.args[0].op == OpColumn || !e.memoize

	if src := srcOp.cols[vec.KindString]; src != nil && only == src {
		switch src.Layout {
		case vec.Const:
			if src.DictLen() == 0 {
				return operand{dense: true, computed: true}, nil
			}
			v := src.DictValue(0)
			var outOffs []uint32
			var outData []byte
			if len(v) < rc.MinInputLen() {
				if canAliasSrc {
					outOffs, outData = src.Offsets[:2], src.Data
				} else {
					s.dictData = append(s.dictData[:0], v...)
					s.dictOffs = append(s.dictOffs[:0], 0, uint32(len(s.dictData)))
					outOffs, outData = s.dictOffs[:2], s.dictData
				}
			} else {
				if spec != nil && spec.onCall != nil {
					spec.onCall()
				}
				res, nextBuf, changed := rc.Replace(s.dictData[:0], v, reState)
				if !changed && canAliasSrc {
					outOffs, outData = src.Offsets[:2], src.Data
				} else if !changed {
					s.dictData = append(s.dictData[:0], v...)
					s.dictOffs = append(s.dictOffs[:0], 0, uint32(len(s.dictData)))
					outOffs, outData = s.dictOffs[:2], s.dictData
				} else {
					if len(nextBuf) == 0 && len(res) > 0 {
						// Zero-copy subslice (e.g. $1): copy single const entry into s.dictData.
						nextBuf = append(nextBuf, res...)
					}
					s.dictData = nextBuf
					s.dictOffs = append(s.dictOffs[:0], 0, uint32(len(s.dictData)))
					outOffs, outData = s.dictOffs[:2], s.dictData
				}
			}
			if src.Valid == nil {
				s.dict = vec.Column{
					Kind:    vec.KindString,
					Layout:  vec.Const,
					Rows:    n,
					Offsets: outOffs,
					Data:    outData,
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
				Offsets: outOffs,
				Data:    outData,
			}
			o := operand{dense: srcOp.dense, computed: true}
			o.cols[vec.KindString] = &s.dict

			return o, nil

		case vec.Dict:
			entries := src.DictLen()
			if entries == 0 {
				return operand{dense: true, computed: true}, nil
			}
			// Whole-dictionary ASCII fast paths (O(len(src.Data)/32)).
			if canAliasSrc && rc.AllASCIINoOp() && !regex.HasHighBit(src.Data) {
				s.dict = *src
				o := operand{dense: srcOp.dense, computed: true}
				o.cols[vec.KindString] = &s.dict

				return o, nil
			}
			if rc.AllASCIIBecomesEmpty() && !regex.HasHighBit(src.Data) {
				return emitConstEmptyString(s, src, srcOp.dense, canAliasSrc, n), nil
			}
			if entries < n {
				return w.evalRegexpReplaceDict(spec, rc, s, src, srcOp.dense, n, idx)
			}

			return w.evalRegexpReplaceRows(spec, rc, s, src, srcOp.dense, n, idx)

		default: // vec.Flat
			if (!gather || n >= src.Rows/2) && !regex.HasHighBit(src.Data) {
				if canAliasSrc && rc.AllASCIINoOp() {
					s.dict = *src
					o := operand{dense: srcOp.dense, computed: true}
					o.cols[vec.KindString] = &s.dict

					return o, nil
				}
				if rc.AllASCIIBecomesEmpty() {
					return emitConstEmptyString(s, src, srcOp.dense, canAliasSrc, n), nil
				}
			}

			return w.evalRegexpReplaceRows(spec, rc, s, src, srcOp.dense, n, idx)
		}
	}

	return w.evalRegexpReplaceGeneral(spec, rc, s, &srcOp, n, idx)
}

func emitConstEmptyString(s *scalarOut, src *vec.Column, srcDense, canAliasSrc bool, n int) operand {
	s.dictOffs = append(s.dictOffs[:0], 0, 0)
	s.dictData = s.dictData[:0]
	if src.Valid == nil {
		s.dict = vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Const,
			Rows:    n,
			Offsets: s.dictOffs[:2],
		}
		o := operand{dense: true, computed: true}
		o.cols[vec.KindString] = &s.dict

		return o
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
	}
	o := operand{dense: srcDense, computed: true}
	o.cols[vec.KindString] = &s.dict

	return o
}

func (w *worker) evalRegexpReplaceDict(
	spec *ReplaceSpec,
	rc *regex.Replacer,
	s *scalarOut,
	src *vec.Column,
	srcDense bool,
	n int,
	idx []uint32,
) (operand, error) {
	entries := src.DictLen()
	minLen := rc.MinInputLen()
	reState := &w.reState
	onCall := spec.onCall

	entCol := &s.ent.cols[vec.KindString]
	entCol.Kind, entCol.Layout, entCol.Rows, entCol.Valid = vec.KindString, vec.Flat, entries, nil
	entOffs := sized(entCol.Offsets, entries+1)
	entData := entCol.Data[:0]

	offs, data := src.Offsets, src.Data
	for code := 0; code < entries; code++ {
		if code&1023 == 0 {
			if err := w.x.check(); err != nil {
				return operand{}, err
			}
		}
		entOffs[code] = uint32(len(entData))
		v := data[offs[code]:offs[code+1]]
		if len(v) < minLen {
			if uint64(len(entData))+uint64(len(v)) > math.MaxUint32 {
				entCol.Offsets, entCol.Data = entOffs, entData

				return operand{}, errComputedStrings
			}
			entData = append(entData, v...)

			continue
		}
		if onCall != nil {
			onCall()
		}
		entData = rc.AppendReplace(entData, v, reState)
		if uint64(len(entData)) > math.MaxUint32 {
			entCol.Offsets, entCol.Data = entOffs, entData

			return operand{}, errComputedStrings
		}
	}
	entOffs[entries] = uint32(len(entData))
	entCol.Offsets, entCol.Data = entOffs, entData

	return w.compactStringDict(s, src, srcDense, entCol, false, nil, n, idx)
}

func (w *worker) evalRegexpReplaceRows(
	spec *ReplaceSpec,
	rc *regex.Replacer,
	s *scalarOut,
	src *vec.Column,
	srcDense bool,
	n int,
	idx []uint32,
) (operand, error) {
	minLen := rc.MinInputLen()
	reState := &w.reState
	onCall := spec.onCall
	flat := src.Layout == vec.Flat
	offs, data := src.Offsets, src.Data
	gather := idx != nil && !srcDense

	var fb flatStrOut
	fb.beginWide(s, &w.dictHT, n, true, src.Valid != nil)
	tmpBuf := s.buf

	switch {
	case !gather && src.Valid == nil && flat:
		_ = offs[n]
		j := 0
		for ; j < n && fb.dictMode; j++ {
			if j&1023 == 0 {
				if err := w.x.check(); err != nil {
					return operand{}, err
				}
			}
			v := data[offs[j]:offs[j+1]]
			if len(v) < minLen {
				fb.put(j, v)

				continue
			}
			if onCall != nil {
				onCall()
			}
			res, nextBuf, _ := rc.Replace(tmpBuf[:0], v, reState)
			tmpBuf = nextBuf
			fb.put(j, res)
		}
		if j < n && !fb.long {
			c := fb.flatCol
			outOffs := c.Offsets
			_ = outOffs[n]
			outData := c.Data
			for ; j < n; j++ {
				if j&1023 == 0 {
					if err := w.x.check(); err != nil {
						return operand{}, err
					}
				}
				outOffs[j] = uint32(len(outData))
				v := data[offs[j]:offs[j+1]]
				if len(v) < minLen {
					if uint64(len(outData))+uint64(len(v)) > math.MaxUint32 {
						fb.long = true

						break
					}
					outData = append(outData, v...)

					continue
				}
				if onCall != nil {
					onCall()
				}
				outData = rc.AppendReplace(outData, v, reState)
				if uint64(len(outData)) > math.MaxUint32 {
					fb.long = true

					break
				}
			}
			c.Data = outData
			fb.filled = j
			fb.validCount = j
		}

	case gather && src.Valid == nil && flat:
		sel := idx[:n]
		j := 0
		for ; j < n && fb.dictMode; j++ {
			if j&1023 == 0 {
				if err := w.x.check(); err != nil {
					return operand{}, err
				}
			}
			r := sel[j]
			v := data[offs[r]:offs[r+1]]
			if len(v) < minLen {
				fb.put(j, v)

				continue
			}
			if onCall != nil {
				onCall()
			}
			res, nextBuf, _ := rc.Replace(tmpBuf[:0], v, reState)
			tmpBuf = nextBuf
			fb.put(j, res)
		}
		if j < n && !fb.long {
			c := fb.flatCol
			outOffs := c.Offsets
			_ = outOffs[n]
			outData := c.Data
			for ; j < n; j++ {
				if j&1023 == 0 {
					if err := w.x.check(); err != nil {
						return operand{}, err
					}
				}
				outOffs[j] = uint32(len(outData))
				r := sel[j]
				v := data[offs[r]:offs[r+1]]
				if len(v) < minLen {
					if uint64(len(outData))+uint64(len(v)) > math.MaxUint32 {
						fb.long = true

						break
					}
					outData = append(outData, v...)

					continue
				}
				if onCall != nil {
					onCall()
				}
				outData = rc.AppendReplace(outData, v, reState)
				if uint64(len(outData)) > math.MaxUint32 {
					fb.long = true

					break
				}
			}
			c.Data = outData
			fb.filled = j
			fb.validCount = j
		}

	case !gather && src.Valid != nil:
		words := vec.BitmapWords(n)
		vld := src.Valid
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
				var v []byte
				if flat {
					v = data[offs[j]:offs[j+1]]
				} else {
					v = src.Bytes(j)
				}
				tmpBuf = evalReplaceFlatRow(&fb, rc, onCall, minLen, reState, tmpBuf, j, v)
			}
		}

	default:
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
			tmpBuf = evalReplaceFlatRow(&fb, rc, onCall, minLen, reState, tmpBuf, j, v)
		}
	}

	s.buf = tmpBuf

	return fb.finish()
}

func evalReplaceFlatRow(
	fb *flatStrOut,
	rc *regex.Replacer,
	onCall func(),
	minLen int,
	reState *regex.State,
	tmpBuf []byte,
	j int,
	v []byte,
) []byte {
	if fb.dictMode {
		if len(v) < minLen {
			fb.put(j, v)

			return tmpBuf
		}
		if onCall != nil {
			onCall()
		}
		res, nextBuf, _ := rc.Replace(tmpBuf[:0], v, reState)
		fb.put(j, res)

		return nextBuf
	}
	fb.validCount++
	if fb.valid != nil {
		fb.valid[j>>6] |= 1 << (uint(j) & 63)
	}
	c := fb.flatCol
	end := uint32(len(c.Data))
	for r := fb.filled; r <= j; r++ {
		c.Offsets[r] = end
	}
	fb.filled = j + 1
	if len(v) < minLen {
		if uint64(len(c.Data))+uint64(len(v)) > math.MaxUint32 {
			fb.long = true

			return tmpBuf
		}
		c.Data = append(c.Data, v...)

		return tmpBuf
	}
	if onCall != nil {
		onCall()
	}
	c.Data = rc.AppendReplace(c.Data, v, reState)
	if uint64(len(c.Data)) > math.MaxUint32 {
		fb.long = true
	}

	return tmpBuf
}

func (w *worker) evalRegexpReplaceGeneral(
	spec *ReplaceSpec,
	rc *regex.Replacer,
	s *scalarOut,
	srcOp *operand,
	n int,
	idx []uint32,
) (operand, error) {
	minLen := rc.MinInputLen()
	reState := &w.reState
	onCall := spec.onCall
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
		if len(text) < minLen {
			fb.put(j, text)

			continue
		}
		if onCall != nil {
			onCall()
		}
		res, nextBuf2, _ := rc.Replace(buf, text, reState)
		buf = nextBuf2
		fb.put(j, res)
	}
	s.buf = buf

	return fb.finish()
}
