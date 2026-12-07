package exec

import (
	"math/bits"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// jsonGroup coalesces OpJSONExtract nodes in the same evaluation branch that
// share a source operand so each JSON text or binary variant value is scanned
// once across all extracted paths.
type jsonGroup struct {
	src        *sexpr
	outputs    []jsonGroupOut
	trie       *jsonTrie
	allInvalid bool
}

type jsonGroupOut struct {
	spec *JSONSpec
	slot int
}

type jsonGroupState struct {
	blockGen  uint64
	selGen    uint64
	fullBlock bool
	n         int
	idxPtr    *uint32
	outs      []operand
}

// evalJSONExtract evaluates e's coalesced jsonGroup once per block or
// selection, populating every sibling output slot simultaneously.
func (w *worker) evalJSONExtract(e *sexpr, n int, idx []uint32) (operand, error) {
	if n == 0 {
		return operand{dense: true, computed: !e.json.AsVariant}, nil
	}
	gid := e.jsonGroup
	st := &w.jsonGroups[gid]
	if st.blockGen == w.blockGen {
		if st.fullBlock || (st.selGen == w.selGen && st.n == n && st.idxPtr == unsafe.SliceData(idx)) {
			return st.outs[e.jsonOut], nil
		}
	}
	if e.parentMemo != nil {
		pg := e.parentMemo.jsonGroup
		if pst := &w.jsonGroups[pg]; pst.blockGen == w.blockGen && pst.fullBlock {
			return pst.outs[e.parentMemo.jsonOut], nil
		}
	}

	g := &w.q.jsonGroups[gid]
	st.outs = fit(st.outs, len(g.outputs))
	full := idx == nil && n == w.rows
	if g.allInvalid {
		for oi, out := range g.outputs {
			st.outs[oi] = operand{dense: true, computed: !out.spec.AsVariant}
		}
		st.blockGen, st.selGen, st.fullBlock, st.n, st.idxPtr = w.blockGen, w.selGen, full, n, unsafe.SliceData(idx)

		return st.outs[e.jsonOut], nil
	}

	srcOp, err := w.operand(g.src, n, idx)
	if err != nil {
		return operand{}, err
	}
	only := srcOp.onlyNonNull()
	strCol := srcOp.cols[vec.KindString]
	varCol := srcOp.cols[vec.KindVariant]
	if srcOp.emptyNonNull() ||
		(strCol != nil && only == strCol && strCol.Layout == vec.Dict && strCol.DictLen() == 0) ||
		(varCol != nil && only == varCol && varCol.Layout == vec.Dict && varCol.DictLen() == 0) ||
		(strCol == nil && varCol == nil) {
		for oi, out := range g.outputs {
			st.outs[oi] = operand{dense: true, computed: !out.spec.AsVariant}
		}
		st.blockGen, st.selGen, st.fullBlock, st.n, st.idxPtr = w.blockGen, w.selGen, full, n, unsafe.SliceData(idx)

		return st.outs[e.jsonOut], nil
	}

	switch {
	case strCol != nil && only == strCol && strCol.DictLen() > 0 && (strCol.Layout == vec.Const || (strCol.Layout == vec.Dict && strCol.DictLen() < n)):
		err = w.evalJSONDict(g, st, strCol, srcOp.dense, false, n, idx)
	case varCol != nil && only == varCol && varCol.DictLen() > 0 && (varCol.Layout == vec.Const || (varCol.Layout == vec.Dict && varCol.DictLen() < n)):
		err = w.evalJSONDict(g, st, varCol, srcOp.dense, true, n, idx)
	case strCol != nil && only == strCol:
		err = w.evalJSONBytesRows(g, st, strCol, srcOp.dense, false, n, idx)
	case varCol != nil && only == varCol:
		err = w.evalJSONBytesRows(g, st, varCol, srcOp.dense, true, n, idx)
	default:
		err = w.evalJSONGeneral(g, st, &srcOp, n, idx)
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

	return st.outs[e.jsonOut], nil
}

func putJSONResult(b *builder, row int, v Value, asVariant bool) {
	if v.Kind == KindAny {
		return
	}
	if v.Kind == vec.KindNull {
		if asVariant {
			b.putNull(row)
		}

		return
	}
	b.put(row, v)
}

func (w *worker) evalJSONDict(g *jsonGroup, st *jsonGroupState, src *vec.Column, srcDense, isVariant bool, n int, idx []uint32) error {
	entries := src.DictLen()
	outs := g.outputs
	trie := g.trie
	sc := &w.jsonScratch
	for _, out := range outs {
		w.outs[out.slot].ent.begin(entries)
	}
	offs, data := src.Offsets, src.Data
	for code := 0; code < entries; code++ {
		raw := data[offs[code]:offs[code+1]]
		var vals []Value
		var ok bool
		if isVariant {
			vals, ok = sc.scanVariantPaths(raw, trie)
		} else {
			vals, ok = sc.scanJSONPaths(raw, trie)
		}
		if !ok {
			continue
		}
		for oi, out := range outs {
			putJSONResult(&w.outs[out.slot].ent, code, vals[oi], out.spec.AsVariant)
		}
	}

	for oi, out := range outs {
		s := &w.outs[out.slot]
		computed := !out.spec.AsVariant
		res, err := s.ent.finish()
		if err != nil {
			return err
		}
		res.computed = computed
		if res.empty() {
			st.outs[oi] = operand{dense: true, computed: computed}

			continue
		}
		if src.Layout == vec.Const {
			v := res.at(0)
			if v.Kind == KindAny || (v.Kind == vec.KindNull && computed) {
				st.outs[oi] = operand{dense: true, computed: computed}

				continue
			}
			rows, outDense := src.Rows, srcDense
			if src.Valid == nil && idx != nil && !srcDense {
				rows, outDense = n, true
			}
			c := &s.dict
			*c = vec.Column{Kind: v.Kind, Layout: vec.Const, Rows: rows, Valid: src.Valid}
			switch v.Kind {
			case vec.KindBool:
				s.lits[0] = uint64(btoi(v.Bool))
				c.Bools = s.lits[:]
			case vec.KindInt:
				s.constInt[0] = v.Int
				c.Ints = s.constInt[:]
			case vec.KindFloat:
				s.constFloat[0] = v.Float
				c.Floats = s.constFloat[:]
			case vec.KindString, vec.KindVariant:
				rc := res.cols[v.Kind]
				c.Offsets, c.Data = rc.Offsets[:2], rc.Data
			}
			o := operand{dense: outDense, computed: computed}
			o.cols[v.Kind] = c
			st.outs[oi] = o

			continue
		}
		if c := res.cols[vec.KindString]; c != nil && res.only() == c {
			o, err := w.compactStringDict(s, src, srcDense, c, false, nil, n, idx)
			if err != nil {
				return err
			}
			o.computed = computed
			st.outs[oi] = o

			continue
		}
		if c := res.cols[vec.KindInt]; c != nil && res.only() == c {
			o := gatherDictInts(s, src, srcDense, c, false, 0, n, idx)
			o.computed = computed
			st.outs[oi] = o

			continue
		}
		if c := res.cols[vec.KindFloat]; c != nil && res.only() == c {
			o := gatherDictFloats(s, src, srcDense, c, false, 0, n, idx)
			o.computed = computed
			st.outs[oi] = o

			continue
		}
		// Fallback for bool, variant, explicit null, or mixed kinds across dict entries.
		res.computed = computed
		b := &s.row
		b.begin(n)
		for j := 0; j < n; j++ {
			r := j
			if !srcDense && idx != nil {
				r = int(idx[j])
			}
			if !src.IsValid(r) {
				continue
			}
			putJSONResult(b, j, res.at(src.Code(r)), out.spec.AsVariant)
		}
		o, err := b.finish()
		if err != nil {
			return err
		}
		o.computed = computed
		st.outs[oi] = o
	}

	return nil
}

func (w *worker) evalJSONBytesRows(g *jsonGroup, st *jsonGroupState, src *vec.Column, srcDense, isVariant bool, n int, idx []uint32) error {
	outs := g.outputs
	trie := g.trie
	sc := &w.jsonScratch
	flat := src.Layout == vec.Flat
	offs, data := src.Offsets, src.Data
	var bStack [8]*builder
	var asVarStack [8]bool
	var builders []*builder
	var asVars []bool
	if len(outs) <= len(bStack) {
		builders = bStack[:len(outs)]
		asVars = asVarStack[:len(outs)]
	} else {
		builders = make([]*builder, len(outs))
		asVars = make([]bool, len(outs))
	}
	for oi, out := range outs {
		b := &w.outs[out.slot].row
		b.begin(n)
		builders[oi] = b
		asVars[oi] = out.spec.AsVariant
	}

	if src.Valid != nil && (srcDense || idx == nil) {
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
				var raw []byte
				if flat {
					raw = data[offs[j]:offs[j+1]]
				} else {
					raw = src.Bytes(j)
				}
				var vals []Value
				var ok bool
				if isVariant {
					vals, ok = sc.scanVariantPaths(raw, trie)
				} else {
					vals, ok = sc.scanJSONPaths(raw, trie)
				}
				if !ok {
					continue
				}
				for oi, v := range vals {
					if v.Kind == KindAny {
						continue
					}
					if v.Kind == vec.KindNull {
						if asVars[oi] {
							builders[oi].putNull(j)
						}
						continue
					}
					builders[oi].put(j, v)
				}
			}
		}
	} else {
		for j := 0; j < n; j++ {
			r := j
			if !srcDense && idx != nil {
				r = int(idx[j])
			}
			if src.Valid != nil && !src.Valid.Get(r) {
				continue
			}
			var raw []byte
			if flat {
				raw = data[offs[r]:offs[r+1]]
			} else {
				raw = src.Bytes(r)
			}
			var vals []Value
			var ok bool
			if isVariant {
				vals, ok = sc.scanVariantPaths(raw, trie)
			} else {
				vals, ok = sc.scanJSONPaths(raw, trie)
			}
			if !ok {
				continue
			}
			for oi, v := range vals {
				if v.Kind == KindAny {
					continue
				}
				if v.Kind == vec.KindNull {
					if asVars[oi] {
						builders[oi].putNull(j)
					}
					continue
				}
				builders[oi].put(j, v)
			}
		}
	}

	for oi, out := range outs {
		o, err := builders[oi].finish()
		if err != nil {
			return err
		}
		o.computed = !out.spec.AsVariant
		st.outs[oi] = o
	}

	return nil
}

func (w *worker) evalJSONGeneral(g *jsonGroup, st *jsonGroupState, srcOp *operand, n int, idx []uint32) error {
	outs := g.outputs
	trie := g.trie
	sc := &w.jsonScratch
	for _, out := range outs {
		w.outs[out.slot].row.begin(n)
	}
	for j := 0; j < n; j++ {
		r := j
		if !srcOp.dense && idx != nil {
			r = int(idx[j])
		}
		v := srcOp.at(r)
		var vals []Value
		var ok bool
		switch v.Kind {
		case vec.KindString:
			vals, ok = sc.scanJSONPaths(v.Bytes, trie)
		case vec.KindVariant:
			vals, ok = sc.scanVariantPaths(v.Bytes, trie)
		default:
			continue
		}
		if !ok {
			continue
		}
		for oi, out := range outs {
			putJSONResult(&w.outs[out.slot].row, j, vals[oi], out.spec.AsVariant)
		}
	}
	for oi, out := range outs {
		o, err := w.outs[out.slot].row.finish()
		if err != nil {
			return err
		}
		o.computed = !out.spec.AsVariant
		st.outs[oi] = o
	}

	return nil
}

type shredPrefix struct {
	path   int
	isRoot bool // true for the top-level object column (parse KindString as JSON as well as KindVariant)
	trie   *jsonTrie
}

type shredJSONPlan struct {
	target    int
	targetKey string
	tail      []JSONPathStep
	tailTrie  *jsonTrie
	prefixes  []shredPrefix
	restPath  int
	asVariant bool
}

// evalShreddedJSON evaluates an OpJSONExtract that compiled against a shredded
// object column. When the open block holds no active prefix columns, _rest
// overflow, tail steps, or variant leaf values, it returns the leaf column's
// operand directly without copying or scanning rows.
func (w *worker) evalShreddedJSON(e *sexpr, n int, idx []uint32) (operand, error) {
	p := e.shred
	computed := !p.asVariant
	if n == 0 {
		return operand{dense: true, computed: computed}, nil
	}
	hasActivePrefix := false
	for _, pref := range p.prefixes {
		if w.has(pref.path, vec.KindVariant) || (pref.isRoot && w.has(pref.path, vec.KindString)) {
			hasActivePrefix = true

			break
		}
	}
	hasActiveRest := p.restPath >= 0 && w.has(p.restPath, vec.KindVariant)

	var targetOp operand
	if p.target >= 0 {
		for kind := vec.KindNull; kind <= vec.KindVariant; kind++ {
			c, err := w.column(p.target, kind)
			if err != nil {
				return operand{}, err
			}
			targetOp.cols[kind] = c
		}
	}

	// Zero-copy fast path: directly return the leaf column (preserving vec.Dict / vec.Const).
	if len(p.tail) == 0 && !hasActivePrefix && !hasActiveRest &&
		(p.asVariant || targetOp.cols[vec.KindVariant] == nil) {
		if !p.asVariant {
			targetOp.cols[vec.KindNull] = nil
			targetOp.computed = true
		}
		if targetOp.empty() {
			return operand{dense: true, computed: computed}, nil
		}

		return targetOp, nil
	}

	type activePrefixCols struct {
		pref shredPrefix
		vCol *vec.Column
		sCol *vec.Column
	}
	var activePrefixes [8]activePrefixCols
	prefCols := activePrefixes[:0]
	if hasActivePrefix {
		for _, pref := range p.prefixes {
			var vCol, sCol *vec.Column
			var err error
			if w.has(pref.path, vec.KindVariant) {
				if vCol, err = w.column(pref.path, vec.KindVariant); err != nil {
					return operand{}, err
				}
			}
			if pref.isRoot && w.has(pref.path, vec.KindString) {
				if sCol, err = w.column(pref.path, vec.KindString); err != nil {
					return operand{}, err
				}
			}
			if vCol != nil || sCol != nil {
				prefCols = append(prefCols, activePrefixCols{pref: pref, vCol: vCol, sCol: sCol})
			}
		}
	}
	var restCol *vec.Column
	if hasActiveRest {
		var err error
		if restCol, err = w.column(p.restPath, vec.KindVariant); err != nil {
			return operand{}, err
		}
	}

	b := &w.outs[e.slot].row
	b.begin(n)
	sc := &w.jsonScratch
	hasTarget := p.target >= 0 && !targetOp.empty()
	for j := 0; j < n; j++ {
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		if hasTarget {
			if tv := targetOp.at(r); tv.Kind != KindAny {
				if len(p.tail) == 0 {
					if tv.Kind == vec.KindVariant && !p.asVariant {
						sc.valBuf = sc.valBuf[:0]
						if dv, ok := sc.decodeVariantScalarOrJSON(tv.Bytes, false); ok {
							putJSONResult(b, j, dv, false)
						}
					} else {
						putJSONResult(b, j, tv, p.asVariant)
					}
				} else if tv.Kind == vec.KindVariant {
					if vals, ok := sc.scanVariantPaths(tv.Bytes, p.tailTrie); ok {
						putJSONResult(b, j, vals[0], p.asVariant)
					}
				}

				continue
			}
		}
		matched := false
		for _, ap := range prefCols {
			if ap.vCol != nil && ap.vCol.IsValid(r) {
				if vals, ok := sc.scanVariantPaths(ap.vCol.Bytes(r), ap.pref.trie); ok && vals[0].Kind != KindAny {
					putJSONResult(b, j, vals[0], p.asVariant)
					matched = true

					break
				}
			}
			if ap.sCol != nil && ap.sCol.IsValid(r) {
				if vals, ok := sc.scanJSONPaths(ap.sCol.Bytes(r), ap.pref.trie); ok && vals[0].Kind != KindAny {
					putJSONResult(b, j, vals[0], p.asVariant)
					matched = true

					break
				}
			}
		}
		if !matched && restCol != nil && restCol.IsValid(r) {
			if rv, ok := sc.scanVariantRestPath(restCol.Bytes(r), p.targetKey, p.tail, p.asVariant); ok {
				putJSONResult(b, j, rv, p.asVariant)
			}
		}
	}
	o, err := b.finish()
	if err != nil {
		return operand{}, err
	}
	o.computed = computed

	return o, nil
}
