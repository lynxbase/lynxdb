package exec

import (
	"slices"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// rowScratch is the memory a worker keeps between queries for plans that
// return rows.
type rowScratch struct {
	batch   []colVec
	topIdx  []uint32
	topMask []uint8
	cols    [kindSlots + 1]*vec.Column
}

func (s *rowScratch) held() int {
	n := 4*used(s.topIdx) + used(s.topMask)
	for i := range s.batch {
		n += s.batch[i].held()
	}

	return n
}

// projectInto computes the plan's columns for the n selected rows of the open
// block directly into *batchDst, reusing its slice capacity across blocks.
func (w *worker) projectInto(batchDst *[]colVec, n int, idx []uint32) error {
	batch := fit(*batchDst, len(w.q.rowExprs))
	*batchDst = batch
	placeCol := -1
	for i, e := range w.q.rowExprs {
		if e.op == opPlace && placeCol >= 0 {
			copy(batch[i].bulkInts(n), batch[placeCol].ints[:n])

			continue
		}
		if err := w.gather(e, n, idx, &batch[i]); err != nil {
			return err
		}
		if e.op == opPlace {
			placeCol = i
		}
	}

	return nil
}

// project computes the plan's columns for the n selected rows of the open
// block and hands them to the worker's sink.
func (w *worker) project(n int, idx []uint32) error {
	s := &w.row
	if err := w.projectInto(&s.batch, n, idx); err != nil {
		return err
	}
	if w.q.byTime < 0 && w.misses != nil && n < w.rows {
		// All selected times are still present here, before the heap
		// discards rows outside its bound.
		c := &s.batch[w.q.timeCol]
		if c.kind == vec.KindInt {
			if last := slices.Max(c.ints[:n]); last < w.b.MaxTime {
				w.misses.SetLatest(w.b.Index(), last)
			}
		}
	}
	publishRowTop := w.x.rowTop != nil
	if publishRowTop && w.leadUnboundedString() {
		if w.x.rowTop.snap.Load() == nil {
			w.x.rowTop.unbounded.Store(true)
		}
		publishRowTop = false
	}
	return w.sink.addBatch(s.batch, publishRowTop, w.leadNonNumericString())
}

// gather stores the value of e for each selected row in dst.
func (w *worker) gather(e *sexpr, n int, idx []uint32, dst *colVec) error {
	if e.op == opPlace {
		places := dst.bulkInts(n)
		for j := range places {
			r := j
			if idx != nil {
				r = int(idx[j])
			}
			places[j] = w.place | int64(r)
		}

		return nil
	}
	dst.reset()
	if e.op == OpLiteral {
		for i := 0; i < n; i++ {
			dst.appendValue(e.lit)
		}

		return nil
	}
	if e.op != OpColumn && !e.ints {
		o, err := w.operand(e, n, idx)
		if err != nil {
			return err
		}
		for j := 0; j < n; j++ {
			r := j
			if idx != nil && !o.dense {
				r = int(idx[j])
			}
			dst.appendValue(o.at(r))
		}

		return nil
	}
	if e.op != OpColumn {
		vals, valid, err := w.evalInt(e, n, idx, 0)
		if err != nil {
			return err
		}
		copy(dst.bulkInts(n), vals)
		for i := range valid {
			if valid[i] == 0 {
				dst.setNull(i)
			}
		}

		return nil
	}
	cols := &w.row.cols
	for kind := vec.KindNull; kind <= vec.KindVariant; kind++ {
		cols[kind] = nil
		if e.kind != KindAny && e.kind != kind {
			continue
		}
		c, err := w.column(e.path, kind)
		if err != nil {
			return err
		}
		cols[kind] = c
	}
	// A dense integer column wins every row unless the same path also
	// holds a lower kind. Time projections commonly take this path.
	if c := cols[vec.KindInt]; c != nil && c.Valid == nil && cols[vec.KindNull] == nil && cols[vec.KindBool] == nil {
		out := dst.bulkInts(n)
		switch {
		case c.Layout == vec.Const:
			for i := range out {
				out[i] = c.Ints[0]
			}
		case idx == nil:
			copy(out, c.Ints[:n])
		default:
			for i, r := range idx[:n] {
				out[i] = c.Ints[r]
			}
		}
		return nil
	}
	if c := cols[vec.KindFloat]; c != nil && c.Valid == nil && cols[vec.KindNull] == nil && cols[vec.KindBool] == nil && cols[vec.KindInt] == nil {
		out := dst.bulkFloats(n)
		switch {
		case c.Layout == vec.Const:
			for i := range out {
				out[i] = c.Floats[0]
			}
		case idx == nil:
			copy(out, c.Floats[:n])
		default:
			for i, r := range idx[:n] {
				out[i] = c.Floats[r]
			}
		}
		return nil
	}
	if c := cols[vec.KindString]; c != nil && cols[vec.KindNull] == nil && cols[vec.KindBool] == nil && cols[vec.KindInt] == nil && cols[vec.KindFloat] == nil && (c.Valid == nil || cols[vec.KindVariant] == nil) {
		dst.bulkStrings(c, n, idx)
		return nil
	}
	for j := 0; j < n; j++ {
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		dst.appendValue(rowValue(cols, r))
	}

	return nil
}

// rowValue returns the value that the columns of one path hold in row r,
// the lowest kind for a row that holds several.
func rowValue(cols *[kindSlots + 1]*vec.Column, r int) Value {
	for kind := vec.KindNull; kind <= vec.KindVariant; kind++ {
		c := cols[kind]
		if c == nil || !c.IsValid(r) {
			continue
		}
		switch kind {
		case vec.KindNull:
			return Value{Kind: kind}
		case vec.KindBool:
			return Value{Kind: kind, Bool: c.Bool(r)}
		case vec.KindInt:
			return Value{Kind: kind, Int: c.Int(r)}
		case vec.KindFloat:
			return Value{Kind: kind, Float: c.Float(r)}
		}

		return Value{Kind: kind, Bytes: c.Bytes(r)}
	}

	return Value{}
}
