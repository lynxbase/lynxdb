package exec

import (
	"bytes"
	"context"
	"math"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const estimateRowsSampleBlocks = 32

// EstimateRows estimates the number of rows surviving plan's scan filter over
// snap in sub-millisecond time from scan-unit admission (MinTime/MaxTime,
// KeyFilter, footer Counts) and up to 32 sampled block token/word-directory/
// min-max checks without decoding full text columns.
func EstimateRows(ctx context.Context, snap *colstore.Snapshot, plan Node, opts Options) (uint64, error) {
	q, err := compilePlan(ctx, snap, plan, true)
	if err != nil {
		return 0, err
	}
	scan := q.opts
	if opts.ScanText {
		scanText(q, &scan)
	}

	if q.filter == nil {
		st, err := snap.SampleBlocks(ctx, scan, 0, nil)
		if err != nil {
			return 0, err
		}
		est := st.AdmittedRows
		if st.CountedRowsCap < est {
			est = st.CountedRowsCap
		}

		return est + st.UnopenRows, nil
	}

	var workerSlot [1]*worker
	x := execution{ctx: ctx, q: q, scanText: opts.ScanText, workers: workerSlot[:]}
	defer x.release()
	var w *worker
	var sampledEst, sampledTotal float64
	sampledBlocks := 0

	st, err := snap.SampleBlocks(ctx, scan, estimateRowsSampleBlocks, func(p *part.Part, b *part.Block, blockRows int) error {
		sampledBlocks++
		sampledTotal += float64(blockRows)
		if b == nil {
			return nil
		}
		if w == nil {
			w = newWorker(&x)
			x.workers[0] = w
		}
		w.open(p, b)
		est := estimatePredRows(w, q.filter)
		if ferr := w.faulted(nil); ferr != nil {
			return ferr
		}
		sampledEst += est

		return nil
	})
	if err != nil {
		return 0, err
	}
	if st.AdmittedBlocks == 0 {
		return st.UnopenRows, nil
	}
	var est uint64
	if sampledTotal > 0 {
		if sampledEst == 0 && st.AdmittedBlocks > sampledBlocks {
			// Rare predicate missed all sampled blocks; keep a small non-zero
			// estimate so it ranks as highly selective without claiming zero.
			est = max(uint64(1), st.AdmittedRows/uint64(st.AdmittedBlocks*4))
		} else {
			ratio := sampledEst / sampledTotal
			if ratio > 1 {
				ratio = 1
			}
			est = uint64(math.Round(float64(st.AdmittedRows) * ratio))
		}
	} else {
		est = st.AdmittedRows
	}
	if st.CountedRowsCap < est {
		est = st.CountedRowsCap
	}

	return est + st.UnopenRows, nil
}

// estimatePredRows estimates surviving rows of p on the open block of w using
// cheap block metadata (decide, WordIndex directories and small posting-list
// intersections, counted dictionaries, part footer Counts, and numeric bounds).
func estimatePredRows(w *worker, p *pred) float64 {
	if p == nil {
		return float64(w.rows)
	}
	switch w.decide(p) {
	case none:
		return 0
	case all:
		return float64(w.rows)
	}
	rows := float64(w.rows)
	switch p.kind {
	case predConst:
		if p.lit.Bool {
			return rows
		}

		return 0
	case predAnd:
		return estimateAndRows(w, p)
	case predOr:
		miss := 1.0
		for _, a := range p.args {
			sel := estimatePredRows(w, a) / rows
			miss *= 1.0 - min(max(sel, 0), 1)
		}

		return rows * (1.0 - miss)
	case predNot:
		if p.within {
			ref := w.ref(p.path, vec.KindString)
			if ref == nil {
				return 0
			}
			sub := estimatePredRows(w, p.args[0])

			return max(0, float64(ref.Count)-sub)
		}

		return max(0, rows-estimatePredRows(w, p.args[0]))
	case predAtLeast:
		if p.need <= 0 {
			return rows
		}
		var sum float64
		for _, a := range p.args {
			sum += estimatePredRows(w, a) / rows
		}
		sel := min(sum/float64(p.need), 1.0)

		return rows * sel
	case predStrEq:
		return estimateStrEqRows(w, p)
	case predStr:
		return estimateStrRows(w, p)
	case predNum:
		return estimateNumRows(w, p)
	case predNumIn:
		return estimateNumInRows(w, p)
	case predHas:
		return estimateHasRows(w, p)
	default:
		return rows * 0.5
	}
}

func estimateAndRows(w *worker, p *pred) float64 {
	rows := float64(w.rows)
	for _, a := range p.args {
		if w.decide(a) == none {
			return 0
		}
	}

	// Intersect multiple listed exact-word matches on the same column so
	// correlated words (e.g. match(Body, 'failed') AND match(Body, 'order'))
	// get an exact sampled block count rather than an independence guess.
	var handled uint64
	sel := 1.0
	if len(p.args) <= 64 {
		for i, a := range p.args {
			if handled&(1<<i) != 0 || a.kind != predStr || a.op != OpMatch || !a.exact {
				continue
			}
			x, id, ok, err := w.listedWord(a)
			if err != nil || !ok || x.Entries() {
				continue
			}
			if id < 0 {
				return 0
			}
			group := uint64(1 << i)
			ids := []int{id}
			for j := i + 1; j < len(p.args); j++ {
				b := p.args[j]
				if b.kind != predStr || b.op != OpMatch || !b.exact || b.path != a.path {
					continue
				}
				bx, bid, bok, berr := w.listedWord(b)
				if berr != nil || !bok || bx != x {
					continue
				}
				if bid < 0 {
					return 0
				}
				group |= 1 << j
				ids = append(ids, bid)
			}
			if len(ids) >= 2 {
				handled |= group
				// Intersect rarest posting list first.
				slices.SortFunc(ids, func(u, v int) int { return x.Rows(u) - x.Rows(v) })
				list, lerr := x.AppendList(ids[0], w.cands[:0])
				if lerr != nil {
					w.fault = lerr

					return 0
				}
				for _, oid := range ids[1:] {
					if len(list) == 0 {
						break
					}
					other, oerr := x.AppendList(oid, w.other[:0])
					if oerr != nil {
						w.fault = oerr

						return 0
					}
					w.other = other
					list = intersectLists(list, other)
				}
				w.cands = list
				if len(list) == 0 {
					return 0
				}
				sel *= float64(len(list)) / rows
			}
		}
	}

	for i, a := range p.args {
		if len(p.args) <= 64 && handled&(1<<i) != 0 {
			continue
		}
		if w.decide(a) == all {
			continue
		}
		child := estimatePredRows(w, a)
		if child <= 0 {
			return 0
		}
		sel *= min(child/rows, 1.0)
	}

	return rows * sel
}

func estimateStrEqRows(w *worker, p *pred) float64 {
	ref := w.ref(p.path, vec.KindString)
	if ref == nil {
		return 0
	}
	if ref.Counted() {
		if n, ok, err := w.dictCount(p); err == nil && ok {
			return float64(n)
		}
	}
	if counts, ok := w.p.Counts(ref.PathID); ok && w.p.Rows > 0 {
		i := slices.IndexFunc(counts.Values, func(v []byte) bool { return bytes.Equal(v, p.lit.Bytes) })
		if i < 0 {
			return 0
		}

		return float64(w.rows) * float64(counts.Rows[i]) / float64(w.p.Rows)
	}

	return float64(ref.Count) * 0.1
}

func estimateStrRows(w *worker, p *pred) float64 {
	ref := w.ref(p.path, vec.KindString)
	if ref == nil {
		return 0
	}
	switch p.op {
	case OpMatch:
		if x, i, ok, err := w.listedWord(p); err == nil && ok {
			if i < 0 {
				return 0
			}

			return float64(x.Rows(i))
		}
		if x, _, lo, hi, ok, err := w.listedPrefix(p); err == nil && ok {
			if lo == hi {
				return 0
			}
			var sum int
			limit := min(hi, lo+64)
			for j := lo; j < limit; j++ {
				sum += x.Rows(j)
			}
			if hi > limit {
				sum = int(float64(sum) * float64(hi-lo) / float64(limit-lo))
			}

			return min(float64(sum), float64(w.rows))
		}
		if x, _, ids, ok, err := w.listedWordPat(p); err == nil && ok {
			if len(ids) == 0 {
				return 0
			}
			var sum int
			limit := min(len(ids), 64)
			for _, id := range ids[:limit] {
				sum += x.Rows(id)
			}
			if len(ids) > limit {
				sum = int(float64(sum) * float64(len(ids)) / float64(limit))
			}

			return min(float64(sum), float64(w.rows))
		}
		if len(p.tokenWords) > 0 {
			if x, _, err := w.columnWords(p); err == nil && x != nil && !x.Entries() {
				var ids []int
				for _, word := range p.tokenWords {
					if i, ok := x.Find(word); ok {
						ids = append(ids, i)
					} else if x.CanSettlePrefix(word) {
						return 0
					}
				}
				if len(ids) == 1 {
					return float64(x.Rows(ids[0])) * 0.5
				}
				if len(ids) >= 2 {
					slices.SortFunc(ids, func(u, v int) int { return x.Rows(u) - x.Rows(v) })
					list, lerr := x.AppendList(ids[0], w.cands[:0])
					if lerr == nil {
						for _, oid := range ids[1:] {
							if len(list) == 0 {
								break
							}
							other, oerr := x.AppendList(oid, w.other[:0])
							if oerr != nil {
								break
							}
							w.other = other
							list = intersectLists(list, other)
						}
						w.cands = list

						return float64(len(list)) * 0.5
					}
				}
			}
		}
		if ref.Counted() {
			if n, ok, err := w.dictCount(p); err == nil && ok {
				return float64(n)
			}
		}

		return float64(ref.Count) * 0.25
	case OpNe:
		if ref.Counted() {
			if n, ok, err := w.dictCount(p); err == nil && ok {
				return float64(n)
			}
		}
		if p.lit.Kind == vec.KindString && len(p.lit.Bytes) == 0 {
			return float64(ref.Count) * 0.9
		}

		return float64(ref.Count) * 0.9
	default:
		if ref.Counted() {
			if n, ok, err := w.dictCount(p); err == nil && ok {
				return float64(n)
			}
		}

		return float64(ref.Count) * 0.5
	}
}

func estimateNumRows(w *worker, p *pred) float64 {
	var total float64
	if p.onInt {
		if ref := w.ref(p.path, vec.KindInt); ref != nil {
			switch p.ints(ref.MinInt, ref.MaxInt) {
			case all:
				total += float64(ref.Count)
			case some:
				lo, hi := max(p.lo, ref.MinInt), min(p.hi, ref.MaxInt)
				span := float64(ref.MaxInt) - float64(ref.MinInt) + 1
				overlap := float64(hi) - float64(lo) + 1
				frac := 0.5
				if span > 0 && overlap >= 0 {
					frac = min(max(overlap/span, 0), 1)
				}
				if p.ne {
					frac = 1 - frac
				}
				total += float64(ref.Count) * frac
			}
		}
	}
	if p.onFloat {
		if ref := w.ref(p.path, vec.KindFloat); ref != nil {
			switch p.floats(ref.MinFloat, ref.MaxFloat, ref.NoNaN()) {
			case all:
				total += float64(ref.Count)
			case some:
				total += float64(ref.Count) * 0.5
			}
		}
	}

	return min(total, float64(w.rows))
}

func estimateNumInRows(w *worker, p *pred) float64 {
	var total float64
	if p.onInt {
		if ref := w.ref(p.path, vec.KindInt); ref != nil {
			total += float64(ref.Count) * 0.5
		}
	}
	if p.onFloat {
		if ref := w.ref(p.path, vec.KindFloat); ref != nil {
			total += float64(ref.Count) * 0.5
		}
	}

	return min(total, float64(w.rows))
}

func estimateHasRows(w *worker, p *pred) float64 {
	var total float64
	for kind := vec.KindNull; kind <= vec.KindVariant; kind++ {
		if p.kinds&kindBit(kind) == 0 {
			continue
		}
		if ref := w.ref(p.path, kind); ref != nil {
			total += float64(ref.Count)
		}
	}
	if total > float64(w.rows) {
		total = float64(w.rows)
	}
	if p.ne {
		return float64(w.rows) - total
	}

	return total
}
