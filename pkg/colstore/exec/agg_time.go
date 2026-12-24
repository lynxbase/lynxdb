package exec

import (
	"encoding/binary"
	"math"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

var hourBinDiv = makeBinDiv(hourNanos)

// timeKey says how a count of rows by buckets of time computes one key of
// the aggregate: from the start of a bucket, for a function of the row time
// whose value is the same over every span of granule nanoseconds that
// starts at a multiple of granule, or from the block, for a column whose
// value is the same in every row of the block.
type timeKey struct {
	granule int64
	mul     uint64
	shift   uint8
	op      Op // OpHourOfDay or OpBin, zero for a column
}

func (tk timeKey) binDiv() binDiv {
	return binDiv{d: tk.granule, mul: tk.mul, shift: tk.shift}
}

// timeMiss says why a block of a count by buckets of time was counted row
// by row, or, as timeCounted, that its record counted it.
type timeMiss uint8

const (
	timeCounted timeMiss = iota
	// missFilter: the filter passes only some of the block's rows.
	missFilter
	// missRecord: the block has no record in buckets that divide the
	// granule of the time keys.
	missRecord
	// missKeys: a column key holds several values in the block.
	missKeys
	// missNulls: a column key holds a value in some of the block's rows
	// only.
	missNulls
	timeMisses
)

// timeScratch holds what byTime reuses: the rows of a block by bucket of
// time, and the values of the time keys of the buckets being added up and
// of the next bucket.
type timeScratch struct {
	counts    []part.TimeCount
	prev, cur []int64
}

// timeKeysOf returns how the keys of the query's aggregate are computed
// from the rows of blocks by bucket of time, or nil when they are not: the
// aggregate counts rows, and each of its keys is a column or a function of
// the row time, hour(_time) or bin(_time, width). It sets q.timeGranule
// when a key is such a function.
func timeKeysOf(q *query) []timeKey {
	ap := q.agg
	if ap == nil || !ap.rowsOnly {
		return nil
	}
	isTime := func(e *sexpr) bool {
		return e.op == OpColumn && (e.kind == vec.KindInt || e.kind == KindAny) && q.paths[e.path] == part.TimePath
	}
	keys := make([]timeKey, len(ap.keys))
	for k, e := range ap.keys {
		switch {
		case e.op == OpColumn && len(e.members) == 0 && q.paths[e.path] != part.TimePath:
		case e.op == OpHourOfDay && isTime(e.args[0]):
			keys[k] = timeKey{op: OpHourOfDay, granule: hourNanos, mul: hourBinDiv.mul, shift: hourBinDiv.shift}
		case e.op == OpBin && isTime(e.args[0]) && e.args[1].op == OpLiteral && e.args[1].lit.Kind == vec.KindInt && e.args[1].lit.Int > 0:
			bd := makeBinDiv(e.args[1].lit.Int)
			keys[k] = timeKey{op: OpBin, granule: bd.d, mul: bd.mul, shift: bd.shift}
		default:
			return nil
		}
	}
	for _, k := range keys {
		if k.op != 0 {
			q.timeGranule = gcd(q.timeGranule, k.granule)
		}
	}

	return keys
}

func gcd(a, b int64) int64 {
	for b != 0 {
		a, b = b, a%b
	}

	return a
}

// timeCut is what a filter asks of the rows of a count by buckets of
// time: times from lo to hi, both included, and untimed, the conjuncts of
// the filter besides those of the time, nil when there are none; path is
// that of the row time.
type timeCut struct {
	lo, hi  int64
	untimed *pred
	path    int
}

// planTimeCut sets q.cut when filter limits the row time, so that a block
// that the range cuts counts the rows of the buckets inside it, and reads
// the row times only for the buckets the range cuts.
func (q *query) planTimeCut(filter *Expr) error {
	cut := &timeCut{lo: math.MinInt64, hi: math.MaxInt64}
	var others []*Expr
	timed := false
	for _, c := range conjuncts(filter, nil) {
		switch c.Op {
		case OpEq, OpLt, OpLe, OpGt, OpGe:
			col, lit, op, ok := columnLiteral(c)
			if ok && lit.Kind == vec.KindInt && col.Path == part.TimePath && (col.Kind == vec.KindInt || col.Kind == KindAny) {
				lo, hi := timeBound(op, lit.Int)
				cut.lo, cut.hi, timed = max(cut.lo, lo), min(cut.hi, hi), true

				continue
			}
		}
		others = append(others, c)
	}
	if !timed {
		return nil
	}
	if len(others) > 0 {
		p, err := q.pred(And(others...), 0)
		if err != nil {
			return err
		}
		cut.untimed = p
	}
	cut.path = q.path(part.TimePath)
	q.cut = cut

	return nil
}

// cuts reports whether the time range of the query cuts through block b of
// p.
func (x *execution) cuts(p *part.Part, b *part.Block) bool {
	cut := x.q.cut
	if cut == nil {
		return false
	}
	_, minT, maxT := p.BlockStats(b.Index())

	return minT < cut.lo || maxT > cut.hi
}

// cutByTime counts the rows of the open block b of p, which the time range
// of the query cuts through, from its rows by bucket of time: every other
// conjunct of the filter must pass every row. It returns timeCounted when
// it did, and why not otherwise.
func (x *execution) cutByTime(w *worker, p *part.Part, b *part.Block) (timeMiss, error) {
	cut := x.q.cut
	if cut.untimed != nil {
		if w.decide(cut.untimed) == some {
			// Without a time key the records save the times of the block
			// alone, less than testing the rest of the filter on every row
			// costs: the filter narrows the rows by their time first.
			if x.q.timeGranule == 0 {
				return missFilter, nil
			}
			w.aheadOpen(cut.untimed)
		}
		v, err := w.eval(cut.untimed, 0)
		if err = w.faulted(err); err != nil || v != all {
			return missFilter, err
		}
	}
	rows, miss, decodedTime, err := w.agg.byTime(p, b.Index(), cut.lo, cut.hi)
	if miss != timeCounted || err != nil {
		return miss, err
	}
	if decodedTime {
		w.byTimePartial++
	} else {
		w.byTime++
	}
	if rows == 0 {
		x.empty(w)

		return timeCounted, nil
	}
	w.blocks++
	w.matched += int64(rows)

	return timeCounted, nil
}

// byTime adds every row of the open block, block i of p, whose time is from
// lo to hi to its group from the block's rows by bucket of time, and
// returns their number; the row times are read only when the range cuts a
// bucket. decodedTime reports whether timesWithin had to decode _time on any
// cut bucket. It returns timeCounted when it could, and why not otherwise: the
// block must count its rows in buckets that divide the granule of every
// time key, and every column key must hold one value in every row of the
// block, or none in any.
func (a *aggWorker) byTime(p *part.Part, i int, lo, hi int64) (uint64, timeMiss, bool, error) {
	s, ts := a.s, &a.s.time
	granule := a.w.q.timeGranule
	wantSliceWin := granule == 0 && (lo > math.MinInt64 || hi < math.MaxInt64) && p.HasTimeSlices()
	var width int64
	if !wantSliceWin {
		if granule != 0 {
			ts.counts, width = p.TimeCounts(i, granule, ts.counts[:0])
		} else {
			// No key depends on the bucket: the narrowest leave the fewest rows
			// in the buckets that the range cuts.
			ts.counts, width = p.NarrowTimeCounts(i, ts.counts[:0])
		}
		if width == 0 {
			return 0, missRecord, false, nil
		}
	}
	keys := a.w.q.timeKeys
	for k, e := range a.plan.keys {
		if keys[k].op != 0 {
			continue
		}
		pt := &s.parts[k]
		if err := a.classifyKey(e, pt, a.w.rows, nil, false); err != nil {
			return 0, missKeys, false, err
		}
		switch {
		case pt.nullable:
			return 0, missNulls, false, nil
		case pt.mode == partNull, pt.mode == partConst, pt.mode == partInts && pt.one:
		default:
			return 0, missKeys, false, nil
		}
	}
	if wantSliceWin {
		if pw, ok := a.w.x.getPartTimeWindow(p, lo, hi); ok {
			var total uint64
			decodedTime := false
			if pw.buf.Has(i) {
				tb := pw.buf.At(i)
				if tb.Exact {
					total = uint64(tb.Rows)
				} else {
					var err error
					total, err = a.w.timesWithin(lo, hi)
					if err != nil {
						return 0, missRecord, false, err
					}
					decodedTime = true
				}
			}
			if cs := a.plan.chart; cs != nil && !cs.UseNull && keys[cs.SeriesKey].op == 0 && s.parts[cs.SeriesKey].mode == partNull {
				return total, timeCounted, decodedTime, nil
			}
			switch {
			case total == 0:
			case len(keys) == 0:
				a.words[a.plan.rows] += int64(total)
			default:
				a.addRows(a.timeKey(nil), total)
			}
			if a.groups > a.w.x.limits.TableGroups {
				a.spill()
			}

			return total, timeCounted, decodedTime, nil
		}
		ts.counts, width = p.NarrowTimeCounts(i, ts.counts[:0])
		if width == 0 {
			return 0, missRecord, false, nil
		}
	}
	if cs := a.plan.chart; cs != nil && !cs.UseNull && keys[cs.SeriesKey].op == 0 && s.parts[cs.SeriesKey].mode == partNull {
		if lo == math.MinInt64 && hi == math.MaxInt64 {
			return 0, timeCounted, false, nil
		}
		var total uint64
		decodedTime := false
		for _, c := range ts.counts {
			start, end := c.Bucket*width, c.Bucket*width+width-1
			if end < lo {
				continue
			}
			if start > hi {
				break
			}
			n := uint64(c.Rows)
			if start < lo || end > hi {
				subLo, subHi := max(lo, start), min(hi, end)
				if spw, ok := a.w.x.getPartTimeWindow(p, subLo, subHi); ok {
					if !spw.buf.Has(i) {
						n = 0
					} else if tb := spw.buf.At(i); tb.Exact {
						n = uint64(tb.Rows)
					} else {
						var err error
						if n, err = a.w.timesWithin(subLo, subHi); err != nil {
							return 0, missRecord, false, err
						}
						decodedTime = true
					}
				} else {
					var err error
					if n, err = a.w.timesWithin(subLo, subHi); err != nil {
						return 0, missRecord, false, err
					}
					decodedTime = true
				}
			}
			total += n
		}

		return total, timeCounted, decodedTime, nil
	}
	// Buckets come in order, and those next to one another often give the
	// time keys the same values, whose rows are added at once.
	ts.prev, ts.cur = fit(ts.prev, len(keys)), fit(ts.cur, len(keys))
	rows, total := uint64(0), uint64(0)
	decodedTime := false
	for _, c := range ts.counts {
		start, end := c.Bucket*width, c.Bucket*width+width-1
		if end < lo {
			continue
		}
		if start > hi {
			break
		}
		n := uint64(c.Rows)
		if start < lo || end > hi {
			// The rows of a bucket share their time keys, whatever their time.
			subLo, subHi := max(lo, start), min(hi, end)
			if spw, ok := a.w.x.getPartTimeWindow(p, subLo, subHi); ok {
				if !spw.buf.Has(i) {
					continue
				}
				if tb := spw.buf.At(i); tb.Exact {
					n = uint64(tb.Rows)
				} else {
					var err error
					if n, err = a.w.timesWithin(subLo, subHi); err != nil {
						return 0, missRecord, false, err
					}
					decodedTime = true
				}
			} else {
				var err error
				if n, err = a.w.timesWithin(subLo, subHi); err != nil {
					return 0, missRecord, false, err
				}
				decodedTime = true
			}
			if n == 0 {
				continue
			}
		}
		same := rows > 0
		for k, tk := range keys {
			var v int64
			switch tk.op {
			case OpHourOfDay:
				v = hourOfDay(start)
			case OpBin:
				v = tk.binDiv().floorDiv(start) * tk.granule
			default:
				continue
			}
			ts.cur[k], same = v, same && v == ts.prev[k]
		}
		if !same && rows > 0 {
			a.addRows(a.timeKey(ts.prev), rows)
			rows = 0
		}
		ts.prev, ts.cur = ts.cur, ts.prev
		rows += n
		total += n
	}
	switch {
	case rows == 0:
	case len(keys) == 0:
		// An aggregate without keys has its one group from the start.
		a.words[a.plan.rows] += int64(rows)
	default:
		a.addRows(a.timeKey(ts.prev), rows)
	}
	if a.groups > a.w.x.limits.TableGroups {
		a.spill()
	}

	return total, timeCounted, decodedTime, nil
}

// timeKey encodes the key of rows whose time keys take vals, the column
// keys as byTime classified them.
func (a *aggWorker) timeKey(vals []int64) []byte {
	s := a.s
	key := s.key[:0]
	for k, tk := range a.w.q.timeKeys {
		p := &s.parts[k]
		switch {
		case tk.op != 0:
			key = appendKeyInt(key, vals[k])
		case p.mode == partNull:
			key = append(key, p.absent)
		case p.mode == partConst:
			key = appendKeyBytes(key, bytesTag(p.kind), p.val, k == len(s.parts)-1)
		default:
			key = appendKeyInt(key, p.lo)
		}
	}
	s.key = key

	return key
}

// timesWithin returns the number of rows of the open block whose time is
// from lo to hi.
func (w *worker) timesWithin(lo, hi int64) (uint64, error) {
	c, err := w.column(w.q.cut.path, vec.KindInt)
	if err != nil || c == nil {
		return 0, err
	}
	if c.Layout == vec.Const {
		if t := c.Ints[0]; t >= lo && t <= hi {
			return uint64(c.Rows), nil
		}

		return 0, nil
	}
	n := uint64(0)
	for _, t := range c.Ints[:c.Rows] {
		if t >= lo && t <= hi {
			n++
		}
	}

	return n, nil
}

// constantGroup reports whether every key of a row-count aggregate holds a
// single value across the open block from block and column directory metadata
// alone. When ok is true and drop is false, key holds the encoded group key
// in a.s.key; when drop is true, ChartSeries drops the block's null series.
func (a *aggWorker) constantGroup() (key []byte, ok, drop bool) {
	w := a.w
	if w.shared != nil || w.rows == 0 {
		return nil, false, false
	}
	tkeys := w.q.timeKeys
	if len(tkeys) == 0 {
		return nil, false, false
	}
	cs := a.plan.chart
	key = a.s.key[:0]
	last := len(tkeys) - 1
	minT, maxT := w.b.MinTime, w.b.MaxTime
	for k, tk := range tkeys {
		if tk.op != 0 {
			bd := tk.binDiv()
			qMin := bd.floorDiv(minT)
			if qMin != bd.floorDiv(maxT) {
				return nil, false, false
			}
			var v int64
			if tk.op == OpHourOfDay {
				v = hourOfDay(minT)
			} else {
				v = qMin * tk.granule
			}
			key = appendKeyInt(key, v)

			continue
		}
		e := a.plan.keys[k]
		if w.blockHasRest && e.path != w.q.restPath {
			return nil, false, false
		}
		kind, found := e.kind, 0
		if e.kind == KindAny {
			for ck := vec.KindBool; ck <= vec.KindVariant; ck++ {
				if w.ref(e.path, ck) != nil {
					kind = ck
					found++
				}
			}
		} else if e.kind != vec.KindNull && w.ref(e.path, kind) != nil {
			found = 1
		}
		if found == 0 {
			if cs != nil && !cs.UseNull && k == cs.SeriesKey {
				drop = true
			}
			key = append(key, tagNull)

			continue
		}
		if found > 1 {
			return nil, false, false
		}
		ref := w.ref(e.path, kind)
		if ref.Count != w.rows {
			return nil, false, false
		}
		switch kind {
		case vec.KindString, vec.KindVariant:
			if !ref.Const() {
				return nil, false, false
			}
			key = appendKeyBytes(key, bytesTag(kind), ref.ConstBytes(), k == last)
		case vec.KindInt:
			if ref.MinInt != ref.MaxInt {
				return nil, false, false
			}
			key = appendKeyInt(key, ref.MinInt)
		case vec.KindBool:
			if !ref.Const() || len(ref.ConstBytes()) != 1 {
				return nil, false, false
			}
			key = appendKeyBool(key, ref.ConstBytes()[0]&1 != 0)
		case vec.KindFloat:
			rawFloat := cs != nil && k == cs.SeriesKey
			var v float64
			switch {
			case ref.Const() && len(ref.ConstBytes()) == 8:
				v = math.Float64frombits(binary.LittleEndian.Uint64(ref.ConstBytes()))
			case !rawFloat && ref.NoNaN() && ref.MinFloat == ref.MaxFloat:
				v = ref.MinFloat
			default:
				return nil, false, false
			}
			if rawFloat {
				key = appendKeyFloatRaw(key, v)
			} else {
				key = appendKeyFloat(key, v)
			}
		default:
			return nil, false, false
		}
	}
	a.s.key = key

	return key, true, drop
}

// addConstGroup adds n rows to the single block-constant group key, enforcing
// worker table spill and memory budget limits.
func (a *aggWorker) addConstGroup(key []byte, n int) error {
	if n == 0 {
		return nil
	}
	a.addRows(key, uint64(n))
	if a.groups > a.w.x.limits.TableGroups || (a.table != nil && a.table.Full()) || (a.groups > 0 && a.w.x.shouldSpill()) {
		a.spill()
		if a.staged != nil && a.w.x.shouldSpill() {
			a.spillStagedToDisk()
		}
	}

	return a.charge()
}
