package exec

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/querysort"
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// sink receives the rows a plan produces on one goroutine: it keeps the
// best rows when the plan sorts with a limit and every row otherwise.
type sinkSpill struct {
	budget  *mem.Budget
	store   spill.Store
	queryID string
	x       *execution
	extSort *spill.ExtSorter
	keyBuf  []byte
	payBuf  []byte
}

type sink struct {
	q    *query
	cols []colVec
	top  topK
	// first is where the sink of a plan that keeps the first rows by time
	// tells the scan how far those reach.
	first *firstTimes
	// raw is set when the sink takes every group as the aggregate leaves
	// it, for what the plan does above the aggregate to run afterwards.
	raw  bool
	acct mem.Account
	sp   *sinkSpill
}

func (s *sink) initBudget(b *mem.Budget, op string) {
	s.acct.Init(b, op)
}

func (s *sink) initSpill(store spill.Store, queryID string, x *execution) {
	if store == nil || x == nil || x.budget == nil {
		return
	}
	if len(s.q.order) == 0 || s.q.limit > 0 {
		return
	}
	s.sp = &sinkSpill{
		budget:  x.budget,
		store:   store,
		queryID: queryID,
		x:       x,
	}
}

func (s *sink) release() {
	if s.sp != nil && s.sp.extSort != nil {
		_ = s.sp.extSort.Close()
		s.sp.extSort = nil
	}
	s.sp = nil
	s.cols = nil
	s.acct.ReleaseAll()
}

func (s *sink) init(q *query) {
	if q.early {
		s.q, s.raw = q, true
		s.cols = make([]colVec, len(q.agg.names))

		return
	}
	s.initFinal(q)
}

// initFinal sets the sink up for the rows of the result.
func (s *sink) initFinal(q *query) {
	s.q = q
	numCols := len(q.names)
	if q.postAfterTop {
		numCols = len(q.agg.names)
	}
	s.cols = make([]colVec, numCols)
	if q.limit > 0 && len(q.order) > 0 {
		s.top = topK{k: q.limit, order: q.ranked}
	}
}

func (s *sink) held() int {
	n := 0
	for i := range s.cols {
		n += s.cols[i].held()
	}
	for _, row := range s.top.rows {
		for i := range row {
			n += cap(row[i].Bytes)
		}
	}

	return n
}

// add takes the rows of batch, one colVec per output column.
func (s *sink) add(batch []colVec) error {
	return s.addBatch(batch, false, false)
}

func (s *sink) addBatch(batch []colVec, publishRowTop, leadNonNumStr bool) error {
	n := batch[0].len()
	switch {
	case s.raw:
		for c := range batch {
			s.cols[c].appendAll(&batch[c])
		}
	case s.top.k > 0:
		if s.first != nil {
			s.first.offer(&batch[s.q.timeCol], n)
		}
		s.top.offer(batch, n, publishRowTop, leadNonNumStr)
	case s.q.limit > 0 && s.cols[0].len()+n > s.q.limit:
		take := s.q.limit - s.cols[0].len()
		for c := range batch {
			for i := 0; i < take; i++ {
				s.cols[c].appendFrom(&batch[c], i)
			}
		}
	default:
		if s.sp != nil && !s.raw &&
			(s.sp.extSort != nil || (len(s.cols) > 0 && s.cols[0].len() >= 1024 && s.sp.budget.ShouldSpill())) {
			if err := s.spillBatchToExtSort(batch, n); err != nil {
				return err
			}
			return s.acct.Set(int64(s.held()))
		}
		for c := range batch {
			s.cols[c].appendAll(&batch[c])
		}
	}

	return s.acct.Set(int64(s.held()))
}

func (s *sink) spillBatchToExtSort(batch []colVec, n int) error {
	sp := s.sp
	if sp.extSort == nil {
		sp.extSort = spill.NewExtSorter(spill.ExtSorterConfig{
			Store:   sp.store,
			QueryID: sp.queryID,
			Budget:  sp.budget,
		})
		// Move any rows already buffered in s.cols into sp.extSort first.
		if len(s.cols) > 0 && s.cols[0].len() > 0 {
			prevN := s.cols[0].len()
			for i := range prevN {
				sp.keyBuf = appendOrderKey(sp.keyBuf[:0], s.q, s.cols, i)
				sp.payBuf = encodeColVecRow(sp.payBuf[:0], s.cols, i)
				if err := sp.extSort.Add(sp.keyBuf, sp.payBuf); err != nil {
					return err
				}
			}
			for c := range s.cols {
				s.cols[c] = colVec{}
			}
			_ = s.acct.SetNow(0)
		}
	}
	for i := range n {
		sp.keyBuf = appendOrderKey(sp.keyBuf[:0], s.q, batch, i)
		sp.payBuf = encodeColVecRow(sp.payBuf[:0], batch, i)
		if err := sp.extSort.Add(sp.keyBuf, sp.payBuf); err != nil {
			return err
		}
	}
	return nil
}

func appendOrderKey(dst []byte, q *query, cols []colVec, row int) []byte {
	for _, o := range q.order {
		v := cols[o.col].value(row)
		dst = spill.AppendSortKeyWithLexical(dst, v.Kind, v.Int, v.Float, v.Bool, v.Bytes, o.desc, o.nullsFirst, o.lexical)
	}
	return dst
}

func encodeColVecRow(dst []byte, cols []colVec, row int) []byte {
	for c := range cols {
		v := cols[c].value(row)
		dst = append(dst, byte(v.Kind))
		switch v.Kind {
		case vec.KindBool:
			if v.Bool {
				dst = append(dst, 1)
			} else {
				dst = append(dst, 0)
			}
		case vec.KindInt:
			dst = binary.LittleEndian.AppendUint64(dst, uint64(v.Int))
		case vec.KindFloat:
			dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(v.Float))
		case vec.KindString, vec.KindVariant:
			var lbuf [10]byte
			ln := binary.PutUvarint(lbuf[:], uint64(len(v.Bytes)))
			dst = append(dst, lbuf[:ln]...)
			dst = append(dst, v.Bytes...)
		}
	}
	return dst
}

func decodeColVecRow(src []byte, out []colVec) {
	at := 0
	for c := range out {
		kind := vec.Kind(src[at])
		at++
		switch kind {
		case KindAny:
			out[c].appendNull()
		case vec.KindNull:
			out[c].appendPresentNull()
		case vec.KindBool:
			out[c].appendInt(vec.KindBool, int64(src[at]))
			at++
		case vec.KindInt:
			out[c].appendInt(vec.KindInt, int64(binary.LittleEndian.Uint64(src[at:])))
			at += 8
		case vec.KindFloat:
			out[c].appendFloat(math.Float64frombits(binary.LittleEndian.Uint64(src[at:])))
			at += 8
		case vec.KindString, vec.KindVariant:
			ln, n := binary.Uvarint(src[at:])
			at += n
			out[c].appendBytes(kind, src[at:at+int(ln)])
			at += int(ln)
		default:
			out[c].appendNull()
		}
	}
}

// firstTimes holds the times of the first rows by time that the goroutines
// of a plan have found together, as many as the plan keeps, and the bound
// that the last of them gives the scan: a row beyond it is not among the
// first, whichever goroutine finds it.
type firstTimes struct {
	// bound is the time of the last row kept once limit rows are, and
	// before that the time that no row lies beyond.
	bound atomic.Int64
	mu    sync.Mutex
	// The page cutoff is safe once a further matching row is known to exist.
	waitExtra bool
	// heap holds the times xored with flip, which orders the first of them
	// least: as they came while they are fewer than limit, then as a heap
	// whose root is the greatest.
	heap  []int64
	limit int
	flip  int64
}

// newFirstTimes returns the times of the limit latest rows, or of the
// earliest when latest is unset.
func newFirstTimes(limit int, latest bool) *firstTimes {
	f := &firstTimes{limit: limit, heap: make([]int64, 0, min(limit, 1024))}
	if latest {
		f.flip = -1
	}
	f.bound.Store(math.MaxInt64 ^ f.flip)

	return f
}

// offer takes the times of the n rows of c.
func (f *firstTimes) offer(c *colVec, n int) {
	if c.kind != vec.KindInt {
		return
	}
	flip, times := f.flip, c.ints[:n]
	worst := f.bound.Load() ^ flip
	i := 0
	if worst != math.MaxInt64 {
		for i < n && times[i]^flip >= worst {
			i++
		}
		if i == n {
			return
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	h := f.heap
	if f.waitExtra && n-i > f.limit-len(h) {
		f.waitExtra = false
	}
	for ; i < n; i++ {
		at := times[i] ^ flip
		switch {
		case len(h) < f.limit:
			// The times become a heap once they are as many as are kept:
			// until then every row is one of the first.
			if h = append(h, at); len(h) == f.limit {
				for j := len(h)/2 - 1; j >= 0; j-- {
					sinkTime(h, j)
				}
			}
		case at < h[0]:
			h[0] = at
			sinkTime(h, 0)
		}
	}
	f.heap = h
	if len(h) == f.limit && !f.waitExtra {
		f.bound.Store(h[0] ^ flip)
	}
}

// sinkTime moves the time at j of a heap whose root is the greatest below
// the greater times under it.
func sinkTime(h []int64, j int) {
	for {
		child := 2*j + 1
		if child >= len(h) {
			return
		}
		if r := child + 1; r < len(h) && h[r] > h[child] {
			child = r
		}
		if h[child] <= h[j] {
			return
		}
		h[j], h[child] = h[child], h[j]
		j = child
	}
}

// kindRank orders values of different kinds: booleans, numbers, strings,
// variants; a string that holds a number ranks with the numbers.
func kindRank(k vec.Kind) int {
	switch k {
	case vec.KindBool:
		return 1
	case vec.KindInt, vec.KindFloat:
		return 2
	case vec.KindString:
		return 3
	case vec.KindVariant:
		return 4
	}

	return 5
}

func order[T int | int64 | float64](a, b T) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}

	return 0
}

// compareValues orders two values that are not null, in the one order of
// every sort, extreme and pick: booleans, false first; then numbers and the
// strings that hold one, by the number, a number before a string of the
// same number and such strings by their bytes; then other strings by their
// bytes; then variants by their bytes. It is a total order.
func compareValues(a, b Value) int {
	if a.Kind == vec.KindInt && b.Kind == vec.KindInt {
		return order(a.Int, b.Int)
	}
	na, nb := a, b
	ra, rb := kindRank(a.Kind), kindRank(b.Kind)
	if a.Kind == vec.KindString {
		if n, ok := numberText(a.Bytes); ok {
			na, ra = n, 2
		}
	}
	if b.Kind == vec.KindString {
		if n, ok := numberText(b.Bytes); ok {
			nb, rb = n, 2
		}
	}
	if ra != rb {
		return order(ra, rb)
	}
	switch ra {
	case 1:
		if a.Bool == b.Bool {
			return 0
		}
		if b.Bool {
			return -1
		}

		return 1
	case 2:
		if c := compareNumbers(na, nb); c != 0 {
			return c
		}
		sa, sb := a.Kind == vec.KindString, b.Kind == vec.KindString
		if sa != sb {
			return order(btoi(sa), btoi(sb))
		}
		if !sa {
			return 0
		}
	}

	return bytes.Compare(a.Bytes, b.Bytes)
}

// compareIntFloat compares an int64 and a float64 by exact mathematical value.
// NaN sorts after every finite value and infinity, so compareIntFloat(i, NaN) == -1.
func compareIntFloat(i int64, f float64) int {
	if f != f {
		return -1
	}
	const limit = 9223372036854775808.0 // 2^63
	if f < -limit {
		return 1
	}
	if f >= limit {
		return -1
	}
	t := math.Trunc(f)
	ti := int64(t)
	if i < ti {
		return -1
	}
	if i > ti {
		return 1
	}
	if f > t {
		return -1
	}
	if f < t {
		return 1
	}

	return 0
}

// compareNumbers orders two numbers; NaN orders after every other number.
func compareNumbers(a, b Value) int {
	switch {
	case a.Kind == vec.KindInt && b.Kind == vec.KindInt:
		return order(a.Int, b.Int)
	case a.Kind == vec.KindInt:
		return compareIntFloat(a.Int, b.Float)
	case b.Kind == vec.KindInt:
		return -compareIntFloat(b.Int, a.Float)
	}
	x, y := a.Float, b.Float
	if x != x || y != y {
		return order(btoi(x != x), btoi(y != y))
	}

	return order(x, y)
}

func btoi(b bool) int {
	if b {
		return 1
	}

	return 0
}

// compareValuesLexical orders two non-null values like compareValues, except
// string values always compare purely by byte order (rank 3) without parsing
// numeric strings as numbers.
func compareValuesLexical(a, b Value) int {
	if a.Kind == vec.KindString && b.Kind == vec.KindString {
		return bytes.Compare(a.Bytes, b.Bytes)
	}
	if a.Kind == vec.KindInt && b.Kind == vec.KindInt {
		return order(a.Int, b.Int)
	}
	ra, rb := kindRank(a.Kind), kindRank(b.Kind)
	if ra != rb {
		return order(ra, rb)
	}
	switch ra {
	case 1:
		if a.Bool == b.Bool {
			return 0
		}
		if b.Bool {
			return -1
		}

		return 1
	case 2:
		return compareNumbers(a, b)
	}

	return bytes.Compare(a.Bytes, b.Bytes)
}

// compareOrdered orders two values by one sort column: nulls at their end,
// then by value in the column's direction.
func compareOrdered(a, b Value, o orderSpec) int {
	an, bn := a.IsNull(), b.IsNull()
	switch {
	case an && bn:
		return 0
	case an != o.nullsFirst && (an || bn):
		return 1
	case an || bn:
		return -1
	}
	var c int
	if o.lexical {
		c = compareValuesLexical(a, b)
	} else {
		c = compareValues(a, b)
	}
	if o.desc {
		return -c
	}

	return c
}

// topK keeps the k rows that sort first, as a heap whose root sorts last.
type topK struct {
	k     int
	order []orderSpec
	rows  [][]Value
	// bound, when set, is the value of the first sort column that no row
	// kept lies beyond, which the rows of other goroutines give as well.
	bound *atomic.Int64
	// rowTop, when set, shares the K-th best numeric lead value across workers.
	rowTop *rowTopState
	// gen and slotGen tag heap slots accepted during the current offer call so
	// rowTop is updated only from rows that moved the local heap.
	gen     uint64
	slotGen []uint64
	pending []topBoundEntry
	// leadSeen and leadNonNum track whether every row stored in t.rows has a
	// non-null, non-numeric string in t.order[0].col, letting heap comparisons
	// compare raw bytes without calling numberText.
	leadSeen   bool
	leadNonNum bool
}

func (t *topK) compare(a, b []Value) int {
	start := 0
	if t.leadNonNum {
		o := t.order[0]
		if c := bytes.Compare(a[o.col].Bytes, b[o.col].Bytes); c != 0 {
			if o.desc {
				return -c
			}

			return c
		}
		start = 1
	}
	for _, o := range t.order[start:] {
		if c := compareOrdered(a[o.col], b[o.col], o); c != 0 {
			return c
		}
	}

	return 0
}

// before reports whether row i of batch sorts before the kept row.
func (t *topK) before(batch []colVec, i int, row []Value) bool {
	return t.beforeFrom(batch, i, row, 0)
}

func (t *topK) beforeFrom(batch []colVec, i int, row []Value, from int) bool {
	for _, o := range t.order[from:] {
		if c := compareOrdered(batch[o.col].value(i), row[o.col], o); c != 0 {
			return c < 0
		}
	}

	return false
}

func (t *topK) offer(batch []colVec, n int, publishRowTop, leadNonNumStr bool) {
	first := t.order[0]
	lead := &batch[first.col]
	hasSecondInt := len(t.order) > 1 && batch[t.order[1].col].kind == vec.KindInt
	var second orderSpec
	var secondLead *colVec
	if hasSecondInt {
		second = t.order[1]
		secondLead = &batch[second.col]
	}
	leadFastStr := (leadNonNumStr || first.lexical) && lead.kind == vec.KindString
	bounded, worst := t.bound != nil && lead.kind == vec.KindInt, int64(0)
	if bounded {
		worst = t.bound.Load()
	}
	var snap *topBoundSnap
	var exactTie bool
	var places []int64
	var snapInt bool
	var snapWorstInt int64
	var snapNonNumStr bool
	var snapWorstBytes []byte
	if t.rowTop != nil && publishRowTop {
		snap = t.rowTop.snap.Load()
		if t.rowTop.plan.placeCol >= 0 {
			exactTie = true
			places = batch[t.rowTop.plan.placeCol].ints
		}
		if snap != nil {
			switch {
			case lead.kind == vec.KindInt && snap.worst.Kind == vec.KindInt:
				snapInt = true
				snapWorstInt = snap.worst.Int
			case leadFastStr && (snap.worstStrNonNum || (first.lexical && snap.worst.Kind == vec.KindString)):
				snapNonNumStr = true
				snapWorstBytes = snap.worst.Bytes
			}
		}
	}
	var rootNonNumStr bool
	var rootBytes []byte
	refreshRoot := func() {
		if leadFastStr && len(t.rows) == t.k && t.rows[0][first.col].Kind == vec.KindString {
			rootBytes = t.rows[0][first.col].Bytes
			rootNonNumStr = first.lexical || t.leadNonNum || !part.IsNumericText(rootBytes)
		} else {
			rootNonNumStr = false
		}
	}
	refreshRoot()
	const maxPending = 256
	changed, overflow := false, false
	var batchGen uint64
	if publishRowTop && t.rowTop != nil {
		t.gen++
		batchGen = t.gen
		t.pending = t.pending[:0]
	}
	for i := 0; i < n; i++ {
		if bounded {
			if v := lead.ints[i]; v != worst && (v > worst) != first.desc {
				continue
			}
		}
		if snap != nil {
			switch {
			case snapInt:
				if v := lead.ints[i]; v != snapWorstInt {
					if (v > snapWorstInt) != first.desc {
						continue
					}
				} else if exactTie && places[i] >= snap.worstPlace {
					continue
				}
			case snapNonNumStr:
				if c := bytes.Compare(lead.bytes(i), snapWorstBytes); c != 0 {
					if (c > 0) != first.desc {
						continue
					}
				} else if exactTie && places[i] >= snap.worstPlace {
					continue
				}
			default:
				pl := int64(0)
				if exactTie {
					pl = places[i]
				}
				if !beatsTopSnap(lead.value(i), pl, snap, first, exactTie) {
					continue
				}
			}
		}
		if len(t.rows) < t.k {
			if !t.leadSeen {
				t.leadSeen, t.leadNonNum = true, leadFastStr
			} else if !leadFastStr {
				t.leadNonNum = false
			}
			row := make([]Value, len(batch))
			for c := range batch {
				copyValue(&row[c], batch[c].value(i))
			}
			t.rows = append(t.rows, row)
			if len(t.slotGen) > 0 || (publishRowTop && t.rowTop != nil) {
				for len(t.slotGen) < len(t.rows)-1 {
					t.slotGen = append(t.slotGen, 0)
				}
				// When exactTie is false, a row tying snap's worst lead value
				// cannot tighten the shared bound; skip pending/publish work.
				canPublish := publishRowTop && t.rowTop != nil &&
					(snap == nil || exactTie || (snapInt && lead.ints[i] != snapWorstInt) || (!snapInt && canImproveSnap(lead.value(i), 0, snap, first, false)))
				if canPublish {
					t.slotGen = append(t.slotGen, batchGen)
					changed = true
					if !overflow {
						if len(t.pending) < maxPending {
							pl := int64(0)
							if exactTie {
								pl = places[i]
							}
							t.pending = append(t.pending, topBoundEntry{val: lead.value(i), place: pl})
						} else {
							overflow = true
						}
					}
				} else {
					t.slotGen = append(t.slotGen, 0)
				}
			}
			t.up(len(t.rows) - 1)
			if len(t.rows) == t.k {
				refreshRoot()
			}

			continue
		}
		root := t.rows[0]
		// Most rows lose against the root on the first sort column (or tie on
		// the first and lose on the second int tie-breaker).
		if lead.kind == vec.KindInt && root[first.col].Kind == vec.KindInt {
			v, r := lead.ints[i], root[first.col].Int
			if v != r {
				if (v > r) != first.desc {
					continue
				}
			} else if hasSecondInt && root[second.col].Kind == vec.KindInt {
				v2, r2 := secondLead.ints[i], root[second.col].Int
				if v2 != r2 {
					if (v2 > r2) != second.desc {
						continue
					}
				} else if !t.beforeFrom(batch, i, root, 2) {
					continue
				}
			} else if !t.beforeFrom(batch, i, root, 1) {
				continue
			}
		} else if rootNonNumStr {
			if c := bytes.Compare(lead.bytes(i), rootBytes); c != 0 {
				if (c > 0) != first.desc {
					continue
				}
			} else if !t.beforeFrom(batch, i, root, 1) {
				continue
			}
		} else if !t.before(batch, i, root) {
			continue
		}
		if !leadFastStr {
			t.leadNonNum = false
		}
		// Capture whether the lead key itself improved before overwriting root:
		// when exactTie is false, replacing root with the same lead value leaves
		// the multiset of top-K lead values unchanged and cannot tighten rowTop.
		leadImproved := true
		if !exactTie && lead.kind == vec.KindInt && root[first.col].Kind == vec.KindInt && lead.ints[i] == root[first.col].Int {
			leadImproved = false
		}
		for c := range batch {
			copyValue(&root[c], batch[c].value(i))
		}
		canPublish := leadImproved && publishRowTop && t.rowTop != nil &&
			(snap == nil || exactTie || (snapInt && lead.ints[i] != snapWorstInt) || (!snapInt && canImproveSnap(lead.value(i), 0, snap, first, false)))
		if canPublish {
			if len(t.slotGen) < len(t.rows) {
				t.slotGen = make([]uint64, len(t.rows))
			}
			t.slotGen[0] = batchGen
			changed = true
			if !overflow {
				if len(t.pending) < maxPending {
					pl := int64(0)
					if exactTie {
						pl = places[i]
					}
					t.pending = append(t.pending, topBoundEntry{val: lead.value(i), place: pl})
				} else {
					overflow = true
				}
			}
		} else if len(t.slotGen) > 0 {
			t.slotGen[0] = 0
		}
		t.down(0)
		refreshRoot()
	}
	if changed && publishRowTop && t.rowTop != nil {
		if !overflow {
			t.rowTop.publishEntries(t.pending)
		} else {
			t.rowTop.publishFromHeap(t.rows, t.slotGen, batchGen)
		}
		clear(t.pending)
		t.pending = t.pending[:0]
	}
}

// offerRow is offer for a row that another topK kept.
func (t *topK) offerRow(row []Value) {
	t.leadSeen, t.leadNonNum = true, false
	if len(t.rows) < t.k {
		t.rows = append(t.rows, row)
		t.up(len(t.rows) - 1)

		return
	}
	if t.compare(row, t.rows[0]) < 0 {
		t.rows[0] = row
		t.down(0)
	}
}

// copyValue stores v in dst, reusing dst's bytes.
func copyValue(dst *Value, v Value) {
	buf := dst.Bytes[:0]
	*dst = v
	dst.Bytes = nil
	if v.Kind == vec.KindString || v.Kind == vec.KindVariant {
		dst.Bytes = append(buf, v.Bytes...)
		if dst.Bytes == nil {
			dst.Bytes = []byte{}
		}
	}
}

func (t *topK) up(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if t.compare(t.rows[i], t.rows[parent]) <= 0 {
			return
		}
		t.rows[i], t.rows[parent] = t.rows[parent], t.rows[i]
		if len(t.slotGen) > 0 {
			t.slotGen[i], t.slotGen[parent] = t.slotGen[parent], t.slotGen[i]
		}
		i = parent
	}
}

func (t *topK) down(i int) {
	for {
		child := 2*i + 1
		if child >= len(t.rows) {
			return
		}
		if r := child + 1; r < len(t.rows) && t.compare(t.rows[r], t.rows[child]) > 0 {
			child = r
		}
		if t.compare(t.rows[child], t.rows[i]) <= 0 {
			return
		}
		t.rows[i], t.rows[child] = t.rows[child], t.rows[i]
		if len(t.slotGen) > 0 {
			t.slotGen[i], t.slotGen[child] = t.slotGen[child], t.slotGen[i]
		}
		i = child
	}
}

// columns turns the rows that gather returned into the columns of the
// result.
// gather returns the rows of the result that the sinks hold, in the plan's
// order and within its limit.
func gather(ctx context.Context, q *query, sinks []*sink, budget *mem.Budget, op string) ([]colVec, int, error) {
	acct := mem.NewAccount(budget, op)
	defer acct.ReleaseAll()
	numCols := len(q.names)
	if q.postAfterTop {
		numCols = len(q.agg.names)
	}
	out := make([]colVec, numCols)
	anyExtSort := false
	var store spill.Store
	queryID := "q"
	var execRef *execution
	for _, s := range sinks {
		if s.sp == nil {
			continue
		}
		if s.sp.extSort != nil {
			anyExtSort = true
		}
		if store == nil && s.sp.store != nil {
			store = s.sp.store
			queryID = s.sp.queryID
			execRef = s.sp.x
		}
	}
	if anyExtSort && len(q.order) > 0 && q.limit == 0 {
		out, err := gatherExtSort(ctx, q, sinks, budget, store, queryID, execRef, &acct)
		if err != nil {
			return nil, 0, err
		}
		n := 0
		if len(out) > 0 {
			n = out[0].len()
		}
		return out, n, nil
	}
	switch {
	case q.limit > 0 && len(q.order) > 0:
		top := topK{k: q.limit, order: q.ranked}
		for _, s := range sinks {
			for i, row := range s.top.rows {
				if i&1023 == 0 && ctx != nil && ctx.Err() != nil {
					return nil, 0, budget.Check(ctx.Err())
				}
				top.offerRow(row)
			}
		}
		if err := querysort.Sort(ctx, top.rows, top.compare); err != nil {
			return nil, 0, budget.Check(err)
		}
		for i, row := range top.rows {
			if i&1023 == 0 && ctx != nil && ctx.Err() != nil {
				return nil, 0, budget.Check(ctx.Err())
			}
			for c := range out {
				out[c].appendValue(row[c])
			}
		}
		if err := acct.Set(colVecsHeld(out)); err != nil {
			return nil, 0, err
		}
	case len(sinks) == 1 && len(q.order) == 0:
		out = sinks[0].cols
	default:
		if need := estimateMergedBytes(len(out), sinks); need > 0 {
			if err := acct.ReserveNow(need); err != nil {
				return nil, 0, err
			}
		}
		reserveAll(out, sinks)
		for _, s := range sinks {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return nil, 0, budget.Check(err)
				}
			}
			for c := range out {
				if ctx != nil && ctx.Err() != nil {
					return nil, 0, budget.Check(ctx.Err())
				}
				out[c].appendAll(&s.cols[c])
			}
		}
		if err := acct.SetNow(colVecsHeld(out)); err != nil {
			return nil, 0, err
		}
	}
	if len(q.order) > 0 && q.limit == 0 {
		var err error
		if out, err = sorted(ctx, q, out, &acct, budget, store, queryID, execRef); err != nil {
			return nil, 0, err
		}
	}
	n := 0
	if len(out) > 0 {
		n = out[0].len()
	}
	if q.limit > 0 && n > q.limit {
		n = q.limit
		for c := range out {
			out[c].truncate(n)
		}
	}

	return out, n, nil
}

func colVecsHeld(cols []colVec) int64 {
	var n int64
	for i := range cols {
		n += int64(cols[i].held())
	}

	return n
}

func estimateMergedBytes(cols int, sinks []*sink) int64 {
	var total int64
	for c := 0; c < cols; c++ {
		var rows, strBytes int64
		var hasInts, hasFloats, hasStrs bool
		for _, s := range sinks {
			sc := &s.cols[c]
			rows += int64(sc.len())
			strBytes += int64(len(sc.data))
			hasInts = hasInts || len(sc.ints) != 0
			hasFloats = hasFloats || len(sc.floats) != 0
			hasStrs = hasStrs || len(sc.ends) != 0
		}
		total += rows
		if hasInts {
			total += 8 * rows
		}
		if hasFloats {
			total += 8 * rows
		}
		if hasStrs {
			total += 4*(rows+1) + strBytes
		}
	}

	return total
}

func gatherExtSort(ctx context.Context, q *query, sinks []*sink, budget *mem.Budget, store spill.Store, queryID string, x *execution, acct *mem.Account) ([]colVec, error) {
	merged := spill.NewExtSorter(spill.ExtSorterConfig{
		Store:   store,
		QueryID: queryID,
		Budget:  budget,
	})
	defer merged.Close()

	var keyBuf, payBuf []byte
	for _, s := range sinks {
		if s.sp != nil && s.sp.extSort != nil {
			if err := merged.AdoptFrom(s.sp.extSort); err != nil {
				return nil, err
			}
			_ = s.sp.extSort.Close()
			s.sp.extSort = nil
		}
		if len(s.cols) > 0 && s.cols[0].len() > 0 {
			n := s.cols[0].len()
			for i := range n {
				if i&1023 == 0 && ctx != nil && ctx.Err() != nil {
					return nil, budget.Check(ctx.Err())
				}
				keyBuf = appendOrderKey(keyBuf[:0], q, s.cols, i)
				payBuf = encodeColVecRow(payBuf[:0], s.cols, i)
				if err := merged.Add(keyBuf, payBuf); err != nil {
					return nil, err
				}
			}
			for c := range s.cols {
				s.cols[c] = colVec{}
			}
			_ = s.acct.SetNow(0)
		}
	}
	reader, err := merged.Finish(ctx)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	if x != nil && budget != nil {
		if sp := budget.SpilledBytes(); sp > x.spilledBytes.Load() {
			x.spilledBytes.Store(sp)
		}
	}
	numCols := len(q.names)
	if q.postAfterTop {
		numCols = len(q.agg.names)
	}
	out := make([]colVec, numCols)
	rows := 0
	for {
		if rows&1023 == 0 {
			if ctx != nil && ctx.Err() != nil {
				return nil, budget.Check(ctx.Err())
			}
			if err := acct.Set(colVecsHeld(out)); err != nil {
				return nil, err
			}
		}
		_, payload, ok, err := reader.Next()
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		decodeColVecRow(payload, out)
		rows++
	}
	if err := acct.SetNow(colVecsHeld(out)); err != nil {
		return nil, err
	}
	return out, nil
}

// sorted returns the rows of cols in the query's order using 8-byte inline
// radix prefix sort in memory, or external .lxsp merge sort when working
// memory approaches SoftLimit().
func sorted(ctx context.Context, q *query, cols []colVec, acct *mem.Account, budget *mem.Budget, store spill.Store, queryID string, x *execution) ([]colVec, error) {
	n := cols[0].len()
	if n <= 1 {
		return cols, nil
	}
	entryBytes := int64(n) * int64(unsafe.Sizeof(spill.SortEntry{}))
	copyBytes := colVecsHeld(cols)

	// External sort path when spilling is configured and sorting in place would
	// push past SoftLimit().
	if store != nil && budget != nil && (budget.ShouldSpill() || (budget.SoftLimit() > 0 && entryBytes+copyBytes >= budget.SoftLimit())) {
		sorter := spill.NewExtSorter(spill.ExtSorterConfig{
			Store:   store,
			QueryID: queryID,
			Budget:  budget,
		})
		defer sorter.Close()
		var keyBuf, payBuf []byte
		for i := range n {
			if i&1023 == 0 && ctx != nil && ctx.Err() != nil {
				return nil, budget.Check(ctx.Err())
			}
			keyBuf = appendOrderKey(keyBuf[:0], q, cols, i)
			payBuf = encodeColVecRow(payBuf[:0], cols, i)
			if err := sorter.Add(keyBuf, payBuf); err != nil {
				return nil, err
			}
		}
		// Release unsorted source columns before materializing sorted output.
		for c := range cols {
			cols[c] = colVec{}
		}
		_ = acct.SetNow(0)
		reader, err := sorter.Finish(ctx)
		if err != nil {
			return nil, err
		}
		defer reader.Close()
		if x != nil {
			if sp := budget.SpilledBytes(); sp > x.spilledBytes.Load() {
				x.spilledBytes.Store(sp)
			}
		}
		out := make([]colVec, len(cols))
		for row := 0; ; row++ {
			if row&1023 == 0 {
				if ctx != nil && ctx.Err() != nil {
					return nil, budget.Check(ctx.Err())
				}
				if err := acct.Set(colVecsHeld(out)); err != nil {
					return nil, err
				}
			}
			_, payload, ok, err := reader.Next()
			if err != nil {
				return nil, err
			}
			if !ok {
				break
			}
			decodeColVecRow(payload, out)
		}
		if err := acct.SetNow(colVecsHeld(out)); err != nil {
			return nil, err
		}
		return out, nil
	}

	// Fast in-RAM path: encode memcomparable keys once and radix-sort 8-byte
	// inline prefixes (zero virtual compareOrdered dispatch per comparison).
	if err := acct.ReserveNow(entryBytes + copyBytes); err != nil {
		return nil, err
	}
	keyArenaCharged := int64(0)
	defer func() {
		acct.Release(entryBytes + keyArenaCharged)
	}()
	entries := make([]spill.SortEntry, n)
	keyArena := make([]byte, 0, n*16)
	for i := range n {
		if i&4095 == 0 {
			if ctx != nil && ctx.Err() != nil {
				return nil, budget.Check(ctx.Err())
			}
			if kc := int64(cap(keyArena)); kc > keyArenaCharged {
				if err := acct.Add(kc - keyArenaCharged); err != nil {
					return nil, err
				}
				keyArenaCharged = kc
			}
		}
		off := len(keyArena)
		keyArena = appendOrderKey(keyArena, q, cols, i)
		key := keyArena[off:]
		entries[i] = spill.SortEntry{
			Prefix: spill.SortKeyPrefix(key),
			KeyOff: uint32(off),
			KeyLen: uint32(len(key)),
			RowIdx: uint32(i),
		}
	}
	spill.SortEntries(entries, keyArena)
	out := make([]colVec, len(cols))
	for c := range cols {
		for at, e := range entries {
			if at&4095 == 0 && ctx != nil && ctx.Err() != nil {
				return nil, budget.Check(ctx.Err())
			}
			out[c].appendFrom(&cols[c], int(e.RowIdx))
		}
	}

	return out, nil
}
