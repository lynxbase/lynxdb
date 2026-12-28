package exec

import (
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/querysort"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// dedupProbeMin is the minimum number of best-time rows probed first in the
// initial block of a time-ordered dedup scan.
const dedupProbeMin = 256

// dedupPlan holds the compiled state of a time-ordered or snapshot-ordered Dedup.
type dedupPlan struct {
	keys       []*sexpr
	count      int
	limit      int
	unbounded  bool
	byLoc      bool
	keepNull   bool
	nullGroups bool
	latest     bool
	timePath   int
	plainCols  bool
	// skipBySortKey is set when Count == 1 and the scan filter only tests
	// key presence and row time within [skipLo, skipHi], allowing interior
	// blocks of an ordered part whose entire sort key matches keys to be
	// skipped.
	skipBySortKey  bool
	skipLo, skipHi int64
}

func (q *query) planDedup(filter *Expr, d *Dedup) error {
	if q.agg != nil {
		return unsupported("dedup on a sort with an aggregate")
	}
	if d.Count < 1 || len(d.Keys) == 0 {
		return unsupported("dedup needs positive count and keys")
	}
	byLoc := len(q.order) == 0
	timePath := -1
	if !byLoc {
		if len(q.order) != 1 || q.byTime == 0 {
			return unsupported("dedup needs a time-ordered sort or no sort")
		}
		timeExpr := q.rowExprs[q.timeCol]
		if timeExpr.op != OpColumn || timeExpr.kind != vec.KindInt {
			return unsupported("dedup needs an integer _time sort column")
		}
		timePath = timeExpr.path
	}
	keys := make([]*sexpr, len(d.Keys))
	plain := true
	for i, k := range d.Keys {
		ke, err := q.scanExpr(k, 0, true)
		if err != nil {
			return err
		}
		if ke.op == OpColumn && ke.kind == KindAny {
			ke.kinds |= nullBit
		}
		if ke.op != OpColumn || len(ke.members) != 0 {
			plain = false
		}
		keys[i] = ke
	}
	count := d.Count
	if q.limit > 0 {
		count = min(count, q.limit)
	}
	p := &dedupPlan{
		keys:       keys,
		count:      count,
		limit:      q.limit,
		unbounded:  q.limit == 0,
		byLoc:      byLoc,
		keepNull:   d.KeepNull,
		nullGroups: d.NullGroups,
		latest:     !byLoc && q.byTime < 0,
		timePath:   timePath,
		plainCols:  plain,
	}
	if !byLoc && plain && d.Count == 1 && !d.KeepNull && !d.NullGroups {
		if ok, lo, hi := onlyKeyPresentAndTime(filter, keys, q.paths); ok {
			p.skipBySortKey, p.skipLo, p.skipHi = true, lo, hi
		}
	}
	q.places = true
	q.dedup = p

	return nil
}

// firstRowSkipPlan describes when an aggregate of FirstRow picks alone can
// skip interior blocks of a key run in an ordered part.
type firstRowSkipPlan struct {
	lo, hi int64
}

func (q *query) planFirstRowSkip(filter *Expr) *firstRowSkipPlan {
	ap := q.agg
	if ap == nil || len(ap.keys) == 0 || len(ap.outs) == 0 || q.having != nil || q.ordered != nil || q.snap == nil {
		return nil
	}
	matchedPart := false
	for _, h := range q.snap.Parts() {
		if h.MetaOrdered() && h.MetaNumBlocks() > 1 {
			if _, ok := matchSortKeyPrefix(ap.keys, q.paths, h.MetaSortKey()); ok {
				matchedPart = true

				break
			}
		}
	}
	if !matchedPart {
		return nil
	}
	for _, out := range ap.outs {
		if out.fn != FirstRow {
			return nil
		}
	}
	for _, k := range ap.keys {
		if k.op != OpColumn || len(k.members) != 0 || (k.kind != KindAny && k.kind != vec.KindString && k.kind != vec.KindInt && k.kind != vec.KindBool && k.kind != vec.KindVariant) {
			return nil
		}
	}
	ok, lo, hi := onlyKeyPresentAndTime(filter, ap.keys, q.paths)
	if !ok {
		return nil
	}

	return &firstRowSkipPlan{lo: lo, hi: hi}
}

// onlyKeyPresentAndTime reports whether filter consists solely of non-null
// checks on columns among keys and time bounds on _time.
func onlyKeyPresentAndTime(filter *Expr, keys []*sexpr, paths []string) (ok bool, lo, hi int64) {
	lo, hi = math.MinInt64, math.MaxInt64
	if filter == nil {
		return true, lo, hi
	}
	isKeyCol := func(e *Expr) bool {
		if e == nil || e.Op != OpColumn {
			return false
		}
		for _, k := range keys {
			if k.op == OpColumn && paths[k.path] == e.Path && k.kind == e.Kind {
				return true
			}
		}

		return false
	}
	isPresentCheck := func(c *Expr) bool {
		if c.Op != OpNot || len(c.Args) != 1 {
			return false
		}
		a := c.Args[0]
		if a.Op == OpIsNull || a.Op == OpIsMissing {
			return isKeyCol(a.Args[0])
		}
		if a.Op == OpOr && len(a.Args) == 2 {
			x, y := a.Args[0], a.Args[1]
			if x.Op == OpIsNull && y.Op == OpIsMissing && len(x.Args) == 1 && len(y.Args) == 1 &&
				x.Args[0] != nil && y.Args[0] != nil &&
				x.Args[0].Op == OpColumn && y.Args[0].Op == OpColumn &&
				x.Args[0].Path == y.Args[0].Path && x.Args[0].Kind == y.Args[0].Kind {
				return isKeyCol(x.Args[0])
			}
		}

		return false
	}
	for _, c := range conjuncts(filter, nil) {
		if isPresentCheck(c) {
			continue
		}
		switch c.Op {
		case OpEq, OpLt, OpLe, OpGt, OpGe:
			col, lit, op, ok := columnLiteral(c)
			if ok && lit.Kind == vec.KindInt && col.Path == part.TimePath && (col.Kind == vec.KindInt || col.Kind == KindAny) {
				bLo, bHi := timeBound(op, lit.Int)
				lo, hi = max(lo, bLo), min(hi, bHi)

				continue
			}
		}

		return false, 0, 0
	}

	return lo <= hi, lo, hi
}

// matchSortKeyPrefix reports whether keys form a permutation of the first
// len(keys) columns of sortKey, each reading either KindAny or a non-float
// scalar kind.
func matchSortKeyPrefix(keys []*sexpr, paths, sortKey []string) (depth int, ok bool) {
	depth = len(keys)
	if depth == 0 || depth > len(sortKey) {
		return 0, false
	}
	var seen uint64
	if depth > 64 {
		return 0, false
	}
	for _, k := range keys {
		if k.op != OpColumn || len(k.members) != 0 || k.kind == vec.KindFloat || k.kind == vec.KindNull {
			return 0, false
		}
		pos := -1
		name := paths[k.path]
		for i := 0; i < depth; i++ {
			if sortKey[i] == name {
				pos = i

				break
			}
		}
		if pos < 0 || seen&(uint64(1)<<uint(pos)) != 0 {
			return 0, false
		}
		seen |= uint64(1) << uint(pos)
	}

	return depth, true
}

// validSortKeyKinds reports whether columns 0..depth-1 of key hold non-null,
// non-float values that match keys' declared kinds.
func validSortKeyKinds(key []byte, depth int, keys []*sexpr, paths, sortKey []string) bool {
	for c := 0; c < depth; c++ {
		kind := part.KeyKind(key, c)
		if kind == 0 || kind == vec.KindNull || kind == vec.KindFloat {
			return false
		}
		for _, k := range keys {
			if paths[k.path] == sortKey[c] && k.kind != KindAny && k.kind != kind {
				return false
			}
		}
	}

	return true
}

// skipKeyBoundary reports whether block i of p is dominated by an adjacent
// block of the same sort-key run.
func (x *execution) skipKeyBoundary(p *part.Part, i int) bool {
	first, _ := p.KeyRange()
	if first == nil {
		return false
	}
	sortKey := p.SortKey()
	q := x.q
	if q.firstRowSkip != nil {
		if i == 0 {
			return false
		}
		depth, ok := matchSortKeyPrefix(q.agg.keys, q.paths, sortKey)
		if !ok || p.KeyShared(i) < depth || p.KeyRuns(i, depth) != 1 {
			return false
		}
		if !validSortKeyKinds(p.FirstKey(i), depth, q.agg.keys, q.paths, sortKey) {
			return false
		}
		rows, minT, maxT := p.BlockStats(i - 1)
		if rows <= 0 || minT < q.firstRowSkip.lo || maxT > q.firstRowSkip.hi {
			return false
		}
		x.skippedByKey.Add(1)

		return true
	}
	if q.dedup != nil && q.dedup.skipBySortKey {
		dp := q.dedup
		if len(dp.keys) != len(sortKey) {
			return false
		}
		depth, ok := matchSortKeyPrefix(dp.keys, q.paths, sortKey)
		if !ok {
			return false
		}
		if !dp.latest {
			if i == 0 || p.KeyShared(i) < depth || p.KeyRuns(i, depth) != 1 {
				return false
			}
			if !validSortKeyKinds(p.FirstKey(i), depth, dp.keys, q.paths, sortKey) {
				return false
			}
			rows, minT, maxT := p.BlockStats(i - 1)
			if rows <= 0 || minT < dp.skipLo || maxT > dp.skipHi {
				return false
			}
			x.skippedByKey.Add(1)

			return true
		}
		// Latest-first on an ordered part whose entire sort key equals the
		// dedup keys: within one key run, timestamps are non-decreasing across
		// blocks. Ties on equal _time break by smaller snapshot location, so
		// block i+1 dominates block i only when its latest row is strictly newer.
		if i+1 >= p.NumBlocks() || p.KeyRuns(i, depth) != 1 || p.KeyShared(i+1) < depth || p.KeyRuns(i+1, depth) != 1 {
			return false
		}
		if !validSortKeyKinds(p.FirstKey(i), depth, dp.keys, q.paths, sortKey) {
			return false
		}
		_, _, curMax := p.BlockStats(i)
		nextRows, nextMin, nextMax := p.BlockStats(i + 1)
		if nextRows <= 0 || nextMin < dp.skipLo || nextMax > dp.skipHi || nextMax <= curMax {
			return false
		}
		x.skippedByKey.Add(1)

		return true
	}

	return false
}

// dedupBefore reports whether (u1, loc1) precedes (u2, loc2), where
// u = time ^ flip orders earlier winners smaller and loc breaks ties by
// earlier snapshot position.
func dedupBefore(u1, loc1, u2, loc2 int64) bool {
	return u1 < u2 || (u1 == u2 && loc1 < loc2)
}

type dedupRow struct {
	u    int64
	loc  int64
	key  int32
	slot int32
}

type dedupKeySlot struct {
	u   int64
	loc int64
	pos int32
}

// dedupScan maintains the bounded global top-limit winners across scan
// workers and drives ScanOptions.Bound.
type dedupScan struct {
	plan   *dedupPlan
	flip   int64
	bound  atomic.Int64
	full   atomic.Bool
	probed atomic.Bool

	mu       sync.Mutex
	arena    *mem.Arena
	table    *vec.ByteTable
	acct     mem.Account
	heap     []dedupRow
	keyU     []int64
	keyLoc   []int64
	keyPos   []int32
	keySlots [][]dedupKeySlot
}

func newDedupScan(plan *dedupPlan, budget *mem.Budget, op string) *dedupScan {
	a := mem.NewArenaWithBudget(budget, op)
	d := &dedupScan{
		plan:  plan,
		arena: a,
		table: vec.NewByteTable(a),
		acct:  mem.NewAccount(budget, op),
		heap:  make([]dedupRow, 0, min(plan.limit, 1024)),
	}
	if plan.latest {
		d.flip = -1
	}
	d.bound.Store(math.MaxInt64 ^ d.flip)

	return d
}

func (d *dedupScan) release() {
	d.table.Release()
	d.arena.Free()
	d.acct.ReleaseAll()
}

func (d *dedupScan) heldNonArenaLocked() int {
	n := d.table.Retained() +
		int(unsafe.Sizeof(dedupRow{}))*cap(d.heap) +
		8*cap(d.keyU) + 8*cap(d.keyLoc) + 4*cap(d.keyPos) +
		int(unsafe.Sizeof([]dedupKeySlot(nil)))*cap(d.keySlots)
	for _, ks := range d.keySlots {
		n += int(unsafe.Sizeof(dedupKeySlot{})) * cap(ks)
	}

	return n
}

func (d *dedupScan) held() int {
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.arena.Size() + d.heldNonArenaLocked()
}

func (d *dedupScan) kept() int {
	d.mu.Lock()
	defer d.mu.Unlock()

	return len(d.heap)
}

func (d *dedupScan) publishBoundLocked() {
	if len(d.heap) < d.plan.limit {
		return
	}
	d.bound.Store(d.heap[0].u ^ d.flip)
	d.full.Store(true)
}

func (d *dedupScan) offerLocked(key []byte, h uint64, nullKey bool, u, loc int64) {
	limit := d.plan.limit
	if len(d.heap) == limit && !dedupBefore(u, loc, d.heap[0].u, d.heap[0].loc) {
		return
	}
	if nullKey {
		d.insertGlobalLocked(dedupRow{u: u, loc: loc, key: -1, slot: -1})

		return
	}
	id := d.table.IDHashed(key, h)
	if d.plan.count == 1 {
		if id == len(d.keyU) {
			d.keyU = append(d.keyU, u)
			d.keyLoc = append(d.keyLoc, loc)
			d.keyPos = append(d.keyPos, -1)
			d.insertGlobalLocked(dedupRow{u: u, loc: loc, key: int32(id)})

			return
		}
		if !dedupBefore(u, loc, d.keyU[id], d.keyLoc[id]) {
			return
		}
		d.keyU[id], d.keyLoc[id] = u, loc
		if pos := d.keyPos[id]; pos >= 0 {
			d.heap[pos].u, d.heap[pos].loc = u, loc
			d.heapDown(int(pos))
		} else {
			d.insertGlobalLocked(dedupRow{u: u, loc: loc, key: int32(id)})
		}

		return
	}

	if id == len(d.keySlots) {
		d.keySlots = append(d.keySlots, nil)
	}
	ks := d.keySlots[id]
	if len(ks) < d.plan.count {
		ks = append(ks, dedupKeySlot{u: u, loc: loc, pos: -1})
		d.keySlots[id] = ks
		s := d.keySlotUp(id, len(ks)-1)
		d.insertGlobalLocked(dedupRow{u: u, loc: loc, key: int32(id), slot: int32(s)})

		return
	}
	if !dedupBefore(u, loc, ks[0].u, ks[0].loc) {
		return
	}
	if oldPos := ks[0].pos; oldPos >= 0 {
		ks[0].u, ks[0].loc = u, loc
		d.heap[oldPos].u, d.heap[oldPos].loc = u, loc
		d.keySlotDown(id, 0)
		d.heapDown(int(oldPos))
	} else {
		ks[0] = dedupKeySlot{u: u, loc: loc, pos: -1}
		s := d.keySlotDown(id, 0)
		d.insertGlobalLocked(dedupRow{u: u, loc: loc, key: int32(id), slot: int32(s)})
	}
}

func (d *dedupScan) insertGlobalLocked(row dedupRow) {
	if len(d.heap) < d.plan.limit {
		pos := len(d.heap)
		d.heap = append(d.heap, row)
		d.setKeyPos(row, int32(pos))
		d.heapUp(pos)

		return
	}
	d.setKeyPos(d.heap[0], -1)
	d.heap[0] = row
	d.setKeyPos(row, 0)
	d.heapDown(0)
}

func (d *dedupScan) setKeyPos(row dedupRow, pos int32) {
	if row.key < 0 {
		return
	}
	if d.plan.count == 1 {
		d.keyPos[row.key] = pos
	} else {
		d.keySlots[row.key][row.slot].pos = pos
	}
}

func (d *dedupScan) heapSwap(i, j int) {
	d.heap[i], d.heap[j] = d.heap[j], d.heap[i]
	d.setKeyPos(d.heap[i], int32(i))
	d.setKeyPos(d.heap[j], int32(j))
}

func (d *dedupScan) heapUp(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if !dedupBefore(d.heap[parent].u, d.heap[parent].loc, d.heap[i].u, d.heap[i].loc) {
			return
		}
		d.heapSwap(i, parent)
		i = parent
	}
}

func (d *dedupScan) heapDown(i int) {
	n := len(d.heap)
	for {
		child := 2*i + 1
		if child >= n {
			return
		}
		if r := child + 1; r < n && dedupBefore(d.heap[child].u, d.heap[child].loc, d.heap[r].u, d.heap[r].loc) {
			child = r
		}
		if !dedupBefore(d.heap[i].u, d.heap[i].loc, d.heap[child].u, d.heap[child].loc) {
			return
		}
		d.heapSwap(i, child)
		i = child
	}
}

func (d *dedupScan) keySlotSwap(id, i, j int) {
	ks := d.keySlots[id]
	ks[i], ks[j] = ks[j], ks[i]
	if p := ks[i].pos; p >= 0 {
		d.heap[p].slot = int32(i)
	}
	if p := ks[j].pos; p >= 0 {
		d.heap[p].slot = int32(j)
	}
}

func (d *dedupScan) keySlotUp(id, i int) int {
	ks := d.keySlots[id]
	for i > 0 {
		parent := (i - 1) / 2
		if !dedupBefore(ks[parent].u, ks[parent].loc, ks[i].u, ks[i].loc) {
			return i
		}
		d.keySlotSwap(id, i, parent)
		i = parent
	}

	return i
}

func (d *dedupScan) keySlotDown(id, i int) int {
	ks := d.keySlots[id]
	n := len(ks)
	for {
		child := 2*i + 1
		if child >= n {
			return i
		}
		if r := child + 1; r < n && dedupBefore(ks[child].u, ks[child].loc, ks[r].u, ks[r].loc) {
			child = r
		}
		if !dedupBefore(ks[i].u, ks[i].loc, ks[child].u, ks[child].loc) {
			return i
		}
		d.keySlotSwap(id, i, child)
		i = child
	}
}

type dedupProbeItem struct {
	u int64
	r uint32
}

type dedupCand struct {
	u       int64
	loc     int64
	hash    uint64
	off     uint32
	end     uint32
	nullKey bool
}

// dedupLocal holds lock-free per-worker state for unbounded dedup plans.
type dedupLocal struct {
	arena    *mem.Arena
	table    *vec.ByteTable
	acct     mem.Account
	keyU     []int64
	keyLoc   []int64
	keySlots [][]dedupKeySlot
	nullRows []dedupRow
}

func (l *dedupLocal) ensure(budget *mem.Budget, op string) {
	if l.table != nil {
		return
	}
	l.arena = mem.NewArenaWithBudget(budget, op)
	l.table = vec.NewByteTable(l.arena)
	l.acct.Init(budget, op)
}

func (l *dedupLocal) release() {
	if l.table != nil {
		l.table.Release()
		l.table = nil
	}
	if l.arena != nil {
		l.arena.Free()
		l.arena = nil
	}
	l.keyU = nil
	l.keyLoc = nil
	l.keySlots = nil
	l.nullRows = nil
	l.acct.ReleaseAll()
}

func (l *dedupLocal) heldNonArena() int {
	if l.table == nil {
		return 0
	}
	n := l.table.Retained() +
		8*cap(l.keyU) + 8*cap(l.keyLoc) +
		int(unsafe.Sizeof([]dedupKeySlot(nil)))*cap(l.keySlots) +
		int(unsafe.Sizeof(dedupRow{}))*cap(l.nullRows)
	for _, ks := range l.keySlots {
		n += int(unsafe.Sizeof(dedupKeySlot{})) * cap(ks)
	}

	return n
}

func (l *dedupLocal) held() int {
	n := l.heldNonArena()
	if l.arena != nil {
		n += l.arena.Size()
	}

	return n
}

func (l *dedupLocal) offer(count int, key []byte, h uint64, nullKey bool, u, loc int64) {
	if nullKey {
		l.nullRows = append(l.nullRows, dedupRow{u: u, loc: loc, key: -1, slot: -1})

		return
	}
	id := l.table.IDHashed(key, h)
	if count == 1 {
		if id == len(l.keyU) {
			l.keyU = append(l.keyU, u)
			l.keyLoc = append(l.keyLoc, loc)

			return
		}
		if dedupBefore(u, loc, l.keyU[id], l.keyLoc[id]) {
			l.keyU[id], l.keyLoc[id] = u, loc
		}

		return
	}
	if id == len(l.keySlots) {
		l.keySlots = append(l.keySlots, nil)
	}
	ks := l.keySlots[id]
	if len(ks) < count {
		ks = append(ks, dedupKeySlot{u: u, loc: loc, pos: -1})
		l.keySlots[id] = ks
		localSlotUp(ks, len(ks)-1)

		return
	}
	if !dedupBefore(u, loc, ks[0].u, ks[0].loc) {
		return
	}
	ks[0] = dedupKeySlot{u: u, loc: loc, pos: -1}
	localSlotDown(ks, 0)
}

func localSlotUp(ks []dedupKeySlot, i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if !dedupBefore(ks[parent].u, ks[parent].loc, ks[i].u, ks[i].loc) {
			return
		}
		ks[i], ks[parent] = ks[parent], ks[i]
		i = parent
	}
}

func localSlotDown(ks []dedupKeySlot, i int) {
	n := len(ks)
	for {
		child := 2*i + 1
		if child >= n {
			return
		}
		if r := child + 1; r < n && dedupBefore(ks[child].u, ks[child].loc, ks[r].u, ks[r].loc) {
			child = r
		}
		if !dedupBefore(ks[i].u, ks[i].loc, ks[child].u, ks[child].loc) {
			return
		}
		ks[i], ks[child] = ks[child], ks[i]
		i = child
	}
}

var dedupScratchPool = mem.Pool[dedupWorkerScratch]{Reset: func(s *dedupWorkerScratch) bool {
	s.release()
	return s.held() <= poolScratchCap
}}

// dedupWorkerScratch holds reusable per-worker buffers for dedupBlock.
type dedupWorkerScratch struct {
	rows      []uint32
	rem       []uint32
	probeRows []uint32
	probeHeap []dedupProbeItem
	cands     []dedupCand
	keyBytes  []byte
	cols      []vec.Column
	colUsed   []bool
	opers     []operand
	codeBestU []int64
	codeBestR []uint32
	codeCnt   []uint16
	codeSlotU []int64
	codeSlotR []uint32
	seenCodes []uint32
	local     dedupLocal
}

func (s *dedupWorkerScratch) empty() {
	s.rows = s.rows[:0]
	s.rem = s.rem[:0]
	s.probeRows = s.probeRows[:0]
	s.probeHeap = s.probeHeap[:0]
	s.cands = s.cands[:0]
	s.keyBytes = s.keyBytes[:0]
	clear(s.colUsed)
	s.opers = s.opers[:0]
	s.codeBestU = s.codeBestU[:0]
	s.codeBestR = s.codeBestR[:0]
	s.codeCnt = s.codeCnt[:0]
	s.codeSlotU = s.codeSlotU[:0]
	s.codeSlotR = s.codeSlotR[:0]
	s.seenCodes = s.seenCodes[:0]
}

func (s *dedupWorkerScratch) release() {
	clear(s.opers[:cap(s.opers)])
	s.local.release()
}

func (s *dedupWorkerScratch) held() int {
	n := 4*used(s.rows) + 4*used(s.rem) + 4*used(s.probeRows) +
		int(unsafe.Sizeof(dedupProbeItem{}))*used(s.probeHeap) +
		int(unsafe.Sizeof(dedupCand{}))*used(s.cands) +
		used(s.keyBytes) +
		8*used(s.codeBestU) + 4*used(s.codeBestR) +
		2*used(s.codeCnt) + 8*used(s.codeSlotU) + 4*used(s.codeSlotR) +
		4*used(s.seenCodes) + s.local.held()
	for i := range s.cols {
		if i < len(s.colUsed) && s.colUsed[i] {
			n += s.cols[i].Retained()
		}
	}

	return n
}

func appendDedupKeyPart(dst []byte, v Value, last bool) []byte {
	switch v.Kind {
	case vec.KindBool:
		return appendKeyBool(dst, v.Bool)
	case vec.KindInt:
		return appendKeyInt(dst, v.Int)
	case vec.KindFloat:
		return appendKeyFloat(dst, v.Float)
	case vec.KindString, vec.KindVariant:
		return appendKeyBytes(dst, bytesTag(v.Kind), v.Bytes, last)
	}

	return append(dst, tagNull)
}

func probeSinkDown(h []dedupProbeItem, i int) {
	n := len(h)
	for {
		child := 2*i + 1
		if child >= n {
			return
		}
		if r := child + 1; r < n && dedupBefore(h[child].u, int64(h[child].r), h[r].u, int64(h[r].r)) {
			child = r
		}
		if !dedupBefore(h[i].u, int64(h[i].r), h[child].u, int64(h[child].r)) {
			return
		}
		h[i], h[child] = h[child], h[i]
		i = child
	}
}

func (d *dedupScan) offerCands(w *worker, s *dedupWorkerScratch) error {
	if len(s.cands) == 0 {
		return nil
	}
	if d.plan.unbounded {
		s.local.ensure(w.x.budget, w.x.op)
		count := d.plan.count
		for _, c := range s.cands {
			var key []byte
			if !c.nullKey {
				key = s.keyBytes[c.off:c.end]
			}
			s.local.offer(count, key, c.hash, c.nullKey, c.u, c.loc)
		}

		return s.local.acct.Set(int64(s.local.heldNonArena()))
	}
	_, _, err := d.offerBatch(s)
	return err
}

// offerBatch returns the worst retained row when the heap is full.
func (d *dedupScan) offerBatch(s *dedupWorkerScratch) (dedupRow, bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, c := range s.cands {
		var key []byte
		if !c.nullKey {
			key = s.keyBytes[c.off:c.end]
		}
		d.offerLocked(key, c.hash, c.nullKey, c.u, c.loc)
	}
	d.publishBoundLocked()
	err := d.acct.Set(int64(d.heldNonArenaLocked()))
	if len(d.heap) == d.plan.limit {
		return d.heap[0], true, err
	}
	return dedupRow{}, false, err
}

// selectBestRows fills s.probeHeap with the k rows in rows (or 0..count-1 when
// rows is nil) that have the smallest (time^flip, r).
func selectBestRows(s *dedupWorkerScratch, tc *vec.Column, flip int64, count int, rows []uint32, k int) {
	h := s.probeHeap[:0]
	constTime := tc.Layout == vec.Const
	var u0 int64
	if constTime {
		u0 = tc.Ints[0] ^ flip
	}
	for j := 0; j < count; j++ {
		r := uint32(j)
		if rows != nil {
			r = rows[j]
		}
		if constTime && len(h) == k {
			// Rows are visited in ascending r, so later rows cannot beat
			// earlier ones of identical time.
			break
		}
		u := u0
		if !constTime {
			u = tc.Ints[r] ^ flip
		}
		if len(h) < k {
			h = append(h, dedupProbeItem{u: u, r: r})
			if len(h) == k {
				for p := k/2 - 1; p >= 0; p-- {
					probeSinkDown(h, p)
				}
			}
		} else if dedupBefore(u, int64(r), h[0].u, int64(h[0].r)) {
			h[0] = dedupProbeItem{u: u, r: r}
			probeSinkDown(h, 0)
		}
	}
	s.probeHeap = h
}

// trySingleKeyConst handles blocks where a single plain-column dedup key is
// completely absent or constant across all rows of the block without decoding
// variable-length column data.
func (x *execution) trySingleKeyConst(w *worker, tc *vec.Column, count int, rows []uint32) (handled bool, err error) {
	d := x.dedup
	if len(d.plan.keys) != 1 || !d.plan.plainCols || w.shared != nil || w.blockHasRest {
		return false, nil
	}
	ke := d.plan.keys[0]
	var singleKind vec.Kind
	var singleRef *part.ColumnRef
	presentKinds := 0
	for kind := vec.KindNull; kind <= vec.KindVariant; kind++ {
		if ke.kinds&kindBit(kind) == 0 {
			continue
		}
		if ref := w.ref(ke.path, kind); ref != nil {
			presentKinds++
			singleKind, singleRef = kind, ref
		}
	}
	s := w.dedup
	pickBest := func(take int) {
		if d.plan.byLoc {
			// Rows are already in ascending loc order; take the first `take` rows.
			h := s.probeHeap[:0]
			for j := 0; j < take; j++ {
				r := uint32(j)
				if rows != nil {
					r = rows[j]
				}
				loc := w.place | int64(r)
				h = append(h, dedupProbeItem{u: loc, r: r})
			}
			s.probeHeap = h

			return
		}
		selectBestRows(s, tc, d.flip, count, rows, take)
	}
	if presentKinds == 0 || (presentKinds == 1 && singleKind == vec.KindNull && singleRef.Count == w.rows) {
		if !d.plan.keepNull && !d.plan.nullGroups {
			return true, nil
		}
		if d.plan.nullGroups {
			take := min(d.plan.count, count)
			pickBest(take)
			s.keyBytes = append(s.keyBytes[:0], tagNull)
			h := keyHash(s.keyBytes)
			end := uint32(len(s.keyBytes))
			s.cands = s.cands[:0]
			for _, it := range s.probeHeap {
				s.cands = append(s.cands, dedupCand{u: it.u, loc: w.place | int64(it.r), hash: h, off: 0, end: end})
			}
			if err := d.offerCands(w, s); err != nil {
				return true, err
			}

			return true, nil
		}
		take := count
		if !d.plan.unbounded {
			take = min(d.plan.limit, count)
		}
		pickBest(take)
		s.cands = s.cands[:0]
		for _, it := range s.probeHeap {
			s.cands = append(s.cands, dedupCand{u: it.u, loc: w.place | int64(it.r), nullKey: true})
		}
		if err := d.offerCands(w, s); err != nil {
			return true, err
		}

		return true, nil
	}
	if presentKinds != 1 || singleKind == vec.KindNull || !singleRef.Const() || singleRef.Count != w.rows {
		return false, nil
	}
	col, err := w.column(ke.path, singleKind)
	if err != nil {
		return false, err
	}
	var cols [kindSlots + 1]*vec.Column
	cols[singleKind] = col
	v := rowValue(&cols, 0)
	if v.IsNull() {
		return false, nil
	}
	take := min(d.plan.count, count)
	pickBest(take)
	s.keyBytes = appendDedupKeyPart(s.keyBytes[:0], v, true)
	h := keyHash(s.keyBytes)
	end := uint32(len(s.keyBytes))
	s.cands = s.cands[:0]
	for _, it := range s.probeHeap {
		s.cands = append(s.cands, dedupCand{u: it.u, loc: w.place | int64(it.r), hash: h, off: 0, end: end})
	}
	if err := d.offerCands(w, s); err != nil {
		return true, err
	}

	return true, nil
}

// stageSparseRows decodes plain-column keys for the sorted row subset rows via
// Block.DecodeRows and stages candidate winners in s.
func (x *execution) stageSparseRows(w *worker, tc *vec.Column, rows []uint32) error {
	d := x.dedup
	s := w.dedup
	keys := d.plan.keys
	need := len(keys) * (kindSlots + 1)
	s.cols = fit(s.cols, need)
	s.colUsed = fit(s.colUsed, need)

	for ki, ke := range keys {
		for kind := vec.KindNull; kind <= vec.KindVariant; kind++ {
			if ke.kinds&kindBit(kind) == 0 {
				continue
			}
			ref := w.ref(ke.path, kind)
			if ref == nil {
				continue
			}
			slot := ke.path*kindSlots + int(kind) - 1
			if w.state[slot] == slotDecoded {
				continue
			}
			dstIdx := ki*(kindSlots+1) + int(kind)
			dst := &s.cols[dstIdx]
			s.colUsed[dstIdx] = true
			var err error
			if kind == vec.KindNull {
				err = w.b.DecodePresence(ref, dst)
			} else {
				err = w.b.DecodeRows(ref, rows, dst)
			}
			if err != nil {
				return err
			}
			w.decoded = true
		}
	}

	boundU := int64(math.MaxInt64)
	if !d.plan.unbounded && d.full.Load() {
		boundU = d.bound.Load() ^ d.flip
	}
	s.cands = s.cands[:0]
	s.keyBytes = s.keyBytes[:0]
	var rowCols [kindSlots + 1]*vec.Column
	for _, r := range rows {
		var u int64
		if d.plan.byLoc {
			u = w.place | int64(r)
		} else {
			u = tc.Int(int(r)) ^ d.flip
		}
		if u > boundU {
			continue
		}
		start := uint32(len(s.keyBytes))
		nullKey := false
		for ki, ke := range keys {
			for kind := vec.KindNull; kind <= vec.KindVariant; kind++ {
				rowCols[kind] = nil
				if ke.kinds&kindBit(kind) == 0 || w.ref(ke.path, kind) == nil {
					continue
				}
				slot := ke.path*kindSlots + int(kind) - 1
				if w.state[slot] == slotDecoded {
					rowCols[kind] = &w.cols[slot]
				} else {
					rowCols[kind] = &s.cols[ki*(kindSlots+1)+int(kind)]
				}
			}
			v := rowValue(&rowCols, int(r))
			if v.IsNull() {
				if !d.plan.nullGroups {
					nullKey = true

					break
				}
				s.keyBytes = append(s.keyBytes, tagNull)

				continue
			}
			s.keyBytes = appendDedupKeyPart(s.keyBytes, v, ki == len(keys)-1)
		}
		if nullKey {
			s.keyBytes = s.keyBytes[:start]
			if d.plan.keepNull {
				s.cands = append(s.cands, dedupCand{u: u, loc: w.place | int64(r), nullKey: true})
			}

			continue
		}
		end := uint32(len(s.keyBytes))
		s.cands = append(s.cands, dedupCand{
			u:    u,
			loc:  w.place | int64(r),
			hash: keyHash(s.keyBytes[start:end]),
			off:  start,
			end:  end,
		})
	}

	return nil
}

// dedupBlock evaluates a time-ordered or snapshot-ordered Dedup on one opened block.
func (x *execution) dedupBlock(w *worker, count int, idx []uint32) error {
	d := x.dedup
	if !d.plan.unbounded && d.full.Load() {
		bound := d.bound.Load()
		if d.plan.byLoc {
			if w.place > bound {
				return nil
			}
		} else if (d.plan.latest && w.b.MaxTime < bound) || (!d.plan.latest && w.b.MinTime > bound) {
			return nil
		}
	}
	var tc *vec.Column
	if !d.plan.byLoc {
		var err error
		tc, err = w.column(d.plan.timePath, vec.KindInt)
		if err != nil || tc == nil {
			return err
		}
		if d.plan.latest && w.misses != nil && count < w.rows {
			last := int64(math.MinInt64)
			for j := 0; j < count; j++ {
				r := int(idx[j])
				if t := tc.Int(r); t > last {
					last = t
				}
			}
			if last < w.b.MaxTime {
				w.misses.SetLatest(w.b.Index(), last)
			}
		}
	}

	s := w.dedup
	rows := idx
	if !d.plan.unbounded && !d.plan.byLoc && d.full.Load() {
		boundU := d.bound.Load() ^ d.flip
		if tc.Layout == vec.Const {
			if tc.Ints[0]^d.flip > boundU {
				return nil
			}
		} else {
			out := s.rows[:0]
			for j := 0; j < count; j++ {
				r := uint32(j)
				if idx != nil {
					r = idx[j]
				}
				if tc.Ints[r]^d.flip <= boundU {
					out = append(out, r)
				}
			}
			s.rows = out
			if len(out) == 0 {
				return nil
			}
			if len(out) < count {
				count, rows = len(out), out
			}
		}
	}

	if handled, err := x.trySingleKeyConst(w, tc, count, rows); err != nil || handled {
		return err
	}

	// In the first block of a bounded time-ordered dedup, probe the best
	// max(2*L*Count, 256) rows via DecodeRows before touching the rest of the
	// block.
	if !d.plan.unbounded && !d.plan.byLoc {
		probe := max(2*d.plan.limit*d.plan.count, dedupProbeMin)
		if count > probe && d.plan.plainCols && w.shared == nil && !w.blockHasRest && d.probed.CompareAndSwap(false, true) {
			selectBestRows(s, tc, d.flip, count, rows, probe)
			worstProbe := s.probeHeap[0]
			pr := s.probeRows[:0]
			for _, it := range s.probeHeap {
				pr = append(pr, it.r)
			}
			slices.Sort(pr)
			s.probeRows = pr
			if err := x.stageSparseRows(w, tc, pr); err != nil {
				return err
			}
			worst, full, err := d.offerBatch(s)
			if err != nil {
				return err
			}
			boundU := int64(math.MaxInt64)
			if full {
				if !dedupBefore(worstProbe.u, w.place|int64(worstProbe.r), worst.u, worst.loc) {
					return nil
				}
				boundU = worst.u
			}
			// Subtract the already-offered probe rows and apply the updated bound.
			rem := s.rem[:0]
			pi := 0
			for j := 0; j < count; j++ {
				r := uint32(j)
				if rows != nil {
					r = rows[j]
				}
				for pi < len(pr) && pr[pi] < r {
					pi++
				}
				if pi < len(pr) && pr[pi] == r {
					pi++

					continue
				}
				if tc.Int(int(r))^d.flip <= boundU {
					rem = append(rem, r)
				}
			}
			s.rem = rem
			if len(rem) == 0 {
				return nil
			}
			count, rows = len(rem), rem
		}
	}

	if count <= w.rows/8 && d.plan.plainCols && w.shared == nil && !w.blockHasRest {
		if rows == nil {
			out := s.rows[:0]
			for j := 0; j < count; j++ {
				out = append(out, uint32(j))
			}
			s.rows, rows = out, out
		}
		if err := x.stageSparseRows(w, tc, rows); err != nil {
			return err
		}

		return d.offerCands(w, s)
	}

	w.b.Ahead(w.wants[w.filtered:])
	remArg := rows
	if count == w.rows {
		remArg = nil
	}
	keys := d.plan.keys
	s.opers = fit(s.opers, len(keys))
	for i, ke := range keys {
		op, err := w.operand(ke, count, remArg)
		if err != nil {
			return err
		}
		s.opers[i] = op
	}

	boundU := int64(math.MaxInt64)
	if !d.plan.unbounded && d.full.Load() {
		boundU = d.bound.Load() ^ d.flip
	}

	// Single block-dictionary key with small Count and !KeepNull && !NullGroups:
	// collapse duplicate codes inside the block before hashing strings.
	const dictDedupMaxCount = 16
	if len(keys) == 1 && d.plan.count <= dictDedupMaxCount && !d.plan.keepNull && !d.plan.nullGroups && !s.opers[0].dense {
		if only := s.opers[0].only(); only != nil && only.Layout == vec.Dict && (only.Kind == vec.KindString || only.Kind == vec.KindVariant) {
			dictLen := only.DictLen()
			k := d.plan.count
			if k == 1 {
				s.codeBestU = fit(s.codeBestU, dictLen)
				s.codeBestR = fit(s.codeBestR, dictLen)
				for i := range s.codeBestR {
					s.codeBestR[i] = math.MaxUint32
				}
				s.seenCodes = s.seenCodes[:0]
				for j := 0; j < count; j++ {
					r := uint32(j)
					if remArg != nil {
						r = remArg[j]
					}
					if !only.IsValid(int(r)) {
						continue
					}
					var u int64
					if d.plan.byLoc {
						u = w.place | int64(r)
					} else {
						u = tc.Int(int(r)) ^ d.flip
					}
					if u > boundU {
						continue
					}
					code := only.Code(int(r))
					if s.codeBestR[code] == math.MaxUint32 {
						s.seenCodes = append(s.seenCodes, uint32(code))
						s.codeBestU[code], s.codeBestR[code] = u, r
						if d.plan.byLoc && only.Valid == nil && len(s.seenCodes) == dictLen {
							break
						}
					} else if !d.plan.byLoc && u < s.codeBestU[code] {
						// Rows arrive in ascending r, so strict u < best keeps the
						// smallest r on ties.
						s.codeBestU[code], s.codeBestR[code] = u, r
					}
				}
				tag := bytesTag(only.Kind)
				s.cands = s.cands[:0]
				s.keyBytes = s.keyBytes[:0]
				for _, code := range s.seenCodes {
					u := s.codeBestU[code]
					if u > boundU {
						continue
					}
					start := uint32(len(s.keyBytes))
					s.keyBytes = appendKeyBytes(s.keyBytes, tag, only.DictValue(int(code)), true)
					end := uint32(len(s.keyBytes))
					s.cands = append(s.cands, dedupCand{
						u:    u,
						loc:  w.place | int64(s.codeBestR[code]),
						hash: keyHash(s.keyBytes[start:end]),
						off:  start,
						end:  end,
					})
				}

				return d.offerCands(w, s)
			}

			// Multi-count (2 <= k <= 16) single dict-encoded key fast path.
			s.codeCnt = fit(s.codeCnt, dictLen)
			clear(s.codeCnt[:dictLen])
			needSlots := dictLen * k
			s.codeSlotU = fit(s.codeSlotU, needSlots)
			s.codeSlotR = fit(s.codeSlotR, needSlots)
			s.seenCodes = s.seenCodes[:0]
			fullCodes := 0
			for j := 0; j < count; j++ {
				r := uint32(j)
				if remArg != nil {
					r = remArg[j]
				}
				if !only.IsValid(int(r)) {
					continue
				}
				var u int64
				if d.plan.byLoc {
					u = w.place | int64(r)
				} else {
					u = tc.Int(int(r)) ^ d.flip
				}
				if u > boundU {
					continue
				}
				code := only.Code(int(r))
				cnt := int(s.codeCnt[code])
				base := code * k
				if cnt < k {
					if cnt == 0 {
						s.seenCodes = append(s.seenCodes, uint32(code))
					}
					s.codeSlotU[base+cnt] = u
					s.codeSlotR[base+cnt] = r
					cnt++
					s.codeCnt[code] = uint16(cnt)
					if d.plan.byLoc {
						if cnt == k {
							fullCodes++
							if only.Valid == nil && fullCodes == dictLen {
								break
							}
						}
					}
					continue
				}
				if d.plan.byLoc {
					continue
				}
				// Find worst slot among the k kept for this code and replace if better.
				worstIdx := 0
				worstU := s.codeSlotU[base]
				worstR := s.codeSlotR[base]
				for si := 1; si < k; si++ {
					su, sr := s.codeSlotU[base+si], s.codeSlotR[base+si]
					if dedupBefore(worstU, int64(worstR), su, int64(sr)) {
						worstIdx, worstU, worstR = si, su, sr
					}
				}
				if dedupBefore(u, int64(r), worstU, int64(worstR)) {
					s.codeSlotU[base+worstIdx] = u
					s.codeSlotR[base+worstIdx] = r
				}
			}
			tag := bytesTag(only.Kind)
			s.cands = s.cands[:0]
			s.keyBytes = s.keyBytes[:0]
			for _, code := range s.seenCodes {
				cnt := int(s.codeCnt[code])
				base := int(code) * k
				start := uint32(len(s.keyBytes))
				s.keyBytes = appendKeyBytes(s.keyBytes, tag, only.DictValue(int(code)), true)
				end := uint32(len(s.keyBytes))
				h := keyHash(s.keyBytes[start:end])
				for si := 0; si < cnt; si++ {
					u := s.codeSlotU[base+si]
					if u > boundU {
						continue
					}
					s.cands = append(s.cands, dedupCand{
						u:    u,
						loc:  w.place | int64(s.codeSlotR[base+si]),
						hash: h,
						off:  start,
						end:  end,
					})
				}
			}

			return d.offerCands(w, s)
		}
	}

	s.cands = s.cands[:0]
	s.keyBytes = s.keyBytes[:0]
	for j := 0; j < count; j++ {
		r := uint32(j)
		if remArg != nil {
			r = remArg[j]
		}
		var u int64
		if d.plan.byLoc {
			u = w.place | int64(r)
		} else {
			u = tc.Int(int(r)) ^ d.flip
		}
		if u > boundU {
			continue
		}
		start := uint32(len(s.keyBytes))
		nullKey := false
		for ki := range keys {
			op := &s.opers[ki]
			at := int(r)
			if op.dense {
				at = j
			}
			v := op.at(at)
			if v.IsNull() {
				if !d.plan.nullGroups {
					nullKey = true

					break
				}
				s.keyBytes = append(s.keyBytes, tagNull)

				continue
			}
			s.keyBytes = appendDedupKeyPart(s.keyBytes, v, ki == len(keys)-1)
		}
		if nullKey {
			s.keyBytes = s.keyBytes[:start]
			if d.plan.keepNull {
				s.cands = append(s.cands, dedupCand{u: u, loc: w.place | int64(r), nullKey: true})
			}

			continue
		}
		end := uint32(len(s.keyBytes))
		s.cands = append(s.cands, dedupCand{
			u:    u,
			loc:  w.place | int64(r),
			hash: keyHash(s.keyBytes[start:end]),
			off:  start,
			end:  end,
		})
	}
	return d.offerCands(w, s)
}

// mergeUnboundedWinners folds all workers' lock-free local dedup tables into
// the final slice of winning rows.
func (x *execution) mergeUnboundedWinners() ([]dedupRow, error) {
	d := x.dedup
	count := d.plan.count
	var merged dedupLocal
	merged.ensure(x.budget, x.op)
	defer merged.release()

	var nonEmpty []*dedupLocal
	for _, w := range x.workers {
		if w == nil || w.dedup == nil {
			continue
		}
		l := &w.dedup.local
		if (l.table != nil && l.table.Len() > 0) || len(l.nullRows) > 0 {
			nonEmpty = append(nonEmpty, l)
		}
	}
	if len(nonEmpty) == 0 {
		return nil, nil
	}

	var src *dedupLocal
	if len(nonEmpty) == 1 {
		src = nonEmpty[0]
	} else {
		for _, l := range nonEmpty {
			if err := x.check(); err != nil {
				return nil, err
			}
			merged.nullRows = append(merged.nullRows, l.nullRows...)
			if l.table == nil {
				continue
			}
			nKeys := l.table.Len()
			for id := 0; id < nKeys; id++ {
				if id&1023 == 0 {
					if err := x.check(); err != nil {
						return nil, err
					}
				}
				key := l.table.Key(id)
				h := l.table.KeyHash(id)
				if count == 1 {
					merged.offer(1, key, h, false, l.keyU[id], l.keyLoc[id])
				} else {
					for _, sl := range l.keySlots[id] {
						merged.offer(count, key, h, false, sl.u, sl.loc)
					}
				}
			}
			if err := merged.acct.Set(int64(merged.heldNonArena())); err != nil {
				return nil, err
			}
		}
		src = &merged
	}

	total := len(src.nullRows)
	if src.table != nil {
		if count == 1 {
			total += len(src.keyU)
		} else {
			for _, ks := range src.keySlots {
				total += len(ks)
			}
		}
	}
	winners := make([]dedupRow, 0, total)
	winners = append(winners, src.nullRows...)
	if src.table != nil {
		if count == 1 {
			for i := range src.keyU {
				winners = append(winners, dedupRow{u: src.keyU[i], loc: src.keyLoc[i]})
			}
		} else {
			for _, ks := range src.keySlots {
				for _, sl := range ks {
					winners = append(winners, dedupRow{u: sl.u, loc: sl.loc})
				}
			}
		}
	}

	return winners, nil
}

// finishDedup materializes the winning rows of x.dedup in final output order.
func (x *execution) finishDedup(snap *colstore.Snapshot) ([]Column, int, error) {
	q := x.q
	d := x.dedup
	var winners []dedupRow
	if d.plan.unbounded {
		var err error
		winners, err = x.mergeUnboundedWinners()
		if err != nil {
			return nil, 0, err
		}
	} else {
		winners = d.heap
	}
	if err := querysort.Sort(x.ctx, winners, func(a, b dedupRow) int {
		switch {
		case dedupBefore(a.u, a.loc, b.u, b.loc):
			return -1
		case dedupBefore(b.u, b.loc, a.u, a.loc):
			return 1
		default:
			return 0
		}
	}); err != nil {
		return nil, 0, err
	}
	if x.pageRows > 0 && len(winners) > x.pageRows {
		winners = winners[:x.pageRows]
		x.hasMore = true
	}
	n := len(winners)
	out := make([]colVec, len(q.rowExprs))
	if n == 0 {
		return x.shown(snap, out, 0)
	}

	var computed []int
	for i, e := range q.rowExprs {
		switch {
		case q.byTime != 0 && i == q.timeCol:
			times := out[i].bulkInts(n)
			for r, win := range winners {
				if r&4095 == 0 {
					if err := x.check(); err != nil {
						return nil, 0, err
					}
				}
				times[r] = win.u ^ d.flip
			}
		case e.op == opPlace:
			places := out[i].bulkInts(n)
			for r, win := range winners {
				if r&4095 == 0 {
					if err := x.check(); err != nil {
						return nil, 0, err
					}
				}
				places[r] = win.loc
			}
		case e.op == OpLiteral:
			for r := range n {
				if r&4095 == 0 {
					if err := x.check(); err != nil {
						return nil, 0, err
					}
				}
				out[i].appendValue(e.lit)
			}
		default:
			computed = append(computed, i)
		}
	}

	if len(computed) > 0 {
		if err := x.evalDedupComputed(snap, winners, computed, out); err != nil {
			return nil, 0, err
		}
	}
	if err := x.resolve(snap, q, q.final, out, n, len(x.workers)); err != nil {
		return nil, 0, err
	}

	return x.shown(snap, out, n)
}

func (x *execution) evalDedupComputed(snap *colstore.Snapshot, winners []dedupRow, cols []int, out []colVec) error {
	var w *worker
	for _, cand := range x.workers {
		if cand != nil {
			w = cand

			break
		}
	}
	if w == nil {
		w = newWorker(x)
		x.workers[0] = w
	}

	picks := make([]placed, len(winners))
	for i, win := range winners {
		picks[i] = placed{loc: win.loc, row: int32(i)}
	}
	if err := querysort.Sort(x.ctx, picks, func(a, b placed) int {
		switch {
		case a.loc < b.loc:
			return -1
		case a.loc > b.loc:
			return 1
		default:
			return 0
		}
	}); err != nil {
		return err
	}

	parts := snap.Parts()
	vals := make([][]Value, len(cols))
	for ci := range cols {
		vals[ci] = make([]Value, len(winners))
	}
	var blk part.Block
	blk.SetContext(x.ctx)
	defer blk.Release()
	var rows []uint32
	var tmp colVec
	for start := 0; start < len(picks); {
		if err := x.check(); err != nil {
			return err
		}
		end := start + 1
		blockID := picks[start].loc >> 16
		for end < len(picks) && picks[end].loc>>16 == blockID {
			end++
		}
		h := parts[blockID>>28]
		p, lease, perr := snap.PinPart(x.ctx, h)
		if perr != nil {
			return perr
		}
		if err := p.OpenBlock(int(blockID&(1<<28-1)), &blk); err != nil {
			lease.Release()
			return err
		}
		w.open(p, &blk)
		rows = rows[:0]
		for _, pk := range picks[start:end] {
			rows = append(rows, uint32(pk.loc&0xFFFF))
		}
		rowsArg := rows
		if len(rows) == blk.Rows {
			rowsArg = nil
		}
		for ci, colIdx := range cols {
			if err := w.gather(x.q.rowExprs[colIdx], len(rows), rowsArg, &tmp); err != nil {
				blk.Release()
				lease.Release()
				return err
			}
			for j, pk := range picks[start:end] {
				v := tmp.value(j)
				if len(v.Bytes) > 0 {
					v.Bytes = slices.Clone(v.Bytes)
				}
				vals[ci][pk.row] = v
			}
		}
		blk.Release()
		lease.Release()
		start = end
	}
	for ci, colIdx := range cols {
		for i, v := range vals[ci] {
			if i&4095 == 0 {
				if err := x.check(); err != nil {
					return err
				}
			}
			out[colIdx].appendValue(v)
		}
	}

	return nil
}
