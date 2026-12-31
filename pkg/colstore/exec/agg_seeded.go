package exec

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// seededLimitMax bounds the group count for two-phase seeded-key execution
	// so the frozen key table and per-worker state arrays remain L1/L2 resident.
	seededLimitMax = 1024
	// seededBloomMaxInts enables the two-word register Bloom pre-filter while
	// fill stays low enough to reject >85% of non-matching int64s in registers.
	seededBloomMaxInts = 24
	// seededFib64 is the 64-bit Fibonacci hashing multiplier for int64 probes.
	seededFib64 uint64 = 0x9e3779b97f4a7c15
)

// errSeeded stops Phase 1 once K distinct group keys have been locked in.
var errSeeded = errors.New("exec: seeded group keys collected")

// seededLimitPlan marks an unordered GROUP BY ... LIMIT K query eligible for
// two-phase seeded-key aggregation.
type seededLimitPlan struct {
	limit int
}

// planSeededLimit returns a seededLimitPlan when q is an unordered grouped
// aggregation with a small LIMIT, no HAVING, no variable-sized aggregate
// states, and no cross-group totals.
func (q *query) planSeededLimit() *seededLimitPlan {
	ap := q.agg
	if ap == nil || len(ap.keys) == 0 || q.limit <= 0 || q.limit > seededLimitMax {
		return nil
	}
	if len(q.order) != 0 || q.having != nil || q.early || q.located != nil {
		return nil
	}
	if ap.chart != nil || ap.chartDrop || ap.distinct > 0 || ap.picks || ap.hasList || len(ap.states) > 0 {
		return nil
	}
	if q.stream != nil || q.dedup != nil || q.least != nil || q.fusedDC != nil || q.restPath >= 0 {
		return nil
	}
	if q.post != nil {
		for _, pe := range q.post {
			if postUses(pe, OpTotal) {
				return nil
			}
		}
	}
	for i := range ap.outs {
		o := &ap.outs[i]
		if (o.fn == Sum || o.fn == Min || o.fn == Max) && o.ints >= 0 && o.floats >= 0 {
			return nil
		}
	}

	return &seededLimitPlan{limit: q.limit}
}

type seededBlockRef struct {
	partID uint64
	blk    int
}

// seededIntSet is a compact read-only set of <= seededLimitMax int64 values
// with an optional two-word register Bloom filter and open-addressed lookup.
type seededIntSet struct {
	sorted   []int64
	minVal   int64
	maxVal   int64
	slots    []int64
	mask     uint64
	b1, b2   uint64
	useBloom bool
	hasZero  bool
}

func buildSeededIntSet(vals []int64) seededIntSet {
	slices.Sort(vals)
	vals = slices.Compact(vals)
	s := seededIntSet{
		sorted:   vals,
		minVal:   vals[0],
		maxVal:   vals[len(vals)-1],
		useBloom: len(vals) <= seededBloomMaxInts,
	}
	capSlots := 16
	for capSlots < len(vals)*4 {
		capSlots <<= 1
	}
	s.slots = make([]int64, capSlots)
	s.mask = uint64(capSlots - 1)
	for _, v := range vals {
		h := uint64(v) * seededFib64
		s.b1 |= uint64(1) << (h >> 58)
		s.b2 |= uint64(1) << ((h >> 52) & 63)
		if v == 0 {
			s.hasZero = true

			continue
		}
		for i := (h >> 32) & s.mask; ; i = (i + 1) & s.mask {
			if s.slots[i] == 0 {
				s.slots[i] = v

				break
			}
		}
	}

	return s
}

func (s *seededIntSet) containsHashed(v int64, h uint64) bool {
	if v == 0 {
		return s.hasZero
	}
	for i := (h >> 32) & s.mask; ; i = (i + 1) & s.mask {
		sv := s.slots[i]
		if sv == v {
			return true
		}
		if sv == 0 {
			return false
		}
	}
}

func (s *seededIntSet) contains(v int64) bool {
	return s.containsHashed(v, uint64(v)*seededFib64)
}

func (s *seededIntSet) anyInRange(lo, hi int64) bool {
	if hi < s.minVal || lo > s.maxVal {
		return false
	}
	i, ok := slices.BinarySearch(s.sorted, lo)

	return ok || (i < len(s.sorted) && s.sorted[i] <= hi)
}

// seededKeyMeta summarizes the K frozen values of one variable group key for
// zero-decode block skipping and selective column pre-filtering in Phase 2.
type seededKeyMeta struct {
	keyIdx       int
	path         int
	wantKind     vec.Kind
	isCol        bool
	hasNull      bool
	hasFalse     bool
	hasTrue      bool
	hasInt       bool
	hasFloat     bool
	hasStr       bool
	hasVariant   bool
	ints         seededIntSet
	strs         [][]byte
	minStrPrefix part.StrPrefix
	maxStrPrefix part.StrPrefix
}

func (m *seededKeyMeta) containsStr(b []byte) bool {
	_, ok := slices.BinarySearchFunc(m.strs, b, bytes.Compare)

	return ok
}

// seededLimitState owns the frozen K-key table built in Phase 1 and read-only
// pruning metadata used by all Phase 2 workers.
type seededLimitState struct {
	plan   *seededLimitPlan
	arena  *mem.Arena
	table  *vec.ByteTable
	words  []int64
	stride int
	// visited records blocks already aggregated in Phase 1 so Phase 2 skips them.
	visitedSlice []seededBlockRef
	visitedMap   map[seededBlockRef]struct{}
	// meta and probeOrder are built once Phase 1 locks K keys, then immutable.
	meta       []seededKeyMeta
	probeOrder []int
}

func newSeededLimitState(q *query, budget *mem.Budget, op string) *seededLimitState {
	arena := mem.NewArenaWithBudget(budget, op)
	stride := len(q.agg.words)

	return &seededLimitState{
		plan:   q.seeded,
		arena:  arena,
		table:  vec.NewByteTable(arena),
		words:  make([]int64, 0, q.seeded.limit*stride),
		stride: stride,
	}
}

func (s *seededLimitState) release() {
	if s.table != nil {
		s.table.Release()
		s.table = nil
	}
	if s.arena != nil {
		s.arena.Free()
		s.arena = nil
	}
}

func (s *seededLimitState) held() int {
	n := 8 * cap(s.words)
	if s.arena != nil {
		n += s.arena.Size()
	}
	if s.table != nil {
		n += s.table.Retained()
	}

	return n
}

func (s *seededLimitState) markVisited(p *part.Part, blk int) {
	ref := seededBlockRef{partID: p.CacheID(), blk: blk}
	if s.visitedMap != nil {
		s.visitedMap[ref] = struct{}{}

		return
	}
	s.visitedSlice = append(s.visitedSlice, ref)
	if len(s.visitedSlice) > 16 {
		s.visitedMap = make(map[seededBlockRef]struct{}, len(s.visitedSlice)*2)
		for _, r := range s.visitedSlice {
			s.visitedMap[r] = struct{}{}
		}
		s.visitedSlice = nil
	}
}

func (s *seededLimitState) wasVisited(p *part.Part, blk int) bool {
	ref := seededBlockRef{partID: p.CacheID(), blk: blk}
	if s.visitedMap != nil {
		_, ok := s.visitedMap[ref]

		return ok
	}
	for _, r := range s.visitedSlice {
		if r == ref {
			return true
		}
	}

	return false
}

// buildMeta decodes the frozen K keys in s.table and constructs per-key
// pruning metadata and probe order (int columns first, then string columns).
func (s *seededLimitState) buildMeta(ap *aggPlan) {
	nKeys := len(ap.keys)
	nGroups := s.table.Len()
	cols := make([]colVec, nKeys)
	for g := 0; g < nGroups; g++ {
		decodeKey(s.table.Key(g), cols)
	}
	s.meta = make([]seededKeyMeta, nKeys)
	var intProbes, strProbes []int
	for k, e := range ap.keys {
		m := &s.meta[k]
		m.keyIdx = k
		if e.op == OpColumn {
			m.isCol = true
			m.path = e.path
			m.wantKind = e.kind
		}
		var ints []int64
		var strs [][]byte
		for g := 0; g < nGroups; g++ {
			v := cols[k].value(g)
			switch v.Kind {
			case KindAny, vec.KindNull:
				m.hasNull = true
			case vec.KindBool:
				if v.Bool {
					m.hasTrue = true
				} else {
					m.hasFalse = true
				}
			case vec.KindInt:
				m.hasInt = true
				ints = append(ints, v.Int)
			case vec.KindFloat:
				m.hasFloat = true
			case vec.KindString:
				m.hasStr = true
				strs = append(strs, bytes.Clone(v.Bytes))
			case vec.KindVariant:
				m.hasVariant = true
			}
		}
		if len(ints) > 0 {
			m.ints = buildSeededIntSet(ints)
		}
		if len(strs) > 0 {
			slices.SortFunc(strs, bytes.Compare)
			strs = slices.CompactFunc(strs, bytes.Equal)
			m.strs = strs
			m.minStrPrefix = part.MakeStrPrefix(strs[0])
			m.maxStrPrefix = part.MakeStrPrefix(strs[len(strs)-1])
		}
		if m.isCol {
			if m.hasInt {
				intProbes = append(intProbes, k)
			} else if m.hasStr {
				strProbes = append(strProbes, k)
			}
		}
	}
	s.probeOrder = append(intProbes, strProbes...)
}

// skipBlock reports whether column statistics alone prove that no row of the
// open block can match any of the K frozen seeded keys.
func (s *seededLimitState) skipBlock(w *worker) bool {
	for i := range s.meta {
		m := &s.meta[i]
		if !m.isCol {
			continue
		}
		var refs []part.ColumnRef
		if w.pathOK[m.path] {
			refs = w.b.Path(w.pathID[m.path])
		}
		hasFullNonNull := false
		hasExplicitNull := false
		canMatchNonNull := false
		for j := range refs {
			ref := &refs[j]
			if ref.Count == 0 {
				canMatchNonNull = true

				continue
			}
			if m.wantKind != KindAny && ref.Kind != m.wantKind {
				continue
			}
			if ref.Kind == vec.KindNull {
				hasExplicitNull = true

				continue
			}
			if ref.Count == w.rows {
				hasFullNonNull = true
			}
			switch ref.Kind {
			case vec.KindBool:
				if m.hasFalse || m.hasTrue {
					canMatchNonNull = true
				}
			case vec.KindInt:
				if m.hasInt && m.ints.anyInRange(ref.MinInt, ref.MaxInt) {
					canMatchNonNull = true
				}
			case vec.KindFloat:
				if m.hasFloat || m.hasInt {
					canMatchNonNull = true
				}
			case vec.KindString:
				if !m.hasStr {
					continue
				}
				if ref.Const() {
					if m.containsStr(ref.ConstBytes()) {
						canMatchNonNull = true
					}

					continue
				}
				if ref.HasStringBounds() {
					cHi, _ := part.CompareStrPrefix(ref.MaxStrPrefix(), m.minStrPrefix)
					cLo, _ := part.CompareStrPrefix(ref.MinStrPrefix(), m.maxStrPrefix)
					if cHi < 0 || cLo > 0 {
						continue
					}
				}
				canMatchNonNull = true
			case vec.KindVariant:
				if m.hasVariant {
					canMatchNonNull = true
				}
			}
		}
		mayNull := !hasFullNonNull || (m.wantKind == KindAny && hasExplicitNull)
		if !canMatchNonNull && !(m.hasNull && mayNull) {
			w.undecoded++
			w.partialCount = true

			return true
		}
	}

	return false
}

// narrowBlock filters rows of the open block against selective column keys in
// probeOrder before decoding remaining key or aggregate columns.
func (s *seededLimitState) narrowBlock(w *worker, n int, idx []uint32) (int, []uint32, bool, error) {
	narrowed := false
	for _, k := range s.probeOrder {
		if n == 0 {
			return 0, nil, narrowed, nil
		}
		m := &s.meta[k]
		if !w.pathOK[m.path] {
			if !m.hasNull {
				return 0, nil, true, nil
			}

			continue
		}
		refs := w.b.Path(w.pathID[m.path])
		only, kinds := singleKind(refs, m.wantKind, true)
		if kinds != 1 {
			continue
		}
		switch only {
		case vec.KindInt:
			if !m.hasInt {
				if !m.hasNull {
					return 0, nil, true, nil
				}

				continue
			}
			var changed bool
			var err error
			n, idx, changed, err = s.narrowInt(w, m, n, idx)
			if err != nil {
				return 0, nil, narrowed, err
			}
			narrowed = narrowed || changed
		case vec.KindString:
			// Once an earlier key narrowed the block to a handful of rows,
			// skip full dictionary bitset filtering and probe directly.
			if narrowed && n <= 64 {
				continue
			}
			if !m.hasStr {
				if !m.hasNull {
					return 0, nil, true, nil
				}

				continue
			}
			var changed bool
			var err error
			n, idx, changed, err = s.narrowStr(w, m, n, idx)
			if err != nil {
				return 0, nil, narrowed, err
			}
			narrowed = narrowed || changed
		}
	}

	return n, idx, narrowed, nil
}

func (s *seededLimitState) narrowInt(w *worker, m *seededKeyMeta, n int, idx []uint32) (int, []uint32, bool, error) {
	c, err := w.column(m.path, vec.KindInt)
	if err != nil {
		return 0, nil, false, err
	}
	if c == nil {
		if !m.hasNull {
			return 0, nil, true, nil
		}

		return n, idx, false, nil
	}
	set := &m.ints
	if c.Layout == vec.Const {
		hit := set.contains(c.Ints[0])
		if hit {
			if c.Valid == nil || m.hasNull {
				return n, idx, false, nil
			}
			out := w.scratch.agg.seededIdx[:0]
			if idx == nil {
				for r := 0; r < n; r++ {
					if c.Valid.Get(r) {
						out = append(out, uint32(r))
					}
				}
			} else {
				for _, r := range idx[:n] {
					if c.Valid.Get(int(r)) {
						out = append(out, r)
					}
				}
			}
			w.scratch.agg.seededIdx = out

			return len(out), out, true, nil
		}
		if !m.hasNull || c.Valid == nil {
			return 0, nil, true, nil
		}
		out := w.scratch.agg.seededIdx[:0]
		if idx == nil {
			for r := 0; r < n; r++ {
				if !c.Valid.Get(r) {
					out = append(out, uint32(r))
				}
			}
		} else {
			for _, r := range idx[:n] {
				if !c.Valid.Get(int(r)) {
					out = append(out, r)
				}
			}
		}
		w.scratch.agg.seededIdx = out

		return len(out), out, true, nil
	}

	// Write into a scratch buffer that never aliases idx.
	useAlt := len(idx) > 0 && cap(w.scratch.agg.seededIdx) > 0 && &w.scratch.agg.seededIdx[:1][0] == &idx[0]
	dst := w.scratch.agg.seededIdx[:0]
	if useAlt {
		dst = w.scratch.agg.seededIdx2[:0]
	}
	vals := c.Ints
	if set.useBloom {
		b1, b2 := set.b1, set.b2
		if idx == nil {
			if c.Valid == nil {
				for r, v := range vals[:n] {
					h := uint64(v) * seededFib64
					if b1&(uint64(1)<<(h>>58)) != 0 && b2&(uint64(1)<<((h>>52)&63)) != 0 {
						if set.containsHashed(v, h) {
							dst = append(dst, uint32(r))
						}
					}
				}
			} else if !m.hasNull {
				for r, v := range vals[:n] {
					if !c.Valid.Get(r) {
						continue
					}
					h := uint64(v) * seededFib64
					if b1&(uint64(1)<<(h>>58)) != 0 && b2&(uint64(1)<<((h>>52)&63)) != 0 {
						if set.containsHashed(v, h) {
							dst = append(dst, uint32(r))
						}
					}
				}
			} else {
				for r, v := range vals[:n] {
					if !c.Valid.Get(r) {
						dst = append(dst, uint32(r))

						continue
					}
					h := uint64(v) * seededFib64
					if b1&(uint64(1)<<(h>>58)) != 0 && b2&(uint64(1)<<((h>>52)&63)) != 0 {
						if set.containsHashed(v, h) {
							dst = append(dst, uint32(r))
						}
					}
				}
			}
		} else if c.Valid == nil {
			for _, r := range idx[:n] {
				v := vals[r]
				h := uint64(v) * seededFib64
				if b1&(uint64(1)<<(h>>58)) != 0 && b2&(uint64(1)<<((h>>52)&63)) != 0 {
					if set.containsHashed(v, h) {
						dst = append(dst, r)
					}
				}
			}
		} else if !m.hasNull {
			for _, r := range idx[:n] {
				if !c.Valid.Get(int(r)) {
					continue
				}
				v := vals[r]
				h := uint64(v) * seededFib64
				if b1&(uint64(1)<<(h>>58)) != 0 && b2&(uint64(1)<<((h>>52)&63)) != 0 {
					if set.containsHashed(v, h) {
						dst = append(dst, r)
					}
				}
			}
		} else {
			for _, r := range idx[:n] {
				if !c.Valid.Get(int(r)) {
					dst = append(dst, r)

					continue
				}
				v := vals[r]
				h := uint64(v) * seededFib64
				if b1&(uint64(1)<<(h>>58)) != 0 && b2&(uint64(1)<<((h>>52)&63)) != 0 {
					if set.containsHashed(v, h) {
						dst = append(dst, r)
					}
				}
			}
		}
	} else {
		if idx == nil {
			if c.Valid == nil {
				for r, v := range vals[:n] {
					if set.contains(v) {
						dst = append(dst, uint32(r))
					}
				}
			} else if !m.hasNull {
				for r, v := range vals[:n] {
					if c.Valid.Get(r) && set.contains(v) {
						dst = append(dst, uint32(r))
					}
				}
			} else {
				for r, v := range vals[:n] {
					if !c.Valid.Get(r) || set.contains(v) {
						dst = append(dst, uint32(r))
					}
				}
			}
		} else if c.Valid == nil {
			for _, r := range idx[:n] {
				if set.contains(vals[r]) {
					dst = append(dst, r)
				}
			}
		} else if !m.hasNull {
			for _, r := range idx[:n] {
				if c.Valid.Get(int(r)) && set.contains(vals[r]) {
					dst = append(dst, r)
				}
			}
		} else {
			for _, r := range idx[:n] {
				if !c.Valid.Get(int(r)) || set.contains(vals[r]) {
					dst = append(dst, r)
				}
			}
		}
	}
	if useAlt {
		w.scratch.agg.seededIdx2 = dst
	} else {
		w.scratch.agg.seededIdx = dst
	}

	return len(dst), dst, true, nil
}

// flatDictContains reports whether sorted flat column col contains target.
func flatDictContains(col *vec.Column, target []byte) bool {
	lo, hi := 0, col.Rows
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		c := bytes.Compare(col.Bytes(mid), target)
		if c < 0 {
			lo = mid + 1
		} else if c > 0 {
			hi = mid
		} else {
			return true
		}
	}

	return false
}

func (s *seededLimitState) narrowStr(w *worker, m *seededKeyMeta, n int, idx []uint32) (int, []uint32, bool, error) {
	ref := w.ref(m.path, vec.KindString)
	if ref == nil {
		if !m.hasNull {
			return 0, nil, true, nil
		}

		return n, idx, false, nil
	}
	// If the string column is dictionary-encoded and not yet decoded, check
	// only its dictionary head first to skip blocks with zero matching strings.
	if ref.Dict() && !m.hasNull && len(m.strs) <= 64 && w.state[m.path*kindSlots+int(vec.KindString)-1] != slotDecoded {
		ok, err := w.b.DecodeEntries(ref, &w.topDict)
		if err != nil {
			return 0, nil, false, err
		}
		if ok {
			anyHit := false
			for _, st := range m.strs {
				if flatDictContains(&w.topDict, st) {
					anyHit = true

					break
				}
			}
			if !anyHit {
				w.undecoded++
				w.partialCount = true

				return 0, nil, true, nil
			}
		}
	}
	if !ref.Dict() {
		return n, idx, false, nil
	}
	c, err := w.column(m.path, vec.KindString)
	if err != nil || c == nil || c.Layout != vec.Dict {
		return n, idx, false, err
	}
	dictLen := c.DictLen()
	w.entryBits = sized(w.entryBits, vec.BitmapWords(dictLen))
	clear(w.entryBits)
	matched := 0
	for _, st := range m.strs {
		if pos, exact := c.DictFind(st); exact {
			w.entryBits.Set(pos)
			matched++
		}
	}
	if matched == 0 && (!m.hasNull || c.Valid == nil) {
		return 0, nil, true, nil
	}
	if matched == dictLen && (c.Valid == nil || m.hasNull) {
		return n, idx, false, nil
	}
	dst := w.scratch.agg.seededIdx[:0]
	useAlt := len(idx) > 0 && cap(w.scratch.agg.seededIdx) > 0 && &w.scratch.agg.seededIdx[:1][0] == &idx[0]
	if useAlt {
		dst = w.scratch.agg.seededIdx2[:0]
	}
	if len(c.Codes8) != 0 {
		codes := c.Codes8
		if idx == nil {
			if c.Valid == nil {
				for r := 0; r < n; r++ {
					if w.entryBits.Get(int(codes[r])) {
						dst = append(dst, uint32(r))
					}
				}
			} else if !m.hasNull {
				for r := 0; r < n; r++ {
					if c.Valid.Get(r) && w.entryBits.Get(int(codes[r])) {
						dst = append(dst, uint32(r))
					}
				}
			} else {
				for r := 0; r < n; r++ {
					if !c.Valid.Get(r) || w.entryBits.Get(int(codes[r])) {
						dst = append(dst, uint32(r))
					}
				}
			}
		} else if c.Valid == nil {
			for _, r := range idx[:n] {
				if w.entryBits.Get(int(codes[r])) {
					dst = append(dst, r)
				}
			}
		} else if !m.hasNull {
			for _, r := range idx[:n] {
				if c.Valid.Get(int(r)) && w.entryBits.Get(int(codes[r])) {
					dst = append(dst, r)
				}
			}
		} else {
			for _, r := range idx[:n] {
				if !c.Valid.Get(int(r)) || w.entryBits.Get(int(codes[r])) {
					dst = append(dst, r)
				}
			}
		}
	} else {
		codes := c.Codes16
		if idx == nil {
			if c.Valid == nil {
				for r := 0; r < n; r++ {
					if w.entryBits.Get(int(codes[r])) {
						dst = append(dst, uint32(r))
					}
				}
			} else if !m.hasNull {
				for r := 0; r < n; r++ {
					if c.Valid.Get(r) && w.entryBits.Get(int(codes[r])) {
						dst = append(dst, uint32(r))
					}
				}
			} else {
				for r := 0; r < n; r++ {
					if !c.Valid.Get(r) || w.entryBits.Get(int(codes[r])) {
						dst = append(dst, uint32(r))
					}
				}
			}
		} else if c.Valid == nil {
			for _, r := range idx[:n] {
				if w.entryBits.Get(int(codes[r])) {
					dst = append(dst, r)
				}
			}
		} else if !m.hasNull {
			for _, r := range idx[:n] {
				if c.Valid.Get(int(r)) && w.entryBits.Get(int(codes[r])) {
					dst = append(dst, r)
				}
			}
		} else {
			for _, r := range idx[:n] {
				if !c.Valid.Get(int(r)) || w.entryBits.Get(int(codes[r])) {
					dst = append(dst, r)
				}
			}
		}
	}
	if useAlt {
		w.scratch.agg.seededIdx2 = dst
	} else {
		w.scratch.agg.seededIdx = dst
	}

	return len(dst), dst, true, nil
}

// runSeededLimit executes two-phase seeded-key aggregation for unordered
// GROUP BY ... LIMIT K plans.
func (x *execution) runSeededLimit(ctx context.Context, snap *colstore.Snapshot, scan colstore.ScanOptions, workers int) (colstore.ScanStats, error) {
	var total colstore.ScanStats
	s := x.seeded

	// Phase 1: scan serially until K distinct group keys are locked in (or the
	// snapshot ends with fewer than K distinct groups).
	phase1 := scan
	phase1.Workers = 1
	phase1.Ramp = false
	phase1.Kept = nil
	p1Stats, err := snap.Scan(ctx, phase1, x.seededPhase1Block)
	addScanStats(&total, p1Stats)
	if err != nil && !errors.Is(err, errSeeded) {
		return total, err
	}
	if !errors.Is(err, errSeeded) || s.stride == 0 {
		// Either all blocks were scanned with <= K groups, or stride == 0
		// (DISTINCT ... LIMIT K with no aggregate state to accumulate).
		return total, nil
	}

	// Freeze K keys and build per-key pruning metadata for Phase 2.
	s.buildMeta(x.q.agg)

	// Phase 2: scan all remaining blocks in parallel, probing only the K
	// frozen keys with zero new group allocations and zero partition merges.
	phase2 := scan
	phase2.Workers = workers
	phase2.Ramp = false
	phase2.Kept = nil
	prevSkip := scan.Skip
	phase2.Skip = func(p *part.Part, blk int) bool {
		if prevSkip != nil && prevSkip(p, blk) {
			return true
		}

		return s.wasVisited(p, blk)
	}
	if phase2.ByTime == 0 && phase2.Bound == nil && x.snapNeedsLocalBatchPrefetch(snap) {
		phase2.BatchFunc = x.execBatch
	}
	p2Stats, err := snap.Scan(ctx, phase2, x.seededPhase2Block)
	addScanStats(&total, p2Stats)

	return total, err
}

func (x *execution) evalSeededFilter(w *worker) (count int, idx []uint32, keep bool, err error) {
	q := x.q
	if q.filter == nil {
		return w.rows, nil, true, nil
	}
	if w.early > 0 {
		w.aheadEarly(false)
		if err := w.faulted(nil); err != nil {
			return 0, nil, false, err
		}
	}
	v, floor, err := w.evalBlock()
	if err != nil {
		return 0, nil, false, err
	}
	if floor != math.MinInt64 {
		w.partialCount = true
		if v == none {
			if w.misses != nil {
				w.misses.SetLatest(w.b.Index(), floor-1)
			}

			return 0, nil, false, nil
		}
	}
	switch sel := &w.sels[0]; {
	case v == none:
		if !w.decoded {
			w.undecoded++
		}
		x.empty(w)

		return 0, nil, false, nil
	case v == all:
		return w.rows, nil, true, nil
	default:
		idx = w.toIndexes(sel)
		count = len(idx)
	}
	switch count {
	case 0:
		x.empty(w)

		return 0, nil, false, nil
	case w.rows:
		idx = nil
	default:
		if w.pageMisses != nil && floor == math.MinInt64 {
			w.pageMisses.RememberRows(w.b.Index(), idx)
		}
	}

	return count, idx, true, nil
}

func (x *execution) seededPhase1Block(_ int, p *part.Part, b *part.Block) error {
	if err := x.check(); err != nil {
		return err
	}
	w := x.workers[0]
	if w == nil {
		w = newWorker(x)
		x.workers[0] = w
	}
	x.seeded.markVisited(p, b.Index())
	w.open(p, b)

	count, idx, keep, err := x.evalSeededFilter(w)
	if err != nil || !keep {
		return err
	}
	w.blocks++
	w.matched += int64(count)
	if w.filtered < len(w.wants) {
		b.Ahead(w.wants[w.filtered:])
	}
	if err := w.agg.seedBlock(x.seeded, count, idx); err != nil {
		return err
	}
	if x.seeded.table.Len() >= x.seeded.plan.limit {
		w.partialCount = true

		return errSeeded
	}

	return nil
}

func (x *execution) seededPhase2Block(slot int, p *part.Part, b *part.Block) error {
	if err := x.check(); err != nil {
		return err
	}
	w := x.workers[slot]
	if w == nil {
		w = newWorker(x)
		x.workers[slot] = w
	}
	w.open(p, b)
	s := x.seeded
	if s.skipBlock(w) {
		return nil
	}

	count, idx, keep, err := x.evalSeededFilter(w)
	if err != nil || !keep {
		return err
	}
	w.blocks++
	w.matched += int64(count)

	count, idx, narrowed, err := s.narrowBlock(w, count, idx)
	if err != nil {
		return err
	}
	if count == 0 {
		w.partialCount = true

		return nil
	}
	if narrowed {
		w.nextSelGen++
		w.selGen = w.nextSelGen
	}

	return w.agg.probeSeededBlock(s, count, idx)
}

// seedBlock collects up to s.plan.limit distinct keys into s.table and
// accumulates exact aggregate states for all rows of the block matching those
// keys into s.words.
func (a *aggWorker) seedBlock(s *seededLimitState, n int, idx []uint32) error {
	if _, _, err := a.classify(n, idx); err != nil {
		return err
	}
	parts := a.s.parts
	last := len(parts) - 1
	limit := s.plan.limit
	stride := a.stride
	rowsOnly := a.plan.rowsOnly
	rowsWord := a.plan.rows
	matchIdx := a.s.seededMatchIdx[:0]
	matchGid := a.s.seededGid[:0]

	for j := 0; j < n; j++ {
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		key := a.s.key[:0]
		for k := range parts {
			key = appendRowKey(key, &parts[k], j, r, k == last)
		}
		a.s.key = key
		h := keyHash(key)
		var id int
		if s.table.Len() < limit {
			prev := s.table.Len()
			id = s.table.IDHashed(key, h)
			if id == prev {
				if stride > 0 {
					s.words = append(s.words, a.plan.init...)
				}
				if stride == 0 && s.table.Len() == limit {
					// DISTINCT ... LIMIT K needs no aggregate accumulation.
					break
				}
			}
		} else {
			var ok bool
			id, ok = s.table.LookupHashed(key, h)
			if !ok {
				continue
			}
		}
		if rowsOnly {
			if rowsWord >= 0 {
				s.words[id*stride+rowsWord]++
			}
		} else if stride > 0 {
			matchIdx = append(matchIdx, uint32(r))
			matchGid = append(matchGid, uint32(id))
		}
	}
	a.s.seededMatchIdx = matchIdx
	a.s.seededGid = matchGid
	if !rowsOnly && len(matchIdx) > 0 {
		a.w.nextSelGen++
		a.w.selGen = a.w.nextSelGen
		if err := a.feed(&target{words: s.words, gid: matchGid}, len(matchIdx), matchIdx); err != nil {
			return err
		}
	}
	if a.err != nil {
		err := a.err
		a.err = nil

		return err
	}

	return a.charge()
}

// probeSeededBlock probes surviving rows against the frozen s.table and
// accumulates aggregate states into the worker's private seededWords array.
func (a *aggWorker) probeSeededBlock(s *seededLimitState, n int, idx []uint32) error {
	if _, _, err := a.classify(n, idx); err != nil {
		return err
	}
	nGroups := s.table.Len()
	stride := a.stride
	if len(a.seededWords) < nGroups*stride {
		a.seededWords = make([]int64, nGroups*stride)
		for g := 0; g < nGroups; g++ {
			copy(a.seededWords[g*stride:], a.plan.init)
		}
	}
	parts := a.s.parts
	last := len(parts) - 1
	rowsOnly := a.plan.rowsOnly
	rowsWord := a.plan.rows
	words := a.seededWords
	matchIdx := a.s.seededMatchIdx[:0]
	matchGid := a.s.seededGid[:0]

	for j := 0; j < n; j++ {
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		key := a.s.key[:0]
		for k := range parts {
			key = appendRowKey(key, &parts[k], j, r, k == last)
		}
		a.s.key = key
		id, ok := s.table.LookupHashed(key, keyHash(key))
		if !ok {
			continue
		}
		if rowsOnly {
			if rowsWord >= 0 {
				words[id*stride+rowsWord]++
			}
		} else {
			matchIdx = append(matchIdx, uint32(r))
			matchGid = append(matchGid, uint32(id))
		}
	}
	a.s.seededMatchIdx = matchIdx
	a.s.seededGid = matchGid
	if !rowsOnly && len(matchIdx) > 0 {
		a.w.nextSelGen++
		a.w.selGen = a.w.nextSelGen
		if err := a.feed(&target{words: words, gid: matchGid}, len(matchIdx), matchIdx); err != nil {
			return err
		}
	}
	if a.err != nil {
		err := a.err
		a.err = nil

		return err
	}

	return a.charge()
}

// finishSeededAggregate merges all Phase 2 workers' tiny [K*stride] state
// arrays into Phase 1's words and emits the <= K groups.
func (x *execution) finishSeededAggregate(ws []*worker, floats []bool) ([]*sink, error) {
	s := x.seeded
	nGroups := s.table.Len()
	if nGroups == 0 {
		return nil, nil
	}
	plan := x.q.agg
	stride := s.stride
	m := x.merger(0)
	if stride > 0 {
		for _, w := range ws {
			if len(w.agg.seededWords) == 0 {
				continue
			}
			for g := 0; g < nGroups; g++ {
				plan.merge(&m.own.heap, s.words[g*stride:(g+1)*stride], &w.agg.heap, w.agg.seededWords[g*stride:(g+1)*stride])
			}
		}
	}
	if err := m.emit(x, s.table, s.words, &m.own.heap, 0, nGroups, floats, nil); err != nil {
		return nil, err
	}

	return []*sink{&m.sink}, nil
}
