package exec

import (
	"encoding/binary"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// serialGroups is the number of groups up to which the tables of the
// workers are merged on one goroutine.
const serialGroups = 4096

// merger is the state one goroutine owns while it merges what the workers
// aggregated.
type merger struct {
	*mergeScratch
	arena     *mem.Arena
	set       *vec.HashSet128
	setAcct   mem.Account
	usersAcct mem.Account
	// own holds the groups that the merger is merging: those of one
	// partition after another that no worker merged groups into.
	own       groupPartition
	twoIntOwn twoIntPartition
	oneIntOwn oneIntPartition
	// lookup serves the merges of the groups that workers left staged.
	lookup lookup
	// users counts the distinct values per distinct count and shared group.
	users [][]int64
	sink  sink
}

// mergeScratch is the memory a merger keeps between queries.
type mergeScratch struct {
	batch          []colVec
	post           postEval
	having         havingEval
	twoIntWinWords []int64
	topWinWords    []int64
	// Reusable per-merger frame read buffers for native two-int spill merge.
	spillDst     []byte
	spillStored  []byte
	spillScratch []byte
	spillIntBuf  []int64
}

var mergeScratchPool mem.Pool[mergeScratch]

func (m *merger) held() int {
	if m.arena == nil {
		return 0
	}
	n := m.post.held() + m.having.held() + m.sink.held() + m.arena.Size() + m.own.held() + m.twoIntOwn.held() + m.oneIntOwn.held() + m.lookup.held() + 8*(cap(m.twoIntWinWords)+cap(m.topWinWords))
	if m.set != nil {
		n += m.set.Retained()
	}
	for i := range m.users {
		n += 8 * cap(m.users[i])
	}
	for i := range m.batch {
		n += m.batch[i].held()
	}

	return n
}

// merger returns the state of a merge goroutine, set up on first use.
func (x *execution) merger(slot int) *merger {
	m := &x.mergers[slot]
	if m.arena == nil {
		m.mergeScratch = mergeScratchPool.Get()
		for i := range m.batch {
			m.batch[i].reset()
		}
		for i := range m.post.tmp {
			m.post.tmp[i].reset()
		}
		m.post.rows = x.rows
		m.arena = mem.NewArenaWithBudget(x.budget, x.op)
		m.setAcct = mem.NewAccount(x.budget, x.op)
		m.usersAcct = mem.NewAccount(x.budget, x.op)
		m.own.acct = mem.NewAccount(x.budget, x.op)
		m.own.heap.init(m.arena)
		m.own.table = vec.NewByteTable(m.arena)
		m.sink.init(x.q)
		m.sink.initBudget(x.budget, x.op)
		m.sink.initSpill(x.spill, x.queryID, x)
	}

	return m
}

// finishAggregate merges the states of the workers, computes the columns of
// the groups and returns the sinks that received them.
func (x *execution) finishAggregate(ws []*worker) ([]*sink, error) {
	plan := x.q.agg
	stride := len(plan.words)
	slots := len(x.workers)
	x.mergers = make([]merger, slots)
	floats := make([]bool, len(plan.args))
	for _, w := range ws {
		w.agg.flushExtCoded()
	}
	if err := x.finishCoded(ws); err != nil {
		return nil, err
	}
	staged, total := false, 0
	for _, w := range ws {
		x.rows += w.matched
		for i, f := range w.agg.floats {
			floats[i] = floats[i] || f
		}
		staged = staged || w.agg.staged != nil
		total += w.agg.groups
	}
	if plan.chartDrop {
		return nil, nil
	}
	if plan.chart != nil {
		return x.finishChart(ws, floats, staged, total)
	}
	if x.seeded != nil {
		return x.finishSeededAggregate(ws, floats)
	}
	if sinks, handled, err := x.finishTwoIntAggregate(ws, floats); handled || err != nil {
		return sinks, err
	}
	if sinks, handled, err := x.finishOneIntAggregate(ws, floats); handled || err != nil {
		return sinks, err
	}
	// If integer fallback flushed records into generic staged partitions,
	// refresh staged/total before choosing the serial vs partitioned merge.
	if x.q.twoInt || x.q.oneInt {
		for _, w := range ws {
			staged = staged || w.agg.staged != nil
			total += w.agg.groups
		}
	}
	if x.keyEmbedded.Load() {
		if err := x.finishKeyEmbeddedAggregate(ws, floats); err != nil {
			return nil, err
		}
		var sinks []*sink
		for i := range x.mergers {
			if x.mergers[i].arena != nil {
				sinks = append(sinks, &x.mergers[i].sink)
			}
		}
		return sinks, nil
	}
	var distinct [][]int64
	if plan.distinct > 0 {
		if x.fusedDC != nil {
			x.fusedDC.mergeLocal(ws)
			total := x.fusedDC.count()
			distinct = make([][]int64, plan.distinct)
			for d := range distinct {
				distinct[d] = []int64{total}
			}
		} else {
			var err error
			if x.dSpilling.Load() {
				distinct, err = x.mergeSpilledDistinct(ws)
			} else {
				distinct, err = x.mergeDistinct(ws)
				defer func() {
					for _, u := range distinct {
						wordPool.Put(u)
					}
				}()
			}
			if err != nil {
				return nil, err
			}
		}
	}

	if x.spilling.Load() && len(plan.keys) > 0 && !plan.sharedOnly {
		if err := x.finishSpilledGroups(ws, floats, distinct); err != nil {
			return nil, err
		}
		var sinks []*sink
		for i := range x.mergers {
			if x.mergers[i].arena != nil {
				sinks = append(sinks, &x.mergers[i].sink)
			}
		}
		return sinks, nil
	}

	m := x.merger(0)
	own := &m.own
	switch {
	case len(plan.keys) == 0:
		words := append([]int64(nil), plan.init...)
		for _, w := range ws {
			plan.merge(&own.heap, words, &w.agg.heap, w.agg.words[:stride])
		}
		if len(plan.keyCols) == 0 || words[plan.rows] > 0 {
			if err := m.emit(x, nil, words, &own.heap, 0, 1, floats, distinct); err != nil {
				return nil, err
			}
		}
	case plan.sharedOnly:
		if x.shared.count.Load() <= mergeBatch {
			slots = 1
		}
		err := forEachChecked(x.ctx, x.budget, len(x.shared.shards), slots, func(slot, i int) error {
			sh := &x.shared.shards[i]
			if sh.table == nil {
				return nil
			}
			m := x.merger(slot)
			// emit reads just the global ID from each group's words.
			own := &m.own
			for base := 0; base < sh.table.Len(); base += mergeBatch {
				if err := x.ctx.Err(); err != nil {
					return err
				}
				groups := min(mergeBatch, sh.table.Len()-base)
				n := groups * stride
				own.words = wordPool.Grow(own.words[:0], n)[:n]
				if err := own.acct.SetNow(int64(own.held())); err != nil {
					return err
				}
				for g := range groups {
					own.words[g*stride+plan.group] = int64(sh.global(base + g))
				}
				if err := m.emit(x, sh.table, own.words, &own.heap, base, groups, floats, distinct); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	case !staged && total <= x.limits.SerialGroups:
		if len(ws) == 1 {
			if w := ws[0]; w.agg.groups > 0 {
				if err := m.emit(x, w.agg.table, w.agg.words, &w.agg.heap, 0, w.agg.groups, floats, distinct); err != nil {
					return nil, err
				}
			}
			break
		}
		for _, w := range ws {
			for g := 0; g < w.agg.groups; g++ {
				if g&1023 == 0 {
					if err := x.check(); err != nil {
						return nil, err
					}
				}
				var state []int64
				if stride > 0 {
					state = w.agg.words[g*stride : (g+1)*stride]
				}
				id := own.table.IDHashed(w.agg.table.Key(g), w.agg.table.KeyHash(g))
				if id == own.n {
					own.n++
					if stride > 0 {
						own.words = append(wordPool.Grow(own.words, stride), state...)
						if len(plan.states) != 0 {
							plan.adoptStates(&own.heap, own.words[id*stride:], &stateSource{heap: &w.agg.heap, words: state})
						}
					}

					continue
				}
				if stride > 0 {
					plan.merge(&own.heap, own.words[id*stride:(id+1)*stride], &w.agg.heap, state)
				}
			}
			if err := own.acct.Set(int64(own.held())); err != nil {
				return nil, err
			}
		}
		if own.n > 0 {
			if err := m.emit(x, own.table, own.words, &own.heap, 0, own.n, floats, distinct); err != nil {
				return nil, err
			}
		}
	default:
		if err := forEachChecked(x.ctx, x.budget, len(ws), slots, func(_, i int) error {
			ws[i].agg.spill()

			return x.check()
		}); err != nil {
			return nil, err
		}
		// A key lives in one partition, so a partition is complete once it
		// has what the workers left staged for it. The groups of a partition
		// that no worker merged any into while it scanned live no longer
		// than it takes to hand them on.
		err := forEachChecked(x.ctx, x.budget, 1<<x.partBits, slots, func(slot, p int) error {
			m := x.merger(slot)
			gp, cold := &m.own, false
			if x.parts != nil && x.parts[p].table != nil {
				gp, cold = &x.parts[p], true
			} else {
				gp.reset()
			}
			var mergeErr error
			for _, w := range ws {
				if w.agg.staged != nil {
					w.agg.staged.Chunks(p, func(chunk []byte) {
						if mergeErr != nil {
							return
						}
						mergeErr = gp.merge(plan, chunk, m.arena, &m.lookup, cold, x)
					})
					if mergeErr != nil {
						return mergeErr
					}
				}
			}
			if gp.n > 0 {
				if err := m.emit(x, gp.table, gp.words, &gp.heap, 0, gp.n, floats, distinct); err != nil {
					if cold {
						gp.release()
					}

					return err
				}
			}
			if cold {
				gp.release()
			}

			return x.check()
		})
		if err != nil {
			return nil, err
		}
	}
	var sinks []*sink
	for i := range x.mergers {
		if x.mergers[i].arena != nil {
			sinks = append(sinks, &x.mergers[i].sink)
		}
	}

	return sinks, nil
}

// mergeRecord folds the state of a staged group into dst.
func (ap *aggPlan) mergeRecord(dst []int64, state []byte) {
	for i, w := range ap.words {
		v := int64(binary.LittleEndian.Uint64(state[8*i:]))
		switch w.op {
		case wordSumInt:
			addInt128Words(dst[i:i+2], v, int64(binary.LittleEndian.Uint64(state[8*i+8:])))
		case wordMinInt:
			dst[i] = min(dst[i], v)
		case wordMaxInt:
			dst[i] = max(dst[i], v)
		case wordSumFloat:
			dst[i] = floatWord(wordFloat(dst[i]) + wordFloat(v))
		case wordMinFloat:
			dst[i] = floatWord(min(wordFloat(dst[i]), wordFloat(v)))
		case wordMaxFloat:
			dst[i] = floatWord(max(wordFloat(dst[i]), wordFloat(v)))
		case wordGroup:
			dst[i] = v
		case wordVarN:
			src := [3]int64{v, int64(binary.LittleEndian.Uint64(state[8*i+8:])), int64(binary.LittleEndian.Uint64(state[8*i+16:]))}
			mergeSpread(dst[i:i+3], src[:])
		case wordFirst, wordLast, wordEarliest, wordLatest, wordArgMin, wordArgMax, wordFirstRow:
			mergePick(dst[i:i+2], v, int64(binary.LittleEndian.Uint64(state[8*i+8:])), w.op.least())
		case wordSumIntHi, wordVarMean, wordVarM2, wordPickLoc, wordState:
		default:
			dst[i] += v
		}
	}
}

// genericTopKFilter describes an exact integer-valued primary sort column
// (COUNT(*), COUNT(col), or COUNT(DISTINCT col)) for register pre-filtering
// before materializing output columns or offering rows to the top-K heap.
type genericTopKFilter struct {
	outCol      int
	sortWord    int
	distinctIdx int
	groupWord   int
	desc        bool
}

func resolveGenericTopKFilter(q *query) (genericTopKFilter, bool) {
	ap := q.agg
	if ap == nil || q.having != nil || q.early || q.limit <= 0 || len(q.ranked) == 0 || len(ap.keys) == 0 {
		return genericTopKFilter{}, false
	}
	if q.post != nil && !q.postAfterTop {
		return genericTopKFilter{}, false
	}
	first := q.ranked[0]
	src := first.col - len(ap.keyCols)
	if src < 0 || src >= len(ap.outs) {
		return genericTopKFilter{}, false
	}
	out := &ap.outs[src]
	switch out.fn {
	case Count:
		w := out.rows
		if w < 0 {
			w = out.count
		}
		if w < 0 {
			return genericTopKFilter{}, false
		}

		return genericTopKFilter{
			outCol:      first.col,
			sortWord:    w,
			distinctIdx: -1,
			groupWord:   -1,
			desc:        first.desc,
		}, true
	case CountDistinct:
		if out.distinct < 0 || ap.group < 0 {
			return genericTopKFilter{}, false
		}

		return genericTopKFilter{
			outCol:      first.col,
			sortWord:    -1,
			distinctIdx: out.distinct,
			groupWord:   ap.group,
			desc:        first.desc,
		}, true
	default:
		return genericTopKFilter{}, false
	}
}

// emit computes the plan's columns for n groups, whose keys table numbers
// and whose states are in words and in h, and hands them to the merger's
// sink.
func (m *merger) emit(x *execution, table *vec.ByteTable, words []int64, h *stateHeap, base, n int, floats []bool, distinct [][]int64) error {
	if table != nil && m.sink.top.k > 0 && n > 64 {
		if spec, ok := resolveGenericTopKFilter(x.q); ok {
			return m.emitTopKFiltered(x, table, words, h, base, n, floats, distinct, spec)
		}
	}
	plan := x.q.agg
	// Keep decoding, post-projection and sink insertion bounded even for
	// a partition containing most of the groups.
	const batch = 4096
	for n > batch {
		cut := batch * len(plan.words)
		if err := m.emit(x, table, words[:cut], h, base, batch, floats, distinct); err != nil {
			return err
		}
		n -= batch
		base += batch
		words = words[cut:]
	}
	if err := x.check(); err != nil {
		return err
	}
	keyCols := len(plan.keyCols)
	varKeys := len(plan.keys)
	m.batch = fit(m.batch, len(plan.names))
	for i, kc := range plan.keyCols {
		// A sink that keeps few rows reads the keys of those alone.
		switch {
		case kc.varIdx < 0 && m.sink.top.k > 0:
			m.batch[i].viewConst(kc.val, n)
		case kc.varIdx < 0:
			m.batch[i].fillConst(kc.val, n)
		case m.sink.top.k > 0:
			m.batch[i].view(table, base, kc.varIdx, varKeys, n)
		default:
			m.batch[i].reset()
		}
	}
	if varKeys > 0 && m.sink.top.k == 0 {
		if varKeys == keyCols {
			for g := 0; g < n; g++ {
				decodeKey(table.Key(base+g), m.batch[:varKeys])
			}
		} else {
			for g := 0; g < n; g++ {
				decodeKeyAt(table.Key(base+g), m.batch, plan.varCol)
			}
		}
	}
	for i := range plan.outs {
		plan.column(&plan.outs[i], words, h, n, floats, distinct, &m.batch[keyCols+i])
	}
	out := m.batch
	if x.q.having != nil && !x.q.early {
		out = m.having.run(x.q, out, n)
		n = out[0].len()
	}
	if x.q.post != nil && !x.q.early && !x.q.postAfterTop {
		out = m.post.run(x.q, out, n)
	}

	err := m.sink.add(out)
	for i := range m.batch[:keyCols] {
		m.batch[i].keys, m.batch[i].isConst, m.batch[i].constVal = nil, false, Value{}
	}

	return err
}

// emitTopKFiltered pre-filters groups in registers using the primary integer
// sort column (COUNT or COUNT(DISTINCT)) against the current top-K heap root
// so losing groups skip column materialization, key decoding, and heap probing.
func (m *merger) emitTopKFiltered(x *execution, table *vec.ByteTable, words []int64, h *stateHeap, base, n int, floats []bool, distinct [][]int64, spec genericTopKFilter) error {
	plan := x.q.agg
	stride := len(plan.words)
	top := &m.sink.top
	kLimit := top.k

	var winIdx [64]int
	winWords := m.topWinWords[:0]
	if need := 64 * stride; cap(winWords) < need {
		winWords = make([]int64, 0, need)
		m.topWinWords = winWords
	}
	winN := 0

	var rootVal int64
	full := false
	refreshRoot := func() {
		if len(top.rows) == kLimit && top.rows[0][spec.outCol].Kind == vec.KindInt {
			full = true
			rootVal = top.rows[0][spec.outCol].Int
		} else {
			full = false
		}
	}
	refreshRoot()

	flush := func() error {
		if winN == 0 {
			return nil
		}
		err := m.emitIndexed(x, table, winIdx[:winN], winWords, h, floats, distinct)
		winN = 0
		winWords = winWords[:0]
		refreshRoot()

		return err
	}

	desc := spec.desc
	if spec.distinctIdx < 0 {
		sw := spec.sortWord
		for g := 0; g < n; g++ {
			if g&4095 == 0 {
				if err := x.check(); err != nil {
					return err
				}
			}
			v := words[g*stride+sw]
			if full && v != rootVal && (v > rootVal) != desc {
				continue
			}
			winIdx[winN] = base + g
			winN++
			if stride > 0 {
				winWords = append(winWords, words[g*stride:(g+1)*stride]...)
			}
			if winN == len(winIdx) || (!full && len(top.rows)+winN == kLimit) {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	} else {
		counts := distinct[spec.distinctIdx]
		gw := spec.groupWord
		for g := 0; g < n; g++ {
			if g&4095 == 0 {
				if err := x.check(); err != nil {
					return err
				}
			}
			v := counts[words[g*stride+gw]]
			if full && v != rootVal && (v > rootVal) != desc {
				continue
			}
			winIdx[winN] = base + g
			winN++
			if stride > 0 {
				winWords = append(winWords, words[g*stride:(g+1)*stride]...)
			}
			if winN == len(winIdx) || (!full && len(top.rows)+winN == kLimit) {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}

	return flush()
}

func (m *merger) emitIndexed(x *execution, table *vec.ByteTable, idxs []int, words []int64, h *stateHeap, floats []bool, distinct [][]int64) error {
	plan := x.q.agg
	n := len(idxs)
	keyCols := len(plan.keyCols)
	varKeys := len(plan.keys)
	m.batch = fit(m.batch, len(plan.names))
	for i, kc := range plan.keyCols {
		if kc.varIdx < 0 {
			m.batch[i].viewConst(kc.val, n)
		} else {
			m.batch[i].reset()
		}
	}
	if varKeys == keyCols {
		for _, id := range idxs {
			decodeKey(table.Key(id), m.batch[:varKeys])
		}
	} else {
		for _, id := range idxs {
			decodeKeyAt(table.Key(id), m.batch, plan.varCol)
		}
	}
	for i := range plan.outs {
		plan.column(&plan.outs[i], words, h, n, floats, distinct, &m.batch[keyCols+i])
	}
	err := m.sink.add(m.batch)
	for i := range m.batch[:keyCols] {
		m.batch[i].keys, m.batch[i].isConst, m.batch[i].constVal = nil, false, Value{}
	}

	return err
}

// distinctRecord is the size of a record of a log of distinct values: one
// word of the value's hash, mixed with its group, the length of the rest in
// a byte, the other word of the hash and the group.
const distinctRecord = vec.PairSize

// countDistinct adds the values of a chunk of a log of distinct values to
// set and counts those it did not hold by their groups in users, which it
// returns with room for every group it met.
func countDistinct(set *vec.HashSet128, chunk []byte, users []int64, acct *mem.Account, x *execution) ([]int64, error) {
	const batch = 256 * distinctRecord
	for at := 0; at < len(chunk); {
		if err := x.check(); err != nil {
			return users, err
		}
		end := min(at+batch, len(chunk))
		if set.Large() {
			for i := at; i < end; i += distinctRecord {
				set.Warm(binary.LittleEndian.Uint64(chunk[i:]), binary.LittleEndian.Uint64(chunk[i+9:]))
			}
		}
		for ; at < end; at += distinctRecord {
			if !set.Add(binary.LittleEndian.Uint64(chunk[at:]), binary.LittleEndian.Uint64(chunk[at+9:])) {
				continue
			}
			group := int(binary.LittleEndian.Uint32(chunk[at+17:]))
			for group >= len(users) {
				users = append(users, 0)
			}
			users[group]++
		}
		if x.budget != nil {
			if r := int64(set.Retained()); r != acct.Held() {
				if err := acct.SetNow(r); err != nil {
					return users, err
				}
			}
		}
	}

	return users, nil
}

// mergeDistinct counts the distinct values that the workers logged, per
// distinct count and shared group id.
func (x *execution) mergeDistinct(ws []*worker) ([][]int64, error) {
	plan := x.q.agg
	groups := 1
	if x.shared != nil {
		groups = int(x.shared.count.Load())
	}
	// Equal values of a group land in the same partition, so partitions
	// count independently and their counts add up.
	err := forEachChecked(x.ctx, x.budget, plan.distinct<<partitionBits, len(x.mergers), func(slot, i int) error {
		m := x.merger(slot)
		if m.set == nil {
			m.set = vec.NewHashSet128()
			if err := m.usersAcct.ReserveNow(int64(plan.distinct * groups * 8)); err != nil {
				return err
			}
			m.users = make([][]int64, plan.distinct)
			for d := range m.users {
				u := wordPool.Get(groups)
				clear(u)
				m.users[d] = u
			}
		}
		d, partition := i>>partitionBits, i&(1<<partitionBits-1)
		// The values that workers counted while they scanned are in the
		// set they shared; the others last no longer than their count.
		set, setAcct, sharedPart := m.set, &m.setAcct, false
		if x.dparts != nil && x.dparts[i].set != nil {
			set, setAcct, sharedPart = x.dparts[i].set, &x.dparts[i].acct, true
		} else {
			set.Clear()
		}
		var countErr error
		for _, w := range ws {
			w.agg.dlogs[d].Chunks(partition, func(chunk []byte) {
				if countErr != nil {
					return
				}
				m.users[d], countErr = countDistinct(set, chunk, m.users[d], setAcct, x)
			})
			if countErr != nil {
				return countErr
			}
		}
		if sharedPart {
			x.dparts[i].set.Release()
			x.dparts[i].set = nil
			x.dparts[i].acct.ReleaseAll()
		}

		return nil
	})
	if err != nil {
		return nil, err
	}
	out := make([][]int64, plan.distinct)
	for d := range out {
		u := wordPool.Get(groups)
		clear(u)
		out[d] = u
		if groups >= 65536 && len(x.mergers) > 1 {
			const chunk = 16384
			nChunks := (groups + chunk - 1) / chunk
			_ = forEachChecked(x.ctx, x.budget, nChunks, len(x.mergers), func(_, c int) error {
				lo := c * chunk
				hi := min(lo+chunk, groups)
				dst := out[d][lo:hi]
				for i := range x.mergers {
					if x.mergers[i].users == nil {
						continue
					}
					src := x.mergers[i].users[d]
					if lo < len(src) {
						sub := src[lo:min(hi, len(src))]
						for k, v := range sub {
							dst[k] += v
						}
					}
				}
				for _, w := range ws {
					if w.agg.users == nil {
						continue
					}
					src := w.agg.users[d]
					if lo < len(src) {
						sub := src[lo:min(hi, len(src))]
						for k, v := range sub {
							dst[k] += v
						}
					}
				}

				return nil
			})
			if err := x.check(); err != nil {
				return nil, err
			}

			continue
		}
		for i := range x.mergers {
			if x.mergers[i].users == nil {
				continue
			}
			for g, n := range x.mergers[i].users[d] {
				if g&4095 == 0 {
					if err := x.check(); err != nil {
						return nil, err
					}
				}
				out[d][g] += n
			}
		}
		for _, w := range ws {
			if w.agg.users == nil {
				continue
			}
			for g, n := range w.agg.users[d] {
				if g&4095 == 0 {
					if err := x.check(); err != nil {
						return nil, err
					}
				}
				out[d][g] += n
			}
		}
	}

	return out, nil
}
