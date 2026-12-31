package exec

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// partitionBits splits distinct values into partitions that merge
	// independently with a cache-sized set each.
	partitionBits = 8
	// maxCodes bounds the combinations of key codes a block may resolve
	// through a table indexed by code.
	maxCodes = 1 << 16
)

// maxTableGroups is the number of groups a worker's table holds before the
// worker hands them to the partitions that all workers share.
const maxTableGroups = 1 << 16

type partMode uint8

const (
	// partNull: no row has the key.
	partNull partMode = iota
	// partConst: the rows that have the key share one string.
	partConst
	// partDict: a dictionary code per row.
	partDict
	// partInts: integers within a narrow range.
	partInts
	// partBytes: a string per row.
	partBytes
	// partRows: anything else, read row by row.
	partRows
	// partShared: a code of the dictionary of the part per row.
	partShared
)

// keyPart is how one key expression presents itself in a block.
type keyPart struct {
	mode partMode
	kind vec.Kind
	col  *vec.Column
	val  []byte
	// card is the number of codes the part takes; a nullable part uses the
	// last one for rows without the key, which absent tags as null or as
	// missing.
	card     int
	nullable bool
	absent   byte
	// ints holds the values of a partInts; one is set when they all equal
	// lo.
	ints []int64
	one  bool
	lo   int64
	// step is what the values of a partInts are multiples of, counted
	// from lo; stepMul/stepShift accelerate division by step when stepFast is set.
	step      int64
	stepMul   uint64
	stepShift uint8
	stepFast  bool
	// dense is set when the part's columns and ints hold one value per
	// selected row instead of one per block row.
	dense bool
	// computed is set for integers that evalInt gave, one per selected row;
	// valid then marks the rows that have a value, nil when all do.
	computed bool
	valid    []uint8
	// cols are the columns of a partRows by kind.
	cols [kindSlots + 1]*vec.Column
	// counts, when set, holds the rows of every entry of a partDict whose
	// column was read without the codes of its rows; held is the column
	// that was read so.
	counts []uint32
	held   vec.Column
	// codes holds the code of every row of a partShared in dict, the
	// dictionary of the part; a row without the key has the code that
	// follows the last one. wide is set when the dictionary has more codes
	// than a block resolves through a table: the part then takes one code
	// among those of the other keys, and its rows are grouped by its own.
	codes []uint32
	dict  *part.Dictionary
	wide  bool
	// rawFloat keeps floats tagged as tagFloat even when they equal integers,
	// preserving Cast formatting on chart series keys.
	rawFloat bool

	buf  []int64
	vbuf []uint8
}

// aggScratch is the aggregation memory a worker keeps between queries.
type aggScratch struct {
	parts   []keyPart
	time    timeScratch
	gid     []uint32
	gid2    []uint32
	idx2    []uint32
	locRows []uint32
	codes   []uint16
	tmp     []uint16
	hist    []uint32
	cache   []int32
	key     []byte
	rec     []byte
	dense   []int64
	// textInts and textFloats hold the numbers that strings of a block
	// hold, for the groups in textIntGroups and textFloatGroups.
	textInts        []int64
	textFloats      []float64
	textIntGroups   []uint32
	textFloatGroups []uint32
	// hashes holds the hash of each entry of a dictionary.
	hashes []uint64
	// added holds, for every entry of a dictionary, the group that last
	// counted it as a distinct value, plus one.
	added []uint32
	// okeys and ohas hold, per order of the plan and row of the block, the
	// key that orders the row and whether it has one.
	okeys [][]int64
	ohas  [][]uint8

	// The groups of a block that goes to the partitions without the table:
	// the encoded keys or the rows they start at, their hashes, states and
	// shared ids.
	lkeys   []byte
	lends   []uint32
	lrows   []uint32
	lhash   []uint64
	lwords  []int64
	lglobal []uint32
	lstarts []uint32 // first selected row of each count-only run, followed by n
	// lookup serves the merges of the worker's groups into the partitions,
	// and busy lists the partitions that another worker held meanwhile.
	lookup lookup
	busy   []uint32

	// wide is the key that the open block groups by the codes of the
	// dictionary of its part, or -1; picked holds those codes for the
	// selected rows, ckeys the key of every group of the block and value a
	// string of the dictionary.
	wide   int
	picked []uint32
	ckeys  []uint64
	value  []byte

	// Buffers for two-phase seeded-key LIMIT aggregation.
	seededIdx      []uint32
	seededIdx2     []uint32
	seededMatchIdx []uint32
	seededGid      []uint32

	twoIntK0 []int64
	twoIntK1 []int64
	twoIntH  []uint64
}

// empty truncates every buffer, so that held counts the ones a query fills.
func (s *aggScratch) empty() {
	s.gid, s.gid2, s.idx2, s.locRows, s.hist, s.cache = s.gid[:0], s.gid2[:0], s.idx2[:0], s.locRows[:0], s.hist[:0], s.cache[:0]
	s.codes, s.tmp, s.key, s.rec, s.dense = s.codes[:0], s.tmp[:0], s.key[:0], s.rec[:0], s.dense[:0]
	s.lstarts = s.lstarts[:0]
	s.hashes = s.hashes[:0]
	s.lkeys, s.lends, s.lrows, s.lhash, s.lwords, s.lglobal = s.lkeys[:0], s.lends[:0], s.lrows[:0], s.lhash[:0], s.lwords[:0], s.lglobal[:0]
	s.picked, s.ckeys, s.value = s.picked[:0], s.ckeys[:0], s.value[:0]
	s.seededIdx, s.seededIdx2, s.seededMatchIdx, s.seededGid = s.seededIdx[:0], s.seededIdx2[:0], s.seededMatchIdx[:0], s.seededGid[:0]
	s.twoIntK0, s.twoIntK1, s.twoIntH = s.twoIntK0[:0], s.twoIntK1[:0], s.twoIntH[:0]
	for i := range s.parts {
		s.parts[i].buf, s.parts[i].vbuf = s.parts[i].buf[:0], s.parts[i].vbuf[:0]
	}
	for i := range s.okeys {
		s.okeys[i], s.ohas[i] = s.okeys[i][:0], s.ohas[i][:0]
	}
}

func (s *aggScratch) held() int {
	n := 4*(used(s.gid)+used(s.gid2)+used(s.idx2)+used(s.locRows)+used(s.hist)+used(s.cache)+used(s.lends)+used(s.lrows)+used(s.lglobal)+used(s.lstarts)) +
		2*(used(s.codes)+used(s.tmp)) + used(s.key) + used(s.rec) + used(s.lkeys) +
		8*(used(s.dense)+used(s.lhash)+used(s.lwords)+used(s.hashes)) + s.lookup.held() + 4*cap(s.busy) +
		4*used(s.picked) + 8*used(s.ckeys) + used(s.value) +
		4*(used(s.seededIdx)+used(s.seededIdx2)+used(s.seededMatchIdx)+used(s.seededGid)) +
		8*(used(s.twoIntK0)+used(s.twoIntK1)+used(s.twoIntH))
	for i := range s.parts {
		n += 8*used(s.parts[i].buf) + used(s.parts[i].vbuf)
	}
	for i := range s.okeys {
		n += 8*used(s.okeys[i]) + used(s.ohas[i])
	}

	return n
}

// target is where a block's rows are aggregated: the states in words and
// the group of each selected row.
type target struct {
	words []int64
	// gid is the group of each selected row, or nil when every row is in
	// group one.
	gid []uint32
	one int
	// global maps a group to the id every worker shares for it.
	global []uint32
	// Key lookup fields used only when x.keyEmbedded is active.
	localPart *keyPart
	inPlace   bool
	fromTable bool
}

// aggWorker is the aggregation state of one worker for one query.
type aggWorker struct {
	w      *worker
	s      *aggScratch
	plan   *aggPlan
	stride int
	// table numbers the groups whose states are in words.
	table  *vec.ByteTable
	words  []int64
	global []uint32
	groups int
	// heap holds the states of variable size of the groups the worker has
	// in memory.
	heap stateHeap
	// staged holds the groups that wait to be merged into the partitions
	// that all workers share, and order is the worker's turn among those
	// that merged some while they scanned, from one.
	staged *vec.KeyPartitions
	order  int
	// dlogs hold the values of each distinct count that wait to be counted,
	// and users the values that the worker counted while it scanned, per
	// distinct count and shared group.
	dlogs []*vec.KeyPartitions
	users [][]int64
	// sp holds out-of-core spill arenas and file handles; nil when spilling is
	// disabled so in-RAM workers pay zero struct bloat or GC scan cost.
	sp *aggWorkerSpill
	// floats records which arguments read a float.
	floats []bool
	one    [1]uint32
	// streaming is set when groups arrive in key order, which counts
	// distinct values without logging them; counted is then the argument
	// whose estimated distinct count the key order gives exactly, or -1.
	streaming bool
	counted   int
	// times is the time column of the open block for picks by time.
	times *vec.Column
	// coded is what the worker aggregates by the codes of part
	// dictionaries.
	coded codedWorker
	// seededWords holds per-worker aggregate state words for the K frozen
	// keys in two-phase seeded-key LIMIT execution.
	seededWords []int64
	seeded      bool
	// twoIntTable/twoIntWords/twoIntStaged hold flat [2]int64 groups when
	// q.twoInt is active. usedGeneric marks that a block fell back to the
	// generic ByteTable/KeyPartitions path.
	twoIntTable  *vec.Int2Table
	twoIntWords  []int64
	twoIntStaged *vec.Int2Partitions
	oneIntTable  *vec.Int1Table
	oneIntWords  []int64
	oneIntStaged *vec.Int1Partitions
	usedGeneric  bool
	// highCard marks that block-dictionary folding observed low cross-block
	// key reuse, so subsequent high-cardinality dictionary blocks stream
	// pre-aggregated entries directly to KeyPartitions without ByteTable churn.
	highCard bool
	// err is what kept a string of a dictionary from being read where
	// nothing returns an error.
	err  error
	acct mem.Account
}

func (a *aggWorker) init(w *worker) {
	a.w, a.s, a.plan = w, &w.scratch.agg, w.q.agg
	a.seeded = w.x.seeded != nil
	a.acct.Init(w.x.budget, w.x.op)
	a.stride = len(a.plan.words)
	tableArena := w.arena
	if w.x.spill != nil && w.x.budget != nil {
		a.sp = &aggWorkerSpill{tableArena: mem.NewArenaWithBudget(w.x.budget, w.x.op)}
		tableArena = a.sp.tableArena
	}
	a.heap.init(tableArena)
	a.floats = make([]bool, len(a.plan.args))
	a.s.parts = fit(a.s.parts, len(a.plan.keys))
	a.s.okeys, a.s.ohas = fit(a.s.okeys, len(a.plan.orders)), fit(a.s.ohas, len(a.plan.orders))
	a.streaming, a.counted = w.x.streaming, -1
	if a.streaming {
		a.counted = w.q.ordered.estimated
	}
	for i := 0; i < a.plan.distinct && !a.streaming && w.q.fusedDC == nil; i++ {
		da := w.arena
		if a.sp != nil {
			da = mem.NewArenaWithBudget(w.x.budget, w.x.op)
			a.sp.dlogArenas = append(a.sp.dlogArenas, da)
		}
		a.dlogs = append(a.dlogs, vec.NewKeyPartitions(da, partitionBits))
	}
	if len(a.plan.keys) == 0 {
		a.words = append(mem.Grow(tableArena, a.words, a.stride), a.plan.init...)
		a.groups = 1
	}
	a.coded.init(a)
}

func (a *aggWorker) tableArena() *mem.Arena {
	if a.sp != nil {
		if a.sp.tableArena == nil {
			a.sp.tableArena = mem.NewArenaWithBudget(a.w.x.budget, a.w.x.op)
			a.heap.init(a.sp.tableArena)
		}
		return a.sp.tableArena
	}
	return a.w.arena
}

// group returns the worker's number for the group with the encoded key.
func (a *aggWorker) group(key []byte, h uint64) int {
	if a.table == nil {
		a.table = vec.NewByteTable(a.tableArena())
	}
	id := a.table.IDHashed(key, h)
	if id != a.groups {
		return id
	}
	a.groups++
	if a.stride > 0 {
		if cap(a.words)-len(a.words) < a.stride {
			old := cap(a.words)
			a.words = wordPool.Grow(a.words, a.stride)
			_ = a.acct.ReserveNow(8 * int64(cap(a.words)-old))
		}
		a.words = append(a.words, a.plan.init...)
		if a.plan.group >= 0 {
			shared := a.w.x.shared.id(a.w, key, h)
			a.global = append(mem.Grow(a.tableArena(), a.global, 1), shared)
			a.words[id*a.stride+a.plan.group] = int64(shared)
		}
	}

	return id
}

// groupDeferred is like group but leaves sharedGroups ID assignment to a
// subsequent batched sharedTableRange(before, a.groups) call.
func (a *aggWorker) groupDeferred(key []byte, h uint64) int {
	if a.table == nil {
		a.table = vec.NewByteTable(a.tableArena())
	}
	id := a.table.IDHashed(key, h)
	if id != a.groups {
		return id
	}
	a.groups++
	if a.stride > 0 {
		if cap(a.words)-len(a.words) < a.stride {
			old := cap(a.words)
			a.words = wordPool.Grow(a.words, a.stride)
			_ = a.acct.ReserveNow(8 * int64(cap(a.words)-old))
		}
		a.words = append(a.words, a.plan.init...)
		if a.plan.group >= 0 {
			a.global = append(mem.Grow(a.tableArena(), a.global, 1), 0)
		}
	}

	return id
}

// spill hands the table's groups to the partitions that all workers share.
func (a *aggWorker) spill() {
	if a.groups == 0 || a.table == nil {
		return
	}
	x := a.w.x
	if !a.plan.sharedOnly || x.keyEmbedded.Load() {
		for g := 0; g < a.groups; g++ {
			if g&1023 == 0 && x.check() != nil {
				return
			}
			var words []int64
			if a.stride > 0 {
				words = a.words[g*a.stride : (g+1)*a.stride]
			}
			a.stage(a.table.KeyHash(g), 0, false, a.table.Key(g), words)
		}
	}
	// When spilling to disk, drop the worker's table arena slabs immediately
	// so RAM is returned to the budget.
	if a.sp != nil && (x.spilling.Load() || x.shouldSpill()) {
		a.table.Release()
		a.table = nil
		if a.words != nil {
			wordPool.Put(a.words)
			a.words = nil
		}
		a.global = nil
		a.groups = 0
		if a.sp.tableArena != nil {
			a.heap.drop()
			a.sp.tableArena.Free()
			a.heap.init(a.sp.tableArena)
		}
		return
	}
	// Every state the heap holds belonged to a group of the table.
	a.heap.reset()
	a.table.Clear()
	a.words, a.global, a.groups = a.words[:0], a.global[:0], 0
}

// charge syncs non-arena aggregation buffers against the query budget.
func (a *aggWorker) charge() error {
	b := a.w.x.budget
	if b == nil {
		return nil
	}
	n := int64(a.coded.held())
	if a.w.ext != nil {
		n += int64(a.w.ext.coded.held())
	}
	if a.table != nil {
		n += int64(a.table.Retained()) + 8*int64(cap(a.words))
	}
	if a.twoIntTable != nil {
		n += int64(a.twoIntTable.Retained()) + 8*int64(cap(a.twoIntWords))
	}
	if a.oneIntTable != nil {
		n += int64(a.oneIntTable.Retained()) + 8*int64(cap(a.oneIntWords))
	}
	for _, u := range a.users {
		n += 8 * int64(cap(u))
	}
	if err := a.acct.Set(n); err != nil {
		return err
	}

	return b.Err()
}

// canHistogramSel reports whether all group keys are direct column references
// that classify without a materialized row-index slice.
func (a *aggWorker) canHistogramSel() bool {
	w := a.w
	for _, e := range a.plan.keys {
		if e.op != OpColumn {
			return false
		}
		if w.blockHasRest && e.path != w.q.restPath && w.q.paths[e.path] != part.TimePath {
			return false
		}
	}

	return true
}

// blockSel aggregates the n rows selected by s directly from its selection
// bitmap when the block's variable group keys support direct histogramming,
// falling back to materializing row indexes only when needed.
func (a *aggWorker) blockSel(n int, s *selection) error {
	if err := a.coded.open(); err != nil {
		return err
	}
	if len(a.plan.keys) == 0 {
		if a.plan.rows >= 0 {
			a.words[a.plan.rows] += int64(n)
		}

		return a.charge()
	}
	if a.skipNullSeries() {
		return nil
	}
	codes, domain, err := a.classify(n, nil)
	if err != nil {
		return err
	}
	if cs := a.plan.chart; cs != nil && !cs.UseNull && a.s.parts[cs.SeriesKey].mode == partNull {
		return nil
	}
	if codes && a.s.wide < 0 {
		switch {
		case domain == 1:
			g := a.group(a.codeKey(0))
			if a.plan.rows >= 0 {
				a.words[g*a.stride+a.plan.rows] += int64(n)
			}

			return a.finishBlock(nil)
		case a.plan.rowsOnly && a.histogramSel(s, domain):
			return a.finishBlock(nil)
		}
	}
	idx := a.w.toIndexes(s)

	return a.blockClassified(n, idx, codes, domain)
}

// block aggregates the n selected rows of the open block, the rows listed
// in idx or every row when idx is nil.
func (a *aggWorker) block(n int, idx []uint32) error {
	if err := a.coded.open(); err != nil {
		return err
	}
	if len(a.plan.keys) == 0 {
		if err := a.feed(&target{words: a.words, global: a.one[:]}, n, idx); err != nil {
			return err
		}

		return a.charge()
	}
	if a.skipNullSeries() {
		return nil
	}
	if a.w.ext != nil {
		if done, err := a.tryExtCodedBlock(n, idx); done || err != nil {
			if err != nil {
				return err
			}

			return a.charge()
		}
	}
	codes, domain, err := a.classify(n, idx)
	if err != nil {
		return err
	}
	if cs := a.plan.chart; cs != nil && !cs.UseNull && a.s.parts[cs.SeriesKey].mode == partNull {
		return nil
	}

	return a.blockClassified(n, idx, codes, domain)
}

func (a *aggWorker) blockClassified(n int, idx []uint32, codes bool, domain int) error {
	var err error
	if a.w.x.q.twoInt && a.w.ext == nil && !a.streaming {
		if handled, err := a.tryTwoIntBlock(n, idx); handled || err != nil {
			return err
		}
	}
	if a.w.x.q.oneInt && a.w.ext == nil && !a.streaming {
		if handled, err := a.tryOneIntBlock(n, idx, codes, domain); handled || err != nil {
			return err
		}
	}
	if a.s.wide >= 0 && codes {
		if done, err := a.codedBlock(n, idx, domain); done || err != nil {
			if err != nil {
				return err
			}

			return a.charge()
		}
	}
	if a.s.wide >= 0 || !codes {
		// The keys are read row by row, a column of codes as its strings.
		for k, e := range a.plan.keys {
			if p := &a.s.parts[k]; p.mode == partShared {
				if err := a.spell(e, p); err != nil {
					return err
				}
			}
		}
		if err := a.byRow(n, idx); err != nil {
			return err
		}

		return a.charge()
	}
	switch {
	case domain == 1:
		g := a.group(a.codeKey(0))
		err = a.feed(&target{words: a.words, one: g, global: a.global, fromTable: true}, n, idx)
	case a.plan.rowsOnly:
		a.histogram(n, idx, domain)
	case len(a.s.parts) == 1 && a.s.parts[0].mode == partDict && a.plan.distinct == 0 &&
		len(a.plan.states) == 0 && !a.plan.picks && a.stride > 0 && a.plan.rows >= 0 && domain > 64:
		err = a.blockDictWords(n, idx, domain)
	case a.plan.sharedOnly && len(a.s.parts) == 1 && a.s.parts[0].mode == partDict && !a.streaming && !a.w.x.keyEmbedded.Load():
		err = a.sharedDictOnly(n, idx, domain)
	default:
		s := a.s
		lc := a.codes(n, idx)
		s.cache = sized(s.cache, domain)
		cache := s.cache
		for i := range cache {
			cache[i] = -1
		}
		s.gid = sized(s.gid, n)
		gid := s.gid
		before := a.groups
		deferShared := a.plan.group >= 0
		for j, c := range lc {
			g := cache[c]
			if g < 0 {
				if deferShared {
					g = int32(a.groupDeferred(a.codeKey(int(c))))
				} else {
					g = int32(a.group(a.codeKey(int(c))))
				}
				cache[c] = g
			}
			gid[j] = uint32(g)
		}
		if deferShared && a.groups > before {
			a.sharedTableRange(before, a.groups)
		}
		err = a.feed(&target{words: a.words, gid: gid, global: a.global, fromTable: true}, n, idx)
	}

	return a.finishBlock(err)
}

func (a *aggWorker) finishBlock(err error) error {
	// Keys too long for the table to hold many of count as that many.
	if a.groups > a.w.x.limits.TableGroups || (a.table != nil && a.table.Full()) || (a.groups > 0 && a.w.x.shouldSpill()) {
		a.spill()
		if a.staged != nil && a.w.x.shouldSpill() {
			a.spillStagedToDisk()
		}
	}
	if err == nil {
		err, a.err = a.err, nil
	}
	if err == nil {
		err = a.charge()
	}

	return err
}

// skipNullSeries reports whether the open block can be skipped because
// ChartSeries drops null series and the series column has no non-null values.
func (a *aggWorker) skipNullSeries() bool {
	cs := a.plan.chart
	if cs == nil || cs.UseNull {
		return false
	}
	e := a.plan.keys[cs.SeriesKey]

	return e.op == OpColumn && a.columnAbsent(e)
}

// columnAbsent reports whether column e holds no non-null value in the open
// block.
func (a *aggWorker) columnAbsent(e *sexpr) bool {
	w := a.w
	if w.blockHasRest && e.path != w.q.restPath && w.q.paths[e.path] != part.TimePath {
		return false
	}
	if e.kind == KindAny {
		for k := vec.KindBool; k <= vec.KindVariant; k++ {
			if w.has(e.path, k) {
				return false
			}
		}

		return true
	}

	return e.kind == vec.KindNull || !w.has(e.path, e.kind)
}

// classify works out how each key presents itself in the block. It reports
// whether every combination of key values has a small code, and how many
// such codes there are.
func (a *aggWorker) classify(n int, idx []uint32) (codes bool, domain int, err error) {
	codes, domain = true, 1
	a.s.wide = -1
	for k, e := range a.plan.keys {
		p := &a.s.parts[k]
		p.rawFloat = a.plan.chart != nil && k == a.plan.chart.SeriesKey
		onlyVar := k == len(a.plan.keys)-1 && codes && domain == 1 && a.s.wide < 0
		if err := a.classifyKey(e, p, n, idx, onlyVar); err != nil {
			return false, 0, err
		}
		if p.wide {
			// One key of a block is grouped by its codes; another that
			// could be is read as its strings.
			if a.s.wide >= 0 {
				if err := a.spell(e, p); err != nil {
					return false, 0, err
				}
			} else {
				a.s.wide = k
			}
		}
		if p.mode == partBytes || p.mode == partRows {
			codes = false
		}
		if codes {
			if domain *= p.card; domain > maxCodes {
				codes = false
			}
		}
	}
	// Resolving a code costs a table lookup, so codes pay only while a block
	// has fewer of them than rows.
	if domain > 8*n+1024 {
		codes = false
	}

	return codes, domain, nil
}

func (a *aggWorker) classifyKey(e *sexpr, p *keyPart, n int, idx []uint32, onlyVar bool) error {
	w := a.w
	p.mode, p.col, p.val, p.card, p.nullable, p.one, p.valid, p.dense, p.computed = partRows, nil, nil, 1, false, false, nil, false, false
	p.counts, p.codes, p.dict, p.wide = p.counts[:0], nil, nil, false
	// Rows without a value, null or missing, have the null key.
	p.step, p.stepMul, p.stepShift, p.stepFast, p.absent = 1, 0, 0, false, tagNull
	if e.op != OpColumn || (w.blockHasRest && e.path != w.q.restPath && w.q.paths[e.path] != part.TimePath) {
		return a.classifyComputed(e, p, n, idx)
	}
	if w.ext != nil {
		return a.classifyExtKey(e, p)
	}
	kind, found := e.kind, 0
	if e.kind == KindAny {
		for k := vec.KindBool; k <= vec.KindVariant; k++ {
			if w.ref(e.path, k) != nil {
				kind = k
				found++
			}
		}
	} else if e.kind != vec.KindNull && w.ref(e.path, kind) != nil {
		found = 1
	}
	p.kind = kind
	switch {
	case found == 0:
		p.mode = partNull

		return nil
	case found > 1:
		p.mode = partRows
		for k := vec.KindNull; k <= vec.KindVariant; k++ {
			p.cols[k] = nil
			if k == vec.KindNull {
				continue
			}
			c, err := w.column(e.path, k)
			if err != nil {
				return err
			}
			p.cols[k] = c
		}

		return nil
	}
	ref := w.ref(e.path, kind)
	switch kind {
	case vec.KindString, vec.KindVariant:
		if ref.Const() && ref.Count == w.rows {
			p.mode, p.val = partConst, ref.ConstBytes()

			return nil
		}
		// A count of the rows of every value needs no more of a column
		// than its dictionary, where that says how many rows hold each
		// entry, whenever every other key is constant in the block.
		if !a.seeded && a.plan.rowsOnly && onlyVar && idx == nil && w.shared == nil && n == w.rows && ref.Counted() &&
			w.state[e.path*kindSlots+int(kind)-1] != slotDecoded {
			var err error
			if p.counts, err = w.b.DecodeCounts(ref, &p.held, p.counts); err != nil {
				return err
			}
			w.decoded = true
			p.col, p.nullable, p.mode, p.card = &p.held, ref.Count != w.rows, partDict, p.held.DictLen()

			break
		}
		if a.coded.keys && kind == vec.KindString && w.state[e.path*kindSlots+int(kind)-1] != slotDecoded {
			if d, ref := w.dictionary(e.path); d != nil {
				return a.classifyShared(e, p, ref, d, n)
			}
		}

		return a.spell(e, p)
	case vec.KindInt:
		if uint64(ref.MaxInt)-uint64(ref.MinInt) >= maxCodes {
			break
		}
		p.mode, p.lo, p.card = partInts, ref.MinInt, int(ref.MaxInt-ref.MinInt)+1
		if p.card == 1 && ref.Count == w.rows {
			p.one = true

			return nil
		}
		c, err := w.column(e.path, kind)
		if err != nil {
			return err
		}
		p.col, p.ints, p.nullable, p.one = c, c.Ints, c.Valid != nil, c.Layout == vec.Const
	}
	if p.mode == partRows {
		c, err := w.column(e.path, kind)
		if err != nil {
			return err
		}
		p.col = c
		p.cols = [kindSlots + 1]*vec.Column{}
		p.cols[kind] = c

		return nil
	}
	if p.nullable {
		p.card++
	}

	return nil
}

// spell presents the key e, a column of strings or variants, by the values
// that its rows hold.
func (a *aggWorker) spell(e *sexpr, p *keyPart) error {
	c, err := a.w.column(e.path, p.kind)
	if err != nil {
		return err
	}
	p.col, p.nullable, p.card, p.wide, p.codes, p.dict = c, c.Valid != nil, 1, false, nil, nil
	switch c.Layout {
	case vec.Const:
		p.mode, p.val = partConst, c.DictValue(0)
	case vec.Dict:
		p.mode, p.card = partDict, c.DictLen()
	default:
		p.mode = partBytes

		return nil
	}
	if p.nullable {
		p.card++
	}

	return nil
}

// classifyShared presents the key e, which the open block stores as codes
// of the dictionary d of its part, by those codes. Few codes resolve
// through a table as the entries of a block's own dictionary do; of many,
// the rows are grouped by code in what the workers share of the part.
func (a *aggWorker) classifyShared(e *sexpr, p *keyPart, ref *part.ColumnRef, d *part.Dictionary, n int) error {
	codes, valid, err := a.w.rowCodes(e.path, ref, d)
	if err != nil {
		return err
	}
	p.mode, p.codes, p.dict, p.nullable = partShared, codes, d, valid != nil
	card := d.Len()
	if p.nullable {
		card++
	}
	if card <= maxCodes && (card <= fewCodes || codeRepeats*card <= n) {
		p.card = card

		return nil
	}
	p.wide = true

	return nil
}

// classifyOperand presents the value of the computed key e.
func (a *aggWorker) classifyOperand(e *sexpr, o *operand, p *keyPart) {
	p.dense, p.absent = o.dense, tagNull
	var c *vec.Column
	found := 0
	for kind := vec.KindBool; kind <= vec.KindVariant; kind++ {
		if p.cols[kind] = o.cols[kind]; o.cols[kind] != nil {
			c = o.cols[kind]
			found++
		}
	}
	p.cols[vec.KindNull] = nil
	switch {
	case found == 0:
		p.mode = partNull

		return
	case found > 1:
		return
	}
	p.kind, p.col, p.nullable = c.Kind, c, c.Valid != nil
	switch c.Kind {
	case vec.KindString, vec.KindVariant:
		switch c.Layout {
		case vec.Const:
			p.mode, p.val = partConst, c.DictValue(0)
		case vec.Dict:
			p.mode, p.card = partDict, c.DictLen()
		default:
			p.mode = partBytes

			return
		}
	case vec.KindInt:
		lo, hi := c.Ints[0], c.Ints[0]
		if p.one = c.Layout == vec.Const; !p.one {
			lo, hi = vec.MinMaxInt64(c.Ints[:c.Rows])
		}
		// Bucket starts are multiples of the bucket width.
		if e.op == OpBin && e.bin.d > 1 && lo%e.bin.d == 0 {
			p.step, p.stepMul, p.stepShift = e.bin.d, e.bin.mul, e.bin.shift
		}
		span := uint64(hi) - uint64(lo)
		if span/uint64(p.step) >= maxCodes {
			p.step, p.stepMul, p.stepShift, p.stepFast = 1, 0, 0, false

			return
		}
		p.stepFast = p.step > 1 && span <= 1<<63
		p.mode, p.lo, p.card, p.ints = partInts, lo, int(span/uint64(p.step))+1, c.Ints
	default:
		return
	}
	if p.nullable {
		p.card++
	}
}

func (a *aggWorker) classifyComputed(e *sexpr, p *keyPart, n int, idx []uint32) error {
	w := a.w
	if !e.ints || ((e.op == OpLength || e.op == OpByteLength) && !e.memoize && e.parentMemo == nil) {
		o, err := w.operand(e, n, idx)
		if err != nil {
			return err
		}
		a.classifyOperand(e, &o, p)

		return nil
	}
	vals, valid, err := w.evalInt(e, n, idx, 0)
	if err != nil {
		return err
	}
	// The values live in a buffer of the evaluator; the part takes it over
	// unless it belongs to a shared memoized scalar slot.
	if len(vals) > 0 && len(w.ints[0]) > 0 && &vals[0] == &w.ints[0][0] {
		p.buf, w.ints[0] = vals, p.buf
	}
	p.kind, p.ints, p.dense, p.computed, p.absent = vec.KindInt, vals, true, true, tagNull
	if valid != nil {
		p.vbuf = append(p.vbuf[:0], valid...)
		p.valid, p.nullable = p.vbuf, true
	}
	var lo, hi int64
	switch e.op {
	case OpHourOfDay:
		lo, hi = 0, 23
	case OpMinuteOfHour, OpSecondOfMinute:
		lo, hi = 0, 59
	case OpDayOfMonth:
		lo, hi = 1, 31
	case OpMonthOfYear:
		lo, hi = 1, 12
	default:
		if n > 0 {
			lo, hi = vec.MinMaxInt64(vals[:n])
		}
	}
	if e.op == OpBin && e.bin.d > 1 && lo%e.bin.d == 0 {
		p.step, p.stepMul, p.stepShift = e.bin.d, e.bin.mul, e.bin.shift
	}
	span := uint64(hi) - uint64(lo)
	if span/uint64(p.step) >= maxCodes {
		p.step, p.stepMul, p.stepShift, p.stepFast = 1, 0, 0, false
		p.mode = partRows

		return nil
	}
	p.stepFast = p.step > 1 && span <= 1<<63
	p.mode, p.lo, p.card = partInts, lo, int(span/uint64(p.step))+1
	p.one = p.card == 1
	if p.nullable {
		p.card++
	}

	return nil
}

// codes returns the combined key code of each selected row.
func (a *aggWorker) codes(n int, idx []uint32) []uint16 {
	s := a.s
	s.codes = sized(s.codes, n)
	out := s.codes
	first := true
	for k := range s.parts {
		p := &s.parts[k]
		if p.card == 1 {
			continue
		}
		if first {
			a.partCodes(p, out, idx)
			first = false

			continue
		}
		s.tmp = sized(s.tmp, n)
		a.partCodes(p, s.tmp, idx)
		card := uint16(p.card)
		for j, c := range s.tmp {
			out[j] = out[j]*card + c
		}
	}

	return out
}

// partCodes writes the code of one key for each selected row.
func (a *aggWorker) partCodes(p *keyPart, dst []uint16, idx []uint32) {
	if p.dense {
		idx = nil
	}
	null := uint16(p.card - 1)
	switch p.mode {
	case partShared:
		// A row without the key has the code that stands for none.
		if idx == nil {
			for j, c := range p.codes[:len(dst)] {
				dst[j] = uint16(c)
			}
		} else {
			for j, r := range idx {
				dst[j] = uint16(p.codes[r])
			}
		}

		return
	case partConst:
		clear(dst)
	case partDict:
		c := p.col
		switch {
		case len(c.Codes8) != 0 && idx == nil:
			for j, v := range c.Codes8[:len(dst)] {
				dst[j] = uint16(v)
			}
		case len(c.Codes8) != 0:
			for j, r := range idx {
				dst[j] = uint16(c.Codes8[r])
			}
		case idx == nil:
			copy(dst, c.Codes16)
		default:
			for j, r := range idx {
				dst[j] = c.Codes16[r]
			}
		}
	case partInts:
		switch {
		case p.one:
			clear(dst)
		case p.step != 1:
			nonNull := p.card
			if p.nullable {
				nonNull--
			}
			switch {
			case nonNull == 2:
				lo := p.lo
				for j, v := range p.ints[:len(dst)] {
					var c uint16
					if v != lo {
						c = 1
					}
					dst[j] = c
				}
			case p.stepFast:
				lo, mul, shift := uint64(p.lo), p.stepMul, p.stepShift&63
				if mul == 0 {
					for j, v := range p.ints[:len(dst)] {
						dst[j] = uint16((uint64(v) - lo) >> shift)
					}
				} else {
					for j, v := range p.ints[:len(dst)] {
						hi, _ := bits.Mul64(uint64(v)-lo, mul)
						dst[j] = uint16(hi >> shift)
					}
				}
			default:
				lo, step := uint64(p.lo), uint64(p.step)
				for j, v := range p.ints[:len(dst)] {
					dst[j] = uint16((uint64(v) - lo) / step)
				}
			}
		case idx == nil:
			for j, v := range p.ints[:len(dst)] {
				dst[j] = uint16(v - p.lo)
			}
		default:
			for j, r := range idx {
				dst[j] = uint16(p.ints[r] - p.lo)
			}
		}
	}
	if !p.nullable {
		return
	}
	if p.valid != nil {
		for j, ok := range p.valid[:len(dst)] {
			if ok == 0 {
				dst[j] = null
			}
		}

		return
	}
	valid := p.col.Valid
	if idx == nil {
		for j := range dst {
			if !valid.Get(j) {
				dst[j] = null
			}
		}

		return
	}
	for j, r := range idx {
		if !valid.Get(int(r)) {
			dst[j] = null
		}
	}
}

// codeKey encodes the key of a combined code and returns it with its hash.
func (a *aggWorker) codeKey(code int) ([]byte, uint64) {
	s := a.s
	parts := s.parts
	var own [16]int
	pc := own[:0]
	if len(parts) > len(own) {
		pc = make([]int, 0, len(parts))
	}
	pc = pc[:len(parts)]
	for k := len(parts) - 1; k >= 0; k-- {
		pc[k] = 0
		if card := parts[k].card; card > 1 {
			pc[k] = code % card
			code /= card
		}
	}
	key := s.key[:0]
	for k := range parts {
		key = a.appendCode(key, &parts[k], pc[k], k == len(parts)-1)
	}
	s.key = key

	return key, keyHash(key)
}

// appendCode appends the value that code c of a key stands for, as a key
// encodes it.
func (a *aggWorker) appendCode(key []byte, p *keyPart, c int, last bool) []byte {
	switch {
	case p.mode == partNull, p.nullable && c == p.card-1:
		return append(key, p.absent)
	case p.mode == partConst:
		return appendKeyBytes(key, bytesTag(p.kind), p.val, last)
	case p.mode == partDict:
		return appendKeyBytes(key, bytesTag(p.kind), p.col.DictValue(c), last)
	case p.mode == partShared:
		var err error
		if a.s.value, err = p.dict.Value(a.s.value[:0], uint32(c)); err != nil && a.err == nil {
			a.err = err
		}

		return appendKeyBytes(key, bytesTag(p.kind), a.s.value, last)
	}

	return appendKeyInt(key, p.lo+int64(c)*p.step)
}

// emitHistogram folds non-zero code counts into the worker group table, or
// streams pre-aggregated dictionary entries directly to KeyPartitions once
// cross-block cardinality is high.
func (a *aggWorker) emitHistogram(hist []uint32) {
	parts := a.s.parts
	lastIdx := len(parts) - 1
	lastPart := &parts[lastIdx]
	singleLastDict := lastPart.mode == partDict && a.plan.distinct == 0
	if singleLastDict {
		for k := 0; k < lastIdx; k++ {
			if parts[k].card != 1 {
				singleLastDict = false

				break
			}
		}
	}
	if singleLastDict {
		p := lastPart
		nonZero := 0
		for _, count := range hist {
			if count != 0 {
				nonZero++
			}
		}
		if nonZero == 0 {
			return
		}
		directStage := nonZero >= 512 && (a.highCard || a.staged != nil || a.groups >= min(warmGroups, a.w.x.limits.TableGroups))
		tag := bytesTag(p.kind)
		c := p.col
		nullCode := -1
		if p.nullable {
			nullCode = p.card - 1
		}
		if lastIdx == 0 {
			seed := tagSeeds[tag]
			if directStage {
				var state [1]int64
				for code, count := range hist {
					if count == 0 {
						continue
					}
					var words []int64
					if a.stride == 1 {
						state[0] = int64(count)
						words = state[:]
					}
					if code == nullCode {
						a.stage(keyHash([]byte{p.absent}), p.absent, true, nil, words)
					} else {
						v := c.DictValue(code)
						a.stage(vec.Hash(v)^seed, tag, true, v, words)
					}
				}

				return
			}
			before := a.groups
			for code, count := range hist {
				if count == 0 {
					continue
				}
				var key []byte
				var h uint64
				if code == nullCode {
					key = append(a.s.key[:0], p.absent)
					h = keyHash(key)
				} else {
					v := c.DictValue(code)
					key = append(append(a.s.key[:0], tag), v...)
					h = vec.Hash(v) ^ seed
				}
				a.s.key = key
				g := a.group(key, h)
				if a.plan.rows >= 0 {
					a.words[g*a.stride+a.plan.rows] += int64(count)
				}
			}
			if nonZero >= 512 && a.groups >= 4096 && (a.groups-before)*4 > nonZero*3 {
				a.highCard = true
			}

			return
		}
		// One or more leading constant keys followed by a single dictionary key:
		// pre-encode the constant prefix once and reuse the directStage fast path.
		var prefixBuf [64]byte
		prefix := prefixBuf[:0]
		for k := 0; k < lastIdx; k++ {
			prefix = a.appendCode(prefix, &parts[k], 0, false)
		}
		if directStage {
			var state [1]int64
			for code, count := range hist {
				if count == 0 {
					continue
				}
				var words []int64
				if a.stride == 1 {
					state[0] = int64(count)
					words = state[:]
				}
				key := append(a.s.key[:0], prefix...)
				if code == nullCode {
					key = append(key, p.absent)
				} else {
					key = append(append(key, tag), c.DictValue(code)...)
				}
				a.s.key = key
				a.stage(keyHash(key), 0, false, key, words)
			}

			return
		}
		before := a.groups
		for code, count := range hist {
			if count == 0 {
				continue
			}
			key := append(a.s.key[:0], prefix...)
			if code == nullCode {
				key = append(key, p.absent)
			} else {
				key = append(append(key, tag), c.DictValue(code)...)
			}
			a.s.key = key
			g := a.group(key, keyHash(key))
			if a.plan.rows >= 0 {
				a.words[g*a.stride+a.plan.rows] += int64(count)
			}
		}
		if nonZero >= 512 && a.groups >= 4096 && (a.groups-before)*4 > nonZero*3 {
			a.highCard = true
		}

		return
	}
	for code, count := range hist {
		if count != 0 {
			g := a.group(a.codeKey(code))
			if a.plan.rows >= 0 {
				a.words[g*a.stride+a.plan.rows] += int64(count)
			}
		}
	}
}

// blockDictWords pre-aggregates fixed-width numeric words (COUNT/SUM/AVG/MIN/MAX)
// directly in dictionary-code space before folding or streaming each non-zero
// dictionary entry once, avoiding per-row ByteTable lookups and L3 cache misses.
func (a *aggWorker) blockDictWords(n int, idx []uint32, domain int) error {
	s := a.s
	p := &s.parts[0]
	c := p.col
	stride := a.stride

	need := domain * stride
	s.lwords = sized(s.lwords, need)
	lwords := s.lwords[:need]
	allZero := true
	for _, v := range a.plan.init {
		if v != 0 {
			allZero = false

			break
		}
	}
	if allZero {
		clear(lwords)
	} else {
		for code := range domain {
			copy(lwords[code*stride:], a.plan.init)
		}
	}

	s.gid = sized(s.gid, n)
	gid := s.gid
	switch {
	case !p.nullable && (idx == nil || p.dense) && len(c.Codes16) != 0:
		for j, code := range c.Codes16[:n] {
			gid[j] = uint32(code)
		}
	case !p.nullable && (idx == nil || p.dense) && len(c.Codes8) != 0:
		for j, code := range c.Codes8[:n] {
			gid[j] = uint32(code)
		}
	case !p.nullable && idx != nil && !p.dense && len(c.Codes16) != 0:
		codes := c.Codes16
		for j, r := range idx {
			gid[j] = uint32(codes[r])
		}
	case !p.nullable && idx != nil && !p.dense && len(c.Codes8) != 0:
		codes := c.Codes8
		for j, r := range idx {
			gid[j] = uint32(codes[r])
		}
	default:
		lc := a.codes(n, idx)
		for j, code := range lc {
			gid[j] = uint32(code)
		}
	}

	if err := a.feed(&target{words: lwords, gid: gid}, n, idx); err != nil {
		return err
	}

	rowsWord := a.plan.rows
	nonZero := 0
	for code := range domain {
		if lwords[code*stride+rowsWord] != 0 {
			nonZero++
		}
	}
	if nonZero == 0 {
		return nil
	}

	tag := bytesTag(p.kind)
	seed := tagSeeds[tag]
	nullCode := -1
	if p.nullable {
		nullCode = p.card - 1
	}
	directStage := nonZero >= 512 && (a.highCard || a.staged != nil || a.groups >= min(warmGroups, a.w.x.limits.TableGroups))
	if directStage {
		for code := range domain {
			base := code * stride
			if lwords[base+rowsWord] == 0 {
				continue
			}
			words := lwords[base : base+stride]
			if code == nullCode {
				a.stage(keyHash([]byte{p.absent}), p.absent, true, nil, words)
			} else {
				v := c.DictValue(code)
				a.stage(vec.Hash(v)^seed, tag, true, v, words)
			}
		}

		return nil
	}

	before := a.groups
	for code := range domain {
		base := code * stride
		if lwords[base+rowsWord] == 0 {
			continue
		}
		var key []byte
		var h uint64
		if code == nullCode {
			key = append(s.key[:0], p.absent)
			h = keyHash(key)
		} else {
			v := c.DictValue(code)
			key = append(append(s.key[:0], tag), v...)
			h = vec.Hash(v) ^ seed
		}
		s.key = key
		g := a.group(key, h)
		a.plan.mergeWords(a.words[g*stride:(g+1)*stride], lwords[base:base+stride])
	}
	if nonZero >= 512 && a.groups >= 4096 && (a.groups-before)*4 > nonZero*3 {
		a.highCard = true
	}

	return nil
}

func accumBitsHist8Small(hist []uint32, domain int, words vec.Bitmap, codes []uint8) {
	h0 := (*[64]uint32)(hist[:64])
	var h1, h2, h3 [64]uint32
	fullWords := min(len(words), len(codes)>>6)
	for wi := range fullWords {
		word := words[wi]
		if word == 0 {
			continue
		}
		blk := (*[64]uint8)(codes[wi<<6:])
		for {
			r0 := bits.TrailingZeros64(word) & 63
			w1 := word & (word - 1)
			if w1 == 0 {
				h0[blk[r0]&63]++
				break
			}
			r1 := bits.TrailingZeros64(w1) & 63
			w2 := w1 & (w1 - 1)
			if w2 == 0 {
				h0[blk[r0]&63]++
				h1[blk[r1]&63]++
				break
			}
			r2 := bits.TrailingZeros64(w2) & 63
			w3 := w2 & (w2 - 1)
			h0[blk[r0]&63]++
			h1[blk[r1]&63]++
			h2[blk[r2]&63]++
			if w3 == 0 {
				break
			}
			r3 := bits.TrailingZeros64(w3) & 63
			h3[blk[r3]&63]++
			word = w3 & (w3 - 1)
			if word == 0 {
				break
			}
		}
	}
	for wi := fullWords; wi < len(words); wi++ {
		base := wi << 6
		for word := words[wi]; word != 0; word &= word - 1 {
			h0[codes[base+bits.TrailingZeros64(word)]&63]++
		}
	}
	for i := range domain {
		h0[i] += h1[i] + h2[i] + h3[i]
	}
}

func accumBitsHist8Wide(hist []uint32, domain int, words vec.Bitmap, codes []uint8) {
	h0 := (*[256]uint32)(hist[:256])
	var h1, h2, h3 [256]uint32
	fullWords := min(len(words), len(codes)>>6)
	for wi := range fullWords {
		word := words[wi]
		if word == 0 {
			continue
		}
		blk := (*[64]uint8)(codes[wi<<6:])
		for {
			r0 := bits.TrailingZeros64(word) & 63
			w1 := word & (word - 1)
			if w1 == 0 {
				h0[blk[r0]]++
				break
			}
			r1 := bits.TrailingZeros64(w1) & 63
			w2 := w1 & (w1 - 1)
			if w2 == 0 {
				h0[blk[r0]]++
				h1[blk[r1]]++
				break
			}
			r2 := bits.TrailingZeros64(w2) & 63
			w3 := w2 & (w2 - 1)
			h0[blk[r0]]++
			h1[blk[r1]]++
			h2[blk[r2]]++
			if w3 == 0 {
				break
			}
			r3 := bits.TrailingZeros64(w3) & 63
			h3[blk[r3]]++
			word = w3 & (w3 - 1)
			if word == 0 {
				break
			}
		}
	}
	for wi := fullWords; wi < len(words); wi++ {
		base := wi << 6
		for word := words[wi]; word != 0; word &= word - 1 {
			h0[codes[base+bits.TrailingZeros64(word)]]++
		}
	}
	for i := range domain {
		h0[i] += h1[i] + h2[i] + h3[i]
	}
}

func accumBitsHist8(hist []uint32, domain int, words vec.Bitmap, codes []uint8) {
	if domain <= 64 {
		accumBitsHist8Small(hist, domain, words, codes)

		return
	}
	if len(words) >= 8 {
		accumBitsHist8Wide(hist, domain, words, codes)

		return
	}
	h0 := (*[256]uint32)(hist[:256])
	for wi, word := range words {
		base := wi << 6
		for word != 0 {
			r := base + bits.TrailingZeros64(word)
			h0[codes[r]]++
			word &= word - 1
		}
	}
}

func accumBitsHist2Key8Small(hist []uint32, domain int, words vec.Bitmap, c0, c1 []uint8, card1 uint32) {
	h0 := (*[64]uint32)(hist[:64])
	var h1, h2, h3 [64]uint32
	fullWords := min(len(words), min(len(c0), len(c1))>>6)
	for wi := range fullWords {
		word := words[wi]
		if word == 0 {
			continue
		}
		b0 := (*[64]uint8)(c0[wi<<6:])
		b1 := (*[64]uint8)(c1[wi<<6:])
		for {
			r0 := bits.TrailingZeros64(word) & 63
			w1 := word & (word - 1)
			if w1 == 0 {
				h0[(uint32(b0[r0])*card1+uint32(b1[r0]))&63]++
				break
			}
			r1 := bits.TrailingZeros64(w1) & 63
			w2 := w1 & (w1 - 1)
			if w2 == 0 {
				h0[(uint32(b0[r0])*card1+uint32(b1[r0]))&63]++
				h1[(uint32(b0[r1])*card1+uint32(b1[r1]))&63]++
				break
			}
			r2 := bits.TrailingZeros64(w2) & 63
			w3 := w2 & (w2 - 1)
			h0[(uint32(b0[r0])*card1+uint32(b1[r0]))&63]++
			h1[(uint32(b0[r1])*card1+uint32(b1[r1]))&63]++
			h2[(uint32(b0[r2])*card1+uint32(b1[r2]))&63]++
			if w3 == 0 {
				break
			}
			r3 := bits.TrailingZeros64(w3) & 63
			h3[(uint32(b0[r3])*card1+uint32(b1[r3]))&63]++
			word = w3 & (w3 - 1)
			if word == 0 {
				break
			}
		}
	}
	for wi := fullWords; wi < len(words); wi++ {
		base := wi << 6
		for word := words[wi]; word != 0; word &= word - 1 {
			r := base + bits.TrailingZeros64(word)
			h0[(uint32(c0[r])*card1+uint32(c1[r]))&63]++
		}
	}
	for i := range domain {
		h0[i] += h1[i] + h2[i] + h3[i]
	}
}

func accumBitsHist2Key8Med(hist []uint32, domain int, words vec.Bitmap, c0, c1 []uint8, card1 uint32) {
	h0 := (*[128]uint32)(hist[:128])
	var h1, h2, h3 [128]uint32
	fullWords := min(len(words), min(len(c0), len(c1))>>6)
	for wi := range fullWords {
		word := words[wi]
		if word == 0 {
			continue
		}
		b0 := (*[64]uint8)(c0[wi<<6:])
		b1 := (*[64]uint8)(c1[wi<<6:])
		for {
			r0 := bits.TrailingZeros64(word) & 63
			w1 := word & (word - 1)
			if w1 == 0 {
				h0[(uint32(b0[r0])*card1+uint32(b1[r0]))&127]++
				break
			}
			r1 := bits.TrailingZeros64(w1) & 63
			w2 := w1 & (w1 - 1)
			if w2 == 0 {
				h0[(uint32(b0[r0])*card1+uint32(b1[r0]))&127]++
				h1[(uint32(b0[r1])*card1+uint32(b1[r1]))&127]++
				break
			}
			r2 := bits.TrailingZeros64(w2) & 63
			w3 := w2 & (w2 - 1)
			h0[(uint32(b0[r0])*card1+uint32(b1[r0]))&127]++
			h1[(uint32(b0[r1])*card1+uint32(b1[r1]))&127]++
			h2[(uint32(b0[r2])*card1+uint32(b1[r2]))&127]++
			if w3 == 0 {
				break
			}
			r3 := bits.TrailingZeros64(w3) & 63
			h3[(uint32(b0[r3])*card1+uint32(b1[r3]))&127]++
			word = w3 & (w3 - 1)
			if word == 0 {
				break
			}
		}
	}
	for wi := fullWords; wi < len(words); wi++ {
		base := wi << 6
		for word := words[wi]; word != 0; word &= word - 1 {
			r := base + bits.TrailingZeros64(word)
			h0[(uint32(c0[r])*card1+uint32(c1[r]))&127]++
		}
	}
	for i := range domain {
		h0[i] += h1[i] + h2[i] + h3[i]
	}
}

func accumBitsHist2Key8Wide(hist []uint32, domain int, words vec.Bitmap, c0, c1 []uint8, card1 uint32) {
	h0 := (*[256]uint32)(hist[:256])
	var h1, h2, h3 [256]uint32
	fullWords := min(len(words), min(len(c0), len(c1))>>6)
	for wi := range fullWords {
		word := words[wi]
		if word == 0 {
			continue
		}
		b0 := (*[64]uint8)(c0[wi<<6:])
		b1 := (*[64]uint8)(c1[wi<<6:])
		for {
			r0 := bits.TrailingZeros64(word) & 63
			w1 := word & (word - 1)
			if w1 == 0 {
				h0[(uint32(b0[r0])*card1+uint32(b1[r0]))&255]++
				break
			}
			r1 := bits.TrailingZeros64(w1) & 63
			w2 := w1 & (w1 - 1)
			if w2 == 0 {
				h0[(uint32(b0[r0])*card1+uint32(b1[r0]))&255]++
				h1[(uint32(b0[r1])*card1+uint32(b1[r1]))&255]++
				break
			}
			r2 := bits.TrailingZeros64(w2) & 63
			w3 := w2 & (w2 - 1)
			h0[(uint32(b0[r0])*card1+uint32(b1[r0]))&255]++
			h1[(uint32(b0[r1])*card1+uint32(b1[r1]))&255]++
			h2[(uint32(b0[r2])*card1+uint32(b1[r2]))&255]++
			if w3 == 0 {
				break
			}
			r3 := bits.TrailingZeros64(w3) & 63
			h3[(uint32(b0[r3])*card1+uint32(b1[r3]))&255]++
			word = w3 & (w3 - 1)
			if word == 0 {
				break
			}
		}
	}
	for wi := fullWords; wi < len(words); wi++ {
		base := wi << 6
		for word := words[wi]; word != 0; word &= word - 1 {
			r := base + bits.TrailingZeros64(word)
			h0[(uint32(c0[r])*card1+uint32(c1[r]))&255]++
		}
	}
	for i := range domain {
		h0[i] += h1[i] + h2[i] + h3[i]
	}
}

func accumBitsHist2Key8(hist []uint32, domain int, words vec.Bitmap, c0, c1 []uint8, card1 uint32) {
	if domain <= 64 {
		accumBitsHist2Key8Small(hist, domain, words, c0, c1, card1)

		return
	}
	if domain <= 128 && len(words) >= 4 {
		accumBitsHist2Key8Med(hist, domain, words, c0, c1, card1)

		return
	}
	if domain <= 256 && len(words) >= 8 {
		accumBitsHist2Key8Wide(hist, domain, words, c0, c1, card1)

		return
	}
	for wi, word := range words {
		base := wi << 6
		for word != 0 {
			r := base + bits.TrailingZeros64(word)
			hist[uint32(c0[r])*card1+uint32(c1[r])]++
			word &= word - 1
		}
	}
}

func canHist2Part(p *keyPart) bool {
	switch p.mode {
	case partDict:
		return p.col != nil && p.valid == nil && (len(p.col.Codes8) != 0 || len(p.col.Codes16) != 0)
	case partShared:
		return len(p.codes) != 0
	default:
		return false
	}
}

func hist2CodeAt(p *keyPart, r int) uint32 {
	if p.mode == partShared {
		return p.codes[r]
	}
	if len(p.col.Codes8) != 0 {
		return uint32(p.col.Codes8[r])
	}

	return uint32(p.col.Codes16[r])
}

// histogramSel accumulates row counts for 1-key or 2-key dictionary group keys
// directly from s.bits or s.mask without materializing an index slice or
// intermediate code buffer.
func (a *aggWorker) histogramSel(s *selection, domain int) bool {
	var words vec.Bitmap
	switch s.kind {
	case selBits:
		words = s.bits
	case selMask:
		mask := s.mask
		if a.w != nil && len(mask) > a.w.rows {
			mask = mask[:a.w.rows]
		}
		bw := vec.BitmapWords(len(mask))
		s.bits = sized(s.bits, bw)
		words = s.bits[:bw]
		vec.BitmapFromMask(words, mask)
	default:
		return false
	}
	var varParts [2]*keyPart
	varCount := 0
	for k := range a.s.parts {
		if p := &a.s.parts[k]; p.card > 1 {
			if varCount == 2 {
				return false
			}
			varParts[varCount] = p
			varCount++
		}
	}
	if varCount == 0 {
		return false
	}
	hist := sized(a.s.hist, max(domain, 256))
	a.s.hist = hist
	clear(hist)

	switch varCount {
	case 1:
		p := varParts[0]
		switch p.mode {
		case partDict:
			c := p.col
			if c == nil || p.valid != nil {
				return false
			}
			if len(c.Codes8) != 0 {
				codes := c.Codes8
				if !p.nullable {
					accumBitsHist8(hist, domain, words, codes)
				} else {
					valid := c.Valid
					if len(words) > len(valid) {
						return false
					}
					h0 := (*[256]uint32)(hist[:256])
					var h1, h2, h3 [256]uint32
					var missing uint32
					for wi, word := range words {
						if word == 0 {
							continue
						}
						vw := valid[wi]
						missing += uint32(bits.OnesCount64(word &^ vw))
						word &= vw
						base := wi << 6
						for word != 0 {
							r0 := base + bits.TrailingZeros64(word)
							w1 := word & (word - 1)
							if w1 == 0 {
								h0[codes[r0]]++
								break
							}
							r1 := base + bits.TrailingZeros64(w1)
							w2 := w1 & (w1 - 1)
							if w2 == 0 {
								h0[codes[r0]]++
								h1[codes[r1]]++
								break
							}
							r2 := base + bits.TrailingZeros64(w2)
							w3 := w2 & (w2 - 1)
							h0[codes[r0]]++
							h1[codes[r1]]++
							h2[codes[r2]]++
							if w3 == 0 {
								break
							}
							r3 := base + bits.TrailingZeros64(w3)
							h3[codes[r3]]++
							word = w3 & (w3 - 1)
						}
					}
					for i := range domain {
						h0[i] += h1[i] + h2[i] + h3[i]
					}
					hist[p.card-1] += missing
				}
			} else if len(c.Codes16) != 0 {
				codes := c.Codes16
				if !p.nullable {
					for wi, word := range words {
						base := wi << 6
						for word != 0 {
							hist[codes[base+bits.TrailingZeros64(word)]]++
							word &= word - 1
						}
					}
				} else {
					valid := c.Valid
					if len(words) > len(valid) {
						return false
					}
					var missing uint32
					for wi, word := range words {
						if word == 0 {
							continue
						}
						vw := valid[wi]
						missing += uint32(bits.OnesCount64(word &^ vw))
						word &= vw
						base := wi << 6
						for word != 0 {
							hist[codes[base+bits.TrailingZeros64(word)]]++
							word &= word - 1
						}
					}
					hist[p.card-1] += missing
				}
			} else {
				return false
			}
		case partShared:
			codes := p.codes
			if len(codes) == 0 {
				return false
			}
			if domain <= 256 {
				h0 := (*[256]uint32)(hist[:256])
				var h1, h2, h3 [256]uint32
				for wi, word := range words {
					base := wi << 6
					for word != 0 {
						r0 := base + bits.TrailingZeros64(word)
						w1 := word & (word - 1)
						if w1 == 0 {
							h0[codes[r0]&255]++
							break
						}
						r1 := base + bits.TrailingZeros64(w1)
						w2 := w1 & (w1 - 1)
						if w2 == 0 {
							h0[codes[r0]&255]++
							h1[codes[r1]&255]++
							break
						}
						r2 := base + bits.TrailingZeros64(w2)
						w3 := w2 & (w2 - 1)
						h0[codes[r0]&255]++
						h1[codes[r1]&255]++
						h2[codes[r2]&255]++
						if w3 == 0 {
							break
						}
						r3 := base + bits.TrailingZeros64(w3)
						h3[codes[r3]&255]++
						word = w3 & (w3 - 1)
					}
				}
				for i := range domain {
					h0[i] += h1[i] + h2[i] + h3[i]
				}
			} else {
				for wi, word := range words {
					base := wi << 6
					for word != 0 {
						hist[codes[base+bits.TrailingZeros64(word)]]++
						word &= word - 1
					}
				}
			}
		default:
			return false
		}
	case 2:
		p0, p1 := varParts[0], varParts[1]
		if !canHist2Part(p0) || !canHist2Part(p1) {
			return false
		}
		card1 := uint32(p1.card)
		if p0.mode == partDict && p1.mode == partDict && len(p0.col.Codes8) != 0 && len(p1.col.Codes8) != 0 {
			c0, c1 := p0.col.Codes8, p1.col.Codes8
			if !p0.nullable && !p1.nullable {
				accumBitsHist2Key8(hist, domain, words, c0, c1, card1)
			} else {
				v0, v1 := p0.col.Valid, p1.col.Valid
				if (v0 != nil && len(words) > len(v0)) || (v1 != nil && len(words) > len(v1)) {
					return false
				}
				null0, null1 := uint32(p0.card-1), uint32(p1.card-1)
				for wi, word := range words {
					if word == 0 {
						continue
					}
					vw0, vw1 := ^uint64(0), ^uint64(0)
					if v0 != nil {
						vw0 = v0[wi]
					}
					if v1 != nil {
						vw1 = v1[wi]
					}
					base := wi << 6
					if word&(vw0&vw1) == word {
						for word != 0 {
							r := base + bits.TrailingZeros64(word)
							hist[uint32(c0[r])*card1+uint32(c1[r])]++
							word &= word - 1
						}
						continue
					}
					for word != 0 {
						bit := bits.TrailingZeros64(word)
						r := base + bit
						k0 := uint32(c0[r])
						if (vw0>>uint(bit))&1 == 0 {
							k0 = null0
						}
						k1 := uint32(c1[r])
						if (vw1>>uint(bit))&1 == 0 {
							k1 = null1
						}
						hist[k0*card1+k1]++
						word &= word - 1
					}
				}
			}
		} else if p0.mode == partShared && p1.mode == partShared {
			c0, c1 := p0.codes, p1.codes
			if domain <= 256 {
				h0 := (*[256]uint32)(hist[:256])
				var h1, h2, h3 [256]uint32
				for wi, word := range words {
					base := wi << 6
					for word != 0 {
						r0 := base + bits.TrailingZeros64(word)
						w1 := word & (word - 1)
						if w1 == 0 {
							h0[(c0[r0]*card1+c1[r0])&255]++
							break
						}
						r1 := base + bits.TrailingZeros64(w1)
						w2 := w1 & (w1 - 1)
						if w2 == 0 {
							h0[(c0[r0]*card1+c1[r0])&255]++
							h1[(c0[r1]*card1+c1[r1])&255]++
							break
						}
						r2 := base + bits.TrailingZeros64(w2)
						w3 := w2 & (w2 - 1)
						h0[(c0[r0]*card1+c1[r0])&255]++
						h1[(c0[r1]*card1+c1[r1])&255]++
						h2[(c0[r2]*card1+c1[r2])&255]++
						if w3 == 0 {
							break
						}
						r3 := base + bits.TrailingZeros64(w3)
						h3[(c0[r3]*card1+c1[r3])&255]++
						word = w3 & (w3 - 1)
					}
				}
				for i := range domain {
					h0[i] += h1[i] + h2[i] + h3[i]
				}
			} else {
				for wi, word := range words {
					base := wi << 6
					for word != 0 {
						r := base + bits.TrailingZeros64(word)
						hist[c0[r]*card1+c1[r]]++
						word &= word - 1
					}
				}
			}
		} else {
			var v0, v1 vec.Bitmap
			if p0.mode == partDict && p0.nullable {
				v0 = p0.col.Valid
				if v0 != nil && len(words) > len(v0) {
					return false
				}
			}
			if p1.mode == partDict && p1.nullable {
				v1 = p1.col.Valid
				if v1 != nil && len(words) > len(v1) {
					return false
				}
			}
			null0, null1 := uint32(p0.card-1), uint32(p1.card-1)
			for wi, word := range words {
				if word == 0 {
					continue
				}
				vw0, vw1 := ^uint64(0), ^uint64(0)
				if v0 != nil {
					vw0 = v0[wi]
				}
				if v1 != nil {
					vw1 = v1[wi]
				}
				base := wi << 6
				if word&(vw0&vw1) == word {
					for word != 0 {
						r := base + bits.TrailingZeros64(word)
						hist[hist2CodeAt(p0, r)*card1+hist2CodeAt(p1, r)]++
						word &= word - 1
					}
					continue
				}
				for word != 0 {
					bit := bits.TrailingZeros64(word)
					r := base + bit
					k0 := hist2CodeAt(p0, r)
					if (vw0>>uint(bit))&1 == 0 {
						k0 = null0
					}
					k1 := hist2CodeAt(p1, r)
					if (vw1>>uint(bit))&1 == 0 {
						k1 = null1
					}
					hist[k0*card1+k1]++
					word &= word - 1
				}
			}
		}
	}

	a.emitHistogram(hist[:domain])

	return true
}

// histogram counts the selected rows per combined code and adds the counts
// to their groups, touching the table once per code that occurs.
func (a *aggWorker) histogram(n int, idx []uint32, domain int) {
	s := a.s
	s.hist = sized(s.hist, max(domain, 256))
	hist := s.hist
	clear(hist)
	var varParts [2]*keyPart
	varCount := 0
	for k := range s.parts {
		if p := &s.parts[k]; p.card > 1 {
			if varCount < 2 {
				varParts[varCount] = p
			}
			varCount++
		}
	}
	var single *keyPart
	if varCount == 1 {
		single = varParts[0]
	}
	switch {
	case single != nil && len(single.counts) != 0:
		rows := uint32(0)
		for code, held := range single.counts {
			hist[code] = held
			rows += held
		}
		if single.nullable {
			hist[single.card-1] = uint32(n) - rows
		}
	case single != nil && single.mode == partDict && len(single.col.Codes8) != 0 && (idx == nil || single.dense):
		c := single.col
		vec.Histogram8((*[256]uint32)(hist), c.Codes8)
		if c.Valid != nil {
			// Rows without a value are decoded as code 0.
			missing := uint32(c.Rows - c.Valid.Count())
			hist[0] -= missing
			hist[single.card-1] += missing
		}
	case single != nil && single.mode == partDict && len(single.col.Codes16) != 0 && (idx == nil || single.dense):
		c := single.col
		vec.Histogram16(hist, c.Codes16)
		if c.Valid != nil {
			missing := uint32(c.Rows - c.Valid.Count())
			hist[0] -= missing
			hist[single.card-1] += missing
		}
	case single != nil && single.mode == partDict && !single.nullable && !single.dense && len(single.col.Codes16) != 0 && idx != nil:
		codes := single.col.Codes16
		for _, r := range idx {
			hist[codes[r]]++
		}
	case single != nil && single.mode == partDict && !single.nullable && !single.dense && len(single.col.Codes8) != 0 && idx != nil:
		codes := single.col.Codes8
		h0 := (*[256]uint32)(hist[:256])
		var h1, h2, h3 [256]uint32
		i := 0
		for ; i+4 <= len(idx); i += 4 {
			h0[codes[idx[i]]]++
			h1[codes[idx[i+1]]]++
			h2[codes[idx[i+2]]]++
			h3[codes[idx[i+3]]]++
		}
		for ; i < len(idx); i++ {
			h0[codes[idx[i]]]++
		}
		for j := range domain {
			h0[j] += h1[j] + h2[j] + h3[j]
		}
	case varCount == 2 &&
		varParts[0].mode == partDict && varParts[1].mode == partDict &&
		!varParts[0].nullable && !varParts[1].nullable &&
		len(varParts[0].col.Codes8) != 0 && len(varParts[1].col.Codes8) != 0 &&
		(idx == nil || (!varParts[0].dense && !varParts[1].dense)):
		c0, c1 := varParts[0].col.Codes8, varParts[1].col.Codes8
		card1 := uint32(varParts[1].card)
		if idx == nil {
			m := min(n, len(c0), len(c1))
			if domain <= 256 {
				h0 := (*[256]uint32)(hist[:256])
				var h1, h2, h3 [256]uint32
				r := 0
				for ; r+4 <= m; r += 4 {
					h0[(uint32(c0[r])*card1+uint32(c1[r]))&255]++
					h1[(uint32(c0[r+1])*card1+uint32(c1[r+1]))&255]++
					h2[(uint32(c0[r+2])*card1+uint32(c1[r+2]))&255]++
					h3[(uint32(c0[r+3])*card1+uint32(c1[r+3]))&255]++
				}
				for ; r < m; r++ {
					h0[(uint32(c0[r])*card1+uint32(c1[r]))&255]++
				}
				for j := range domain {
					h0[j] += h1[j] + h2[j] + h3[j]
				}
			} else {
				for r := range m {
					hist[uint32(c0[r])*card1+uint32(c1[r])]++
				}
			}
		} else if domain <= 256 {
			h0 := (*[256]uint32)(hist[:256])
			var h1, h2, h3 [256]uint32
			i := 0
			for ; i+4 <= len(idx); i += 4 {
				r0, r1, r2, r3 := idx[i], idx[i+1], idx[i+2], idx[i+3]
				h0[(uint32(c0[r0])*card1+uint32(c1[r0]))&255]++
				h1[(uint32(c0[r1])*card1+uint32(c1[r1]))&255]++
				h2[(uint32(c0[r2])*card1+uint32(c1[r2]))&255]++
				h3[(uint32(c0[r3])*card1+uint32(c1[r3]))&255]++
			}
			for ; i < len(idx); i++ {
				r := idx[i]
				h0[(uint32(c0[r])*card1+uint32(c1[r]))&255]++
			}
			for j := range domain {
				h0[j] += h1[j] + h2[j] + h3[j]
			}
		} else {
			for _, r := range idx {
				hist[uint32(c0[r])*card1+uint32(c1[r])]++
			}
		}
	default:
		vec.Histogram16(hist, a.codes(n, idx))
	}
	a.emitHistogram(hist[:domain])
}

// byRow folds repeating keys into the worker table. Blocks with little
// reuse stream their runs directly to the merge partitions.
func (a *aggWorker) byRow(n int, idx []uint32) error {
	if a.plan.rowsOnly && a.plan.distinct == 0 && (a.stride == 0 || a.stride == 1) && !a.streaming {
		if len(a.s.parts) == 2 && a.byRowIntString(n, idx) {
			return nil
		}
		if len(a.s.parts) == 3 && a.byRowTwoIntString(n, idx) {
			return nil
		}
	}
	s := a.s
	s.lkeys, s.lends, s.lrows, s.lhash = s.lkeys[:0], s.lends[:0], s.lrows[:0], s.lhash[:0]
	s.gid = sized(s.gid, n)
	s.lstarts = s.lstarts[:0]
	gid := s.gid
	p := &s.parts[0]
	inPlace := len(s.parts) == 1 && p.mode == partBytes
	var fold bool
	if len(s.parts) == 1 && p.mode == partRows && p.col != nil && p.col.Kind == vec.KindInt && p.col.Valid == nil && p.col.Layout != vec.Const {
		rows := idx
		if p.dense {
			rows = nil
		}
		fold = a.integerGroups(p.col.Ints, gid, rows)
	} else {
		if inPlace {
			a.runsOfBytes(p, gid, idx)
		} else {
			a.runsOfKeys(gid, idx)
		}
		fold = repeatingRuns(s.lhash)
	}
	if a.plan.rowsOnly {
		s.lstarts = append(s.lstarts, uint32(n))
	}
	groups := len(s.lhash)
	if groups == 0 {
		return nil
	}
	if a.plan.sharedOnly {
		fold = false
	}
	if fold {
		err := a.foldRuns(p, inPlace, n, idx)
		if a.groups >= min(warmGroups, a.w.x.limits.TableGroups) || (a.table != nil && a.table.Full()) || (a.groups > 0 && a.w.x.shouldSpill()) {
			a.spill()
			if a.staged != nil && a.w.x.shouldSpill() {
				a.spillStagedToDisk()
			}
		}
		return err
	}
	if a.plan.distinct > 0 {
		s.lglobal = sized(s.lglobal, groups)
		a.sharedRunIDs(p, inPlace)
		if a.plan.sharedOnly {
			t := target{gid: gid, global: s.lglobal, localPart: p, inPlace: inPlace}
			for i := range a.plan.args {
				if err := a.feedArg(i, &t, n, idx); err != nil {
					return err
				}
			}
			if a.w.x.keyEmbedded.Load() {
				start := uint32(0)
				for g := 0; g < groups; g++ {
					switch {
					case !inPlace:
						a.stage(s.lhash[g], 0, false, s.lkeys[start:s.lends[g]], a.plan.init)
						start = s.lends[g]
					case p.col.Valid != nil && !p.col.Valid.Get(int(s.lrows[g])):
						a.stage(s.lhash[g], p.absent, true, nil, a.plan.init)
					default:
						r := s.lrows[g]
						a.stage(s.lhash[g], bytesTag(p.kind), true, p.col.Data[p.col.Offsets[r]:p.col.Offsets[r+1]], a.plan.init)
					}
				}
			}
			return nil
		}
	}
	if a.stride > 0 && !a.plan.rowsOnly {
		s.lwords = sized(s.lwords, groups*a.stride)
		for g := 0; g < groups; g++ {
			copy(s.lwords[g*a.stride:], a.plan.init)
		}
		t := target{words: s.lwords, gid: gid, localPart: p, inPlace: inPlace}
		if a.plan.distinct > 0 {
			for g, id := range s.lglobal {
				s.lwords[g*a.stride+a.plan.group] = int64(id)
			}
			t.global = s.lglobal
		}
		if err := a.feed(&t, n, idx); err != nil {
			return err
		}
	}
	// A group takes its key from where the block has it.
	start := uint32(0)
	for g := 0; g < groups; g++ {
		var state []int64
		var count [1]int64
		if a.plan.rowsOnly && a.stride == 1 {
			count[0] = int64(s.lstarts[g+1] - s.lstarts[g])
			state = count[:]
		} else if a.stride > 0 {
			state = s.lwords[g*a.stride : (g+1)*a.stride]
		}
		switch {
		case !inPlace:
			a.stage(s.lhash[g], 0, false, s.lkeys[start:s.lends[g]], state)
			start = s.lends[g]
		case p.col.Valid != nil && !p.col.Valid.Get(int(s.lrows[g])):
			a.stage(s.lhash[g], p.absent, true, nil, state)
		default:
			r := s.lrows[g]
			a.stage(s.lhash[g], bytesTag(p.kind), true, p.col.Data[p.col.Offsets[r]:p.col.Offsets[r+1]], state)
		}
		if len(a.plan.states) != 0 {
			a.plan.releaseStates(&a.heap, state)
		}
	}

	return nil
}

// byRowIntString streams or folds 2-key (int64, string) COUNT(*) blocks
// directly from a stack key buffer without appendRowKey dispatch, intermediate
// lkeys copies, or gid materialization.
func (a *aggWorker) byRowIntString(n int, idx []uint32) bool {
	if n == 0 {
		return true
	}
	s := a.s
	vals0, c0, isConst0, dense0, ok0 := pureIntKeyDense(&s.parts[0])
	p1 := &s.parts[1]
	if !ok0 || p1.nullable || p1.dense || (p1.mode != partDict && p1.mode != partBytes) {
		return false
	}
	int0At := func(j, r int) int64 {
		if isConst0 {
			return c0
		}
		if dense0 {
			return vals0[j]
		}

		return vals0[r]
	}
	c1 := p1.col
	tagStr := bytesTag(p1.kind)
	intSeed := tagSeeds[tagInt]

	var stackBuf [256]byte
	stackBuf[0] = tagInt
	stackBuf[9] = tagStr
	buildKey := func(k0 int64, v []byte) ([]byte, uint64) {
		need := 10 + len(v)
		if need <= len(stackBuf) {
			binary.LittleEndian.PutUint64(stackBuf[1:], uint64(k0))
			copy(stackBuf[10:], v)
			key := stackBuf[:need]

			return key, vec.Hash(key[1:]) ^ intSeed
		}
		key := append(appendKeyInt(s.key[:0], k0), tagStr)
		key = append(key, v...)
		s.key = key

		return key, vec.Hash(key[1:]) ^ intSeed
	}

	if p1.mode == partDict {
		codes16 := c1.Codes16
		codes8 := c1.Codes8
		use16 := len(codes16) != 0
		codeAt := func(r int) uint16 {
			if use16 {
				return codes16[r]
			}

			return uint16(codes8[r])
		}
		fold := false
		if !a.highCard && a.staged == nil && a.groups < min(warmGroups, a.w.x.limits.TableGroups) {
			const sample = 512
			if n < sample {
				fold = true
			} else {
				var last [256]uint64
				repeats := 0
				for j := range sample {
					r := j
					if idx != nil {
						r = int(idx[j])
					}
					h := vec.HashTwoInts(int0At(j, r), int64(codeAt(r)))
					slot := &last[uint8(h)]
					if *slot == h {
						repeats++
						if repeats == 4 {
							fold = true

							break
						}
					}
					*slot = h
				}
			}
		}

		var countBuf [1]int64
		emit := func(k0 int64, code uint16, run int64) {
			key, h := buildKey(k0, c1.DictValue(int(code)))
			if fold {
				id := a.group(key, h)
				if a.plan.rows >= 0 {
					a.words[id] += run
				}

				return
			}
			var state []int64
			if a.stride == 1 {
				countBuf[0] = run
				state = countBuf[:]
			}
			a.stage(h, 0, false, key, state)
		}

		before := a.groups
		firstR := 0
		if idx != nil {
			firstR = int(idx[0])
		}
		prevK := int0At(0, firstR)
		prevC := codeAt(firstR)
		run := int64(1)
		if idx == nil && !isConst0 {
			if use16 {
				for j := 1; j < n; j++ {
					k, cd := vals0[j], codes16[j]
					if k == prevK && cd == prevC {
						run++

						continue
					}
					emit(prevK, prevC, run)
					prevK, prevC, run = k, cd, 1
				}
			} else {
				for j := 1; j < n; j++ {
					k, cd := vals0[j], uint16(codes8[j])
					if k == prevK && cd == prevC {
						run++

						continue
					}
					emit(prevK, prevC, run)
					prevK, prevC, run = k, cd, 1
				}
			}
		} else {
			for j := 1; j < n; j++ {
				r := j
				if idx != nil {
					r = int(idx[j])
				}
				k := int0At(j, r)
				cd := codeAt(r)
				if k == prevK && cd == prevC {
					run++

					continue
				}
				emit(prevK, prevC, run)
				prevK, prevC, run = k, cd, 1
			}
		}
		emit(prevK, prevC, run)
		if fold {
			if a.groups >= 4096 && (a.groups-before)*4 > n {
				a.highCard = true
			}
			if a.groups >= min(warmGroups, a.w.x.limits.TableGroups) || (a.table != nil && a.table.Full()) || (a.groups > 0 && a.w.x.shouldSpill()) {
				a.spill()
				if a.staged != nil && a.w.x.shouldSpill() {
					a.spillStagedToDisk()
				}
			}
		}

		return true
	}

	// partBytes: flat string column.
	offs, data := c1.Offsets, c1.Data
	fold := false
	if !a.highCard && a.staged == nil && a.groups < min(warmGroups, a.w.x.limits.TableGroups) {
		const sample = 512
		if n < sample {
			fold = true
		} else {
			var last [256]uint64
			repeats := 0
			for j := range sample {
				r := j
				if idx != nil {
					r = int(idx[j])
				}
				_, h := buildKey(int0At(j, r), data[offs[r]:offs[r+1]])
				slot := &last[uint8(h)]
				if *slot == h {
					repeats++
					if repeats == 4 {
						fold = true

						break
					}
				}
				*slot = h
			}
		}
	}
	var countBuf [1]int64
	emit := func(k0 int64, v []byte, run int64) {
		key, h := buildKey(k0, v)
		if fold {
			id := a.group(key, h)
			if a.plan.rows >= 0 {
				a.words[id] += run
			}

			return
		}
		var state []int64
		if a.stride == 1 {
			countBuf[0] = run
			state = countBuf[:]
		}
		a.stage(h, 0, false, key, state)
	}
	before := a.groups
	firstR := 0
	if idx != nil {
		firstR = int(idx[0])
	}
	prevK := int0At(0, firstR)
	prevV := data[offs[firstR]:offs[firstR+1]]
	run := int64(1)
	for j := 1; j < n; j++ {
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		k := int0At(j, r)
		v := data[offs[r]:offs[r+1]]
		if k == prevK && string(v) == string(prevV) {
			run++

			continue
		}
		emit(prevK, prevV, run)
		prevK, prevV, run = k, v, 1
	}
	emit(prevK, prevV, run)
	if fold {
		if a.groups >= 4096 && (a.groups-before)*4 > n {
			a.highCard = true
		}
		if a.groups >= min(warmGroups, a.w.x.limits.TableGroups) || (a.table != nil && a.table.Full()) || (a.groups > 0 && a.w.x.shouldSpill()) {
			a.spill()
			if a.staged != nil && a.w.x.shouldSpill() {
				a.spillStagedToDisk()
			}
		}
	}

	return true
}

// byRowTwoIntString streams or folds 3-key (int64, int64, string) COUNT(*)
// blocks directly from a stack key buffer without appendRowKey dispatch,
// intermediate lkeys copies, or gid materialization.
func (a *aggWorker) byRowTwoIntString(n int, idx []uint32) bool {
	if n == 0 {
		return true
	}
	s := a.s
	vals0, c0, isConst0, dense0, ok0 := pureIntKeyDense(&s.parts[0])
	vals1, c1, isConst1, dense1, ok1 := pureIntKeyDense(&s.parts[1])
	p2 := &s.parts[2]
	if !ok0 || !ok1 || p2.nullable || p2.dense || (p2.mode != partDict && p2.mode != partBytes) {
		return false
	}
	int0At := func(j, r int) int64 {
		if isConst0 {
			return c0
		}
		if dense0 {
			return vals0[j]
		}

		return vals0[r]
	}
	int1At := func(j, r int) int64 {
		if isConst1 {
			return c1
		}
		if dense1 {
			return vals1[j]
		}

		return vals1[r]
	}
	col2 := p2.col
	tagStr := bytesTag(p2.kind)
	intSeed := tagSeeds[tagInt]

	var stackBuf [256]byte
	stackBuf[0] = tagInt
	stackBuf[9] = tagInt
	stackBuf[18] = tagStr
	buildKey := func(k0, k1 int64, v []byte) ([]byte, uint64) {
		need := 19 + len(v)
		if need <= len(stackBuf) {
			binary.LittleEndian.PutUint64(stackBuf[1:], uint64(k0))
			binary.LittleEndian.PutUint64(stackBuf[10:], uint64(k1))
			copy(stackBuf[19:], v)
			key := stackBuf[:need]

			return key, vec.Hash(key[1:]) ^ intSeed
		}
		key := append(appendKeyInt(appendKeyInt(s.key[:0], k0), k1), tagStr)
		key = append(key, v...)
		s.key = key

		return key, vec.Hash(key[1:]) ^ intSeed
	}

	if p2.mode == partDict {
		codes16 := col2.Codes16
		codes8 := col2.Codes8
		use16 := len(codes16) != 0
		codeAt := func(r int) uint16 {
			if use16 {
				return codes16[r]
			}

			return uint16(codes8[r])
		}
		fold := false
		if !a.highCard && a.staged == nil && a.groups < min(warmGroups, a.w.x.limits.TableGroups) {
			const sample = 512
			if n < sample {
				fold = true
			} else {
				var last [256]uint64
				repeats := 0
				for j := range sample {
					r := j
					if idx != nil {
						r = int(idx[j])
					}
					h := vec.HashTwoInts(int0At(j, r), int1At(j, r)^int64(uint64(codeAt(r))*0x9e3779b97f4a7c15))
					slot := &last[uint8(h)]
					if *slot == h {
						repeats++
						if repeats == 4 {
							fold = true

							break
						}
					}
					*slot = h
				}
			}
		}

		var countBuf [1]int64
		emit := func(k0, k1 int64, code uint16, run int64) {
			key, h := buildKey(k0, k1, col2.DictValue(int(code)))
			if fold {
				id := a.group(key, h)
				if a.plan.rows >= 0 {
					a.words[id] += run
				}

				return
			}
			var state []int64
			if a.stride == 1 {
				countBuf[0] = run
				state = countBuf[:]
			}
			a.stage(h, 0, false, key, state)
		}

		before := a.groups
		firstR := 0
		if idx != nil {
			firstR = int(idx[0])
		}
		prev0, prev1 := int0At(0, firstR), int1At(0, firstR)
		prevC := codeAt(firstR)
		run := int64(1)
		if idx == nil && !isConst0 && !isConst1 {
			if use16 {
				for j := 1; j < n; j++ {
					k0, k1, cd := vals0[j], vals1[j], codes16[j]
					if k0 == prev0 && k1 == prev1 && cd == prevC {
						run++

						continue
					}
					emit(prev0, prev1, prevC, run)
					prev0, prev1, prevC, run = k0, k1, cd, 1
				}
			} else {
				for j := 1; j < n; j++ {
					k0, k1, cd := vals0[j], vals1[j], uint16(codes8[j])
					if k0 == prev0 && k1 == prev1 && cd == prevC {
						run++

						continue
					}
					emit(prev0, prev1, prevC, run)
					prev0, prev1, prevC, run = k0, k1, cd, 1
				}
			}
		} else {
			for j := 1; j < n; j++ {
				r := j
				if idx != nil {
					r = int(idx[j])
				}
				k0, k1, cd := int0At(j, r), int1At(j, r), codeAt(r)
				if k0 == prev0 && k1 == prev1 && cd == prevC {
					run++

					continue
				}
				emit(prev0, prev1, prevC, run)
				prev0, prev1, prevC, run = k0, k1, cd, 1
			}
		}
		emit(prev0, prev1, prevC, run)
		if fold {
			if a.groups >= 4096 && (a.groups-before)*4 > n {
				a.highCard = true
			}
			if a.groups >= min(warmGroups, a.w.x.limits.TableGroups) || (a.table != nil && a.table.Full()) || (a.groups > 0 && a.w.x.shouldSpill()) {
				a.spill()
				if a.staged != nil && a.w.x.shouldSpill() {
					a.spillStagedToDisk()
				}
			}
		}

		return true
	}

	// partBytes: flat string column.
	offs, data := col2.Offsets, col2.Data
	fold := false
	if !a.highCard && a.staged == nil && a.groups < min(warmGroups, a.w.x.limits.TableGroups) {
		const sample = 512
		if n < sample {
			fold = true
		} else {
			var last [256]uint64
			repeats := 0
			for j := range sample {
				r := j
				if idx != nil {
					r = int(idx[j])
				}
				_, h := buildKey(int0At(j, r), int1At(j, r), data[offs[r]:offs[r+1]])
				slot := &last[uint8(h)]
				if *slot == h {
					repeats++
					if repeats == 4 {
						fold = true

						break
					}
				}
				*slot = h
			}
		}
	}
	var countBuf [1]int64
	emit := func(k0, k1 int64, v []byte, run int64) {
		key, h := buildKey(k0, k1, v)
		if fold {
			id := a.group(key, h)
			if a.plan.rows >= 0 {
				a.words[id] += run
			}

			return
		}
		var state []int64
		if a.stride == 1 {
			countBuf[0] = run
			state = countBuf[:]
		}
		a.stage(h, 0, false, key, state)
	}
	before := a.groups
	firstR := 0
	if idx != nil {
		firstR = int(idx[0])
	}
	prev0, prev1 := int0At(0, firstR), int1At(0, firstR)
	prevV := data[offs[firstR]:offs[firstR+1]]
	run := int64(1)
	for j := 1; j < n; j++ {
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		k0, k1 := int0At(j, r), int1At(j, r)
		v := data[offs[r]:offs[r+1]]
		if k0 == prev0 && k1 == prev1 && string(v) == string(prevV) {
			run++

			continue
		}
		emit(prev0, prev1, prevV, run)
		prev0, prev1, prevV, run = k0, k1, v, 1
	}
	emit(prev0, prev1, prevV, run)
	if fold {
		if a.groups >= 4096 && (a.groups-before)*4 > n {
			a.highCard = true
		}
		if a.groups >= min(warmGroups, a.w.x.limits.TableGroups) || (a.table != nil && a.table.Full()) || (a.groups > 0 && a.w.x.shouldSpill()) {
			a.spill()
			if a.staged != nil && a.w.x.shouldSpill() {
				a.spillStagedToDisk()
			}
		}
	}

	return true
}

// integerGroups numbers the integers of one block without encoding a key
// per row. Slots index representative rows so collisions compare the full int64.
func (a *aggWorker) integerGroups(vals []int64, gid, idx []uint32) bool {
	s := a.s
	// A subsequence of a sorted column has one run per key.
	sorted := slices.IsSorted(vals)
	var slots []int32
	if !sorted {
		size := 1 << bits.Len(uint(max(1, 2*len(gid))-1))
		s.cache = sized(s.cache, size)
		slots = s.cache
		clear(slots)
	}
	var prev int64
	var g uint32
	runs := 0
	for j := range gid {
		r := uint32(j)
		if idx != nil {
			r = idx[j]
		}
		v := vals[r]
		if j == 0 || v != prev {
			prev = v
			runs++
			g = uint32(len(s.lends))
			if !sorted {
				mask := len(slots) - 1
				for slot := int(vec.Mix64(uint64(v))) & mask; ; slot = (slot + 1) & mask {
					entry := slots[slot]
					if entry == 0 {
						slots[slot] = int32(g + 1)
						break
					}
					id := uint32(entry - 1)
					if vals[s.lends[id]] == v {
						g = id
						break
					}
				}
			}
			if int(g) == len(s.lends) {
				s.lends = append(s.lends, r)
				if a.plan.rowsOnly {
					s.lstarts = append(s.lstarts, 0)
				}
			}
		}
		gid[j] = g
		if a.plan.rowsOnly {
			s.lstarts[g]++
		}
	}
	var start uint32
	// Replace representative rows with the boundaries used by localKey.
	for i, r := range s.lends {
		at := len(s.lkeys)
		s.lkeys = appendKeyInt(s.lkeys, vals[r])
		s.lends[i] = uint32(len(s.lkeys))
		s.lhash = append(s.lhash, keyHash(s.lkeys[at:]))
		if a.plan.rowsOnly {
			s.lstarts[i], start = start, start+s.lstarts[i]
		}
	}
	return len(s.lends) < 512 || runs-len(s.lends) > runs/8
}

// repeatingRuns samples non-adjacent runs. Reconsider each block so a worker
// can keep folding frequent keys even after a large tail causes a spill.
func repeatingRuns(hashes []uint64) bool {
	const sample = 512
	if len(hashes) < sample {
		return true
	}
	var last [256]uint64
	repeats := 0
	for _, h := range hashes[:sample] {
		slot := &last[uint8(h)]
		if *slot == h {
			repeats++
			if repeats == 4 {
				return true
			}
		}
		*slot = h
	}
	return false
}

func (a *aggWorker) foldRuns(p *keyPart, inPlace bool, n int, idx []uint32) error {
	s := a.s
	if a.plan.rowsOnly {
		for g, h := range s.lhash {
			id := a.group(a.localKey(p, inPlace, g), h)
			if a.plan.rows >= 0 {
				a.words[id] += int64(s.lstarts[g+1] - s.lstarts[g])
			}
		}
		return nil
	}
	s.lglobal = sized(s.lglobal, len(s.lhash))
	before := a.groups
	deferShared := a.plan.group >= 0
	for g, h := range s.lhash {
		if deferShared {
			s.lglobal[g] = uint32(a.groupDeferred(a.localKey(p, inPlace, g), h))
		} else {
			s.lglobal[g] = uint32(a.group(a.localKey(p, inPlace, g), h))
		}
	}
	if deferShared && a.groups > before {
		a.sharedTableRange(before, a.groups)
	}
	for j, g := range s.gid {
		s.gid[j] = s.lglobal[g]
	}
	return a.feed(&target{words: a.words, gid: s.gid, global: a.global, fromTable: true}, n, idx)
}

// sharedDictOnly resolves all occurring dictionary codes of a single-key
// sharedOnly COUNT(DISTINCT) block in one batched shard pass without inserting
// into the worker's unused local ByteTable.
func (a *aggWorker) sharedDictOnly(n int, idx []uint32, domain int) error {
	s := a.s
	p := &s.parts[0]
	c := p.col
	s.cache = sized(s.cache, domain)
	cache := s.cache
	for i := range cache {
		cache[i] = -1
	}
	s.gid = sized(s.gid, n)
	gid := s.gid
	s.lrows, s.lhash = s.lrows[:0], s.lhash[:0]

	tag := bytesTag(p.kind)
	seed := tagSeeds[tag]
	nullCode := -1
	if p.nullable {
		nullCode = p.card - 1
	}
	assign := func(code int) uint32 {
		g := cache[code]
		if g < 0 {
			g = int32(len(s.lrows))
			cache[code] = g
			s.lrows = append(s.lrows, uint32(code))
			if code == nullCode {
				s.lhash = append(s.lhash, keyHash([]byte{p.absent}))
			} else {
				s.lhash = append(s.lhash, vec.Hash(c.DictValue(code))^seed)
			}
		}

		return uint32(g)
	}
	switch {
	case !p.nullable && (idx == nil || p.dense) && len(c.Codes16) != 0:
		for j, code := range c.Codes16[:n] {
			gid[j] = assign(int(code))
		}
	case !p.nullable && (idx == nil || p.dense) && len(c.Codes8) != 0:
		for j, code := range c.Codes8[:n] {
			gid[j] = assign(int(code))
		}
	case !p.nullable && idx != nil && !p.dense && len(c.Codes16) != 0:
		codes := c.Codes16
		for j, r := range idx {
			gid[j] = assign(int(codes[r]))
		}
	case !p.nullable && idx != nil && !p.dense && len(c.Codes8) != 0:
		codes := c.Codes8
		for j, r := range idx {
			gid[j] = assign(int(codes[r]))
		}
	default:
		lc := a.codes(n, idx)
		for j, code := range lc {
			gid[j] = assign(int(code))
		}
	}

	groups := len(s.lhash)
	if groups == 0 {
		return nil
	}
	s.lglobal = sized(s.lglobal, groups)
	a.sharedRunIDs(p, true)
	t := target{gid: gid, global: s.lglobal, localPart: p, inPlace: true}
	for i := range a.plan.args {
		if err := a.feedArg(i, &t, n, idx); err != nil {
			return err
		}
	}
	if a.w.x.keyEmbedded.Load() {
		for g := 0; g < groups; g++ {
			code := int(s.lrows[g])
			if code == nullCode {
				a.stage(s.lhash[g], p.absent, true, nil, a.plan.init)
			} else {
				a.stage(s.lhash[g], tag, true, c.DictValue(code), a.plan.init)
			}
		}
	}

	return nil
}

// localKey returns the encoded key of a group of the block.
func (a *aggWorker) localKey(p *keyPart, inPlace bool, g int) []byte {
	s := a.s
	if !inPlace {
		start := uint32(0)
		if g > 0 {
			start = s.lends[g-1]
		}

		return s.lkeys[start:s.lends[g]]
	}
	r := s.lrows[g]
	if p.mode == partDict {
		if p.nullable && int(r) == p.card-1 {
			s.key = append(s.key[:0], p.absent)
		} else {
			s.key = append(append(s.key[:0], bytesTag(p.kind)), p.col.DictValue(int(r))...)
		}

		return s.key
	}
	if p.col.Valid != nil && !p.col.Valid.Get(int(r)) {
		s.key = append(s.key[:0], p.absent)
	} else {
		s.key = append(append(s.key[:0], bytesTag(p.kind)), p.col.Data[p.col.Offsets[r]:p.col.Offsets[r+1]]...)
	}

	return s.key
}

// runsOfBytes numbers the runs of equal strings of a flat column, hashing
// each run's string in place.
func (a *aggWorker) runsOfBytes(p *keyPart, gid, idx []uint32) {
	if p.dense {
		idx = nil
	}
	s := a.s
	c := p.col
	offs, data, valid := c.Offsets, c.Data, c.Valid
	seed := tagSeeds[bytesTag(p.kind)]
	var prev []byte
	prevNull, cur := false, -1
	for j := range gid {
		r := uint32(j)
		if idx != nil {
			r = idx[j]
		}
		if valid != nil && !valid.Get(int(r)) {
			if cur < 0 || !prevNull {
				cur = len(s.lhash)
				if a.plan.rowsOnly {
					s.lstarts = append(s.lstarts, uint32(j))
				}
				s.lrows = append(s.lrows, r)
				s.lhash = append(s.lhash, keyHash([]byte{p.absent}))
				prevNull = true
			}
			gid[j] = uint32(cur)

			continue
		}
		v := data[offs[r]:offs[r+1]]
		if cur < 0 || prevNull || string(v) != string(prev) {
			cur = len(s.lhash)
			if a.plan.rowsOnly {
				s.lstarts = append(s.lstarts, uint32(j))
			}
			s.lrows = append(s.lrows, r)
			s.lhash = append(s.lhash, vec.Hash(v)^seed)
			prev, prevNull = v, false
		}
		gid[j] = uint32(cur)
	}
}

// runsOfKeys encodes the key of every selected row and numbers the runs of
// equal keys.
func (a *aggWorker) runsOfKeys(gid, idx []uint32) {
	s := a.s
	cur := -1
	var prev []byte
	for j := range gid {
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		key := s.key[:0]
		for k := range s.parts {
			key = appendRowKey(key, &s.parts[k], j, r, k == len(s.parts)-1)
		}
		s.key = key
		if cur < 0 || string(key) != string(prev) {
			cur = len(s.lhash)
			if a.plan.rowsOnly {
				s.lstarts = append(s.lstarts, uint32(j))
			}
			start := len(s.lkeys)
			s.lkeys = append(s.lkeys, key...)
			s.lends = append(s.lends, uint32(len(s.lkeys)))
			s.lhash = append(s.lhash, keyHash(key))
			prev = s.lkeys[start:]
		}
		gid[j] = uint32(cur)
	}
}

// appendRowKey appends the encoded value of one key for selected row j,
// which is row r of the block.
func appendRowKey(dst []byte, p *keyPart, j, r int, last bool) []byte {
	if p.dense {
		r = j
	}
	switch p.mode {
	case partNull:
		return append(dst, p.absent)
	case partConst:
		if p.nullable && !p.col.Valid.Get(r) {
			return append(dst, p.absent)
		}

		return appendKeyBytes(dst, bytesTag(p.kind), p.val, last)
	case partDict, partBytes:
		if p.col.Valid != nil && !p.col.Valid.Get(r) {
			return append(dst, p.absent)
		}

		return appendKeyBytes(dst, bytesTag(p.kind), p.col.Bytes(r), last)
	case partInts:
		switch {
		case p.computed:
			if p.valid != nil && p.valid[j] == 0 {
				return append(dst, p.absent)
			}

			return appendKeyInt(dst, p.ints[j])
		case p.nullable && !p.col.Valid.Get(r):
			return append(dst, p.absent)
		case p.one:
			return appendKeyInt(dst, p.lo)
		}

		return appendKeyInt(dst, p.col.Int(r))
	}
	if p.computed {
		if p.valid != nil && p.valid[j] == 0 {
			return append(dst, p.absent)
		}

		return appendKeyInt(dst, p.ints[j])
	}
	for kind := vec.KindBool; kind <= vec.KindVariant; kind++ {
		c := p.cols[kind]
		if c == nil || !c.IsValid(r) {
			continue
		}
		switch kind {
		case vec.KindBool:
			return appendKeyBool(dst, c.Bool(r))
		case vec.KindInt:
			return appendKeyInt(dst, c.Int(r))
		case vec.KindFloat:
			if p.rawFloat {
				return appendKeyFloatRaw(dst, c.Float(r))
			}

			return appendKeyFloat(dst, c.Float(r))
		}

		return appendKeyBytes(dst, bytesTag(kind), c.Bytes(r), last)
	}

	return append(dst, p.absent)
}

// feed adds the selected rows to the states of t.
func (a *aggWorker) feed(t *target, n int, idx []uint32) error {
	if n == 0 {
		return nil
	}
	if a.plan.rows >= 0 {
		if t.gid == nil {
			t.words[t.one*a.stride+a.plan.rows] += int64(n)
		} else {
			addRows(t.words, a.stride, a.plan.rows, t.gid)
		}
	}
	if err := a.orderKeys(n, idx); err != nil {
		return err
	}
	if i := a.plan.firstRow; i >= 0 {
		a.firstRows(t, i, n, idx)
	}
	for i := range a.plan.args {
		if arg := &a.plan.args[i]; a.streaming && len(arg.words) == 0 && (len(arg.states) == 0 || (i == a.counted && len(arg.states) == 1)) {
			continue
		}
		if err := a.feedArg(i, t, n, idx); err != nil {
			return err
		}
	}

	return nil
}

func (a *aggWorker) feedArg(i int, t *target, n int, idx []uint32) error {
	w := a.w
	arg := &a.plan.args[i]
	if ((arg.expr.op == OpLength || arg.expr.op == OpByteLength) && !arg.expr.memoize && arg.expr.parentMemo == nil) ||
		(arg.expr.op != OpColumn && !arg.expr.ints) ||
		(w.blockHasRest && arg.expr.op == OpColumn && arg.expr.path != w.q.restPath && w.q.paths[arg.expr.path] != part.TimePath) {
		if arg.picks && a.plan.timePath >= 0 {
			var err error
			if a.times, err = w.column(a.plan.timePath, vec.KindInt); err != nil {
				return err
			}
		}
		o, err := w.operand(arg.expr, n, idx)
		if err != nil {
			return err
		}
		origIdx := idx
		if o.dense {
			idx = nil
		}
		for kind := vec.KindBool; kind <= vec.KindVariant; kind++ {
			if c := o.cols[kind]; c != nil && arg.kinds&kindBit(kind) != 0 {
				a.feedValues(i, kind, c, t, n, idx, origIdx, o.dense, intRange{}, false)
			}
		}

		return nil
	}
	if arg.expr.op != OpColumn {
		vals, valid, err := w.evalInt(arg.expr, n, idx, 0)
		if err != nil {
			return err
		}
		gid := t.gid
		locRows := idx
		if valid != nil {
			if len(arg.states) != 0 {
				vals, gid, locRows = a.compactDenseWithRows(vals[:n], valid, t.gid, idx)
			} else {
				vals, gid = a.compactDense(vals[:n], valid, t.gid)
			}
		}
		a.feedInts(arg, t, gid, vals, nil, locRows, len(vals), intRange{})

		return nil
	}
	for kind := vec.KindBool; kind <= vec.KindVariant; kind++ {
		if arg.kinds&kindBit(kind) == 0 || !w.has(arg.expr.path, kind) {
			continue
		}
		if err := a.feedColumn(i, kind, t, n, idx); err != nil {
			return err
		}
	}

	return nil
}

// feedColumn adds the values that one kind's column of an argument holds in
// the selected rows.
func (a *aggWorker) feedColumn(i int, kind vec.Kind, t *target, n int, idx []uint32) error {
	w := a.w
	arg := &a.plan.args[i]
	var nonNumeric bool
	if kind == vec.KindString && w.shared == nil {
		if ref := w.ref(arg.expr.path, kind); ref != nil && ref.NonNumeric() {
			nonNumeric = true
		}
	}
	numeric := kind == vec.KindInt || kind == vec.KindFloat || (kind == vec.KindString && arg.numbers && !nonNumeric)
	if w.shared == nil && len(arg.distinct) == 0 && !arg.picks && (!numeric || arg.counted) && arg.stateKinds&kindBit(kind) == 0 {
		// Only the number of values is asked for, which needs none of them.
		ref := w.ref(arg.expr.path, kind)
		switch {
		case ref.Count == w.rows:
			a.count(arg, t, t.gid, n)
		case t.gid == nil && idx == nil:
			a.count(arg, t, nil, ref.Count)
		default:
			valid, err := w.presence(arg.expr.path, kind)
			if err != nil {
				return err
			}
			a.countPresent(arg, t, valid, n, idx)
		}

		return nil
	}
	if arg.picks && a.plan.timePath >= 0 {
		var err error
		if a.times, err = w.column(a.plan.timePath, vec.KindInt); err != nil {
			return err
		}
	}
	if arg.placed {
		// The rows that hold a value are all a pick and a count need.
		gid, rows, count := t.gid, idx, n
		var valid vec.Bitmap
		if w.shared != nil {
			valid = w.sharedColumn(arg.expr.path, kind).Valid
		} else if w.ref(arg.expr.path, kind).Count != w.rows {
			var err error
			if valid, err = w.presence(arg.expr.path, kind); err != nil {
				return err
			}
		}
		if valid != nil {
			gid, rows = a.compactValid(valid, t.gid, n, idx)
			count = len(rows)
		}
		a.count(arg, t, gid, count)
		a.pick(arg, t, gid, rows, count)

		return nil
	}
	if w.shared == nil && !arg.picks && (kind == vec.KindInt || kind == vec.KindFloat) {
		ref := w.ref(arg.expr.path, kind)
		if ref.Const() && (kind == vec.KindInt || len(ref.ConstBytes()) == 8) {
			var valid vec.Bitmap
			if ref.Count != w.rows && (t.gid != nil || idx != nil) {
				var err error
				if valid, err = w.presence(arg.expr.path, kind); err != nil {
					return err
				}
			}
			denseCount := n
			if ref.Count != w.rows && t.gid == nil && idx == nil {
				denseCount = ref.Count
			}
			if kind == vec.KindInt {
				a.feedConstIntColumn(arg, t, ref.MinInt, valid, denseCount, n, idx)
			} else {
				v := math.Float64frombits(binary.LittleEndian.Uint64(ref.ConstBytes()))
				a.feedConstFloatColumn(i, arg, t, v, valid, denseCount, n, idx)
			}

			return nil
		}
		if kind == vec.KindInt && t.gid == nil && idx == nil && !w.x.scanText && w.ext == nil && w.lake == nil && w.p != nil && w.b != nil &&
			len(arg.distinct) == 0 && arg.stateKinds&kindBit(vec.KindInt) == 0 && !arg.sketched {
			if done, err := a.feedBlockIntMeta(arg, t, ref); done || err != nil {
				return err
			}
		}
	}
	if kind == vec.KindString && a.coded.args[i] {
		if d, ref := w.dictionary(arg.expr.path); d != nil {
			if done, err := a.codedValues(i, ref, d, t, n, idx); done || err != nil {
				return err
			}
		}
	}
	var rng intRange
	if w.shared == nil && kind == vec.KindInt {
		if ref := w.ref(arg.expr.path, kind); ref != nil {
			rng = intRange{lo: ref.MinInt, hi: ref.MaxInt, known: true}
		}
	}
	c, err := w.column(arg.expr.path, kind)
	if err != nil {
		return err
	}
	a.feedValues(i, kind, c, t, n, idx, idx, false, rng, nonNumeric)

	return nil
}

// feedBlockIntMeta settles a whole-block, single-group KindInt column directly
// from directory bounds (MinInt/MaxInt/Count) and SEC_PART_INT_SUMS without
// reading or decompressing the integer chunk.
func (a *aggWorker) feedBlockIntMeta(arg *aggArg, t *target, ref *part.ColumnRef) (bool, error) {
	needSum := false
	for _, wi := range arg.words {
		switch a.plan.words[wi].op {
		case wordCount, wordCountInt, wordMinInt, wordMaxInt,
			wordCountFloat, wordSumFloat, wordMinFloat, wordMaxFloat, wordSumIntHi:
		case wordSumInt:
			needSum = true
		default:
			return false, nil
		}
	}
	var sum vec.Int128
	if needSum && ref.Count > 0 {
		w := a.w
		if !w.p.HasPartIntSums() || !w.pathOK[arg.expr.path] {
			return false, nil
		}
		pis, err := w.p.PartIntSums(w.pathID[arg.expr.path])
		if err != nil {
			return false, err
		}
		blk := w.b.Index()
		if pis == nil || blk < 0 || blk >= len(pis.BlockSums) || int(pis.BlockCounts[blk]) != ref.Count {
			return false, nil
		}
		sum = pis.BlockSums[blk]
	}
	if ref.Count == 0 {
		return true, nil
	}
	words := t.words[t.one*a.stride : (t.one+1)*a.stride]
	for _, wi := range arg.words {
		switch a.plan.words[wi].op {
		case wordCount, wordCountInt:
			words[wi] += int64(ref.Count)
		case wordSumInt:
			addInt128Words(words[wi:wi+2], int64(sum.Lo), sum.Hi)
		case wordMinInt:
			words[wi] = min(words[wi], ref.MinInt)
		case wordMaxInt:
			words[wi] = max(words[wi], ref.MaxInt)
		}
	}

	return true, nil
}

// firstRows offers the selected rows, which are listed in their order, to
// the pick among all rows at word i.
func (a *aggWorker) firstRows(t *target, i, n int, idx []uint32) {
	place, stride := a.w.place, a.stride
	if t.gid == nil {
		loc := place
		if idx != nil {
			loc += int64(idx[0])
		}
		mergePick(t.words[t.one*stride+i:], loc, loc, true)

		return
	}
	for j, g := range t.gid[:n] {
		loc := place + int64(j)
		if idx != nil {
			loc = place + int64(idx[j])
		}
		mergePick(t.words[int(g)*stride+i:], loc, loc, true)
	}
}

// orderKeys computes the keys of the plan's orders for the selected rows of
// the open block.
func (a *aggWorker) orderKeys(n int, idx []uint32) error {
	w, s := a.w, a.s
	for k := range a.plan.orders {
		o := &a.plan.orders[k]
		op, err := w.operand(o.expr, n, idx)
		if err != nil {
			return err
		}
		s.okeys[k], s.ohas[k] = sized(s.okeys[k], w.rows), sized(s.ohas[k], w.rows)
		keys, has := s.okeys[k], s.ohas[k]
		clear(has)
		for kind := vec.KindInt; kind <= vec.KindFloat; kind++ {
			c := op.cols[kind]
			if c == nil {
				continue
			}
			for j := 0; j < n; j++ {
				r := j
				if idx != nil {
					r = int(idx[j])
				}
				at := r
				if op.dense {
					at = j
				}
				switch {
				case !c.IsValid(at):
				case kind == vec.KindFloat:
					keys[r], has[r] = orderedFloat(c.Float(at)), 1
				case o.floats:
					keys[r], has[r] = orderedFloat(float64(c.Int(at))), 1
				default:
					keys[r], has[r] = c.Int(at), 1
				}
			}
		}
	}

	return nil
}

// pick offers the n rows that hold a value of an argument, row rows[j] or j
// of the block for group gid[j], to the picks of their groups.
func (a *aggWorker) pick(arg *aggArg, t *target, gid, rows []uint32, n int) {
	place, stride := a.w.place, a.stride
	for _, i := range arg.words {
		op := a.plan.words[i].op
		if op < wordFirst || op > wordArgMax {
			continue
		}
		least := op.least()
		var keys []int64
		var has []uint8
		if op >= wordArgMin {
			keys, has = a.s.okeys[a.plan.words[i].by], a.s.ohas[a.plan.words[i].by]
		}
		for j := 0; j < n; j++ {
			r, g := j, t.one
			if rows != nil {
				r = int(rows[j])
			}
			if t.gid != nil {
				g = int(gid[j])
			}
			loc := place + int64(r)
			key := loc
			switch {
			case keys != nil:
				if has[r] == 0 {
					continue
				}
				key = keys[r]
			case op >= wordEarliest:
				key = a.times.Int(r)
			}
			mergePick(t.words[g*stride+i:], key, loc, least)
		}
	}
}

// feedValues adds the values that column c of an argument holds in the
// selected rows. When dense is true, c holds n values corresponding to
// origIdx[0..n-1] (or 0..n-1 when origIdx is nil).
func (a *aggWorker) feedValues(i int, kind vec.Kind, c *vec.Column, t *target, n int, idx, origIdx []uint32, dense bool, rng intRange, nonNumeric bool) {
	arg := &a.plan.args[i]
	if !arg.picks && len(arg.states) == 0 && c.Layout == vec.Const && (kind == vec.KindInt || kind == vec.KindFloat) {
		if kind == vec.KindInt {
			a.feedConstIntColumn(arg, t, c.Ints[0], c.Valid, n, n, idx)
		} else {
			a.feedConstFloatColumn(i, arg, t, c.Floats[0], c.Valid, n, n, idx)
		}

		return
	}
	gid, rows, count := t.gid, idx, n
	if c.Valid != nil {
		gid, rows = a.compactValid(c.Valid, t.gid, n, idx)
		count = len(rows)
	}
	locRows := rows
	if len(arg.states) != 0 && dense && origIdx != nil {
		if rows == nil {
			locRows = origIdx
		} else {
			a.s.locRows = a.s.locRows[:0]
			for _, j := range rows {
				a.s.locRows = append(a.s.locRows, origIdx[j])
			}
			locRows = a.s.locRows
		}
	}
	if arg.picks {
		a.pick(arg, t, gid, rows, count)
	}
	switch kind {
	case vec.KindInt:
		if c.Layout == vec.Const {
			a.feedConstIntValues(arg, t, c.Ints[0], gid, count)
			if len(arg.states) != 0 {
				a.feedLists(arg, t, vec.KindInt, c, nil, nil, gid, rows, locRows, count)
			}

			return
		}
		a.feedInts(arg, t, gid, c.Ints, rows, locRows, count, rng)
	case vec.KindFloat:
		if c.Layout == vec.Const {
			a.feedConstFloatValues(i, arg, t, c.Floats[0], gid, count)
			if len(arg.states) != 0 {
				a.feedLists(arg, t, vec.KindFloat, c, nil, nil, gid, rows, locRows, count)
			}

			return
		}
		a.floats[i] = a.floats[i] || count > 0
		a.feedFloats(arg, t, gid, c.Floats, rows, locRows, count)
	default:
		a.count(arg, t, gid, count)
		for _, d := range arg.distinct {
			if !a.streaming {
				a.distinctBytes(d, t, c, kind, gid, rows, count)
				a.settle(d)
			}
		}
		if kind == vec.KindString && arg.numbers && !nonNumeric {
			a.feedText(i, t, c, gid, rows, count)
		}
		if len(arg.states) != 0 {
			if kind == vec.KindString {
				a.feedStrings(arg, t, c, gid, rows, count, nonNumeric)
			}
			a.feedHashes(arg, t, kind, c, nil, nil, gid, rows, count)
			a.feedLists(arg, t, kind, c, nil, nil, gid, rows, locRows, count)
		}
	}
}

// compactValid returns the selected rows that valid marks and their groups.
func (a *aggWorker) compactValid(valid vec.Bitmap, gid []uint32, n int, idx []uint32) (groups, rows []uint32) {
	s := a.s
	s.idx2 = s.idx2[:0]
	if gid == nil {
		if idx == nil {
			s.idx2 = valid.AppendSet(s.idx2)
			// The bitmap's last word may mark positions past the rows.
			for len(s.idx2) > 0 && int(s.idx2[len(s.idx2)-1]) >= n {
				s.idx2 = s.idx2[:len(s.idx2)-1]
			}

			return nil, s.idx2
		}
		s.idx2 = vec.IndexesAndBitmap(append(s.idx2, idx...), valid)

		return nil, s.idx2
	}
	s.gid2 = s.gid2[:0]
	for j := 0; j < n; j++ {
		r := uint32(j)
		if idx != nil {
			r = idx[j]
		}
		if valid.Get(int(r)) {
			s.idx2 = append(s.idx2, r)
			s.gid2 = append(s.gid2, gid[j])
		}
	}

	return s.gid2, s.idx2
}

// compactDense returns the values that valid marks and their groups.
func (a *aggWorker) compactDense(vals []int64, valid []uint8, gid []uint32) ([]int64, []uint32) {
	s := a.s
	s.dense = s.dense[:0]
	s.gid2 = s.gid2[:0]
	for j, v := range vals {
		if valid[j] == 0 {
			continue
		}
		s.dense = append(s.dense, v)
		if gid != nil {
			s.gid2 = append(s.gid2, gid[j])
		}
	}
	if gid == nil {
		return s.dense, nil
	}

	return s.dense, s.gid2
}

// compactDenseWithRows returns the values that valid marks, their groups, and
// their original block row indices when origIdx is non-nil (or dense indices).
func (a *aggWorker) compactDenseWithRows(vals []int64, valid []uint8, gid, origIdx []uint32) ([]int64, []uint32, []uint32) {
	s := a.s
	s.dense = s.dense[:0]
	s.gid2 = s.gid2[:0]
	s.locRows = s.locRows[:0]
	for j, v := range vals {
		if valid[j] == 0 {
			continue
		}
		s.dense = append(s.dense, v)
		if gid != nil {
			s.gid2 = append(s.gid2, gid[j])
		}
		if origIdx != nil {
			s.locRows = append(s.locRows, origIdx[j])
		} else {
			s.locRows = append(s.locRows, uint32(j))
		}
	}
	if gid == nil {
		return s.dense, nil, s.locRows
	}

	return s.dense, s.gid2, s.locRows
}

// count adds n values to the argument's count words.
func (a *aggWorker) count(arg *aggArg, t *target, gid []uint32, n int) {
	for _, i := range arg.words {
		if a.plan.words[i].op != wordCount {
			continue
		}
		if t.gid == nil {
			t.words[t.one*a.stride+i] += int64(n)
		} else {
			addRows(t.words, a.stride, i, gid[:n])
		}
	}
}

// countPresent adds the selected rows that valid marks to the argument's
// count words.
func (a *aggWorker) countPresent(arg *aggArg, t *target, valid vec.Bitmap, n int, idx []uint32) {
	stride := a.stride
	for _, i := range arg.words {
		if a.plan.words[i].op != wordCount {
			continue
		}
		switch {
		case t.gid == nil && idx == nil:
			t.words[t.one*stride+i] += int64(valid.Rank(n))
		case t.gid == nil:
			var c uint64
			for _, r := range idx {
				c += valid[r>>6] >> (r & 63) & 1
			}
			t.words[t.one*stride+i] += int64(c)
		case idx == nil:
			for j, g := range t.gid[:n] {
				t.words[int(g)*stride+i] += int64(valid[j>>6] >> (uint(j) & 63) & 1)
			}
		default:
			for j, g := range t.gid[:n] {
				r := idx[j]
				t.words[int(g)*stride+i] += int64(valid[r>>6] >> (r & 63) & 1)
			}
		}
	}
}

// feedText adds the numbers that the strings of c hold in the n rows listed
// in rows, or the first n rows when it is nil, to the words of argument i
// that read numbers.
func (a *aggWorker) feedText(i int, t *target, c *vec.Column, gid, rows []uint32, n int) {
	if n == 0 {
		return
	}
	if c.Layout == vec.Const {
		if _, ok := numberText(c.Bytes(0)); !ok {
			return
		}
	} else if c.Layout == vec.Dict {
		anyNum := false
		for d := 0; d < c.DictLen(); d++ {
			if _, ok := numberText(c.DictValue(d)); ok {
				anyNum = true

				break
			}
		}
		if !anyNum {
			return
		}
	}
	arg, s := &a.plan.args[i], a.s
	ints, floats := s.textInts[:0], s.textFloats[:0]
	intGroups, floatGroups := s.textIntGroups[:0], s.textFloatGroups[:0]
	for j := 0; j < n; j++ {
		g, r := uint32(t.one), j
		if t.gid != nil {
			g = gid[j]
		}
		if rows != nil {
			r = int(rows[j])
		}
		v, ok := numberText(columnBytes(c, r))
		switch {
		case !ok:
		case v.Kind == vec.KindInt:
			ints, intGroups = append(ints, v.Int), append(intGroups, g)
		default:
			floats, floatGroups = append(floats, v.Float), append(floatGroups, g)
		}
	}
	s.textInts, s.textFloats, s.textIntGroups, s.textFloatGroups = ints, floats, intGroups, floatGroups
	a.intWords(arg, t, intGroups, ints, nil, len(ints), true)
	if arg.sketched {
		a.feedSketchInts(arg, t, ints, intGroups, nil, len(ints), intRange{})
	}
	if len(floats) != 0 {
		a.floats[i] = true
		a.floatWords(arg, t, floatGroups, floats, nil, len(floats), true)
		if arg.sketched {
			a.feedSketchFloats(arg, t, floats, floatGroups, nil, len(floats))
		}
	}
}

// feedInts adds n integers to the argument's words: vals[rows[j]], or
// vals[j] when rows is nil, belongs to group gid[j].
func (a *aggWorker) feedInts(arg *aggArg, t *target, gid []uint32, vals []int64, rows, locRows []uint32, n int, rng intRange) {
	if n == 0 {
		return
	}
	a.intWords(arg, t, gid, vals, rows, n, false)
	for _, d := range arg.distinct {
		if !a.streaming {
			a.distinctInts(d, t, gid, vals, rows, n)
			a.settle(d)
		}
	}
	if arg.hll >= 0 {
		a.feedHashes(arg, t, vec.KindInt, nil, vals, nil, gid, rows, n)
	}
	if len(arg.states) != 0 {
		a.feedLists(arg, t, vec.KindInt, nil, vals, nil, gid, rows, locRows, n)
	}
	if arg.sketched {
		a.feedSketchInts(arg, t, vals, gid, rows, n, rng)
	}
}

// intWords adds n integers to the argument's words; text says that they are
// the numbers of strings, which the words that count values of every kind
// counted already.
func (a *aggWorker) intWords(arg *aggArg, t *target, gid []uint32, vals []int64, rows []uint32, n int, text bool) {
	if n == 0 {
		return
	}
	stride := a.stride
	for _, i := range arg.words {
		op := a.plan.words[i].op
		if text && op == wordCount {
			continue
		}
		if t.gid == nil {
			word := &t.words[t.one*stride+i]
			switch op {
			case wordCount, wordCountInt:
				*word += int64(n)
			case wordSumInt:
				s := sumInts(vals, rows, n)
				addInt128Words(t.words[t.one*stride+i:t.one*stride+i+2], int64(s.Lo), s.Hi)
			case wordMinInt:
				*word = min(*word, minIntSlice(vals, rows, n))
			case wordMaxInt:
				*word = max(*word, maxIntSlice(vals, rows, n))
			case wordVarN:
				for j := 0; j < n; j++ {
					r := j
					if rows != nil {
						r = int(rows[j])
					}
					addSpread(t.words[t.one*stride+i:], float64(vals[r]))
				}
			}

			continue
		}
		switch op {
		case wordVarN:
			for j, g := range gid[:n] {
				r := j
				if rows != nil {
					r = int(rows[j])
				}
				addSpread(t.words[int(g)*stride+i:], float64(vals[r]))
			}
		case wordCount, wordCountInt:
			addRows(t.words, stride, i, gid[:n])
		case wordSumInt:
			addInts(t.words, stride, i, gid[:n], vals, rows)
		case wordMinInt:
			minInts(t.words, stride, i, gid[:n], vals, rows)
		case wordMaxInt:
			maxInts(t.words, stride, i, gid[:n], vals, rows)
		}
	}
}

func (a *aggWorker) feedFloats(arg *aggArg, t *target, gid []uint32, vals []float64, rows, locRows []uint32, n int) {
	if arg.hll >= 0 {
		a.feedHashes(arg, t, vec.KindFloat, nil, nil, vals, gid, rows, n)
	}
	if len(arg.states) != 0 {
		a.feedLists(arg, t, vec.KindFloat, nil, nil, vals, gid, rows, locRows, n)
	}
	if arg.sketched {
		a.feedSketchFloats(arg, t, vals, gid, rows, n)
	}
	a.floatWords(arg, t, gid, vals, rows, n, false)
	a.distinctFloats(arg, t, gid, vals, rows, n)
}

// floatWords adds n floats to the argument's words, as intWords does
// integers.
func (a *aggWorker) floatWords(arg *aggArg, t *target, gid []uint32, vals []float64, rows []uint32, n int, text bool) {
	stride := a.stride
	for _, i := range arg.words {
		op := a.plan.words[i].op
		if text && op == wordCount {
			continue
		}
		for j := 0; j < n; j++ {
			g := t.one
			if t.gid != nil {
				g = int(gid[j])
			}
			v := vals[j]
			if rows != nil {
				v = vals[rows[j]]
			}
			word := &t.words[g*stride+i]
			switch op {
			case wordVarN:
				addSpread(t.words[g*stride+i:], v)
			case wordCount, wordCountFloat:
				*word++
			case wordSumFloat:
				*word = floatWord(wordFloat(*word) + v)
			case wordMinFloat:
				*word = floatWord(min(wordFloat(*word), v))
			case wordMaxFloat:
				*word = floatWord(max(wordFloat(*word), v))
			}
		}
	}
}

// distinctFloats logs n floats for the distinct counts of an argument.
func (a *aggWorker) distinctFloats(arg *aggArg, t *target, gid []uint32, vals []float64, rows []uint32, n int) {
	embedded := a.w.x.keyEmbedded.Load()
	for _, d := range arg.distinct {
		if a.streaming {
			break
		}
		log := a.dlogs[d]
		for j := 0; j < n; j++ {
			g := t.one
			if t.gid != nil {
				g = int(gid[j])
			}
			v := vals[j]
			if rows != nil {
				v = vals[rows[j]]
			}
			// A float that equals an integer counts as that integer.
			var lo, hi uint64
			if i, ok := whole(v); ok {
				lo, hi = vec.Mix64(uint64(i)), vec.Mix64(uint64(i)^kindSeeds[vec.KindInt])
			} else {
				lo, hi = vec.Mix64(math.Float64bits(v)), vec.Mix64(math.Float64bits(v)^kindSeeds[vec.KindFloat])
			}
			if !embedded {
				a.addDistinct(log, t.global[g], lo, hi)
			} else {
				a.addDistinctFor(d, log, t, g, lo, hi)
			}
		}
		a.settle(d)
	}
}

// kindSeeds keep equal bit patterns of different kinds apart in a distinct
// count; strings need none because they are hashed whole.
var kindSeeds = [kindSlots + 1]uint64{
	vec.KindBool:    0x9ae16a3b2f90404f,
	vec.KindInt:     0xc3a5c85c97cb3127,
	vec.KindFloat:   0xb492b66fbe98f273,
	vec.KindVariant: 0x9fb21c651e98df25,
}

// addDistinct logs one value of a group for a distinct count.
func (a *aggWorker) addDistinct(log *vec.KeyPartitions, group uint32, lo, hi uint64) {
	// Mixing the group into one word keeps equal values of different groups
	// apart without widening the record.
	log.AddPair(lo^vec.Mix64(uint64(group)+1), hi, group)
}

// addDistinctFor routes a distinct value when keyEmbedded is active.
func (a *aggWorker) addDistinctFor(d int, log *vec.KeyPartitions, t *target, g int, lo, hi uint64) {
	if gid := t.global[g]; gid != keyEmbeddedGroupID {
		a.addDistinct(log, gid, lo, hi)
		return
	}
	if t.fromTable {
		a.addDistinctKey(d, a.table.KeyHash(g), a.table.Key(g), lo, hi)
		return
	}
	a.addDistinctKey(d, a.s.lhash[g], a.localKey(t.localPart, t.inPlace, g), lo, hi)
}

func (a *aggWorker) distinctInts(d int, t *target, gid []uint32, vals []int64, rows []uint32, n int) {
	log := a.dlogs[d]
	lastG, last := -1, int64(0)
	if !a.w.x.keyEmbedded.Load() {
		for j := 0; j < n; j++ {
			g := t.one
			if t.gid != nil {
				g = int(gid[j])
			}
			v := vals[j]
			if rows != nil {
				v = vals[rows[j]]
			}
			if g == lastG && v == last {
				continue
			}
			lastG, last = g, v
			a.addDistinct(log, t.global[g], vec.Mix64(uint64(v)), vec.Mix64(uint64(v)^kindSeeds[vec.KindInt]))
		}
		return
	}
	for j := 0; j < n; j++ {
		g := t.one
		if t.gid != nil {
			g = int(gid[j])
		}
		v := vals[j]
		if rows != nil {
			v = vals[rows[j]]
		}
		if g == lastG && v == last {
			continue
		}
		lastG, last = g, v
		a.addDistinctFor(d, log, t, g, vec.Mix64(uint64(v)), vec.Mix64(uint64(v)^kindSeeds[vec.KindInt]))
	}
}

// distinctBytes logs the strings, variants or booleans of c in the n rows
// listed in rows, or the first n rows when it is nil.
func (a *aggWorker) distinctBytes(d int, t *target, c *vec.Column, kind vec.Kind, gid, rows []uint32, n int) {
	log := a.dlogs[d]
	seed := kindSeeds[kind]
	embedded := a.w.x.keyEmbedded.Load()
	if kind == vec.KindBool {
		for j := 0; j < n; j++ {
			g, r := t.one, j
			if t.gid != nil {
				g = int(gid[j])
			}
			if rows != nil {
				r = int(rows[j])
			}
			v := uint64(0)
			if c.Bool(r) {
				v = 1
			}
			if !embedded {
				a.addDistinct(log, t.global[g], vec.Mix64(v), vec.Mix64(v^seed))
			} else {
				a.addDistinctFor(d, log, t, g, vec.Mix64(v), vec.Mix64(v^seed))
			}
		}

		return
	}
	if c.Layout == vec.Dict {
		// An entry is hashed once, and given to a group once for as long
		// as the rows that hold it stay with that group.
		s := a.s
		s.hashes, s.added = sized(s.hashes, 2*c.DictLen()), sized(s.added, c.DictLen())
		hashes, added := s.hashes, s.added
		clear(added)
		for j := 0; j < n; j++ {
			g, r := t.one, j
			if t.gid != nil {
				g = int(gid[j])
			}
			if rows != nil {
				r = int(rows[j])
			}
			code := c.Code(r)
			switch added[code] {
			case uint32(g) + 1:
				continue
			case 0:
				hashes[2*code], hashes[2*code+1] = vec.Hash128(c.DictValue(code))
			}
			added[code] = uint32(g) + 1
			if !embedded {
				a.addDistinct(log, t.global[g], hashes[2*code], hashes[2*code+1]^seed)
			} else {
				a.addDistinctFor(d, log, t, g, hashes[2*code], hashes[2*code+1]^seed)
			}
		}

		return
	}
	lastG := -1
	var last []byte
	for j := 0; j < n; j++ {
		g, r := t.one, j
		if t.gid != nil {
			g = int(gid[j])
		}
		if rows != nil {
			r = int(rows[j])
		}
		var v []byte
		switch c.Layout {
		case vec.Flat:
			v = c.Data[c.Offsets[r]:c.Offsets[r+1]]
		default:
			v = c.DictValue(0)
		}
		// A run of rows with one group and value adds its value once.
		if g == lastG && string(v) == string(last) {
			continue
		}
		lastG, last = g, v
		lo, hi := vec.Hash128(v)
		if !embedded {
			a.addDistinct(log, t.global[g], lo, hi^seed)
		} else {
			a.addDistinctFor(d, log, t, g, lo, hi^seed)
		}
	}
}

func addRows(words []int64, stride, off int, gid []uint32) {
	for _, g := range gid {
		words[int(g)*stride+off]++
	}
}

func addInts(words []int64, stride, off int, gid []uint32, vals []int64, rows []uint32) {
	if rows == nil {
		for j, g := range gid {
			base := int(g)*stride + off
			addInt64Words(words[base:base+2], vals[j])
		}

		return
	}
	for j, g := range gid {
		base := int(g)*stride + off
		addInt64Words(words[base:base+2], vals[rows[j]])
	}
}

func minInts(words []int64, stride, off int, gid []uint32, vals []int64, rows []uint32) {
	if rows == nil {
		for j, g := range gid {
			if w := &words[int(g)*stride+off]; vals[j] < *w {
				*w = vals[j]
			}
		}

		return
	}
	for j, g := range gid {
		if w, v := &words[int(g)*stride+off], vals[rows[j]]; v < *w {
			*w = v
		}
	}
}

func maxInts(words []int64, stride, off int, gid []uint32, vals []int64, rows []uint32) {
	if rows == nil {
		for j, g := range gid {
			if w := &words[int(g)*stride+off]; vals[j] > *w {
				*w = vals[j]
			}
		}

		return
	}
	for j, g := range gid {
		if w, v := &words[int(g)*stride+off], vals[rows[j]]; v > *w {
			*w = v
		}
	}
}

func sumInts(vals []int64, rows []uint32, n int) vec.Int128 {
	if rows == nil {
		return vec.SumInt128(vals[:n])
	}
	var s vec.Int128
	for _, r := range rows[:n] {
		s.AddInt64(vals[r])
	}

	return s
}

func minIntSlice(vals []int64, rows []uint32, n int) int64 {
	if rows == nil {
		return vec.MinInt64(vals[:n])
	}
	lo := int64(math.MaxInt64)
	for _, r := range rows[:n] {
		if v := vals[r]; v < lo {
			lo = v
		}
	}

	return lo
}

func maxIntSlice(vals []int64, rows []uint32, n int) int64 {
	if rows == nil {
		return vec.MaxInt64(vals[:n])
	}
	hi := int64(math.MinInt64)
	for _, r := range rows[:n] {
		if v := vals[r]; v > hi {
			hi = v
		}
	}

	return hi
}

func mulInt128(v int64, count int) vec.Int128 {
	neg := v < 0
	uv := uint64(v)
	if neg {
		uv = -uv
	}
	hi, lo := bits.Mul64(uv, uint64(count))
	if neg {
		var borrow uint64
		lo, borrow = bits.Sub64(0, lo, 0)
		hi, _ = bits.Sub64(0, hi, borrow)
	}

	return vec.Int128{Lo: lo, Hi: int64(hi)}
}

func (a *aggWorker) targetGroupCount(t *target) int {
	if t.words != nil && a.stride > 0 {
		return len(t.words) / a.stride
	}

	return len(t.global)
}

func countValidSelected(valid vec.Bitmap, n int, idx []uint32) int {
	if idx == nil {
		return valid.Rank(n)
	}
	count := 0
	for _, r := range idx[:n] {
		count += int(valid[r>>6] >> (r & 63) & 1)
	}

	return count
}

// forEachConstGroup tallies present rows per group in gid[:n] and calls fn once
// per group (or per evicted direct-mapped cache slot when group count > 256).
func (a *aggWorker) forEachConstGroup(t *target, gid []uint32, valid vec.Bitmap, n int, idx []uint32, fn func(g, count int)) {
	if n == 0 {
		return
	}
	numGroups := a.targetGroupCount(t)
	if numGroups > 0 && numGroups <= 256 {
		var counts [256]uint32
		switch {
		case valid == nil:
			gs := gid[:n]
			j := 0
			for ; j < len(gs)-3; j += 4 {
				g0, g1, g2, g3 := gs[j], gs[j+1], gs[j+2], gs[j+3]
				counts[uint8(g0)]++
				counts[uint8(g1)]++
				counts[uint8(g2)]++
				counts[uint8(g3)]++
			}
			for ; j < len(gs); j++ {
				counts[uint8(gs[j])]++
			}
		case idx == nil:
			for j, g := range gid[:n] {
				counts[uint8(g)] += uint32(valid[j>>6] >> (uint(j) & 63) & 1)
			}
		default:
			for j, g := range gid[:n] {
				r := idx[j]
				counts[uint8(g)] += uint32(valid[r>>6] >> (r & 63) & 1)
			}
		}
		for g := 0; g < numGroups; g++ {
			if c := counts[g]; c != 0 {
				fn(g, int(c))
			}
		}

		return
	}
	type slot struct{ g, c uint32 }
	var acc [256]slot
	record := func(g uint32) {
		s := &acc[uint8(g)]
		if s.g == g+1 {
			s.c++

			return
		}
		if s.g != 0 {
			fn(int(s.g-1), int(s.c))
		}
		s.g, s.c = g+1, 1
	}
	switch {
	case valid == nil:
		for _, g := range gid[:n] {
			record(g)
		}
	case idx == nil:
		for j, g := range gid[:n] {
			if valid[j>>6]>>(uint(j)&63)&1 != 0 {
				record(g)
			}
		}
	default:
		for j, g := range gid[:n] {
			r := idx[j]
			if valid[r>>6]>>(r&63)&1 != 0 {
				record(g)
			}
		}
	}
	for i := range acc {
		if acc[i].g != 0 {
			fn(int(acc[i].g-1), int(acc[i].c))
		}
	}
}

func (a *aggWorker) feedConstIntColumn(arg *aggArg, t *target, v int64, valid vec.Bitmap, denseCount, n int, idx []uint32) {
	if t.gid == nil {
		count := denseCount
		if valid != nil {
			count = countValidSelected(valid, n, idx)
		}
		a.feedConstIntGroup(arg, t, t.one, v, count)
		a.settleConstDistinct(arg)

		return
	}
	a.forEachConstGroup(t, t.gid, valid, n, idx, func(g, count int) {
		a.feedConstIntGroup(arg, t, g, v, count)
	})
	a.settleConstDistinct(arg)
}

func (a *aggWorker) feedConstIntValues(arg *aggArg, t *target, v int64, gid []uint32, count int) {
	if count == 0 {
		return
	}
	if t.gid == nil {
		a.feedConstIntGroup(arg, t, t.one, v, count)
		a.settleConstDistinct(arg)

		return
	}
	a.forEachConstGroup(t, gid, nil, count, nil, func(g, c int) {
		a.feedConstIntGroup(arg, t, g, v, c)
	})
	a.settleConstDistinct(arg)
}

func (a *aggWorker) feedConstIntGroup(arg *aggArg, t *target, g int, v int64, count int) {
	if count == 0 {
		return
	}
	base := g * a.stride
	for _, i := range arg.words {
		op := a.plan.words[i].op
		word := &t.words[base+i]
		switch op {
		case wordCount, wordCountInt:
			*word += int64(count)
		case wordSumInt:
			s := mulInt128(v, count)
			addInt128Words(t.words[base+i:base+i+2], int64(s.Lo), s.Hi)
		case wordMinInt:
			*word = min(*word, v)
		case wordMaxInt:
			*word = max(*word, v)
		case wordVarN:
			src := [3]int64{int64(count), floatWord(float64(v)), floatWord(0)}
			mergeSpread(t.words[base+i:base+i+3], src[:])
		}
	}
	if len(arg.distinct) != 0 && !a.streaming {
		lo, hi := vec.Mix64(uint64(v)), vec.Mix64(uint64(v)^kindSeeds[vec.KindInt])
		embedded := a.w.x.keyEmbedded.Load()
		for _, d := range arg.distinct {
			if !embedded {
				a.addDistinct(a.dlogs[d], t.global[g], lo, hi)
			} else {
				a.addDistinctFor(d, a.dlogs[d], t, g, lo, hi)
			}
		}
	}
	if arg.hll >= 0 && !(a.counted >= 0 && arg == &a.plan.args[a.counted]) {
		word := &t.words[base+arg.hll]
		*word = int64(hllAdd(&a.heap, stateRef(*word), hashInt(v)))
	}
	if arg.sketched {
		addIntSketch(&a.heap, arg.sketch, t.words[base:base+a.stride], v, uint64(count))
	}
}

func (a *aggWorker) feedConstFloatColumn(argIdx int, arg *aggArg, t *target, v float64, valid vec.Bitmap, denseCount, n int, idx []uint32) {
	if t.gid == nil {
		count := denseCount
		if valid != nil {
			count = countValidSelected(valid, n, idx)
		}
		a.feedConstFloatGroup(argIdx, arg, t, t.one, v, count)
		a.settleConstDistinct(arg)

		return
	}
	a.forEachConstGroup(t, t.gid, valid, n, idx, func(g, count int) {
		a.feedConstFloatGroup(argIdx, arg, t, g, v, count)
	})
	a.settleConstDistinct(arg)
}

func (a *aggWorker) feedConstFloatValues(argIdx int, arg *aggArg, t *target, v float64, gid []uint32, count int) {
	if count == 0 {
		return
	}
	if t.gid == nil {
		a.feedConstFloatGroup(argIdx, arg, t, t.one, v, count)
		a.settleConstDistinct(arg)

		return
	}
	a.forEachConstGroup(t, gid, nil, count, nil, func(g, c int) {
		a.feedConstFloatGroup(argIdx, arg, t, g, v, c)
	})
	a.settleConstDistinct(arg)
}

func (a *aggWorker) feedConstFloatGroup(argIdx int, arg *aggArg, t *target, g int, v float64, count int) {
	if count == 0 {
		return
	}
	a.floats[argIdx] = true
	base := g * a.stride
	for _, i := range arg.words {
		op := a.plan.words[i].op
		word := &t.words[base+i]
		switch op {
		case wordCount, wordCountFloat:
			*word += int64(count)
		case wordSumFloat:
			*word = floatWord(wordFloat(*word) + v*float64(count))
		case wordMinFloat:
			*word = floatWord(min(wordFloat(*word), v))
		case wordMaxFloat:
			*word = floatWord(max(wordFloat(*word), v))
		case wordVarN:
			if v-v == 0 {
				src := [3]int64{int64(count), floatWord(v), floatWord(0)}
				mergeSpread(t.words[base+i:base+i+3], src[:])
			} else {
				steps := min(count, 2)
				for range steps {
					addSpread(t.words[base+i:], v)
				}
				t.words[base+i] += int64(count - steps)
			}
		}
	}
	if len(arg.distinct) != 0 && !a.streaming {
		var lo, hi uint64
		if iv, ok := whole(v); ok {
			lo, hi = vec.Mix64(uint64(iv)), vec.Mix64(uint64(iv)^kindSeeds[vec.KindInt])
		} else {
			lo, hi = vec.Mix64(math.Float64bits(v)), vec.Mix64(math.Float64bits(v)^kindSeeds[vec.KindFloat])
		}
		embedded := a.w.x.keyEmbedded.Load()
		for _, d := range arg.distinct {
			if !embedded {
				a.addDistinct(a.dlogs[d], t.global[g], lo, hi)
			} else {
				a.addDistinctFor(d, a.dlogs[d], t, g, lo, hi)
			}
		}
	}
	if arg.hll >= 0 && !(a.counted >= 0 && arg == &a.plan.args[a.counted]) {
		word := &t.words[base+arg.hll]
		*word = int64(hllAdd(&a.heap, stateRef(*word), hashFloat(v)))
	}
	if arg.sketched && v == v {
		addFloatSketch(&a.heap, arg.sketch, t.words[base:base+a.stride], v, uint64(count))
	}
}

func (a *aggWorker) settleConstDistinct(arg *aggArg) {
	if a.streaming {
		return
	}
	for _, d := range arg.distinct {
		a.settle(d)
	}
}
