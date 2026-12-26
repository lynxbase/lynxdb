package exec

import (
	"encoding/binary"
	"math/bits"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// A block that stores a string column as codes of the dictionary of its
// part gives a small integer per row in place of a string: equal codes of
// one part are equal strings, and the codes of two parts have nothing in
// common. A group key or the argument of a distinct count that is such a
// column is aggregated by code while the scan is in the part, in what the
// workers of the query share of the part, and turned into strings once the
// scan has left the part: a group or a distinct value at a time, not a row.
const (
	// fewCodes is the size of a part dictionary up to which a block
	// resolves the codes of a key through a table, as it does the entries
	// of a dictionary of its own, and codeRepeats the rows that a block
	// must have for every code of a larger dictionary for the same.
	fewCodes    = 1 << 10
	codeRepeats = 4
	// rangeBits is the number of codes, as a power of two, whose groups
	// share a range: about what the cache of a core holds the states of.
	// A part has at most 1<<maxRangeBits ranges, and four to a worker where
	// it has the codes for them, so that workers rarely meet in one.
	rangeBits    = 13
	maxRangeBits = 10
	// denseFill is the part of the codes of a range that must have a group
	// for the range to hold a state for every code, found by the code, in
	// place of a table of the codes that have one.
	denseFill = 4
	// logShare is the part of a worker's share of the query's budget that
	// the groups it holds for the ranges of a part may take before it
	// merges them into the ranges, logRepeats the number of them for every
	// code of the part that it holds at most, since more would not find the
	// ranges any warmer, and tallyRows the least rows that it has room for
	// in a range.
	logShare   = 4
	logRepeats = 4
	tallyRows  = 256
	// markRows is the most values that a worker holds for a range of the
	// bits of a distinct count: enough for the bits, which workers take
	// turns to write, to come into its cache once for many values.
	markRows = 1 << 13
	// maxOthers bounds the combinations of the other keys that a query
	// numbers for the groups of a key of codes, and otherRepeats is the
	// number of rows that a block must have for each of those it may hold.
	maxOthers    = 1 << 20
	otherRepeats = 16
	// maxBitGroups bounds the groups whose distinct values a part counts
	// by code, bitsFloor and bitsPerRow the bytes of the bits that tell
	// which codes a group has: those the first block of a part may take,
	// and those that every row brought to the part allows beyond.
	maxBitGroups = 1 << 12
	bitsFloor    = 64 << 10
	bitsPerRow   = 16
	// bitRangeBits is the number of codes, as a power of two, whose bits
	// share a range: a few kilobytes for every group. bitGroups is the
	// number of groups that a range has room for from the start.
	bitRangeBits = 16
	bitGroups    = 8
)

// minRangeGroups is the least number of groups that a range holds before
// it hands them on.
const minRangeGroups = 1 << 12

// The tables of the ranges and the room of what waits for them are kept
// between queries.
var (
	codeSlots mem.Sized[uint32]
	codeKeys  mem.Sized[uint64]
	bitWords  mem.Sized[uint64]
	tallyRoom mem.Sized[uint32]
	markRoom  mem.Sized[uint64]
)

// codedPart is what the workers of a query share of one part while they
// aggregate by the codes of its dictionaries. The last worker to leave the
// part takes what it holds and hands it on to be turned into strings.
type codedPart struct {
	p  *part.Part
	mu sync.Mutex
	// active counts the workers that aggregate by codes of the part; only
	// they hold groups and bits.
	active int
	groups *codedGroups
	// bits holds, per distinct count of the plan, the codes that its
	// groups have.
	bits []*codedBits
}

// codedGroups holds the groups of a part whose key is a code of its
// dictionary, in ranges of codes that workers merge into one at a time.
type codedGroups struct {
	dict *part.Dictionary
	plan *aggPlan
	// key is the key of the plan that the codes are of; last says that it
	// is the last one, and single that it is the only one.
	key          int
	last, single bool
	// shift turns a code into the number of its range and spread that
	// number into the partition of a worker's log; limit is the number of
	// groups that a range holds before they are handed on, held the number
	// that a worker holds before it merges them into the ranges, and room
	// the rows that it holds for a range when it only counts them.
	shift, spread     uint
	limit, held, room int
	ranges            []codeRange
}

// codeTable holds the groups of a range. Until many of its codes have one,
// it numbers the groups: a group is the code of its key in the low half of
// a word and the id of what its other keys hold in the high one, a slot
// holds the number of a group plus one, and the words of the groups follow
// one another. A dense table has the words of every code of the range, in
// the order of the codes; a code has a group when it has rows.
type codeTable struct {
	dense bool
	slots []uint32
	keys  []uint64
	words []int64
	n     int
}

type codeRange struct {
	mu   sync.Mutex
	acct mem.Account
	codeTable
	// The padding keeps the ranges that two workers hold out of each
	// other's cache lines.
	_ [64]byte
}

// codedBits holds the codes that the groups of one distinct count have in a
// part: a bit per code for every group, in ranges of codes that workers
// merge the codes of their rows into one at a time.
type codedBits struct {
	dict *part.Dictionary
	d    int
	// shift turns a code into the number of its range, and room is the
	// number of values that a worker holds for a range before it merges
	// what it holds into the ranges.
	shift uint
	room  int
	// rows counts the rows that workers brought to the part for the count,
	// and allowed is the number of groups that those rows let have bits:
	// the groups that the query numbers below it.
	rows    atomic.Int64
	allowed atomic.Int32
	ranges  []bitRange
}

// bitRange holds the bits of the codes of one range by the id that all
// workers share for a group; a group has bits once a row of it was merged.
type bitRange struct {
	mu   sync.Mutex
	acct mem.Account
	maps [][]uint64
	_    [64]byte
}

// handover is what a part held when the scan left it and what waits to be
// turned into strings: the groups of range r of its codes, or the bits that
// the groups of a distinct count have for range r.
type handover struct {
	groups  *codedGroups
	table   codeTable
	r       int
	bits    *codedBits
	maps    [][]uint64
	bytes   int64
	charged int64
}

// codedWorker is what one worker aggregates by the codes of the part it
// scans.
type codedWorker struct {
	a *aggWorker
	// keys is set when a key of the plan may be grouped by code, and args
	// marks the arguments whose distinct values may be counted by code.
	keys bool
	args []bool
	// part is what the worker shares of the part it aggregates by code,
	// nil while it does not; groups and bits are those of the part that
	// the worker has asked for.
	part   *codedPart
	groups *codedGroups
	bits   []*codedBits
	// marks holds, per distinct count and range of codes, the values that
	// wait to be merged into the bits of the range: the code of each in
	// the low half of a word and the shared id of its group in the high
	// one; marked counts them per distinct count.
	marks  [][][]uint64
	marked []int
	// log holds the groups that wait to be merged into the ranges of the
	// part, by range: the code of each in the low half of what stands for
	// the hash of a record, then the id of what its other keys hold when
	// the plan has other keys, and the words of its state.
	log *vec.KeyPartitions
	// tallies holds, per range, the codes of the rows that wait to be
	// counted there, for a plan that counts the rows of every value of one
	// key and nothing else; tallied is the number of those codes, and
	// tallyRoom the memory that the ranges of a part share out.
	tallies   [][]uint32
	tallied   int
	tallyRoom []uint32
	// markRoom is, per distinct count, the memory that the ranges of a
	// part share out for the values that wait.
	markRoom [][]uint64
	// logged is the number of groups in the log.
	logged int
	// others holds, by the id that the query gives it, the key of what the
	// other keys of a group hold, once the worker has asked for it.
	others [][]byte
	// blocks counts the blocks that the worker aggregated by code, and
	// counted is set once the open one is among them.
	blocks  int64
	counted bool
}

func (c *codedWorker) init(a *aggWorker) {
	plan := a.plan
	c.a, c.args = a, make([]bool, len(plan.args))
	if a.streaming || a.w.x.least != nil || a.w.x.seeded != nil {
		return
	}
	// A group whose distinct values are counted has an id that every
	// worker shares, which is looked up by the strings of its key.
	c.keys = len(plan.keys) > 0 && len(plan.states) == 0 && plan.group < 0
	for i := range plan.args {
		arg := &plan.args[i]
		c.args[i] = len(arg.distinct) > 0 && len(arg.states) == 0 && !arg.numbers && !arg.picks && arg.expr.op == OpColumn
	}
	c.bits, c.marks, c.marked = make([]*codedBits, plan.distinct), make([][][]uint64, plan.distinct), make([]int, plan.distinct)
	c.markRoom = make([][]uint64, plan.distinct)
}

// open prepares the worker for a block: it leaves the part that the scan
// has left, and takes its share of what waits to be turned into strings.
func (c *codedWorker) open() error {
	c.counted = false
	if c.part != nil && c.part.p != c.a.w.p {
		c.leave()
	}
	if c.a.w.x.queued.Load() > 0 {
		return c.help()
	}

	return nil
}

// byCode notes that the open block was aggregated by code.
func (c *codedWorker) byCode() {
	if !c.counted {
		c.counted = true
		c.blocks++
	}
}

// enter makes the worker one of those that aggregate by codes of the open
// part and returns what they share of it.
func (c *codedWorker) enter() *codedPart {
	if c.part != nil {
		return c.part
	}
	x, p := c.a.w.x, c.a.w.p
	x.codedMu.Lock()
	cp := x.coded[p]
	if cp == nil {
		if x.coded == nil {
			x.coded = map[*part.Part]*codedPart{}
		}
		cp = &codedPart{p: p}
		x.coded[p] = cp
	}
	x.codedMu.Unlock()
	cp.mu.Lock()
	cp.active++
	cp.mu.Unlock()
	c.part = cp

	return cp
}

// leave merges what the worker holds for its part into what the workers
// share of it, and hands that on when the worker is the last in the part.
func (c *codedWorker) leave() {
	cp := c.part
	if cp == nil {
		return
	}
	c.drain()
	for d, cb := range c.bits {
		if cb != nil {
			c.set(d)
		}
	}
	cp.mu.Lock()
	cp.active--
	var groups *codedGroups
	var marked []*codedBits
	if cp.active == 0 {
		groups, marked, cp.groups, cp.bits = cp.groups, cp.bits, nil, nil
	}
	cp.mu.Unlock()
	c.part, c.groups = nil, nil
	clear(c.bits)
	c.a.w.x.hand(groups, marked)
}

// release returns the memory that does not belong to the worker's arena.
func (c *codedWorker) release() {
	tallyRoom.Put(c.tallyRoom)
	for _, room := range c.markRoom {
		markRoom.Put(room)
	}
	c.tallyRoom, c.markRoom, c.tallies, c.marks = nil, nil, nil, nil
}

// held returns the bytes of the room that the worker has for what waits.
func (c *codedWorker) held() int {
	n := 4 * cap(c.tallyRoom)
	for _, room := range c.markRoom {
		n += 8 * cap(room)
	}

	return n
}

// waiting returns the bytes of what the worker holds for the ranges of its
// part.
func (c *codedWorker) waiting() int {
	n := 4 * c.tallied
	if c.log != nil {
		n += c.log.Size()
	}
	for _, marked := range c.marked {
		n += 8 * marked
	}

	return n
}

// each calls take for every one of n ranges that has something of the
// worker's, while the worker holds the range: the ranges that no other
// worker holds first, then the others as they come free.
func (c *codedWorker) each(n int, has func(r int) bool, lock func(r int) *sync.Mutex, take func(r int)) {
	a := c.a
	x := a.w.x
	// Workers start at different ranges, so that they meet less.
	if a.order == 0 {
		a.order = int(x.unstaged.Add(1))
	}
	first := (a.order - 1) * n / len(x.workers)
	busy := a.s.busy[:0]
	for i := 0; i < n; i++ {
		if x.check() != nil {
			return
		}
		r := (first + i) % n
		if !has(r) {
			continue
		}
		if mu := lock(r); mu.TryLock() {
			locked(mu, take, r)
		} else {
			busy = append(busy, uint32(r))
		}
	}
	for _, r := range busy {
		if x.check() != nil {
			return
		}
		mu := lock(int(r))
		mu.Lock()
		locked(mu, take, int(r))
	}
	a.s.busy = busy
}

// groupsFor returns the groups of the open part by the codes of dictionary
// d, which key of the plan stores, or nil when the part groups by the codes
// of another key.
func (c *codedWorker) groupsFor(d *part.Dictionary, key int) *codedGroups {
	cp := c.enter()
	if c.groups == nil {
		a := c.a
		func() {
			cp.mu.Lock()
			defer cp.mu.Unlock()
			if cp.groups == nil {
				cp.groups = newCodedGroups(d, a.plan, key, a.w.x)
			}
			c.groups = cp.groups
		}()
		switch cg := c.groups; {
		case cg.room == 0:
			if c.log == nil {
				c.log = vec.NewKeyPartitions(a.w.arena, maxRangeBits)
			}
		default:
			if c.tallies == nil {
				c.tallies = make([][]uint32, 1<<maxRangeBits)
			}
			// The ranges of every part share out the same memory.
			used := d.Len()>>cg.shift + 1
			if cap(c.tallyRoom) < used*cg.room {
				tallyRoom.Put(c.tallyRoom)
				c.tallyRoom = tallyRoom.Get(used * cg.room)
			}
			for r := 0; r < used; r++ {
				c.tallies[r] = c.tallyRoom[r*cg.room : r*cg.room : (r+1)*cg.room]
			}
		}
	}
	if c.groups.key != key {
		return nil
	}

	return c.groups
}

func newCodedGroups(d *part.Dictionary, plan *aggPlan, key int, x *execution) *codedGroups {
	workers := len(x.workers)
	// The codes and the one that stands for no value take width bits.
	width := bits.Len32(uint32(d.Len()))
	ranges := min(max(width-rangeBits, bits.Len(uint(4*workers-1))), maxRangeBits, width)
	cg := &codedGroups{
		dict: d, plan: plan, key: key, last: key == len(plan.keys)-1, single: len(plan.keys) == 1,
		shift: uint(width - ranges), spread: uint(maxRangeBits - ranges), ranges: make([]codeRange, 1<<ranges),
	}
	for i := range cg.ranges {
		cg.ranges[i].acct = mem.NewAccount(x.budget, x.op)
	}
	cg.limit = max(x.limits.RangeGroups, x.limits.StageBudget/4/len(cg.ranges)/(16+8*len(plan.words)))
	share := x.limits.StageBudget / workers / logShare
	if cg.single && plan.rowsOnly {
		// A row to count waits as its code, in the room of its range.
		used := d.Len()>>cg.shift + 1
		cg.room = max(min(share/4/used, logRepeats<<cg.shift, roomFor(d, workers, used)), tallyRows)

		return cg
	}
	// A group that waits takes what a record of a log takes beside its
	// words.
	cg.held = min(share/(16+8*len(plan.words)), logRepeats*d.Len()+tallyRows)

	return cg
}

// roomFor returns the values of the column of d that a worker holds for
// one of used ranges of its codes when it holds all that it reads of the
// part: its part of the values of the part, half again as many for the
// ranges that get more than the others.
func roomFor(d *part.Dictionary, workers, used int) int {
	return int(min(d.Values()/uint64(workers)/uint64(used)*3/2, 1<<30)) + tallyRows
}

// group returns the number of the group of key, and whether the table did
// not hold it: the words of a new group follow those of the others.
func (t *codeTable) group(key uint64) (int, bool) {
	if 2*t.n >= len(t.slots) {
		t.grow()
	}
	mask := uint64(len(t.slots) - 1)
	i := key * 0x9e3779b97f4a7c15 >> 32 & mask
	for {
		s := t.slots[i]
		if s == 0 {
			break
		}
		if t.keys[s-1] == key {
			return int(s - 1), false
		}
		i = (i + 1) & mask
	}
	t.slots[i] = uint32(t.n + 1)
	t.keys = append(codeKeys.Grow(t.keys, 1), key)
	t.n++

	return t.n - 1, true
}

func (t *codeTable) grow() {
	n := max(2*len(t.slots), 256)
	codeSlots.Put(t.slots)
	t.slots = codeSlots.Get(n)
	clear(t.slots)
	mask := uint64(n - 1)
	for g, key := range t.keys {
		i := key * 0x9e3779b97f4a7c15 >> 32 & mask
		for t.slots[i] != 0 {
			i = (i + 1) & mask
		}
		t.slots[i] = uint32(g + 1)
	}
}

func (t *codeTable) release() {
	codeSlots.Put(t.slots)
	codeKeys.Put(t.keys)
	wordPool.Put(t.words)
	*t = codeTable{}
}

func (t *codeTable) bytes() int64 { return int64(4*cap(t.slots) + 8*cap(t.keys) + 8*cap(t.words)) }

// merge folds the groups of a chunk of a worker's log into t, the table of
// range r.
func (cg *codedGroups) merge(t *codeTable, r int, chunk []byte) {
	plan := cg.plan
	stride := len(plan.words)
	base := uint32(r) << cg.shift
	for at := 0; at < len(chunk); {
		h, start, end := vec.RecordAt(chunk, at)
		at = end
		state := chunk[end-8*stride : end]
		if t.dense {
			// The words of a code without a group are those a group
			// starts from.
			g := int(uint32(h)-base) * stride
			if plan.rowsOnly {
				t.words[g] += int64(binary.LittleEndian.Uint64(state))
			} else {
				plan.mergeRecord(t.words[g:g+stride], state)
			}

			continue
		}
		key := h & (1<<32 - 1)
		if !cg.single {
			key |= uint64(binary.LittleEndian.Uint32(chunk[start:])) << 32
		}
		g, fresh := t.group(key)
		switch {
		case stride == 0:
		case fresh:
			t.words = wordPool.Grow(t.words, stride)
			for i := 0; i < stride; i++ {
				t.words = append(t.words, int64(binary.LittleEndian.Uint64(state[8*i:])))
			}
		case plan.rowsOnly:
			t.words[g] += int64(binary.LittleEndian.Uint64(state))
		default:
			plan.mergeRecord(t.words[g*stride:(g+1)*stride], state)
		}
	}
	if cg.single && !t.dense && stride > 0 && t.n*denseFill >= 1<<cg.shift {
		cg.fill(t, base)
	}
}

// fill makes t, the table of the range that starts at code base, hold the
// words of every code of the range.
func (cg *codedGroups) fill(t *codeTable, base uint32) {
	stride := len(cg.plan.words)
	words := wordPool.Get(stride << cg.shift)
	for i := 0; i < len(words); i += stride {
		copy(words[i:], cg.plan.init)
	}
	for g, key := range t.keys {
		copy(words[int(uint32(key)-base)*stride:], t.words[g*stride:(g+1)*stride])
	}
	t.release()
	t.dense, t.words = true, words
}

// drain merges the groups that the worker holds for the ranges of its part
// into the ranges, each while it holds the range, and hands the groups of a
// range on once they reach the limit.
func (c *codedWorker) drain() {
	cg, log := c.groups, c.log
	if cg == nil {
		return
	}
	a := c.a
	if cg.room != 0 {
		c.counts(cg)

		return
	}
	if log.Size() == 0 {
		return
	}
	c.logged = 0
	a.drain(log, func(p int) *sync.Mutex { return &cg.ranges[p>>cg.spread].mu }, func(p int) {
		if a.w.x.check() != nil {
			return
		}
		r := p >> cg.spread
		cr := &cg.ranges[r]
		if cg.single && !cr.dense && len(cg.plan.words) > 0 && cr.n == 0 && log.Len(p) >= 1<<cg.shift {
			// As many groups as the range has codes: most codes have one.
			cg.fill(&cr.codeTable, uint32(r)<<cg.shift)
		}
		log.Drain(p, func(chunk []byte) {
			if a.w.x.check() == nil {
				cg.merge(&cr.codeTable, r, chunk)
			}
		})
		_ = cr.acct.Set(cr.bytes())
		cg.handOn(a.w.x, r)
	})
}

// handOn hands the groups of range r, which the caller holds, on to be
// turned into strings once they reach the limit.
func (cg *codedGroups) handOn(x *execution, r int) {
	if cr := &cg.ranges[r]; !cr.dense && cr.n >= cg.limit {
		cg.dict.Ahead(cr.n)
		bytes := cr.bytes()
		cr.acct.ReleaseAll()
		var charged int64
		if x.budget != nil && x.budget.Reserve(bytes, x.op) == nil {
			charged = bytes
		}
		x.push(handover{groups: cg, table: cr.codeTable, r: r, bytes: bytes, charged: charged})
		cr.codeTable = codeTable{}
	}
}

// tally notes a row for each of codes, to be counted in the ranges of the
// part once the worker holds its share of them.
func (c *codedWorker) tally(cg *codedGroups, codes []uint32) error {
	shift, tallies := cg.shift, c.tallies
	since := 0
	for i, code := range codes {
		r := code >> shift
		held := tallies[r]
		if len(held) == cap(held) {
			// The codes spread over the ranges, which fill together.
			c.counts(cg)
			// Cancellation can stop each before it drains this range.
			if err := c.a.w.x.check(); err != nil {
				return err
			}
			held, since = tallies[r], i
		}
		held = held[:len(held)+1]
		held[len(held)-1] = code
		tallies[r] = held
	}
	c.tallied += len(codes) - since
	return nil
}

// counts adds the rows that the worker has noted to the groups of their
// codes.
func (c *codedWorker) counts(cg *codedGroups) {
	x := c.a.w.x
	c.each(len(cg.ranges), func(r int) bool { return len(c.tallies[r]) != 0 }, func(r int) *sync.Mutex { return &cg.ranges[r].mu }, func(r int) {
		if x.check() != nil {
			c.tallies[r] = c.tallies[r][:0]

			return
		}
		cr := &cg.ranges[r]
		cg.count(&cr.codeTable, r, c.tallies[r])
		c.tallies[r] = c.tallies[r][:0]
		_ = cr.acct.Set(cr.bytes())
		cg.handOn(x, r)
	})
	c.tallied = 0
}

// count adds a row to the group of each of codes, which are of range r, in
// the table of the range.
func (cg *codedGroups) count(t *codeTable, r int, codes []uint32) {
	if len(cg.plan.words) == 0 {
		for _, code := range codes {
			t.group(uint64(code))
		}

		return
	}
	base := uint32(r) << cg.shift
	if !t.dense && t.n == 0 && len(codes) >= 1<<cg.shift {
		// As many rows as the range has codes: most codes have one.
		cg.fill(t, base)
	}
	for len(codes) != 0 && !t.dense {
		if g, fresh := t.group(uint64(codes[0])); fresh {
			t.words = append(wordPool.Grow(t.words, 1), 1)
		} else {
			t.words[g]++
		}
		if codes = codes[1:]; t.n*denseFill >= 1<<cg.shift {
			cg.fill(t, base)
		}
	}
	if !t.dense {
		return
	}
	words := t.words
	for _, code := range codes {
		words[code-base]++
	}
}

// codedBlock groups the n selected rows of the open block by the code that
// the key s.wide has in the dictionary of the part, which has too many for
// a table, and by the id that all workers have for what the other keys
// hold; domain is the number of combined codes of those. It reports false
// when the rows are to be grouped by the strings instead.
func (a *aggWorker) codedBlock(n int, idx []uint32, domain int) (bool, error) {
	if a.w.x.keyEmbedded.Load() {
		return false, nil
	}
	s, c := a.s, &a.coded
	p := &s.parts[s.wide]
	// What the other keys hold is numbered for all workers, a lookup for
	// each combination that a block has: too many to pay when they change
	// from row to row.
	if len(s.parts) > 1 && (domain > n/otherRepeats+otherRepeats || a.w.x.others.full.Load()) {
		return false, nil
	}
	cg := c.groupsFor(p.dict, s.wide)
	if cg == nil {
		return false, nil
	}
	codes := p.codes
	if idx != nil {
		s.picked = sized(s.picked, n)
		for j, r := range idx {
			s.picked[j] = codes[r]
		}
		codes = s.picked
	}
	codes = codes[:n]
	if cg.single && a.plan.rowsOnly {
		c.byCode()
		return true, c.tally(cg, codes)
	}
	s.gid = sized(s.gid, n)
	gid := s.gid
	// A run of rows with one key is a group of the block.
	keys, prev := s.ckeys[:0], ^uint64(0)
	if cg.single || domain == 1 {
		other := uint64(0)
		if !cg.single {
			other = uint64(c.otherID(0)) << 32
		}
		for j, code := range codes {
			key := other | uint64(code)
			if key != prev {
				keys, prev = append(keys, key), key
			}
			gid[j] = uint32(len(keys) - 1)
		}
	} else {
		combined := a.codes(n, idx)
		s.cache = sized(s.cache, domain)
		cache := s.cache
		for i := range cache {
			cache[i] = -1
		}
		for j, code := range codes {
			id := cache[combined[j]]
			if id < 0 {
				id = int32(c.otherID(int(combined[j])))
				cache[combined[j]] = id
			}
			key := uint64(id)<<32 | uint64(code)
			if key != prev {
				keys, prev = append(keys, key), key
			}
			gid[j] = uint32(len(keys) - 1)
		}
	}
	s.ckeys = keys
	if a.err != nil {
		err := a.err
		a.err = nil

		return true, err
	}
	stride := a.stride
	if stride > 0 {
		s.lwords = sized(s.lwords, len(keys)*stride)
		for g := range keys {
			copy(s.lwords[g*stride:], a.plan.init)
		}
		if err := a.feed(&target{words: s.lwords, gid: gid}, n, idx); err != nil {
			return true, err
		}
	}
	c.byCode()
	var other [4]byte
	held := other[:0]
	if !cg.single {
		held = other[:]
	}
	for g, key := range keys {
		code := uint32(key)
		binary.LittleEndian.PutUint32(other[:], uint32(key>>32))
		var state []int64
		if stride > 0 {
			state = s.lwords[g*stride : (g+1)*stride]
		}
		c.log.AddKey(uint64(code>>cg.shift<<cg.spread)<<32|uint64(code), 0, false, held, state, nil)
	}
	if c.logged += len(keys); c.logged > cg.held {
		c.drain()
	}

	return true, nil
}

// otherID returns the id that all workers have for what the keys of the
// open block other than the one of codes hold at a combined code. The key
// that the query numbers is the length of the values before the key of
// codes, in four bytes, and the values as a group key encodes them.
func (c *codedWorker) otherID(code int) uint32 {
	a := c.a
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
	key := append(s.key[:0], 0, 0, 0, 0)
	for k := range parts {
		if k == s.wide {
			binary.LittleEndian.PutUint32(key, uint32(len(key)-4))

			continue
		}
		key = a.appendCode(key, &parts[k], pc[k], k == len(parts)-1)
	}
	s.key = key
	o := a.w.x.others
	id := o.id(key, vec.Hash(key))
	if id >= maxOthers {
		o.full.Store(true)
	}

	return id
}

// codedValues counts the values that argument i, which the open block
// stores as codes of dictionary d of its part, holds in the selected rows,
// and marks their codes for the distinct counts of the argument. It reports
// false when the values are to be read as strings instead: the bits of the
// groups would take more than the rows brought to the part so far warrant.
func (a *aggWorker) codedValues(i int, ref *part.ColumnRef, d *part.Dictionary, t *target, n int, idx []uint32) (bool, error) {
	if a.w.x.keyEmbedded.Load() {
		return false, nil
	}
	c := &a.coded
	arg := &a.plan.args[i]
	c.enter()
	for _, dc := range arg.distinct {
		c.bitsFor(dc, d).admit(n, a.w.x.limits.StageBudget)
	}
	codes, valid, err := a.w.rowCodes(arg.expr.path, ref, d)
	if err != nil {
		return false, err
	}
	gid, rows, count := t.gid, idx, n
	if valid != nil {
		gid, rows = a.compactValid(valid, t.gid, n, idx)
		count = len(rows)
	}
	// A value marked for a block that is then read as strings changes
	// nothing: the strings count it again.
	for _, dc := range arg.distinct {
		if !c.mark(dc, t, codes, gid, rows, count) {
			return false, a.w.x.check()
		}
	}
	a.count(arg, t, gid, count)
	c.byCode()

	return true, nil
}

// bitsFor returns the bits of distinct count d in the worker's part, whose
// codes are those of dict.
func (c *codedWorker) bitsFor(d int, dict *part.Dictionary) *codedBits {
	if cb := c.bits[d]; cb != nil {
		return cb
	}
	cp := c.part
	cb := func() *codedBits {
		cp.mu.Lock()
		defer cp.mu.Unlock()
		if cp.bits == nil {
			cp.bits = make([]*codedBits, len(c.bits))
		}
		if cp.bits[d] == nil {
			cp.bits[d] = newCodedBits(dict, d, c.a.w.x)
		}
		return cp.bits[d]
	}()
	c.bits[d] = cb
	if c.marks[d] == nil {
		c.marks[d] = make([][]uint64, 1<<maxRangeBits)
	}
	// The ranges of every part share out the same memory.
	used := dict.Len()>>cb.shift + 1
	if cap(c.markRoom[d]) < used*cb.room {
		markRoom.Put(c.markRoom[d])
		c.markRoom[d] = markRoom.Get(used * cb.room)
	}
	for r := 0; r < used; r++ {
		c.marks[d][r] = c.markRoom[d][r*cb.room : r*cb.room : (r+1)*cb.room]
	}

	return cb
}

func newCodedBits(dict *part.Dictionary, d int, x *execution) *codedBits {
	workers := len(x.workers)
	// A range has the bits of a word of codes at least.
	width := bits.Len32(uint32(dict.Len()))
	ranges := min(max(width-bitRangeBits, bits.Len(uint(4*workers-1))), maxRangeBits, max(width-6, 0))
	cb := &codedBits{dict: dict, d: d, shift: uint(width - ranges), ranges: make([]bitRange, 1<<ranges)}
	for i := range cb.ranges {
		cb.ranges[i].acct = mem.NewAccount(x.budget, x.op)
	}
	used := dict.Len()>>cb.shift + 1
	// A few groups in every range hold their bits without an allocation
	// of the range's own.
	room := make([][]uint64, used*bitGroups)
	for r := 0; r < used; r++ {
		cb.ranges[r].maps = room[r*bitGroups : r*bitGroups : (r+1)*bitGroups]
	}
	cb.room = max(min(x.limits.StageBudget/workers/logShare/8/used, markRows, roomFor(dict, workers, used)), tallyRows)

	return cb
}

// words returns the words of the bits of a range of a group.
func (cb *codedBits) words() int { return (1<<cb.shift + 63) >> 6 }

// admit notes that workers bring n more rows to the part for the count, and
// lets as many groups have bits as the rows so far warrant: the bits of a
// group take a bit for every code of the part.
func (cb *codedBits) admit(n, stageBudget int) {
	group := int64(cb.dict.Len()/8 + 8)
	allowed := min((bitsFloor+bitsPerRow*cb.rows.Add(int64(n)))/group, int64(stageBudget/8)/group, maxBitGroups)
	for {
		was := cb.allowed.Load()
		if int64(was) >= allowed || cb.allowed.CompareAndSwap(was, int32(allowed)) {
			return
		}
	}
}

// mark notes, for distinct count d, the code of each of count values under
// its group, to be set in the bits of the part once the worker holds its
// share of them: the value of row rows[j], or of row j when rows is nil,
// belongs to group gid[j]. It reports false when the part does not keep the
// bits of one of the groups.
func (c *codedWorker) mark(d int, t *target, codes, gid, rows []uint32, count int) bool {
	cb := c.bits[d]
	allowed, shift, marks := uint32(cb.allowed.Load()), cb.shift, c.marks[d]
	since := 0
	for j := 0; j < count; j++ {
		id := t.global[t.one]
		if t.gid != nil {
			id = t.global[gid[j]]
		}
		if id >= allowed {
			c.marked[d] += j - since

			return false
		}
		code := codes[j]
		if rows != nil {
			code = codes[rows[j]]
		}
		held := marks[code>>shift]
		if len(held) == cap(held) {
			// The codes spread over the ranges, which fill together.
			c.set(d)
			if c.a.w.x.check() != nil {
				return false
			}
			held, since = marks[code>>shift], j
		}
		held = held[:len(held)+1]
		held[len(held)-1] = uint64(id)<<32 | uint64(code)
		marks[code>>shift] = held
	}
	c.marked[d] += count - since

	return true
}

// set sets, in the bits of the part, the codes that the worker has marked
// for distinct count d.
func (c *codedWorker) set(d int) {
	cb, marks := c.bits[d], c.marks[d]
	c.each(len(cb.ranges), func(r int) bool { return len(marks[r]) != 0 }, func(r int) *sync.Mutex { return &cb.ranges[r].mu }, func(r int) {
		if c.a.w.x.check() != nil {
			return
		}
		cb.set(r, marks[r])
		marks[r] = marks[r][:0]
	})
	c.marked[d] = 0
}

// set sets the bit of each of marks, which are of range r, in the bits of
// its group.
func (cb *codedBits) set(r int, marks []uint64) {
	br := &cb.ranges[r]
	base := uint32(r) << cb.shift
	group, held := ^uint32(0), []uint64(nil)
	grew := false
	for _, m := range marks {
		if id := uint32(m >> 32); id != group {
			for int(id) >= len(br.maps) {
				br.maps = append(br.maps, nil)
			}
			if br.maps[id] == nil {
				br.maps[id] = bitWords.Get(cb.words())
				clear(br.maps[id])
				grew = true
			}
			group, held = id, br.maps[id]
		}
		at := uint32(m) - base
		held[at>>6] |= 1 << (at & 63)
	}
	if grew {
		_ = br.acct.Set(bitBytes(br.maps))
	}
}

// hand queues what a part held when the last worker left it.
func (x *execution) hand(cg *codedGroups, marked []*codedBits) {
	if cg != nil {
		var totalGroups int
		for r := range cg.ranges {
			t := &cg.ranges[r].codeTable
			if t.dense {
				totalGroups += min(1<<cg.shift, max(cg.dict.Len()-(r<<cg.shift), 0))
			} else {
				totalGroups += t.n
			}
		}
		if totalGroups > 0 {
			cg.dict.Ahead(totalGroups)
		}
		for r := range cg.ranges {
			cr := &cg.ranges[r]
			t := &cr.codeTable
			if !t.dense && t.n == 0 {
				t.release()
				cr.acct.ReleaseAll()

				continue
			}
			bytes := t.bytes()
			cr.acct.ReleaseAll()
			var charged int64
			if x.budget != nil && x.budget.Reserve(bytes, x.op) == nil {
				charged = bytes
			}
			x.push(handover{groups: cg, table: *t, r: r, bytes: bytes, charged: charged})
			*t = codeTable{}
		}
	}
	for _, cb := range marked {
		if cb == nil {
			continue
		}
		// Count active distinct codes up to the whole-dictionary promotion
		// threshold so dense aggregations issue sequential MADV_WILLNEED
		// before workers resolve strings.
		threshold := int(cb.dict.Size()/4096) + 1
		var activeCodes int
		for r := range cb.ranges {
			maps := cb.ranges[r].maps
			if len(maps) == 0 || activeCodes >= threshold {
				continue
			}
			for w := 0; w < cb.words() && activeCodes < threshold; w++ {
				var union uint64
				for _, held := range maps {
					if held != nil {
						union |= held[w]
					}
				}
				activeCodes += bits.OnesCount64(union)
			}
		}
		if activeCodes > 0 {
			cb.dict.Ahead(activeCodes)
		}
		for r := range cb.ranges {
			br := &cb.ranges[r]
			if maps := br.maps; len(maps) != 0 {
				bytes := bitBytes(maps)
				br.acct.ReleaseAll()
				var charged int64
				if x.budget != nil && x.budget.Reserve(bytes, x.op) == nil {
					charged = bytes
				}
				x.push(handover{bits: cb, maps: maps, r: r, bytes: bytes, charged: charged})
				br.maps = nil
			} else {
				br.acct.ReleaseAll()
			}
		}
	}
}

// bitBytes returns the bytes of the bits of the groups of a range.
func bitBytes(maps [][]uint64) int64 {
	n := 0
	for _, held := range maps {
		n += 8 * cap(held)
	}

	return int64(n)
}

func releaseBits(maps [][]uint64) {
	for _, held := range maps {
		bitWords.Put(held)
	}
}

func (x *execution) push(u handover) {
	x.queueMu.Lock()
	x.queue = append(x.queue, u)
	x.queueMu.Unlock()
	x.waiting.Add(u.bytes)
	x.queued.Add(1)
}

func (x *execution) pop() (handover, bool) {
	x.queueMu.Lock()
	defer x.queueMu.Unlock()
	n := len(x.queue)
	if n == 0 {
		return handover{}, false
	}
	u := x.queue[n-1]
	x.queue[n-1] = handover{}
	x.queue = x.queue[:n-1]
	x.waiting.Add(-u.bytes)
	x.queued.Add(-1)

	return u, true
}

// help turns into strings one of the things that wait for it, and more of
// them while they take more than a quarter of the query's budget.
func (c *codedWorker) help() error {
	x := c.a.w.x
	for {
		if err := x.check(); err != nil {
			return err
		}
		u, ok := x.pop()
		if !ok {
			return nil
		}
		if err := c.resolve(&u); err != nil {
			return err
		}
		if x.waiting.Load() <= int64(x.limits.StageBudget/4) {
			return nil
		}
	}
}

// resolve turns what u holds into strings and stages it for the merges of
// the query, as the worker's own.
func (c *codedWorker) resolve(u *handover) error {
	x := c.a.w.x
	if u.groups != nil {
		err := c.resolveGroups(u.groups, &u.table, u.r)
		u.table.release()
		x.budget.Release(u.charged)
		u.charged = 0

		return x.budget.Check(err)
	}
	err := c.resolveBits(u.bits, u.maps, u.r)
	releaseBits(u.maps)
	u.maps = nil
	x.budget.Release(u.charged)
	u.charged = 0

	return x.budget.Check(err)
}

// resolveGroups stages the groups of t, the table of range r, under the
// keys that their codes and ids stand for.
func (c *codedWorker) resolveGroups(cg *codedGroups, t *codeTable, r int) error {
	a := c.a
	stride := a.stride
	if t.dense {
		base, rows := uint32(r)<<cg.shift, a.plan.rows
		for i := 0; i < len(t.words); i += stride {
			if i&1023 == 0 {
				if err := a.w.x.check(); err != nil {
					return err
				}
			}
			if t.words[i+rows] == 0 {
				continue
			}
			if err := c.resolveGroup(cg, uint64(base)+uint64(i/stride), t.words[i:i+stride]); err != nil {
				return err
			}
		}

		return nil
	}
	for g, key := range t.keys {
		if g&1023 == 0 {
			if err := a.w.x.check(); err != nil {
				return err
			}
		}
		var state []int64
		if stride > 0 {
			state = t.words[g*stride : (g+1)*stride]
		}
		if err := c.resolveGroup(cg, key, state); err != nil {
			return err
		}
	}

	return nil
}

// resolveGroup stages a group of a part under the key that it stands for:
// the string of its code, or none for the code that follows the last, among
// what the other keys hold under its id.
func (c *codedWorker) resolveGroup(cg *codedGroups, key uint64, state []int64) error {
	a := c.a
	s := a.s
	code := uint32(key)
	none := code == uint32(cg.dict.Len())
	if !none {
		var err error
		if s.value, err = cg.dict.ValueContext(a.w.x.ctx, s.value[:0], code); err != nil {
			return err
		}
	}
	if cg.single {
		if none {
			a.stage(tagSeeds[tagNull]^vec.Hash(nil), tagNull, true, nil, state)
		} else {
			a.stage(vec.Hash(s.value)^tagSeeds[tagString], tagString, true, s.value, state)
		}

		return nil
	}
	id := int(key >> 32)
	for id >= len(c.others) {
		c.others = append(c.others, nil)
	}
	other := c.others[id]
	if other == nil {
		s.key = a.w.x.others.key(s.key[:0], uint32(id))
		other = a.w.arena.CopyBytes(s.key)
		c.others[id] = other
	}
	before := 4 + int(binary.LittleEndian.Uint32(other))
	k := append(s.key[:0], other[4:before]...)
	if none {
		k = append(k, tagNull)
	} else {
		k = appendKeyBytes(k, tagString, s.value, cg.last)
	}
	k = append(k, other[before:]...)
	s.key = k
	a.stage(keyHash(k), 0, false, k, state)

	return nil
}

// resolveBits logs, for the distinct count of cb, the strings of the codes
// of range r that maps, the bits of every group for the range, mark.
func (c *codedWorker) resolveBits(cb *codedBits, maps [][]uint64, r int) error {
	a := c.a
	s := a.s
	log := a.dlogs[cb.d]
	seed := kindSeeds[vec.KindString]
	base := uint32(r) << cb.shift
	var lo, hi [64]uint64
	var err error
	for i := 0; i < cb.words(); i++ {
		// A string is hashed once for all the groups that hold it.
		hashed := uint64(0)
		for group, held := range maps {
			if held == nil {
				continue
			}
			for word := held[i]; word != 0; word &= word - 1 {
				b := bits.TrailingZeros64(word)
				if hashed>>b&1 == 0 {
					if s.value, err = cb.dict.ValueContext(a.w.x.ctx, s.value[:0], base+uint32(i<<6|b)); err != nil {
						return err
					}
					lo[b], hi[b] = vec.Hash128(s.value)
					hashed |= 1 << b
				}
				a.addDistinct(log, uint32(group), lo[b], hi[b]^seed)
			}
		}
		if i&63 == 63 {
			a.settle(cb.d)
			if err := a.w.x.check(); err != nil {
				return err
			}
		}
	}
	a.settle(cb.d)

	return a.w.x.check()
}

// finishCoded turns into strings what the parts still hold by code when the
// scan is over, on every worker's goroutine.
func (x *execution) finishCoded(ws []*worker) error {
	if x.coded == nil {
		return nil
	}
	if err := forEachChecked(x.ctx, x.budget, len(ws), len(ws), func(_, i int) error {
		ws[i].agg.coded.leave()

		return x.check()
	}); err != nil {
		return err
	}
	units := x.queue
	x.queue = nil
	x.queued.Store(0)
	x.waiting.Store(0)
	err := forEachChecked(x.ctx, x.budget, len(units), len(ws), func(slot, i int) error {
		return ws[slot].agg.coded.resolve(&units[i])
	})
	if err != nil {
		// Re-attach any unpopped units so releaseCoded releases them.
		x.queue = units

		return err
	}

	return nil
}

// releaseCoded returns the memory of what parts hold by code, which a query
// that failed left there.
func (x *execution) releaseCoded() {
	for _, cp := range x.coded {
		if cg := cp.groups; cg != nil {
			for r := range cg.ranges {
				cg.ranges[r].release()
				cg.ranges[r].acct.ReleaseAll()
			}
		}
		for _, cb := range cp.bits {
			if cb == nil {
				continue
			}
			for r := range cb.ranges {
				releaseBits(cb.ranges[r].maps)
				cb.ranges[r].acct.ReleaseAll()
			}
		}
	}
	for i := range x.queue {
		x.queue[i].table.release()
		releaseBits(x.queue[i].maps)
		x.budget.Release(x.queue[i].charged)
	}
	x.coded, x.queue = nil, nil
}

// extCodedState accumulates single-key GROUP BY aggregations over an external
// Parquet RLE_DICTIONARY column in a per-row-group dense array indexed by
// dictionary code. Each surviving dictionary code is resolved to its []byte
// key and merged into the worker's hash table once per row group rather than
// once per batch or row.
type extCodedState struct {
	active   bool
	rowsOnly bool
	chunkID  uint64
	dictLen  int
	dictData []byte
	dictOffs []uint32
	counts   []int64
	words    []int64
	seen     []uint8
}

func (ec *extCodedState) held() int {
	return cap(ec.dictData) + 4*cap(ec.dictOffs) + 8*cap(ec.counts) + 8*cap(ec.words) + cap(ec.seen)
}

func (ec *extCodedState) release() {
	if ec.words != nil {
		wordPool.Put(ec.words)
		ec.words = nil
	}
	ec.active = false
	ec.chunkID = 0
	ec.dictLen = 0
	ec.dictData = nil
	ec.dictOffs = nil
	ec.counts = nil
	ec.seen = nil
}

// tryExtCodedBlock attempts to aggregate an external batch's single string
// dictionary key into the worker's per-row-group dense code table.
func (a *aggWorker) tryExtCodedBlock(n int, idx []uint32) (bool, error) {
	if n == 0 || len(a.plan.keys) != 1 || len(a.plan.states) != 0 || a.plan.group >= 0 || a.plan.chart != nil || a.streaming || a.w.x.least != nil {
		return false, nil
	}
	keyExpr := a.plan.keys[0]
	if keyExpr.op != OpColumn || (keyExpr.kind != KindAny && keyExpr.kind != vec.KindString) {
		return false, nil
	}
	c := a.w.extColumn(keyExpr.path, vec.KindString)
	if c == nil || c.Layout != vec.Dict {
		return false, nil
	}
	dictLen := c.DictLen()
	if dictLen == 0 || dictLen > maxCodes {
		return false, nil
	}
	chunkID := a.w.ext.batch.chunkDictID(keyExpr.path)
	if chunkID == 0 {
		return false, nil
	}
	ec := &a.w.ext.coded
	if ec.active && ec.chunkID != chunkID {
		a.flushExtCoded()
	}
	slots := dictLen + 1 // slot dictLen holds null keys
	if !ec.active {
		ec.active = true
		ec.rowsOnly = a.plan.rowsOnly
		ec.chunkID = chunkID
		ec.dictLen = dictLen
		ec.dictData = append(ec.dictData[:0], c.Data...)
		ec.dictOffs = append(ec.dictOffs[:0], c.Offsets[:dictLen+1]...)
		if ec.rowsOnly {
			ec.counts = sized(ec.counts, slots)
			clear(ec.counts)
		} else {
			need := slots * a.stride
			if cap(ec.words) < need {
				if ec.words != nil {
					wordPool.Put(ec.words)
				}
				ec.words = wordPool.Get(need)
			} else {
				ec.words = ec.words[:need]
			}
			for i := 0; i < need; i += a.stride {
				copy(ec.words[i:], a.plan.init)
			}
			ec.seen = sized(ec.seen, slots)
			clear(ec.seen)
		}
	}

	if ec.rowsOnly {
		counts := ec.counts
		nullSlot := dictLen
		switch {
		case idx == nil && len(c.Codes8) != 0:
			var h [256]uint32
			vec.Histogram8(&h, c.Codes8[:n])
			if c.Valid != nil {
				missing := uint32(n - c.Valid.Count())
				h[0] -= missing
				counts[nullSlot] += int64(missing)
			}
			for code := 0; code < dictLen; code++ {
				counts[code] += int64(h[code])
			}
		case idx == nil && len(c.Codes16) != 0:
			s := a.s
			s.hist = sized(s.hist, max(slots, 256))
			hist := s.hist[:slots]
			clear(hist)
			vec.Histogram16(hist, c.Codes16[:n])
			if c.Valid != nil {
				missing := uint32(n - c.Valid.Count())
				hist[0] -= missing
				counts[nullSlot] += int64(missing)
			}
			for code := 0; code < dictLen; code++ {
				counts[code] += int64(hist[code])
			}
		case idx == nil:
			for r := 0; r < n; r++ {
				if c.IsValid(r) {
					counts[c.Code(r)]++
				} else {
					counts[nullSlot]++
				}
			}
		case len(c.Codes8) != 0 && c.Valid == nil:
			codes := c.Codes8
			for _, r := range idx[:n] {
				counts[codes[r]]++
			}
		case len(c.Codes16) != 0 && c.Valid == nil:
			codes := c.Codes16
			for _, r := range idx[:n] {
				counts[codes[r]]++
			}
		default:
			for _, r := range idx[:n] {
				ri := int(r)
				if c.IsValid(ri) {
					counts[c.Code(ri)]++
				} else {
					counts[nullSlot]++
				}
			}
		}

		return true, nil
	}

	// General aggregates (sum, min, max, avg, count, var, stdev): map each row
	// directly to its dictionary code slot and invoke a.feed into ec.words.
	s := a.s
	s.gid = sized(s.gid, n)
	gid := s.gid
	seen := ec.seen
	nullSlot := uint32(dictLen)
	switch {
	case idx == nil && len(c.Codes8) != 0 && c.Valid == nil:
		codes := c.Codes8[:n]
		for j, code := range codes {
			gid[j] = uint32(code)
			seen[code] = 1
		}
	case idx == nil && len(c.Codes16) != 0 && c.Valid == nil:
		codes := c.Codes16[:n]
		for j, code := range codes {
			gid[j] = uint32(code)
			seen[code] = 1
		}
	case idx == nil:
		for j := 0; j < n; j++ {
			g := nullSlot
			if c.IsValid(j) {
				g = uint32(c.Code(j))
			}
			gid[j] = g
			seen[g] = 1
		}
	case len(c.Codes8) != 0 && c.Valid == nil:
		codes := c.Codes8
		for j, r := range idx[:n] {
			code := codes[r]
			gid[j] = uint32(code)
			seen[code] = 1
		}
	case len(c.Codes16) != 0 && c.Valid == nil:
		codes := c.Codes16
		for j, r := range idx[:n] {
			code := codes[r]
			gid[j] = uint32(code)
			seen[code] = 1
		}
	default:
		for j, r := range idx[:n] {
			ri := int(r)
			g := nullSlot
			if c.IsValid(ri) {
				g = uint32(c.Code(ri))
			}
			gid[j] = g
			seen[g] = 1
		}
	}
	err := a.feed(&target{words: ec.words, gid: gid}, n, idx)

	return true, err
}

// flushExtCoded resolves each surviving dictionary code from the current row
// group to its []byte key once and merges its dense state into a.table.
func (a *aggWorker) flushExtCoded() {
	if a.w.ext == nil {
		return
	}
	ec := &a.w.ext.coded
	if !ec.active {
		return
	}
	dictLen := ec.dictLen
	offs := ec.dictOffs
	data := ec.dictData
	s := a.s
	if ec.rowsOnly {
		for code, cnt := range ec.counts[:dictLen+1] {
			if cnt == 0 {
				continue
			}
			s.key = s.key[:0]
			if code == dictLen {
				s.key = append(s.key, tagNull)
			} else {
				s.key = appendKeyBytes(s.key, tagString, data[offs[code]:offs[code+1]], true)
			}
			g := a.group(s.key, keyHash(s.key))
			if a.plan.rows >= 0 {
				a.words[g*a.stride+a.plan.rows] += cnt
			}
		}
	} else {
		stride := a.stride
		for code, ok := range ec.seen[:dictLen+1] {
			if ok == 0 {
				continue
			}
			s.key = s.key[:0]
			if code == dictLen {
				s.key = append(s.key, tagNull)
			} else {
				s.key = appendKeyBytes(s.key, tagString, data[offs[code]:offs[code+1]], true)
			}
			g := a.group(s.key, keyHash(s.key))
			a.plan.merge(&a.heap, a.words[g*stride:], &a.heap, ec.words[code*stride:(code+1)*stride])
		}
	}
	ec.active = false
	ec.chunkID = 0
	if a.groups > a.w.x.limits.TableGroups || (a.table != nil && a.table.Full()) || (a.groups > 0 && a.w.x.shouldSpill()) {
		a.spill()
		if a.staged != nil && a.w.x.shouldSpill() {
			a.spillStagedToDisk()
		}
	}
}

// classifyExtKey classifies a plain column group key from an ExternalBatch
// without touching part.ColumnRef metadata.
func (a *aggWorker) classifyExtKey(e *sexpr, p *keyPart) error {
	w := a.w
	kind, found := e.kind, 0
	if e.kind == KindAny {
		for k := vec.KindBool; k <= vec.KindVariant; k++ {
			if w.extColumn(e.path, k) != nil {
				kind = k
				found++
			}
		}
	} else if e.kind != vec.KindNull && w.extColumn(e.path, kind) != nil {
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
			p.cols[k] = w.extColumn(e.path, k)
		}

		return nil
	}
	c := w.extColumn(e.path, kind)
	switch kind {
	case vec.KindString, vec.KindVariant:
		return a.spell(e, p)
	case vec.KindInt:
		if c.Layout == vec.Const {
			p.mode, p.lo, p.card, p.one, p.col, p.ints, p.nullable = partInts, c.Ints[0], 1, true, c, c.Ints, c.Valid != nil
		} else if c.Rows > 0 {
			lo, hi := vec.MinMaxInt64(c.Ints[:c.Rows])
			if uint64(hi)-uint64(lo) < maxCodes {
				p.mode, p.lo, p.card, p.col, p.ints, p.nullable = partInts, lo, int(hi-lo)+1, c, c.Ints, c.Valid != nil
			}
		}
	}
	if p.mode == partRows {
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
