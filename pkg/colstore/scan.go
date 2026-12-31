package colstore

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"math"
	"runtime"
	"runtime/debug"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/querysort"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// ScanOptions narrows a scan and sets its parallelism.
type ScanOptions struct {
	// Workers is the number of goroutines; zero means one per CPU.
	Workers int
	// MaxWorkers optionally caps Workers (and the default GOMAXPROCS count
	// when Workers <= 0). Zero leaves no additional cap.
	MaxWorkers int
	// MinTime and MaxTime bound row timestamps, inclusive; both zero means no
	// bound.
	MinTime int64
	MaxTime int64
	// Tokens holds token hashes that a block must all possibly contain.
	Tokens []uint64
	// ColumnTokens holds sets of token hashes, each of which a block must
	// possibly contain in the strings of one column.
	ColumnTokens []ColumnTokens
	// Either holds tests of the token filters, each of which a block must
	// pass: the alternatives of an Or in the filter, which a block may match
	// only through one of them.
	Either []TokenTest
	// Key prunes blocks by sort key; the snapshot's own filter applies when
	// it is empty.
	Key KeyFilter
	// Skip, when set, is asked once per block before the scan starts and
	// leaves out the blocks it returns true for.
	Skip func(p *part.Part, block int) bool
	// Condition, when not empty, names what the caller requires of a row;
	// scans share a name only for one requirement, of which the tokens and
	// the times are a part. The scan leaves out the blocks that an earlier
	// one learned to hold no such row and remembers those its tokens rule
	// out; the caller adds the blocks in which it finds none to the Misses
	// that the part keeps under the name.
	Condition string
	// ByTime, when not zero, makes the scan take the blocks by the times of
	// their rows: by their latest row, latest first, when it is negative,
	// and by their earliest row, earliest first, when it is positive. A
	// block is then left out if Bound rules it out: its latest row is before
	// Bound in the first order, or its earliest row after Bound in the
	// second. The caller moves Bound while the scan runs, as it learns which
	// rows it will keep, and only further into the order. Where some block
	// could be ruled out the scan opens blocks in rounds and reads Bound
	// between them, so that the blocks it opens are the same however its
	// goroutines fall. Without a Bound the order is not kept.
	ByTime int
	Bound  *atomic.Int64
	// Ramp makes the scan take one block first and twice as many each time,
	// for a caller that expects to end the scan after few blocks by an
	// error from its function.
	Ramp bool
	// NewestFirst scans blocks from latest to earliest MaxTime when Bound is
	// unset, so monotonic descending top-N bounds converge on the first block.
	NewestFirst bool
	// Kept, when set, tells a scan that starts with few blocks how many
	// rows its caller has and how many it wants; the scan then takes as
	// many blocks next as the rows so far say are needed. It is asked while
	// no block is scanned.
	Kept func() (have, want int)
	// MaxPinnedParts optionally caps how many parts a single bounded-pool scan
	// batch may pin simultaneously (0 = use the pool's effective cap).
	MaxPinnedParts int
	// OnBatchDone, when set, runs at the end of each scan batch while that
	// batch's parts are still pinned, before their leases are released.
	OnBatchDone func() error
	// BatchFunc, when set on an unbounded non-ramping local scan, receives
	// admitted blocks in same-part batches of up to 16 per worker so callers can
	// coalesce and pipeline read-ahead across adjacent blocks.
	BatchFunc BatchBlockFunc
}

// BatchUnit identifies one admitted block within a scan batch.
type BatchUnit struct {
	Part  *part.Part
	Block int
}

// BatchBlockFunc processes a same-part batch of admitted blocks on one worker,
// returning how many blocks were opened, the failing index into units on error,
// and the error.
type BatchBlockFunc func(worker int, scratchBlk *part.Block, units []BatchUnit, fn BlockFunc) (opened, errIdx int, err error)

// rampFrom is the most blocks that a scan takes all at once where it could
// start with one: so few cost less to read than to wait for in turns.
const rampFrom = 4

// ColumnTokens holds token hashes that the strings of one column of a block
// must possibly contain: the string column at Path, or any one column when
// Path is empty. By default every hash of Hashes and Prefixes must be present;
// when Any is set, at least one hash of Hashes must be present. When Numbered
// is set, a block passes if any string column holds Hashes or any numeric
// column may hold Number.
type ColumnTokens struct {
	Path     string
	Hashes   []uint64
	Prefixes []uint64
	Ngrams   []uint64
	Chars    []uint64
	// Any makes the filter check whether at least one hash of Hashes may be
	// present instead of requiring every hash.
	Any bool
	// AnyKind marks a probe derived from lower(any) on Path: parts that shred
	// sub-fields under Path, carry _rest, or store a variant column at Path in
	// the block are not ruled out by the string filter alone.
	AnyKind bool
	// Numbered is set for a free-text whole word of digits, which matches
	// either Hashes in a string column or Number in a numeric column.
	Numbered bool
	Number   int64
	// Value, when set, is the string that the column of every matching
	// row equals, which the counts in a part's footer decide alone.
	Value []byte
	// Match, when set, reports whether a value of a counted column
	// satisfies the pattern that requires these tokens.
	Match func([]byte) bool
}

func (c *ColumnTokens) hasProbe() bool {
	return len(c.Hashes) > 0 || len(c.Prefixes) > 0 || len(c.Ngrams) > 0 || c.Numbered
}

func (c *ColumnTokens) filterProbe() part.FilterProbe {
	return part.FilterProbe{
		Hashes:   c.Hashes,
		Prefixes: c.Prefixes,
		Ngrams:   c.Ngrams,
		Chars:    c.Chars,
	}
}

// TokenTest is a test of a block's token filters that every block with a
// matching row passes. A leaf, without Args, passes when the column may hold
// every hash of Set; a test with Args passes when all of them pass, or with
// Or set when one of them does, or Need of them when that is above one.
type TokenTest struct {
	Or   bool
	Need int
	Set  ColumnTokens
	Args []TokenTest
}

// need returns how many of the arguments of an Or have to pass.
func (t *TokenTest) need() int { return max(t.Need, 1) }

// Leaves returns the number of token sets in t.
func (t *TokenTest) Leaves() int {
	if len(t.Args) == 0 {
		return 1
	}
	n := 0
	for i := range t.Args {
		n += t.Args[i].Leaves()
	}

	return n
}

// unprobed stands for the path id of a token set that the blocks of a part
// are not probed for: they all may hold it.
const unprobed = anyColumn - 1

// unheld stands for the path id of a token set that no block of a part
// holds, for want of its path or of its value.
const unheld = anyColumn - 2

// restOnly stands for a path absent from a part's native columns whose values
// may still live in the part's _rest overflow variant column.
const restOnly = anyColumn - 3

// decideCounted settles the token sets of a part whose value the part
// counts at the path: the part holds no matching row when it lacks the
// value, and its filters are not probed for a value held by at least one
// row per block, which lies in most blocks. It reports whether the part may
// hold matching rows.
func decideCounted(ids []uint32, p *part.Part, sets []ColumnTokens) bool {
	hasRest := p.HasRest()
	for k := range sets {
		if ids[k] >= restOnly {
			continue
		}
		counts, ok := p.Counts(ids[k])
		if !ok || (sets[k].Value == nil && sets[k].Match == nil) {
			if !sets[k].hasProbe() && !hasRest {
				ids[k] = unprobed
			}
			continue
		}
		if sets[k].Value != nil {
			i := slices.IndexFunc(counts.Values, func(v []byte) bool { return bytes.Equal(v, sets[k].Value) })
			if i < 0 {
				if hasRest {
					continue
				}
				return false
			}
			if !hasRest && counts.Rows[i] >= uint64(p.NumBlocks()) {
				ids[k] = unprobed
			}
			continue
		}
		matched := false
		for _, v := range counts.Values {
			if sets[k].Match(v) {
				matched = true
				break
			}
		}
		if !matched {
			if hasRest {
				continue
			}
			return false
		}
		if !sets[k].hasProbe() && !hasRest {
			ids[k] = unprobed
		}
	}

	return true
}

// anyColumn stands for the path id of a token set without a path.
const anyColumn = ^uint32(0)

// resolveSetPath returns the path id of set in p, unprobed when AnyKind must
// leave p unpruned due to shredded sub-objects or _rest, restOnly when set.Path
// is absent from p but p carries _rest, or ok=false when p lacks the path.
func resolveSetPath(p *part.Part, set *ColumnTokens) (uint32, bool) {
	if set.Path == "" {
		return anyColumn, true
	}
	if set.AnyKind {
		if p.HasObject(set.Path) || p.HasRest() {
			return unprobed, true
		}
	}
	id, ok := p.PathID(set.Path)
	if ok {
		return id, true
	}
	if set.Path != shred.RestPath && p.HasRest() {
		return restOnly, true
	}

	return 0, false
}

// resolveTokens appends the path id that each set has in p and reports
// whether p holds every path, without which none of its blocks holds a set.
func resolveTokens(dst []uint32, p *part.Part, sets []ColumnTokens) ([]uint32, bool) {
	for i := range sets {
		id, ok := resolveSetPath(p, &sets[i])
		if !ok {
			return dst, false
		}
		dst = append(dst, id)
	}

	return dst, true
}

// mayContainRestSet probes block i's _rest (KindVariant) token/ngram filter so
// blocks whose _rest values cannot satisfy set are still pruned.
func mayContainRestSet(ctx context.Context, fc *part.FilterCursor, p *part.Part, i int, restID uint32, set *ColumnTokens) (bool, error) {
	if set.Numbered {
		return p.HasColumnKindContext(ctx, i, restID, vec.KindVariant)
	}
	if set.Any {
		if len(set.Hashes) > 0 {
			return fc.MayContainAnyTokenIn(i, restID, vec.KindVariant, set.Hashes)
		}

		return p.HasColumnKindContext(ctx, i, restID, vec.KindVariant)
	}
	if set.hasProbe() {
		return fc.MayContainProbeIn(i, restID, vec.KindVariant, set.filterProbe())
	}

	return p.HasColumnKindContext(ctx, i, restID, vec.KindVariant)
}

// mayContainSet reports whether the strings of the column of block i of p
// with the path id, or of any one column, may satisfy set (including numeric
// columns when set.Numbered is set).
func mayContainSet(ctx context.Context, fc *part.FilterCursor, p *part.Part, i int, id uint32, set *ColumnTokens) (bool, error) {
	if id == unprobed {
		return true, nil
	}
	if id == restOnly {
		restID, ok := p.RestPathID()
		if !ok {
			return false, nil
		}

		return mayContainRestSet(ctx, fc, p, i, restID, set)
	}
	if set.Numbered {
		if may, err := fc.MayContainNumber(i, set.Number); may || err != nil {
			return may, err
		}
		if len(set.Hashes) == 0 {
			return false, nil
		}

		return fc.MayContainTokens(i, set.Hashes)
	}
	if set.Any {
		if id == anyColumn {
			return fc.MayContainAnyToken(i, set.Hashes)
		}
		may, err := fc.MayContainAnyTokenIn(i, id, vec.KindString, set.Hashes)
		if may || err != nil || !p.HasRest() || set.Path == shred.RestPath {
			return may, err
		}
		restID, _ := p.RestPathID()

		return mayContainRestSet(ctx, fc, p, i, restID, set)
	}
	fp := set.filterProbe()
	if id == anyColumn {
		return fc.MayContainProbe(i, fp)
	}
	may, err := fc.MayContainProbeIn(i, id, vec.KindString, fp)
	if may || err != nil {
		return may, err
	}
	if set.AnyKind {
		if _, counted := p.Counts(id); !counted {
			if may, err = p.HasColumnKindContext(ctx, i, id, vec.KindVariant); may || err != nil {
				return may, err
			}
		}
	}
	if p.HasRest() && set.Path != shred.RestPath {
		restID, _ := p.RestPathID()

		return mayContainRestSet(ctx, fc, p, i, restID, set)
	}

	return false, nil
}

// resolveTests appends the path id of every leaf of the tests, in the order
// passTests reads them, and reports whether a block of p may pass them all.
func resolveTests(dst []uint32, p *part.Part, tests []TokenTest) ([]uint32, bool) {
	ok := true
	for i := range tests {
		var pass bool
		dst, pass = resolveTest(dst, p, &tests[i])
		ok = ok && pass
	}

	return dst, ok
}

func resolveTest(dst []uint32, p *part.Part, t *TokenTest) ([]uint32, bool) {
	if len(t.Args) == 0 {
		id, ok := resolveSetPath(p, &t.Set)
		if !ok {
			return append(dst, unheld), false
		}
		// The counts in the footer rule a part out for want of the value,
		// and spare the probes of a value that most blocks hold.
		ids := []uint32{id}
		if !decideCounted(ids, p, []ColumnTokens{t.Set}) {
			return append(dst, unheld), false
		}

		return append(dst, ids[0]), true
	}
	passed := 0
	for i := range t.Args {
		var ok bool
		if dst, ok = resolveTest(dst, p, &t.Args[i]); ok {
			passed++
		}
	}
	if t.Or {
		return dst, passed >= t.need()
	}

	return dst, passed == len(t.Args)
}

// passTests reports whether block i of p may pass every test, the path ids
// of their leaves in ids.
func passTests(p *part.Part, i int, tests []TokenTest, ids []uint32) (bool, error) {
	ctx := context.Background()
	fc := p.NewFilterCursor(ctx)
	defer fc.Close()

	return passTestsCursor(ctx, fc, p, i, tests, ids)
}

func passTestsCursor(ctx context.Context, fc *part.FilterCursor, p *part.Part, i int, tests []TokenTest, ids []uint32) (bool, error) {
	pass := true
	for k := range tests {
		var ok bool
		var err error
		if ok, ids, err = passTest(ctx, fc, p, i, &tests[k], ids, pass); err != nil {
			return false, err
		}
		pass = pass && ok
	}

	return pass, nil
}

// passTest reports whether block i of p may pass t, the path ids of its
// leaves first in ids, and returns the ids after them. It probes only while
// probe is set; a test it does not probe reports false.
func passTest(ctx context.Context, fc *part.FilterCursor, p *part.Part, i int, t *TokenTest, ids []uint32, probe bool) (bool, []uint32, error) {
	if len(t.Args) == 0 {
		id := ids[0]
		ids = ids[1:]
		switch {
		case !probe || id == unheld:
			return false, ids, nil
		case id == unprobed:
			return true, ids, nil
		}
		may, err := mayContainSet(ctx, fc, p, i, id, &t.Set)

		return may, ids, err
	}
	// An And needs every argument and is settled once one fails; an Or is
	// settled once enough of them pass, or too few are left to.
	need := len(t.Args)
	if t.Or {
		need = t.need()
	}
	passed := 0
	for k := range t.Args {
		open := probe && passed < need && passed+len(t.Args)-k >= need
		ok, rest, err := passTest(ctx, fc, p, i, &t.Args[k], ids, open)
		if err != nil {
			return false, rest, err
		}
		ids = rest
		if open && ok {
			passed++
		}
	}

	return probe && passed >= need, ids, nil
}

// BlockMayContain reports whether block i of p may hold every set of tokens
// in the column it names.
func BlockMayContain(p *part.Part, i int, sets []ColumnTokens) (bool, error) {
	ctx := context.Background()
	fc := p.NewFilterCursor(ctx)
	defer fc.Close()
	for s := range sets {
		if !sets[s].hasProbe() {
			continue
		}
		id, ok := resolveSetPath(p, &sets[s])
		if !ok {
			return false, nil
		}
		if may, err := mayContainSet(ctx, fc, p, i, id, &sets[s]); !may || err != nil {
			return false, err
		}
	}

	return true, nil
}

// KeyFilter names what rows must hold at the leading sort key paths: the
// string Values at Paths and, when In is not empty (or InRange is set), one
// of the strings in In (or within [InMin, InMax] inclusive) at InPath, the
// path that follows them. It prunes blocks of parts ordered by those paths
// and nothing else, so callers still filter rows.
type KeyFilter struct {
	Paths   []string
	Values  [][]byte
	InPath  string
	In      [][]byte
	InMin   []byte
	InMax   []byte
	InRange bool
}

func (k KeyFilter) empty() bool { return len(k.Paths) == 0 && len(k.In) == 0 && !k.InRange }

func (k KeyFilter) prefix() []byte {
	var out []byte
	for _, v := range k.Values {
		out = part.AppendKeyString(out, v)
	}

	return out
}

// covers reports whether a part ordered by key can be pruned with k.
func (k KeyFilter) covers(key []string) bool {
	n := len(k.Paths)
	hasNext := len(k.In) > 0 || k.InRange
	if k.empty() || n != len(k.Values) || n > len(key) || (hasNext && (n == len(key) || key[n] != k.InPath)) {
		return false
	}
	for i, p := range k.Paths {
		if key[i] != p {
			return false
		}
	}

	return true
}

// keyRange is the encoded sort keys from lo up to hi, hi excluded.
type keyRange struct{ lo, hi []byte }

// ranges returns the encoded sort keys of the rows that k.In or [k.InMin,
// k.InMax] allow, as ranges in ascending order that do not overlap.
func (k KeyFilter) ranges(ctx context.Context) []keyRange {
	if len(k.In) == 0 {
		if !k.InRange {
			return nil
		}
		prefix := k.prefix()
		lo := part.AppendKeyString(append([]byte(nil), prefix...), k.InMin)
		hiKey := part.AppendKeyString(append([]byte(nil), prefix...), k.InMax)
		_, hiRange := appendSuccessor(nil, hiKey)

		return []keyRange{{lo: lo, hi: hiRange.hi}}
	}
	prefix := k.prefix()
	est := 0
	for i, v := range k.In {
		if i&1023 == 0 && ctx.Err() != nil {
			return nil
		}
		est += len(prefix) + len(v) + 3
	}
	buf := make([]byte, 0, est)
	keys := make([][]byte, 0, len(k.In))
	for i, v := range k.In {
		if i&1023 == 0 && ctx.Err() != nil {
			return nil
		}
		off := len(buf)
		buf = append(buf, prefix...)
		buf = part.AppendKeyString(buf, v)
		keys = append(keys, buf[off:len(buf):len(buf)])
	}
	if querysort.Sort(ctx, keys, bytes.Compare) != nil {
		return nil
	}
	// The encoding of a string ends with two bytes that end no other, so no
	// key of one value starts with the key of another.
	hiBuf := make([]byte, 0, len(buf))
	out := make([]keyRange, 0, len(keys))
	for i, key := range keys {
		if i&1023 == 0 && ctx.Err() != nil {
			return nil
		}
		if i > 0 && bytes.Equal(key, keys[i-1]) {
			continue
		}
		var r keyRange
		hiBuf, r = appendSuccessor(hiBuf, key)
		out = append(out, r)
	}

	return out
}

// appendSuccessor appends the shortest key above every key that starts with
// key into dst and returns the resulting half-open range.
func appendSuccessor(dst, key []byte) ([]byte, keyRange) {
	for i := len(key) - 1; i >= 0; i-- {
		if key[i] != 0xFF {
			off := len(dst)
			dst = append(dst, key[:i+1]...)
			dst[len(dst)-1]++

			return dst, keyRange{lo: key, hi: dst[off:len(dst):len(dst)]}
		}
	}

	return dst, keyRange{lo: key}
}

// keyBlocks appends to dst the runs of blocks, first to end, of an ordered
// part that can hold rows in ranges, in order and apart from one another.
func keyBlocks(ctx context.Context, dst [][2]int, p *part.Part, ranges []keyRange) [][2]int {
	numBlocks := p.NumBlocks()
	firstKey, lastKey := p.KeyRange()
	if numBlocks == 0 || firstKey == nil || len(ranges) == 0 {
		return dst
	}
	// ranges is strictly ascending and non-overlapping, so skip every range
	// ending at or before the part's first key and jump past any range already
	// covered by the last emitted block.
	i := sort.Search(len(ranges), func(j int) bool {
		return len(ranges[j].hi) == 0 || bytes.Compare(ranges[j].hi, firstKey) > 0
	})
	for step := 0; i < len(ranges); step++ {
		if step&1023 == 0 && ctx.Err() != nil {
			return nil
		}
		r := ranges[i]
		if bytes.Compare(lastKey, r.lo) < 0 {
			break
		}
		first, end := p.BlocksInKeyRange(r.lo, r.hi)
		if first == end {
			i++

			continue
		}
		if last := len(dst) - 1; last >= 0 && first <= dst[last][1] {
			dst[last][1] = max(dst[last][1], end)
		} else {
			dst = append(dst, [2]int{first, end})
		}
		covered := dst[len(dst)-1][1]
		if covered == numBlocks {
			break
		}
		nextKey := p.FirstKey(covered)
		rest := ranges[i+1:]
		i += 1 + sort.Search(len(rest), func(j int) bool {
			return len(rest[j].hi) == 0 || bytes.Compare(rest[j].hi, nextKey) > 0
		})
	}

	return dst
}

// BlockFunc handles one block, valid only during the call; worker numbers the
// calling goroutine from zero so callers can keep per-worker state without
// locks.
type BlockFunc func(worker int, p *part.Part, b *part.Block) error

// ScanStats counts what a scan skipped and read.
type ScanStats struct {
	// Limited counts blocks skipped after enough matches established the time bound.
	Limited        int64
	Blocks         int64
	SkippedByTime  int64
	SkippedByToken int64
	SkippedByKey   int64
	// SkippedAsEmpty counts the blocks that an earlier scan with the same
	// condition learned to hold no row.
	SkippedAsEmpty int64
}

// scanWorker keeps a scan goroutine's decode buffers, filter cursor, and
// worker-local block counts together in blockPool so neither FilterCursor nor
// scanCounts allocate per worker.
type scanWorker struct {
	block    part.Block
	fc       part.FilterCursor
	counts   scanCounts
	batch    [prefetchBatchCap]BatchUnit
	partIdxs [prefetchBatchCap]int32
}

// blockPool keeps the decode buffers and per-worker scan state across scans.
var blockPool = mem.Pool[scanWorker]{Reset: func(w *scanWorker) bool {
	w.fc.Close()
	w.block.Release()
	w.block.SetContext(context.Background())
	w.counts = scanCounts{}
	clear(w.batch[:])

	return true
}}

// scanUnit is a block to scan; ids is where the path ids of the scan's token
// sets in its part start among those of all parts.
type scanUnit struct {
	// part numbers the part among those of the snapshot: a unit holds no
	// pointer, so that the list of a scan costs the collector nothing.
	part  int32
	block int32
	ids   int32
	// first and last are the times of the block's earliest and latest row.
	first, last int64
}

// slidingSmallCap is the candidate count at or below which a post-bound
// time-ordered scan stays capped at rampFrom workers rather than scaling up
// to all workers.
const slidingSmallCap = 2 * rampFrom

// scanSliding holds the synchronization state for pacedSliding, pooled inside
// scanLists so a paced scan does not heap-allocate it or its worker closures.
type scanSliding struct {
	r       *scanRun
	q       *unitQueue
	units   []scanUnit
	waiting []int32
	done    int
	end     int
	rest    int
	maxG    int
	initG   int

	wg           sync.WaitGroup
	qMu          sync.Mutex
	gateMu       sync.Mutex
	gateCond     sync.Cond
	runFn        func()
	gateOpen     atomic.Bool
	inFlightInit atomic.Int32
	workerID     atomic.Int32
	active       atomic.Int32
	filled       atomic.Int64
}

func (s *scanSliding) clearRefs() {
	s.r = nil
	s.q = nil
	s.units = nil
	s.waiting = nil
}

// scanLists holds the lists a scan makes of its blocks, kept between scans.
type scanLists struct {
	units []scanUnit
	// queue orders the units of a scan by time.
	queue   unitQueue
	ids     []uint32
	empties []*part.Misses
	opened  []*part.Part
	// runs holds the runs of blocks of one part that the key leaves.
	runs [][2]int
	// waiting numbers the units that a scan in rounds has checked and not
	// opened yet, and checked holds what the checks of a run of units found.
	waiting []int32
	checked []bool
	// run is reused across scans to avoid heap-allocating the padded scanRun
	// struct on every scanParts call; cleared before returning lists to the pool.
	run     scanRun
	sliding scanSliding
	// winBuf reuses per-block time window bounds from Part.WindowBlocks.
	winBuf part.WindowBlocksBuf
}

const (
	// maxScanTimeSlices and maxScanTimeSliceBytes bound when scanParts reads
	// part-level minute time slices to prune blocks and clamp scanUnit bounds.
	maxScanTimeSlices     = 120
	maxScanTimeSliceBytes = 512 << 10
)

var scanListsPool = sync.Pool{New: func() any { return new(scanLists) }}

func addScanStatsTotal(total *ScanStats, st ScanStats) {
	total.Blocks += st.Blocks
	total.SkippedByTime += st.SkippedByTime
	total.Limited += st.Limited
	total.SkippedByKey += st.SkippedByKey
	total.SkippedByToken += st.SkippedByToken
	total.SkippedAsEmpty += st.SkippedAsEmpty
}

// Scan calls fn from several goroutines, in no particular order, for every
// block that may hold matching rows; a panic or memory fault in a worker
// fails the scan instead of the process.
func (s *Snapshot) Scan(ctx context.Context, opts ScanOptions, fn BlockFunc) (ScanStats, error) {
	parts := s.v.parts
	if s.NeedsPin() && s.v.pool.hasCap() {
		if capM := s.v.pool.effectiveCap(); capM > 0 && len(parts) > 0 {
			return s.scanBounded(ctx, parts, opts, fn, capM)
		}
	}
	if opts.ByTime >= 0 || opts.Bound == nil || len(parts) < 2 {
		return s.scanParts(ctx, parts, nil, nil, opts, fn, false, 0)
	}
	// Build block queues only for parts whose times can still reach the
	// answer. Overlapping parts share a queue and a cutoff, including
	// late writes and buffers that span several disk partitions.
	parts = slices.Clone(parts)
	if err := querysort.Stable(ctx, parts, func(a, b *Handle) int {
		_, aMax := a.MetaTimeBounds()
		_, bMax := b.MetaTimeBounds()
		return cmp.Compare(bMax, aMax)
	}); err != nil {
		return ScanStats{}, err
	}
	// If nearly all blocks miss a literal equality, checking disjoint parts
	// separately leaves the scan workers idle. Grow the next queue while
	// the page is still short. Blocks in that queue retain their time order.
	partBatch := 1
	var total ScanStats
	for len(parts) > 0 {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		lo, hi := parts[0].MetaTimeBounds()
		if hi < opts.Bound.Load() {
			for _, h := range parts {
				n := int64(max(h.MetaNumBlocks(), 1))
				total.SkippedByTime += n
				total.Limited += n
			}
			break
		}
		end := 1
		for end < len(parts) {
			eLo, eHi := parts[end].MetaTimeBounds()
			if end >= partBatch && eHi < lo {
				break
			}
			lo = min(lo, eLo)
			end++
		}
		st, err := s.scanParts(ctx, parts[:end], nil, nil, opts, fn, partBatch > 1, 0)
		addScanStatsTotal(&total, st)
		if err != nil {
			return total, err
		}
		nextBatch := 1
		if opts.Kept != nil && st.SkippedByToken > st.Blocks*int64(max(opts.Workers, 1)) && len(parts) > end {
			have, want := opts.Kept()
			if have < want && slices.ContainsFunc(opts.ColumnTokens, func(set ColumnTokens) bool { return set.Value != nil || set.Match != nil }) {
				nextBatch = min(2*partBatch, max(opts.Workers, 1))
			}
		}
		partBatch = nextBatch
		parts = parts[end:]
	}
	return total, nil
}

// scanBounded executes Scan in pool-admitted part windows so peak active
// mappings stay within storage.max_mapped_parts across broad queries, slow
// streams, and concurrent queries, while preserving time-range pruning and
// time-bounded early termination.
func (s *Snapshot) scanBounded(ctx context.Context, parts []*Handle, opts ScanOptions, fn BlockFunc, capM int) (ScanStats, error) {
	var total ScanStats
	minT, maxT := opts.MinTime, opts.MaxTime
	if minT == 0 && maxT == 0 {
		minT, maxT = math.MinInt64, math.MaxInt64
	}
	if minT > maxT {
		for _, h := range parts {
			total.SkippedByTime += int64(max(h.MetaNumBlocks(), 1))
		}
		return total, nil
	}

	// Prune parts outside [minT, maxT] via manifest metadata before reserving
	// any mapping slots or touching disk.
	var surviving []*Handle
	if opts.MinTime != 0 || opts.MaxTime != 0 {
		surviving = make([]*Handle, 0, len(parts))
		for _, h := range parts {
			lo, hi := h.MetaTimeBounds()
			if hi < minT || lo > maxT {
				total.SkippedByTime += int64(max(h.MetaNumBlocks(), 1))
				continue
			}
			surviving = append(surviving, h)
		}
		if len(surviving) == 0 {
			return total, nil
		}
		parts = surviving
	}

	workers := opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if opts.MaxWorkers > 0 && workers > opts.MaxWorkers {
		workers = opts.MaxWorkers
	}
	maxBatch := capM
	if opts.MaxPinnedParts > 0 && opts.MaxPinnedParts < maxBatch {
		maxBatch = opts.MaxPinnedParts
	}
	pool := s.v.pool

	// Descending time-bounded scan: sort by MaxTime descending so the tightest
	// bound is established on the earliest windows.
	if opts.ByTime < 0 && opts.Bound != nil {
		if surviving == nil {
			parts = slices.Clone(parts)
		}
		if err := querysort.Stable(ctx, parts, func(a, b *Handle) int {
			_, aMax := a.MetaTimeBounds()
			_, bMax := b.MetaTimeBounds()
			return cmp.Compare(bMax, aMax)
		}); err != nil {
			return total, err
		}
		partBatch := 1
		for len(parts) > 0 {
			if err := ctx.Err(); err != nil {
				return total, err
			}
			lo, hi := parts[0].MetaTimeBounds()
			if hi < opts.Bound.Load() {
				for _, h := range parts {
					n := int64(max(h.MetaNumBlocks(), 1))
					total.SkippedByTime += n
					total.Limited += n
				}
				break
			}
			end := 1
			for end < len(parts) && end < maxBatch {
				eLo, eHi := parts[end].MetaTimeBounds()
				if end >= partBatch && eHi < lo {
					break
				}
				lo = min(lo, eLo)
				end++
			}
			granted, reserved, err := pool.acquireWindow(ctx, end)
			if err != nil {
				return total, err
			}
			st, err := s.scanParts(ctx, parts[:granted], nil, nil, opts, fn, partBatch > 1, reserved)
			addScanStatsTotal(&total, st)
			if err != nil {
				return total, err
			}
			nextBatch := 1
			if opts.Kept != nil && st.SkippedByToken > st.Blocks*int64(max(workers, 1)) && len(parts) > granted {
				have, want := opts.Kept()
				if have < want && slices.ContainsFunc(opts.ColumnTokens, func(set ColumnTokens) bool { return set.Value != nil || set.Match != nil }) {
					nextBatch = min(2*partBatch, min(max(workers, 1), maxBatch))
				}
			}
			partBatch = nextBatch
			parts = parts[granted:]
		}
		return total, nil
	}

	// Ascending time-bounded scan: sort by MinTime ascending and chunk by
	// pool-admitted windows so opts.Bound tightens downward early.
	if opts.ByTime > 0 && opts.Bound != nil {
		if surviving == nil {
			parts = slices.Clone(parts)
		}
		if err := querysort.Stable(ctx, parts, func(a, b *Handle) int {
			aMin, _ := a.MetaTimeBounds()
			bMin, _ := b.MetaTimeBounds()
			return cmp.Compare(aMin, bMin)
		}); err != nil {
			return total, err
		}
		for len(parts) > 0 {
			if err := ctx.Err(); err != nil {
				return total, err
			}
			lo, hi := parts[0].MetaTimeBounds()
			if lo > opts.Bound.Load() {
				for _, h := range parts {
					n := int64(max(h.MetaNumBlocks(), 1))
					total.SkippedByTime += n
					total.Limited += n
				}
				break
			}
			end := 1
			for end < len(parts) && end < maxBatch {
				eLo, eHi := parts[end].MetaTimeBounds()
				if eLo > hi {
					break
				}
				hi = max(hi, eHi)
				end++
			}
			granted, reserved, err := pool.acquireWindow(ctx, end)
			if err != nil {
				return total, err
			}
			st, err := s.scanParts(ctx, parts[:granted], nil, nil, opts, fn, false, reserved)
			addScanStatsTotal(&total, st)
			if err != nil {
				return total, err
			}
			parts = parts[granted:]
		}
		return total, nil
	}

	// Unordered or NewestFirst scan: sort newest-first when requested, then
	// stream through pool-admitted windows sized to saturate workers without
	// pinning unnecessary extra parts.
	if opts.NewestFirst && opts.Bound == nil && len(parts) > 1 {
		if surviving == nil {
			parts = slices.Clone(parts)
		}
		if err := querysort.Stable(ctx, parts, func(a, b *Handle) int {
			_, aMax := a.MetaTimeBounds()
			_, bMax := b.MetaTimeBounds()
			return cmp.Compare(bMax, aMax)
		}); err != nil {
			return total, err
		}
	}

	for len(parts) > 0 {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		want := 0
		blocks := 0
		limit := min(len(parts), maxBatch)
		for want < limit {
			nb := parts[want].MetaNumBlocks()
			if nb <= 0 {
				nb = 1
			}
			want++
			blocks += nb
			if blocks >= 2*workers && !opts.NewestFirst {
				break
			}
		}
		granted, reserved, err := pool.acquireWindow(ctx, want)
		if err != nil {
			return total, err
		}
		st, err := s.scanParts(ctx, parts[:granted], nil, nil, opts, fn, false, reserved)
		addScanStatsTotal(&total, st)
		if err != nil {
			return total, err
		}
		parts = parts[granted:]
	}
	return total, nil
}

// ScanPartBlocks scans blocks [start, end) of a single part handle h belonging
// to s, applying the same time, sort-key, token, and miss pruning as Scan.
func (s *Snapshot) ScanPartBlocks(ctx context.Context, h *Handle, start, end int, opts ScanOptions, fn BlockFunc) (ScanStats, error) {
	if h == nil || start < 0 || end <= start {
		return ScanStats{}, nil
	}
	p, lease, err := s.PinPart(ctx, h)
	if err != nil {
		if h.Entry.Location == manifest.LocationS3 && objstore.IsUnavailable(err) {
			if tracker := SkippedS3TrackerFrom(ctx); tracker != nil && tracker.Policy() == OnUnavailablePartial {
				tracker.Record(h.IndexName, h)
				return ScanStats{}, nil
			}
			return ScanStats{}, fmt.Errorf("%w: %w", ErrS3Unavailable, err)
		}
		if isPartReadFault(err) {
			return ScanStats{}, h.MarkDamaged(err)
		}
		return ScanStats{}, err
	}
	defer lease.Release()
	if n := p.NumBlocks(); end > n {
		end = n
	}
	if start >= end {
		return ScanStats{}, nil
	}
	var one [1]*Handle
	one[0] = h
	br := [2]int{start, end}
	return s.scanParts(ctx, one[:], p, &br, opts, fn, false, 0)
}

func (s *Snapshot) scanParts(ctx context.Context, parts []*Handle, prePinned *part.Part, blockRange *[2]int, opts ScanOptions, fn BlockFunc, probeTokens bool, windowReserved int) (outStats ScanStats, err error) {
	remReserved := windowReserved
	defer func() {
		if remReserved > 0 && s.v != nil && s.v.pool != nil {
			s.v.pool.releaseReserved(remReserved)
		}
	}()
	// Guard pre-scan part metadata/dictionary reads on the caller goroutine
	// against SIGBUS if a mapped .part file was truncated on disk.
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if v := recover(); v != nil {
			if pre, ok := recoverPartFault(v, parts); ok {
				err = pre
				return
			}
			panic(v)
		}
	}()
	minT, maxT := opts.MinTime, opts.MaxTime
	if minT == 0 && maxT == 0 {
		minT, maxT = math.MinInt64, math.MaxInt64
	}
	if minT > maxT {
		var stats ScanStats
		for _, h := range parts {
			if blockRange != nil {
				stats.SkippedByTime += int64(blockRange[1] - blockRange[0])
			} else {
				stats.SkippedByTime += int64(max(h.MetaNumBlocks(), 1))
			}
		}

		return stats, nil
	}
	key := opts.Key
	if key.empty() {
		key = s.key
	}
	keyPrefix, keyRanges := key.prefix(), key.ranges(ctx)
	var stats ScanStats
	lists := scanListsPool.Get().(*scanLists)
	defer func() {
		clear(lists.empties)
		clear(lists.opened)
		lists.run = scanRun{}
		lists.sliding.clearRefs()
		if cap(lists.winBuf.Bounds) > 65536 {
			lists.winBuf = part.WindowBlocksBuf{}
		}
		scanListsPool.Put(lists)
	}()
	units, ids := lists.units[:0], lists.ids[:0]
	empties := lists.empties[:0]
	opened := lists.opened[:0]
	for range parts {
		empties = append(empties, nil)
		opened = append(opened, nil)
	}
	var tracker *SkippedS3Tracker
	partialS3 := false
	hasS3 := false
	for _, h := range parts {
		if h.Entry.Location == manifest.LocationS3 {
			hasS3 = true
			break
		}
	}
	if hasS3 {
		tracker = SkippedS3TrackerFrom(ctx)
		partialS3 = tracker != nil && tracker.Policy() == OnUnavailablePartial
	}
	needPin := prePinned == nil && s.NeedsPin()
	var scanLeases []PartLease
	if needPin {
		scanLeases = make([]PartLease, 0, len(parts))
		defer func() { releaseLeases(scanLeases) }()
	}
	sets := opts.ColumnTokens
	for n, h := range parts {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		hMinT, hMaxT := h.MetaTimeBounds()
		if hMaxT < minT || hMinT > maxT {
			if blockRange != nil {
				stats.SkippedByTime += int64(blockRange[1] - blockRange[0])
			} else {
				stats.SkippedByTime += int64(max(h.MetaNumBlocks(), 1))
			}

			continue
		}
		var p *part.Part
		if prePinned != nil && n == 0 {
			p = prePinned
		} else if needPin {
			var lease PartLease
			var perr error
			if h.pool != nil {
				useRes := remReserved > 0
				if useRes {
					remReserved--
				}
				p, lease, perr = h.pinWithReservedSlot(ctx, useRes)
			} else {
				p, lease, perr = h.Pin(ctx)
			}
			if perr != nil {
				if h.Entry.Location == manifest.LocationS3 && objstore.IsUnavailable(perr) {
					if partialS3 {
						tracker.Record(h.IndexName, h)
						continue
					}
					return stats, fmt.Errorf("%w: %w", ErrS3Unavailable, perr)
				}
				return stats, perr
			}
			if lease.h != nil {
				scanLeases = append(scanLeases, lease)
			}
		} else {
			var perr error
			p, _, perr = s.PinPart(ctx, h)
			if perr != nil {
				if h.Entry.Location == manifest.LocationS3 && objstore.IsUnavailable(perr) {
					if partialS3 {
						tracker.Record(h.IndexName, h)
						continue
					}
					return stats, fmt.Errorf("%w: %w", ErrS3Unavailable, perr)
				}
				return stats, perr
			}
		}
		opened[n] = p
		loBlk, hiBlk := 0, p.NumBlocks()
		if blockRange != nil {
			loBlk, hiBlk = blockRange[0], blockRange[1]
		}
		totalBlk := hiBlk - loBlk
		at := len(ids)
		var named bool
		ids, named = resolveTokens(ids, p, sets)
		if named && !decideCounted(ids[at:], p, sets) {
			stats.SkippedByToken += int64(totalBlk)

			continue
		}
		if named {
			ids, named = resolveTests(ids, p, opts.Either)
		}
		var empty *part.Misses
		if opts.Condition != "" {
			empty = p.Misses(opts.Condition)
			empties[n] = empty
		}
		runs := append(lists.runs[:0], [2]int{loBlk, hiBlk})
		if p.Ordered() && key.covers(p.SortKey()) {
			if len(key.In) == 0 && !key.InRange {
				first, end := p.BlocksWithKeyPrefix(keyPrefix)
				runs[0] = [2]int{first, end}
			} else {
				runs = keyBlocks(ctx, runs[:0], p, keyRanges)
			}
			if blockRange != nil {
				kept := runs[:0]
				for _, r := range runs {
					r[0] = max(r[0], loBlk)
					r[1] = min(r[1], hiBlk)
					if r[0] < r[1] {
						kept = append(kept, r)
					}
				}
				runs = kept
			}
			stats.SkippedByKey += int64(totalBlk)
			for _, r := range runs {
				stats.SkippedByKey -= int64(r[1] - r[0])
			}
		}
		lists.runs = runs
		useWin, winLoaded, winEmpty := false, false, false
		if (minT > hMinT || maxT < hMaxT) && p.HasTimeSlices() {
			if nSlices, sliceBytes, tsOK := p.TimeSliceWindowInfo(minT, maxT); tsOK {
				if nSlices == 0 {
					winEmpty = true
				} else if nSlices <= maxScanTimeSlices || sliceBytes <= maxScanTimeSliceBytes {
					useWin = true
				}
			}
		}
		if winEmpty {
			for _, run := range runs {
				if opts.Skip == nil {
					stats.SkippedByTime += int64(run[1] - run[0])
					continue
				}
				for i := run[0]; i < run[1]; i++ {
					if !opts.Skip(p, i) {
						stats.SkippedByTime++
					}
				}
			}

			continue
		}
		partSkippedS3 := false
		for _, run := range runs {
			for i := run[0]; i < run[1]; i++ {
				if i&255 == 0 && ctx.Err() != nil {
					return stats, ctx.Err()
				}
				_, lo, hi := p.BlockStats(i)
				if hi < minT || lo > maxT {
					stats.SkippedByTime++

					continue
				}
				if empty != nil && empty.Has(i) {
					stats.SkippedAsEmpty++

					continue
				}
				if opts.Skip != nil && opts.Skip(p, i) {
					continue
				}
				if !named {
					stats.SkippedByToken++

					continue
				}
				if useWin {
					if !winLoaded {
						ok, werr := p.WindowBlocks(ctx, minT, maxT, &lists.winBuf)
						if werr != nil {
							if h.Entry.Location == manifest.LocationS3 && objstore.IsUnavailable(werr) {
								if partialS3 {
									tracker.Record(h.IndexName, h)
									partSkippedS3 = true
									break
								}
								return stats, fmt.Errorf("%w: %w", ErrS3Unavailable, werr)
							}
							if isPartReadFault(werr) {
								return stats, h.MarkDamaged(werr)
							}
							return stats, werr
						}
						winLoaded = true
						if !ok {
							useWin = false
						}
					}
					if useWin {
						if !lists.winBuf.Has(i) {
							stats.SkippedByTime++

							continue
						}
						tb := lists.winBuf.At(i)
						if tb.First > lo {
							lo = tb.First
						}
						if tb.Last < hi {
							hi = tb.Last
						}
					}
				}
				if opts.ByTime < 0 && empty != nil {
					hi = empty.Latest(i, hi)
				}
				units = append(units, scanUnit{part: int32(n), block: int32(i), ids: int32(at), first: lo, last: hi})
			}
			if partSkippedS3 {
				break
			}
		}
	}
	if remReserved > 0 && s.v != nil && s.v.pool != nil {
		s.v.pool.releaseReserved(remReserved)
		remReserved = 0
	}
	lists.units, lists.ids, lists.empties, lists.opened = units, ids, empties, opened

	if err := ctx.Err(); err != nil {
		return stats, err
	}
	workers := opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if opts.MaxWorkers > 0 && workers > opts.MaxWorkers {
		workers = opts.MaxWorkers
	}
	workers = min(workers, len(units))

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	r := &lists.run
	*r = scanRun{
		ctx: ctx, cancel: cancel, opts: &opts, fn: fn, parts: parts, opened: opened, units: units, ids: ids, empties: empties,
		minT: minT, maxT: maxT, workers: workers, tracker: tracker, partialS3: partialS3,
	}
	if partialS3 {
		r.skippedPart = make([]atomic.Bool, len(parts))
	}
	if probeTokens && len(units) > 0 {
		// Check adjacent token pages together before ordering the few blocks
		// that can hold the value. Decoding still follows the time bound.
		if cap(lists.checked) < len(units) {
			lists.checked = make([]bool, len(units))
		}
		kept := lists.checked[:len(units)]
		stride := 1 + (len(units)-1)/workers
		r.each(workers, 0, 1+(len(units)-1)/stride, func(_ int, _ *part.Block, fc *part.FilterCursor, counts *scanCounts, group int) bool {
			start := group * stride
			for i := start; i < min(start+stride, len(units)); i++ {
				if r.ctx.Err() != nil {
					return false
				}
				kept[i] = r.admit(fc, counts, &units[i])
			}
			return true
		})
		if err := r.err(); err != nil {
			return stats, err
		}
		r.units = units[:0]
		for i, ok := range kept {
			if ok {
				r.units = append(r.units, units[i])
			}
		}
	}
	if opts.NewestFirst && opts.Bound == nil && len(units) > 1 {
		if err := querysort.Sort(ctx, units, func(a, b scanUnit) int {
			if c := cmp.Compare(b.last, a.last); c != 0 {
				return c
			}
			if c := cmp.Compare(b.part, a.part); c != 0 {
				return c
			}

			return cmp.Compare(b.block, a.block)
		}); err != nil {
			return stats, err
		}
	}
	one := func(worker int, b *part.Block, fc *part.FilterCursor, counts *scanCounts, i int) bool {
		return r.one(worker, b, fc, counts, i, &units[i])
	}
	switch n := len(units); {
	case opts.ByTime != 0 && opts.Bound != nil:
		r.byTime(lists)
	case opts.Ramp && n > rampFrom:
		at := 0
		for wave := 1; wave < workers && at < n && ctx.Err() == nil; {
			end := min(at+wave, n)
			opened := r.read.Load()
			r.each(wave, at, end, one)
			at = end
			// Units that their tokens rule out open nothing: the waves grow
			// with the blocks that rows came from.
			if read := r.read.Load(); read > opened {
				wave = r.grow(wave, int(read))
			}
		}
		r.each(workers, at, n, one)
	case opts.BatchFunc != nil && opts.Bound == nil && !hasS3 && n >= 2 && (workers <= 1 || n >= 4*workers):
		r.eachBatch(workers, 0, n)
	default:
		r.each(workers, 0, n, one)
	}
	stats.Blocks, stats.SkippedByToken = r.read.Load(), stats.SkippedByToken+r.skipped.Load()
	late := r.late.Load()
	if opts.ByTime != 0 && opts.Bound != nil {
		// The bound ruled out the units that were neither opened nor left
		// out for their tokens.
		stats.Limited = int64(len(units)) - stats.Blocks - r.skipped.Load() - late
		late += stats.Limited
	}
	stats.SkippedByTime += late
	if err := r.err(); err != nil {
		return stats, err
	}
	if opts.OnBatchDone != nil {
		if err := opts.OnBatchDone(); err != nil {
			return stats, err
		}
	}

	return stats, nil
}

// scanCounts accumulates per-worker block counters on the stack and flushes
// once when the worker exits each, avoiding shared atomic writes per block.
type scanCounts struct {
	read, skipped, late int64
}

// scanRun is what the goroutines of one scan share.
// Hot atomics are padded onto separate 128-byte cache lines so read-only
// fields, the work-claim cursor, the early-stop bound, and exit-flushed
// counters never false-share across cores.
type scanRun struct {
	panics     panicerr.Group
	ctx        context.Context
	cancel     context.CancelCauseFunc
	opts       *ScanOptions
	fn         BlockFunc
	parts      []*Handle
	opened     []*part.Part
	units      []scanUnit
	ids        []uint32
	empties    []*part.Misses
	minT, maxT int64
	workers    int
	tracker    *SkippedS3Tracker
	partialS3  bool
	// skippedPart marks LocationS3 parts already skipped mid-scan under
	// OnUnavailablePartial so subsequent blocks of the same part skip without I/O.
	skippedPart []atomic.Bool

	_ [128]byte
	// next numbers what the goroutines of each take next.
	next atomic.Int64
	_    [120]byte
	// stop numbers what the goroutines of each take no more from.
	stop atomic.Int64
	_    [120]byte
	// read, skipped and late count the units opened, left out by their
	// tokens and left out by the range of the scan.
	read, skipped, late atomic.Int64
}

func (r *scanRun) flush(c *scanCounts) {
	if c.read != 0 {
		r.read.Add(c.read)
	}
	if c.skipped != 0 {
		r.skipped.Add(c.skipped)
	}
	if c.late != 0 {
		r.late.Add(c.late)
	}
}

func (r *scanRun) err() error {
	if err := r.panics.Err(); err != nil {
		return err
	}
	return context.Cause(r.ctx)
}

// ruledOut reports whether bound leaves u out of a scan by time.
func (r *scanRun) ruledOut(u *scanUnit, bound int64) bool {
	return (r.opts.ByTime < 0 && u.last < bound) || (r.opts.ByTime > 0 && u.first > bound)
}

func (r *scanRun) handlePartErr(partIdx int32, err error) bool {
	h := r.parts[partIdx]
	if h.Entry.Location == manifest.LocationS3 && objstore.IsUnavailable(err) {
		if r.partialS3 {
			if int(partIdx) < len(r.skippedPart) {
				r.skippedPart[partIdx].Store(true)
			}
			r.tracker.Record(h.IndexName, h)
			return true
		}
		r.cancel(fmt.Errorf("%w: %w", ErrS3Unavailable, err))
		return false
	}
	if isPartReadFault(err) {
		err = h.MarkDamaged(err)
	}
	r.cancel(err)
	return false
}

// admit reports whether u is to be opened: whether it may hold a row within
// the range of the scan and with its tokens. It opens no block.
func (r *scanRun) admit(fc *part.FilterCursor, counts *scanCounts, u *scanUnit) bool {
	if r.partialS3 && r.skippedPart[u.part].Load() {
		return false
	}
	p := r.opened[u.part]
	// A block that the range cuts may hold no row inside it, which its
	// rows by bucket of time tell; reading them takes microseconds a
	// block, so the scan's goroutines do it.
	lo := r.minT
	if r.opts.ByTime < 0 && r.opts.Bound != nil && u.last > r.maxT {
		lo = max(lo, r.opts.Bound.Load())
	}
	if (u.first < lo || u.last > r.maxT) && p.NoneWithin(int(u.block), lo, r.maxT) {
		if lo > r.minT {
			// An earlier match can still exist in this block. Count this
			// skip against the page bound and leave the predicate cache intact.
			return false
		}
		counts.late++
		if empty := r.empties[u.part]; empty != nil {
			empty.Add(int(u.block))
		}

		return false
	}
	sets := r.opts.ColumnTokens
	if len(r.opts.Tokens) == 0 && len(sets) == 0 && len(r.opts.Either) == 0 {
		return true
	}
	fc.Reset(p, r.ctx)
	may, err := mayContainAll(fc, int(u.block), r.opts.Tokens)
	for k := 0; k < len(sets) && may && err == nil; k++ {
		if id := r.ids[int(u.ids)+k]; id != unprobed {
			may, err = mayContainSet(r.ctx, fc, p, int(u.block), id, &sets[k])
		}
	}
	if may && err == nil && len(r.opts.Either) > 0 {
		may, err = passTestsCursor(r.ctx, fc, p, int(u.block), r.opts.Either, r.ids[int(u.ids)+len(sets):])
	}
	if err != nil {
		r.handlePartErr(u.part, err)

		return false
	}
	if !may {
		counts.skipped++
		if empty := r.empties[u.part]; empty != nil {
			empty.Add(int(u.block))
		}
	}

	return may
}

// open hands the block of u to the scan's function and reports whether the
// scan goes on.
func (r *scanRun) open(worker int, b *part.Block, counts *scanCounts, u *scanUnit) bool {
	if r.partialS3 && r.skippedPart[u.part].Load() {
		return true
	}
	p := r.opened[u.part]
	if err := p.OpenBlock(int(u.block), b); err != nil {
		return r.handlePartErr(u.part, err)
	}
	counts.read++
	if r.ctx.Err() != nil {
		b.ReleaseBlock()
		return false
	}
	err := r.fn(worker, p, b)
	b.ReleaseBlock()
	if err != nil {
		return r.handlePartErr(u.part, err)
	}

	return true
}

// one scans u, number i of each, and reports whether the scan goes on. In
// a scan by time a unit that the bound rules out as its turn comes ends
// each instead: the bound rules out those after it as well.
func (r *scanRun) one(worker int, b *part.Block, fc *part.FilterCursor, counts *scanCounts, i int, u *scanUnit) bool {
	if r.opts.Bound != nil && r.ruledOut(u, r.opts.Bound.Load()) {
		r.halt(i)

		return true
	}

	return r.unbound(worker, b, fc, counts, u)
}

// unbound scans u whatever the bound and reports whether the scan goes on.
func (r *scanRun) unbound(worker int, b *part.Block, fc *part.FilterCursor, counts *scanCounts, u *scanUnit) bool {
	if !r.admit(fc, counts, u) {
		return r.ctx.Err() == nil
	}

	return r.open(worker, b, counts, u)
}

// halt makes each take no number from i on.
func (r *scanRun) halt(i int) {
	for {
		stop := r.stop.Load()
		if int64(i) >= stop || r.stop.CompareAndSwap(stop, int64(i)) {
			return
		}
	}
}

// scanBatchStep is the number of consecutive scan units claimed per atomic
// increment in the bulk prefix of an unbounded scan before switching to
// single-unit claims in the tail.
const (
	scanBatchStep     = 8
	prefetchBatchCap  = 16
	prefetchClaimStep = 32
)

func (r *scanRun) flushBatch(worker int, sw *scanWorker, m int) bool {
	opened, errIdx, err := r.opts.BatchFunc(worker, &sw.block, sw.batch[:m], r.fn)
	sw.counts.read += int64(opened)
	sw.block.ReleaseBlock()
	if err != nil {
		if errIdx < 0 || errIdx >= m {
			errIdx = 0
		}

		return r.handlePartErr(sw.partIdxs[errIdx], err)
	}

	return r.ctx.Err() == nil
}

func (r *scanRun) admitBatchRange(worker int, sw *scanWorker, start, end int, m *int) bool {
	for i := start; i < end; i++ {
		if i > start && r.ctx.Err() != nil {
			return false
		}
		u := &r.units[i]
		if !r.admit(&sw.fc, &sw.counts, u) {
			if r.ctx.Err() != nil {
				return false
			}

			continue
		}
		p := r.opened[u.part]
		cur := *m
		if cur > 0 && (p != sw.batch[0].Part || cur == prefetchBatchCap) {
			if !r.flushBatch(worker, sw, cur) {
				*m = 0

				return false
			}
			cur = 0
		}
		sw.batch[cur] = BatchUnit{Part: p, Block: int(u.block)}
		sw.partIdxs[cur] = u.part
		*m = cur + 1
	}

	return true
}

func (r *scanRun) eachBatch(g, lo, hi int) {
	if r.ctx.Err() != nil || lo >= hi {
		return
	}
	n := hi - lo
	if g > n {
		g = n
	}
	claimStep := prefetchClaimStep
	var bulkUnits int
	var bulkTickets, totalTickets int64
	if g > 1 {
		claimStep = min(prefetchClaimStep, max(2, n/(2*g)))
		tail := max(2*claimStep, 8) * g
		if n > tail {
			bulkUnits = ((n - tail) / claimStep) * claimStep
			bulkTickets = int64(bulkUnits / claimStep)
			totalTickets = bulkTickets + int64(n-bulkUnits)
		} else {
			totalTickets = int64(n)
		}
	}
	r.next.Store(0)
	if g <= 1 {
		r.runBatchWorker(0, 1, lo, hi, claimStep, bulkUnits, bulkTickets, totalTickets)

		return
	}
	var wg sync.WaitGroup
	for w := range g {
		wg.Go(func() {
			r.runBatchWorker(w, g, lo, hi, claimStep, bulkUnits, bulkTickets, totalTickets)
		})
	}
	wg.Wait()
}

func (r *scanRun) runBatchWorker(worker, g, lo, hi, claimStep, bulkUnits int, bulkTickets, totalTickets int64) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if v := recover(); v != nil {
			if pre, ok := recoverPartFault(v, r.parts); ok {
				r.cancel(pre)

				return
			}
			r.panics.Record(v, r.cancel)
		}
	}()
	sw := blockPool.Get()
	sw.block.SetContext(r.ctx)
	defer func() {
		r.flush(&sw.counts)
		blockPool.Put(sw)
	}()
	m := 0
	if g <= 1 {
		if !r.admitBatchRange(0, sw, lo, hi, &m) {
			return
		}
		if m > 0 && r.ctx.Err() == nil {
			_ = r.flushBatch(0, sw, m)
		}

		return
	}
	for r.ctx.Err() == nil {
		t := r.next.Add(1) - 1
		if t >= totalTickets {
			break
		}
		var start, end int
		if t < bulkTickets {
			start = lo + int(t)*claimStep
			end = start + claimStep
		} else {
			start = lo + bulkUnits + int(t-bulkTickets)
			end = start + 1
		}
		if !r.admitBatchRange(worker, sw, start, end, &m) {
			return
		}
	}
	if m > 0 && r.ctx.Err() == nil {
		_ = r.flushBatch(worker, sw, m)
	}
}

// each calls do for every number from lo up to hi, in no order, from g
// goroutines that it numbers from zero, or from the caller's when g is one,
// until do reports that the scan ends. A panic or a memory fault in do
// fails the scan.
func (r *scanRun) each(g, lo, hi int, do func(worker int, b *part.Block, fc *part.FilterCursor, counts *scanCounts, i int) bool) {
	if r.ctx.Err() != nil || lo >= hi {
		return
	}
	bounded := r.opts.Bound != nil
	n := hi - lo
	if g > n {
		g = n
	}
	var bulkUnits int
	var bulkTickets, totalTickets int64
	if g > 1 && !bounded && !r.opts.Ramp {
		// Keep step = 1 across at least max(8, scanBatchStep)*g tail units so
		// the last batched claim never outlives the single-unit tail on
		// variable-cost scans.
		tail := max(8, scanBatchStep) * g
		if n > tail {
			bulkUnits = ((n - tail) / scanBatchStep) * scanBatchStep
			bulkTickets = int64(bulkUnits / scanBatchStep)
			totalTickets = bulkTickets + int64(n-bulkUnits)
		}
	}
	if bulkTickets > 0 {
		r.next.Store(0)
	} else {
		r.next.Store(int64(lo))
	}
	r.stop.Store(int64(hi))
	hi64 := int64(hi)
	work := func(worker int) {
		// A fault while reading mapped part bytes becomes a panic, which
		// the recover below turns into a PartReadError (for mmap faults on a
		// scanned part) or a panicerr scan error (for runtime bugs).
		defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
		defer func() {
			if v := recover(); v != nil {
				if pre, ok := recoverPartFault(v, r.parts); ok {
					r.cancel(pre)
					return
				}
				r.panics.Record(v, r.cancel)
			}
		}()
		sw := blockPool.Get()
		b, fc, counts := &sw.block, &sw.fc, &sw.counts
		b.SetContext(r.ctx)
		defer func() {
			r.flush(counts)
			blockPool.Put(sw)
		}()
		if g <= 1 {
			for i := lo; i < hi && r.ctx.Err() == nil; i++ {
				if (bounded && int64(i) >= r.stop.Load()) || !do(0, b, fc, counts, i) {
					return
				}
			}
			return
		}
		if bounded {
			for r.ctx.Err() == nil {
				i := r.next.Add(1) - 1
				if i >= r.stop.Load() || !do(worker, b, fc, counts, int(i)) {
					return
				}
			}
			return
		}
		if bulkTickets > 0 {
			for r.ctx.Err() == nil {
				t := r.next.Add(1) - 1
				if t >= totalTickets {
					return
				}
				if t < bulkTickets {
					start := lo + int(t)*scanBatchStep
					end := start + scanBatchStep
					for i := start; i < end; i++ {
						if i > start && r.ctx.Err() != nil {
							return
						}
						if !do(worker, b, fc, counts, i) {
							return
						}
					}
				} else {
					i := lo + bulkUnits + int(t-bulkTickets)
					if !do(worker, b, fc, counts, i) {
						return
					}
				}
			}
			return
		}
		for r.ctx.Err() == nil {
			i := r.next.Add(1) - 1
			if i >= hi64 || !do(worker, b, fc, counts, int(i)) {
				return
			}
		}
	}
	if g <= 1 {
		work(0)

		return
	}
	var wg sync.WaitGroup
	for w := range g {
		wg.Go(func() { work(w) })
	}
	wg.Wait()
}

// grow returns how many blocks a scan that ramps takes after a round of wave
// did not end it, done blocks in all: twice as many, or half again as many
// as the rows kept so far say the caller still needs, up to one for each
// goroutine.
func (r *scanRun) grow(wave, done int) int {
	wave *= 2
	if r.opts.Kept == nil {
		return wave
	}
	have, want := r.opts.Kept()
	if have > 0 && want > have && done > 0 {
		wave = max(wave, estimateBlocks(want-have, done, have, r.workers))
	}

	return wave
}

// estimateUnits returns the blocks of full rows that hold the missing rows
// at the rate at which rows matched among those scanned, and half a round of
// slack: blocks of fewer rows, as the last of a key in a part often is, count
// for the rows they hold.
func estimateUnits(missing, scannedRows, matched, full, capBlocks int) int {
	if full == 0 {
		return capBlocks
	}
	need := float64(missing) * float64(scannedRows) / float64(matched) / float64(full)
	if need >= float64(capBlocks) {
		return capBlocks
	}
	n := int(math.Ceil(need))

	return n + min(n/2+1, capBlocks-n)
}

// estimateBlocks allows half a round of slack at the observed match rate.
// A page can ask for nearly MaxInt rows. Cap the estimate before converting
// it to a count of blocks.
func estimateBlocks(missing, scanned, matched, capBlocks int) int {
	need := float64(missing) * float64(scanned) / float64(matched)
	if need >= float64(capBlocks) {
		return capBlocks
	}
	n := int(need)
	return n + min(n/2+1, capBlocks-n)
}

// byTime scans the units in the order of time, as far as the bound leaves
// them.
func (r *scanRun) byTime(lists *scanLists) {
	n, latest := len(r.units), r.opts.ByTime < 0
	if n == 0 {
		return
	}
	// near and far are the times that order the first unit and the last.
	near, far := r.units[0].first, r.units[0].first
	if latest {
		near, far = r.units[0].last, r.units[0].last
	}
	for i := range r.units {
		if i&4095 == 0 && r.ctx.Err() != nil {
			return
		}
		if u := &r.units[i]; latest {
			near, far = max(near, u.last), min(far, u.last)
		} else {
			near, far = min(near, u.first), max(far, u.first)
		}
	}
	// No row is kept beyond the range of the scan or the first unit, so no
	// bound rules out the last unit when that reaches as far as they do:
	// every unit is then scanned, and several goroutines take them in no
	// order anyway.
	if r.workers > 1 && ((latest && far >= min(near, r.maxT)) || (!latest && far <= max(near, r.minT))) {
		r.each(r.workers, 0, n, func(worker int, b *part.Block, fc *part.FilterCursor, counts *scanCounts, i int) bool {
			return r.unbound(worker, b, fc, counts, &r.units[i])
		})

		return
	}
	q := &lists.queue
	q.ctx = r.ctx
	defer func() { q.ctx = nil }()
	q.reset(r.units, latest)
	if r.ctx.Err() != nil {
		return
	}
	// units holds the units in order, as far as q has given them.
	units := q.out[:n]
	switch {
	case r.workers == 1:
		// One goroutine opens no block that the rows before it rule out.
		r.each(1, 0, n, func(worker int, b *part.Block, fc *part.FilterCursor, counts *scanCounts, i int) bool {
			if q.fill(i+1) <= i {
				return false
			}

			return r.one(worker, b, fc, counts, i, &units[i])
		})
	case n <= rampFrom && r.opts.Kept == nil:
		q.fill(n)
		r.each(r.workers, 0, n, func(worker int, b *part.Block, fc *part.FilterCursor, counts *scanCounts, i int) bool {
			return r.one(worker, b, fc, counts, i, &units[i])
		})
	default:
		// A first block that holds every row the caller keeps rules out
		// the blocks that lie wholly beyond it.
		if q.fill(1) == 0 {
			return
		}
		r.paced(q, lists, (latest && far < units[0].first) || (!latest && far > units[0].last))
	}
}

// checksEach is the fewest units that a goroutine is started to check: a
// check takes a few microseconds.
const checksEach = 16

// orderedAhead is how many units are put in order at a time for goroutines
// that take what the bound leaves.
const orderedAhead = 256

// paced scans the units of a scan by time in rounds. A round checks units
// in their order until as many as its size are to be opened, opens those,
// and only then reads the bound, which rules out the units from some one on:
// what a round opens depends on the rows of the rounds before it and not
// on how the goroutines fall.
//
// The first round opens one block when alone is set, which says that some
// block lies wholly beyond the first: one block may then rule out others,
// and where none lies beyond it the first round opens up to rampFrom blocks
// rather than waking every worker against an unmoved bound. When that first
// round fills the result, the bound has moved and pacedSliding takes what it
// leaves under a sliding concurrency cap, checking the bound before every
// unit and waking additional workers only when open blocks fail to tighten
// the bound past the queued units.
// Otherwise, while the caller has fewer rows than it wants, a round opens
// half again as many blocks as the rows so far say are still needed, going
// by all of them or by those of the last round, whichever came slower, and
// twice as many as the last round when that brought none; once the bound
// has moved, a round opens what the bound leaves. No round opens more
// blocks than all before it together, or than there are goroutines, so
// that rows which come unevenly cost no more blocks than the scan has
// opened already.
func (r *scanRun) paced(q *unitQueue, lists *scanLists, alone bool) {
	n := len(r.units)
	units := q.out[:n]
	// Without tokens and a range every unit is opened unchecked.
	checks := len(r.opts.Tokens) > 0 || len(r.opts.ColumnTokens) > 0 || len(r.opts.Either) > 0 || r.minT != math.MinInt64 || r.maxT != math.MaxInt64
	waiting, checked := lists.waiting[:0], lists.checked
	// The units before done are checked, of which admitted were to be
	// opened; waiting[head:] are those not opened yet. The bound rules out
	// the units from end on, as far as they are in order.
	done, admitted, head, end := 0, 0, 0, n
	unmoved := r.opts.Bound.Load()
	bound := unmoved
	// give puts the units before k in order, up to the first that the
	// bound rules out.
	give := func(k int) {
		from := len(q.out)
		to := q.fill(min(k, end))
		if e := from + sort.Search(max(to-from, 0), func(i int) bool { return r.ruledOut(&units[from+i], bound) }); e < to {
			end = e
		}
	}
	round, opened, had := min(rampFrom, r.workers), 0, 0
	// openedRows counts the rows of the units opened so far, and full the
	// most rows of a block among them and their neighbours.
	openedRows, full := 0, 0
	if r.opts.Kept != nil {
		had, _ = r.opts.Kept()
	}
	fresh := had == 0
	if alone {
		round = 1
	}
	firstRound := true
	for r.ctx.Err() == nil {
		bound = r.opts.Bound.Load()
		given := min(end, len(q.out))
		if e := sort.Search(given, func(i int) bool { return r.ruledOut(&units[i], bound) }); e < given {
			end = e
		}
		for len(waiting) > head && int(waiting[len(waiting)-1]) >= end {
			waiting = waiting[:len(waiting)-1]
		}
		if fresh && bound != unmoved && opened > 0 && firstRound {
			r.pacedSliding(q, lists, units, waiting[head:], done, end, opened, bound)

			break
		}
		if opened > 0 {
			firstRound = false
		}
		for len(waiting)-head < round && done < end && r.ctx.Err() == nil {
			run := round - (len(waiting) - head)
			if checks {
				// Units are checked ahead by the share of them admitted
				// so far and half again: a check costs far less than a
				// round that opens fewer blocks than it could.
				run = run * (done + 1) / (admitted + 1)
				run += run / 2
			}
			give(done + run)
			if r.ctx.Err() != nil {
				return
			}
			if run = min(run, end-done); run <= 0 {
				break
			}
			if !checks {
				for i := done; i < done+run; i++ {
					waiting = append(waiting, int32(i))
				}
				done += run

				continue
			}
			if cap(checked) < run {
				checked = make([]bool, run)
			}
			checked = checked[:run]
			r.each(min(r.workers, run/checksEach+1), done, done+run, func(_ int, _ *part.Block, fc *part.FilterCursor, counts *scanCounts, i int) bool {
				checked[i-done] = r.admit(fc, counts, &units[i])

				return true
			})
			if r.ctx.Err() != nil {
				break
			}
			for i, ok := range checked {
				if ok {
					waiting = append(waiting, int32(done+i))
					admitted++
				}
			}
			done += run
		}
		take := min(round, len(waiting)-head)
		if take == 0 || r.ctx.Err() != nil {
			break
		}
		r.each(min(r.workers, take), head, head+take, func(worker int, b *part.Block, _ *part.FilterCursor, counts *scanCounts, i int) bool {
			return r.open(worker, b, counts, &units[waiting[i]])
		})
		// A block's neighbour in its part tells how many rows a block of it
		// holds when the block itself, the last of a key, holds few.
		takeRows := 0
		for _, k := range waiting[head : head+take] {
			u := &units[k]
			p := r.parts[u.part].Part
			rows, _, _ := p.BlockStats(int(u.block))
			takeRows, full = takeRows+rows, max(full, rows)
			for _, near := range [2]int{int(u.block) - 1, int(u.block) + 1} {
				if near >= 0 && near < p.NumBlocks() {
					n, _, _ := p.BlockStats(near)
					full = max(full, n)
				}
			}
		}
		openedRows += takeRows
		head += take
		opened += take
		most := max(r.workers, opened)
		if r.opts.Kept == nil || r.opts.Bound.Load() != unmoved {
			round = most

			continue
		}
		have, want := r.opts.Kept()
		if gained := have - had; gained > 0 && have < want {
			round = max(estimateUnits(want-have, openedRows, have, full, most), estimateUnits(want-have, takeRows, gained, full, most))
		} else {
			round = min(2*round, most)
		}
		had = have
	}
	lists.waiting, lists.checked = waiting, checked
}

// pacedSliding drains the remaining time-ordered candidates after the first
// round has established a bound. It starts with a small concurrency cap and
// wakes additional workers without barrier round-trips as soon as a block
// fails to tighten the bound or the initial probe completes with eligible
// candidates remaining. Ordering of q beyond the initial orderedAhead window
// is deferred until workers actually reach it.
func (r *scanRun) pacedSliding(q *unitQueue, lists *scanLists, units []scanUnit, waiting []int32, done, end, opened int, bound int64) {
	if target := min(done+orderedAhead, end); len(q.out) < target {
		from := len(q.out)
		to := q.fill(target)
		if r.ctx.Err() != nil {
			return
		}
		if e := from + sort.Search(max(to-from, 0), func(i int) bool { return r.ruledOut(&units[from+i], bound) }); e < to {
			end = e
		}
	}
	rest := len(waiting)
	total := rest + max(end-done, 0)
	if total == 0 {
		return
	}
	maxG := min(r.workers, total)
	if total <= slidingSmallCap {
		maxG = min(maxG, rampFrom)
	}
	initG := min(max(rampFrom-opened, 1), maxG)
	if opened > 1 {
		initG = min(2*rampFrom, maxG)
	}
	r.next.Store(0)
	r.stop.Store(int64(total))

	s := &lists.sliding
	s.r = r
	s.q = q
	s.units = units
	s.waiting = waiting
	s.done = done
	s.end = end
	s.rest = rest
	s.maxG = maxG
	s.initG = initG
	if s.gateCond.L == nil {
		s.gateCond.L = &s.gateMu
	}
	if s.runFn == nil {
		s.runFn = s.runWorker
	}
	s.gateOpen.Store(opened > 1 || initG <= 1)
	s.inFlightInit.Store(int32(initG))
	s.workerID.Store(0)
	s.active.Store(int32(initG))
	s.filled.Store(int64(len(q.out)))

	if maxG <= 1 {
		s.work(0)
		return
	}
	s.wg.Add(initG)
	for range initG {
		go s.runFn()
	}
	s.wg.Wait()
}

func (s *scanSliding) runWorker() {
	defer s.wg.Done()
	s.work(int(s.workerID.Add(1) - 1))
}

func (s *scanSliding) unitAt(i int) *scanUnit {
	if i < s.rest {
		return &s.units[s.waiting[i]]
	}
	return &s.units[s.done+i-s.rest]
}

func (s *scanSliding) openGate() {
	if s.gateOpen.CompareAndSwap(false, true) {
		s.gateMu.Lock()
		s.gateCond.Broadcast()
		s.gateMu.Unlock()
	}
}

func (s *scanSliding) waitGate() {
	if s.gateOpen.Load() {
		return
	}
	s.gateMu.Lock()
	for !s.gateOpen.Load() {
		s.gateCond.Wait()
	}
	s.gateMu.Unlock()
}

func (s *scanSliding) ensureOrdered(uIdx int) bool {
	s.qMu.Lock()
	defer s.qMu.Unlock()
	r := s.r
	if r.ctx.Err() != nil || s.rest+uIdx-s.done >= int(r.stop.Load()) {
		return false
	}
	if uIdx < len(s.q.out) {
		return uIdx < s.end
	}
	curBound := r.opts.Bound.Load()
	from := len(s.q.out)
	to := s.q.fill(min(max(uIdx+1, from+orderedAhead), s.end))
	if r.ctx.Err() != nil {
		return false
	}
	if e := from + sort.Search(max(to-from, 0), func(j int) bool { return r.ruledOut(&s.units[from+j], curBound) }); e < to {
		s.end = e
		r.halt(s.rest + max(s.end-s.done, 0))
	}
	s.filled.Store(int64(len(s.q.out)))
	return uIdx < s.end && uIdx < len(s.q.out)
}

func (s *scanSliding) wake(stopIdx, nextIdx int) {
	rem := stopIdx - nextIdx
	if rem <= 0 {
		return
	}
	capG := min(s.maxG, rem)
	for {
		cur := int(s.active.Load())
		if cur >= capG || s.r.ctx.Err() != nil {
			return
		}
		next := min(max(cur*2, 2*rampFrom), capG)
		if s.active.CompareAndSwap(int32(cur), int32(next)) {
			s.wg.Add(next - cur)
			for range next - cur {
				go s.runFn()
			}
			return
		}
	}
}

func (s *scanSliding) work(worker int) {
	r := s.r
	initPending := worker < s.initG && !s.gateOpen.Load()
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if initPending {
			s.openGate()
		}
		if v := recover(); v != nil {
			if pre, ok := recoverPartFault(v, r.parts); ok {
				r.cancel(pre)
				return
			}
			r.panics.Record(v, r.cancel)
		}
	}()
	sw := blockPool.Get()
	b, fc, counts := &sw.block, &sw.fc, &sw.counts
	b.SetContext(r.ctx)
	defer func() {
		r.flush(counts)
		blockPool.Put(sw)
	}()
	admitMisses := 0
	for r.ctx.Err() == nil {
		i := int(r.next.Add(1) - 1)
		stopIdx := int(r.stop.Load())
		if i >= stopIdx {
			return
		}
		var u *scanUnit
		if i < s.rest {
			u = &s.units[s.waiting[i]]
		} else {
			uIdx := s.done + i - s.rest
			if int64(uIdx) >= s.filled.Load() && !s.ensureOrdered(uIdx) {
				return
			}
			u = &s.units[uIdx]
		}
		bBefore := r.opts.Bound.Load()
		if r.ruledOut(u, bBefore) {
			r.halt(i)
			return
		}
		if i >= s.rest {
			if !r.admit(fc, counts, u) {
				if r.ctx.Err() != nil {
					return
				}
				admitMisses++
				if admitMisses >= checksEach && int(s.active.Load()) < s.maxG {
					admitMisses = 0
					if initPending {
						initPending = false
						s.openGate()
					}
					nextIdx := int(r.next.Load())
					curStop := int(r.stop.Load())
					if nextIdx < curStop {
						s.wake(curStop, nextIdx)
					}
				}
				continue
			}
			admitMisses = 0
		}
		if !r.open(worker, b, counts, u) {
			return
		}
		bAfter := r.opts.Bound.Load()
		nextIdx := int(r.next.Load())
		curStop := int(r.stop.Load())
		if nextIdx >= curStop {
			return
		}
		filledIdx := int(s.filled.Load())
		if nextIdx < s.rest || s.done+nextIdx-s.rest < filledIdx {
			if r.ruledOut(s.unitAt(nextIdx), bAfter) {
				r.halt(nextIdx)
				return
			}
		}
		if initPending {
			initPending = false
			if bAfter != bBefore && !s.gateOpen.Load() {
				// This block tightened the bound; let the other initial
				// blocks finish before claiming more units so a fast probe
				// does not overshoot past a bound they are about to tighten.
				if s.inFlightInit.Add(-1) > 0 {
					s.waitGate()
					if r.ctx.Err() != nil {
						return
					}
					nextIdx = int(r.next.Load())
					curStop = int(r.stop.Load())
					if nextIdx >= curStop {
						return
					}
					bAfter = r.opts.Bound.Load()
					filledIdx = int(s.filled.Load())
					if nextIdx < s.rest || s.done+nextIdx-s.rest < filledIdx {
						if r.ruledOut(s.unitAt(nextIdx), bAfter) {
							r.halt(nextIdx)
							return
						}
					}
					continue
				}
			}
			s.openGate()
		}
		if cur := int(s.active.Load()); cur < s.maxG {
			lookIdx := nextIdx + cur
			if lookIdx < curStop {
				if lookIdx >= s.rest && s.done+lookIdx-s.rest >= filledIdx {
					s.wake(curStop, nextIdx)
				} else if !r.ruledOut(s.unitAt(lookIdx), bAfter) {
					s.wake(curStop, nextIdx)
				}
			}
		}
	}
}

func mayContainAll(fc *part.FilterCursor, block int, tokens []uint64) (bool, error) {
	for _, h := range tokens {
		if may, err := fc.MayContainToken(block, h); !may || err != nil {
			return false, err
		}
	}

	return true, nil
}

// SampleStats summarizes scan-unit admission across a snapshot without opening
// every block.
type SampleStats struct {
	AdmittedBlocks int
	AdmittedRows   uint64
	UnopenRows     uint64
	// CountedRowsCap is the tightest upper bound on surviving rows across all
	// open parts derived from part footer Counts, or math.MaxUint64 when any
	// open part lacked an applicable footer Counts bound.
	CountedRowsCap uint64
}

func partCountedRowsCap(p *part.Part, sets []ColumnTokens) (uint64, bool) {
	if p.HasRest() {
		return 0, false
	}
	capRows := uint64(math.MaxUint64)
	bounded := false
	for k := range sets {
		s := &sets[k]
		if s.Path == "" || (s.Value == nil && s.Match == nil) {
			continue
		}
		id, ok := p.PathID(s.Path)
		if !ok {
			return 0, true
		}
		counts, ok := p.Counts(id)
		if !ok {
			continue
		}
		if s.Value != nil {
			i := slices.IndexFunc(counts.Values, func(v []byte) bool { return bytes.Equal(v, s.Value) })
			if i < 0 {
				return 0, true
			}
			capRows = min(capRows, counts.Rows[i])
			bounded = true

			continue
		}
		var sum uint64
		for i, v := range counts.Values {
			if s.Match(v) {
				sum += counts.Rows[i]
			}
		}
		capRows = min(capRows, sum)
		bounded = true
	}

	return capRows, bounded
}

// SampleBlocks computes scan-unit admission from part/block metadata
// (MinTime/MaxTime, KeyFilter, footer Counts) without opening unopened parts,
// and visits up to maxSamples evenly spaced admitted blocks. For each sampled
// block it checks token filters via a FilterCursor and calls fn(p, b, rows),
// passing b == nil when token filters rule the block out.
func (s *Snapshot) SampleBlocks(ctx context.Context, opts ScanOptions, maxSamples int, fn func(p *part.Part, b *part.Block, blockRows int) error) (SampleStats, error) {
	stats := SampleStats{CountedRowsCap: math.MaxUint64}
	minT, maxT := opts.MinTime, opts.MaxTime
	if minT == 0 && maxT == 0 {
		minT, maxT = math.MinInt64, math.MaxInt64
	}
	if minT > maxT {
		stats.CountedRowsCap = 0

		return stats, nil
	}
	parts := s.v.parts
	key := opts.Key
	if key.empty() {
		key = s.key
	}
	keyPrefix, keyRanges := key.prefix(), key.ranges(ctx)

	lists := scanListsPool.Get().(*scanLists)
	defer func() {
		clear(lists.empties)
		if cap(lists.winBuf.Bounds) > 65536 {
			lists.winBuf = part.WindowBlocksBuf{}
		}
		scanListsPool.Put(lists)
	}()
	units, ids := lists.units[:0], lists.ids[:0]
	empties := lists.empties[:0]
	for range parts {
		empties = append(empties, nil)
	}
	sets := opts.ColumnTokens
	allCounted := true
	var countedSum uint64

	needPin := s.NeedsPin()
	for n, h := range parts {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		hMinT, hMaxT := h.MetaTimeBounds()
		if hMaxT < minT || hMinT > maxT {
			continue
		}
		p, lease, ok := s.TryPinPart(h)
		if !ok {
			stats.UnopenRows += h.MetaRows()
			allCounted = false

			continue
		}
		at := len(ids)
		var named bool
		ids, named = resolveTokens(ids, p, sets)
		if !named || !decideCounted(ids[at:], p, sets) {
			lease.Release()
			continue
		}
		ids, named = resolveTests(ids, p, opts.Either)
		if !named {
			lease.Release()
			continue
		}
		partCap, hasCap := partCountedRowsCap(p, sets)
		if hasCap && partCap == 0 {
			lease.Release()
			continue
		}
		runs := append(lists.runs[:0], [2]int{0, p.NumBlocks()})
		if p.Ordered() && key.covers(p.SortKey()) {
			if len(key.In) == 0 && !key.InRange {
				first, end := p.BlocksWithKeyPrefix(keyPrefix)
				runs[0] = [2]int{first, end}
			} else {
				runs = keyBlocks(ctx, runs[:0], p, keyRanges)
			}
		}
		lists.runs = runs
		var partRows uint64
		for _, run := range runs {
			for i := run[0]; i < run[1]; i++ {
				if i&255 == 0 && ctx.Err() != nil {
					lease.Release()
					return stats, ctx.Err()
				}
				rows, lo, hi := p.BlockStats(i)
				if hi < minT || lo > maxT {
					continue
				}
				if opts.Skip != nil && opts.Skip(p, i) {
					continue
				}
				units = append(units, scanUnit{part: int32(n), block: int32(i), ids: int32(at), first: lo, last: hi})
				stats.AdmittedBlocks++
				stats.AdmittedRows += uint64(rows)
				partRows += uint64(rows)
			}
		}
		lease.Release()
		if partRows == 0 {
			continue
		}
		if hasCap {
			countedSum += min(partCap, partRows)
		} else {
			allCounted = false
		}
	}
	lists.units, lists.ids, lists.empties = units, ids, empties
	if allCounted && stats.UnopenRows == 0 {
		stats.CountedRowsCap = countedSum
	}
	if len(units) == 0 || maxSamples <= 0 || fn == nil {
		return stats, nil
	}

	var sampleErr error
	opened := lists.opened[:0]
	for range parts {
		opened = append(opened, nil)
	}
	lists.opened = opened
	r := scanRun{
		ctx: ctx,
		cancel: func(err error) {
			if sampleErr == nil {
				sampleErr = err
			}
		},
		opts: &opts, parts: parts, opened: opened, units: units, ids: ids, empties: empties,
		minT: minT, maxT: maxT, workers: 1,
	}
	sw := blockPool.Get()
	b, fc, counts := &sw.block, &sw.fc, &sw.counts
	b.SetContext(ctx)
	defer blockPool.Put(sw)

	k := min(maxSamples, len(units))
	for j := 0; j < k; j++ {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		u := &units[(j*len(units))/k]
		h := parts[u.part]
		var p *part.Part
		var lease PartLease
		if needPin {
			var perr error
			p, lease, perr = s.PinPart(ctx, h)
			if perr != nil {
				return stats, perr
			}
		} else {
			var perr error
			p, _, perr = s.PinPart(ctx, h)
			if perr != nil {
				return stats, perr
			}
		}
		opened[u.part] = p
		rows, _, _ := p.BlockStats(int(u.block))
		if !r.admit(fc, counts, u) {
			opened[u.part] = nil
			lease.Release()
			if sampleErr != nil {
				return stats, sampleErr
			}
			if err := ctx.Err(); err != nil {
				return stats, err
			}
			if err := fn(p, nil, rows); err != nil {
				return stats, err
			}

			continue
		}
		if err := p.OpenBlock(int(u.block), b); err != nil {
			opened[u.part] = nil
			lease.Release()
			return stats, err
		}
		err := fn(p, b, rows)
		b.ReleaseBlock()
		opened[u.part] = nil
		lease.Release()
		if err != nil {
			return stats, err
		}
	}

	return stats, nil
}
