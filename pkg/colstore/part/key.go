package part

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"math"
	"math/bits"
	"runtime"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/querysort"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// A sort key tuple is encoded so that comparing the bytes of two tuples
// orders them the way Merge orders rows: per path a kind byte (0 for a
// missing value), then the value. Strings escape 0x00 as 0x00 0xFF and end
// with 0x00 0x00, so one value can never run into the next.

// AppendKeyString appends the encoding of a string value of a sort key.
func AppendKeyString(dst, s []byte) []byte {
	return appendKeyBytes(append(dst, byte(vec.KindString)), s)
}

// AppendKeyInt appends the encoding of an integer value of a sort key.
func AppendKeyInt(dst []byte, v int64) []byte {
	return binary.BigEndian.AppendUint64(append(dst, byte(vec.KindInt)), uint64(v)^(1<<63))
}

func appendKeyBytes(dst, s []byte) []byte {
	for {
		i := bytes.IndexByte(s, 0)
		if i < 0 {
			break
		}
		dst = append(append(dst, s[:i]...), 0x00, 0xFF)
		s = s[i+1:]
	}

	return append(append(dst, s...), 0x00, 0x00)
}

// AppendKeyValue appends the encoding of value i of column c as one column
// of a sort key.
func AppendKeyValue(dst []byte, c *shred.Column, i int) []byte { return appendKeyValue(dst, c, i) }

// appendKeyValue appends the encoding of value i of column c.
func appendKeyValue(dst []byte, c *shred.Column, i int) []byte {
	dst = append(dst, byte(c.Kind))
	switch c.Kind {
	case vec.KindBool:
		return append(dst, c.Bools[i])
	case vec.KindInt:
		// Flipping the sign bit makes negative values sort first as bytes.
		return binary.BigEndian.AppendUint64(dst, uint64(c.Ints[i])^(1<<63))
	case vec.KindFloat:
		return binary.BigEndian.AppendUint64(dst, keyFloat(c.Floats[i]))
	case vec.KindString, vec.KindVariant:
		return appendKeyBytes(dst, c.Bytes(i))
	}

	return dst
}

// keyFloat maps a float to bits that order like the float, with NaN first
// and the two zeros equal.
func keyFloat(f float64) uint64 {
	switch {
	case math.IsNaN(f):
		return 0
	case f == 0:
		return 1 << 63
	case f > 0:
		return math.Float64bits(f) | 1<<63
	}

	return ^math.Float64bits(f)
}

// appendDecodedKey appends the encoding of row of a decoded column, or of a
// missing value when c is nil.
func appendDecodedKey(dst []byte, c *vec.Column, row int) []byte {
	if c == nil {
		return append(dst, 0)
	}
	dst = append(dst, byte(c.Kind))
	switch c.Kind {
	case vec.KindBool:
		if c.Bool(row) {
			return append(dst, 1)
		}

		return append(dst, 0)
	case vec.KindInt:
		return binary.BigEndian.AppendUint64(dst, uint64(c.Int(row))^(1<<63))
	case vec.KindFloat:
		return binary.BigEndian.AppendUint64(dst, keyFloat(c.Float(row)))
	case vec.KindString, vec.KindVariant:
		return appendKeyBytes(dst, c.Bytes(row))
	}

	return dst
}

// Bound is an inclusive lower or exclusive upper position in the (sort key,
// timestamp) order of an ordered part. The zero Bound is open; a Bound with
// HasTime unset orders before every timestamp at Key.
type Bound struct {
	Key     []byte
	Time    int64
	HasTime bool
}

// KeyBound returns a bound at key before every timestamp, or the open bound
// when key is nil.
func KeyBound(key []byte) Bound {
	if key == nil {
		return Bound{}
	}

	return Bound{Key: key}
}

// Empty reports whether b is the open bound.
func (b Bound) Empty() bool { return b.Key == nil && !b.HasTime }

// Compare orders two non-empty bounds in (sort key, timestamp) order.
func (b Bound) Compare(other Bound) int {
	if d := bytes.Compare(b.Key, other.Key); d != 0 {
		return d
	}
	switch {
	case b.HasTime && other.HasTime:
		return cmp.Compare(b.Time, other.Time)
	case !b.HasTime && !other.HasTime:
		return 0
	case !b.HasTime:
		if other.Time == math.MinInt64 {
			return 0
		}

		return -1
	default:
		if b.Time == math.MinInt64 {
			return 0
		}

		return 1
	}
}

// RowAtLeast reports whether a row with (key, t) lies at or above b. An open
// bound admits every row.
func RowAtLeast(key []byte, t int64, b Bound) bool {
	if b.Empty() {
		return true
	}
	if d := bytes.Compare(key, b.Key); d != 0 {
		return d > 0
	}

	return !b.HasTime || t >= b.Time
}

// partOutsideBounds reports whether every row of p is guaranteed by its footer
// to lie below lo or at or above hi.
func partOutsideBounds(p *Part, lo, hi Bound) bool {
	if len(p.firstKeys) == 0 || len(p.firstKeys) != p.NumBlocks() {
		return true
	}
	first, last := p.firstKeys[0], p.lastKey
	if !lo.Empty() {
		if d := bytes.Compare(last, lo.Key); d < 0 || (d == 0 && lo.HasTime && p.MaxTime < lo.Time) {
			return true
		}
	}
	if !hi.Empty() {
		if d := bytes.Compare(first, hi.Key); d > 0 || (d == 0 && (!hi.HasTime || p.MinTime >= hi.Time)) {
			return true
		}
	}

	return false
}

// blockAtLeast reports whether every row of block i of p lies at or above b.
func blockAtLeast(p *Part, i int, b Bound) bool {
	if b.Empty() {
		return false
	}
	_, minT, _ := p.BlockStats(i)

	return RowAtLeast(p.firstKeys[i], minT, b)
}

// blockMayReach reports whether block i of p can hold a row at or above b.
func blockMayReach(p *Part, i int, b Bound) bool {
	if b.Empty() {
		return false
	}
	_, _, maxT := p.BlockStats(i)

	return RowAtLeast(p.upperKey(i), maxT, b)
}

// BlocksInBounds returns the half-open block range [first, end) of an ordered
// part that can hold rows at or above lo and strictly below hi.
func (p *Part) BlocksInBounds(lo, hi Bound) (first, end int) {
	n := len(p.firstKeys)
	if n == 0 || partOutsideBounds(p, lo, hi) {
		return 0, 0
	}
	if !lo.Empty() {
		kLo := sort.Search(n, func(i int) bool { return bytes.Compare(p.firstKeys[i], lo.Key) >= 0 })
		if !lo.HasTime {
			first = kLo
			if first > 0 && (first == n || !bytes.Equal(p.firstKeys[first], lo.Key) || !p.startsRun(first, len(lo.Key))) {
				first--
			}
		} else {
			kHi := kLo + sort.Search(n-kLo, func(i int) bool { return bytes.Compare(p.firstKeys[kLo+i], lo.Key) > 0 })
			pureEnd := max(kLo, kHi-1)
			if kHi == n && bytes.Equal(p.lastKey, lo.Key) {
				pureEnd = n
			}
			tIdx := kLo + sort.Search(pureEnd-kLo, func(j int) bool {
				_, _, maxT := p.BlockStats(kLo + j)

				return maxT >= lo.Time
			})
			if tIdx > kLo {
				first = tIdx
			} else {
				first = kLo
				prevExcluded := kLo == 0 ||
					(kLo < n && bytes.Equal(p.firstKeys[kLo], lo.Key) && p.startsRun(kLo, len(lo.Key)))
				if !prevExcluded && pureEnd > kLo {
					_, minT, _ := p.BlockStats(kLo)
					prevExcluded = minT < lo.Time
				}
				if !prevExcluded {
					first = kLo - 1
				}
			}
		}
	}
	end = n
	if !hi.Empty() {
		hLo := sort.Search(n, func(i int) bool { return bytes.Compare(p.firstKeys[i], hi.Key) >= 0 })
		if !hi.HasTime {
			end = hLo
		} else {
			hHi := hLo + sort.Search(n-hLo, func(i int) bool { return bytes.Compare(p.firstKeys[hLo+i], hi.Key) > 0 })
			pureEnd := max(hLo, hHi-1)
			if hHi == n && bytes.Equal(p.lastKey, hi.Key) {
				pureEnd = n
			}
			end = hLo + sort.Search(pureEnd-hLo, func(j int) bool {
				_, minT, _ := p.BlockStats(hLo + j)

				return minT >= hi.Time
			})
			if end == pureEnd && pureEnd < hHi {
				if _, minT, _ := p.BlockStats(pureEnd); minT < hi.Time {
					end = hHi
				}
			}
		}
	}

	return first, max(first, end)
}

// SplitKeys returns up to n-1 ascending encoded sort keys that cut the rows
// of ordered parts into ranges of similar size; see SampleKeys.
func SplitKeys(srcs []*Part, n int) [][]byte {
	if n < 2 {
		return nil
	}

	return SampleKeys(srcs, n).Cuts(n)
}

// KeySamples holds (sort key, timestamp) samples of rows of ordered parts in
// merge order, each standing for the rows around it, from which ranges of
// similar size are cut.
type KeySamples struct {
	samples []keySample
	// before holds, for each sample, the rows the samples before it stand
	// for.
	before []int
	total  int
	err    error
}

// Err reports a worker panic that interrupted sampling.
func (k *KeySamples) Err() error { return k.err }

// Total returns the total row count represented by the sampled parts.
func (k *KeySamples) Total() int { return k.total }

// SampleKeys reads the keys and timestamps of rows at one stride over the rows
// of every ordered part of srcs, enough to cut them into n ranges, so that
// each run is sampled in proportion to its rows wherever its blocks begin;
// when a block cannot be read, the block boundaries stand for their rows
// instead.
func SampleKeys(srcs []*Part, n int) *KeySamples {
	return SampleMergeKeys(srcs, n, nil)
}

// SampleOptions configures key sampling during merge planning.
type SampleOptions struct {
	Budget  MergeBudget
	Workers int
	Acquire func(context.Context) (func(), error)
}

// SampleMergeKeys samples as SampleKeys does, falling back to block
// boundaries instead of waiting for memory to decode keys. A nil budget
// leaves sampling unbounded.
func SampleMergeKeys(srcs []*Part, n int, budget MergeBudget) *KeySamples {
	return SampleMergeKeysWithOptions(context.Background(), srcs, n, SampleOptions{Budget: budget})
}

// SampleMergeKeysWithOptions samples row keys for n merge ranges, honoring
// context cancellation and an optional concurrency acquirer (such as a server
// merge worker pool).
func SampleMergeKeysWithOptions(ctx context.Context, srcs []*Part, n int, opts SampleOptions) *KeySamples {
	var parts []*Part
	k := &KeySamples{}
	if err := ctx.Err(); err != nil {
		k.err = err
		return k
	}
	for _, p := range srcs {
		if len(p.firstKeys) == 0 || len(p.firstKeys) != p.NumBlocks() {
			continue
		}
		parts = append(parts, p)
		k.total += int(p.Rows)
	}
	if k.total == 0 {
		return k
	}
	want := splitSamples(max(n, 2), len(parts))
	capacity := min(k.total, want+len(parts))
	budget := opts.Budget
	if budget != nil {
		// At most one extra sample per part at stride boundaries. Each
		// needs a work item, a slice, ends and two copies of keySample.
		workspace := 160 * int64(capacity)
		if !budget.TryAcquire(workspace) {
			return k
		}
		defer budget.Release(workspace)
	}
	samples, ok, cancelErr, panicErr := sampleRows(ctx, parts, max(1, (k.total+want-1)/want), opts)
	if panicErr != nil {
		k.err = panicErr
		panicerr.ReportAll(nil, "merge key sampling panicked", panicErr)
		return k
	}
	if cancelErr != nil {
		k.err = cancelErr
		return k
	}
	if !ok {
		// Very small blocks can have more boundary keys than the
		// workspace reserved for row samples. Keep one range in that case.
		edges := 0
		for _, p := range parts {
			edges += 2 * len(p.firstKeys)
		}
		if budget != nil && edges > capacity*4 { // 32 bytes per key and 8 per prefix sum
			return k
		}
		samples = make([]keySample, 0, edges)
		for _, p := range parts {
			for i, key := range p.firstKeys {
				rows, minT, maxT := p.BlockStats(i)
				upper := p.upperKey(i)
				single := bytes.Equal(key, upper)
				samples = append(samples,
					keySample{key: key, time: minT, rows: int32(rows / 2), hasTime: single},
					keySample{key: upper, time: maxT, rows: int32(rows - rows/2), hasTime: single},
				)
			}
		}
	}
	slices.SortFunc(samples, func(a, b keySample) int { return a.bound().Compare(b.bound()) })
	k.samples = samples
	k.before = make([]int, len(samples))
	sum := 0
	for i, s := range samples {
		k.before[i] = sum
		sum += int(s.rows)
	}

	return k
}

// Cuts returns up to n-1 ascending keys that cut the sampled rows into n
// ranges of similar size.
func (k *KeySamples) Cuts(n int) [][]byte {
	var cuts [][]byte
	for i := 1; i < n; i++ {
		cut := k.KeyAt(i * k.total / n)
		if cut == nil {
			continue
		}
		if len(cuts) == 0 || bytes.Compare(cut, cuts[len(cuts)-1]) > 0 {
			cuts = append(cuts, cut)
		}
	}

	return cuts
}

// KeyAt returns the first sampled key below which about rows rows lie, nil
// when there is none or when it is the smallest key, below which no row
// lies.
func (k *KeySamples) KeyAt(rows int) []byte {
	// A sample stands for rows around its key, half of them below it.
	i := sort.Search(len(k.samples), func(i int) bool { return 2*k.before[i]+int(k.samples[i].rows) >= 2*rows })
	if i == len(k.samples) || bytes.Equal(k.samples[i].key, k.samples[0].key) {
		return nil
	}

	return k.samples[i].key
}

// RowsBelow returns about how many of the sampled rows have keys below key;
// a nil key stands above every row.
func (k *KeySamples) RowsBelow(key []byte) int {
	if key == nil {
		return k.total
	}
	i := sort.Search(len(k.samples), func(i int) bool { return bytes.Compare(k.samples[i].key, key) >= 0 })
	if i == len(k.samples) {
		return k.total
	}

	return k.before[i]
}

// BoundCuts returns up to n-1 ascending (sort key, timestamp) bounds that cut
// the sampled rows into n ranges of similar size, snapping to clean sort-key
// changes when one lies close to a target cut.
func (k *KeySamples) BoundCuts(n int) []Bound {
	if n < 2 || k.total == 0 {
		return nil
	}
	tol := k.total / (16 * n)
	var cuts []Bound
	for i := 1; i < n; i++ {
		cut := k.BoundNear(i*k.total/n, tol)
		if cut.Empty() {
			continue
		}
		if len(cuts) == 0 || cut.Compare(cuts[len(cuts)-1]) > 0 {
			cuts = append(cuts, cut)
		}
	}

	return cuts
}

// BoundNear returns the first sampled bound below which about rows rows lie,
// snapping to a sort-key change within tol rows of the target position so small
// key values are not unnecessarily split across parts, or the open bound when
// there is none or when no row lies below it.
func (k *KeySamples) BoundNear(rows, tol int) Bound {
	i := sort.Search(len(k.samples), func(i int) bool { return 2*k.before[i]+int(k.samples[i].rows) >= 2*rows })
	if i == len(k.samples) {
		return Bound{}
	}
	if tol > 0 {
		lo := sort.Search(i, func(j int) bool { return k.before[j] >= rows-tol })
		best, bestDist := -1, tol+1
		for j := max(1, lo); j < len(k.samples) && k.before[j] <= rows+tol; j++ {
			if !bytes.Equal(k.samples[j].key, k.samples[j-1].key) {
				dist := k.before[j] - rows
				if dist < 0 {
					dist = -dist
				}
				if dist < bestDist {
					best, bestDist = j, dist
				}
			}
		}
		if best > 0 {
			return KeyBound(k.samples[best].key)
		}
	}
	if i > 0 && !bytes.Equal(k.samples[i].key, k.samples[i-1].key) {
		return KeyBound(k.samples[i].key)
	}
	b := k.samples[i].bound()
	if b.Compare(k.samples[0].bound()) <= 0 {
		return Bound{}
	}

	return b
}

// RowsBelowBound returns about how many of the sampled rows lie below b; an
// open bound stands above every row.
func (k *KeySamples) RowsBelowBound(b Bound) int {
	if b.Empty() {
		return k.total
	}
	i := sort.Search(len(k.samples), func(i int) bool { return k.samples[i].bound().Compare(b) >= 0 })
	if i == len(k.samples) {
		return k.total
	}

	return k.before[i]
}

// splitSamples returns how many row keys SplitKeys reads to cut the rows of
// parts into n ranges. Runs of like sizes are sampled at like quantiles, so
// a cut can be off by half a stride for every run: 64 samples per part and
// range hold that to about a percent of a range.
func splitSamples(n, parts int) int {
	return min(maxSplitSamples, 64*n*parts)
}

// maxSplitSamples bounds the keys SplitKeys reads and holds.
const maxSplitSamples = 1 << 18

// keySample is the key and timestamp of a row and the rows around it that it
// stands for.
type keySample struct {
	key     []byte
	time    int64
	rows    int32
	hasTime bool
}

func (s keySample) bound() Bound {
	return Bound{Key: s.key, Time: s.time, HasTime: s.hasTime}
}

func interpolateBlockTime(minT, maxT int64, row, rows int) int64 {
	if rows <= 1 || maxT <= minT {
		return minT
	}
	hi, lo := bits.Mul64(uint64(maxT)-uint64(minT), uint64(row))
	q, _ := bits.Div64(hi, lo, uint64(rows-1))

	return int64(uint64(minT) + q)
}

// sampledBlock is a block and where its samples begin: first numbers its
// first sample among those of its part, which lies offset rows into it.
type sampledBlock struct {
	p             *Part
	block         int
	first, offset int
}

// sampleRows returns the keys and timestamps of the rows at the middle of
// every stride rows of each part, each standing for the rows of its stride,
// reading the blocks across bounded workers; it reports false when a block
// cannot be read.
func sampleRows(ctx context.Context, parts []*Part, stride int, opts SampleOptions) ([]keySample, bool, error, error) {
	var work []sampledBlock
	for _, p := range parts {
		start := 0
		firstBlock, lastBlock := -1, -1
		for i := range p.firstKeys {
			rows, _, _ := p.BlockStats(i)
			j := (start - stride/2 + stride - 1) / stride
			if at := j*stride + stride/2; at < start+rows {
				work = append(work, sampledBlock{p: p, block: i, first: j, offset: at - start})
				if firstBlock < 0 {
					firstBlock = i
				}
				lastBlock = i
			}
			start += rows
		}
		// Only prefetch block directories when this part has dense sampled
		// blocks; sparse sampling across many parts avoids faulting untouched
		// directories.
		if firstBlock >= 0 && lastBlock-firstBlock+1 <= len(p.firstKeys)/2+4 && len(parts) <= 32 {
			p.AdviseDirs(firstBlock, lastBlock+1)
		}
	}
	out := make([][]keySample, len(work))
	var next atomic.Int64
	var failed atomic.Bool
	var cancelErr atomic.Pointer[error]
	var panics panicerr.Group
	var wg sync.WaitGroup
	workers := min(runtime.GOMAXPROCS(0), len(work))
	if opts.Workers > 0 && opts.Workers < workers {
		workers = opts.Workers
	}
	budget := opts.Budget
	var holds []mergeReservation
	if budget != nil {
		holds = make([]mergeReservation, workers)
		defer func() {
			for i := range holds {
				holds[i].release(holds[i].bytes)
			}
		}()
	}
	for worker := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer panics.Recover(func(error) { failed.Store(true) })
			var blk Block
			defer blk.Release()
			var keys BlockKeys
			var times vec.Column
			var ends []int
			var workspace int64
			var hold *mergeReservation
			if budget != nil {
				hold = &holds[worker]
				hold.budget = budget
			}
			grow := func(need int64) bool {
				if hold == nil || need <= workspace {
					return true
				}
				if !hold.take(need - workspace) {
					return false
				}
				workspace = need

				return true
			}
			sampleOne := func(w int) bool {
				if opts.Acquire != nil {
					release, aerr := opts.Acquire(ctx)
					if aerr != nil {
						cancelErr.CompareAndSwap(nil, &aerr)
						failed.Store(true)
						return false
					}
					defer release()
				} else if err := ctx.Err(); err != nil {
					cancelErr.CompareAndSwap(nil, &err)
					failed.Store(true)
					return false
				}
				sb := work[w]
				if sb.p.KeyRuns(sb.block, len(sb.p.sortKey)) == 1 {
					// Even a very long constant key already lives in the footer.
					rows, minT, maxT := sb.p.BlockStats(sb.block)
					e := sb.p.index[sb.block*indexEntrySize:]
					cols := int64(binary.LittleEndian.Uint32(e[44:])) / dirEntrySize
					need := int64(keys.Retained()+times.Retained()) + 160*max(cols, int64(cap(blk.cols))) + 48*int64(rows)
					haveTimes := false
					if grow(need) && sb.p.OpenBlock(sb.block, &blk) == nil {
						if ref, ok := blk.Column(0, vec.KindInt); ok && blk.Decode(ref, &times) == nil {
							haveTimes = true
						}
					}
					if !haveTimes && hold == nil {
						failed.Store(true)

						return false
					}
					samples := make([]keySample, (rows-sb.offset+stride-1)/stride)
					key := sb.p.firstKeys[sb.block]
					for i := range samples {
						row := sb.offset + i*stride
						t := interpolateBlockTime(minT, maxT, row, rows)
						if haveTimes {
							t = times.Int(row)
						}
						chunk := (sb.first + i) * stride
						samples[i] = keySample{
							key:     key,
							time:    t,
							rows:    int32(min(stride, int(sb.p.Rows)-chunk)),
							hasTime: true,
						}
					}
					out[w] = samples
					return true
				}
				if !keys.loadSample(sb, &blk, &times, hold, &workspace) {
					failed.Store(true)

					return false
				}
				var arena []byte
				if hold != nil {
					size := keys.sampleSize(sb.offset, stride)
					if !hold.take(size) {
						failed.Store(true)

						return false
					}
					arena = make([]byte, 0, size)
				}
				ends = ends[:0]
				for row := sb.offset; row < blk.Rows; row += stride {
					arena = keys.AppendKey(arena, row)
					ends = append(ends, len(arena))
				}
				samples := make([]keySample, len(ends))
				from := 0
				for k, end := range ends {
					row := sb.offset + k*stride
					chunk := (sb.first + k) * stride
					samples[k] = keySample{
						key:     arena[from:end:end],
						time:    times.Int(row),
						rows:    int32(min(stride, int(sb.p.Rows)-chunk)),
						hasTime: true,
					}
					from = end
				}
				out[w] = samples
				return true
			}
			for w := int(next.Add(1)) - 1; w < len(work) && !failed.Load(); w = int(next.Add(1)) - 1 {
				if !sampleOne(w) {
					return
				}
			}
		}()
	}
	wg.Wait()
	if failed.Load() {
		var cerr error
		if p := cancelErr.Load(); p != nil {
			cerr = *p
		}
		return nil, false, cerr, panics.Err()
	}

	return slices.Concat(out...), true, nil, nil
}

// loadSample covers the retained columns and a full decode of the next
// key and timestamps, including presence, codes, offsets and decoder scratch.
// A worker only requests more space when its high-water mark grows.
func (k *BlockKeys) loadSample(sb sampledBlock, b *Block, times *vec.Column, hold *mergeReservation, workspace *int64) bool {
	decode := func() bool {
		if k.Load(b) != nil {
			return false
		}
		ref, ok := b.Column(0, vec.KindInt)

		return ok && b.Decode(ref, times) == nil
	}
	if hold == nil {
		return sb.p.OpenBlock(sb.block, b) == nil && decode()
	}
	grow := func(need int64) bool {
		if need <= *workspace {
			return true
		}
		if !hold.take(need - *workspace) {
			return false
		}
		*workspace = need

		return true
	}
	// The directory bounds the number of ColumnRefs OpenBlock can grow.
	e := sb.p.index[sb.block*indexEntrySize:]
	cols := int64(binary.LittleEndian.Uint32(e[44:])) / dirEntrySize
	need := int64(k.Retained()+times.Retained()) + 160*max(cols, int64(cap(b.cols)))
	if !grow(need) || sb.p.OpenBlock(sb.block, b) != nil {
		return false
	}
	need += 48 * int64(b.Rows)
	for _, path := range b.part.sortKey {
		refs := b.Path(b.part.ids[path])
		for j := range refs {
			ref := &refs[j]
			if ref.bad || ref.Shared() || ref.SharedResidual() {
				return false
			}
			need += 16*int64(b.Rows) + 2*int64(b.dataSize(ref))
		}
	}

	return grow(need) && decode()
}

// sampleSize measures the encoded keys before allocating their shared
// arena. Escaped zeros count twice, including in repeated dictionary values.
func (k *BlockKeys) sampleSize(first, stride int) int64 {
	var size int64
	for row := first; row < k.rows; row += stride {
		for _, cols := range k.byPath {
			size++
			for _, j := range cols {
				c := &k.cols[j]
				if !c.IsValid(row) {
					continue
				}
				switch c.Kind {
				case vec.KindInt, vec.KindFloat:
					size += 8
				case vec.KindBool:
					size++
				case vec.KindString, vec.KindVariant:
					value := c.Bytes(row)
					size += int64(len(value) + bytes.Count(value, []byte{0}) + 2)
				}
				break
			}
		}
	}

	return size
}

// AppendRowKey appends the encoded sort key of a row of b.
func AppendRowKey(dst []byte, b *shred.Batch, key []string, row int) []byte {
	for _, path := range key {
		found := false
		for kind := vec.KindNull; kind <= vec.KindVariant && !found; kind++ {
			c := b.Lookup(path, kind)
			if c == nil || c.Count == 0 {
				continue
			}
			if i, ok := c.ValueAt(row); ok {
				dst = appendKeyValue(dst, c, i)
				found = true
			}
		}
		if !found {
			dst = append(dst, 0)
		}
	}

	return dst
}

// appendEdgeKey appends the encoded sort key of the first row of b, or of
// its last row.
func appendEdgeKey(dst []byte, b *shred.Batch, key []string, last bool) []byte {
	for _, path := range key {
		found := false
		for kind := vec.KindNull; kind <= vec.KindVariant && !found; kind++ {
			c := b.Lookup(path, kind)
			if c == nil || c.Count == 0 {
				continue
			}
			value, row := 0, 0
			if last {
				value, row = c.Count-1, b.Rows-1
			}
			if c.Row(value) == row {
				dst = appendKeyValue(dst, c, value)
				found = true
			}
		}
		if !found {
			dst = append(dst, 0)
		}
	}

	return dst
}

// KeyRange returns the encoded sort keys of the first and the last row of
// an ordered part, and nil for a part that is unordered or empty.
func (p *Part) KeyRange() (first, last []byte) {
	if len(p.firstKeys) == 0 {
		return nil, nil
	}

	return p.firstKeys[0], p.lastKey
}

// BlocksWithKeyPrefix returns the range of blocks, first to end, that can
// hold rows whose encoded sort key starts with prefix; a part that is not
// ordered returns all of its blocks.
func (p *Part) BlocksWithKeyPrefix(prefix []byte) (first, end int) {
	n := p.NumBlocks()
	if len(p.firstKeys) != n {
		return 0, n
	}
	// The block before the first one starting at or after the prefix can
	// end with matching rows.
	first = sort.Search(n, func(i int) bool { return bytes.Compare(p.firstKeys[i], prefix) >= 0 })
	if first > 0 {
		first--
	}
	end = sort.Search(n, func(i int) bool {
		k := p.firstKeys[i]

		return bytes.Compare(k, prefix) > 0 && !bytes.HasPrefix(k, prefix)
	})

	return first, max(first, end)
}

// FirstKey returns the encoded sort key of the first row of block i of an
// ordered part.
func (p *Part) FirstKey(i int) []byte { return p.firstKeys[i] }

// keyColumnSize returns the length of the first column of an encoded sort
// key.
func keyColumnSize(key []byte) int {
	switch vec.Kind(key[0]) {
	case vec.KindBool:
		return min(2, len(key))
	case vec.KindInt, vec.KindFloat:
		return min(9, len(key))
	case vec.KindString, vec.KindVariant:
		for i := 1; i+1 < len(key); i++ {
			if key[i] != 0 {
				continue
			}
			if key[i+1] == 0 {
				return i + 2
			}
			i++
		}

		return len(key)
	}

	return 1
}

// SharedKeyColumns returns how many leading columns two encoded sort keys
// have in common.
func SharedKeyColumns(a, b []byte) int {
	n := 0
	for len(a) > 0 {
		size := keyColumnSize(a)
		if size > len(b) || !bytes.Equal(a[:size], b[:size]) {
			break
		}
		a, b = a[size:], b[size:]
		n++
	}

	return n
}

// KeyPrefix returns the first columns columns of an encoded sort key.
func KeyPrefix(key []byte, columns int) []byte {
	end := 0
	for ; columns > 0 && end < len(key); columns-- {
		end += keyColumnSize(key[end:])
	}

	return key[:end]
}

// columnsWithin returns how many leading columns of key end in its first n
// bytes.
func columnsWithin(key []byte, n int) int {
	columns, end := 0, 0
	for end < len(key) {
		if end += keyColumnSize(key[end:]); end > n {
			break
		}
		columns++
	}

	return columns
}

// KeyKind returns the kind of the value an encoded sort key holds at column,
// zero when it holds none.
func KeyKind(key []byte, column int) vec.Kind {
	key = key[len(KeyPrefix(key, column)):]
	if len(key) == 0 {
		return 0
	}

	return vec.Kind(key[0])
}

// KeyString appends to dst the string that an encoded sort key holds at
// column, and reports false when the key holds no string there.
func KeyString(dst, key []byte, column int) ([]byte, bool) {
	return KeyBytes(dst, key, column, vec.KindString)
}

// KeyBytes appends to dst the bytes of a KindString or KindVariant value that
// an encoded sort key holds at column, and reports false when the key does not
// hold that kind there.
func KeyBytes(dst, key []byte, column int, kind vec.Kind) ([]byte, bool) {
	key = key[len(KeyPrefix(key, column)):]
	if len(key) == 0 || vec.Kind(key[0]) != kind {
		return dst, false
	}
	size := keyColumnSize(key)
	if size < 3 {
		return dst, false
	}
	body := key[1 : size-2]
	for {
		i := bytes.IndexByte(body, 0)
		if i < 0 {
			return append(dst, body...), true
		}
		// 0x00 0xFF stands for a zero byte.
		dst = append(dst, body[:i+1]...)
		body = body[i+2:]
	}
}

// KeyInt returns the int64 value an encoded sort key holds at column.
func KeyInt(key []byte, column int) (int64, bool) {
	key = key[len(KeyPrefix(key, column)):]
	if len(key) < 9 || vec.Kind(key[0]) != vec.KindInt {
		return 0, false
	}

	return int64(binary.BigEndian.Uint64(key[1:9]) ^ (1 << 63)), true
}

// KeyBool returns the bool value an encoded sort key holds at column.
func KeyBool(key []byte, column int) (bool, bool) {
	key = key[len(KeyPrefix(key, column)):]
	if len(key) < 2 || vec.Kind(key[0]) != vec.KindBool {
		return false, false
	}

	return key[1] != 0, true
}

// startsRun reports whether the part's index proves that no row before
// block i has a key starting with the first n bytes of the block's first
// key.
func (p *Part) startsRun(i, n int) bool {
	return i == 0 || (len(p.keyStats) != 0 && p.KeyShared(i) < columnsWithin(p.firstKeys[i], n))
}

// BlockBelowKey reports whether the part's index proves that every row of
// block i has an encoded sort key below key.
func (p *Part) BlockBelowKey(i int, key []byte) bool {
	if i+1 == len(p.firstKeys) {
		return bytes.Compare(p.lastKey, key) < 0
	}
	next := p.firstKeys[i+1]
	if bytes.Compare(next, key) < 0 {
		return true
	}
	// Rows before a block that starts with key are below key unless they
	// share every column of key with the block's first row.
	return bytes.HasPrefix(next, key) && len(p.keyStats) != 0 && p.KeyShared(i+1) < columnsWithin(next, len(key))
}

// BlocksInKeyRange returns the range of blocks, first to end, of an ordered
// part that can hold rows whose encoded sort key is at least lo and below hi.
func (p *Part) BlocksInKeyRange(lo, hi []byte) (first, end int) {
	n := len(p.firstKeys)
	if n == 0 || bytes.Compare(p.lastKey, lo) < 0 {
		return 0, 0
	}
	// The block before the first one starting at or after lo can end with
	// rows of the range, unless the index proves that it does not.
	first = sort.Search(n, func(i int) bool { return bytes.Compare(p.firstKeys[i], lo) >= 0 })
	if first > 0 && (first == n || !bytes.HasPrefix(p.firstKeys[first], lo) || !p.startsRun(first, len(lo))) {
		first--
	}
	end = sort.Search(n, func(i int) bool { return bytes.Compare(p.firstKeys[i], hi) >= 0 })

	return first, max(first, end)
}

// SplitKeysWithPrefix returns up to n-1 ascending encoded sort keys starting
// with prefix that cut the rows of ordered parts holding that prefix into
// ranges of similar size. The keys hold columns key columns, so that rows
// equal in those columns stay in one range.
func SplitKeysWithPrefix(srcs []*Part, n int, prefix []byte, columns int) [][]byte {
	return SplitKeysWithPrefixContext(context.Background(), srcs, n, prefix, columns)
}

// SplitKeysWithPrefixContext is SplitKeysWithPrefix but returns nil on cancellation.
func SplitKeysWithPrefixContext(ctx context.Context, srcs []*Part, n int, prefix []byte, columns int) [][]byte {
	type blockKey struct {
		key  []byte
		rows int
	}
	var blocks []blockKey
	total := 0
	for _, p := range srcs {
		if len(p.firstKeys) == 0 {
			continue
		}
		first, end := p.BlocksWithKeyPrefix(prefix)
		for i := first; i < end; i++ {
			if i&255 == 0 && ctx.Err() != nil {
				return nil
			}
			rows, _, _ := p.BlockStats(i)
			blocks = append(blocks, blockKey{key: KeyPrefix(p.firstKeys[i], columns), rows: rows})
			total += rows
		}
	}
	if querysort.Sort(ctx, blocks, func(a, b blockKey) int { return bytes.Compare(a.key, b.key) }) != nil {
		return nil
	}
	var cuts [][]byte
	seen := 0
	for i, b := range blocks {
		if i&1023 == 0 && ctx.Err() != nil {
			return nil
		}
		if len(cuts) == n-1 {
			break
		}
		if next := (len(cuts) + 1) * total / n; seen >= next && bytes.HasPrefix(b.key, prefix) &&
			(len(cuts) == 0 || bytes.Compare(b.key, cuts[len(cuts)-1]) > 0) {
			cuts = append(cuts, b.key)
		}
		seen += b.rows
	}

	return cuts
}

// BlockKeys holds the decoded sort key columns of one block of an ordered
// part.
type BlockKeys struct {
	cols []vec.Column
	// byPath lists, for each sort key path, the columns holding it, one per
	// value kind.
	byPath [][]int
	rows   int
}

// Load decodes the sort key columns of b.
func (k *BlockKeys) Load(b *Block) error {
	key := b.part.sortKey
	for len(k.byPath) < len(key) {
		k.byPath = append(k.byPath, nil)
	}
	k.byPath = k.byPath[:len(key)]
	k.rows = b.Rows
	n := 0
	for i, path := range key {
		k.byPath[i] = k.byPath[i][:0]
		refs := b.Path(b.part.ids[path])
		for j := range refs {
			if n == len(k.cols) {
				k.cols = append(k.cols, vec.Column{})
			}
			if err := b.Decode(&refs[j], &k.cols[n]); err != nil {
				return err
			}
			k.byPath[i] = append(k.byPath[i], n)
			n++
		}
	}

	return nil
}

// Column returns the column holding values of kind at sort key path i, valid
// until the next Load, or nil when the block has none.
func (k *BlockKeys) Column(i int, kind vec.Kind) *vec.Column {
	for _, j := range k.byPath[i] {
		if k.cols[j].Kind == kind {
			return &k.cols[j]
		}
	}

	return nil
}

// AppendKey appends the encoded sort key of row.
func (k *BlockKeys) AppendKey(dst []byte, row int) []byte {
	for _, cols := range k.byPath {
		var c *vec.Column
		for _, j := range cols {
			if k.cols[j].IsValid(row) {
				c = &k.cols[j]

				break
			}
		}
		dst = appendDecodedKey(dst, c, row)
	}

	return dst
}

// Search returns the first row whose encoded sort key is not below bound,
// building keys in scratch so that goroutines can search one block at once.
func (k *BlockKeys) Search(bound []byte, scratch *[]byte) int {
	buf := *scratch
	row := sort.Search(k.rows, func(row int) bool {
		buf = k.AppendKey(buf[:0], row)

		return bytes.Compare(buf, bound) >= 0
	})
	*scratch = buf

	return row
}

// Retained returns the bytes of the buffers kept for reuse.
func (k *BlockKeys) Retained() int {
	n := 0
	for i := range k.cols {
		n += k.cols[i].Retained()
	}

	return n
}
