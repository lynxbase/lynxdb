package objstore

import (
	"cmp"
	"context"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

const (
	// MetaBlockSize is the 64 KiB cache alignment granularity for ClassMetadata and ClassIndex.
	MetaBlockSize = 64 << 10

	// DataBlockSize is the 256 KiB cache alignment granularity for ClassColumnar and ClassTextBlob.
	DataBlockSize = 256 << 10

	// DefaultMaxRangeBytes is the default 8 MiB ceiling on a single coalesced range GET.
	DefaultMaxRangeBytes = 8 << 20

	// DefaultMaxHoleRatio caps bridged read-hole bytes at 50% of a coalesced span.
	DefaultMaxHoleRatio = 0.50

	stackCoalesceCap = 128
)

// BlockSize returns the cache block alignment size in bytes for c.
func (c PriorityClass) BlockSize() int64 {
	switch c {
	case ClassMetadata, ClassIndex:
		return MetaBlockSize
	default:
		return DataBlockSize
	}
}

// CoalescePolicy parameterizes read-hole range merging for an object-store fetch batch.
type CoalescePolicy struct {
	MaxGapBytes   int64   // 128 KiB (Metadata/Index), 256 KiB (Columnar/TextBlob)
	MaxRangeBytes int64   // 8 MiB default
	MaxHoleRatio  float64 // 0.50: refuse merge if (curHoles + gap) / mergedLen > MaxHoleRatio
}

// DefaultCoalescePolicy returns the default CoalescePolicy for class.
func DefaultCoalescePolicy(class PriorityClass) CoalescePolicy {
	return CoalescePolicy{
		MaxGapBytes:   class.CoalesceGapBytes(),
		MaxRangeBytes: DefaultMaxRangeBytes,
		MaxHoleRatio:  DefaultMaxHoleRatio,
	}
}

// CoalescedItem maps one caller-requested ByteRange onto its slice inside a CoalescedSpan.
type CoalescedItem struct {
	CallerIdx int   // Original index in caller's ranges slice
	RelOffset int64 // Offset inside the coalesced span buffer
	Length    int64 // Requested byte length
}

// CoalescedSpan describes a single merged object-store GET range and the caller
// items satisfied from its payload buffer.
type CoalescedSpan struct {
	Range     ByteRange
	HoleBytes int64
	Items     []CoalescedItem
}

// CoalesceScratch holds reusable fixed-capacity scratch buffers for zero-allocation
// CoalesceRangesInto calls up to 128 input ranges (one full LXPT v1 filter group).
type CoalesceScratch struct {
	Spans [stackCoalesceCap]CoalescedSpan
	Items [stackCoalesceCap]CoalescedItem
}

// SnapToBlocks aligns raw ranges to the PriorityClass block size (clamped to
// objectSize), splits multi-block spans into individual cache blocks, sorts by
// offset, and deduplicates identical aligned blocks before cache lookup.
func SnapToBlocks(ranges []ByteRange, objectSize int64, class PriorityClass, dst []ByteRange) []ByteRange {
	out := dst[:0]
	if len(ranges) == 0 || objectSize <= 0 {
		return out
	}

	blockSize := class.BlockSize()
	mask := blockSize - 1
	sorted := true
	lastEmittedOff := int64(-1)

	for _, r := range ranges {
		if r.Offset < 0 || r.Length <= 0 || r.Offset >= objectSize {
			continue
		}
		end := objectSize
		if r.Length < objectSize-r.Offset {
			end = r.Offset + r.Length
		}

		for off := r.Offset &^ mask; off < end; off += blockSize {
			if off == lastEmittedOff {
				continue
			}
			if off < lastEmittedOff {
				sorted = false
			}
			lastEmittedOff = off

			bLen := blockSize
			if rem := objectSize - off; rem < bLen {
				bLen = rem
			}
			out = append(out, ByteRange{Offset: off, Length: bLen})
		}
	}

	if !sorted && len(out) > 1 {
		sortByteRangesByOffset(out)
		prevOff := out[0].Offset
		w := 1
		for i := 1; i < len(out); i++ {
			cur := out[i]
			if cur.Offset != prevOff {
				prevOff = cur.Offset
				out[w] = cur
				w++
			}
		}
		out = out[:w]
	}

	return out
}

func sortByteRangesByOffset(ranges []ByteRange) {
	n := len(ranges)
	if n <= 32 {
		for i := 1; i < n; i++ {
			tmp := ranges[i]
			tmpOff := tmp.Offset
			j := i
			for j > 0 {
				prev := ranges[j-1]
				if prev.Offset <= tmpOff {
					break
				}
				ranges[j] = prev
				j--
			}
			ranges[j] = tmp
		}

		return
	}
	slices.SortFunc(ranges, func(a, b ByteRange) int {
		return cmp.Compare(a.Offset, b.Offset)
	})
}

// CoalesceRanges sorts missing aligned ranges and merges adjacent ranges obeying
// policy.MaxGapBytes, policy.MaxRangeBytes, and policy.MaxHoleRatio.
// Callers on allocation-free hot paths can pass caller scratch buffers via CoalesceRangesInto.
func CoalesceRanges(missing []ByteRange, policy CoalescePolicy) []CoalescedSpan {
	if len(missing) == 0 {
		return nil
	}
	dstSpans := make([]CoalescedSpan, 0, len(missing))
	dstItems := make([]CoalescedItem, 0, len(missing))

	return CoalesceRangesInto(missing, policy, dstSpans, dstItems)
}

// CoalesceRangesInto sorts missing aligned ranges on stack scratch space and
// writes merged spans and item mappings into dstSpans and dstItems (0 heap
// allocations for len(missing) <= 128 when dstSpans and dstItems have capacity >= len(missing)).
func CoalesceRangesInto(
	missing []ByteRange,
	policy CoalescePolicy,
	dstSpans []CoalescedSpan,
	dstItems []CoalescedItem,
) []CoalescedSpan {
	n := len(missing)
	if n == 0 {
		return dstSpans[:0]
	}

	// Fast path: check whether missing is already valid and sorted by (Offset, Length)
	// without allocating or zeroing a sort-order scratch buffer.
	prevOff := int64(-1)
	prevLen := int64(0)
	for i := range n {
		r := missing[i]
		if r.Offset < 0 || r.Length <= 0 || r.Offset > math.MaxInt64-r.Length ||
			r.Offset < prevOff || (r.Offset == prevOff && r.Length < prevLen) {
			return coalesceRangesUnsorted(missing, policy, dstSpans, dstItems)
		}
		prevOff = r.Offset
		prevLen = r.Length
	}

	maxGap := max(int64(0), policy.MaxGapBytes)
	maxRange := policy.MaxRangeBytes
	if maxRange <= 0 {
		maxRange = DefaultMaxRangeBytes
	}
	maxHoleRatio := max(0.0, policy.MaxHoleRatio)
	halfHole := maxHoleRatio == 0.5

	var items []CoalescedItem
	if cap(dstItems) >= n {
		items = dstItems[:n]
	} else {
		items = make([]CoalescedItem, n)
	}
	var spans []CoalescedSpan
	if cap(dstSpans) >= n {
		spans = dstSpans[:n]
	} else {
		spans = make([]CoalescedSpan, n)
	}

	_ = items[n-1]
	_ = spans[n-1]

	r0 := missing[0]
	curOff := r0.Offset
	curEnd := r0.Offset + r0.Length
	curHoles := int64(0)
	spanStart := 0
	sIdx := 0
	items[0] = CoalescedItem{
		CallerIdx: 0,
		RelOffset: 0,
		Length:    r0.Length,
	}

	for i := 1; i < n; i++ {
		next := missing[i]
		nextEnd := next.Offset + next.Length
		gap := max(int64(0), next.Offset-curEnd)
		mergedEnd := max(curEnd, nextEnd)
		mergedLen := mergedEnd - curOff
		mergedHoles := curHoles + gap

		if gap <= maxGap && mergedLen <= maxRange {
			var holeOK bool
			if halfHole {
				holeOK = mergedHoles*2 <= mergedLen
			} else {
				holeOK = float64(mergedHoles)/float64(mergedLen) <= maxHoleRatio
			}
			if holeOK {
				curEnd = mergedEnd
				curHoles = mergedHoles
				items[i] = CoalescedItem{
					CallerIdx: i,
					RelOffset: next.Offset - curOff,
					Length:    next.Length,
				}

				continue
			}
		}

		spans[sIdx] = CoalescedSpan{
			Range:     ByteRange{Offset: curOff, Length: curEnd - curOff},
			HoleBytes: curHoles,
			Items:     items[spanStart:i:i],
		}
		sIdx++
		spanStart = i
		curOff = next.Offset
		curEnd = nextEnd
		curHoles = 0
		items[i] = CoalescedItem{
			CallerIdx: i,
			RelOffset: 0,
			Length:    next.Length,
		}
	}

	spans[sIdx] = CoalescedSpan{
		Range:     ByteRange{Offset: curOff, Length: curEnd - curOff},
		HoleBytes: curHoles,
		Items:     items[spanStart:n:n],
	}
	sIdx++

	return spans[:sIdx]
}

type rangeOrderItem struct {
	origIdx int
	r       ByteRange
}

func coalesceRangesUnsorted(
	missing []ByteRange,
	policy CoalescePolicy,
	dstSpans []CoalescedSpan,
	dstItems []CoalescedItem,
) []CoalescedSpan {
	const unsortedStackCap = 128
	var stackOrder [unsortedStackCap]rangeOrderItem
	var order []rangeOrderItem
	if len(missing) <= len(stackOrder) {
		order = stackOrder[:len(missing)]
	} else {
		order = make([]rangeOrderItem, len(missing))
	}

	valid := 0
	for i, r := range missing {
		if r.Offset < 0 || r.Length <= 0 || r.Offset > math.MaxInt64-r.Length {
			continue
		}
		order[valid] = rangeOrderItem{origIdx: i, r: r}
		valid++
	}
	if valid == 0 {
		return dstSpans[:0]
	}
	order = order[:valid]
	sortRangeOrderItems(order)

	maxGap := max(int64(0), policy.MaxGapBytes)
	maxRange := policy.MaxRangeBytes
	if maxRange <= 0 {
		maxRange = DefaultMaxRangeBytes
	}
	maxHoleRatio := max(0.0, policy.MaxHoleRatio)
	halfHole := maxHoleRatio == 0.5

	var items []CoalescedItem
	if cap(dstItems) >= valid {
		items = dstItems[:valid]
	} else {
		items = make([]CoalescedItem, valid)
	}
	var spans []CoalescedSpan
	if cap(dstSpans) >= valid {
		spans = dstSpans[:valid]
	} else {
		spans = make([]CoalescedSpan, valid)
	}

	_ = items[valid-1]
	_ = spans[valid-1]

	first := order[0]
	curOff := first.r.Offset
	curEnd := first.r.Offset + first.r.Length
	curHoles := int64(0)
	spanStart := 0
	sIdx := 0
	items[0] = CoalescedItem{
		CallerIdx: first.origIdx,
		RelOffset: 0,
		Length:    first.r.Length,
	}

	for i := 1; i < valid; i++ {
		next := order[i]
		nextEnd := next.r.Offset + next.r.Length
		gap := max(int64(0), next.r.Offset-curEnd)
		mergedEnd := max(curEnd, nextEnd)
		mergedLen := mergedEnd - curOff
		mergedHoles := curHoles + gap

		if gap <= maxGap && mergedLen <= maxRange {
			var holeOK bool
			if halfHole {
				holeOK = mergedHoles*2 <= mergedLen
			} else {
				holeOK = float64(mergedHoles)/float64(mergedLen) <= maxHoleRatio
			}
			if holeOK {
				curEnd = mergedEnd
				curHoles = mergedHoles
				items[i] = CoalescedItem{
					CallerIdx: next.origIdx,
					RelOffset: next.r.Offset - curOff,
					Length:    next.r.Length,
				}

				continue
			}
		}

		spans[sIdx] = CoalescedSpan{
			Range:     ByteRange{Offset: curOff, Length: curEnd - curOff},
			HoleBytes: curHoles,
			Items:     items[spanStart:i:i],
		}
		sIdx++
		spanStart = i
		curOff = next.r.Offset
		curEnd = nextEnd
		curHoles = 0
		items[i] = CoalescedItem{
			CallerIdx: next.origIdx,
			RelOffset: 0,
			Length:    next.r.Length,
		}
	}

	spans[sIdx] = CoalescedSpan{
		Range:     ByteRange{Offset: curOff, Length: curEnd - curOff},
		HoleBytes: curHoles,
		Items:     items[spanStart:valid:valid],
	}
	sIdx++

	return spans[:sIdx]
}

var ciuraGaps = [...]int{301, 132, 57, 23, 10, 4, 1}

func sortRangeOrderItems(items []rangeOrderItem) {
	n := len(items)
	if n <= 32 {
		for i := 1; i < n; i++ {
			tmp := items[i]
			tmpOff := tmp.r.Offset
			j := i
			for j > 0 {
				prev := items[j-1]
				if prev.r.Offset < tmpOff || (prev.r.Offset == tmpOff && !rangeOrderTieLess(tmp, prev)) {
					break
				}
				items[j] = prev
				j--
			}
			items[j] = tmp
		}

		return
	}
	if n <= 512 {
		for _, gap := range ciuraGaps {
			if gap >= n {
				continue
			}
			for i := gap; i < n; i++ {
				tmp := items[i]
				tmpOff := tmp.r.Offset
				j := i
				for j >= gap {
					prev := items[j-gap]
					if prev.r.Offset < tmpOff || (prev.r.Offset == tmpOff && !rangeOrderTieLess(tmp, prev)) {
						break
					}
					items[j] = prev
					j -= gap
				}
				items[j] = tmp
			}
		}

		return
	}
	slices.SortFunc(items, func(a, b rangeOrderItem) int {
		if c := cmp.Compare(a.r.Offset, b.r.Offset); c != 0 {
			return c
		}
		if c := cmp.Compare(a.r.Length, b.r.Length); c != 0 {
			return c
		}

		return cmp.Compare(a.origIdx, b.origIdx)
	})
}

func rangeOrderTieLess(a, b rangeOrderItem) bool {
	if a.r.Length != b.r.Length {
		return a.r.Length < b.r.Length
	}

	return a.origIdx < b.origIdx
}

// ValidateRanges checks that every ByteRange in ranges has a non-negative Offset,
// positive Length, and non-overflowing end offset.
func ValidateRanges(ranges []ByteRange) error {
	for _, r := range ranges {
		if r.Offset < 0 || r.Length <= 0 || r.Offset > math.MaxInt64-r.Length || r.Length > int64(math.MaxInt) {
			return ErrInvalidRange
		}
	}

	return nil
}

// executeCoalescedRanges executes coalesced range reads against store using
// 4 KiB-aligned buffers from pool charged to mem.BudgetFrom(ctx).
func executeCoalescedRanges(
	ctx context.Context,
	store Store,
	pool *mem.AlignedPool,
	scratchPool *mem.Pool[CoalesceScratch],
	key string,
	ranges []ByteRange,
	opts GetOptions,
	policy CoalescePolicy,
	maxWorkers int,
	onRange func(idx int, data []byte) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(ranges) == 0 {
		return nil
	}
	if err := ValidateRanges(ranges); err != nil {
		return err
	}

	var (
		sc    *CoalesceScratch
		spans []CoalescedSpan
	)
	if len(ranges) <= stackCoalesceCap && scratchPool != nil {
		sc = scratchPool.Get()
		defer scratchPool.Put(sc)
		spans = CoalesceRangesInto(ranges, policy, sc.Spans[:0], sc.Items[:0])
	} else {
		spans = CoalesceRanges(ranges, policy)
	}
	if len(spans) == 0 {
		return nil
	}

	budget := mem.BudgetFrom(ctx)
	st := IOStatsFrom(ctx)
	hr, _ := store.(holeBytesRecorder)
	if len(spans) == 1 {
		sp := spans[0]
		abuf, err := pool.Get(ctx, int(sp.Range.Length), "objstore.coalesce")
		if err != nil {
			return budget.Check(err)
		}
		defer pool.Put(abuf)

		if _, err := store.GetRange(ctx, key, sp.Range, abuf.Bytes, opts); err != nil {
			return budget.Check(err)
		}
		st.AddCoalescedHoleBytes(sp.HoleBytes)
		if hr != nil {
			hr.recordCoalescedHoleBytes(opts.Class, sp.HoleBytes)
		}
		for _, it := range sp.Items {
			end := it.RelOffset + it.Length
			if err := onRange(it.CallerIdx, abuf.Bytes[it.RelOffset:end:end]); err != nil {
				return budget.Check(err)
			}
		}

		return nil
	}

	return executeCoalescedRangesParallel(
		ctx,
		store,
		pool,
		key,
		spans,
		opts,
		maxWorkers,
		st,
		budget,
		onRange,
	)
}

type holeBytesRecorder interface {
	recordCoalescedHoleBytes(class PriorityClass, bytes int64)
}

func executeCoalescedRangesParallel(
	ctx context.Context,
	store Store,
	pool *mem.AlignedPool,
	key string,
	spans []CoalescedSpan,
	opts GetOptions,
	maxWorkers int,
	st *IOStats,
	budget *mem.Budget,
	onRange func(idx int, data []byte) error,
) error {
	spanCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	if maxWorkers <= 0 {
		maxWorkers = 8
	}
	if ql := QueryLimiterFrom(ctx); ql != nil && ql.Cap() > 0 && ql.Cap() < maxWorkers {
		maxWorkers = ql.Cap()
	}
	workers := min(len(spans), maxWorkers)

	var (
		nextIdx  atomic.Int64
		cbMu     sync.Mutex
		firstErr error
		errOnce  sync.Once
		wg       sync.WaitGroup
	)
	setErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(spans) || spanCtx.Err() != nil {
					return
				}
				sp := spans[idx]
				abuf, err := pool.Get(spanCtx, int(sp.Range.Length), "objstore.coalesce")
				if err != nil {
					setErr(err)

					return
				}
				if _, err := store.GetRange(spanCtx, key, sp.Range, abuf.Bytes, opts); err != nil {
					pool.Put(abuf)
					setErr(err)

					return
				}
				st.AddCoalescedHoleBytes(sp.HoleBytes)
				if hr, ok := store.(holeBytesRecorder); ok {
					hr.recordCoalescedHoleBytes(opts.Class, sp.HoleBytes)
				}

				cbMu.Lock()
				var cbErr error
				for _, it := range sp.Items {
					if spanCtx.Err() != nil {
						break
					}
					end := it.RelOffset + it.Length
					if err := onRange(it.CallerIdx, abuf.Bytes[it.RelOffset:end:end]); err != nil {
						cbErr = err

						break
					}
				}
				cbMu.Unlock()
				pool.Put(abuf)

				if cbErr != nil {
					setErr(cbErr)

					return
				}
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return budget.Check(firstErr)
	}

	return nil
}
