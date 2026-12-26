package parquet

import (
	"context"
	"errors"
	"io"
	"math/bits"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/parquet-go"
	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
)

const (
	// defaultMaxPrefetchCap is 1.6 GiB (32 workers * 2 * ~25 MiB row groups).
	defaultMaxPrefetchCap int64 = 16 * (1 << 30) / 10
	// minDefaultPrefetchCap ensures at least one 32 MiB coalesced stripe + 1
	// lookahead stripe can proceed even on memory-constrained test VMs.
	minDefaultPrefetchCap int64 = 64 << 20
	maxIOConcurrency            = 64
)

// DefaultMaxPrefetchBytes returns min(1.6 GiB, EffectiveMemoryLimit() * 0.20).
func DefaultMaxPrefetchBytes() int64 {
	limit := mem.EffectiveMemoryLimit()
	if limit <= 0 {
		return defaultMaxPrefetchCap
	}
	twentyPct := limit / 5
	if twentyPct < minDefaultPrefetchCap {
		return minDefaultPrefetchCap
	}
	return min(defaultMaxPrefetchCap, twentyPct)
}

// PrefetchConfig configures double-buffered remote Parquet row-group prefetching.
type PrefetchConfig struct {
	// MaxPrefetchBytes caps total in-flight + queued compressed range buffers.
	// Zero defaults to min(1.6 GiB, GOMEMLIMIT * 0.20).
	MaxPrefetchBytes int64
	// MaxGapBytes merges adjacent column chunk ranges separated by at most this gap.
	// Zero defaults to 1 MiB.
	MaxGapBytes int64
	// MaxCoalescedBytes caps each coalesced GET range. Zero defaults to 32 MiB.
	MaxCoalescedBytes int64
	// WindowBytes sets the ring window size for oversized single column chunks.
	// Zero defaults to 16 MiB.
	WindowBytes int64
	// IOConcurrency bounds concurrent remote range GET goroutines.
	// Zero defaults to min(64, 2*Workers).
	IOConcurrency int
	// Budget optionally tracks prefetch reservations in an existing mem.Budget.
	// When nil, a standalone mem.Budget (without hard-error cancellation, since
	// PrefetchLimiter provides blocking backpressure) is created.
	Budget *mem.Budget
}

// PrefetchLimiter provides blocking memory backpressure backed by pkg/mem.Budget.
// When in-flight + queued stripes reach capBytes, I/O prefetch goroutines block
// until decode workers release completed row-group buffers or ctx is canceled.
type PrefetchLimiter struct {
	capBytes int64
	budget   *mem.Budget

	mu   sync.Mutex
	cond *sync.Cond
	used int64
	peak int64
}

// NewPrefetchLimiter creates a blocking memory limiter capped at capBytes and
// accounting exact live/peak bytes in budget (creating a standalone tracking
// Budget if budget is nil).
func NewPrefetchLimiter(capBytes int64, budget *mem.Budget) *PrefetchLimiter {
	if capBytes <= 0 {
		capBytes = DefaultMaxPrefetchBytes()
	}
	if budget == nil {
		// Limit=0 tracks Used/Peak without tripping LimitError; blocking
		// enforcement is performed by PrefetchLimiter.Acquire.
		budget = mem.NewBudget(0, nil)
	}
	l := &PrefetchLimiter{
		capBytes: capBytes,
		budget:   budget,
	}
	l.cond = sync.NewCond(&l.mu)
	return l
}

// Acquire blocks until bytes fit within capBytes (or nothing else is held, so a
// single large range still makes forward progress) and charges bytes to Budget.
func (l *PrefetchLimiter) Acquire(ctx context.Context, bytes int64) error {
	if l == nil || bytes <= 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() {
		l.mu.Lock()
		l.cond.Broadcast()
		l.mu.Unlock()
	})
	defer stop()

	l.mu.Lock()
	for l.used > 0 && l.used+bytes > l.capBytes {
		if err := ctx.Err(); err != nil {
			l.mu.Unlock()
			return err
		}
		l.cond.Wait()
	}
	if err := ctx.Err(); err != nil {
		l.mu.Unlock()
		return err
	}
	if err := l.budget.Reserve(bytes, "parquet_prefetch"); err != nil {
		l.mu.Unlock()
		return err
	}
	l.used += bytes
	if l.used > l.peak {
		l.peak = l.used
	}
	l.mu.Unlock()
	return nil
}

// Release returns bytes to the limiter and underlying Budget, waking blocked I/O workers.
func (l *PrefetchLimiter) Release(bytes int64) {
	if l == nil || bytes <= 0 {
		return
	}
	l.mu.Lock()
	if bytes > l.used {
		bytes = l.used
	}
	l.used -= bytes
	l.budget.Release(bytes)
	l.cond.Broadcast()
	l.mu.Unlock()
}

// Used returns the currently reserved prefetch bytes.
func (l *PrefetchLimiter) Used() int64 {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	u := l.used
	l.mu.Unlock()
	return u
}

// Peak returns the highest concurrent prefetch reservation observed.
func (l *PrefetchLimiter) Peak() int64 {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	p := l.peak
	l.mu.Unlock()
	return p
}

// stripeBufferPool pools power-of-two byte slices up to 32 MiB so coalesced
// row-group stripes avoid repeated large heap allocations and GC pressure.
type stripeBufferPool struct {
	// classes[k] holds *[]byte of capacity 1<<(k+minPoolShift), for 16 KiB .. 32 MiB.
	classes [12]sync.Pool
}

const (
	minPoolShift = 14 // 16 KiB
	maxPoolShift = 25 // 32 MiB
)

func (p *stripeBufferPool) classFor(n int) (idx int, capBytes int, ok bool) {
	if n <= 0 || n > (1<<maxPoolShift) {
		return 0, 0, false
	}
	if n <= (1 << minPoolShift) {
		return 0, 1 << minPoolShift, true
	}
	shift := bits.Len(uint(n - 1))
	if shift > maxPoolShift {
		return 0, 0, false
	}
	return shift - minPoolShift, 1 << shift, true
}

func (p *stripeBufferPool) get(n int) []byte {
	idx, capBytes, ok := p.classFor(n)
	if !ok {
		return make([]byte, n)
	}
	if v := p.classes[idx].Get(); v != nil {
		bp := v.(*[]byte)
		if cap(*bp) >= n {
			return (*bp)[:n]
		}
	}
	buf := make([]byte, n, capBytes)
	return buf
}

func (p *stripeBufferPool) put(buf []byte) {
	if cap(buf) == 0 {
		return
	}
	idx, capBytes, ok := p.classFor(cap(buf))
	if !ok || cap(buf) != capBytes {
		return
	}
	b := buf[:capBytes]
	p.classes[idx].Put(&b)
}

var sharedStripePool stripeBufferPool

// prefetchedRowGroup holds all coalesced buffers (and any oversized windowed
// readers) for one row group ready for zero-syscall decoding.
type prefetchedRowGroup struct {
	rgIndex         int
	compressedBytes int64
	reservedBytes   int64
	buffers         [][]byte
	readers         []io.ReaderAt // indexed by schema column
	closers         []io.Closer
}

func (p *prefetchedRowGroup) release(limiter *PrefetchLimiter, pool *stripeBufferPool) {
	for _, c := range p.closers {
		_ = c.Close()
	}
	p.closers = nil
	for _, b := range p.buffers {
		pool.put(b)
	}
	p.buffers = nil
	if p.reservedBytes > 0 {
		limiter.Release(p.reservedBytes)
		p.reservedBytes = 0
	}
}

// ReadRemote decodes row groups [opts.RGStart, opts.RGEnd) (or all row groups
// when RGEnd <= RGStart) of rf using double-buffered coalesced range prefetching
// bounded by pkg/mem.Budget, completely eliminating 4 KiB S3 ReadAt storms.
func ReadRemote(ctx context.Context, rf *RemoteFile, opts Options, sink Sink) (sum Summary, err error) {
	defer panicerr.Recover(&err)
	if rf == nil || rf.f == nil {
		return Summary{}, ErrUnreadable
	}
	// Apply per-call options (Workers, Since, At, RGStart, RGEnd, OnRowGroupDone, Prefetch)
	// while reusing the prepared schema/groups/leaves from OpenRemote.
	f := *rf.f
	f.opts = opts

	rowGroups := f.pf.RowGroups()
	totalRGs := len(rowGroups)
	rgStart, rgEnd := clampRGRange(opts.RGStart, opts.RGEnd, totalRGs)
	if rgStart >= rgEnd {
		return Summary{}, nil
	}
	sliceCount := rgEnd - rgStart

	workers := opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	workers = min(workers, sliceCount)

	var pcfg PrefetchConfig
	if opts.Prefetch != nil {
		pcfg = *opts.Prefetch
	}
	if pcfg.MaxPrefetchBytes <= 0 {
		pcfg.MaxPrefetchBytes = DefaultMaxPrefetchBytes()
	}
	if pcfg.MaxGapBytes <= 0 {
		pcfg.MaxGapBytes = DefaultRemoteMaxGapBytes
	}
	if pcfg.MaxCoalescedBytes <= 0 {
		pcfg.MaxCoalescedBytes = DefaultMaxCoalescedBytes
	}
	if pcfg.WindowBytes <= 0 {
		pcfg.WindowBytes = DefaultOversizedWindowBytes
	}
	ioWorkers := pcfg.IOConcurrency
	if ioWorkers <= 0 {
		ioWorkers = min(maxIOConcurrency, 2*workers)
	}
	ioWorkers = max(1, min(ioWorkers, sliceCount))

	limiter := NewPrefetchLimiter(pcfg.MaxPrefetchBytes, pcfg.Budget)
	wantedCols := f.wantedColumnIndices()
	metaRGs := f.pf.Metadata().RowGroups

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		mu            sync.Mutex
		failed        *RowGroupError
		failedStopped bool
		putErr        error
		panics        panicerr.Group
		filePanics    []error
		gathered      = map[string]bool{}
		folds         = make([]timestamp.Fold, len(f.schema.columns))
	)
	stop := func(error) { cancel() }
	fail := func(g int, err error) {
		cancel()
		mu.Lock()
		defer mu.Unlock()
		if se, ok := errors.AsType[sinkError](err); ok {
			if putErr == nil {
				putErr = se.err
			}
			return
		}
		rg := &RowGroupError{RowGroup: g, RowGroups: totalRGs, Err: err}
		if _, ok := errors.AsType[*panicerr.Error](err); ok {
			filePanics = append(filePanics, rg)
			return
		}
		stopped := errors.Is(err, context.Canceled)
		if failed == nil || !stopped && (failedStopped || g < failed.RowGroup) {
			failed, failedStopped = rg, stopped
		}
	}

	readyCh := make(chan *prefetchedRowGroup, min(sliceCount, max(workers*2, ioWorkers)))

	// Stage 1: P = min(64, 2*W) I/O goroutines fetch coalesced row-group stripes
	// ahead of decode workers, respecting PrefetchLimiter backpressure.
	var nextRG atomic.Int64
	nextRG.Store(int64(rgStart))

	var fetchWG sync.WaitGroup
	for range ioWorkers {
		fetchWG.Add(1)
		go func() {
			defer fetchWG.Done()
			defer panics.Recover(stop)
			for ctx.Err() == nil {
				g := int(nextRG.Add(1) - 1)
				if g >= rgEnd {
					return
				}
				prg, ferr := fetchRowGroup(ctx, rf.src, &f, rowGroups[g], &metaRGs[g], g, totalRGs, wantedCols, &pcfg, limiter)
				if ferr != nil {
					fail(g, ferr)
					return
				}
				select {
				case readyCh <- prg:
				case <-ctx.Done():
					prg.release(limiter, &sharedStripePool)
					return
				}
			}
		}()
	}

	go func() {
		fetchWG.Wait()
		close(readyCh)
	}()

	// Stage 2: W decode workers pull ready stripes, decode via PagesFrom,
	// shred into batches, and immediately release stripe memory + budget.
	var decodeWG sync.WaitGroup
	for range workers {
		decodeWG.Add(1)
		go func() {
			defer decodeWG.Done()
			defer panics.Recover(stop)
			w := newWorker(&f, sink)
			for prg := range readyCh {
				if ctx.Err() != nil {
					prg.release(limiter, &sharedStripePool)
					continue
				}
				prevRows, prevExpired := w.rows, w.expired
				rerr := w.rowGroupWithReaders(ctx, rowGroups[prg.rgIndex], prg.readers, &panics, stop)
				prg.release(limiter, &sharedStripePool)
				if rerr != nil {
					fail(prg.rgIndex, rerr)
					// Drain remaining stripes to avoid blocking/leaking fetchers.
					for rem := range readyCh {
						rem.release(limiter, &sharedStripePool)
					}
					break
				}
				if opts.OnRowGroupDone != nil {
					opts.OnRowGroupDone(prg.rgIndex, prg.compressedBytes, w.rows-prevRows, w.expired-prevExpired)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			sum.Rows += w.rows
			sum.Expired += w.expired
			for p := range w.gathered {
				gathered[p] = true
			}
			for i := range w.folds {
				folds[i] = folds[i].Intersect(w.folds[i])
			}
		}()
	}
	decodeWG.Wait()

	if err := errors.Join(append(filePanics, panics.Err())...); err != nil {
		return sum, err
	}
	for p := range gathered {
		sum.Gathered = append(sum.Gathered, p)
	}
	sort.Strings(sum.Gathered)
	for _, leaf := range f.leaves {
		if unit, ok := leaf.conv.timeUnit(); ok && folds[leaf.column].Supports(unit) {
			sum.Folded = append(sum.Folded, leaf.path)
		}
	}
	sort.Strings(sum.Folded)
	switch {
	case putErr != nil:
		return sum, putErr
	case failed != nil:
		return sum, failed
	}
	return sum, nil
}

func fetchRowGroup(
	ctx context.Context,
	src RangeSource,
	f *file,
	rg parquet.RowGroup,
	rgMeta *format.RowGroup,
	rgIndex, rgTotal int,
	wantedCols []int,
	pcfg *PrefetchConfig,
	limiter *PrefetchLimiter,
) (*prefetchedRowGroup, error) {
	plan := PlanRowGroupColumns(rgMeta, wantedCols, pcfg.MaxGapBytes, pcfg.MaxCoalescedBytes)
	prg := &prefetchedRowGroup{
		rgIndex:         rgIndex,
		compressedBytes: plan.CompressedBytes,
		readers:         make([]io.ReaderAt, len(f.schema.columns)),
	}
	cleanup := func() {
		prg.release(limiter, &sharedStripePool)
	}

	// Reserve exact coalesced bytes up front so PrefetchLimiter enforces strict
	// backpressure before issuing network GETs.
	var totalCoalesced int64
	for i := range plan.Coalesced {
		totalCoalesced += plan.Coalesced[i].Length()
	}
	if totalCoalesced > 0 {
		if err := limiter.Acquire(ctx, totalCoalesced); err != nil {
			return nil, err
		}
		prg.reservedBytes = totalCoalesced
		prg.buffers = make([][]byte, 0, len(plan.Coalesced))
	}

	// Fetch coalesced ranges. Back all rangeSliceReaderAt structs in one slice
	// to avoid per-range heap allocations.
	sliceReaders := make([]rangeSliceReaderAt, len(plan.Coalesced))
	for i := range plan.Coalesced {
		cr := &plan.Coalesced[i]
		length := cr.Length()
		buf := sharedStripePool.get(int(length))
		n, err := src.FetchRange(ctx, cr.Start, buf)
		if err != nil {
			sharedStripePool.put(buf)
			cleanup()
			return nil, &RangeError{
				URI:       src.URI(),
				RowGroup:  rgIndex,
				RowGroups: rgTotal,
				Offset:    cr.Start,
				Length:    length,
				Status:    statusCodeOf(err),
				Err:       err,
			}
		}
		buf = buf[:n]
		prg.buffers = append(prg.buffers, buf)
		sliceReaders[i] = rangeSliceReaderAt{base: cr.Start, buf: buf}
		ra := &sliceReaders[i]
		for _, colIdx := range cr.Columns {
			prg.readers[colIdx] = ra
		}
	}

	// Wire oversized column chunks (> MaxCoalescedBytes) to bounded 2-slot
	// WindowedReaderAt rings.
	if len(plan.Oversized) > 0 {
		chunks := rg.ColumnChunks()
		for i := range plan.Oversized {
			sp := plan.Oversized[i]
			var fcc *parquet.FileColumnChunk
			if sp.Column < len(chunks) {
				fcc, _ = chunks[sp.Column].(*parquet.FileColumnChunk)
			}
			wr := newWindowedReaderAt(ctx, src, rgIndex, rgTotal, sp, pcfg.WindowBytes, limiter, &sharedStripePool, fcc)
			prg.readers[sp.Column] = wr
			prg.closers = append(prg.closers, wr)
		}
	}

	return prg, nil
}

func clampRGRange(start, end, total int) (int, int) {
	if start < 0 {
		start = 0
	}
	if end <= 0 || end > total {
		end = total
	}
	if start > total {
		start = total
	}
	return start, end
}
