package parquet

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"

	"github.com/lynxbase/parquet-go"
	"github.com/lynxbase/parquet-go/format"
)

const (
	// DefaultTailHintBytes is the initial speculative tail GET size (128 KiB)
	// for single-GET Parquet footer opens.
	DefaultTailHintBytes int64 = 128 << 10
	// MaxTailHintBytes caps adaptive EWMA footer hints at 2 MiB.
	MaxTailHintBytes int64 = 2 << 20
	// DefaultRemoteMaxGapBytes merges remote column chunk spans separated by up
	// to 1 MiB so wide row groups coalesce into a handful of large GETs.
	DefaultRemoteMaxGapBytes int64 = 1 << 20
	// DefaultLocalMaxGapBytes merges local disk spans separated by up to 64 KiB.
	DefaultLocalMaxGapBytes int64 = 64 << 10
	// DefaultMaxCoalescedBytes caps each coalesced GET stripe at 32 MiB.
	DefaultMaxCoalescedBytes int64 = 32 << 20
	// DefaultOversizedWindowBytes is the streaming ring window size (16 MiB)
	// used for individual column chunks larger than MaxCoalescedBytes.
	DefaultOversizedWindowBytes int64 = 16 << 20
	// remoteReadBufferSize keeps parquet-go's per-column bufio.Reader modest
	// when reading from in-memory rangeSliceReaderAt buffers (zero syscalls).
	remoteReadBufferSize = 64 << 10
	// localReadBufferSize uses 1 MiB sequential pread buffers for local *os.File.
	localReadBufferSize = 1 << 20
)

// RangeSource fetches byte ranges of an immutable remote object pinned by ETag.
// Implementations enforce If-Match on every range GET and perform per-range
// retries on transient errors.
type RangeSource interface {
	// FetchRange reads exactly len(dst) bytes starting at off into dst.
	FetchRange(ctx context.Context, off int64, dst []byte) (int, error)
	// FetchTail fetches up to maxBytes from the end of the object in a single
	// GET (suffix range when size is unknown, or [max(0,size-maxBytes), size)
	// when known), returning the tail bytes, total object size, and pinned ETag.
	FetchTail(ctx context.Context, maxBytes int64) (tail []byte, totalSize int64, etag string, err error)
	// Size returns the known total object size in bytes, or -1 if unknown.
	Size() int64
	// ETag returns the pinned ETag, or empty if not yet discovered.
	ETag() string
	// URI returns the source URI for error reporting.
	URI() string
}

// RangeError reports a failed ranged read with exact file, row group, byte
// offset, length, and HTTP status context.
type RangeError struct {
	URI       string
	RowGroup  int
	RowGroups int
	Offset    int64
	Length    int64
	Status    int
	Err       error
}

func (e *RangeError) Error() string {
	if e.RowGroup >= 0 && e.RowGroups > 0 {
		if e.Status > 0 {
			return fmt.Sprintf("parquet %s row group %d of %d range [%d,+%d) status %d: %v",
				e.URI, e.RowGroup, e.RowGroups, e.Offset, e.Length, e.Status, e.Err)
		}
		return fmt.Sprintf("parquet %s row group %d of %d range [%d,+%d): %v",
			e.URI, e.RowGroup, e.RowGroups, e.Offset, e.Length, e.Err)
	}
	if e.Status > 0 {
		return fmt.Sprintf("parquet %s range [%d,+%d) status %d: %v",
			e.URI, e.Offset, e.Length, e.Status, e.Err)
	}
	return fmt.Sprintf("parquet %s range [%d,+%d): %v",
		e.URI, e.Offset, e.Length, e.Err)
}

func (e *RangeError) Unwrap() error { return e.Err }

// HTTPStatusCoder may be implemented by transport errors to expose their HTTP
// status code to RangeError diagnostics.
type HTTPStatusCoder interface {
	HTTPStatusCode() int
}

func statusCodeOf(err error) int {
	var sc HTTPStatusCoder
	if errors.As(err, &sc) {
		return sc.HTTPStatusCode()
	}
	return 0
}

// FooterHintTracker maintains an adaptive EWMA of observed Parquet footer sizes
// per prefix (clamped to [128 KiB, 2 MiB]) so subsequent files in the same
// prefix open in 1 GET even when footers exceed 128 KiB.
type FooterHintTracker struct {
	mu    sync.RWMutex
	hints map[string]int64
}

// NewFooterHintTracker creates a FooterHintTracker.
func NewFooterHintTracker() *FooterHintTracker {
	return &FooterHintTracker{hints: make(map[string]int64)}
}

// Hint returns the speculative tail fetch size for prefix.
func (t *FooterHintTracker) Hint(prefix string) int64 {
	if t == nil {
		return DefaultTailHintBytes
	}
	t.mu.RLock()
	h := t.hints[prefix]
	t.mu.RUnlock()
	if h < DefaultTailHintBytes {
		return DefaultTailHintBytes
	}
	if h > MaxTailHintBytes {
		return MaxTailHintBytes
	}
	return h
}

// Observe updates the EWMA footer hint for prefix with footerBytes (including
// the 8-byte trailer), adding 25% headroom so minor footer variance stays 1-GET.
func (t *FooterHintTracker) Observe(prefix string, footerBytes int64) {
	if t == nil || footerBytes <= 0 {
		return
	}
	target := footerBytes + footerBytes/4
	if target < DefaultTailHintBytes {
		target = DefaultTailHintBytes
	}
	if target > MaxTailHintBytes {
		target = MaxTailHintBytes
	}
	t.mu.Lock()
	prev := t.hints[prefix]
	if prev == 0 {
		t.hints[prefix] = target
	} else {
		// EWMA alpha = 0.25 with fast upward jump on undershoot.
		if target > prev {
			t.hints[prefix] = target
		} else {
			t.hints[prefix] = prev - prev/4 + target/4
		}
	}
	t.mu.Unlock()
}

// footerOnlyReaderAt serves only the Parquet footer bytes [base, base+len(buf))
// from RAM and returns an explicit error on any out-of-range ReadAt, proving
// parquet.OpenFile never falls back to uncoalesced 4 KiB remote reads.
type footerOnlyReaderAt struct {
	base int64
	buf  []byte
}

func (r *footerOnlyReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < r.base || off > r.base+int64(len(r.buf)) {
		return 0, fmt.Errorf("%w: unexpected footer ReadAt offset %d outside [%d,%d)",
			ErrUnreadable, off, r.base, r.base+int64(len(r.buf)))
	}
	rel := off - r.base
	n := copy(p, r.buf[rel:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// rangeSliceReaderAt is a zero-syscall, zero-mutex io.ReaderAt backed by a
// single coalesced byte slice spanning [base, base+len(buf)).
type rangeSliceReaderAt struct {
	base int64
	buf  []byte
}

func (r *rangeSliceReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < r.base {
		return 0, io.ErrUnexpectedEOF
	}
	rel := uint64(off - r.base)
	if rel >= uint64(len(r.buf)) {
		return 0, io.EOF
	}
	n := copy(p, r.buf[rel:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// RemoteFile is a Parquet file whose footer has been opened in 1-2 ranged GETs
// over a RangeSource. It can be read whole or in deterministic row-group slices
// [RGStart, RGEnd) without re-fetching the footer.
type RemoteFile struct {
	src       RangeSource
	f         *file
	size      int64
	etag      string
	footerLen int64
}

// NumRowGroups returns the number of row groups in the file.
func (rf *RemoteFile) NumRowGroups() int {
	if rf == nil || rf.f == nil {
		return 0
	}
	return len(rf.f.pf.RowGroups())
}

// Size returns the total object size in bytes discovered during OpenRemote.
func (rf *RemoteFile) Size() int64 { return rf.size }

// ETag returns the pinned ETag discovered during OpenRemote.
func (rf *RemoteFile) ETag() string { return rf.etag }

// FooterBytes returns the wire byte length of the Parquet footer plus its 8-byte trailer.
func (rf *RemoteFile) FooterBytes() int64 { return rf.footerLen }

// OpenRemote opens a Parquet file from src using 1 speculative tail GET
// (default 128 KiB, or 2 GETs worst case if the footer exceeds tailHintBytes),
// with zero HEAD requests and zero out-of-range ReadAt calls.
func OpenRemote(ctx context.Context, src RangeSource, tailHintBytes int64, opts Options) (rf *RemoteFile, err error) {
	defer func() {
		if p := recover(); p != nil {
			rf, err = nil, fmt.Errorf("%w: %w", ErrUnreadable, panicerrNew(p))
		}
	}()
	if tailHintBytes <= 0 {
		tailHintBytes = DefaultTailHintBytes
	}
	if knownSize := src.Size(); knownSize > 0 && tailHintBytes > knownSize {
		tailHintBytes = knownSize
	}

	tail, totalSize, etag, err := src.FetchTail(ctx, tailHintBytes)
	if err != nil {
		return nil, &RangeError{
			URI:    src.URI(),
			Offset: max(int64(0), src.Size()-tailHintBytes),
			Length: tailHintBytes,
			Status: statusCodeOf(err),
			Err:    err,
		}
	}
	if totalSize < 8 || len(tail) < 8 {
		return nil, fmt.Errorf("%w: file %s too small (%d bytes)", ErrUnreadable, src.URI(), totalSize)
	}
	if string(tail[len(tail)-4:]) != Magic {
		return nil, fmt.Errorf("%w: file %s missing trailing PAR1 magic", ErrUnreadable, src.URI())
	}
	footerSize := int64(binary.LittleEndian.Uint32(tail[len(tail)-8 : len(tail)-4]))
	totalFooter := footerSize + 8
	if footerSize <= 0 || totalFooter > totalSize {
		return nil, fmt.Errorf("%w: file %s invalid footer length %d for size %d",
			ErrUnreadable, src.URI(), footerSize, totalSize)
	}

	footerStart := totalSize - totalFooter
	var footerBuf []byte
	if int64(len(tail)) >= totalFooter {
		footerBuf = tail[int64(len(tail))-totalFooter:]
	} else {
		// Worst-case 2nd GET for the missing footer prefix.
		missing := totalFooter - int64(len(tail))
		footerBuf = make([]byte, totalFooter)
		copy(footerBuf[missing:], tail)
		if _, err := src.FetchRange(ctx, footerStart, footerBuf[:missing]); err != nil {
			return nil, &RangeError{
				URI:    src.URI(),
				Offset: footerStart,
				Length: missing,
				Status: statusCodeOf(err),
				Err:    err,
			}
		}
	}

	fr := &footerOnlyReaderAt{base: footerStart, buf: footerBuf}
	pf, err := parquet.OpenFile(
		fr,
		totalSize,
		parquet.SkipMagicBytes(true),
		parquet.SkipPageIndex(true),
		parquet.SkipBloomFilters(true),
		parquet.OptimisticRead(false),
		parquet.ReadBufferSize(remoteReadBufferSize),
	)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnreadable, err)
	}
	f, err := prepare(pf, opts)
	if err != nil {
		return nil, err
	}

	return &RemoteFile{
		src:       src,
		f:         f,
		size:      totalSize,
		etag:      etag,
		footerLen: totalFooter,
	}, nil
}

// ColumnSpan is the exact compressed byte span of one column chunk inside a row group.
type ColumnSpan struct {
	Column            int
	Start             int64
	End               int64
	OffsetIndexOffset int64
	OffsetIndexLength int32
}

// Length returns the byte length of s.
func (s ColumnSpan) Length() int64 { return s.End - s.Start }

// CoalescedRange is a single merged remote byte range covering one or more
// column chunks.
type CoalescedRange struct {
	Start   int64
	End     int64
	Columns []int
}

// Length returns the byte length of r.
func (r CoalescedRange) Length() int64 { return r.End - r.Start }

// RowGroupPlan holds the coalesced ranges and oversized streaming column chunks
// needed to decode one row group.
type RowGroupPlan struct {
	Coalesced       []CoalescedRange
	Oversized       []ColumnSpan
	CompressedBytes int64
}

// columnChunkSpan computes the exact byte range parquet-go's FilePages.init
// reads for colIdx in rgMeta.
func columnChunkSpan(rgMeta *format.RowGroup, colIdx int) (ColumnSpan, bool) {
	if colIdx < 0 || colIdx >= len(rgMeta.Columns) {
		return ColumnSpan{}, false
	}
	col := &rgMeta.Columns[colIdx]
	meta := &col.MetaData
	if meta.TotalCompressedSize <= 0 {
		return ColumnSpan{}, false
	}
	base := meta.DataPageOffset
	if meta.DictionaryPageOffset != 0 {
		base = meta.DictionaryPageOffset
	}
	if base < 0 {
		return ColumnSpan{}, false
	}
	return ColumnSpan{
		Column:            colIdx,
		Start:             base,
		End:               base + meta.TotalCompressedSize,
		OffsetIndexOffset: col.OffsetIndexOffset,
		OffsetIndexLength: col.OffsetIndexLength,
	}, true
}

// PlanRowGroupColumns computes coalesced ranges (merging gaps <= maxGap up to
// maxCoalescedBytes) and isolates individual column chunks larger than
// maxCoalescedBytes for windowed streaming.
func PlanRowGroupColumns(rgMeta *format.RowGroup, wantedCols []int, maxGap, maxCoalescedBytes int64) RowGroupPlan {
	if maxGap < 0 {
		maxGap = 0
	}
	if maxCoalescedBytes <= 0 {
		maxCoalescedBytes = DefaultMaxCoalescedBytes
	}

	spans := make([]ColumnSpan, 0, len(wantedCols))
	var oversized []ColumnSpan
	var totalBytes int64
	for _, colIdx := range wantedCols {
		sp, ok := columnChunkSpan(rgMeta, colIdx)
		if !ok {
			continue
		}
		totalBytes += sp.Length()
		if sp.Length() > maxCoalescedBytes {
			oversized = append(oversized, sp)
		} else {
			spans = append(spans, sp)
		}
	}
	if len(spans) == 0 {
		return RowGroupPlan{Oversized: oversized, CompressedBytes: totalBytes}
	}

	// Only sort when spans are not already in ascending offset order (most
	// Parquet writers emit column chunks sequentially in schema order).
	sorted := true
	for i := 1; i < len(spans); i++ {
		if spans[i].Start < spans[i-1].Start || (spans[i].Start == spans[i-1].Start && spans[i].End < spans[i-1].End) {
			sorted = false
			break
		}
	}
	if !sorted {
		slices.SortFunc(spans, func(a, b ColumnSpan) int {
			if a.Start < b.Start {
				return -1
			}
			if a.Start > b.Start {
				return 1
			}
			if a.End < b.End {
				return -1
			}
			if a.End > b.End {
				return 1
			}
			return 0
		})
	}

	// Pack all column indices into one flat backing slice so coalesced ranges
	// share a single allocation instead of one slice per range.
	colBacking := make([]int, len(spans))
	for i := range spans {
		colBacking[i] = spans[i].Column
	}

	coalesced := make([]CoalescedRange, 0, min(len(spans), 16))
	colStart := 0
	curStart, curEnd := spans[0].Start, spans[0].End
	for i := 1; i < len(spans); i++ {
		sp := spans[i]
		mergedEnd := max(curEnd, sp.End)
		gap := sp.Start - curEnd
		if gap <= maxGap && mergedEnd-curStart <= maxCoalescedBytes {
			curEnd = mergedEnd
			continue
		}
		coalesced = append(coalesced, CoalescedRange{
			Start:   curStart,
			End:     curEnd,
			Columns: colBacking[colStart:i:i],
		})
		colStart = i
		curStart, curEnd = sp.Start, sp.End
	}
	coalesced = append(coalesced, CoalescedRange{
		Start:   curStart,
		End:     curEnd,
		Columns: colBacking[colStart:len(spans):len(spans)],
	})

	return RowGroupPlan{
		Coalesced:       coalesced,
		Oversized:       oversized,
		CompressedBytes: totalBytes,
	}
}

// windowedReaderAt streams an oversized column chunk (> maxCoalescedBytes)
// through a 2-slot double-buffered ring (active + 1 prefetched window), bounded
// by PrefetchLimiter so peak RAM stays capped even on huge single-column chunks.
type windowedReaderAt struct {
	ctx      context.Context
	src      RangeSource
	rgIndex  int
	rgTotal  int
	span     ColumnSpan
	winSize  int64
	limiter  *PrefetchLimiter
	pool     *stripeBufferPool
	pageOffs []int64 // optional sorted page offsets from OffsetIndex

	mu       sync.Mutex
	curStart int64
	curBuf   []byte
	curHeld  int64

	nextStart int64
	nextBuf   []byte
	nextHeld  int64
	nextErr   error
	nextDone  chan struct{}
	closed    bool
}

func newWindowedReaderAt(
	ctx context.Context,
	src RangeSource,
	rgIndex, rgTotal int,
	span ColumnSpan,
	winSize int64,
	limiter *PrefetchLimiter,
	pool *stripeBufferPool,
	chunk *parquet.FileColumnChunk,
) *windowedReaderAt {
	if winSize <= 0 {
		winSize = DefaultOversizedWindowBytes
	}
	w := &windowedReaderAt{
		ctx:     ctx,
		src:     src,
		rgIndex: rgIndex,
		rgTotal: rgTotal,
		span:    span,
		winSize: winSize,
		limiter: limiter,
		pool:    pool,
	}
	// If the column chunk carries a tiny OffsetIndex, fetch it in 1 small GET so
	// window ends snap to page boundaries when possible.
	if chunk != nil && span.OffsetIndexOffset > 0 && span.OffsetIndexLength > 0 && span.OffsetIndexLength <= 2<<20 {
		idxBuf := make([]byte, span.OffsetIndexLength)
		if _, err := src.FetchRange(ctx, span.OffsetIndexOffset, idxBuf); err == nil {
			if oi, err := chunk.OffsetIndexFrom(&rangeSliceReaderAt{base: span.OffsetIndexOffset, buf: idxBuf}); err == nil {
				n := oi.NumPages()
				if n > 0 {
					w.pageOffs = make([]int64, n)
					for i := range n {
						w.pageOffs[i] = oi.Offset(i)
					}
				}
			}
		}
	}
	return w
}

// windowEnd picks the end offset of a window starting at start, capping at
// span.End and snapping down to the last page boundary inside [start, start+winSize]
// when OffsetIndex metadata is available.
func (w *windowedReaderAt) windowEnd(start int64) int64 {
	limit := min(w.span.End, start+w.winSize)
	if limit >= w.span.End || len(w.pageOffs) == 0 {
		return limit
	}
	// Find the largest page offset strictly greater than start and <= limit.
	idx, _ := slices.BinarySearch(w.pageOffs, limit)
	for i := min(idx, len(w.pageOffs)-1); i >= 0; i-- {
		off := w.pageOffs[i]
		if off <= limit && off > start {
			return off
		}
	}
	return limit
}

func (w *windowedReaderAt) fetchWindow(start int64) ([]byte, int64, error) {
	end := w.windowEnd(start)
	length := end - start
	if length <= 0 {
		return nil, 0, io.EOF
	}
	if err := w.limiter.Acquire(w.ctx, length); err != nil {
		return nil, 0, err
	}
	buf := w.pool.get(int(length))
	n, err := w.src.FetchRange(w.ctx, start, buf)
	if err != nil {
		w.pool.put(buf)
		w.limiter.Release(length)
		return nil, 0, &RangeError{
			URI:       w.src.URI(),
			RowGroup:  w.rgIndex,
			RowGroups: w.rgTotal,
			Offset:    start,
			Length:    length,
			Status:    statusCodeOf(err),
			Err:       err,
		}
	}
	return buf[:n], length, nil
}

func (w *windowedReaderAt) startPrefetchLocked(start int64) {
	if w.closed || start >= w.span.End || w.nextDone != nil {
		return
	}
	done := make(chan struct{})
	w.nextStart = start
	w.nextDone = done
	go func() {
		buf, held, err := w.fetchWindow(start)
		w.mu.Lock()
		if w.closed {
			if buf != nil {
				w.pool.put(buf)
				w.limiter.Release(held)
			}
		} else {
			w.nextBuf = buf
			w.nextHeld = held
			w.nextErr = err
		}
		w.mu.Unlock()
		close(done)
	}()
}

func (w *windowedReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if off < w.span.Start || off >= w.span.End {
		return 0, io.EOF
	}
	totalRead := 0
	for totalRead < len(p) && off < w.span.End {
		w.mu.Lock()
		if w.closed {
			w.mu.Unlock()
			return totalRead, io.ErrClosedPipe
		}
		// Fast path: inside active window.
		if w.curBuf != nil && off >= w.curStart && off < w.curStart+int64(len(w.curBuf)) {
			rel := off - w.curStart
			n := copy(p[totalRead:], w.curBuf[rel:])
			totalRead += n
			off += int64(n)
			w.mu.Unlock()
			continue
		}

		// Wait for any in-flight prefetch slot to complete before deciding.
		done := w.nextDone
		w.mu.Unlock()
		if done != nil {
			<-done
		}

		w.mu.Lock()
		if w.closed {
			w.mu.Unlock()
			return totalRead, io.ErrClosedPipe
		}
		// Check if prefetched next slot covers off.
		if w.nextDone != nil {
			nStart, nBuf, nHeld, nErr := w.nextStart, w.nextBuf, w.nextHeld, w.nextErr
			w.nextDone, w.nextBuf, w.nextHeld, w.nextErr = nil, nil, 0, nil
			if nErr == nil && nBuf != nil && off >= nStart && off < nStart+int64(len(nBuf)) {
				w.releaseCurLocked()
				w.curStart, w.curBuf, w.curHeld = nStart, nBuf, nHeld
				w.startPrefetchLocked(w.curStart + int64(len(w.curBuf)))
				w.mu.Unlock()
				continue
			}
			// Discard unused prefetch buffer.
			if nBuf != nil {
				w.pool.put(nBuf)
				w.limiter.Release(nHeld)
			}
			if nErr != nil && off >= nStart {
				w.mu.Unlock()
				return totalRead, nErr
			}
		}

		// Release previous window before fetching a fresh one at off.
		w.releaseCurLocked()
		w.mu.Unlock()

		buf, held, err := w.fetchWindow(off)
		if err != nil {
			return totalRead, err
		}
		w.mu.Lock()
		if w.closed {
			w.pool.put(buf)
			w.limiter.Release(held)
			w.mu.Unlock()
			return totalRead, io.ErrClosedPipe
		}
		w.curStart, w.curBuf, w.curHeld = off, buf, held
		w.startPrefetchLocked(off + int64(len(buf)))
		w.mu.Unlock()
	}

	if totalRead < len(p) {
		return totalRead, io.EOF
	}
	return totalRead, nil
}

func (w *windowedReaderAt) releaseCurLocked() {
	if w.curBuf != nil {
		w.pool.put(w.curBuf)
		w.limiter.Release(w.curHeld)
		w.curBuf = nil
		w.curHeld = 0
	}
}

func (w *windowedReaderAt) Close() error {
	w.mu.Lock()
	w.closed = true
	done := w.nextDone
	w.releaseCurLocked()
	if w.nextBuf != nil {
		w.pool.put(w.nextBuf)
		w.limiter.Release(w.nextHeld)
		w.nextBuf = nil
		w.nextHeld = 0
	}
	w.mu.Unlock()
	if done != nil {
		<-done
	}
	return nil
}
