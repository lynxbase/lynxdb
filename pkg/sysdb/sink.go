package sysdb

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	defaultFlushInterval  = 5 * time.Second
	defaultFlushBatchRows = 4096
	defaultMaxBufferRows  = 65536
	defaultRingCapacity   = 10000
	ringPageRows          = 1024
)

const (
	sinkModeDisabled uint32 = iota
	sinkModeRing
	sinkModePersisted
)

// LogRow writes a single row's column values into a RowWriter in TableSpec.Columns order.
type LogRow interface {
	WriteSysRow(w *RowWriter)
}

// LogRowFunc adapts a non-allocating callback into LogRow.
type LogRowFunc func(w *RowWriter)

// WriteSysRow implements LogRow.
func (f LogRowFunc) WriteSysRow(w *RowWriter) { f(w) }

// RowWriter writes typed column values directly into a columnar vec.Batch page
// without intermediate interface boxing or map allocations.
type RowWriter struct {
	batch        *vec.Batch
	specs        []ColumnSpec
	secretMask   uint64
	nullableMask uint64
	writtenMask  uint64
	allColsMask  uint64
	hasSecret    bool
	timeIdx      int
}

func initRowWriterMeta(specs []ColumnSpec, timeIdx int) RowWriter {
	var secretMask, nullableMask, allColsMask uint64
	hasSecret := false
	for i, c := range specs {
		if c.Secret {
			hasSecret = true
			if i < 64 {
				secretMask |= uint64(1) << uint(i)
			}
		}
		if c.Nullable && i < 64 {
			nullableMask |= uint64(1) << uint(i)
		}
	}
	if n := len(specs); n > 0 && n < 64 {
		allColsMask = (uint64(1) << uint(n)) - 1
	} else if n == 64 {
		allColsMask = ^uint64(0)
	}

	return RowWriter{
		specs:        specs,
		secretMask:   secretMask,
		nullableMask: nullableMask,
		allColsMask:  allColsMask,
		hasSecret:    hasSecret,
		timeIdx:      timeIdx,
	}
}

// PutString writes s to column colIdx for the active row, redacting Secret columns.
func (w *RowWriter) PutString(colIdx int, s string) {
	if uint(colIdx) >= uint(len(w.batch.Cols)) {
		return
	}
	if colIdx < 64 {
		w.writtenMask |= uint64(1) << uint(colIdx)
	}
	if w.hasSecret && s != "" {
		if (colIdx < 64 && w.secretMask&(uint64(1)<<uint(colIdx)) != 0) || (colIdx >= 64 && w.specs[colIdx].Secret) {
			s = config.RedactedSecret
		}
	}
	w.batch.Cols[colIdx].AppendString(s)
}

// PutInt writes v to column colIdx for the active row.
func (w *RowWriter) PutInt(colIdx int, v int64) {
	if uint(colIdx) >= uint(len(w.batch.Cols)) {
		return
	}
	if colIdx < 64 {
		w.writtenMask |= uint64(1) << uint(colIdx)
	}
	w.batch.Cols[colIdx].AppendInt(v)
}

// PutTimestamp writes t (as UTC Unix nanoseconds) to column colIdx for the active row.
func (w *RowWriter) PutTimestamp(colIdx int, t time.Time) {
	if uint(colIdx) >= uint(len(w.batch.Cols)) {
		return
	}
	if colIdx < 64 {
		w.writtenMask |= uint64(1) << uint(colIdx)
	}
	if t.IsZero() {
		nullable := (colIdx < 64 && w.nullableMask&(uint64(1)<<uint(colIdx)) != 0) || (colIdx >= 64 && w.specs[colIdx].Nullable)
		if nullable {
			w.batch.Cols[colIdx].AppendNull()

			return
		}
		w.batch.Cols[colIdx].AppendInt(0)

		return
	}
	w.batch.Cols[colIdx].AppendInt(t.UTC().UnixNano())
}

// PutTimestampNs writes raw UTC Unix nanoseconds ns to column colIdx.
func (w *RowWriter) PutTimestampNs(colIdx int, ns int64) {
	if uint(colIdx) >= uint(len(w.batch.Cols)) {
		return
	}
	if colIdx < 64 {
		w.writtenMask |= uint64(1) << uint(colIdx)
	}
	w.batch.Cols[colIdx].AppendInt(ns)
}

// PutFloat writes v to column colIdx for the active row.
func (w *RowWriter) PutFloat(colIdx int, v float64) {
	if uint(colIdx) >= uint(len(w.batch.Cols)) {
		return
	}
	if colIdx < 64 {
		w.writtenMask |= uint64(1) << uint(colIdx)
	}
	w.batch.Cols[colIdx].AppendFloat(v)
}

// PutBool writes v to column colIdx for the active row.
func (w *RowWriter) PutBool(colIdx int, v bool) {
	if uint(colIdx) >= uint(len(w.batch.Cols)) {
		return
	}
	if colIdx < 64 {
		w.writtenMask |= uint64(1) << uint(colIdx)
	}
	w.batch.Cols[colIdx].AppendBool(v)
}

// PutNull writes a NULL to column colIdx for the active row.
func (w *RowWriter) PutNull(colIdx int) {
	if uint(colIdx) >= uint(len(w.batch.Cols)) {
		return
	}
	if colIdx < 64 {
		w.writtenMask |= uint64(1) << uint(colIdx)
	}
	w.batch.Cols[colIdx].AppendNull()
}

func (w *RowWriter) finishRow() {
	next := w.batch.Rows + 1
	if w.allColsMask != 0 && w.writtenMask == w.allColsMask {
		w.writtenMask = 0
		w.batch.Rows = next

		return
	}
	w.writtenMask = 0
	w.finishRowSlow(next)
}

//go:noinline
func (w *RowWriter) finishRowSlow(next int) {
	for i := range w.batch.Cols {
		for w.batch.Cols[i].Rows < next {
			if i == w.timeIdx {
				w.batch.Cols[i].AppendInt(time.Now().UTC().UnixNano())
			} else {
				w.batch.Cols[i].AppendNull()
			}
		}
	}
	w.batch.Rows = next
}

// ringBuffer stores up to capacity rows across pre-structured columnar vec.Batch
// pages, reusing page memory on wraparound with zero steady-state allocations.
type ringBuffer struct {
	mu           sync.Mutex
	spec         TableSpec
	names        []string
	kinds        []vec.Kind
	timeIdx      int
	capacity     int
	pageCap      int
	pages        []*vec.Batch
	headPage     int // index of oldest page
	tailPage     int // index of active tail page
	tailCapBytes int64
	headOff      int // first live row offset in pages[headPage]
	count        int // total live rows across pages
	pool         *mem.BytePool
	reserved     int64
	writer       RowWriter
}

func newRingBuffer(spec TableSpec, capacity int, pool *mem.BytePool) *ringBuffer {
	if capacity <= 0 {
		capacity = defaultRingCapacity
	}
	pageCap := min(capacity, ringPageRows)
	numPages := (capacity+pageCap-1)/pageCap + 1
	names := make([]string, len(spec.Columns))
	kinds := make([]vec.Kind, len(spec.Columns))
	timeIdx := -1
	for i, c := range spec.Columns {
		names[i] = c.Name
		kinds[i] = c.Kind
		if c.Name == ir.TimeColumn {
			timeIdx = i
		}
	}

	return &ringBuffer{
		spec:     spec,
		names:    names,
		kinds:    kinds,
		timeIdx:  timeIdx,
		capacity: capacity,
		pageCap:  pageCap,
		pages:    make([]*vec.Batch, numPages),
		pool:     pool,
		writer:   initRowWriterMeta(spec.Columns, timeIdx),
	}
}

func (r *ringBuffer) activePageLocked() (*vec.Batch, bool) {
	if r.count == 0 {
		r.headPage = 0
		r.tailPage = 0
		r.headOff = 0
		if r.pages[0] == nil {
			p := vec.NewBatch(r.names, r.kinds, min(r.pageCap, 128))
			if !r.accountNewPageLocked(p.RetainedBytes()) {
				return nil, false
			}
			r.pages[0] = p
		} else {
			r.pages[0].Reset()
		}
		r.tailCapBytes = r.pages[0].RetainedBytes()

		return r.pages[0], true
	}

	// Evict oldest row when full before appending.
	if r.count >= r.capacity {
		r.headOff++
		r.count--
		head := r.pages[r.headPage]
		if head != nil && r.headOff >= head.Rows {
			head.Reset()
			r.headPage++
			if r.headPage >= len(r.pages) {
				r.headPage = 0
			}
			r.headOff = 0
		}
		if r.count == 0 {
			r.headPage = 0
			r.tailPage = 0
			r.headOff = 0
			r.pages[0].Reset()
			r.tailCapBytes = r.pages[0].RetainedBytes()

			return r.pages[0], true
		}
	}

	tail := r.pages[r.tailPage]
	if tail != nil && tail.Rows < r.pageCap {
		return tail, true
	}
	if tail != nil {
		r.tailPage++
		if r.tailPage >= len(r.pages) {
			r.tailPage = 0
		}
	}
	curIdx := r.tailPage
	if r.pages[curIdx] == nil {
		p := vec.NewBatch(r.names, r.kinds, min(r.pageCap, 128))
		if !r.accountNewPageLocked(p.RetainedBytes()) {
			return nil, false
		}
		r.pages[curIdx] = p
	} else {
		r.pages[curIdx].Reset()
	}
	r.tailCapBytes = r.pages[curIdx].RetainedBytes()

	return r.pages[curIdx], true
}

func (r *ringBuffer) accountNewPageLocked(newPageBytes int64) bool {
	if r.pool == nil || newPageBytes <= 0 {
		return true
	}
	if !r.pool.TryReserve(newPageBytes) {
		return false
	}
	r.reserved += newPageBytes

	return true
}

func (r *ringBuffer) beginLocked() (*RowWriter, bool) {
	if len(r.pages) == 0 {
		return nil, false
	}
	page, ok := r.activePageLocked()
	if !ok {
		return nil, false
	}
	r.writer.batch = page

	return &r.writer, true
}

func (r *ringBuffer) commitLocked() bool {
	r.writer.finishRow()
	r.count++
	if r.pool != nil {
		if curCap := r.writer.batch.RetainedBytes(); curCap > r.tailCapBytes {
			delta := curCap - r.tailCapBytes
			if r.pool.TryReserve(delta) {
				r.reserved += delta
				r.tailCapBytes = curCap
			}
		}
	}
	r.writer.batch = nil

	return true
}

func (r *ringBuffer) Len() int {
	r.mu.Lock()
	n := r.count
	r.mu.Unlock()

	return n
}

func (r *ringBuffer) Close() {
	r.mu.Lock()
	if r.pool != nil && r.reserved > 0 {
		r.pool.Release(r.reserved)
		r.reserved = 0
	}
	r.pages = nil
	r.count = 0
	r.mu.Unlock()
}

// Scan implements VirtualProvider over the ring buffer's retained rows.
func (r *ringBuffer) Scan(ctx context.Context, req ScanRequest, emit func(*vec.Batch) error) error {
	var minT, maxT int64 = math.MinInt64, math.MaxInt64
	hasTimeFilter := false
	if r.timeIdx >= 0 && req.TimeRange != nil && !req.TimeRange.IsZero() {
		now := time.Now().UTC()
		earliest, latest := req.TimeRange.Resolve(now)
		if !earliest.IsZero() {
			minT = earliest.UnixNano()
			hasTimeFilter = true
		}
		if !latest.IsZero() {
			maxT = latest.UnixNano() - 1
			hasTimeFilter = true
		}
	}

	r.mu.Lock()
	if r.count == 0 {
		r.mu.Unlock()

		return nil
	}
	// Copy projected slices under r.mu and release the lock before calling emit.
	var chunks []*vec.Batch
	acct := mem.NewAccount(req.Budget, "sysdb.ring")
	defer acct.ReleaseAll()

	projCols := make([]int, 0, len(r.spec.Columns))
	projNames := make([]string, 0, len(r.spec.Columns))
	projKinds := make([]vec.Kind, 0, len(r.spec.Columns))
	for i, c := range r.spec.Columns {
		if req.Wants(c.Name) {
			projCols = append(projCols, i)
			projNames = append(projNames, c.Name)
			projKinds = append(projKinds, c.Kind)
		}
	}

	curBatch := vec.NewBatch(projNames, projKinds, min(r.count, DefaultBatchRows))
	remaining := r.count
	pageIdx := r.headPage
	startOff := r.headOff
	var budgetErr error

	for remaining > 0 {
		p := r.pages[pageIdx]
		if p == nil || startOff >= p.Rows {
			break
		}
		take := min(remaining, p.Rows-startOff)
		endOff := startOff + take
		for row := startOff; row < endOff; row++ {
			if hasTimeFilter && r.timeIdx >= 0 {
				ts := p.Cols[r.timeIdx].Int(row)
				if ts < minT || ts > maxT {
					continue
				}
			}
			for slot, srcColIdx := range projCols {
				copyCell(&curBatch.Cols[slot], &p.Cols[srcColIdx], row)
			}
			curBatch.Rows++
			if curBatch.Rows >= DefaultBatchRows {
				chunks = append(chunks, curBatch)
				var held int64
				for _, ch := range chunks {
					held += ch.RetainedBytes() + int64(ch.Rows)*8
				}
				if err := acct.Set(held); err != nil {
					budgetErr = err
					remaining = 0

					break
				}
				curBatch = vec.NewBatch(projNames, projKinds, min(remaining, DefaultBatchRows))
			}
		}
		if budgetErr != nil {
			break
		}
		remaining -= take
		pageIdx = (pageIdx + 1) % len(r.pages)
		startOff = 0
	}
	if budgetErr == nil && curBatch.Rows > 0 {
		chunks = append(chunks, curBatch)
		var held int64
		for _, ch := range chunks {
			held += ch.RetainedBytes() + int64(ch.Rows)*8
		}
		budgetErr = acct.Set(held)
	}
	r.mu.Unlock()

	if budgetErr != nil {
		return budgetErr
	}
	for _, ch := range chunks {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := emit(ch); err != nil {
			return err
		}
	}

	return nil
}

func copyCell(dst, src *vec.Column, row int) {
	if !src.IsValid(row) {
		dst.AppendNull()

		return
	}
	switch src.Kind {
	case vec.KindInt:
		dst.AppendInt(src.Int(row))
	case vec.KindFloat:
		dst.AppendFloat(src.Float(row))
	case vec.KindBool:
		dst.AppendBool(src.Bool(row))
	case vec.KindString, vec.KindVariant:
		dst.AppendBytes(src.Bytes(row))
	default:
		dst.AppendNull()
	}
}

type sinkChunk struct {
	seq   uint64
	batch *vec.Batch
}

// LogSink is a non-blocking, bounded operational log sink routing rows to a
// persisted colstore.Store, an in-memory ring buffer, or a zero-overhead no-op.
type LogSink struct {
	name   string
	spec   TableSpec
	mode   atomic.Uint32
	onDrop func(table string)

	droppedRows  atomic.Int64
	bufferedRows atomic.Int64

	// ModeRing target.
	ring *ringBuffer

	// ModePersisted state.
	mu             sync.Mutex
	closed         bool
	store          *colstore.Store
	retention      atomic.Int64 // nanoseconds
	names          []string
	kinds          []vec.Kind
	timeIdx        int
	flushInterval  time.Duration
	flushBatchRows int
	maxBufferRows  int
	maxFreeChunks  int
	active         *vec.Batch
	activeCapBytes int64
	activeSeq      uint64
	nextSeq        uint64
	flushedSeq     uint64
	ready          []sinkChunk
	draining       []sinkChunk
	free           []*vec.Batch
	pool           *mem.BytePool
	poolReserved   int64
	writer         RowWriter

	flushCond     *sync.Cond
	flushWaiters  int
	notifyCh      chan struct{}
	stopCh        chan struct{}
	doneCh        chan struct{}
	testFlushGate <-chan struct{} // test-only hook to simulate stalled disk I/O during drain
}

type sinkConfig struct {
	mode           TableMode
	store          *colstore.Store
	ring           *ringBuffer
	retention      time.Duration
	flushInterval  time.Duration
	flushBatchRows int
	maxBufferRows  int
	pool           *mem.BytePool
	onDrop         func(table string)
}

func newLogSink(spec TableSpec, cfg sinkConfig) *LogSink {
	flushInt := cfg.flushInterval
	if flushInt <= 0 {
		flushInt = defaultFlushInterval
	}
	batchRows := cfg.flushBatchRows
	if batchRows <= 0 {
		batchRows = defaultFlushBatchRows
	}
	maxBuf := cfg.maxBufferRows
	if maxBuf <= 0 {
		maxBuf = defaultMaxBufferRows
	}
	if batchRows > maxBuf {
		batchRows = maxBuf
	}

	names := make([]string, len(spec.Columns))
	kinds := make([]vec.Kind, len(spec.Columns))
	timeIdx := -1
	for i, c := range spec.Columns {
		names[i] = c.Name
		kinds[i] = c.Kind
		if c.Name == ir.TimeColumn {
			timeIdx = i
		}
	}

	effectiveBatchRows := min(batchRows, DefaultBatchRows)
	maxFree := max(4, (maxBuf+max(1, effectiveBatchRows)-1)/max(1, effectiveBatchRows))
	s := &LogSink{
		name:           spec.Name,
		spec:           spec,
		onDrop:         cfg.onDrop,
		ring:           cfg.ring,
		store:          cfg.store,
		names:          names,
		kinds:          kinds,
		timeIdx:        timeIdx,
		flushInterval:  flushInt,
		flushBatchRows: effectiveBatchRows,
		maxBufferRows:  maxBuf,
		maxFreeChunks:  maxFree,
		pool:           cfg.pool,
		writer:         initRowWriterMeta(spec.Columns, timeIdx),
		notifyCh:       make(chan struct{}, 1),
		stopCh:         make(chan struct{}),
		doneCh:         make(chan struct{}),
	}
	s.retention.Store(int64(cfg.retention))
	s.flushCond = sync.NewCond(&s.mu)

	switch cfg.mode {
	case ModePersisted:
		s.mode.Store(sinkModePersisted)
		go s.flushLoop()
	case ModeRing:
		s.mode.Store(sinkModeRing)
		close(s.doneCh)
	default:
		s.mode.Store(sinkModeDisabled)
		close(s.doneCh)
	}

	return s
}

// Enabled reports whether s is actively collecting rows (ModePersisted or ModeRing).
func (s *LogSink) Enabled() bool {
	return s != nil && s.mode.Load() != sinkModeDisabled
}

// Mode returns the active TableMode of s.
func (s *LogSink) Mode() TableMode {
	if s == nil {
		return ModeDisabled
	}
	switch s.mode.Load() {
	case sinkModePersisted:
		return ModePersisted
	case sinkModeRing:
		return ModeRing
	default:
		return ModeDisabled
	}
}

// BufferedRows returns the number of rows currently buffered in memory.
func (s *LogSink) BufferedRows() int64 {
	if s == nil {
		return 0
	}
	switch s.mode.Load() {
	case sinkModePersisted:
		return s.bufferedRows.Load()
	case sinkModeRing:
		if s.ring != nil {
			return int64(s.ring.Len())
		}
	}

	return 0
}

// DroppedRows returns the cumulative number of rows dropped due to buffer saturation.
func (s *LogSink) DroppedRows() int64 {
	if s == nil {
		return 0
	}

	return s.droppedRows.Load()
}

func (s *LogSink) recordDrop() {
	s.droppedRows.Add(1)
	if s.onDrop != nil {
		s.onDrop(s.name)
	}
}

// Append writes row to s without blocking. Returns false if disabled or dropped
// due to buffer saturation.
func (s *LogSink) Append(row LogRow) bool {
	if s == nil || row == nil {
		return false
	}
	w, ok := s.BeginRow()
	if !ok {
		return false
	}
	row.WriteSysRow(w)
	s.CommitRow(w)

	return true
}

// BeginRow acquires the sink's non-allocating RowWriter for appending a single
// row. Callers that receive ok == true must call CommitRow when finished.
func (s *LogSink) BeginRow() (*RowWriter, bool) {
	if s == nil {
		return nil, false
	}
	switch s.mode.Load() {
	case sinkModeDisabled:
		return nil, false

	case sinkModeRing:
		if s.ring == nil {
			return nil, false
		}
		s.ring.mu.Lock()
		w, ok := s.ring.beginLocked()
		if !ok {
			s.ring.mu.Unlock()
			s.recordDrop()

			return nil, false
		}

		return w, true

	case sinkModePersisted:
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()

			return nil, false
		}
		if int(s.bufferedRows.Load()) >= s.maxBufferRows {
			s.mu.Unlock()
			s.recordDrop()

			return nil, false
		}
		if s.active == nil {
			if n := len(s.free); n > 0 {
				s.active = s.free[n-1]
				s.free = s.free[:n-1]
				s.active.Reset()
				s.activeCapBytes = s.active.RetainedBytes()
			} else {
				b := vec.NewBatch(s.names, s.kinds, min(s.flushBatchRows, 256))
				need := b.RetainedBytes()
				if s.pool != nil {
					if !s.pool.TryReserve(need) {
						s.mu.Unlock()
						s.recordDrop()

						return nil, false
					}
					s.poolReserved += need
				}
				s.active = b
				s.activeCapBytes = need
			}
			s.nextSeq++
			s.activeSeq = s.nextSeq
		}
		s.writer.batch = s.active

		return &s.writer, true
	}

	return nil, false
}

// CommitRow finalizes and enqueues the row started by BeginRow.
func (s *LogSink) CommitRow(w *RowWriter) {
	if s == nil || w == nil {
		return
	}
	switch s.mode.Load() {
	case sinkModeRing:
		s.ring.commitLocked()
		s.ring.mu.Unlock()

	case sinkModePersisted:
		s.writer.finishRow()
		s.writer.batch = nil
		s.bufferedRows.Add(1)
		if s.pool != nil {
			if curCap := s.active.RetainedBytes(); curCap > s.activeCapBytes {
				delta := curCap - s.activeCapBytes
				if s.pool.TryReserve(delta) {
					s.poolReserved += delta
					s.activeCapBytes = curCap
				}
			}
		}
		shouldSignal := false
		if s.active.Rows >= s.flushBatchRows {
			s.ready = append(s.ready, sinkChunk{seq: s.activeSeq, batch: s.active})
			s.active = nil
			s.activeCapBytes = 0
			s.activeSeq = 0
			shouldSignal = true
		}
		s.mu.Unlock()
		if shouldSignal {
			s.signalFlusher()
		}
	}
}

func (s *LogSink) totalRetainedLocked() int64 {
	var total int64
	if s.active != nil {
		total += s.active.RetainedBytes()
	}
	for _, ch := range s.ready {
		total += ch.batch.RetainedBytes()
	}
	for _, b := range s.free {
		total += b.RetainedBytes()
	}

	return total
}

func (s *LogSink) signalFlusher() {
	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
}

// Flush forces all rows buffered prior to Flush to be written and synced to
// the underlying persisted colstore.Store. It is a no-op for ring/disabled sinks.
func (s *LogSink) Flush(ctx context.Context) error {
	if s == nil || s.mode.Load() != sinkModePersisted {
		return nil
	}

	return s.flushPersisted(ctx)
}

func (s *LogSink) flushPersisted(ctx context.Context) error {
	s.mu.Lock()
	if s.active != nil && s.active.Rows > 0 {
		s.ready = append(s.ready, sinkChunk{seq: s.activeSeq, batch: s.active})
		s.active = nil
		s.activeSeq = 0
	}
	target := s.nextSeq
	if s.flushedSeq >= target {
		s.mu.Unlock()
		if s.store != nil {
			return s.store.Sync()
		}

		return nil
	}
	s.signalFlusher()

	// Wake flushCond on context cancellation so Flush promptly respects ctx.
	stopWake := context.AfterFunc(ctx, func() {
		s.mu.Lock()
		s.flushCond.Broadcast()
		s.mu.Unlock()
	})
	defer stopWake()

	s.flushWaiters++
	for s.flushedSeq < target && !s.closed {
		if err := ctx.Err(); err != nil {
			s.flushWaiters--
			s.mu.Unlock()

			return err
		}
		s.flushCond.Wait()
	}
	s.flushWaiters--
	s.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}
	if s.store != nil {
		return s.store.Sync()
	}

	return nil
}

func (s *LogSink) flushLoop() {
	defer close(s.doneCh)
	ticker := time.NewTicker(s.flushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			s.drainAll(true)

			return
		case <-s.notifyCh:
			s.drainAll(false)
		case <-ticker.C:
			s.drainAll(true)
		}
	}
}

func (s *LogSink) drainAll(sealPartial bool) {
	for {
		s.mu.Lock()
		if len(s.ready) == 0 && sealPartial && s.active != nil && s.active.Rows > 0 {
			s.ready = append(s.ready, sinkChunk{seq: s.activeSeq, batch: s.active})
			s.active = nil
			s.activeCapBytes = 0
			s.activeSeq = 0
		}
		if len(s.ready) == 0 {
			if s.flushWaiters > 0 {
				s.flushCond.Broadcast()
			}
			s.mu.Unlock()

			return
		}
		s.draining = append(s.draining[:0], s.ready...)
		clear(s.ready)
		s.ready = s.ready[:0]
		chunks := s.draining
		s.mu.Unlock()

		var maxSeq uint64
		var rowsDrained int64
		if gate := s.testFlushGate; gate != nil {
			<-gate
		}
		for _, ch := range chunks {
			rowsDrained += int64(ch.batch.Rows)
			if ch.seq > maxSeq {
				maxSeq = ch.seq
			}
			s.writeBatchToStore(ch.batch)
		}
		if s.store != nil {
			_ = s.store.Sync()
		}

		s.mu.Lock()
		s.bufferedRows.Add(-rowsDrained)
		for _, ch := range chunks {
			ch.batch.Reset()
			if len(s.free) < s.maxFreeChunks {
				s.free = append(s.free, ch.batch)
			}
		}
		clear(s.draining)
		s.draining = s.draining[:0]
		if s.pool != nil {
			total := s.totalRetainedLocked()
			if delta := s.poolReserved - total; delta > 0 {
				s.pool.Release(delta)
				s.poolReserved -= delta
			}
		}
		if maxSeq > s.flushedSeq {
			s.flushedSeq = maxSeq
		}
		if s.flushWaiters > 0 {
			s.flushCond.Broadcast()
		}
		s.mu.Unlock()

		// Only seal active partial batch once per tick/stop pass.
		sealPartial = false
	}
}

func (s *LogSink) writeBatchToStore(vb *vec.Batch) {
	if s.store == nil || vb == nil || vb.Rows == 0 {
		return
	}
	n := vb.Rows
	sb := shred.Get(shred.Options{})
	defer shred.Put(sb)

	var times []int64
	if s.timeIdx >= 0 && s.timeIdx < len(vb.Cols) && len(vb.Cols[s.timeIdx].Ints) >= n {
		times = vb.Cols[s.timeIdx].Ints[:n]
	} else {
		nowNs := time.Now().UTC().UnixNano()
		times = make([]int64, n)
		for i := range times {
			times[i] = nowNs
		}
	}

	var estBytes int
	for cIdx, cSpec := range s.spec.Columns {
		if cIdx == s.timeIdx || cIdx >= len(vb.Cols) {
			continue
		}
		vc := &vb.Cols[cIdx]
		if vc.Rows == 0 {
			continue
		}
		sc := sb.Col(cSpec.Name, cSpec.Kind)
		if vc.Valid == nil {
			switch cSpec.Kind {
			case vec.KindInt:
				sc.AppendInts(0, vc.Ints[:n])
				estBytes += n * 8
			case vec.KindFloat:
				sc.AppendFloats(0, vc.Floats[:n])
				estBytes += n * 8
			case vec.KindBool:
				for r := 0; r < n; r++ {
					sc.AppendBool(r, vc.Bool(r))
				}
				estBytes += n
			case vec.KindString, vec.KindVariant:
				if len(vc.Offsets) >= n+1 {
					sc.AppendByteRun(0, vc.Data, vc.Offsets[:n+1])
					estBytes += int(vc.Offsets[n] - vc.Offsets[0])
				}
			}

			continue
		}
		for r := 0; r < n; r++ {
			if !vc.IsValid(r) {
				continue
			}
			switch cSpec.Kind {
			case vec.KindInt:
				sc.AppendInt(r, vc.Int(r))
				estBytes += 8
			case vec.KindFloat:
				sc.AppendFloat(r, vc.Float(r))
				estBytes += 8
			case vec.KindBool:
				sc.AppendBool(r, vc.Bool(r))
				estBytes += 1
			case vec.KindString, vec.KindVariant:
				b := vc.Bytes(r)
				sc.AppendBytes(r, b)
				estBytes += len(b)
			}
		}
	}
	sb.AppendRows(times, estBytes+n*8)

	since := int64(math.MinInt64)
	if ret := time.Duration(s.retention.Load()); ret > 0 {
		since = time.Now().UTC().Add(-ret).UnixNano()
	}
	_, _ = s.store.AppendBatchContext(context.Background(), sb, since)
}

// Close stops background flushing, drains buffered rows within ctx, and
// releases pooled memory (closing the underlying colstore.Store is owned by Manager).
func (s *LogSink) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	prevMode := s.mode.Swap(sinkModeDisabled)
	switch prevMode {
	case sinkModeRing:
		if s.ring != nil {
			s.ring.Close()
		}

		return nil
	case sinkModePersisted:
		_ = s.flushPersisted(ctx)
		s.mu.Lock()
		if !s.closed {
			s.closed = true
			close(s.stopCh)
			s.flushCond.Broadcast()
		}
		s.mu.Unlock()

		select {
		case <-s.doneCh:
		case <-ctx.Done():
			return ctx.Err()
		}

		s.mu.Lock()
		s.active = nil
		s.activeCapBytes = 0
		s.ready = nil
		s.draining = nil
		s.free = nil
		if s.pool != nil && s.poolReserved > 0 {
			s.pool.Release(s.poolReserved)
			s.poolReserved = 0
		}
		s.mu.Unlock()
	}

	return nil
}
