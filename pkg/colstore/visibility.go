package colstore

import (
	"bytes"
	"context"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// EventRange describes the rows still in memory and their time bounds in Unix nanoseconds.
type EventRange struct {
	Rows        uint64
	Bytes       int64 // input bytes of accepted rows, excluding line separators
	First, Last int64
}

func (r *EventRange) add(o EventRange) {
	if o.Rows == 0 {
		return
	}
	if r.Rows == 0 || o.First < r.First {
		r.First = o.First
	}
	if r.Rows == 0 || o.Last > r.Last {
		r.Last = o.Last
	}
	r.Rows += o.Rows
	r.Bytes += o.Bytes
}

func (r *EventRange) addTimes(times []int64) {
	if len(times) == 0 {
		return
	}
	first, last := vec.MinMaxInt64(times)
	r.add(EventRange{Rows: uint64(len(times)), First: first, Last: last})
}

// StatsSnapshot pins the disk parts and counts the rows that have yet to reach them.
func (s *Store) StatsSnapshot() (*Snapshot, EventRange) {
	return s.statsSnapshot(nil)
}

func (s *Store) statsSnapshot(folds *timeFolds) (*Snapshot, EventRange) {
	if disk := s.committedSnapshot(); disk != nil {
		return disk, EventRange{}
	}
	s.takeMu.Lock()
	defer s.takeMu.Unlock()
	var events EventRange
	for _, rec := range s.reading {
		events.add(rec.events)
		if folds != nil {
			for _, b := range rec.batches {
				folds.addBatch(b)
			}
		}
	}
	shards := s.loadShards()
	disk := s.pinShards(shards)
	for _, sh := range shards {
		events.add(sh.events)
		if folds != nil && sh.batch != nil {
			folds.addBatch(sh.batch)
		}
		sh.mu.Unlock()
	}
	return disk, events
}

// pinShards pins the disk version while all append shards are stable. The
// caller holds takeMu and unlocks each shard once its rows have been captured.
func (s *Store) pinShards(shards []*appendShard) *Snapshot {
	for _, sh := range shards {
		sh.mu.Lock()
	}
	return s.Table().Snapshot()
}

// readBlock owns a copy of the rows. Concurrent readers share its encoding,
// which can finish after the original batch has been sorted or recycled.
type readBlock struct {
	first int // first row in the append batch
	open  func() (*Handle, error)
}

type batchView struct {
	rows   int
	blocks []readBlock
}

// extend coalesces short reads so repeated append/query pairs do not leave
// one block per request for every later scan. Fold a group into a larger
// block when its average block is no larger than the new rows.
func (v *batchView) extend(s *Store, b *shred.Batch) {
	if v.rows == b.Rows {
		return
	}
	const fanIn = 32
	// Bound the copying a point read pays for. Larger batches already
	// amortize the cost of opening a block over many values.
	const maxCopyBytes = 32 << 10
	from := v.rows
	for len(v.blocks) >= fanIn-1 {
		at := len(v.blocks) - (fanIn - 1)
		first := v.blocks[at].first
		rows := b.Rows - first
		if rows > s.opts.BlockRows || from-first > (fanIn-1)*(b.Rows-from) ||
			int64(rows)*int64(b.Bytes)/int64(b.Rows) > maxCopyBytes {
			break
		}
		clear(v.blocks[at:])
		v.blocks = v.blocks[:at]
		from = first
	}
	v.blocks = s.copyBlocks(v.blocks, b, from)
	v.rows = b.Rows
}

func (s *Store) copyBlocks(dst []readBlock, b *shred.Batch, from int) []readBlock {
	for from < b.Rows {
		end := from + min(s.opts.BlockRows, b.Rows-from)
		block := shred.Get(shred.Options{})
		b.CopyRows(block, from, end)
		open := sync.OnceValues(func() (*Handle, error) {
			h, err := memoryBlock(block, s.opts.SortKey, s.opts.Part.NoWords)
			shred.Put(block)
			return h, err
		})
		dst = append(dst, readBlock{first: from, open: open})
		from = end
	}
	return dst
}

func memoryBlock(b *shred.Batch, key, noWords []string) (*Handle, error) {
	var buf bytes.Buffer
	b.SortBy(key)
	// The block has no filter, and free-text search skips the paths
	// without words as it does in runs.
	opts := part.Options{
		Ordered: true, SortKey: key, NoTokenFilter: true, NoPacking: true, Codec: part.CodecNone, Level: part.LevelFastest,
		NoWords: noWords,
	}
	pw, _ := runWriters.Get().(*part.Writer)
	if pw == nil {
		pw = part.NewWriter(&buf, opts)
	} else {
		pw.Reset(&buf, opts)
	}
	if err := pw.WriteBatch(b); err != nil {
		return nil, err
	}
	if err := pw.Close(); err != nil {
		return nil, err
	}
	runWriters.Put(pw)
	p, err := part.Open(buf.Bytes())
	if err != nil {
		return nil, err
	}
	h := NewHandle(p, nil)
	h.Transient = true
	return h, nil
}

// publishFlush exchanges the buffers for their disk parts under the same
// lock as pinBuffers. File and manifest I/O precede the exchange.
func (s *Store) publishFlush(rec *flushRecord, files []*PartFile) ([]*Handle, error) {
	var walFn walWatermarkFunc
	if rec.maxWALSeq > 0 || len(rec.walSeqs) > 0 {
		walFn = func() (uint64, []uint64) {
			s.takeMu.Lock()
			defer s.takeMu.Unlock()
			return s.computeFlushWALWatermarkLocked(rec)
		}
	}
	return s.dir.commitWithWAL(files, nil, walFn, func(add, remove []*Handle) error {
		s.takeMu.Lock()
		defer s.takeMu.Unlock()
		if err := s.Table().Apply(add, remove); err != nil {
			return err
		}
		if rec.events.Rows > 0 {
			s.uncommittedRows.Add(-int64(rec.events.Rows))
		}
		if rec.events.Bytes > 0 {
			s.uncommittedBytes.Add(-rec.events.Bytes)
		}
		if rec.maxWALSeq > s.committedMaxWALSeq {
			s.committedMaxWALSeq = rec.maxWALSeq
		}
		s.forgetFlush(rec)
		return nil
	})
}

func (s *Store) computeFlushWALWatermarkLocked(rec *flushRecord) (uint64, []uint64) {
	minUncommitted := s.minUncommittedWALSeqLocked(rec)
	if s.opts.MinPendingWALSeq != nil {
		if mp := s.opts.MinPendingWALSeq(); mp > 0 {
			minUncommitted = minPosSeq(minUncommitted, mp)
		}
	}
	candidate := max(s.committedMaxWALSeq, rec.maxWALSeq)
	wm := s.dir.WALWatermarkSeq()
	if minUncommitted == 0 {
		if candidate > wm {
			wm = candidate
		}
		return wm, nil
	}
	if safe := min(candidate, minUncommitted-1); safe > wm {
		wm = safe
	}
	// Only emit sparse committed seqs when an out-of-order flush committed
	// entries strictly above the conservative watermark.
	if rec.maxWALSeq <= wm {
		return wm, nil
	}
	var above []uint64
	for _, seq := range rec.walSeqs {
		if seq <= wm {
			continue
		}
		if s.opts.IsPendingWALSeq != nil && s.opts.IsPendingWALSeq(seq) {
			continue
		}
		if s.hasUncommittedWALSeqLocked(seq, rec) {
			continue
		}
		above = append(above, seq)
	}
	return wm, above
}

func (s *Store) forgetFlush(rec *flushRecord) {
	i := slices.Index(s.reading, rec)
	s.reading = slices.Delete(s.reading, i, i+1)
	rec.batches, rec.view, rec.walSeqs = nil, nil, nil
}

// committedSnapshot returns a disk snapshot if it covers all appends at
// the instant it was pinned. An append racing the pin takes the slow path.
func (s *Store) committedSnapshot() *Snapshot {
	written := s.written.Load()
	disk := s.Table().Snapshot()
	if written == s.appended.Load() {
		return disk
	}
	disk.Release()
	return nil
}

// ReadSnapshot pins the acknowledged rows of the store across flushes and merges.
func (s *Store) ReadSnapshot(ctx context.Context) (*Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if disk := s.committedSnapshot(); disk != nil {
		return disk, nil
	}
	disk, blocks, err := s.pinBuffers(ctx)
	if err != nil {
		return nil, err
	}
	if len(blocks) == 0 {
		return disk, nil
	}
	defer disk.Release()
	// OnceValues replays a panic to every caller. Rebuild buffered views
	// on the next read if encoding one of their blocks panics.
	opening := false
	defer func() {
		if opening {
			s.discardViews()
		}
	}()
	diskParts := disk.Parts()
	parts := make([]*Handle, len(diskParts)+len(blocks))
	copy(parts, diskParts)
	if len(blocks) == 1 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		opening = true
		h, err := blocks[0].open()
		opening = false
		if err != nil {
			return nil, err
		}
		parts[len(diskParts)] = h
		return keep(parts), nil
	}
	workers := min(len(blocks), max(1, runtime.GOMAXPROCS(0)))
	var next atomic.Int64
	var firstErr atomic.Pointer[error]
	var panicked atomic.Bool
	var panicVal atomic.Pointer[any]
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if firstErr.Load() != nil || panicked.Load() {
					return
				}
				if err := ctx.Err(); err != nil {
					firstErr.CompareAndSwap(nil, &err)
					return
				}
				i := int(next.Add(1) - 1)
				if i >= len(blocks) {
					return
				}
				h, err := func() (h *Handle, err error) {
					defer func() {
						if v := recover(); v != nil {
							panicVal.CompareAndSwap(nil, &v)
							panicked.Store(true)
						}
					}()
					return blocks[i].open()
				}()
				if panicked.Load() {
					return
				}
				if err != nil {
					firstErr.CompareAndSwap(nil, &err)
					return
				}
				parts[len(diskParts)+i] = h
			}
		}()
	}
	wg.Wait()
	if panicked.Load() {
		s.discardViews()
		panic(*panicVal.Load())
	}
	if errPtr := firstErr.Load(); errPtr != nil {
		return nil, *errPtr
	}
	return keep(parts), nil
}

func (s *Store) discardViews() {
	s.takeMu.Lock()
	defer s.takeMu.Unlock()
	for _, rec := range s.reading {
		rec.view = nil
	}
	for _, sh := range s.loadShards() {
		sh.view = batchView{}
	}
}

func (s *Store) pinBuffers(ctx context.Context) (*Snapshot, []readBlock, error) {
	s.takeMu.Lock()
	defer s.takeMu.Unlock()
	var blocks []readBlock
	for _, rec := range s.reading {
		if rec.view == nil {
			select {
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			case <-rec.sorted:
				if failure := s.sortErr.Load(); failure != nil {
					return nil, nil, *failure
				}
			}
			var view []readBlock
			for _, b := range rec.batches {
				view = s.copyBlocks(view, b, 0)
			}
			rec.view = view
		}
		blocks = append(blocks, rec.view...)
	}
	shards := s.loadShards()
	disk := s.pinShards(shards)
	i := 0
	defer func() {
		if i < len(shards) {
			// A panic interrupted the in-place extension of this view.
			shards[i].view = batchView{}
			for ; i < len(shards); i++ {
				shards[i].mu.Unlock()
			}
			disk.Release()
		}
	}()
	for ; i < len(shards); i++ {
		sh := shards[i]
		if sh.batch != nil {
			sh.view.extend(s, sh.batch)
			blocks = append(blocks, sh.view.blocks...)
		}
		sh.mu.Unlock()
	}
	return disk, blocks, nil
}
