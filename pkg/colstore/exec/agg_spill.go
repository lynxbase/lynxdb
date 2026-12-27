package exec

import (
	"encoding/binary"
	"math"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// keyEmbeddedGroupID is stored in wordGroup / global slices after
// sharedGroups exceeds SoftLimit/4, signaling addDistinctFor to log
// key-embedded tuples partitioned by groupKeyHash instead of referencing
// sharedGroups.
const keyEmbeddedGroupID uint32 = math.MaxUint32

// aggWorkerSpill holds per-worker spill arenas, file handles, and scratch
// buffers. Allocated only when x.spill != nil && x.budget != nil so in-RAM
// queries incur zero struct bloat or GC pointer scan overhead on worker.
type aggWorkerSpill struct {
	tableArena      *mem.Arena
	stageArena      *mem.Arena
	typedStageArena *mem.Arena
	dlogArenas      []*mem.Arena
	kdlogArenas     []*mem.Arena
	kdlogs          []*vec.KeyPartitions
	groupSpill      spill.File
	groupSpillID    uint32
	distSpill       spill.File
	distSpillID     uint32
	spillBuf        []byte
	krec            []byte
}

func (sp *aggWorkerSpill) held() int {
	if sp == nil {
		return 0
	}
	n := 0
	if sp.tableArena != nil {
		n += sp.tableArena.Size()
	}
	if sp.stageArena != nil {
		n += sp.stageArena.Size()
	}
	if sp.typedStageArena != nil {
		n += sp.typedStageArena.Size()
	}
	for _, a := range sp.dlogArenas {
		if a != nil {
			n += a.Size()
		}
	}
	for _, a := range sp.kdlogArenas {
		if a != nil {
			n += a.Size()
		}
	}
	return n
}

func (sp *aggWorkerSpill) releaseArenas() {
	if sp == nil {
		return
	}
	if sp.tableArena != nil {
		sp.tableArena.Free()
	}
	if sp.stageArena != nil {
		sp.stageArena.Free()
	}
	if sp.typedStageArena != nil {
		sp.typedStageArena.Free()
	}
	for _, a := range sp.dlogArenas {
		if a != nil {
			a.Free()
		}
	}
	for _, a := range sp.kdlogArenas {
		if a != nil {
			a.Free()
		}
	}
}

// aggSpillState coordinates .lxsp spill files and compact per-partition chunk
// directories across workers and mergers for one query execution.
type aggSpillState struct {
	mu           sync.Mutex
	files        []spill.File
	fileFinished []bool
	// groupDir[p] lists .lxsp frames of raw KeyPartitions group records for
	// partition p (0 <= p < 1<<partBits).
	groupDir [][]spill.ChunkRef
	// twoIntDir[p] lists .lxsp frames of packed little-endian fixed-width
	// [k0, k1, words...] records for native two-integer group spill.
	twoIntDir [][]spill.ChunkRef
	// distDir[d<<partitionBits | p] lists .lxsp frames of PairSize (21B)
	// distinct records for distinct count d, partition p.
	distDir [][]spill.ChunkRef
	// distDedup[d<<partitionBits | p] lists .lxsp frames of raw 16-byte
	// (mixedLo, hi) pairs exported from in-RAM x.dparts before spilling.
	distDedup [][]spill.ChunkRef
	// kdistDir[d<<partBits | p] lists .lxsp frames of key-embedded distinct
	// tuples partitioned by PartitionOf(groupKeyHash, partBits).
	kdistDir [][]spill.ChunkRef
	// rawGroupBytes tracks total uncompressed group bytes written so Stage 2
	// can size merger concurrency M = min(workers, SoftLimit/estPartitionBytes).
	rawGroupBytes int64
	rawDistBytes  int64
}

func (x *execution) ensureAggSpill() *aggSpillState {
	x.spillMu.Lock()
	defer x.spillMu.Unlock()
	if x.aggSpill == nil {
		parts := 1 << x.partBits
		dCount := 0
		if x.q.agg != nil {
			dCount = x.q.agg.distinct
		}
		x.aggSpill = &aggSpillState{
			groupDir:  make([][]spill.ChunkRef, parts),
			twoIntDir: make([][]spill.ChunkRef, parts),
			distDir:   make([][]spill.ChunkRef, dCount<<partitionBits),
			distDedup: make([][]spill.ChunkRef, dCount<<partitionBits),
			kdistDir:  make([][]spill.ChunkRef, dCount*parts),
		}
	}
	return x.aggSpill
}

func (st *aggSpillState) addFile(f spill.File) uint32 {
	st.mu.Lock()
	defer st.mu.Unlock()
	id := uint32(len(st.files))
	st.files = append(st.files, f)
	st.fileFinished = append(st.fileFinished, false)
	return id
}

func (st *aggSpillState) finishAllFiles() error {
	st.mu.Lock()
	files := st.files
	finished := st.fileFinished
	st.mu.Unlock()
	for i, f := range files {
		if f == nil || finished[i] {
			continue
		}
		if err := f.FinishWrite(); err != nil {
			return err
		}
		finished[i] = true
	}
	return nil
}

func (st *aggSpillState) close() {
	if st == nil {
		return
	}
	st.mu.Lock()
	files := st.files
	st.files = nil
	st.groupDir = nil
	st.twoIntDir = nil
	st.distDir = nil
	st.distDedup = nil
	st.kdistDir = nil
	st.mu.Unlock()
	for _, f := range files {
		if f != nil {
			_ = f.Close()
		}
	}
}

func (x *execution) recordSpillErr(err error) {
	if err == nil {
		return
	}
	e := err
	x.spillErr.CompareAndSwap(nil, &e)
}

func (x *execution) shouldSpill() bool {
	return x.spill != nil && x.budget != nil && x.budget.ShouldSpill()
}

func (x *execution) noteSpilled(bytes int64) {
	if bytes <= 0 {
		return
	}
	x.spilledBytes.Add(bytes)
	if x.budget != nil {
		x.budget.AddSpilled(bytes)
	}
}

func (x *execution) spillChunkTarget() int {
	chunk := spill.DefaultChunkBytes
	if x.budget != nil {
		if soft := x.budget.SoftLimit(); soft > 0 && soft < 8<<20 {
			chunk = min(chunk, 32<<10)
		}
	}
	return chunk
}

// enterGroupSpill transitions group aggregation onto disk once. Any in-RAM
// x.parts[p] already populated before ShouldSpill() fired are serialized to
// .lxsp and released immediately.
func (x *execution) enterGroupSpill() error {
	if x.spilling.Load() {
		return nil
	}
	st := x.ensureAggSpill()
	x.spillMu.Lock()
	defer x.spillMu.Unlock()
	if x.spilling.Load() {
		return nil
	}
	x.spilling.Store(true)
	if x.parts != nil {
		if err := x.flushInRAMPartsLocked(st); err != nil {
			x.recordSpillErr(err)
			return err
		}
	}
	return nil
}

type partChunkRef struct {
	part int
	ref  spill.ChunkRef
}

func recordFirstErr(dst *atomic.Pointer[error], err error) {
	if err == nil {
		return
	}
	e := err
	dst.CompareAndSwap(nil, &e)
}

func (x *execution) flushInRAMPartsLocked(st *aggSpillState) error {
	if len(x.parts) == 0 {
		return nil
	}
	plan := x.q.agg
	stride := len(plan.words)
	targetChunk := x.spillChunkTarget()
	workers := min(max(1, len(x.workers)), len(x.parts))

	var nextPart atomic.Int32
	var firstErr atomic.Pointer[error]

	flushWorker := func() {
		var f spill.File
		var fid uint32
		var recBuf, tailBuf []byte
		var pending []partChunkRef
		var rawBytes int64

		for {
			if firstErr.Load() != nil {
				break
			}
			p := int(nextPart.Add(1) - 1)
			if p >= len(x.parts) {
				break
			}
			gp := &x.parts[p]
			gp.mu.Lock()
			if gp.table == nil || gp.n == 0 {
				gp.release()
				gp.mu.Unlock()
				continue
			}
			if f == nil {
				var err error
				f, err = x.spill.Create(x.queryID, spill.OpAgg)
				if err != nil {
					gp.mu.Unlock()
					recordFirstErr(&firstErr, err)
					break
				}
				if err := f.InitHeader(spill.KindAggPartition); err != nil {
					_ = f.Close()
					f = nil
					gp.mu.Unlock()
					recordFirstErr(&firstErr, err)
					break
				}
				fid = st.addFile(f)
			}
			recBuf = recBuf[:0]
			rowsInChunk := uint32(0)
			flushChunk := func() error {
				if len(recBuf) == 0 {
					return nil
				}
				off, frameBytes, err := f.WriteFrame(uint32(p), rowsInChunk, recBuf)
				if err != nil {
					return err
				}
				x.noteSpilled(int64(frameBytes))
				pending = append(pending, partChunkRef{
					part: p,
					ref: spill.ChunkRef{
						Offset:   off,
						FileID:   fid,
						RowCount: rowsInChunk,
					},
				})
				rawBytes += int64(len(recBuf))
				recBuf = recBuf[:0]
				rowsInChunk = 0
				return nil
			}
			var writeErr error
			for g := 0; g < gp.n; g++ {
				var words []int64
				if stride > 0 {
					words = gp.words[g*stride : (g+1)*stride]
				}
				tailBuf = tailBuf[:0]
				if len(plan.states) != 0 {
					tailBuf = plan.appendStates(tailBuf, &gp.heap, words)
				}
				recBuf = appendKeyPartRecord(recBuf, gp.table.KeyHash(g), gp.table.Key(g), words, tailBuf)
				rowsInChunk++
				if len(recBuf) >= targetChunk {
					if writeErr = flushChunk(); writeErr != nil {
						break
					}
				}
			}
			if writeErr == nil {
				writeErr = flushChunk()
			}
			gp.release()
			gp.mu.Unlock()
			if writeErr != nil {
				recordFirstErr(&firstErr, writeErr)
				break
			}
		}

		if f != nil {
			if firstErr.Load() == nil {
				before := f.BytesWritten()
				if err := f.FinishWrite(); err != nil {
					recordFirstErr(&firstErr, err)
				} else {
					x.noteSpilled(f.BytesWritten() - before)
				}
			}
			st.mu.Lock()
			for _, pr := range pending {
				st.groupDir[pr.part] = append(st.groupDir[pr.part], pr.ref)
			}
			st.rawGroupBytes += rawBytes
			st.fileFinished[fid] = true
			st.mu.Unlock()
		}
	}

	if workers == 1 {
		flushWorker()
	} else {
		var wg sync.WaitGroup
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				flushWorker()
			}()
		}
		wg.Wait()
	}
	if ep := firstErr.Load(); ep != nil {
		return *ep
	}
	return nil
}

// appendKeyPartRecord encodes one record in the exact binary layout produced
// by vec.KeyPartitions.AddKey so groupPartition.merge reads it unchanged.
func appendKeyPartRecord(dst []byte, h uint64, key []byte, words []int64, tail []byte) []byte {
	payloadLen := len(key) + 8*len(words) + len(tail)
	var hdr [18]byte
	binary.LittleEndian.PutUint64(hdr[0:8], h)
	n := 8
	if payloadLen < 0x80 {
		hdr[8] = byte(payloadLen)
		n = 9
	} else {
		n += binary.PutUvarint(hdr[8:], uint64(payloadLen))
	}
	dst = append(dst, hdr[:n]...)
	dst = append(dst, key...)
	for _, w := range words {
		dst = binary.LittleEndian.AppendUint64(dst, uint64(w))
	}
	dst = append(dst, tail...)
	return dst
}

// spillStagedToDisk drains a worker's staged vec.KeyPartitions into its own
// worker-local .lxsp file (zero cross-worker lock contention) and frees the
// worker's stageArena immediately.
func (a *aggWorker) spillStagedToDisk() {
	if a.staged == nil || a.staged.Size() == 0 {
		return
	}
	x := a.w.x
	if err := x.enterGroupSpill(); err != nil {
		return
	}
	if a.sp == nil {
		a.sp = &aggWorkerSpill{}
	}
	sp := a.sp
	st := x.ensureAggSpill()
	if sp.groupSpill == nil {
		f, err := x.spill.Create(x.queryID, spill.OpAgg)
		if err != nil {
			x.recordSpillErr(err)
			return
		}
		if err := f.InitHeader(spill.KindAggPartition); err != nil {
			_ = f.Close()
			x.recordSpillErr(err)
			return
		}
		if err := f.AttachAccount(&a.acct); err != nil {
			_ = f.Close()
			x.recordSpillErr(err)
			return
		}
		sp.groupSpill = f
		sp.groupSpillID = st.addFile(f)
		x.noteSpilled(spill.FileHeaderSize)
	}

	targetChunk := x.spillChunkTarget()
	parts := a.staged.Partitions()
	type pendingRef struct {
		p   int
		ref spill.ChunkRef
		raw int64
	}
	var refs []pendingRef
	buf := sp.spillBuf[:0]
	for p := range parts {
		if a.staged.Len(p) == 0 {
			continue
		}
		if x.check() != nil {
			break
		}
		buf = buf[:0]
		rows := uint32(0)
		flush := func() bool {
			if len(buf) == 0 {
				return true
			}
			off, frameBytes, err := sp.groupSpill.WriteFrame(uint32(p), rows, buf)
			if err != nil {
				x.recordSpillErr(err)
				return false
			}
			x.noteSpilled(int64(frameBytes))
			refs = append(refs, pendingRef{
				p:   p,
				ref: spill.ChunkRef{Offset: off, FileID: sp.groupSpillID, RowCount: rows},
				raw: int64(len(buf)),
			})
			buf = buf[:0]
			rows = 0
			return true
		}
		var stop bool
		a.staged.Chunks(p, func(chunk []byte) {
			if stop || len(chunk) == 0 {
				return
			}
			if len(buf) > 0 && len(buf)+len(chunk) > targetChunk {
				if !flush() {
					stop = true
					return
				}
			}
			buf = append(buf, chunk...)
			rows++
		})
		if !stop {
			flush()
		}
	}
	sp.spillBuf = buf[:0]

	if len(refs) > 0 {
		st.mu.Lock()
		for _, r := range refs {
			st.groupDir[r.p] = append(st.groupDir[r.p], r.ref)
			st.rawGroupBytes += r.raw
		}
		st.mu.Unlock()
	}

	// Reclaim 100% of staged arena slabs immediately. Leave typedStageArena
	// intact while a drainOneIntWorkerToGeneric / drainTwoIntWorkerToGeneric
	// loop is still iterating over oneIntStaged or twoIntStaged.
	a.staged = nil
	if sp.stageArena != nil {
		sp.stageArena.Free()
	}
	if sp.typedStageArena != nil && a.oneIntStaged == nil && a.twoIntStaged == nil {
		sp.typedStageArena.Free()
	}
}

// enterDistinctSpill transitions exact distinct counting onto disk once,
// exporting any already-populated in-RAM x.dparts[i].set to .lxsp and freeing
// them immediately.
func (x *execution) enterDistinctSpill() error {
	if x.dSpilling.Load() {
		return nil
	}
	st := x.ensureAggSpill()
	x.spillMu.Lock()
	defer x.spillMu.Unlock()
	if x.dSpilling.Load() {
		return nil
	}
	x.dSpilling.Store(true)
	if len(x.dparts) > 0 {
		if err := x.flushInRAMDistinctLocked(st); err != nil {
			x.recordSpillErr(err)
			return err
		}
	}
	return nil
}

func (x *execution) flushInRAMDistinctLocked(st *aggSpillState) error {
	targetChunk := x.spillChunkTarget()
	workers := min(max(1, len(x.workers)), len(x.dparts))

	var nextPart atomic.Int32
	var firstErr atomic.Pointer[error]

	flushWorker := func() {
		var f spill.File
		var fid uint32
		var buf []byte
		var pending []partChunkRef

		for {
			if firstErr.Load() != nil {
				break
			}
			i := int(nextPart.Add(1) - 1)
			if i >= len(x.dparts) {
				break
			}
			dp := &x.dparts[i]
			dp.mu.Lock()
			if dp.set == nil || dp.set.Len() == 0 {
				if dp.set != nil {
					dp.set.Release()
					dp.set = nil
				}
				dp.acct.ReleaseAll()
				dp.mu.Unlock()
				continue
			}
			if f == nil {
				var err error
				f, err = x.spill.Create(x.queryID, spill.OpDistinct)
				if err != nil {
					dp.mu.Unlock()
					recordFirstErr(&firstErr, err)
					break
				}
				if err := f.InitHeader(spill.KindDistinctPartition); err != nil {
					_ = f.Close()
					f = nil
					dp.mu.Unlock()
					recordFirstErr(&firstErr, err)
					break
				}
				fid = st.addFile(f)
				x.noteSpilled(spill.FileHeaderSize)
			}
			buf = buf[:0]
			var count uint32
			var werr error
			flush := func() {
				if len(buf) == 0 || werr != nil {
					return
				}
				off, frameBytes, err := f.WriteFrame(uint32(i), count, buf)
				if err != nil {
					werr = err
					return
				}
				x.noteSpilled(int64(frameBytes))
				pending = append(pending, partChunkRef{
					part: i,
					ref:  spill.ChunkRef{Offset: off, FileID: fid, RowCount: count},
				})
				buf = buf[:0]
				count = 0
			}
			dp.set.Each(func(lo, hi uint64) {
				if werr != nil {
					return
				}
				buf = binary.LittleEndian.AppendUint64(buf, lo)
				buf = binary.LittleEndian.AppendUint64(buf, hi)
				count++
				if len(buf) >= targetChunk {
					flush()
				}
			})
			flush()
			dp.set.Release()
			dp.set = nil
			dp.acct.ReleaseAll()
			dp.mu.Unlock()
			if werr != nil {
				recordFirstErr(&firstErr, werr)
				break
			}
		}

		if f != nil {
			if firstErr.Load() == nil {
				before := f.BytesWritten()
				if err := f.FinishWrite(); err != nil {
					recordFirstErr(&firstErr, err)
				} else {
					x.noteSpilled(f.BytesWritten() - before)
				}
			}
			st.mu.Lock()
			for _, pr := range pending {
				st.distDedup[pr.part] = append(st.distDedup[pr.part], pr.ref)
			}
			st.fileFinished[fid] = true
			st.mu.Unlock()
		}
	}

	if workers == 1 {
		flushWorker()
	} else {
		var wg sync.WaitGroup
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				flushWorker()
			}()
		}
		wg.Wait()
	}
	if ep := firstErr.Load(); ep != nil {
		return *ep
	}
	return nil
}

func (a *aggWorker) ensureDistSpillFile(st *aggSpillState) (spill.File, uint32, bool) {
	if a.sp == nil {
		a.sp = &aggWorkerSpill{}
	}
	sp := a.sp
	if sp.distSpill != nil {
		return sp.distSpill, sp.distSpillID, true
	}
	x := a.w.x
	f, err := x.spill.Create(x.queryID, spill.OpDistinct)
	if err != nil {
		x.recordSpillErr(err)
		return nil, 0, false
	}
	if err := f.InitHeader(spill.KindDistinctPartition); err != nil {
		_ = f.Close()
		x.recordSpillErr(err)
		return nil, 0, false
	}
	if err := f.AttachAccount(&a.acct); err != nil {
		_ = f.Close()
		x.recordSpillErr(err)
		return nil, 0, false
	}
	sp.distSpill = f
	sp.distSpillID = st.addFile(f)
	x.noteSpilled(spill.FileHeaderSize)
	return f, sp.distSpillID, true
}

// spillDlogToDisk drains a worker's PairSize dlogs[d] into its worker-local
// distinct .lxsp file and frees a.sp.dlogArenas[d] immediately.
func (a *aggWorker) spillDlogToDisk(d int) {
	if d >= len(a.dlogs) || a.dlogs[d] == nil || a.dlogs[d].Size() == 0 {
		return
	}
	x := a.w.x
	if err := x.enterDistinctSpill(); err != nil {
		return
	}
	st := x.ensureAggSpill()
	f, fid, ok := a.ensureDistSpillFile(st)
	if !ok {
		return
	}
	sp := a.sp
	log := a.dlogs[d]
	targetChunk := x.spillChunkTarget()
	type pendingRef struct {
		idx int
		ref spill.ChunkRef
		raw int64
	}
	var refs []pendingRef
	buf := sp.spillBuf[:0]
	for p := range log.Partitions() {
		if log.Len(p) == 0 {
			continue
		}
		if x.check() != nil {
			break
		}
		buf = buf[:0]
		idx := d<<partitionBits | p
		flush := func() bool {
			if len(buf) == 0 {
				return true
			}
			rows := uint32(len(buf) / distinctRecord)
			off, frameBytes, err := f.WriteFrame(uint32(idx), rows, buf)
			if err != nil {
				x.recordSpillErr(err)
				return false
			}
			x.noteSpilled(int64(frameBytes))
			refs = append(refs, pendingRef{
				idx: idx,
				ref: spill.ChunkRef{Offset: off, FileID: fid, RowCount: rows},
				raw: int64(len(buf)),
			})
			buf = buf[:0]
			return true
		}
		var stop bool
		log.Chunks(p, func(chunk []byte) {
			if stop || len(chunk) == 0 {
				return
			}
			if len(buf) > 0 && len(buf)+len(chunk) > targetChunk {
				if !flush() {
					stop = true
					return
				}
			}
			buf = append(buf, chunk...)
		})
		if !stop {
			flush()
		}
	}
	sp.spillBuf = buf[:0]
	if len(refs) > 0 {
		st.mu.Lock()
		for _, r := range refs {
			st.distDir[r.idx] = append(st.distDir[r.idx], r.ref)
			st.rawDistBytes += r.raw
		}
		st.mu.Unlock()
	}
	if d < len(sp.dlogArenas) && sp.dlogArenas[d] != nil {
		sp.dlogArenas[d].Free()
		a.dlogs[d] = vec.NewKeyPartitions(sp.dlogArenas[d], partitionBits)
	}
}

// addDistinctKey appends a key-embedded distinct tuple partitioned by
// PartitionOf(groupKeyHash, x.partBits):
//
//	[8B keyHash][4B keyLen][keyBytes][8B valLo][8B valHi]
func (a *aggWorker) addDistinctKey(d int, keyHash uint64, key []byte, lo, hi uint64) {
	x := a.w.x
	if a.sp == nil {
		a.sp = &aggWorkerSpill{}
	}
	sp := a.sp
	if sp.kdlogs == nil {
		sp.kdlogs = make([]*vec.KeyPartitions, a.plan.distinct)
		sp.kdlogArenas = make([]*mem.Arena, a.plan.distinct)
	}
	if sp.kdlogs[d] == nil {
		sp.kdlogArenas[d] = mem.NewArenaWithBudget(x.budget, x.op)
		sp.kdlogs[d] = vec.NewKeyPartitions(sp.kdlogArenas[d], x.partBits)
	}
	rec := sp.krec[:0]
	rec = binary.LittleEndian.AppendUint32(rec, uint32(len(key)))
	rec = append(rec, key...)
	rec = binary.LittleEndian.AppendUint64(rec, lo)
	rec = binary.LittleEndian.AppendUint64(rec, hi)
	sp.krec = rec
	sp.kdlogs[d].Add(keyHash, rec)

	share := max(64<<10, x.limits.StageBudget/len(x.workers))
	if sp.kdlogs[d].Size() > share || (sp.kdlogs[d].Size() >= 128<<10 && x.shouldSpill()) {
		a.spillKdlogToDisk(d)
	}
}

func (a *aggWorker) spillKdlogToDisk(d int) {
	if a.sp == nil || d >= len(a.sp.kdlogs) || a.sp.kdlogs[d] == nil || a.sp.kdlogs[d].Size() == 0 {
		return
	}
	x := a.w.x
	st := x.ensureAggSpill()
	f, fid, ok := a.ensureDistSpillFile(st)
	if !ok {
		return
	}
	sp := a.sp
	log := sp.kdlogs[d]
	parts := 1 << x.partBits
	targetChunk := x.spillChunkTarget()
	type pendingRef struct {
		idx int
		ref spill.ChunkRef
		raw int64
	}
	var refs []pendingRef
	buf := sp.spillBuf[:0]
	for p := range log.Partitions() {
		if log.Len(p) == 0 {
			continue
		}
		if x.check() != nil {
			break
		}
		buf = buf[:0]
		idx := d*parts + p
		rows := uint32(0)
		flush := func() bool {
			if len(buf) == 0 {
				return true
			}
			off, frameBytes, err := f.WriteFrame(uint32(idx), rows, buf)
			if err != nil {
				x.recordSpillErr(err)
				return false
			}
			x.noteSpilled(int64(frameBytes))
			refs = append(refs, pendingRef{
				idx: idx,
				ref: spill.ChunkRef{Offset: off, FileID: fid, RowCount: rows},
				raw: int64(len(buf)),
			})
			buf = buf[:0]
			rows = 0
			return true
		}
		var stop bool
		log.Chunks(p, func(chunk []byte) {
			if stop || len(chunk) == 0 {
				return
			}
			if len(buf) > 0 && len(buf)+len(chunk) > targetChunk {
				if !flush() {
					stop = true
					return
				}
			}
			buf = append(buf, chunk...)
			rows++
		})
		if !stop {
			flush()
		}
	}
	sp.spillBuf = buf[:0]
	if len(refs) > 0 {
		st.mu.Lock()
		for _, r := range refs {
			st.kdistDir[r.idx] = append(st.kdistDir[r.idx], r.ref)
			st.rawDistBytes += r.raw
		}
		st.mu.Unlock()
	}
	if d < len(sp.kdlogArenas) && sp.kdlogArenas[d] != nil {
		sp.kdlogArenas[d].Free()
		sp.kdlogs[d] = vec.NewKeyPartitions(sp.kdlogArenas[d], x.partBits)
	}
}

// checkKeyEmbedded switches exact distinct counting to key-embedded tuples
// once sharedGroups exceeds SoftLimit/4 so sharedGroups stays strictly bounded.
func (x *execution) checkKeyEmbedded() {
	if x.spill == nil || x.budget == nil || x.shared == nil || x.keyEmbedded.Load() {
		return
	}
	if x.q.agg == nil || x.q.agg.chart != nil || len(x.q.agg.keys) == 0 {
		return
	}
	soft := x.budget.SoftLimit()
	if soft <= 0 {
		return
	}
	if int64(x.shared.held()) > soft/4 {
		x.keyEmbedded.Store(true)
		_ = x.enterGroupSpill()
	}
}

func (x *execution) mergerSlots(totalRawBytes int64, partitions int) int {
	slots := len(x.workers)
	if x.budget == nil {
		return slots
	}
	soft := x.budget.SoftLimit()
	if soft <= 0 {
		return slots
	}
	estPart := max(int64(2<<20), (totalRawBytes/int64(max(1, partitions)))*2)
	allowed := int(soft / estPart)
	if allowed < 1 {
		allowed = 1
	}
	return min(slots, allowed)
}

func (x *execution) maxPartitionBytes(slots int) int64 {
	if x.budget == nil {
		return 0
	}
	soft := x.budget.SoftLimit()
	if soft <= 0 {
		return 0
	}
	return max(int64(1<<20), soft/int64(max(1, slots)))
}

// finishSpilledGroups merges all spilled (and remaining staged) group
// partitions one at a time across M bounded-RAM mergers, recursively
// sub-partitioning any skewed partition that exceeds SoftLimit/M.
func (x *execution) finishSpilledGroups(ws []*worker, floats []bool, distinct [][]int64) error {
	if err := x.enterGroupSpill(); err != nil {
		return err
	}
	// Drain all remaining worker tables and staged buffers onto disk and free
	// worker arenas before starting Stage 2 mergers.
	for _, w := range ws {
		w.agg.spill()
		w.agg.spillStagedToDisk()
		w.agg.freeWorkerAggRAM()
	}
	if err := x.check(); err != nil {
		return err
	}
	st := x.aggSpill
	if x.parts != nil {
		x.spillMu.Lock()
		flushErr := x.flushInRAMPartsLocked(st)
		x.spillMu.Unlock()
		if flushErr != nil {
			return flushErr
		}
	}
	if err := st.finishAllFiles(); err != nil {
		return err
	}

	parts := 1 << x.partBits
	slots := x.mergerSlots(st.rawGroupBytes, parts)
	maxPartMem := x.maxPartitionBytes(slots)

	return forEachChecked(x.ctx, x.budget, parts, slots, func(slot, p int) error {
		refs := st.groupDir[p]
		if len(refs) == 0 {
			return nil
		}
		m := x.merger(slot)
		return m.mergeSpilledGroupPartition(x, st.files, refs, floats, distinct, maxPartMem, 0)
	})
}

func (m *merger) resetOwnForNextPartition(x *execution) {
	m.own.release()
	m.own.heap.drop()
	m.arena.Free()
	m.own.acct = mem.NewAccount(x.budget, x.op)
	m.own.heap.init(m.arena)
	m.own.table = vec.NewByteTable(m.arena)
}

func (m *merger) mergeSpilledGroupPartition(
	x *execution,
	files []spill.File,
	refs []spill.ChunkRef,
	floats []bool,
	distinct [][]int64,
	maxPartMem int64,
	depth int,
) error {
	plan := x.q.agg
	m.resetOwnForNextPartition(x)
	gp := &m.own

	var dst, stored, scratch []byte
	for idx, ref := range refs {
		if err := x.check(); err != nil {
			m.resetOwnForNextPartition(x)
			return err
		}
		var err error
		_, dst, stored, scratch, err = spill.ReadFrameAtScratch(files[ref.FileID], ref.Offset, dst, stored, scratch)
		if err != nil {
			m.resetOwnForNextPartition(x)
			return err
		}
		if err := gp.merge(plan, dst, m.arena, &m.lookup, false, x); err != nil {
			m.resetOwnForNextPartition(x)
			return err
		}
		// Recursive skew protection: if one partition outgrows SoftLimit/M,
		// re-partition it by the next 8 bits of wyhash into 256 sub-partitions
		// on disk and merge sequentially.
		if depth < 2 && maxPartMem > 0 && idx+1 < len(refs) && int64(gp.held()+m.arena.Size()) > maxPartMem {
			return m.skewSplitGroupPartition(x, files, refs[idx+1:], floats, distinct, maxPartMem, depth)
		}
	}
	if gp.n > 0 {
		if err := m.emit(x, gp.table, gp.words, &gp.heap, 0, gp.n, floats, distinct); err != nil {
			m.resetOwnForNextPartition(x)
			return err
		}
	}
	m.resetOwnForNextPartition(x)
	return x.check()
}

func (m *merger) skewSplitGroupPartition(
	x *execution,
	files []spill.File,
	remaining []spill.ChunkRef,
	floats []bool,
	distinct [][]int64,
	maxPartMem int64,
	depth int,
) error {
	plan := x.q.agg
	stride := len(plan.words)
	shift := uint(24 - 8*depth) // depth 0 -> bits [24..31], depth 1 -> bits [16..23]

	subFile, err := x.spill.Create(x.queryID, spill.OpAgg)
	if err != nil {
		return err
	}
	defer subFile.Close()
	if err := subFile.InitHeader(spill.KindAggPartition); err != nil {
		return err
	}
	x.noteSpilled(spill.FileHeaderSize)

	var subDir [256][]spill.ChunkRef
	var subBufs [256][]byte
	const subFlushTarget = 8 << 10
	flushSub := func(sp int) error {
		if len(subBufs[sp]) == 0 {
			return nil
		}
		off, frameBytes, err := subFile.WriteFrame(uint32(sp), 1, subBufs[sp])
		if err != nil {
			return err
		}
		x.noteSpilled(int64(frameBytes))
		subDir[sp] = append(subDir[sp], spill.ChunkRef{Offset: off, FileID: 0, RowCount: 1})
		subBufs[sp] = subBufs[sp][:0]
		return nil
	}

	// 1. Serialize already-accumulated groups in m.own into sub-partitions.
	gp := &m.own
	var tailBuf []byte
	for g := 0; g < gp.n; g++ {
		h := gp.table.KeyHash(g)
		sp := int((h >> shift) & 0xFF)
		var words []int64
		if stride > 0 {
			words = gp.words[g*stride : (g+1)*stride]
		}
		tailBuf = tailBuf[:0]
		if len(plan.states) != 0 {
			tailBuf = plan.appendStates(tailBuf, &gp.heap, words)
		}
		subBufs[sp] = appendKeyPartRecord(subBufs[sp], h, gp.table.Key(g), words, tailBuf)
		if len(subBufs[sp]) >= subFlushTarget {
			if err := flushSub(sp); err != nil {
				m.resetOwnForNextPartition(x)
				return err
			}
		}
	}
	m.resetOwnForNextPartition(x)

	// 2. Re-partition remaining chunks of the skewed partition.
	var dst, stored, scratch []byte
	for _, ref := range remaining {
		if err := x.check(); err != nil {
			return err
		}
		_, dst, stored, scratch, err = spill.ReadFrameAtScratch(files[ref.FileID], ref.Offset, dst, stored, scratch)
		if err != nil {
			return err
		}
		for at := 0; at < len(dst); {
			h, _, end := vec.RecordAt(dst, at)
			sp := int((h >> shift) & 0xFF)
			subBufs[sp] = append(subBufs[sp], dst[at:end]...)
			at = end
			if len(subBufs[sp]) >= subFlushTarget {
				if err := flushSub(sp); err != nil {
					return err
				}
			}
		}
	}
	for sp := range 256 {
		if err := flushSub(sp); err != nil {
			return err
		}
		subBufs[sp] = nil
	}
	before := subFile.BytesWritten()
	if err := subFile.FinishWrite(); err != nil {
		return err
	}
	x.noteSpilled(subFile.BytesWritten() - before)

	// 3. Merge each sub-partition sequentially.
	subFiles := []spill.File{subFile}
	for sp := range 256 {
		if len(subDir[sp]) == 0 {
			continue
		}
		if err := m.mergeSpilledGroupPartition(x, subFiles, subDir[sp], floats, distinct, maxPartMem, depth+1); err != nil {
			return err
		}
	}
	return nil
}

// mergeSpilledDistinct counts exact distinct values from spilled .lxsp
// PairSize chunks (plus any pre-spill dedup sets exported from x.dparts).
func (x *execution) mergeSpilledDistinct(ws []*worker) ([][]int64, error) {
	plan := x.q.agg
	// Drain all remaining worker dlogs onto disk and reclaim dlog arenas.
	for _, w := range ws {
		for d := range w.agg.dlogs {
			w.agg.spillDlogToDisk(d)
		}
		w.agg.freeWorkerDlogRAM()
	}
	if err := x.check(); err != nil {
		return nil, err
	}
	st := x.aggSpill
	if len(x.dparts) > 0 {
		x.spillMu.Lock()
		flushErr := x.flushInRAMDistinctLocked(st)
		x.spillMu.Unlock()
		if flushErr != nil {
			return nil, flushErr
		}
	}
	if err := st.finishAllFiles(); err != nil {
		return nil, err
	}

	groups := 1
	if x.shared != nil {
		groups = int(x.shared.count.Load())
	}
	totalParts := plan.distinct << partitionBits
	slots := x.mergerSlots(st.rawDistBytes, totalParts)
	maxSetMem := x.maxPartitionBytes(slots)

	err := forEachChecked(x.ctx, x.budget, totalParts, slots, func(slot, i int) error {
		d, _ := i>>partitionBits, i&(1<<partitionBits-1)
		refs := st.distDir[i]
		dedupRefs := st.distDedup[i]
		if len(refs) == 0 && len(dedupRefs) == 0 {
			return nil
		}
		m := x.merger(slot)
		if m.set == nil {
			m.set = vec.NewHashSet128()
			if err := m.usersAcct.ReserveNow(int64(plan.distinct * groups * 8)); err != nil {
				return err
			}
			m.users = make([][]int64, plan.distinct)
			for dd := range m.users {
				m.users[dd] = make([]int64, groups)
			}
		}
		return m.mergeSpilledDistinctPartition(x, d, st.files, dedupRefs, refs, maxSetMem, 0)
	})
	if err != nil {
		return nil, err
	}

	out := make([][]int64, plan.distinct)
	for d := range out {
		out[d] = make([]int64, groups)
		for i := range x.mergers {
			if x.mergers[i].users == nil {
				continue
			}
			for g, n := range x.mergers[i].users[d] {
				out[d][g] += n
			}
		}
		for _, w := range ws {
			if w.agg.users == nil {
				continue
			}
			for g, n := range w.agg.users[d] {
				out[d][g] += n
			}
		}
	}
	return out, nil
}

func (m *merger) mergeSpilledDistinctPartition(
	x *execution,
	d int,
	files []spill.File,
	dedupRefs, refs []spill.ChunkRef,
	maxSetMem int64,
	depth int,
) error {
	m.set.Clear()
	if maxSetMem > 0 && int64(m.set.Retained()) > maxSetMem {
		m.set.Release()
		m.set = vec.NewHashSet128()
		_ = m.setAcct.SetNow(int64(m.set.Retained()))
	}

	var dst, stored, scratch []byte
	for _, ref := range dedupRefs {
		if err := x.check(); err != nil {
			return err
		}
		var err error
		_, dst, stored, scratch, err = spill.ReadFrameAtScratch(files[ref.FileID], ref.Offset, dst, stored, scratch)
		if err != nil {
			return err
		}
		for at := 0; at+16 <= len(dst); at += 16 {
			m.set.Add(binary.LittleEndian.Uint64(dst[at:]), binary.LittleEndian.Uint64(dst[at+8:]))
		}
	}
	for idx, ref := range refs {
		if err := x.check(); err != nil {
			return err
		}
		var err error
		_, dst, stored, scratch, err = spill.ReadFrameAtScratch(files[ref.FileID], ref.Offset, dst, stored, scratch)
		if err != nil {
			return err
		}
		m.users[d], err = countDistinct(m.set, dst, m.users[d], &m.setAcct, x)
		if err != nil {
			return err
		}
		// Skew protection: if HashSet128 exceeds SoftLimit/M, sub-partition
		// remaining distinct pairs + current dedup set by high bits of hi.
		if depth < 2 && maxSetMem > 0 && idx+1 < len(refs) && int64(m.set.Retained()) > maxSetMem {
			return m.skewSplitDistinctPartition(x, d, files, refs[idx+1:], maxSetMem, depth)
		}
	}
	// Release oversized set between partitions.
	if maxSetMem > 0 && int64(m.set.Retained()) > maxSetMem/2 {
		m.set.Release()
		m.set = vec.NewHashSet128()
		_ = m.setAcct.SetNow(int64(m.set.Retained()))
	}
	return nil
}

func (m *merger) skewSplitDistinctPartition(
	x *execution,
	d int,
	files []spill.File,
	remaining []spill.ChunkRef,
	maxSetMem int64,
	depth int,
) error {
	shift := uint(32 - 8*depth) // partition by bits of hi (independent of mixedLo)
	subFile, err := x.spill.Create(x.queryID, spill.OpDistinct)
	if err != nil {
		return err
	}
	defer subFile.Close()
	if err := subFile.InitHeader(spill.KindDistinctPartition); err != nil {
		return err
	}
	x.noteSpilled(spill.FileHeaderSize)

	var dedupDir [256][]spill.ChunkRef
	var recDir [256][]spill.ChunkRef
	var dedupBufs [256][]byte
	var recBufs [256][]byte
	const subFlush = 8 << 10

	flushDedup := func(sp int) error {
		if len(dedupBufs[sp]) == 0 {
			return nil
		}
		off, fb, err := subFile.WriteFrame(uint32(sp), uint32(len(dedupBufs[sp])/16), dedupBufs[sp])
		if err != nil {
			return err
		}
		x.noteSpilled(int64(fb))
		dedupDir[sp] = append(dedupDir[sp], spill.ChunkRef{Offset: off, FileID: 0})
		dedupBufs[sp] = dedupBufs[sp][:0]
		return nil
	}
	flushRec := func(sp int) error {
		if len(recBufs[sp]) == 0 {
			return nil
		}
		off, fb, err := subFile.WriteFrame(uint32(sp), uint32(len(recBufs[sp])/distinctRecord), recBufs[sp])
		if err != nil {
			return err
		}
		x.noteSpilled(int64(fb))
		recDir[sp] = append(recDir[sp], spill.ChunkRef{Offset: off, FileID: 0})
		recBufs[sp] = recBufs[sp][:0]
		return nil
	}

	var werr error
	m.set.Each(func(lo, hi uint64) {
		if werr != nil {
			return
		}
		sp := int((hi >> shift) & 0xFF)
		dedupBufs[sp] = binary.LittleEndian.AppendUint64(dedupBufs[sp], lo)
		dedupBufs[sp] = binary.LittleEndian.AppendUint64(dedupBufs[sp], hi)
		if len(dedupBufs[sp]) >= subFlush {
			werr = flushDedup(sp)
		}
	})
	if werr != nil {
		return werr
	}
	m.set.Release()
	m.set = vec.NewHashSet128()
	_ = m.setAcct.SetNow(int64(m.set.Retained()))

	var dst, stored, scratch []byte
	for _, ref := range remaining {
		_, dst, stored, scratch, err = spill.ReadFrameAtScratch(files[ref.FileID], ref.Offset, dst, stored, scratch)
		if err != nil {
			return err
		}
		for at := 0; at+distinctRecord <= len(dst); at += distinctRecord {
			hi := binary.LittleEndian.Uint64(dst[at+9:])
			sp := int((hi >> shift) & 0xFF)
			recBufs[sp] = append(recBufs[sp], dst[at:at+distinctRecord]...)
			if len(recBufs[sp]) >= subFlush {
				if err := flushRec(sp); err != nil {
					return err
				}
			}
		}
	}
	for sp := range 256 {
		if err := flushDedup(sp); err != nil {
			return err
		}
		if err := flushRec(sp); err != nil {
			return err
		}
		dedupBufs[sp], recBufs[sp] = nil, nil
	}
	before := subFile.BytesWritten()
	if err := subFile.FinishWrite(); err != nil {
		return err
	}
	x.noteSpilled(subFile.BytesWritten() - before)

	subFiles := []spill.File{subFile}
	for sp := range 256 {
		if len(recDir[sp]) == 0 {
			continue
		}
		if err := m.mergeSpilledDistinctPartition(x, d, subFiles, dedupDir[sp], recDir[sp], maxSetMem, depth+1); err != nil {
			return err
		}
	}
	return nil
}

// finishKeyEmbeddedAggregate resolves both aggregates and exact distinct counts
// in a single partition-by-partition pass once sharedGroups crossed SoftLimit/4.
// Both group keys and distinct pairs are bounded to 1/(1<<partBits) of state.
func (x *execution) finishKeyEmbeddedAggregate(ws []*worker, floats []bool) error {
	if err := x.enterGroupSpill(); err != nil {
		return err
	}
	plan := x.q.agg
	parts := 1 << x.partBits
	st := x.ensureAggSpill()

	// 1. Drain remaining worker tables, staged logs, and kdlogs onto disk
	// BEFORE finishing worker spill files.
	for _, w := range ws {
		w.agg.spill()
		w.agg.spillStagedToDisk()
		if w.agg.sp != nil {
			for d := range w.agg.sp.kdlogs {
				w.agg.spillKdlogToDisk(d)
			}
		}
	}
	if err := x.check(); err != nil {
		return err
	}
	if x.parts != nil {
		x.spillMu.Lock()
		flushErr := x.flushInRAMPartsLocked(st)
		x.spillMu.Unlock()
		if flushErr != nil {
			return flushErr
		}
	}
	if err := st.finishAllFiles(); err != nil {
		return err
	}

	// 2. Convert any pre-switch sharedGroups entries + pre-switch PairSize
	// dlogs / spilled distDir into key-embedded kdistDir and groupDir (for
	// sharedOnly keys), then immediately free x.shared, x.dparts, and worker RAM.
	if err := x.convertPreSwitchDistinct(ws, st); err != nil {
		return err
	}
	for _, w := range ws {
		w.agg.freeWorkerAggRAM()
		w.agg.freeWorkerDlogRAM()
	}
	if err := x.check(); err != nil {
		return err
	}

	slots := x.mergerSlots(st.rawGroupBytes+st.rawDistBytes, parts)
	maxPartMem := x.maxPartitionBytes(slots)

	return forEachChecked(x.ctx, x.budget, parts, slots, func(slot, p int) error {
		gRefs := st.groupDir[p]
		hasDist := false
		for d := range plan.distinct {
			if len(st.kdistDir[d*parts+p]) > 0 {
				hasDist = true
				break
			}
		}
		if len(gRefs) == 0 && !hasDist {
			return nil
		}
		m := x.merger(slot)
		if m.set == nil {
			m.set = vec.NewHashSet128()
		}
		m.resetOwnForNextPartition(x)
		gp := &m.own

		var dst, stored, scratch []byte
		for _, ref := range gRefs {
			if err := x.check(); err != nil {
				m.resetOwnForNextPartition(x)
				return err
			}
			var err error
			_, dst, stored, scratch, err = spill.ReadFrameAtScratch(st.files[ref.FileID], ref.Offset, dst, stored, scratch)
			if err != nil {
				m.resetOwnForNextPartition(x)
				return err
			}
			if err := gp.merge(plan, dst, m.arena, &m.lookup, false, x); err != nil {
				m.resetOwnForNextPartition(x)
				return err
			}
		}

		stride := len(plan.words)
		localDistinct := make([][]int64, plan.distinct)
		for d := range plan.distinct {
			localDistinct[d] = make([]int64, gp.n)
			m.set.Clear()
			if maxPartMem > 0 && int64(m.set.Retained()) > maxPartMem {
				m.set.Release()
				m.set = vec.NewHashSet128()
			}
			for _, ref := range st.kdistDir[d*parts+p] {
				if err := x.check(); err != nil {
					m.resetOwnForNextPartition(x)
					return err
				}
				var err error
				_, dst, stored, scratch, err = spill.ReadFrameAtScratch(st.files[ref.FileID], ref.Offset, dst, stored, scratch)
				if err != nil {
					m.resetOwnForNextPartition(x)
					return err
				}
				for at := 0; at < len(dst); {
					h, start, end := vec.RecordAt(dst, at)
					at = end
					rec := dst[start:end]
					if len(rec) < 4+16 {
						continue
					}
					kLen := int(binary.LittleEndian.Uint32(rec[0:4]))
					if 4+kLen+16 > len(rec) {
						continue
					}
					key := rec[4 : 4+kLen]
					lo := binary.LittleEndian.Uint64(rec[4+kLen:])
					hi := binary.LittleEndian.Uint64(rec[4+kLen+8:])
					g := gp.table.IDHashed(key, h)
					if g == gp.n {
						gp.n++
						if stride > 0 {
							gp.words = append(wordPool.Grow(gp.words, stride), plan.init...)
						}
						for dd := range localDistinct {
							localDistinct[dd] = append(localDistinct[dd], 0)
						}
					}
					if m.set.Add(lo^vec.Mix64(uint64(g)+1), hi) {
						localDistinct[d][g]++
					}
				}
				if x.budget != nil {
					_ = m.setAcct.SetNow(int64(m.set.Retained()))
				}
			}
		}

		// Point each group's wordGroup slot to its partition-local index g.
		if plan.group >= 0 && stride > 0 {
			for g := 0; g < gp.n; g++ {
				gp.words[g*stride+plan.group] = int64(g)
			}
		}
		if gp.n > 0 {
			if err := m.emit(x, gp.table, gp.words, &gp.heap, 0, gp.n, floats, localDistinct); err != nil {
				m.resetOwnForNextPartition(x)
				return err
			}
		}
		m.resetOwnForNextPartition(x)
		if maxPartMem > 0 && int64(m.set.Retained()) > maxPartMem/2 {
			m.set.Release()
			m.set = vec.NewHashSet128()
			_ = m.setAcct.SetNow(int64(m.set.Retained()))
		}
		return x.check()
	})
}

func (x *execution) convertPreSwitchDistinct(ws []*worker, st *aggSpillState) error {
	if x.shared == nil {
		return nil
	}
	count := int(x.shared.count.Load())
	if count == 0 {
		x.shared.release()
		x.budget.Release(sharedGroupBytes)
		x.shared = nil
		return nil
	}

	// Build temporary globalID -> (keyHash, keyBytes) lookup from x.shared
	// (capped at <= SoftLimit/4).
	type groupKeyInfo struct {
		hash uint64
		key  []byte
	}
	byID := make([]groupKeyInfo, count)
	for i := range x.shared.shards {
		sh := &x.shared.shards[i]
		if sh.table == nil {
			continue
		}
		for local := 0; local < sh.table.Len(); local++ {
			gid := int(sh.global(local))
			if gid < count {
				byID[gid] = groupKeyInfo{
					hash: sh.table.KeyHash(local),
					key:  sh.table.Key(local),
				}
			}
		}
	}

	plan := x.q.agg
	parts := 1 << x.partBits
	targetChunk := x.spillChunkTarget()

	// If sharedOnly, ensure every pre-switch group key is present in groupDir
	// (even if it had 0 non-null distinct values).
	if plan.sharedOnly {
		gf, err := x.spill.Create(x.queryID, spill.OpAgg)
		if err != nil {
			return err
		}
		if err := gf.InitHeader(spill.KindAggPartition); err != nil {
			_ = gf.Close()
			return err
		}
		gfid := st.addFile(gf)
		x.noteSpilled(spill.FileHeaderSize)
		pBufs := make([][]byte, parts)
		for gid := range byID {
			if byID[gid].key == nil {
				continue
			}
			p := vec.PartitionOf(byID[gid].hash, x.partBits)
			pBufs[p] = appendKeyPartRecord(pBufs[p], byID[gid].hash, byID[gid].key, plan.init, nil)
			if len(pBufs[p]) >= targetChunk {
				off, fb, err := gf.WriteFrame(uint32(p), 1, pBufs[p])
				if err != nil {
					return err
				}
				x.noteSpilled(int64(fb))
				st.groupDir[p] = append(st.groupDir[p], spill.ChunkRef{Offset: off, FileID: gfid, RowCount: 1})
				st.rawGroupBytes += int64(len(pBufs[p]))
				pBufs[p] = pBufs[p][:0]
			}
		}
		for p := range parts {
			if len(pBufs[p]) == 0 {
				continue
			}
			off, fb, err := gf.WriteFrame(uint32(p), 1, pBufs[p])
			if err != nil {
				return err
			}
			x.noteSpilled(int64(fb))
			st.groupDir[p] = append(st.groupDir[p], spill.ChunkRef{Offset: off, FileID: gfid, RowCount: 1})
			st.rawGroupBytes += int64(len(pBufs[p]))
		}
		before := gf.BytesWritten()
		if err := gf.FinishWrite(); err != nil {
			return err
		}
		x.noteSpilled(gf.BytesWritten() - before)
		st.fileFinished[gfid] = true
	}

	// Re-emit all pre-switch PairSize records (from worker dlogs and any
	// already-spilled distDir) into key-embedded kdistDir.
	if err := st.finishAllFiles(); err != nil {
		return err
	}
	kf, err := x.spill.Create(x.queryID, spill.OpDistinct)
	if err != nil {
		return err
	}
	if err := kf.InitHeader(spill.KindDistinctPartition); err != nil {
		_ = kf.Close()
		return err
	}
	kfid := st.addFile(kf)
	x.noteSpilled(spill.FileHeaderSize)

	for d := range plan.distinct {
		pBufs := make([][]byte, parts)
		flushP := func(p int) error {
			if len(pBufs[p]) == 0 {
				return nil
			}
			idx := d*parts + p
			off, fb, err := kf.WriteFrame(uint32(idx), 1, pBufs[p])
			if err != nil {
				return err
			}
			x.noteSpilled(int64(fb))
			st.kdistDir[idx] = append(st.kdistDir[idx], spill.ChunkRef{Offset: off, FileID: kfid, RowCount: 1})
			st.rawDistBytes += int64(len(pBufs[p]))
			pBufs[p] = pBufs[p][:0]
			return nil
		}
		emitPairChunk := func(chunk []byte) error {
			for at := 0; at+distinctRecord <= len(chunk); at += distinctRecord {
				mixedLo := binary.LittleEndian.Uint64(chunk[at:])
				hi := binary.LittleEndian.Uint64(chunk[at+9:])
				gid := binary.LittleEndian.Uint32(chunk[at+17:])
				if int(gid) >= count || byID[gid].key == nil {
					continue
				}
				lo := mixedLo ^ vec.Mix64(uint64(gid)+1)
				info := byID[gid]
				p := vec.PartitionOf(info.hash, x.partBits)
				pBufs[p] = appendKeyEmbeddedDistinct(pBufs[p], info.hash, info.key, lo, hi)
				if len(pBufs[p]) >= targetChunk {
					if err := flushP(p); err != nil {
						return err
					}
				}
			}
			return nil
		}
		// 1. Worker in-memory dlogs[d].
		for _, w := range ws {
			if d >= len(w.agg.dlogs) || w.agg.dlogs[d] == nil {
				continue
			}
			var chunkErr error
			for p := range w.agg.dlogs[d].Partitions() {
				w.agg.dlogs[d].Chunks(p, func(chunk []byte) {
					if chunkErr != nil {
						return
					}
					chunkErr = emitPairChunk(chunk)
				})
				if chunkErr != nil {
					return chunkErr
				}
			}
		}
		// 2. Any already-spilled distDir[d<<partitionBits | p].
		var dst, stored, scratch []byte
		for p := range 1 << partitionBits {
			idx := d<<partitionBits | p
			for _, ref := range st.distDir[idx] {
				_, dst, stored, scratch, err = spill.ReadFrameAtScratch(st.files[ref.FileID], ref.Offset, dst, stored, scratch)
				if err != nil {
					return err
				}
				if err := emitPairChunk(dst); err != nil {
					return err
				}
			}
			st.distDir[idx] = nil
		}
		for p := range parts {
			if err := flushP(p); err != nil {
				return err
			}
		}
	}
	before := kf.BytesWritten()
	if err := kf.FinishWrite(); err != nil {
		return err
	}
	x.noteSpilled(kf.BytesWritten() - before)
	st.fileFinished[kfid] = true

	// Release x.shared and x.dparts immediately to reclaim RAM before Stage 2.
	x.shared.release()
	x.budget.Release(sharedGroupBytes)
	x.shared = nil
	for i := range x.dparts {
		if x.dparts[i].set != nil {
			x.dparts[i].set.Release()
			x.dparts[i].set = nil
		}
		x.dparts[i].acct.ReleaseAll()
	}
	x.dparts = nil
	return nil
}

func appendKeyEmbeddedDistinct(dst []byte, keyHash uint64, key []byte, lo, hi uint64) []byte {
	payloadLen := 4 + len(key) + 16
	var hdr [18]byte
	binary.LittleEndian.PutUint64(hdr[0:8], keyHash)
	n := 8
	if payloadLen < 0x80 {
		hdr[8] = byte(payloadLen)
		n = 9
	} else {
		n += binary.PutUvarint(hdr[8:], uint64(payloadLen))
	}
	dst = append(dst, hdr[:n]...)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(key)))
	dst = append(dst, key...)
	dst = binary.LittleEndian.AppendUint64(dst, lo)
	dst = binary.LittleEndian.AppendUint64(dst, hi)
	return dst
}

func (a *aggWorker) freeWorkerAggRAM() {
	if a.table != nil {
		a.table.Release()
		a.table = nil
	}
	if a.words != nil {
		wordPool.Put(a.words)
		a.words = nil
	}
	a.global = nil
	a.groups = 0
	a.staged = nil
	if a.sp != nil {
		if a.sp.tableArena != nil {
			a.heap.drop()
			a.sp.tableArena.Free()
			a.heap.init(a.sp.tableArena)
		}
		if a.sp.stageArena != nil {
			a.sp.stageArena.Free()
		}
		a.sp.spillBuf = nil
	}
	_ = a.acct.SetNow(0)
}

func (a *aggWorker) freeWorkerDlogRAM() {
	for d := range a.dlogs {
		a.dlogs[d] = nil
	}
	if a.sp == nil {
		return
	}
	for d := range a.sp.dlogArenas {
		if a.sp.dlogArenas[d] != nil {
			a.sp.dlogArenas[d].Free()
		}
	}
	for d := range a.sp.kdlogs {
		a.sp.kdlogs[d] = nil
	}
	for d := range a.sp.kdlogArenas {
		if a.sp.kdlogArenas[d] != nil {
			a.sp.kdlogArenas[d].Free()
		}
	}
}
