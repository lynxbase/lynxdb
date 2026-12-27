package part

import (
	"cmp"
	"encoding/binary"
	"hash/crc32"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	heavyColumnBytes       = 16 << 10
	minParallelBlockBytes  = 256 << 10
	bytesPerParallelWorker = 512 << 10
	maxParallelColWorkers  = 8
	maxColWorkerBytes      = 8 << 20
)

var colWorkerPool = mem.Pool[writerBuffers]{Reset: func(b *writerBuffers) bool {
	return resetWriterBuffers(b, maxColWorkerBytes)
}}

type colEncodeResult struct {
	worker       int16
	hasTokens    bool
	sharedFilter bool
	singleToken  bool
	ngOverflow   bool
	entIdx       int32
	ixColIdx     int32
	smallColIdx  int32
	pwcSnapIdx   int32
	chunkFrom    int
	chunkTo      int
	tokFrom      int
	tokTo        int
	ngFrom       int
	ngTo         int
	ngChars      tokenfilter.ByteMask
	idxFrom      int
	idxTo        int
	pfFrom       int
	pfTo         int
	blobFrom     int
	blobTo       int
}

func columnWeight(c *shred.Column) int {
	switch c.Kind {
	case vec.KindString, vec.KindVariant:
		return len(c.Data) + 4*c.Count
	case vec.KindInt, vec.KindFloat:
		return 8 * c.Count
	case vec.KindBool:
		return c.Count
	default:
		return 1
	}
}

func (w *Writer) hasTentativePlan() bool {
	if w.planned == 0 {
		return false
	}
	for _, sp := range w.plans {
		if sp != nil && !sp.merged && sp.tentative {
			return true
		}
	}

	return false
}

// writeColumnsParallel encodes the non-empty columns of cols and builds their
// word indexes across spare cores when AcquireCore grants at least one helper
// core, assembling identical bytes and state to the sequential WriteBatch loop.
func (w *Writer) writeColumnsParallel(b *shred.Batch, cols []*shred.Column, rows int) bool {
	if w.opts.AcquireCore == nil || b.Bytes < minParallelBlockBytes || w.hasTentativePlan() {
		return false
	}
	tasks := w.parTasks[:0]
	heavyCols := 0
	for i, c := range cols {
		if c.Count > 0 {
			tasks = append(tasks, i)
			if columnWeight(c) >= heavyColumnBytes {
				heavyCols++
			}
		}
	}
	w.parTasks = tasks
	if len(tasks) < 2 || heavyCols < 2 {
		return false
	}

	wantHelpers := min(heavyCols-1, max(1, b.Bytes/bytesPerParallelWorker), maxParallelColWorkers-1)
	var releases [maxParallelColWorkers - 1]func()
	acquired := 0
	for acquired < wantHelpers {
		rel, ok := w.opts.AcquireCore()
		if !ok {
			break
		}
		releases[acquired] = rel
		acquired++
	}
	if acquired == 0 {
		return false
	}
	releaseHelpers := func() {
		for i := range acquired {
			if releases[i] != nil {
				releases[i]()
				releases[i] = nil
			}
		}
	}
	defer releaseHelpers()

	// Pre-register path IDs in deterministic column order, initialize pathSum
	// slices and non-string disqualifications, and pre-size w.trials so workers
	// touch disjoint slots without growing shared slices.
	for _, colIdx := range tasks {
		c := cols[colIdx]
		id := w.pathID(c.Path)
		w.pathSum(id).values += uint64(c.Count)
		if c.Kind != vec.KindString {
			w.noSum(id)
		}
	}
	if len(w.paths) > 0 {
		_ = w.pathSum(uint32(len(w.paths) - 1))
	}
	needTrials := len(w.paths) * kindSlots
	for len(w.trials) < needTrials {
		w.trials = append(w.trials, trial{})
	}

	order := grow(w.parOrder, len(tasks))
	for i := range tasks {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		if d := cmp.Compare(columnWeight(cols[tasks[b]]), columnWeight(cols[tasks[a]])); d != 0 {
			return d
		}

		return cmp.Compare(a, b)
	})
	w.parOrder = order

	results := grow(w.parResults, len(tasks))
	clear(results)
	w.parResults = results

	numWorkers := 1 + acquired
	type savedBufs struct {
		sums     []pathSum
		presence []presenceGroup
		timed    []timedRef
		scales   []float32
	}
	var workers [maxParallelColWorkers]Writer
	var saved [maxParallelColWorkers]savedBufs
	var ixTasks [maxParallelColWorkers][]int
	for k := range numWorkers {
		bufs := colWorkerPool.Get()
		bufs.block = bufs.block[:0]
		bufs.stats = bufs.stats[:0]
		bufs.ents = bufs.ents[:0]
		bufs.tokenKeys = bufs.tokenKeys[:0]
		bufs.owned = bufs.owned[:0]
		bufs.ngramKeys = bufs.ngramKeys[:0]
		bufs.ownedNgrams = bufs.ownedNgrams[:0]
		bufs.blobParBuf = bufs.blobParBuf[:0]
		bufs.pwc.resetSnap()
		saved[k] = savedBufs{
			sums:     bufs.sums,
			presence: bufs.presenceGroups,
			timed:    bufs.timedRefs,
			scales:   bufs.ix.scales,
		}
		wk := &workers[k]
		*wk = Writer{
			opts:          w.opts,
			paths:         w.paths,
			ids:           w.ids,
			noWords:       w.noWords,
			columnBytes:   w.columnBytes,
			pagedFrom:     w.pagedFrom,
			pageBytes:     w.pageBytes,
			blockRows:     w.blockRows,
			times:         w.times,
			trials:        w.trials,
			plans:         w.plans,
			zdicts:        w.zdicts,
			planned:       w.planned,
			blobs:         blobCodec{codec: w.blobs.codec, level: w.blobs.level},
			values:        blobCodec{codec: w.values.codec, level: w.values.level},
			parallelCol:   true,
			fastWordIndex: w.fastWordIndex,
			writerBuffers: bufs,
		}
		wk.addStr = wk.hashTokens
		wk.resetIndexes()
		wk.sums = w.sums
		wk.presenceGroups = w.presenceGroups
		wk.timedRefs = w.timedRefs
	}
	defer func() {
		for k := range numWorkers {
			if bufs := workers[k].writerBuffers; bufs != nil {
				bufs.sums = saved[k].sums
				bufs.presenceGroups = saved[k].presence
				bufs.timedRefs = saved[k].timed
				bufs.ix.scales = saved[k].scales
				workers[k].writerBuffers = nil
				colWorkerPool.Put(bufs)
			}
		}
	}()

	var next atomic.Int32
	encodeWorker := func(workerID int) {
		wk := &workers[workerID]
		for {
			pos := int(next.Add(1)) - 1
			if pos >= len(order) {
				return
			}
			tIdx := order[pos]
			colIdx := tasks[tIdx]
			c := cols[colIdx]
			chunkFrom := len(wk.block)
			blobFrom := len(wk.blobParBuf)
			ixBefore := len(wk.ix.cols)
			smallBefore := len(wk.small.cols)
			wk.encodeColumn(c, rows, w.presenceOf[colIdx])
			res := colEncodeResult{
				worker:       int16(workerID),
				hasTokens:    wk.lastHasToks,
				sharedFilter: wk.lastSharedFilter,
				singleToken:  wk.lastSingleToken,
				ngOverflow:   wk.lastNgOverflow,
				entIdx:       int32(len(wk.ents) - 1),
				ixColIdx:     -1,
				smallColIdx:  -1,
				pwcSnapIdx:   -1,
				chunkFrom:    chunkFrom,
				chunkTo:      len(wk.block),
				blobFrom:     blobFrom,
				blobTo:       len(wk.blobParBuf),
				tokFrom:      wk.lastTokFrom,
				tokTo:        wk.lastTokTo,
				ngFrom:       wk.lastNgFrom,
				ngTo:         wk.lastNgTo,
				ngChars:      wk.lastNgChars,
			}
			if len(wk.ix.cols) > ixBefore {
				res.ixColIdx = int32(ixBefore)
				ixTasks[workerID] = append(ixTasks[workerID], tIdx)
			}
			if len(wk.small.cols) > smallBefore {
				res.smallColIdx = int32(smallBefore)
			}
			results[tIdx] = res
		}
	}

	var wg sync.WaitGroup
	var panics panicerr.Group
	for k := 1; k < numWorkers; k++ {
		id := k
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer panics.Recover(nil)
			encodeWorker(id)
		}()
	}
	encodeWorker(0)
	wg.Wait()
	if err := panics.Err(); err != nil {
		panic(err)
	}
	for k := range numWorkers {
		if workers[k].err != nil && w.err == nil {
			w.err = workers[k].err
		}
		if workers[k].hasSharedResidual {
			w.hasSharedResidual = true
		}
		if workers[k].hasPackedExceptions {
			w.hasPackedExceptions = true
		}
	}

	preIndexBlockLen := len(w.block)
	preIndexBlobLen := uint64(0)
	indexedTextLen := int64(0)
	smallTextLen := int64(0)
	smallRawLen := 0
	numIndexed := 0
	dupIndexedPath := false
	var seenIndexed vec.Bitmap
	for tIdx := range results {
		res := &results[tIdx]
		preIndexBlockLen += res.chunkTo - res.chunkFrom
		preIndexBlobLen += uint64(res.blobTo - res.blobFrom)
		if res.smallColIdx >= 0 {
			wk := &workers[res.worker]
			sc := &wk.small.cols[res.smallColIdx]
			smallTextLen += int64(sc.length)
			smallRawLen += sc.rawBytes
		}
		if res.ixColIdx < 0 {
			continue
		}
		wk := &workers[res.worker]
		ent := &wk.ents[res.entIdx]
		indexedTextLen += int64(ent.length) + int64(ent.blobLen)
		numIndexed++
		if seenIndexed == nil {
			seenIndexed = make(vec.Bitmap, vec.BitmapWords(len(w.paths)))
		}
		if seenIndexed.Get(int(ent.pathID)) {
			dupIndexedPath = true
		} else {
			seenIndexed.Set(int(ent.pathID))
		}
	}
	if smallRawLen < w.pagedFrom {
		smallTextLen = 0
	}
	totalTextLen := indexedTextLen + smallTextLen
	effectiveBlockLen := int64(preIndexBlockLen) + int64(preIndexBlobLen)

	var smallIdx []byte
	buildSmall := func() {
		if smallTextLen == 0 {
			return
		}
		var workerReps [maxParallelColWorkers][]wordRep
		var workerMap [maxParallelColWorkers][]uint32
		const unmapped = ^uint32(0)
		for k := range numWorkers {
			wsm := &workers[k].small
			if len(wsm.wordSet.keys) == 0 {
				continue
			}
			wsm.localReps = wsm.wordSet.appendReps(wsm.localReps[:0])
			workerReps[k] = wsm.localReps
			m := grow(wsm.tokMap, len(workerReps[k]))
			for i := range m {
				m[i] = unmapped
			}
			wsm.tokMap = m
			workerMap[k] = m
		}
		for tIdx := range results {
			res := &results[tIdx]
			if res.smallColIdx < 0 {
				continue
			}
			k := res.worker
			sc := &workers[k].small.cols[res.smallColIdx]
			mergeSmallFromWorker(&w.small, &workers[k].small, sc, workerReps[k], workerMap[k])
		}
		smallBudget := int((effectiveBlockLen / indexShare) * smallTextLen / max(totalTextLen, 1))
		smallIdx = w.buildSmallIndex(smallBudget)
	}

	if numIndexed > 0 {
		for len(w.ix.scales) < len(w.paths) {
			w.ix.scales = append(w.ix.scales, 1)
		}
		indexWorkers := 0
		for k := range numWorkers {
			workers[k].ix.scales = w.ix.scales
			if len(ixTasks[k]) > 0 {
				indexWorkers++
			}
		}
		buildOne := func(tIdx int) {
			res := &results[tIdx]
			wk := &workers[res.worker]
			ic := &wk.ix.cols[res.ixColIdx]
			ent := &wk.ents[ic.ent]
			colBytes := int64(ent.length) + int64(ent.blobLen)
			budget := int((effectiveBlockLen / indexShare) * colBytes / max(totalTextLen, 1))
			snapBefore := len(wk.pwc.snapCols)
			idxBytes, pfBytes := wk.columnIndex(ic, budget)
			if len(wk.pwc.snapCols) > snapBefore {
				res.pwcSnapIdx = int32(snapBefore)
			}
			if len(pfBytes) > 0 {
				res.pfFrom = len(wk.ix.pageFilterBuf)
				wk.ix.pageFilterBuf = append(wk.ix.pageFilterBuf, pfBytes...)
				res.pfTo = len(wk.ix.pageFilterBuf)
			}
			if len(idxBytes) == 0 {
				return
			}
			res.idxFrom = len(wk.stats)
			wk.stats = append(wk.stats, idxBytes...)
			res.idxTo = len(wk.stats)
		}
		if !dupIndexedPath && (indexWorkers > 1 || (indexWorkers == 1 && smallTextLen > 0)) {
			var ixWG sync.WaitGroup
			var ixPanics panicerr.Group
			firstWorker := -1
			for k := range numWorkers {
				if len(ixTasks[k]) == 0 {
					continue
				}
				if firstWorker < 0 && smallTextLen == 0 {
					firstWorker = k
					continue
				}
				id := k
				ixWG.Add(1)
				go func() {
					defer ixWG.Done()
					defer ixPanics.Recover(nil)
					for _, tIdx := range ixTasks[id] {
						buildOne(tIdx)
					}
				}()
			}
			if smallTextLen > 0 {
				buildSmall()
			} else if firstWorker >= 0 {
				for _, tIdx := range ixTasks[firstWorker] {
					buildOne(tIdx)
				}
			}
			ixWG.Wait()
			if err := ixPanics.Err(); err != nil {
				panic(err)
			}
		} else {
			for tIdx := len(results) - 1; tIdx >= 0; tIdx-- {
				if results[tIdx].ixColIdx >= 0 {
					buildOne(tIdx)
				}
			}
			buildSmall()
		}
	} else {
		buildSmall()
	}

	releaseHelpers()

	finalLen := preIndexBlockLen
	for tIdx := range results {
		finalLen += results[tIdx].pfTo - results[tIdx].pfFrom
	}
	if cap(w.block) < finalLen {
		grown := make([]byte, len(w.block), max(finalLen, cap(w.block)+cap(w.block)/2))
		copy(grown, w.block)
		w.block = grown
	}

	indexed := false
	pwcGen := uint32(len(w.index)/indexEntrySize) + 1
	for tIdx, colIdx := range tasks {
		c := cols[colIdx]
		res := &results[tIdx]
		wk := &workers[res.worker]
		if res.pwcSnapIdx >= 0 {
			w.mergeWordCountSnap(&wk.pwc, int(res.pwcSnapIdx), pwcGen)
		}
		ent := wk.ents[res.entIdx]
		ent.off = uint32(len(w.block))
		if res.pfTo > res.pfFrom {
			pf := wk.ix.pageFilterBuf[res.pfFrom:res.pfTo]
			pfLen := uint32(len(pf))
			front := int(ent.front)
			w.block = append(w.block, wk.block[res.chunkFrom:res.chunkFrom+front]...)
			w.block = append(w.block, pf...)
			w.block = append(w.block, wk.block[res.chunkFrom+front:res.chunkTo]...)
			ent.flags |= flagPageFilter
			ent.front += pfLen
			ent.frontCRC = crc32.Update(ent.frontCRC, castagnoli, pf)
			ent.length += pfLen
			if ent.enc == encDict {
				ent.head += pfLen
				ent.headCRC = crc32.Checksum(w.block[ent.off:ent.off+ent.head], castagnoli)
			} else {
				ent.crc = crc32.Checksum(w.block[ent.off:ent.off+ent.length], castagnoli)
			}
			w.hasPageFilter = true
		} else if res.blobTo > res.blobFrom {
			relOff := w.blobStage.total
			if err := w.blobStage.appendBytes(wk.blobParBuf[res.blobFrom:res.blobTo]); err != nil && w.err == nil {
				w.err = err
			}
			w.blobStage.cols++
			w.hasBlobTier = true
			w.blockBlobBytes += uint64(res.blobTo - res.blobFrom)
			chunkStart := len(w.block)
			w.block = append(w.block, wk.block[res.chunkFrom:res.chunkTo]...)
			hdrOff := chunkStart
			if ent.flags&flagSparse != 0 && ent.flags&flagSharedPresence == 0 {
				hdrOff += int(ent.presence)
			}
			binary.LittleEndian.PutUint64(w.block[hdrOff:hdrOff+8], relOff)
			if plan := w.zdicts.find(c.Path, c.Kind); plan != nil {
				binary.LittleEndian.PutUint16(w.block[hdrOff+20:], w.zdicts.use(plan))
			}
			ent.crc = crc32.Checksum(w.block[chunkStart:], castagnoli)
		} else {
			w.block = append(w.block, wk.block[res.chunkFrom:res.chunkTo]...)
		}
		if res.idxTo > res.idxFrom {
			idxBytes := wk.stats[res.idxFrom:res.idxTo]
			w.stageBlockWordIndex(&ent, idxBytes)
			indexed = true
		}
		w.ents = append(w.ents, ent)
		switch c.Kind {
		case vec.KindInt:
			w.indexInts(&w.ents[len(w.ents)-1], c.Ints)
		case vec.KindFloat:
			w.indexFloats(&w.ents[len(w.ents)-1], c.Floats)
		}
		if res.hasTokens {
			keys := wk.tokenKeys[res.tokFrom:res.tokTo]
			if res.sharedFilter {
				w.tokens.Add(keys)
				if !w.opts.NoNgramFilter {
					w.sharedNgrams.MergeRaw(res.ngOverflow, res.ngChars, wk.ngramKeys[res.ngFrom:res.ngTo])
				}
			} else {
				w.tokenKeys = append(w.tokenKeys, keys...)
				w.owned = append(w.owned, ownedTokens{path: ent.pathID, kind: ent.kind, singleToken: res.singleToken, end: len(w.tokenKeys)})
				if !w.opts.NoNgramFilter {
					if res.ngOverflow {
						w.ngramKeys = res.ngChars.AppendHashes(w.ngramKeys)
						w.ownedNgrams = append(w.ownedNgrams, ownedNgramFilter{path: ent.pathID, kind: ent.kind, charsOnly: true, end: len(w.ngramKeys)})
					} else {
						w.ngramKeys = append(w.ngramKeys, wk.ngramKeys[res.ngFrom:res.ngTo]...)
						w.ownedNgrams = append(w.ownedNgrams, ownedNgramFilter{path: ent.pathID, kind: ent.kind, end: len(w.ngramKeys)})
					}
				}
			}
		}
	}
	for i := len(results) - 1; i >= 0; i-- {
		res := &results[i]
		if res.idxTo > res.idxFrom {
			ix := &workers[res.worker].ix
			w.appendBM25(ix.cols[res.ixColIdx].bm, ix.bmOut)
		}
	}
	if len(smallIdx) > 0 {
		w.stageBlockSharedWordIndex(smallIdx)
		indexed = true
	}
	if indexed {
		w.listed++
	}

	return true
}
