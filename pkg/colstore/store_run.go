package colstore

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// segment is rows of a batch that follow one another in sort key order.
type segment struct {
	b        *shred.Batch
	from, to int
}

// runPart is the rows that one part of a run is written from.
type runPart struct {
	partition int64
	run       uint64
	segs      []segment
	rows      int
}

const (
	// runSamples is the number of keys sampled per part when a run is cut.
	runSamples = 32
	// runPartBlocks is the least a part of a flushed run holds, in blocks:
	// small enough for a flush to use every CPU, since merges make larger
	// parts of them later.
	runPartBlocks = 4
)

// writeRuns writes the rows of batches as one run per partition they fall
// in, cut into parts of disjoint key ranges that are written side by side,
// and returns the files, which the caller commits. When staged is true, parts
// are created as disposable staged files without background writeback. It
// sorts the batches; a part merges the sorted rows of several by key.
func (s *Store) writeRuns(batches []*shred.Batch, sorted chan struct{}, cores coreGate, staged bool) (out []*PartFile, err error) {
	defer recoverWrite(&err)
	buckets := make([][]shred.TimeBucket, len(batches))
	// Each of the flushes that write at once sorts and writes on half of
	// the CPUs, which bounds the buffers of sorting and encoding they hold.
	workers := max(2, runtime.GOMAXPROCS(0)/2)
	err = sideBySide(len(batches), workers, func(i int) error {
		cores.enter()
		defer cores.leave()
		b := batches[i]
		if s.opts.Partition > 0 {
			buckets[i] = b.SortByTimeBuckets(nil, int64(s.opts.Partition), s.opts.SortKey)

			return nil
		}
		b.SortBy(s.opts.SortKey)
		buckets[i] = []shred.TimeBucket{{Rows: b.Rows}}
		return nil
	})
	if sorted != nil {
		if err != nil {
			failure := fmt.Errorf("colstore: interrupted buffer sort: %w", err)
			s.sortErr.CompareAndSwap(nil, &failure)
		}
		close(sorted)
	}
	if err != nil {
		return nil, err
	}
	segments := map[int64][]segment{}
	var partitions []int64
	for i, b := range batches {
		from := 0
		for _, bucket := range buckets[i] {
			if _, seen := segments[bucket.ID]; !seen {
				partitions = append(partitions, bucket.ID)
			}
			segments[bucket.ID] = append(segments[bucket.ID], segment{b, from, from + bucket.Rows})
			from += bucket.Rows
		}
	}
	slices.Sort(partitions)
	var parts []runPart
	for _, id := range partitions {
		parts = s.cutRun(parts, id, segments[id])
	}
	var partCores coreGate
	if cores != nil {
		partCores = cores
	} else if workers > 1 {
		partCores = make(coreGate, workers)
	}
	var acquireCore func() (func(), bool)
	if partCores != nil {
		acquireCore = partCores.acquirer(nil)
	}
	files := make([]*PartFile, len(parts))
	err = sideBySide(len(parts), workers, func(i int) error {
		partCores.enter()
		defer partCores.leave()
		var e error
		files[i], e = s.writeRunPart(&parts[i], staged, acquireCore)
		return e
	})
	if err != nil {
		abortFiles(files)
		return nil, err
	}

	return files, nil
}

// cutRun appends the parts of the run that the sorted segments of one
// partition make: ranges of (sort key, timestamp) of similar size, snapping
// to sort-key boundaries when one lies close to a cut.
func (s *Store) cutRun(parts []runPart, partition int64, segs []segment) []runPart {
	rows := 0
	for _, sg := range segs {
		rows += sg.to - sg.from
	}
	run := s.dir.NewRun()
	minRows := int(s.flushPartMinRows.Load())
	if minRows <= 0 {
		minRows = runPartBlocks * s.opts.BlockRows
	}
	maxParts := int(s.flushMaxParts.Load())
	if maxParts <= 0 {
		maxParts = 4 * runtime.GOMAXPROCS(0)
	}
	n := min(maxParts, rows/minRows)
	if n <= 1 {
		return append(parts, runPart{partition, run, segs, rows})
	}
	key := s.opts.SortKey
	var samples []part.Bound
	step := max(1, rows/(n*runSamples))
	for _, sg := range segs {
		for row := sg.from + step/2; row < sg.to; row += step {
			samples = append(samples, part.Bound{
				Key:     part.AppendRowKey(nil, sg.b, key, row),
				Time:    sg.b.Times[row],
				HasTime: true,
			})
		}
	}
	if len(samples) == 0 {
		return append(parts, runPart{partition, run, segs, rows})
	}
	slices.SortFunc(samples, func(a, b part.Bound) int { return a.Compare(b) })
	tol := len(samples) / (16 * n)
	var cuts []part.Bound
	for i := 1; i < n; i++ {
		idx := i * len(samples) / n
		cut := samples[idx]
		snapped := false
		if tol > 0 {
			best, bestDist := -1, tol+1
			for j := max(1, idx-tol); j <= min(len(samples)-1, idx+tol); j++ {
				if !bytes.Equal(samples[j].Key, samples[j-1].Key) {
					dist := j - idx
					if dist < 0 {
						dist = -dist
					}
					if dist < bestDist {
						best, bestDist = j, dist
					}
				}
			}
			if best > 0 {
				cut = part.KeyBound(samples[best].Key)
				snapped = true
			}
		}
		if !snapped && idx > 0 && !bytes.Equal(samples[idx].Key, samples[idx-1].Key) {
			cut = part.KeyBound(samples[idx].Key)
			snapped = true
		}
		if !snapped && cut.Compare(samples[0]) <= 0 {
			continue
		}
		if len(cuts) == 0 || cut.Compare(cuts[len(cuts)-1]) > 0 {
			cuts = append(cuts, cut)
		}
	}
	from := make([]int, len(segs))
	for i, sg := range segs {
		from[i] = sg.from
	}
	var scratch []byte
	for c := 0; c <= len(cuts); c++ {
		p := runPart{partition: partition, run: run}
		for i, sg := range segs {
			to := sg.to
			if c < len(cuts) {
				to = from[i] + sort.Search(sg.to-from[i], func(k int) bool {
					row := from[i] + k
					scratch = part.AppendRowKey(scratch[:0], sg.b, key, row)

					return part.RowAtLeast(scratch, sg.b.Times[row], cuts[c])
				})
			}
			if to > from[i] {
				p.segs = append(p.segs, segment{sg.b, from[i], to})
				p.rows += to - from[i]
			}
			from[i] = to
		}
		if p.rows > 0 {
			parts = append(parts, p)
		}
	}

	return parts
}

// runWriters keeps part writers between flushes for their buffers.
var runWriters sync.Pool

const flushWriteBytes = 32 << 10

var flushWriters = sync.Pool{New: func() any { return bufio.NewWriterSize(nil, flushWriteBytes) }}

// writeRunPart writes one part of a run and returns its file: the rows of
// its segments in the order of their keys and times, and those equal in
// both in the order of the segments.
func (s *Store) writeRunPart(p *runPart, staged bool, acquireCore func() (func(), bool)) (out *PartFile, err error) {
	var pf *PartFile
	if staged {
		pf, err = s.dir.createStaged()
	} else {
		pf, err = s.dir.Create()
	}
	if err != nil {
		return nil, err
	}
	defer func() {
		if out == nil {
			pf.Abort()
		}
	}()
	pf.Meta.Partition, pf.Meta.Run = p.partition, p.run
	// A flushed run is merged before long, and its first merge encodes its
	// blocks again: the lists of their words are built there, once.
	flushed := s.partOptions()
	flushed.Level, flushed.NoWordIndex, flushed.AcquireCore = s.opts.FlushLevel, true, acquireCore
	// At the merge backlog watermark, coalesce small flush writes so the
	// competing writers spend less time in the kernel. A flush must never
	// wait for extra memory to release its ingest reservation.
	var dest io.Writer = pf
	var buf *bufio.Writer
	if !staged && s.MergesBehind() && s.opts.IngestBudget.TryReserveSpare(flushWriteBytes) {
		buf = flushWriters.Get().(*bufio.Writer)
		buf.Reset(pf)
		dest = buf
		defer func() {
			buf.Reset(nil)
			flushWriters.Put(buf)
			s.opts.IngestBudget.Release(flushWriteBytes)
		}()
	}
	pw, _ := runWriters.Get().(*part.Writer)
	if pw == nil {
		pw = part.NewWriter(dest, flushed)
	} else {
		pw.Reset(dest, flushed)
	}
	block := s.cut.take(shred.Options{}, s.opts.IngestBudget)
	runs := make([]shred.Run, len(p.segs))
	for i, sg := range p.segs {
		runs[i] = shred.Run{Batch: sg.b, From: sg.from, To: sg.to}
	}
	// The rows of the part are all in memory, so the writer can tell which
	// columns repeat across its blocks before it writes the first.
	pw.Share(runs)
	if len(p.segs) == 1 {
		sg := p.segs[0]
		for from := sg.from; from < sg.to; from += min(s.opts.BlockRows, sg.to-from) {
			block.Reset()
			sg.b.CopyRows(block, from, min(from+s.opts.BlockRows, sg.to))
			if err := pw.WriteBatch(block); err != nil {
				return nil, err
			}
		}
	} else {
		picks := make([]uint32, 0, s.opts.BlockRows)
		m := s.newSegmentMerge(p.segs)
		for {
			src, ok := m.next()
			if ok {
				picks = append(picks, uint32(src))
			}
			if len(picks) == s.opts.BlockRows || !ok && len(picks) > 0 {
				block.Reset()
				block.Interleave(runs, picks)
				picks = picks[:0]
				if err := pw.WriteBatch(block); err != nil {
					return nil, err
				}
			}
			if !ok {
				break
			}
		}
	}
	if err := pw.Close(); err != nil {
		return nil, err
	}
	if buf != nil {
		if err := buf.Flush(); err != nil {
			return nil, err
		}
	}
	s.countWrites(0, pw)
	s.cut.keep(block, s.maxShards, s.opts.IngestBudget)
	runWriters.Put(pw)

	return pf, nil
}

// segmentMerge yields the rows of sorted segments in the order of their
// keys, then times, then segments: heap holds the segments that have rows
// left, the one whose next row comes first on top, and at, keys and times
// the next row of each.
type segmentMerge struct {
	segs    []segment
	cursors []keyCursor
	at      []int
	keys    [][]byte
	times   []int64
	heap    []int
}

func (s *Store) newSegmentMerge(segs []segment) *segmentMerge {
	m := &segmentMerge{segs: segs, cursors: make([]keyCursor, len(segs)), at: make([]int, len(segs)),
		keys: make([][]byte, len(segs)), times: make([]int64, len(segs))}
	for i, sg := range segs {
		m.cursors[i] = newKeyCursor(sg.b, s.opts.SortKey, sg.from)
		m.at[i] = sg.from
		if sg.to > sg.from {
			m.load(i)
			m.heap = append(m.heap, i)
		}
	}
	for i := len(m.heap)/2 - 1; i >= 0; i-- {
		m.down(i)
	}

	return m
}

// load reads the key and the time of the next row of segment i.
func (m *segmentMerge) load(i int) {
	row := m.at[i]
	m.keys[i] = m.cursors[i].appendKey(m.keys[i][:0], row)
	m.times[i] = m.segs[i].b.Times[row]
}

func (m *segmentMerge) less(a, b int) bool {
	if c := bytes.Compare(m.keys[a], m.keys[b]); c != 0 {
		return c < 0
	}
	if m.times[a] != m.times[b] {
		return m.times[a] < m.times[b]
	}

	return a < b
}

func (m *segmentMerge) down(i int) {
	h := m.heap
	for {
		least, l := i, 2*i+1
		if l < len(h) && m.less(h[l], h[least]) {
			least = l
		}
		if r := l + 1; r < len(h) && m.less(h[r], h[least]) {
			least = r
		}
		if least == i {
			return
		}
		h[i], h[least] = h[least], h[i]
		i = least
	}
}

// next returns the segment whose next row comes next, and false once every
// row was taken.
func (m *segmentMerge) next() (int, bool) {
	if len(m.heap) == 0 {
		return 0, false
	}
	i := m.heap[0]
	if m.at[i]++; m.at[i] < m.segs[i].to {
		m.load(i)
	} else {
		last := len(m.heap) - 1
		m.heap[0] = m.heap[last]
		m.heap = m.heap[:last]
	}
	if len(m.heap) > 1 {
		m.down(0)
	}

	return i, true
}

// keyCursor appends the encoded sort keys of rows of a batch in ascending
// order of rows: cols holds per path the columns of its values, by kind,
// and next the first value of each at or after the last row asked for.
type keyCursor struct {
	cols [][]*shred.Column
	next [][]int
}

func newKeyCursor(b *shred.Batch, key []string, from int) keyCursor {
	k := keyCursor{cols: make([][]*shred.Column, len(key)), next: make([][]int, len(key))}
	for p, path := range key {
		for kind := vec.KindNull; kind <= vec.KindVariant; kind++ {
			if c := b.Lookup(path, kind); c != nil && c.Count > 0 {
				i, _ := c.ValueAt(from)
				k.cols[p], k.next[p] = append(k.cols[p], c), append(k.next[p], i)
			}
		}
	}

	return k
}

func (k *keyCursor) appendKey(dst []byte, row int) []byte {
	for p, cols := range k.cols {
		found := false
		for j, c := range cols {
			i := k.next[p][j]
			for i < c.Count && c.Row(i) < row {
				i++
			}
			k.next[p][j] = i
			if !found && i < c.Count && c.Row(i) == row {
				dst, found = part.AppendKeyValue(dst, c, i), true
			}
		}
		if !found {
			dst = append(dst, 0)
		}
	}

	return dst
}

// coreGate bounds the units of work that run at once, each holding one of
// its slots while it runs; a nil gate bounds none.
type coreGate chan struct{}

func (g coreGate) enter() {
	if g != nil {
		g <- struct{}{}
	}
}

func (g coreGate) leave() {
	if g != nil {
		<-g
	}
}

const parallelCoreReserve = 16 << 20

func (g coreGate) acquirer(budget *MergeBudget) func() (func(), bool) {
	if g == nil {
		return nil
	}
	release := func() {
		if budget != nil {
			budget.Release(parallelCoreReserve)
		}
		<-g
	}

	return func() (func(), bool) {
		select {
		case g <- struct{}{}:
			if budget != nil && !budget.TryAcquire(parallelCoreReserve) {
				<-g

				return nil, false
			}

			return release, true
		default:
			return nil, false
		}
	}
}

// sideBySide calls fn for every i below n on workers goroutines at most.
func sideBySide(n, workers int, fn func(i int) error) error {
	errs := make([]error, n)
	run := func(i int) {
		defer recoverWrite(&errs[i])
		errs[i] = fn(i)
	}
	workers = min(n, workers)
	if workers <= 1 {
		for i := range n {
			run(i)
		}
		return errors.Join(errs...)
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := int(next.Add(1)) - 1; i < n; i = int(next.Add(1)) - 1 {
				run(i)
			}
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}
