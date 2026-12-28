package colstore

import (
	"cmp"
	"context"
	"errors"
	"math"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blevesearch/mmap-go"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

// loadSlots returns the number of groups of a load on cores cores that are
// written at once: a quarter of the cores, and at least two. A group writes
// as many parts as its rows fill, each on a core of its own; on 32 cores two
// groups at once kept 9 cores busy, on 12 cores three kept 8.5 busy where
// two kept 6.
func loadSlots(cores int) int { return max(2, cores/4) }

// loadMergeSlots bounds how many staged merges may hold open input mappings at
// once so descriptors and peak memory stay bounded across many partitions.
func loadMergeSlots(cores int) int { return max(1, min(cores, 4)) }

// maxParkWorkers bounds concurrent fsyncs during final load durability so
// large loads saturate NVMe queue depth without exhausting file descriptors.
const maxParkWorkers = 64

// loadGroupBytes is the input that a run of a load is written from: a
// quarter of BufferBytes. Measured on 20 million OpenTelemetry log rows on
// 12 cores, half of it took 10% more CPU and 30% more memory for the same
// time, as the parts of a run merge rows from more batches.
func (s *Store) loadGroupBytes() int {
	quarter := s.effectiveBufferBytes() / 4
	if quarter > math.MaxInt {
		return math.MaxInt
	}
	return max(int(quarter), 1)
}

// stagedRun holds the disjoint-key Tier-0 part files produced for one
// partition by a single writeRuns call.
type stagedRun struct {
	run   uint64
	files []*PartFile
}

// mappedPart owns an open file descriptor and read-only memory mapping for a
// staged Tier-0 input part during a load merge.
type mappedPart struct {
	f    *os.File
	data mmap.MMap
	part *part.Part
}

func openStagedPart(path string) (mappedPart, error) {
	f, err := os.Open(path)
	if err != nil {
		return mappedPart{}, err
	}
	m := mappedPart{f: f}
	defer func() {
		if m.part == nil {
			m.close()
		}
	}()
	m.data, err = mmap.Map(f, mmap.RDONLY, 0)
	if err != nil {
		return mappedPart{}, err
	}
	m.f = closeFileAfterMmap(m.f)
	if readAdvice {
		adviseSequential(m.data)
	}
	p, err := part.Open(m.data)
	if err != nil {
		return mappedPart{}, err
	}
	if readAdvice {
		p.SetReadAhead(func(off, n int) { adviseWillNeed(m.data, off, n) })
	}
	m.part = p
	return m, nil
}

func (m *mappedPart) close() {
	if m.data != nil {
		_ = m.data.Unmap()
		m.data = nil
	}
	if m.f != nil {
		_ = m.f.Close()
		m.f = nil
	}
}

func abortFiles(files []*PartFile) {
	for _, pf := range files {
		if pf != nil {
			pf.Abort()
		}
	}
}

func closeUnparkedFiles(files []*PartFile) error {
	var errs []error
	for _, pf := range files {
		if err := pf.closeUnparked(); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

func parkFiles(files []*PartFile, maxWorkers int) error {
	if len(files) == 0 {
		return nil
	}
	return sideBySide(len(files), maxWorkers, func(i int) error {
		return files[i].park()
	})
}

// Loader takes the rows of a load as batches: Batch gives one to fill and
// Put takes it back. Both are safe for concurrent use.
type Loader struct {
	s        *Store
	ctx      context.Context
	mergeCtx context.Context
	cancel   context.CancelFunc
	// Since is the least time of a row that the load keeps, in unix
	// nanoseconds: the start of the partition that holds the retention's
	// cutoff, or math.MinInt64 to keep every row.
	Since int64
	// At is when the load began, in unix nanoseconds: the time of a row
	// that carries none.
	At int64

	stagedMerges bool
	fanIn        int

	mu   sync.Mutex
	cond *sync.Cond
	// group gathers the batches that the next run is written from.
	group      []*shred.Batch
	groupBytes int
	// writing counts the groups being written, at most slots.
	writing int
	slots   int
	// cores holds a slot for each unit of work of the load that runs: the
	// decoding of rows, the sorting of a batch, the writing of a part, or a
	// staged range merge.
	cores coreGate
	// mergeSem bounds concurrent open staged merges.
	mergeSem chan struct{}
	// staged holds pending Tier-0 runs by partition until a single-hop merge
	// consumes them; merged holds completed Tier-1 outputs (or all Tier-0
	// files when stagedMerges is false). Tier-1 outputs are never re-merged
	// during Load.
	staged map[int64][]stagedRun
	merged []*PartFile
	err    error
	done   sync.WaitGroup
	merges sync.WaitGroup
	// free holds the batches whose rows were written, emptied with the
	// room they grew to, for Batch to give out again: a load fills batches
	// of one shape over and over.
	free []*shred.Batch
}

// Enter waits until the load has a core free for a unit of work, which
// Leave gives back. A producer holds one while it fills a batch, not while
// it waits in Put.
func (l *Loader) Enter() { l.cores.enter() }

// Leave gives back the core that Enter took.
func (l *Loader) Leave() { l.cores.leave() }

// TimeFields returns the paths whose value becomes the time of a row, in
// the order they are tried.
func (l *Loader) TimeFields() []string {
	o := l.s.shredOptions()
	if o.TimeField == "" {
		return o.TimeFields
	}

	return append([]string{o.TimeField}, o.TimeFields...)
}

// Batch returns an empty batch to fill.
func (l *Loader) Batch() *shred.Batch {
	l.mu.Lock()
	if n := len(l.free); n > 0 {
		b := l.free[n-1]
		l.free[n-1] = nil
		l.free = l.free[:n-1]
		l.mu.Unlock()

		return b
	}
	l.mu.Unlock()

	return l.s.spare.take(l.s.shredOptions(), l.s.opts.IngestBudget)
}

// release takes back batches whose rows were written; the caller holds l.mu.
func (l *Loader) release(batches []*shred.Batch) {
	for _, b := range batches {
		b.Reset()
		l.free = append(l.free, b)
	}
}

// Put takes a filled batch, which the caller must not use afterwards. It
// waits while the rows taken before it wait to be written, so that a load
// holds rows of about three times loadGroupBytes, and returns the error of a
// write that failed, of the context, or ErrClosed once the store closes.
func (l *Loader) Put(b *shred.Batch) error {
	budget := l.s.loadGroupBytes()
	l.mu.Lock()
	defer l.mu.Unlock()
	if b.Rows == 0 {
		l.release([]*shred.Batch{b})

		return nil
	}
	if spilled := b.TakeRestSpilled(); spilled > 0 {
		l.s.recordRestSpill(spilled)
	}
	for l.failed() == nil && l.writing >= l.slots && l.groupBytes >= budget {
		l.cond.Wait()
	}
	if err := l.failed(); err != nil {
		l.release([]*shred.Batch{b})
		l.cancel()

		return err
	}
	l.group = append(l.group, b)
	l.groupBytes += b.Bytes
	if l.groupBytes >= budget && l.writing < l.slots {
		l.write()
	}

	return nil
}

// failed returns why the load cannot go on; the caller holds l.mu.
func (l *Loader) failed() error {
	switch {
	case l.err != nil:
		return l.err
	case l.s.closed.Load():
		l.err = ErrClosed
	case l.ctx.Err() != nil:
		l.err = l.ctx.Err()
	}

	return l.err
}

func (l *Loader) normalizeMergeErr(err error) error {
	switch {
	case l.s.closed.Load():
		return ErrClosed
	case l.ctx.Err() != nil:
		return l.ctx.Err()
	default:
		return err
	}
}

// write writes the gathered batches as runs beside the caller; the caller
// holds l.mu.
func (l *Loader) write() {
	group := l.group
	l.group, l.groupBytes = nil, 0
	l.writing++
	l.done.Add(1)
	go func() {
		defer l.done.Done()
		files, err := l.s.writeRuns(group, nil, l.cores, l.stagedMerges)
		if err == nil {
			if l.stagedMerges {
				err = closeUnparkedFiles(files)
			} else {
				err = parkFiles(files, maxParkWorkers)
			}
		}
		if !l.finishWrite(group, files, err) {
			l.cancel()
			abortFiles(files)
		}
	}()
}

// finishWrite wakes producers even if returning a batch or staging a run
// fails. Only batches from a successful write are safe to reuse.
func (l *Loader) finishWrite(group []*shred.Batch, files []*PartFile, err error) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	defer l.cond.Broadcast()
	defer recoverWrite(&l.err)
	l.writing--
	if err != nil && l.err == nil {
		l.err = err
	}
	if l.failed() != nil {
		return false
	}
	l.release(group)
	l.stageWrittenLocked(files)
	if l.groupBytes >= l.s.loadGroupBytes() {
		l.write()
	}
	return true
}

// stageWrittenLocked records the Tier-0 files written by one writeRuns call
// and launches single-hop merges for any partition that reached fanIn staged
// runs; the caller holds l.mu.
func (l *Loader) stageWrittenLocked(files []*PartFile) {
	if len(files) == 0 {
		return
	}
	if !l.stagedMerges {
		l.merged = append(l.merged, files...)

		return
	}
	for i := 0; i < len(files); {
		p, run := files[i].Meta.Partition, files[i].Meta.Run
		j := i + 1
		for j < len(files) && files[j].Meta.Partition == p && files[j].Meta.Run == run {
			j++
		}
		l.staged[p] = append(l.staged[p], stagedRun{run: run, files: slices.Clone(files[i:j])})
		for len(l.staged[p]) >= l.fanIn {
			batch := slices.Clone(l.staged[p][:l.fanIn])
			rem := l.staged[p][l.fanIn:]
			if len(rem) == 0 {
				delete(l.staged, p)
			} else {
				l.staged[p] = slices.Clone(rem)
			}
			l.startStagedMergeLocked(p, batch)
		}
		i = j
	}
}

// startStagedMergeLocked merges a detached batch of staged Tier-0 runs for
// one partition into a Tier-1 run in the background; the caller holds l.mu.
func (l *Loader) startStagedMergeLocked(partition int64, runs []stagedRun) {
	l.merges.Add(1)
	go func() {
		defer l.merges.Done()
		out, err := l.mergeStagedRuns(partition, runs)
		var discard []*PartFile
		var shouldCancel bool
		l.mu.Lock()
		if err != nil {
			if l.err == nil {
				l.err = l.normalizeMergeErr(err)
			}
			shouldCancel = true
			l.cond.Broadcast()
		} else if l.failed() != nil {
			discard = out
		} else {
			l.merged = append(l.merged, out...)
		}
		l.mu.Unlock()
		if shouldCancel {
			l.cancel()
		}
		abortFiles(discard)
	}()
}

// mergeStagedRuns merges staged Tier-0 runs of one partition in a single hop
// into an indexed Tier-1 run. It always unmaps and closes all inputs before
// unlinking their temporary files, and aborts any partial outputs on error.
func (l *Loader) mergeStagedRuns(partition int64, runs []stagedRun) (out []*PartFile, err error) {
	var opened []mappedPart
	closeInputs := func() {
		for i := range opened {
			opened[i].close()
		}
		opened = nil
	}
	abortInputs := func() {
		for _, r := range runs {
			abortFiles(r.files)
		}
	}
	defer func() {
		// Unmap and close every input before unlinking any temporary file.
		closeInputs()
		if err != nil {
			abortFiles(out)
			out = nil
		}
		abortInputs()
	}()
	defer recoverWrite(&err)

	if l.s.closed.Load() {
		return nil, ErrClosed
	}
	select {
	case l.mergeSem <- struct{}{}:
		defer func() { <-l.mergeSem }()
	case <-l.mergeCtx.Done():
		return nil, l.normalizeMergeErr(l.mergeCtx.Err())
	}
	if l.s.closed.Load() {
		return nil, ErrClosed
	}

	slices.SortFunc(runs, func(a, b stagedRun) int {
		return cmp.Compare(a.run, b.run)
	})

	var srcs []*part.Part
	for _, r := range runs {
		for _, pf := range r.files {
			mp, openErr := openStagedPart(pf.tmp)
			if openErr != nil {
				return nil, openErr
			}
			opened = append(opened, mp)
			srcs = append(srcs, mp.part)
		}
	}
	if len(srcs) == 0 {
		return nil, nil
	}

	return l.mergeStagedGroup(partition, runs, srcs)
}

// mergeStagedGroup splits only the input batch. Tier-1 outputs are never
// merged again by Load, and commitLoad still publishes all groups together.
func (l *Loader) mergeStagedGroup(partition int64, runs []stagedRun, srcs []*part.Part) (out []*PartFile, err error) {
	defer recoverWrite(&err)
	if len(runs) == 1 {
		// Transfer the unpaired input to the surviving files before the
		// caller unlinks the consumed inputs.
		files := runs[0].files
		runs[0].files = nil
		return files, nil
	}
	var rows uint64
	for _, p := range srcs {
		rows += p.Rows
	}
	n := mergeRangeCount(rows, cap(l.cores), len(runs), l.s.opts.BlockRows)
	var firstErr atomic.Pointer[error]
	beforeWrite := func() error {
		if l.s.closed.Load() {
			return ErrClosed
		}
		if err := l.mergeCtx.Err(); err != nil {
			return err
		}
		if p := firstErr.Load(); p != nil {
			return *p
		}

		return nil
	}
	opts := l.s.partOptions()
	if opts.FilterGroupBlocks == 0 {
		opts.FilterGroupBlocks = part.CompactFilterGroupBlocks
	}
	if opts.FilterGroupBytes == 0 {
		opts.FilterGroupBytes = part.CompactFilterGroupBytes
	}
	// Staged Tier-0 runs have no WordIndex and use FlushLevel: re-encode
	// every block once with WordIndex, part Dictionary, and Part.Level.
	opts.Stored = func(*part.Part) bool { return false }
	rm := &rangeMerges{
		s:      l.s,
		srcs:   srcs,
		runs:   len(runs),
		opts:   opts,
		meta:   PartMeta{Run: l.s.dir.NewRun(), Tier: 1, Partition: partition},
		before: beforeWrite,
		stop:   func() bool { return l.mergeCtx.Err() != nil || firstErr.Load() != nil },
		onError: func(e error) {
			errCopy := e
			firstErr.CompareAndSwap(nil, &errCopy)
		},
		unparked: true,
	}

	if err := rm.plan(l.mergeCtx, n); err != nil {
		if !errors.Is(err, ErrMergeMemory) || len(runs) <= 2 {
			return nil, err
		}
		mid := (len(runs) + 1) / 2
		cut := 0
		for _, r := range runs[:mid] {
			cut += len(r.files)
		}
		left, err := l.mergeStagedGroup(partition, runs[:mid], srcs[:cut])
		if err != nil {
			return left, err
		}
		right, err := l.mergeStagedGroup(partition, runs[mid:], srcs[cut:])
		return append(left, right...), err
	}
	err = rm.run(l.mergeCtx, l.cores)
	if err == nil {
		err = l.mergeCtx.Err()
	}
	return rm.files, err
}

// finish writes the batches left, waits for every write, runs one final
// single-hop merge per partition with at least two remaining staged runs, and
// waits for every staged merge.
func (l *Loader) finish() error {
	l.mu.Lock()
	if l.failed() == nil && len(l.group) > 0 {
		l.write()
	}
	l.mu.Unlock()
	l.done.Wait()

	l.mu.Lock()
	l.release(l.group)
	l.group = nil
	for i, b := range l.free {
		l.s.spare.keep(b, l.s.maxShards, l.s.opts.IngestBudget)
		l.free[i] = nil
	}
	l.free = nil
	if l.failed() == nil && l.stagedMerges {
		partitions := make([]int64, 0, len(l.staged))
		for p, runs := range l.staged {
			if len(runs) >= 2 {
				partitions = append(partitions, p)
			}
		}
		slices.Sort(partitions)
		for _, p := range partitions {
			runs := l.staged[p]
			delete(l.staged, p)
			l.startStagedMergeLocked(p, runs)
		}
	}
	l.mu.Unlock()

	l.merges.Wait()

	l.mu.Lock()
	err := l.failed()
	l.mu.Unlock()

	return err
}

// survivingFiles collects all merged Tier-1 outputs and any unmerged Tier-0
// files after finish has waited for all write and merge goroutines.
func (l *Loader) survivingFiles() []*PartFile {
	out := slices.Clone(l.merged)
	if len(l.staged) == 0 {
		return out
	}
	partitions := make([]int64, 0, len(l.staged))
	for p := range l.staged {
		partitions = append(partitions, p)
	}
	slices.Sort(partitions)
	for _, p := range partitions {
		runs := l.staged[p]
		slices.SortFunc(runs, func(a, b stagedRun) int {
			return cmp.Compare(a.run, b.run)
		})
		for _, r := range runs {
			out = append(out, r.files...)
		}
	}

	return out
}

// Load writes the rows that fill puts as runs of their own and makes them
// visible together once fill returns without an error: a query sees all of
// them or none, and a crash before the end leaves none. When fill or a write
// fails, nothing is kept and Load returns the error. since is the least
// time of a row the load keeps, as Intake.Since is for AppendRows. The load
// keeps at most cores cores busy, its producer's work counted through Enter;
// zero or more than GOMAXPROCS means GOMAXPROCS.
func (s *Store) Load(ctx context.Context, since int64, cores int, fill func(*Loader) error) error {
	return s.LoadWithLedger(ctx, since, cores, nil, fill)
}

// LoadWithLedger is like Load, and when entry is non-nil with a non-empty URI,
// atomically commits *entry alongside the produced part files in one LXMF v1
// manifest record so interrupted loads can resume without duplicates. Callers
// may populate entry.Rows and entry.Expired inside fill before returning nil.
func (s *Store) LoadWithLedger(ctx context.Context, since int64, cores int, entry *manifest.LoadLedgerEntry, fill func(*Loader) error) error {
	s.appending.RLock()
	if s.closed.Load() {
		s.appending.RUnlock()

		return ErrClosed
	}
	s.loads.Add(1)
	s.appending.RUnlock()
	defer s.loads.Done()
	busy := runtime.GOMAXPROCS(0)
	if cores > 0 && cores < busy {
		busy = cores
	}
	mergeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopClose := context.AfterFunc(s.mergeCtx, cancel)
	defer stopClose()
	stagedMerges := s.mergePolicy().FanIn >= 2
	l := &Loader{
		s: s, ctx: ctx, mergeCtx: mergeCtx, cancel: cancel,
		Since: math.MinInt64, At: timeNow().UnixNano(),
		stagedMerges: stagedMerges, fanIn: s.loadFanIn(),
		slots: loadSlots(busy), cores: make(coreGate, busy),
		mergeSem: make(chan struct{}, loadMergeSlots(busy)),
		staged:   map[int64][]stagedRun{},
	}
	if since != 0 {
		l.Since = s.opts.partitionStart(since)
	}
	l.cond = sync.NewCond(&l.mu)
	stopCtx := context.AfterFunc(ctx, func() {
		l.mu.Lock()
		l.cond.Broadcast()
		l.mu.Unlock()
	})
	defer stopCtx()
	// A producer can fail after starting writes. Join and discard those
	// writes on the same path as an ordinary input error.
	err := func() (err error) {
		defer recoverWrite(&err)
		return fill(l)
	}()
	if err != nil {
		l.mu.Lock()
		if l.err == nil {
			l.err = err
		}
		l.cond.Broadcast()
		l.mu.Unlock()
		cancel()
	}
	if finished := l.finish(); err == nil {
		err = finished
	}
	surviving := l.survivingFiles()
	if err == nil {
		err = parkFiles(surviving, maxParkWorkers)
	}
	if err == nil {
		l.mu.Lock()
		err = l.failed()
		l.mu.Unlock()
	}
	if err == nil {
		err = s.commitLoad(surviving, entry)
	} else {
		abortFiles(surviving)
	}

	return err
}

// LoadedEntries returns all LoadLedgerEntry records persisted in this store's
// LXMF v1 manifest.
func (s *Store) LoadedEntries() []manifest.LoadLedgerEntry {
	return s.dir.LoadedEntries()
}

// PruneLoadLedger removes LoadLedgerEntry records older than olderThan from
// this store's LXMF v1 manifest. A zero or negative olderThan prunes all
// ledger entries.
func (s *Store) PruneLoadLedger(olderThan time.Duration) (int, error) {
	cutoff := timeNow().UnixNano()
	if olderThan > 0 {
		cutoff = timeNow().Add(-olderThan).UnixNano()
	}
	return s.dir.PruneLoadLedger(cutoff)
}

// commitLoad publishes the parts of a load in one record. Partition changes
// and Close fence it as they fence Append.
func (s *Store) commitLoad(files []*PartFile, entry *manifest.LoadLedgerEntry) error {
	s.appending.RLock()
	defer s.appending.RUnlock()
	if s.closed.Load() {
		abortFiles(files)

		return ErrClosed
	}
	hasLedger := entry != nil && entry.URI != ""
	if len(files) == 0 && !hasLedger {
		return nil
	}
	started := time.Now()
	var added []*Handle
	var err error
	if hasLedger {
		e := *entry
		if e.CommittedUnixNS == 0 {
			e.CommittedUnixNS = timeNow().UnixNano()
		}
		added, err = s.dir.CommitWithLedger(files, nil, e)
		if err != nil {
			s.emitPartHandles("load", nil, nil, time.Since(started), 0, err)
			return err
		}
	} else {
		added, err = s.dir.Commit(files, nil)
		if err != nil {
			s.emitPartHandles("load", nil, nil, time.Since(started), 0, err)
			return err
		}
	}
	if len(files) > 0 {
		s.noteArrival(files)
		s.emitPartHandles("load", added, nil, time.Since(started), 0, nil)
		s.countRuns()
		s.kick()
	}

	return nil
}
