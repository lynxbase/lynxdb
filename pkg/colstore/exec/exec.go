package exec

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Options sets how a plan runs.
type Options struct {
	// Corpus overrides local BM25 statistics for distributed scans.
	Corpus CorpusStatsProvider
	// Workers is the number of goroutines; zero means one per CPU.
	Workers int
	// MaxWorkers optionally caps the automatic worker count (when Workers <= 0).
	// Zero leaves the ceiling at GOMAXPROCS.
	MaxWorkers int
	// PageRows is the visible prefix when the final event sort requests one
	// more row to establish whether the page continues.
	PageRows int
	// Forgetful makes the query open every block that its filter admits,
	// whatever earlier queries with the same filter found there, and leave
	// nothing for later ones to go by.
	Forgetful bool
	// ScanText makes the query search the text of every block that the
	// rest of its filter admits, as if the parts had no token filters, and
	// forget as Forgetful does. Tests hold the other paths to its answers.
	ScanText bool
	// Budget caps the working memory of the query; nil falls back to any
	// budget attached to ctx.
	Budget *mem.Budget
	// Spill provides local scratch storage for out-of-core operators; nil
	// falls back to any spill.Store attached to ctx.
	Spill spill.Store
	// ResultCache enables per-part and aligned-chunk partial aggregate reuse
	// across repeated queries when non-nil and enabled.
	ResultCache *ResultCache
	// ResultScope cryptographically isolates cached entries across access
	// policies (e.g. query.Policy.ID()).
	ResultScope [32]byte
	// NoResultReuse bypasses reading from and writing to ResultCache for this
	// single query execution.
	NoResultReuse bool
	// Stats, when non-nil, receives execution stats from Each or EachExternal.
	Stats *Stats
	// RestResolved, when non-nil, receives sorted _rest overflow field names
	// resolved during Each.
	RestResolved *[]string
	// OnStreamSchema receives projected footer kinds before direct scan batches.
	OnStreamSchema func(StreamSchema)
	// OnIdleFlush, when non-nil, is invoked by Each or EachExternal on the
	// consumer goroutine when waiting for the next batch exceeds IdleFlushDelay
	// after at least one batch was delivered to fn.
	OnIdleFlush func() error
	// IdleFlushDelay overrides the default 5ms wait before OnIdleFlush fires.
	IdleFlushDelay time.Duration
}

func (q *query) memOp() string {
	switch {
	case q.stream != nil:
		return "streamstats"
	case q.agg != nil:
		return "stats"
	case q.dedup != nil:
		return "dedup"
	case len(q.order) > 0:
		return "sort"
	default:
		return "search"
	}
}

// scanText strips from scan and from the ordered plan of q what the token
// filters would rule out.
func scanText(q *query, scan *colstore.ScanOptions) {
	scan.Condition, scan.Tokens, scan.ColumnTokens, scan.Either = "", nil, nil, nil
	if q.ordered != nil {
		q.ordered.tokens = nil
	}
}

// otherGroups numbers the companion keys of a part-dictionary group and
// resolves those IDs back to keys while other workers are still scanning.
type otherGroups struct {
	mu    sync.Mutex
	arena *mem.Arena
	table *vec.ByteTable
	acct  mem.Account
	// full is set once the table numbers as many keys as its users take.
	full atomic.Bool
}

func newOtherGroups(b *mem.Budget, op string) *otherGroups {
	a := mem.NewArenaWithBudget(b, op)

	return &otherGroups{arena: a, table: vec.NewByteTable(a), acct: mem.NewAccount(b, op)}
}

func (s *otherGroups) id(key []byte, h uint64) uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := uint32(s.table.IDHashed(key, h))
	if r := int64(s.table.Retained()); r != s.acct.Held() {
		_ = s.acct.Set(r)
	}

	return id
}

// key appends the key with the given id to dst.
func (s *otherGroups) key(dst []byte, id uint32) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append(dst, s.table.Key(int(id))...)
}

func (s *otherGroups) release() {
	s.table.Release()
	s.arena.Free()
	s.acct.ReleaseAll()
}

// check runs at block and merge batch boundaries. A spill disk-full or I/O
// error takes precedence over cancellation; a memory limit can cancel the
// context too, so report the budget error before context.Canceled.
func (x *execution) check() error {
	if x == nil {
		return nil
	}
	if p := x.spillErr.Load(); p != nil {
		return *p
	}
	if x.ctx != nil {
		return x.budget.Check(x.ctx.Err())
	}
	return x.budget.Err()
}

// aggLimits controls when an aggregation hands work to other workers.
type aggLimits struct {
	TableGroups, SerialGroups int
	StageBudget, RangeGroups  int
	OrderedChunk              int
}

func defaultLimits() aggLimits {
	return aggLimits{
		TableGroups: maxTableGroups, SerialGroups: serialGroups,
		StageBudget: stageBudget, RangeGroups: minRangeGroups,
		OrderedChunk: orderedChunk,
	}
}

// execution is one run of a query.
type execution struct {
	limits   aggLimits
	ctx      context.Context
	budget   *mem.Budget
	spill    spill.Store
	queryID  string
	op       string
	pageRows int
	hasMore  bool
	// Out-of-core spill coordination for group aggregation and exact distinct.
	spillMu      sync.Mutex
	spilling     atomic.Bool
	dSpilling    atomic.Bool
	keyEmbedded  atomic.Bool
	spillErr     atomic.Pointer[error]
	aggSpill     *aggSpillState
	spilledBytes atomic.Int64
	// scanText is Options.ScanText: no token filter rules text out.
	scanText          bool
	deferFilterValues bool
	skipEmptyKey      bool
	q                 *query
	workers           []*worker
	mergers           []merger
	shared            *sharedGroups
	// parts are the partitions that the groups of a hashed aggregation are
	// merged into, 1<<partBits of them, made when a worker first has groups
	// for one.
	parts     []groupPartition
	partBits  int
	partsOnce sync.Once
	// twoIntParts holds flat [2]int64 partitions when q.twoInt is active.
	twoIntParts     []twoIntPartition
	twoIntPartsOnce sync.Once
	twoIntDisabled  atomic.Bool
	twoIntSpilling  atomic.Bool
	// oneIntParts holds flat int64 partitions when q.oneInt is active.
	oneIntParts     []oneIntPartition
	oneIntPartsOnce sync.Once
	oneIntDisabled  atomic.Bool
	// unstaged counts the workers that merged groups into the partitions
	// while they scanned.
	unstaged atomic.Int32
	// dparts are the partitions that the values of the distinct counts are
	// counted in while workers scan, 1<<partitionBits for each count.
	dparts     []distinctPartition
	dpartsOnce sync.Once
	// coded holds what the workers share of the parts whose rows they
	// aggregate by the codes of a part dictionary; queue holds what the
	// parts that the scan has left held, until it is turned into strings,
	// queued counts it and waiting is its bytes.
	codedMu sync.Mutex
	coded   map[*part.Part]*codedPart
	queueMu sync.Mutex
	queue   []handover
	queued  atomic.Int32
	waiting atomic.Int64
	// others numbers, for the groups of a key of codes, what the other
	// keys of the plan hold.
	others *otherGroups
	// verdicts holds what the predicates of the filter give for the
	// strings of part dictionaries.
	restState   *restExecState
	verdictMu   sync.Mutex
	verdicts    map[verdictKey]*verdicts
	extVerdicts map[extVerdictKey]*extVerdict
	verdictAcct mem.Account
	// tsWins lazily caches per-part time-slice window bounds for open blocks
	// falling back to byTime with untimed filters.
	tsWinMu sync.Mutex
	tsWins  map[tsWinKey]*partTimeWindow
	// streaming is set while the aggregation runs in key order.
	streaming bool
	// rows is the number of rows the workers aggregated.
	rows int64
	// ords numbers the parts of the snapshot by stable CacheID for a plan that
	// locates rows, remaining valid even when a pooled part is evicted and remapped.
	ords map[uint64]int
	// first holds the times of the first rows by time that the plan keeps,
	// of those the goroutines have found.
	first  *firstTimes
	rowTop *rowTopState
	// least holds the groups that a leastPlan found so far.
	least        *leastScan
	seeded       *seededLimitState
	dedup        *dedupScan
	fusedDC      *fusedDCState
	skippedByKey atomic.Int64
	// taken counts the rows that a plan with a limit and no order has
	// produced.
	taken atomic.Int64
	// streamProject, when set by Each or EachExternal, acquires a bounded
	// double-buffer slot before projecting so at most two projected batches
	// exist in memory and rows are handed off without per-row appendFrom copies.
	streamProject func(workerID int, w *worker, count int, idx []uint32) error
	// condition names the filter for what parts remember of it, or is
	// empty.
	condition string
}

// running counts the executions that chose their own number of goroutines
// and have not ended.
var running atomic.Int32

// errEnough ends a scan whose plan has all the rows it asked for.
var errEnough = errors.New("exec: enough rows")

// scanTimeBounds extracts conservative [minT, maxT] time bounds from a Scan
// filter's top-level conjuncts so lazy LocationS3 handles outside the time
// range are pruned without opening them.
func scanTimeBounds(plan Node) (minT, maxT int64) {
	minT, maxT = math.MinInt64, math.MaxInt64
	scan := findScanNode(plan)
	if scan == nil || scan.Filter == nil {
		return minT, maxT
	}
	for _, c := range conjuncts(scan.Filter, nil) {
		switch c.Op {
		case OpEq, OpLt, OpLe, OpGt, OpGe:
		default:
			continue
		}
		col, lit, op, ok := columnLiteral(c)
		if !ok || lit.Kind != vec.KindInt || col.Path != part.TimePath || (col.Kind != vec.KindInt && col.Kind != KindAny) {
			continue
		}
		lo, hi := timeBound(op, lit.Int)
		minT, maxT = max(minT, lo), min(maxT, hi)
	}
	// A time filter limits candidate rows, but global BM25 document
	// frequencies must include even the lazy parts outside that range.
	if (minT != math.MinInt64 || maxT != math.MaxInt64) && scoresCorpus(plan) {
		return math.MinInt64, math.MaxInt64
	}
	return minT, maxT
}

func (q *query) close() {
	if q != nil && q.ordered != nil && q.ordered.key != nil {
		q.ordered.key.Release()
	}
}

// Supports reports whether plan is one that the executor runs over snap: nil,
// or an error that wraps ErrUnsupported.
func Supports(snap *colstore.Snapshot, plan Node) error {
	if snap.NeedsPrepare() {
		minT, maxT := scanTimeBounds(plan)
		prepared, owned, err := snap.PrepareTimeRange(context.Background(), minT, maxT)
		if err != nil {
			return err
		}
		if owned {
			defer prepared.Release()
			snap = prepared
		}
	}
	q, err := compile(snap, plan)
	if q != nil {
		q.close()
	}

	return err
}

const (
	// maxStreamProjectSlots caps concurrent payload projection buffers when
	// streaming across many scan workers (> 4 cores), keeping peak RSS bounded
	// at O(4 * block_size) even on 32+ vCPU machines while preserving full
	// filter parallelism across all workers.
	maxStreamProjectSlots = 4
	// maxPooledSlotBytes discards outlier slot buffers above 8 MiB from the
	// pool so huge single-block spikes are not retained between queries.
	maxPooledSlotBytes = 8 << 20
	// defaultIdleFlushDelay flushes a small buffered first batch when the
	// next block takes longer than 5ms (e.g., S3 fetch or slow filter).
	defaultIdleFlushDelay = 5 * time.Millisecond
)

type eachSlot struct {
	batch       []colVec
	payloadCols []vec.Column
	swapped     []int
}

var eachSlotPool = mem.Pool[eachSlot]{Reset: func(s *eachSlot) bool {
	held := 0
	for i := range s.batch {
		held += s.batch[i].held()
		s.batch[i].reset()
	}
	for i := range s.payloadCols {
		held += s.payloadCols[i].Retained()
	}
	s.swapped = s.swapped[:0]
	return held <= maxPooledSlotBytes
}}

func claimLimitRows(handed *atomic.Int64, count, limit int) int {
	lim := int64(limit)
	for {
		cur := handed.Load()
		rem := lim - cur
		if rem <= 0 {
			return 0
		}
		take := min(int64(count), rem)
		if handed.CompareAndSwap(cur, cur+take) {
			return int(take)
		}
	}
}

// eachEmitter serializes fn calls across scan workers with zero channel
// handoffs and zero extra consumer goroutines, while optionally triggering
// OnIdleFlush if a gap between blocks exceeds idleDelay.
type eachEmitter struct {
	mu        sync.Mutex
	budget    *mem.Budget
	op        string
	fn        func(*Result) error
	onIdle    func() error
	idleDelay time.Duration
	cancel    context.CancelFunc

	idleTimer   *time.Timer
	idlePending bool
	idleErr     error
	closed      bool
}

func newEachEmitter(budget *mem.Budget, op string, cancel context.CancelFunc, onIdle func() error, idleDelay time.Duration, fn func(*Result) error) *eachEmitter {
	if idleDelay <= 0 {
		idleDelay = defaultIdleFlushDelay
	}
	return &eachEmitter{
		budget:    budget,
		op:        op,
		fn:        fn,
		onIdle:    onIdle,
		idleDelay: idleDelay,
		cancel:    cancel,
	}
}

func (e *eachEmitter) deliver(ctx context.Context, res *Result) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.idlePending = false
	if e.idleTimer != nil {
		e.idleTimer.Stop()
	}
	if e.idleErr != nil {
		return e.idleErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var charged int64
	if e.budget != nil {
		charged = res.RetainedBytes()
		if err := e.budget.Reserve(charged, e.op); err != nil {
			return err
		}
		defer e.budget.Release(charged)
	}
	if err := e.fn(res); err != nil {
		return err
	}
	if e.onIdle != nil && !e.closed {
		e.idlePending = true
		if e.idleTimer == nil {
			e.idleTimer = time.AfterFunc(e.idleDelay, e.fireIdle)
		} else {
			e.idleTimer.Reset(e.idleDelay)
		}
	}
	return nil
}

func (e *eachEmitter) fireIdle() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed || !e.idlePending || e.idleErr != nil {
		return
	}
	e.idlePending = false
	defer func() {
		if v := recover(); v != nil {
			e.idleErr = panicerr.New(v)
			if e.cancel != nil {
				e.cancel()
			}
		}
	}()
	if err := e.onIdle(); err != nil {
		e.idleErr = err
		if e.cancel != nil {
			e.cancel()
		}
	}
}

func (e *eachEmitter) close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.closed = true
	e.idlePending = false
	if e.idleTimer != nil {
		e.idleTimer.Stop()
		e.idleTimer = nil
	}
	return e.idleErr
}

// Each runs a plan of rows that neither aggregates nor sorts, and hands the
// rows of each block that has any to fn, in no order among blocks. One
// goroutine calls fn at a time; the *Result passed to fn is valid until fn
// returns. A limit ends the scan once that many rows were handed over, and so
// does an error of fn, which Each returns.
func Each(ctx context.Context, snap *colstore.Snapshot, plan Node, opts Options, fn func(*Result) error) error {
	if snap.NeedsPrepare() {
		minT, maxT := scanTimeBounds(plan)
		prepared, owned, err := snap.PrepareTimeRange(ctx, minT, maxT)
		if err != nil {
			return err
		}
		if owned {
			defer prepared.Release()
			snap = prepared
		}
	}
	q, err := compilePlan(ctx, snap, plan, false)
	if err != nil {
		return err
	}
	defer q.close()
	if q.agg != nil || len(q.order) != 0 || q.dedup != nil || q.stream != nil {
		return unsupported("rows are handed over as they are scanned: without an aggregate, streamstats, dedup or a sort")
	}
	if opts.OnStreamSchema != nil {
		opts.OnStreamSchema(q.streamSchema(snap))
	}
	n, tracked := resolveWorkers(opts.Workers, opts.MaxWorkers)
	if tracked {
		defer running.Add(-1)
	}
	budget := opts.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	if len(q.scores) != 0 {
		acct := mem.NewAccount(budget, "bm25")
		defer acct.ReleaseAll()
		if err := q.prepareScores(mem.WithBudget(ctx, budget), snap, opts, &acct); err != nil {
			return err
		}
	}
	scanCtx, scanCancel := context.WithCancel(ctx)
	defer scanCancel()
	x := &execution{ctx: scanCtx, budget: budget, op: q.memOp(), q: q, workers: make([]*worker, n)}
	if q.restPath >= 0 {
		x.restState = &restExecState{}
	}
	if q.places {
		x.ords = make(map[uint64]int, len(snap.Parts()))
		for i, h := range snap.Parts() {
			x.ords[h.MetaCacheID()] = i
		}
	}
	defer x.release()

	emitter := newEachEmitter(budget, x.op, scanCancel, opts.OnIdleFlush, opts.IdleFlushDelay, fn)
	var handed atomic.Int64

	// When worker concurrency exceeds maxStreamProjectSlots (e.g., 16-32 vCPU
	// servers), bound simultaneous payload projection buffers via a pooled
	// slot semaphore so wide streaming exports stay O(4 * block_size) RSS
	// while keeping full filter parallelism across all workers.
	var (
		slotCh       chan *eachSlot
		leasedSlots  []*eachSlot
		payloadStart = q.filtered * kindSlots
		payloadSlots = len(q.paths)*kindSlots - payloadStart
	)
	if n > maxStreamProjectSlots {
		slotCount := maxStreamProjectSlots
		if budget != nil && budget.Limit() > 0 && budget.Limit() <= 16<<20 {
			slotCount = 2
		}
		slotCh = make(chan *eachSlot, slotCount)
		leasedSlots = make([]*eachSlot, slotCount)
		for i := range slotCount {
			s := eachSlotPool.Get()
			if payloadSlots > 0 && len(s.payloadCols) < payloadSlots {
				s.payloadCols = make([]vec.Column, payloadSlots)
			}
			leasedSlots[i] = s
			slotCh <- s
		}
		defer func() {
			for _, s := range leasedSlots {
				eachSlotPool.Put(s)
			}
		}()
	}

	x.streamProject = func(_ int, w *worker, count int, idx []uint32) error {
		if q.limit > 0 {
			rows := claimLimitRows(&handed, count, q.limit)
			if rows <= 0 {
				return errEnough
			}
			count = rows
			if idx != nil {
				idx = idx[:rows]
			}
		}

		var batchPtr *[]colVec
		if slotCh != nil {
			var slot *eachSlot
			select {
			case slot = <-slotCh:
			case <-scanCtx.Done():
				return scanCtx.Err()
			}
			defer func() { slotCh <- slot }()
			swapped := slot.swapped[:0]
			if payloadSlots > 0 {
				for s := payloadStart; s < len(w.cols); s++ {
					if w.state[s] == 0 {
						idxSlot := s - payloadStart
						w.cols[s], slot.payloadCols[idxSlot] = slot.payloadCols[idxSlot], w.cols[s]
						swapped = append(swapped, s)
					}
				}
			}
			slot.swapped = swapped
			defer func() {
				for _, s := range slot.swapped {
					idxSlot := s - payloadStart
					w.cols[s], slot.payloadCols[idxSlot] = slot.payloadCols[idxSlot], w.cols[s]
				}
				slot.swapped = slot.swapped[:0]
			}()
			batchPtr = &slot.batch
		} else {
			batchPtr = &w.row.batch
		}

		if w.filtered < len(w.wants) {
			w.b.Ahead(w.wants[w.filtered:])
		}
		if err := w.projectInto(batchPtr, count, idx); err != nil {
			return err
		}
		cols, _, err := x.shownWithWorkers(snap, *batchPtr, count, 1)
		if err != nil {
			return err
		}
		if err := emitter.deliver(scanCtx, &Result{Columns: cols, Rows: count}); err != nil {
			return err
		}
		if q.limit > 0 && x.taken.Add(int64(count)) >= int64(q.limit) {
			return errEnough
		}

		return nil
	}

	scan := q.opts
	scan.Workers = n
	if opts.Forgetful {
		scan.Condition = ""
	}
	if x.scanText = opts.ScanText; x.scanText {
		scanText(q, &scan)
	}
	x.condition = scan.Condition
	// A plan that takes its first rows as they come ends the scan early.
	scan.Ramp = q.limit > 0 && len(q.order) == 0
	scan.Kept = x.kept
	if snap.NeedsPin() {
		if capM := snap.MaxMappedParts(); capM > 1 {
			// Cap a single streaming scan's window so slow readers leave
			// mapping headroom for concurrent queries while staying within
			// maxStreamProjectSlots.
			scan.MaxPinnedParts = max(1, min(maxStreamProjectSlots, capM/2))
		} else if capM == 1 {
			scan.MaxPinnedParts = 1
		}
	}

	scanStats, scanErr := snap.Scan(scanCtx, scan, x.block)
	idleErr := emitter.close()

	if opts.Stats != nil {
		*opts.Stats = x.collectStats(scanStats, 0, 0, 0, "")
	}
	if opts.RestResolved != nil && q.restPath >= 0 {
		active := x.workers[:0:0]
		for _, w := range x.workers {
			if w != nil {
				active = append(active, w)
			}
		}
		*opts.RestResolved = x.collectRestResolved(active)
	}
	if idleErr != nil {
		return budget.Check(idleErr)
	}
	if scanErr != nil && !errors.Is(scanErr, errEnough) {
		return budget.Check(scanErr)
	}

	return budget.Err()
}

// EachParallel runs a non-aggregating, non-sorting plan and invokes fn
// concurrently from each scan worker goroutine with its stable workerID
// (0..workers-1). Unlike Each, fn is not serialized by a mutex; callers must
// synchronize any state shared across workerIDs. The *Result passed to fn is
// valid only until fn returns.
func EachParallel(ctx context.Context, snap *colstore.Snapshot, plan Node, opts Options, fn func(workerID int, res *Result) error) error {
	if snap.NeedsPrepare() {
		minT, maxT := scanTimeBounds(plan)
		prepared, owned, err := snap.PrepareTimeRange(ctx, minT, maxT)
		if err != nil {
			return err
		}
		if owned {
			defer prepared.Release()
			snap = prepared
		}
	}
	q, err := compilePlan(ctx, snap, plan, false)
	if err != nil {
		return err
	}
	defer q.close()
	if q.agg != nil || len(q.order) != 0 || q.dedup != nil || q.stream != nil {
		return unsupported("rows are handed over as they are scanned: without an aggregate, streamstats, dedup or a sort")
	}
	n, tracked := resolveWorkers(opts.Workers, opts.MaxWorkers)
	if tracked {
		defer running.Add(-1)
	}
	budget := opts.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	if len(q.scores) != 0 {
		acct := mem.NewAccount(budget, "bm25")
		defer acct.ReleaseAll()
		if err := q.prepareScores(mem.WithBudget(ctx, budget), snap, opts, &acct); err != nil {
			return err
		}
	}
	scanCtx, scanCancel := context.WithCancel(ctx)
	defer scanCancel()
	x := &execution{ctx: scanCtx, budget: budget, op: q.memOp(), q: q, workers: make([]*worker, n)}
	if q.restPath >= 0 {
		x.restState = &restExecState{}
	}
	if q.places {
		x.ords = make(map[uint64]int, len(snap.Parts()))
		for i, h := range snap.Parts() {
			x.ords[h.MetaCacheID()] = i
		}
	}
	defer x.release()

	var handed atomic.Int64
	x.streamProject = func(workerID int, w *worker, count int, idx []uint32) error {
		if q.limit > 0 {
			rows := claimLimitRows(&handed, count, q.limit)
			if rows <= 0 {
				return errEnough
			}
			count = rows
			if idx != nil {
				idx = idx[:rows]
			}
		}
		if w.filtered < len(w.wants) {
			w.b.Ahead(w.wants[w.filtered:])
		}
		if err := w.projectInto(&w.row.batch, count, idx); err != nil {
			return err
		}
		cols, _, err := x.shownWithWorkers(snap, w.row.batch, count, 1)
		if err != nil {
			return err
		}
		res := &Result{Columns: cols, Rows: count}
		var charged int64
		if budget != nil {
			charged = res.RetainedBytes()
			if err := budget.Reserve(charged, x.op); err != nil {
				return err
			}
		}
		callErr := fn(workerID, res)
		if charged > 0 {
			budget.Release(charged)
		}
		if callErr != nil {
			scanCancel()
			return callErr
		}
		if q.limit > 0 && x.taken.Add(int64(count)) >= int64(q.limit) {
			return errEnough
		}
		return nil
	}

	scan := q.opts
	scan.Workers = n
	if opts.Forgetful {
		scan.Condition = ""
	}
	if x.scanText = opts.ScanText; x.scanText {
		scanText(q, &scan)
	}
	x.condition = scan.Condition
	scan.Ramp = q.limit > 0 && len(q.order) == 0
	scan.Kept = x.kept

	scanStats, scanErr := snap.Scan(scanCtx, scan, x.block)

	if opts.Stats != nil {
		*opts.Stats = x.collectStats(scanStats, 0, 0, 0, "")
	}
	if opts.RestResolved != nil && q.restPath >= 0 {
		active := x.workers[:0:0]
		for _, w := range x.workers {
			if w != nil {
				active = append(active, w)
			}
		}
		*opts.RestResolved = x.collectRestResolved(active)
	}
	if scanErr != nil && !errors.Is(scanErr, errEnough) {
		return budget.Check(scanErr)
	}

	return budget.Err()
}

// Run executes plan over snap and returns its rows.
func Run(ctx context.Context, snap *colstore.Snapshot, plan Node, opts Options) (*Result, error) {
	return run(ctx, snap, plan, opts, true, true, true, defaultLimits())
}

// RunLake executes plan over an external LakeSource (Tier 0 metadata fast paths
// and Tier 1/2 virtual-block streams) while leaving the local *colstore.Snapshot
// mmap execution path untouched.
func RunLake(ctx context.Context, src LakeSource, plan Node, opts Options) (*Result, error) {
	return runLake(ctx, src, plan, opts)
}

func run(ctx context.Context, snap *colstore.Snapshot, plan Node, opts Options, allowRowTop, allowSeeded, allowTwoInt bool, limits aggLimits) (*Result, error) {
	if snap.NeedsPrepare() {
		minT, maxT := scanTimeBounds(plan)
		prepared, owned, err := snap.PrepareTimeRange(ctx, minT, maxT)
		if err != nil {
			return nil, err
		}
		if owned {
			defer prepared.Release()
			snap = prepared
		}
	}
	q, err := compilePlan(ctx, snap, plan, false)
	if err != nil {
		return nil, err
	}
	defer q.close()
	if !allowRowTop {
		q.rowTop = nil
	}
	if !allowSeeded {
		q.seeded = nil
	}
	if !allowTwoInt {
		q.twoInt = false
		q.oneInt = false
	}
	n, tracked := resolveWorkers(opts.Workers, opts.MaxWorkers)
	if tracked {
		defer running.Add(-1)
	}
	var recentSkipped int64
	if q.stream == nil && q.dedup == nil && q.byTime < 0 && q.filter == nil && len(q.order) == 2 && q.opts.MinTime == 0 && q.opts.MaxTime == 0 &&
		q.rowExprs[q.timeCol].kind == vec.KindInt && !slices.ContainsFunc(q.rowExprs, func(e *sexpr) bool { return e.op != OpColumn && e.op != opPlace }) {
		view, skipped, err := snap.Recent(ctx, q.limit)
		if err != nil {
			return nil, err
		}
		if view != nil {
			defer view.Release()
			snap, recentSkipped = view, skipped
		}
	}
	var ords map[uint64]int
	if q.located != nil || q.places {
		ords = make(map[uint64]int, len(snap.Parts()))
		for i, h := range snap.Parts() {
			ords[h.MetaCacheID()] = i
		}
	}
	budget := opts.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	if len(q.scores) != 0 {
		acct := mem.NewAccount(budget, "bm25")
		defer acct.ReleaseAll()
		if err := q.prepareScores(mem.WithBudget(ctx, budget), snap, opts, &acct); err != nil {
			return nil, err
		}
	}
	store := opts.Spill
	if store == nil {
		store = spill.StoreFrom(ctx)
	}
	queryID := spill.QueryIDFrom(ctx)
	if budget != nil && (q.agg != nil || len(q.order) > 0 || q.dedup != nil || q.stream != nil) {
		budget.RegisterSpillable()
		defer budget.UnregisterSpillable()
	}
	memStage := stageBudgetFor(budget)
	if limits.StageBudget == stageBudget {
		limits.StageBudget = memStage
	}
	op := q.memOp()
	// hashedFor says why a plan that could run in key order did not.
	hashedFor := ""
	if q.ordered != nil {
		x := &execution{limits: limits, ctx: ctx, budget: budget, spill: store, queryID: queryID, op: op, q: q, workers: make([]*worker, n), streaming: true, ords: ords, scanText: opts.ScanText}
		res, err := x.runOrdered(ctx, snap)
		q.ordered.key.Release()
		err = budget.Check(err)
		if !errors.Is(err, errUnordered) {
			return res, err
		}
		hashedFor = err.Error()
	}
	partBits := partitionBitsFor(n, memStage)
	if store != nil {
		partBits = spillPartitionBits(n)
	}
	x := &execution{limits: limits, ctx: ctx, budget: budget, spill: store, queryID: queryID, op: op, q: q, workers: make([]*worker, n), ords: ords, partBits: partBits}
	if q.restPath >= 0 {
		x.restState = &restExecState{}
	}
	if q.fusedDC != nil {
		if x.fusedDC, err = newFusedDCState(q.fusedDC.vset, budget, op); err != nil {
			return nil, err
		}
	}
	if q.agg != nil && q.agg.group >= 0 {
		if err := budget.Reserve(sharedGroupBytes, op); err != nil {
			return nil, err
		}
		x.shared = &sharedGroups{}
	}
	if q.agg != nil && len(q.agg.keys) > 1 {
		x.others = newOtherGroups(budget, op)
	}
	defer x.release()
	scan := q.opts
	scan.Workers = n
	if opts.Forgetful {
		scan.Condition = ""
	}
	if x.scanText = opts.ScanText; x.scanText {
		scanText(q, &scan)
	}
	x.condition = scan.Condition
	if q.rowTop != nil {
		x.rowTop = newRowTopState(q)
		scan.NewestFirst = q.rowTop.newestFirst
	}
	scan.Ramp = q.agg == nil && q.limit > 0 && (len(q.order) == 0 || x.rowTop != nil)
	scan.Kept = x.kept
	if snap.NeedsPin() && q.agg != nil {
		// Resolve any part-dictionary coded aggregations at the end of each
		// bounded scan window while that window's parts are still pinned.
		scan.OnBatchDone = func() error {
			if x.coded == nil {
				return nil
			}
			active := x.workers[:0:0]
			for _, w := range x.workers {
				if w != nil {
					active = append(active, w)
				}
			}
			return x.finishCoded(active)
		}
	}
	if q.dedup != nil {
		if opts.PageRows > 0 && opts.PageRows == q.limit-1 {
			x.pageRows = opts.PageRows
		}
		x.dedup = newDedupScan(q.dedup, budget, op)
		if q.byTime != 0 && q.limit > 0 {
			scan.ByTime, scan.Bound = q.byTime, &x.dedup.bound
		}
	} else if q.byTime != 0 {
		rank := q.limit
		if opts.PageRows > 0 && opts.PageRows == q.limit-1 {
			rank, x.pageRows = opts.PageRows, opts.PageRows
		}
		x.first = newFirstTimes(rank, q.byTime < 0)
		x.first.waitExtra = x.pageRows > 0
		scan.ByTime, scan.Bound = q.byTime, &x.first.bound
	}
	if q.least != nil {
		x.least = newLeastScan(q.least, n)
		scan.ByTime, scan.Bound = x.least.byTime(), &x.least.bound
	}
	var stats colstore.ScanStats
	var counted *countedParts
	var sliced *timeSlicedParts
	var reusedBlocks int64
	if q.wand != nil {
		if err = x.runWand(snap, &stats); err != nil {
			return nil, budget.Check(err)
		}
	} else if q.stream != nil {
		scanStats, err := x.runStreamStats(ctx, snap, scan, n)
		addScanStats(&stats, scanStats)
		if err != nil && !errors.Is(err, errEnough) {
			return nil, budget.Check(err)
		}
		if err := budget.Err(); err != nil {
			return nil, err
		}
	} else if q.seeded != nil {
		x.seeded = newSeededLimitState(q, budget, op)
		scanStats, err := x.runSeededLimit(ctx, snap, scan, n)
		addScanStats(&stats, scanStats)
		if err != nil && !errors.Is(err, errEnough) {
			return nil, budget.Check(err)
		}
		if err := budget.Err(); err != nil {
			return nil, err
		}
	} else if q.agg == nil || !q.agg.chartDrop {
		counted = x.countParts(snap)
		if counted == nil {
			counted, err = x.countPartWords(snap)
			if err != nil {
				return nil, budget.Check(err)
			}
		}
		if counted == nil {
			counted, err = x.sumPartInts(snap)
			if err != nil {
				return nil, budget.Check(err)
			}
		}
		if counted != nil && counted.allDone {
			stats.SkippedByTime += counted.skippedByTime
		} else {
			var rp *reusePlan
			if len(q.scores) == 0 && opts.ResultCache.Enabled() && !opts.NoResultReuse && !opts.Forgetful && !opts.ScanText {
				if sig, ok := buildResultSig(q, findScanNode(plan), opts.ResultScope); ok {
					rp = planResultReuse(snap, sig, counted, opts.ResultCache)
				}
			}
			sliced, err = x.countByTimeSlices(ctx, snap, counted, rp, n)
			if err != nil {
				return nil, budget.Check(err)
			}
			var grouped *groupWordParts
			if sliced == nil || !sliced.allDone {
				grouped, err = x.countGroupWords(ctx, snap, counted, rp, n)
				if err != nil {
					return nil, budget.Check(err)
				}
				if grouped != nil {
					stats.Blocks += grouped.blocks
					stats.SkippedByTime += grouped.skippedByTime
					stats.SkippedByToken += grouped.skippedByToken
					stats.SkippedAsEmpty += grouped.skippedAsEmpty
				}
			}
			if rp != nil && (len(rp.hits) > 0 || len(rp.missed) > 0) {
				q.twoInt = false
				q.oneInt = false
				reusedBlocks = rp.reusedBlocks
				stats, err = x.runWithResultReuse(ctx, snap, scan, counted, sliced, rp, opts.ResultCache, n)
				if err != nil && !errors.Is(err, errEnough) {
					return nil, budget.Check(err)
				}
				if err := budget.Err(); err != nil {
					return nil, err
				}
			} else if grouped != nil && grouped.allDone {
				// All remaining blocks settled directly from GroupWordDirs / GroupWordLists.
			} else if sliced != nil && sliced.allDone {
				stats.SkippedByTime += sliced.skippedByTime
			} else {
				if sliced != nil {
					stats.SkippedByTime += sliced.skippedByTime
				}
				switch {
				case counted != nil || sliced != nil || grouped != nil:
					scan.Skip = func(p *part.Part, blk int) bool {
						return (counted != nil && counted.skip(p, blk)) ||
							(sliced != nil && sliced.skip(p, blk)) ||
							(grouped != nil && grouped.skip(p, blk))
					}
				case (q.firstRowSkip != nil || (q.dedup != nil && q.dedup.skipBySortKey)) &&
					slices.ContainsFunc(snap.Parts(), func(h *colstore.Handle) bool { return h.MetaOrdered() }):
					scan.Skip = x.skipKeyBoundary
				}
				if !snap.NeedsPin() && scan.ByTime == 0 && scan.Bound == nil && !scan.Ramp && x.snapNeedsLocalBatchPrefetch(snap) {
					scan.BatchFunc = x.execBatch
				}
				var scanStats colstore.ScanStats
				scanStats, err = snap.Scan(ctx, scan, x.block)
				addScanStats(&stats, scanStats)
				if err != nil && !errors.Is(err, errEnough) {
					return nil, budget.Check(err)
				}
				if err := budget.Err(); err != nil {
					return nil, err
				}
			}
		}
	}
	active := x.workers[:0:0]
	for _, w := range x.workers {
		if w != nil {
			active = append(active, w)
		}
	}
	var sinks []*sink
	if q.agg != nil {
		if sinks, err = x.finishAggregate(active); err != nil {
			return nil, budget.Check(err)
		}
	} else if q.dedup == nil {
		for _, w := range active {
			sinks = append(sinks, &w.sink)
		}
	}
	res := &Result{MatchedAll: q.dedup == nil && recentSkipped == 0 && stats.Limited == 0 && err == nil}
	if res.Columns, res.Rows, err = x.finish(snap, sinks); err != nil {
		return nil, budget.Check(err)
	}
	res.HasMore = x.hasMore || x.pageRows > 0 && x.first != nil && !x.first.waitExtra
	if q.restPath >= 0 {
		res.RestResolved = x.collectRestResolved(active)
	}
	var countedBlocks int64
	if counted != nil {
		countedBlocks = counted.blocks
	}
	res.Stats = x.collectStats(stats, recentSkipped, countedBlocks, reusedBlocks, hashedFor)
	for _, w := range active {
		res.MatchedAll = res.MatchedAll && !w.partialCount
	}

	return res, nil
}

func (x *execution) collectStats(stats colstore.ScanStats, recentSkipped, countedBlocks, reusedBlocks int64, hashedFor string) Stats {
	st := Stats{
		Blocks:         stats.Blocks,
		SkippedByKey:   stats.SkippedByKey + x.skippedByKey.Load(),
		SkippedByToken: stats.SkippedByToken,
		SkippedByTime:  stats.SkippedByTime + recentSkipped,
		SkippedAsEmpty: stats.SkippedAsEmpty,
		CountedByIndex: countedBlocks,
		ReusedBlocks:   reusedBlocks,
		HeldBytes:      x.held(),
		SpilledBytes:   x.spilledBytes.Load(),
		HashedFor:      hashedFor,
	}
	if w := x.q.wand; w != nil {
		st.BM25SkippedBlocks, st.BM25SkippedMini = w.skippedBlocks, w.skippedMini
	}
	for _, w := range x.workers {
		if w == nil {
			continue
		}
		st.SkippedByStats += w.undecoded
		st.ColumnsSearched += w.searched
		st.ColumnsSkippedByToken += w.unsearched
		st.WordsByList += w.wordsByList
		st.WordsByFilter += w.wordsByFilter
		st.WordsByText += w.wordsByText
		st.CountedByDirectory += w.byDirectory
		st.TextPagesRead += w.pagesRead
		st.TextPagesSkipped += w.pagesSkipped
		st.BlocksMatched += w.blocks
		st.RowsMatched += w.matched
		st.AggregatedByCode += w.agg.coded.blocks
		st.ColumnsFilteredByCode += w.judgedColumns
		st.ColumnsRuledOutByDictionary += w.ruledOut
		st.CountedByTime += w.byTime
		st.CountedByTimePartial += w.byTimePartial
		st.TimeMissedFilter += w.timeMissed[missFilter]
		st.TimeMissedRecord += w.timeMissed[missRecord]
		st.TimeMissedKeys += w.timeMissed[missKeys]
		st.TimeMissedNulls += w.timeMissed[missNulls]
	}

	return st
}

// held returns the bytes the execution holds in arenas and buffers.
func (x *execution) held() int64 {
	n := 0
	if x.dedup != nil {
		n += x.dedup.held()
	}
	if x.fusedDC != nil {
		n += x.fusedDC.held()
	}
	if x.seeded != nil {
		n += x.seeded.held()
	}
	if x.shared != nil {
		n += x.shared.held()
	}
	if s := x.others; s != nil {
		n += s.arena.Size() + s.table.Retained()
	}
	for _, w := range x.workers {
		if w != nil {
			n += w.arena.Size() + w.held() + w.sink.held() + w.agg.coded.held() + w.agg.sp.held()
			if w.ext != nil {
				n += w.ext.coded.held()
			}
			if w.agg.table != nil {
				n += w.agg.table.Retained() + 8*cap(w.agg.words)
			}
			n += 8 * cap(w.agg.seededWords)
			if w.agg.twoIntTable != nil {
				n += w.agg.twoIntTable.Retained() + 8*cap(w.agg.twoIntWords)
			}
			if w.agg.oneIntTable != nil {
				n += w.agg.oneIntTable.Retained() + 8*cap(w.agg.oneIntWords)
			}
			for _, users := range w.agg.users {
				n += 8 * cap(users)
			}
		}
	}
	for i := range x.mergers {
		n += x.mergers[i].held()
	}
	for _, v := range x.verdicts {
		n += 8 * cap(v.bits)
		if sv := v.settled.Load(); sv != nil {
			n += cap(sv.lut) + 8*cap(sv.bits)
		}
	}
	for i := range x.parts {
		n += x.parts[i].held()
	}
	for i := range x.dparts {
		if set := x.dparts[i].set; set != nil {
			n += set.Retained()
		}
	}

	return int64(n)
}

func (x *execution) release() {
	x.releaseCoded()
	x.releaseVerdicts()
	if x.aggSpill != nil {
		x.aggSpill.close()
		x.aggSpill = nil
	}
	if x.dedup != nil {
		x.dedup.release()
	}
	if x.fusedDC != nil {
		x.fusedDC.release()
	}
	if x.seeded != nil {
		x.seeded.release()
	}
	if x.shared != nil {
		x.shared.release()
		x.budget.Release(sharedGroupBytes)
	}
	if x.others != nil {
		x.others.release()
	}
	for _, w := range x.workers {
		if w != nil {
			w.release()
		}
	}
	for i := range x.parts {
		x.parts[i].release()
	}
	for i := range x.twoIntParts {
		x.twoIntParts[i].release()
	}
	for i := range x.oneIntParts {
		x.oneIntParts[i].release()
	}
	for i := range x.dparts {
		if set := x.dparts[i].set; set != nil {
			set.Release()
			x.dparts[i].set = nil
		}
		x.dparts[i].acct.ReleaseAll()
	}
	for i := range x.mergers {
		if m := &x.mergers[i]; m.arena != nil {
			m.own.release()
			m.twoIntOwn.release()
			m.oneIntOwn.release()
			if m.set != nil {
				m.set.Release()
			}
			for d := range m.users {
				wordPool.Put(m.users[d])
			}
			m.users = nil
			m.setAcct.ReleaseAll()
			m.usersAcct.ReleaseAll()
			m.sink.release()
			m.arena.Free()
			for c := range m.batch {
				m.batch[c].keys, m.batch[c].isConst, m.batch[c].constVal = nil, false, Value{}
			}
			clear(m.post.out)
			mergeScratchPool.Put(m.mergeScratch)
		}
	}
}

// block runs the plan's scan-side operators over one block.
func (x *execution) block(n int, p *part.Part, b *part.Block) error {
	if err := x.check(); err != nil {
		return err
	}
	w := x.workers[n]
	if w == nil {
		w = newWorker(x)
		x.workers[n] = w
	}
	w.open(p, b)
	if skip, err := x.skipByTopBound(w); err != nil {
		return err
	} else if skip {
		return nil
	}
	q := x.q
	var constKey []byte
	var constOK, constDrop bool
	if len(q.timeKeys) > 0 && w.shared == nil {
		constKey, constOK, constDrop = w.agg.constantGroup()
	}
	// What the filter reads of the paths it looks words up in is asked for
	// before it first reads their index. The filter's other paths wait for
	// aheadOpen, and the rest of the plan waits until a block matches rows.
	if q.fusedDC != nil && x.skipFusedDCKeyBlock(w) {
		if !w.decoded {
			w.undecoded++
		}
		x.empty(w)

		return nil
	}
	if w.early > 0 {
		w.aheadEarly(constOK && !w.blockHasRest)
		if err := w.faulted(nil); err != nil {
			return err
		}
	}
	if q.fusedDC != nil {
		return x.fusedDCBlock(w)
	}
	cut, miss := x.cuts(p, b), missFilter
	if cut && q.timeKeys != nil {
		var err error
		if miss, err = x.cutByTime(w, p, b); miss == timeCounted || err != nil {
			return err
		}
	}
	count, idx := w.rows, []uint32(nil)
	var sel *selection
	if q.filter != nil {
		singleGroup := q.agg != nil && q.agg.rowsOnly && (len(q.agg.keys) == 0 || constOK)
		if !w.blockHasRest && singleGroup {
			n, ok, err := w.directoryCount(q.filter)
			if err = w.faulted(err); err != nil {
				return err
			}
			if ok {
				w.byDirectory++

				return x.finishSingleGroup(w, n, constKey, constDrop, miss, false)
			}
			n, ok = w.presenceCount(q.filter)
			if err = w.faulted(nil); err != nil {
				return err
			}
			if ok {
				return x.finishSingleGroup(w, n, constKey, constDrop, miss, cut || q.timeGranule != 0)
			}
			n, ok, err = w.dictEntryCount(q.filter)
			if err = w.faulted(err); err != nil {
				return err
			}
			if ok {
				return x.finishSingleGroup(w, n, constKey, constDrop, miss, cut || q.timeGranule != 0)
			}
			n, ok, err = w.dictCount(q.filter)
			if err = w.faulted(err); err != nil {
				return err
			}
			if ok {
				return x.finishSingleGroup(w, n, constKey, constDrop, miss, cut || q.timeGranule != 0)
			}
			n, ok, err = w.groupWordCount(q.filter)
			if err = w.faulted(err); err != nil {
				return err
			}
			if ok {
				return x.finishSingleGroup(w, n, constKey, constDrop, miss, cut || q.timeGranule != 0)
			}
		}
		v, floor, err := w.evalBlock()
		if err != nil {
			return err
		}
		if floor != math.MinInt64 {
			w.partialCount = true
			if v == none {
				if w.misses != nil {
					w.misses.SetLatest(b.Index(), floor-1)
				}
				return nil
			}
		}
		switch s := &w.sels[0]; {
		case v == none:
			if !w.decoded {
				w.undecoded++
			}
			x.empty(w)

			return nil
		case v == all:
		case singleGroup:
			// A count of rows in one group needs their number alone.
			return x.finishSingleGroup(w, w.count(s), constKey, constDrop, miss, cut || q.timeGranule != 0)
		case (s.kind == selBits || s.kind == selMask) && q.agg != nil && q.agg.rowsOnly && len(q.agg.keys) > 0 &&
			q.dedup == nil && x.rowTop == nil && x.streamProject == nil && x.least == nil &&
			x.seeded == nil && w.pageMisses == nil && w.ext == nil && w.agg.canHistogramSel():
			count = w.count(s)
			if count > 0 && count < w.rows {
				sel = s
			}
		default:
			idx = w.toIndexes(s)
			count = len(idx)
		}
		switch count {
		case 0:
			x.empty(w)

			return nil
		case w.rows:
			idx = nil
			sel = nil
		default:
			// A moving cutoff can exclude older matches from this visit.
			if w.pageMisses != nil && floor == math.MinInt64 {
				w.pageMisses.RememberRows(b.Index(), idx)
			}
		}
	}
	w.blocks++
	w.matched += int64(count)
	// Without a time key only the blocks that the range cuts are counted
	// from their records: one inside the range has cheaper ways.
	if q.timeKeys != nil && (cut || q.timeGranule != 0) {
		if idx == nil && sel == nil && !cut {
			_, why, decodedTime, err := w.agg.byTime(p, b.Index(), math.MinInt64, math.MaxInt64)
			if err != nil {
				return err
			}
			if why == timeCounted {
				if decodedTime {
					w.byTimePartial++
				} else {
					w.byTime++
				}

				return nil
			}
			miss = why
		}
		w.timeMissed[miss]++
	}
	if constOK {
		if !constDrop {
			return w.agg.addConstGroup(constKey, count)
		}

		return nil
	}
	if q.dedup != nil {
		return x.dedupBlock(w, count, idx)
	}
	if q.agg != nil && w.agg.skipNullSeries() {
		return nil
	}
	if x.rowTop != nil {
		if x.rowTop.snap.Load() != nil {
			var filtered bool
			var err error
			if count, idx, filtered, err = w.filterByTopBound(count, idx); err != nil || (filtered && count == 0) {
				return err
			}
			if !filtered {
				if w.filtered < len(w.wants) {
					b.Ahead(w.wants[w.filtered:])
				}
			} else if w.afterLead < len(w.wants) {
				b.Ahead(w.wants[w.afterLead:])
			}
		} else if w.filtered < len(w.wants) {
			b.Ahead(w.wants[w.filtered:])
		}

		return w.project(count, idx)
	}
	if x.streamProject != nil {
		return x.streamProject(n, w, count, idx)
	}
	limited := q.agg == nil && q.limit > 0 && len(q.order) == 0
	if limited && x.taken.Load() >= int64(q.limit) {
		return errEnough
	}
	// What the block's rows read beyond the filter is asked for once the
	// block is known to decode them.
	if w.filtered < len(w.wants) {
		b.Ahead(w.wants[w.filtered:])
	}
	if q.agg != nil && x.least != nil {
		return x.leastBlock(w, n, count, idx)
	}
	if q.agg != nil {
		if sel != nil {
			return w.agg.blockSel(count, sel)
		}

		return w.agg.block(count, idx)
	}

	if err := w.project(count, idx); err != nil {
		return err
	}
	if limited && x.taken.Add(int64(count)) >= int64(q.limit) {
		return errEnough
	}

	return nil
}

// finishSingleGroup records n matching rows for a row-count aggregate that
// resolved to one group (either unkeyed or a block-constant group key).
func (x *execution) finishSingleGroup(w *worker, n int, constKey []byte, constDrop bool, miss timeMiss, recordMiss bool) error {
	if n == 0 {
		x.empty(w)

		return nil
	}
	w.blocks++
	w.matched += int64(n)
	if len(x.q.agg.keys) == 0 {
		w.agg.words[x.q.agg.rows] += int64(n)

		return nil
	}
	if recordMiss {
		w.timeMissed[miss]++
	}
	if !constDrop {
		return w.agg.addConstGroup(constKey, n)
	}

	return nil
}

// leastBlock takes the times of the rows of a block of a leastPlan, and
// aggregates those that the bound they give leaves in.
func (x *execution) leastBlock(w *worker, slot, count int, idx []uint32) error {
	l := x.least
	count, idx, err := l.narrow(w, slot, count, idx)
	if err != nil || count == 0 {
		return err
	}
	if _, _, err := w.agg.classify(count, idx); err != nil {
		return err
	}
	if err := l.offer(w, slot, count, idx); err != nil {
		return err
	}
	if count, idx, err = l.narrow(w, slot, count, idx); err != nil || count == 0 {
		return err
	}

	return w.agg.block(count, idx)
}

// kept returns the rows, or for a leastPlan the groups, that the plan has
// so far of those it keeps, for a scan that starts with few blocks; no
// worker runs while it is asked.
func (x *execution) kept() (have, want int) {
	q := x.q
	switch {
	case x.dedup != nil:
		return x.dedup.kept(), q.limit
	case x.least != nil:
		return len(x.least.kept.heap), q.limit
	case x.first != nil:
		return len(x.first.heap), q.limit
	case x.rowTop != nil:
		if x.rowTop.snap.Load() != nil || x.rowTop.unbounded.Load() {
			return 1, math.MaxInt
		}

		return x.rowTop.kept(), q.limit
	case len(q.order) == 0:
		return int(min(x.taken.Load(), int64(q.limit))), q.limit
	}

	return 0, q.limit
}

// empty remembers that no row of the worker's open block passes the filter,
// for the scans with the same filter that follow.
func (x *execution) empty(w *worker) {
	if w.misses != nil {
		w.misses.Add(w.b.Index())
	}
}

// forEachChecked calls fn for every i below n from up to workers goroutines,
// stopping early on error, cancellation, or an exceeded memory budget.
func forEachChecked(ctx context.Context, budget *mem.Budget, n, workers int, fn func(slot, i int) error) (err error) {
	workers = min(workers, n)
	if workers <= 1 {
		defer func() {
			if v := recover(); v != nil {
				err = panicerr.New(v)
			}
		}()
		for i := 0; i < n; i++ {
			if err := budget.Err(); err != nil {
				return err
			}
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return budget.Check(err)
				}
			}
			if err := fn(0, i); err != nil {
				return budget.Check(err)
			}
		}

		return budget.Err()
	}
	var next atomic.Int64
	var failed atomic.Bool
	var failMu sync.Mutex
	var failErr error
	setFailed := func(err error) {
		failMu.Lock()
		if failErr == nil {
			failErr = err
		}
		failMu.Unlock()
		failed.Store(true)
	}
	var panics panicerr.Group
	var wg sync.WaitGroup
	for slot := 0; slot < workers; slot++ {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			defer panics.Recover(setFailed)
			for !failed.Load() {
				if err := budget.Err(); err != nil {
					setFailed(err)

					return
				}
				if ctx != nil {
					if err := ctx.Err(); err != nil {
						setFailed(err)

						return
					}
				}
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				if err := fn(slot, i); err != nil {
					setFailed(err)

					return
				}
			}
		}(slot)
	}
	wg.Wait()
	if err := panics.Err(); err != nil {
		return err
	}
	if failErr != nil {
		return budget.Check(failErr)
	}

	return budget.Err()
}
