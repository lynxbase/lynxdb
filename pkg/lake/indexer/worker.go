package indexer

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	defaultRecentErrorCapacity = 64
	defaultOutageThreshold     = 3
	defaultHealthProbeBase     = 2 * time.Second
	defaultHealthProbeMax      = 60 * time.Second
)

// Origin distinguishes YAML-declared ("config") from runtime-created ("dynamic") indexers.
type Origin string

const (
	OriginConfig  Origin = "config"
	OriginDynamic Origin = "dynamic"
)

// RecentErrorEntry records a recent indexing or DLQ error for a worker.
type RecentErrorEntry struct {
	TS        time.Time `json:"ts"`
	Indexer   string    `json:"-"`
	SourceURI string    `json:"source_uri"`
	Attempts  int       `json:"attempts"`
	Action    string    `json:"action"`
	Error     string    `json:"error"`
}

// WorkerRuntimeStatus captures live telemetry counters and state for one worker.
type WorkerRuntimeStatus struct {
	StartedAt              *time.Time         `json:"started_at,omitempty"`
	InFlight               int64              `json:"in_flight"`
	PendingManifestEntries int                `json:"pending_manifest_entries"`
	ManifestEpoch          uint64             `json:"manifest_epoch"`
	LastManifestFlushAt    *time.Time         `json:"last_manifest_flush_at,omitempty"`
	FilesIndexed           int64              `json:"files_indexed"`
	FilesSkippedExisting   int64              `json:"files_skipped_existing"`
	FilesRaced412          int64              `json:"files_raced_412"`
	FilesIgnored           int64              `json:"files_ignored,omitempty"`
	FilesMissing           int64              `json:"files_missing,omitempty"`
	FilesFailed            int64              `json:"files_failed"`
	FilesDLQ               int64              `json:"files_dlq"`
	TotalLag               int64              `json:"total_lag"`
	Partitions             []PartitionOffset  `json:"partitions,omitempty"`
	RecentErrors           []RecentErrorEntry `json:"recent_errors"`
}

type activeTaskHandle struct {
	partition int32
	cancel    context.CancelFunc
	done      chan struct{}
}

// WorkerRuntimeOptions configures one managed event-driven Lake Indexer worker.
type WorkerRuntimeOptions struct {
	Config         config.LakeIndexerConfig
	Origin         Origin
	SourceStore    objstore.Store
	IndexStore     objstore.Store
	CleanupStores  func()
	Registry       *ShadowPrefixRegistry
	Queue          EventWorkQueue
	SpillDir       string
	Metrics        *IndexerMetrics
	FileObserver   MetricsObserver
	Logger         *slog.Logger
	CanReserveMem  func(ctx context.Context, want int64) error
	OnMemoryFreed  func()
	RetryAttempts  int
	RetryBase      time.Duration
	RetryMax       time.Duration
	ProbeBaseDelay time.Duration
	ProbeMaxDelay  time.Duration
	OutageTrips    int
}

// Worker executes a bounded pool of Parquet-to-.lxidx indexing goroutines fed
// by an SQS or Kafka EventWorkQueue with batched manifest durability, DLQ
// routing, and automatic self-healing across S3 and broker outages.
type Worker struct {
	cfg           config.LakeIndexerConfig
	origin        Origin
	srcStore      objstore.Store
	idxStore      objstore.Store
	cleanupStores func()
	registry      *ShadowPrefixRegistry
	queue         EventWorkQueue
	spillDir      string
	metrics       *IndexerMetrics
	fileObserver  MetricsObserver
	logger        *slog.Logger
	canReserveMem func(context.Context, int64) error
	onMemFreed    func()

	workers               int
	maxMemory             int64
	workerBudget          int64
	vblockRows            uint32
	maxOverhead           float64
	ackMode               string
	manifestFlushEvery    int
	manifestFlushInterval time.Duration
	staleSourceRetries    int
	maxDeliveryAttempts   int
	isKafka               bool
	hasDLQTopic           bool

	retryAttempts  int
	retryBase      time.Duration
	retryMax       time.Duration
	probeBaseDelay time.Duration
	probeMaxDelay  time.Duration
	outageTrips    int

	pool *mem.BytePool
	gate *aimdGate

	stateMu        sync.RWMutex
	state          WorkerState
	operatorPaused atomic.Bool
	startedAt      time.Time
	lastFlushAt    time.Time

	inFlight             atomic.Int64
	filesIndexed         atomic.Int64
	filesSkippedExisting atomic.Int64
	filesRaced412        atomic.Int64
	filesIgnored         atomic.Int64
	filesMissing         atomic.Int64
	filesFailed          atomic.Int64
	filesDLQ             atomic.Int64
	consecOutages        atomic.Int64

	activeMu    sync.Mutex
	activeSeq   uint64
	activeTasks map[uint64]*activeTaskHandle

	ackMu          sync.Mutex
	pendingAcks    []QueuedTask
	flushTriggerCh chan struct{}
	flushSerialize sync.Mutex

	degradeWakeCh chan struct{}
	stateWakeCh   chan struct{}

	errMu      sync.Mutex
	recentErrs []RecentErrorEntry

	runCtx       context.Context
	runCancel    context.CancelFunc
	intakeCtx    context.Context
	intakeCancel context.CancelFunc
	wg           sync.WaitGroup
	stopOnce     sync.Once
}

func newWorker(opts WorkerRuntimeOptions) *Worker {
	cfg := opts.Config.Clone()
	workers := cfg.Options.EffectiveWorkers()
	maxMem := int64(cfg.Options.EffectiveMaxMemory())
	workerBudget := effectiveWorkerBudget(0, maxMem, workers)

	maxDelivery := config.DefaultLakeMaxDeliveryAttempts
	isKafka := strings.EqualFold(cfg.Queue.Type, "kafka")
	hasDLQ := false
	if isKafka && cfg.Queue.Kafka != nil {
		maxDelivery = cfg.Queue.Kafka.EffectiveMaxDeliveryAttempts()
		hasDLQ = strings.TrimSpace(cfg.Queue.Kafka.DLQTopic) != ""
	} else if cfg.Queue.SQS != nil {
		maxDelivery = cfg.Queue.SQS.EffectiveMaxDeliveryAttempts()
	}

	retryAttempts := opts.RetryAttempts
	if retryAttempts <= 0 {
		retryAttempts = 4
	}
	retryBase := opts.RetryBase
	if retryBase <= 0 {
		retryBase = defaultRetryBaseBackoff
	}
	retryMax := opts.RetryMax
	if retryMax <= 0 {
		retryMax = defaultRetryMaxBackoff
	}
	probeBase := opts.ProbeBaseDelay
	if probeBase <= 0 {
		probeBase = defaultHealthProbeBase
	}
	probeMax := opts.ProbeMaxDelay
	if probeMax <= 0 {
		probeMax = defaultHealthProbeMax
	}
	outageTrips := opts.OutageTrips
	if outageTrips <= 0 {
		outageTrips = defaultOutageThreshold
	}

	w := &Worker{
		cfg:                   cfg,
		origin:                opts.Origin,
		srcStore:              opts.SourceStore,
		idxStore:              opts.IndexStore,
		cleanupStores:         opts.CleanupStores,
		registry:              opts.Registry,
		queue:                 opts.Queue,
		spillDir:              opts.SpillDir,
		metrics:               opts.Metrics,
		fileObserver:          opts.FileObserver,
		logger:                opts.Logger,
		canReserveMem:         opts.CanReserveMem,
		onMemFreed:            opts.OnMemoryFreed,
		workers:               workers,
		maxMemory:             maxMem,
		workerBudget:          workerBudget,
		vblockRows:            cfg.Options.EffectiveVBlockRows(),
		maxOverhead:           cfg.Options.EffectiveMaxOverhead(),
		ackMode:               cfg.Options.EffectiveAckMode(),
		manifestFlushEvery:    cfg.Options.EffectiveManifestFlushEvery(),
		manifestFlushInterval: cfg.Options.EffectiveManifestFlushInterval(),
		staleSourceRetries:    cfg.Options.EffectiveStaleSourceRetries(),
		maxDeliveryAttempts:   maxDelivery,
		isKafka:               isKafka,
		hasDLQTopic:           hasDLQ,
		retryAttempts:         retryAttempts,
		retryBase:             retryBase,
		retryMax:              retryMax,
		probeBaseDelay:        probeBase,
		probeMaxDelay:         probeMax,
		outageTrips:           outageTrips,
		pool:                  mem.NewBytePool("lake_indexer:"+cfg.Name, maxMem),
		gate:                  newAIMDGate(workers),
		state:                 StateStopped,
		activeTasks:           make(map[uint64]*activeTaskHandle),
		flushTriggerCh:        make(chan struct{}, 1),
		degradeWakeCh:         make(chan struct{}, 1),
		stateWakeCh:           make(chan struct{}, 1),
	}

	if kq, ok := opts.Queue.(*KafkaWorkQueue); ok {
		kq.SetOnRevoke(w.onKafkaPartitionsRevoked)
	}

	return w
}

// MemoryUsed returns bytes currently reserved by active BuildSidecar passes on w.
func (w *Worker) MemoryUsed() int64 {
	if w == nil || w.pool == nil {
		return 0
	}

	return w.pool.Used()
}

func (w *Worker) setState(st WorkerState) {
	w.stateMu.Lock()
	w.state = st
	w.stateMu.Unlock()
	notifyNonBlocking(w.stateWakeCh)
}

// State returns the worker's current lifecycle state.
func (w *Worker) State() WorkerState {
	w.stateMu.RLock()
	st := w.state
	w.stateMu.RUnlock()

	return st
}

// Start launches the worker pool, manifest flush loop, and self-healing supervisor.
func (w *Worker) Start() {
	if !w.cfg.IsEnabled() {
		w.setState(StateStopped)

		return
	}

	w.stateMu.Lock()
	w.state = StateStarting
	w.startedAt = time.Now().UTC()
	w.stateMu.Unlock()

	runCtx, runCancel := context.WithCancel(context.Background())
	intakeCtx, intakeCancel := context.WithCancel(runCtx)
	w.runCtx = runCtx
	w.runCancel = runCancel
	w.intakeCtx = intakeCtx
	w.intakeCancel = intakeCancel

	// Warm initial manifest epoch best-effort before entering running state.
	initCtx, initCancel := context.WithTimeout(runCtx, 5*time.Second)
	_, _ = w.registry.Refresh(initCtx)
	initCancel()

	w.setState(StateRunning)

	w.wg.Add(w.workers + 2)
	go w.runManifestFlushLoop(runCtx)
	go w.runHealthSupervisor(runCtx)
	for range w.workers {
		go w.runWorkerLoop(runCtx, intakeCtx)
	}
}

// Pause suspends queue consumption while keeping existing resources open.
func (w *Worker) Pause() {
	w.operatorPaused.Store(true)
	if w.queue != nil {
		w.queue.SetPaused(true)
	}
	cur := w.State()
	if cur == StateRunning || cur == StateStarting || cur == StateRecovering {
		w.setState(StatePaused)
	}
}

// Resume re-enables queue consumption on a paused worker.
func (w *Worker) Resume() {
	w.operatorPaused.Store(false)
	cur := w.State()
	if cur == StatePaused {
		if w.queue != nil {
			w.queue.SetPaused(false)
		}
		w.setState(StateRunning)
	}
}

// Flush immediately compacts pending sidecar entries into CURRENT and settles
// all queued ack_mode=manifest acknowledgements.
func (w *Worker) Flush(ctx context.Context) error {
	return w.flushManifestNow(ctx)
}

// Backfill runs a one-shot read-only S3PrefixScanner across the worker's
// configured source bucket and prefix, sharing the worker's ShadowPrefixRegistry
// so concurrent live events deduplicate via manifest Lookup or If-None-Match.
func (w *Worker) Backfill(ctx context.Context) (*Summary, error) {
	var idxBucket, idxPrefix, idxKeyPrefix string
	if strings.EqualFold(w.cfg.SidecarStore.Type, "s3") && w.cfg.SidecarStore.S3 != nil {
		idxBucket = strings.TrimSpace(w.cfg.SidecarStore.S3.Bucket)
		idxPrefix = normalizeKeyPrefix(w.cfg.SidecarStore.S3.Prefix)
		idxKeyPrefix = idxPrefix
	}

	epochBefore := w.registry.Epoch()
	sum, err := IndexLake(ctx, IndexLakeConfig{
		SourceStore:        w.srcStore,
		IndexStore:         w.idxStore,
		SourceBucket:       strings.TrimSpace(w.cfg.Source.Bucket),
		SourcePrefix:       normalizeKeyPrefix(w.cfg.Source.Prefix),
		IndexBucket:        idxBucket,
		IndexPrefix:        idxPrefix,
		IndexKeyPrefix:     idxKeyPrefix,
		Registry:           w.registry,
		Workers:            w.workers,
		MaxMemory:          w.maxMemory,
		VBlockRows:         w.vblockRows,
		MaxOverheadRatio:   w.maxOverhead,
		SpillDir:           w.spillDir,
		Puffin:             w.cfg.Options.Puffin,
		BinaryAsString:     w.cfg.Options.BinaryAsString,
		TimeFields:         w.cfg.Options.TimeFields,
		ManifestFlushEvery: w.manifestFlushEvery,
		Observer:           w.fileObserver,
		Logger:             w.logger,
	})
	if w.registry.Epoch() > epochBefore {
		now := time.Now().UTC()
		w.stateMu.Lock()
		if now.After(w.lastFlushAt) {
			w.lastFlushAt = now
		}
		w.stateMu.Unlock()
	}
	if sum != nil {
		if sum.FilesIndexed > 0 {
			w.filesIndexed.Add(sum.FilesIndexed)
			w.metrics.AddEvents(w.cfg.Name, OutcomeIndexed, int(sum.FilesIndexed))
		}
		if sum.FilesSkippedExisting > 0 {
			w.filesSkippedExisting.Add(sum.FilesSkippedExisting)
			w.metrics.AddEvents(w.cfg.Name, OutcomeSkipped, int(sum.FilesSkippedExisting))
		}
		if sum.FilesRaced412 > 0 {
			w.filesRaced412.Add(sum.FilesRaced412)
			w.metrics.AddEvents(w.cfg.Name, OutcomeRaced412, int(sum.FilesRaced412))
		}
		if sum.FilesFailed > 0 {
			w.filesFailed.Add(sum.FilesFailed)
			w.metrics.AddEvents(w.cfg.Name, OutcomeError, int(sum.FilesFailed))
		}
	}

	return sum, err
}

// Stop drains in-flight tasks up to timeout, performs a final manifest flush,
// commits all completed acks/offsets, and closes queue and store handles.
func (w *Worker) Stop(timeout time.Duration) error {
	var stopErr error
	w.stopOnce.Do(func() {
		if timeout <= 0 {
			timeout = config.DefaultLakeShutdownTimeout
		}
		prev := w.State()
		if prev == StateStopped && w.runCancel == nil {
			if w.queue != nil {
				_ = w.queue.Close()
			}
			if w.cleanupStores != nil {
				w.cleanupStores()
			}

			return
		}

		w.setState(StateStopping)
		if w.queue != nil {
			w.queue.SetPaused(true)
		}
		if w.intakeCancel != nil {
			w.intakeCancel()
		}

		// Wait for in-flight builds up to timeout before cancelling runCtx.
		drainDone := make(chan struct{})
		go func() {
			for w.inFlight.Load() > 0 {
				time.Sleep(5 * time.Millisecond)
			}
			close(drainDone)
		}()

		timer := time.NewTimer(timeout)
		select {
		case <-drainDone:
			timer.Stop()
		case <-timer.C:
		}

		// Final manifest flush and acknowledgement settlement before closing queue.
		flushCtx, flushCancel := context.WithTimeout(context.Background(), max(timeout/2, 5*time.Second))
		if ferr := w.flushManifestNow(flushCtx); ferr != nil {
			stopErr = ferr
		}
		flushCancel()

		if w.runCancel != nil {
			w.runCancel()
		}
		if w.queue != nil {
			if qerr := w.queue.Close(); qerr != nil && stopErr == nil {
				stopErr = qerr
			}
		}
		w.wg.Wait()

		if w.cleanupStores != nil {
			w.cleanupStores()
		}
		w.setState(StateStopped)
	})

	return stopErr
}

func (w *Worker) recordIgnored(n int) {
	if n <= 0 {
		return
	}
	w.filesIgnored.Add(int64(n))
	w.metrics.AddEvents(w.cfg.Name, OutcomeIgnored, n)
}

func (w *Worker) recordQueuePoisonPill(sourceURI string, attempts int, action string, err error) {
	w.filesDLQ.Add(1)
	w.filesFailed.Add(1)
	w.metrics.AddEvents(w.cfg.Name, OutcomeDLQ, 1)
	errMsg := "malformed event"
	if err != nil {
		errMsg = err.Error()
	}
	w.appendRecentError(sourceURI, attempts, action, errMsg)
}

func (w *Worker) appendRecentError(sourceURI string, attempts int, action, errMsg string) {
	entry := RecentErrorEntry{
		TS:        time.Now().UTC(),
		Indexer:   w.cfg.Name,
		SourceURI: sourceURI,
		Attempts:  attempts,
		Action:    action,
		Error:     errMsg,
	}
	w.errMu.Lock()
	if len(w.recentErrs) >= defaultRecentErrorCapacity {
		copy(w.recentErrs, w.recentErrs[1:])
		w.recentErrs[len(w.recentErrs)-1] = entry
	} else {
		w.recentErrs = append(w.recentErrs, entry)
	}
	w.errMu.Unlock()
}

// RuntimeStatus returns an atomic snapshot of the worker's runtime counters,
// partition lag, and recent error ring buffer.
func (w *Worker) RuntimeStatus() WorkerRuntimeStatus {
	w.stateMu.RLock()
	started := w.startedAt
	lastFlush := w.lastFlushAt
	w.stateMu.RUnlock()

	var startedPtr, flushPtr *time.Time
	if !started.IsZero() {
		t := started
		startedPtr = &t
	}
	if !lastFlush.IsZero() {
		t := lastFlush
		flushPtr = &t
	}

	var parts []PartitionOffset
	var totalLag int64
	if w.queue != nil {
		parts = w.queue.Partitions()
		totalLag = w.queue.TotalLag()
	}

	w.errMu.Lock()
	errs := make([]RecentErrorEntry, len(w.recentErrs))
	copy(errs, w.recentErrs)
	w.errMu.Unlock()

	return WorkerRuntimeStatus{
		StartedAt:              startedPtr,
		InFlight:               w.inFlight.Load(),
		PendingManifestEntries: w.registry.PendingCount(),
		ManifestEpoch:          w.registry.Epoch(),
		LastManifestFlushAt:    flushPtr,
		FilesIndexed:           w.filesIndexed.Load(),
		FilesSkippedExisting:   w.filesSkippedExisting.Load(),
		FilesRaced412:          w.filesRaced412.Load(),
		FilesIgnored:           w.filesIgnored.Load(),
		FilesMissing:           w.filesMissing.Load(),
		FilesFailed:            w.filesFailed.Load(),
		FilesDLQ:               w.filesDLQ.Load(),
		TotalLag:               totalLag,
		Partitions:             parts,
		RecentErrors:           errs,
	}
}

func (w *Worker) onHealthyOp() {
	w.consecOutages.Store(0)
}

func (w *Worker) noteOutageFailure(cause error) {
	n := w.consecOutages.Add(1)
	if int(n) >= w.outageTrips {
		w.enterDegraded(cause)
	}
}

func (w *Worker) enterDegraded(cause error) {
	w.stateMu.Lock()
	if w.state == StateStopping || w.state == StateStopped || w.state == StateDegraded {
		w.stateMu.Unlock()

		return
	}
	w.state = StateDegraded
	w.stateMu.Unlock()

	if w.queue != nil {
		w.queue.SetPaused(true)
	}
	if w.logger != nil {
		w.logger.Warn("lake indexer transitioned to degraded state",
			"indexer", w.cfg.Name,
			"error", cause,
		)
	}
	notifyNonBlocking(w.degradeWakeCh)
	notifyNonBlocking(w.stateWakeCh)
}

func (w *Worker) runHealthSupervisor(ctx context.Context) {
	defer w.wg.Done()

	for {
		select {
		case <-ctx.Done():
			return
		case <-w.degradeWakeCh:
		}

		attempt := 0
		for w.State() == StateDegraded && ctx.Err() == nil {
			delay := w.probeBaseDelay << min(attempt, 6)
			if delay <= 0 || delay > w.probeMaxDelay {
				delay = w.probeMaxDelay
			}
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()

				return
			case <-timer.C:
			}
			attempt++

			probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := w.probeHealth(probeCtx)
			cancel()
			if err != nil {
				continue
			}

			w.setState(StateRecovering)
			fctx, fcancel := context.WithTimeout(ctx, 15*time.Second)
			ferr := w.flushManifestNow(fctx)
			fcancel()
			if ferr != nil {
				w.setState(StateDegraded)

				continue
			}

			w.consecOutages.Store(0)
			if w.operatorPaused.Load() {
				w.setState(StatePaused)
			} else {
				if w.queue != nil {
					w.queue.SetPaused(false)
				}
				w.setState(StateRunning)
				if w.logger != nil {
					w.logger.Info("lake indexer recovered and resumed consumption", "indexer", w.cfg.Name)
				}
			}

			break
		}
	}
}

var errStopProbeListing = errors.New("stop probe listing")

func (w *Worker) probeHealth(ctx context.Context) error {
	if w.queue != nil {
		if err := w.queue.Ping(ctx); err != nil {
			return err
		}
	}
	// Verify read-only source store connectivity via bounded 1-entry List.
	lerr := w.srcStore.List(ctx, normalizeKeyPrefix(w.cfg.Source.Prefix), func(objstore.ObjectMeta) error {
		return errStopProbeListing
	})
	if lerr != nil && !errors.Is(lerr, errStopProbeListing) {
		return lerr
	}
	// Verify sidecar store connectivity via Head on manifest CURRENT (NotFound is healthy).
	_, herr := w.idxStore.Head(ctx, w.registry.currentKey())
	if herr != nil && !errors.Is(herr, objstore.ErrNotFound) {
		return herr
	}

	return nil
}

func (w *Worker) pendingFlushCount() int {
	w.ackMu.Lock()
	ackLen := len(w.pendingAcks)
	w.ackMu.Unlock()

	return max(ackLen, w.registry.PendingCount())
}

func (w *Worker) runManifestFlushLoop(ctx context.Context) {
	defer w.wg.Done()
	ticker := time.NewTicker(w.manifestFlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = w.flushManifestNow(ctx)
		case <-w.flushTriggerCh:
			for w.pendingFlushCount() >= w.manifestFlushEvery && ctx.Err() == nil {
				if err := w.flushManifestNow(ctx); err != nil {
					break
				}
			}
		}
	}
}

func (w *Worker) triggerManifestFlush() {
	notifyNonBlocking(w.flushTriggerCh)
}

func (w *Worker) flushManifestNow(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	w.flushSerialize.Lock()
	defer w.flushSerialize.Unlock()

	w.ackMu.Lock()
	acks := slices.Clone(w.pendingAcks)
	w.ackMu.Unlock()

	hasPendingReg := w.registry.PendingCount() > 0
	if !hasPendingReg && len(acks) == 0 {
		return nil
	}

	if hasPendingReg {
		start := time.Now()
		err := w.retryOp(ctx, func() error {
			return w.registry.Flush(ctx)
		})
		if err != nil {
			if isRetryableStoreErr(err) {
				w.noteOutageFailure(err)
			}
			w.appendRecentError("", 1, "manifest_flush_failed", err.Error())

			return err
		}
		dur := time.Since(start)
		w.metrics.ObserveManifestFlush(w.cfg.Name, dur)
		now := time.Now().UTC()
		w.stateMu.Lock()
		w.lastFlushAt = now
		w.stateMu.Unlock()
		w.onHealthyOp()
	}

	if len(acks) > 0 {
		w.ackMu.Lock()
		// Remove the prefix of pendingAcks that we just durably flushed.
		n := min(len(acks), len(w.pendingAcks))
		copy(w.pendingAcks, w.pendingAcks[n:])
		for i := len(w.pendingAcks) - n; i < len(w.pendingAcks); i++ {
			w.pendingAcks[i] = QueuedTask{}
		}
		w.pendingAcks = w.pendingAcks[:len(w.pendingAcks)-n]
		w.ackMu.Unlock()

		if bq, ok := w.queue.(BatchAckQueue); ok {
			if serr := bq.SettleBatch(ctx, acks, AckSuccess); serr != nil {
				w.noteOutageFailure(serr)
			}
		} else {
			for _, qt := range acks {
				if serr := qt.Settle(ctx, AckSuccess, nil); serr != nil {
					w.noteOutageFailure(serr)
				}
			}
		}
	}

	return nil
}

func (w *Worker) onKafkaPartitionsRevoked(ctx context.Context, partitions []int32) {
	revSet := make(map[int32]bool, len(partitions))
	for _, p := range partitions {
		revSet[p] = true
	}

	w.activeMu.Lock()
	var targets []*activeTaskHandle
	for _, h := range w.activeTasks {
		if revSet[h.partition] {
			targets = append(targets, h)
		}
	}
	w.activeMu.Unlock()

	if len(targets) > 0 {
		// Allow nearly-finished tasks up to 500ms to complete, then cancel them.
		timer := time.NewTimer(500 * time.Millisecond)
		allDone := make(chan struct{})
		go func() {
			for _, h := range targets {
				<-h.done
			}
			close(allDone)
		}()
		select {
		case <-allDone:
			timer.Stop()
		case <-timer.C:
			for _, h := range targets {
				h.cancel()
			}
			<-allDone
		case <-ctx.Done():
			for _, h := range targets {
				h.cancel()
			}
			<-allDone
		}
	}

	fctx := ctx
	if fctx == nil || fctx.Err() != nil {
		var cancel context.CancelFunc
		fctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	}
	_ = w.flushManifestNow(fctx)
}

func (w *Worker) retryOp(ctx context.Context, op func() error) error {
	var lastErr error
	for attempt := range w.retryAttempts {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := op()
		if err == nil {
			w.gate.onSuccess()

			return nil
		}
		lastErr = err
		if !isRetryableStoreErr(err) || attempt == w.retryAttempts-1 {
			return err
		}
		w.gate.onThrottle()
		if serr := sleepFullJitter(ctx, w.retryBase, w.retryMax, attempt); serr != nil {
			return serr
		}
	}

	return lastErr
}

func (w *Worker) runWorkerLoop(runCtx, intakeCtx context.Context) {
	defer w.wg.Done()

	for {
		if intakeCtx.Err() != nil {
			return
		}
		qt, err := w.queue.NextEvent(intakeCtx)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, context.Canceled) {
				return
			}
			w.appendRecentError("", 1, "queue_poll_error", err.Error())
			w.noteOutageFailure(err)
			if serr := sleepFullJitter(intakeCtx, w.retryBase, w.retryMax, 1); serr != nil {
				return
			}

			continue
		}

		w.onHealthyOp()
		w.processQueuedTask(runCtx, qt)
	}
}

func (w *Worker) registerActiveTask(parent context.Context, partition int32) (context.Context, uint64, *activeTaskHandle) {
	tctx, cancel := context.WithCancel(parent)
	h := &activeTaskHandle{
		partition: partition,
		cancel:    cancel,
		done:      make(chan struct{}),
	}
	w.activeMu.Lock()
	w.activeSeq++
	id := w.activeSeq
	w.activeTasks[id] = h
	w.activeMu.Unlock()

	return tctx, id, h
}

func (w *Worker) unregisterActiveTask(id uint64, h *activeTaskHandle) {
	h.cancel()
	close(h.done)
	w.activeMu.Lock()
	delete(w.activeTasks, id)
	w.activeMu.Unlock()
}

func (w *Worker) processQueuedTask(runCtx context.Context, qt QueuedTask) {
	w.inFlight.Add(1)
	defer w.inFlight.Add(-1)

	tctx, activeID, handle := w.registerActiveTask(runCtx, qt.Partition)
	defer w.unregisterActiveTask(activeID, handle)

	fileStart := time.Now()
	task := qt.Task
	canonicalURI := CanonicalURI(task.SourceURI)
	sourceKey := resolveSourceKey(canonicalURI, nil, "")

	// 1. If lynxdb_v1 omitted size or etag, resolve with 1 Head call before Lookup.
	if task.SourceSize <= 0 || task.SourceETag == "" {
		var meta objstore.ObjectMeta
		herr := w.retryOp(tctx, func() error {
			var e error
			meta, e = w.srcStore.Head(tctx, sourceKey)

			return e
		})
		if herr != nil {
			w.handleTaskError(tctx, qt, task, fileStart, herr)

			return
		}
		if meta.Size <= 0 {
			w.recordIgnored(1)
			_ = qt.Settle(tctx, AckSuccess, nil)

			return
		}
		if task.SourceSize <= 0 {
			task.SourceSize = meta.Size
		}
		if task.SourceETag == "" {
			task.SourceETag = objstore.NormalizeETag(meta.ETag)
		} else {
			task.SourceETag = objstore.NormalizeETag(task.SourceETag)
		}
	}

	// 2. Lookup in ShadowPrefixRegistry (O(log N) in cached manifest, 0 HEADs).
	var found map[string]SidecarRef
	lerr := w.retryOp(tctx, func() error {
		var e error
		found, e = w.registry.Lookup(tctx, []Task{task})

		return e
	})
	if lerr != nil {
		w.handleTaskError(tctx, qt, task, fileStart, lerr)

		return
	}
	if _, exists := found[task.SourceURI]; exists {
		w.filesSkippedExisting.Add(1)
		w.metrics.AddEvents(w.cfg.Name, OutcomeSkipped, 1)
		if w.fileObserver != nil {
			w.fileObserver.ObserveFile(ResultSkipped, task.SourceSize, 0, time.Since(fileStart))
		}
		_ = qt.Settle(tctx, AckSuccess, nil)
		if w.pendingFlushCount() >= w.manifestFlushEvery {
			w.triggerManifestFlush()
		}

		return
	}

	// 3. Acquire AIMD concurrency gate + manager-wide memory ceiling check.
	if err := w.gate.acquire(tctx); err != nil {
		_ = qt.Settle(tctx, AckRetry, err)

		return
	}
	if w.canReserveMem != nil {
		if err := w.canReserveMem(tctx, w.workerBudget); err != nil {
			w.gate.release()
			_ = qt.Settle(tctx, AckRetry, err)

			return
		}
	}

	var idxBucket, idxPrefix, idxKeyPrefix string
	if strings.EqualFold(w.cfg.SidecarStore.Type, "s3") && w.cfg.SidecarStore.S3 != nil {
		idxBucket = strings.TrimSpace(w.cfg.SidecarStore.S3.Bucket)
		idxPrefix = normalizeKeyPrefix(w.cfg.SidecarStore.S3.Prefix)
		idxKeyPrefix = idxPrefix
	}

	// 4. BuildSidecar with mid-read 412 (stale source overwrite) retry handling.
	var (
		res  BuildResult
		berr error
	)
	for staleAttempt := 0; staleAttempt <= w.staleSourceRetries; staleAttempt++ {
		bCtx, bCancel := context.WithCancel(tctx)
		wBudget := mem.NewBudgetWithPool(w.workerBudget, w.pool, bCancel)
		res, berr = BuildSidecar(bCtx, w.srcStore, w.idxStore, task, BuildOptions{
			IndexBucket:       idxBucket,
			IndexPrefix:       idxPrefix,
			IndexKeyPrefix:    idxKeyPrefix,
			Registry:          w.registry,
			Budget:            wBudget,
			WorkerBudgetBytes: w.workerBudget,
			VBlockRows:        w.vblockRows,
			MaxOverheadRatio:  w.maxOverhead,
			SpillDir:          w.spillDir,
			Puffin:            w.cfg.Options.Puffin,
			BinaryAsString:    w.cfg.Options.BinaryAsString,
			TimeFields:        w.cfg.Options.TimeFields,
			RetryFn:           w.retryOp,
		})
		wBudget.Close()
		bCancel()

		if berr == nil || !errors.Is(berr, objstore.ErrPreconditionFailed) {
			break
		}
		if staleAttempt == w.staleSourceRetries {
			break
		}

		// Source Parquet object changed mid-read (412 on GetRange If-Match):
		// inspect current object state via Head before retrying or superseding.
		meta, herr := w.srcStore.Head(tctx, sourceKey)
		if herr != nil {
			berr = herr

			break
		}
		if meta.Size <= 0 {
			w.gate.release()
			if w.onMemFreed != nil {
				w.onMemFreed()
			}
			w.recordIgnored(1)
			_ = qt.Settle(tctx, AckSuccess, nil)

			return
		}
		newTask := task
		newTask.SourceSize = meta.Size
		newTask.SourceETag = objstore.NormalizeETag(meta.ETag)

		superseded, lerr := w.registry.Lookup(tctx, []Task{newTask})
		if lerr == nil {
			if _, ok := superseded[newTask.SourceURI]; ok {
				// Already indexed by a newer ETag event!
				w.gate.release()
				if w.onMemFreed != nil {
					w.onMemFreed()
				}
				w.filesSkippedExisting.Add(1)
				w.metrics.AddEvents(w.cfg.Name, OutcomeSkipped, 1)
				_ = qt.Settle(tctx, AckSuccess, nil)

				return
			}
		}
		task = newTask
	}

	w.gate.release()
	if w.onMemFreed != nil {
		w.onMemFreed()
	}

	if berr != nil {
		w.handleTaskError(tctx, qt, task, fileStart, berr)

		return
	}

	// 5. Stage sidecar entry in ShadowPrefixRegistry.
	if perr := w.retryOp(tctx, func() error {
		return w.registry.Publish(tctx, task, res.Ref)
	}); perr != nil {
		w.handleTaskError(tctx, qt, task, fileStart, perr)

		return
	}

	w.onHealthyOp()
	elapsed := time.Since(fileStart)
	if res.Raced412 {
		w.filesRaced412.Add(1)
		w.metrics.AddEvents(w.cfg.Name, OutcomeRaced412, 1)
		if w.fileObserver != nil {
			w.fileObserver.ObserveFile(ResultRaced412, task.SourceSize, res.Ref.SidecarSize, elapsed)
		}
	} else {
		w.filesIndexed.Add(1)
		w.metrics.AddEvents(w.cfg.Name, OutcomeIndexed, 1)
		if w.fileObserver != nil {
			w.fileObserver.ObserveFile(ResultIndexed, task.SourceSize, res.Ref.SidecarSize, elapsed)
		}
	}

	// Release concurrency slot immediately so worker pool continues streaming
	// while ack_mode=manifest holds Settle until CURRENT is durably updated.
	if qt.ReleaseSlot != nil {
		qt.ReleaseSlot()
	}

	if w.ackMode == "sidecar" {
		if serr := qt.Settle(tctx, AckSuccess, nil); serr != nil {
			w.noteOutageFailure(serr)
		}
		if w.registry.PendingCount() >= w.manifestFlushEvery {
			w.triggerManifestFlush()
		}

		return
	}

	// Default ack_mode == "manifest": hold message ack/offset commit until Flush
	// and wake the background manifest flusher asynchronously without stalling
	// indexing workers on w.flushSerialize.
	w.ackMu.Lock()
	w.pendingAcks = append(w.pendingAcks, qt)
	ackLen := len(w.pendingAcks)
	w.ackMu.Unlock()

	if max(ackLen, w.registry.PendingCount()) >= w.manifestFlushEvery {
		w.triggerManifestFlush()
	}
}

func (w *Worker) handleTaskError(ctx context.Context, qt QueuedTask, task Task, started time.Time, err error) {
	// 1. Cancelled during partition revocation or graceful shutdown: retry cleanly.
	if errors.Is(err, context.Canceled) {
		_ = qt.Settle(context.Background(), AckRetry, err)

		return
	}

	// 2. HTTP 404 on source object: deleted before indexing -> ack as skipped_missing.
	if errors.Is(err, objstore.ErrNotFound) {
		w.filesMissing.Add(1)
		w.metrics.AddEvents(w.cfg.Name, OutcomeMissing, 1)
		_ = qt.Settle(ctx, AckSuccess, nil)

		return
	}

	// 3. Transient S3 / store / network throttling or outage -> retry + self-heal (never DLQ).
	if isRetryableStoreErr(err) {
		w.filesFailed.Add(1)
		w.metrics.AddEvents(w.cfg.Name, OutcomeError, 1)
		if w.fileObserver != nil {
			w.fileObserver.ObserveFile(ResultFailed, task.SourceSize, 0, time.Since(started))
		}
		w.appendRecentError(task.SourceURI, qt.Attempt, "transient_retry", err.Error())
		w.noteOutageFailure(err)
		_ = qt.Settle(ctx, AckRetry, err)

		return
	}

	// 4. Terminal poison pill (corrupt Parquet page, bad footer/schema, 403 AccessDenied,
	// or exhausted stale_source_retries on mid-read 412).
	if qt.Attempt >= w.maxDeliveryAttempts {
		if serr := qt.Settle(ctx, AckDLQ, err); serr != nil {
			// DLQ broker write failed -> transition to degraded without losing message.
			w.appendRecentError(task.SourceURI, qt.Attempt, "dlq_publish_failed", serr.Error())
			w.noteOutageFailure(serr)

			return
		}
		w.filesDLQ.Add(1)
		w.filesFailed.Add(1)
		w.metrics.AddEvents(w.cfg.Name, OutcomeDLQ, 1)
		if w.fileObserver != nil {
			w.fileObserver.ObserveFile(ResultFailed, task.SourceSize, 0, time.Since(started))
		}
		action := "left_for_sqs_dlq"
		if w.isKafka {
			if w.hasDLQTopic {
				action = "sent_to_dlq"
			} else {
				action = "dropped_no_dlq"
			}
		}
		w.appendRecentError(task.SourceURI, qt.Attempt, action, err.Error())

		return
	}

	w.filesFailed.Add(1)
	w.metrics.AddEvents(w.cfg.Name, OutcomeError, 1)
	if w.fileObserver != nil {
		w.fileObserver.ObserveFile(ResultFailed, task.SourceSize, 0, time.Since(started))
	}
	w.appendRecentError(task.SourceURI, qt.Attempt, "retrying", err.Error())
	_ = qt.Settle(ctx, AckRetry, err)
}

func (w *Worker) formatRedactedSnapshot(creds map[string]config.LakeCredentialConfig, dataDir string) WorkerSnapshot {
	return buildWorkerSnapshot(w.cfg, w.origin, w.State(), w.RuntimeStatus(), creds, dataDir)
}

func buildWorkerSnapshot(
	cfg config.LakeIndexerConfig,
	origin Origin,
	state WorkerState,
	rt WorkerRuntimeStatus,
	creds map[string]config.LakeCredentialConfig,
	dataDir string,
) WorkerSnapshot {
	exp := cfg.ExpandEnv(nil)
	qView := WorkerQueueView{
		Type: strings.ToLower(strings.TrimSpace(exp.Queue.Type)),
	}
	switch qView.Type {
	case "sqs":
		if sq := exp.Queue.SQS; sq != nil {
			qView.QueueURL = sq.QueueURL
			qView.Region = sq.Region
			qView.Endpoint = sq.Endpoint
			qView.Credentials = sq.Credentials
			qView.Format = sq.EffectiveFormat()
			qView.WaitTime = config.Duration(sq.EffectiveWaitTime()).String()
			qView.VisibilityTimeout = config.Duration(sq.EffectiveVisibilityTimeout()).String()
			qView.HeartbeatInterval = config.Duration(sq.EffectiveHeartbeatInterval()).String()
			qView.MaxLeaseDuration = config.Duration(sq.EffectiveMaxLeaseDuration()).String()
			qView.MaxDeliveryAttempts = sq.EffectiveMaxDeliveryAttempts()
			ak, sk, _ := resolveEffectiveAWSCreds(sq.Credentials, sq.AccessKeyID, sq.SecretAccessKey, sq.SessionToken, creds)
			qView.AccessKeyID = ak
			if sk != "" {
				qView.SecretAccessKey = config.RedactedSecret
			}
			if qView.Region == "" && sq.Credentials != "" {
				if p, ok := creds[sq.Credentials]; ok {
					qView.Region = config.ExpandLakeEnv(p.Region, nil)
				}
			}
		}
	case "kafka":
		if kf := exp.Queue.Kafka; kf != nil {
			qView.Brokers = slices.Clone(kf.Brokers)
			qView.Topic = kf.Topic
			qView.GroupID = kf.GroupID
			qView.Format = kf.EffectiveFormat()
			qView.StartOffset = kf.EffectiveStartOffset()
			qView.DLQTopic = kf.DLQTopic
			qView.MaxDeliveryAttempts = kf.EffectiveMaxDeliveryAttempts()
			qView.Credentials = kf.Credentials
			mech, user, pass, tlsOn, caFile := resolveEffectiveKafkaCreds(*kf, creds)
			qView.SASLMechanism = mech
			qView.SASLUsername = user
			if pass != "" {
				qView.SASLPassword = config.RedactedSecret
			}
			qView.TLSEnabled = tlsOn
			qView.TLSCAFile = caFile
		}
	}

	srcView := WorkerSourceView{
		Bucket:         exp.Source.Bucket,
		Prefix:         exp.Source.Prefix,
		Region:         exp.Source.Region,
		Endpoint:       exp.Source.Endpoint,
		ForcePathStyle: exp.Source.ForcePathStyle,
		Anonymous:      exp.Source.Anonymous,
		Credentials:    exp.Source.Credentials,
	}
	if srcView.Region == "" && exp.Source.Credentials != "" {
		if p, ok := creds[exp.Source.Credentials]; ok {
			srcView.Region = config.ExpandLakeEnv(p.Region, nil)
		}
	}
	srcAK, srcSK, _ := resolveEffectiveAWSCreds(exp.Source.Credentials, exp.Source.AccessKeyID, exp.Source.SecretAccessKey, exp.Source.SessionToken, creds)
	if exp.Source.AccessKeyID != "" {
		srcView.AccessKeyID = srcAK
	}
	if exp.Source.SecretAccessKey != "" || (exp.Source.Credentials == "" && srcSK != "") {
		srcView.SecretAccessKey = config.RedactedSecret
	}

	stView := WorkerSidecarStoreView{
		Type: strings.ToLower(strings.TrimSpace(exp.SidecarStore.Type)),
	}
	switch stView.Type {
	case "local":
		stView.Dir = exp.SidecarStore.ResolveLocalDir(dataDir, exp.Name)
	case "s3":
		if s3c := exp.SidecarStore.S3; s3c != nil {
			stView.Bucket = s3c.Bucket
			stView.Prefix = s3c.Prefix
			stView.Region = s3c.Region
			stView.Endpoint = s3c.Endpoint
			stView.ForcePathStyle = s3c.ForcePathStyle
			stView.Credentials = s3c.Credentials
			if s3c.SecretAccessKey != "" {
				stView.SecretAccessKey = config.RedactedSecret
			}
		}
	}

	optView := WorkerOptionsView{
		Workers:               exp.Options.EffectiveWorkers(),
		MaxMemory:             exp.Options.EffectiveMaxMemory().String(),
		MaxOverhead:           exp.Options.EffectiveMaxOverhead(),
		VBlockRows:            exp.Options.EffectiveVBlockRows(),
		Puffin:                exp.Options.Puffin,
		BinaryAsString:        exp.Options.BinaryAsString,
		TimeFields:            slices.Clone(exp.Options.TimeFields),
		AckMode:               exp.Options.EffectiveAckMode(),
		ManifestFlushEvery:    exp.Options.EffectiveManifestFlushEvery(),
		ManifestFlushInterval: config.Duration(exp.Options.EffectiveManifestFlushInterval()).String(),
	}

	if rt.RecentErrors == nil {
		rt.RecentErrors = []RecentErrorEntry{}
	}

	return WorkerSnapshot{
		Name:         exp.Name,
		Origin:       origin,
		Enabled:      exp.IsEnabled(),
		State:        state,
		Queue:        qView,
		Source:       srcView,
		SidecarStore: stView,
		Options:      optView,
		Runtime:      rt,
	}
}

func resolveEffectiveAWSCreds(
	credProfile, inlineAK, inlineSK, inlineTok string,
	creds map[string]config.LakeCredentialConfig,
) (ak, sk, tok string) {
	if credProfile != "" {
		if p, ok := creds[credProfile]; ok {
			ep := p.ExpandEnv(nil)
			ak = ep.AccessKeyID
			sk = ep.SecretAccessKey
			tok = ep.SessionToken
		}
	}
	if inlineAK != "" {
		ak = inlineAK
	}
	if inlineSK != "" {
		sk = inlineSK
	}
	if inlineTok != "" {
		tok = inlineTok
	}

	return ak, sk, tok
}

func resolveEffectiveKafkaCreds(
	kf config.LakeKafkaQueueConfig,
	creds map[string]config.LakeCredentialConfig,
) (mech, user, pass string, tlsEnabled bool, caFile string) {
	if kf.Credentials != "" {
		if p, ok := creds[kf.Credentials]; ok {
			ep := p.ExpandEnv(nil)
			mech = ep.SASLMechanism
			user = ep.SASLUsername
			pass = ep.SASLPassword
			tlsEnabled = ep.TLSEnabled
			caFile = ep.TLSCAFile
		}
	}
	if kf.SASLMechanism != "" {
		mech = kf.SASLMechanism
	}
	if kf.SASLUsername != "" {
		user = kf.SASLUsername
	}
	if kf.SASLPassword != "" {
		pass = kf.SASLPassword
	}
	if kf.TLSEnabled {
		tlsEnabled = true
	}
	if kf.TLSCAFile != "" {
		caFile = kf.TLSCAFile
	}

	return mech, user, pass, tlsEnabled, caFile
}
