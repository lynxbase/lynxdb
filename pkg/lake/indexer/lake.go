package indexer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	mrand "math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	defaultMaxWorkers         = 16
	defaultMaxMemoryBytes     = 2 << 30 // 2 GiB aggregate across workers
	defaultManifestFlushEvery = 256
	defaultRetryMaxAttempts   = 6
	defaultRetryBaseBackoff   = 25 * time.Millisecond
	defaultRetryMaxBackoff    = 2 * time.Second
	aimdRecoverySuccesses     = 16
)

// IndexLakeConfig configures a bounded concurrent IndexLake run.
type IndexLakeConfig struct {
	// SourceStore is accessed strictly read-only (List + GetRange + optional Head).
	SourceStore objstore.Store
	// IndexStore receives .lxidx / .puffin sidecars and the Sidecar Manifest.
	IndexStore objstore.Store

	// SourceBucket and SourcePrefix configure the default S3PrefixScanner when
	// Queue is nil. SourceKeyPrefix optionally strips a prefix already configured
	// on SourceStore.
	SourceBucket      string
	SourcePrefix      string
	SourceURIPrefix   string
	SourceKey         func(sourceURI string) string
	StripSourcePrefix string

	// IndexBucket, IndexPrefix, and IndexKeyPrefix configure the default
	// ShadowPrefixRegistry when Registry is nil.
	IndexBucket    string
	IndexPrefix    string
	IndexKeyPrefix string

	// Extension seams: custom WorkQueue (e.g. SQS/EventBridge) and
	// SidecarRegistry (e.g. Iceberg REST Catalog Puffin commit hook).
	Queue    WorkQueue
	Registry SidecarRegistry

	// Concurrency, memory governance, and index format knobs.
	Workers            int     // default min(GOMAXPROCS, 16)
	MaxMemory          int64   // total memory budget across all workers (default 2 GiB)
	WorkerBudgetBytes  int64   // per-worker hard cap (default 48 MiB)
	ReadAheadBytes     int     // per-worker sequential read-ahead buffer (default 4 MiB)
	VBlockRows         uint32  // default 16384
	MaxOverheadRatio   float64 // default 0.055
	FilterGroupBytes   int64   // default 6 MiB
	SpillDir           string
	Puffin             bool
	DryRun             bool
	BinaryAsString     bool
	TimeFields         []string
	ManifestFlushEvery int // compact manifest every N published files (default 256)

	// Retry / AIMD tuning (overridable in tests for deterministic fast execution).
	RetryMaxAttempts int
	RetryBaseBackoff time.Duration
	RetryMaxBackoff  time.Duration

	Observer MetricsObserver
	Logger   *slog.Logger
}

func effectiveWorkerBudget(explicitBudget, maxMemory int64, workers int) int64 {
	if explicitBudget > 0 {
		if maxMemory > 0 && explicitBudget > maxMemory {
			return maxMemory
		}

		return explicitBudget
	}
	workers = max(workers, 1)
	share := maxMemory / int64(workers)
	var budget int64
	if maxMemory > 0 && maxMemory < DefaultWorkerBudgetBytes && share > 0 {
		budget = share
	} else {
		budget = max(int64(DefaultWorkerBudgetBytes), share)
	}
	if maxMemory > 0 && budget > maxMemory {
		budget = maxMemory
	}

	return budget
}

// IndexLake runs the single-pass streaming lake indexer across a bounded worker
// pool with per-worker mem.Budget caps, AIMD 503/429 backoff, lock-free
// If-None-Match publishing, and Zstd Sidecar Manifest compaction.
func IndexLake(ctx context.Context, cfg IndexLakeConfig) (*Summary, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.SourceStore == nil || cfg.IndexStore == nil {
		return nil, fmt.Errorf("indexer: SourceStore and IndexStore must be non-nil")
	}

	start := time.Now()
	workers := cfg.Workers
	if workers <= 0 {
		workers = min(runtime.GOMAXPROCS(0), defaultMaxWorkers)
	}
	workers = max(workers, 1)

	maxMemory := cfg.MaxMemory
	if maxMemory <= 0 {
		maxMemory = defaultMaxMemoryBytes
	}
	workerBudget := effectiveWorkerBudget(cfg.WorkerBudgetBytes, maxMemory, workers)

	vbRows := cfg.VBlockRows
	if vbRows == 0 {
		vbRows = lxidx.DefaultVBlockRows
	}
	maxOverhead := cfg.MaxOverheadRatio
	if maxOverhead <= 0 {
		maxOverhead = lxidx.DefaultMaxOverheadRatio
	}
	flushEvery := cfg.ManifestFlushEvery
	if flushEvery <= 0 {
		flushEvery = defaultManifestFlushEvery
	}
	maxAttempts := cfg.RetryMaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultRetryMaxAttempts
	}
	baseBackoff := cfg.RetryBaseBackoff
	if baseBackoff <= 0 {
		baseBackoff = defaultRetryBaseBackoff
	}
	maxBackoff := cfg.RetryMaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = defaultRetryMaxBackoff
	}

	var s3Gets, s3Puts atomic.Int64
	srcStore := &countingStore{inner: cfg.SourceStore, gets: &s3Gets, puts: &s3Puts}
	idxStore := &countingStore{inner: cfg.IndexStore, gets: &s3Gets, puts: &s3Puts}

	queue := cfg.Queue
	var ownedScanner *S3PrefixScanner
	if queue == nil {
		ownedScanner = NewS3PrefixScanner(S3PrefixScannerOptions{
			Store:     srcStore,
			Bucket:    cfg.SourceBucket,
			Prefix:    cfg.SourcePrefix,
			URIPrefix: cfg.SourceURIPrefix,
		})
		queue = ownedScanner
		defer ownedScanner.Close()
	}

	registry := cfg.Registry
	var shadowReg *ShadowPrefixRegistry
	if registry == nil {
		var err error
		shadowReg, err = NewShadowPrefixRegistry(ShadowRegistryOptions{
			Store:              idxStore,
			IndexBucket:        cfg.IndexBucket,
			IndexPrefix:        cfg.IndexPrefix,
			KeyPrefix:          cfg.IndexKeyPrefix,
			DeferManifestFlush: true,
		})
		if err != nil {
			return nil, err
		}
		registry = shadowReg
	} else if sr, ok := registry.(*ShadowPrefixRegistry); ok {
		shadowReg = sr
	}

	// Build a shared parent BytePool so aggregate worker memory cannot exceed MaxMemory.
	parentPool := mem.NewBytePool("lake_indexer", maxMemory)
	gate := newAIMDGate(workers)

	retryFn := func(rctx context.Context, op func() error) error {
		var lastErr error
		for attempt := range maxAttempts {
			if err := rctx.Err(); err != nil {
				return err
			}
			err := op()
			if err == nil {
				gate.onSuccess()

				return nil
			}
			lastErr = err
			if !isRetryableStoreErr(err) || attempt == maxAttempts-1 {
				return err
			}
			gate.onThrottle()
			if serr := sleepFullJitter(rctx, baseBackoff, maxBackoff, attempt); serr != nil {
				return serr
			}
		}

		return lastErr
	}

	var (
		filesScanned         atomic.Int64
		filesIndexed         atomic.Int64
		filesSkippedExisting atomic.Int64
		filesRaced412        atomic.Int64
		filesFailed          atomic.Int64
		sourceBytes          atomic.Int64
		sidecarBytes         atomic.Int64
		sinceLastFlush       atomic.Int64
		peakWorkerBudgetSum  atomic.Int64

		errMu     sync.Mutex
		fileErrs  []FileError
		queueErr  error
		queueOnce sync.Once
	)

	recordErr := func(uri string, err error) {
		errMu.Lock()
		fileErrs = append(fileErrs, FileError{SourceURI: uri, Error: err.Error()})
		errMu.Unlock()
	}

	observe := func(res FileResult, srcB, idxB int64, dur time.Duration) {
		if cfg.Observer != nil {
			cfg.Observer.ObserveFile(res, srcB, idxB, dur)
		}
	}

	maybeFlushManifest := func(fctx context.Context) {
		flusher, ok := registry.(ManifestFlusher)
		if !ok || cfg.DryRun {
			return
		}
		if cur := sinceLastFlush.Add(1); cur >= int64(flushEvery) {
			if sinceLastFlush.CompareAndSwap(cur, 0) {
				if ferr := retryFn(fctx, func() error { return flusher.Flush(fctx) }); ferr != nil && cfg.Logger != nil {
					cfg.Logger.Warn("periodic sidecar manifest flush failed", "error", ferr)
				}
			}
		}
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				if ctx.Err() != nil {
					return
				}
				task, ack, err := queue.Next(ctx)
				if err != nil {
					if !errors.Is(err, io.EOF) && !errors.Is(err, context.Canceled) {
						queueOnce.Do(func() { queueErr = err })
					}

					return
				}
				if ack == nil {
					ack = func(context.Context, error) {}
				}

				fileStart := time.Now()
				filesScanned.Add(1)

				// Lookup in SidecarRegistry (<= 2 GETs cached across all workers, 0 HEADs).
				var found map[string]SidecarRef
				lerr := retryFn(ctx, func() error {
					var e error
					found, e = registry.Lookup(ctx, []Task{task})

					return e
				})
				if lerr != nil {
					filesFailed.Add(1)
					recordErr(task.SourceURI, lerr)
					observe(ResultFailed, task.SourceSize, 0, time.Since(fileStart))
					ack(ctx, lerr)

					continue
				}
				if _, exists := found[task.SourceURI]; exists {
					filesSkippedExisting.Add(1)
					observe(ResultSkipped, task.SourceSize, 0, time.Since(fileStart))
					ack(ctx, nil)
					if shadowReg != nil && shadowReg.PendingCount() >= flushEvery {
						maybeFlushManifest(ctx)
					}

					continue
				}

				if cfg.DryRun {
					filesIndexed.Add(1)
					sourceBytes.Add(task.SourceSize)
					observe(ResultIndexed, task.SourceSize, 0, time.Since(fileStart))
					ack(ctx, nil)

					continue
				}

				if err := gate.acquire(ctx); err != nil {
					ack(ctx, err)

					return
				}

				wCtx, wCancel := context.WithCancel(ctx)
				wBudget := mem.NewBudgetWithPool(workerBudget, parentPool, wCancel)
				res, berr := BuildSidecar(wCtx, srcStore, idxStore, task, BuildOptions{
					SourceKey:         cfg.SourceKey,
					StripSourcePrefix: cfg.StripSourcePrefix,
					IndexBucket:       cfg.IndexBucket,
					IndexPrefix:       cfg.IndexPrefix,
					IndexKeyPrefix:    cfg.IndexKeyPrefix,
					Registry:          shadowReg,
					Budget:            wBudget,
					WorkerBudgetBytes: workerBudget,
					ReadAheadBytes:    cfg.ReadAheadBytes,
					VBlockRows:        vbRows,
					MaxOverheadRatio:  maxOverhead,
					FilterGroupBytes:  cfg.FilterGroupBytes,
					SpillDir:          cfg.SpillDir,
					Puffin:            cfg.Puffin,
					BinaryAsString:    cfg.BinaryAsString,
					TimeFields:        cfg.TimeFields,
					RetryFn:           retryFn,
				})
				wBudget.Close()
				wCancel()
				gate.release()

				if pk := parentPool.Peak(); pk > peakWorkerBudgetSum.Load() {
					peakWorkerBudgetSum.Store(pk)
				}

				if berr != nil {
					filesFailed.Add(1)
					recordErr(task.SourceURI, berr)
					observe(ResultFailed, task.SourceSize, 0, time.Since(fileStart))
					ack(ctx, berr)

					continue
				}

				if perr := retryFn(ctx, func() error {
					return registry.Publish(ctx, task, res.Ref)
				}); perr != nil {
					filesFailed.Add(1)
					recordErr(task.SourceURI, perr)
					observe(ResultFailed, task.SourceSize, res.Ref.SidecarSize, time.Since(fileStart))
					ack(ctx, perr)

					continue
				}

				sourceBytes.Add(task.SourceSize)
				sidecarBytes.Add(res.Ref.SidecarSize)
				if res.Raced412 {
					filesRaced412.Add(1)
					observe(ResultRaced412, task.SourceSize, res.Ref.SidecarSize, time.Since(fileStart))
				} else {
					filesIndexed.Add(1)
					observe(ResultIndexed, task.SourceSize, res.Ref.SidecarSize, time.Since(fileStart))
				}
				ack(ctx, nil)
				maybeFlushManifest(ctx)
			}
		}()
	}

	wg.Wait()

	// Final manifest compaction for all newly published sidecars.
	var flushErr error
	if !cfg.DryRun && ctx.Err() == nil {
		if flusher, ok := registry.(ManifestFlusher); ok {
			flushErr = retryFn(ctx, func() error { return flusher.Flush(ctx) })
		}
	}

	elapsed := time.Since(start)
	srcB := sourceBytes.Load()
	idxB := sidecarBytes.Load()
	var ratio, throughput float64
	if srcB > 0 {
		ratio = float64(idxB) / float64(srcB)
	}
	if secs := elapsed.Seconds(); secs > 0 && srcB > 0 {
		throughput = (float64(srcB) / (1024 * 1024)) / secs
	}
	peakRSS := max(processPeakRSSBytes(), peakWorkerBudgetSum.Load())

	summary := &Summary{
		FilesScanned:         filesScanned.Load(),
		FilesIndexed:         filesIndexed.Load(),
		FilesSkippedExisting: filesSkippedExisting.Load(),
		FilesRaced412:        filesRaced412.Load(),
		FilesFailed:          filesFailed.Load(),
		SourceBytes:          srcB,
		SidecarBytes:         idxB,
		OverheadRatio:        ratio,
		ThroughputMBS:        throughput,
		PeakRSSBytes:         peakRSS,
		S3Gets:               s3Gets.Load(),
		S3Puts:               s3Puts.Load(),
		DurationSeconds:      elapsed.Seconds(),
		DryRun:               cfg.DryRun,
		Errors:               fileErrs,
	}

	if ctx.Err() != nil {
		return summary, ctx.Err()
	}
	if queueErr != nil {
		return summary, queueErr
	}
	if flushErr != nil {
		return summary, fmt.Errorf("flush sidecar manifest: %w", flushErr)
	}

	return summary, nil
}

func isRetryableStoreErr(err error) bool {
	if err == nil {
		return false
	}
	var limErr *mem.LimitError
	if errors.As(err, &limErr) {
		return false
	}
	if errors.Is(err, objstore.ErrPreconditionFailed) ||
		errors.Is(err, objstore.ErrNotFound) ||
		errors.Is(err, objstore.ErrAccessDenied) ||
		errors.Is(err, context.Canceled) {
		return false
	}

	return errors.Is(err, objstore.ErrThrottled) ||
		errors.Is(err, objstore.ErrUnavailable) ||
		objstore.IsUnavailable(err) ||
		errors.Is(err, io.ErrUnexpectedEOF)
}

func sleepFullJitter(ctx context.Context, base, maxDur time.Duration, attempt int) error {
	shift := min(attempt, 16)
	capDur := base << shift
	if capDur <= 0 || capDur > maxDur {
		capDur = maxDur
	}
	delay := time.Duration(mrand.Int64N(int64(capDur) + 1))
	if delay <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(delay)
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		t.Stop()

		return ctx.Err()
	}
}

// aimdGate dynamically scales active indexing concurrency down on 503/429
// throttling and additively recovers after consecutive clean completions.
type aimdGate struct {
	mu       sync.Mutex
	maxLimit int
	limit    int
	inFlight int
	consecOK int
	waiters  []chan struct{}
}

func newAIMDGate(maxWorkers int) *aimdGate {
	return &aimdGate{
		maxLimit: max(maxWorkers, 1),
		limit:    max(maxWorkers, 1),
	}
}

func (g *aimdGate) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g.mu.Lock()
	if len(g.waiters) == 0 && g.inFlight < g.limit {
		g.inFlight++
		g.mu.Unlock()

		return nil
	}
	ch := make(chan struct{}, 1)
	g.waiters = append(g.waiters, ch)
	g.mu.Unlock()

	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		g.mu.Lock()
		removed := false
		for i, w := range g.waiters {
			if w == ch {
				copy(g.waiters[i:], g.waiters[i+1:])
				g.waiters[len(g.waiters)-1] = nil
				g.waiters = g.waiters[:len(g.waiters)-1]
				removed = true

				break
			}
		}
		g.mu.Unlock()
		if !removed {
			<-ch
			g.release()
		}

		return ctx.Err()
	}
}

func (g *aimdGate) release() {
	g.mu.Lock()
	g.inFlight--
	g.wakeLocked()
	g.mu.Unlock()
}

func (g *aimdGate) wakeLocked() {
	for g.inFlight < g.limit && len(g.waiters) > 0 {
		ch := g.waiters[0]
		copy(g.waiters, g.waiters[1:])
		g.waiters[len(g.waiters)-1] = nil
		g.waiters = g.waiters[:len(g.waiters)-1]
		g.inFlight++
		ch <- struct{}{}
	}
}

func (g *aimdGate) onThrottle() {
	g.mu.Lock()
	g.limit = max(1, (g.limit*3)/4)
	g.consecOK = 0
	g.mu.Unlock()
}

func (g *aimdGate) onSuccess() {
	g.mu.Lock()
	if g.limit < g.maxLimit {
		g.consecOK++
		if g.consecOK >= aimdRecoverySuccesses {
			g.consecOK = 0
			g.limit++
			g.wakeLocked()
		}
	}
	g.mu.Unlock()
}

// countingStore wraps an objstore.Store to count S3 GET and PUT requests while
// forwarding optional ObjectGetter, PrefixLister, and BatchDeleter extensions.
type countingStore struct {
	inner objstore.Store
	gets  *atomic.Int64
	puts  *atomic.Int64
}

var (
	_ objstore.Store        = (*countingStore)(nil)
	_ objstore.ObjectGetter = (*countingStore)(nil)
	_ objstore.PrefixLister = (*countingStore)(nil)
	_ objstore.BatchDeleter = (*countingStore)(nil)
)

func (c *countingStore) Get(ctx context.Context, key string, opts objstore.GetOptions) ([]byte, objstore.ObjectMeta, error) {
	c.gets.Add(1)

	return objstore.GetObject(ctx, c.inner, key, opts)
}

func (c *countingStore) GetRange(ctx context.Context, key string, r objstore.ByteRange, dst []byte, opts objstore.GetOptions) (int, error) {
	c.gets.Add(1)

	return c.inner.GetRange(ctx, key, r, dst, opts)
}

func (c *countingStore) GetRangesCoalesced(ctx context.Context, key string, ranges []objstore.ByteRange, opts objstore.GetOptions, onRange func(idx int, data []byte) error) error {
	c.gets.Add(int64(len(ranges)))

	return c.inner.GetRangesCoalesced(ctx, key, ranges, opts, onRange)
}

func (c *countingStore) Put(ctx context.Context, key string, body io.Reader, opts objstore.PutOptions) (objstore.ObjectMeta, error) {
	c.puts.Add(1)

	return c.inner.Put(ctx, key, body, opts)
}

func (c *countingStore) PutIfNoneMatch(ctx context.Context, key string, body io.Reader, opts objstore.PutOptions) (objstore.ObjectMeta, error) {
	c.puts.Add(1)

	return c.inner.PutIfNoneMatch(ctx, key, body, opts)
}

func (c *countingStore) PutIfMatch(ctx context.Context, key string, etag string, body io.Reader, opts objstore.PutOptions) (objstore.ObjectMeta, error) {
	c.puts.Add(1)

	return c.inner.PutIfMatch(ctx, key, etag, body, opts)
}

func (c *countingStore) Head(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return c.inner.Head(ctx, key)
}

func (c *countingStore) List(ctx context.Context, prefix string, fn func(objstore.ObjectMeta) error) error {
	return c.inner.List(ctx, prefix, fn)
}

func (c *countingStore) ListAfter(ctx context.Context, prefix, startAfter string, fn func(objstore.ObjectMeta) error) error {
	return objstore.ListAfter(ctx, c.inner, prefix, startAfter, fn)
}

func (c *countingStore) Delete(ctx context.Context, key string) error {
	return c.inner.Delete(ctx, key)
}

func (c *countingStore) DeleteBatch(ctx context.Context, keys []string) error {
	return objstore.DeleteBatch(ctx, c.inner, keys)
}

func (c *countingStore) Close() error {
	return c.inner.Close()
}
