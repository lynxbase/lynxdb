package load

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/ingest/parquet"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	// defaultGiantParquetThreshold enables deterministic 15-RG checkpoint
	// slicing for Parquet files >= 4 GiB so SIGKILL loses < 30 s of work.
	defaultGiantParquetThreshold int64 = 4 << 30
	defaultCheckpointRGs               = 15
	defaultMaxConcurrentJobs           = 4
	defaultJobTTL                      = 24 * time.Hour
	localTextReadBufferSize            = 4 << 20
)

// ManagerOptions configures a Manager instance.
type ManagerOptions struct {
	Config                config.LoadConfig
	Target                Target
	PolicyGuard           PolicyGuard
	S3Factory             S3ClientFactory
	Logger                *slog.Logger
	OnJobComplete         func(snap *JobSnapshot) // optional lifecycle hook for system.ingest_log
	GiantParquetThreshold int64                   // 0 defaults to 4 GiB; overridable in tests
	AllowLoopbackHTTP     bool                    // test-only override for httptest loopback servers
}

// Manager orchestrates async server-side load jobs, tracks live progress and
// cancellation, caches adaptive Parquet footer hints, and enforces concurrency caps.
type Manager struct {
	cfg            config.LoadConfig
	target         Target
	guard          PolicyGuard
	s3Factory      S3ClientFactory
	log            *slog.Logger
	footerHints    *parquet.FooterHintTracker
	onJobComplete  func(snap *JobSnapshot)
	giantThreshold int64
	allowLoopback  bool

	sem chan struct{}

	mu     sync.RWMutex
	jobs   map[string]*loadJob
	closed bool
	wg     sync.WaitGroup
}

// NewManager creates a server-side load Manager.
func NewManager(opts ManagerOptions) *Manager {
	cfg := opts.Config
	if cfg.MaxConcurrentJobs <= 0 {
		cfg.MaxConcurrentJobs = defaultMaxConcurrentJobs
	}
	if cfg.CheckpointRowGroups < 0 {
		cfg.CheckpointRowGroups = defaultCheckpointRGs
	}
	if cfg.JobTTL <= 0 {
		cfg.JobTTL = config.Duration(defaultJobTTL)
	}
	guard := opts.PolicyGuard
	if guard == nil {
		guard = NewDefaultPolicyGuard(cfg)
	}
	s3Factory := opts.S3Factory
	if s3Factory == nil {
		s3Factory = defaultS3ClientFactory
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	giant := opts.GiantParquetThreshold
	if giant <= 0 {
		giant = defaultGiantParquetThreshold
	}
	return &Manager{
		cfg:            cfg,
		target:         opts.Target,
		guard:          guard,
		s3Factory:      s3Factory,
		log:            logger,
		footerHints:    parquet.NewFooterHintTracker(),
		onJobComplete:  opts.OnJobComplete,
		giantThreshold: giant,
		allowLoopback:  opts.AllowLoopbackHTTP,
		sem:            make(chan struct{}, cfg.MaxConcurrentJobs),
		jobs:           make(map[string]*loadJob),
	}
}

// SetPolicyGuard replaces the Manager's PolicyGuard (used by ServerOption hooks
// before the server begins accepting requests).
func (m *Manager) SetPolicyGuard(g PolicyGuard) {
	if g == nil {
		return
	}
	m.mu.Lock()
	m.guard = g
	m.mu.Unlock()
}

// Close cancels all running jobs and waits for them to finish cleanly.
func (m *Manager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	for _, j := range m.jobs {
		j.cancel()
	}
	m.mu.Unlock()
	m.wg.Wait()
	return nil
}

// Submit validates spec, authorizes every source via PolicyGuard, expands globs,
// diffs against the index's LXMF v1 load ledger, starts an async load job, and
// returns the initial JobSnapshot immediately.
func (m *Manager) Submit(ctx context.Context, principal auth.KeyInfo, spec SourceSpec) (*JobSnapshot, error) {
	if err := validateSpec(spec); err != nil {
		return nil, err
	}
	if spec.Index == "" {
		spec.Index = "main"
	}
	if auth.IsSystemIndex(spec.Index) {
		return nil, fmt.Errorf("%w: cannot load into reserved system.* table %s", ErrForbidden, spec.Index)
	}

	m.mu.RLock()
	closed := m.closed
	guard := m.guard
	m.mu.RUnlock()
	if closed {
		return nil, errors.New("load: manager closed")
	}

	// 1. Authorize all raw sources BEFORE touching disk or network.
	resolved := make([]ResolvedURI, 0, len(spec.Sources))
	for _, raw := range spec.Sources {
		res, err := guard.AuthorizeSource(ctx, principal, raw)
		if err != nil {
			return nil, err
		}
		resolved = append(resolved, res)
	}

	// 2. Expand sources (ListObjectsV2 / local glob / HEAD-free HTTPS).
	s3Clients := make(map[string]objstore.Store)
	closeClients := func() {
		for _, c := range s3Clients {
			_ = c.Close()
		}
	}
	getS3 := func(bucket string) (objstore.Store, error) {
		if st, ok := s3Clients[bucket]; ok {
			return st, nil
		}
		st, err := m.s3Factory(ctx, bucket, spec.S3Endpoint, spec.S3Region, spec.Anonymous)
		if err != nil {
			return nil, err
		}
		s3Clients[bucket] = st
		return st, nil
	}

	var expanded []SourceObject
	for _, res := range resolved {
		switch res.Scheme {
		case SchemeLocal:
			objs, err := expandLocal(ctx, guard, principal, res)
			if err != nil {
				closeClients()
				return nil, err
			}
			expanded = append(expanded, objs...)
		case SchemeS3:
			st, err := getS3(res.Bucket)
			if err != nil {
				closeClients()
				return nil, err
			}
			objs, err := expandS3(ctx, st, res)
			if err != nil {
				closeClients()
				return nil, err
			}
			expanded = append(expanded, objs...)
		case SchemeHTTP, SchemeHTTPS:
			expanded = append(expanded, SourceObject{
				URI:    res.Canonical,
				Scheme: res.Scheme,
				Size:   -1,
			})
		}
	}
	if len(expanded) == 0 {
		closeClients()
		return nil, ErrNoMatch
	}
	if len(expanded) > 1 {
		seen := make(map[string]int, len(expanded))
		deduped := make([]SourceObject, 0, len(expanded))
		for _, obj := range expanded {
			if idx, ok := seen[obj.URI]; ok {
				if deduped[idx].Size < 0 && obj.Size >= 0 {
					deduped[idx].Size = obj.Size
				}
				if deduped[idx].ETag == "" && obj.ETag != "" {
					deduped[idx].ETag = obj.ETag
				}
				continue
			}
			seen[obj.URI] = len(deduped)
			deduped = append(deduped, obj)
		}
		expanded = deduped
	}

	// 3. Diff expanded objects against persisted LXMF v1 LoadLedger.
	ledger := buildLedgerIndex(m.target.LoadedEntries(spec.Index))
	resume := spec.ResumeEnabled()
	files := make([]*jobFile, len(expanded))
	var bytesTotal int64
	for i, obj := range expanded {
		jf := &jobFile{
			obj:     obj,
			status:  FilePending,
			doneRGs: make(map[int]struct{}),
		}
		if obj.Size > 0 {
			bytesTotal += obj.Size
		}
		if resume && !spec.Force {
			if obj.Size >= 0 && obj.ETag != "" {
				if ledger.isWholeFileCommitted(obj.URI, obj.ETag, obj.Size) {
					jf.status = FileSkipped
				} else if conflict := ledger.partialConflict(obj.URI, obj.ETag, obj.Size); conflict {
					closeClients()
					return nil, fmt.Errorf("%w: %s", ErrLedgerConflict, obj.URI)
				} else {
					for sk := range ledger.committedSlices(obj.URI, obj.ETag, obj.Size) {
						for rg := int(sk.start); rg < int(sk.end); rg++ {
							jf.doneRGs[rg] = struct{}{}
						}
					}
				}
			}
		}
		files[i] = jf
	}

	// 4. Acquire concurrency slot without blocking Submit.
	select {
	case m.sem <- struct{}{}:
	default:
		closeClients()
		return nil, ErrTooManyJobs
	}

	// 5. Register async job and spawn runner.
	jobCtx, cancel := context.WithCancel(context.Background())
	now := time.Now().UTC()
	job := &loadJob{
		id:         newLoadJobID(),
		spec:       spec,
		principal:  principal,
		keyID:      principal.ID,
		status:     StatusRunning,
		createdAt:  now,
		startedAt:  now,
		bytesTotal: bytesTotal,
		files:      files,
		s3Clients:  s3Clients,
		ledger:     ledger,
		ioStats:    &objstore.IOStats{},
		httpStats:  &httpIOStats{},
		cancel:     cancel,
		doneCh:     make(chan struct{}),
		guard:      guard,
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		cancel()
		closeClients()
		<-m.sem
		return nil, errors.New("load: manager closed")
	}
	m.evictExpiredLocked(now)
	m.jobs[job.id] = job
	m.wg.Add(1)
	m.mu.Unlock()

	snap := job.snapshot()
	go func() {
		defer m.wg.Done()
		defer func() { <-m.sem }()
		defer close(job.doneCh)
		defer job.closeClients()
		m.runJob(jobCtx, job)
	}()

	return snap, nil
}

// Get returns a point-in-time snapshot of job id.
func (m *Manager) Get(id string) (*JobSnapshot, bool) {
	m.mu.RLock()
	j, ok := m.jobs[id]
	m.mu.RUnlock()
	if !ok {
		return nil, false
	}
	return j.snapshot(), true
}

// List returns snapshots of all active and retained load jobs, optionally
// filtered by status, ordered newest first.
func (m *Manager) List(statusFilter string) []*JobSnapshot {
	m.mu.RLock()
	jobs := make([]*loadJob, 0, len(m.jobs))
	for _, j := range m.jobs {
		jobs = append(jobs, j)
	}
	m.mu.RUnlock()

	filter := strings.ToLower(strings.TrimSpace(statusFilter))
	out := make([]*JobSnapshot, 0, len(jobs))
	for _, j := range jobs {
		snap := j.snapshot()
		if filter != "" && string(snap.Status) != filter {
			continue
		}
		out = append(out, snap)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	return out
}

// Cancel cancels an in-flight load job, aborting uncommitted work while keeping
// all already-committed files/slices intact in the LXMF v1 ledger.
func (m *Manager) Cancel(id string) (*JobSnapshot, error) {
	m.mu.RLock()
	j, ok := m.jobs[id]
	m.mu.RUnlock()
	if !ok {
		return nil, ErrJobNotFound
	}
	j.markCanceling()
	j.cancel()
	select {
	case <-j.doneCh:
	case <-time.After(time.Second):
	}
	return j.snapshot(), nil
}

func (m *Manager) evictExpiredLocked(now time.Time) {
	ttl := time.Duration(m.cfg.JobTTL)
	if ttl <= 0 {
		return
	}
	for id, j := range m.jobs {
		j.mu.RLock()
		done := j.completedAt != nil && now.Sub(*j.completedAt) > ttl
		j.mu.RUnlock()
		if done {
			delete(m.jobs, id)
		}
	}
}

func (m *Manager) runJob(ctx context.Context, job *loadJob) {
	var parquetFiles []*jobFile
	var textFiles []*jobFile
	for _, jf := range job.files {
		if jf.status == FileSkipped {
			continue
		}
		if isParquetURI(jf.obj.URI, job.spec.Format) {
			parquetFiles = append(parquetFiles, jf)
		} else {
			textFiles = append(textFiles, jf)
		}
	}

	// Process Parquet files sequentially so each file saturates all W decode
	// workers + 2*W I/O prefetchers within the 1.6 GiB prefetch cap.
	for _, jf := range parquetFiles {
		if ctx.Err() != nil {
			jf.setStatus(FileCanceled, "")
			continue
		}
		m.runParquetFile(ctx, job, jf)
	}

	// Process text/NDJSON/JSON/CSV/ESBulk files with bounded file-level
	// parallelism so multi-shard .ndjson.zst loads saturate CPU cores.
	if len(textFiles) > 0 && ctx.Err() == nil {
		workers := job.spec.Cores
		if workers <= 0 {
			workers = runtime.GOMAXPROCS(0)
		}
		fileConc := min(len(textFiles), max(1, min(workers, 8)))
		if fileConc == 1 {
			for _, jf := range textFiles {
				if ctx.Err() != nil {
					jf.setStatus(FileCanceled, "")
					continue
				}
				m.runTextFile(ctx, job, jf)
			}
		} else {
			ch := make(chan *jobFile, len(textFiles))
			for _, jf := range textFiles {
				ch <- jf
			}
			close(ch)
			var wg sync.WaitGroup
			for range fileConc {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for jf := range ch {
						if ctx.Err() != nil {
							jf.setStatus(FileCanceled, "")
							continue
						}
						m.runTextFile(ctx, job, jf)
					}
				}()
			}
			wg.Wait()
		}
	} else {
		for _, jf := range textFiles {
			if ctx.Err() != nil {
				jf.setStatus(FileCanceled, "")
			}
		}
	}

	job.finish(ctx.Err() != nil)
	if m.onJobComplete != nil {
		m.onJobComplete(job.snapshot())
	}
}

// Admission precedes fill. Never retry a consumed stream or a checkpoint
// whose commit outcome may be unknown.
func (m *Manager) loadWithLedger(ctx context.Context, index string, cores int, entry *manifest.LoadLedgerEntry, fill func(*colstore.Loader) (colstore.IngestTotals, error)) error {
	started := false
	guarded := func(l *colstore.Loader) (colstore.IngestTotals, error) {
		started = true
		return fill(l)
	}
	for {
		err := m.target.LoadWithLedger(ctx, index, cores, entry, guarded)
		pressure, ok := errors.AsType[*colstore.BackpressureError](err)
		if !ok || started {
			return err
		}
		timer := time.NewTimer(pressure.RetryAfter)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (m *Manager) runParquetFile(ctx context.Context, job *loadJob, jf *jobFile) {
	jf.setStatus(FileRunning, "")

	checkpointRGs := job.spec.CheckpointRGs
	if checkpointRGs == 0 {
		checkpointRGs = m.cfg.CheckpointRowGroups
	}
	cores := job.spec.Cores
	if cores <= 0 {
		cores = runtime.GOMAXPROCS(0)
	}

	if jf.obj.Scheme == SchemeLocal {
		m.runLocalParquetFile(ctx, job, jf, cores, checkpointRGs)
		return
	}

	var src parquet.RangeSource
	var hintKey string
	switch jf.obj.Scheme {
	case SchemeS3:
		st := job.s3Clients[jf.obj.Bucket]
		if st == nil {
			jf.setStatus(FileFailed, fmt.Sprintf("missing S3 client for bucket %s", jf.obj.Bucket))
			return
		}
		src = newS3RangeSource(st, jf.obj, job.ioStats)
		hintKey = "s3://" + jf.obj.Bucket + "/" + path.Dir(jf.obj.Key)
	case SchemeHTTP, SchemeHTTPS:
		httpClient := newSafeHTTPClient(job.guard, job.principal, m.allowLoopback)
		src = newHTTPRangeSource(httpClient, jf.obj.URI, job.httpStats)
		hintKey = path.Dir(jf.obj.URI)
	default:
		jf.setStatus(FileFailed, fmt.Sprintf("unsupported scheme %q", jf.obj.Scheme))
		return
	}

	tailHint := m.footerHints.Hint(hintKey)
	rf, err := parquet.OpenRemote(ctx, src, tailHint, parquet.Options{
		BinaryAsString: job.spec.BinaryAsString,
		Workers:        cores,
	})
	if err != nil {
		if ctx.Err() != nil {
			jf.setStatus(FileCanceled, "")
			return
		}
		jf.setStatus(FileFailed, err.Error())
		return
	}
	m.footerHints.Observe(hintKey, rf.FooterBytes())

	// Update discovered size/ETag (for single unexpanded S3/HTTPS URIs).
	discoveredSize, discoveredETag := rf.Size(), rf.ETag()
	jf.updateMeta(discoveredSize, discoveredETag, rf.NumRowGroups())
	job.recalcBytesTotal()

	// Late resume check once size + ETag are discovered from the tail GET.
	if job.spec.ResumeEnabled() && !job.spec.Force && discoveredETag != "" && discoveredSize >= 0 {
		if job.ledger.isWholeFileCommitted(jf.obj.URI, discoveredETag, discoveredSize) {
			jf.setStatus(FileSkipped, "")
			return
		}
		if job.ledger.partialConflict(jf.obj.URI, discoveredETag, discoveredSize) {
			jf.setStatus(FileFailed, fmt.Errorf("%w: %s", ErrLedgerConflict, jf.obj.URI).Error())
			return
		}
		for sk := range job.ledger.committedSlices(jf.obj.URI, discoveredETag, discoveredSize) {
			for rg := int(sk.start); rg < int(sk.end); rg++ {
				jf.doneRGs[rg] = struct{}{}
			}
		}
	}

	prefetchCfg := &parquet.PrefetchConfig{
		MaxPrefetchBytes: int64(m.cfg.MaxPrefetchBytes),
	}

	numRGs := rf.NumRowGroups()
	useSlices := checkpointRGs > 0 && discoveredSize >= m.giantThreshold && numRGs > checkpointRGs
	if !useSlices {
		entry := manifest.LoadLedgerEntry{
			URI:     jf.obj.URI,
			ETag:    discoveredETag,
			Size:    discoveredSize,
			RGStart: manifest.WholeFileRG,
			RGEnd:   manifest.WholeFileRG,
		}
		var committedRGs atomic.Int64
		err := m.loadWithLedger(ctx, job.spec.Index, cores, &entry, func(l *colstore.Loader) (colstore.IngestTotals, error) {
			sum, rerr := parquet.ReadRemote(ctx, rf, parquet.Options{
				TimeFields:     l.TimeFields(),
				Since:          l.Since,
				At:             l.At,
				BinaryAsString: job.spec.BinaryAsString,
				Workers:        cores,
				Prefetch:       prefetchCfg,
				OnRowGroupDone: func(_ int, compBytes, _, _ int64) {
					committedRGs.Add(1)
					jf.addProgress(compBytes, 0, 0, 0, 0)
				},
			}, l)
			entry.Rows = uint64(sum.Rows)
			entry.Expired = uint64(sum.Expired)
			return colstore.IngestTotals{Events: sum.Rows, Bytes: discoveredSize, Refused: sum.Expired}, rerr
		})
		if err != nil {
			if ctx.Err() != nil {
				jf.setStatus(FileCanceled, "")
				return
			}
			jf.setStatus(FileFailed, err.Error())
			return
		}
		jf.addProgress(0, committedRGs.Load(), int64(entry.Rows), 0, int64(entry.Expired))
		jf.setBytesReadAtLeast(discoveredSize)
		jf.setStatus(FileDone, "")
		return
	}

	// Giant Parquet file (>= 4 GiB): deterministic checkpoint slices over
	// uncommitted row groups so resume never duplicates or skips a row group.
	pendingSlices := buildPendingRGSlices(numRGs, checkpointRGs, jf.doneRGs)
	if len(pendingSlices) == 0 && len(jf.doneRGs) >= numRGs {
		jf.addProgress(0, int64(numRGs), 0, 0, 0)
		jf.setStatus(FileSkipped, "")
		return
	}
	if skippedRGs := len(jf.doneRGs); skippedRGs > 0 {
		jf.addProgress(0, int64(min(skippedRGs, numRGs)), 0, 0, 0)
	}
	for _, sl := range pendingSlices {
		if ctx.Err() != nil {
			jf.setStatus(FileCanceled, "")
			return
		}
		rgStart, rgEnd := int(sl.start), int(sl.end)
		entry := manifest.LoadLedgerEntry{
			URI:     jf.obj.URI,
			ETag:    discoveredETag,
			Size:    discoveredSize,
			RGStart: sl.start,
			RGEnd:   sl.end,
		}
		var sliceBytes atomic.Int64
		var sliceRGs atomic.Int64
		err := m.loadWithLedger(ctx, job.spec.Index, cores, &entry, func(l *colstore.Loader) (colstore.IngestTotals, error) {
			sum, rerr := parquet.ReadRemote(ctx, rf, parquet.Options{
				TimeFields:     l.TimeFields(),
				Since:          l.Since,
				At:             l.At,
				BinaryAsString: job.spec.BinaryAsString,
				Workers:        cores,
				RGStart:        rgStart,
				RGEnd:          rgEnd,
				Prefetch:       prefetchCfg,
				OnRowGroupDone: func(_ int, compBytes, _, _ int64) {
					sliceBytes.Add(compBytes)
					sliceRGs.Add(1)
					jf.addProgress(compBytes, 0, 0, 0, 0)
				},
			}, l)
			entry.Rows = uint64(sum.Rows)
			entry.Expired = uint64(sum.Expired)
			return colstore.IngestTotals{Events: sum.Rows, Bytes: sliceBytes.Load(), Refused: sum.Expired}, rerr
		})
		if err != nil {
			if ctx.Err() != nil {
				jf.setStatus(FileCanceled, "")
				return
			}
			jf.setStatus(FileFailed, err.Error())
			return
		}
		jf.addProgress(0, sliceRGs.Load(), int64(entry.Rows), 0, int64(entry.Expired))
	}
	jf.setBytesReadAtLeast(discoveredSize)
	jf.setStatus(FileDone, "")
}

func (m *Manager) runLocalParquetFile(ctx context.Context, job *loadJob, jf *jobFile, cores, checkpointRGs int) {
	f, err := os.Open(jf.obj.LocalPath)
	if err != nil {
		jf.setStatus(FileFailed, fmt.Sprintf("open %s: %v", jf.obj.LocalPath, err))
		return
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		jf.setStatus(FileFailed, fmt.Sprintf("stat %s: %v", jf.obj.LocalPath, err))
		return
	}
	size := info.Size()
	etag := localFileETag(info)

	lf, err := parquet.OpenLocal(f, size, parquet.Options{
		BinaryAsString: job.spec.BinaryAsString,
		Workers:        cores,
	})
	if err != nil {
		jf.setStatus(FileFailed, err.Error())
		return
	}
	numRGs := lf.NumRowGroups()
	jf.updateMeta(size, etag, numRGs)

	useSlices := checkpointRGs > 0 && size >= m.giantThreshold && numRGs > checkpointRGs
	if !useSlices {
		entry := manifest.LoadLedgerEntry{
			URI:     jf.obj.URI,
			ETag:    etag,
			Size:    size,
			RGStart: manifest.WholeFileRG,
			RGEnd:   manifest.WholeFileRG,
		}
		var committedRGs atomic.Int64
		err := m.loadWithLedger(ctx, job.spec.Index, cores, &entry, func(l *colstore.Loader) (colstore.IngestTotals, error) {
			sum, rerr := parquet.ReadLocal(ctx, lf, parquet.Options{
				TimeFields:     l.TimeFields(),
				Since:          l.Since,
				At:             l.At,
				BinaryAsString: job.spec.BinaryAsString,
				Workers:        cores,
				OnRowGroupDone: func(_ int, compBytes, _, _ int64) {
					committedRGs.Add(1)
					jf.addProgress(compBytes, 0, 0, 0, 0)
				},
			}, l)
			entry.Rows = uint64(sum.Rows)
			entry.Expired = uint64(sum.Expired)
			return colstore.IngestTotals{Events: sum.Rows, Bytes: size, Refused: sum.Expired}, rerr
		})
		if err != nil {
			if ctx.Err() != nil {
				jf.setStatus(FileCanceled, "")
				return
			}
			jf.setStatus(FileFailed, err.Error())
			return
		}
		jf.addProgress(0, committedRGs.Load(), int64(entry.Rows), 0, int64(entry.Expired))
		jf.setBytesReadAtLeast(size)
		jf.setStatus(FileDone, "")
		return
	}

	pendingSlices := buildPendingRGSlices(numRGs, checkpointRGs, jf.doneRGs)
	if len(pendingSlices) == 0 && len(jf.doneRGs) >= numRGs {
		jf.addProgress(0, int64(numRGs), 0, 0, 0)
		jf.setStatus(FileSkipped, "")
		return
	}
	if skippedRGs := len(jf.doneRGs); skippedRGs > 0 {
		jf.addProgress(0, int64(min(skippedRGs, numRGs)), 0, 0, 0)
	}
	for _, sl := range pendingSlices {
		if ctx.Err() != nil {
			jf.setStatus(FileCanceled, "")
			return
		}
		rgStart, rgEnd := int(sl.start), int(sl.end)
		entry := manifest.LoadLedgerEntry{
			URI:     jf.obj.URI,
			ETag:    etag,
			Size:    size,
			RGStart: sl.start,
			RGEnd:   sl.end,
		}
		var sliceBytes atomic.Int64
		var sliceRGs atomic.Int64
		err := m.loadWithLedger(ctx, job.spec.Index, cores, &entry, func(l *colstore.Loader) (colstore.IngestTotals, error) {
			sum, rerr := parquet.ReadLocal(ctx, lf, parquet.Options{
				TimeFields:     l.TimeFields(),
				Since:          l.Since,
				At:             l.At,
				BinaryAsString: job.spec.BinaryAsString,
				Workers:        cores,
				RGStart:        rgStart,
				RGEnd:          rgEnd,
				OnRowGroupDone: func(_ int, compBytes, _, _ int64) {
					sliceBytes.Add(compBytes)
					sliceRGs.Add(1)
					jf.addProgress(compBytes, 0, 0, 0, 0)
				},
			}, l)
			entry.Rows = uint64(sum.Rows)
			entry.Expired = uint64(sum.Expired)
			return colstore.IngestTotals{Events: sum.Rows, Bytes: sliceBytes.Load(), Refused: sum.Expired}, rerr
		})
		if err != nil {
			if ctx.Err() != nil {
				jf.setStatus(FileCanceled, "")
				return
			}
			jf.setStatus(FileFailed, err.Error())
			return
		}
		jf.addProgress(0, sliceRGs.Load(), int64(entry.Rows), 0, int64(entry.Expired))
	}
	jf.setBytesReadAtLeast(size)
	jf.setStatus(FileDone, "")
}

func (m *Manager) runTextFile(ctx context.Context, job *loadJob, jf *jobFile) {
	jf.setStatus(FileRunning, "")

	cores := job.spec.Cores
	if cores <= 0 {
		cores = runtime.GOMAXPROCS(0)
	}
	onBytes := func(n int64) { jf.addProgress(n, 0, 0, 0, 0) }

	var rc *bufio.Reader
	var closer func() error

	// Stream openers discover size and ETag in place. Keep their writes private
	// until the metadata pair is published to status readers.
	jf.mu.RLock()
	obj := jf.obj
	jf.mu.RUnlock()
	publishMeta := func() {
		jf.mu.Lock()
		jf.obj.Size, jf.obj.ETag = obj.Size, obj.ETag
		jf.mu.Unlock()
	}

	switch obj.Scheme {
	case SchemeLocal:
		f, err := os.Open(obj.LocalPath)
		if err != nil {
			jf.setStatus(FileFailed, fmt.Sprintf("open %s: %v", obj.LocalPath, err))
			return
		}
		rc = bufio.NewReaderSize(&countingReader{r: f, onBytes: onBytes}, localTextReadBufferSize)
		closer = f.Close
	case SchemeS3:
		st := job.s3Clients[obj.Bucket]
		if st == nil {
			jf.setStatus(FileFailed, fmt.Sprintf("missing S3 client for bucket %s", obj.Bucket))
			return
		}
		stream, err := openS3Stream(ctx, st, &obj, job.ioStats, onBytes)
		publishMeta()
		if err != nil {
			jf.setStatus(FileFailed, err.Error())
			return
		}
		job.recalcBytesTotal()
		if job.spec.ResumeEnabled() && !job.spec.Force && obj.ETag != "" && obj.Size >= 0 &&
			job.ledger.isWholeFileCommitted(obj.URI, obj.ETag, obj.Size) {
			_ = stream.Close()
			jf.setStatus(FileSkipped, "")
			return
		}
		rc = bufio.NewReaderSize(stream, 256<<10)
		closer = stream.Close
	case SchemeHTTP, SchemeHTTPS:
		httpClient := newSafeHTTPClient(job.guard, job.principal, m.allowLoopback)
		stream, err := openHTTPStream(ctx, httpClient, &obj, job.httpStats, onBytes)
		publishMeta()
		if err != nil {
			jf.setStatus(FileFailed, err.Error())
			return
		}
		job.recalcBytesTotal()
		if job.spec.ResumeEnabled() && !job.spec.Force && obj.ETag != "" && obj.Size >= 0 &&
			job.ledger.isWholeFileCommitted(obj.URI, obj.ETag, obj.Size) {
			_ = stream.Close()
			jf.setStatus(FileSkipped, "")
			return
		}
		rc = bufio.NewReaderSize(stream, 256<<10)
		closer = stream.Close
	default:
		jf.setStatus(FileFailed, fmt.Sprintf("unsupported scheme %q", obj.Scheme))
		return
	}
	defer func() { _ = closer() }()

	entry := manifest.LoadLedgerEntry{
		URI:     obj.URI,
		ETag:    obj.ETag,
		Size:    obj.Size,
		RGStart: manifest.WholeFileRG,
		RGEnd:   manifest.WholeFileRG,
	}
	var st textLoadStats
	err := m.loadWithLedger(ctx, job.spec.Index, cores, &entry, func(l *colstore.Loader) (colstore.IngestTotals, error) {
		var lerr error
		st, lerr = loadTextStream(ctx, rc, obj.URI, job.spec, l)
		entry.Rows = uint64(st.Rows)
		entry.Expired = uint64(st.Expired)
		return colstore.IngestTotals{Events: st.Rows, Bytes: jf.bytesRead.Load(), Refused: st.Expired}, lerr
	})
	if err != nil {
		if ctx.Err() != nil {
			jf.setStatus(FileCanceled, "")
			return
		}
		jf.setStatus(FileFailed, err.Error())
		return
	}
	jf.addProgress(0, 0, st.Rows, st.Failed, st.Expired)
	jf.setStatus(FileDone, "")
}

type countingReader struct {
	r       *os.File
	onBytes func(int64)
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 && c.onBytes != nil {
		c.onBytes(int64(n))
	}
	return n, err
}

func validateSpec(spec SourceSpec) error {
	if len(spec.Sources) == 0 {
		return fmt.Errorf("%w: sources must not be empty", ErrInvalidSpec)
	}
	if spec.Cores < 0 {
		return fmt.Errorf("%w: cores must not be negative", ErrInvalidSpec)
	}
	if spec.CheckpointRGs < 0 {
		return fmt.Errorf("%w: checkpoint_row_groups must not be negative", ErrInvalidSpec)
	}
	switch strings.ToLower(strings.TrimSpace(spec.Format)) {
	case "", "auto", "parquet", "ndjson", "json", "csv", "esbulk", "text":
	default:
		return fmt.Errorf("%w: unsupported format %q", ErrInvalidSpec, spec.Format)
	}
	if _, err := parseCompression(spec.Compression); err != nil {
		return err
	}
	if spec.Delimiter != "" {
		if _, err := parseCSVDelimiter(spec.Delimiter); err != nil {
			return err
		}
	}
	return nil
}

// --- Load Job State & Ledger Indexing ---

type rgSliceKey struct {
	start, end int32
}

func buildPendingRGSlices(numRGs, checkpointRGs int, doneRGs map[int]struct{}) []rgSliceKey {
	if checkpointRGs <= 0 {
		checkpointRGs = defaultCheckpointRGs
	}
	var out []rgSliceKey
	rg := 0
	for rg < numRGs {
		if _, done := doneRGs[rg]; done {
			rg++
			continue
		}
		start := rg
		for rg < numRGs && rg-start < checkpointRGs {
			if _, done := doneRGs[rg]; done {
				break
			}
			rg++
		}
		out = append(out, rgSliceKey{start: int32(start), end: int32(rg)})
	}
	return out
}

type ledgerIndex struct {
	whole    map[manifest.LedgerKey]struct{}
	slices   map[string]map[string]map[int64]map[rgSliceKey]struct{} // uri -> etag -> size -> slices
	anySlice map[string][]manifest.LoadLedgerEntry                   // uri -> partial slice entries
}

func buildLedgerIndex(entries []manifest.LoadLedgerEntry) *ledgerIndex {
	li := &ledgerIndex{
		whole:    make(map[manifest.LedgerKey]struct{}),
		slices:   make(map[string]map[string]map[int64]map[rgSliceKey]struct{}),
		anySlice: make(map[string][]manifest.LoadLedgerEntry),
	}
	for _, e := range entries {
		if e.IsWholeFile() {
			li.whole[e.Key()] = struct{}{}
			continue
		}
		li.anySlice[e.URI] = append(li.anySlice[e.URI], e)
		if li.slices[e.URI] == nil {
			li.slices[e.URI] = make(map[string]map[int64]map[rgSliceKey]struct{})
		}
		if li.slices[e.URI][e.ETag] == nil {
			li.slices[e.URI][e.ETag] = make(map[int64]map[rgSliceKey]struct{})
		}
		if li.slices[e.URI][e.ETag][e.Size] == nil {
			li.slices[e.URI][e.ETag][e.Size] = make(map[rgSliceKey]struct{})
		}
		li.slices[e.URI][e.ETag][e.Size][rgSliceKey{start: e.RGStart, end: e.RGEnd}] = struct{}{}
	}
	return li
}

func (li *ledgerIndex) isWholeFileCommitted(uri, etag string, size int64) bool {
	if li == nil {
		return false
	}
	_, ok := li.whole[manifest.LedgerKey{
		URI:     uri,
		ETag:    etag,
		Size:    size,
		RGStart: manifest.WholeFileRG,
		RGEnd:   manifest.WholeFileRG,
	}]
	return ok
}

func (li *ledgerIndex) committedSlices(uri, etag string, size int64) map[rgSliceKey]struct{} {
	if li == nil {
		return nil
	}
	if byETag := li.slices[uri]; byETag != nil {
		if bySize := byETag[etag]; bySize != nil {
			return bySize[size]
		}
	}
	return nil
}

func (li *ledgerIndex) partialConflict(uri, etag string, size int64) bool {
	if li == nil {
		return false
	}
	for _, e := range li.anySlice[uri] {
		if e.ETag != etag || e.Size != size {
			return true
		}
	}
	return false
}

type jobFile struct {
	obj     SourceObject
	doneRGs map[int]struct{}

	mu         sync.RWMutex
	status     FileStatus
	errMsg     string
	rgTotal    int
	bytesRead  atomic.Int64
	rgDone     atomic.Int64
	rowsLoaded atomic.Int64
	rowsFailed atomic.Int64
	rowsExp    atomic.Int64
}

func (jf *jobFile) setStatus(st FileStatus, errMsg string) {
	jf.mu.Lock()
	jf.status = st
	if errMsg != "" {
		jf.errMsg = errMsg
	}
	jf.mu.Unlock()
}

func (jf *jobFile) updateMeta(size int64, etag string, rgTotal int) {
	jf.mu.Lock()
	if size >= 0 {
		jf.obj.Size = size
	}
	if etag != "" {
		jf.obj.ETag = etag
	}
	if rgTotal > 0 {
		jf.rgTotal = rgTotal
	}
	jf.mu.Unlock()
}

func (jf *jobFile) addProgress(bytes, rgs, rows, failed, expired int64) {
	if bytes > 0 {
		jf.bytesRead.Add(bytes)
	}
	if rgs > 0 {
		jf.rgDone.Add(rgs)
	}
	if rows > 0 {
		jf.rowsLoaded.Add(rows)
	}
	if failed > 0 {
		jf.rowsFailed.Add(failed)
	}
	if expired > 0 {
		jf.rowsExp.Add(expired)
	}
}

func (jf *jobFile) setBytesReadAtLeast(size int64) {
	if size <= 0 {
		return
	}
	for {
		cur := jf.bytesRead.Load()
		if cur >= size {
			return
		}
		if jf.bytesRead.CompareAndSwap(cur, size) {
			return
		}
	}
}

func (jf *jobFile) snapshot() FileProgress {
	jf.mu.RLock()
	fp := FileProgress{
		URI:            jf.obj.URI,
		Status:         jf.status,
		Size:           jf.obj.Size,
		ETag:           jf.obj.ETag,
		RowGroupsTotal: jf.rgTotal,
		Error:          jf.errMsg,
	}
	jf.mu.RUnlock()
	fp.BytesRead = jf.bytesRead.Load()
	fp.RowGroupsDone = int(jf.rgDone.Load())
	fp.RowsLoaded = jf.rowsLoaded.Load()
	fp.RowsFailed = jf.rowsFailed.Load()
	fp.RowsExpired = jf.rowsExp.Load()
	return fp
}

type loadJob struct {
	id        string
	spec      SourceSpec
	principal auth.KeyInfo
	keyID     string
	createdAt time.Time
	startedAt time.Time
	files     []*jobFile
	s3Clients map[string]objstore.Store
	ledger    *ledgerIndex
	ioStats   *objstore.IOStats
	httpStats *httpIOStats
	cancel    context.CancelFunc
	doneCh    chan struct{}
	guard     PolicyGuard

	mu          sync.RWMutex
	status      JobStatus
	bytesTotal  int64
	completedAt *time.Time
	errMsg      string
}

func (j *loadJob) closeClients() {
	for _, st := range j.s3Clients {
		_ = st.Close()
	}
}

func (j *loadJob) recalcBytesTotal() {
	var total int64
	for _, jf := range j.files {
		jf.mu.RLock()
		if jf.obj.Size > 0 {
			total += jf.obj.Size
		}
		jf.mu.RUnlock()
	}
	j.mu.Lock()
	j.bytesTotal = total
	j.mu.Unlock()
}

func (j *loadJob) markCanceling() {
	j.mu.Lock()
	if j.status == StatusRunning {
		j.status = StatusCanceling
	}
	j.mu.Unlock()
}

func (j *loadJob) finish(canceled bool) {
	now := time.Now().UTC()
	var failedCount int
	var firstErr string
	for _, jf := range j.files {
		fp := jf.snapshot()
		if fp.Status == FileFailed {
			failedCount++
			if firstErr == "" {
				firstErr = fp.Error
			}
		}
	}
	j.mu.Lock()
	j.completedAt = &now
	switch {
	case canceled:
		j.status = StatusCanceled
	case failedCount > 0:
		j.status = StatusError
		j.errMsg = firstErr
	default:
		j.status = StatusDone
	}
	j.mu.Unlock()
}

func (j *loadJob) snapshot() *JobSnapshot {
	j.mu.RLock()
	snap := &JobSnapshot{
		ID:         j.id,
		Index:      j.spec.Index,
		Status:     j.status,
		KeyID:      j.keyID,
		CreatedAt:  j.createdAt,
		StartedAt:  j.startedAt,
		BytesTotal: j.bytesTotal,
		Error:      j.errMsg,
		FilesTotal: len(j.files),
		Files:      make([]FileProgress, len(j.files)),
	}
	if j.completedAt != nil {
		t := *j.completedAt
		snap.CompletedAt = &t
	}
	j.mu.RUnlock()

	for i, jf := range j.files {
		fp := jf.snapshot()
		snap.Files[i] = fp
		snap.BytesRead += fp.BytesRead
		snap.RowsLoaded += fp.RowsLoaded
		snap.RowsFailed += fp.RowsFailed
		snap.RowsExpired += fp.RowsExpired
		switch fp.Status {
		case FileDone:
			snap.FilesDone++
		case FileSkipped:
			snap.FilesSkipped++
		case FileFailed:
			snap.FilesFailed++
		case FilePending, FileRunning:
			snap.FilesLeft++
		}
	}
	snap.S3Gets = j.ioStats.S3GetsTotal.Load()
	snap.S3Retries = j.ioStats.S3RetriesTotal.Load()
	snap.HTTPGets = j.httpStats.gets.Load()
	snap.HTTPRetries = j.httpStats.retries.Load()

	elapsed := time.Since(snap.StartedAt).Seconds()
	if snap.CompletedAt != nil {
		elapsed = snap.CompletedAt.Sub(snap.StartedAt).Seconds()
	}
	if elapsed > 0 && snap.BytesRead > 0 {
		bps := float64(snap.BytesRead) / elapsed
		snap.ThroughputMBS = bps / (1 << 20)
		if snap.BytesTotal > snap.BytesRead && snap.Status == StatusRunning {
			snap.ETASeconds = float64(snap.BytesTotal-snap.BytesRead) / bps
		}
	}
	return snap
}

func newLoadJobID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "lod_" + hex.EncodeToString(b[:])
}
