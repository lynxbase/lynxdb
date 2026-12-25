package rest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

const maxRetainedLakeJobs = 128

// LakeIndexRequest is the JSON payload for POST /api/v1/lake/index.
type LakeIndexRequest struct {
	SourceURI      string   `json:"source_uri"`
	IndexPrefix    string   `json:"index_prefix,omitempty"`
	IndexDir       string   `json:"index_dir,omitempty"`
	Endpoint       string   `json:"endpoint,omitempty"`
	Region         string   `json:"region,omitempty"`
	IndexEndpoint  string   `json:"index_endpoint,omitempty"`
	IndexRegion    string   `json:"index_region,omitempty"`
	ForcePathStyle bool     `json:"force_path_style,omitempty"`
	Anonymous      bool     `json:"anonymous,omitempty"`
	Workers        int      `json:"workers,omitempty"`
	MaxMemory      string   `json:"max_memory,omitempty"`
	MaxOverhead    float64  `json:"max_overhead,omitempty"`
	VBlockRows     uint32   `json:"vblock_rows,omitempty"`
	Puffin         bool     `json:"puffin,omitempty"`
	DryRun         bool     `json:"dry_run,omitempty"`
	BinaryAsString bool     `json:"binary_as_string,omitempty"`
	TimeFields     []string `json:"time_fields,omitempty"`
}

type lakeIndexJob struct {
	id          string
	policyID    [32]byte
	keyID       string
	query       string
	sourceURI   string
	indexPrefix string
	indexDir    string
	started     time.Time

	cancel context.CancelFunc
	done   chan struct{}

	mu       sync.Mutex
	state    database.JobState
	finished time.Time
	summary  *indexer.Summary
	err      error
}

func newLakeJobID() string {
	var b [6]byte
	_, _ = rand.Read(b[:])

	return "lkj_" + hex.EncodeToString(b[:])
}

func (j *lakeIndexJob) cancelRun() {
	j.mu.Lock()
	if j.state == database.JobRunning {
		j.state = database.JobCanceling
		j.cancel()
	}
	j.mu.Unlock()
}

func (j *lakeIndexJob) finish(summary *indexer.Summary, err error) {
	j.mu.Lock()
	j.finished = time.Now()
	j.summary = summary
	j.err = err
	switch {
	case err == nil:
		j.state = database.JobDone
	case errors.Is(err, context.Canceled):
		j.state = database.JobCanceled
	default:
		j.state = database.JobFailed
	}
	j.mu.Unlock()
	close(j.done)
}

func (s *Server) handleLakeIndex(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeAdmin, auth.ScopeIngest) {
		return
	}

	var req LakeIndexRequest
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(&req); err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err))

		return
	}

	srcBucket, srcPrefix, err := indexer.ParseS3Prefix(req.SourceURI)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, fmt.Sprintf("invalid source_uri: %v", err))

		return
	}
	hasPrefix := strings.TrimSpace(req.IndexPrefix) != ""
	hasDir := strings.TrimSpace(req.IndexDir) != ""
	if !hasPrefix && !hasDir {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "specify exactly one of index_prefix or index_dir")

		return
	}
	if hasPrefix && hasDir {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "index_prefix and index_dir are mutually exclusive")

		return
	}

	var idxBucket, idxPrefix, resolvedLocalDir string
	if hasDir {
		rawDir := strings.TrimSpace(req.IndexDir)
		if strings.HasPrefix(strings.ToLower(rawDir), "file://") {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, "index_dir must be a filesystem path, not a file:// URI")

			return
		}
		if filepath.IsAbs(rawDir) {
			if !s.requireScope(w, r, auth.ScopeAdmin) {
				return
			}
			resolvedLocalDir = filepath.Clean(rawDir)
		} else {
			baseDir := s.lakeBaseDataDir()
			if baseDir == "" {
				respondError(w, ErrCodeValidationError, http.StatusBadRequest, "relative index_dir requires server data_dir")

				return
			}
			cleanRel := filepath.Clean(rawDir)
			if cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(filepath.Separator)) {
				respondError(w, ErrCodeValidationError, http.StatusBadRequest, "relative index_dir must not escape lake_indexes directory")

				return
			}
			resolvedLocalDir = filepath.Join(baseDir, "lake_indexes", cleanRel)
		}
	} else {
		idxBucket, idxPrefix, err = indexer.ParseS3Prefix(req.IndexPrefix)
		if err != nil {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, fmt.Sprintf("invalid index_prefix: %v", err))

			return
		}
	}
	if req.Workers < 0 {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "workers must be non-negative")

		return
	}
	var maxMem int64
	if strings.TrimSpace(req.MaxMemory) != "" {
		bs, berr := config.ParseByteSize(req.MaxMemory)
		if berr != nil || bs <= 0 {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, fmt.Sprintf("invalid max_memory %q", req.MaxMemory))

			return
		}
		maxMem = bs.Int64()
	}
	if req.MaxOverhead < 0 || req.MaxOverhead > 1 {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "max_overhead must be in (0, 1]")

		return
	}
	if req.VBlockRows > lxidx.MaxVBlockRows || (req.VBlockRows != 0 && req.VBlockRows < lxidx.MinVBlockRows) {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest,
			fmt.Sprintf("vblock_rows must be in [%d..%d]", lxidx.MinVBlockRows, lxidx.MaxVBlockRows))

		return
	}

	jobCtx, cancel := context.WithCancel(context.Background())
	sourceStore, indexStore, cleanup, err := s.openLakeStores(jobCtx, req, srcBucket, idxBucket, resolvedLocalDir)
	if err != nil {
		cancel()
		respondError(w, ErrCodeInternalError, http.StatusBadGateway, fmt.Sprintf("init lake object store: %v", err))

		return
	}

	var keyID string
	if p := auth.PrincipalFromContext(r.Context()); p != nil {
		keyID = p.ID
	}
	now := time.Now().UTC()
	job := &lakeIndexJob{
		id:          newLakeJobID(),
		policyID:    requestPolicy(r).ID(),
		keyID:       keyID,
		query:       "index-lake " + req.SourceURI,
		sourceURI:   req.SourceURI,
		indexPrefix: req.IndexPrefix,
		indexDir:    req.IndexDir,
		started:     now,
		cancel:      cancel,
		done:        make(chan struct{}),
		state:       database.JobRunning,
	}
	s.registerLakeJob(job)

	cfg := indexer.IndexLakeConfig{
		SourceStore:      sourceStore,
		IndexStore:       indexStore,
		SourceBucket:     srcBucket,
		SourcePrefix:     srcPrefix,
		IndexBucket:      idxBucket,
		IndexPrefix:      idxPrefix,
		IndexKeyPrefix:   idxPrefix,
		Workers:          req.Workers,
		MaxMemory:        maxMem,
		MaxOverheadRatio: req.MaxOverhead,
		VBlockRows:       req.VBlockRows,
		SpillDir:         s.dbCfg.SpillDir,
		Puffin:           req.Puffin,
		DryRun:           req.DryRun,
		BinaryAsString:   req.BinaryAsString,
		TimeFields:       req.TimeFields,
		Observer:         s.promMetrics,
		Logger:           s.logger,
	}

	s.lakeJobsWG.Add(1)
	go func() {
		defer s.lakeJobsWG.Done()
		defer cancel()
		if cleanup != nil {
			defer cleanup()
		}
		summary, runErr := indexer.IndexLake(jobCtx, cfg)
		job.finish(summary, runErr)
	}()

	data := map[string]any{
		"type":       "lake_index_job",
		"job_id":     job.id,
		"status":     string(database.JobRunning),
		"query":      job.query,
		"source_uri": job.sourceURI,
		"created_at": job.started,
	}
	if job.indexPrefix != "" {
		data["index_prefix"] = job.indexPrefix
	}
	if job.indexDir != "" {
		data["index_dir"] = job.indexDir
	}
	respondData(w, http.StatusAccepted, data, WithQueryID(job.id))
}

func (s *Server) openLakeStores(
	ctx context.Context,
	req LakeIndexRequest,
	srcBucket, idxBucket, localDir string,
) (sourceStore, indexStore objstore.Store, cleanup func(), err error) {
	if s.lakeStoreFactory != nil {
		srcSt, idxSt, cleanFn, ferr := s.lakeStoreFactory(ctx, req)
		if ferr != nil {
			return nil, nil, nil, ferr
		}
		if localDir != "" && idxSt == nil {
			lfs, lerr := objstore.NewLocalFSStore(localDir)
			if lerr != nil {
				if cleanFn != nil {
					cleanFn()
				}

				return nil, nil, nil, lerr
			}

			return srcSt, lfs, func() {
				if cleanFn != nil {
					cleanFn()
				}
				_ = lfs.Close()
			}, nil
		}

		return srcSt, idxSt, cleanFn, nil
	}
	oc := s.storageCfg.EffectiveObjectStore()

	srcEndpoint := strings.TrimSpace(req.Endpoint)
	if srcEndpoint == "" {
		srcEndpoint = oc.Endpoint
	}
	srcRegion := strings.TrimSpace(req.Region)
	if srcRegion == "" {
		srcRegion = oc.Region
	}
	idxEndpoint := strings.TrimSpace(req.IndexEndpoint)
	if idxEndpoint == "" {
		idxEndpoint = srcEndpoint
	}
	idxRegion := strings.TrimSpace(req.IndexRegion)
	if idxRegion == "" {
		idxRegion = srcRegion
	}
	forcePath := req.ForcePathStyle || oc.ForcePathStyle
	anon := req.Anonymous || oc.Anonymous

	srcClient, err := s3.New(ctx, s3.Config{
		Bucket:          srcBucket,
		Endpoint:        srcEndpoint,
		Region:          srcRegion,
		ForcePathStyle:  forcePath,
		Anonymous:       anon,
		AllowAnonymous:  anon,
		AccessKeyID:     oc.AccessKeyID,
		SecretAccessKey: oc.SecretAccessKey,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("source store: %w", err)
	}
	if localDir != "" {
		lfs, lerr := objstore.NewLocalFSStore(localDir)
		if lerr != nil {
			_ = srcClient.Close()

			return nil, nil, nil, fmt.Errorf("local index store: %w", lerr)
		}

		return srcClient, lfs, func() {
			_ = srcClient.Close()
			_ = lfs.Close()
		}, nil
	}
	idxClient, err := s3.New(ctx, s3.Config{
		Bucket:          idxBucket,
		Endpoint:        idxEndpoint,
		Region:          idxRegion,
		ForcePathStyle:  forcePath,
		Anonymous:       anon,
		AllowAnonymous:  anon,
		AccessKeyID:     oc.AccessKeyID,
		SecretAccessKey: oc.SecretAccessKey,
	})
	if err != nil {
		_ = srcClient.Close()

		return nil, nil, nil, fmt.Errorf("index store: %w", err)
	}

	return srcClient, idxClient, func() {
		_ = srcClient.Close()
		_ = idxClient.Close()
	}, nil
}

func (s *Server) registerLakeJob(job *lakeIndexJob) {
	s.lakeJobsMu.Lock()
	defer s.lakeJobsMu.Unlock()
	if s.lakeJobs == nil {
		s.lakeJobs = make(map[string]*lakeIndexJob)
	}
	s.lakeJobs[job.id] = job
	s.pruneLakeJobsLocked()
}

func (s *Server) pruneLakeJobsLocked() {
	if len(s.lakeJobs) <= maxRetainedLakeJobs {
		return
	}
	var finished []*lakeIndexJob
	for _, j := range s.lakeJobs {
		j.mu.Lock()
		done := j.state == database.JobDone || j.state == database.JobFailed || j.state == database.JobCanceled
		j.mu.Unlock()
		if done {
			finished = append(finished, j)
		}
	}
	sort.Slice(finished, func(i, k int) bool {
		return finished[i].started.Before(finished[k].started)
	})
	for _, j := range finished {
		if len(s.lakeJobs) <= maxRetainedLakeJobs {
			break
		}
		delete(s.lakeJobs, j.id)
	}
}

func (s *Server) getLakeJob(id string) (*lakeIndexJob, bool) {
	s.lakeJobsMu.RLock()
	j, ok := s.lakeJobs[id]
	s.lakeJobsMu.RUnlock()

	return j, ok
}

func (s *Server) cancelLakeJobs() {
	s.lakeJobsMu.RLock()
	jobs := make([]*lakeIndexJob, 0, len(s.lakeJobs))
	for _, j := range s.lakeJobs {
		jobs = append(jobs, j)
	}
	s.lakeJobsMu.RUnlock()
	for _, j := range jobs {
		j.cancelRun()
	}
	s.lakeJobsWG.Wait()
}

func (s *Server) respondLakeJob(w http.ResponseWriter, job *lakeIndexJob) {
	w.Header().Set("X-Query-ID", job.id)

	job.mu.Lock()
	state := job.state
	finished := job.finished
	summary := job.summary
	err := job.err
	job.mu.Unlock()

	elapsed := time.Since(job.started)
	if !finished.IsZero() {
		elapsed = finished.Sub(job.started)
	}
	data := map[string]any{
		"type":          "lake_index_job",
		"job_id":        job.id,
		"status":        string(state),
		"query":         job.query,
		"source_uri":    job.sourceURI,
		"created_at":    job.started.UTC(),
		"queue_wait_ms": int64(0),
	}
	if job.indexPrefix != "" {
		data["index_prefix"] = job.indexPrefix
	}
	if job.indexDir != "" {
		data["index_dir"] = job.indexDir
	}
	if job.keyID != "" {
		data["key_id"] = job.keyID
		if name := s.keyNameForID(job.keyID); name != "" {
			data["key_name"] = name
		}
	}

	switch state {
	case database.JobQueued, database.JobRunning, database.JobCanceling:
		data["progress"] = map[string]any{"elapsed_ms": elapsed.Milliseconds()}
		respondData(w, http.StatusOK, data, WithQueryID(job.id))
	case database.JobFailed, database.JobCanceled:
		data["completed_at"] = finished.UTC()
		if summary != nil {
			data["results"] = summary
		}
		msg := "lake indexing canceled"
		code := string(ErrCodeInternalError)
		if err != nil {
			msg = err.Error()
		}
		data["error"] = map[string]any{"code": code, "message": msg}
		respondData(w, http.StatusOK, data, WithQueryID(job.id), WithTook(elapsed))
	default:
		data["completed_at"] = finished.UTC()
		if summary != nil {
			data["results"] = summary
		}
		respondData(w, http.StatusOK, data, WithQueryID(job.id), WithTook(elapsed))
	}
}

func (s *Server) handleCancelLakeJob(w http.ResponseWriter, r *http.Request, job *lakeIndexJob) {
	if !s.canCancelJob(r, job.keyID) {
		respondError(w, ErrCodeForbidden, http.StatusForbidden, "cannot cancel another key's job")

		return
	}
	job.cancelRun()
	select {
	case <-job.done:
	case <-r.Context().Done():
		return
	case <-time.After(time.Second):
	}
	job.mu.Lock()
	state := job.state
	finished := job.finished
	job.mu.Unlock()

	data := map[string]any{
		"job_id":   job.id,
		"status":   string(state),
		"canceled": state == database.JobCanceled,
	}
	if !finished.IsZero() {
		data["completed_at"] = finished.UTC()
	}
	respondData(w, http.StatusOK, data)
}

func (s *Server) listLakeJobEntries(r *http.Request, policyID [32]byte, filter database.JobState) []map[string]any {
	s.lakeJobsMu.RLock()
	jobs := make([]*lakeIndexJob, 0, len(s.lakeJobs))
	for _, j := range s.lakeJobs {
		if j.policyID == policyID && s.canReadJob(r, j.keyID) {
			jobs = append(jobs, j)
		}
	}
	s.lakeJobsMu.RUnlock()

	sort.Slice(jobs, func(i, k int) bool {
		return jobs[i].started.After(jobs[k].started)
	})

	var entries []map[string]any
	for _, j := range jobs {
		j.mu.Lock()
		st := j.state
		j.mu.Unlock()
		if filter != "" && st != filter {
			continue
		}
		entry := map[string]any{
			"job_id":        j.id,
			"query":         j.query,
			"status":        string(st),
			"created_at":    j.started.UTC(),
			"queue_wait_ms": int64(0),
		}
		if j.keyID != "" {
			entry["key_id"] = j.keyID
			if name := s.keyNameForID(j.keyID); name != "" {
				entry["key_name"] = name
			}
		}
		entries = append(entries, entry)
	}

	return entries
}
