package rest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/export"
	pqexport "github.com/lynxbase/lynxdb/pkg/export/parquet"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
	"github.com/lynxbase/lynxdb/pkg/query"
)

const (
	defaultExportMaxJobs   = 4
	defaultExportJobTTL    = 24 * time.Hour
	maxRetainedExportJobs  = 256
	exportCancelWaitWindow = 2 * time.Second
)

// ExportStatus describes the lifecycle state of an async export job.
type ExportStatus string

const (
	ExportStatusRunning   ExportStatus = "running"
	ExportStatusCanceling ExportStatus = "canceling"
	ExportStatusDone      ExportStatus = "done"
	ExportStatusError     ExportStatus = "error"
	ExportStatusCanceled  ExportStatus = "canceled"
)

// ExportRequest is the JSON request body for POST /api/v1/export.
type ExportRequest struct {
	Query                string          `json:"query"`
	Lang                 string          `json:"lang,omitempty"`
	From                 string          `json:"from,omitempty"`
	To                   string          `json:"to,omitempty"`
	Restrict             json.RawMessage `json:"restrict,omitempty"`
	Destination          string          `json:"destination"`
	Format               string          `json:"format,omitempty"`
	Compression          string          `json:"compression,omitempty"`
	PartitionBy          []string        `json:"partition_by,omitempty"`
	MaxFileSize          json.RawMessage `json:"max_file_size,omitempty"`
	RowGroupRows         int64           `json:"row_group_rows,omitempty"`
	BloomColumns         []string        `json:"bloom_columns,omitempty"`
	MaxOpenWriters       int             `json:"max_open_writers,omitempty"`
	WriteSuccessManifest *bool           `json:"write_success_manifest,omitempty"`
	Endpoint             string          `json:"endpoint,omitempty"`
	Region               string          `json:"region,omitempty"`
	ForcePathStyle       bool            `json:"force_path_style,omitempty"`
	Anonymous            bool            `json:"anonymous,omitempty"`
}

// ExportJobSnapshot is the public status view returned by export endpoints.
type ExportJobSnapshot struct {
	JobID        string                 `json:"job_id"`
	Status       ExportStatus           `json:"status"`
	Destination  string                 `json:"destination"`
	Format       string                 `json:"format"`
	Compression  string                 `json:"compression"`
	Rows         int64                  `json:"rows"`
	Bytes        int64                  `json:"bytes"`
	Files        int                    `json:"files"`
	Parts        []export.CommittedPart `json:"parts,omitempty"`
	ManifestPath string                 `json:"manifest_path,omitempty"`
	StringFields []string               `json:"string_fields,omitempty"`
	Warnings     []string               `json:"warnings,omitempty"`
	Error        string                 `json:"error,omitempty"`
	CreatedAt    time.Time              `json:"created_at"`
	StartedAt    time.Time              `json:"started_at"`
	CompletedAt  *time.Time             `json:"completed_at,omitempty"`
	KeyID        string                 `json:"-"`
}

type exportJob struct {
	mu     sync.Mutex
	snap   ExportJobSnapshot
	cancel context.CancelFunc
	doneCh chan struct{}
}

func (j *exportJob) snapshot() ExportJobSnapshot {
	j.mu.Lock()
	defer j.mu.Unlock()
	cp := j.snap
	if len(j.snap.Parts) > 0 {
		cp.Parts = append([]export.CommittedPart(nil), j.snap.Parts...)
	}
	if len(j.snap.StringFields) > 0 {
		cp.StringFields = append([]string(nil), j.snap.StringFields...)
	}
	if len(j.snap.Warnings) > 0 {
		cp.Warnings = append([]string(nil), j.snap.Warnings...)
	}
	return cp
}

func newExportJobID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "exp_" + hex.EncodeToString(b[:])
}

func (s *Server) effectiveExportGuard() export.PolicyGuard {
	if s.exportPolicyGuard != nil {
		return s.exportPolicyGuard
	}
	return export.NewDefaultPolicyGuard(s.exportCfg.AllowedS3Buckets, s.exportCfg.AllowedLocalPaths)
}

func (s *Server) openExportS3Store(ctx context.Context, bucket, endpoint, region string, forcePathStyle, anonymous bool) (objstore.Store, bool, error) {
	if s.exportS3Factory != nil {
		st, err := s.exportS3Factory(ctx, bucket, endpoint, region, forcePathStyle, anonymous)
		return st, false, err
	}
	base := s.storageCfg.EffectiveObjectStore()
	if endpoint == "" {
		endpoint = base.Endpoint
	}
	if region == "" {
		region = base.Region
	}
	if !forcePathStyle {
		forcePathStyle = base.ForcePathStyle
	}
	st, err := s3.New(ctx, s3.Config{
		Bucket:          bucket,
		Endpoint:        endpoint,
		Region:          region,
		ForcePathStyle:  forcePathStyle,
		Anonymous:       anonymous,
		AllowAnonymous:  anonymous,
		AccessKeyID:     base.AccessKeyID,
		SecretAccessKey: base.SecretAccessKey,
	})
	return st, true, err
}

func parseExportMaxFileSize(raw json.RawMessage) (int64, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return 0, nil
	}
	if strings.HasPrefix(trimmed, `"`) {
		var str string
		if err := json.Unmarshal(raw, &str); err != nil {
			return 0, fmt.Errorf("%w: invalid max_file_size %s", export.ErrInvalidSpec, trimmed)
		}
		return export.ParseByteSize(str)
	}
	n, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%w: invalid max_file_size %s", export.ErrInvalidSpec, trimmed)
	}
	return n, nil
}

func (s *Server) handleCreateExport(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeQuery, auth.ScopeAdmin) {
		return
	}
	var req ExportRequest
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		respondError(w, ErrCodeInvalidJSON, http.StatusBadRequest, fmt.Sprintf("invalid export request body: %v", err))
		return
	}
	src := strings.TrimSpace(req.Query)
	if src == "" {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "query is required")
		return
	}
	if !s.checkQueryLength(w, src) {
		return
	}
	format, err := export.NormalizeFormat(req.Format)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	comp := req.Compression
	if strings.TrimSpace(comp) == "" && format == export.FormatNDJSON {
		comp = export.CompressionUncompressed
	}
	comp, err = export.NormalizeCompression(comp)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	if format == export.FormatNDJSON && comp == export.CompressionSnappy {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "ndjson export supports uncompressed or zstd compression")
		return
	}
	maxFileSize, err := parseExportMaxFileSize(req.MaxFileSize)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	if req.RowGroupRows < 0 || req.MaxOpenWriters < 0 {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "row_group_rows and max_open_writers must be non-negative")
		return
	}

	var principal auth.KeyInfo
	if key := auth.KeyInfoFromContext(r.Context()); key != nil {
		principal = *key
	}
	resolved, err := s.effectiveExportGuard().AuthorizeDestination(r.Context(), principal, req.Destination)
	if err != nil {
		s.respondExportError(w, err)
		return
	}
	if resolved.SingleFile && len(req.PartitionBy) > 0 {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "partition_by requires a directory or S3 prefix destination")
		return
	}

	dialect, err := parseDialect(req.Lang, query.DialectPPL)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	qReq := QueryRequest{
		Q:        src,
		Lang:     req.Lang,
		From:     req.From,
		To:       req.To,
		Restrict: req.Restrict,
	}
	cq, ok := s.compileQueryWithOptions(w, r, src, qReq, query.Options{
		Dialect:   dialect,
		Unordered: true,
	})
	if !ok {
		return
	}
	// If the query itself ends with `into`, unwrap its input plan so the REST
	// endpoint parameters remain authoritative.
	if expNode, isExp := cq.c.Plan.Root.(*ir.Export); isExp {
		cp := *cq.c
		cp.Plan = cq.c.Plan.WithRoot(expNode.Input)
		cq.c = &cp
	}

	writeManifest := !resolved.SingleFile
	if req.WriteSuccessManifest != nil {
		writeManifest = *req.WriteSuccessManifest
	}

	// Acquire a concurrent export slot (non-blocking).
	select {
	case s.exportSem <- struct{}{}:
	default:
		respondError(w, ErrCodeTooManyRequests, http.StatusTooManyRequests, export.ErrTooManyJobs.Error())
		return
	}

	jobID := newExportJobID()
	now := time.Now().UTC()
	jobCtx, cancel := context.WithCancel(context.Background())
	if p := auth.PrincipalFromContext(r.Context()); p != nil {
		jobCtx = auth.WithPrincipal(jobCtx, p)
	}
	if key := auth.KeyInfoFromContext(r.Context()); key != nil {
		jobCtx = auth.WithKeyInfo(jobCtx, key)
	}
	if s.exportCfg.MaxMemoryBytes > 0 {
		var budget *mem.Budget
		if s.rootPool != nil {
			budget = mem.NewBudgetWithPool(s.exportCfg.MaxMemoryBytes.Int64(), s.rootPool.Query, cancel)
		} else {
			budget = mem.NewBudget(s.exportCfg.MaxMemoryBytes.Int64(), cancel)
		}
		jobCtx = mem.WithBudget(jobCtx, budget)
	}

	job := &exportJob{
		snap: ExportJobSnapshot{
			JobID:       jobID,
			Status:      ExportStatusRunning,
			Destination: resolved.RawURI,
			Format:      format,
			Compression: comp,
			CreatedAt:   now,
			StartedAt:   now,
			KeyID:       principal.ID,
		},
		cancel: cancel,
		doneCh: make(chan struct{}),
	}

	s.registerExportJob(job)

	spec := exportExecSpec{
		resolved:             resolved,
		format:               format,
		compression:          comp,
		partitionBy:          req.PartitionBy,
		maxFileSize:          maxFileSize,
		rowGroupRows:         req.RowGroupRows,
		bloomColumns:         req.BloomColumns,
		maxOpenWriters:       req.MaxOpenWriters,
		writeSuccessManifest: writeManifest,
		endpoint:             req.Endpoint,
		region:               req.Region,
		forcePathStyle:       req.ForcePathStyle,
		anonymous:            req.Anonymous,
	}

	s.exportJobsWG.Add(1)
	go func() {
		defer s.exportJobsWG.Done()
		defer func() { <-s.exportSem }()
		defer close(job.doneCh)
		defer cancel()

		res, runErr := s.runExportExecution(jobCtx, cq, spec)
		doneAt := time.Now().UTC()
		job.mu.Lock()
		defer job.mu.Unlock()
		job.snap.CompletedAt = &doneAt
		if runErr != nil {
			if errors.Is(runErr, context.Canceled) || job.snap.Status == ExportStatusCanceling {
				job.snap.Status = ExportStatusCanceled
			} else {
				job.snap.Status = ExportStatusError
			}
			job.snap.Error = runErr.Error()
			return
		}
		job.snap.Status = ExportStatusDone
		job.snap.Rows = res.Rows
		job.snap.Bytes = res.Bytes
		job.snap.Files = len(res.Parts)
		job.snap.Parts = res.Parts
		job.snap.ManifestPath = res.ManifestPath
		job.snap.StringFields = res.StringFields
		job.snap.Warnings = res.Warnings
	}()

	respondData(w, http.StatusAccepted, job.snapshot())
}

func (s *Server) handleGetExport(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeQuery, auth.ScopeAdmin) {
		return
	}
	id, ok := requirePathValue(r, w, "id")
	if !ok {
		return
	}
	job, found := s.lookupExportJob(id)
	if !found {
		respondError(w, ErrCodeNotFound, http.StatusNotFound, "export job not found")
		return
	}
	snap := job.snapshot()
	if !s.canReadJob(r, snap.KeyID) {
		respondError(w, ErrCodeForbidden, http.StatusForbidden, "cannot access another key's export job")
		return
	}
	respondData(w, http.StatusOK, snap)
}

func (s *Server) handleCancelExport(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeQuery, auth.ScopeAdmin) {
		return
	}
	id, ok := requirePathValue(r, w, "id")
	if !ok {
		return
	}
	job, found := s.lookupExportJob(id)
	if !found {
		respondError(w, ErrCodeNotFound, http.StatusNotFound, "export job not found")
		return
	}
	snap := job.snapshot()
	if !s.canCancelJob(r, snap.KeyID) {
		respondError(w, ErrCodeForbidden, http.StatusForbidden, "cannot cancel another key's export job")
		return
	}

	job.mu.Lock()
	if job.snap.Status == ExportStatusRunning {
		job.snap.Status = ExportStatusCanceling
	}
	job.mu.Unlock()
	job.cancel()

	timer := time.NewTimer(exportCancelWaitWindow)
	defer timer.Stop()
	select {
	case <-job.doneCh:
	case <-timer.C:
	}
	respondData(w, http.StatusOK, job.snapshot())
}

type exportExecSpec struct {
	resolved             export.ResolvedDestination
	format               string
	compression          string
	partitionBy          []string
	maxFileSize          int64
	rowGroupRows         int64
	bloomColumns         []string
	maxOpenWriters       int
	writeSuccessManifest bool
	endpoint             string
	region               string
	forcePathStyle       bool
	anonymous            bool
}

func (s *Server) executeInlineExport(w http.ResponseWriter, r *http.Request, cq *compiledQuery, expNode *ir.Export) {
	var principal auth.KeyInfo
	if key := auth.KeyInfoFromContext(r.Context()); key != nil {
		principal = *key
	}
	resolved, err := s.effectiveExportGuard().AuthorizeDestination(r.Context(), principal, expNode.Destination)
	if err != nil {
		s.respondExportError(w, err)
		return
	}

	format, err := export.NormalizeFormat(expNode.Format)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	comp := expNode.Compression
	if comp == "" && format == export.FormatNDJSON {
		comp = export.CompressionUncompressed
	}
	comp, err = export.NormalizeCompression(comp)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}

	cp := *cq.c
	cp.Plan = cq.c.Plan.WithRoot(expNode.Input)
	inputCQ := *cq
	inputCQ.c = &cp

	start := time.Now()
	res, err := s.runExportExecution(r.Context(), &inputCQ, exportExecSpec{
		resolved:             resolved,
		format:               format,
		compression:          comp,
		partitionBy:          expNode.PartitionBy,
		maxFileSize:          expNode.MaxFileSize,
		rowGroupRows:         expNode.RowGroupRows,
		bloomColumns:         expNode.BloomColumns,
		maxOpenWriters:       expNode.MaxOpenWriters,
		writeSuccessManifest: expNode.WriteSuccessManifest && !resolved.SingleFile,
	})
	if err != nil {
		if errors.Is(err, export.ErrForbidden) || errors.Is(err, export.ErrInvalidSpec) {
			s.respondExportError(w, err)
			return
		}
		respondQueryFailure(w, err, cq.c.PolicyID != [32]byte{})
		return
	}

	respondData(w, http.StatusOK, map[string]any{
		"type":    string(ResultTypeAggregate),
		"columns": []string{"destination", "format", "compression", "rows", "bytes", "files", "manifest"},
		"rows": [][]any{{
			res.Destination,
			res.Format,
			res.Compression,
			res.Rows,
			res.Bytes,
			len(res.Parts),
			res.ManifestPath,
		}},
		"total_rows": 1,
		"has_more":   false,
	}, WithTook(time.Since(start)), WithRows(1), WithWarnings(res.Warnings))
}

func (s *Server) runExportExecution(ctx context.Context, cq *compiledQuery, spec exportExecSpec) (export.Result, error) {
	sink, cleanup, err := s.openExportSink(ctx, spec)
	if err != nil {
		return export.Result{}, err
	}
	defer cleanup()

	var (
		pqExp     *pqexport.Exporter
		ndjsonExp *export.NDJSONExporter
	)
	switch spec.format {
	case export.FormatParquet:
		pqExp, err = pqexport.NewExporter(sink, pqexport.Options{
			Destination:          spec.resolved.RawURI,
			Compression:          spec.compression,
			PartitionBy:          spec.partitionBy,
			MaxFileSize:          spec.maxFileSize,
			RowGroupRows:         spec.rowGroupRows,
			BloomColumns:         spec.bloomColumns,
			MaxOpenWriters:       spec.maxOpenWriters,
			WriteSuccessManifest: spec.writeSuccessManifest,
			SingleFile:           spec.resolved.SingleFile,
		})
		if err != nil {
			return export.Result{}, err
		}
		pqExp.LockInitialSchema(cq.c.Plan.Schema())
	case export.FormatNDJSON:
		ndjsonExp, err = export.NewNDJSONExporter(sink, export.NDJSONOptions{
			Destination:          spec.resolved.RawURI,
			Compression:          spec.compression,
			MaxFileSize:          spec.maxFileSize,
			WriteSuccessManifest: spec.writeSuccessManifest,
			SingleFile:           spec.resolved.SingleFile,
		})
		if err != nil {
			return export.Result{}, err
		}
	default:
		return export.Result{}, fmt.Errorf("%w: unsupported format %q", export.ErrInvalidSpec, spec.format)
	}

	opts := cq.opts
	opts.Class = database.ClassBackground
	meta, streamErr := s.db.QueryStreamParallel(ctx, cq.c, opts, func(workerID int, batch *exec.Result, schema ir.Schema) error {
		if pqExp != nil {
			return pqExp.ConsumeBatch(ctx, workerID, batch, schema)
		}
		return ndjsonExp.ConsumeBatch(ctx, workerID, batch, schema)
	})
	if streamErr != nil {
		if pqExp != nil {
			_ = pqExp.Abort(ctx)
		} else {
			_ = ndjsonExp.Abort(ctx)
		}
		return export.Result{}, streamErr
	}

	var res export.Result
	if pqExp != nil {
		res, err = pqExp.Finish(ctx, cq.c.Plan.Schema())
	} else {
		res, err = ndjsonExp.Finish(ctx)
	}
	if err != nil {
		if pqExp != nil {
			_ = pqExp.Abort(ctx)
		} else {
			_ = ndjsonExp.Abort(ctx)
		}
		return export.Result{}, err
	}
	res.Warnings = meta.Warnings
	return res, nil
}

func (s *Server) openExportSink(ctx context.Context, spec exportExecSpec) (export.Sink, func(), error) {
	switch spec.resolved.Scheme {
	case export.SchemeLocal:
		var (
			sink *export.LocalFileSink
			err  error
		)
		if spec.resolved.SingleFile {
			sink, err = export.NewLocalFileSink(spec.resolved.LocalPath)
		} else {
			sink, err = export.NewLocalDirSink(spec.resolved.LocalPath)
		}
		if err != nil {
			return nil, func() {}, err
		}
		return sink, func() {}, nil
	case export.SchemeS3:
		st, owns, err := s.openExportS3Store(ctx, spec.resolved.Bucket, spec.endpoint, spec.region, spec.forcePathStyle, spec.anonymous)
		if err != nil {
			return nil, func() {}, err
		}
		cleanup := func() {
			if owns && st != nil {
				_ = st.Close()
			}
		}
		ct := "application/vnd.apache.parquet"
		if spec.format == export.FormatNDJSON {
			ct = "application/x-ndjson"
		}
		sink, err := export.NewS3MultipartSink(export.S3SinkOptions{
			Store:        st,
			Prefix:       spec.resolved.Prefix,
			SingleObject: spec.resolved.SingleFile,
			Budget:       mem.BudgetFrom(ctx),
			ContentType:  ct,
		})
		if err != nil {
			cleanup()
			return nil, func() {}, err
		}
		return sink, cleanup, nil
	default:
		return nil, func() {}, fmt.Errorf("%w: unsupported destination scheme %q", export.ErrForbidden, spec.resolved.Scheme)
	}
}

func (s *Server) respondExportError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, export.ErrForbidden):
		respondError(w, ErrCodeForbidden, http.StatusForbidden, err.Error())
	case errors.Is(err, export.ErrInvalidSpec):
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
	case errors.Is(err, export.ErrTooManyJobs):
		respondError(w, ErrCodeTooManyRequests, http.StatusTooManyRequests, err.Error())
	case errors.Is(err, export.ErrNotFound):
		respondError(w, ErrCodeNotFound, http.StatusNotFound, err.Error())
	default:
		respondError(w, ErrCodeInternalError, http.StatusInternalServerError, err.Error())
	}
}

func (s *Server) registerExportJob(job *exportJob) {
	s.exportJobsMu.Lock()
	defer s.exportJobsMu.Unlock()
	if s.exportJobs == nil {
		s.exportJobs = make(map[string]*exportJob)
	}
	// Evict expired finished jobs.
	ttl := s.exportCfg.JobTTL.Duration()
	if ttl <= 0 {
		ttl = defaultExportJobTTL
	}
	cutoff := time.Now().Add(-ttl)
	for id, j := range s.exportJobs {
		j.mu.Lock()
		done := j.snap.CompletedAt != nil && j.snap.CompletedAt.Before(cutoff)
		j.mu.Unlock()
		if done {
			delete(s.exportJobs, id)
		}
	}
	if len(s.exportJobs) >= maxRetainedExportJobs {
		var oldestID string
		var oldestTime time.Time
		for id, j := range s.exportJobs {
			j.mu.Lock()
			if j.snap.CompletedAt != nil && (oldestID == "" || j.snap.CompletedAt.Before(oldestTime)) {
				oldestID = id
				oldestTime = *j.snap.CompletedAt
			}
			j.mu.Unlock()
		}
		if oldestID != "" {
			delete(s.exportJobs, oldestID)
		}
	}
	s.exportJobs[job.snap.JobID] = job
}

func (s *Server) lookupExportJob(id string) (*exportJob, bool) {
	s.exportJobsMu.RLock()
	defer s.exportJobsMu.RUnlock()
	job, ok := s.exportJobs[id]
	return job, ok
}

func (s *Server) cancelExportJobs() {
	s.exportJobsMu.RLock()
	jobs := make([]*exportJob, 0, len(s.exportJobs))
	for _, j := range s.exportJobs {
		jobs = append(jobs, j)
	}
	s.exportJobsMu.RUnlock()
	for _, j := range jobs {
		j.cancel()
	}
	s.exportJobsWG.Wait()
}
