package rest

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/engine/physical"
	"github.com/lynxbase/lynxdb/pkg/ingest/limits"
	"github.com/lynxbase/lynxdb/pkg/lake"
	lakecatalog "github.com/lynxbase/lynxdb/pkg/lake/catalog"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/load"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/ppl"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/sql"
	"github.com/lynxbase/lynxdb/pkg/timerange"
)

// compiledQuery is a query ready to run with the time range of its request.
type compiledQuery struct {
	policy query.Policy
	c      *query.Compiled
	opts   database.QueryOptions
}

// compileQuery compiles src as PPL and parses the from and to of its request;
// it writes the error response and reports false when either fails.
func compileQuery(w http.ResponseWriter, r *http.Request, src string, req QueryRequest) (*compiledQuery, bool) {
	return ((*Server)(nil)).compileQueryWithDialect(w, r, src, req, query.DialectPPL)
}

// compileQueryWithDialect compiles src with dialect and parses the from and to
// of its request; it writes the error response and reports false when either fails.
func (s *Server) compileQueryWithDialect(w http.ResponseWriter, r *http.Request, src string, req QueryRequest, dialect query.Dialect) (*compiledQuery, bool) {
	return s.compileQueryWithOptions(w, r, src, req, query.Options{Dialect: dialect})
}

func (s *Server) compileQueryWithOptions(w http.ResponseWriter, r *http.Request, src string, req QueryRequest, compileOpts query.Options) (*compiledQuery, bool) {
	p := requestPolicy(r)
	if req.Restrict != nil {
		var err error
		p, err = narrowPolicy(p, req.Restrict)
		if err != nil {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
			return nil, false
		}
	}
	c, err := p.CompileWith(src, compileOpts)
	if err != nil {
		var ce query.CompileError
		if errors.As(err, &ce) {
			respondQueryFailure(w, err, p.Active())
		} else {
			respondError(w, ErrCodePlanningError, http.StatusBadRequest, err.Error())
		}
		return nil, false
	}
	if c.SystemFlushLogs && s != nil && !s.requireScope(w, r, auth.ScopeAdmin) {
		return nil, false
	}
	if c.LakeIndexerOp != nil && c.LakeIndexerOp.IsMutation() && s != nil && !s.requireScope(w, r, auth.ScopeAdmin) {
		return nil, false
	}
	principal := auth.PrincipalFromContext(r.Context())
	if principal != nil {
		if denied, ok := s.checkPlanReadAccess(principal, c.Logical.Root, database.DefaultSource); !ok {
			respondError(w, ErrCodeForbidden, http.StatusForbidden,
				"this key may not read the index "+denied)
			return nil, false
		}
	}
	cq := &compiledQuery{c: c, policy: p}
	if err := queryTimeRangeInto(&cq.opts, req.effectiveFrom(), req.effectiveTo()); err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return nil, false
	}

	cq.opts.Timeout = time.Duration(req.Timeout)
	cq.opts.NoCache = req.NoCache
	if req.Wait != nil && *req.Wait <= 0 {
		cq.opts.Class = database.ClassBackground
	}
	if DetectResultType(c.Plan) == ResultTypeAggregate {
		cq.opts.Weight = 2
	} else {
		cq.opts.Weight = 1
	}
	if principal != nil {
		cq.opts.Principal = principal
		cq.opts.KeyID = principal.ID
		if principal.HasReadRestriction() {
			cq.opts.AllowIndex = principal.CanReadIndexFunc()
		}
	}
	return cq, true
}

func applyTenantQuota(opts *database.QueryOptions, q auth.TenantQuota) {
	if q.MaxQueryMemoryBytes > 0 && (opts.MaxMemory <= 0 || q.MaxQueryMemoryBytes < opts.MaxMemory) {
		opts.MaxMemory = q.MaxQueryMemoryBytes
	}
	if q.MaxQueryTimeout > 0 && (opts.Timeout <= 0 || q.MaxQueryTimeout < opts.Timeout) {
		opts.Timeout = q.MaxQueryTimeout
	}
}

// queryTimeRange parses the from and to of a request into query options.
func queryTimeRange(from, to string) (database.QueryOptions, error) {
	var opts database.QueryOptions
	err := queryTimeRangeInto(&opts, from, to)
	return opts, err
}

func queryTimeRangeInto(dst *database.QueryOptions, from, to string) error {
	now := time.Now()
	dst.Now = now
	if from == "" && to == "" {
		return nil
	}
	tr, err := timerange.ParseOptionalRange(from, to, now)
	if err != nil || tr == nil {
		return err
	}
	dst.From = tr.Earliest
	dst.To = tr.Latest

	return nil
}

// submit starts a query as a job, holds releaseQuota until completion, records
// metrics, charges S3 scan quota, and emits an audit event when configured.
func (s *Server) submit(cq *compiledQuery, principal *auth.Principal, releaseQuota func(), req *http.Request) (*database.Job, error) {
	if (s.remoteStorageActive() || s.quotaEnforcer != nil || s.auditSink != nil) && cq.opts.IOStats == nil {
		cq.opts.IOStats = &objstore.IOStats{}
	}
	if s.beforeQuery != nil {
		s.beforeQuery(cq.c)
	}
	if s.beforeSubmit != nil {
		s.beforeSubmit(cq)
	}
	job, err := s.db.Submit(cq.c, cq.c.Source, cq.opts)
	if err != nil {
		if releaseQuota != nil {
			releaseQuota()
		}
		return nil, err
	}
	rt := DetectResultType(cq.c.Plan)
	reqID := ""
	if req != nil {
		reqID = req.Header.Get("X-Request-ID")
	}
	go func() {
		if releaseQuota != nil {
			defer releaseQuota()
		}
		elapsed, err := job.Wait()
		if !errors.Is(err, database.ErrTooManyQueries) {
			s.recordQuery(string(rt), elapsed, err)
		}
		ioSt := job.IOStats()
		s.chargeScanQuota(context.Background(), principal, ioSt)
		if s.auditSink != nil {
			st := job.Status()
			var s3Bytes int64
			if ioSt != nil {
				s3Bytes = ioSt.Snapshot().S3BytesFetched
			}
			ev := auth.AuditEvent{
				Timestamp:    time.Now().UTC(),
				RequestID:    reqID,
				QueryID:      job.ID,
				Action:       "query.run",
				PolicyID:     cq.c.PolicyID,
				Resource:     "/api/v1/query",
				StatusCode:   http.StatusOK,
				Duration:     elapsed,
				RowsReturned: int64(st.Rows),
				S3BytesRead:  s3Bytes,
			}
			if principal != nil {
				ev.PrincipalID = principal.ID
				ev.TenantID = principal.TenantID
			}
			if err != nil {
				code, status := queryErrorCode(err)
				ev.StatusCode = status
				ev.ErrorCode = string(code)
			}
			s.auditSink.Emit(context.Background(), ev)
		}
	}()

	return job, nil
}

func (s *Server) runQuery(ctx context.Context, c *query.Compiled, opts database.QueryOptions) (*columnar.Result, error) {
	start := time.Now()
	if s.remoteStorageActive() && opts.IOStats == nil {
		opts.IOStats = &objstore.IOStats{}
	}
	if s.beforeQuery != nil {
		s.beforeQuery(c)
	}
	res, err := s.db.Query(ctx, c, opts)
	if !errors.Is(err, database.ErrTimeRangeTooWide) {
		s.recordQuery(string(DetectResultType(c.Plan)), time.Since(start), err)
	}
	return res, err
}

func (s *Server) recordQuery(rt string, elapsed time.Duration, err error) {
	var code ErrorCode
	var timeout *database.TimeoutError
	// A caller going away is not an execution failure.
	if err != nil && !errors.Is(err, context.Canceled) && (!errors.Is(err, context.DeadlineExceeded) || errors.As(err, &timeout)) {
		code, _ = queryErrorCode(err)
	}
	s.promMetrics.RecordQuery(rt, elapsed, string(code))
}

// compileErrorCodes maps query.CompileError kinds (shared by PPL and SQL) to
// API error codes.
var compileErrorCodes = map[string]ErrorCode{
	"syntax":               ErrCodeSyntaxError,
	"semantic":             ErrCodeSemanticError,
	"type":                 ErrCodeTypeError,
	"unsupported_command":  ErrCodeUnsupportedCommand,
	"unsupported_function": ErrCodeUnsupportedFunction,
	"unsupported_feature":  ErrCodeUnsupportedFeature,
}

type compileErrorInfo struct {
	kind       string
	message    string
	shortMsg   string
	line       int
	col        int
	offset     int
	end        int
	expected   []string
	suggestion string
}

func extractCompileError(err error) (compileErrorInfo, bool) {
	var ce query.CompileError
	if !errors.As(err, &ce) {
		return compileErrorInfo{}, false
	}
	start, end := ce.Span()
	info := compileErrorInfo{
		kind:       ce.ErrorKind(),
		message:    ce.Error(),
		shortMsg:   ce.Error(),
		offset:     start,
		end:        end,
		suggestion: ce.Suggestion(),
	}
	if pe, ok := ppl.AsError(err); ok {
		info.line = pe.Pos.Line
		info.col = pe.Pos.Col
		info.shortMsg = pe.Msg
		info.expected = pe.Expected
	} else if se, ok := sql.AsError(err); ok {
		info.line = se.Pos.Line
		info.col = se.Pos.Col
		info.shortMsg = se.Msg
		info.expected = se.Expected
	}
	return info, true
}

// queryErrorCode returns the API code and HTTP status of an error that a
// query compiled or ran into.
func queryErrorCode(err error) (ErrorCode, int) {
	var ce query.CompileError
	if errors.As(err, &ce) {
		kind := ce.ErrorKind()
		code, ok := compileErrorCodes[kind]
		if !ok {
			code = ErrCodePlanningError
		}
		switch kind {
		case "unsupported_command", "unsupported_function", "unsupported_feature":
			return code, http.StatusUnprocessableEntity
		}
		return code, http.StatusBadRequest
	}
	var ue *physical.UnsupportedError
	var me *mem.LimitError
	var internal *database.QueryInternalError
	switch {
	case errors.As(err, &internal):
		return ErrCodeQueryInternalError, http.StatusInternalServerError
	case errors.Is(err, context.DeadlineExceeded):
		return ErrCodeQueryTimeout, http.StatusUnprocessableEntity
	case errors.As(err, &me):
		return ErrCodeQueryMemoryLimit, http.StatusUnprocessableEntity
	case errors.Is(err, spill.ErrSpillDiskFull):
		return ErrCodeSpillDiskFull, http.StatusUnprocessableEntity
	case errors.As(err, &ue):
		return ErrCodeUnsupportedFeature, http.StatusUnprocessableEntity
	case errors.Is(err, database.ErrTooManyQueries):
		return ErrCodeTooManyRequests, http.StatusTooManyRequests
	case errors.Is(err, database.ErrTimeRangeTooWide):
		return ErrCodeTimeRangeTooWide, http.StatusBadRequest
	case errors.Is(err, colstore.ErrS3Unavailable), errors.Is(err, objstore.ErrUnavailable):
		return ErrCodeS3Unavailable, http.StatusServiceUnavailable
	case errors.Is(err, columnar.ErrIndexUnavailable):
		return ErrCodeIndexUnavailable, http.StatusServiceUnavailable
	case errors.Is(err, columnar.ErrNoIndex), errors.Is(err, lake.ErrTableNotFound),
		errors.Is(err, lakecatalog.ErrTableNotFound), errors.Is(err, lakecatalog.ErrSnapshotNotFound),
		errors.Is(err, indexer.ErrIndexerNotFound):
		return ErrCodeNotFound, http.StatusNotFound
	case errors.Is(err, indexer.ErrIndexerExists), errors.Is(err, indexer.ErrIndexerReadOnly):
		return ErrCodeConflict, http.StatusConflict
	case errors.Is(err, database.ErrLakeIndexerUnavailable):
		return ErrCodeStartingUp, http.StatusServiceUnavailable
	case errors.Is(err, load.ErrForbidden), errors.Is(err, database.ErrSystemFlushForbidden),
		errors.Is(err, database.ErrLakeIndexerForbidden):
		return ErrCodeForbidden, http.StatusForbidden
	case errors.Is(err, load.ErrNoMatch), errors.Is(err, load.ErrInvalidSpec),
		errors.Is(err, lake.ErrInvalidTable), errors.Is(err, lake.ErrUnsupportedFormat),
		errors.Is(err, indexer.ErrInvalidIndexer):
		return ErrCodeValidationError, http.StatusBadRequest
	}

	return ErrCodeExecutionError, http.StatusInternalServerError
}

// respondQueryFailure writes the error response for an error a query
// compiled or ran into.
func respondQueryFailure(w http.ResponseWriter, err error, restricted bool) {
	if info, ok := extractCompileError(err); ok {
		respondCompileError(w, err, info)
		return
	}
	code, status := queryErrorCode(err)
	if internal, ok := errors.AsType[*database.QueryInternalError](err); ok {
		w.Header().Set("X-Query-ID", internal.QueryID)
	}
	if code == ErrCodeTooManyRequests {
		retryAfter := 1
		if ae, ok := errors.AsType[*database.AdmissionError](err); ok && ae.RetryAfter > 0 {
			retryAfter = ae.RetryAfter
		}
		w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
	}
	respondError(w, code, status, queryErrorMessage(code, err, restricted))
}

// Storage errors can include raw column names, values and block locations.
// A restricted caller can only see diagnostics with a known public format.
func queryErrorMessage(code ErrorCode, err error, restricted bool) string {
	if internal, ok := errors.AsType[*database.QueryInternalError](err); ok {
		return internal.Error()
	}
	if restricted {
		switch code {
		case ErrCodeQueryTimeout:
			return "restricted query timed out"
		case ErrCodeExecutionError:
			return "restricted query execution failed"
		case ErrCodeQueryMemoryLimit:
			if me, ok := errors.AsType[*mem.LimitError](err); ok && me.Total {
				return "restricted query exceeded query.max_total_memory"
			}
			return "restricted query exceeded query.max_memory"
		case ErrCodeSpillDiskFull:
			return "restricted query exceeded storage.max_spill_bytes"
		case ErrCodeTimeRangeTooWide:
			if tre, ok := errors.AsType[*database.TimeRangeError](err); ok && tre.Index != "" {
				cp := *tre
				cp.Index = ""
				return cp.Error()
			}
		}
	}
	return err.Error()
}

// recoverQuery covers compilation and encoding on the HTTP goroutine.
// Execution failures are recorded by the job waiter or direct caller.
func (s *Server) recoverQuery(w http.ResponseWriter) {
	if v := recover(); v != nil {
		err := s.db.QueryPanic(w.Header().Get("X-Query-ID"), v)
		if job, ok := s.db.Job(err.QueryID); !ok || job.FailDelivery(err) {
			s.promMetrics.queryErrorsTotal.WithLabelValues(string(ErrCodeQueryInternalError)).Inc()
		}
		respondQueryFailure(w, err, false)
	}
}

// respondCompileError writes a PPL or SQL compile error with its code,
// position, expected tokens and hint; unsupported features answer 422, the
// others 400.
func respondCompileError(w http.ResponseWriter, err error, info compileErrorInfo) {
	code, status := queryErrorCode(err)
	limits.SetErrorReason(w, string(code))
	errObj := map[string]interface{}{
		"code":    string(code),
		"message": info.message,
	}
	if info.line > 0 || info.end > info.offset {
		pos := map[string]interface{}{
			"offset": info.offset,
			"end":    info.end,
		}
		if info.line > 0 {
			pos["line"] = info.line
			pos["column"] = info.col
		}
		errObj["position"] = pos
	}
	if len(info.expected) > 0 {
		errObj["expected"] = info.expected
	}
	if info.suggestion != "" {
		errObj["suggestion"] = info.suggestion
	}
	respondJSON(w, status, map[string]interface{}{"error": errObj})
}
