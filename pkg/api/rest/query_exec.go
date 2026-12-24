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
	"github.com/lynxbase/lynxdb/pkg/load"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/ppl"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/timerange"
)

// compiledQuery is a query ready to run with the time range of its request.
type compiledQuery struct {
	src  string
	c    *query.Compiled
	opts database.QueryOptions
}

// compileQuery compiles src and parses the from and to of its request; it
// writes the error response and reports false when either fails.
func compileQuery(w http.ResponseWriter, r *http.Request, src string, req QueryRequest) (*compiledQuery, bool) {
	p := requestPolicy(r)
	if req.Restrict != nil {
		var err error
		p, err = narrowPolicy(p, req.Restrict)
		if err != nil {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
			return nil, false
		}
	}
	c, err := p.Compile(src)
	if err != nil {
		if _, ok := ppl.AsError(err); ok {
			respondQueryFailure(w, err, p.Active())
		} else {
			respondError(w, ErrCodePlanningError, http.StatusBadRequest, err.Error())
		}
		return nil, false
	}
	principal := auth.PrincipalFromContext(r.Context())
	if principal != nil {
		if denied, ok := checkPlanReadAccess(principal, c.Logical.Root, database.DefaultSource); !ok {
			respondError(w, ErrCodeForbidden, http.StatusForbidden,
				"this key may not read the index "+denied)
			return nil, false
		}
	}
	opts, err := queryTimeRange(req.effectiveFrom(), req.effectiveTo())
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return nil, false
	}

	opts.Timeout = time.Duration(req.Timeout)
	opts.NoCache = req.NoCache
	if req.Wait != nil && *req.Wait <= 0 {
		opts.Class = database.ClassBackground
	}
	if DetectResultType(c.Plan) == ResultTypeAggregate {
		opts.Weight = 2
	} else {
		opts.Weight = 1
	}
	if principal != nil {
		opts.KeyID = principal.ID
		if principal.HasReadRestriction() {
			opts.AllowIndex = principal.CanReadIndexFunc()
		}
	}
	return &compiledQuery{src: src, c: c, opts: opts}, true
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
	now := time.Now()
	tr, err := timerange.ParseOptionalRange(from, to, now)
	if err != nil || tr == nil {
		return database.QueryOptions{Now: now}, err
	}

	return database.QueryOptions{From: tr.Earliest, To: tr.Latest, Now: now}, nil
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
	job, err := s.db.Submit(cq.c, cq.src, cq.opts)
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

// pplErrorCodes maps PPL compile error kinds to API error codes.
var pplErrorCodes = map[ppl.ErrorKind]ErrorCode{
	ppl.ErrSyntax:              ErrCodeSyntaxError,
	ppl.ErrSemantic:            ErrCodeSemanticError,
	ppl.ErrType:                ErrCodeTypeError,
	ppl.ErrUnsupportedCommand:  ErrCodeUnsupportedCommand,
	ppl.ErrUnsupportedFunction: ErrCodeUnsupportedFunction,
	ppl.ErrUnsupportedFeature:  ErrCodeUnsupportedFeature,
}

// queryErrorCode returns the API code and HTTP status of an error that a
// query compiled or ran into.
func queryErrorCode(err error) (ErrorCode, int) {
	if pe, ok := ppl.AsError(err); ok {
		code := pplErrorCodes[pe.Kind]
		switch pe.Kind {
		case ppl.ErrUnsupportedCommand, ppl.ErrUnsupportedFunction, ppl.ErrUnsupportedFeature:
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
		errors.Is(err, lakecatalog.ErrTableNotFound), errors.Is(err, lakecatalog.ErrSnapshotNotFound):
		return ErrCodeNotFound, http.StatusNotFound
	case errors.Is(err, load.ErrForbidden):
		return ErrCodeForbidden, http.StatusForbidden
	case errors.Is(err, load.ErrNoMatch), errors.Is(err, load.ErrInvalidSpec),
		errors.Is(err, lake.ErrInvalidTable), errors.Is(err, lake.ErrUnsupportedFormat):
		return ErrCodeValidationError, http.StatusBadRequest
	}

	return ErrCodeExecutionError, http.StatusInternalServerError
}

// respondQueryFailure writes the error response for an error a query
// compiled or ran into.
func respondQueryFailure(w http.ResponseWriter, err error, restricted bool) {
	if pe, ok := ppl.AsError(err); ok {
		respondCompileError(w, pe)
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

// respondCompileError writes a PPL compile error with its kind, position,
// expected tokens and hint; unsupported features answer 422, the others 400.
func respondCompileError(w http.ResponseWriter, pe *ppl.Error) {
	code, status := queryErrorCode(pe)
	limits.SetErrorReason(w, string(code))
	errObj := map[string]interface{}{
		"code":    string(code),
		"message": pe.Error(),
	}
	if pe.Pos.Line > 0 {
		errObj["position"] = map[string]interface{}{"line": pe.Pos.Line, "column": pe.Pos.Col}
	}
	if len(pe.Expected) > 0 {
		errObj["expected"] = pe.Expected
	}
	if pe.Hint != "" {
		errObj["suggestion"] = pe.Hint
	}
	respondJSON(w, status, map[string]interface{}{"error": errObj})
}
