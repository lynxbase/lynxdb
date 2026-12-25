package rest

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/lynxbase/lynxdb/pkg/api/apicontracts"
	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/encode"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/query"
)

// ResultType is the shape of the rows a query returns.
type ResultType string

const (
	ResultTypeEvents    ResultType = "events"
	ResultTypeAggregate ResultType = "aggregate"
)

// DetectResultType reports whether a plan returns events or the rows of an
// aggregation.
func DetectResultType(plan *ir.Plan) ResultType {
	if plan == nil || plan.Root == nil {
		return ResultTypeEvents
	}
	for n := plan.Root; ; {
		switch x := n.(type) {
		case *ir.Aggregate, *ir.ChartSeries, *ir.SourceSchema, *ir.Transpose:
			return ResultTypeAggregate
		case *ir.With:
			n = x.Body
		case *ir.Window:
			n = x.Input
		case *ir.Filter, *ir.Project, *ir.RenameColumns, *ir.Compute, *ir.Sort,
			*ir.Limit, *ir.TopN, *ir.Reverse, *ir.Dedup, *ir.FillNull, *ir.Totals:
			n = x.Inputs()[0]
		default:
			return ResultTypeEvents
		}
	}
}

// defaultResultLimit bounds the rows of a job result when the config sets
// no default.
const defaultResultLimit = 1000

func validateQueryFormat(format string) error {
	if format == "" || format == apicontracts.QueryResponseFormatJSON {
		return nil
	}

	return errors.New(apicontracts.UnsupportedQueryFormatMessage(format))
}

// handleQueryGet is the GET variant for simple queries (query params: q, from, to, limit, format, timeout).
func (s *Server) handleQueryGet(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeQuery, auth.ScopeAdmin) {
		return
	}

	q := r.URL.Query().Get("q")
	if q == "" {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "query parameter 'q' is required")

		return
	}
	format := r.URL.Query().Get("format")
	if err := validateQueryFormat(format); err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error(),
			WithSuggestion(apicontracts.QueryFormatSuggestion))

		return
	}
	var exact bool
	if value := r.URL.Query().Get("exact_total"); value != "" {
		var err error
		exact, err = strconv.ParseBool(value)
		if err != nil {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, "exact_total must be a boolean")
			return
		}
	}
	var noCache bool
	if value := r.URL.Query().Get("no_cache"); value != "" {
		var err error
		noCache, err = strconv.ParseBool(value)
		if err != nil {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, "no_cache must be a boolean")
			return
		}
	}
	req := QueryRequest{ExactTotal: exact,
		NoCache: noCache,
		Q:       q,
		Lang:    r.URL.Query().Get("lang"),
		From:    r.URL.Query().Get("from"),
		To:      r.URL.Query().Get("to"),
		Format:  format,
	}
	dialect, err := parseDialect(req.Lang, query.DialectPPL)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	if err := req.Timeout.fromURL(r.URL.Query()); err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	for name, dst := range map[string]*int{"offset": &req.Offset, "limit": &req.Limit} {
		if value := r.URL.Query().Get(name); value != "" {
			n, err := strconv.Atoi(value)
			if err != nil {
				respondError(w, ErrCodeValidationError, http.StatusBadRequest, name+" must be a supported integer")
				return
			}
			*dst = n
		}
	}
	s.executeQueryWithDialect(w, r, req, dialect)
}

// handleQuery is the three-mode query handler (sync/hybrid/async).
func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeQuery, auth.ScopeAdmin) {
		return
	}
	var req QueryRequest
	if !decodeQuery(w, r, &req) {
		return
	}
	if req.Lang == "" {
		req.Lang = r.URL.Query().Get("lang")
	}
	if err := validateQueryFormat(req.Format); err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error(),
			WithSuggestion(apicontracts.QueryFormatSuggestion))

		return
	}
	dialect, err := parseDialect(req.Lang, query.DialectPPL)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	s.executeQueryWithDialect(w, r, req, dialect)
}

// executeQueryWithDialect runs a query compiled with dialect in sync, hybrid,
// or async mode.
func (s *Server) executeQueryWithDialect(w http.ResponseWriter, r *http.Request, req QueryRequest, dialect query.Dialect) {
	defer s.recoverQuery(w)
	src := req.effectiveQuery()
	if src == "" {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "query is required")

		return
	}
	if !s.checkQueryLength(w, src) {
		return
	}
	cq, ok := s.compileQueryWithDialect(w, r, src, req, dialect)
	if !ok {
		return
	}
	queryCfg := s.currentQueryConfig()
	limit := clampLimit(req.Limit, queryCfg)
	if cq.c.Explain {
		respondExplainCommand(w, cq.c)
		return
	}
	if expNode, ok := cq.c.Plan.Root.(*ir.Export); ok {
		s.executeInlineExport(w, r, cq, expNode)
		return
	}

	if limit > 0 && (req.Wait == nil || *req.Wait > 0) {
		offset := max(req.Offset, 0)
		if offset >= math.MaxInt-limit {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, "offset + limit + 1 exceeds the supported range")
			return
		}
		if !req.ExactTotal {
			cq.opts.PageBound = offset + limit
		}
	}

	quota, releaseQuota, admitted := s.admitQueryQuota(w, r)
	if !admitted {
		return
	}
	applyTenantQuota(&cq.opts, quota)

	job, err := s.submit(cq, s.requestPrincipal(r), releaseQuota, r)
	if err != nil {
		respondQueryFailure(w, err, cq.c.PolicyID != [32]byte{})
		return
	}

	w.Header().Set("X-Query-ID", job.ID)
	var wait time.Duration
	switch {
	case req.Wait == nil:
		wait = queryCfg.SyncTimeout
		if wait <= 0 {
			wait = 30 * time.Second
		}
	case *req.Wait > 0:
		wait = time.Duration(*req.Wait * float64(time.Second))
	default:
		writeJobHandle(w, job)
		return
	}

	// If the deadline comes first (including a tie), wait through cleanup
	// so the caller receives the execution error even when the timer runs late.
	if timeout := job.Timeout(); timeout == 0 || wait < timeout {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-job.Done():
		case <-r.Context().Done():
		case <-timer.C:
			if r.Context().Err() == nil && job.Detach() {
				writeJobHandle(w, job)
				return
			}
		}
	}
	select {
	case <-job.Done():
	case <-r.Context().Done():
		job.Cancel()
		s.db.Answered(job)
		return
	}
	res, err := job.Result()
	// The request takes the whole answer, so nothing reads the job later.
	s.db.Answered(job)
	if err != nil {
		respondQueryFailure(w, err, cq.c.PolicyID != [32]byte{})
		return
	}
	st := job.Status()
	meta := []MetaOpt{WithTook(st.Elapsed), WithQueryID(job.ID), WithRowCount(st.Rows, st.RowsPartial), WithWarnings(res.Warnings)}
	if stats, ok := res.Stats(); ok && cq.c.PolicyID == [32]byte{} {
		meta = append(meta, WithStats(stats))
	}
	if ioSt := job.IOStats(); ioSt != nil && !ioSt.Empty() {
		meta = append(meta, WithIOStats(ioSt.Snapshot()))
	}
	b := beginRawResponse()
	b.B = appendResultData(b.B, res, DetectResultType(cq.c.Plan), limit, req.Offset)
	finishRawResponse(w, http.StatusOK, b, meta...)
}

// respondExplainCommand answers a query written with the explain command:
// one row holding the rendered plans.
func respondExplainCommand(w http.ResponseWriter, c *query.Compiled) {
	respondData(w, http.StatusOK, map[string]interface{}{
		"type":       string(ResultTypeAggregate),
		"columns":    []string{"plan"},
		"rows":       [][]interface{}{{query.Explain(c)}},
		"total_rows": 1,
		"has_more":   false,
	}, WithRows(1))
}

// writeJobHandle writes 202 Accepted with the handle of a running job.
func writeJobHandle(w http.ResponseWriter, job *database.Job) {
	st := job.Status()
	respondData(w, http.StatusAccepted, map[string]interface{}{
		"type":     "job",
		"job_id":   job.ID,
		"status":   string(st.State),
		"progress": jobProgress(st),
	}, WithQueryID(job.ID))
}

func jobProgress(st database.JobStatus) map[string]interface{} {
	return map[string]interface{}{
		"status":        string(st.State),
		"elapsed_ms":    st.Elapsed.Milliseconds(),
		"queue_wait_ms": st.QueueWait.Milliseconds(),
	}
}

// clampLimit normalises the requested limit to server defaults; zero leaves
// the rows unbounded.
func clampLimit(limit int, cfg config.QueryConfig) int {
	if limit <= 0 {
		limit = cfg.DefaultResultLimit
	}
	if cfg.MaxResultLimit > 0 && limit > cfg.MaxResultLimit {
		limit = cfg.MaxResultLimit
	}

	return limit
}

// checkQueryLength validates that the query string doesn't exceed the configured
// maximum length. Returns true if the query is within limits. On failure, writes
// a 400 error response and returns false.
func (s *Server) checkQueryLength(w http.ResponseWriter, q string) bool {
	maxLen := s.currentQueryConfig().MaxQueryLength
	if maxLen > 0 && len(q) > maxLen {
		respondError(w, ErrCodeQueryTooLarge, http.StatusBadRequest,
			fmt.Sprintf("query length %d exceeds maximum allowed length of %d bytes", len(q), maxLen))
		return false
	}
	return true
}

// pageRange returns the rows [start, end) that offset and limit select out
// of n, and whether rows follow them; a limit of zero selects all.
func pageRange(n, limit, offset int) (start, end int, hasMore bool) {
	start = min(max(offset, 0), n)
	end = n
	if limit > 0 && end-start > limit {
		end, hasMore = start+limit, true
	}

	return start, end, hasMore
}

// appendResultData appends the data object of a query result.
func appendResultData(dst []byte, res *columnar.Result, rt ResultType, limit, offset int) []byte {
	if rt == ResultTypeAggregate {
		return appendAggregateData(dst, res, limit, offset)
	}

	return appendEventsData(dst, res, limit, offset)
}

// appendEventsData appends {"type":"events","events":[...],"total":N,"has_more":b}
// with each event written straight from the result.
func appendEventsData(dst []byte, res *columnar.Result, limit, offset int) []byte {
	total, exact := res.Total()
	start, end, _ := pageRange(res.Len(), limit, offset)
	hasMore := end < total
	dst = append(dst, `{"type":"events","events":[`...)
	for i := start; i < end; i++ {
		if i > start {
			dst = append(dst, ',')
		}
		dst = res.AppendJSON(dst, i)
	}
	dst = append(dst, `],"total":`...)
	dst = strconv.AppendInt(dst, int64(total), 10)
	if !exact {
		dst = append(dst, `,"total_exact":false`...)
	}
	dst = append(dst, `,"has_more":`...)
	dst = strconv.AppendBool(dst, hasMore)

	return append(dst, '}')
}

// appendAggregateData appends {"type":"aggregate","columns":[...],"rows":[[...]],
// "total_rows":N,"has_more":b} directly from res's columnar table or row slice
// without materializing per-row Go maps.
func appendAggregateData(dst []byte, res *columnar.Result, limit, offset int) []byte {
	total := res.Len()
	start, end, hasMore := pageRange(total, limit, offset)
	table, schema := res.Table()
	opts := encode.AggregateOptions{
		Columns: res.Columns,
		Schema:  schema,
		Start:   start,
		End:     end,
		Total:   total,
		HasMore: hasMore,
	}
	if table != nil {
		return encode.AppendAggregateJSON(dst, table, opts)
	}

	return encode.AppendAggregateRowsJSON(dst, res.RowsSlice(), opts)
}
