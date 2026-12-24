package rest

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/lynxbase/lynxdb/pkg/api/apicontracts"
	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/query"
)

type queryStreamRequest struct {
	Restrict json.RawMessage `json:"restrict"`
	Q        string          `json:"q"`
	Query    string          `json:"query"`
	Lang     string          `json:"lang,omitempty"`
	From     string          `json:"from"`
	To       string          `json:"to"`
	Earliest string          `json:"earliest"`
	Latest   string          `json:"latest"`
	NoCache  bool            `json:"no_cache,omitempty"`
	Limit    *int            `json:"limit"`
	Offset   *int            `json:"offset"`
	Format   *string         `json:"format"`
	Timeout  queryTimeout    `json:"timeout"`
	Wait     *float64        `json:"wait"`
}

func (r queryStreamRequest) toQueryRequest() QueryRequest {
	return QueryRequest{
		Restrict: r.Restrict,
		Q:        r.Q,
		Query:    r.Query,
		Lang:     r.Lang,
		From:     r.From,
		To:       r.To,
		Earliest: r.Earliest,
		Latest:   r.Latest,
		NoCache:  r.NoCache,
		Timeout:  r.Timeout,
	}
}

func (r queryStreamRequest) unsupportedFields() []string {
	fields := make([]string, 0, len(apicontracts.QueryStreamUnsupportedFields))
	for _, field := range apicontracts.QueryStreamUnsupportedFields {
		switch field {
		case "wait":
			if r.Wait != nil {
				fields = append(fields, field)
			}
		case "limit":
			if r.Limit != nil {
				fields = append(fields, field)
			}
		case "offset":
			if r.Offset != nil {
				fields = append(fields, field)
			}
		case "format":
			if r.Format != nil {
				fields = append(fields, field)
			}
		}
	}

	return fields
}

// handleQueryStream runs a query and writes its rows as NDJSON, one object
// per line, then a __meta line.
func (s *Server) handleQueryStream(w http.ResponseWriter, r *http.Request) {
	defer s.recoverQuery(w)
	if !s.requireScope(w, r, auth.ScopeQuery) {
		return
	}

	var rawReq queryStreamRequest
	if !decodeQuery(w, r, &rawReq) {
		return
	}
	if unsupported := rawReq.unsupportedFields(); len(unsupported) > 0 {
		respondError(
			w,
			ErrCodeValidationError,
			http.StatusBadRequest,
			apicontracts.UnsupportedQueryStreamFieldsMessage(unsupported),
			WithSuggestion(apicontracts.QueryStreamUnsupportedFieldsSuggestion),
		)

		return
	}
	req := rawReq.toQueryRequest()
	if req.Lang == "" {
		req.Lang = r.URL.Query().Get("lang")
	}
	dialect, err := parseDialect(req.Lang, query.DialectPPL)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	src := req.effectiveQuery()
	if src == "" {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "query is required")

		return
	}
	if !s.checkQueryLength(w, src) {
		return
	}
	cq, ok := compileQueryWithDialect(w, r, src, req, dialect)
	if !ok {
		return
	}

	if cq.c.Explain {
		row, _ := json.Marshal(map[string]string{"plan": query.Explain(cq.c)})
		startStream(w)
		if _, err := w.Write(append(row, "\n{\"__meta\":{\"total\":1,\"took_ms\":0}}\n"...)); err != nil {
			slog.Warn("rest: stream write failed", "error", err)
		}
		return
	}
	quota, releaseQuota, admitted := s.admitQueryQuota(w, r)
	if !admitted {
		return
	}
	defer releaseQuota()
	applyTenantQuota(&cq.opts, quota)

	start := time.Now()
	rt := string(DetectResultType(cq.c.Plan))
	if (s.remoteStorageActive() || s.quotaEnforcer != nil || s.auditSink != nil) && cq.opts.IOStats == nil {
		cq.opts.IOStats = &objstore.IOStats{}
	}
	if s.beforeQuery != nil {
		s.beforeQuery(cq.c)
	}
	if s.beforeSubmit != nil {
		s.beforeSubmit(cq)
	}
	var took time.Duration
	var metaSent bool
	var rowsReturned int64
	sw := &statusWriter{ResponseWriter: w}
	err = s.db.QueryInto(r.Context(), cq.c, cq.opts, func(res *columnar.Result) {
		took = time.Since(start)
		rowsReturned = int64(res.Len())
		metaSent = writeQueryStream(sw, r, res, took)
		if metaSent {
			_ = http.NewResponseController(sw).Flush()
		}
	})
	if took == 0 {
		took = time.Since(start)
	}
	if !errors.Is(err, database.ErrTimeRangeTooWide) {
		s.recordQuery(rt, took, err)
	}
	s.chargeScanQuota(r.Context(), s.requestPrincipal(r), cq.opts.IOStats)
	if s.auditSink != nil {
		var s3Bytes int64
		if cq.opts.IOStats != nil {
			s3Bytes = cq.opts.IOStats.Snapshot().S3BytesFetched
		}
		ev := auth.AuditEvent{
			Action:       "query.run",
			PolicyID:     cq.c.PolicyID,
			Resource:     r.URL.Path,
			StatusCode:   http.StatusOK,
			Duration:     took,
			RowsReturned: rowsReturned,
			S3BytesRead:  s3Bytes,
		}
		if err != nil {
			code, status := queryErrorCode(err)
			ev.StatusCode = status
			ev.ErrorCode = string(code)
		}
		s.emitAudit(r.Context(), r, ev)
	}
	// A panic flushing the terminal line cannot add a second one.
	if err == nil || metaSent {
		return
	}
	if sw.code == 0 {
		respondQueryFailure(w, err, cq.c.PolicyID != [32]byte{})
		return
	}
	// Once rows are on the wire the stream can only end with an error line.
	code, _ := queryErrorCode(err)
	failure := errorBody{Code: code, Message: queryErrorMessage(code, err, cq.c.PolicyID != [32]byte{})}
	if err := json.NewEncoder(w).Encode(map[string]errorBody{"__error": failure}); err != nil {
		slog.Warn("rest: stream write failed", "error", err)
	}
}

func writeQueryStream(w *statusWriter, r *http.Request, res *columnar.Result, took time.Duration) bool {
	controller := http.NewResponseController(w)
	ctx := r.Context()
	const flushBytes = 1 << 20
	var buf []byte
	write := func() bool {
		if ctx.Err() != nil {
			return false
		}
		if w.code == 0 {
			startStream(w)
		}
		if _, err := w.Write(buf); err != nil {
			slog.Warn("rest: stream write failed", "error", err)
			return false
		}
		buf = buf[:0]
		return true
	}
	n := res.Len()
	for i := 0; i < n; i++ {
		if i&255 == 0 && ctx.Err() != nil {
			return false
		}
		buf = append(res.AppendJSON(buf, i), '\n')
		if len(buf) >= flushBytes && (!write() || controller.Flush() != nil) {
			return false
		}
	}
	buf = append(buf, `{"__meta":{"total":`...)
	buf = strconv.AppendInt(buf, int64(n), 10)
	buf = append(buf, `,"took_ms":`...)
	buf = strconv.AppendInt(buf, took.Milliseconds(), 10)
	if len(res.Warnings) > 0 {
		warnings, _ := json.Marshal(res.Warnings)
		buf = append(append(buf, `,"warnings":`...), warnings...)
	}
	buf = append(buf, "}}\n"...)
	return write()
}

func startStream(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
}
