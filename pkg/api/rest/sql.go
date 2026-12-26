package rest

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/api/transport"
	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/encode"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/query"
)

// parseDialect validates an optional lang parameter ("ppl", "sql", "auto")
// and falls back to defaultDialect when lang is empty.
func parseDialect(lang string, defaultDialect query.Dialect) (query.Dialect, error) {
	switch strings.ToLower(strings.TrimSpace(lang)) {
	case "":
		return defaultDialect, nil
	case "ppl":
		return query.DialectPPL, nil
	case "sql":
		return query.DialectSQL, nil
	case "auto":
		return query.DialectAuto, nil
	default:
		return defaultDialect, fmt.Errorf("invalid lang %q: expected ppl, sql, or auto", lang)
	}
}

func validateSQLFormat(format string) error {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "", "json", "ndjson", "csv", "tsv":
		return nil
	default:
		return fmt.Errorf("unsupported format %q; expected json, ndjson, csv, or tsv", format)
	}
}

func isRawSQLContentType(contentType string) bool {
	if contentType == "" {
		return false
	}
	mt, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return false
	}
	return mt == "text/plain" || mt == "application/sql"
}

func parseSQLQueryParams(params url.Values, req *QueryRequest) error {
	if q := params.Get("q"); q != "" {
		req.Q = q
	} else if q := params.Get("query"); q != "" {
		req.Query = q
	}
	if v := params.Get("from"); v != "" {
		req.From = v
	}
	if v := params.Get("to"); v != "" {
		req.To = v
	}
	if v := params.Get("earliest"); v != "" {
		req.Earliest = v
	}
	if v := params.Get("latest"); v != "" {
		req.Latest = v
	}
	if v := params.Get("format"); v != "" {
		req.Format = v
	}
	if v := params.Get("lang"); v != "" {
		req.Lang = v
	}
	if value := params.Get("exact_total"); value != "" {
		exact, err := strconv.ParseBool(value)
		if err != nil {
			return errors.New("exact_total must be a boolean")
		}
		req.ExactTotal = exact
	}
	if value := params.Get("no_cache"); value != "" {
		noCache, err := strconv.ParseBool(value)
		if err != nil {
			return errors.New("no_cache must be a boolean")
		}
		req.NoCache = noCache
	}
	if err := req.Timeout.fromURL(params); err != nil {
		return err
	}
	if value := params.Get("wait"); value != "" {
		w, err := strconv.ParseFloat(value, 64)
		if err != nil || math.IsNaN(w) || math.IsInf(w, 0) {
			return errors.New("wait must be a number of seconds")
		}
		req.Wait = &w
	}
	for name, dst := range map[string]*int{"offset": &req.Offset, "limit": &req.Limit} {
		if value := params.Get(name); value != "" {
			n, err := strconv.Atoi(value)
			if err != nil {
				return errors.New(name + " must be a supported integer")
			}
			*dst = n
		}
	}
	return nil
}

// handleSQL executes POST /api/v1/sql (JSON body or text/plain / application/sql).
func (s *Server) handleSQL(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeQuery, auth.ScopeAdmin) {
		return
	}
	var req QueryRequest
	if isRawSQLContentType(r.Header.Get("Content-Type")) {
		if err := parseSQLQueryParams(r.URL.Query(), &req); err != nil {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
			return
		}
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			respondError(w, ErrCodeInvalidRequest, http.StatusBadRequest, "failed to read request body")
			return
		}
		req.Query = string(raw)
		req.Q = ""
	} else {
		if !decodeQuery(w, r, &req) {
			return
		}
		if req.Lang == "" {
			req.Lang = r.URL.Query().Get("lang")
		}
	}
	s.dispatchSQLQuery(w, r, req)
}

// handleSQLGet executes GET /api/v1/sql?q=...
func (s *Server) handleSQLGet(w http.ResponseWriter, r *http.Request) {
	if !s.requireScope(w, r, auth.ScopeQuery, auth.ScopeAdmin) {
		return
	}
	var req QueryRequest
	if err := parseSQLQueryParams(r.URL.Query(), &req); err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	if req.effectiveQuery() == "" {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "query parameter 'q' is required")
		return
	}
	s.dispatchSQLQuery(w, r, req)
}

func (s *Server) dispatchSQLQuery(w http.ResponseWriter, r *http.Request, req QueryRequest) {
	if err := validateSQLFormat(req.Format); err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	dialect, err := parseDialect(req.Lang, query.DialectSQL)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}

	fmtLower := strings.ToLower(strings.TrimSpace(req.Format))
	if fmtLower == "" || fmtLower == "json" {
		req.Format = fmtLower
		s.executeQueryWithDialect(w, r, req, dialect)
		return
	}
	s.executeSQLStreamingFormat(w, r, req, dialect, fmtLower)
}

// executeSQLStreamingFormat streams /api/v1/sql results directly from
// columnar.Result as ndjson, csv, or tsv without materializing row maps.
func (s *Server) executeSQLStreamingFormat(w http.ResponseWriter, r *http.Request, req QueryRequest, dialect query.Dialect, format string) {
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
	if limit > 0 {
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
	defer releaseQuota()
	applyTenantQuota(&cq.opts, quota)

	if (s.remoteStorageActive() || s.quotaEnforcer != nil || s.auditSink != nil) && cq.opts.IOStats == nil {
		cq.opts.IOStats = &objstore.IOStats{}
	}
	if s.beforeQuery != nil {
		s.beforeQuery(cq.c)
	}
	if s.beforeSubmit != nil {
		s.beforeSubmit(cq)
	}

	start := time.Now()
	rt := string(DetectResultType(cq.c.Plan))
	var (
		took         time.Duration
		rowsReturned int64
		wroteHeader  bool
	)
	err := s.db.QueryInto(r.Context(), cq.c, cq.opts, func(res *columnar.Result) {
		took = time.Since(start)
		startRow, endRow, _ := pageRange(res.Len(), limit, req.Offset)
		rowsReturned = int64(endRow - startRow)
		table, schema := res.Table()
		opts := encode.StreamOptions{
			Columns:   res.Columns,
			Schema:    schema,
			Start:     startRow,
			End:       endRow,
			WithNames: true,
		}
		switch format {
		case "ndjson":
			w.Header().Set("Content-Type", "application/x-ndjson; charset=UTF-8")
		case "csv":
			w.Header().Set("Content-Type", "text/csv; charset=UTF-8")
		case "tsv":
			w.Header().Set("Content-Type", "text/tab-separated-values; charset=UTF-8")
		}
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.WriteHeader(http.StatusOK)
		wroteHeader = true

		var writeErr error
		switch format {
		case "ndjson":
			writeErr = encode.WriteJSONEachRow(r.Context(), w, table, res.RowsSlice(), opts)
		case "csv":
			writeErr = encode.WriteCSV(r.Context(), w, table, res.RowsSlice(), opts)
		case "tsv":
			writeErr = encode.WriteTSV(r.Context(), w, table, res.RowsSlice(), opts)
		}
		if writeErr != nil && r.Context().Err() == nil {
			slog.Warn("rest: sql stream write failed", "format", format, "error", writeErr)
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
	if err != nil && !wroteHeader {
		respondQueryFailure(w, err, cq.c.PolicyID != [32]byte{})
	}
}

type sqlExplainRequest struct {
	Restrict json.RawMessage `json:"restrict,omitempty"`
	Q        string          `json:"q"`
	Query    string          `json:"query"`
	Lang     string          `json:"lang,omitempty"`
	From     string          `json:"from"`
	To       string          `json:"to"`
	Earliest string          `json:"earliest"`
	Latest   string          `json:"latest"`
	Analyze  bool            `json:"analyze"`
	Timeout  queryTimeout    `json:"timeout,omitempty"`
}

func (r sqlExplainRequest) effectiveQuery() string {
	if r.Q != "" {
		return r.Q
	}
	return r.Query
}

func (r sqlExplainRequest) effectiveFrom() string {
	if r.From != "" {
		return r.From
	}
	return r.Earliest
}

func (r sqlExplainRequest) effectiveTo() string {
	if r.To != "" {
		return r.To
	}
	return r.Latest
}

// handleSQLExplain handles POST /api/v1/sql/explain and GET /api/v1/sql/explain.
func (s *Server) handleSQLExplain(w http.ResponseWriter, r *http.Request) {
	defer s.recoverQuery(w)
	if !s.requireScope(w, r, auth.ScopeQuery, auth.ScopeAdmin) {
		return
	}

	var req sqlExplainRequest
	if r.Method == http.MethodGet {
		params := r.URL.Query()
		req.Q = params.Get("q")
		req.Query = params.Get("query")
		req.From = params.Get("from")
		req.To = params.Get("to")
		req.Earliest = params.Get("earliest")
		req.Latest = params.Get("latest")
		req.Lang = params.Get("lang")
		req.Analyze = params.Get("analyze") == "true"
		if err := req.Timeout.fromURL(params); err != nil {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
			return
		}
	} else if isRawSQLContentType(r.Header.Get("Content-Type")) {
		params := r.URL.Query()
		req.From = params.Get("from")
		req.To = params.Get("to")
		req.Earliest = params.Get("earliest")
		req.Latest = params.Get("latest")
		req.Lang = params.Get("lang")
		req.Analyze = params.Get("analyze") == "true"
		if err := req.Timeout.fromURL(params); err != nil {
			respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
			return
		}
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			respondError(w, ErrCodeInvalidRequest, http.StatusBadRequest, "failed to read request body")
			return
		}
		req.Query = string(raw)
	} else {
		if !decodeQuery(w, r, &req) {
			return
		}
		if req.Lang == "" {
			req.Lang = r.URL.Query().Get("lang")
		}
		if !req.Analyze && r.URL.Query().Get("analyze") == "true" {
			req.Analyze = true
		}
	}

	dialect, err := parseDialect(req.Lang, query.DialectSQL)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	s.executeExplain(w, r, req.effectiveQuery(), req.effectiveFrom(), req.effectiveTo(), dialect, req.Analyze, req.Timeout, req.Restrict)
}

// chSessionFromRequest merges request-level policy resolution and ?restrict=
// parameters onto the authenticated ClickHouse HTTP session on /ch.
func (s *Server) chSessionFromRequest(r *http.Request, sess *transport.Session) (*transport.Session, error) {
	var pol query.Policy
	if sess != nil {
		pol = sess.Policy
	}
	if s.policyResolver != nil && sess != nil && sess.Principal != nil && !pol.Active() {
		resolved, err := s.policyResolver.ResolvePolicy(r.Context(), sess.Principal, r)
		if err != nil {
			s.emitAudit(r.Context(), r, auth.AuditEvent{
				Action:     "policy.reject",
				Resource:   r.URL.Path,
				StatusCode: http.StatusForbidden,
				ErrorCode:  string(ErrCodeForbidden),
			})
			return nil, fmt.Errorf("%w: policy resolution failed", transport.ErrForbidden)
		}
		pol = resolved
	}

	reqPol := requestPolicy(r)
	if reqPol.Active() {
		if !pol.Active() {
			pol = reqPol
		} else if r.URL.RawQuery != "" {
			params, err := url.ParseQuery(r.URL.RawQuery)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid URL parameters", transport.ErrValidation)
			}
			for _, raw := range params["restrict"] {
				pol, err = narrowPolicy(pol, []byte(raw))
				if err != nil {
					return nil, fmt.Errorf("%w: %s", transport.ErrValidation, err.Error())
				}
			}
		}
	}

	if !pol.Active() {
		return sess, nil
	}
	if sess == nil {
		return &transport.Session{Policy: pol}, nil
	}
	cp := *sess
	cp.Policy = pol
	return &cp, nil
}
