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
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/encode"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/query"
)

type queryStreamRequest struct {
	Restrict         json.RawMessage `json:"restrict"`
	Q                string          `json:"q"`
	Query            string          `json:"query"`
	Lang             string          `json:"lang,omitempty"`
	From             string          `json:"from"`
	To               string          `json:"to"`
	Earliest         string          `json:"earliest"`
	Latest           string          `json:"latest"`
	NoCache          bool            `json:"no_cache,omitempty"`
	Limit            *int            `json:"limit"`
	Offset           *int            `json:"offset"`
	Format           string          `json:"format"`
	ArrowCompression string          `json:"arrow_compression"`
	Timeout          queryTimeout    `json:"timeout"`
	Wait             *float64        `json:"wait"`
}

func (r queryStreamRequest) toQueryRequest() QueryRequest {
	return QueryRequest{
		Restrict:         r.Restrict,
		Format:           r.Format,
		ArrowCompression: r.ArrowCompression,
		Q:                r.Q,
		Query:            r.Query,
		Lang:             r.Lang,
		From:             r.From,
		To:               r.To,
		Earliest:         r.Earliest,
		Latest:           r.Latest,
		NoCache:          r.NoCache,
		Timeout:          r.Timeout,
	}
}

func (r queryStreamRequest) unsupportedFields() []string {
	var fields []string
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
		}
	}

	return fields
}

// handleQueryStream runs a query incrementally and defaults to NDJSON with a terminal __meta line.
func (s *Server) handleQueryStream(w http.ResponseWriter, r *http.Request) {
	defer s.recoverQuery(w)
	if !s.requireScope(w, r, auth.ScopeQuery, auth.ScopeAdmin) {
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
	if !negotiateQuery(w, r, &req, "ndjson") {
		return
	}
	format := queryFormats[req.Format]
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
	cq, ok := s.compileQueryWithOptions(w, r, src, req, query.Options{Dialect: dialect, Unordered: true})
	if !ok {
		return
	}

	if cq.c.Explain {
		writeExplainPage(w, r, req, cq)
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

	schema := cq.c.Plan.Root.Schema()
	sw := &statusWriter{ResponseWriter: w}
	controller := http.NewResponseController(sw)
	cfg := encode.StreamEncoderConfig{
		Writer:       sw,
		Flush:        controller.Flush,
		OnFirstWrite: func() { startOutput(sw, format) },
		ArrowZstd:    req.ArrowCompression != "",
	}
	if req.Format == "ndjson" || req.Format == "json" {
		if !schema.Open {
			cfg.FixedColumns = schema.Names()
		}
	} else {
		resolver := &encode.SchemaResolver{Plan: schema, Hidden: cq.policy.Hides}
		cfg.Resolver = resolver
		cq.opts.OnStreamSchema = func(kinds exec.StreamSchema) { resolver.Kinds = kinds }
		sw.Header().Add("Trailer", "X-LynxDB-Rows")
	}
	if req.Format != "ndjson" {
		sw.Header().Add("Trailer", "X-LynxDB-Error")
	}
	enc := format.New(cfg)
	defer enc.Release()

	ctx := r.Context()
	var (
		took         time.Duration
		metaSent     bool
		rowsReturned int64
	)

	cq.opts.OnIdleFlush = func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return enc.Flush()
	}
	cq.opts.OnStreamComplete = func(meta columnar.StreamMeta) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		took = time.Since(start)
		rowsReturned = enc.Rows()
		if req.Format != "ndjson" {
			err := enc.WriteFinalLine(nil, func() { metaSent = true })
			if req.Format != "json" {
				sw.Header().Set("X-LynxDB-Rows", strconv.FormatInt(rowsReturned, 10))
			}
			return err
		}
		var ioSnap *objstore.IOStatsSnapshot
		if cq.opts.IOStats != nil && !cq.opts.IOStats.Empty() {
			snap := cq.opts.IOStats.Snapshot()
			ioSnap = &snap
		}
		var st *queryStats
		if meta.HasStats && cq.c.PolicyID == [32]byte{} {
			qs := queryStatsFromExec(meta.Stats, ioSnap)
			st = &qs
		}
		line := appendStreamMetaLine(nil, rowsReturned, took, meta.Warnings, st, ioSnap, nil)
		return enc.WriteFinalLine(line, func() { metaSent = true })
	}

	_, err = s.db.QueryStream(ctx, cq.c, cq.opts, func(batch *exec.Result, schema ir.Schema) error {
		return enc.WriteBatch(ctx, batch, schema)
	})
	if took == 0 {
		took = time.Since(start)
	}
	rowsReturned = enc.Rows()

	writeErr := enc.WriteErr()
	if writeErr != nil {
		slog.Warn("rest: stream write failed", "error", writeErr)
	}
	recordErr := err
	if writeErr != nil {
		// A failed client write is a disconnect rather than a query execution failure.
		recordErr = nil
	}
	if !errors.Is(err, database.ErrTimeRangeTooWide) {
		s.recordQuery(rt, took, recordErr)
	}
	s.chargeScanQuota(ctx, s.requestPrincipal(r), cq.opts.IOStats)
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
		s.emitAudit(ctx, r, ev)
	}

	// A panic flushing the terminal line cannot add a second one.
	if err == nil || metaSent {
		return
	}
	if sw.code != 0 && req.Format != "ndjson" {
		code, _ := queryErrorCode(err)
		sw.Header().Set("X-LynxDB-Error", string(code))
		return
	}
	if writeErr != nil {
		return
	}
	if sw.code == 0 {
		if ctx.Err() != nil {
			return
		}
		respondQueryFailure(w, err, cq.c.PolicyID != [32]byte{})
		return
	}
	// If the client disconnected mid-stream, stop without emitting a terminal frame.
	if ctx.Err() != nil {
		return
	}

	// Once rows are on the wire the HTTP status cannot change. Recovered panics
	// emit the legacy __error frame; mid-stream query errors emit __meta.error
	// with the exact row count already delivered.
	code, _ := queryErrorCode(err)
	failure := errorBody{Code: code, Message: queryErrorMessage(code, err, cq.c.PolicyID != [32]byte{})}
	if _, isPanic := errors.AsType[*database.QueryInternalError](err); isPanic {
		if encErr := json.NewEncoder(w).Encode(map[string]errorBody{"__error": failure}); encErr != nil {
			slog.Warn("rest: stream write failed", "error", encErr)
		}
		return
	}
	line := appendStreamMetaLine(nil, rowsReturned, took, nil, nil, nil, &failure)
	if encErr := enc.WriteFinalLine(line, nil); encErr != nil {
		slog.Warn("rest: stream write failed", "error", encErr)
	}
}

func appendStreamMetaLine(
	dst []byte,
	total int64,
	took time.Duration,
	warnings []string,
	stats *queryStats,
	ioSnap *objstore.IOStatsSnapshot,
	failure *errorBody,
) []byte {
	dst = append(dst, `{"__meta":{`...)
	if failure != nil {
		errJSON, _ := json.Marshal(failure)
		dst = append(dst, `"error":`...)
		dst = append(dst, errJSON...)
		dst = append(dst, ',')
	}
	dst = append(dst, `"total":`...)
	dst = strconv.AppendInt(dst, total, 10)
	dst = append(dst, `,"took_ms":`...)
	dst = strconv.AppendInt(dst, took.Milliseconds(), 10)
	if stats != nil {
		if b, err := json.Marshal(stats); err == nil {
			dst = append(dst, `,"stats":`...)
			dst = append(dst, b...)
		}
	}
	if ioSnap != nil && !ioSnap.Empty() {
		if b, err := json.Marshal(ioSnap); err == nil {
			dst = append(dst, `,"io":`...)
			dst = append(dst, b...)
		}
	}
	if len(warnings) > 0 {
		if b, err := json.Marshal(warnings); err == nil {
			dst = append(dst, `,"warnings":`...)
			dst = append(dst, b...)
		}
	}
	return append(dst, "}}\n"...)
}
