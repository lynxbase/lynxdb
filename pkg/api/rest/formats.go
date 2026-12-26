package rest

import (
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/api/apicontracts"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/encode"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

var queryFormats = encode.NewRegistry()

// Explicit format takes precedence over Accept, with the original defaults
// for clients sending no media preference or a wildcard.
func negotiateQuery(w http.ResponseWriter, r *http.Request, req *QueryRequest, fallback string) bool {
	if r.URL.RawQuery != "" {
		params := r.URL.Query()
		if req.Format == "" {
			req.Format = params.Get("format")
		}
		if req.ArrowCompression == "" {
			req.ArrowCompression = params.Get("arrow_compression")
		}
	}
	if req.Format == "" {
		w.Header().Add("Vary", "Accept")
		req.Format = fallback
		best := 0.
		for _, value := range r.Header.Values("Accept") {
			for part := range strings.SplitSeq(value, ",") {
				mime, q := weightedToken(part)
				if q <= best {
					continue
				}
				for name, f := range queryFormats {
					base, _, _ := strings.Cut(f.ContentType, ";")
					if strings.EqualFold(base, mime) {
						req.Format = name
						best = q
						break
					}
				}
			}
		}
	}
	f, ok := queryFormats[req.Format]
	if !ok {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, apicontracts.UnsupportedQueryFormatMessage(req.Format), WithSuggestion(apicontracts.QueryFormatSuggestion))
		return false
	}
	if req.ArrowCompression != "" && (req.Format != "arrow" || req.ArrowCompression != "zstd") {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, "arrow_compression requires format=arrow and value zstd")
		return false
	}
	if !f.SupportsHTTPCompression || req.ArrowCompression != "" {
		if cw, ok := w.(*compressionWriter); ok {
			if cw.required {
				w.WriteHeader(http.StatusNotAcceptable)
				return false
			}
			cw.coding = ""
		}
	}
	return true
}

func startOutput(w http.ResponseWriter, f encode.Format) {
	w.Header().Set("Content-Type", f.ContentType)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
}

func writePage(w http.ResponseWriter, r *http.Request, req QueryRequest, cq *compiledQuery, res *columnar.Result, limit int, took time.Duration) {
	start, end, _ := pageRange(res.Len(), limit, req.Offset)
	total, exact := res.Total()
	w.Header().Set("X-LynxDB-Total", strconv.Itoa(total))
	w.Header().Set("X-LynxDB-Total-Exact", strconv.FormatBool(exact))
	w.Header().Set("X-LynxDB-Has-More", strconv.FormatBool(end < total))
	w.Header().Set("X-LynxDB-Rows", strconv.Itoa(end-start))
	w.Header().Add("Trailer", "X-LynxDB-Error")
	batch, schema := res.PageBatch(start, end)
	f := queryFormats[req.Format]
	cfg := encode.StreamEncoderConfig{
		Writer:       w,
		OnFirstWrite: func() { startOutput(w, f) },
		ArrowZstd:    req.ArrowCompression != "",
		Resolver:     &encode.SchemaResolver{Plan: schema, Hidden: cq.policy.Hides},
	}
	enc := f.New(cfg)
	defer enc.Release()
	err := enc.WriteBatch(r.Context(), batch, schema)
	if err == nil {
		var line []byte
		if req.Format == "ndjson" {
			line = appendStreamMetaLine(nil, int64(total), took, res.Warnings, nil, nil, nil)
		}
		err = enc.WriteFinalLine(line, nil)
	}
	if err != nil {
		code, _ := queryErrorCode(err)
		w.Header().Set("X-LynxDB-Error", string(code))
		slog.Warn("rest: page export failed", "error", err)
	}
}

func writeExplainPage(w http.ResponseWriter, r *http.Request, req QueryRequest, cq *compiledQuery) {
	schema := ir.ClosedSchema(ir.Column{Name: "plan", Type: ir.String})
	batch := &exec.Result{Rows: 1, Columns: []exec.Column{exec.NewColumn("plan", false, []exec.Value{{Kind: vec.KindString, Bytes: []byte(query.Explain(cq.c))}})}}
	writePage(w, r, req, cq, columnar.NewTableResult(batch, schema, schema.Names()), 1, 0)
}
