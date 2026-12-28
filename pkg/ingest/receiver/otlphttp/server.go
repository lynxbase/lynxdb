package otlphttp

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/wal"
	"github.com/lynxbase/lynxdb/pkg/ingest/limits"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
	logscollector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	tracecollector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
)

const maxPooledReadBufBytes = 4 << 20

var readBufPool = sync.Pool{
	New: func() any { return bytes.NewBuffer(make([]byte, 0, 4096)) },
}

var emptyJSONResponse = []byte("{}")

type Metrics interface {
	limits.Hook
	RecordOTLPRequest(signal, encoding, result string, bytes int)
	RecordOTLPRecords(signal, result string, count int)
	RecordDroppedRecords(source, reason string, count int)
}

type Config struct {
	Listen string
	Limits limits.Config
	// Routing configures destination index routing. Nil uses DefaultRoutingConfig.
	Routing *otlpcommon.RoutingConfig
	// MaxIndexesPerRequest caps distinct destination indexes per single OTLP
	// request; 0 uses otlpcommon.DefaultMaxIndexesPerRequest (64).
	MaxIndexesPerRequest int
	// MaxSpanBytes caps a single trace span's payload size before copying into
	// a batch; 0 uses otlpcommon.DefaultMaxSpanBytes (16 MiB).
	MaxSpanBytes int
	// MaxColumns bounds physical columns per batch (0 uses shred.DefaultMaxColumns).
	MaxColumns int
	// FoldIndexedAttributes folds flattened numbered-array attribute keys into
	// KindVariant arrays.
	FoldIndexedAttributes bool
	// AuthorizeIndex, when non-nil, checks whether the request context may write
	// to the resolved destination index (extension hook for index-scoped API keys, #175).
	AuthorizeIndex func(ctx context.Context, index string) bool
	// RecordRefused counts decoded records discarded before submission.
	RecordRefused func(count int)
	// Middleware, when set, wraps every request before its body is read.
	Middleware func(http.Handler) http.Handler
}

type Receiver struct {
	cfg       Config
	router    atomic.Pointer[otlpcommon.Router]
	submit    otlpcommon.SubmitBatchFunc
	logger    *slog.Logger
	metrics   Metrics
	server    *http.Server
	listen    atomic.Value
	ready     chan struct{}
	readyOnce sync.Once
	startErr  atomic.Value
}

func New(cfg Config, submit otlpcommon.SubmitBatchFunc, logger *slog.Logger, metrics Metrics) (*Receiver, error) {
	if cfg.Listen == "" {
		return nil, nil
	}
	if _, _, err := net.SplitHostPort(cfg.Listen); err != nil {
		return nil, fmt.Errorf("otlp http listen: %w", err)
	}
	routingCfg := otlpcommon.DefaultRoutingConfig()
	if cfg.Routing != nil {
		routingCfg = *cfg.Routing
	}
	router, err := otlpcommon.NewRouter(routingCfg)
	if err != nil {
		return nil, fmt.Errorf("otlp http routing: %w", err)
	}
	if logger == nil {
		logger = slog.Default()
	}
	r := &Receiver{
		cfg:     cfg,
		submit:  submit,
		logger:  logger,
		metrics: metrics,
		ready:   make(chan struct{}),
	}
	r.router.Store(router)
	mux := http.NewServeMux()
	// Logs and traces are served; unsupported signals and methods return
	// google.rpc.Status errors matching the request Content-Type.
	mux.HandleFunc("/v1/logs", func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			WriteStatusError(w, RequestEncodingForHeader(req.Header.Get("Content-Type")), http.StatusMethodNotAllowed, codes.Unimplemented, "method not allowed", 0)
			return
		}
		r.handleLogs(w, req)
	})
	mux.HandleFunc("/v1/traces", func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			WriteStatusError(w, RequestEncodingForHeader(req.Header.Get("Content-Type")), http.StatusMethodNotAllowed, codes.Unimplemented, "method not allowed", 0)
			return
		}
		r.handleTraces(w, req)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, req *http.Request) {
		WriteStatusError(w, RequestEncodingForHeader(req.Header.Get("Content-Type")), http.StatusNotFound, codes.Unimplemented, "not found", 0)
	})
	limitsCfg := cfg.Limits
	if limitsCfg.WriteError == nil {
		limitsCfg.WriteError = func(w http.ResponseWriter, req *http.Request, status int, msg string) {
			grpcCode := codes.InvalidArgument
			if status == http.StatusRequestEntityTooLarge {
				grpcCode = codes.ResourceExhausted
			}
			WriteStatusError(w, RequestEncodingForHeader(req.Header.Get("Content-Type")), status, grpcCode, msg, 0)
		}
	}
	handler := limits.DualLimitMiddleware(limitsCfg, metrics)(mux)
	if cfg.Middleware != nil {
		handler = cfg.Middleware(handler)
	}
	r.server = &http.Server{Addr: cfg.Listen, Handler: handler}
	return r, nil
}

func (r *Receiver) Start(ctx context.Context) error {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", r.cfg.Listen)
	if err != nil {
		r.markReady(err)
		return fmt.Errorf("otlp http listen: %w", err)
	}
	r.listen.Store(ln.Addr().String())
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = r.server.Shutdown(shutdownCtx)
	}()
	r.markReady(nil)
	r.logger.Info("OTLP HTTP receiver started", "addr", r.Addr())
	if err := r.server.Serve(ln); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}

func (r *Receiver) Stop(ctx context.Context) error {
	return r.server.Shutdown(ctx)
}

func (r *Receiver) WaitReady() {
	<-r.ready
}

func (r *Receiver) ReadyError() error {
	if v := r.startErr.Load(); v != nil {
		return v.(error)
	}
	return nil
}

func (r *Receiver) Addr() string {
	if v := r.listen.Load(); v != nil {
		return v.(string)
	}
	return r.cfg.Listen
}

// ReloadRouting compiles and atomically swaps the active OTLP router.
func (r *Receiver) ReloadRouting(cfg otlpcommon.RoutingConfig) error {
	router, err := otlpcommon.NewRouter(cfg)
	if err != nil {
		return fmt.Errorf("otlp http routing: %w", err)
	}
	r.router.Store(router)
	return nil
}

func (r *Receiver) markReady(err error) {
	if err != nil {
		r.startErr.Store(err)
	}
	r.readyOnce.Do(func() { close(r.ready) })
}

func (r *Receiver) handleLogs(w http.ResponseWriter, req *http.Request) {
	encoding, hasCT := requestEncoding(req)
	result := "error"
	var bytes int
	defer func() { r.recordRequest("logs", encoding, result, bytes) }()

	router := r.router.Load()
	var headerIdx string
	// Skip header map probes when Content-Type is the sole header present.
	if len(req.Header) > 1 || (!hasCT && len(req.Header) > 0) {
		var err error
		headerIdx, err = extractHTTPHeaderIndex(req.Header, router)
		if err != nil {
			WriteStatusError(w, encoding, http.StatusBadRequest, codes.InvalidArgument, "invalid index header: "+err.Error(), 0)
			return
		}
		if headerIdx != "" && r.cfg.AuthorizeIndex != nil && !r.cfg.AuthorizeIndex(req.Context(), headerIdx) {
			WriteStatusError(w, encoding, http.StatusForbidden, codes.PermissionDenied, "the API key is not authorized for index "+headerIdx, 0)
			return
		}
	}
	submitCtx, durErr := parseOTLPHTTPDurability(req)
	if durErr != nil {
		WriteStatusError(w, encoding, http.StatusBadRequest, codes.InvalidArgument, durErr.Error(), 0)
		return
	}

	var export logscollector.ExportLogsServiceRequest
	bytes, ok := decodeRequest(w, req, encoding, &export)
	if ok && encoding == "json" {
		if err := idsFromHex(export.GetResourceLogs()); err != nil {
			if r.cfg.RecordRefused != nil {
				r.cfg.RecordRefused(otlpcommon.CountLogRecords(export.GetResourceLogs()))
			}
			WriteStatusError(w, encoding, http.StatusBadRequest, codes.InvalidArgument, "invalid JSON: "+err.Error(), 0)
			ok = false
		}
	}
	if !ok {
		return
	}
	var batchBuf [1]otlpcommon.IndexBatch
	mapOpts := otlpcommon.MapOptions{
		Shred: shred.Options{
			MaxColumns:            r.cfg.MaxColumns,
			FoldIndexedAttributes: r.cfg.FoldIndexedAttributes,
		},
		Router:                router,
		HeaderIndex:           headerIdx,
		MaxIndexesPerRequest:  r.cfg.MaxIndexesPerRequest,
		FoldIndexedAttributes: r.cfg.FoldIndexedAttributes,
	}
	if headerIdx == "" && r.cfg.AuthorizeIndex != nil {
		ctx := req.Context()
		authFn := r.cfg.AuthorizeIndex
		mapOpts.AuthorizeIndex = func(index string) bool { return authFn(ctx, index) }
	}
	batches, mapStats := otlpcommon.MapLogsToBatchesWithOptions(batchBuf[:0], export.GetResourceLogs(), mapOpts)
	defer otlpcommon.ReleaseBatches(batches)

	if mapStats.EmptyRecords > 0 {
		r.recordDropped("otlp", "empty_record", mapStats.EmptyRecords)
	}
	if mapStats.InvalidRecords > 0 {
		r.recordDropped("otlp", "invalid_record", mapStats.InvalidRecords)
	}
	if mapStats.InvalidIndexRecords > 0 {
		r.recordDropped("otlp", "invalid_index", mapStats.InvalidIndexRecords)
	}
	if mapStats.IndexLimitRecords > 0 {
		r.recordDropped("otlp", "index_limit", mapStats.IndexLimitRecords)
	}
	if mapStats.UnauthorizedRecords > 0 {
		r.recordDropped("otlp", "unauthorized_index", mapStats.UnauthorizedRecords)
		if len(batches) == 0 && mapStats.UnauthorizedRecords == mapStats.Rejected {
			WriteStatusError(w, encoding, http.StatusForbidden, codes.PermissionDenied, "the API key is not authorized for the target index", 0)
			return
		}
	}
	if mapStats.Rejected > 0 && r.cfg.RecordRefused != nil {
		// Submission can create the destination index for this batch.
		defer r.cfg.RecordRefused(mapStats.Rejected)
	}

	var accepted, refused int
	var submitReason string
	for _, ib := range batches {
		res, err := r.submit(submitCtx, ib.Index, ib.Batch)
		if err != nil {
			if wait := colstore.IngestRetryAfter(err); wait > 0 {
				WriteStatusError(w, encoding, http.StatusTooManyRequests, codes.ResourceExhausted, err.Error(), wait)
				return
			}
			WriteStatusError(w, encoding, http.StatusServiceUnavailable, codes.Unavailable, err.Error(), time.Second)
			return
		}
		accepted += res.Accepted
		refused += res.Refused
		submitReason = otlpcommon.JoinRejectionReason(submitReason, res.Reason)
	}

	rejected := mapStats.Rejected + refused
	r.recordRecords("logs", "accepted", accepted)
	r.recordRecords("logs", "dropped", mapStats.Rejected)
	r.recordRecords("logs", "rejected", rejected)

	resp := &logscollector.ExportLogsServiceResponse{}
	if rejected > 0 {
		resp.PartialSuccess = &logscollector.ExportLogsPartialSuccess{
			RejectedLogRecords: int64(rejected),
			ErrorMessage:       otlpcommon.JoinRejectionReason(mapStats.ErrorMessage, submitReason),
		}
	}
	writeLogsResponse(w, encoding, resp)
	result = "success"
}

func (r *Receiver) handleTraces(w http.ResponseWriter, req *http.Request) {
	encoding, hasCT := requestEncoding(req)
	result := "error"
	var bytes int
	defer func() { r.recordRequest(otlpcommon.SignalTraces, encoding, result, bytes) }()

	router := r.router.Load()
	var headerIdx string
	if len(req.Header) > 1 || (!hasCT && len(req.Header) > 0) {
		var err error
		headerIdx, err = extractHTTPHeaderIndex(req.Header, router)
		if err != nil {
			WriteStatusError(w, encoding, http.StatusBadRequest, codes.InvalidArgument, "invalid index header: "+err.Error(), 0)
			return
		}
		if headerIdx != "" && r.cfg.AuthorizeIndex != nil && !r.cfg.AuthorizeIndex(req.Context(), headerIdx) {
			WriteStatusError(w, encoding, http.StatusForbidden, codes.PermissionDenied, "the API key is not authorized for index "+headerIdx, 0)
			return
		}
	}
	submitCtx, durErr := parseOTLPHTTPDurability(req)
	if durErr != nil {
		WriteStatusError(w, encoding, http.StatusBadRequest, codes.InvalidArgument, durErr.Error(), 0)
		return
	}
	submitCtx = otlpcommon.WithSignal(submitCtx, otlpcommon.SignalTraces)

	var export tracecollector.ExportTraceServiceRequest
	bytes, ok := decodeRequest(w, req, encoding, &export)
	if ok && encoding == "json" {
		if err := traceIDsFromHex(export.GetResourceSpans()); err != nil {
			if r.cfg.RecordRefused != nil {
				r.cfg.RecordRefused(otlpcommon.CountSpans(export.GetResourceSpans()))
			}
			WriteStatusError(w, encoding, http.StatusBadRequest, codes.InvalidArgument, "invalid JSON: "+err.Error(), 0)
			ok = false
		}
	}
	if !ok {
		return
	}

	var batchBuf [1]otlpcommon.IndexBatch
	mapOpts := otlpcommon.MapOptions{
		Shred: shred.Options{
			MaxColumns:            r.cfg.MaxColumns,
			FoldIndexedAttributes: true,
		},
		Router:                router,
		HeaderIndex:           headerIdx,
		MaxIndexesPerRequest:  r.cfg.MaxIndexesPerRequest,
		MaxSpanBytes:          r.cfg.MaxSpanBytes,
		FoldIndexedAttributes: true,
	}
	if headerIdx == "" && r.cfg.AuthorizeIndex != nil {
		ctx := req.Context()
		authFn := r.cfg.AuthorizeIndex
		mapOpts.AuthorizeIndex = func(index string) bool { return authFn(ctx, index) }
	}
	batches, mapStats := otlpcommon.MapTracesToBatchesWithOptions(batchBuf[:0], export.GetResourceSpans(), mapOpts)
	defer otlpcommon.ReleaseBatches(batches)

	if mapStats.EmptyRecords > 0 {
		r.recordDropped("otlp", "empty_record", mapStats.EmptyRecords)
	}
	if mapStats.InvalidRecords > 0 {
		r.recordDropped("otlp", "invalid_record", mapStats.InvalidRecords)
	}
	if mapStats.OversizedRecords > 0 {
		r.recordDropped("otlp", "oversized_span", mapStats.OversizedRecords)
	}
	if mapStats.InvalidIndexRecords > 0 {
		r.recordDropped("otlp", "invalid_index", mapStats.InvalidIndexRecords)
	}
	if mapStats.IndexLimitRecords > 0 {
		r.recordDropped("otlp", "index_limit", mapStats.IndexLimitRecords)
	}
	if mapStats.UnauthorizedRecords > 0 {
		r.recordDropped("otlp", "unauthorized_index", mapStats.UnauthorizedRecords)
		if len(batches) == 0 && mapStats.UnauthorizedRecords == mapStats.Rejected {
			WriteStatusError(w, encoding, http.StatusForbidden, codes.PermissionDenied, "the API key is not authorized for the target index", 0)
			return
		}
	}
	if mapStats.Rejected > 0 && r.cfg.RecordRefused != nil {
		defer r.cfg.RecordRefused(mapStats.Rejected)
	}

	var accepted, refused int
	var submitReason string
	for _, ib := range batches {
		res, err := r.submit(submitCtx, ib.Index, ib.Batch)
		if err != nil {
			if wait := colstore.IngestRetryAfter(err); wait > 0 {
				WriteStatusError(w, encoding, http.StatusTooManyRequests, codes.ResourceExhausted, err.Error(), wait)
				return
			}
			WriteStatusError(w, encoding, http.StatusServiceUnavailable, codes.Unavailable, err.Error(), time.Second)
			return
		}
		accepted += res.Accepted
		refused += res.Refused
		submitReason = otlpcommon.JoinRejectionReason(submitReason, res.Reason)
	}

	rejected := mapStats.Rejected + refused
	r.recordRecords(otlpcommon.SignalTraces, "accepted", accepted)
	r.recordRecords(otlpcommon.SignalTraces, "dropped", mapStats.Rejected)
	r.recordRecords(otlpcommon.SignalTraces, "rejected", rejected)

	resp := &tracecollector.ExportTraceServiceResponse{}
	if rejected > 0 {
		resp.PartialSuccess = &tracecollector.ExportTracePartialSuccess{
			RejectedSpans: int64(rejected),
			ErrorMessage:  otlpcommon.JoinRejectionReason(mapStats.ErrorMessage, submitReason),
		}
	}
	writeTracesResponse(w, encoding, resp)
	result = "success"
}

func decodeRequest(w http.ResponseWriter, req *http.Request, encoding string, msg proto.Message) (int, bool) {
	body := req.Body
	defer func() {
		_ = body.Close()
	}()

	if encoding != "protobuf" && encoding != "json" {
		WriteStatusError(w, "json", http.StatusUnsupportedMediaType, codes.InvalidArgument, "unsupported content type", 0)
		return 0, false
	}

	buf := readBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer func() {
		if buf.Cap() <= maxPooledReadBufBytes {
			buf.Reset()
			readBufPool.Put(buf)
		}
	}()
	if req.ContentLength > 0 && req.ContentLength <= maxPooledReadBufBytes {
		buf.Grow(int(req.ContentLength))
	}
	if _, err := buf.ReadFrom(body); err != nil {
		if limits.IsTooLarge(err) {
			WriteStatusError(w, encoding, http.StatusRequestEntityTooLarge, codes.ResourceExhausted, err.Error(), 0)
		} else {
			WriteStatusError(w, encoding, http.StatusBadRequest, codes.InvalidArgument, err.Error(), 0)
		}
		return buf.Len(), false
	}
	data := buf.Bytes()

	switch encoding {
	case "protobuf":
		if err := proto.Unmarshal(data, msg); err != nil {
			WriteStatusError(w, encoding, http.StatusBadRequest, codes.InvalidArgument, "invalid protobuf: "+err.Error(), 0)
			return len(data), false
		}
		return len(data), true
	default:
		if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, msg); err != nil {
			WriteStatusError(w, encoding, http.StatusBadRequest, codes.InvalidArgument, "invalid JSON: "+err.Error(), 0)
			return len(data), false
		}
		return len(data), true
	}
}

// RequestEncodingForHeader classifies an OTLP/HTTP Content-Type header as
// "protobuf", "json", or "unsupported".
func RequestEncodingForHeader(contentType string) string {
	ct := strings.ToLower(strings.TrimSpace(strings.Split(contentType, ";")[0]))
	switch ct {
	case "", "application/x-protobuf":
		return "protobuf"
	case "application/json":
		return "json"
	default:
		return "unsupported"
	}
}

// WriteStatusError writes an OTLP/HTTP failure response whose body is a
// google.rpc.Status serialized in the request's encoding (protobuf or JSON).
func WriteStatusError(w http.ResponseWriter, encoding string, httpStatus int, grpcCode codes.Code, msg string, retryAfter time.Duration) {
	st := &statuspb.Status{
		Code:    int32(grpcCode),
		Message: msg,
	}
	if retryAfter > 0 {
		secs := max(1, int((retryAfter+time.Second-1)/time.Second))
		w.Header().Set("Retry-After", strconv.Itoa(secs))
		if detail, err := anypb.New(&errdetails.RetryInfo{RetryDelay: durationpb.New(retryAfter)}); err == nil {
			st.Details = append(st.Details, detail)
		}
	}
	var (
		payload []byte
		ct      string
	)
	if encoding == "protobuf" {
		ct = "application/x-protobuf"
		payload, _ = proto.Marshal(st)
	} else {
		ct = "application/json"
		payload, _ = protojson.Marshal(st)
	}
	w.Header().Set("Content-Type", ct)
	w.WriteHeader(httpStatus)
	_, _ = w.Write(payload)
}

// idsFromHex sets the trace and span IDs of records read from OTLP/JSON to
// the bytes their text names. OTLP/JSON writes these IDs in hex, where the
// JSON mapping of protobuf that protojson reads writes bytes in base64. Hex
// text is valid base64, so protojson decoded it as such; encoding those
// bytes in base64 again gives back the hex text.
func idsFromHex(resourceLogs []*logspb.ResourceLogs) error {
	for _, rl := range resourceLogs {
		for _, sl := range rl.GetScopeLogs() {
			for _, rec := range sl.GetLogRecords() {
				if rec == nil {
					continue
				}
				var err error
				if rec.TraceId, err = hexIDExact(rec.TraceId, 16); err != nil {
					return fmt.Errorf("traceId: %w", err)
				}
				if rec.SpanId, err = hexIDExact(rec.SpanId, 8); err != nil {
					return fmt.Errorf("spanId: %w", err)
				}
			}
		}
	}
	return nil
}

// traceIDsFromHex sets the trace, span, parent span, and link IDs of spans
// read from OTLP/JSON to the raw bytes named by their hex text.
func traceIDsFromHex(resourceSpans []*tracepb.ResourceSpans) error {
	for _, rs := range resourceSpans {
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				if sp == nil {
					continue
				}
				var err error
				if sp.TraceId, err = hexIDExact(sp.TraceId, 16); err != nil {
					return fmt.Errorf("traceId: %w", err)
				}
				if sp.SpanId, err = hexIDExact(sp.SpanId, 8); err != nil {
					return fmt.Errorf("spanId: %w", err)
				}
				if sp.ParentSpanId, err = hexIDExact(sp.ParentSpanId, 8); err != nil {
					return fmt.Errorf("parentSpanId: %w", err)
				}
				for _, lk := range sp.GetLinks() {
					if lk == nil {
						continue
					}
					if lk.TraceId, err = hexIDExact(lk.TraceId, 16); err != nil {
						return fmt.Errorf("link.traceId: %w", err)
					}
					if lk.SpanId, err = hexIDExact(lk.SpanId, 8); err != nil {
						return fmt.Errorf("link.spanId: %w", err)
					}
				}
			}
		}
	}
	return nil
}

func hexIDExact(decoded []byte, wantBytes int) ([]byte, error) {
	if len(decoded) == 0 {
		return decoded, nil
	}
	out, err := hexID(decoded)
	if err != nil {
		return nil, err
	}
	if len(out) != wantBytes {
		return nil, fmt.Errorf("expected %d-byte hex ID, got %d bytes", wantBytes, len(out))
	}
	return out, nil
}

func hexID(decoded []byte) ([]byte, error) {
	if len(decoded) == 0 {
		return decoded, nil
	}
	b64Len := base64.StdEncoding.EncodedLen(len(decoded))
	var b64Stack [64]byte
	var b64Buf []byte
	if b64Len <= len(b64Stack) {
		b64Buf = b64Stack[:b64Len]
	} else {
		b64Buf = make([]byte, b64Len)
	}
	base64.StdEncoding.Encode(b64Buf, decoded)
	hexLen := hex.DecodedLen(b64Len)
	if hexLen <= len(decoded) {
		n, err := hex.Decode(decoded[:hexLen], b64Buf)
		if err != nil {
			return nil, err
		}
		return decoded[:n], nil
	}
	out := make([]byte, hexLen)
	n, err := hex.Decode(out, b64Buf)
	if err != nil {
		return nil, err
	}
	return out[:n], nil
}

func (r *Receiver) recordRequest(signal, encoding, result string, bytes int) {
	if r.metrics != nil {
		r.metrics.RecordOTLPRequest(signal, encoding, result, bytes)
	}
}

func (r *Receiver) recordRecords(signal, result string, count int) {
	if r.metrics != nil {
		r.metrics.RecordOTLPRecords(signal, result, count)
	}
}

func (r *Receiver) recordDropped(source, reason string, count int) {
	if r.metrics != nil {
		r.metrics.RecordDroppedRecords(source, reason, count)
	}
}

func writeLogsResponse(w http.ResponseWriter, encoding string, resp *logscollector.ExportLogsServiceResponse) {
	if encoding == "json" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if resp.PartialSuccess == nil {
			_, _ = w.Write(emptyJSONResponse)
			return
		}
		b, _ := protojson.Marshal(resp)
		_, _ = w.Write(b)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	if resp.PartialSuccess == nil {
		return
	}
	b, _ := proto.Marshal(resp)
	_, _ = w.Write(b)
}

func writeTracesResponse(w http.ResponseWriter, encoding string, resp *tracecollector.ExportTraceServiceResponse) {
	if encoding == "json" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if resp.PartialSuccess == nil {
			_, _ = w.Write(emptyJSONResponse)
			return
		}
		b, _ := protojson.Marshal(resp)
		_, _ = w.Write(b)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	if resp.PartialSuccess == nil {
		return
	}
	b, _ := proto.Marshal(resp)
	_, _ = w.Write(b)
}

func extractHTTPHeaderIndex(h http.Header, router *otlpcommon.Router) (string, error) {
	if vals := h[router.CanonicalHeaderName()]; len(vals) > 0 {
		if len(vals) > 1 {
			return "", fmt.Errorf("multiple %s headers", router.CanonicalHeaderName())
		}
		if !router.ValidateIndex(vals[0]) {
			return "", otlpcommon.ErrInvalidIndex
		}
		return vals[0], nil
	}
	if router.UseFallbackHeader() {
		if vals := h[otlpcommon.FallbackHeaderName]; len(vals) > 0 {
			if len(vals) > 1 {
				return "", fmt.Errorf("multiple %s headers", otlpcommon.FallbackHeaderName)
			}
			if !router.ValidateIndex(vals[0]) {
				return "", otlpcommon.ErrInvalidIndex
			}
			return vals[0], nil
		}
	}
	return "", nil
}

func requestEncoding(req *http.Request) (string, bool) {
	vals := req.Header["Content-Type"]
	if len(vals) == 0 {
		return "unsupported", false
	}
	raw := vals[0]
	switch raw {
	case "application/x-protobuf":
		return "protobuf", true
	case "application/json":
		return "json", true
	}
	if semi := strings.IndexByte(raw, ';'); semi >= 0 {
		raw = raw[:semi]
	}
	ct := strings.ToLower(strings.TrimSpace(raw))
	switch ct {
	case "application/x-protobuf":
		return "protobuf", true
	case "application/json":
		return "json", true
	default:
		return "unsupported", true
	}
}

func parseOTLPHTTPDurability(req *http.Request) (context.Context, error) {
	ctx := req.Context()
	if q := strings.TrimSpace(req.URL.Query().Get("durability")); q != "" {
		d, err := wal.ParseDurability(q)
		if err != nil {
			return ctx, err
		}
		return wal.WithDurability(ctx, d), nil
	}
	if h := strings.TrimSpace(req.Header.Get("X-LynxDB-Durability")); h != "" {
		d, err := wal.ParseDurability(h)
		if err != nil {
			return ctx, err
		}
		return wal.WithDurability(ctx, d), nil
	}
	if ack := strings.ToLower(strings.TrimSpace(req.Header.Get("X-Ack"))); ack != "" {
		switch ack {
		case "stored":
			return wal.WithDurability(ctx, wal.DurabilityLocalWAL), nil
		case "memory":
			return wal.WithDurability(ctx, wal.DurabilityMemory), nil
		default:
			return ctx, fmt.Errorf("invalid X-Ack value %q (want stored or memory)", ack)
		}
	}
	return ctx, nil
}
