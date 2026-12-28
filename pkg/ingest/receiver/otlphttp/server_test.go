package otlphttp

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ingest/limits"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
	"github.com/lynxbase/lynxdb/pkg/vec"
	logscollector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	tracecollector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type capturedBatch struct {
	index string
	batch *shred.Batch
}

func newTestReceiver(t *testing.T, submitted *[]capturedBatch) *Receiver {
	t.Helper()
	r, err := New(Config{Listen: "127.0.0.1:0"}, func(_ context.Context, index string, b *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		clone := shred.NewBatch(shred.Options{})
		b.CopyRows(clone, 0, b.Rows)
		*submitted = append(*submitted, capturedBatch{index: index, batch: clone})
		return otlpcommon.SubmitBatchResult{Accepted: b.Rows}, nil
	}, nil, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r
}

func strField(b *shred.Batch, path string, row int) (string, bool) {
	c := b.Lookup(path, vec.KindString)
	if c == nil {
		return "", false
	}
	i, ok := c.ValueAt(row)
	if !ok {
		return "", false
	}
	return string(c.Bytes(i)), true
}

func intField(b *shred.Batch, path string, row int) (int64, bool) {
	c := b.Lookup(path, vec.KindInt)
	if c == nil {
		return 0, false
	}
	i, ok := c.ValueAt(row)
	if !ok {
		return 0, false
	}
	return c.Ints[i], true
}

func post(r *Receiver, path, contentType string, body []byte) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	rr := httptest.NewRecorder()
	r.server.Handler.ServeHTTP(rr, req)
	return rr
}

func TestHandler_LogsProtobuf_SubmitsEvents(t *testing.T) {
	var submitted []capturedBatch
	r := newTestReceiver(t, &submitted)
	body, err := proto.Marshal(&logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{{
					TraceId: []byte{0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f, 0xc6, 0x0c},
					Body:    &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "hello"}},
				}},
			}},
		}},
	})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	rr := post(r, "/v1/logs", "application/x-protobuf", body)

	if rr.Code != http.StatusOK || rr.Header().Get("Content-Type") != "application/x-protobuf" {
		t.Fatalf("status = %d, content type %q", rr.Code, rr.Header().Get("Content-Type"))
	}
	if len(submitted) != 1 || submitted[0].batch.Rows != 1 {
		t.Fatalf("submitted = %d batches, want 1 row", len(submitted))
	}
	if got, _ := strField(submitted[0].batch, "trace_id", 0); got != "5b8efff798038103d269b633813fc60c" {
		t.Fatalf("trace_id = %q", got)
	}
}

// otlpJSON is a request as an OpenTelemetry SDK writes it: hex trace and
// span IDs, an integer severity, 64-bit integers as strings, and a field
// that this version of the protocol does not know.
const otlpJSON = `{
  "resourceLogs": [{
    "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]},
    "scopeLogs": [{
      "scope": {"name": "app.logger", "version": "1.2.0"},
      "logRecords": [{
        "timeUnixNano": "1736928000000000000",
        "severityNumber": 17,
        "traceId": "5B8EFFF798038103D269B633813FC60C",
        "spanId": "eee19b7ec3c1b174",
        "body": {"stringValue": "payment failed"},
        "attributes": [{"key": "order.id", "value": {"intValue": "42"}}],
        "eventName": "payment.failure",
        "someFutureField": {"x": 1}
      }]
    }]
  }]
}`

func TestHandler_LogsJSON_MapsLikeProtobuf(t *testing.T) {
	var submitted []capturedBatch
	r := newTestReceiver(t, &submitted)

	rr := post(r, "/v1/logs", "application/json; charset=utf-8", []byte(otlpJSON))

	if rr.Code != http.StatusOK || rr.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("status = %d, content type %q: %s", rr.Code, rr.Header().Get("Content-Type"), rr.Body)
	}
	if len(submitted) != 1 || submitted[0].batch.Rows != 1 {
		t.Fatalf("submitted = %d batches, want 1 row", len(submitted))
	}
	b := submitted[0].batch
	if got := time.Unix(0, b.Times[0]); !got.Equal(time.Unix(1736928000, 0)) {
		t.Fatalf("time = %v, want %v", got, time.Unix(1736928000, 0))
	}
	for field, want := range map[string]string{
		"_raw":          "payment failed",
		"source":        "checkout",
		"sourcetype":    "otlp",
		"level":         "error",
		"trace_id":      "5b8efff798038103d269b633813fc60c",
		"span_id":       "eee19b7ec3c1b174",
		"scope.name":    "app.logger",
		"scope.version": "1.2.0",
		"event.name":    "payment.failure",
	} {
		if got, ok := strField(b, field, 0); !ok || got != want {
			t.Errorf("%s = %q (ok=%v), want %q", field, got, ok, want)
		}
	}
	if got, ok := intField(b, "order.id", 0); !ok || got != 42 {
		t.Errorf("order.id = %d (ok=%v), want 42", got, ok)
	}
}

func TestHandler_LogsJSON_RefusesIDsThatAreNotHex(t *testing.T) {
	var submitted []capturedBatch
	r := newTestReceiver(t, &submitted)
	var refused int
	r.cfg.RecordRefused = func(n int) { refused += n }
	body := strings.Replace(otlpJSON, `"eee19b7ec3c1b174"`, `"7uGbfsPBsXQ="`, 1)

	rr := post(r, "/v1/logs", "application/json", []byte(body))

	if refused != 1 {
		t.Errorf("refused %d records, want 1", refused)
	}
	if rr.Code != http.StatusBadRequest || len(submitted) != 0 {
		t.Fatalf("status = %d, submitted %d; want 400 and none", rr.Code, len(submitted))
	}
}

func TestHandler_LogsRefusesOtherContentTypes(t *testing.T) {
	for _, contentType := range []string{"", "text/plain", "application/protobuf"} {
		var submitted []capturedBatch
		r := newTestReceiver(t, &submitted)

		rr := post(r, "/v1/logs", contentType, []byte(otlpJSON))

		if rr.Code != http.StatusUnsupportedMediaType || len(submitted) != 0 {
			t.Errorf("content type %q: status = %d, submitted %d; want 415 and none", contentType, rr.Code, len(submitted))
		}
	}
}

func TestHandler_MetricsIsNotFound(t *testing.T) {
	for _, contentType := range []string{"application/x-protobuf", "application/json"} {
		r := newTestReceiver(t, new([]capturedBatch))

		rr := post(r, "/v1/metrics", contentType, []byte(`{}`))

		if rr.Code != http.StatusNotFound {
			t.Errorf("/v1/metrics (%s): status = %d, want 404", contentType, rr.Code)
		}
	}
}

func TestHandler_PartialSuccessJSONAndProtobuf(t *testing.T) {
	r, err := New(Config{Listen: "127.0.0.1:0"}, func(_ context.Context, _ string, b *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		return otlpcommon.SubmitBatchResult{Accepted: b.Rows - 1, Refused: 1, Reason: "records older than index retention"}, nil
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	req := &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{
					{Attributes: []*commonpb.KeyValue{{Key: "k", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "live"}}}}},
					{Attributes: []*commonpb.KeyValue{{Key: "k", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "expired"}}}}},
					{}, // vacuous
				},
			}},
		}},
	}

	pbBody, err := proto.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	rr := post(r, "/v1/logs", "application/x-protobuf", pbBody)
	if rr.Code != http.StatusOK {
		t.Fatalf("pb status = %d: %s", rr.Code, rr.Body)
	}
	var pbResp logscollector.ExportLogsServiceResponse
	if err := proto.Unmarshal(rr.Body.Bytes(), &pbResp); err != nil {
		t.Fatal(err)
	}
	if pbResp.GetPartialSuccess().GetRejectedLogRecords() != 2 {
		t.Fatalf("pb rejected = %d, want 2", pbResp.GetPartialSuccess().GetRejectedLogRecords())
	}

	jsonBody, err := protojson.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	rr = post(r, "/v1/logs", "application/json", jsonBody)
	if rr.Code != http.StatusOK {
		t.Fatalf("json status = %d: %s", rr.Code, rr.Body)
	}
	var jsonResp logscollector.ExportLogsServiceResponse
	if err := protojson.Unmarshal(rr.Body.Bytes(), &jsonResp); err != nil {
		t.Fatal(err)
	}
	if jsonResp.GetPartialSuccess().GetRejectedLogRecords() != 2 {
		t.Fatalf("json rejected = %d, want 2 (%s)", jsonResp.GetPartialSuccess().GetRejectedLogRecords(), rr.Body)
	}
}

func TestHandler_SubmitErrorReturns503AndReleasesBatch(t *testing.T) {
	var seenBatch *shred.Batch
	r, err := New(Config{Listen: "127.0.0.1:0"}, func(_ context.Context, _ string, b *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		seenBatch = b
		return otlpcommon.SubmitBatchResult{}, errors.New("storage unavailable")
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	rr := post(r, "/v1/logs", "application/json", []byte(`{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"attributes":[{"key":"a","value":{"stringValue":"b"}}]}]}]}]}`))
	if rr.Code != http.StatusServiceUnavailable || rr.Header().Get("Retry-After") != "1" {
		t.Fatalf("status = %d Retry-After = %q, want 503 and 1", rr.Code, rr.Header().Get("Retry-After"))
	}
	// After handleLogs returns, defer ReleaseBatches must have called shred.Put, which resets Rows to 0.
	if seenBatch == nil || seenBatch.Rows != 0 {
		t.Fatalf("expected batch to be reset and returned to pool on error, Rows = %v", seenBatch)
	}
}

func TestBackpressureRetryAfter(t *testing.T) {
	r, err := New(Config{Listen: "127.0.0.1:0"}, func(context.Context, string, *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		return otlpcommon.SubmitBatchResult{}, &colstore.BackpressureError{RetryAfter: 2100 * time.Millisecond}
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	w := post(r, "/v1/logs", "application/json", []byte(`{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"body":{"stringValue":"a"}}]}]}]}`))
	if w.Code != 429 || w.Header().Get("Retry-After") != "3" {
		t.Fatalf("got %d %v %s", w.Code, w.Header(), w.Body.String())
	}
	if ct := w.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("429 Content-Type = %q, want application/json", ct)
	}
	var st statuspb.Status
	if err := protojson.Unmarshal(w.Body.Bytes(), &st); err != nil {
		t.Fatalf("429 body is not google.rpc.Status JSON: %v (%s)", err, w.Body.String())
	}
	if st.Code != int32(codes.ResourceExhausted) {
		t.Fatalf("429 status code = %d, want ResourceExhausted (%d)", st.Code, codes.ResourceExhausted)
	}
}

func TestHandler_ErrorsReturnGoogleRPCStatus(t *testing.T) {
	var submitted []capturedBatch
	r := newTestReceiver(t, &submitted)

	// Invalid protobuf trace payload -> 400 with protobuf google.rpc.Status.
	w := post(r, "/v1/traces", "application/x-protobuf", []byte{0xff})
	if w.Code != http.StatusBadRequest {
		t.Fatalf("invalid protobuf: status=%d, want 400", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); ct != "application/x-protobuf" {
		t.Fatalf("invalid protobuf Content-Type = %q, want application/x-protobuf", ct)
	}
	var pbSt statuspb.Status
	if err := proto.Unmarshal(w.Body.Bytes(), &pbSt); err != nil {
		t.Fatalf("unmarshal protobuf Status: %v", err)
	}
	if pbSt.Code != int32(codes.InvalidArgument) || pbSt.Message == "" {
		t.Fatalf("protobuf Status = %+v, want InvalidArgument with message", &pbSt)
	}

	// Invalid JSON log traceId -> 400 with JSON google.rpc.Status.
	w = post(r, "/v1/logs", "application/json", []byte(`{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"traceId":"zzzz","body":{"stringValue":"x"}}]}]}]}`))
	if w.Code != http.StatusBadRequest || w.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("invalid json: status=%d ct=%q body=%s", w.Code, w.Header().Get("Content-Type"), w.Body.String())
	}
	var jsonSt statuspb.Status
	if err := protojson.Unmarshal(w.Body.Bytes(), &jsonSt); err != nil {
		t.Fatalf("unmarshal JSON Status: %v (%s)", err, w.Body.String())
	}
	if jsonSt.Code != int32(codes.InvalidArgument) {
		t.Fatalf("JSON Status code = %d, want InvalidArgument", jsonSt.Code)
	}
}

func TestHandler_LogsJSON_RejectsShortTraceAndSpanIDs(t *testing.T) {
	var submitted []capturedBatch
	r := newTestReceiver(t, &submitted)

	for name, body := range map[string]string{
		"short_trace_id": `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"traceId":"abcd","body":{"stringValue":"badid"}}]}]}]}`,
		"short_span_id":  `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"spanId":"abcd","body":{"stringValue":"badid"}}]}]}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			w := post(r, "/v1/logs", "application/json", []byte(body))
			if w.Code != http.StatusBadRequest {
				t.Fatalf("%s: status = %d, want 400; body=%s", name, w.Code, w.Body.String())
			}
		})
	}
	if len(submitted) != 0 {
		t.Fatalf("submitted = %d, want 0", len(submitted))
	}
}

func TestHandler_RejectsUint64OverflowTimestampsWithPartialSuccess(t *testing.T) {
	var submitted []capturedBatch
	r := newTestReceiver(t, &submitted)

	// Overflow log timestamp (> MaxInt64) must be rejected via partialSuccess, never wrapped negative.
	logBody := `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"timeUnixNano":"18446744073709551615","body":{"stringValue":"overflow"}}]}]}]}`
	w := post(r, "/v1/logs", "application/json", []byte(logBody))
	if w.Code != http.StatusOK {
		t.Fatalf("logs overflow: status=%d body=%s", w.Code, w.Body.String())
	}
	var logResp logscollector.ExportLogsServiceResponse
	if err := protojson.Unmarshal(w.Body.Bytes(), &logResp); err != nil {
		t.Fatal(err)
	}
	if logResp.GetPartialSuccess().GetRejectedLogRecords() != 1 {
		t.Fatalf("logs partialSuccess = %+v, want rejectedLogRecords=1", logResp.GetPartialSuccess())
	}

	// Overflow span timestamp (> MaxInt64) must be rejected via partialSuccess.
	spanBody := `{"resourceSpans":[{"scopeSpans":[{"spans":[{"name":"overflow","traceId":"0123456789abcdef0123456789abcdef","spanId":"0123456789abcdef","startTimeUnixNano":"18446744073709551614","endTimeUnixNano":"18446744073709551615"}]}]}]}`
	w = post(r, "/v1/traces", "application/json", []byte(spanBody))
	if w.Code != http.StatusOK {
		t.Fatalf("traces overflow: status=%d body=%s", w.Code, w.Body.String())
	}
	var traceResp tracecollector.ExportTraceServiceResponse
	if err := protojson.Unmarshal(w.Body.Bytes(), &traceResp); err != nil {
		t.Fatal(err)
	}
	if traceResp.GetPartialSuccess().GetRejectedSpans() != 1 {
		t.Fatalf("traces partialSuccess = %+v, want rejectedSpans=1", traceResp.GetPartialSuccess())
	}
	if len(submitted) != 0 {
		t.Fatalf("submitted = %d, want 0 (no overflow records stored)", len(submitted))
	}
}

func TestHandler_PreservesScopeAttributesOnLogsAndTraces(t *testing.T) {
	var submitted []capturedBatch
	r := newTestReceiver(t, &submitted)
	defer func() {
		for _, cb := range submitted {
			shred.Put(cb.batch)
		}
	}()

	logBody := `{"resourceLogs":[{"scopeLogs":[{"scope":{"name":"testscope","version":"1.2","attributes":[{"key":"attr","value":{"stringValue":"scopeval"}}]},"logRecords":[{"body":{"stringValue":"hello"}}]}]}]}`
	if w := post(r, "/v1/logs", "application/json", []byte(logBody)); w.Code != http.StatusOK {
		t.Fatalf("logs: %d %s", w.Code, w.Body.String())
	}
	spanBody := `{"resourceSpans":[{"scopeSpans":[{"scope":{"name":"testscope","version":"1.2","attributes":[{"key":"attr","value":{"stringValue":"scopeval"}}]},"spans":[{"name":"op","traceId":"0123456789abcdef0123456789abcdef","spanId":"0123456789abcdef"}]}]}]}`
	if w := post(r, "/v1/traces", "application/json", []byte(spanBody)); w.Code != http.StatusOK {
		t.Fatalf("traces: %d %s", w.Code, w.Body.String())
	}
	if len(submitted) != 2 {
		t.Fatalf("submitted = %d, want 2", len(submitted))
	}
	for i, cb := range submitted {
		name, _ := strField(cb.batch, "scope.name", 0)
		ver, _ := strField(cb.batch, "scope.version", 0)
		attr, ok := strField(cb.batch, "scope.attributes.attr", 0)
		if name != "testscope" || ver != "1.2" || !ok || attr != "scopeval" {
			t.Fatalf("batch %d: name=%q ver=%q attr=%q(%v), want testscope/1.2/scopeval", i, name, ver, attr, ok)
		}
	}
}

func TestHandler_LimitEncodingAndRouteErrorsReturnGoogleRPCStatus(t *testing.T) {
	r, err := New(Config{
		Listen: "127.0.0.1:0",
		Limits: limits.Config{
			MaxCompressedBytes:   32,
			MaxDecompressedBytes: 64,
		},
	}, func(_ context.Context, _ string, b *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		return otlpcommon.SubmitBatchResult{Accepted: b.Rows}, nil
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	assertStatus := func(t *testing.T, rr *httptest.ResponseRecorder, wantHTTP int, ct string, wantCode codes.Code) {
		t.Helper()
		if rr.Code != wantHTTP {
			t.Fatalf("status = %d, want %d; body=%q", rr.Code, wantHTTP, rr.Body.String())
		}
		if gotCT := rr.Header().Get("Content-Type"); gotCT != ct {
			t.Fatalf("Content-Type = %q, want %q", gotCT, ct)
		}
		var st statuspb.Status
		if ct == "application/x-protobuf" {
			if err := proto.Unmarshal(rr.Body.Bytes(), &st); err != nil {
				t.Fatalf("unmarshal protobuf Status: %v", err)
			}
		} else {
			if err := protojson.Unmarshal(rr.Body.Bytes(), &st); err != nil {
				t.Fatalf("unmarshal JSON Status: %v (body=%q)", err, rr.Body.String())
			}
		}
		if codes.Code(st.GetCode()) != wantCode || st.GetMessage() == "" {
			t.Fatalf("Status = {code:%d msg:%q}, want code=%d non-empty msg", st.GetCode(), st.GetMessage(), wantCode)
		}
	}

	for _, ct := range []string{"application/json", "application/x-protobuf"} {
		t.Run("413_compressed_"+ct, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewReader(bytes.Repeat([]byte("a"), 100)))
			req.Header.Set("Content-Type", ct)
			rr := httptest.NewRecorder()
			r.server.Handler.ServeHTTP(rr, req)
			assertStatus(t, rr, http.StatusRequestEntityTooLarge, ct, codes.ResourceExhausted)
		})
		t.Run("400_bad_encoding_"+ct, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/logs", strings.NewReader("{}"))
			req.Header.Set("Content-Type", ct)
			req.Header.Set("Content-Encoding", "deflate")
			rr := httptest.NewRecorder()
			r.server.Handler.ServeHTTP(rr, req)
			assertStatus(t, rr, http.StatusBadRequest, ct, codes.InvalidArgument)
		})
		t.Run("400_corrupt_gzip_"+ct, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/logs", strings.NewReader("not-gzip"))
			req.Header.Set("Content-Type", ct)
			req.Header.Set("Content-Encoding", "gzip")
			rr := httptest.NewRecorder()
			r.server.Handler.ServeHTTP(rr, req)
			assertStatus(t, rr, http.StatusBadRequest, ct, codes.InvalidArgument)
		})
		t.Run("404_metrics_"+ct, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/metrics", strings.NewReader("{}"))
			req.Header.Set("Content-Type", ct)
			rr := httptest.NewRecorder()
			r.server.Handler.ServeHTTP(rr, req)
			assertStatus(t, rr, http.StatusNotFound, ct, codes.Unimplemented)
		})
		t.Run("405_get_logs_"+ct, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/v1/logs", nil)
			req.Header.Set("Content-Type", ct)
			rr := httptest.NewRecorder()
			r.server.Handler.ServeHTTP(rr, req)
			assertStatus(t, rr, http.StatusMethodNotAllowed, ct, codes.Unimplemented)
			if rr.Header().Get("Allow") != http.MethodPost {
				t.Fatalf("Allow = %q, want POST", rr.Header().Get("Allow"))
			}
		})
	}
}
