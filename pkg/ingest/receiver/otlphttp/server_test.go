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
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
	"github.com/lynxbase/lynxdb/pkg/vec"
	logscollector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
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
}
