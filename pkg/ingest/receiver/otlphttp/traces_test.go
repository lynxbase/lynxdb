package otlphttp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
	"github.com/lynxbase/lynxdb/pkg/vec"
	tracecollector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const otlpTracesJSON = `{
  "resourceSpans": [{
    "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "agent-runner"}}]},
    "scopeSpans": [{
      "scope": {"name": "openinference.instrumentation.langchain", "version": "0.1.0"},
      "spans": [{
        "traceId": "5B8EFFF798038103D269B633813FC60C",
        "spanId": "eee19b7ec3c1b174",
        "parentSpanId": "0102030405060708",
        "name": "llm.invoke",
        "kind": 3,
        "startTimeUnixNano": "1736928000000000000",
        "endTimeUnixNano": "1736928000250000000",
        "status": {"code": 1},
        "attributes": [
          {"key": "openinference.span.kind", "value": {"stringValue": "LLM"}},
          {"key": "llm.model_name", "value": {"stringValue": "gpt-5"}},
          {"key": "llm.token_count.prompt", "value": {"intValue": "420"}},
          {"key": "llm.input_messages.0.message.role", "value": {"stringValue": "user"}},
          {"key": "llm.input_messages.0.message.content", "value": {"stringValue": "hello"}}
        ],
        "links": [{
          "traceId": "0102030405060708090A0B0C0D0E0F10",
          "spanId": "FEDCBA9876543210"
        }],
        "unknownFutureField": true
      }]
    }]
  }]
}`

func TestHandler_TracesProtobufAndJSON(t *testing.T) {
	var submitted []capturedBatch
	r := newTestReceiver(t, &submitted)

	// 1. OTLP/JSON with uppercase/lowercase hex traceId, spanId, parentSpanId, and links.
	rr := post(r, "/v1/traces", "application/json; charset=utf-8", []byte(otlpTracesJSON))
	if rr.Code != http.StatusOK || rr.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("JSON status = %d ct=%q body=%s", rr.Code, rr.Header().Get("Content-Type"), rr.Body)
	}
	if len(submitted) != 1 || submitted[0].index != otlpcommon.DefaultTracesIndex || submitted[0].batch.Rows != 1 {
		t.Fatalf("submitted = %+v", submitted)
	}
	b := submitted[0].batch
	for path, want := range map[string]string{
		"trace_id":              "5b8efff798038103d269b633813fc60c",
		"span_id":               "eee19b7ec3c1b174",
		"parent_span_id":        "0102030405060708",
		"record_type":           "span",
		"name":                  "llm.invoke",
		"span.kind":             "SPAN_KIND_CLIENT",
		"status.code":           "STATUS_CODE_OK",
		"service.name":          "agent-runner",
		"gen_ai.operation.name": "chat",
		"gen_ai.request.model":  "gpt-5",
	} {
		if got, ok := strField(b, path, 0); !ok || got != want {
			t.Errorf("%s = %q (ok=%v), want %q", path, got, ok, want)
		}
	}
	if got, ok := intField(b, "duration_ns", 0); !ok || got != 250_000_000 {
		t.Errorf("duration_ns = %d (ok=%v), want 250000000", got, ok)
	}
	if got, ok := intField(b, "gen_ai.usage.input_tokens", 0); !ok || got != 420 {
		t.Errorf("input_tokens = %d (ok=%v), want 420", got, ok)
	}
	if col := b.Lookup("span.links", vec.KindVariant); col == nil {
		t.Fatal("missing span.links column")
	} else {
		raw, err := variant.AppendJSON(nil, col.Bytes(0))
		if err != nil {
			t.Fatal(err)
		}
		var links []map[string]any
		if err := json.Unmarshal(raw, &links); err != nil {
			t.Fatal(err)
		}
		if len(links) != 1 || links[0]["trace_id"] != "0102030405060708090a0b0c0d0e0f10" || links[0]["span_id"] != "fedcba9876543210" {
			t.Fatalf("links = %v", links)
		}
	}

	// 2. OTLP/protobuf.
	pbBody, err := proto.Marshal(&tracecollector.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{
					TraceId:           []byte{0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f, 0xc6, 0x0c},
					SpanId:            []byte{0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, 0x74},
					Name:              "pb-span",
					StartTimeUnixNano: 1736928000000000000,
					EndTimeUnixNano:   1736928000100000000,
				}},
			}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	rr = post(r, "/v1/traces", "application/x-protobuf", pbBody)
	if rr.Code != http.StatusOK || rr.Header().Get("Content-Type") != "application/x-protobuf" {
		t.Fatalf("protobuf status = %d ct=%q", rr.Code, rr.Header().Get("Content-Type"))
	}
	if len(submitted) != 2 {
		t.Fatalf("submitted = %d, want 2", len(submitted))
	}
}

func TestHandler_TracesJSON_RejectsMalformedHexIDs(t *testing.T) {
	cases := []struct {
		name string
		old  string
		bad  string
	}{
		{"base64_span_id", `"eee19b7ec3c1b174"`, `"7uGbfsPBsXQ="`},
		{"short_trace_id", `"5B8EFFF798038103D269B633813FC60C"`, `"5b8efff7"`},
		{"non_hex_parent_span_id", `"0102030405060708"`, `"zzzzzzzzzzzzzzzz"`},
		{"short_link_trace_id", `"0102030405060708090A0B0C0D0E0F10"`, `"0102030405060708"`},
		{"short_link_span_id", `"FEDCBA9876543210"`, `"fedc"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var submitted []capturedBatch
			r := newTestReceiver(t, &submitted)
			var refused int
			r.cfg.RecordRefused = func(n int) { refused += n }
			body := strings.Replace(otlpTracesJSON, tc.old, tc.bad, 1)

			rr := post(r, "/v1/traces", "application/json", []byte(body))
			if rr.Code != http.StatusBadRequest || len(submitted) != 0 {
				t.Fatalf("%s: status = %d submitted = %d, want 400 and 0 (body=%s)", tc.name, rr.Code, len(submitted), rr.Body)
			}
			if refused != 1 {
				t.Errorf("%s: refused = %d, want 1", tc.name, refused)
			}
		})
	}
}

func TestHandler_TracesPartialSuccessOversizedAndSubmitError(t *testing.T) {
	var seenBatch *shred.Batch
	r, err := New(Config{Listen: "127.0.0.1:0", MaxSpanBytes: 512}, func(_ context.Context, _ string, b *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		seenBatch = b
		return otlpcommon.SubmitBatchResult{Accepted: b.Rows - 1, Refused: 1, Reason: "records older than index retention"}, nil
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	req := &tracecollector.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{
					{Name: "live", StartTimeUnixNano: 1000},
					{Name: "expired", StartTimeUnixNano: 2000},
					{Name: "huge", StartTimeUnixNano: 3000, Attributes: []*commonpb.KeyValue{{Key: "blob", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: strings.Repeat("a", 2048)}}}}},
					{}, // vacuous
				},
			}},
		}},
	}
	pbBody, _ := proto.Marshal(req)
	rr := post(r, "/v1/traces", "application/x-protobuf", pbBody)
	if rr.Code != http.StatusOK {
		t.Fatalf("pb status = %d: %s", rr.Code, rr.Body)
	}
	var pbResp tracecollector.ExportTraceServiceResponse
	if err := proto.Unmarshal(rr.Body.Bytes(), &pbResp); err != nil {
		t.Fatal(err)
	}
	if pbResp.GetPartialSuccess().GetRejectedSpans() != 3 {
		t.Fatalf("pb RejectedSpans = %d, want 3 (msg=%q)", pbResp.GetPartialSuccess().GetRejectedSpans(), pbResp.GetPartialSuccess().GetErrorMessage())
	}

	jsonBody, _ := protojson.Marshal(req)
	rr = post(r, "/v1/traces", "application/json", jsonBody)
	if rr.Code != http.StatusOK {
		t.Fatalf("json status = %d: %s", rr.Code, rr.Body)
	}
	var jsonResp tracecollector.ExportTraceServiceResponse
	if err := protojson.Unmarshal(rr.Body.Bytes(), &jsonResp); err != nil {
		t.Fatal(err)
	}
	if jsonResp.GetPartialSuccess().GetRejectedSpans() != 3 {
		t.Fatalf("json RejectedSpans = %d, want 3", jsonResp.GetPartialSuccess().GetRejectedSpans())
	}
	if seenBatch == nil || seenBatch.Rows != 0 {
		t.Fatalf("batch not released back to pool: %v", seenBatch)
	}

	// Submit error returns 503 Retry-After: 1 and releases batch.
	rErr, err := New(Config{Listen: "127.0.0.1:0"}, func(_ context.Context, _ string, b *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		seenBatch = b
		return otlpcommon.SubmitBatchResult{}, errors.New("storage unavailable")
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	rr = post(rErr, "/v1/traces", "application/json", []byte(otlpTracesJSON))
	if rr.Code != http.StatusServiceUnavailable || rr.Header().Get("Retry-After") != "1" {
		t.Fatalf("submit error: code=%d retry=%q", rr.Code, rr.Header().Get("Retry-After"))
	}
	if seenBatch == nil || seenBatch.Rows != 0 {
		t.Fatalf("batch not released on error: %v", seenBatch)
	}
}
