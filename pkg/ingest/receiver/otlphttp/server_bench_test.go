package otlphttp

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
	logscollector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	tracecollector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func BenchmarkOTLPHTTP_HandleLogs(b *testing.B) {
	req1K := &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "api"}}},
			}},
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{{
					TimeUnixNano:   1763370000000000000,
					SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_INFO,
					TraceId:        []byte{0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f, 0xc6, 0x0c},
					SpanId:         []byte{0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, 0x74},
					Body:           &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: strings.Repeat("x", 900)}},
					Attributes: []*commonpb.KeyValue{
						{Key: "status", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 200}}},
					},
				}},
			}},
		}},
	}
	req100K := &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "genai"}}},
			}},
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{{
					TimeUnixNano: 1763370000000000000,
					EventName:    "gen_ai.client.inference.operation.details",
					Attributes: []*commonpb.KeyValue{
						{Key: "gen_ai.usage.input_tokens", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 12000}}},
						{Key: "cost_usd", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: 0.15}}},
					},
					Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: []*commonpb.KeyValue{
						{Key: "prompt", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: strings.Repeat("a", 50*1024)}}},
						{Key: "completion", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: strings.Repeat("b", 50*1024)}}},
					}}}},
				}},
			}},
		}},
	}

	pb1K, _ := proto.Marshal(req1K)
	json1K, _ := protojson.Marshal(req1K)
	// Replace base64 trace/span IDs in protojson with hex as real OTLP/JSON sends.
	json1K = bytes.ReplaceAll(json1K, []byte(`"W47/95gDgQPSabYzgT/GDA=="`), []byte(`"5b8efff798038103d269b633813fc60c"`))
	json1K = bytes.ReplaceAll(json1K, []byte(`"7uGbfsPBsXQ="`), []byte(`"eee19b7ec3c1b174"`))
	pb100K, _ := proto.Marshal(req100K)

	r, err := New(Config{Listen: "127.0.0.1:0"}, func(_ context.Context, _ string, batch *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		return otlpcommon.SubmitBatchResult{Accepted: batch.Rows}, nil
	}, nil, nil)
	if err != nil {
		b.Fatal(err)
	}

	for _, tc := range []struct {
		name        string
		contentType string
		payload     []byte
	}{
		{"1KiB_protobuf", "application/x-protobuf", pb1K},
		{"1KiB_json", "application/json", json1K},
		{"100KiB_protobuf", "application/x-protobuf", pb100K},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(tc.payload)))
			for b.Loop() {
				req := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewReader(tc.payload))
				req.Header.Set("Content-Type", tc.contentType)
				rr := httptest.NewRecorder()
				r.handleLogs(rr, req)
				if rr.Code != http.StatusOK {
					b.Fatalf("status = %d: %s", rr.Code, rr.Body)
				}
			}
		})
	}
}

func BenchmarkOTLPHTTP_HandleTraces(b *testing.B) {
	req1K := &tracecollector.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "agent"}}},
			}},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{
					TraceId:           []byte{0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f, 0xc6, 0x0c},
					SpanId:            []byte{0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, 0x74},
					ParentSpanId:      []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08},
					Name:              "chat gpt-5",
					Kind:              tracepb.Span_SPAN_KIND_CLIENT,
					StartTimeUnixNano: 1763370000000000000,
					EndTimeUnixNano:   1763370000050000000,
					Attributes: []*commonpb.KeyValue{
						{Key: "gen_ai.system", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "openai"}}},
						{Key: "gen_ai.usage.input_tokens", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 1200}}},
						{Key: "gen_ai.cost_usd", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: 0.015}}},
						{Key: "prompt", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: strings.Repeat("x", 700)}}},
					},
				}},
			}},
		}},
	}
	req100K := &tracecollector.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "agent"}}},
			}},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{
					TraceId:           []byte{0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f, 0xc6, 0x0c},
					SpanId:            []byte{0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, 0x74},
					Name:              "ChatCompletion",
					StartTimeUnixNano: 1763370000000000000,
					EndTimeUnixNano:   1763370000500000000,
					Attributes: []*commonpb.KeyValue{
						{Key: "openinference.span.kind", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "LLM"}}},
						{Key: "llm.token_count.prompt", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 15000}}},
						{Key: "llm.input_messages.0.message.role", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "system"}}},
						{Key: "llm.input_messages.0.message.content", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: strings.Repeat("a", 50*1024)}}},
						{Key: "llm.output_messages.0.message.role", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "assistant"}}},
						{Key: "llm.output_messages.0.message.content", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: strings.Repeat("b", 50*1024)}}},
					},
				}},
			}},
		}},
	}

	pb1K, _ := proto.Marshal(req1K)
	json1K, _ := protojson.Marshal(req1K)
	json1K = bytes.ReplaceAll(json1K, []byte(`"W47/95gDgQPSabYzgT/GDA=="`), []byte(`"5b8efff798038103d269b633813fc60c"`))
	json1K = bytes.ReplaceAll(json1K, []byte(`"7uGbfsPBsXQ="`), []byte(`"eee19b7ec3c1b174"`))
	json1K = bytes.ReplaceAll(json1K, []byte(`"AQIDBAUGBwg="`), []byte(`"0102030405060708"`))
	pb100K, _ := proto.Marshal(req100K)

	r, err := New(Config{Listen: "127.0.0.1:0"}, func(_ context.Context, _ string, batch *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		return otlpcommon.SubmitBatchResult{Accepted: batch.Rows}, nil
	}, nil, nil)
	if err != nil {
		b.Fatal(err)
	}

	for _, tc := range []struct {
		name        string
		contentType string
		payload     []byte
	}{
		{"1KiB_protobuf", "application/x-protobuf", pb1K},
		{"1KiB_json", "application/json", json1K},
		{"100KiB_protobuf", "application/x-protobuf", pb100K},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(tc.payload)))
			for b.Loop() {
				req := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewReader(tc.payload))
				req.Header.Set("Content-Type", tc.contentType)
				rr := httptest.NewRecorder()
				r.handleTraces(rr, req)
				if rr.Code != http.StatusOK {
					b.Fatalf("status = %d: %s", rr.Code, rr.Body)
				}
			}
		})
	}
}
