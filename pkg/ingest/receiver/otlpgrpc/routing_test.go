package otlpgrpc

import (
	"context"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
	logscollector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type rawBytesCodec struct{}

func (rawBytesCodec) Marshal(v any) ([]byte, error) { return v.([]byte), nil }
func (rawBytesCodec) Unmarshal(b []byte, v any) error {
	*(v.(*[]byte)) = append([]byte(nil), b...)
	return nil
}
func (rawBytesCodec) Name() string { return "proto" }

var _ encoding.Codec = rawBytesCodec{}

func startTestReceiverWithConfig(t *testing.T, cfg Config, submit otlpcommon.SubmitBatchFunc) *Receiver {
	t.Helper()
	if cfg.Listen == "" {
		cfg.Listen = "127.0.0.1:0"
	}
	r, err := New(cfg, submit, nil, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Start(ctx) }()
	r.WaitReady()
	if err := r.ReadyError(); err != nil {
		cancel()
		t.Fatalf("ReadyError: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		_ = r.Stop(context.Background())
		if err := <-done; err != nil {
			t.Fatalf("Start returned error: %v", err)
		}
	})
	return r
}

func TestReceiver_FastFailInvalidMetadataBeforeUnmarshal(t *testing.T) {
	submitCalls := 0
	r := startTestReceiver(t, func(_ context.Context, _ string, b *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		submitCalls++
		return otlpcommon.SubmitBatchResult{Accepted: b.Rows}, nil
	})
	conn := dialReceiver(t, r)
	defer conn.Close()

	// Intentionally corrupt protobuf payload: if the server unmarshaled the body
	// before validating x-lynx-index, gRPC would return codes.Internal instead of InvalidArgument.
	corruptProto := []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}

	for _, bad := range []string{"../etc", "BadUpper", "has space", ".leading", "a..b", ""} {
		t.Run("x-lynx-index="+bad, func(t *testing.T) {
			ctx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("x-lynx-index", bad))
			var out []byte
			err := conn.Invoke(ctx, logscollector.LogsService_Export_FullMethodName, corruptProto, &out, grpc.ForceCodec(rawBytesCodec{}))
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
			}
		})
	}
	if submitCalls != 0 {
		t.Fatalf("submitCalls = %d, want 0", submitCalls)
	}
}

func TestReceiver_RoutingPrecedenceAndMixedBatch(t *testing.T) {
	routing := otlpcommon.DefaultRoutingConfig()
	routing.DefaultLogsIndex = "logs-def"
	routing.Rules = []otlpcommon.RoutingRule{
		{Signal: otlpcommon.SignalLogs, AttrKey: "service.namespace", AttrValue: "prod-*", Index: "prod-logs"},
		{Signal: otlpcommon.SignalLogs, AttrKey: "scope.name", AttrValue: "gen_ai.*", Index: "genai"},
	}

	rowsByIndex := map[string]int{}
	r := startTestReceiverWithConfig(t, Config{Routing: &routing}, func(_ context.Context, index string, b *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		rowsByIndex[index] += b.Rows
		return otlpcommon.SubmitBatchResult{Accepted: b.Rows}, nil
	})
	conn := dialReceiver(t, r)
	defer conn.Close()
	client := logscollector.NewLogsServiceClient(conn)

	// Level 1: x-lynx-index metadata overrides rules and resource attributes.
	hdrCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("x-lynx-index", "hdr-idx"))
	if _, err := client.Export(hdrCtx, &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				{Key: "service.namespace", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "prod-eu"}}},
				{Key: "lynx.index", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "attr-idx"}}},
			}},
			ScopeLogs: []*logspb.ScopeLogs{{
				Scope:      &commonpb.InstrumentationScope{Name: "gen_ai.chat"},
				LogRecords: []*logspb.LogRecord{{Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "hdr"}}}},
			}},
		}},
	}); err != nil {
		t.Fatalf("Export header: %v", err)
	}

	// Mixed batch: rule match, scope match, lynx.index attr, default, and invalid lynx.index.
	resp, err := client.Export(context.Background(), &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{
			{
				Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
					{Key: "service.namespace", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "prod-us"}}},
				}},
				ScopeLogs: []*logspb.ScopeLogs{{
					LogRecords: []*logspb.LogRecord{{Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "r1"}}}},
				}},
			},
			{
				ScopeLogs: []*logspb.ScopeLogs{{
					Scope:      &commonpb.InstrumentationScope{Name: "gen_ai.agent"},
					LogRecords: []*logspb.LogRecord{{Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "r2"}}}},
				}},
			},
			{
				Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
					{Key: "lynx.index", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "attr-idx"}}},
				}},
				ScopeLogs: []*logspb.ScopeLogs{{
					LogRecords: []*logspb.LogRecord{{Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "r3"}}}},
				}},
			},
			{
				Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
					{Key: "lynx.index", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "Bad_Index"}}},
				}},
				ScopeLogs: []*logspb.ScopeLogs{{
					LogRecords: []*logspb.LogRecord{
						{Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "bad1"}}},
						{Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "bad2"}}},
					},
				}},
			},
			{
				ScopeLogs: []*logspb.ScopeLogs{{
					LogRecords: []*logspb.LogRecord{{Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "def"}}}},
				}},
			},
		},
	})
	if err != nil {
		t.Fatalf("Export mixed: %v", err)
	}
	if resp.GetPartialSuccess().GetRejectedLogRecords() != 2 {
		t.Fatalf("rejected = %d, want 2", resp.GetPartialSuccess().GetRejectedLogRecords())
	}
	if !strings.Contains(resp.GetPartialSuccess().GetErrorMessage(), "invalid destination index") {
		t.Fatalf("error message = %q", resp.GetPartialSuccess().GetErrorMessage())
	}

	want := map[string]int{
		"hdr-idx":   1,
		"prod-logs": 1,
		"genai":     1,
		"attr-idx":  1,
		"logs-def":  1,
	}
	for k, w := range want {
		if rowsByIndex[k] != w {
			t.Errorf("index %q rows = %d, want %d", k, rowsByIndex[k], w)
		}
	}
}

func TestReceiver_AuthorizeIndexMetadataAndMixed(t *testing.T) {
	var submitted []string
	r := startTestReceiverWithConfig(t, Config{
		AuthorizeIndex: func(_ context.Context, index string) bool {
			return index == "allowed"
		},
	}, func(_ context.Context, index string, b *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		submitted = append(submitted, index)
		return otlpcommon.SubmitBatchResult{Accepted: b.Rows}, nil
	})
	conn := dialReceiver(t, r)
	defer conn.Close()
	client := logscollector.NewLogsServiceClient(conn)

	// Header-routed unauthorized returns PermissionDenied.
	deniedCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("x-lynx-index", "denied"))
	if _, err := client.Export(deniedCtx, testLogsRequest("nope")); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("code = %v, want PermissionDenied (%v)", status.Code(err), err)
	}

	// Mixed attribute-routed returns PartialSuccess with unauthorized resource rejected.
	resp, err := client.Export(context.Background(), &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{
			{
				Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
					{Key: "lynx.index", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "allowed"}}},
				}},
				ScopeLogs: []*logspb.ScopeLogs{{
					LogRecords: []*logspb.LogRecord{{Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "ok"}}}},
				}},
			},
			{
				Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
					{Key: "lynx.index", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "denied"}}},
				}},
				ScopeLogs: []*logspb.ScopeLogs{{
					LogRecords: []*logspb.LogRecord{{Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "no"}}}},
				}},
			},
		},
	})
	if err != nil {
		t.Fatalf("Export mixed authz: %v", err)
	}
	if resp.GetPartialSuccess().GetRejectedLogRecords() != 1 {
		t.Fatalf("rejected = %d, want 1", resp.GetPartialSuccess().GetRejectedLogRecords())
	}
	if len(submitted) != 1 || submitted[0] != "allowed" {
		t.Fatalf("submitted = %v, want [allowed]", submitted)
	}
}
