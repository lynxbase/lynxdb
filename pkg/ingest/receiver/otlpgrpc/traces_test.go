package otlpgrpc

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
	"github.com/lynxbase/lynxdb/pkg/vec"
	tracecollector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestDefaultMaxRecvBytesIs64MiB(t *testing.T) {
	if DefaultMaxRecvBytes != 64<<20 {
		t.Fatalf("DefaultMaxRecvBytes = %d, want %d", DefaultMaxRecvBytes, 64<<20)
	}
}

func TestReceiver_ExportTraces_ProtobufGzipPartialSuccessAndRouting(t *testing.T) {
	var seenIndex, seenSignal string
	var seenRows int
	r, err := New(Config{
		Listen:       "127.0.0.1:0",
		MaxSpanBytes: 1024,
	}, func(ctx context.Context, index string, b *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		seenIndex = index
		seenSignal = otlpcommon.SignalFromContext(ctx)
		seenRows += b.Rows
		if c := b.Lookup("fail", vec.KindString); c != nil && c.Count > 0 {
			return otlpcommon.SubmitBatchResult{}, colstore.ErrIngestBufferFull
		}
		return otlpcommon.SubmitBatchResult{Accepted: b.Rows}, nil
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Start(ctx) }()
	r.WaitReady()
	if err := r.ReadyError(); err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = r.Stop(stopCtx)
		<-done
	})

	conn := dialReceiver(t, r)
	defer conn.Close()
	client := tracecollector.NewTraceServiceClient(conn)

	// 1. Export with gzip compression + 1 valid + 1 oversized + 1 vacuous span.
	resp, err := client.Export(context.Background(), &tracecollector.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{
					{
						TraceId:           []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
						SpanId:            []byte{1, 2, 3, 4, 5, 6, 7, 8},
						Name:              "agent.step",
						StartTimeUnixNano: 1000,
						EndTimeUnixNano:   2000,
					},
					{
						Name:       "too-big",
						Attributes: []*commonpb.KeyValue{{Key: "big", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: strings.Repeat("z", 2048)}}}},
					},
					{},
				},
			}},
		}},
	}, grpc.UseCompressor(gzip.Name))
	if err != nil {
		t.Fatalf("Export traces gzip: %v", err)
	}
	if resp.GetPartialSuccess().GetRejectedSpans() != 2 {
		t.Fatalf("RejectedSpans = %d, want 2", resp.GetPartialSuccess().GetRejectedSpans())
	}
	if seenIndex != otlpcommon.DefaultTracesIndex || seenSignal != otlpcommon.SignalTraces || seenRows != 1 {
		t.Fatalf("seen index=%q signal=%q rows=%d", seenIndex, seenSignal, seenRows)
	}

	// 2. Malformed x-lynx-index metadata fast-fails in InTapHandle with InvalidArgument.
	badCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("x-lynx-index", "../bad"))
	_, err = client.Export(badCtx, &tracecollector.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{Name: "x"}}}},
		}},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("bad metadata code = %v, want InvalidArgument", status.Code(err))
	}

	// 3. Backpressure returns ResourceExhausted.
	_, err = client.Export(context.Background(), &tracecollector.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{
					Name:       "bp",
					Attributes: []*commonpb.KeyValue{{Key: "fail", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "yes"}}}},
				}},
			}},
		}},
	})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("backpressure code = %v, want ResourceExhausted", status.Code(err))
	}
}

func TestReceiver_ExportTraces_Rejects65MiBAndAccepts20MiB(t *testing.T) {
	r := startTestReceiver(t, func(_ context.Context, _ string, b *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
		return otlpcommon.SubmitBatchResult{Accepted: b.Rows}, nil
	})
	conn := dialReceiver(t, r)
	defer conn.Close()
	client := tracecollector.NewTraceServiceClient(conn)

	// 20 MiB batch (20 spans x 1 MiB each) must succeed under the 64 MiB default limit.
	chunk1M := strings.Repeat("a", 1<<20)
	spans20M := make([]*tracepb.Span, 20)
	for i := range spans20M {
		spans20M[i] = &tracepb.Span{
			Name:       "span-1m",
			Attributes: []*commonpb.KeyValue{{Key: "payload", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: chunk1M}}}},
		}
	}
	if _, err := client.Export(context.Background(), &tracecollector.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{ScopeSpans: []*tracepb.ScopeSpans{{Spans: spans20M}}}},
	}, grpc.MaxCallSendMsgSize(70<<20)); err != nil {
		t.Fatalf("20 MiB batch rejected: %v", err)
	}

	// 65 MiB batch must fail with ResourceExhausted.
	spans65M := make([]*tracepb.Span, 65)
	for i := range spans65M {
		spans65M[i] = &tracepb.Span{
			Name:       "span-1m",
			Attributes: []*commonpb.KeyValue{{Key: "payload", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: chunk1M}}}},
		}
	}
	_, err := client.Export(context.Background(), &tracecollector.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{ScopeSpans: []*tracepb.ScopeSpans{{Spans: spans65M}}}},
	}, grpc.MaxCallSendMsgSize(70<<20))
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("65 MiB batch code = %v, want ResourceExhausted (err=%v)", status.Code(err), err)
	}
}
