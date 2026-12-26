package rest

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net/http"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
	logscollector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	tracecollector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding/gzip"
	"google.golang.org/protobuf/proto"
)

func TestIndexPresetTraces_CreatePersistConflictOverride(t *testing.T) {
	t.Parallel()
	cfg := Config{DataDir: t.TempDir()}
	srv, stop := startTestServerWithConfig(t, cfg)
	base := "http://" + srv.Addr() + "/api/v1/indexes/"

	// 1. PUT /api/v1/indexes/traces {"preset": "traces"} creates with 6h partition + sort_key ["trace_id"] + flags.
	code, reply := call(t, http.MethodPut, base+"traces", `{"preset":"traces"}`)
	if code != http.StatusCreated {
		t.Fatalf("PUT preset traces: %d %v", code, reply)
	}
	data := reply["data"].(map[string]any)
	if data["partition"] != "6h0m0s" {
		t.Errorf("partition = %v, want 6h0m0s", data["partition"])
	}
	if !reflect.DeepEqual(data["sort_key"], []any{"trace_id"}) {
		t.Errorf("sort_key = %v, want [trace_id]", data["sort_key"])
	}
	for _, flag := range []string{"part_dictionary", "zstd_dict", "word_index", "ngram_filter", "fold_indexed_attributes"} {
		if data[flag] != true {
			t.Errorf("%s = %v, want true", flag, data[flag])
		}
	}

	// 2. Repeated identical PUT is idempotent (200).
	if code, reply := call(t, http.MethodPut, base+"traces", `{"preset":"traces"}`); code != http.StatusOK {
		t.Fatalf("repeated PUT preset traces: %d %v", code, reply)
	}

	// 3. Conflicting PUT returns 409 CONFLICT.
	for _, conflictBody := range []string{`{"partition":"1h"}`, `{"sort_key":[]}`, `{"part_dictionary":false}`, `{"zstd_dict":false}`, `{"zstd_dict_size":32768}`, `{"fold_indexed_attributes":false}`} {
		code, reply := call(t, http.MethodPut, base+"traces", conflictBody)
		if code != http.StatusConflict {
			t.Fatalf("conflict PUT %s: code = %d, want 409 (%v)", conflictBody, code, reply)
		}
	}

	// 4. Invalid preset returns 400.
	if code, reply := call(t, http.MethodPut, base+"badpreset", `{"preset":"does_not_exist"}`); code != http.StatusBadRequest {
		t.Fatalf("invalid preset: code = %d, want 400 (%v)", code, reply)
	}

	if code, _ := call(t, http.MethodPut, base+"baddict", `{"zstd_dict_size":114689}`); code != http.StatusBadRequest {
		t.Fatalf("invalid dictionary size: %d", code)
	}

	// 5. Explicit user fields override preset defaults.
	code, reply = call(t, http.MethodPut, base+"traces_1h", `{"preset":"traces","partition":"1h","zstd_dict":false,"zstd_dict_size":32768}`)
	if code != http.StatusCreated {
		t.Fatalf("override PUT: %d %v", code, reply)
	}
	d1h := reply["data"].(map[string]any)
	if d1h["zstd_dict"] != false || d1h["zstd_dict_size"] != float64(32768) || d1h["partition"] != "1h0m0s" || !reflect.DeepEqual(d1h["sort_key"], []any{"trace_id"}) {
		t.Fatalf("override settings = %v", d1h)
	}
	stop()

	// 6. Persisted across restart.
	srv, stop = startTestServerWithConfig(t, cfg)
	defer stop()
	code, reply = call(t, http.MethodGet, "http://"+srv.Addr()+"/api/v1/indexes/traces", "")
	if code != http.StatusOK {
		t.Fatalf("GET after restart: %d %v", code, reply)
	}
	after := reply["data"].(map[string]any)
	if after["zstd_dict"] != true || after["zstd_dict_size"] != float64(65536) || after["partition"] != "6h0m0s" || !reflect.DeepEqual(after["sort_key"], []any{"trace_id"}) || after["fold_indexed_attributes"] != true {
		t.Fatalf("persisted settings after restart = %v", after)
	}
}

func makeTraceID(seed uint64) []byte {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], 0x5b8efff798038103)
	binary.BigEndian.PutUint64(b[8:], seed)
	return b[:]
}

func makeSpanID(id uint64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], id)
	return b[:]
}

func TestOTLPTraces_EndToEndTrajectoryAndDelayedScores(t *testing.T) {
	t.Parallel()
	cfg := config.DefaultConfig()
	cfg.Ingest.OTLP.HTTPListen = "127.0.0.1:0"
	cfg.Ingest.OTLP.GRPCListen = "127.0.0.1:0"
	srv, stop := startTestServerWithConfig(t, Config{
		Retention: 24 * time.Hour,
		Ingest:    cfg.Ingest,
	})
	defer stop()

	now := time.Now().UTC().Truncate(time.Second)
	targetTraceID := makeTraceID(42)
	targetTraceHex := hex.EncodeToString(targetTraceID)

	// Build a 2,000-span trajectory for targetTraceID plus background traces,
	// ingested across OTLP/gRPC (gzip) and OTLP/HTTP (protobuf + JSON).
	const totalTreeSpans = 2000
	grpcSpans := make([]*tracepb.Span, 0, totalTreeSpans-2)
	for i := 1; i <= totalTreeSpans-2; i++ {
		var parent []byte
		if i > 1 {
			parent = makeSpanID(uint64(i / 2))
		}
		st := now.Add(time.Duration(i) * time.Millisecond)
		grpcSpans = append(grpcSpans, &tracepb.Span{
			TraceId:           targetTraceID,
			SpanId:            makeSpanID(uint64(i)),
			ParentSpanId:      parent,
			Name:              fmt.Sprintf("step-%04d", i),
			Kind:              tracepb.Span_SPAN_KIND_CLIENT,
			StartTimeUnixNano: uint64(st.UnixNano()),
			EndTimeUnixNano:   uint64(st.Add(15 * time.Millisecond).UnixNano()),
			Status:            &tracepb.Status{Code: tracepb.Status_STATUS_CODE_OK},
			Attributes: []*commonpb.KeyValue{
				{Key: "openinference.span.kind", Value: otlpStr("LLM")},
				{Key: "llm.model_name", Value: otlpStr("gpt-5")},
				{Key: "gen_ai.agent.name", Value: otlpStr("coding-agent")},
				{Key: "llm.token_count.prompt", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 100}}},
				{Key: "llm.token_count.completion", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 25}}},
				{Key: "llm.cost.total", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: 0.001}}},
			},
		})
	}
	// Add 100 noise spans from other traces.
	for n := 1; n <= 100; n++ {
		st := now.Add(time.Duration(n) * time.Millisecond)
		grpcSpans = append(grpcSpans, &tracepb.Span{
			TraceId:           makeTraceID(uint64(1000 + n)),
			SpanId:            makeSpanID(uint64(10000 + n)),
			Name:              "other-trace",
			StartTimeUnixNano: uint64(st.UnixNano()),
			EndTimeUnixNano:   uint64(st.Add(5 * time.Millisecond).UnixNano()),
		})
	}

	conn, err := grpc.NewClient("passthrough:///"+srv.OTLPGRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := tracecollector.NewTraceServiceClient(conn).Export(context.Background(), &tracecollector.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{otlpKV("service.name", "agent-core")}},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Scope: &commonpb.InstrumentationScope{Name: "openinference.agent"},
				Spans: grpcSpans,
			}},
		}},
	}, grpc.UseCompressor(gzip.Name)); err != nil {
		t.Fatalf("gRPC Export traces: %v", err)
	}

	// Span 1999 over OTLP/HTTP protobuf.
	pbSpan := &tracecollector.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{otlpKV("service.name", "agent-core")}},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{
					TraceId:           targetTraceID,
					SpanId:            makeSpanID(totalTreeSpans - 1),
					ParentSpanId:      makeSpanID(1),
					Name:              "step-1999",
					StartTimeUnixNano: uint64(now.Add(2 * time.Second).UnixNano()),
					EndTimeUnixNano:   uint64(now.Add(2*time.Second + 10*time.Millisecond).UnixNano()),
				}},
			}},
		}},
	}
	pbBytes, _ := proto.Marshal(pbSpan)
	if code, _, body := postOTLPReq(t, "http://"+srv.OTLPHTTPAddr()+"/v1/traces", "application/x-protobuf", pbBytes); code != http.StatusOK {
		t.Fatalf("HTTP protobuf trace status = %d: %s", code, body)
	}

	// Span 2000 over OTLP/HTTP JSON with hex IDs + OpenInference folded messages.
	span2000Hex := hex.EncodeToString(makeSpanID(totalTreeSpans))
	parentHex := hex.EncodeToString(makeSpanID(1))
	jsonBody := fmt.Sprintf(`{
	  "resourceSpans": [{
	    "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "agent-core"}}]},
	    "scopeSpans": [{
	      "spans": [{
	        "traceId": "%s",
	        "spanId": "%s",
	        "parentSpanId": "%s",
	        "name": "step-2000",
	        "startTimeUnixNano": "%d",
	        "endTimeUnixNano": "%d",
	        "attributes": [
	          {"key": "llm.input_messages.0.message.role", "value": {"stringValue": "user"}},
	          {"key": "llm.input_messages.0.message.content", "value": {"stringValue": "final prompt"}}
	        ]
	      }]
	    }]
	  }]
	}`, targetTraceHex, span2000Hex, parentHex, now.Add(3*time.Second).UnixNano(), now.Add(3*time.Second+20*time.Millisecond).UnixNano())
	if code, _, body := postOTLPReq(t, "http://"+srv.OTLPHTTPAddr()+"/v1/traces", "application/json", []byte(jsonBody)); code != http.StatusOK {
		t.Fatalf("HTTP JSON trace status = %d: %s", code, body)
	}

	// Append delayed evaluation scores immutably into the same traces index:
	// 1) via OTLP/HTTP POST /v1/logs with EventName="gen_ai.evaluation.result" and X-Lynx-Index: traces
	evalLogReq, _ := proto.Marshal(&logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{{
					TimeUnixNano: uint64(now.Add(10 * time.Second).UnixNano()),
					EventName:    "gen_ai.evaluation.result",
					TraceId:      targetTraceID,
					SpanId:       makeSpanID(1),
					Attributes: []*commonpb.KeyValue{
						otlpKV("gen_ai.evaluation.name", "correctness"),
						{Key: "gen_ai.evaluation.score.value", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: 0.95}}},
					},
				}},
			}},
		}},
	})
	if code, _, body := postOTLPReqHeaders(t, "http://"+srv.OTLPHTTPAddr()+"/v1/logs", "application/x-protobuf", map[string]string{"X-Lynx-Index": "traces"}, evalLogReq); code != http.StatusOK {
		t.Fatalf("delayed OTLP eval score status = %d: %s", code, body)
	}

	// 2) via native POST /api/v1/ingest?index=traces with record_type="score"
	scoreLine := fmt.Sprintf(`{"_time":"%s","record_type":"score","trace_id":"%s","span_id":"%s","score":{"name":"latency_sla","value":1.0}}`,
		now.Add(15*time.Second).Format(time.RFC3339Nano), targetTraceHex, hex.EncodeToString(makeSpanID(1)))
	if code, _, body := send(t, http.MethodPost, "http://"+srv.Addr()+"/api/v1/ingest?index=traces", "", scoreLine); code != http.StatusOK {
		t.Fatalf("delayed native score status = %d: %s", code, body)
	}

	if err := srv.DB().Sync(); err != nil {
		t.Fatal(err)
	}

	// Verify traces index auto-created with PresetTraces (partition=6h, sort_key=["trace_id"]).
	code, idxReply := call(t, http.MethodGet, "http://"+srv.Addr()+"/api/v1/indexes/traces", "")
	if code != http.StatusOK {
		t.Fatalf("GET /api/v1/indexes/traces: %d %v", code, idxReply)
	}
	idxData := idxReply["data"].(map[string]any)
	if idxData["partition"] != "6h0m0s" || !reflect.DeepEqual(idxData["sort_key"], []any{"trace_id"}) {
		t.Fatalf("auto-created traces settings = %v", idxData)
	}

	// Reconstruct full 2,000-span trajectory + 2 delayed evaluation scores without deduplication.
	counts := queryRows(t, srv, fmt.Sprintf(`source=traces | where trace_id = '%s' | stats count() as n by record_type | sort record_type`, targetTraceHex))
	if len(counts) != 2 {
		t.Fatalf("record_type counts = %v, want 2 groups (score, span)", counts)
	}
	if counts[0]["record_type"] != "score" || counts[0]["n"] != float64(2) {
		t.Errorf("score group = %v, want 2", counts[0])
	}
	if counts[1]["record_type"] != "span" || counts[1]["n"] != float64(totalTreeSpans) {
		t.Errorf("span group = %v, want %d", counts[1], totalTreeSpans)
	}

	// Token & cost rollup by gen_ai.request.model, gen_ai.agent.name.
	rollup := queryRows(t, srv, `source=traces | where record_type = 'span' and isnotnull(gen_ai.request.model) | stats sum(gen_ai.usage.input_tokens) as in_tok, sum(gen_ai.usage.output_tokens) as out_tok, count() as spans by gen_ai.request.model, gen_ai.agent.name`)
	if len(rollup) != 1 {
		t.Fatalf("rollup = %v, want 1 row", rollup)
	}
	wantSpans := float64(totalTreeSpans - 2)
	if rollup[0]["gen_ai.request.model"] != "gpt-5" || rollup[0]["gen_ai.agent.name"] != "coding-agent" || rollup[0]["in_tok"] != wantSpans*100 || rollup[0]["out_tok"] != wantSpans*25 {
		t.Fatalf("rollup row = %v", rollup[0])
	}

	// Verify Prometheus signal="traces" metrics.
	m := gatherMetrics(t, srv.promMetrics)
	assertCounterVecLabelValue(t, m, "lynxdb_ingest_otlp_records_total", "signal", "traces", float64(totalTreeSpans+100))
}

func TestOTLPTraces_ConcurrentMultiTenantRouting(t *testing.T) {
	t.Parallel()
	cfg := config.DefaultConfig()
	cfg.Ingest.OTLP.HTTPListen = "127.0.0.1:0"
	cfg.Ingest.OTLP.GRPCListen = "127.0.0.1:0"
	cfg.Ingest.OTLP.Routing.Rules = []otlpcommon.RoutingRule{
		{Signal: otlpcommon.SignalTraces, AttrKey: "tenant.id", AttrValue: "alpha", Index: "traces-alpha"},
		{Signal: otlpcommon.SignalTraces, AttrKey: "tenant.id", AttrValue: "beta", Index: "traces-beta"},
	}
	srv, stop := startTestServerWithConfig(t, Config{
		Retention: 24 * time.Hour,
		Ingest:    cfg.Ingest,
	})
	defer stop()

	conn, err := grpc.NewClient("passthrough:///"+srv.OTLPGRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	grpcClient := tracecollector.NewTraceServiceClient(conn)

	now := time.Now().UTC()
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := range 4 {
		wg.Add(2)
		go func(worker int) {
			defer wg.Done()
			req := &tracecollector.ExportTraceServiceRequest{
				ResourceSpans: []*tracepb.ResourceSpans{
					{
						Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{otlpKV("tenant.id", "alpha")}},
						ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{
							TraceId:           makeTraceID(uint64(100 + worker)),
							SpanId:            makeSpanID(uint64(100 + worker)),
							Name:              "http-alpha",
							StartTimeUnixNano: uint64(now.UnixNano()),
						}}}},
					},
					{
						Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{otlpKV("tenant.id", "beta")}},
						ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{
							TraceId:           makeTraceID(uint64(200 + worker)),
							SpanId:            makeSpanID(uint64(200 + worker)),
							Name:              "http-beta",
							StartTimeUnixNano: uint64(now.UnixNano()),
						}}}},
					},
				},
			}
			pb, _ := proto.Marshal(req)
			code, _, body := postOTLPReq(t, "http://"+srv.OTLPHTTPAddr()+"/v1/traces", "application/x-protobuf", pb)
			if code != http.StatusOK {
				errCh <- fmt.Errorf("http worker %d: status=%d body=%s", worker, code, body)
			}
		}(g)
		go func(worker int) {
			defer wg.Done()
			req := &tracecollector.ExportTraceServiceRequest{
				ResourceSpans: []*tracepb.ResourceSpans{
					{
						Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{otlpKV("tenant.id", "alpha")}},
						ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{
							TraceId:           makeTraceID(uint64(300 + worker)),
							SpanId:            makeSpanID(uint64(300 + worker)),
							Name:              "grpc-alpha",
							StartTimeUnixNano: uint64(now.UnixNano()),
						}}}},
					},
					{
						Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{otlpKV("tenant.id", "beta")}},
						ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{
							TraceId:           makeTraceID(uint64(400 + worker)),
							SpanId:            makeSpanID(uint64(400 + worker)),
							Name:              "grpc-beta",
							StartTimeUnixNano: uint64(now.UnixNano()),
						}}}},
					},
				},
			}
			if _, err := grpcClient.Export(context.Background(), req); err != nil {
				errCh <- fmt.Errorf("grpc worker %d: %w", worker, err)
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	if err := srv.DB().Sync(); err != nil {
		t.Fatal(err)
	}

	for _, idx := range []string{"traces-alpha", "traces-beta"} {
		rows := queryRows(t, srv, "source="+idx)
		if len(rows) != 8 {
			t.Errorf("%s rows = %d, want 8", idx, len(rows))
		}
		code, reply := call(t, http.MethodGet, "http://"+srv.Addr()+"/api/v1/indexes/"+idx, "")
		if code != http.StatusOK {
			t.Fatalf("GET %s: %d", idx, code)
		}
		data := reply["data"].(map[string]any)
		if data["partition"] != "6h0m0s" || !reflect.DeepEqual(data["sort_key"], []any{"trace_id"}) {
			t.Errorf("%s auto-created settings = %v, want PresetTraces", idx, data)
		}
	}
}
