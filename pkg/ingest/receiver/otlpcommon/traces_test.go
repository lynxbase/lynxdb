package otlpcommon

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

func TestMapTracesToBatches_OTelGenAIAndOpenInferenceProjection(t *testing.T) {
	traceID := []byte{0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f, 0xc6, 0x0c}
	spanID1 := []byte{0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, 0x74}
	spanID2 := []byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88}
	spanID3 := []byte{0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, 0x11}
	linkTraceID := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}
	linkSpanID := []byte{0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32, 0x10}

	rs := []*tracepb.ResourceSpans{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			kv("service.name", strVal("coding-agent")),
			kv("host.name", strVal("worker-01")),
			kv("deployment.environment", strVal("prod")),
		}},
		ScopeSpans: []*tracepb.ScopeSpans{{
			Scope: &commonpb.InstrumentationScope{Name: "openinference.instrumentation.openai", Version: "0.4.0"},
			Spans: []*tracepb.Span{
				// Row 0: OpenInference LLM span with indexed messages + tool schemas + token/cost aliases.
				{
					TraceId:           traceID,
					SpanId:            spanID1,
					Name:              "ChatCompletion",
					Kind:              tracepb.Span_SPAN_KIND_CLIENT,
					StartTimeUnixNano: 1763370000000000000,
					EndTimeUnixNano:   1763370000500000000, // 500ms
					Status:            &tracepb.Status{Code: tracepb.Status_STATUS_CODE_OK},
					Attributes: []*commonpb.KeyValue{
						kv("openinference.span.kind", strVal("LLM")),
						kv("llm.provider", strVal("anthropic")),
						kv("llm.model_name", strVal("claude-sonnet-4")),
						kv("agent.name", strVal("planner")),
						kv("user.id", strVal("u-123")),
						kv("session.id", strVal("sess-456")),
						kv("llm.token_count.prompt", intVal(1200)),
						kv("llm.token_count.completion", intVal(350)),
						kv("llm.token_count.prompt_details.cache_read", intVal(800)),
						kv("llm.cost.total", dblVal(0.0145)),
						kv("llm.input_messages.0.message.role", strVal("system")),
						kv("llm.input_messages.0.message.content", strVal("You are a DB engineer.")),
						kv("llm.input_messages.1.message.role", strVal("user")),
						kv("llm.input_messages.1.message.content", strVal("Optimize trace ingest.")),
						kv("llm.output_messages.0.message.role", strVal("assistant")),
						kv("llm.output_messages.0.message.content", strVal("Use sort_key trace_id.")),
						kv("llm.tools.0.tool.json_schema", strVal(`{"name":"read_file"}`)),
					},
					Events: []*tracepb.Span_Event{{
						TimeUnixNano: 1763370000100000000,
						Name:         "gen_ai.content.prompt",
						Attributes:   []*commonpb.KeyValue{kv("chunk", intVal(1))},
					}},
					Links: []*tracepb.Span_Link{{
						TraceId:    linkTraceID,
						SpanId:     linkSpanID,
						TraceState: "vendor=1",
						Attributes: []*commonpb.KeyValue{kv("rel", strVal("retry"))},
					}},
				},
				// Row 1: OpenInference TOOL span with end < start (clamped duration_ns=0) and output.value -> gen_ai.tool.result.
				{
					TraceId:           traceID,
					SpanId:            spanID2,
					ParentSpanId:      spanID1,
					Name:              "read_file",
					Kind:              tracepb.Span_SPAN_KIND_INTERNAL,
					StartTimeUnixNano: 1763370002000000000,
					EndTimeUnixNano:   1763370001000000000, // skew: end < start -> clamp to 0
					Status:            &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR, Message: "permission denied"},
					Attributes: []*commonpb.KeyValue{
						kv("openinference.span.kind", strVal("TOOL")),
						kv("tool.name", strVal("read_file")),
						kv("output.value", strVal("EACCES")),
						kv("langfuse.user.id", strVal("u-fallback")),
					},
				},
				// Row 2: Native OTel GenAI span where explicit gen_ai.* attributes must not be clobbered by legacy aliases.
				{
					TraceId:           traceID,
					SpanId:            spanID3,
					ParentSpanId:      spanID1,
					Name:              "chat gpt-5",
					Kind:              tracepb.Span_SPAN_KIND_CLIENT,
					StartTimeUnixNano: 1763370003000000000,
					EndTimeUnixNano:   1763370003250000000,
					Attributes: []*commonpb.KeyValue{
						kv("gen_ai.provider.name", strVal("openai")),
						kv("gen_ai.system", strVal("legacy-should-not-win")),
						kv("gen_ai.operation.name", strVal("chat")),
						kv("openinference.span.kind", strVal("AGENT")),
						kv("gen_ai.request.model", strVal("gpt-5")),
						kv("llm.model_name", strVal("wrong-model")),
						kv("gen_ai.agent.name", strVal("coder")),
						kv("gen_ai.usage.input_tokens", intVal(5000)),
						kv("llm.token_count.prompt", intVal(9999)),
						kv("gen_ai.usage.output_tokens", intVal(1000)),
						kv("gen_ai.usage.cache_read.input_tokens", intVal(2000)),
						kv("gen_ai.cost_usd", dblVal(0.05)),
						kv("gen_ai.user.id", strVal("u-otel")),
						kv("user.id", strVal("u-lower")),
						kv("gen_ai.conversation.id", strVal("conv-99")),
					},
				},
			},
		}},
	}}

	batches, stats := MapTracesToBatches(rs, shred.Options{})
	defer ReleaseBatches(batches)

	if stats.Accepted != 3 || stats.Rejected != 0 {
		t.Fatalf("stats = %+v, want Accepted=3 Rejected=0", stats)
	}
	if len(batches) != 1 || batches[0].Index != DefaultTracesIndex {
		t.Fatalf("batches = %d index=%q, want 1 batch for %q", len(batches), batches[0].Index, DefaultTracesIndex)
	}
	b := batches[0].Batch
	if b.Rows != 3 {
		t.Fatalf("Rows = %d, want 3", b.Rows)
	}

	// Row 0 assertions (OpenInference -> canonical OTel GenAI projection + preserved originals).
	for path, want := range map[string]string{
		"trace_id":                "5b8efff798038103d269b633813fc60c",
		"span_id":                 "eee19b7ec3c1b174",
		"record_type":             "span",
		"name":                    "ChatCompletion",
		"span.kind":               "SPAN_KIND_CLIENT",
		"status.code":             "STATUS_CODE_OK",
		"service.name":            "coding-agent",
		"resource.service.name":   "coding-agent",
		"source":                  "coding-agent",
		"sourcetype":              "otlp",
		"host":                    "worker-01",
		"scope.name":              "openinference.instrumentation.openai",
		"scope.version":           "0.4.0",
		"openinference.span.kind": "LLM",
		"gen_ai.operation.name":   "chat",
		"llm.provider":            "anthropic",
		"gen_ai.provider.name":    "anthropic",
		"llm.model_name":          "claude-sonnet-4",
		"gen_ai.request.model":    "claude-sonnet-4",
		"gen_ai.agent.name":       "planner",
		"user_id":                 "u-123",
		"session_id":              "sess-456",
	} {
		if got := lookupString(t, b, path, 0); got != want {
			t.Errorf("row 0 %s = %q, want %q", path, got, want)
		}
	}
	if got := lookupInt(t, b, "duration_ns", 0); got != 500_000_000 {
		t.Errorf("row 0 duration_ns = %d, want 500000000", got)
	}
	if got := lookupInt(t, b, "end_time_ns", 0); got != 1763370000500000000 {
		t.Errorf("row 0 end_time_ns = %d", got)
	}
	if got := lookupInt(t, b, "gen_ai.usage.input_tokens", 0); got != 1200 {
		t.Errorf("row 0 input_tokens = %d, want 1200", got)
	}
	if got := lookupInt(t, b, "llm.token_count.prompt", 0); got != 1200 {
		t.Errorf("row 0 llm.token_count.prompt = %d, want 1200", got)
	}
	if got := lookupInt(t, b, "gen_ai.usage.output_tokens", 0); got != 350 {
		t.Errorf("row 0 output_tokens = %d, want 350", got)
	}
	if got := lookupInt(t, b, "gen_ai.usage.cache_read_tokens", 0); got != 800 {
		t.Errorf("row 0 cache_read_tokens = %d, want 800", got)
	}
	if got := lookupFloat(t, b, "gen_ai.cost_usd", 0); got != 0.0145 {
		t.Errorf("row 0 cost_usd = %v, want 0.0145", got)
	}

	// Folded OpenInference arrays preserved AND projected to gen_ai.*.
	wantInputMsgs := `[{"message":{"content":"You are a DB engineer.","role":"system"}},{"message":{"content":"Optimize trace ingest.","role":"user"}}]`
	if got := lookupVariantJSON(t, b, "llm.input_messages", 0); got != wantInputMsgs {
		t.Errorf("row 0 llm.input_messages = %s, want %s", got, wantInputMsgs)
	}
	if got := lookupVariantJSON(t, b, "gen_ai.input.messages", 0); got != wantInputMsgs {
		t.Errorf("row 0 gen_ai.input.messages = %s, want %s", got, wantInputMsgs)
	}
	wantOutputMsgs := `[{"message":{"content":"Use sort_key trace_id.","role":"assistant"}}]`
	if got := lookupVariantJSON(t, b, "gen_ai.output.messages", 0); got != wantOutputMsgs {
		t.Errorf("row 0 gen_ai.output.messages = %s, want %s", got, wantOutputMsgs)
	}
	if got := lookupVariantJSON(t, b, "gen_ai.tool.definitions", 0); !strings.Contains(got, "read_file") {
		t.Errorf("row 0 gen_ai.tool.definitions = %s", got)
	}

	// Span.Events and Span.Links binary Variant encoding.
	var events []map[string]any
	if err := json.Unmarshal([]byte(lookupVariantJSON(t, b, "span.events", 0)), &events); err != nil {
		t.Fatalf("unmarshal span.events: %v", err)
	}
	if len(events) != 1 || events[0]["name"] != "gen_ai.content.prompt" {
		t.Fatalf("span.events = %v", events)
	}
	var links []map[string]any
	if err := json.Unmarshal([]byte(lookupVariantJSON(t, b, "span.links", 0)), &links); err != nil {
		t.Fatalf("unmarshal span.links: %v", err)
	}
	if len(links) != 1 || links[0]["trace_id"] != "0102030405060708090a0b0c0d0e0f10" || links[0]["span_id"] != "fedcba9876543210" {
		t.Fatalf("span.links = %v", links)
	}

	// Row 1 assertions (TOOL span, clamped duration_ns=0, error status, parent_span_id).
	if got := lookupString(t, b, "parent_span_id", 1); got != "eee19b7ec3c1b174" {
		t.Errorf("row 1 parent_span_id = %q", got)
	}
	if got := lookupInt(t, b, "duration_ns", 1); got != 0 {
		t.Errorf("row 1 duration_ns = %d, want 0 (clamped)", got)
	}
	if got := lookupString(t, b, "status.code", 1); got != "STATUS_CODE_ERROR" {
		t.Errorf("row 1 status.code = %q", got)
	}
	if got := lookupString(t, b, "status.message", 1); got != "permission denied" {
		t.Errorf("row 1 status.message = %q", got)
	}
	if got := lookupString(t, b, "gen_ai.operation.name", 1); got != "execute_tool" {
		t.Errorf("row 1 gen_ai.operation.name = %q, want execute_tool", got)
	}
	if got := lookupString(t, b, "gen_ai.tool.name", 1); got != "read_file" {
		t.Errorf("row 1 gen_ai.tool.name = %q", got)
	}
	if got := lookupString(t, b, "gen_ai.tool.result", 1); got != "EACCES" {
		t.Errorf("row 1 gen_ai.tool.result = %q", got)
	}
	if got := lookupString(t, b, "user_id", 1); got != "u-fallback" {
		t.Errorf("row 1 user_id = %q", got)
	}

	// Row 2 assertions (explicit OTel GenAI columns win over aliases).
	if got := lookupString(t, b, "gen_ai.provider.name", 2); got != "openai" {
		t.Errorf("row 2 gen_ai.provider.name = %q, want openai", got)
	}
	if got := lookupString(t, b, "gen_ai.operation.name", 2); got != "chat" {
		t.Errorf("row 2 gen_ai.operation.name = %q, want chat", got)
	}
	if got := lookupString(t, b, "gen_ai.request.model", 2); got != "gpt-5" {
		t.Errorf("row 2 gen_ai.request.model = %q, want gpt-5", got)
	}
	if got := lookupInt(t, b, "gen_ai.usage.input_tokens", 2); got != 5000 {
		t.Errorf("row 2 gen_ai.usage.input_tokens = %d, want 5000", got)
	}
	if got := lookupInt(t, b, "gen_ai.usage.cache_read_tokens", 2); got != 2000 {
		t.Errorf("row 2 gen_ai.usage.cache_read_tokens = %d, want 2000", got)
	}
	if got := lookupString(t, b, "user_id", 2); got != "u-otel" {
		t.Errorf("row 2 user_id = %q, want u-otel", got)
	}
	if got := lookupString(t, b, "session_id", 2); got != "conv-99" {
		t.Errorf("row 2 session_id = %q, want conv-99", got)
	}
	if len(b.Gathered()) != 0 {
		t.Fatalf("unexpected gathered paths: %v", b.Gathered())
	}
}

func TestMapTracesToBatches_MaxSpanBytesAndVacuousPartialSuccess(t *testing.T) {
	bigPayload := strings.Repeat("x", 4096)
	rs := []*tracepb.ResourceSpans{{
		ScopeSpans: []*tracepb.ScopeSpans{{
			Spans: []*tracepb.Span{
				{},  // vacuous
				nil, // nil
				{
					Name:              "oversized-span",
					StartTimeUnixNano: 1000,
					Attributes:        []*commonpb.KeyValue{kv("prompt", strVal(bigPayload))},
				},
				{
					Name:              "ok-span",
					StartTimeUnixNano: 2000,
					EndTimeUnixNano:   2500,
					Attributes:        []*commonpb.KeyValue{kv("prompt", strVal("small"))},
				},
			},
		}},
	}}

	batches, stats := MapTracesToBatchesWithOptions(nil, rs, MapOptions{MaxSpanBytes: 1024})
	defer ReleaseBatches(batches)

	if stats.Accepted != 1 || stats.EmptyRecords != 2 || stats.OversizedRecords != 1 || stats.Rejected != 3 {
		t.Fatalf("stats = %+v, want Accepted=1 Empty=2 Oversized=1 Rejected=3", stats)
	}
	if !strings.Contains(stats.ErrorMessage, "oversized") {
		t.Fatalf("ErrorMessage = %q, want oversized mention", stats.ErrorMessage)
	}
	if len(batches) != 1 || batches[0].Batch.Rows != 1 {
		t.Fatalf("batches = %d rows", len(batches))
	}
	if got := lookupString(t, batches[0].Batch, "name", 0); got != "ok-span" {
		t.Fatalf("name = %q, want ok-span", got)
	}
	// Oversized prompt must never have been copied into the batch.
	if col := batches[0].Batch.Lookup("prompt", vec.KindString); col != nil && len(col.Data) > 100 {
		t.Fatalf("oversized span data leaked into batch: %d bytes", len(col.Data))
	}
}

func TestMapTracesToBatches_Routing4LevelAndLimits(t *testing.T) {
	cfg := DefaultRoutingConfig()
	cfg.Rules = []RoutingRule{
		{Signal: SignalLogs, AttrKey: "service.name", AttrValue: "agent", Index: "logs-only"},
		{Signal: SignalTraces, AttrKey: "service.name", AttrValue: "agent-*", Index: "agent-traces"},
		{Signal: SignalTraces, AttrKey: "scope.name", AttrValue: "eval.*", Index: "eval-traces"},
	}
	router, err := NewRouter(cfg)
	if err != nil {
		t.Fatal(err)
	}

	rs := []*tracepb.ResourceSpans{
		{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{kv("service.name", strVal("agent-1"))}},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{Name: "s1", StartTimeUnixNano: 100}},
			}},
		},
		{
			ScopeSpans: []*tracepb.ScopeSpans{{
				Scope: &commonpb.InstrumentationScope{Name: "eval.scorer"},
				Spans: []*tracepb.Span{{Name: "s2", StartTimeUnixNano: 200}},
			}},
		},
		{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{kv("lynx.index", strVal("tenant-a"))}},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{Name: "s3", StartTimeUnixNano: 300}},
			}},
		},
		{
			ScopeSpans: []*tracepb.ScopeSpans{{
				Spans: []*tracepb.Span{{Name: "s4", StartTimeUnixNano: 400}},
			}},
		},
	}

	batches, stats := MapTracesToBatchesWithOptions(nil, rs, MapOptions{Router: router})
	defer ReleaseBatches(batches)
	if stats.Accepted != 4 || stats.Rejected != 0 {
		t.Fatalf("stats = %+v", stats)
	}
	gotIdx := map[string]int{}
	for _, ib := range batches {
		gotIdx[ib.Index] = ib.Batch.Rows
	}
	for _, want := range []string{"agent-traces", "eval-traces", "tenant-a", DefaultTracesIndex} {
		if gotIdx[want] != 1 {
			t.Errorf("index %q rows = %d, want 1 (all=%v)", want, gotIdx[want], gotIdx)
		}
	}

	// Header override routes all spans to pinned index.
	batches2, stats2 := MapTracesToBatchesWithOptions(nil, rs, MapOptions{Router: router, HeaderIndex: "pinned-traces"})
	defer ReleaseBatches(batches2)
	if stats2.Accepted != 4 || len(batches2) != 1 || batches2[0].Index != "pinned-traces" {
		t.Fatalf("header override: batches=%d stats=%+v", len(batches2), stats2)
	}
}

func TestMapLogsToBatches_GenAIEvaluationResultScoreProjection(t *testing.T) {
	traceID := []byte{0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f, 0xc6, 0x0c}
	spanID := []byte{0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, 0x74}
	rls := []*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{
			LogRecords: []*logspb.LogRecord{{
				TimeUnixNano: 1763370005000000000,
				EventName:    "gen_ai.evaluation.result",
				TraceId:      traceID,
				SpanId:       spanID,
				Attributes: []*commonpb.KeyValue{
					kv("gen_ai.evaluation.name", strVal("faithfulness")),
					kv("gen_ai.evaluation.score.value", dblVal(0.92)),
				},
			}},
		}},
	}}
	batches, stats := MapLogsToBatches(rls, shred.Options{})
	defer ReleaseBatches(batches)
	if stats.Accepted != 1 {
		t.Fatalf("stats = %+v", stats)
	}
	b := batches[0].Batch
	if got := lookupString(t, b, "record_type", 0); got != "score" {
		t.Errorf("record_type = %q, want score", got)
	}
	if got := lookupString(t, b, "score.name", 0); got != "faithfulness" {
		t.Errorf("score.name = %q, want faithfulness", got)
	}
	if got := lookupFloat(t, b, "score.value", 0); got != 0.92 {
		t.Errorf("score.value = %v, want 0.92", got)
	}
}
