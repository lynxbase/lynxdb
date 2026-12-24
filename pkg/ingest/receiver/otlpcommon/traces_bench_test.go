package otlpcommon

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

func makeBenchTracesOTel1KiB(n int) []*tracepb.ResourceSpans {
	spans := make([]*tracepb.Span, n)
	for i := range n {
		spans[i] = &tracepb.Span{
			TraceId:           []byte{0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f, 0xc6, byte(i)},
			SpanId:            []byte{0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, byte(i)},
			ParentSpanId:      []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, byte(i)},
			Name:              "chat gpt-5",
			Kind:              tracepb.Span_SPAN_KIND_CLIENT,
			StartTimeUnixNano: uint64(1763370000000000000 + i*1000000),
			EndTimeUnixNano:   uint64(1763370000000000000 + i*1000000 + 42_000_000),
			Status:            &tracepb.Status{Code: tracepb.Status_STATUS_CODE_OK},
			Attributes: []*commonpb.KeyValue{
				kv("gen_ai.system", strVal("openai")),
				kv("gen_ai.operation.name", strVal("chat")),
				kv("gen_ai.request.model", strVal("gpt-5")),
				kv("gen_ai.agent.name", strVal("coding-agent")),
				kv("gen_ai.user.id", strVal("user-42")),
				kv("gen_ai.conversation.id", strVal("sess-99")),
				kv("gen_ai.usage.input_tokens", intVal(1200)),
				kv("gen_ai.usage.output_tokens", intVal(340)),
				kv("gen_ai.usage.cache_read.input_tokens", intVal(600)),
				kv("gen_ai.cost_usd", dblVal(0.012)),
				kv("http.route", strVal("/v1/chat/completions")),
				kv("request.id", strVal(fmt.Sprintf("req-%06d", i))),
			},
		}
	}
	return []*tracepb.ResourceSpans{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			kv("service.name", strVal("agent-router")),
			kv("host.name", strVal("worker-01")),
			kv("deployment.environment", strVal("production")),
			kv("cloud.region", strVal("eu-north-1")),
		}},
		ScopeSpans: []*tracepb.ScopeSpans{{
			Scope: &commonpb.InstrumentationScope{Name: "opentelemetry.instrumentation.genai", Version: "0.9.0"},
			Spans: spans,
		}},
	}}
}

func makeBenchTracesOpenInference100KiB(n int) []*tracepb.ResourceSpans {
	sysPrompt := strings.Repeat("You are an expert database systems engineer analyzing storage layouts. ", 250) // ~17 KiB
	turnContent := strings.Repeat("Inspect block zone maps, dictionary codes, and S3 range coalescing. ", 120)  // ~8 KiB
	spans := make([]*tracepb.Span, n)
	for i := range n {
		attrs := []*commonpb.KeyValue{
			kv("openinference.span.kind", strVal("LLM")),
			kv("llm.provider", strVal("anthropic")),
			kv("llm.model_name", strVal("claude-sonnet-4")),
			kv("agent.name", strVal("trajectory-agent")),
			kv("user.id", strVal("user-42")),
			kv("session.id", strVal("sess-99")),
			kv("llm.token_count.prompt", intVal(18000)),
			kv("llm.token_count.completion", intVal(2400)),
			kv("llm.cost.total", dblVal(0.084)),
			kv("llm.input_messages.0.message.role", strVal("system")),
			kv("llm.input_messages.0.message.content", strVal(sysPrompt)),
		}
		for turn := 1; turn <= 10; turn++ {
			role := "user"
			if turn%2 == 0 {
				role = "assistant"
			}
			attrs = append(attrs,
				kv(fmt.Sprintf("llm.input_messages.%d.message.role", turn), strVal(role)),
				kv(fmt.Sprintf("llm.input_messages.%d.message.content", turn), strVal(turnContent)),
			)
		}
		attrs = append(attrs,
			kv("llm.output_messages.0.message.role", strVal("assistant")),
			kv("llm.output_messages.0.message.content", strVal(turnContent)),
		)
		spans[i] = &tracepb.Span{
			TraceId:           []byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, byte(i)},
			SpanId:            []byte{0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, byte(i)},
			ParentSpanId:      []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, byte(i)},
			Name:              "ChatCompletion",
			Kind:              tracepb.Span_SPAN_KIND_CLIENT,
			StartTimeUnixNano: uint64(1763370000000000000 + i*1000000),
			EndTimeUnixNano:   uint64(1763370000000000000 + i*1000000 + 850_000_000),
			Status:            &tracepb.Status{Code: tracepb.Status_STATUS_CODE_OK},
			Attributes:        attrs,
		}
	}
	return []*tracepb.ResourceSpans{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			kv("service.name", strVal("agent-worker")),
			kv("host.name", strVal("gpu-04")),
		}},
		ScopeSpans: []*tracepb.ScopeSpans{{
			Scope: &commonpb.InstrumentationScope{Name: "openinference.instrumentation.openai", Version: "0.4.0"},
			Spans: spans,
		}},
	}}
}

func spansToLegacyNDJSON(rss []*tracepb.ResourceSpans) []byte {
	var lines []byte
	for _, rs := range rss {
		resAttrs := attrsToMap(rs.GetResource())
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				doc := make(map[string]any, len(sp.Attributes)+len(resAttrs)+12)
				doc["_time"] = int64(sp.StartTimeUnixNano)
				doc["trace_id"] = hex.EncodeToString(sp.TraceId)
				doc["span_id"] = hex.EncodeToString(sp.SpanId)
				if len(sp.ParentSpanId) > 0 {
					doc["parent_span_id"] = hex.EncodeToString(sp.ParentSpanId)
				}
				doc["record_type"] = "span"
				doc["name"] = sp.Name
				doc["span.kind"] = spanKindString(sp.Kind)
				doc["status.code"] = statusCodeString(sp.GetStatus().GetCode())
				if sp.EndTimeUnixNano >= sp.StartTimeUnixNano {
					doc["duration_ns"] = int64(sp.EndTimeUnixNano - sp.StartTimeUnixNano)
				}
				for k, v := range resAttrs {
					doc["resource."+k] = v
				}
				for _, attr := range sp.Attributes {
					doc[attr.Key] = anyValueString(attr.Value)
				}
				b, _ := json.Marshal(doc)
				lines = append(lines, b...)
				lines = append(lines, '\n')
			}
		}
	}
	return lines
}

func BenchmarkOTLP_DirectMapTraces(b *testing.B) {
	cases := []struct {
		name  string
		spans []*tracepb.ResourceSpans
		bytes int64
	}{
		{"OTel_1KiB_x100", makeBenchTracesOTel1KiB(100), 100 * 1024},
		{"OpenInference_100KiB_x10", makeBenchTracesOpenInference100KiB(10), 10 * 100 * 1024},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(tc.bytes)
			for b.Loop() {
				var batchBuf [1]IndexBatch
				batches, stats := MapTracesToBatchesInto(batchBuf[:0], tc.spans, shred.Options{FoldIndexedAttributes: true})
				if stats.Accepted == 0 {
					b.Fatal("expected accepted spans")
				}
				ReleaseBatches(batches)
			}
		})
	}
}

func BenchmarkOTLP_LegacyTraceNDJSONShred(b *testing.B) {
	cases := []struct {
		name  string
		spans []*tracepb.ResourceSpans
		bytes int64
	}{
		{"OTel_1KiB_x100", makeBenchTracesOTel1KiB(100), 100 * 1024},
		{"OpenInference_100KiB_x10", makeBenchTracesOpenInference100KiB(10), 10 * 100 * 1024},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(tc.bytes)
			for b.Loop() {
				lines := spansToLegacyNDJSON(tc.spans)
				batch := shred.Get(shred.Options{TimeField: "_time", FoldIndexedAttributes: true})
				_, _ = batch.AddNDJSON(lines, 0, shred.Intake{Text: true}, nil)
				shred.Put(batch)
			}
		})
	}
}
