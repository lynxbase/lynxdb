package otlpcommon

import (
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ingest/ndjson"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
)

func makeBenchLogs1KiB(n int) []*logspb.ResourceLogs {
	msg := strings.Repeat("request processed ok ", 32) // ~672 B
	records := make([]*logspb.LogRecord, n)
	for i := range n {
		records[i] = &logspb.LogRecord{
			TimeUnixNano:   uint64(1763370000000000000 + i*1000),
			SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_INFO,
			SeverityText:   "INFO",
			TraceId:        []byte{0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f, 0xc6, byte(i)},
			SpanId:         []byte{0xee, 0xe1, 0x9b, 0x7e, 0xc3, 0xc1, 0xb1, byte(i)},
			Body:           strVal(msg),
			Attributes: []*commonpb.KeyValue{
				kv("http.method", strVal("POST")),
				kv("http.route", strVal("/v1/chat/completions")),
				kv("http.status_code", intVal(200)),
				kv("latency_ms", dblVal(42.5)),
				kv("cached", boolVal(i%2 == 0)),
				kv("request.id", strVal(fmt.Sprintf("req-%06d", i))),
			},
		}
	}
	return []*logspb.ResourceLogs{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			kv("service.name", strVal("api-gateway")),
			kv("host.name", strVal("prod-node-01")),
			kv("deployment.environment", strVal("production")),
			kv("cloud.region", strVal("eu-north-1")),
		}},
		ScopeLogs: []*logspb.ScopeLogs{{
			Scope:      &commonpb.InstrumentationScope{Name: "app.http", Version: "1.4.2"},
			LogRecords: records,
		}},
	}}
}

func makeBenchGenAI100KiB(n int) []*logspb.ResourceLogs {
	promptChunk := strings.Repeat("Analyze the following storage engine query plan and columnar block stats. ", 650) // ~48 KiB
	replyChunk := strings.Repeat("The query prunes 94% of blocks via min/max zone maps and dictionary codes. ", 650) // ~48 KiB
	records := make([]*logspb.LogRecord, n)
	for i := range n {
		records[i] = &logspb.LogRecord{
			TimeUnixNano:   uint64(1763370000000000000 + i*1000000),
			SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_INFO,
			EventName:      "gen_ai.client.inference.operation.details",
			TraceId:        []byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, byte(i)},
			SpanId:         []byte{0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, byte(i)},
			Attributes: []*commonpb.KeyValue{
				kv("gen_ai.system", strVal("openai")),
				kv("gen_ai.request.model", strVal("gpt-5")),
				kv("gen_ai.usage.input_tokens", intVal(12480)),
				kv("gen_ai.usage.output_tokens", intVal(8420)),
				kv("cost_usd", dblVal(0.1842)),
				kv("cached", boolVal(false)),
				kv("tools", arrVal(strVal("sql_exec"), strVal("vector_search"), strVal("code_read"))),
			},
			Body: kvVal(
				kv("input", kvVal(
					kv("role", strVal("user")),
					kv("content", strVal(promptChunk)),
				)),
				kv("output", kvVal(
					kv("role", strVal("assistant")),
					kv("content", strVal(replyChunk)),
				)),
				kv("messages", arrVal(
					kvVal(kv("role", strVal("system")), kv("text", strVal("You are a database systems engineer."))),
					kvVal(kv("role", strVal("user")), kv("text", strVal("Optimize OTLP ingestion throughput."))),
				)),
			),
		}
	}
	return []*logspb.ResourceLogs{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			kv("service.name", strVal("genai-router")),
			kv("host.name", strVal("gpu-worker-04")),
			kv("deployment.environment", strVal("production")),
			kv("k8s.namespace.name", strVal("inference")),
		}},
		ScopeLogs: []*logspb.ScopeLogs{{
			Scope:      &commonpb.InstrumentationScope{Name: "opentelemetry.instrumentation.genai", Version: "0.9.0"},
			LogRecords: records,
		}},
	}}
}

func BenchmarkOTLP_DirectMap(b *testing.B) {
	cases := []struct {
		name  string
		logs  []*logspb.ResourceLogs
		bytes int64
	}{
		{"1KiB_x100", makeBenchLogs1KiB(100), 100 * 1024},
		{"100KiB_GenAI_x10", makeBenchGenAI100KiB(10), 10 * 100 * 1024},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(tc.bytes)
			for b.Loop() {
				var batchBuf [1]IndexBatch
				batches, stats := MapLogsToBatchesInto(batchBuf[:0], tc.logs, shred.Options{})
				if stats.Accepted == 0 {
					b.Fatal("expected accepted records")
				}
				ReleaseBatches(batches)
			}
		})
	}
}

func BenchmarkOTLP_LegacyEventNDJSONShred(b *testing.B) {
	cases := []struct {
		name  string
		logs  []*logspb.ResourceLogs
		bytes int64
	}{
		{"1KiB_x100", makeBenchLogs1KiB(100), 100 * 1024},
		{"100KiB_GenAI_x10", makeBenchGenAI100KiB(10), 10 * 100 * 1024},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(tc.bytes)
			for b.Loop() {
				events := LogsToEvents(tc.logs)
				var lines []byte
				for _, ev := range events {
					lines = append(ndjson.AppendEvent(lines, ev), '\n')
				}
				batch := shred.Get(shred.Options{TimeField: "_time"})
				_, _ = batch.AddNDJSON(lines, 0, shred.Intake{Text: true}, nil)
				shred.Put(batch)
			}
		})
	}
}
