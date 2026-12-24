package database

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
)

func makeOTLPBenchLogs100KiB(n int) []*logspb.ResourceLogs {
	prompt := strings.Repeat("Analyze columnar block pruning and dictionary code lookup. ", 800) // ~47 KiB
	reply := strings.Repeat("Min/max zone maps eliminated 94% of blocks during scan. ", 850)     // ~48 KiB
	records := make([]*logspb.LogRecord, n)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := range n {
		records[i] = &logspb.LogRecord{
			TimeUnixNano:   uint64(base.Add(time.Duration(i) * time.Millisecond).UnixNano()),
			SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_INFO,
			EventName:      "gen_ai.client.inference.operation.details",
			Attributes: []*commonpb.KeyValue{
				{Key: "gen_ai.system", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "openai"}}},
				{Key: "gen_ai.usage.input_tokens", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 12000}}},
				{Key: "cost_usd", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: 0.18}}},
			},
			Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: []*commonpb.KeyValue{
				{Key: "prompt", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: prompt}}},
				{Key: "completion", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: reply}}},
			}}}},
		}
	}
	return []*logspb.ResourceLogs{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			{Key: "service.name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "genai-router"}}},
		}},
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: records}},
	}}
}

func BenchmarkOTLP_DBIngest100KiB(b *testing.B) {
	logs := makeOTLPBenchLogs100KiB(5)
	const payloadBytes = 5 * 100 * 1024

	b.Run("direct_AppendBatch", func(b *testing.B) {
		db, err := Open(Config{Dir: b.TempDir(), FlushInterval: time.Hour})
		if err != nil {
			b.Fatal(err)
		}
		defer db.Close()
		ctx := context.Background()
		b.ReportAllocs()
		b.SetBytes(payloadBytes)
		for b.Loop() {
			var batchBuf [1]otlpcommon.IndexBatch
			batches, _ := otlpcommon.MapLogsToBatchesInto(batchBuf[:0], logs, shred.Options{})
			for _, ib := range batches {
				if _, err := db.AppendBatch(ctx, ib.Index, ib.Batch); err != nil {
					b.Fatal(err)
				}
			}
			otlpcommon.ReleaseBatches(batches)
		}
	})

	b.Run("legacy_AppendEvents", func(b *testing.B) {
		db, err := Open(Config{Dir: b.TempDir(), FlushInterval: time.Hour})
		if err != nil {
			b.Fatal(err)
		}
		defer db.Close()
		ctx := context.Background()
		b.ReportAllocs()
		b.SetBytes(payloadBytes)
		for b.Loop() {
			events := otlpcommon.LogsToEvents(logs)
			if _, err := db.AppendEventsWithStatsContext(ctx, events); err != nil {
				b.Fatal(err)
			}
		}
	})
}
