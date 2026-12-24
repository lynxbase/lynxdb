package otlpcommon

import (
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
)

func makeBenchRoutingRules12() RoutingConfig {
	cfg := DefaultRoutingConfig()
	cfg.Rules = []RoutingRule{
		{Signal: SignalLogs, AttrKey: "service.namespace", AttrValue: "payments-*", Index: "payments-logs"},
		{Signal: SignalTraces, AttrKey: "service.namespace", AttrValue: "payments-*", Index: "payments-traces"},
		{Signal: SignalLogs, AttrKey: "service.namespace", AttrValue: "checkout-*", Index: "checkout-logs"},
		{Signal: SignalLogs, AttrKey: "service.namespace", AttrValue: "search-*", Index: "search-logs"},
		{Signal: SignalLogs, AttrKey: "gen_ai.agent.name", AttrValue: "support-*", Index: "genai-support"},
		{Signal: SignalLogs, AttrKey: "gen_ai.agent.name", AttrValue: "coder-*", Index: "genai-coder"},
		{Signal: SignalLogs, AttrKey: "deployment.environment", AttrValue: "staging", Index: "staging-logs"},
		{Signal: SignalLogs, AttrKey: "deployment.environment", AttrValue: "prod-*", Index: "prod-logs"},
		{Signal: SignalLogs, AttrKey: "service.name", AttrValue: "api-gateway", Index: "edge-gateway"},
		{Signal: SignalLogs, AttrKey: "service.name", AttrValue: "auth-service", Index: "security-auth"},
		{Signal: SignalLogs, AttrKey: "scope.name", AttrValue: "opentelemetry.instrumentation.genai*", Index: "genai-all"},
		{Signal: SignalLogs, AttrKey: "cloud.region", AttrValue: "eu-*", Index: "eu-logs"},
	}
	return cfg
}

func makeBenchMixedLogs(numIndexes, recordsPerIndex int) []*logspb.ResourceLogs {
	msg := strings.Repeat("request processed ok ", 16)
	rls := make([]*logspb.ResourceLogs, numIndexes)
	for idx := range numIndexes {
		recs := make([]*logspb.LogRecord, recordsPerIndex)
		for i := range recordsPerIndex {
			recs[i] = &logspb.LogRecord{
				TimeUnixNano:   uint64(1763370000000000000 + idx*10000 + i*1000),
				SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_INFO,
				SeverityText:   "INFO",
				Body:           strVal(msg),
				Attributes: []*commonpb.KeyValue{
					kv("http.method", strVal("POST")),
					kv("http.status_code", intVal(200)),
					kv("latency_ms", dblVal(12.5)),
				},
			}
		}
		rls[idx] = &logspb.ResourceLogs{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				kv("service.name", strVal(fmt.Sprintf("svc-%02d", idx))),
				kv("host.name", strVal(fmt.Sprintf("node-%02d", idx))),
				kv("lynx.index", strVal(fmt.Sprintf("tenant-%02d", idx))),
			}},
			ScopeLogs: []*logspb.ScopeLogs{{
				Scope:      &commonpb.InstrumentationScope{Name: "app.http", Version: "1.0.0"},
				LogRecords: recs,
			}},
		}
	}
	return rls
}

func BenchmarkOTLPRouting_Resolve(b *testing.B) {
	r12, err := NewRouter(makeBenchRoutingRules12())
	if err != nil {
		b.Fatal(err)
	}
	attrsExact := []*commonpb.KeyValue{
		kv("host.name", strVal("node-01")),
		kv("cloud.provider", strVal("aws")),
		kv("service.name", strVal("api-gateway")),
		kv("deployment.environment", strVal("dev")),
	}
	attrsPrefix := []*commonpb.KeyValue{
		kv("host.name", strVal("node-01")),
		kv("service.namespace", strVal("checkout-eu")),
		kv("service.name", strVal("cart")),
	}
	attrsAttr := []*commonpb.KeyValue{
		kv("host.name", strVal("node-01")),
		kv("service.name", strVal("unmatched")),
		kv("lynx.index", strVal("tenant-custom")),
	}
	attrsDefault := []*commonpb.KeyValue{
		kv("host.name", strVal("node-01")),
		kv("service.name", strVal("unmatched")),
	}

	b.Run("HeaderFastPath", func(b *testing.B) {
		b.ReportAllocs()
		var sink string
		for b.Loop() {
			sink, _ = r12.Resolve(SignalLogs, "tenant-hdr", attrsExact, "app.http")
		}
		_ = sink
	})
	b.Run("NoRules_Default", func(b *testing.B) {
		b.ReportAllocs()
		r := DefaultRouter()
		var sink string
		for b.Loop() {
			sink, _ = r.Resolve(SignalLogs, "", attrsDefault, "app.http")
		}
		_ = sink
	})
	b.Run("NoRules_AttrMatch", func(b *testing.B) {
		b.ReportAllocs()
		r := DefaultRouter()
		var sink string
		for b.Loop() {
			sink, _ = r.Resolve(SignalLogs, "", attrsAttr, "app.http")
		}
		_ = sink
	})
	b.Run("12Rules_ExactMatch", func(b *testing.B) {
		b.ReportAllocs()
		var sink string
		for b.Loop() {
			sink, _ = r12.Resolve(SignalLogs, "", attrsExact, "app.http")
		}
		_ = sink
	})
	b.Run("12Rules_PrefixMatch", func(b *testing.B) {
		b.ReportAllocs()
		var sink string
		for b.Loop() {
			sink, _ = r12.Resolve(SignalLogs, "", attrsPrefix, "app.http")
		}
		_ = sink
	})
	b.Run("12Rules_ScopeMatch", func(b *testing.B) {
		b.ReportAllocs()
		var sink string
		for b.Loop() {
			sink, _ = r12.Resolve(SignalLogs, "", attrsDefault, "opentelemetry.instrumentation.genai.openai")
		}
		_ = sink
	})
	b.Run("12Rules_FallthroughAttr", func(b *testing.B) {
		b.ReportAllocs()
		var sink string
		for b.Loop() {
			sink, _ = r12.Resolve(SignalLogs, "", attrsAttr, "app.http")
		}
		_ = sink
	})
}

func BenchmarkOTLPRouting_MapLogs(b *testing.B) {
	r12, err := NewRouter(makeBenchRoutingRules12())
	if err != nil {
		b.Fatal(err)
	}
	singleLogs := makeBenchLogs1KiB(100)
	mixed16 := makeBenchMixedLogs(16, 10)

	b.Run("SingleIndex_Default", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var buf [4]IndexBatch
			batches, stats := MapLogsToBatchesWithOptions(buf[:0], singleLogs, MapOptions{Shred: shred.Options{}})
			if stats.Accepted != 100 {
				b.Fatalf("accepted = %d", stats.Accepted)
			}
			ReleaseBatches(batches)
		}
	})
	b.Run("SingleIndex_HeaderOverride", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var buf [4]IndexBatch
			batches, stats := MapLogsToBatchesWithOptions(buf[:0], singleLogs, MapOptions{
				Shred:       shred.Options{},
				Router:      r12,
				HeaderIndex: "tenant-a",
			})
			if stats.Accepted != 100 {
				b.Fatalf("accepted = %d", stats.Accepted)
			}
			ReleaseBatches(batches)
		}
	})
	b.Run("SingleIndex_12Rules", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var buf [4]IndexBatch
			batches, stats := MapLogsToBatchesWithOptions(buf[:0], singleLogs, MapOptions{
				Shred:  shred.Options{},
				Router: r12,
			})
			if stats.Accepted != 100 {
				b.Fatalf("accepted = %d", stats.Accepted)
			}
			ReleaseBatches(batches)
		}
	})
	b.Run("Mixed16Index_160Records", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var buf [16]IndexBatch
			batches, stats := MapLogsToBatchesWithOptions(buf[:0], mixed16, MapOptions{
				Shred:  shred.Options{},
				Router: r12,
			})
			if stats.Accepted != 160 || len(batches) != 16 {
				b.Fatalf("accepted=%d batches=%d", stats.Accepted, len(batches))
			}
			ReleaseBatches(batches)
		}
	})
}
