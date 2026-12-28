package otlpcommon

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

func strVal(v string) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}
}

func intVal(v int64) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: v}}
}

func dblVal(v float64) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: v}}
}

func boolVal(v bool) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: v}}
}

func bytesVal(v []byte) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_BytesValue{BytesValue: v}}
}

func arrVal(vals ...*commonpb.AnyValue) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{Values: vals}}}
}

func kvVal(kvs ...*commonpb.KeyValue) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: kvs}}}
}

func kv(k string, v *commonpb.AnyValue) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: v}
}

func lookupString(t *testing.T, b *shred.Batch, path string, row int) string {
	t.Helper()
	c := b.Lookup(path, vec.KindString)
	if c == nil {
		t.Fatalf("missing string column %q", path)
	}
	i, ok := c.ValueAt(row)
	if !ok {
		t.Fatalf("column %q missing row %d", path, row)
	}
	return string(c.Bytes(i))
}

func lookupInt(t *testing.T, b *shred.Batch, path string, row int) int64 {
	t.Helper()
	c := b.Lookup(path, vec.KindInt)
	if c == nil {
		t.Fatalf("missing int column %q", path)
	}
	i, ok := c.ValueAt(row)
	if !ok {
		t.Fatalf("column %q missing row %d", path, row)
	}
	return c.Ints[i]
}

func lookupFloat(t *testing.T, b *shred.Batch, path string, row int) float64 {
	t.Helper()
	c := b.Lookup(path, vec.KindFloat)
	if c == nil {
		t.Fatalf("missing float column %q", path)
	}
	i, ok := c.ValueAt(row)
	if !ok {
		t.Fatalf("column %q missing row %d", path, row)
	}
	return c.Floats[i]
}

func lookupBool(t *testing.T, b *shred.Batch, path string, row int) bool {
	t.Helper()
	c := b.Lookup(path, vec.KindBool)
	if c == nil {
		t.Fatalf("missing bool column %q", path)
	}
	i, ok := c.ValueAt(row)
	if !ok {
		t.Fatalf("column %q missing row %d", path, row)
	}
	return c.Bools[i] != 0
}

func lookupVariantJSON(t *testing.T, b *shred.Batch, path string, row int) string {
	t.Helper()
	c := b.Lookup(path, vec.KindVariant)
	if c == nil {
		t.Fatalf("missing variant column %q", path)
	}
	i, ok := c.ValueAt(row)
	if !ok {
		t.Fatalf("column %q missing row %d", path, row)
	}
	out, err := variant.AppendJSON(nil, c.Bytes(i))
	if err != nil {
		t.Fatalf("variant.AppendJSON(%q): %v", path, err)
	}
	return string(out)
}

func assertNoRawColumn(t *testing.T, b *shred.Batch) {
	t.Helper()
	for _, c := range b.Columns() {
		if c.Path == shred.RawPath && (c.Count > 0 || len(c.Data) > 0) {
			t.Fatalf("expected 0 bytes of _raw column data, got kind=%v count=%d bytes=%d", c.Kind, c.Count, len(c.Data))
		}
	}
}

func TestMapLogsToBatches_BodylessRecordsAcceptedWithoutRaw(t *testing.T) {
	records := []*logspb.LogRecord{
		{
			TimeUnixNano: 1763370000000000000,
			Attributes:   []*commonpb.KeyValue{kv("order.id", strVal("o-1"))},
		},
		{
			TimeUnixNano: 1763370001000000000,
			Body:         strVal(""),
			Attributes:   []*commonpb.KeyValue{kv("gen_ai.usage.input_tokens", intVal(1500))},
		},
		{
			TimeUnixNano: 1763370002000000000,
			EventName:    "gen_ai.user.message",
		},
		{
			TimeUnixNano: 1763370003000000000,
			TraceId:      []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10},
		},
		{
			TimeUnixNano: 1763370004000000000,
			SpanId:       []byte{0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, 0x11},
		},
		{
			TimeUnixNano:   1763370005000000000,
			SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_WARN,
		},
		{
			TimeUnixNano: 1763370006000000000,
			SeverityText: "ERROR",
		},
	}

	batches, stats := MapLogsToBatches([]*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: records}},
	}}, shred.Options{})
	defer ReleaseBatches(batches)

	if stats.Accepted != len(records) || stats.Rejected != 0 || stats.EmptyRecords != 0 {
		t.Fatalf("stats = %+v, want Accepted=%d Rejected=0", stats, len(records))
	}
	if len(batches) != 1 || batches[0].Index != DefaultIndex {
		t.Fatalf("batches = %d, want 1 batch for %q", len(batches), DefaultIndex)
	}
	b := batches[0].Batch
	if b.Rows != len(records) {
		t.Fatalf("Rows = %d, want %d", b.Rows, len(records))
	}
	assertNoRawColumn(t, b)

	if got := lookupString(t, b, "order.id", 0); got != "o-1" {
		t.Fatalf("row 0 order.id = %q, want o-1", got)
	}
	if got := lookupInt(t, b, "gen_ai.usage.input_tokens", 1); got != 1500 {
		t.Fatalf("row 1 input_tokens = %d, want 1500", got)
	}
	if got := lookupString(t, b, "event.name", 2); got != "gen_ai.user.message" {
		t.Fatalf("row 2 event.name = %q", got)
	}
	if got := lookupString(t, b, "trace_id", 3); got != "0102030405060708090a0b0c0d0e0f10" {
		t.Fatalf("row 3 trace_id = %q", got)
	}
	if got := lookupString(t, b, "span_id", 4); got != "aabbccddeeff0011" {
		t.Fatalf("row 4 span_id = %q", got)
	}
	if got := lookupString(t, b, "level", 5); got != "warn" {
		t.Fatalf("row 5 level = %q, want warn", got)
	}
	if got := lookupString(t, b, "level", 6); got != "error" {
		t.Fatalf("row 6 level = %q, want error", got)
	}
}

func TestMapLogsToBatches_VacuousRecordsRejected(t *testing.T) {
	batches, stats := MapLogsToBatches([]*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{
			LogRecords: []*logspb.LogRecord{
				{},
				{Body: strVal("")},
				{Body: bytesVal(nil)},
				{Body: kvVal()},
				nil,
			},
		}},
	}}, shred.Options{})
	defer ReleaseBatches(batches)

	if len(batches) != 0 {
		t.Fatalf("got %d batches, want 0", len(batches))
	}
	if stats.Accepted != 0 || stats.Rejected != 5 || stats.EmptyRecords != 5 || stats.ErrorMessage == "" {
		t.Fatalf("stats = %+v, want 5 empty rejected", stats)
	}
}

func TestMapLogsToBatches_TypedAttributesAndStructuredBody(t *testing.T) {
	rl := &logspb.ResourceLogs{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
			kv("service.name", strVal("agent-svc")),
			kv("host.name", strVal("node-7")),
			kv("process.pid", intVal(9001)),
		}},
		ScopeLogs: []*logspb.ScopeLogs{{
			Scope: &commonpb.InstrumentationScope{Name: "otel.genai", Version: "0.2.0"},
			LogRecords: []*logspb.LogRecord{{
				TimeUnixNano:   1763370000000000000,
				SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_INFO,
				EventName:      "gen_ai.client.inference.operation.details",
				Attributes: []*commonpb.KeyValue{
					kv("gen_ai.usage.input_tokens", intVal(2048)),
					kv("cost_usd", dblVal(0.0314)),
					kv("cached", boolVal(true)),
					kv("raw_sig", bytesVal([]byte{0xde, 0xad, 0xbe, 0xef})),
					kv("tags", arrVal(strVal("prod"), intVal(2), boolVal(false), nil)),
					kv("conflict.key", strVal("from-attr")),
					kv("nested_attr", kvVal(
						kv("winner", strVal("attr-val")),
						kv("num", intVal(7)),
					)),
				},
				Body: kvVal(
					kv("msg", strVal("structured body")),
					kv("conflict", kvVal(kv("key", strVal("from-body")))),
					kv("nested_attr", kvVal(
						kv("winner", strVal("body-val")),
						kv("only_body", strVal("kept")),
					)),
					kv("empty_obj", kvVal()),
					kv("items", arrVal(kvVal(kv("role", strVal("user")), kv("len", intVal(12))))),
				),
			}},
		}},
	}

	batches, stats := MapLogsToBatches([]*logspb.ResourceLogs{rl}, shred.Options{})
	defer ReleaseBatches(batches)

	if stats.Accepted != 1 || stats.Rejected != 0 {
		t.Fatalf("stats = %+v", stats)
	}
	b := batches[0].Batch
	assertNoRawColumn(t, b)

	if got := lookupString(t, b, "source", 0); got != "agent-svc" {
		t.Fatalf("source = %q", got)
	}
	if got := lookupString(t, b, "host", 0); got != "node-7" {
		t.Fatalf("host = %q", got)
	}
	if got := lookupInt(t, b, "resource.process.pid", 0); got != 9001 {
		t.Fatalf("resource.process.pid = %d", got)
	}
	if got := lookupInt(t, b, "gen_ai.usage.input_tokens", 0); got != 2048 {
		t.Fatalf("input_tokens = %d", got)
	}
	if got := lookupFloat(t, b, "cost_usd", 0); got != 0.0314 {
		t.Fatalf("cost_usd = %v", got)
	}
	if got := lookupBool(t, b, "cached", 0); !got {
		t.Fatalf("cached = false, want true")
	}
	if got := lookupString(t, b, "raw_sig", 0); got != "deadbeef" {
		t.Fatalf("raw_sig = %q", got)
	}
	if got := lookupVariantJSON(t, b, "tags", 0); got != `["prod",2,false,null]` {
		t.Fatalf("tags = %s", got)
	}
	// Attributes must take precedence over body members on the same path, without gathering.
	if got := lookupString(t, b, "conflict.key", 0); got != "from-attr" {
		t.Fatalf("conflict.key = %q, want from-attr", got)
	}
	if got := lookupString(t, b, "nested_attr.winner", 0); got != "attr-val" {
		t.Fatalf("nested_attr.winner = %q, want attr-val", got)
	}
	if got := lookupInt(t, b, "nested_attr.num", 0); got != 7 {
		t.Fatalf("nested_attr.num = %d, want 7", got)
	}
	if got := lookupString(t, b, "nested_attr.only_body", 0); got != "kept" {
		t.Fatalf("nested_attr.only_body = %q, want kept", got)
	}
	if got := lookupString(t, b, "msg", 0); got != "structured body" {
		t.Fatalf("msg = %q", got)
	}
	if got := lookupVariantJSON(t, b, "empty_obj", 0); got != `{}` {
		t.Fatalf("empty_obj = %s", got)
	}
	if got := lookupVariantJSON(t, b, "items", 0); got != `[{"role":"user","len":12}]` {
		t.Fatalf("items = %s", got)
	}
	if len(b.Gathered()) != 0 {
		t.Fatalf("unexpected gathered paths: %v", b.Gathered())
	}
}

func TestMapLogsToBatches_ColumnBudgetSpillsToRest(t *testing.T) {
	rl := &logspb.ResourceLogs{
		ScopeLogs: []*logspb.ScopeLogs{{
			LogRecords: []*logspb.LogRecord{{
				TimeUnixNano: 1763370000000000000,
				Attributes: []*commonpb.KeyValue{
					kv("keep1", intVal(1)),
					kv("extra", kvVal(
						kv("a", strVal("alpha")),
						kv("b", intVal(2)),
					)),
				},
			}},
		}},
	}

	// Reserve only 3 columns (source, sourcetype, keep1) so extra.a and extra.b spill to _rest.
	batches, stats := MapLogsToBatches([]*logspb.ResourceLogs{rl}, shred.Options{MaxColumns: 3})
	defer ReleaseBatches(batches)

	if stats.Accepted != 1 {
		t.Fatalf("stats = %+v", stats)
	}
	b := batches[0].Batch
	if got := lookupInt(t, b, "keep1", 0); got != 1 {
		t.Fatalf("keep1 = %d", got)
	}
	restJSON := lookupVariantJSON(t, b, shred.RestPath, 0)
	var restObj map[string]any
	if err := json.Unmarshal([]byte(restJSON), &restObj); err != nil {
		t.Fatalf("unmarshal _rest %q: %v", restJSON, err)
	}
	if restObj["extra.a"] != "alpha" || restObj["extra.b"] != float64(2) {
		t.Fatalf("_rest = %v, want extra.a=alpha and extra.b=2", restObj)
	}
}

func TestMapLogsToBatches_DeepNestingNoPanic(t *testing.T) {
	makeNestedKv := func(depth int) *commonpb.AnyValue {
		cur := strVal("leaf")
		for i := 0; i < depth; i++ {
			cur = kvVal(kv("n", cur))
		}
		return cur
	}
	makeNestedArr := func(depth int) *commonpb.AnyValue {
		cur := intVal(42)
		for i := 0; i < depth; i++ {
			cur = arrVal(cur)
		}
		return cur
	}

	// 80 levels (>64 flatten cap, <=256 variant cap): accepted with subtree at depth 64 stored as Variant.
	batches, stats := MapLogsToBatches([]*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{
			LogRecords: []*logspb.LogRecord{
				{TimeUnixNano: 100, Body: makeNestedKv(80)},
				{TimeUnixNano: 200, Attributes: []*commonpb.KeyValue{kv("arr", makeNestedArr(80))}},
			},
		}},
	}}, shred.Options{})
	defer ReleaseBatches(batches)

	if stats.Accepted != 2 || stats.Rejected != 0 {
		t.Fatalf("80-level stats = %+v, want Accepted=2 Rejected=0", stats)
	}
	b := batches[0].Batch
	deepPath := strings.Repeat("n.", maxFlattenDepth-1) + "n"
	got := lookupVariantJSON(t, b, deepPath, 0)
	if !strings.Contains(got, `"leaf"`) {
		t.Fatalf("deep variant = %s, want leaf", got)
	}
	gotArr := lookupVariantJSON(t, b, "arr", 1)
	if !strings.Contains(gotArr, "42") {
		t.Fatalf("deep array variant = %s, want 42", gotArr)
	}

	// 400 levels (>256 variant cap): cleanly rejected via RollbackRow without panicking or corrupting sibling rows.
	batches2, stats2 := MapLogsToBatches([]*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{
			LogRecords: []*logspb.LogRecord{
				{TimeUnixNano: 100, Attributes: []*commonpb.KeyValue{kv("ok", strVal("before"))}},
				{TimeUnixNano: 200, Attributes: []*commonpb.KeyValue{kv("ok", strVal("poison")), kv("deep", makeNestedArr(400))}},
				{TimeUnixNano: 300, Body: makeNestedKv(400)},
				{TimeUnixNano: 400, Attributes: []*commonpb.KeyValue{kv("ok", strVal("after"))}},
			},
		}},
	}}, shred.Options{})
	defer ReleaseBatches(batches2)

	if stats2.Accepted != 2 || stats2.InvalidRecords != 2 || stats2.Rejected != 2 {
		t.Fatalf("400-level stats = %+v, want Accepted=2 Invalid=2", stats2)
	}
	b2 := batches2[0].Batch
	if b2.Rows != 2 {
		t.Fatalf("Rows = %d, want 2", b2.Rows)
	}
	if got := lookupString(t, b2, "ok", 0); got != "before" {
		t.Fatalf("row 0 ok = %q, want before", got)
	}
	if got := lookupString(t, b2, "ok", 1); got != "after" {
		t.Fatalf("row 1 ok = %q, want after", got)
	}
}

func TestLogsToEvents_PreservesBodylessAndStructured(t *testing.T) {
	events := LogsToEvents([]*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{
			LogRecords: []*logspb.LogRecord{{
				TimeUnixNano: 1763370000000000000,
				EventName:    "gen_ai.user.message",
				Attributes: []*commonpb.KeyValue{
					kv("tokens", intVal(123)),
					kv("arr", arrVal(strVal("a"), intVal(1))),
				},
			}},
		}},
	}})
	if len(events) != 1 {
		t.Fatalf("events = %d, want 1", len(events))
	}
	ev := events[0]
	if ev.Raw != "" {
		t.Fatalf("Raw = %q, want empty", ev.Raw)
	}
	if ev.GetField("tokens").AsInt() != 123 {
		t.Fatalf("tokens = %v, want int 123", ev.GetField("tokens"))
	}
	if ev.GetField("event.name").AsString() != "gen_ai.user.message" {
		t.Fatalf("event.name = %q", ev.GetField("event.name").AsString())
	}
	arr := ev.GetField("arr").AsString()
	if !bytes.Equal([]byte(arr), []byte(`["a",1]`)) {
		t.Fatalf("arr = %q, want [\"a\",1]", arr)
	}
}

func TestShortProtobufTraceAndSpanIDsRejectedOrIgnored(t *testing.T) {
	// Log record with only a short 2-byte TraceId must be treated as vacuous/empty.
	logBatches, logStats := MapLogsToBatches([]*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{
			LogRecords: []*logspb.LogRecord{
				{TraceId: []byte{0xab, 0xcd}},
				{SpanId: []byte{0xab, 0xcd}},
			},
		}},
	}}, shred.Options{})
	defer ReleaseBatches(logBatches)
	if logStats.Accepted != 0 || logStats.EmptyRecords != 2 {
		t.Fatalf("short log IDs stats = %+v, want Accepted=0 EmptyRecords=2", logStats)
	}

	// LogsToEvents must also ignore non-canonical trace/span ID lengths.
	evs := LogsToEvents([]*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{
			LogRecords: []*logspb.LogRecord{{
				Body:    strVal("hello"),
				TraceId: []byte{0xab, 0xcd},
				SpanId:  []byte{0x12, 0x34},
			}},
		}},
	}})
	if len(evs) != 1 || !evs[0].GetField("trace_id").IsNull() || !evs[0].GetField("span_id").IsNull() {
		t.Fatalf("LogsToEvents stored invalid short IDs: %+v", evs)
	}

	// Span with only short TraceId/SpanId is vacuous; span with name and short IDs omits trace_id/span_id/parent_span_id.
	spanBatches, spanStats := MapTracesToBatches([]*tracepb.ResourceSpans{{
		ScopeSpans: []*tracepb.ScopeSpans{{
			Spans: []*tracepb.Span{
				{TraceId: []byte{0xab, 0xcd}, SpanId: []byte{0x12}},
				{
					Name:         "op",
					TraceId:      []byte{0xab, 0xcd},
					SpanId:       []byte{0x12},
					ParentSpanId: []byte{0x34},
					Links:        []*tracepb.Span_Link{{TraceId: []byte{0xab}, SpanId: []byte{0xcd}}},
				},
			},
		}},
	}}, shred.Options{})
	defer ReleaseBatches(spanBatches)
	if spanStats.Accepted != 1 || spanStats.EmptyRecords != 1 {
		t.Fatalf("short span IDs stats = %+v, want Accepted=1 EmptyRecords=1", spanStats)
	}
	b := spanBatches[0].Batch
	for _, field := range []string{"trace_id", "span_id", "parent_span_id"} {
		if c := b.Lookup(field, vec.KindString); c != nil {
			if _, ok := c.ValueAt(0); ok {
				t.Fatalf("span stored invalid short %s", field)
			}
		}
	}
	links := lookupVariantJSON(t, b, "span.links", 0)
	if strings.Contains(links, "trace_id") || strings.Contains(links, "span_id") {
		t.Fatalf("span links stored invalid short IDs: %s", links)
	}
}
