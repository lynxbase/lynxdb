package otlpcommon

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
)

func buildOpenInferenceAttrs(turns, toolsPerTurn int) []*commonpb.KeyValue {
	attrs := make([]*commonpb.KeyValue, 0, turns*(2+toolsPerTurn*3)+4)
	attrs = append(attrs,
		&commonpb.KeyValue{Key: "openinference.span.kind", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "LLM"}}},
		&commonpb.KeyValue{Key: "llm.model_name", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "claude-sonnet"}}},
	)
	for i := 0; i < turns; i++ {
		attrs = append(attrs,
			&commonpb.KeyValue{Key: fmt.Sprintf("llm.input_messages.%d.message.role", i), Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "assistant"}}},
			&commonpb.KeyValue{Key: fmt.Sprintf("llm.input_messages.%d.message.content", i), Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: fmt.Sprintf("prompt-turn-%d", i)}}},
		)
		for j := 0; j < toolsPerTurn; j++ {
			attrs = append(attrs,
				&commonpb.KeyValue{Key: fmt.Sprintf("llm.input_messages.%d.message.tool_calls.%d.tool_call.id", i, j), Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: fmt.Sprintf("call_%d_%d", i, j)}}},
				&commonpb.KeyValue{Key: fmt.Sprintf("llm.input_messages.%d.message.tool_calls.%d.tool_call.function.name", i, j), Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: fmt.Sprintf("fn_%d", j)}}},
				&commonpb.KeyValue{Key: fmt.Sprintf("llm.input_messages.%d.message.tool_calls.%d.tool_call.function.arguments", i, j), Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: fmt.Sprintf(`{"turn":%d,"tool":%d,"needle":"unique_token_%d_%d"}`, i, j, i, j)}}},
			)
		}
	}

	return attrs
}

func TestOTLPFoldIndexedAttributesOpenInference120Turns(t *testing.T) {
	attrs := buildOpenInferenceAttrs(120, 3)
	rls := []*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{
			LogRecords: []*logspb.LogRecord{{
				TimeUnixNano: 1_700_000_000_000_000_000,
				Attributes:   attrs,
			}},
		}},
	}}

	unfoldedBatches, _ := MapLogsToBatchesWithOptions(nil, rls, MapOptions{})
	defer ReleaseBatches(unfoldedBatches)
	if len(unfoldedBatches) != 1 {
		t.Fatalf("expected 1 unfolded batch, got %d", len(unfoldedBatches))
	}
	unfoldedCols := len(unfoldedBatches[0].Batch.Columns())

	foldedBatches, _ := MapLogsToBatchesWithOptions(nil, rls, MapOptions{FoldIndexedAttributes: true})
	defer ReleaseBatches(foldedBatches)
	if len(foldedBatches) != 1 {
		t.Fatalf("expected 1 folded batch, got %d", len(foldedBatches))
	}
	fb := foldedBatches[0].Batch
	foldedCols := len(fb.Columns())

	// Acceptance gate: >=90% reduction in physical column count, total under 100 columns.
	if foldedCols >= 100 || float64(foldedCols) > float64(unfoldedCols)*0.10 {
		t.Fatalf("expected >=90%% column reduction and <100 cols; unfolded=%d folded=%d", unfoldedCols, foldedCols)
	}

	col := fb.Lookup("llm.input_messages", vec.KindVariant)
	if col == nil || col.Count != 1 {
		t.Fatalf("expected folded llm.input_messages column, got %v", col)
	}
	js, err := variant.AppendJSON(nil, col.Bytes(0))
	if err != nil {
		t.Fatal(err)
	}
	var arr []map[string]any
	if err := json.Unmarshal(js, &arr); err != nil {
		t.Fatal(err)
	}
	if len(arr) != 120 {
		t.Fatalf("len(arr) = %d, want 120", len(arr))
	}
	tc := arr[119]["message"].(map[string]any)["tool_calls"].([]any)[2].(map[string]any)["tool_call"].(map[string]any)
	if tc["id"] != "call_119_2" {
		t.Fatalf("got %v, want call_119_2", tc["id"])
	}
}

func TestFoldIndexedAttributesStandalone(t *testing.T) {
	b := shred.NewBatch(shred.Options{})
	var folder shred.IndexedFolder
	attrs := buildOpenInferenceAttrs(10, 2)
	other := 0
	b.NextRow()
	n, err := FoldIndexedAttributes(b, 0, attrs, &folder, func(_ int, kv *commonpb.KeyValue) error {
		other++
		if f := b.FieldOfString(kv.Key); f != nil {
			b.PutStr(f, 0, kv.Value.GetStringValue())
		}

		return nil
	})
	if err != nil || n == 0 {
		t.Fatalf("FoldIndexedAttributes = (%d, %v)", n, err)
	}
	b.AppendRows([]int64{100}, n)
	if other != 2 {
		t.Fatalf("expected 2 non-indexed attrs, got %d", other)
	}
	if b.Lookup("llm.input_messages", vec.KindVariant) == nil {
		t.Fatal("missing folded llm.input_messages column")
	}
}
