package shred

import (
	"fmt"
	"strings"
	"testing"
)

func buildOpenInferenceJSONSpan(turns, toolsPerTurn int) []byte {
	var sb strings.Builder
	sb.WriteString(`{"ts":1700000000000,"trace_id":"t0","span_name":"agent.turn"`)
	for i := 0; i < turns; i++ {
		fmt.Fprintf(&sb, `,"llm.input_messages.%d.message.role":"assistant"`, i)
		fmt.Fprintf(&sb, `,"llm.input_messages.%d.message.content":"turn-%d-message-content-payload"`, i, i)
		for j := 0; j < toolsPerTurn; j++ {
			fmt.Fprintf(&sb, `,"llm.input_messages.%d.message.tool_calls.%d.tool_call.id":"call_%d_%d"`, i, j, i, j)
			fmt.Fprintf(&sb, `,"llm.input_messages.%d.message.tool_calls.%d.tool_call.function.name":"tool_%d"`, i, j, j)
			fmt.Fprintf(&sb, `,"llm.input_messages.%d.message.tool_calls.%d.tool_call.function.arguments":"{\"turn\":%d,\"slot\":%d}"`, i, j, i, j)
		}
	}
	sb.WriteByte('}')

	return []byte(sb.String())
}

func BenchmarkFoldIndexedAttributesJSON50Turns(b *testing.B) {
	doc := buildOpenInferenceJSONSpan(50, 3)
	batch := NewBatch(Options{TimeField: "ts", FoldIndexedAttributes: true})
	b.ReportAllocs()
	b.SetBytes(int64(len(doc)))
	for b.Loop() {
		batch.Reset()
		if err := batch.AddJSON(doc, 1); err != nil {
			b.Fatal(err)
		}
	}
}
