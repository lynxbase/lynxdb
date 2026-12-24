package shred

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestSplitIndexedPath(t *testing.T) {
	cases := []struct {
		key        string
		wantOK     bool
		wantPrefix string
		wantIdx    int
		wantSuffix string
	}{
		{"llm.input_messages.0.message.role", true, "llm.input_messages", 0, "message.role"},
		{"llm.input_messages.12.message.tool_calls.1.tool_call.function.arguments", true, "llm.input_messages", 12, "message.tool_calls.1.tool_call.function.arguments"},
		{"tags.0", true, "tags", 0, ""},
		{"tags.99999", true, "tags", 99999, ""},
		{"tags.100000", false, "", 0, ""},     // 6 digits exceeds maxIndexedDigits
		{"tags.01.name", false, "", 0, ""},    // leading zero rejected
		{"0.message.role", false, "", 0, ""},  // empty prefix rejected
		{"tags.0.", false, "", 0, ""},         // trailing empty suffix rejected
		{"service.v1.name", false, "", 0, ""}, // non-numeric segment
		{"plain_key", false, "", 0, ""},
	}
	for _, tc := range cases {
		prefix, idx, suffix, ok := SplitIndexedPath(tc.key)
		if ok != tc.wantOK || prefix != tc.wantPrefix || idx != tc.wantIdx || suffix != tc.wantSuffix {
			t.Errorf("SplitIndexedPath(%q) = (%q, %d, %q, %v), want (%q, %d, %q, %v)",
				tc.key, prefix, idx, suffix, ok, tc.wantPrefix, tc.wantIdx, tc.wantSuffix, tc.wantOK)
		}
		pb, ib, sb, okb := SplitIndexedPathBytes([]byte(tc.key))
		if okb != tc.wantOK || string(pb) != tc.wantPrefix || ib != tc.wantIdx || string(sb) != tc.wantSuffix {
			t.Errorf("SplitIndexedPathBytes(%q) = (%q, %d, %q, %v), want (%q, %d, %q, %v)",
				tc.key, pb, ib, sb, okb, tc.wantPrefix, tc.wantIdx, tc.wantSuffix, tc.wantOK)
		}
	}
}

func TestJSONFoldIndexedAttributesOpenInference120Turns(t *testing.T) {
	var sb strings.Builder
	sb.WriteString(`{"ts":1700000000000,"trace_id":"abc","span_name":"agent.step"`)
	const turns = 120
	const toolsPerTurn = 3
	for i := 0; i < turns; i++ {
		fmt.Fprintf(&sb, `,"llm.input_messages.%d.message.role":"assistant"`, i)
		fmt.Fprintf(&sb, `,"llm.input_messages.%d.message.content":"turn-%d-prompt"`, i, i)
		for j := 0; j < toolsPerTurn; j++ {
			fmt.Fprintf(&sb, `,"llm.input_messages.%d.message.tool_calls.%d.tool_call.id":"call_%d_%d"`, i, j, i, j)
			fmt.Fprintf(&sb, `,"llm.input_messages.%d.message.tool_calls.%d.tool_call.function.name":"tool_%d"`, i, j, j)
			fmt.Fprintf(&sb, `,"llm.input_messages.%d.message.tool_calls.%d.tool_call.function.arguments":"{\"turn\":%d,\"slot\":%d}"`, i, j, i, j)
		}
	}
	sb.WriteByte('}')
	doc := []byte(sb.String())

	// Unfolded (default) creates >1,300 physical columns.
	unfolded := NewBatch(Options{TimeField: "ts"})
	if err := unfolded.AddJSON(doc, 1); err != nil {
		t.Fatal(err)
	}
	if len(unfolded.Columns()) < 1000 {
		t.Fatalf("expected unfolded batch to have >1000 columns, got %d", len(unfolded.Columns()))
	}

	// Folded keeps total columns tiny (ts, trace_id, span_name, llm.input_messages).
	folded := NewBatch(Options{TimeField: "ts", FoldIndexedAttributes: true})
	if err := folded.AddJSON(doc, 1); err != nil {
		t.Fatal(err)
	}
	if len(folded.Columns()) > 10 {
		t.Fatalf("expected folded batch to have <=10 columns, got %d", len(folded.Columns()))
	}
	col := folded.Lookup("llm.input_messages", vec.KindVariant)
	if col == nil || col.Count != 1 {
		t.Fatalf("expected llm.input_messages KindVariant column with 1 row, got %v", col)
	}
	js, err := variant.AppendJSON(nil, col.Bytes(0))
	if err != nil {
		t.Fatalf("variant.AppendJSON: %v", err)
	}
	var arr []map[string]any
	if err := json.Unmarshal(js, &arr); err != nil {
		t.Fatalf("unmarshal folded JSON: %v", err)
	}
	if len(arr) != turns {
		t.Fatalf("len(arr) = %d, want %d", len(arr), turns)
	}
	msg119 := arr[119]["message"].(map[string]any)
	if msg119["content"] != "turn-119-prompt" {
		t.Fatalf("turn 119 content = %v", msg119["content"])
	}
	tcs := msg119["tool_calls"].([]any)
	if len(tcs) != toolsPerTurn {
		t.Fatalf("turn 119 tool_calls len = %d, want %d", len(tcs), toolsPerTurn)
	}
	tc2 := tcs[2].(map[string]any)["tool_call"].(map[string]any)
	if tc2["id"] != "call_119_2" {
		t.Fatalf("turn 119 tool_call[2].id = %v", tc2["id"])
	}
}

func TestIndexedFolderOutOfOrderSparseAndMixedKeys(t *testing.T) {
	b := NewBatch(Options{FoldIndexedAttributes: true})
	// Out-of-order indices with a gap (index 1 missing -> null) and mixed numeric+string siblings.
	doc := []byte(`{"ts":1,"items.2.name":"two","items.0.name":"zero","mixed.0.a":1,"mixed.0.0":2,"mixed.0.b":3}`)
	if err := b.AddJSON(doc, 1); err != nil {
		t.Fatal(err)
	}
	itemsCol := b.Lookup("items", vec.KindVariant)
	if itemsCol == nil || itemsCol.Count != 1 {
		t.Fatal("missing items variant column")
	}
	js, err := variant.AppendJSON(nil, itemsCol.Bytes(0))
	if err != nil {
		t.Fatal(err)
	}
	var arr []any
	if err := json.Unmarshal(js, &arr); err != nil {
		t.Fatal(err)
	}
	if len(arr) != 3 || arr[1] != nil {
		t.Fatalf("expected [obj, null, obj], got %s", js)
	}
	if arr[0].(map[string]any)["name"] != "zero" || arr[2].(map[string]any)["name"] != "two" {
		t.Fatalf("unexpected element values: %s", js)
	}

	mixedCol := b.Lookup("mixed", vec.KindVariant)
	if mixedCol == nil || mixedCol.Count != 1 {
		t.Fatal("missing mixed variant column")
	}
	mjs, err := variant.AppendJSON(nil, mixedCol.Bytes(0))
	if err != nil {
		t.Fatal(err)
	}
	var marr []map[string]any
	if err := json.Unmarshal(mjs, &marr); err != nil {
		t.Fatalf("unmarshal mixed: %v (%s)", err, mjs)
	}
	if len(marr) != 1 || marr[0]["0"] != float64(2) || marr[0]["a"] != float64(1) || marr[0]["b"] != float64(3) {
		t.Fatalf("unexpected mixed element: %s", mjs)
	}
}
