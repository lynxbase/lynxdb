package client

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestReadNDJSON_Basic(t *testing.T) {
	input := `{"message":"line1","level":"info"}
{"message":"line2","level":"error"}
{"__meta":{"total":2,"took_ms":5}}
`
	var lines []json.RawMessage

	meta, err := readNDJSON(strings.NewReader(input), func(line json.RawMessage) error {
		lines = append(lines, line)

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if len(lines) != 2 {
		t.Fatalf("got %d lines, want 2", len(lines))
	}
	if meta == nil {
		t.Fatal("meta is nil")
	}
	if meta.Total != 2 {
		t.Errorf("meta.Total = %d, want 2", meta.Total)
	}
	if meta.TookMS != 5 {
		t.Errorf("meta.TookMS = %d, want 5", meta.TookMS)
	}
}

func TestReadNDJSON_StreamError(t *testing.T) {
	input := `{"message":"ok"}
{"__error":{"code":"STREAM_ERROR","message":"scan failed"}}
`
	var lines []json.RawMessage

	_, err := readNDJSON(strings.NewReader(input), func(line json.RawMessage) error {
		lines = append(lines, line)

		return nil
	})
	if err == nil {
		t.Fatal("expected error")
	}

	if !strings.Contains(err.Error(), "scan failed") {
		t.Errorf("error = %q, want to contain 'scan failed'", err.Error())
	}
	if len(lines) != 1 {
		t.Errorf("got %d lines before error, want 1", len(lines))
	}
}

func TestReadNDJSON_EmptyLines(t *testing.T) {
	input := `
{"message":"line1"}

{"message":"line2"}

{"__meta":{"total":2,"scanned":50,"took_ms":1}}
`
	var count int

	meta, err := readNDJSON(strings.NewReader(input), func(_ json.RawMessage) error {
		count++

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Errorf("count = %d, want 2", count)
	}
	if meta == nil || meta.Total != 2 {
		t.Errorf("meta = %+v", meta)
	}
}

func TestQueryStream_StripsUnsupportedFields(t *testing.T) {
	var rawBody map[string]interface{}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/query/stream" {
			t.Fatalf("path = %q, want /api/v1/query/stream", r.URL.Path)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		if err := json.Unmarshal(body, &rawBody); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = io.WriteString(w, "{\"message\":\"ok\"}\n{\"__meta\":{\"total\":1,\"took_ms\":1}}\n")
	}))
	defer srv.Close()

	c := NewClient(WithBaseURL(srv.URL))
	meta, err := c.QueryStream(context.Background(), QueryRequest{
		Q:       "source=main | head 10",
		Limit:   10,
		Offset:  20,
		Timeout: "500ms",
		Format:  "json",
	}, func(_ json.RawMessage) error {
		return nil
	})
	if err != nil {
		t.Fatalf("QueryStream: %v", err)
	}
	if meta == nil || meta.Total != 1 {
		t.Fatalf("meta = %+v, want total=1", meta)
	}
	if rawBody["timeout"] != "500ms" {
		t.Fatalf("timeout: %v", rawBody)
	}
	if _, ok := rawBody["limit"]; ok {
		t.Fatalf("request body unexpectedly included limit: %v", rawBody)
	}
	if _, ok := rawBody["offset"]; ok {
		t.Fatalf("request body unexpectedly included offset: %v", rawBody)
	}
	if _, ok := rawBody["format"]; ok {
		t.Fatalf("request body unexpectedly included format: %v", rawBody)
	}
	if _, ok := rawBody["profile"]; ok {
		t.Fatalf("request body unexpectedly included profile: %v", rawBody)
	}
	if got := rawBody["q"]; got != "source=main | head 10" {
		t.Fatalf("q = %v, want query text", got)
	}
}

func TestReadNDJSON_MetaError(t *testing.T) {
	input := `{"message":"row1"}
{"message":"row2"}
{"__meta":{"error":{"code":"EXECUTION_ERROR","message":"block 3 failed"},"total":2,"took_ms":12}}
`
	var lines []json.RawMessage
	meta, err := readNDJSON(strings.NewReader(input), func(line json.RawMessage) error {
		lines = append(lines, line)
		return nil
	})
	if err == nil {
		t.Fatal("expected error from __meta.error")
	}
	if !strings.Contains(err.Error(), "EXECUTION_ERROR") || !strings.Contains(err.Error(), "block 3 failed") {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(lines) != 2 {
		t.Fatalf("lines = %d, want 2", len(lines))
	}
	if meta == nil || meta.Total != 2 || meta.Error == nil {
		t.Fatalf("meta = %+v, want total=2 and error populated", meta)
	}
}

func TestReadNDJSON_MetaStatsAndWarnings(t *testing.T) {
	input := `{"host":"web-1"}
{"__meta":{"total":1,"took_ms":4,"stats":{"blocks":2,"rows_matched":1},"warnings":["field missing"]}}
`
	meta, err := readNDJSON(strings.NewReader(input), func(_ json.RawMessage) error {
		return nil
	})
	if err != nil {
		t.Fatalf("readNDJSON: %v", err)
	}
	if meta == nil || meta.Total != 1 || meta.TookMS != 4 {
		t.Fatalf("meta = %+v", meta)
	}
	if len(meta.Warnings) != 1 || meta.Warnings[0] != "field missing" {
		t.Fatalf("warnings = %v", meta.Warnings)
	}
	if len(meta.Stats) == 0 || !strings.Contains(string(meta.Stats), `"blocks":2`) {
		t.Fatalf("stats = %s", meta.Stats)
	}
}

func TestReadNDJSON_RequiresCompleteStream(t *testing.T) {
	for _, tc := range []struct {
		name      string
		input     string
		wantRows  int
		wantError string
	}{
		{"missing terminal", "{\"id\":1}\n", 1, "missing terminal __meta"},
		{"empty body", "", 0, "missing terminal __meta"},
		{"malformed terminal", "{\"id\":1}\n{\"__meta\":{", 1, "decode stream metadata"},
		{"null terminal", "{\"__meta\":null}\n", 0, "missing stream metadata"},
		{"row count mismatch", "{\"id\":1}\n{\"__meta\":{\"total\":2}}\n", 1, "row count mismatch"},
		{"row after terminal", "{\"__meta\":{\"total\":0}}\n{\"id\":1}\n", 0, "after terminal __meta"},
		{"malformed error", "{\"id\":1}\n{\"__error\":{\n", 1, "decode stream error"},
		{"valid empty stream", "{\"__meta\":{\"total\":0,\"took_ms\":1}}\n", 0, ""},
		{"valid result", "{\"id\":1}\n{\"__meta\":{\"total\":1,\"took_ms\":1}}\n", 1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := 0
			meta, err := readNDJSON(strings.NewReader(tc.input), func(_ json.RawMessage) error {
				rows++
				return nil
			})
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Errorf("error = %v, want %q", err, tc.wantError)
				}
			} else if err != nil || meta == nil || meta.Total != tc.wantRows {
				t.Errorf("meta = %+v, error = %v, want total=%d", meta, err, tc.wantRows)
			}
			if rows != tc.wantRows {
				t.Errorf("delivered %d rows, want %d", rows, tc.wantRows)
			}
		})
	}
}
