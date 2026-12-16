package rest

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestQueryStream_Basic(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	ingestTestEvents(t, srv.Addr(), 50, 5)

	resp, err := http.Post(
		fmt.Sprintf("http://%s/api/v1/query/stream", srv.Addr()),
		"application/json",
		strings.NewReader(`{"q":"source=main"}`),
	)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Fatalf("status: %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/x-ndjson" {
		t.Fatalf("content-type: %q", ct)
	}

	scanner := bufio.NewScanner(resp.Body)
	var lines []map[string]interface{}
	for scanner.Scan() {
		var obj map[string]interface{}
		if err := json.Unmarshal(scanner.Bytes(), &obj); err != nil {
			t.Fatalf("invalid JSON line: %v", err)
		}
		lines = append(lines, obj)
	}

	if len(lines) < 2 {
		t.Fatalf("expected at least 2 lines (events + meta), got %d", len(lines))
	}

	// Last line should be __meta.
	last := lines[len(lines)-1]
	meta, ok := last["__meta"].(map[string]interface{})
	if !ok {
		t.Fatalf("last line should be __meta, got: %v", last)
	}
	total := int(meta["total"].(float64))
	if total != 50 {
		t.Fatalf("total: got %d, want 50", total)
	}
	if meta["took_ms"] == nil {
		t.Fatal("missing took_ms")
	}
	if len(lines) != 51 {
		t.Fatalf("lines: got %d, want 50 events and meta", len(lines))
	}

	for _, line := range lines[:len(lines)-1] {
		if _, hasRaw := line["_raw"]; !hasRaw {
			t.Fatalf("event line missing _raw: %v", line)
		}
		if line["source"] != "/var/log/app.log" {
			t.Fatalf("event line source = %v, want /var/log/app.log", line["source"])
		}
	}
}

func TestQueryStream_EmptyResult(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	resp, err := http.Post(
		fmt.Sprintf("http://%s/api/v1/query/stream", srv.Addr()),
		"application/json",
		strings.NewReader(`{"q":"source=main"}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Fatalf("status: %d", resp.StatusCode)
	}

	scanner := bufio.NewScanner(resp.Body)
	var lines []map[string]interface{}
	for scanner.Scan() {
		var obj map[string]interface{}
		json.Unmarshal(scanner.Bytes(), &obj)
		lines = append(lines, obj)
	}

	if len(lines) != 1 {
		t.Fatalf("expected 1 line (meta only), got %d", len(lines))
	}
	meta := lines[0]["__meta"].(map[string]interface{})
	if int(meta["total"].(float64)) != 0 {
		t.Fatalf("total: %v", meta["total"])
	}
}

func TestQueryStream_StatsQuery(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	ingestTestEvents(t, srv.Addr(), 30, 3)

	resp, err := http.Post(
		fmt.Sprintf("http://%s/api/v1/query/stream", srv.Addr()),
		"application/json",
		strings.NewReader(`{"q":"source=main | stats count() as count by host"}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Fatalf("status: %d", resp.StatusCode)
	}

	scanner := bufio.NewScanner(resp.Body)
	var lines []map[string]interface{}
	for scanner.Scan() {
		var obj map[string]interface{}
		json.Unmarshal(scanner.Bytes(), &obj)
		lines = append(lines, obj)
	}

	if len(lines) != 4 {
		t.Fatalf("lines: got %d, want 3 hosts and meta", len(lines))
	}
	last := lines[len(lines)-1]
	if _, ok := last["__meta"]; !ok {
		t.Fatal("last line should be __meta")
	}
	// Data lines should have host and count.
	for _, line := range lines[:len(lines)-1] {
		if _, ok := line["host"]; !ok {
			t.Fatalf("missing host: %v", line)
		}
		if _, ok := line["count"]; !ok {
			t.Fatalf("missing count: %v", line)
		}
	}
}

func TestQueryStream_ParseError(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	resp, err := http.Post(
		fmt.Sprintf("http://%s/api/v1/query/stream", srv.Addr()),
		"application/json",
		strings.NewReader(`{"q":"INVALID @@@"}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 400 {
		t.Fatalf("status: %d, want 400", resp.StatusCode)
	}
}

func TestQueryStream_MissingQuery(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	resp, err := http.Post(
		fmt.Sprintf("http://%s/api/v1/query/stream", srv.Addr()),
		"application/json",
		strings.NewReader(`{}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 400 {
		t.Fatalf("status: %d, want 400", resp.StatusCode)
	}
}

func TestQueryStream_RejectsUnsupportedFields(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	resp, err := http.Post(
		fmt.Sprintf("http://%s/api/v1/query/stream", srv.Addr()),
		"application/json",
		strings.NewReader(`{"q":"source=main","limit":10,"offset":0,"wait":0,"format":"ndjson"}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status: %d, want 400", resp.StatusCode)
	}

	var result map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	errObj := result["error"].(map[string]interface{})
	msg := errObj["message"].(string)
	for _, field := range []string{"limit", "offset", "wait", "format"} {
		if !strings.Contains(msg, field) {
			t.Fatalf("message %q missing field %q", msg, field)
		}
	}
}

type disconnectOnFlush struct {
	*httptest.ResponseRecorder
	disconnect func()
}

func (w disconnectOnFlush) Flush() {
	w.ResponseRecorder.Flush()
	w.disconnect()
}

func TestQueryStreamDisconnectDuringFlush(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()
	line := fmt.Sprintf("{\"message\":%q}\n", strings.Repeat("x", 4096))
	if _, err := srv.DB().AppendLines("main", []byte(strings.Repeat(line, 600))); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, "POST", "/api/v1/query/stream", strings.NewReader(`{"q":"source=main | fields message"}`))
	req.Header.Set("Content-Type", "application/json")
	w := disconnectOnFlush{httptest.NewRecorder(), func() {
		if srv.DB().ActiveQueries() != 1 {
			t.Error("stream released its slot before flush")
		}
		cancel()
	}}
	srv.handleQueryStream(w, req)
	if !w.Flushed || w.Code != 200 || w.Body.Len() >= 2<<20 || strings.Contains(w.Body.String(), "__meta") {
		t.Fatalf("status %d, flushed %t, wrote %d bytes", w.Code, w.Flushed, w.Body.Len())
	}
	if srv.DB().ActiveQueries() != 0 {
		t.Fatal("stream retained its slot")
	}
}
