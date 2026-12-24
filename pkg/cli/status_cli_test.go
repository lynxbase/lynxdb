package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/client"
)

func TestStatus_JSON_ContainsExpectedKeys(t *testing.T) {
	baseURL := newTestServer(t)

	stdout, _, err := runCmd(t, "--server", baseURL, "status", "--format", "json")
	if err != nil {
		t.Fatalf("status failed: %v", err)
	}

	var result map[string]interface{}
	if err := json.Unmarshal([]byte(strings.TrimSpace(stdout)), &result); err != nil {
		t.Fatalf("parse status JSON: %v\noutput: %q", err, stdout)
	}

	expectedKeys := []string{"uptime_seconds", "total_events", "part_count", "health", "query_memory_used_bytes", "query_memory_limit_bytes"}
	for _, k := range expectedKeys {
		if _, ok := result[k]; !ok {
			t.Errorf("status JSON missing key %q, got keys: %v", k, cliMapKeys(result))
		}
	}
}

func TestStatus_Table_ContainsLabels(t *testing.T) {
	baseURL := newTestServer(t)

	stdout, _, err := runCmd(t, "--server", baseURL, "status", "--format", "table")
	if err != nil {
		t.Fatalf("status failed: %v", err)
	}

	if !strings.Contains(stdout, "Events") {
		t.Errorf("expected 'Events' in table status output")
	}

	if !strings.Contains(stdout, "Storage") {
		t.Errorf("expected 'Storage' in table status output")
	}
}

// TestStatus_FailsWhenNotHealthy pins that status prints what it learned
// and then fails when the server is not healthy.
func TestStatus_FailsWhenNotHealthy(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/stats", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"uptime_seconds": 14, "total_events": 3}})
	})
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"status": "degraded", "reasons": []string{"merges falling behind ingest"}}})
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	stdout, _, err := runCmd(t, "--server", srv.URL, "status", "--format", "json")
	if err == nil || !strings.Contains(err.Error(), "server is degraded") {
		t.Fatalf("got %v, want a degraded server error", err)
	}
	var result statusJSON
	if err := json.Unmarshal([]byte(stdout), &result); err != nil || result.Health != "degraded" ||
		len(result.Reasons) != 1 || result.Reasons[0] != "merges falling behind ingest" {
		t.Errorf("status printed no status before failing: %q", stdout)
	}
	stdout, _, err = runCmd(t, "--server", srv.URL, "status", "--format", "table")
	if err == nil || !strings.Contains(stdout, "merges falling behind ingest") {
		t.Errorf("missing reason in table: %q", stdout)
	}
}

func TestIndexesAndStatusShowFailedIndexes(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/indexes", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{
			"indexes": []map[string]any{
				{"name": "broken", "state": "failed", "error": "manifest is damaged", "events": 0, "bytes": 0, "parts": 0},
				{"name": "good", "state": "active", "events": 42, "bytes": 1024, "parts": 1},
			},
		}})
	})
	mux.HandleFunc("GET /api/v1/stats", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{
			"uptime_seconds":          10,
			"total_events":            42,
			"index_count":             1,
			"unavailable_index_count": 1,
			"indexes": []map[string]any{
				{"name": "good", "state": "active", "events": 42},
				{"name": "broken", "state": "failed", "error": "manifest is damaged"},
			},
		}})
	})
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{
			"status":  "degraded",
			"reasons": []string{"index set aside at startup"},
		}})
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	out, _, err := runCmd(t, "--server", srv.URL, "indexes", "--format", "table")
	if err != nil {
		t.Fatalf("indexes table: %v", err)
	}
	if !strings.Contains(out, "STATE") || !strings.Contains(out, "failed") || !strings.Contains(out, "ERROR") || !strings.Contains(out, "manifest") {
		t.Fatalf("indexes table missing failed state/error:\n%s", out)
	}

	out, _, err = runCmd(t, "--server", srv.URL, "indexes", "--format", "json")
	if err != nil {
		t.Fatalf("indexes json: %v", err)
	}
	if !strings.Contains(out, `"state":"failed"`) || !strings.Contains(out, `"error":"manifest is damaged"`) {
		t.Fatalf("indexes json missing failed state/error:\n%s", out)
	}

	out, _, err = runCmd(t, "--server", srv.URL, "status", "--format", "json")
	if err == nil || !strings.Contains(err.Error(), "degraded") {
		t.Fatalf("status with failed index: err=%v, want degraded", err)
	}
	var st statusJSON
	if uerr := json.Unmarshal([]byte(out), &st); uerr != nil || st.UnavailableIndexCount != 1 {
		t.Fatalf("status JSON = %q (err=%v), want unavailable_index_count=1", out, uerr)
	}
}

// TestInspectionJSON pins that the inspection commands print JSON objects
// keyed by lowercase snake_case names, never table headers, in json,
// ndjson and non-terminal auto output.
func TestInspectionJSON(t *testing.T) {
	baseURL := setupServerWithData(t)
	if _, _, err := runCmd(t, "--server", baseURL, "query", "source=main | head 1"); err != nil {
		t.Fatal(err)
	}

	for _, c := range []struct {
		args []string
		keys []string
	}{
		{[]string{"status"}, []string{"uptime_seconds", "storage_bytes", "total_events", "index_count", "part_count", "oldest_event", "newest_event", "health", "indexes"}},
		{[]string{"indexes"}, []string{"name", "events", "bytes", "parts", "retention", "first_event", "last_event"}},
		{[]string{"fields"}, []string{"name", "indexes"}},
		{[]string{"fields", "status"}, []string{"name", "indexes"}},
		{[]string{"fields", "status", "--values"}, []string{"value", "count"}},
		{[]string{"jobs"}, []string{"job_id", "status", "query", "created_at"}},
	} {
		for _, format := range []string{"json", "ndjson", "auto"} {
			args := append([]string{"--server", baseURL, "--format", format}, c.args...)
			stdout, _, err := runCmd(t, args...)
			if err != nil {
				t.Fatalf("%v: %v", args, err)
			}
			lines := strings.Split(strings.TrimSpace(stdout), "\n")
			if c.args[0] == "status" && len(lines) != 1 {
				t.Errorf("%v: status printed %d lines, want one object", args, len(lines))
			}
			for _, line := range lines {
				var obj map[string]any
				if err := json.Unmarshal([]byte(line), &obj); err != nil {
					t.Fatalf("%v: %q is not a JSON object: %v", args, line, err)
				}
				for _, k := range c.keys {
					if _, ok := obj[k]; !ok {
						t.Errorf("%v: %s lacks %q", args, line, k)
					}
				}
				for k := range obj {
					if k != strings.ToLower(k) || strings.Contains(k, " ") {
						t.Errorf("%v: key %q is not lowercase snake_case", args, k)
					}
				}
			}
		}
	}
}

func TestIndexesDeleteCLI(t *testing.T) {
	server := setupServerWithData(t)
	args := []string{"--server", server, "--format", "json", "indexes", "delete", "main"}
	if _, _, err := runCmdWithStdin(t, "yes\n", args...); err == nil || !strings.Contains(err.Error(), "--yes") {
		t.Fatalf("delete without terminal: %v", err)
	}
	if _, _, err := runCmd(t, append(args, "--yes", "--timeout=-1s")...); err == nil || !strings.Contains(err.Error(), "--timeout") {
		t.Fatalf("delete with negative timeout: %v", err)
	}
	stdout, _, err := runCmd(t, append(args, "--yes")...)
	if err != nil {
		t.Fatal(err)
	}
	var result client.DeleteIndexResult
	if err := json.Unmarshal([]byte(stdout), &result); err != nil || result.Index != "main" || result.Events != 1000 {
		t.Fatalf("delete: %q, %v", stdout, err)
	}
	if _, _, err := runCmd(t, append(args, "-y")...); !client.IsNotFound(err) {
		t.Fatalf("delete again: %v, want NOT_FOUND", err)
	}
}

func TestIndexesRetentionCLI(t *testing.T) {
	server := newTestServer(t)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, server+"/api/v1/indexes/audit", strings.NewReader(`{"retention":"365d"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create index: %s", resp.Status)
	}
	out, _, err := runCmd(t, "--server", server, "indexes", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var index client.IndexInfo
	if err := json.Unmarshal([]byte(out), &index); err != nil || index.Name != "audit" || index.Retention != "365d" {
		t.Errorf("indexes JSON: %q, %v", out, err)
	}
	out, _, err = runCmd(t, "--server", server, "indexes", "--format", "table")
	if err != nil || !strings.Contains(out, "RETENTION") || !strings.Contains(out, "365d") {
		t.Errorf("indexes table: %q, %v", out, err)
	}
	out, _, err = runCmd(t, "--server", server, "status", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var status statusJSON
	if err := json.Unmarshal([]byte(out), &status); err != nil || len(status.Indexes) != 1 || status.Indexes[0].RetentionOverride != "365d" {
		t.Errorf("status JSON: %q, %v", out, err)
	}
}

func TestListProfilesJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	for _, args := range [][]string{
		{"--config", path, "config", "add-profile", "prod", "--url", "https://logs.example.com", "--token", "secret"},
		{"--config", path, "config", "add-profile", "dev", "--url", "http://localhost:3100"},
	} {
		if _, _, err := runCmd(t, args...); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
	}

	stdout, _, err := runCmd(t, "--config", path, "--format", "json", "config", "list-profiles")
	if err != nil {
		t.Fatal(err)
	}
	want := `{"name":"dev","url":"http://localhost:3100","auth":false}` + "\n" +
		`{"name":"prod","url":"https://logs.example.com","auth":true}` + "\n"
	if stdout != want {
		t.Errorf("got %q, want %q", stdout, want)
	}
}
