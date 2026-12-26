package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// respondJSON serves body as the JSON answer of every request.
func respondJSON(t *testing.T, body map[string]any) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(srv.Close)

	return srv.URL
}

func TestQueryPrintsServerWarnings(t *testing.T) {
	for _, rows := range [][]map[string]any{{{"n": 1}}, {}} {
		url := respondJSON(t, map[string]any{
			"data": map[string]any{"type": "events", "events": rows, "total": len(rows)},
			"meta": map[string]any{"warnings": []string{"field stauts is in no index", "second"}},
		})

		stdout, stderr, err := runCmd(t, "--server", url, "query", "--format", "json", "source=main | where stauts = 1")
		if err != nil {
			t.Fatalf("query failed: %v", err)
		}
		if strings.Contains(stdout, "stauts") {
			t.Errorf("a warning went to stdout: %q", stdout)
		}
		for _, w := range []string{"field stauts is in no index", "second"} {
			if !strings.Contains(stderr, w) {
				t.Errorf("%d rows: stderr lacks the warning %q:\n%s", len(rows), w, stderr)
			}
		}

		_, stderr, err = runCmd(t, "--server", url, "--quiet", "query", "--format", "json", "source=main | where stauts = 1")
		if err != nil {
			t.Fatalf("query failed: %v", err)
		}
		if strings.Contains(stderr, "stauts") {
			t.Errorf("--quiet printed a warning:\n%s", stderr)
		}
	}
}

func TestIngestWarnsOfFailedAndExpiredEvents(t *testing.T) {
	path := writeTemp(t, "app.log", "one\ntwo\nthree\nfour\n")
	cases := []struct {
		data map[string]any
		want string
	}{
		{map[string]any{"accepted": 1, "failed": 1, "expired": 2}, "3 of 4 events were not stored: 1 failed, 2 expired (older than the server's retention)."},
		{map[string]any{"accepted": 4, "failed": 0, "expired": 0}, ""},
	}
	for _, c := range cases {
		url := respondJSON(t, map[string]any{"data": c.data})

		_, stderr, err := runCmd(t, "--server", url, "ingest", path)
		if err != nil {
			t.Fatalf("ingest failed: %v", err)
		}
		if c.want == "" && strings.Contains(stderr, "not stored") {
			t.Errorf("%v: unexpected warning:\n%s", c.data, stderr)
		}
		if c.want != "" && !strings.Contains(stderr, c.want) {
			t.Errorf("%v: stderr lacks %q:\n%s", c.data, c.want, stderr)
		}

		_, stderr, err = runCmd(t, "--server", url, "--quiet", "ingest", path)
		if err != nil {
			t.Fatalf("ingest failed: %v", err)
		}
		if strings.Contains(stderr, "not stored") {
			t.Errorf("--quiet printed a warning:\n%s", stderr)
		}
	}
}

func TestIngestAllExpiredFails(t *testing.T) {
	path := writeTemp(t, "old.log", "one\ntwo\nthree\nfour\n")
	// The ingest answers all expired; the indexes and status answers give
	// the retention the error must name.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/indexes"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{"indexes": []map[string]any{
					{"name": "web", "retention": "7d", "retention_override": "7d"},
				}},
			})
		case strings.HasSuffix(r.URL.Path, "/status"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{"retention": map[string]any{"policy": "168h0m0s"}},
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{"accepted": 0, "failed": 0, "expired": 4},
			})
		}
	}))
	t.Cleanup(srv.Close)

	_, stderr, err := runCmd(t, "--server", srv.URL, "ingest", path, "--index", "web")
	if err == nil {
		t.Fatal("ingest of all-expired events succeeded, want an error")
	}
	for _, want := range []string{
		"none of the 4 events was stored",
		"all are older than the web index retention of 7d",
		"LYNXDB_RETENTION=0",
		"restart",
	} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr lacks %q:\n%s", want, stderr)
		}
	}
	if strings.Contains(stderr, "Ingested 0 events") {
		t.Errorf("stderr reports success for an all-expired load:\n%s", stderr)
	}

	// --quiet must still fail, and still say why.
	_, stderr, err = runCmd(t, "--server", srv.URL, "--quiet", "ingest", path, "--index", "web")
	if err == nil {
		t.Fatal("--quiet ingest of all-expired events succeeded, want an error")
	}
	if !strings.Contains(stderr, "none of the 4 events was stored") {
		t.Errorf("--quiet stderr lacks the error:\n%s", stderr)
	}
}

func TestIngestPartialExpiryStaysSuccess(t *testing.T) {
	path := writeTemp(t, "mixed.log", "one\ntwo\nthree\nfour\n")
	url := respondJSON(t, map[string]any{
		"data": map[string]any{"accepted": 2, "failed": 0, "expired": 2},
	})

	_, stderr, err := runCmd(t, "--server", url, "ingest", path)
	if err != nil {
		t.Fatalf("partial expiry failed: %v", err)
	}
	if !strings.Contains(stderr, "2 of 4 events were not stored: 0 failed, 2 expired") {
		t.Errorf("stderr lacks the warning:\n%s", stderr)
	}
	if strings.Contains(stderr, "none of the") {
		t.Errorf("partial expiry reported as an error:\n%s", stderr)
	}
}

func TestServerQueryWritesOutputFile(t *testing.T) {
	url := respondJSON(t, map[string]any{
		"data": map[string]any{"type": "aggregate", "columns": []string{"n"}, "rows": [][]any{{3}}},
	})
	path := filepath.Join(t.TempDir(), "out.csv")

	stdout, _, err := runCmd(t, "--server", url, "--format", "csv", "query", "--output", path, "source=main | stats count() as n")
	if err != nil {
		t.Fatal(err)
	}
	if stdout != "" {
		t.Errorf("rows went to stdout: %q", stdout)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "n\n3\n" {
		t.Errorf("file holds %q, want the CSV rows", got)
	}
}
