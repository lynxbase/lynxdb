package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestJobsCLI_DisplaysQueuedStateAndQueueWait(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/query/jobs":
			_, _ = w.Write([]byte(`{"data":{"jobs":[{"job_id":"qry_abc123","status":"queued","created_at":"2026-12-23T00:00:00Z","query":"source=main | stats count()","queue_wait_ms":425}]}}`))
		case "/api/v1/query/jobs/qry_abc123":
			_, _ = w.Write([]byte(`{"data":{"type":"job","job_id":"qry_abc123","status":"queued","query":"source=main | stats count()","queue_wait_ms":425,"progress":{"status":"queued","elapsed_ms":425,"queue_wait_ms":425}}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	out, _, err := runCmd(t, "--server", srv.URL, "--no-color", "jobs", "--status", "queued")
	if err != nil {
		t.Fatalf("jobs list: %v", err)
	}
	for _, want := range []string{"qry_abc123", "queued", "425"} {
		if !strings.Contains(out, want) {
			t.Errorf("jobs list output missing %q:\n%s", want, out)
		}
	}

	detail, _, err := runCmd(t, "--server", srv.URL, "--no-color", "jobs", "qry_abc123")
	if err != nil {
		t.Fatalf("jobs detail: %v", err)
	}
	for _, want := range []string{"qry_abc123", "queued", "425"} {
		if !strings.Contains(detail, want) {
			t.Errorf("jobs detail output missing %q:\n%s", want, detail)
		}
	}
}
