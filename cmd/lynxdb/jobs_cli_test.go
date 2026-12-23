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
			_, _ = w.Write([]byte(`{"data":{"jobs":[{"job_id":"qry_abc123","key_id":"ak_123456789012","key_name":"agent","status":"queued","created_at":"2026-12-23T00:00:00Z","query":"source=main | stats count()","queue_wait_ms":425}]}}`))
		case "/api/v1/query/jobs/qry_abc123":
			_, _ = w.Write([]byte(`{"data":{"type":"job","job_id":"qry_abc123","key_id":"ak_123456789012","key_name":"agent","status":"queued","query":"source=main | stats count()","queue_wait_ms":425,"progress":{"status":"queued","elapsed_ms":425,"queue_wait_ms":425}}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	out, _, err := runCmd(t, "--server", srv.URL, "--no-color", "jobs", "--status", "queued")
	if err != nil {
		t.Fatalf("jobs list: %v", err)
	}
	for _, want := range []string{"qry_abc123", "agent", "queued", "425"} {
		if !strings.Contains(out, want) {
			t.Errorf("jobs list output missing %q:\n%s", want, out)
		}
	}

	detail, _, err := runCmd(t, "--server", srv.URL, "--no-color", "jobs", "qry_abc123")
	if err != nil {
		t.Fatalf("jobs detail: %v", err)
	}
	for _, want := range []string{"qry_abc123", "agent", "queued", "425"} {
		if !strings.Contains(detail, want) {
			t.Errorf("jobs detail output missing %q:\n%s", want, detail)
		}
	}
}

func TestAuthCLI_MaxConcurrentCreateListUpdate(t *testing.T) {
	var sawCreateCap, sawUpdateCap bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/auth/keys":
			buf := make([]byte, 256)
			n, _ := r.Body.Read(buf)
			if strings.Contains(string(buf[:n]), `"max_concurrent":4`) {
				sawCreateCap = true
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"data":{"id":"ak_123456789012","name":"agent","prefix":"lynx_ak_123456789012","scope":"query","max_concurrent":4,"token":"lynx_ak_123456789012_secret","api_key":"ak_123456789012:lynx_ak_123456789012_secret","created_at":"2026-12-23T00:00:00Z"}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/auth/keys":
			_, _ = w.Write([]byte(`{"data":{"keys":[{"id":"ak_123456789012","name":"agent","prefix":"lynx_ak_123456789012","scope":"query","max_concurrent":4,"created_at":"2026-12-23T00:00:00Z"}]}}`))
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/auth/keys/ak_123456789012":
			buf := make([]byte, 256)
			n, _ := r.Body.Read(buf)
			if strings.Contains(string(buf[:n]), `"max_concurrent":8`) {
				sawUpdateCap = true
			}
			_, _ = w.Write([]byte(`{"data":{"id":"ak_123456789012","name":"agent","prefix":"lynx_ak_123456789012","scope":"query","max_concurrent":8,"created_at":"2026-12-23T00:00:00Z"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	_, stderr, err := runCmd(t, "--server", srv.URL, "--no-color", "auth", "create", "--name", "agent", "--scope", "query", "--max-concurrent", "4")
	if err != nil {
		t.Fatalf("auth create: %v", err)
	}
	if !sawCreateCap || !strings.Contains(stderr, "4") {
		t.Fatalf("auth create did not transmit/display max_concurrent: saw=%v stderr=%s", sawCreateCap, stderr)
	}

	out, _, err := runCmd(t, "--server", srv.URL, "--no-color", "auth", "list")
	if err != nil {
		t.Fatalf("auth list: %v", err)
	}
	if !strings.Contains(out, "agent") || !strings.Contains(out, "4") {
		t.Fatalf("auth list missing key or max_concurrent:\n%s", out)
	}

	_, _, err = runCmd(t, "--server", srv.URL, "--no-color", "auth", "update", "ak_123456789012", "--max-concurrent", "8")
	if err != nil {
		t.Fatalf("auth update: %v", err)
	}
	if !sawUpdateCap {
		t.Fatal("auth update did not transmit max_concurrent=8")
	}
}
