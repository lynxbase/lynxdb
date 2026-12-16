//go:build clitest

package cli_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestHealthWithAuth(t *testing.T) {
	t.Parallel()
	srv := startServerWithDataDir(t, t.TempDir(), "--auth")
	r := runLynxDBWithEnv(t, map[string]string{"LYNXDB_SERVER": srv.BaseURL}, "health")
	if r.ExitCode != 0 || !strings.Contains(r.Stdout, `"status":"healthy"`) {
		t.Fatalf("health without a key: %+v", r)
	}
}

func TestHealthProfile(t *testing.T) {
	t.Parallel()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/health" || r.Header.Get("Authorization") != "" {
			t.Errorf("unexpected request %s %s or credentials", r.Method, r.URL.Path)
		}
		fmt.Fprint(w, `{"data":{"status":"healthy"}}`)
	}))
	defer srv.Close()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("profiles:\n  local:\n    url: "+srv.URL+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	r := runLynxDB(t, "health", "--config", path, "--profile", "local", "--token", "unused", "--tls-skip-verify", "--quiet")
	if r.ExitCode != 0 || r.Stdout != "" || r.Stderr != "" {
		t.Fatalf("quiet health: %+v", r)
	}
}

func TestHealthExitCodes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		code int
		body string
		exit int
	}{
		{"degraded", 200, `{"data":{"status":"degraded","reasons":["low space"]}}`, 1},
		{"unhealthy", 200, `{"data":{"status":"unhealthy"}}`, 1},
		{"missing status", 200, `{"data":{}}`, 1},
		{"malformed", 200, "oops", 1},
		{"unauthorized", 401, `{"error":{"code":"AUTH_REQUIRED","message":"key required"}}`, 1},
		{"unavailable", 503, `{"data":{"status":"healthy"}}`, 1},
		{"timeout", 0, "", 5},
		{"unreachable", 0, "", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.exit == 5 {
					<-r.Context().Done()
					return
				}
				w.WriteHeader(tc.code)
				fmt.Fprint(w, tc.body)
			}))
			defer srv.Close()
			if tc.exit == 3 {
				srv.Close()
			}
			args := []string{"health", "--server", srv.URL}
			if tc.exit == 5 {
				args = append(args, "--timeout", "100ms")
			}
			if tc.name != "degraded" {
				args = append(args, "--quiet")
			}
			r := runLynxDB(t, args...)
			if r.ExitCode != tc.exit {
				t.Fatalf("want exit %d: %+v", tc.exit, r)
			}
			if tc.name == "degraded" {
				if !strings.Contains(r.Stdout, "degraded") || !strings.Contains(r.Stdout, "low space") {
					t.Errorf("missing health details: %+v", r)
				}
			} else if r.Stdout != "" || r.Stderr != "" {
				t.Errorf("output with --quiet: %+v", r)
			}
		})
	}
}
