package cli

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestConnectionProfileResolution(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("HOME", dir)
	t.Setenv("XDG_CONFIG_HOME", dir)
	t.Setenv("LYNXDB_CONFIG", "")
	t.Setenv("LYNXDB_TOKEN", "env-token")
	t.Setenv("LYNXDB_PROFILE", "")
	t.Setenv("LYNXDB_SERVER", "")

	type request struct{ server, auth string }
	requests := make(chan request, 32)
	var hits atomic.Int32
	server := func(name string) *httptest.Server {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			if r.URL.Path == "/health" {
				_, _ = io.WriteString(w, `{"data":{"status":"healthy"}}`)
				return
			}
			requests <- request{name, r.Header.Get("Authorization")}
			_, _ = io.WriteString(w, `{"data":{"total_events":1}}`)
		}))
		t.Cleanup(srv.Close)
		return srv
	}
	prod, other := server("prod"), server("other")
	cfgPath := filepath.Join(dir, "config.yaml")
	cfg := fmt.Sprintf("profiles:\n  prod:\n    url: %q\n    token: profile-token\n  other:\n    url: %q\n", prod.URL, other.URL)
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LYNXDB_SERVER", other.URL)

	for _, tc := range []struct {
		name, envProfile, authServer, wantToken string
		args                                    []string
	}{
		{"flag without project file", "", "prod", "profile-token", []string{"--profile", "prod"}},
		{"environment profile", "prod", "prod", "profile-token", nil},
		{"explicit token wins", "prod", "prod", "flag-token", []string{"--token", "flag-token"}},
		{"same server override", "prod", "prod", "profile-token", []string{"--server", prod.URL}},
		{"different server override", "prod", "other", "env-token", []string{"--server", other.URL}},
		{"profile without token", "other", "other", "env-token", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resetAllFlags(t)
			t.Setenv("LYNXDB_PROFILE", tc.envProfile)
			cmd := NewRootCmd()
			cmd.SetArgs(append([]string{"--config", cfgPath, "status", "--format", "json"}, tc.args...))
			_, _, err := captureOutput(t, cmd.Execute)
			if err != nil {
				t.Fatal(err)
			}
			got := <-requests
			if want := (request{tc.authServer, "Bearer " + tc.wantToken}); got != want {
				t.Errorf("request = %+v, want %+v", got, want)
			}
		})
	}
	before := hits.Load()
	resetAllFlags(t)
	cmd := NewRootCmd()
	cmd.SetArgs([]string{"--config", cfgPath, "--profile", "missing", "status"})
	_, _, err := captureOutput(t, cmd.Execute)
	var usage usageError
	if !errors.As(err, &usage) || !strings.Contains(err.Error(), `profile "missing" not found. Available: other, prod`) {
		t.Errorf("missing profile: got %v, want usage error listing profiles", err)
	}
	if hits.Load() != before {
		t.Error("missing profile made a server request")
	}
	resetAllFlags(t)
	t.Setenv("LYNXDB_PROFILE", "missing")
	cmd = NewRootCmd()
	cmd.SetArgs([]string{"--config", cfgPath, "config", "list-profiles", "--format", "json"})
	if _, _, err := captureOutput(t, cmd.Execute); err != nil {
		t.Fatalf("cannot list profiles to repair invalid selection: %v", err)
	}
}
