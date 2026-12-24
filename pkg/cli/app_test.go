package cli

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"

	"github.com/lynxbase/lynxdb/pkg/api/rest"
	"github.com/lynxbase/lynxdb/pkg/config"
)

func TestNewRootCmd_WithBinaryNameAndExtraCommands(t *testing.T) {
	resetAllFlags(t)
	t.Setenv("LYNXDB_CONFIG", "")

	var ranExtra bool
	extra := &cobra.Command{
		Use:   "cluster-status",
		Short: "Show cluster topology",
		RunE: func(_ *cobra.Command, _ []string) error {
			ranExtra = true
			return nil
		},
	}

	root := NewRootCmd(
		WithBinaryName("lynxdb-ee"),
		WithExtraCommands(extra),
	)
	if root.Use != "lynxdb-ee" {
		t.Fatalf("root.Use = %q, want lynxdb-ee", root.Use)
	}

	root.SetArgs([]string{"cluster-status"})
	if err := root.Execute(); err != nil {
		t.Fatalf("extra command failed: %v", err)
	}
	if !ranExtra {
		t.Fatal("extra command did not run")
	}

	// Bare welcome output uses the configured binary name.
	root = NewRootCmd(WithBinaryName("lynxdb-ee"))
	root.SetArgs(nil)
	stdout, _, err := captureOutput(t, root.Execute)
	if err != nil {
		t.Fatalf("welcome failed: %v", err)
	}
	if !strings.Contains(stdout, "lynxdb-ee server") {
		t.Fatalf("welcome output missing custom binary name:\n%s", stdout)
	}
}

func TestNewRootCmd_WithExtraConfigLoader(t *testing.T) {
	resetAllFlags(t)
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	if err := os.WriteFile(cfgPath, []byte("listen: \"127.0.0.1:0\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var loadedPath string
	root := NewRootCmd(WithExtraConfigLoader(func(path string) error {
		loadedPath = path
		return nil
	}))
	root.SetArgs([]string{"config", "validate", "--config", cfgPath})
	if _, _, err := captureOutput(t, root.Execute); err != nil {
		t.Fatalf("config validate failed: %v", err)
	}
	if loadedPath != cfgPath {
		t.Fatalf("extra config loader got %q, want %q", loadedPath, cfgPath)
	}

	wantErr := errors.New("invalid enterprise section")
	root = NewRootCmd(WithExtraConfigLoader(func(string) error {
		return wantErr
	}))
	root.SetArgs([]string{"config", "validate", "--config", cfgPath})
	_, _, err := captureOutput(t, root.Execute)
	if !errors.Is(err, wantErr) {
		t.Fatalf("config validate err = %v, want %v", err, wantErr)
	}
}

func TestNewRootCmd_WithServerHookErrorCleansUpPreviousHooks(t *testing.T) {
	resetAllFlags(t)
	t.Setenv("LYNXDB_CONFIG", "")

	var events []string
	wantErr := errors.New("second hook failed")

	root := NewRootCmd(
		WithServerHook(func(_ context.Context, _ *config.Config) ([]rest.ServerOption, func(context.Context) error, error) {
			events = append(events, "hook1-start")
			opt := rest.WithRoutes(func(mux *http.ServeMux, _ *rest.Server) {
				mux.HandleFunc("GET /api/v1/hook1", func(http.ResponseWriter, *http.Request) {})
			})
			return []rest.ServerOption{opt}, func(context.Context) error {
				events = append(events, "hook1-stop")
				return nil
			}, nil
		}),
		WithServerHook(func(_ context.Context, _ *config.Config) ([]rest.ServerOption, func(context.Context) error, error) {
			events = append(events, "hook2-start")
			return nil, nil, wantErr
		}),
	)

	root.SetArgs([]string{"server", "--data-dir", t.TempDir(), "--addr", "127.0.0.1:0"})
	_, _, err := captureOutput(t, root.Execute)
	if !errors.Is(err, wantErr) {
		t.Fatalf("server err = %v, want %v", err, wantErr)
	}
	got := strings.Join(events, ",")
	if got != "hook1-start,hook2-start,hook1-stop" {
		t.Fatalf("hook lifecycle = %q, want hook1-start,hook2-start,hook1-stop", got)
	}
}

func TestHandleError_ExitCodes(t *testing.T) {
	resetAllFlags(t)

	root := NewRootCmd()
	globalQuiet = true
	if code := HandleError(root, nil); code != 0 {
		t.Fatalf("nil err code = %d, want 0", code)
	}
	if code := HandleError(root, noResultsError{}); code != exitNoResults {
		t.Fatalf("noResultsError code = %d, want %d", code, exitNoResults)
	}
	if code := HandleError(root, usageError("bad flag")); code != exitUsage {
		t.Fatalf("usageError code = %d, want %d", code, exitUsage)
	}
	if code := HandleError(root, context.Canceled); code != exitInterrupted {
		t.Fatalf("context.Canceled code = %d, want %d", code, exitInterrupted)
	}
}
