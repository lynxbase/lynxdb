package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"
)

func TestDataDirLockRefusesSecondHolder(t *testing.T) {
	dir := t.TempDir()

	first, err := acquireDataDirLock(dir)
	if err != nil {
		t.Fatalf("first acquire: unexpected error: %v", err)
	}

	second, err := acquireDataDirLock(dir)
	if err == nil {
		_ = second.Close()
		t.Fatalf("second acquire on a held data directory: got no error, want refusal")
	}
	if !strings.Contains(err.Error(), dir) {
		t.Errorf("second acquire error %q does not name the data directory %q", err, dir)
	}

	if err := first.Close(); err != nil {
		t.Fatalf("release first hold: %v", err)
	}

	third, err := acquireDataDirLock(dir)
	if err != nil {
		t.Fatalf("acquire after release: unexpected error: %v", err)
	}
	_ = third.Close()
}

// TestRunServerRefusesHeldDataDir drives runServer itself, so it fails if the
// lock call is missing from the start path or placed after the PID file.
func TestRunServerRefusesHeldDataDir(t *testing.T) {
	dir := t.TempDir()

	first, err := acquireDataDirLock(dir)
	if err != nil {
		t.Fatalf("first holder: unexpected error: %v", err)
	}
	defer func() { _ = first.Close() }()

	cmd := &cobra.Command{Use: "server"}
	cmd.Flags().StringVar(&flagAddr, "addr", "", "")
	cmd.Flags().StringVar(&flagDataDir, "data-dir", "", "")
	cmd.Flags().StringVar(&flagLogLevel, "log-level", "", "")
	cmd.Flags().BoolVar(&flagAuthEnabled, "auth", false, "")
	cmd.Flags().BoolVar(&flagTLSEnabled, "tls", false, "")
	if err := cmd.Flags().Set("data-dir", dir); err != nil {
		t.Fatalf("set data-dir: %v", err)
	}
	if err := cmd.Flags().Set("addr", "127.0.0.1:0"); err != nil {
		t.Fatalf("set addr: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- runServer(cmd, nil) }()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("runServer on a held data directory: got no error, want refusal")
		}
		if !strings.Contains(err.Error(), "in use by another LynxDB server") {
			t.Errorf("runServer error %q does not say the directory is in use", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("runServer on a held data directory did not return; it started serving instead of refusing")
	}

	if _, err := os.Stat(filepath.Join(dir, "lynxdb.pid")); !os.IsNotExist(err) {
		t.Errorf("refused server wrote the PID file: stat err = %v", err)
	}
}
