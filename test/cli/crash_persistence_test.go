//go:build clitest

package cli_test

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A hard kill after a flush loses no rows: the restarted server reads them
// from the flushed part, removes a part file that the kill left half
// written, and writes the lone flushed run of the closed partition again,
// as it writes every closed partition's flushed runs once it goes quiet.
func TestServer_ForcedCrash_FlushedPartSurvivesRestart(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	srv := startServerWithDataDir(t, dataDir)

	ingestFile(t, srv, testdataLog("backend_server.log"))
	assertServerCount(t, srv, 26)

	indexDir := filepath.Join(dataDir, "indexes", "main")
	partPath := waitForFinalPart(t, indexDir, 5*time.Second)
	// A part file that was being written when the process died ends in .tmp.
	staleTmpPath := filepath.Join(indexDir, "forced_crash_cleanup.part.tmp")
	if err := os.WriteFile(staleTmpPath, []byte("stale"), 0o644); err != nil {
		t.Fatalf("write stale tmp file: %v", err)
	}

	if err := srv.hardKill(10 * time.Second); err != nil {
		t.Fatalf("hard kill server: %v", err)
	}

	restarted := startServerWithDataDir(t, dataDir)

	assertServerCount(t, restarted, 26)

	if _, err := os.Stat(staleTmpPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale tmp file still present after restart: err=%v", err)
	}
	// The rows are those of the part: the server keeps no log of them
	// beside it. Its one flushed run is written again under a new name.
	index := waitForIdleIndex(t, restarted, "main", 10*time.Second)
	parts, rows := 0.0, 0.0
	// An index that wrote nothing since it opened has no writes_by_tier.
	writes, _ := index["writes_by_tier"].([]interface{})
	for _, w := range writes {
		tier, _ := w.(map[string]interface{})
		n, _ := tier["parts"].(float64)
		r, _ := tier["rows"].(float64)
		parts, rows = parts+n, rows+r
	}
	if parts != 1 || rows != 26 {
		t.Fatalf("written since the restart: %v parts of %v rows, want the flushed run's 26 rows in one part: %v", parts, rows, index)
	}
	if _, err := os.Stat(partPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the flushed part is still there after its run was written again: err=%v", err)
	}
	if final, err := findFinalPart(indexDir); err != nil || final == "" {
		t.Fatalf("no final part after restart: %q, %v", final, err)
	}
	assertServerCount(t, restarted, 26)
}

// waitForIdleIndex returns the stats of the index of srv once it runs no
// merge and has no runs left to merge.
func waitForIdleIndex(t *testing.T, srv *Server, name string, timeout time.Duration) map[string]interface{} {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		resp, err := http.Get(srv.BaseURL + "/api/v1/indexes")
		if err != nil {
			t.Fatalf("list indexes: %v", err)
		}
		var body struct {
			Data struct {
				Indexes []map[string]interface{} `json:"indexes"`
			} `json:"data"`
		}
		err = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("decode indexes: %v", err)
		}
		for _, index := range body.Data.Indexes {
			if index["name"] == name && index["merges_running"] == float64(0) && index["runs_to_merge"] == float64(0) {
				return index
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("index %s still merging after %s: %v", name, timeout, body.Data.Indexes)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func assertServerCount(t *testing.T, srv *Server, want int) {
	t.Helper()

	r := runLynxDB(t, "--server", srv.BaseURL, "query", "--format", "json",
		`source=main | stats count() as count`)
	if r.ExitCode != 0 {
		t.Fatalf("query exit %d, stderr: %s", r.ExitCode, r.Stderr)
	}
	if got := jsonCount(t, r.Stdout); got != want {
		t.Fatalf("count = %d, want %d", got, want)
	}
}

func waitForFinalPart(t *testing.T, indexDir string, timeout time.Duration) string {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	backoff := 10 * time.Millisecond
	const maxBackoff = 500 * time.Millisecond

	for {
		partPath, err := findFinalPart(indexDir)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("scan for final part: %v", err)
		}
		if partPath != "" {
			return partPath
		}
		if ctx.Err() != nil {
			t.Fatalf("final part not visible within %s under %s", timeout, indexDir)
		}

		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			t.Fatalf("final part not visible within %s under %s", timeout, indexDir)
		}

		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

func findFinalPart(root string) (string, error) {
	var partPath string

	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if d.Name() == "lost+found" {
				return filepath.SkipDir
			}

			return nil
		}
		if !strings.HasSuffix(d.Name(), ".part") {
			return nil
		}

		partPath = path

		return filepath.SkipAll
	})
	if err != nil {
		return "", err
	}

	return partPath, nil
}
