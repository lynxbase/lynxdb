package cli

import (
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestQueryLimitAll_StreamsIncrementally(t *testing.T) {
	var streamHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/query/stream" {
			t.Errorf("unexpected path %q, want /api/v1/query/stream", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		streamHits.Add(1)
		w.Header().Set("Content-Type", "application/x-ndjson")
		flusher, _ := w.(http.Flusher)
		for i := 1; i <= 3; i++ {
			fmt.Fprintf(w, "{\"host\":\"web-%d\",\"status\":%d}\n", i, 200+i)
			if flusher != nil {
				flusher.Flush()
			}
		}
		fmt.Fprint(w, "{\"__meta\":{\"total\":3,\"took_ms\":2}}\n")
	}))
	defer srv.Close()

	// 1. NDJSON streaming with --limit all
	stdout, _, err := runCmd(t, "--server", srv.URL, "--format", "ndjson", "--no-stats", "query", "--limit", "all", "source=main")
	if err != nil {
		t.Fatalf("ndjson --limit all: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != 3 {
		t.Fatalf("ndjson lines = %d, want 3:\n%s", len(lines), stdout)
	}
	var first map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil || first["host"] != "web-1" {
		t.Fatalf("first line = %q, err=%v", lines[0], err)
	}

	// 2. CSV streaming with --limit all
	stdout, _, err = runCmd(t, "--server", srv.URL, "--format", "csv", "--no-stats", "query", "--limit", "all", "source=main")
	if err != nil {
		t.Fatalf("csv --limit all: %v", err)
	}
	records, err := csv.NewReader(strings.NewReader(stdout)).ReadAll()
	if err != nil {
		t.Fatalf("parse csv: %v\n%s", err, stdout)
	}
	if len(records) != 4 || records[0][0] != "host" || records[0][1] != "status" || records[3][0] != "web-3" {
		t.Fatalf("csv records = %v", records)
	}

	// 3. TSV streaming with --limit all
	stdout, _, err = runCmd(t, "--server", srv.URL, "--format", "tsv", "--no-stats", "query", "--limit", "all", "source=main")
	if err != nil {
		t.Fatalf("tsv --limit all: %v", err)
	}
	tsvLines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(tsvLines) != 4 || tsvLines[0] != "host\tstatus" || tsvLines[1] != "web-1\t201" {
		t.Fatalf("tsv lines = %v", tsvLines)
	}

	if got := streamHits.Load(); got != 3 {
		t.Fatalf("stream endpoint hits = %d, want 3", got)
	}
}

func TestQueryLimitFlagValidation(t *testing.T) {
	for _, bad := range []string{"-1", "abc"} {
		_, _, err := runCmd(t, "query", "--limit", bad, "source=main")
		var usage usageError
		if !errors.As(err, &usage) {
			t.Errorf("--limit %q: got %v, want usageError", bad, err)
		}
	}
}
