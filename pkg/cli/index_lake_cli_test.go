package cli

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
)

func TestIndexLakeCLI_FlagValidationAndExitCodes(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		wantCode int
	}{
		{
			name:     "missing source arg",
			args:     []string{"index-lake", "--index-prefix", "s3://idx/pfx/"},
			wantCode: exitUsage,
		},
		{
			name:     "missing index-prefix flag",
			args:     []string{"index-lake", "s3://src/pfx/"},
			wantCode: exitUsage,
		},
		{
			name:     "invalid source scheme",
			args:     []string{"index-lake", "http://src/pfx/", "--index-prefix", "s3://idx/pfx/"},
			wantCode: exitUsage,
		},
		{
			name:     "invalid workers",
			args:     []string{"index-lake", "s3://src/pfx/", "--index-prefix", "s3://idx/pfx/", "--workers", "0"},
			wantCode: exitUsage,
		},
		{
			name:     "invalid max-memory",
			args:     []string{"index-lake", "s3://src/pfx/", "--index-prefix", "s3://idx/pfx/", "--max-memory", "notabytesize"},
			wantCode: exitUsage,
		},
		{
			name:     "invalid max-overhead",
			args:     []string{"index-lake", "s3://src/pfx/", "--index-prefix", "s3://idx/pfx/", "--max-overhead", "1.5"},
			wantCode: exitUsage,
		},
		{
			name:     "invalid vblock-rows",
			args:     []string{"index-lake", "s3://src/pfx/", "--index-prefix", "s3://idx/pfx/", "--vblock-rows", "100"},
			wantCode: exitUsage,
		},
		{
			name:     "mutually exclusive index-prefix and index-dir",
			args:     []string{"index-lake", "s3://src/pfx/", "--index-prefix", "s3://idx/pfx/", "--index-dir", "/tmp/idx"},
			wantCode: exitUsage,
		},
		{
			name:     "file uri rejected in index-dir",
			args:     []string{"index-lake", "s3://src/pfx/", "--index-dir", "file:///tmp/idx"},
			wantCode: exitUsage,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := NewRootCmd()
			cmd.SetArgs(tt.args)
			cmd.SetOut(io.Discard)
			cmd.SetErr(io.Discard)
			err := cmd.Execute()
			if err == nil {
				t.Fatalf("expected error for args %v", tt.args)
			}
			prevQuiet := globalQuiet
			globalQuiet = true
			code := HandleError(cmd, err)
			globalQuiet = prevQuiet
			if code != tt.wantCode {
				t.Fatalf("HandleError(%v) = %d, want %d", err, code, tt.wantCode)
			}
		})
	}
}

func TestIndexLakeCLI_RenderSummaryFormats(t *testing.T) {
	sum := &indexer.Summary{
		FilesScanned:         10,
		FilesIndexed:         8,
		FilesSkippedExisting: 1,
		FilesRaced412:        1,
		FilesFailed:          0,
		SourceBytes:          100 << 20,
		SidecarBytes:         4 << 20,
		OverheadRatio:        0.04,
		ThroughputMBS:        250.5,
		PeakRSSBytes:         32 << 20,
		S3Gets:               30,
		S3Puts:               9,
	}

	capture := func(format string) string {
		oldFmt := globalFormat
		globalFormat = format
		defer func() { globalFormat = oldFmt }()

		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		oldStdout := os.Stdout
		os.Stdout = w
		renderErr := renderIndexLakeSummary(sum)
		w.Close()
		os.Stdout = oldStdout
		if renderErr != nil {
			t.Fatalf("renderIndexLakeSummary(%s): %v", format, renderErr)
		}
		var out bytes.Buffer
		_, _ = io.Copy(&out, r)
		r.Close()

		return out.String()
	}

	// JSON output must carry every structured field from Issue #399.
	jsonOut := capture("json")
	var decoded map[string]any
	if err := json.Unmarshal([]byte(jsonOut), &decoded); err != nil {
		t.Fatalf("invalid JSON output %q: %v", jsonOut, err)
	}
	for _, field := range []string{
		"files_scanned", "files_indexed", "files_skipped_existing",
		"files_failed", "source_bytes", "sidecar_bytes",
		"overhead_ratio", "throughput_mb_s", "peak_rss_bytes",
		"s3_gets", "s3_puts",
	} {
		if _, ok := decoded[field]; !ok {
			t.Fatalf("JSON summary missing field %q: %s", field, jsonOut)
		}
	}

	// Table output renders human-friendly summary cleanly.
	tableOut := capture("table")
	if !strings.Contains(tableOut, "Files Indexed") || !strings.Contains(tableOut, "250.5 MB/s") {
		t.Fatalf("unexpected table output:\n%s", tableOut)
	}

	// CSV output emits machine-readable keys.
	csvOut := capture("csv")
	if !strings.Contains(csvOut, "files_indexed") || !strings.Contains(csvOut, "250.50") {
		t.Fatalf("unexpected csv output:\n%s", csvOut)
	}
}

func TestIndexLakeCLI_RemoteServerDispatchAndWait(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/lake/index":
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"data":{"type":"lake_index_job","job_id":"lkj_deadbeef","status":"running","source_uri":"s3://src/a/","index_prefix":"s3://idx/b/"}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/query/jobs/lkj_deadbeef":
			_, _ = w.Write([]byte(`{"data":{"type":"lake_index_job","job_id":"lkj_deadbeef","status":"done","results":{"files_scanned":3,"files_indexed":3,"files_skipped_existing":0,"files_raced_412":0,"files_failed":0,"source_bytes":1024,"sidecar_bytes":64,"overhead_ratio":0.0625,"throughput_mb_s":10,"peak_rss_bytes":1048576,"s3_gets":4,"s3_puts":4}}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	oldClient := globalHTTPClient
	globalHTTPClient = nil
	defer func() { globalHTTPClient = oldClient }()

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	oldStdout := os.Stdout
	os.Stdout = w

	cmd := NewRootCmd()
	cmd.SetArgs([]string{
		"--server", srv.URL,
		"--format", "json",
		"index-lake", "s3://src/a/",
		"--index-prefix", "s3://idx/b/",
		"--remote", "--wait",
	})
	execErr := cmd.Execute()
	w.Close()
	os.Stdout = oldStdout
	var out bytes.Buffer
	_, _ = io.Copy(&out, r)
	r.Close()

	if execErr != nil {
		t.Fatalf("remote index-lake failed: %v", execErr)
	}
	var sum indexer.Summary
	if err := json.Unmarshal(out.Bytes(), &sum); err != nil {
		t.Fatalf("decode remote summary %q: %v", out.String(), err)
	}
	if sum.FilesIndexed != 3 || sum.S3Puts != 4 {
		t.Fatalf("unexpected remote summary: %+v", sum)
	}
}
