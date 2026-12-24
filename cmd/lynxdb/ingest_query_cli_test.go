package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// setupServerWithData starts a test server and ingests access.log into the "main" index.
func setupServerWithData(t *testing.T) string {
	t.Helper()

	baseURL := newTestServer(t)
	ingestTestData(t, baseURL, "main", "testdata/logs/access.log")

	return baseURL
}

func TestIngestAndQuery_StatsCount_JSON(t *testing.T) {
	baseURL := setupServerWithData(t)

	stdout, _, err := runCmd(t, "--server", baseURL, "query", "--format", "json",
		"source=main | stats count()")
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	got := jsonCount(t, stdout)
	if got != 1000 {
		t.Errorf("expected count=1000, got %d", got)
	}
}

func TestIngestAndQuery_FilteredCount_JSON(t *testing.T) {
	baseURL := setupServerWithData(t)

	stdout, _, err := runCmd(t, "--server", baseURL, "query", "--format", "json",
		"source=main | where level = \""+testLevelError+"\" | stats count()")
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	got := jsonCount(t, stdout)
	if got != 294 {
		t.Errorf("expected count=294 for ERROR filter, got %d", got)
	}
}

func TestIngestAndQuery_StatsCountByLevel_JSON(t *testing.T) {
	baseURL := setupServerWithData(t)

	stdout, _, err := runCmd(t, "--server", baseURL, "query", "--format", "json",
		"source=main | stats count() by level")
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	rows := mustParseJSON(t, stdout)
	if len(rows) != 3 {
		t.Fatalf("expected 3 rows (one per level), got %d", len(rows))
	}

	// Build a map of level -> count.
	levelCounts := make(map[string]int)
	for _, row := range rows {
		level, _ := row["level"].(string)
		count := int(row["count()"].(float64))
		levelCounts[level] = count
	}

	if levelCounts[testLevelError] != 294 {
		t.Errorf("expected ERROR=294, got %d", levelCounts[testLevelError])
	}

	if levelCounts["INFO"] != 359 {
		t.Errorf("expected INFO=359, got %d", levelCounts["INFO"])
	}

	if levelCounts["WARN"] != 347 {
		t.Errorf("expected WARN=347, got %d", levelCounts["WARN"])
	}
}

func TestIngestAndQuery_FieldsProjection_JSON(t *testing.T) {
	baseURL := setupServerWithData(t)

	stdout, _, err := runCmd(t, "--server", baseURL, "query", "--format", "json",
		"source=main | fields level | head 5")
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	rows := mustParseJSON(t, stdout)
	if len(rows) != 5 {
		t.Fatalf("expected 5 rows, got %d", len(rows))
	}

	for i, row := range rows {
		if _, ok := row["level"]; !ok {
			t.Errorf("row %d missing 'level' field", i)
		}
	}
}

func TestIngestAndQuery_NDJSON(t *testing.T) {
	baseURL := setupServerWithData(t)

	// Server-mode query always returns NDJSON regardless of --format flag.
	stdout, _, err := runCmd(t, "--server", baseURL, "query",
		"source=main | stats count() by level")
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	rows := mustParseJSON(t, stdout)
	if len(rows) != 3 {
		t.Fatalf("expected 3 NDJSON rows (one per level), got %d", len(rows))
	}

	for _, row := range rows {
		if _, ok := row["level"]; !ok {
			t.Errorf("NDJSON row missing 'level' key: %v", row)
		}

		if _, ok := row["count()"]; !ok {
			t.Errorf("NDJSON row missing 'count()' key: %v", row)
		}
	}
}

func TestIngestAndQuery_Table(t *testing.T) {
	baseURL := setupServerWithData(t)

	stdout, _, err := runCmd(t, "--server", baseURL, "query", "--format", "table",
		"source=main | stats count() by level")
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}

	if !strings.Contains(stdout, "count()") {
		t.Errorf("expected 'count()' column in table output")
	}

	if !strings.Contains(stdout, "level") {
		t.Errorf("expected 'level' column in table output")
	}
}

func TestCompressedAccessLogCountsAndStdin(t *testing.T) {
	accessPath := filepath.Join(cliProjectRoot(), "testdata", "logs", "access.log")
	plain, err := os.ReadFile(accessPath)
	if err != nil {
		t.Fatal(err)
	}

	half := bytes.IndexByte(plain[len(plain)/2:], '\n') + len(plain)/2 + 1
	multiGz := append(compressGzip(t, plain[:half]), compressGzip(t, plain[half:])...)
	gz := compressGzip(t, plain)
	zs := compressZstd(t, plain)

	cases := []struct {
		name string
		data []byte
	}{
		{"access.log", plain},
		{"access.log.gz", gz},
		{"access_multi.log.gz", multiGz},
		{"access.log.zst", zs},
		// Magic wins over extension.
		{"access_gzip_noext.log", gz},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeTempBytes(t, tc.name, tc.data)

			// 1. query --file
			stdout, stderr, err := runCmd(t, "query", "--file", path, "--format", "json", "stats count()")
			if err != nil {
				t.Fatalf("query --file %s: %v\n%s", tc.name, err, stderr)
			}
			if got := jsonCount(t, stdout); got != 1000 {
				t.Fatalf("query --file %s: count=%d, want 1000", tc.name, got)
			}

			// 2. query --file - (stdin)
			stdout, stderr, err = runCmdWithStdinBytes(t, tc.data, "query", "--file", "-", "--format", "json", "stats count()")
			if err != nil {
				t.Fatalf("query --file - (%s): %v\n%s", tc.name, err, stderr)
			}
			if got := jsonCount(t, stdout); got != 1000 {
				t.Fatalf("query --file - (%s): count=%d, want 1000", tc.name, got)
			}

			// 3. lynxdb ingest + server query
			url := newTestServer(t)
			_, stderr, err = runCmd(t, "--server", url, "ingest", path)
			if err != nil {
				t.Fatalf("ingest %s: %v\n%s", tc.name, err, stderr)
			}
			stdout, stderr, err = runCmd(t, "--server", url, "query", "--format", "json", "source=main | stats count()")
			if err != nil {
				t.Fatalf("server query after ingest %s: %v\n%s", tc.name, err, stderr)
			}
			if got := jsonCount(t, stdout); got != 1000 {
				t.Fatalf("after ingest %s: count=%d, want 1000", tc.name, got)
			}

			// 4. lynxdb ingest - (stdin)
			_, stderr, err = runCmdWithStdinBytes(t, tc.data, "--server", url, "ingest", "-", "--index", "from_stdin")
			if err != nil {
				t.Fatalf("ingest - (%s): %v\n%s", tc.name, err, stderr)
			}
			stdout, stderr, err = runCmd(t, "--server", url, "query", "--format", "json", "source=from_stdin | stats count()")
			if err != nil {
				t.Fatalf("server query after ingest - (%s): %v\n%s", tc.name, err, stderr)
			}
			if got := jsonCount(t, stdout); got != 1000 {
				t.Fatalf("after ingest - (%s): count=%d, want 1000", tc.name, got)
			}
		})
	}
}
