package cli

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/api/rest"
	"github.com/lynxbase/lynxdb/pkg/config"
)

func writeTestNDJSON(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "events.ndjson")
	lines := []string{
		`{"_time":"2026-12-01T10:00:00Z","host":"web-01","status":200,"latency":12.5}`,
		`{"_time":"2026-12-01T10:01:00Z","host":"web-01","status":500,"latency":88.0}`,
		`{"_time":"2026-12-01T10:02:00Z","host":"web-02","status":200,"latency":5.0}`,
		`{"_time":"2026-12-01T10:03:00Z","host":"db-01","status":503,"latency":120.0}`,
	}
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func startSQLTestServer(t *testing.T) string {
	t.Helper()
	srv, err := rest.NewServer(rest.Config{
		Addr:    "127.0.0.1:0",
		DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Start(ctx) }()
	srv.WaitReady()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	lines := strings.Join([]string{
		`{"_time":"2026-12-01T10:00:00Z","host":"web-01","status":200,"latency":12.5}`,
		`{"_time":"2026-12-01T10:01:00Z","host":"web-01","status":500,"latency":88.0}`,
		`{"_time":"2026-12-01T10:02:00Z","host":"web-02","status":200,"latency":5.0}`,
		`{"_time":"2026-12-01T10:03:00Z","host":"db-01","status":503,"latency":120.0}`,
	}, "\n") + "\n"
	if _, err := srv.DB().AppendLines("main", []byte(lines)); err != nil {
		t.Fatal(err)
	}
	if err := srv.DB().Sync(); err != nil {
		t.Fatal(err)
	}
	return "http://" + srv.Addr()
}

func TestCLI_SQL_LocalFile_AllFormatsAndParquet(t *testing.T) {
	ndjsonPath := writeTestNDJSON(t)
	sqlQ := "SELECT host, count(*) AS cnt FROM main GROUP BY host ORDER BY host ASC"

	// 1. lynxdb sql --file (json, ndjson, csv, tsv, table)
	for _, tc := range []struct {
		format string
		expect string
	}{
		{"json", `"web-01"`},
		{"ndjson", `"cnt":2`},
		{"csv", "web-01,2"},
		{"tsv", "web-01\t2"},
		{"table", "web-01"},
	} {
		stdout, _, err := runCmd(t, "sql", "--file", ndjsonPath, "--format", tc.format, "--no-stats", sqlQ)
		if err != nil {
			t.Fatalf("lynxdb sql --format %s failed: %v", tc.format, err)
		}
		if !strings.Contains(stdout, tc.expect) {
			t.Fatalf("lynxdb sql --format %s output missing %q:\n%s", tc.format, tc.expect, stdout)
		}
	}

	// 2. lynxdb sql --file -o out.parquet, then query that Parquet file directly via SQL!
	outParquet := filepath.Join(t.TempDir(), "out.parquet")
	if _, _, err := runCmd(t, "sql", "--file", ndjsonPath, "-o", outParquet, "--no-stats", sqlQ); err != nil {
		t.Fatalf("lynxdb sql -o out.parquet failed: %v", err)
	}
	stdout, _, err := runCmd(t, "query", "--sql", "--file", outParquet, "--format", "json", "--no-stats",
		"SELECT sum(cnt) AS total FROM main")
	if err != nil {
		t.Fatalf("lynxdb query --sql --file out.parquet failed: %v", err)
	}
	rows := mustParseJSON(t, stdout)
	if len(rows) != 1 || rows[0]["total"] != float64(4) {
		t.Fatalf("parquet SQL result = %+v, want total=4", rows)
	}

	// 3. lynxdb query --lang sql --limit 2
	stdout, _, err = runCmd(t, "query", "--lang", "sql", "--file", ndjsonPath, "--limit", "2", "--format", "json", "--no-stats", sqlQ)
	if err != nil {
		t.Fatalf("lynxdb query --lang sql --limit 2 failed: %v", err)
	}
	rows = mustParseJSON(t, stdout)
	if len(rows) != 2 {
		t.Fatalf("expected 2 rows with --limit 2, got %d", len(rows))
	}

	// 4. --explain works locally for SQL
	stdout, _, err = runCmd(t, "sql", "--file", ndjsonPath, "--explain", sqlQ)
	if err != nil {
		t.Fatalf("lynxdb sql --explain failed: %v", err)
	}
	if !strings.Contains(stdout, "Optimized plan:") || !strings.Contains(stdout, "Aggregate") {
		t.Fatalf("unexpected explain output:\n%s", stdout)
	}
}

func TestCLI_SQL_ServerMode_AndExplain(t *testing.T) {
	serverURL := startSQLTestServer(t)

	// lynxdb sql against live server
	stdout, _, err := runCmd(t, "sql", "--server", serverURL, "--format", "json", "--no-stats",
		"SELECT host, count(*) AS cnt FROM main WHERE status >= 500 GROUP BY host ORDER BY host ASC")
	if err != nil {
		t.Fatalf("lynxdb sql server mode failed: %v", err)
	}
	rows := mustParseJSON(t, stdout)
	if len(rows) != 2 || rows[0]["host"] != "db-01" || rows[1]["host"] != "web-01" {
		t.Fatalf("unexpected server SQL rows: %+v", rows)
	}

	// lynxdb query --sql --limit 1 against live server
	stdout, _, err = runCmd(t, "query", "--sql", "--server", serverURL, "--limit", "1", "--format", "json", "--no-stats",
		"SELECT host FROM main ORDER BY host ASC")
	if err != nil {
		t.Fatalf("lynxdb query --sql --limit 1 failed: %v", err)
	}
	rows = mustParseJSON(t, stdout)
	if len(rows) != 1 {
		t.Fatalf("expected 1 row with --limit 1, got %d", len(rows))
	}

	// lynxdb query --lang sql against live server
	stdout, _, err = runCmd(t, "query", "--lang", "sql", "--server", serverURL, "--format", "csv", "--no-stats",
		"SELECT count(*) AS n FROM main")
	if err != nil {
		t.Fatalf("lynxdb query --lang sql failed: %v", err)
	}
	if !strings.Contains(stdout, "4") {
		t.Fatalf("expected count 4 in csv output: %q", stdout)
	}

	// lynxdb explain --sql against live server
	stdout, _, err = runCmd(t, "explain", "--sql", "--server", serverURL, "SELECT count(*) FROM main")
	if err != nil {
		t.Fatalf("lynxdb explain --sql failed: %v", err)
	}
	if !strings.Contains(stdout, "Logical plan:") || !strings.Contains(stdout, "Optimized plan:") {
		t.Fatalf("unexpected explain --sql output:\n%s", stdout)
	}
}

func TestCLI_SQL_CompileErrorAndFlagValidation(t *testing.T) {
	ndjsonPath := writeTestNDJSON(t)

	// Invalid SQL fails with query parse error exit code and renders caret.
	_, _, err := runCmd(t, "sql", "--file", ndjsonPath, "SELECT FROM main")
	if err == nil {
		t.Fatal("expected SQL syntax error")
	}
	if !isQueryParseError(err) {
		t.Fatalf("expected isQueryParseError=true for SQL error, got false: %v", err)
	}

	// Conflicting --sql and --lang ppl -> usage error.
	_, _, err = runCmd(t, "query", "--sql", "--lang", "ppl", "SELECT 1")
	if err == nil {
		t.Fatal("expected usage error for --sql --lang ppl")
	}

	// Invalid --lang -> usage error.
	_, _, err = runCmd(t, "query", "--lang", "kql", "SELECT 1")
	if err == nil {
		t.Fatal("expected usage error for invalid --lang")
	}
}

func TestCLI_ServerFlag_CHHTTPAddr(t *testing.T) {
	cmd := newServerCmd(nil)
	if err := cmd.Flags().Set("ch-http-addr", "127.0.0.1:8123"); err != nil {
		t.Fatalf("set --ch-http-addr: %v", err)
	}
	cfg := config.DefaultConfig()
	_, _, err := applyCLIOverrides(cmd, cfg)
	if err != nil {
		t.Fatalf("applyCLIOverrides: %v", err)
	}
	if cfg.HTTP.CHListen != "127.0.0.1:8123" {
		t.Fatalf("cfg.HTTP.CHListen = %q, want 127.0.0.1:8123", cfg.HTTP.CHListen)
	}
}

func TestCLI_AffineAggregateExactness(t *testing.T) {
	affinePath := filepath.Join(t.TempDir(), "affine.ndjson")
	docs := strings.Join([]string{
		`{"x":9223372036854775807,"g":"overflow"}`,
		`{"x":-9223372036854775807,"g":"overflow"}`,
		`{"x":10000000000000000.0,"g":"float"}`,
		`{"x":-10000000000000000.0,"g":"float"}`,
	}, "\n") + "\n"
	if err := os.WriteFile(affinePath, []byte(docs), 0o600); err != nil {
		t.Fatal(err)
	}
	want := strings.Join([]string{
		`{"a":0,"g":"float","s":0}`,
		`{"a":-9223372036854776000,"g":"overflow","s":-18446744073709552000}`,
	}, "\n")

	sqlOut, _, err := runCmd(t, "sql", "--file", affinePath, "SELECT g, SUM(x + 1) AS s, AVG(x + 1) AS a FROM main GROUP BY g ORDER BY g", "-F", "ndjson", "--no-stats")
	if err != nil {
		t.Fatalf("lynxdb sql --file affine.ndjson: %v", err)
	}
	if got := strings.TrimSpace(sqlOut); got != want {
		t.Fatalf("SQL output mismatch:\ngot:\n%s\nwant:\n%s", got, want)
	}

	pplOut, _, err := runCmd(t, "query", "--file", affinePath, "source=main | stats sum(x + 1) as s, avg(x + 1) as a by g | sort g", "-F", "ndjson", "--no-stats")
	if err != nil {
		t.Fatalf("lynxdb query --file affine.ndjson: %v", err)
	}
	if got := strings.TrimSpace(pplOut); got != want {
		t.Fatalf("PPL output mismatch:\ngot:\n%s\nwant:\n%s", got, want)
	}
}

func TestCLI_FDGroupKeyExactness(t *testing.T) {
	fdPath := filepath.Join(t.TempDir(), "fd.ndjson")
	docs := strings.Join([]string{
		`{"x":9007199254740992}`,
		`{"x":9007199254740992.0}`,
	}, "\n") + "\n"
	if err := os.WriteFile(fdPath, []byte(docs), 0o600); err != nil {
		t.Fatal(err)
	}
	want := strings.Join([]string{
		`{"n":1,"x":9007199254740992,"y":9007199254740992}`,
		`{"n":1,"x":9007199254740992,"y":9007199254740993}`,
	}, "\n")

	sqlOut, _, err := runCmd(t, "sql", "--file", fdPath, "SELECT x, x + 1 AS y, COUNT(*) AS n FROM main GROUP BY x, x + 1 ORDER BY y", "-F", "ndjson", "--no-stats")
	if err != nil {
		t.Fatalf("lynxdb sql --file fd.ndjson: %v", err)
	}
	if got := strings.TrimSpace(sqlOut); got != want {
		t.Fatalf("SQL output mismatch:\ngot:\n%s\nwant:\n%s", got, want)
	}

	pplOut, _, err := runCmd(t, "query", "--file", fdPath, "source=main | eval y=x+1 | stats count() as n by x,y | sort y", "-F", "ndjson", "--no-stats")
	if err != nil {
		t.Fatalf("lynxdb query --file fd.ndjson: %v", err)
	}
	if got := strings.TrimSpace(pplOut); got != want {
		t.Fatalf("PPL output mismatch:\ngot:\n%s\nwant:\n%s", got, want)
	}
}
