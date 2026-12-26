package cli

import (
	"bytes"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/parquet-go"
)

// readParquetFile returns the schema of the Parquet file b and, for each
// row, the first value of each column by name.
func readParquetFile(t *testing.T, b []byte) (string, []map[string]parquet.Value) {
	t.Helper()
	f, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatalf("open parquet: %v", err)
	}
	columns := f.Schema().Columns()
	r := parquet.NewReader(bytes.NewReader(b))
	defer r.Close()
	var rows []map[string]parquet.Value
	buf := make([]parquet.Row, 16)
	for {
		n, err := r.ReadRows(buf)
		for _, row := range buf[:n] {
			m := map[string]parquet.Value{}
			row.Range(func(col int, values []parquet.Value) bool {
				m[columns[col][0]] = values[0]
				return true
			})
			rows = append(rows, m)
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}

	return f.Schema().String(), rows
}

func writeEvents(t *testing.T, lines ...string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "events.ndjson")
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	return path
}

// Read the exported file directly so these checks do not depend on the
// LynxDB scanner or on the order in which the query returns rows.
func TestParquetExportTraceAlignment(t *testing.T) {
	in := writeEvents(t,
		`{"service":"api","status":403,"trace_id":"a1","message":"access denied"}`,
		`{"service":"api","status":403,"trace_id":"b2","message":"access denied"}`,
		`{"service":"billing","status":403,"trace_id":"c3","message":"access denied"}`,
		`{"service":"api","status":200,"trace_id":"d4","message":"ok"}`,
	)
	type event struct {
		Service string `parquet:"service"`
		Status  int64  `parquet:"status"`
		TraceID string `parquet:"trace_id"`
		Message string `parquet:"message"`
	}
	want := map[string]event{
		"a1": {"api", 403, "a1", "access denied"},
		"b2": {"api", 403, "b2", "access denied"},
		"c3": {"billing", 403, "c3", "access denied"},
		"d4": {"api", 200, "d4", "ok"},
	}
	for cmd, query := range map[string]string{
		"query": "source=main | fields service, status, trace_id, message",
		"sql":   "SELECT service, status, trace_id, message FROM main",
	} {
		t.Run(cmd, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "auth.parquet")
			if _, _, err := runCmd(t, cmd, "--file", in, "-F", "parquet", "-o", out, query); err != nil {
				t.Fatal(err)
			}
			rows, err := parquet.ReadFile[event](out)
			if err != nil {
				t.Fatal(err)
			}
			got := make(map[string]event)
			for _, row := range rows {
				if _, exists := got[row.TraceID]; exists {
					t.Fatalf("duplicate trace ID %q", row.TraceID)
				}
				got[row.TraceID] = row
			}
			if !maps.Equal(got, want) {
				t.Fatalf("exported events = %#v, want %#v", got, want)
			}
		})
	}
}

func TestParquetExportGzipGlobAlignment(t *testing.T) {
	dir := t.TempDir()
	data := compressGzip(t, []byte(`{"status":503,"service":"gateway"}
{"status":500,"service":"api"}
{"status":200,"service":"api"}
`))
	for _, name := range []string{"api-01.ndjson.gz", "api-02.ndjson.gz"} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	out := filepath.Join(dir, "sample.parquet")
	if _, _, err := runCmd(t, "query", "--file", filepath.Join(dir, "api-*.ndjson.gz"),
		"--format", "parquet", "-o", out, "fields service, status"); err != nil {
		t.Fatal(err)
	}
	type pair struct {
		Service string `parquet:"service"`
		Status  int64  `parquet:"status"`
	}
	rows, err := parquet.ReadFile[pair](out)
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[pair]int)
	for _, row := range rows {
		got[row]++
	}
	want := map[pair]int{{"gateway", 503}: 2, {"api", 500}: 2, {"api", 200}: 2}
	if !maps.Equal(got, want) {
		t.Fatalf("exported pair counts = %v, want %v", got, want)
	}
}

// TestQueryFileParquetOutput pins that -o *.parquet writes the result of a
// local query as Parquet with a column type per field, and names on stderr,
// unless --quiet is set, the fields written as strings.
func TestQueryFileParquetOutput(t *testing.T) {
	in := writeEvents(t,
		`{"timestamp":"2026-11-20T10:00:00Z","host":"web-01","status":500,"latency":1.5,"code":404,"ok":true}`,
		`{"timestamp":"2026-11-20T10:00:01Z","host":"web-02","status":200,"latency":2,"code":"E42"}`,
	)
	out := filepath.Join(t.TempDir(), "out.parquet")
	_, stderr, err := runCmd(t, "query", "--file", in, "-o", out, "source=main | fields - _raw")
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if !strings.Contains(stderr, "fields written as strings: code\n") {
		t.Errorf("stderr = %q, want the fields written as strings", stderr)
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	schema, rows := readParquetFile(t, b)
	for _, col := range []string{
		"optional int64 _time (TIMESTAMP(isAdjustedToUTC=true,unit=NANOS));",
		"optional binary host (STRING);",
		"optional binary code (STRING);",
		"optional double latency;",
		"optional boolean ok;",
		"optional int64 status (INT(64,true));",
	} {
		if !strings.Contains(schema, col) {
			t.Errorf("schema has no %q:\n%s", col, schema)
		}
	}
	if len(rows) != 2 {
		t.Fatalf("read %d rows, want 2", len(rows))
	}
	codes := map[string]bool{}
	for _, row := range rows {
		codes[string(row["code"].ByteArray())] = true
	}
	if !codes["404"] || !codes["E42"] {
		t.Errorf("code values = %v, want 404 and E42 as text", codes)
	}

	_, stderr, err = runCmd(t, "--quiet", "query", "--file", in, "-o", out, "source=main | fields - _raw")
	if err != nil {
		t.Fatalf("query --quiet: %v", err)
	}
	if strings.Contains(stderr, "written as strings") {
		t.Errorf("stderr with --quiet = %q, want no note", stderr)
	}
}

// TestQueryParquetFormatChoice pins how --format and the name of the -o file
// choose Parquet.
func TestQueryParquetFormatChoice(t *testing.T) {
	in := writeEvents(t, `{"host":"web-01","status":500}`)
	dir := t.TempDir()
	for _, c := range []struct {
		args    []string
		out     string
		parquet bool
	}{
		{[]string{"--format", "parquet"}, "out.bin", true},
		{[]string{"--format", "auto"}, "OUT.PARQUET", true},
		{nil, "out.parquet", true},
		{[]string{"--format", "csv"}, "out.parquet", false},
		{nil, "out.json", false},
	} {
		out := filepath.Join(dir, c.out)
		args := append(append([]string{"query", "--file", in, "-o", out}, c.args...), "stats count()")
		if _, _, err := runCmd(t, args...); err != nil {
			t.Fatalf("%q -o %s: %v", c.args, c.out, err)
		}
		b, err := os.ReadFile(out)
		if err != nil {
			t.Fatal(err)
		}
		if got := bytes.HasPrefix(b, []byte("PAR1")); got != c.parquet {
			t.Errorf("%q -o %s: wrote %q, want parquet %v", c.args, c.out, b[:min(len(b), 16)], c.parquet)
		}
	}

	stdout, _, err := runCmd(t, "query", "--file", in, "--format", "parquet", "stats count()")
	if err != nil {
		t.Fatalf("parquet to a pipe: %v", err)
	}
	if !strings.HasPrefix(stdout, "PAR1") {
		t.Errorf("stdout = %q, want a Parquet file", stdout[:min(len(stdout), 16)])
	}
}

// TestQueryServerParquetKeepsNumbers pins that a server query written as
// Parquet keeps every digit of an integer, tells it from a float, reads the
// RFC 3339 _time as a timestamp, and does so for a job result too.
func TestQueryServerParquetKeepsNumbers(t *testing.T) {
	const aggregate = `{"type":"aggregate","columns":["host","n","avg"],"rows":[["web-01",1714564800123456789,1.5],["web-02",2,2]]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/query/jobs/qry_1":
			_, _ = w.Write([]byte(`{"data":{"type":"job","job_id":"qry_1","status":"done","results":` + aggregate + `}}`))
		default:
			body, _ := io.ReadAll(r.Body)
			if strings.Contains(string(body), "stats") {
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte(`{"data":{"type":"job","job_id":"qry_1","status":"running"}}`))
				return
			}
			_, _ = w.Write([]byte(`{"data":{"type":"events","events":[` +
				`{"_time":"2026-11-20T10:00:00.123456789Z","big":1714564800123456789,"f":1},` +
				`{"_time":"2026-11-20T10:00:01Z","big":5,"f":0.5}],"total":2}}`))
		}
	}))
	t.Cleanup(srv.Close)
	dir := t.TempDir()

	out := filepath.Join(dir, "events.parquet")
	if _, _, err := runCmd(t, "--server", srv.URL, "--quiet", "query", "-o", out, "source=main"); err != nil {
		t.Fatalf("query: %v", err)
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	schema, rows := readParquetFile(t, b)
	for _, col := range []string{
		"optional int64 _time (TIMESTAMP(isAdjustedToUTC=true,unit=NANOS));",
		"optional int64 big (INT(64,true));",
		"optional double f;",
	} {
		if !strings.Contains(schema, col) {
			t.Errorf("schema has no %q:\n%s", col, schema)
		}
	}
	if got := rows[0]["big"].Int64(); got != 1714564800123456789 {
		t.Errorf("big = %d, want 1714564800123456789", got)
	}
	if got, want := rows[0]["_time"].Int64(), time.Date(2026, 11, 20, 10, 0, 0, 123456789, time.UTC).UnixNano(); got != want {
		t.Errorf("_time = %d, want %d", got, want)
	}

	out = filepath.Join(dir, "job.parquet")
	if _, _, err := runCmd(t, "--server", srv.URL, "--quiet", "query", "-o", out, "source=main | stats count() as n, avg(x) as avg by host"); err != nil {
		t.Fatalf("job query: %v", err)
	}
	if b, err = os.ReadFile(out); err != nil {
		t.Fatal(err)
	}
	schema, rows = readParquetFile(t, b)
	if !strings.Contains(schema, "optional int64 n (INT(64,true));") || !strings.Contains(schema, "optional double avg;") {
		t.Errorf("job schema:\n%s\nwant n as int64 and avg as double", schema)
	}
	if got := rows[0]["n"].Int64(); got != 1714564800123456789 {
		t.Errorf("n = %d, want 1714564800123456789", got)
	}
}

// TestParquetRefusedOutsideQuery pins that a command other than query
// refuses --format parquet before it sends a request.
func TestParquetRefusedOutsideQuery(t *testing.T) {
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		requests.Add(1)
	}))
	t.Cleanup(srv.Close)

	for _, args := range [][]string{{"status"}, {"fields"}, {"jobs"}} {
		_, _, err := runCmd(t, append([]string{"--server", srv.URL, "--format", "parquet"}, args...)...)
		var usage usageError
		if !errors.As(err, &usage) || !strings.Contains(err.Error(), "only lynxdb query writes it") {
			t.Errorf("%q: got %v, want a usage error", args, err)
		}
	}
	if n := requests.Load(); n != 0 {
		t.Errorf("sent %d requests, want none", n)
	}
}

func TestQueryFileIntoHivePartitionedParquet(t *testing.T) {
	in := writeEvents(t,
		`{"timestamp":"2026-11-20T10:00:00Z","service":"auth","status":500,"host":"web-01"}`,
		`{"timestamp":"2026-11-20T10:00:01Z","service":"checkout","status":200,"host":"web-02"}`,
		`{"timestamp":"2026-11-20T10:00:02Z","service":"auth","status":503,"host":"web-03"}`,
	)
	outDir := filepath.Join(t.TempDir(), "exported")
	q := `source=main | fields _time, service, status, host | into "file://` + outDir + `" format=parquet compression=zstd partition_by=(service)`
	if _, _, err := runCmd(t, "--quiet", "query", "--file", in, q); err != nil {
		t.Fatalf("query into: %v", err)
	}
	if _, err := os.Stat(filepath.Join(outDir, "_SUCCESS")); err != nil {
		t.Fatalf("missing _SUCCESS manifest: %v", err)
	}
	var totalRows int
	for _, svc := range []string{"auth", "checkout"} {
		matches, err := filepath.Glob(filepath.Join(outDir, "service="+svc, "part-*.parquet"))
		if err != nil || len(matches) == 0 {
			t.Fatalf("expected parquet shard for service=%s, matches=%v err=%v", svc, matches, err)
		}
		for _, m := range matches {
			b, err := os.ReadFile(m)
			if err != nil {
				t.Fatal(err)
			}
			_, rows := readParquetFile(t, b)
			totalRows += len(rows)
		}
	}
	if totalRows != 3 {
		t.Fatalf("total exported rows = %d, want 3", totalRows)
	}
}

func TestQueryServerNativeParquet(t *testing.T) {
	const payload = "PAR1-native-PAR1"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept") != "application/vnd.apache.parquet" {
			t.Errorf("Accept: %s", r.Header.Get("Accept"))
		}
		w.Header().Set("Content-Type", "application/vnd.apache.parquet")
		if r.URL.Path == "/api/v1/query/stream" {
			w.Header().Add("Trailer", "X-LynxDB-Rows")
		} else {
			w.Header().Set("X-LynxDB-Rows", "1")
		}
		_, _ = io.WriteString(w, payload)
		w.Header().Set("X-LynxDB-Rows", "1")
	}))
	defer srv.Close()
	for _, limit := range []string{"10", "all"} {
		out := filepath.Join(t.TempDir(), "results.parquet")
		if _, _, err := runCmd(t, "--server", srv.URL, "--quiet", "query", "--limit", limit, "-o", out, "source=main"); err != nil {
			t.Fatal(err)
		}
		if data, err := os.ReadFile(out); err != nil || string(data) != payload {
			t.Fatalf("native payload %q %v", data, err)
		}
	}
}
