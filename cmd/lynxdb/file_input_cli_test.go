package main

import (
	"bytes"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
)

func TestQueryAndIngestMixedFiles(t *testing.T) {
	dir := t.TempDir()
	for name, body := range map[string]string{
		"people.csv": "\xef\xbb\xbf\"name\",\"age\"\n\"Ali, Jr.\",25\nBea,30\n",
		"people.tsv": "name\tage\nCal\t33\n",
		"array.json": `[{"name":"Dan","age":17},{"name":"Eve","age":19}]`,
		"events.log": `{
  "name": "Flo",
  "age": 20
}
{
  "name": "Gus",
  "age": 21
}`,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	checkFileQuery(t, filepath.Join(dir, "*"), "fields name, age | sort name", `{"age":25,"name":"Ali, Jr."}
{"age":30,"name":"Bea"}
{"age":33,"name":"Cal"}
{"age":17,"name":"Dan"}
{"age":19,"name":"Eve"}
{"age":20,"name":"Flo"}
{"age":21,"name":"Gus"}`, "")
}

func TestQueryAndIngestSyslogWithoutPriority(t *testing.T) {
	path := writeTemp(t, "auth.log", "Dec 10 06:55:46 LabSZ sshd[24200]: Invalid user webmaster\n")
	checkFileQuery(t, path, "fields host, app_name, level, procid",
		`{"app_name":"sshd","host":"LabSZ","level":"notice","procid":"24200"}`, "")
}

func TestQueryAndIngestSkipLongLines(t *testing.T) {
	long := strings.Repeat("x", (1<<20)+1)
	for name, body := range map[string]string{
		"events.csv":    "id,msg\n1,ok\n9,\"" + long + "\ncontinued\"\n2,ok",
		"array.json":    "[\n{\"id\":1},\n{\"id\":9,\"msg\":\"" + long + "\"},\n{\"id\":2}]",
		"events.log":    "\nid=1\n" + long + "\nid=2",
		"events.ndjson": "\n{\"id\":1}\n{\"id\":9,\"msg\":\"" + long + "\"}\n{\"id\":2}",
	} {
		t.Run(name, func(t *testing.T) {
			path := writeTemp(t, name, body)
			checkFileQuery(t, path, "fields id | sort id", "{\"id\":1}\n{\"id\":2}", "line 3")
		})
	}
}

// checkFileQuery runs the same query locally and after a server ingest.
func checkFileQuery(t *testing.T, path, pipeline, want, warning string) {
	t.Helper()
	query := "source=main | " + pipeline
	local, localStderr, err := runCmd(t, "query", "--file", path, "--format", "json", query)
	if err != nil {
		t.Errorf("query --file: %v\n%s", err, localStderr)
	} else if got := strings.TrimSpace(local); got != want {
		t.Errorf("query --file: got %s\nwant %s", got, want)
	}

	url := newTestServer(t)
	_, ingestStderr, err := runCmd(t, "--server", url, "ingest", path, "--batch-size", "1")
	if err != nil {
		t.Fatalf("ingest: %v\n%s", err, ingestStderr)
	}
	if warning != "" {
		for cmd, stderr := range map[string]string{"query --file": localStderr, "ingest": ingestStderr} {
			if !strings.Contains(stderr, path) || !strings.Contains(stderr, warning) {
				t.Errorf("%s: expected warning naming %s and %s, got %q", cmd, path, warning, stderr)
			}
		}
	}
	remote, stderr, err := runCmd(t, "--server", url, "query", "--format", "json", query)
	if err != nil {
		t.Fatalf("server query: %v\n%s", err, stderr)
	}
	if got := strings.TrimSpace(remote); got != want {
		t.Errorf("after ingest: got %s\nwant %s", got, want)
	}
}

func compressGzip(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func compressZstd(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := zstd.NewWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func writeTempBytes(t *testing.T, name string, body []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func runCmdWithStdinBytes(t *testing.T, input []byte, args ...string) (string, string, error) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		_, _ = w.Write(input)
		_ = w.Close()
	}()
	oldStdin := os.Stdin
	os.Stdin = r
	defer func() {
		os.Stdin = oldStdin
		_ = r.Close()
	}()
	return runCmd(t, args...)
}

func TestCompressedStructuredFormatsMatchUncompressed(t *testing.T) {
	csvBody := []byte("\xef\xbb\xbfid,amount,note\n1,10.5,ok\n2,7,\"late, again\"\n")
	tsvBody := []byte("id\tamount\n1\t3\n2\t4.5\n")
	ndjsonBody := []byte(`{"id":1,"host":"web-1"}` + "\n" + `{"id":2,"host":"web-2"}` + "\n")
	jsonArrayBody := []byte(`[{"id":1,"name":"Dan"},{"id":2,"name":"Eve"}]`)
	esBulkBody := []byte(`{"index":{}}` + "\n" + `{"id":1,"host":"web-1"}` + "\n" + `{"create":{}}` + "\n" + `{"id":2,"host":"web-2"}` + "\n")

	for _, tc := range []struct {
		name     string
		body     []byte
		pipeline string
		want     string
	}{
		{"orders.csv.gz", compressGzip(t, csvBody), "fields id, amount, note | sort id", `{"amount":10.5,"id":1,"note":"ok"}` + "\n" + `{"amount":7,"id":2,"note":"late, again"}`},
		{"orders.tsv.zst", compressZstd(t, tsvBody), "fields id, amount | sort id", `{"amount":3,"id":1}` + "\n" + `{"amount":4.5,"id":2}`},
		{"events.ndjson.zst", compressZstd(t, ndjsonBody), "fields id, host | sort id", `{"host":"web-1","id":1}` + "\n" + `{"host":"web-2","id":2}`},
		{"array.json.gz", compressGzip(t, jsonArrayBody), "fields id, name | sort id", `{"id":1,"name":"Dan"}` + "\n" + `{"id":2,"name":"Eve"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeTempBytes(t, tc.name, tc.body)
			checkFileQuery(t, path, tc.pipeline, tc.want, "")
		})
	}

	// dump.esbulk.gz ingests identically to uncompressed dump.esbulk.
	t.Run("dump.esbulk.gz", func(t *testing.T) {
		url := newTestServer(t)
		plainPath := writeTempBytes(t, "dump.esbulk", esBulkBody)
		gzPath := writeTempBytes(t, "dump.esbulk.gz", compressGzip(t, esBulkBody))
		if _, stderr, err := runCmd(t, "--server", url, "ingest", plainPath, "--index", "bulk_plain"); err != nil {
			t.Fatalf("ingest plain esbulk: %v\n%s", err, stderr)
		}
		if _, stderr, err := runCmd(t, "--server", url, "ingest", gzPath, "--index", "bulk_gz"); err != nil {
			t.Fatalf("ingest gz esbulk: %v\n%s", err, stderr)
		}
		outPlain, _, err := runCmd(t, "--server", url, "query", "--format", "json", "source=bulk_plain | fields id, host | sort id")
		if err != nil {
			t.Fatal(err)
		}
		outGz, _, err := runCmd(t, "--server", url, "query", "--format", "json", "source=bulk_gz | fields id, host | sort id")
		if err != nil {
			t.Fatal(err)
		}
		want := `{"host":"web-1","id":1}` + "\n" + `{"host":"web-2","id":2}`
		if strings.TrimSpace(outPlain) != want || strings.TrimSpace(outGz) != want {
			t.Fatalf("plain=%q gz=%q want=%q", outPlain, outGz, want)
		}
	})
}

func TestCompressedAndPlainMixedGlob(t *testing.T) {
	dir := t.TempDir()
	files := map[string][]byte{
		"a.log":     []byte("2026-01-01T00:00:01Z level=INFO host=h1 msg=plain\n"),
		"b.log.gz":  compressGzip(t, []byte("2026-01-01T00:00:02Z level=WARN host=h2 msg=gzip\n")),
		"c.log.zst": compressZstd(t, []byte("2026-01-01T00:00:03Z level=ERROR host=h3 msg=zstd\n")),
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	checkFileQuery(t, filepath.Join(dir, "*.log*"), "fields host, msg | sort host",
		`{"host":"h1","msg":"plain"}`+"\n"+`{"host":"h2","msg":"gzip"}`+"\n"+`{"host":"h3","msg":"zstd"}`, "")
}

func TestRejectUnsupportedAndBinaryFiles(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 13))
	random100K := make([]byte, 100<<10)
	for i := range random100K {
		random100K[i] = byte(rng.Uint32())
	}

	cases := []struct {
		name string
		data []byte
		want string
	}{
		{"access.log.bz2", []byte("BZh91AY&SY\x00\x00\x00\x01"), "bzip2"},
		{"access.log.xz", []byte{0xFD, 0x37, 0x7A, 0x58, 0x5A, 0x00, 0x00, 0x04}, "xz"},
		{"access.log.zip", []byte{0x50, 0x4B, 0x03, 0x04, 0x14, 0x00}, "zip"},
		{"access.log.lz4", []byte{0x04, 0x22, 0x4D, 0x18, 0x64, 0x40}, "lz4"},
		{"app.elf", append([]byte{0x7F, 'E', 'L', 'F', 2, 1, 1, 0}, make([]byte, 64)...), "ELF"},
		{"random.bin", random100K, "binary"},
	}

	url := newTestServer(t)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeTempBytes(t, tc.name, tc.data)
			if _, _, err := runCmd(t, "query", "--file", path, "stats count()"); err == nil ||
				!strings.Contains(err.Error(), tc.name) || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("query --file %s: got %v, want error naming %s and %s", tc.name, err, tc.name, tc.want)
			}
			if _, _, err := runCmd(t, "--server", url, "ingest", path, "--index", "bin_check"); err == nil ||
				!strings.Contains(err.Error(), tc.name) || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("ingest %s: got %v, want error naming %s and %s", tc.name, err, tc.name, tc.want)
			}
		})
	}

	// Confirm 0 events were stored in the server index.
	stdout, _, err := runCmd(t, "--server", url, "query", "--format", "json", "source=bin_check | stats count()")
	if err == nil && strings.TrimSpace(stdout) != "" && jsonCount(t, stdout) != 0 {
		t.Fatalf("expected 0 events stored from rejected binary files, got %s", stdout)
	}

	// Multi-file glob: failing binary file is reported while valid compressed siblings load.
	dir := t.TempDir()
	for name, body := range map[string][]byte{
		"01_ok.log.gz":  compressGzip(t, []byte("2026-01-01T00:00:01Z level=INFO msg=gz\n")),
		"02_bad.log.xz": {0xFD, 0x37, 0x7A, 0x58, 0x5A, 0x00, 0x00, 0x04},
		"03_ok.log.zst": compressZstd(t, []byte("2026-01-01T00:00:02Z level=INFO msg=zst\n")),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	_, _, err = runCmd(t, "--server", url, "ingest", filepath.Join(dir, "*.log*"), "--index", "mixed_fail")
	if err == nil || !strings.Contains(err.Error(), "1 of 3 files did not load") || !strings.Contains(err.Error(), "02_bad.log.xz") {
		t.Fatalf("mixed glob ingest: got %v", err)
	}
	stdout, _, err = runCmd(t, "--server", url, "query", "--format", "json", "source=mixed_fail | stats count()")
	if err != nil || jsonCount(t, stdout) != 2 {
		t.Fatalf("mixed_fail count: err=%v out=%q", err, stdout)
	}
}

func TestCorruptCompressedFilesFailCleanly(t *testing.T) {
	var plain bytes.Buffer
	for range 500 {
		plain.WriteString("2026-01-01T00:00:00Z level=INFO host=web-1 msg=hello\n")
	}
	gz := compressGzip(t, plain.Bytes())
	flippedGz := bytes.Clone(gz)
	flippedGz[len(flippedGz)/2] ^= 0xFF
	zs := compressZstd(t, plain.Bytes())
	flippedZs := bytes.Clone(zs)
	flippedZs[len(flippedZs)/2] ^= 0xFF

	for name, body := range map[string][]byte{
		"trunc.log.gz":    gz[:len(gz)-4],
		"flipped.log.gz":  flippedGz,
		"trunc.log.zst":   zs[:len(zs)-4],
		"flipped.log.zst": flippedZs,
	} {
		t.Run(name, func(t *testing.T) {
			path := writeTempBytes(t, name, body)
			if _, _, err := runCmd(t, "query", "--file", path, "stats count()"); err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("query --file %s: got %v, want error naming %s", name, err, name)
			}
		})
	}
}

func TestPlainTextWithANSIAndStrayControlLoads(t *testing.T) {
	var body strings.Builder
	for range 20 {
		body.WriteString("2026-01-01T00:00:00Z \x1b[31mlevel=ERROR\x1b[0m msg=ok\n")
	}
	body.WriteString("2026-01-01T00:00:01Z level=INFO msg=bell\x07ok\n")
	path := writeTemp(t, "ansi.log", body.String())
	checkFileQuery(t, path, "stats count()", `{"count()":21}`, "")
}

func TestCompressedParquetAndFormatHints(t *testing.T) {
	pqData, err := os.ReadFile(filepath.Join("..", "..", "pkg", "ingest", "parquet", "testdata", "duckdb.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	pqGz := writeTempBytes(t, "duckdb.parquet.gz", compressGzip(t, pqData))
	if _, _, err := runCmd(t, "query", "--file", pqGz, "stats count()"); err == nil || !strings.Contains(err.Error(), "block-compressed") {
		t.Fatalf("compressed parquet query: got %v", err)
	}
	url := newTestServer(t)
	if _, _, err := runCmd(t, "--server", url, "ingest", pqGz); err == nil || !strings.Contains(err.Error(), "block-compressed") {
		t.Fatalf("compressed parquet ingest: got %v", err)
	}

	rawPQ := writeTempBytes(t, "duckdb.parquet", pqData)
	if _, _, err := runCmd(t, "--server", url, "ingest", rawPQ, "--format", "text"); err == nil || !strings.Contains(err.Error(), "--format parquet") {
		t.Fatalf("parquet with --format text: got %v", err)
	}
	if _, _, err := runCmd(t, "query", "--file", rawPQ, "--input-format", "csv", "stats count()"); err == nil || !strings.Contains(err.Error(), "--input-format parquet") {
		t.Fatalf("parquet with --input-format csv: got %v", err)
	}

	// Extension mismatch warning: plain file named .gz still loads as plain text.
	misnamed := writeTemp(t, "plain.log.gz", "2026-01-01T00:00:00Z level=INFO msg=plain\n")
	out, stderr, err := runCmd(t, "query", "--file", misnamed, "--format", "json", "stats count()")
	if err != nil || strings.TrimSpace(out) != `{"count()":1}` {
		t.Fatalf("misnamed plain.log.gz: err=%v out=%q", err, out)
	}
	if !strings.Contains(stderr, "plain.log.gz") {
		t.Errorf("expected mismatch warning on stderr, got %q", stderr)
	}
}
