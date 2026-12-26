package rest

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/lynxbase/parquet-go"
)

func exportServer(t *testing.T) string {
	t.Helper()
	srv, cleanup := startTestServerWithConfig(t, Config{DataDir: t.TempDir()})
	t.Cleanup(cleanup)
	for _, line := range []string{
		`{"_time":"2026-01-02T03:04:05.123456789Z","id":9007199254740993,"msg":"héllo, \"🌎\"","mixed":7,"ok":true,"v":1.125,"secret":"hidden-value"}`,
		`{"_time":"2026-01-02T03:04:06.123456789Z","id":2,"msg":"two","mixed":"str","late":"here","ok":false,"secret":"hidden-value"}`,
	} {
		if _, err := srv.DB().AppendObjects("main", []byte(line+"\n")); err != nil {
			t.Fatal(err)
		}
		if err := srv.DB().Sync(); err != nil {
			t.Fatal(err)
		}
	}
	return "http://" + srv.Addr() + "/api/v1/query"
}

func TestQueryFormats(t *testing.T) {
	endpoint := exportServer(t)
	for _, suffix := range []string{"", "/stream"} {
		for _, format := range []string{"csv", "tsv", "arrow", "parquet", "json", "ndjson"} {
			t.Run(format+suffix, func(t *testing.T) {
				body := fmt.Sprintf(`{"q":"source=main","restrict":{"hide":["secret"]},"format":%q}`, format)
				req, _ := http.NewRequest("POST", endpoint+suffix, strings.NewReader(body))
				req.Header.Set("Accept-Encoding", "identity")
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				data, err := io.ReadAll(resp.Body)
				if err != nil {
					t.Fatal(err)
				}
				if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != queryFormats[format].ContentType || resp.Trailer.Get("X-LynxDB-Error") != "" {
					t.Fatalf("status %d %v %v %q", resp.StatusCode, resp.Header, resp.Trailer, data)
				}
				if bytes.Contains(data, []byte("secret")) || bytes.Contains(data, []byte("hidden-value")) {
					t.Fatal("hidden field leaked")
				}
				switch format {
				case "csv", "tsv":
					t.Logf("%s", data)
					if !bytes.Contains(data, []byte("late")) || !bytes.Contains(data, []byte("9007199254740993")) || !bytes.Contains(data, []byte(".123456789Z")) {
						t.Fatalf("incomplete export %s", data)
					}
				case "json":
					if !json.Valid(data) {
						t.Fatalf("invalid JSON %s", data)
					}
				case "ndjson":
					if !bytes.Contains(data, []byte(`"__meta"`)) {
						t.Fatal("missing terminal frame")
					}
				case "arrow":
					if !bytes.HasSuffix(data, []byte{255, 255, 255, 255, 0, 0, 0, 0}) || !bytes.Contains(data, []byte("variant_json")) || !bytes.Contains(data, []byte("late")) {
						t.Fatalf("invalid IPC stream %q", data[:min(len(data), 768)])
					}
				case "parquet":
					file, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
					if err != nil {
						t.Fatal(err)
					}
					if file.NumRows() != 2 || !strings.Contains(file.Schema().String(), "late") {
						t.Fatal(file.Schema(), file.NumRows())
					}
				}
			})
		}
	}
	req, _ := http.NewRequest("GET", endpoint+"?limit=1&exact_total=true&q="+url.QueryEscape("source=main | fields msg, id"), nil)
	req.Header.Set("Accept", "application/json;q=0.1, text/csv")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	rows, err := csv.NewReader(resp.Body).ReadAll()
	if err != nil || len(rows) != 2 || strings.Join(rows[0], ",") != "msg,id" || resp.Header.Get("X-LynxDB-Has-More") != "true" || resp.Header.Get("X-LynxDB-Total") != "2" {
		t.Fatalf("page %v %v %v", resp.Header, rows, err)
	}
}

func TestQueryExportInterop(t *testing.T) {
	python := os.Getenv("LYNXDB_INTEROP_PYTHON")
	if python == "" {
		t.Skip("set LYNXDB_INTEROP_PYTHON to a Python with pyarrow, polars and duckdb")
	}
	endpoint := exportServer(t)
	cmd := exec.CommandContext(t.Context(), python, "testdata/query_interop.py", endpoint)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
}

func TestExportEmptyAndValidation(t *testing.T) {
	endpoint := exportServer(t)
	for _, suffix := range []string{"", "/stream"} {
		for _, tc := range []struct {
			options string
			code    int
		}{
			{`"format":"xml"`, 400},
			{`"format":"arrow","arrow_compression":"gzip"`, 400},
			{`"format":"csv","arrow_compression":"zstd"`, 400},
			{`"format":"csv"`, 200},
		} {
			resp, err := http.Post(endpoint+suffix, "application/json", strings.NewReader(`{"q":"source=main | where id < 0 | fields id, msg",`+tc.options+"}"))
			if err != nil {
				t.Fatal(err)
			}
			b, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil || resp.StatusCode != tc.code || tc.code == 200 && string(b) != "id,msg\n" || tc.code == 400 && !bytes.Contains(b, []byte("VALIDATION_ERROR")) {
				t.Fatalf("%s %s: %d %q %v", suffix, tc.options, resp.StatusCode, b, err)
			}
		}
	}
}
