package rest

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/config"
)

func parquetFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "ingest", "parquet", "testdata", name))
	if err != nil {
		t.Fatal(err)
	}

	return data
}

// postParquet posts body to /api/v1/ingest with query and content type, and
// returns the status and the decoded answer.
func postParquet(t *testing.T, srv *Server, query, contentType string, body []byte) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "http://"+srv.Addr()+"/api/v1/ingest?"+query, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	var answer map[string]any
	if err := json.Unmarshal(out, &answer); err != nil {
		t.Fatalf("answer %s: %v", out, err)
	}

	return resp.StatusCode, answer
}

func TestIngestTakesAParquetBody(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()
	data := parquetFixture(t, "duckdb.parquet")
	status, answer := postParquet(t, srv, "index=pq", "application/vnd.apache.parquet", data)
	// ts, the first timestamp column, gives the time of the rows.
	want := map[string]any{
		"accepted": 3.0, "failed": 0.0, "expired": 0.0,
		"combined_fields": []any{"host.name"}, "folded_into_time": []any{"ts"},
	}
	if status != http.StatusOK || !reflect.DeepEqual(answer["data"], want) {
		t.Fatalf("%d %v", status, answer)
	}
	m := gatherMetrics(t, srv.promMetrics)
	assertCounterVecLabelValue(t, m, "lynxdb_ingest_protocol_events_total", "protocol", "native", 3)
	assertCounterVecLabelValue(t, m, "lynxdb_ingest_index_bytes_total", "index", "pq", float64(len(data)))
	// A body that starts as a Parquet file is one, whatever its type.
	status, answer = postParquet(t, srv, "index=sniffed", "application/x-ndjson", data)
	if status != http.StatusOK || answer["data"].(map[string]any)["accepted"] != 3.0 {
		t.Fatalf("%d %v", status, answer)
	}
	if rows := indexRows(t, srv, "pq"); rows != 3 {
		t.Fatalf("%d rows", rows)
	}
}

func TestIngestTakesTheOptionsOfAParquetLoad(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()
	data := parquetFixture(t, "parquet-testing/alltypes_plain.parquet")
	if status, answer := postParquet(t, srv, "index=a&binary_as_string=maybe", "", data); status != http.StatusBadRequest {
		t.Fatalf("%d %v", status, answer)
	}
	for _, q := range []string{"index=a&cores=0", "index=a&cores=two"} {
		if status, answer := postParquet(t, srv, q, "", data); status != http.StatusBadRequest {
			t.Fatalf("%s: %d %v", q, status, answer)
		}
	}
	if status, answer := postParquet(t, srv, "index=a&binary_as_string=true&cores=1", "", data); status != http.StatusOK {
		t.Fatalf("%d %v", status, answer)
	}
	rows := queryEvents(t, srv.Addr(), `{"q": "source=a | where id = 0 | fields string_col"}`)
	if len(rows) != 1 || rows[0]["string_col"] != "0" {
		t.Fatalf("rows %v", rows)
	}
}

func TestIngestRefusesAParquetBodyThatDoesNotLoad(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServerWithConfig(t, Config{Ingest: config.IngestConfig{MaxBodySize: 6 << 10}})
	defer cleanup()
	data := parquetFixture(t, "duckdb.parquet")
	status, answer := postParquet(t, srv, "index=cut", "application/vnd.apache.parquet", data[:len(data)-100])
	if status != http.StatusBadRequest || !strings.Contains(answer["error"].(map[string]any)["message"].(string), "nothing was stored") {
		t.Fatalf("a damaged file: %d %v", status, answer)
	}
	big := parquetFixture(t, "pyarrow.parquet")
	if status, answer := postParquet(t, srv, "index=big", "application/vnd.apache.parquet", big); status != http.StatusRequestEntityTooLarge {
		t.Fatalf("a body over ingest.max_body_size: %d %v", status, answer)
	}
	if rows := indexRows(t, srv, "cut") + indexRows(t, srv, "big"); rows != 0 {
		t.Fatalf("%d rows stored", rows)
	}
}

func TestIndexFoldedIntoTime(t *testing.T) {
	t.Parallel()
	cfg := config.DefaultConfig().Ingest
	cfg.OTLP.HTTPListen = "127.0.0.1:0"
	srv, stop := startTestServerWithConfig(t, Config{Ingest: cfg})
	defer stop()
	status, answer := postParquet(t, srv, "index=main", "application/vnd.apache.parquet", parquetFixture(t, "duckdb.parquet"))
	if status != http.StatusOK {
		t.Fatal(answer)
	}
	base := "http://" + srv.Addr() + "/api/v1/indexes"
	check := func(want ...any) {
		t.Helper()
		for _, suffix := range []string{"/main", ""} {
			code, reply := call(t, http.MethodGet, base+suffix, "")
			if code != http.StatusOK {
				t.Fatal(reply)
			}
			entry := reply["data"].(map[string]any)
			if suffix == "" {
				entry = entry["indexes"].([]any)[0].(map[string]any)
			}
			got, has := entry["folded_into_time"]
			if has != (len(want) > 0) || has && !reflect.DeepEqual(got, want) {
				t.Fatalf("GET %s: %v, want %v", suffix, entry, want)
			}
		}
	}
	check("ts")
	ingestNDJSON(t, srv.Addr(), "main", `{"_time":"2025-01-02T03:04:05Z","ts":"2025-01-02T03:04:06Z"}`)
	check()
	if err := srv.db.SyncIndex("main"); err != nil {
		t.Fatal(err)
	}
	check()

	// Each receiver contributes to the same index, including before flush.
	ingestNDJSON(t, srv.Addr(), "main", `{"_time":"2025-01-02T03:04:05Z","bulk":"2025-01-02T03:04:05Z","hec":"2025-01-02T03:04:05Z","otel":"2025-01-02T03:04:05Z"}`)
	check("bulk", "hec", "otel")
	bulk := postESBulk(t, srv.Addr(), `{"index":{"_index":"main"}}
{"bulk":"bad"}
`)
	if result := decodeESBulkResponse(t, bulk); result.Errors {
		t.Fatal(result)
	}
	check("hec", "otel")
	if code, reply := postHEC(t, srv, "/services/collector/event", `{"event":"message","fields":{"hec":42}}`); code != http.StatusOK {
		t.Fatal(reply)
	}
	check("otel")
	body := `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"attributes":[{"key":"otel","value":{"stringValue":"bad"}}]}]}]}]}`
	if code, _, reply := postOTLPReqHeaders(t, "http://"+srv.OTLPHTTPAddr()+"/v1/logs", "application/json", map[string]string{"X-Lynx-Index": "main"}, []byte(body)); code != http.StatusOK {
		t.Fatal(string(reply))
	}
	check()
}
