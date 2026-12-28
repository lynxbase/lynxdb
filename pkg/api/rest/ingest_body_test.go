package rest

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
)

// indexRows returns the rows an index holds once what was appended is
// written.
func indexRows(t *testing.T, srv *Server, index string) uint64 {
	t.Helper()
	if err := srv.DB().Sync(); err != nil {
		t.Fatal(err)
	}
	st, _ := srv.DB().Index(index)

	return st.Rows
}

func TestIngestCreatesOnlyIndexesThatKeepEvents(t *testing.T) {
	t.Parallel()
	cfg := Config{DataDir: t.TempDir(), Retention: 24 * time.Hour, Ingest: config.DefaultConfig().Ingest}
	cfg.Ingest.OTLP.HTTPListen = "127.0.0.1:0"
	srv, cleanup := startTestServerWithConfig(t, cfg)
	defer cleanup()
	base := "http://" + srv.Addr()
	const old = `{"_time":"2000-01-01T00:00:00Z"}`
	for _, tc := range []struct {
		url, body string
		status    int
	}{
		{base + "/api/v1/ingest", "not json {", http.StatusBadRequest},
		{base + "/api/v1/ingest?index=blank", " \n\t", http.StatusOK},
		{base + "/api/v1/ingest?index=expired", old, http.StatusOK},
		{base + "/api/v1/ingest/raw?index=raw", old, http.StatusOK},
		{base + "/doc/_doc", old, http.StatusBadRequest},
		{base + "/_bulk", `{"index":{"_index":"bulk"}}` + "\n" + old + "\n", http.StatusOK},
		{base + "/services/collector/event", `{"index":"hec","event":"old","time":946684800}`, http.StatusOK},
		{"http://" + srv.OTLPHTTPAddr() + "/v1/logs", `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"timeUnixNano":"946684800000000000","body":{"stringValue":"old"}}]}]}]}`, http.StatusOK},
	} {
		req, err := http.NewRequest(http.MethodPost, tc.url, strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		if tc.url == base+"/api/v1/ingest" {
			req.Header.Set("X-Index", "typo")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		out, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != tc.status {
			t.Fatalf("POST %s: %d %s", tc.url, resp.StatusCode, out)
		}
	}
	if got := srv.DB().Expired(); got != 6 {
		t.Errorf("expired events: got %d, want one from each of the six routes", got)
	}
	_, list := call(t, http.MethodGet, base+"/api/v1/indexes", "")
	if indexes := list["data"].(map[string]any)["indexes"].([]any); len(indexes) != 0 {
		t.Errorf("indexes without events: %v", indexes)
	}
	if entries, err := os.ReadDir(indexDir(cfg.DataDir)); err != nil || len(entries) != 0 {
		t.Errorf("index directory: %v, %v", entries, err)
	}

	body := "bad\n" + old + "\n{}"
	status, reply := call(t, http.MethodPost, base+"/api/v1/ingest?index=typo", body)
	data, _ := reply["data"].(map[string]any)
	if status != http.StatusOK || data["accepted"] != 1.0 || data["failed"] != 1.0 || data["expired"] != 1.0 {
		t.Fatalf("mixed ingest: %d %v", status, reply)
	}
	if rows := indexRows(t, srv, "typo"); rows != 1 {
		t.Fatalf("stored %d rows, want 1", rows)
	}
}

func TestIngestRefusesOrTellsOfABodyThatDoesNotDecode(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()
	body := ndjsonBody(20000)
	var gz, zs bytes.Buffer
	gw := gzip.NewWriter(&gz)
	gw.Write(body)
	gw.Close()
	zw, err := zstd.NewWriter(&zs)
	if err != nil {
		t.Fatal(err)
	}
	zw.Write(body)
	zw.Close()
	badSum := bytes.Clone(gz.Bytes())
	badSum[len(badSum)-8] ^= 1
	if len(body) <= bodyPiece {
		t.Fatalf("a body of %d bytes fits one piece", len(body))
	}
	for _, c := range []struct {
		encoding string
		body     []byte
	}{
		{"gzip", gz.Bytes()[:gz.Len()/2]},
		{"gzip", gz.Bytes()[:gz.Len()-4]},
		{"gzip", badSum},
		{"zstd", zs.Bytes()[:zs.Len()/2]},
	} {
		index := fmt.Sprintf("cut-%s-%d", c.encoding, len(c.body))
		req, err := http.NewRequest(http.MethodPost, "http://"+srv.Addr()+"/api/v1/ingest?index="+index, bytes.NewReader(c.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Encoding", c.encoding)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		out, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		rows := indexRows(t, srv, index)
		if resp.StatusCode == http.StatusOK || rows != 0 && !strings.Contains(string(out), "were taken") {
			t.Errorf("%s body of %d bytes that does not decode: %d %s, %d rows taken", c.encoding, len(c.body), resp.StatusCode, out, rows)
		}
	}
}

func TestIngestRefusesABodyShorterThanItsLength(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()
	conn, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	sent := `{"n":1}` + "\n" + `{"n":2}` + "\n" + `{"n":`
	fmt.Fprintf(conn, "POST /api/v1/ingest?index=short HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-ndjson\r\nContent-Length: %d\r\n\r\n%s", len(sent)+100, sent)
	if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		// The server may drop the connection, which leaves nothing taken.
		if rows := indexRows(t, srv, "short"); rows != 0 {
			t.Fatalf("no reply, %d rows taken", rows)
		}

		return
	}
	out, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		t.Fatalf("a body cut short of its length: %d %s, %d rows taken", resp.StatusCode, out, indexRows(t, srv, "short"))
	}
}

func TestIngestOverTheDecodedLimitTellsOfTheLinesTaken(t *testing.T) {
	t.Parallel()
	var cfg Config
	cfg.Ingest.MaxBodySize = config.ByteSize(3 * bodyPiece)
	srv, cleanup := startTestServerWithConfig(t, cfg)
	defer cleanup()
	body := ndjsonBody(4 * bodyPiece / 60)
	var gz bytes.Buffer
	gw := gzip.NewWriter(&gz)
	gw.Write(body)
	gw.Close()
	if gz.Len() >= 3*bodyPiece || len(body) <= 3*bodyPiece {
		t.Fatalf("%d bytes gzipped to %d do not cross the limit decoded only", len(body), gz.Len())
	}
	req, err := http.NewRequest(http.MethodPost, "http://"+srv.Addr()+"/api/v1/ingest?index=decoded", bytes.NewReader(gz.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Encoding", "gzip")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	out, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("a body over the limit decoded: %d %s", resp.StatusCode, out)
	}
	if rows := indexRows(t, srv, "decoded"); rows != 0 && !strings.Contains(string(out), "were taken") {
		t.Fatalf("a refused body left %d rows and the reply does not tell: %s", rows, out)
	}
}

func TestIngestOverTheLimitTellsHowManyLinesWereTaken(t *testing.T) {
	t.Parallel()
	var cfg Config
	cfg.Ingest.MaxBodySize = config.ByteSize(3*bodyPiece + bodyPiece/2)
	srv, cleanup := startTestServerWithConfig(t, cfg)
	defer cleanup()
	// A body of unknown length is refused only once it is read past the
	// limit.
	resp, err := http.Post("http://"+srv.Addr()+"/api/v1/ingest?index=over", "application/x-ndjson",
		struct{ io.Reader }{bytes.NewReader(ndjsonBody(5 * bodyPiece / 60))})
	if err != nil {
		t.Fatal(err)
	}
	out, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	rows := indexRows(t, srv, "over")
	if resp.StatusCode != http.StatusRequestEntityTooLarge || rows == 0 || !strings.Contains(string(out), fmt.Sprintf("the %d lines before the limit were taken", rows)) {
		t.Fatalf("%d %s with %d rows kept", resp.StatusCode, out, rows)
	}
}

func TestIngestCutShortByACloseTellsOfTheLinesTaken(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	srv, cleanup := startTestServerWithConfig(t, Config{DataDir: dir})
	defer cleanup()
	type reply struct {
		code int
		body string
		err  error
	}
	replies := make(chan reply, 1)
	body, send := io.Pipe()
	go func() {
		resp, err := http.Post("http://"+srv.Addr()+"/api/v1/ingest?index=cut", "application/x-ndjson", body)
		if err != nil {
			replies <- reply{err: err}

			return
		}
		out, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		replies <- reply{code: resp.StatusCode, body: string(out)}
	}()
	if _, err := send.Write(ndjsonBody(3 * bodyPiece / 60)); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		if _, ok := srv.DB().Index("cut"); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the first lines were not appended")
		}
	}
	// The database closes, as when a shutdown outlasts its drain, while the
	// body is still being read.
	if err := srv.DB().Close(); err != nil {
		t.Fatal(err)
	}
	send.Write(ndjsonBody(bodyPiece / 60))
	send.Close()
	r := <-replies
	if r.err != nil {
		t.Fatal(r.err)
	}
	db, err := database.Open(database.Config{Dir: indexDir(dir)})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	st, _ := db.Index("cut")
	if r.code != http.StatusOK && st.Rows != 0 && !strings.Contains(r.body, "were taken") {
		t.Fatalf("a reply of %d %s for a body of which %d rows were kept", r.code, r.body, st.Rows)
	}
}

func TestIngestMagicDecompressionAndBinaryRejection(t *testing.T) {
	t.Parallel()
	var cfg Config
	cfg.Ingest = config.DefaultConfig().Ingest
	cfg.Ingest.MaxBodySize = config.ByteSize(2 << 20)
	cfg.Ingest.Limits.MaxDecompressedBodyBytes = config.ByteSize(64 << 10)
	srv, cleanup := startTestServerWithConfig(t, cfg)
	defer cleanup()
	base := "http://" + srv.Addr()

	ndjson := []byte(`{"level":"INFO","msg":"one"}` + "\n" + `{"level":"ERROR","msg":"two"}` + "\n")
	rawLines := []byte("2026-01-01T00:00:00Z level=INFO msg=one\n2026-01-01T00:00:01Z level=ERROR msg=two\n")

	gzipBuf := func(src []byte) []byte {
		var buf bytes.Buffer
		w := gzip.NewWriter(&buf)
		_, _ = w.Write(src)
		_ = w.Close()
		return buf.Bytes()
	}
	zstdBuf := func(src []byte) []byte {
		var buf bytes.Buffer
		w, err := zstd.NewWriter(&buf)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = w.Write(src)
		_ = w.Close()
		return buf.Bytes()
	}

	post := func(path string, body []byte) (int, string) {
		t.Helper()
		resp, err := http.Post(base+path, "application/octet-stream", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		out, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(out)
	}

	// Raw gzip and zstd without Content-Encoding succeed on /api/v1/ingest and /api/v1/ingest/raw.
	for _, tc := range []struct {
		path  string
		index string
		body  []byte
	}{
		{"/api/v1/ingest?index=gz_ndjson", "gz_ndjson", gzipBuf(ndjson)},
		{"/api/v1/ingest?index=zst_ndjson", "zst_ndjson", zstdBuf(ndjson)},
		{"/api/v1/ingest/raw?index=gz_raw", "gz_raw", gzipBuf(rawLines)},
		{"/api/v1/ingest/raw?index=zst_raw", "zst_raw", zstdBuf(rawLines)},
	} {
		code, out := post(tc.path, tc.body)
		if code != http.StatusOK || !strings.Contains(out, `"accepted":2`) {
			t.Fatalf("POST %s: %d %s", tc.path, code, out)
		}
		if rows := indexRows(t, srv, tc.index); rows != 2 {
			t.Fatalf("%s: stored %d rows, want 2", tc.index, rows)
		}
	}

	// PAR1 on /api/v1/ingest/raw returns 400 with a Parquet hint.
	pqData := parquetFixture(t, "duckdb.parquet")
	if code, out := post("/api/v1/ingest/raw?index=pq_raw", pqData); code != http.StatusBadRequest || !strings.Contains(out, "/api/v1/ingest") {
		t.Fatalf("PAR1 to /api/v1/ingest/raw: %d %s", code, out)
	}
	if rows := indexRows(t, srv, "pq_raw"); rows != 0 {
		t.Fatalf("pq_raw stored %d rows", rows)
	}

	// Compressed Parquet on /api/v1/ingest returns 400.
	if code, out := post("/api/v1/ingest?index=pq_gz", gzipBuf(pqData)); code != http.StatusBadRequest || !strings.Contains(out, "block-compressed") {
		t.Fatalf("compressed parquet to /api/v1/ingest: %d %s", code, out)
	}

	// Unsupported compression and binary payloads return 400 with 0 rows stored.
	for _, tc := range []struct {
		name string
		body []byte
	}{
		{"bzip2", []byte("BZh91AY&SY\x00\x00")},
		{"xz", []byte{0xFD, 0x37, 0x7A, 0x58, 0x5A, 0x00, 0x00}},
		{"zip", []byte{0x50, 0x4B, 0x03, 0x04, 0x14, 0x00}},
		{"lz4", []byte{0x04, 0x22, 0x4D, 0x18, 0x64, 0x40}},
		{"elf", append([]byte{0x7F, 'E', 'L', 'F'}, make([]byte, 32)...)},
		{"pdf", []byte("%PDF-1.7\n1 0 obj\n")},
		{"nul", []byte("text\x00binary\n")},
	} {
		for _, path := range []string{"/api/v1/ingest?index=bad_bin", "/api/v1/ingest/raw?index=bad_bin"} {
			if code, out := post(path, tc.body); code != http.StatusBadRequest {
				t.Errorf("%s -> %s: got %d %s, want 400", tc.name, path, code, out)
			}
		}
	}
	if rows := indexRows(t, srv, "bad_bin"); rows != 0 {
		t.Fatalf("bad_bin stored %d rows, want 0", rows)
	}

	// Magic-decompressed body exceeding ingest.limits.max_decompressed_body_bytes returns 413.
	bigNDJSON := ndjsonBody(3000) // ~180 KiB > 64 KiB decompressed limit
	if code, out := post("/api/v1/ingest?index=bomb_ndjson", zstdBuf(bigNDJSON)); code != http.StatusRequestEntityTooLarge ||
		!strings.Contains(out, "ingest.limits.max_decompressed_body_bytes") {
		t.Fatalf("bomb to /api/v1/ingest: %d %s", code, out)
	}
	bigRaw := bytes.Repeat([]byte("2026-01-01T00:00:00Z level=INFO msg=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n"), 2000)
	if code, out := post("/api/v1/ingest/raw?index=bomb_raw", zstdBuf(bigRaw)); code != http.StatusRequestEntityTooLarge ||
		!strings.Contains(out, "ingest.limits.max_decompressed_body_bytes") {
		t.Fatalf("bomb to /api/v1/ingest/raw: %d %s", code, out)
	}

	// Truncated raw zstd without Content-Encoding returns 400.
	truncZst := zstdBuf(ndjson)
	truncZst = truncZst[:len(truncZst)-4]
	if code, out := post("/api/v1/ingest?index=trunc_zst", truncZst); code != http.StatusBadRequest {
		t.Fatalf("truncated raw zstd to /api/v1/ingest: %d %s", code, out)
	}
	if code, out := post("/api/v1/ingest/raw?index=trunc_raw_zst", truncZst); code != http.StatusBadRequest {
		t.Fatalf("truncated raw zstd to /api/v1/ingest/raw: %d %s", code, out)
	}
}
