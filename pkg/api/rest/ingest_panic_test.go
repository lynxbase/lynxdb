package rest

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/internal/panicerr"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/ingest/parquet"
)

type panicBody struct{}

func (panicBody) Read([]byte) (int, error) { panic("private event data") }

func TestIngestBodyPanic(t *testing.T) {
	var logs bytes.Buffer
	s, stop := startTestServerWithConfig(t, Config{
		Ingest: config.DefaultConfig().Ingest,
		Logger: slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	defer stop()

	// The initial peek and the first append succeed. The next read is
	// on the NDJSON reader goroutine, outside the HTTP middleware.
	const prefix, suffix = "{}\n" + `{"s":"`, "\"}\n"
	first := prefix + strings.Repeat("x", bodyPiece-len(prefix)-len(suffix)) + suffix
	for _, tc := range []struct {
		name, path, encoding, content, before, valid string
		want                                         int
	}{
		{"ndjson", "/api/v1/ingest?index=lines", "", "", first, `{"next":true}`, 200},
		{"parquet", "/api/v1/ingest?index=pq", "", parquet.MediaType, "", string(parquetFixture(t, "duckdb.parquet")), 200},
		{"text", "/api/v1/ingest/raw", "", "", "", "line", 200},
		{"bulk", "/_bulk", "", "", "", "{\"index\":{}}\n{\"n\":1}\n", 200},
		{"document", "/main/_doc", "", "", "", `{"n":1}`, 201},
		{"hec", "/services/collector/event", "", "", "", `{"event":"one"}`, 200},
		{"hec raw", "/services/collector/raw", "", "", "", "one", 200},
		{"zstd", "/api/v1/ingest", "zstd", "", "", `{"n":1}`, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs.Reset()
			before := panicerr.Total()
			post := func(body io.Reader, encoding string) *httptest.ResponseRecorder {
				req := httptest.NewRequest(http.MethodPost, tc.path, body)
				req.Header.Set("Content-Type", tc.content)
				req.Header.Set("Content-Encoding", encoding)
				w := httptest.NewRecorder()
				s.httpServer.Handler.ServeHTTP(w, req)
				return w
			}
			w := post(io.MultiReader(strings.NewReader(tc.before), panicBody{}), tc.encoding)
			var reply struct{ Error errorBody }
			if w.Code != 500 || json.Unmarshal(w.Body.Bytes(), &reply) != nil || reply.Error.Code != ErrCodeInternalError ||
				strings.Contains(w.Body.String(), "private event data") {
				t.Fatalf("status %d: %s", w.Code, w.Body)
			}
			var log struct{ Panic, Stack string }
			if panicerr.Total() != before+1 || json.Unmarshal(logs.Bytes(), &log) != nil ||
				log.Panic != "private event data" || !strings.Contains(log.Stack, "panicBody.Read") {
				t.Fatalf("want one panic with stack, got %s", logs.String())
			}
			if tc.name == "ndjson" && (!strings.Contains(log.Stack, "fillPieces") || !strings.Contains(reply.Error.Message, "2 lines")) {
				t.Fatalf("missing reader frame or partial count: %s %s", logs.String(), w.Body)
			}
			if w := post(strings.NewReader(tc.valid), ""); w.Code != tc.want {
				t.Fatalf("next request: %d %s", w.Code, w.Body)
			}
		})
	}
	if got := indexRows(t, s, "lines"); got != 3 {
		t.Fatalf("got %d rows, want the first piece and the retry", got)
	}
}

type waitingBody struct {
	io.Reader
	started chan struct{}
}

func (b waitingBody) Read(p []byte) (int, error) {
	close(b.started)
	return b.Reader.Read(p)
}

func TestReadLinesStopsOnAppendPanic(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wait := waitingBody{r.Body, make(chan struct{})}
		body := io.MultiReader(strings.NewReader(strings.Repeat("\n", bodyPiece)), wait)
		err := readLines(w, body, func([]byte) error {
			<-wait.started
			panic("append failed")
		})
		if p, ok := errors.AsType[*panicerr.Error](err); !ok || p.Value != "append failed" {
			t.Errorf("append error: %v", err)
		}
		respondInternalError(w, "ingest failed")
	}))
	defer s.Close()
	conn, err := net.DialTimeout("tcp", s.Listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// Withhold the last byte until the handler has answered.
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 500 {
		t.Fatalf("got %s", resp.Status)
	}
}
