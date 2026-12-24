package chhttp

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/api/transport"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/sql"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type stubExecutor struct {
	lastReq  transport.QueryRequest
	lastSess *transport.Session
	res      *columnar.Result
	err      error
	tables   []string
	onExec   func(ctx context.Context, req transport.QueryRequest) (*columnar.Result, error)
}

func (s *stubExecutor) Compile(_ *transport.Session, _ transport.QueryRequest) (*query.Compiled, database.QueryOptions, error) {
	return nil, database.QueryOptions{}, nil
}

func (s *stubExecutor) Execute(ctx context.Context, sess *transport.Session, req transport.QueryRequest) (*columnar.Result, *query.Compiled, error) {
	s.lastSess = sess
	s.lastReq = req
	if s.onExec != nil {
		res, err := s.onExec(ctx, req)
		return res, nil, err
	}
	return s.res, nil, s.err
}

func (s *stubExecutor) ExecuteInto(ctx context.Context, sess *transport.Session, req transport.QueryRequest, consume func(*columnar.Result, *query.Compiled, time.Duration) error) error {
	start := time.Now()
	res, compiled, err := s.Execute(ctx, sess, req)
	if err != nil {
		return err
	}
	return consume(res, compiled, time.Since(start))
}

func (s *stubExecutor) Explain(_ context.Context, _ *transport.Session, _ transport.QueryRequest, _ bool) (*transport.ExplainResult, error) {
	return nil, nil
}

func (s *stubExecutor) ListTables(_ context.Context, _ *transport.Session) ([]string, error) {
	return append([]string(nil), s.tables...), nil
}

type stubAuth struct {
	validToken string
	forbid     bool
}

func (a *stubAuth) Authenticate(_ context.Context, token string) (*transport.Session, error) {
	if token == "" {
		return nil, transport.ErrAuthRequired
	}
	if token != a.validToken {
		return nil, transport.ErrInvalidToken
	}
	if a.forbid {
		return nil, transport.ErrForbidden
	}
	return &transport.Session{KeyID: "key_1", Subject: "test"}, nil
}

func sampleTableResult() *columnar.Result {
	cHost := exec.NewColumn("host", false, []exec.Value{
		{Kind: vec.KindString, Bytes: []byte("web-01")},
		{Kind: vec.KindString, Bytes: []byte("web\t02\nline")},
		{Kind: vec.KindNull},
	})
	cStatus := exec.NewColumn("status", false, []exec.Value{
		{Kind: vec.KindInt, Int: 200},
		{Kind: vec.KindInt, Int: 500},
		{Kind: vec.KindNull},
	})
	cLat := exec.NewColumn("latency", false, []exec.Value{
		{Kind: vec.KindFloat, Float: 12.5},
		{Kind: vec.KindFloat, Float: 99.25},
		{Kind: vec.KindFloat, Float: 0},
	})
	cOK := exec.NewColumn("ok", false, []exec.Value{
		{Kind: vec.KindBool, Bool: true},
		{Kind: vec.KindBool, Bool: false},
		{Kind: vec.KindBool, Bool: true},
	})
	table := &exec.Result{
		Columns: []exec.Column{cHost, cStatus, cLat, cOK},
		Rows:    3,
		Stats:   exec.Stats{RowsMatched: 100, HeldBytes: 4096},
	}
	schema := ir.ClosedSchema(
		ir.Column{Name: "host", Type: ir.String, Nullable: true},
		ir.Column{Name: "status", Type: ir.Int, Nullable: true},
		ir.Column{Name: "latency", Type: ir.Float},
		ir.Column{Name: "ok", Type: ir.Bool},
	)
	return columnar.NewTableResult(table, schema, []string{"host", "status", "latency", "ok"})
}

func TestStripTrailingFormat(t *testing.T) {
	t.Parallel()

	cases := []struct {
		in      string
		wantSQL string
		wantFmt string
	}{
		{
			in:      "SELECT 1 FORMAT JSONCompact",
			wantSQL: "SELECT 1",
			wantFmt: "JSONCompact",
		},
		{
			in:      "SELECT count(*) FROM hits format TabSeparatedWithNames;",
			wantSQL: "SELECT count(*) FROM hits",
			wantFmt: "TabSeparatedWithNames",
		},
		{
			in:      "SELECT 'FORMAT CSV' AS s FROM hits -- trailing comment",
			wantSQL: "SELECT 'FORMAT CSV' AS s FROM hits -- trailing comment",
			wantFmt: "",
		},
		{
			in:      "SELECT host FROM hits /* block comment */ FORMAT JSONEachRow /* end */ ; ",
			wantSQL: "SELECT host FROM hits /* block comment */",
			wantFmt: "JSONEachRow",
		},
		{
			in:      "EXPLAIN FORMAT JSON SELECT 1",
			wantSQL: "EXPLAIN FORMAT JSON SELECT 1",
			wantFmt: "",
		},
		{
			in:      "SELECT 1 FROM (SELECT 2 FORMAT CSV)",
			wantSQL: "SELECT 1 FROM (SELECT 2 FORMAT CSV)",
			wantFmt: "",
		},
	}
	for _, tc := range cases {
		gotSQL, gotFmt := stripTrailingFormat(tc.in)
		if gotSQL != tc.wantSQL || gotFmt != tc.wantFmt {
			t.Errorf("stripTrailingFormat(%q) = (%q, %q), want (%q, %q)", tc.in, gotSQL, gotFmt, tc.wantSQL, tc.wantFmt)
		}
	}
}

func TestHandlerPing(t *testing.T) {
	t.Parallel()
	h := NewHandler(Config{Executor: &stubExecutor{}, Authenticator: &stubAuth{validToken: "secret"}})

	for _, path := range []string{"/ping", "/ch/ping"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Body.String() != "Ok.\n" {
			t.Fatalf("GET %s = %d %q, want 200 \"Ok.\\n\"", path, rec.Code, rec.Body.String())
		}
	}
}

func TestHandlerFormatsAndHeaders(t *testing.T) {
	t.Parallel()
	execStub := &stubExecutor{res: sampleTableResult()}
	h := NewHandler(Config{Executor: execStub})

	t.Run("TabSeparated default", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/ch", strings.NewReader("SELECT host, status, latency, ok FROM logs"))
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("X-ClickHouse-Format"); got != "TabSeparated" {
			t.Fatalf("X-ClickHouse-Format = %q, want TabSeparated", got)
		}
		if rec.Header().Get("X-ClickHouse-Query-Id") == "" {
			t.Fatal("missing X-ClickHouse-Query-Id header")
		}
		var summary map[string]string
		if err := json.Unmarshal([]byte(rec.Header().Get("X-ClickHouse-Summary")), &summary); err != nil {
			t.Fatalf("invalid X-ClickHouse-Summary: %v", err)
		}
		if summary["result_rows"] != "3" || summary["read_rows"] != "100" || summary["read_bytes"] != "4096" {
			t.Fatalf("summary = %v", summary)
		}
		want := "web-01\t200\t12.5\ttrue\nweb\\t02\\nline\t500\t99.25\tfalse\n\\N\t\\N\t0\ttrue\n"
		if rec.Body.String() != want {
			t.Fatalf("TSV body:\ngot:  %q\nwant: %q", rec.Body.String(), want)
		}
	})

	t.Run("TabSeparatedWithNames via FORMAT clause", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/ch?default_format=CSV", strings.NewReader("SELECT * FROM logs FORMAT TSVWithNames"))
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("X-ClickHouse-Format"); got != "TabSeparatedWithNames" {
			t.Fatalf("X-ClickHouse-Format = %q, want TabSeparatedWithNames", got)
		}
		if execStub.lastReq.Text != "SELECT * FROM logs" {
			t.Fatalf("FORMAT not stripped: got %q", execStub.lastReq.Text)
		}
		if !strings.HasPrefix(rec.Body.String(), "host\tstatus\tlatency\tok\n") {
			t.Fatalf("missing TSV header: %q", rec.Body.String())
		}
	})

	t.Run("CSVWithNames via header", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/ch?query=SELECT+1", nil)
		req.Header.Set("X-ClickHouse-Format", "CSVWithNames")
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("X-ClickHouse-Format"); got != "CSVWithNames" {
			t.Fatalf("X-ClickHouse-Format = %q", got)
		}
		lines := strings.Split(strings.TrimSuffix(rec.Body.String(), "\n"), "\n")
		if lines[0] != "host,status,latency,ok" {
			t.Fatalf("CSV header = %q", lines[0])
		}
		if lines[1] != "web-01,200,12.5,true" {
			t.Fatalf("CSV row 1 = %q", lines[1])
		}
	})

	t.Run("JSONEachRow", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/ch?default_format=JSONEachRow&query=SELECT+1", nil)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		lines := strings.Split(strings.TrimSpace(rec.Body.String()), "\n")
		if len(lines) != 3 {
			t.Fatalf("got %d lines, want 3: %s", len(lines), rec.Body.String())
		}
		var row0 map[string]any
		if err := json.Unmarshal([]byte(lines[0]), &row0); err != nil {
			t.Fatalf("unmarshal row 0: %v", err)
		}
		if row0["host"] != "web-01" || row0["status"] != float64(200) || row0["ok"] != true {
			t.Fatalf("row0 = %v", row0)
		}
	})

	t.Run("JSONCompact", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/ch?default_format=JSONCompact", strings.NewReader("SELECT 1"))
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		var body struct {
			Meta []struct {
				Name string `json:"name"`
				Type string `json:"type"`
			} `json:"meta"`
			Data       [][]any `json:"data"`
			Rows       int     `json:"rows"`
			Statistics struct {
				Elapsed   float64 `json:"elapsed"`
				RowsRead  int64   `json:"rows_read"`
				BytesRead int64   `json:"bytes_read"`
			} `json:"statistics"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode JSONCompact: %v\nbody=%s", err, rec.Body.String())
		}
		if body.Rows != 3 || len(body.Data) != 3 || len(body.Meta) != 4 {
			t.Fatalf("unexpected JSONCompact payload: %+v", body)
		}
		if body.Meta[0].Name != "host" || body.Meta[1].Name != "status" {
			t.Fatalf("unexpected meta: %+v", body.Meta)
		}
		if body.Statistics.RowsRead != 100 || body.Statistics.BytesRead != 4096 {
			t.Fatalf("unexpected statistics: %+v", body.Statistics)
		}
	})

	t.Run("JSON", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/ch?default_format=JSON", strings.NewReader("SELECT 1"))
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		var body struct {
			Data []map[string]any `json:"data"`
			Rows int              `json:"rows"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode JSON: %v", err)
		}
		if body.Rows != 3 || body.Data[0]["host"] != "web-01" {
			t.Fatalf("unexpected JSON payload: %+v", body)
		}
	})

	t.Run("Unknown format returns 400", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/ch?default_format=XML", strings.NewReader("SELECT 1"))
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "Code: 73. DB::Exception:") {
			t.Fatalf("got %d %q", rec.Code, rec.Body.String())
		}
	})
}

func TestHandlerAuthAndSettings(t *testing.T) {
	t.Parallel()
	execStub := &stubExecutor{res: sampleTableResult()}
	h := NewHandler(Config{
		Executor:      execStub,
		Authenticator: &stubAuth{validToken: "tok-123"},
	})

	// Missing credentials -> 401.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ch?query=SELECT+1", nil))
	if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), "Code: 516.") {
		t.Fatalf("missing auth: got %d %q", rec.Code, rec.Body.String())
	}

	// Bearer -> 200.
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/ch?query=SELECT+1&max_execution_time=2.5&max_memory_usage=65536", nil)
	req.Header.Set("Authorization", "Bearer tok-123")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("bearer auth: got %d %q", rec.Code, rec.Body.String())
	}
	if time.Duration(execStub.lastReq.Timeout) != 2500*time.Millisecond || execStub.lastReq.MaxMemory != 65536 {
		t.Fatalf("settings = (timeout=%v, mem=%d)", time.Duration(execStub.lastReq.Timeout), execStub.lastReq.MaxMemory)
	}

	// X-ClickHouse-Key -> 200.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/ch?query=SELECT", strings.NewReader("1"))
	req.Header.Set("X-ClickHouse-Key", "tok-123")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || execStub.lastReq.Text != "SELECT\n1" {
		t.Fatalf("X-ClickHouse-Key: got %d text=%q", rec.Code, execStub.lastReq.Text)
	}

	// Basic auth (user:password) -> 200.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/ch?query=SELECT+1", nil)
	req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("default:tok-123")))
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("basic auth: got %d %q", rec.Code, rec.Body.String())
	}

	// Forbidden scope -> 403.
	hForbid := NewHandler(Config{
		Executor:      execStub,
		Authenticator: &stubAuth{validToken: "tok-123", forbid: true},
	})
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/ch?query=SELECT+1", nil)
	req.Header.Set("X-ClickHouse-Key", "tok-123")
	hForbid.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "Code: 497.") {
		t.Fatalf("forbidden: got %d %q", rec.Code, rec.Body.String())
	}
}

func TestHandlerShowTablesAndErrors(t *testing.T) {
	t.Parallel()
	execStub := &stubExecutor{tables: []string{"hits", "otel_logs", "otel_traces"}}
	h := NewHandler(Config{Executor: execStub})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ch?query=SHOW+TABLES+LIKE+%27otel_%25%27", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "otel_logs\notel_traces\n" {
		t.Fatalf("SHOW TABLES LIKE: got %d %q", rec.Code, rec.Body.String())
	}

	cases := []struct {
		name     string
		err      error
		wantHTTP int
		wantCode string
	}{
		{"syntax", &sql.Error{Kind: sql.ErrSyntax, Msg: "bad sql"}, http.StatusBadRequest, "Code: 62."},
		{"forbidden", transport.ErrForbidden, http.StatusForbidden, "Code: 497."},
		{"too_many", database.ErrTooManyQueries, http.StatusTooManyRequests, "Code: 202."},
		{"timeout", context.DeadlineExceeded, http.StatusGatewayTimeout, "Code: 159."},
		{"memory", &mem.LimitError{Limit: 1024, Used: 2048}, http.StatusInternalServerError, "Code: 241."},
		{"not_found", columnar.ErrNoIndex, http.StatusNotFound, "Code: 60."},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eh := NewHandler(Config{Executor: &stubExecutor{err: tc.err}})
			rec := httptest.NewRecorder()
			eh.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/ch", strings.NewReader("SELECT 1")))
			if rec.Code != tc.wantHTTP || !strings.Contains(rec.Body.String(), tc.wantCode) {
				t.Fatalf("got %d %q, want %d containing %q", rec.Code, rec.Body.String(), tc.wantHTTP, tc.wantCode)
			}
		})
	}
}

type cancelAfterNWriter struct {
	limit  int
	writes int
	cancel context.CancelFunc
	buf    bytes.Buffer
}

func (w *cancelAfterNWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.writes >= w.limit {
		w.cancel()
	}
	return w.buf.Write(p)
}

func TestWriteResultMidStreamCancel(t *testing.T) {
	t.Parallel()
	const n = 20000
	vals := make([]exec.Value, n)
	for i := range n {
		vals[i] = exec.Value{Kind: vec.KindString, Bytes: []byte("0123456789abcdef0123456789abcdef")}
	}
	table := &exec.Result{Columns: []exec.Column{exec.NewColumn("msg", false, vals)}, Rows: n}
	res := columnar.NewTableResult(table, ir.ClosedSchema(ir.Column{Name: "msg", Type: ir.String}), []string{"msg"})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cw := &cancelAfterNWriter{limit: 1, cancel: cancel}
	err := WriteResult(ctx, cw, res, FormatJSONEachRow, Summary{ResultRows: n})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on mid-stream cancel, got %v", err)
	}
}

func TestDedicatedListenerLifecycle(t *testing.T) {
	t.Parallel()
	ln := NewListener(ListenerConfig{Addr: "127.0.0.1:0"})
	execStub := &stubExecutor{res: sampleTableResult()}
	if err := ln.Start(context.Background(), execStub, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		if err := ln.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	}()

	resp, err := http.Get("http://" + ln.Addr() + "/ping")
	if err != nil {
		t.Fatalf("GET /ping: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "Ok.\n" {
		t.Fatalf("GET /ping = %d %q", resp.StatusCode, string(body))
	}

	resp, err = http.Post("http://"+ln.Addr()+"/?default_format=JSONCompact", "text/plain", strings.NewReader("SELECT 1"))
	if err != nil {
		t.Fatalf("POST /: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"rows":3`) {
		t.Fatalf("POST / = %d %s", resp.StatusCode, string(body))
	}
}
