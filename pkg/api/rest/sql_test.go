package rest

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/api/transport"
	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func seedSQLTestIndex(t *testing.T, srv *Server, index string) {
	t.Helper()
	ingestNDJSON(t, srv.Addr(), index, ndjsonLines(t,
		map[string]any{"host": "web-01", "status": 200, "region": "eu", "secret": "s1", "msg": "ok"},
		map[string]any{"host": "web-01", "status": 500, "region": "eu", "secret": "s2", "msg": "timeout"},
		map[string]any{"host": "web-02", "status": 200, "region": "us", "secret": "s3", "msg": "ok"},
		map[string]any{"host": "db-01", "status": 503, "region": "us", "secret": "s4", "msg": "unavailable"},
	))
	if err := srv.DB().Sync(); err != nil {
		t.Fatal(err)
	}
}

func TestRESTSQL_JSONAndRawBodyAndFormats(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()
	seedSQLTestIndex(t, srv, "logs")

	// POST /api/v1/sql (JSON body)
	body, _ := json.Marshal(map[string]any{
		"query": "SELECT host, count(*) AS cnt FROM logs GROUP BY host ORDER BY cnt DESC, host ASC",
	})
	resp, err := http.Post("http://"+srv.Addr()+"/api/v1/sql", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/v1/sql JSON: %d %s", resp.StatusCode, raw)
	}
	if resp.Header.Get("X-Query-ID") == "" {
		t.Fatal("missing X-Query-ID header")
	}
	var env struct {
		Data struct {
			Type    string   `json:"type"`
			Columns []string `json:"columns"`
			Rows    [][]any  `json:"rows"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if env.Data.Type != "aggregate" || len(env.Data.Rows) != 3 {
		t.Fatalf("unexpected data: %+v", env.Data)
	}
	if env.Data.Rows[0][0] != "web-01" || env.Data.Rows[0][1] != float64(2) {
		t.Fatalf("row[0] = %v, want [web-01 2]", env.Data.Rows[0])
	}

	// POST /api/v1/sql (text/plain raw SQL body + URL format=csv)
	resp, err = http.Post("http://"+srv.Addr()+"/api/v1/sql?format=csv", "text/plain",
		strings.NewReader("SELECT host, count(*) AS cnt FROM logs GROUP BY host ORDER BY host ASC"))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/v1/sql text/plain csv: %d %s", resp.StatusCode, raw)
	}
	if got := string(raw); got != "host,cnt\ndb-01,1\nweb-01,2\nweb-02,1\n" {
		t.Fatalf("csv body = %q", got)
	}

	// POST /api/v1/sql (application/sql + format=tsv)
	resp, err = http.Post("http://"+srv.Addr()+"/api/v1/sql?format=tsv", "application/sql",
		strings.NewReader("SELECT host, count(*) AS cnt FROM logs GROUP BY host ORDER BY host ASC"))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(raw) != "host\tcnt\ndb-01\t1\nweb-01\t2\nweb-02\t1\n" {
		t.Fatalf("tsv body = %d %q", resp.StatusCode, raw)
	}

	// GET /api/v1/sql?q=...&format=ndjson
	u := fmt.Sprintf("http://%s/api/v1/sql?format=ndjson&q=%s",
		srv.Addr(), url.QueryEscape("SELECT host, count(*) AS cnt FROM logs GROUP BY host ORDER BY host ASC"))
	resp, err = http.Get(u)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/sql ndjson: %d %s", resp.StatusCode, raw)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 ndjson lines, got %d: %s", len(lines), raw)
	}

	// Invalid format -> 400.
	resp, err = http.Get(fmt.Sprintf("http://%s/api/v1/sql?format=xml&q=%s", srv.Addr(), url.QueryEscape("SELECT 1")))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid format status = %d, want 400", resp.StatusCode)
	}
}

func TestRESTSQL_ExplainAndCompileErrors(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()
	seedSQLTestIndex(t, srv, "logs")

	// POST /api/v1/sql/explain with analyze=true
	reqBody, _ := json.Marshal(map[string]any{
		"query":   "SELECT host, count(*) FROM logs GROUP BY host",
		"analyze": true,
	})
	resp, err := http.Post("http://"+srv.Addr()+"/api/v1/sql/explain", "application/json", bytes.NewReader(reqBody))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/v1/sql/explain: %d %s", resp.StatusCode, raw)
	}
	var env struct {
		Data struct {
			IsValid   bool           `json:"is_valid"`
			Parsed    map[string]any `json:"parsed"`
			Execution struct {
				Rows   int      `json:"rows"`
				TookMS *float64 `json:"took_ms"`
			} `json:"execution"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatal(err)
	}
	if !env.Data.IsValid || env.Data.Execution.Rows != 3 || env.Data.Execution.TookMS == nil {
		t.Fatalf("explain analyze = %+v", env.Data)
	}

	// SQL syntax error returns uniform CompileError position (line, column, offset, end)
	resp, err = http.Post("http://"+srv.Addr()+"/api/v1/sql", "text/plain", strings.NewReader("SELECT * FROM logs WHERE (status = 200"))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("syntax error status = %d, want 400: %s", resp.StatusCode, raw)
	}
	var errEnv struct {
		Error struct {
			Code     string         `json:"code"`
			Message  string         `json:"message"`
			Position map[string]any `json:"position"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &errEnv); err != nil {
		t.Fatal(err)
	}
	if errEnv.Error.Code != string(ErrCodeSyntaxError) {
		t.Fatalf("error code = %q (raw=%s), want SYNTAX_ERROR", errEnv.Error.Code, raw)
	}
	for _, key := range []string{"line", "column", "offset", "end"} {
		if _, ok := errEnv.Error.Position[key]; !ok {
			t.Fatalf("missing position.%s in %+v", key, errEnv.Error.Position)
		}
	}
}

func TestRESTQuery_LangParameterMatrix(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()
	seedSQLTestIndex(t, srv, "logs")

	// POST /api/v1/query with lang=sql
	data := postQueryData(t, srv.Addr(), map[string]any{
		"q":    "SELECT count(*) AS n FROM logs WHERE status >= 500",
		"lang": "sql",
	})
	if row := aggregateRow(t, data); row["n"] != float64(2) {
		t.Fatalf("lang=sql count = %v, want 2", row["n"])
	}

	// POST /api/v1/query with lang=auto (SQL detected)
	data = postQueryData(t, srv.Addr(), map[string]any{
		"q":    "SELECT count(*) AS n FROM logs",
		"lang": "auto",
	})
	if row := aggregateRow(t, data); row["n"] != float64(4) {
		t.Fatalf("lang=auto SQL count = %v, want 4", row["n"])
	}

	// POST /api/v1/query with lang=auto (PPL detected)
	data = postQueryData(t, srv.Addr(), map[string]any{
		"q":    "source=logs | stats count() as n",
		"lang": "auto",
	})
	if row := aggregateRow(t, data); row["n"] != float64(4) {
		t.Fatalf("lang=auto PPL count = %v, want 4", row["n"])
	}

	// GET /api/v1/query?lang=sql&q=...
	resp, err := http.Get(fmt.Sprintf("http://%s/api/v1/query?lang=sql&q=%s",
		srv.Addr(), url.QueryEscape("SELECT count(*) AS n FROM logs")))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/query?lang=sql = %d", resp.StatusCode)
	}

	// POST /api/v1/query/stream with lang=sql
	streamBody, _ := json.Marshal(map[string]any{
		"q":    "SELECT host FROM logs ORDER BY host ASC",
		"lang": "sql",
	})
	resp, err = http.Post("http://"+srv.Addr()+"/api/v1/query/stream", "application/json", bytes.NewReader(streamBody))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"__meta":{"total":4`) {
		t.Fatalf("POST /api/v1/query/stream lang=sql: %d %s", resp.StatusCode, raw)
	}

	// Invalid lang -> 400 VALIDATION_ERROR on all endpoints
	for _, endpoint := range []string{
		"/api/v1/query?lang=bogus&q=source%3Dlogs",
		"/api/v1/query/explain?lang=bogus&q=source%3Dlogs",
	} {
		resp, err := http.Get("http://" + srv.Addr() + endpoint)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("GET %s = %d, want 400", endpoint, resp.StatusCode)
		}
	}
}

func TestClickHouseHTTP_EndToEndAndProbesAndDedicatedPort(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServerWithConfig(t, Config{
		Addr: "127.0.0.1:0",
		HTTP: config.HTTPConfig{CHListen: "127.0.0.1:0"},
	})
	defer cleanup()
	seedSQLTestIndex(t, srv, "logs")
	seedSQLTestIndex(t, srv, "metrics")

	if srv.CHHTTPAddr() == "" {
		t.Fatal("expected dedicated CHHTTPAddr to be bound")
	}

	// Smoke tests on both mounted /ch and dedicated CHHTTPAddr.
	endpoints := []struct {
		ping  string
		query string
	}{
		{"http://" + srv.Addr() + "/ch/ping", "http://" + srv.Addr() + "/ch"},
		{"http://" + srv.CHHTTPAddr() + "/ping", "http://" + srv.CHHTTPAddr() + "/"},
	}

	for _, ep := range endpoints {
		resp, err := http.Get(ep.ping)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || string(b) != "Ok.\n" {
			t.Fatalf("ping %s = %d %q", ep.ping, resp.StatusCode, b)
		}

		// SELECT 1
		resp, err = http.Get(ep.query + "?query=" + url.QueryEscape("SELECT 1"))
		if err != nil {
			t.Fatal(err)
		}
		b, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(b)) != "1" {
			t.Fatalf("SELECT 1 on %s = %d %q", ep.query, resp.StatusCode, b)
		}

		// SELECT version()
		resp, err = http.Get(ep.query + "?query=" + url.QueryEscape("SELECT version()"))
		if err != nil {
			t.Fatal(err)
		}
		b, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(b)) == "" {
			t.Fatalf("SELECT version() on %s = %d %q", ep.query, resp.StatusCode, b)
		}

		// SHOW TABLES
		resp, err = http.Get(ep.query + "?query=" + url.QueryEscape("SHOW TABLES"))
		if err != nil {
			t.Fatal(err)
		}
		b, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(b), "logs") || !strings.Contains(string(b), "metrics") {
			t.Fatalf("SHOW TABLES on %s = %d %q", ep.query, resp.StatusCode, b)
		}

		// DESCRIBE TABLE logs
		resp, err = http.Get(ep.query + "?default_format=JSONCompact&query=" + url.QueryEscape("DESCRIBE TABLE logs"))
		if err != nil {
			t.Fatal(err)
		}
		b, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(b), "host") {
			t.Fatalf("DESCRIBE TABLE on %s = %d %q", ep.query, resp.StatusCode, b)
		}

		// Grafana-style JSONCompact aggregate query
		resp, err = http.Post(ep.query+"?default_format=JSONCompact", "text/plain",
			strings.NewReader("SELECT region, count(*) AS cnt FROM logs GROUP BY region ORDER BY region ASC FORMAT JSONCompact"))
		if err != nil {
			t.Fatal(err)
		}
		b, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("JSONCompact query on %s = %d %s", ep.query, resp.StatusCode, b)
		}
		var chResp struct {
			Meta []struct {
				Name string `json:"name"`
				Type string `json:"type"`
			} `json:"meta"`
			Data [][]any `json:"data"`
			Rows int     `json:"rows"`
		}
		if err := json.Unmarshal(b, &chResp); err != nil {
			t.Fatalf("decode JSONCompact: %v", err)
		}
		if chResp.Rows != 2 || chResp.Data[0][0] != "eu" || chResp.Data[0][1] != float64(2) {
			t.Fatalf("unexpected JSONCompact result: %+v", chResp)
		}
	}
}

func TestSQLAndCH_AuthIndexScopingAndPolicyRestrictions(t *testing.T) {
	t.Parallel()
	srv, ks, rootToken, cleanup := startAuthServer(t)
	defer cleanup()

	// Seed two indexes using root token.
	for _, idx := range []string{"public_logs", "private_logs"} {
		req, _ := http.NewRequest(http.MethodPost, "http://"+srv.Addr()+"/api/v1/ingest/raw?index="+idx,
			strings.NewReader(ndjsonLines(t,
				map[string]any{"region": "eu", "secret": "topsecret", "host": "h1"},
				map[string]any{"region": "us", "secret": "hidden", "host": "h2"},
			)))
		req.Header.Set("Authorization", "Bearer "+rootToken)
		req.Header.Set("Content-Type", "application/x-ndjson")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("seed %s failed: err=%v resp=%v", idx, err, resp)
		}
		resp.Body.Close()
	}
	if err := srv.DB().Sync(); err != nil {
		t.Fatal(err)
	}

	// Create query-only key scoped to public_* only, and ingest-only key.
	qKey, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{
		Name:    "public-reader",
		Scope:   auth.ScopeQuery,
		Indexes: auth.IndexAccess{Read: []string{"public_*"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ingestKey, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{
		Name:  "ingest-only",
		Scope: auth.ScopeIngest,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Unauthenticated /api/v1/sql and /ch -> 401
	resp, err := http.Post("http://"+srv.Addr()+"/api/v1/sql", "text/plain", strings.NewReader("SELECT count(*) FROM public_logs"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauth /api/v1/sql = %d, want 401", resp.StatusCode)
	}

	resp, err = http.Post("http://"+srv.Addr()+"/ch", "text/plain", strings.NewReader("SELECT count(*) FROM public_logs"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauth /ch = %d, want 401", resp.StatusCode)
	}

	// 2. Ingest-only key on /api/v1/sql and /ch -> 403
	req, _ := http.NewRequest(http.MethodPost, "http://"+srv.Addr()+"/ch", strings.NewReader("SELECT count(*) FROM public_logs"))
	req.Header.Set("X-ClickHouse-Key", ingestKey.Token)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("ingest key on /ch = %d, want 403", resp.StatusCode)
	}

	// 3. Index-scoped key allowed on public_logs, denied (403) on private_logs via BOTH /api/v1/sql and /ch
	for _, tc := range []struct {
		url        string
		authHeader string
		authVal    string
		sql        string
		want       int
	}{
		{"/api/v1/sql", "Authorization", "Bearer " + qKey.Token, "SELECT count(*) FROM public_logs", http.StatusOK},
		{"/api/v1/sql", "Authorization", "Bearer " + qKey.Token, "SELECT count(*) FROM private_logs", http.StatusForbidden},
		{"/ch", "X-ClickHouse-Key", qKey.Token, "SELECT count(*) FROM public_logs", http.StatusOK},
		{"/ch", "X-ClickHouse-Key", qKey.Token, "SELECT count(*) FROM private_logs", http.StatusForbidden},
		{"/ch", "Authorization", "Basic " + base64.StdEncoding.EncodeToString([]byte("default:"+qKey.Token)), "SELECT count(*) FROM public_logs", http.StatusOK},
	} {
		req, _ := http.NewRequest(http.MethodPost, "http://"+srv.Addr()+tc.url, strings.NewReader(tc.sql))
		req.Header.Set("Content-Type", "text/plain")
		req.Header.Set(tc.authHeader, tc.authVal)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Fatalf("%s (%s): got %d %s, want %d", tc.url, tc.sql, resp.StatusCode, raw, tc.want)
		}
	}

	// 4. SHOW TABLES on /ch respects index allowlist (only public_logs returned)
	req, _ = http.NewRequest(http.MethodGet, "http://"+srv.Addr()+"/ch?query=SHOW+TABLES", nil)
	req.Header.Set("X-ClickHouse-Key", qKey.Token)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(raw)) != "public_logs" {
		t.Fatalf("scoped SHOW TABLES = %d %q, want public_logs only", resp.StatusCode, raw)
	}

	// 5. Policy row/field restriction (?restrict=...) applies identically on /api/v1/sql and /ch
	restrictParam := url.QueryEscape(`{"filter":"region = \"eu\"","hide":["secret"]}`)
	for _, endpoint := range []string{
		"/api/v1/sql?format=ndjson&restrict=" + restrictParam,
		"/ch?default_format=JSONEachRow&restrict=" + restrictParam,
	} {
		req, _ := http.NewRequest(http.MethodPost, "http://"+srv.Addr()+endpoint,
			strings.NewReader("SELECT host, region, secret FROM public_logs"))
		req.Header.Set("Content-Type", "text/plain")
		req.Header.Set("Authorization", "Bearer "+qKey.Token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("restricted %s: %d %s", endpoint, resp.StatusCode, raw)
		}
		out := string(raw)
		if !strings.Contains(out, `"eu"`) || strings.Contains(out, `"us"`) || strings.Contains(out, "topsecret") {
			t.Fatalf("policy restriction leaked on %s: %s", endpoint, out)
		}
	}
}

func TestClickHouseHTTP_MaxMemoryUsageClamping(t *testing.T) {
	t.Parallel()
	const serverCap = 4 << 20 // 4 MiB
	srv, cleanup := startTestServerWithConfig(t, Config{
		Addr: "127.0.0.1:0",
		Query: config.QueryConfig{
			MaxMemory: config.ByteSize(serverCap),
		},
	})
	defer cleanup()

	exec := srv.QueryExecutor()

	// Client requesting MORE than serverCap must be strictly clamped to serverCap.
	_, opts, err := exec.Compile(nil, transport.QueryRequest{
		Text:      "SELECT 1",
		Dialect:   query.DialectSQL,
		MaxMemory: 1 << 30, // 1 GiB
	})
	if err != nil {
		t.Fatal(err)
	}
	if opts.MaxMemory != serverCap {
		t.Fatalf("MaxMemory = %d, want clamped %d", opts.MaxMemory, serverCap)
	}

	// Client requesting LESS than serverCap tightens the limit.
	_, opts, err = exec.Compile(nil, transport.QueryRequest{
		Text:      "SELECT 1",
		Dialect:   query.DialectSQL,
		MaxMemory: 1 << 20, // 1 MiB
	})
	if err != nil {
		t.Fatal(err)
	}
	if opts.MaxMemory != 1<<20 {
		t.Fatalf("MaxMemory = %d, want tightened %d", opts.MaxMemory, 1<<20)
	}

	// Negative MaxMemory or Timeout must never disable server limits.
	_, opts, err = exec.Compile(nil, transport.QueryRequest{
		Text:      "SELECT 1",
		Dialect:   query.DialectSQL,
		MaxMemory: -1,
		Timeout:   -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if opts.MaxMemory != 0 || opts.Timeout != 0 {
		t.Fatalf("negative overrides leaked: MaxMemory=%d Timeout=%v", opts.MaxMemory, opts.Timeout)
	}
}

type testTransportListener struct {
	started  atomic.Bool
	shutdown atomic.Bool
	gotExec  transport.QueryExecutor
}

func (l *testTransportListener) Name() string { return "test_transport" }
func (l *testTransportListener) Start(_ context.Context, exec transport.QueryExecutor, _ transport.SessionAuthenticator) error {
	l.gotExec = exec
	l.started.Store(true)
	return nil
}
func (l *testTransportListener) Shutdown(_ context.Context) error {
	l.shutdown.Store(true)
	return nil
}

func TestWithListener_LifecycleAndExecutor(t *testing.T) {
	t.Parallel()
	ln := &testTransportListener{}
	srv, err := NewServerWithOptions(Config{Addr: "127.0.0.1:0"}, WithListener(ln))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Start(ctx) }()
	srv.WaitReady()

	if !ln.started.Load() || ln.gotExec == nil {
		t.Fatal("listener was not started with QueryExecutor")
	}
	res, _, err := ln.gotExec.Execute(context.Background(), nil, transport.QueryRequest{
		Text:    "SELECT 1 AS x",
		Dialect: query.DialectSQL,
	})
	if err != nil || res.Len() != 1 {
		t.Fatalf("listener executor query failed: err=%v res=%v", err, res)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("server stop: %v", err)
	}
	if !ln.shutdown.Load() {
		t.Fatal("listener Shutdown was not called")
	}
}
