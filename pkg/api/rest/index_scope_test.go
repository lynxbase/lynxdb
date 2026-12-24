package rest

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	logscollector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func sendWithHeaders(t *testing.T, method, rawURL string, headers map[string]string, body string) (int, http.Header, string) {
	t.Helper()
	req, err := http.NewRequest(method, rawURL, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, string(out)
}

func seedScopedIndexes(t *testing.T, srv *Server, rootToken string) {
	t.Helper()
	base := "http://" + srv.Addr()
	now := time.Now().UTC().Format(time.RFC3339Nano)
	events := map[string]string{
		"main":    `{"_time":"` + now + `","msg":"main-event","host":"h0","shared":"from-main"}` + "\n",
		"app-1":   `{"_time":"` + now + `","msg":"app1-event","host":"h1","shared":"from-app1","app_only":"yes"}` + "\n",
		"app-2":   `{"_time":"` + now + `","msg":"app2-event","host":"h2","shared":"from-app2"}` + "\n",
		"secrets": `{"_time":"` + now + `","msg":"top-secret","host":"h9","card":"4111-secret","shared":"from-secrets"}` + "\n",
	}
	for idx, payload := range events {
		code, _, body := sendWithHeaders(t, "POST", base+"/api/v1/ingest?index="+idx, map[string]string{
			"Authorization": "Bearer " + rootToken,
			"Content-Type":  "application/x-ndjson",
		}, payload)
		if code != http.StatusOK {
			t.Fatalf("seed %s: status=%d body=%s", idx, code, body)
		}
	}
	srv.syncForRead()
}

func TestIndexScope_QueryAndSubsearchMatrix(t *testing.T) {
	t.Parallel()
	srv, ks, rootToken, cleanup := startAuthServer(t)
	defer cleanup()
	seedScopedIndexes(t, srv, rootToken)

	appKey, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{
		Name:    "app-reader",
		Scope:   auth.ScopeQuery,
		Indexes: auth.IndexAccess{Read: []string{"app-*"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	noneKey, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{
		Name:    "empty-reader",
		Scope:   auth.ScopeQuery,
		Indexes: auth.IndexAccess{Read: []string{"nonexistent-*"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	base := "http://" + srv.Addr()
	authHeader := "Bearer " + appKey.Token

	forbiddenQueries := []struct {
		name  string
		query string
		index string
	}{
		{"direct secrets", "source=secrets", "secrets"},
		{"direct main", "source=main", "main"},
		{"append subsearch", "source=app-1 | append [search source=secrets]", "secrets"},
		{"join subsearch", "source=app-1 | join host [search source=secrets]", "secrets"},
		{"lookup subsearch", "source=app-1 | lookup secrets host replace card", "secrets"},
		{"union", "union [search source=app-1] [search source=secrets]", "secrets"},
		{"multisearch", "multisearch [search source=app-1] [search source=secrets]", "secrets"},
		{"describe secrets", "describe secrets", "secrets"},
	}

	for _, tc := range forbiddenQueries {
		t.Run("query/"+tc.name, func(t *testing.T) {
			payload, _ := json.Marshal(map[string]any{"q": tc.query})
			code, _, body := send(t, "POST", base+"/api/v1/query", authHeader, string(payload))
			if code != http.StatusForbidden {
				t.Fatalf("POST /query (%s): status=%d, want 403; body=%s", tc.query, code, body)
			}
			if !strings.Contains(body, "FORBIDDEN") || !strings.Contains(body, "this key may not read the index "+tc.index) {
				t.Fatalf("unexpected error envelope: %s", body)
			}

			// Explain must also return 403 FORBIDDEN.
			expURL := base + "/api/v1/query/explain?q=" + url.QueryEscape(tc.query)
			code, _, body = send(t, "GET", expURL, authHeader, "")
			if code != http.StatusForbidden {
				t.Fatalf("GET /query/explain (%s): status=%d, want 403; body=%s", tc.query, code, body)
			}

			// Stream must also return 403 FORBIDDEN.
			code, _, body = send(t, "POST", base+"/api/v1/query/stream", authHeader, string(payload))
			if code != http.StatusForbidden {
				t.Fatalf("POST /query/stream (%s): status=%d, want 403; body=%s", tc.query, code, body)
			}
		})
	}

	// Allowed direct query works.
	code, _, body := send(t, "POST", base+"/api/v1/query", authHeader, `{"q":"source=app-1"}`)
	if code != http.StatusOK || !strings.Contains(body, "app1-event") {
		t.Fatalf("allowed query: status=%d body=%s", code, body)
	}

	// Wildcard source=* expands strictly to app-* (never secrets or main).
	code, _, body = send(t, "POST", base+"/api/v1/query", authHeader, `{"q":"source=*"}`)
	if code != http.StatusOK {
		t.Fatalf("wildcard query: status=%d body=%s", code, body)
	}
	if !strings.Contains(body, "app1-event") || !strings.Contains(body, "app2-event") {
		t.Fatalf("wildcard query missing app-* rows: %s", body)
	}
	if strings.Contains(body, "top-secret") || strings.Contains(body, "main-event") {
		t.Fatalf("wildcard query leaked disallowed rows: %s", body)
	}

	// Wildcard source=* with empty intersection returns 0 rows cleanly.
	code, _, body = send(t, "POST", base+"/api/v1/query", "Bearer "+noneKey.Token, `{"q":"source=*"}`)
	if code != http.StatusOK || !strings.Contains(body, `"total":0`) {
		t.Fatalf("empty intersection wildcard: status=%d body=%s", code, body)
	}

	// Explain total_sources_available must not leak total disallowed index count.
	code, _, body = send(t, "GET", base+"/api/v1/query/explain?q="+url.QueryEscape("source=*"), authHeader, "")
	if code != http.StatusOK {
		t.Fatalf("explain source=*: status=%d body=%s", code, body)
	}
	if !strings.Contains(body, `"total_sources_available":2`) {
		t.Fatalf("explain leaked disallowed source count: %s", body)
	}
}

func TestIndexScope_MetadataAndJobIsolation(t *testing.T) {
	t.Parallel()
	srv, ks, rootToken, cleanup := startAuthServer(t)
	defer cleanup()
	seedScopedIndexes(t, srv, rootToken)

	appKey, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{
		Name:    "app-reader",
		Scope:   auth.ScopeQuery,
		Indexes: auth.IndexAccess{Read: []string{"app-*"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	otherQueryKey, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{
		Name:  "other-reader",
		Scope: auth.ScopeQuery,
	})
	if err != nil {
		t.Fatal(err)
	}

	base := "http://" + srv.Addr()
	appAuth := "Bearer " + appKey.Token

	// GET /api/v1/indexes filters out secrets and main.
	code, _, body := send(t, "GET", base+"/api/v1/indexes", appAuth, "")
	if code != http.StatusOK || strings.Contains(body, "secrets") || strings.Contains(body, `"main"`) || !strings.Contains(body, "app-1") {
		t.Fatalf("GET /indexes leaked or missed: status=%d body=%s", code, body)
	}

	// Concrete disallowed index metadata endpoints return 403.
	for _, path := range []string{
		"/api/v1/indexes/secrets",
		"/api/v1/indexes/secrets/columns",
		"/api/v1/indexes/secrets/partitions",
		"/api/v1/fields?index=secrets",
		"/api/v1/fields/card/values?index=secrets",
		"/api/v1/histogram?index=secrets",
	} {
		code, _, body := send(t, "GET", base+path, appAuth, "")
		if code != http.StatusForbidden {
			t.Errorf("GET %s: status=%d, want 403; body=%s", path, code, body)
		}
	}

	// GET /api/v1/fields must not reveal secrets' card field or secrets index.
	code, _, body = send(t, "GET", base+"/api/v1/fields", appAuth, "")
	if code != http.StatusOK || strings.Contains(body, "card") || strings.Contains(body, "secrets") || !strings.Contains(body, "app_only") {
		t.Fatalf("GET /fields leaked secrets: status=%d body=%s", code, body)
	}

	// GET /api/v1/fields/card/values must not leak secrets' values.
	code, _, body = send(t, "GET", base+"/api/v1/fields/card/values", appAuth, "")
	if code != http.StatusOK || strings.Contains(body, "4111-secret") {
		t.Fatalf("GET /fields/card/values leaked secrets: status=%d body=%s", code, body)
	}

	// GET /api/v1/fields/shared/values must only contain app-* values.
	code, _, body = send(t, "GET", base+"/api/v1/fields/shared/values", appAuth, "")
	if code != http.StatusOK || strings.Contains(body, "from-secrets") || strings.Contains(body, "from-main") || !strings.Contains(body, "from-app1") {
		t.Fatalf("GET /fields/shared/values leaked: status=%d body=%s", code, body)
	}

	// GET /api/v1/histogram counts only app-* events (2 events, not 4).
	code, _, body = send(t, "GET", base+"/api/v1/histogram?from=-1h&to=now", appAuth, "")
	if code != http.StatusOK || !strings.Contains(body, `"total":2`) {
		t.Fatalf("GET /histogram: status=%d body=%s", code, body)
	}

	// GET /api/v1/stats and /api/v1/status exclude secrets.
	code, _, body = send(t, "GET", base+"/api/v1/stats", appAuth, "")
	if code != http.StatusOK || strings.Contains(body, "secrets") || !strings.Contains(body, `"index_count":2`) || !strings.Contains(body, `"total_events":2`) {
		t.Fatalf("GET /stats leaked: status=%d body=%s", code, body)
	}
	code, _, body = send(t, "GET", base+"/api/v1/status", appAuth, "")
	if code != http.StatusOK || !strings.Contains(body, `"total":2`) {
		t.Fatalf("GET /status leaked: status=%d body=%s", code, body)
	}

	// Job isolation: otherQueryKey submits a job reading secrets; appKey must not list, read, or cancel it.
	code, _, body = send(t, "POST", base+"/api/v1/query", "Bearer "+otherQueryKey.Token, `{"q":"source=secrets","wait":0}`)
	if code != http.StatusAccepted {
		t.Fatalf("submit job: status=%d body=%s", code, body)
	}
	var jobResp struct {
		Data struct {
			JobID string `json:"job_id"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &jobResp); err != nil || jobResp.Data.JobID == "" {
		t.Fatalf("parse job id: %v body=%s", err, body)
	}
	secretJobID := jobResp.Data.JobID

	// Owner can read its own job.
	code, _, body = send(t, "GET", base+"/api/v1/query/jobs/"+secretJobID, "Bearer "+otherQueryKey.Token, "")
	if code != http.StatusOK {
		t.Fatalf("owner GET job: status=%d body=%s", code, body)
	}
	// Root key can see all jobs.
	code, _, body = send(t, "GET", base+"/api/v1/query/jobs", "Bearer "+rootToken, "")
	if code != http.StatusOK || !strings.Contains(body, secretJobID) {
		t.Fatalf("root GET /jobs missing job: status=%d body=%s", code, body)
	}
	code, _, body = send(t, "GET", base+"/api/v1/query/jobs/"+secretJobID, "Bearer "+rootToken, "")
	if code != http.StatusOK {
		t.Fatalf("root GET job: status=%d body=%s", code, body)
	}
	// Another query key cannot list, read, or cancel it.
	code, _, body = send(t, "GET", base+"/api/v1/query/jobs", appAuth, "")
	if code != http.StatusOK || strings.Contains(body, secretJobID) || strings.Contains(body, "source=secrets") {
		t.Fatalf("appKey GET /jobs leaked other key's job: status=%d body=%s", code, body)
	}
	code, _, body = send(t, "GET", base+"/api/v1/query/jobs/"+secretJobID, appAuth, "")
	if code != http.StatusForbidden {
		t.Fatalf("appKey GET /jobs/{id}: status=%d, want 403; body=%s", code, body)
	}
	code, _, body = send(t, "DELETE", base+"/api/v1/query/jobs/"+secretJobID, appAuth, "")
	if code != http.StatusForbidden {
		t.Fatalf("appKey DELETE /jobs/{id}: status=%d, want 403; body=%s", code, body)
	}
}

func TestIndexScope_IngestProtocolMatrixAndNoPrematureDirs(t *testing.T) {
	t.Parallel()
	ingestCfg := config.DefaultConfig().Ingest
	ingestCfg.OTLP.HTTPListen = "127.0.0.1:0"
	ingestCfg.OTLP.GRPCListen = "127.0.0.1:0"
	dataDir := t.TempDir()
	srv, ks, rootToken, cleanup := startAuthServerWithConfig(t, Config{
		DataDir: dataDir,
		Ingest:  ingestCfg,
	})
	defer cleanup()

	appIngest, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{
		Name:    "app-writer",
		Scope:   auth.ScopeIngest,
		Indexes: auth.IndexAccess{Write: []string{"app-*"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	base := "http://" + srv.Addr()
	indexesRoot := filepath.Join(dataDir, "indexes")
	assertNoIndexDir := func(name string) {
		t.Helper()
		if _, err := os.Stat(filepath.Join(indexesRoot, name)); !os.IsNotExist(err) {
			t.Fatalf("disallowed/invalid index directory %q was created on disk!", name)
		}
	}

	// 1. REST /api/v1/ingest unauthorized index -> 403, 0 dirs.
	code, _, body := sendWithHeaders(t, "POST", base+"/api/v1/ingest", map[string]string{
		"Authorization": "Bearer " + appIngest.Token,
		"X-Index":       "secrets",
	}, `{"msg":"nope"}`+"\n")
	if code != http.StatusForbidden || !strings.Contains(body, "FORBIDDEN") {
		t.Fatalf("REST ingest unauthorized: status=%d body=%s", code, body)
	}
	assertNoIndexDir("secrets")

	// 2. REST /api/v1/ingest with invalid JSON and X-Index -> 400, 0 dirs created.
	code, _, body = sendWithHeaders(t, "POST", base+"/api/v1/ingest", map[string]string{
		"Authorization": "Bearer " + rootToken,
		"X-Index":       "made-by-bad-request",
	}, "not-json-at-all\n")
	if code != http.StatusBadRequest {
		t.Fatalf("REST ingest bad JSON: status=%d body=%s", code, body)
	}
	assertNoIndexDir("made-by-bad-request")

	// 3. REST /api/v1/ingest/raw unauthorized -> 403, 0 dirs.
	code, _, body = sendWithHeaders(t, "POST", base+"/api/v1/ingest/raw", map[string]string{
		"Authorization": "Bearer " + appIngest.Token,
		"X-Index":       "secrets-raw",
	}, "raw line\n")
	if code != http.StatusForbidden {
		t.Fatalf("REST raw ingest unauthorized: status=%d body=%s", code, body)
	}
	assertNoIndexDir("secrets-raw")

	// 4. ES /_bulk all disallowed -> 403 security_exception, 0 dirs.
	esBad := "{\"index\":{\"_index\":\"secrets-es\"}}\n{\"msg\":\"no\"}\n"
	code, _, body = sendWithHeaders(t, "POST", base+"/_bulk", map[string]string{
		"Authorization": "Bearer " + appIngest.Token,
		"Content-Type":  "application/x-ndjson",
	}, esBad)
	if code != http.StatusForbidden || !strings.Contains(body, "security_exception") {
		t.Fatalf("ES _bulk disallowed: status=%d body=%s", code, body)
	}
	assertNoIndexDir("secrets-es")

	// 5. ES /_bulk mixed -> 200 with allowed created, disallowed 403 security_exception, 0 disallowed dirs.
	esMixed := "{\"index\":{\"_index\":\"app-es\"}}\n{\"msg\":\"ok\"}\n{\"index\":{\"_index\":\"secrets-mixed\"}}\n{\"msg\":\"no\"}\n"
	code, _, body = sendWithHeaders(t, "POST", base+"/_bulk", map[string]string{
		"Authorization": "Bearer " + appIngest.Token,
		"Content-Type":  "application/x-ndjson",
	}, esMixed)
	if code != http.StatusOK || !strings.Contains(body, `"errors":true`) || !strings.Contains(body, `"security_exception"`) {
		t.Fatalf("ES _bulk mixed: status=%d body=%s", code, body)
	}
	assertNoIndexDir("secrets-mixed")

	// 6. ES /{index}/_doc disallowed -> 403 security_exception, 0 dirs.
	code, _, body = sendWithHeaders(t, "POST", base+"/secrets-doc/_doc", map[string]string{
		"Authorization": "Bearer " + appIngest.Token,
		"Content-Type":  "application/json",
	}, `{"msg":"no"}`)
	if code != http.StatusForbidden || !strings.Contains(body, "security_exception") {
		t.Fatalf("ES _doc disallowed: status=%d body=%s", code, body)
	}
	assertNoIndexDir("secrets-doc")

	// 7. Splunk HEC event & raw with app-* key (cannot write main) -> 403 code 7, 0 dirs.
	code, _, body = send(t, "POST", base+"/services/collector/event", "Splunk "+appIngest.Token, `{"event":"nope"}`)
	if code != http.StatusForbidden || !strings.Contains(body, `"code":7`) {
		t.Fatalf("Splunk HEC event disallowed: status=%d body=%s", code, body)
	}
	code, _, body = send(t, "POST", base+"/services/collector/raw", "Splunk "+appIngest.Token, "raw nope")
	if code != http.StatusForbidden || !strings.Contains(body, `"code":7`) {
		t.Fatalf("Splunk HEC raw disallowed: status=%d body=%s", code, body)
	}
	assertNoIndexDir("main")

	// 8. OTLP/HTTP disallowed header AND default index -> 403, 0 dirs.
	otlpLogs := `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"body":{"stringValue":"nope"}}]}]}]}`
	code, _, body = sendWithHeaders(t, "POST", "http://"+srv.OTLPHTTPAddr()+"/v1/logs", map[string]string{
		"Authorization": "Bearer " + appIngest.Token,
		"Content-Type":  "application/json",
		"X-Lynx-Index":  "secrets-otlp",
	}, otlpLogs)
	if code != http.StatusForbidden {
		t.Fatalf("OTLP/HTTP header disallowed: status=%d body=%s", code, body)
	}
	assertNoIndexDir("secrets-otlp")

	code, _, body = sendWithHeaders(t, "POST", "http://"+srv.OTLPHTTPAddr()+"/v1/logs", map[string]string{
		"Authorization": "Bearer " + appIngest.Token,
		"Content-Type":  "application/json",
	}, otlpLogs)
	if code != http.StatusForbidden {
		t.Fatalf("OTLP/HTTP default index disallowed: status=%d body=%s", code, body)
	}
	assertNoIndexDir("main")

	// OTLP/HTTP allowed header -> 200.
	code, _, body = sendWithHeaders(t, "POST", "http://"+srv.OTLPHTTPAddr()+"/v1/logs", map[string]string{
		"Authorization": "Bearer " + appIngest.Token,
		"Content-Type":  "application/json",
		"X-Lynx-Index":  "app-otlp",
	}, otlpLogs)
	if code != http.StatusOK {
		t.Fatalf("OTLP/HTTP allowed: status=%d body=%s", code, body)
	}

	// 9. OTLP/gRPC disallowed metadata AND default -> PermissionDenied, 0 dirs.
	conn, err := grpc.NewClient("passthrough:///"+srv.OTLPGRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	grpcClient := logscollector.NewLogsServiceClient(conn)
	grpcReq := &logscollector.ExportLogsServiceRequest{ResourceLogs: []*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{
			Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "grpc-log"}},
		}}}},
	}}}
	ctxDenied := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+appIngest.Token, "x-lynx-index", "secrets-grpc")
	if _, err := grpcClient.Export(ctxDenied, grpcReq, grpc.WaitForReady(true)); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("OTLP/gRPC header disallowed: code=%v err=%v", status.Code(err), err)
	}
	assertNoIndexDir("secrets-grpc")

	ctxDefaultDenied := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+appIngest.Token)
	if _, err := grpcClient.Export(ctxDefaultDenied, grpcReq, grpc.WaitForReady(true)); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("OTLP/gRPC default index disallowed: code=%v err=%v", status.Code(err), err)
	}
	assertNoIndexDir("main")

	// 10. System.* write blocked even for unrestricted root key.
	code, _, body = sendWithHeaders(t, "POST", base+"/api/v1/ingest", map[string]string{
		"Authorization": "Bearer " + rootToken,
		"X-Index":       "system.query_log",
	}, `{"msg":"forge"}`+"\n")
	if code != http.StatusForbidden {
		t.Fatalf("root write to system.query_log: status=%d body=%s", code, body)
	}
	assertNoIndexDir("system.query_log")
}

func TestIndexScope_StrictKeyCreationAndAdminDDL(t *testing.T) {
	t.Parallel()
	srv, ks, rootToken, cleanup := startAuthServer(t)
	defer cleanup()

	base := "http://" + srv.Addr()
	rootAuth := "Bearer " + rootToken

	// Unknown JSON field on POST /api/v1/auth/keys returns 400 VALIDATION_ERROR.
	code, _, body := send(t, "POST", base+"/api/v1/auth/keys", rootAuth, `{"name":"typo","scope":"query","index_allowlist":["web"]}`)
	if code != http.StatusBadRequest || !strings.Contains(body, "VALIDATION_ERROR") {
		t.Fatalf("unknown field key creation: status=%d body=%s", code, body)
	}

	// Explicit write_indexes targeting system.* rejected with 400 VALIDATION_ERROR.
	code, _, body = send(t, "POST", base+"/api/v1/auth/keys", rootAuth, `{"name":"syswriter","scope":"ingest","write_indexes":["system.query_log"]}`)
	if code != http.StatusBadRequest || !strings.Contains(body, "VALIDATION_ERROR") {
		t.Fatalf("system.* write_indexes creation: status=%d body=%s", code, body)
	}

	// Shorthand "indexes" sets read for query scope.
	code, _, body = send(t, "POST", base+"/api/v1/auth/keys", rootAuth, `{"name":"qkey","scope":"query","indexes":["app-*"]}`)
	if code != http.StatusCreated || !strings.Contains(body, `"read":["app-*"]`) {
		t.Fatalf("create query key with indexes: status=%d body=%s", code, body)
	}

	// Admin key restricted to app-* cannot mutate secrets; root cannot mutate system.*.
	scopedAdmin, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{
		Name:    "app-admin",
		Scope:   auth.ScopeAdmin,
		Indexes: auth.IndexAccess{Read: []string{"app-*"}, Write: []string{"app-*"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, path, body string
	}{
		{"PUT", "/api/v1/indexes/secrets", `{}`},
		{"PATCH", "/api/v1/indexes/secrets", `{"retention":"7d"}`},
		{"DELETE", "/api/v1/indexes/secrets", ""},
		{"POST", "/api/v1/indexes/secrets/compact", ""},
		{"DELETE", "/api/v1/indexes/secrets/partitions/2026-10-01", ""},
		{"POST", "/api/v1/indexes/secrets/partitions/2026-10-01/detach", `{"to":"/tmp/x"}`},
		{"POST", "/api/v1/indexes/secrets/partitions/attach", `{"from":"/tmp/x"}`},
	} {
		code, _, body := send(t, tc.method, base+tc.path, "Bearer "+scopedAdmin.Token, tc.body)
		if code != http.StatusForbidden {
			t.Errorf("scoped admin %s %s: status=%d, want 403; body=%s", tc.method, tc.path, code, body)
		}
	}

	// Even root key cannot PUT/PATCH/DELETE system.* indexes.
	for _, tc := range []struct {
		method, path, body string
	}{
		{"PUT", "/api/v1/indexes/system.settings", `{}`},
		{"PATCH", "/api/v1/indexes/system.settings", `{"retention":"7d"}`},
		{"DELETE", "/api/v1/indexes/system.settings", ""},
	} {
		code, _, body := send(t, tc.method, base+tc.path, rootAuth, tc.body)
		if code != http.StatusForbidden {
			t.Errorf("root %s %s: status=%d, want 403; body=%s", tc.method, tc.path, code, body)
		}
	}
}

type stubAuthenticator struct {
	mu      sync.Mutex
	schemes []string
}

func (a *stubAuthenticator) Authenticate(_ context.Context, creds auth.Credentials) (*auth.Principal, error) {
	a.mu.Lock()
	a.schemes = append(a.schemes, creds.Scheme)
	a.mu.Unlock()
	if creds.Secret != "custom-token" {
		return nil, errors.New("bad custom token")
	}
	return &auth.Principal{
		ID:       "oidc_user_1",
		TenantID: "tenant_a",
		Subject:  "alice@example.com",
		Scopes:   []auth.Scope{auth.ScopeFull},
		Indexes:  auth.IndexAccess{Read: []string{"main", "app-*"}, Write: []string{"main", "app-*"}},
	}, nil
}

type stubPolicyResolver struct {
	mu    sync.Mutex
	calls int
}

func (r *stubPolicyResolver) ResolvePolicy(_ context.Context, _ *auth.Principal, _ *http.Request) (query.Policy, error) {
	r.mu.Lock()
	r.calls++
	r.mu.Unlock()
	var p query.Policy
	return p.Narrow(`env="prod"`, nil)
}

type stubQuotaEnforcer struct {
	mu          sync.Mutex
	queryCalls  int
	ingestCalls int
}

func (q *stubQuotaEnforcer) AdmitQuery(_ context.Context, _ *auth.Principal) (auth.TenantQuota, func(), error) {
	q.mu.Lock()
	q.queryCalls++
	q.mu.Unlock()
	return auth.TenantQuota{MaxQueryMemoryBytes: 64 << 20}, func() {}, nil
}

func (q *stubQuotaEnforcer) AdmitIngest(_ context.Context, _ *auth.Principal, _ string, _ int64) error {
	q.mu.Lock()
	q.ingestCalls++
	q.mu.Unlock()
	return nil
}

func (q *stubQuotaEnforcer) ChargeScanBytes(_ context.Context, _ *auth.Principal, _, _ int64) error {
	return nil
}

type stubAuditSink struct {
	mu     sync.Mutex
	events []auth.AuditEvent
}

func (s *stubAuditSink) Emit(_ context.Context, ev auth.AuditEvent) {
	s.mu.Lock()
	s.events = append(s.events, ev)
	s.mu.Unlock()
}

func TestCustomProviders_AllTransports(t *testing.T) {
	t.Parallel()

	authN := &stubAuthenticator{}
	pol := &stubPolicyResolver{}
	quota := &stubQuotaEnforcer{}
	audit := &stubAuditSink{}

	ingestCfg := config.DefaultConfig().Ingest
	ingestCfg.OTLP.HTTPListen = "127.0.0.1:0"
	ingestCfg.OTLP.GRPCListen = "127.0.0.1:0"

	srv, err := NewServerWithOptions(Config{
		Addr:    "127.0.0.1:0",
		DataDir: t.TempDir(),
		Ingest:  ingestCfg,
	},
		WithAuthenticator(authN),
		WithPolicyResolver(pol),
		WithQuotaEnforcer(quota),
		WithAuditSink(audit),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Start(ctx) }()
	srv.WaitReady()
	defer func() {
		cancel()
		<-errCh
	}()

	base := "http://" + srv.Addr()

	// 1. REST ingest (prod + dev rows; PolicyResolver will restrict query to env="prod").
	code, _, body := sendWithHeaders(t, "POST", base+"/api/v1/ingest?index=app-1", map[string]string{
		"Authorization": "Bearer custom-token",
	}, "{\"env\":\"prod\",\"msg\":\"visible\"}\n{\"env\":\"dev\",\"msg\":\"hidden\"}\n")
	if code != http.StatusOK {
		t.Fatalf("REST ingest: status=%d body=%s", code, body)
	}
	srv.syncForRead()

	// 2. REST query enforces PolicyResolver (sees only env=prod) and calls QuotaEnforcer.
	code, _, body = send(t, "POST", base+"/api/v1/query", "Bearer custom-token", `{"q":"source=app-1"}`)
	if code != http.StatusOK || !strings.Contains(body, "visible") || strings.Contains(body, "hidden") {
		t.Fatalf("REST query with PolicyResolver: status=%d body=%s", code, body)
	}

	// 3. ES _bulk invokes Authenticator + QuotaEnforcer + AuditSink.
	code, _, body = sendWithHeaders(t, "POST", base+"/_bulk", map[string]string{
		"Authorization": "Bearer custom-token",
		"Content-Type":  "application/x-ndjson",
	}, "{\"index\":{\"_index\":\"app-1\"}}\n{\"env\":\"prod\",\"msg\":\"es\"}\n")
	if code != http.StatusOK {
		t.Fatalf("ES _bulk: status=%d body=%s", code, body)
	}

	// 4. Splunk HEC invokes Authenticator + QuotaEnforcer + AuditSink.
	code, _, body = send(t, "POST", base+"/services/collector/event", "Splunk custom-token", `{"event":"hec"}`)
	if code != http.StatusOK {
		t.Fatalf("Splunk HEC: status=%d body=%s", code, body)
	}

	// 5. OTLP HTTP & gRPC invoke Authenticator + QuotaEnforcer + AuditSink.
	otlpLogs := `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"body":{"stringValue":"otlp"}}]}]}]}`
	code, _, body = sendWithHeaders(t, "POST", "http://"+srv.OTLPHTTPAddr()+"/v1/logs", map[string]string{
		"Authorization": "Bearer custom-token",
		"Content-Type":  "application/json",
		"X-Lynx-Index":  "app-1",
	}, otlpLogs)
	if code != http.StatusOK {
		t.Fatalf("OTLP HTTP: status=%d body=%s", code, body)
	}

	conn, err := grpc.NewClient("passthrough:///"+srv.OTLPGRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	grpcClient := logscollector.NewLogsServiceClient(conn)
	grpcCtx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer custom-token", "x-lynx-index", "app-1")
	if _, err := grpcClient.Export(grpcCtx, &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{
				Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "grpc"}},
			}}}},
		}},
	}, grpc.WaitForReady(true)); err != nil {
		t.Fatalf("OTLP gRPC: %v", err)
	}

	// Verify all custom providers were invoked.
	authN.mu.Lock()
	schemesCount := len(authN.schemes)
	authN.mu.Unlock()
	if schemesCount < 6 {
		t.Fatalf("expected >= 6 Authenticator calls across transports, got %d", schemesCount)
	}
	pol.mu.Lock()
	polCalls := pol.calls
	pol.mu.Unlock()
	if polCalls < 1 {
		t.Fatalf("expected PolicyResolver to be called, got %d", polCalls)
	}
	quota.mu.Lock()
	qCalls, iCalls := quota.queryCalls, quota.ingestCalls
	quota.mu.Unlock()
	if qCalls < 1 || iCalls < 5 {
		t.Fatalf("expected QuotaEnforcer calls (query>=1, ingest>=5), got query=%d ingest=%d", qCalls, iCalls)
	}
	audit.mu.Lock()
	evCount := len(audit.events)
	audit.mu.Unlock()
	if evCount < 5 {
		t.Fatalf("expected >= 5 AuditSink events, got %d", evCount)
	}
}
