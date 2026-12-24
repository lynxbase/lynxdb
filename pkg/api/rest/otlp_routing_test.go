package rest

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
	logscollector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func postOTLPReqHeaders(t *testing.T, url, contentType string, headers map[string]string, body []byte) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", contentType)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp.StatusCode, resp.Header, out
}

func otlpStr(v string) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}
}

func otlpKV(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: otlpStr(v)}
}

func TestOTLP_RoutingMixedBatchPrecedenceAndReload(t *testing.T) {
	t.Parallel()
	cfg := config.DefaultConfig()
	cfg.Ingest.OTLP.HTTPListen = "127.0.0.1:0"
	cfg.Ingest.OTLP.GRPCListen = "127.0.0.1:0"
	cfg.Ingest.OTLP.Routing.Rules = []otlpcommon.RoutingRule{
		{Signal: otlpcommon.SignalLogs, AttrKey: "service.namespace", AttrValue: "prod-*", Index: "prod-logs"},
		{Signal: otlpcommon.SignalLogs, AttrKey: "scope.name", AttrValue: "gen_ai.*", Index: "genai-logs"},
	}

	srv, stop := startTestServerWithConfig(t, Config{
		Retention: 24 * time.Hour,
		Ingest:    cfg.Ingest,
	})
	defer stop()

	now := time.Now().UTC().Truncate(time.Second)

	// 1. Mixed OTLP/HTTP batch: 4 ResourceLogs targeting 3 valid indexes
	// ("prod-logs", "web-staging", "main") and 1 invalid index ("../etc").
	mixedReq := &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{
			{
				Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
					otlpKV("service.namespace", "prod-eu"),
					otlpKV("lynx.index", "ignored-by-rule"),
				}},
				ScopeLogs: []*logspb.ScopeLogs{{
					LogRecords: []*logspb.LogRecord{
						{TimeUnixNano: uint64(now.UnixNano()), Body: otlpStr("prod-1")},
						{TimeUnixNano: uint64(now.Add(time.Second).UnixNano()), Body: otlpStr("prod-2")},
					},
				}},
			},
			{
				Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
					otlpKV("lynx.index", "web-staging"),
				}},
				ScopeLogs: []*logspb.ScopeLogs{{
					LogRecords: []*logspb.LogRecord{
						{TimeUnixNano: uint64(now.UnixNano()), Body: otlpStr("staging-1")},
					},
				}},
			},
			{
				Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
					otlpKV("lynx.index", "../etc"),
				}},
				ScopeLogs: []*logspb.ScopeLogs{{
					LogRecords: []*logspb.LogRecord{
						{TimeUnixNano: uint64(now.UnixNano()), Body: otlpStr("bad-1")},
						{TimeUnixNano: uint64(now.UnixNano()), Body: otlpStr("bad-2")},
					},
				}},
			},
			{
				ScopeLogs: []*logspb.ScopeLogs{{
					LogRecords: []*logspb.LogRecord{
						{TimeUnixNano: uint64(now.UnixNano()), Body: otlpStr("default-1")},
					},
				}},
			},
		},
	}
	pbBytes, err := proto.Marshal(mixedReq)
	if err != nil {
		t.Fatal(err)
	}
	code, _, body := postOTLPReqHeaders(t, "http://"+srv.OTLPHTTPAddr()+"/v1/logs", "application/x-protobuf", nil, pbBytes)
	if code != http.StatusOK {
		t.Fatalf("HTTP mixed status = %d: %s", code, body)
	}
	var pbResp logscollector.ExportLogsServiceResponse
	if err := proto.Unmarshal(body, &pbResp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if got := pbResp.GetPartialSuccess().GetRejectedLogRecords(); got != 2 {
		t.Fatalf("rejected = %d, want 2", got)
	}

	// 2. Level 1 header override on HTTP and gRPC.
	hdrReq := &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				otlpKV("service.namespace", "prod-eu"),
				otlpKV("lynx.index", "web-staging"),
			}},
			ScopeLogs: []*logspb.ScopeLogs{{
				Scope:      &commonpb.InstrumentationScope{Name: "gen_ai.chat"},
				LogRecords: []*logspb.LogRecord{{TimeUnixNano: uint64(now.UnixNano()), Body: otlpStr("pinned-http")}},
			}},
		}},
	}
	hdrBytes, _ := proto.Marshal(hdrReq)
	code, _, body = postOTLPReqHeaders(t, "http://"+srv.OTLPHTTPAddr()+"/v1/logs", "application/x-protobuf", map[string]string{"X-Lynx-Index": "pinned"}, hdrBytes)
	if code != http.StatusOK {
		t.Fatalf("HTTP header override status = %d: %s", code, body)
	}

	// Fast-fail malformed header over HTTP.
	code, _, _ = postOTLPReqHeaders(t, "http://"+srv.OTLPHTTPAddr()+"/v1/logs", "application/x-protobuf", map[string]string{"X-Lynx-Index": "BadName"}, []byte("not-protobuf"))
	if code != http.StatusBadRequest {
		t.Fatalf("malformed header HTTP status = %d, want 400", code)
	}

	// gRPC header override + scope.name rule + malformed metadata fast-fail.
	conn, err := grpc.NewClient("passthrough:///"+srv.OTLPGRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	grpcClient := logscollector.NewLogsServiceClient(conn)

	badCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("x-lynx-index", "../escape"))
	if _, err := grpcClient.Export(badCtx, hdrReq); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("malformed metadata gRPC code = %v, want InvalidArgument", status.Code(err))
	}

	pinCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs("x-lynx-index", "pinned"))
	if _, err := grpcClient.Export(pinCtx, hdrReq); err != nil {
		t.Fatalf("gRPC header override: %v", err)
	}

	scopeReq := &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			ScopeLogs: []*logspb.ScopeLogs{{
				Scope:      &commonpb.InstrumentationScope{Name: "gen_ai.openai"},
				LogRecords: []*logspb.LogRecord{{TimeUnixNano: uint64(now.UnixNano()), Body: otlpStr("scope-routed")}},
			}},
		}},
	}
	if _, err := grpcClient.Export(context.Background(), scopeReq); err != nil {
		t.Fatalf("gRPC scope routed: %v", err)
	}

	// 3. Hot reload routing rules without restarting the server.
	srv.cfgMu.RLock()
	updated := *srv.runtimeCfg
	srv.cfgMu.RUnlock()
	updated.Ingest.OTLP.Routing.DefaultLogsIndex = "reloaded-default"
	updated.Ingest.OTLP.Routing.Rules = []otlpcommon.RoutingRule{
		{Signal: otlpcommon.SignalLogs, AttrKey: "service.name", AttrValue: "hot", Index: "reloaded-rule"},
	}
	restartReq, err := srv.ReloadConfig(&updated)
	if err != nil {
		t.Fatalf("ReloadConfig: %v", err)
	}
	if len(restartReq) != 0 {
		t.Fatalf("routing reload should not require restart, got %v", restartReq)
	}

	hotReq := &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{
			{
				Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{otlpKV("service.name", "hot")}},
				ScopeLogs: []*logspb.ScopeLogs{{
					LogRecords: []*logspb.LogRecord{{TimeUnixNano: uint64(now.UnixNano()), Body: otlpStr("after-reload-rule")}},
				}},
			},
			{
				ScopeLogs: []*logspb.ScopeLogs{{
					LogRecords: []*logspb.LogRecord{{TimeUnixNano: uint64(now.UnixNano()), Body: otlpStr("after-reload-default")}},
				}},
			},
		},
	}
	if _, err := grpcClient.Export(context.Background(), hotReq); err != nil {
		t.Fatalf("gRPC after reload: %v", err)
	}

	if err := srv.DB().Sync(); err != nil {
		t.Fatal(err)
	}

	wantCounts := map[string]int{
		"prod-logs":        2,
		"web-staging":      1,
		"main":             1,
		"pinned":           2,
		"genai-logs":       1,
		"reloaded-rule":    1,
		"reloaded-default": 1,
	}
	for idx, want := range wantCounts {
		rows := queryRows(t, srv, "source="+idx)
		if len(rows) != want {
			t.Errorf("source=%s rows = %d, want %d", idx, len(rows), want)
		}
	}

	m := gatherMetrics(t, srv.promMetrics)
	assertCounterVecLabelValue(t, m, "lynxdb_ingest_otlp_records_total", "result", "rejected", 2)
}

func TestOTLP_PerIndexRetentionIsolationInMixedBatch(t *testing.T) {
	t.Parallel()
	cfg := config.DefaultConfig()
	cfg.Ingest.OTLP.HTTPListen = "127.0.0.1:0"
	cfg.Ingest.OTLP.GRPCListen = "127.0.0.1:0"

	srv, stop := startTestServerWithConfig(t, Config{
		Retention: 24 * time.Hour,
		Ingest:    cfg.Ingest,
	})
	defer stop()

	// Create two indexes with distinct retention policies:
	// short_ret keeps 24h; long_ret keeps 30d.
	shortRet := 24 * time.Hour
	longRet := 30 * 24 * time.Hour
	if _, _, err := srv.DB().CreateIndex("short_ret", columnar.Settings{Retention: &shortRet}); err != nil {
		t.Fatalf("CreateIndex short_ret: %v", err)
	}
	if _, _, err := srv.DB().CreateIndex("long_ret", columnar.Settings{Retention: &longRet}); err != nil {
		t.Fatalf("CreateIndex long_ret: %v", err)
	}

	// Records aged 3d fall before short_ret's partition cutoff (24h) but within long_ret (30d).
	threeDaysAgo := time.Now().UTC().Add(-72 * time.Hour).Truncate(time.Second)

	mixedReq := &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{
			{
				Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{otlpKV("lynx.index", "short_ret")}},
				ScopeLogs: []*logspb.ScopeLogs{{
					LogRecords: []*logspb.LogRecord{
						{TimeUnixNano: uint64(threeDaysAgo.UnixNano()), Body: otlpStr("expired-1")},
						{TimeUnixNano: uint64(threeDaysAgo.Add(time.Second).UnixNano()), Body: otlpStr("expired-2")},
					},
				}},
			},
			{
				Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{otlpKV("lynx.index", "long_ret")}},
				ScopeLogs: []*logspb.ScopeLogs{{
					LogRecords: []*logspb.LogRecord{
						{TimeUnixNano: uint64(threeDaysAgo.UnixNano()), Body: otlpStr("valid-1")},
						{TimeUnixNano: uint64(threeDaysAgo.Add(time.Second).UnixNano()), Body: otlpStr("valid-2")},
						{TimeUnixNano: uint64(threeDaysAgo.Add(2 * time.Second).UnixNano()), Body: otlpStr("valid-3")},
					},
				}},
			},
		},
	}

	// Test over OTLP/HTTP.
	pbBytes, err := proto.Marshal(mixedReq)
	if err != nil {
		t.Fatal(err)
	}
	code, _, body := postOTLPReqHeaders(t, "http://"+srv.OTLPHTTPAddr()+"/v1/logs", "application/x-protobuf", nil, pbBytes)
	if code != http.StatusOK {
		t.Fatalf("HTTP status = %d: %s", code, body)
	}
	var httpResp logscollector.ExportLogsServiceResponse
	if err := proto.Unmarshal(body, &httpResp); err != nil {
		t.Fatal(err)
	}
	if got := httpResp.GetPartialSuccess().GetRejectedLogRecords(); got != 2 {
		t.Fatalf("HTTP rejected = %d, want 2", got)
	}

	// Test the same mixed batch over OTLP/gRPC.
	conn, err := grpc.NewClient("passthrough:///"+srv.OTLPGRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	grpcResp, err := logscollector.NewLogsServiceClient(conn).Export(context.Background(), mixedReq)
	if err != nil {
		t.Fatalf("gRPC Export: %v", err)
	}
	if got := grpcResp.GetPartialSuccess().GetRejectedLogRecords(); got != 2 {
		t.Fatalf("gRPC rejected = %d, want 2", got)
	}

	if err := srv.DB().Sync(); err != nil {
		t.Fatal(err)
	}

	if rows := queryRows(t, srv, "source=short_ret"); len(rows) != 0 {
		t.Fatalf("short_ret rows = %d, want 0", len(rows))
	}
	if rows := queryRows(t, srv, "source=long_ret"); len(rows) != 6 {
		t.Fatalf("long_ret rows = %d, want 6 (3 HTTP + 3 gRPC)", len(rows))
	}
}
