package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
	logscollector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func postOTLPReq(t *testing.T, url, contentType string, body []byte) (int, http.Header, []byte) {
	t.Helper()
	resp, err := http.Post(url, contentType, bytes.NewReader(body))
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

func queryRows(t *testing.T, srv *Server, ppl string) []map[string]any {
	t.Helper()
	payload, err := json.Marshal(map[string]any{"q": ppl})
	if err != nil {
		t.Fatal(err)
	}
	statusCode, reply := call(t, http.MethodPost, "http://"+srv.Addr()+"/api/v1/query", string(payload))
	if statusCode != http.StatusOK {
		t.Fatalf("query %q: status %d: %v", ppl, statusCode, reply)
	}
	data, _ := reply["data"].(map[string]any)
	if rawEvents, ok := data["events"].([]any); ok {
		rows := make([]map[string]any, 0, len(rawEvents))
		for _, r := range rawEvents {
			if m, ok := r.(map[string]any); ok {
				rows = append(rows, m)
			}
		}
		return rows
	}
	rawCols, _ := data["columns"].([]any)
	rawRows, _ := data["rows"].([]any)
	rows := make([]map[string]any, 0, len(rawRows))
	for _, r := range rawRows {
		vals, ok := r.([]any)
		if !ok {
			continue
		}
		m := make(map[string]any, len(rawCols))
		for i, c := range rawCols {
			if i < len(vals) {
				if name, ok := c.(string); ok {
					m[name] = vals[i]
				}
			}
		}
		rows = append(rows, m)
	}
	return rows
}

func TestOTLP_BodylessStructuredTypedAndPartialSuccess(t *testing.T) {
	t.Parallel()
	cfg := config.DefaultConfig()
	cfg.Ingest.OTLP.HTTPListen = "127.0.0.1:0"
	cfg.Ingest.OTLP.GRPCListen = "127.0.0.1:0"
	srv, stop := startTestServerWithConfig(t, Config{
		Retention: 24 * time.Hour,
		Ingest:    cfg.Ingest,
	})
	defer stop()

	now := time.Now().UTC().Truncate(time.Second)
	old := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

	// 1. Reproducer from issue #145: bodyless record with attribute, mixed with
	// a vacuous record and a retention-expired record over OTLP/HTTP JSON.
	httpJSON := `{
		"resourceLogs": [{
			"scopeLogs": [{
				"logRecords": [
					{"timeUnixNano": "` + formatNanos(now) + `", "attributes": [{"key": "order.id", "value": {"stringValue": "o-1"}}, {"key": "gen_ai.usage.input_tokens", "value": {"intValue": "1500"}}, {"key": "cost_usd", "value": {"doubleValue": 0.25}}, {"key": "cached", "value": {"boolValue": true}}]},
					{},
					{"timeUnixNano": "` + formatNanos(old) + `", "attributes": [{"key": "order.id", "value": {"stringValue": "expired"}}]}
				]
			}]
		}]
	}`
	code, _, body := postOTLPReq(t, "http://"+srv.OTLPHTTPAddr()+"/v1/logs", "application/json", []byte(httpJSON))
	if code != http.StatusOK {
		t.Fatalf("HTTP JSON status = %d: %s", code, body)
	}
	var jsonResp logscollector.ExportLogsServiceResponse
	if err := protojson.Unmarshal(body, &jsonResp); err != nil {
		t.Fatalf("unmarshal OTLP JSON response %q: %v", body, err)
	}
	if got := jsonResp.GetPartialSuccess().GetRejectedLogRecords(); got != 2 {
		t.Fatalf("HTTP JSON partialSuccess.rejectedLogRecords = %d, want 2 (%s)", got, body)
	}

	// 2. Same check over OTLP/HTTP protobuf: 1 bodyless accepted, 1 expired rejected.
	pbReq := &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{
					{
						TimeUnixNano: uint64(now.Add(time.Second).UnixNano()),
						EventName:    "gen_ai.assistant.message",
						Attributes: []*commonpb.KeyValue{
							{Key: "order.id", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "o-2"}}},
							{Key: "gen_ai.usage.input_tokens", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 2500}}},
							{Key: "cost_usd", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: 0.75}}},
							{Key: "cached", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: false}}},
						},
					},
					{
						TimeUnixNano: uint64(old.UnixNano()),
						Attributes: []*commonpb.KeyValue{
							{Key: "order.id", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "expired-pb"}}},
						},
					},
				},
			}},
		}},
	}
	pbBytes, err := proto.Marshal(pbReq)
	if err != nil {
		t.Fatal(err)
	}
	code, _, body = postOTLPReq(t, "http://"+srv.OTLPHTTPAddr()+"/v1/logs", "application/x-protobuf", pbBytes)
	if code != http.StatusOK {
		t.Fatalf("HTTP protobuf status = %d: %s", code, body)
	}
	var pbResp logscollector.ExportLogsServiceResponse
	if err := proto.Unmarshal(body, &pbResp); err != nil {
		t.Fatalf("unmarshal OTLP protobuf response: %v", err)
	}
	if got := pbResp.GetPartialSuccess().GetRejectedLogRecords(); got != 1 {
		t.Fatalf("HTTP protobuf partialSuccess.rejectedLogRecords = %d, want 1", got)
	}

	// 3. Same check over OTLP/gRPC: 1 bodyless accepted, 1 vacuous + 1 expired rejected -> status OK + PartialSuccess(2).
	conn, err := grpc.NewClient("passthrough:///"+srv.OTLPGRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	grpcResp, err := logscollector.NewLogsServiceClient(conn).Export(context.Background(), &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{
					{
						TimeUnixNano: uint64(now.Add(2 * time.Second).UnixNano()),
						Attributes: []*commonpb.KeyValue{
							{Key: "order.id", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "o-3"}}},
							{Key: "gen_ai.usage.input_tokens", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 500}}},
							{Key: "cost_usd", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: 0.50}}},
						},
					},
					{},
					{
						TimeUnixNano: uint64(old.UnixNano()),
						EventName:    "gen_ai.expired",
					},
				},
			}},
		}},
	})
	if err != nil {
		t.Fatalf("gRPC Export: %v", err)
	}
	if got := grpcResp.GetPartialSuccess().GetRejectedLogRecords(); got != 2 {
		t.Fatalf("gRPC partialSuccess.rejectedLogRecords = %d, want 2", got)
	}

	if err := srv.DB().Sync(); err != nil {
		t.Fatal(err)
	}

	// Verify 0 bytes of _raw column data exist in committed parts for bodyless OTLP logs.
	snap, ok := srv.DB().Snapshot(database.DefaultSource)
	if !ok {
		t.Fatal("missing main snapshot")
	}
	for _, h := range snap.Parts() {
		if _, hasRaw := h.PathID(shred.RawPath); hasRaw {
			snap.Release()
			t.Fatalf("bodyless OTLP records wrote a %q column", shred.RawPath)
		}
	}
	snap.Release()

	// Verify typed numeric filtering & aggregation queries work natively.
	rows := queryRows(t, srv, `source=main | where gen_ai.usage.input_tokens > 1000 | sort _time | fields order.id, gen_ai.usage.input_tokens, cost_usd, cached`)
	if len(rows) != 2 {
		t.Fatalf("filtered rows = %d, want 2: %v", len(rows), rows)
	}
	if rows[0]["order.id"] != "o-1" || rows[1]["order.id"] != "o-2" {
		t.Fatalf("filtered order.ids = %v, %v", rows[0]["order.id"], rows[1]["order.id"])
	}

	agg := queryRows(t, srv, `source=main | stats sum(gen_ai.usage.input_tokens) as total_tokens, avg(cost_usd) as avg_cost, count() as n`)
	if len(agg) != 1 {
		t.Fatalf("agg rows = %v", agg)
	}
	if got := agg[0]["total_tokens"]; got != int64(4500) && got != float64(4500) {
		t.Fatalf("total_tokens = %#v, want 4500", got)
	}
	if got := agg[0]["avg_cost"]; got != 0.5 {
		t.Fatalf("avg_cost = %#v, want 0.5", got)
	}

	// Verify Prometheus metrics include result="rejected".
	m := gatherMetrics(t, srv.promMetrics)
	assertCounterVecLabelValue(t, m, "lynxdb_ingest_otlp_records_total", "result", "accepted", 3)
	assertCounterVecLabelValue(t, m, "lynxdb_ingest_otlp_records_total", "result", "rejected", 5)
	assertCounterVecLabelValue(t, m, "lynxdb_ingest_otlp_records_total", "result", "dropped", 2)
}

func TestOTLP_DifferentialAgainstNativeJSONIngest(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC().Truncate(time.Second)
	ts1 := now
	ts2 := now.Add(time.Second)

	// Run three isolated servers: native POST /api/v1/ingest, OTLP/HTTP (KvlistValue), OTLP/gRPC (KvlistValue).
	start := func() (*Server, func()) {
		cfg := config.DefaultConfig()
		cfg.Ingest.OTLP.HTTPListen = "127.0.0.1:0"
		cfg.Ingest.OTLP.GRPCListen = "127.0.0.1:0"
		return startTestServerWithConfig(t, Config{Ingest: cfg.Ingest})
	}
	srvNative, stopNative := start()
	defer stopNative()
	srvHTTP, stopHTTP := start()
	defer stopHTTP()
	srvGRPC, stopGRPC := start()
	defer stopGRPC()

	// 1. Ingest via POST /api/v1/ingest
	nativeBody := strings.Join([]string{
		`{"_time":"` + ts1.Format(time.RFC3339Nano) + `","msg":"first","gen_ai":{"usage":{"input_tokens":1200,"output_tokens":300},"cost_usd":0.12},"cached":true,"tags":["a","b"]}`,
		`{"_time":"` + ts2.Format(time.RFC3339Nano) + `","msg":"second","gen_ai":{"usage":{"input_tokens":800,"output_tokens":150},"cost_usd":0.08},"cached":false,"tags":["c"]}`,
	}, "\n")
	if status, _, body := send(t, http.MethodPost, "http://"+srvNative.Addr()+"/api/v1/ingest?index=main", "", nativeBody); status != http.StatusOK {
		t.Fatalf("native ingest: %d %s", status, body)
	}

	otlpReq := &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{
					{
						TimeUnixNano: uint64(ts1.UnixNano()),
						Attributes: []*commonpb.KeyValue{
							{Key: "cached", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: true}}},
						},
						Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: []*commonpb.KeyValue{
							{Key: "msg", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "first"}}},
							{Key: "gen_ai", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: []*commonpb.KeyValue{
								{Key: "usage", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: []*commonpb.KeyValue{
									{Key: "input_tokens", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 1200}}},
									{Key: "output_tokens", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 300}}},
								}}}}},
								{Key: "cost_usd", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: 0.12}}},
							}}}}},
							{Key: "tags", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{Values: []*commonpb.AnyValue{
								{Value: &commonpb.AnyValue_StringValue{StringValue: "a"}},
								{Value: &commonpb.AnyValue_StringValue{StringValue: "b"}},
							}}}}},
						}}}},
					},
					{
						TimeUnixNano: uint64(ts2.UnixNano()),
						Attributes: []*commonpb.KeyValue{
							{Key: "cached", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: false}}},
						},
						Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: []*commonpb.KeyValue{
							{Key: "msg", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "second"}}},
							{Key: "gen_ai", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: []*commonpb.KeyValue{
								{Key: "usage", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: []*commonpb.KeyValue{
									{Key: "input_tokens", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 800}}},
									{Key: "output_tokens", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 150}}},
								}}}}},
								{Key: "cost_usd", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: 0.08}}},
							}}}}},
							{Key: "tags", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{Values: []*commonpb.AnyValue{
								{Value: &commonpb.AnyValue_StringValue{StringValue: "c"}},
							}}}}},
						}}}},
					},
				},
			}},
		}},
	}

	// 2. Ingest via OTLP/HTTP (protobuf)
	pbBytes, err := proto.Marshal(otlpReq)
	if err != nil {
		t.Fatal(err)
	}
	if code, _, body := postOTLPReq(t, "http://"+srvHTTP.OTLPHTTPAddr()+"/v1/logs", "application/x-protobuf", pbBytes); code != http.StatusOK {
		t.Fatalf("OTLP/HTTP ingest: %d %s", code, body)
	}

	// 3. Ingest via OTLP/gRPC
	conn, err := grpc.NewClient("passthrough:///"+srvGRPC.OTLPGRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := logscollector.NewLogsServiceClient(conn).Export(context.Background(), otlpReq); err != nil {
		t.Fatalf("OTLP/gRPC ingest: %v", err)
	}

	for _, s := range []*Server{srvNative, srvHTTP, srvGRPC} {
		if err := s.DB().Sync(); err != nil {
			t.Fatal(err)
		}
	}

	queries := []string{
		`source=main | sort _time | fields _time, msg, gen_ai.usage.input_tokens, gen_ai.usage.output_tokens, gen_ai.cost_usd, cached, tags`,
		`source=main | where gen_ai.usage.input_tokens > 1000 | fields msg, gen_ai.usage.input_tokens`,
		`source=main | stats sum(gen_ai.usage.input_tokens) as in_tok, sum(gen_ai.usage.output_tokens) as out_tok, avg(gen_ai.cost_usd) as avg_cost, count() as n`,
	}
	for _, q := range queries {
		wantRows := queryRows(t, srvNative, q)
		if len(wantRows) == 0 {
			t.Fatalf("query %q returned 0 rows on native baseline", q)
		}
		wantJSON, _ := json.Marshal(wantRows)
		gotHTTP, _ := json.Marshal(queryRows(t, srvHTTP, q))
		gotGRPC, _ := json.Marshal(queryRows(t, srvGRPC, q))
		if !bytes.Equal(wantJSON, gotHTTP) {
			t.Errorf("query %q HTTP mismatch:\nwant: %s\ngot:  %s", q, wantJSON, gotHTTP)
		}
		if !bytes.Equal(wantJSON, gotGRPC) {
			t.Errorf("query %q gRPC mismatch:\nwant: %s\ngot:  %s", q, wantJSON, gotGRPC)
		}
	}
}

func TestOTLP_LowSpaceReturns503AndUnavailable(t *testing.T) {
	t.Parallel()
	cfg := config.DefaultConfig()
	cfg.Ingest.OTLP.HTTPListen = "127.0.0.1:0"
	cfg.Ingest.OTLP.GRPCListen = "127.0.0.1:0"
	// Set MinFreeSpace to an impossibly large value so low-space pressure triggers immediately.
	srv, stop := startTestServerWithConfig(t, Config{
		Storage: config.StorageConfig{MinFreeSpace: config.ByteSize(1 << 60)},
		Ingest:  cfg.Ingest,
	})
	defer stop()

	const body = `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"attributes":[{"key":"a","value":{"stringValue":"b"}}]}]}]}]}`
	code, hdr, _ := postOTLPReq(t, "http://"+srv.OTLPHTTPAddr()+"/v1/logs", "application/json", []byte(body))
	if code != http.StatusServiceUnavailable || hdr.Get("Retry-After") != "1" {
		t.Fatalf("HTTP low-space: code=%d Retry-After=%q, want 503 and 1", code, hdr.Get("Retry-After"))
	}

	conn, err := grpc.NewClient("passthrough:///"+srv.OTLPGRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, err = logscollector.NewLogsServiceClient(conn).Export(context.Background(), &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{{
					Attributes: []*commonpb.KeyValue{{Key: "a", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "b"}}}},
				}},
			}},
		}},
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("gRPC low-space: code=%v (%v), want Unavailable", status.Code(err), err)
	}
}

func formatNanos(t time.Time) string {
	return json.Number(bytes.TrimSpace(mustMarshal(t.UnixNano()))).String()
}

func mustMarshal(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}
