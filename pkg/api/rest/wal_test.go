package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestIngestDurabilityHeadersAndWALSeq(t *testing.T) {
	ingestCfg := config.DefaultConfig().Ingest
	ingestCfg.WAL.CommitInterval = config.Duration(2 * time.Millisecond)
	srv, err := NewServer(Config{
		Addr:    "127.0.0.1:0",
		DataDir: t.TempDir(),
		Storage: config.DefaultConfig().Storage,
		Query:   config.DefaultConfig().Query,
		Ingest:  ingestCfg,
		HTTP:    config.DefaultConfig().HTTP,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.closeDB()

	// 1. Default memory mode returns no wal_seq.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest?index=mem_idx", strings.NewReader(`{"msg":"mem"}`+"\n"))
	rec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("memory status=%d body=%s", rec.Code, rec.Body.String())
	}
	var body struct {
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if _, hasSeq := body.Data["wal_seq"]; hasSeq {
		t.Fatalf("memory mode should not emit wal_seq: %v", body.Data)
	}

	// 2. ?durability=local_wal returns wal_seq > 0.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/ingest?index=wal_idx&durability=local_wal", strings.NewReader(`{"msg":"q"}`+"\n"))
	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("query param local_wal status=%d body=%s", rec.Code, rec.Body.String())
	}
	body.Data = nil
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if seq, _ := body.Data["wal_seq"].(float64); seq < 1 {
		t.Fatalf("expected wal_seq >= 1, got %v", body.Data)
	}

	// 3. X-LynxDB-Durability header works on /api/v1/ingest/raw.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/ingest/raw?index=raw_idx", strings.NewReader("hello durable raw\n"))
	req.Header.Set("X-LynxDB-Durability", "local_wal")
	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("raw header local_wal status=%d body=%s", rec.Code, rec.Body.String())
	}
	body.Data = nil
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if seq, _ := body.Data["wal_seq"].(float64); seq < 2 {
		t.Fatalf("expected monotonic wal_seq >= 2, got %v", body.Data)
	}

	// 4. X-Ack: stored maps to local_wal.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/ingest?index=ack_idx", strings.NewReader(`{"msg":"ack"}`+"\n"))
	req.Header.Set("X-Ack", "stored")
	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("X-Ack stored status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 5. Invalid durability returns 400.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/ingest?durability=invalid", strings.NewReader(`{"msg":"bad"}`+"\n"))
	rec = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid durability status=%d want 400", rec.Code)
	}

	// 6. Prometheus exposes WAL metrics.
	mReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	mRec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(mRec, mReq)
	metricsBody := mRec.Body.String()
	for _, metric := range []string{
		"lynxdb_wal_commit_duration_seconds",
		"lynxdb_wal_commit_records",
		"lynxdb_wal_bytes_written_total",
		"lynxdb_wal_raw_bytes_total",
	} {
		if !strings.Contains(metricsBody, metric) {
			t.Fatalf("missing Prometheus metric %s", metric)
		}
	}
}

func TestESBulkAndSplunkHECSkipColumnarSyncWhenWALActive(t *testing.T) {
	ingestCfg := config.DefaultConfig().Ingest
	ingestCfg.Durability = "local_wal"
	ingestCfg.WAL.CommitInterval = config.Duration(2 * time.Millisecond)

	storageCfg := config.DefaultConfig().Storage
	storageCfg.FlushInterval = config.Duration(time.Hour) // prevent background flush during test

	srv, err := NewServer(Config{
		Addr:    "127.0.0.1:0",
		DataDir: t.TempDir(),
		Storage: storageCfg,
		Query:   config.DefaultConfig().Query,
		Ingest:  ingestCfg,
		HTTP:    config.DefaultConfig().HTTP,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.closeDB()

	// Send 15 sequential ES _bulk requests: with WAL active, zero Tier-0 .part flushes occur.
	for i := range 15 {
		payload := `{"index":{"_index":"es_wal"}}` + "\n" + `{"msg":"bulk","n":` + string(rune('0'+i%10)) + `}` + "\n"
		req := httptest.NewRequest(http.MethodPost, "/_bulk", strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/x-ndjson")
		rec := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("bulk %d status=%d body=%s", i, rec.Code, rec.Body.String())
		}
	}
	st, ok := srv.db.Index("es_wal")
	if !ok || st.Rows != 15 {
		t.Fatalf("es_wal stats: ok=%v rows=%d want 15", ok, st.Rows)
	}
	if st.Parts != 0 {
		t.Fatalf("es_wal expected 0 forced .part flushes with local_wal active, got %d parts", st.Parts)
	}

	// Send 10 Splunk HEC requests with X-Splunk-Request-Channel: acks succeed with 0 forced .part flushes.
	// Note: Splunk HEC routes all events into the "main" index.
	var ackIDs []int
	for i := range 10 {
		req := httptest.NewRequest(http.MethodPost, "/services/collector/event",
			strings.NewReader(`{"index":"hec_wal","event":"hello hec"}`+"\n"))
		req.Header.Set("X-Splunk-Request-Channel", "chan-1")
		rec := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("hec %d status=%d body=%s", i, rec.Code, rec.Body.String())
		}
		var hecResp struct {
			AckID int `json:"ackId"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &hecResp); err != nil || hecResp.AckID == 0 {
			t.Fatalf("hec %d expected ackId > 0, body=%s", i, rec.Body.String())
		}
		ackIDs = append(ackIDs, hecResp.AckID)
	}
	ackReqBody, _ := json.Marshal(map[string]any{"acks": ackIDs})
	ackReq := httptest.NewRequest(http.MethodPost, "/services/collector/ack", bytes.NewReader(ackReqBody))
	ackReq.Header.Set("X-Splunk-Request-Channel", "chan-1")
	ackRec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(ackRec, ackReq)
	if ackRec.Code != http.StatusOK {
		t.Fatalf("hec ack status=%d body=%s", ackRec.Code, ackRec.Body.String())
	}
	stHEC, ok := srv.db.Index("main")
	if !ok || stHEC.Rows != 10 {
		t.Fatalf("main (hec) stats: ok=%v rows=%d want 10", ok, stHEC.Rows)
	}
	if stHEC.Parts != 0 {
		t.Fatalf("main (hec) expected 0 forced .part flushes with local_wal active, got %d parts", stHEC.Parts)
	}
}

func TestWALOutageFailsClosedWith503AndRetryAfter(t *testing.T) {
	t.Run("S3DurableOutageAndFencing", func(t *testing.T) {
		memStore := objstore.NewMemStore()
		defer memStore.Close()
		fs := objstore.NewFaultStore(memStore)

		ingestCfg := config.DefaultConfig().Ingest
		ingestCfg.Durability = "s3_durable"
		ingestCfg.WAL.CommitInterval = config.Duration(2 * time.Millisecond)

		srv, err := NewServer(Config{
			Addr:        "127.0.0.1:0",
			DataDir:     t.TempDir(),
			Storage:     config.DefaultConfig().Storage,
			Query:       config.DefaultConfig().Query,
			Ingest:      ingestCfg,
			HTTP:        config.DefaultConfig().HTTP,
			WALObjStore: fs,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer srv.closeDB()

		// Break S3 PUTs -> must return 503 + Retry-After and store 0 rows.
		fs.SetHook(func(op objstore.Op, _ string, _ int64) objstore.FaultAction {
			if op == objstore.OpPut {
				return objstore.FaultAction{Err: objstore.ErrUnavailable}
			}
			return objstore.FaultAction{}
		})
		req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest?index=outage_idx", strings.NewReader(`{"a":1}`+"\n"))
		rec := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("s3 outage status=%d want 503 body=%s", rec.Code, rec.Body.String())
		}
		if rec.Header().Get("Retry-After") == "" {
			t.Fatalf("expected Retry-After header on 503 WAL outage")
		}
		if _, exists := srv.db.Index("outage_idx"); exists {
			t.Fatalf("outage_idx must not store rows when S3 WAL fails")
		}

		// Inject 412 precondition failed -> WRITER_FENCED 503 + /ready 503.
		fs.SetHook(func(op objstore.Op, _ string, _ int64) objstore.FaultAction {
			if op == objstore.OpPut {
				return objstore.FaultAction{Err: objstore.ErrPreconditionFailed}
			}
			return objstore.FaultAction{}
		})
		req = httptest.NewRequest(http.MethodPost, "/api/v1/ingest?index=fenced_idx", strings.NewReader(`{"a":2}`+"\n"))
		rec = httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("s3 fenced status=%d want 503 body=%s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), string(ErrCodeWriterFenced)) {
			t.Fatalf("expected WRITER_FENCED code, got %s", rec.Body.String())
		}
	})

	t.Run("LocalWALWriteFailure", func(t *testing.T) {
		dataDir := t.TempDir()
		// Place a regular file at <data_dir>/wal so LocalWAL cannot create segment dir.
		if err := os.WriteFile(filepath.Join(dataDir, "wal"), []byte("blocker"), 0o644); err != nil {
			t.Fatal(err)
		}
		ingestCfg := config.DefaultConfig().Ingest
		ingestCfg.WAL.CommitInterval = config.Duration(2 * time.Millisecond)

		srv, err := NewServer(Config{
			Addr:    "127.0.0.1:0",
			DataDir: dataDir,
			Storage: config.DefaultConfig().Storage,
			Query:   config.DefaultConfig().Query,
			Ingest:  ingestCfg,
			HTTP:    config.DefaultConfig().HTTP,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer srv.closeDB()

		req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest?index=fail_local&durability=local_wal", strings.NewReader(`{"a":1}`+"\n"))
		rec := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("local wal failure status=%d want 503 body=%s", rec.Code, rec.Body.String())
		}
		if rec.Header().Get("Retry-After") == "" {
			t.Fatalf("expected Retry-After header on 503 local WAL failure")
		}
		if _, exists := srv.db.Index("fail_local"); exists {
			t.Fatalf("fail_local must not store rows on local WAL failure")
		}
	})
}

func TestOTLPHTTPAndGRPCDurabilityMetadata(t *testing.T) {
	ingestCfg := config.DefaultConfig().Ingest
	ingestCfg.WAL.CommitInterval = config.Duration(2 * time.Millisecond)
	ingestCfg.OTLP.HTTPListen = "127.0.0.1:0"
	ingestCfg.OTLP.GRPCListen = "127.0.0.1:0"

	srv, err := PrepareServer(Config{
		Addr:    "127.0.0.1:0",
		DataDir: t.TempDir(),
		Storage: config.DefaultConfig().Storage,
		Query:   config.DefaultConfig().Query,
		Ingest:  ingestCfg,
		HTTP:    config.DefaultConfig().HTTP,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Start(ctx) }()
	srv.WaitReady()
	defer func() {
		cancel()
		<-done
	}()

	otlpReq := &logscollector.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: &resourcepb.Resource{},
			ScopeLogs: []*logspb.ScopeLogs{{
				LogRecords: []*logspb.LogRecord{{
					TimeUnixNano: uint64(time.Now().UnixNano()),
					Body:         &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "durable otlp"}},
				}},
			}},
		}},
	}
	rawPB, err := proto.Marshal(otlpReq)
	if err != nil {
		t.Fatal(err)
	}

	// OTLP HTTP with X-LynxDB-Durability: local_wal.
	httpReq, _ := http.NewRequest(http.MethodPost, "http://"+srv.OTLPHTTPAddr()+"/v1/logs", bytes.NewReader(rawPB))
	httpReq.Header.Set("Content-Type", "application/x-protobuf")
	httpReq.Header.Set("X-LynxDB-Durability", "local_wal")
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("OTLP HTTP local_wal status=%d want 200", resp.StatusCode)
	}

	// OTLP gRPC with x-lynxdb-durability metadata + invalid metadata rejection.
	conn, err := grpc.NewClient(srv.OTLPGRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	grpcClient := logscollector.NewLogsServiceClient(conn)

	validCtx := metadata.AppendToOutgoingContext(context.Background(), "x-lynxdb-durability", "local_wal")
	if _, err := grpcClient.Export(validCtx, otlpReq); err != nil {
		t.Fatalf("OTLP gRPC local_wal failed: %v", err)
	}

	badCtx := metadata.AppendToOutgoingContext(context.Background(), "x-lynxdb-durability", "nope")
	if _, err := grpcClient.Export(badCtx, otlpReq); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("OTLP gRPC invalid durability code=%v want InvalidArgument", status.Code(err))
	}

	st, ok := srv.DB().Index("main")
	if !ok || st.Rows != 2 {
		t.Fatalf("main index after OTLP durable writes: ok=%v rows=%d want 2", ok, st.Rows)
	}
}
