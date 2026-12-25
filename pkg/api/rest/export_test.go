package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pq "github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/export"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestRESTExport_S3AsyncLifecycleAndCancelAbort(t *testing.T) {
	memStore := objstore.NewMemStore()
	faultStore := objstore.NewFaultStore(memStore)

	srv, err := NewServerWithOptions(Config{
		DataDir: t.TempDir(),
		Ingest:  config.DefaultConfig().Ingest,
		Export: config.ExportConfig{
			AllowedS3Buckets: []string{"test-bucket/exports"},
		},
	}, WithExportS3Factory(func(_ context.Context, _ string, _ string, _ string, _, _ bool) (objstore.Store, error) {
		return faultStore, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		srv.cancelExportJobs()
		srv.closeDB()
	}()

	// Seed events into main index.
	var ndjson bytes.Buffer
	for i := range 200 {
		svc := "auth"
		if i%2 == 1 {
			svc = "checkout"
		}
		_, _ = ndjson.WriteString(`{"timestamp":"2026-12-01T10:00:00Z","service":"` + svc + `","status":200,"seq":` + jsonInt(i) + "}\n")
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest?index=main", &ndjson)
	rec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK && rec.Code != http.StatusAccepted {
		t.Fatalf("ingest status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 1. Disallowed bucket is rejected by PolicyGuard with 403.
	deniedReq := httptest.NewRequest(http.MethodPost, "/api/v1/export", strings.NewReader(`{
		"query": "source=main",
		"destination": "s3://forbidden-bucket/out/"
	}`))
	deniedRec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(deniedRec, deniedReq)
	if deniedRec.Code != http.StatusForbidden {
		t.Fatalf("forbidden destination status=%d, want 403: %s", deniedRec.Code, deniedRec.Body.String())
	}

	// 2. Allowed S3 Parquet export returns 202 with exp_ job ID and completes with _SUCCESS.
	createReq := httptest.NewRequest(http.MethodPost, "/api/v1/export", strings.NewReader(`{
		"query": "source=main | fields _time, service, status, seq",
		"destination": "s3://test-bucket/exports/run1/",
		"format": "parquet",
		"compression": "zstd",
		"partition_by": ["service"],
		"bloom_columns": ["service"],
		"max_file_size": "64mb",
		"write_success_manifest": true
	}`))
	createRec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(createRec, createReq)
	if createRec.Code != http.StatusAccepted {
		t.Fatalf("create export status=%d, want 202: %s", createRec.Code, createRec.Body.String())
	}
	var createResp struct {
		Data ExportJobSnapshot `json:"data"`
	}
	if err := json.Unmarshal(createRec.Body.Bytes(), &createResp); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	jobID := createResp.Data.JobID
	if !strings.HasPrefix(jobID, "exp_") {
		t.Fatalf("job_id = %q, want exp_ prefix", jobID)
	}

	// Poll GET /api/v1/export/{id} until done.
	var snap ExportJobSnapshot
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		getReq := httptest.NewRequest(http.MethodGet, "/api/v1/export/"+jobID, nil)
		getRec := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(getRec, getReq)
		if getRec.Code != http.StatusOK {
			t.Fatalf("get export status=%d: %s", getRec.Code, getRec.Body.String())
		}
		var resp struct {
			Data ExportJobSnapshot `json:"data"`
		}
		if err := json.Unmarshal(getRec.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		snap = resp.Data
		if snap.Status == ExportStatusDone || snap.Status == ExportStatusError {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if snap.Status != ExportStatusDone {
		t.Fatalf("export status = %s, err=%s", snap.Status, snap.Error)
	}
	if snap.Rows != 200 || snap.Files < 2 || snap.ManifestPath != "_SUCCESS" {
		t.Fatalf("unexpected export result: %+v", snap)
	}

	// Verify Parquet shards and _SUCCESS in memStore.
	var totalRows int64
	for _, p := range snap.Parts {
		raw, _, err := memStore.Get(context.Background(), p.Path, objstore.GetOptions{})
		if err != nil {
			t.Fatalf("Get %s: %v", p.Path, err)
		}
		pf, err := pq.OpenFile(bytes.NewReader(raw), int64(len(raw)))
		if err != nil {
			t.Fatalf("OpenFile %s: %v", p.Path, err)
		}
		totalRows += pf.NumRows()
	}
	if totalRows != 200 {
		t.Fatalf("parquet total rows = %d, want 200", totalRows)
	}
	if _, err := memStore.Head(context.Background(), "exports/run1/_SUCCESS"); err != nil {
		t.Fatalf("missing _SUCCESS manifest: %v", err)
	}

	// 3. Inline PPL `into "s3://..."` via POST /api/v1/query.
	pplReq := httptest.NewRequest(http.MethodPost, "/api/v1/query", strings.NewReader(`{
		"q": "source=main | where service = \"auth\" | fields _time, service, seq | into \"s3://test-bucket/exports/ppl-inline/\" format=parquet compression=zstd"
	}`))
	pplRec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(pplRec, pplReq)
	if pplRec.Code != http.StatusOK {
		t.Fatalf("inline into status=%d: %s", pplRec.Code, pplRec.Body.String())
	}
	if !strings.Contains(pplRec.Body.String(), "s3://test-bucket/exports/ppl-inline/") {
		t.Fatalf("unexpected inline into response: %s", pplRec.Body.String())
	}
	if _, err := memStore.Head(context.Background(), "exports/ppl-inline/_SUCCESS"); err != nil {
		t.Fatalf("inline into missing _SUCCESS: %v", err)
	}

	// 4. DELETE /api/v1/export/{id} cancels in-flight export and leaves 0 _SUCCESS / 0 leaked uploads.
	var slow atomic.Bool
	slow.Store(true)
	faultStore.SetHook(func(op objstore.Op, _ string, _ int64) objstore.FaultAction {
		if slow.Load() && (op == objstore.OpPut || op == objstore.OpUploadPart || op == objstore.OpCreateMultipart) {
			return objstore.FaultAction{Delay: 250 * time.Millisecond}
		}
		return objstore.FaultAction{}
	})
	cancelCreateReq := httptest.NewRequest(http.MethodPost, "/api/v1/export", strings.NewReader(`{
		"query": "source=main",
		"destination": "s3://test-bucket/exports/canceled-run/",
		"format": "parquet"
	}`))
	cancelCreateRec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(cancelCreateRec, cancelCreateReq)
	if cancelCreateRec.Code != http.StatusAccepted {
		t.Fatalf("cancel create status=%d: %s", cancelCreateRec.Code, cancelCreateRec.Body.String())
	}
	var cancelResp struct {
		Data ExportJobSnapshot `json:"data"`
	}
	_ = json.Unmarshal(cancelCreateRec.Body.Bytes(), &cancelResp)
	delReq := httptest.NewRequest(http.MethodDelete, "/api/v1/export/"+cancelResp.Data.JobID, nil)
	delRec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusOK {
		t.Fatalf("delete export status=%d: %s", delRec.Code, delRec.Body.String())
	}
	slow.Store(false)
	if active := memStore.ActiveMultipartUploads(); len(active) != 0 {
		t.Fatalf("leaked active uploads after DELETE: %v", active)
	}
	if _, err := memStore.Head(context.Background(), "exports/canceled-run/_SUCCESS"); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("canceled run must not write _SUCCESS, got err=%v", err)
	}
}

func TestRESTExport_LocalAllowlistedNDJSON(t *testing.T) {
	outDir := t.TempDir()
	srv, err := NewServerWithOptions(Config{
		DataDir: t.TempDir(),
		Ingest:  config.DefaultConfig().Ingest,
		Export: config.ExportConfig{
			AllowedLocalPaths: []string{outDir},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		srv.cancelExportJobs()
		srv.closeDB()
	}()

	req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest?index=main", strings.NewReader(`{"timestamp":"2026-12-01T10:00:00Z","host":"h1","msg":"hello"}`+"\n"))
	rec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK && rec.Code != http.StatusAccepted {
		t.Fatalf("ingest status=%d", rec.Code)
	}

	target := filepath.Join(outDir, "ndjson-out")
	body, _ := json.Marshal(map[string]any{
		"query":       "source=main | fields host, msg",
		"destination": "file://" + target,
		"format":      "ndjson",
	})
	createReq := httptest.NewRequest(http.MethodPost, "/api/v1/export", bytes.NewReader(body))
	createRec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(createRec, createReq)
	if createRec.Code != http.StatusAccepted {
		t.Fatalf("create ndjson status=%d: %s", createRec.Code, createRec.Body.String())
	}
	var createResp struct {
		Data ExportJobSnapshot `json:"data"`
	}
	_ = json.Unmarshal(createRec.Body.Bytes(), &createResp)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		getRec := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(getRec, httptest.NewRequest(http.MethodGet, "/api/v1/export/"+createResp.Data.JobID, nil))
		var resp struct {
			Data ExportJobSnapshot `json:"data"`
		}
		_ = json.Unmarshal(getRec.Body.Bytes(), &resp)
		if resp.Data.Status == ExportStatusDone {
			if resp.Data.Rows != 1 || resp.Data.Format != export.FormatNDJSON {
				t.Fatalf("unexpected ndjson result: %+v", resp.Data)
			}
			raw, err := os.ReadFile(resp.Data.Parts[0].Path)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(raw), `"hello"`) {
				t.Fatalf("unexpected ndjson content: %s", raw)
			}
			return
		}
		if resp.Data.Status == ExportStatusError {
			t.Fatalf("ndjson export error: %s", resp.Data.Error)
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatal("ndjson export timed out")
}

func jsonInt(v int) string {
	b, _ := json.Marshal(v)
	return string(b)
}
