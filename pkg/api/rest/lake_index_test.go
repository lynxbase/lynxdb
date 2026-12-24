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

	"github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestLakeIndexEndpoint_AsyncJobAndPrometheusMetrics(t *testing.T) {
	t.Parallel()

	type row struct {
		Timestamp int64  `parquet:"timestamp,timestamp(nanosecond)"`
		Service   string `parquet:"service,dict"`
		Body      string `parquet:"body"`
	}
	var pqBuf bytes.Buffer
	pw := parquet.NewGenericWriter[row](&pqBuf)
	rows := make([]row, 512)
	for i := range rows {
		rows[i] = row{
			Timestamp: int64(1_700_000_000)*1e9 + int64(i)*1e6,
			Service:   "checkout",
			Body:      "handled order request ok",
		}
	}
	if _, err := pw.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}

	srcStore := objstore.NewMemStore()
	idxStore := objstore.NewMemStore()
	if _, err := srcStore.Put(context.Background(), "otel/part_001.parquet", bytes.NewReader(pqBuf.Bytes()), objstore.PutOptions{}); err != nil {
		t.Fatal(err)
	}

	srv, cleanup := startTestServer(t)
	defer cleanup()
	srv.lakeStoreFactory = func(_ context.Context, _ LakeIndexRequest) (objstore.Store, objstore.Store, func(), error) {
		return srcStore, idxStore, nil, nil
	}

	base := "http://" + srv.Addr()

	// 1. Validation error on missing/invalid URI -> 400.
	resp, err := http.Post(base+"/api/v1/lake/index", "application/json", strings.NewReader(`{"source_uri":"http://bad","index_prefix":"s3://idx/p/"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad source_uri status = %d, want 400", resp.StatusCode)
	}

	// 2. Submit valid async lake indexing job -> 202 Accepted.
	body := `{"source_uri":"s3://src/otel/","index_prefix":"s3://idx/shadow/","workers":2,"max_overhead":0.5}`
	resp, err = http.Post(base+"/api/v1/lake/index", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /api/v1/lake/index status = %d, want 202, body=%s", resp.StatusCode, string(raw))
	}

	var submitResp struct {
		Data struct {
			JobID  string `json:"job_id"`
			Status string `json:"status"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &submitResp); err != nil {
		t.Fatal(err)
	}
	jobID := submitResp.Data.JobID
	if !strings.HasPrefix(jobID, "lkj_") {
		t.Fatalf("unexpected job_id %q", jobID)
	}

	// 3. Poll GET /api/v1/query/jobs/{id} until done.
	deadline := time.Now().Add(10 * time.Second)
	var doneBody []byte
	for time.Now().Before(deadline) {
		r, gerr := http.Get(base + "/api/v1/query/jobs/" + jobID)
		if gerr != nil {
			t.Fatal(gerr)
		}
		doneBody, _ = io.ReadAll(r.Body)
		r.Body.Close()
		if strings.Contains(string(doneBody), `"status":"done"`) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !strings.Contains(string(doneBody), `"files_indexed":1`) {
		t.Fatalf("expected completed lake job with files_indexed=1, got: %s", string(doneBody))
	}

	// 4. Verify job appears in GET /api/v1/query/jobs.
	listResp, err := http.Get(base + "/api/v1/query/jobs")
	if err != nil {
		t.Fatal(err)
	}
	listRaw, _ := io.ReadAll(listResp.Body)
	listResp.Body.Close()
	if !strings.Contains(string(listRaw), jobID) {
		t.Fatalf("lake job %s missing from /api/v1/query/jobs: %s", jobID, string(listRaw))
	}

	// 5. Verify Prometheus metrics exposed on /metrics.
	mResp, err := http.Get(base + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	mRaw, _ := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	metricsText := string(mRaw)
	for _, want := range []string{
		`lynxdb_lake_index_files_total{result="indexed"} 1`,
		`lynxdb_lake_index_source_bytes_total`,
		`lynxdb_lake_index_sidecar_bytes_total`,
		`lynxdb_lake_index_duration_seconds_count 1`,
	} {
		if !strings.Contains(metricsText, want) {
			t.Fatalf("Prometheus /metrics missing %q", want)
		}
	}
}

func TestLakeIndexEndpoint_AuthScopes(t *testing.T) {
	t.Parallel()
	srv, ks, _, cleanup := startAuthServer(t)
	defer cleanup()
	ingestKey, queryKey := scopedKeys(t, ks)
	srv.lakeStoreFactory = func(_ context.Context, _ LakeIndexRequest) (objstore.Store, objstore.Store, func(), error) {
		return objstore.NewMemStore(), objstore.NewMemStore(), nil, nil
	}

	base := "http://" + srv.Addr()
	payload := `{"source_uri":"s3://src/a/","index_prefix":"s3://idx/b/","dry_run":true}`

	if code, _, _ := send(t, http.MethodPost, base+"/api/v1/lake/index", "", payload); code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want 401", code)
	}
	if code, _, _ := send(t, http.MethodPost, base+"/api/v1/lake/index", "Bearer "+queryKey.Token, payload); code != http.StatusForbidden {
		t.Fatalf("query-scoped key status = %d, want 403", code)
	}
	if code, _, body := send(t, http.MethodPost, base+"/api/v1/lake/index", "Bearer "+ingestKey.Token, payload); code != http.StatusAccepted {
		t.Fatalf("ingest-scoped key status = %d, want 202, body=%s", code, body)
	}
}
