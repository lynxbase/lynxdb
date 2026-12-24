package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

type extRow struct {
	Service string `parquet:"service,dict"`
	Status  int64  `parquet:"status"`
	Latency int64  `parquet:"latency"`
}

func writeTestParquetFile(t *testing.T, path string, rows []extRow) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[extRow](&buf)
	if _, err := w.Write(rows); err != nil {
		t.Fatalf("write parquet rows: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close parquet writer: %v", err)
	}
	if path != "" {
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
			t.Fatalf("write parquet file: %v", err)
		}
	}

	return buf.Bytes()
}

func TestExternalTablesCRUDAndQuery(t *testing.T) {
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "db")
	pqDir := filepath.Join(dir, "parquet")
	pqFile := filepath.Join(pqDir, "otel.parquet")

	raw := writeTestParquetFile(t, pqFile, []extRow{
		{Service: "auth", Status: 200, Latency: 15},
		{Service: "auth", Status: 500, Latency: 90},
		{Service: "billing", Status: 200, Latency: 40},
	})

	memStore := objstore.NewMemStore()
	if _, err := memStore.Put(context.Background(), "prefix/part-0.parquet", bytes.NewReader(raw), objstore.PutOptions{ContentLength: int64(len(raw))}); err != nil {
		t.Fatalf("put memstore: %v", err)
	}

	ingestCfg := config.DefaultConfig().Ingest
	ingestCfg.Load.AllowedLocalPaths = []string{pqDir}
	ingestCfg.Load.AllowedS3Buckets = []string{"test-bucket"}

	srv, err := NewServerWithOptions(Config{
		DataDir: dataDir,
		Ingest:  ingestCfg,
	}, WithLoadS3Factory(func(_ context.Context, bucket, _, _ string, _ bool) (objstore.Store, error) {
		if bucket != "test-bucket" {
			return nil, objstore.ErrAccessDenied
		}

		return memStore, nil
	}))
	if err != nil {
		t.Fatalf("NewServerWithOptions: %v", err)
	}
	t.Cleanup(func() { srv.closeDB() })

	doReq := func(method, target string, body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, target, bytes.NewReader(body))
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(rec, req)

		return rec
	}

	// 1. Register local external table (allowed by PolicyGuard).
	regBody := []byte(`{"name":"otel_local","uri":"file://` + filepath.ToSlash(pqFile) + `"}`)
	rec := doReq(http.MethodPost, "/api/v1/tables/external", regBody)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 Created, got %d: %s", rec.Code, rec.Body.String())
	}

	// 2. PolicyGuard rejects disallowed local path with 403 Forbidden.
	deniedBody := []byte(`{"name":"forbidden_tbl","uri":"file:///etc/passwd"}`)
	rec = doReq(http.MethodPost, "/api/v1/tables/external", deniedBody)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden, got %d: %s", rec.Code, rec.Body.String())
	}

	// 3. List registered external tables.
	rec = doReq(http.MethodGet, "/api/v1/tables/external", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/tables/external status=%d", rec.Code)
	}
	var listOut struct {
		Data struct {
			Tables []struct {
				Name string `json:"name"`
				URI  string `json:"uri"`
			} `json:"tables"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listOut); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	if len(listOut.Data.Tables) != 1 || listOut.Data.Tables[0].Name != "otel_local" {
		t.Fatalf("unexpected listed tables: %+v", listOut.Data.Tables)
	}

	// 4. Query registered external table via PPL `source=otel_local | ...`.
	runPPL := func(q string) ([]string, [][]any) {
		t.Helper()
		body, _ := json.Marshal(map[string]string{"query": q})
		r := doReq(http.MethodPost, "/api/v1/query", body)
		if r.Code != http.StatusOK {
			t.Fatalf("query %q status=%d body=%s", q, r.Code, r.Body.String())
		}
		var out struct {
			Data struct {
				Columns []string `json:"columns"`
				Rows    [][]any  `json:"rows"`
			} `json:"data"`
		}
		if err := json.Unmarshal(r.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode query: %v (body=%s)", err, r.Body.String())
		}

		return out.Data.Columns, out.Data.Rows
	}

	colIdx := func(cols []string, name string) int {
		for i, c := range cols {
			if c == name {
				return i
			}
		}
		t.Fatalf("missing column %q in %v", name, cols)

		return -1
	}

	cols, rows := runPPL(`source=otel_local | where status = 200 | stats count() as cnt, sum(latency) as tot by service | sort service`)
	if len(rows) != 2 {
		t.Fatalf("expected 2 rows from registered table, got %d (cols=%v rows=%+v)", len(rows), cols, rows)
	}
	if rows[0][colIdx(cols, "service")] != "auth" || rows[0][colIdx(cols, "cnt")] != float64(1) || rows[0][colIdx(cols, "tot")] != float64(15) {
		t.Fatalf("unexpected row 0: cols=%v row=%+v", cols, rows[0])
	}

	// 5. Query ad-hoc quoted S3 glob URI directly (`source="s3://test-bucket/prefix/*.parquet"`).
	s3Cols, s3Rows := runPPL(`source="s3://test-bucket/prefix/*.parquet" | stats count() as cnt, sum(latency) as tot by service | sort service`)
	if len(s3Rows) != 2 {
		t.Fatalf("expected 2 rows from S3 glob, got %d (cols=%v rows=%+v)", len(s3Rows), s3Cols, s3Rows)
	}
	if s3Rows[0][colIdx(s3Cols, "service")] != "auth" || s3Rows[0][colIdx(s3Cols, "cnt")] != float64(2) || s3Rows[0][colIdx(s3Cols, "tot")] != float64(105) {
		t.Fatalf("unexpected S3 row 0: cols=%v row=%+v", s3Cols, s3Rows[0])
	}

	// 6. Query ad-hoc disallowed S3 bucket returns 403 Forbidden.
	badQ, _ := json.Marshal(map[string]string{"query": `source="s3://denied-bucket/*.parquet" | stats count()`})
	rec = doReq(http.MethodPost, "/api/v1/query", badQ)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden for denied S3 bucket, got %d: %s", rec.Code, rec.Body.String())
	}

	// 7. Delete registered external table.
	rec = doReq(http.MethodDelete, "/api/v1/tables/external/otel_local", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on delete, got %d: %s", rec.Code, rec.Body.String())
	}
}
