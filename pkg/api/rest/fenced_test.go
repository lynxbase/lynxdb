package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestHealthAndReadyWriterFenced(t *testing.T) {
	t.Parallel()

	status, reasons := healthStatus(database.Health{WriterFenced: true})
	if status != "unhealthy" {
		t.Fatalf("healthStatus(WriterFenced) = %q, want unhealthy", status)
	}
	if !slices.Contains(reasons, string(ErrCodeWriterFenced)) {
		t.Fatalf("healthStatus reasons = %v, want %q", reasons, ErrCodeWriterFenced)
	}

	foundCheck := false
	for _, chk := range healthChecks(database.Health{WriterFenced: true}) {
		if chk.reason == "writer_fenced" && chk.active && chk.message == string(ErrCodeWriterFenced) {
			foundCheck = true
		}
	}
	if !foundCheck {
		t.Fatal("healthChecks missing active writer_fenced check")
	}

	// End-to-end HTTP /ready and /health probe check after catalog epoch fencing.
	ctx := context.Background()
	ms := objstore.NewMemStore()
	cat1 := manifest.NewS3Catalog(manifest.S3CatalogOptions{Store: ms})
	db, err := database.Open(database.Config{
		Dir:     t.TempDir(),
		Catalog: cat1,
	})
	if err != nil {
		t.Fatalf("database.Open: %v", err)
	}
	defer func() {
		_ = db.Close()
		_ = cat1.Close()
	}()

	srv := &Server{db: db}

	// Healthy and ready before fencing.
	rec := httptest.NewRecorder()
	srv.handleReady(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /ready before fence: %d", rec.Code)
	}

	// Fence cat1 via a higher-epoch catalog writer and trigger a write.
	cat2 := manifest.NewS3Catalog(manifest.S3CatalogOptions{Store: ms, ForceTakeover: true})
	if _, err := cat2.Open(ctx); err != nil {
		t.Fatalf("cat2 Open: %v", err)
	}
	defer cat2.Close()
	_, _, _ = db.CreateIndex("fenced-idx", columnar.Settings{})

	// /ready must return 503 with WRITER_FENCED.
	recReady := httptest.NewRecorder()
	srv.handleReady(recReady, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if recReady.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /ready after fence: status %d, want 503", recReady.Code)
	}
	var readyResp struct {
		Data struct {
			Ready   bool     `json:"ready"`
			Reasons []string `json:"reasons"`
		} `json:"data"`
	}
	if err := json.NewDecoder(recReady.Body).Decode(&readyResp); err != nil {
		t.Fatalf("decode /ready: %v", err)
	}
	if readyResp.Data.Ready || !slices.Contains(readyResp.Data.Reasons, string(ErrCodeWriterFenced)) {
		t.Fatalf("GET /ready body = %+v, want ready=false with WRITER_FENCED", readyResp.Data)
	}

	// /health must report status="unhealthy" with WRITER_FENCED.
	recHealth := httptest.NewRecorder()
	srv.handleHealth(recHealth, httptest.NewRequest(http.MethodGet, "/health", nil))
	if recHealth.Code != http.StatusOK {
		t.Fatalf("GET /health after fence: status %d, want 200", recHealth.Code)
	}
	var healthResp struct {
		Data struct {
			Status  string   `json:"status"`
			Reasons []string `json:"reasons"`
		} `json:"data"`
	}
	if err := json.NewDecoder(recHealth.Body).Decode(&healthResp); err != nil {
		t.Fatalf("decode /health: %v", err)
	}
	if healthResp.Data.Status != "unhealthy" || !slices.Contains(healthResp.Data.Reasons, string(ErrCodeWriterFenced)) {
		t.Fatalf("GET /health body = %+v, want unhealthy with WRITER_FENCED", healthResp.Data)
	}
}
