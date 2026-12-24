package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

type errCountHandler struct {
	slog.Handler
	errors atomic.Int64
	buf    bytes.Buffer
}

func (h *errCountHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level >= slog.LevelError {
		h.errors.Add(1)
	}
	return h.Handler.Handle(ctx, r)
}

func TestDamagedIndexSetAsideAtStartup(t *testing.T) {
	dataDir := t.TempDir()

	// Seed two healthy indexes: "good" and "broken".
	func() {
		srv, err := NewServer(Config{DataDir: dataDir})
		if err != nil {
			t.Fatalf("seed NewServer: %v", err)
		}
		defer srv.shutdown()

		for _, idx := range []string{"good", "broken"} {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest?index="+idx,
				strings.NewReader(`{"msg":"hello-`+idx+`","level":"info"}`+"\n"))
			w := httptest.NewRecorder()
			srv.httpServer.Handler.ServeHTTP(w, req)
			if w.Code != http.StatusOK {
				t.Fatalf("seed ingest %s: status=%d body=%s", idx, w.Code, w.Body.String())
			}
		}
		if err := srv.db.Sync(); err != nil {
			t.Fatalf("seed sync: %v", err)
		}
	}()

	// Truncate broken's part file to 100 bytes and save a backup copy for later repair.
	brokenDir := filepath.Join(dataDir, "indexes", "broken")
	parts, err := filepath.Glob(filepath.Join(brokenDir, "*.part"))
	if err != nil || len(parts) != 1 {
		t.Fatalf("expected 1 part in broken, got %v (err=%v)", parts, err)
	}
	origBytes, err := os.ReadFile(parts[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(parts[0], origBytes[:min(100, len(origBytes))], 0o644); err != nil {
		t.Fatal(err)
	}
	damagedStat, err := os.Stat(parts[0])
	if err != nil {
		t.Fatal(err)
	}

	// Start server: must start with "broken" set aside and log it at ERROR.
	lh := &errCountHandler{}
	lh.Handler = slog.NewTextHandler(&lh.buf, &slog.HandlerOptions{Level: slog.LevelError})
	srv, err := NewServer(Config{DataDir: dataDir, Logger: slog.New(lh)})
	if err != nil {
		t.Fatalf("NewServer with damaged index failed: %v", err)
	}

	if lh.errors.Load() < 1 || !strings.Contains(lh.buf.String(), "broken") {
		t.Fatalf("expected ERROR log naming broken index, count=%d log=%s", lh.errors.Load(), lh.buf.String())
	}

	// Damaged index files must remain untouched.
	afterStat, err := os.Stat(parts[0])
	if err != nil || afterStat.Size() != damagedStat.Size() {
		t.Fatalf("damaged part file was modified: before=%d after=%v err=%v", damagedStat.Size(), afterStat, err)
	}

	// GET /api/v1/indexes must list both good (active) and broken (failed + error).
	{
		w := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/indexes", nil))
		if w.Code != http.StatusOK {
			t.Fatalf("GET /api/v1/indexes: status=%d body=%s", w.Code, w.Body.String())
		}
		var resp struct {
			Data struct {
				Indexes []struct {
					Name  string `json:"name"`
					State string `json:"state"`
					Error string `json:"error"`
				} `json:"indexes"`
			} `json:"data"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		var sawGood, sawBroken bool
		for _, ix := range resp.Data.Indexes {
			switch ix.Name {
			case "good":
				sawGood = true
				if ix.State != "active" {
					t.Errorf("good state = %q, want active", ix.State)
				}
			case "broken":
				sawBroken = true
				if ix.State != "failed" || ix.Error == "" {
					t.Errorf("broken = %+v, want state=failed and non-empty error", ix)
				}
			}
		}
		if !sawGood || !sawBroken {
			t.Fatalf("missing expected indexes in %+v", resp.Data.Indexes)
		}
	}

	// GET /api/v1/stats and /metrics must report 1 unavailable index.
	{
		w := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/stats", nil))
		var resp struct {
			Data struct {
				IndexCount            int `json:"index_count"`
				UnavailableIndexCount int `json:"unavailable_index_count"`
			} `json:"data"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		if resp.Data.IndexCount != 1 || resp.Data.UnavailableIndexCount != 1 {
			t.Fatalf("stats counts = %+v, want index_count=1 unavailable_index_count=1", resp.Data)
		}

		mw := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(mw, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if !strings.Contains(mw.Body.String(), "lynxdb_indexes_unavailable 1") {
			t.Fatalf("metrics missing lynxdb_indexes_unavailable 1:\n%s", mw.Body.String())
		}
	}

	// Query reading only the set-aside index fails with 503 INDEX_UNAVAILABLE and reason.
	{
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/query", strings.NewReader(`{"query":"source=broken"}`))
		req.Header.Set("Content-Type", "application/json")
		srv.httpServer.Handler.ServeHTTP(w, req)
		if w.Code != http.StatusServiceUnavailable {
			t.Fatalf("query broken: status=%d want 503 body=%s", w.Code, w.Body.String())
		}
		if !strings.Contains(w.Body.String(), "INDEX_UNAVAILABLE") || !strings.Contains(w.Body.String(), "broken") {
			t.Fatalf("query broken error missing code/reason: %s", w.Body.String())
		}
	}

	// Query over multiple indexes runs on good and warns in meta.warnings about broken.
	for _, q := range []string{"source=*", "source=good, broken"} {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/query", strings.NewReader(`{"query":"`+q+`"}`))
		req.Header.Set("Content-Type", "application/json")
		srv.httpServer.Handler.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("query %q: status=%d body=%s", q, w.Code, w.Body.String())
		}
		var resp struct {
			Data struct {
				Events []map[string]any `json:"events"`
			} `json:"data"`
			Meta struct {
				Warnings  []string `json:"warnings"`
				RowsExact *bool    `json:"rows_exact"`
			} `json:"meta"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatalf("query %q decode: %v", q, err)
		}
		if len(resp.Data.Events) != 1 {
			t.Fatalf("query %q rows = %d, want 1", q, len(resp.Data.Events))
		}
		if len(resp.Meta.Warnings) == 0 || !strings.Contains(resp.Meta.Warnings[0], "broken") {
			t.Fatalf("query %q warnings = %v, want warning naming broken", q, resp.Meta.Warnings)
		}
	}

	// Ingest to set-aside index is refused with retryable 503 + Retry-After and creates no new index.
	{
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest?index=broken", strings.NewReader(`{"msg":"retry-me"}`+"\n"))
		srv.httpServer.Handler.ServeHTTP(w, req)
		if w.Code != http.StatusServiceUnavailable {
			t.Fatalf("ingest broken: status=%d want 503 body=%s", w.Code, w.Body.String())
		}
		if w.Header().Get("Retry-After") == "" {
			t.Fatalf("ingest broken missing Retry-After header")
		}
	}

	srv.shutdown()

	// Repair the part file and restart -> index comes back healthy.
	if err := os.WriteFile(parts[0], origBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	repaired, err := NewServer(Config{DataDir: dataDir})
	if err != nil {
		t.Fatalf("repaired NewServer: %v", err)
	}
	defer repaired.shutdown()

	hw := httptest.NewRecorder()
	repaired.httpServer.Handler.ServeHTTP(hw, httptest.NewRequest(http.MethodGet, "/health", nil))
	if !strings.Contains(hw.Body.String(), `"status":"healthy"`) {
		t.Fatalf("repaired health = %s, want healthy", hw.Body.String())
	}
	qw := httptest.NewRecorder()
	qreq := httptest.NewRequest(http.MethodPost, "/api/v1/query", strings.NewReader(`{"query":"source=broken"}`))
	qreq.Header.Set("Content-Type", "application/json")
	repaired.httpServer.Handler.ServeHTTP(qw, qreq)
	if qw.Code != http.StatusOK || !strings.Contains(qw.Body.String(), "hello-broken") {
		t.Fatalf("repaired query broken: status=%d body=%s", qw.Code, qw.Body.String())
	}
}

func TestRuntimeDamagedPartReportsIndexFileAndDegradesHealth(t *testing.T) {
	dataDir := t.TempDir()
	lh := &errCountHandler{}
	lh.Handler = slog.NewTextHandler(&lh.buf, &slog.HandlerOptions{Level: slog.LevelError})

	srv, err := NewServer(Config{DataDir: dataDir, Logger: slog.New(lh)})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.shutdown()

	var body bytes.Buffer
	for range 1500 {
		body.WriteString(`{"msg":"padding-for-multi-page-part-0123456789abcdefghijklmnopqrstuvwxyz","service":"checkout"}` + "\n")
	}
	iw := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(iw, httptest.NewRequest(http.MethodPost, "/api/v1/ingest?index=checkout", &body))
	if iw.Code != http.StatusOK {
		t.Fatalf("ingest: %d %s", iw.Code, iw.Body.String())
	}
	if err := srv.db.Sync(); err != nil {
		t.Fatal(err)
	}

	parts, err := filepath.Glob(filepath.Join(dataDir, "indexes", "checkout", "*.part"))
	if err != nil || len(parts) != 1 {
		t.Fatalf("parts: %v %v", parts, err)
	}
	partName := filepath.Base(parts[0])
	if err := os.Truncate(parts[0], 0); err != nil {
		t.Fatal(err)
	}

	// Run two failing queries; each must name the index and part file, and log ERROR once.
	for attempt := range 2 {
		qw := httptest.NewRecorder()
		qreq := httptest.NewRequest(http.MethodPost, "/api/v1/query", strings.NewReader(`{"query":"source=checkout | where service = 'checkout'"}`))
		qreq.Header.Set("Content-Type", "application/json")
		srv.httpServer.Handler.ServeHTTP(qw, qreq)
		if qw.Code != http.StatusInternalServerError {
			t.Fatalf("attempt %d: status=%d want 500 body=%s", attempt, qw.Code, qw.Body.String())
		}
		if !strings.Contains(qw.Body.String(), "checkout") || !strings.Contains(qw.Body.String(), partName) {
			t.Fatalf("attempt %d: error does not name index and part file: %s", attempt, qw.Body.String())
		}
		if strings.Contains(qw.Body.String(), "QUERY_INTERNAL_ERROR") {
			t.Fatalf("attempt %d: reported as internal panic instead of unreadable part: %s", attempt, qw.Body.String())
		}
	}

	if got := lh.errors.Load(); got != 1 {
		t.Fatalf("expected 1 ERROR log for runtime damaged part, got %d (log=%s)", got, lh.buf.String())
	}

	// /health must report degraded (not healthy).
	hw := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(hw, httptest.NewRequest(http.MethodGet, "/health", nil))
	if !strings.Contains(hw.Body.String(), `"status":"degraded"`) || !strings.Contains(hw.Body.String(), "damaged part") {
		t.Fatalf("health after runtime damaged part = %s, want degraded", hw.Body.String())
	}
}
