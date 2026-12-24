package rest

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestServerOptions_RoutesAndMiddlewareOrdering(t *testing.T) {
	t.Parallel()

	ks, err := auth.OpenKeyStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer ks.Close()

	created, err := ks.CreateKey("ext-test", false)
	if err != nil {
		t.Fatal(err)
	}

	var order []string
	var sawReqID string
	var sawKeyID string

	srv, err := NewServerWithOptions(
		Config{
			DataDir:  t.TempDir(),
			KeyStore: ks,
			Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
		WithMiddleware(func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				order = append(order, "mw1-before")
				sawReqID = w.Header().Get("X-Request-ID")
				if info := auth.KeyInfoFromContext(r.Context()); info != nil {
					sawKeyID = info.ID
				}
				w.Header().Set("X-Custom-MW", "mw1")
				next.ServeHTTP(w, r)
				order = append(order, "mw1-after")
			})
		}),
		WithMiddleware(func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				order = append(order, "mw2-before")
				next.ServeHTTP(w, r)
				order = append(order, "mw2-after")
			})
		}),
		WithRoutes(func(mux *http.ServeMux, s *Server) {
			mux.HandleFunc("GET /api/v1/custom/ping", func(w http.ResponseWriter, r *http.Request) {
				order = append(order, "handler")
				if s.DB() == nil {
					t.Error("expected non-nil DB in custom route")
				}
				respondData(w, http.StatusOK, map[string]string{"pong": "ok"})
			})
			mux.HandleFunc("GET /api/v1/custom/panic", func(http.ResponseWriter, *http.Request) {
				panic("custom route boom")
			})
		}),
	)
	if err != nil {
		t.Fatalf("NewServerWithOptions: %v", err)
	}
	defer srv.closeDB()

	// Unauthenticated request is rejected by KeyAuthMiddleware before custom middleware runs.
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/custom/ping", http.NoBody)
	srv.httpServer.Handler.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want 401", w.Code)
	}
	if len(order) != 0 {
		t.Fatalf("custom middleware ran before auth: %v", order)
	}

	// Authenticated request runs mw1 -> mw2 -> handler with RequestID and KeyInfo already present.
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/v1/custom/ping", http.NoBody)
	req.Header.Set("Authorization", "Bearer "+created.Token)
	req.Header.Set("X-Request-ID", "req-trace-123")
	srv.httpServer.Handler.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("authenticated status = %d, want 200; body=%s", w.Code, w.Body.String())
	}
	wantOrder := "mw1-before,mw2-before,handler,mw2-after,mw1-after"
	if got := strings.Join(order, ","); got != wantOrder {
		t.Fatalf("middleware order = %q, want %q", got, wantOrder)
	}
	if sawReqID != "req-trace-123" {
		t.Fatalf("saw X-Request-ID = %q, want req-trace-123", sawReqID)
	}
	if sawKeyID != created.ID {
		t.Fatalf("saw key ID = %q, want %q", sawKeyID, created.ID)
	}
	if got := w.Header().Get("X-Custom-MW"); got != "mw1" {
		t.Fatalf("X-Custom-MW = %q, want mw1", got)
	}

	// Panic inside custom route is recovered by RecoveryMiddleware.
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/v1/custom/panic", http.NoBody)
	req.Header.Set("Authorization", "Bearer "+created.Token)
	srv.httpServer.Handler.ServeHTTP(w, req)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("panic status = %d, want 500", w.Code)
	}
}

func TestServerOptions_MiddlewarePanicRecovered(t *testing.T) {
	t.Parallel()

	srv, err := NewServerWithOptions(
		Config{
			DataDir: t.TempDir(),
			Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
		WithMiddleware(func(http.Handler) http.Handler {
			return http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				panic("middleware boom")
			})
		}),
	)
	if err != nil {
		t.Fatalf("NewServerWithOptions: %v", err)
	}
	defer srv.closeDB()

	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/status", http.NoBody)
	srv.httpServer.Handler.ServeHTTP(w, req)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("middleware panic status = %d, want 500", w.Code)
	}
}

func TestServerOptions_RouteGuardInvariant(t *testing.T) {
	t.Parallel()

	var sawPolicyActive bool

	srv, err := NewServerWithOptions(
		Config{
			DataDir: t.TempDir(),
			Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
		// Custom middleware outside restrictRoutes attaches a policy when X-Test-Policy is set.
		WithMiddleware(func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if f := r.Header.Get("X-Test-Policy"); f != "" {
					p, pErr := (query.Policy{}).Narrow(f, nil)
					if pErr != nil {
						t.Fatalf("narrow policy: %v", pErr)
					}
					r = r.WithContext(WithRequestPolicy(r.Context(), p))
				}
				next.ServeHTTP(w, r)
			})
		}),
		WithRoutes(func(mux *http.ServeMux, _ *Server) {
			mux.HandleFunc("GET /api/v1/custom/unguarded", func(w http.ResponseWriter, _ *http.Request) {
				respondData(w, http.StatusOK, map[string]bool{"ok": true})
			})
			mux.HandleFunc("GET /api/v1/custom/guarded", func(w http.ResponseWriter, r *http.Request) {
				sawPolicyActive = RequestPolicy(r).Active()
				respondData(w, http.StatusOK, map[string]bool{"active": sawPolicyActive})
			})
		}),
		WithRestrictionAwareRoutes("GET /api/v1/custom/guarded"),
	)
	if err != nil {
		t.Fatalf("NewServerWithOptions: %v", err)
	}
	defer srv.closeDB()

	// Unmarked custom route works without policy.
	w := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/custom/unguarded", http.NoBody))
	if w.Code != http.StatusOK {
		t.Fatalf("unguarded without policy status = %d, want 200", w.Code)
	}

	// Unmarked custom route is rejected when URL carries ?restrict=...
	w = httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, `/api/v1/custom/unguarded?restrict=%7B%22filter%22%3A%22level%3Derror%22%7D`, http.NoBody))
	if w.Code != http.StatusBadRequest {
		t.Fatalf("unguarded with URL restrict status = %d, want 400; body=%s", w.Code, w.Body.String())
	}

	// Unmarked custom route is rejected when middleware attaches a query.Policy.
	w = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/custom/unguarded", http.NoBody)
	req.Header.Set("X-Test-Policy", "level=error")
	srv.httpServer.Handler.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("unguarded with context policy status = %d, want 400; body=%s", w.Code, w.Body.String())
	}

	// Opted-in custom route succeeds with policy and receives active RequestPolicy.
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/v1/custom/guarded", http.NoBody)
	req.Header.Set("X-Test-Policy", "level=error")
	srv.httpServer.Handler.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("guarded with context policy status = %d, want 200; body=%s", w.Code, w.Body.String())
	}
	if !sawPolicyActive {
		t.Fatal("expected active query.Policy inside restriction-aware custom route")
	}
}

func TestServerOptions_WithObjectStore(t *testing.T) {
	t.Parallel()

	st := objstore.NewMemStore()
	srv, err := PrepareServerWithOptions(
		Config{
			DataDir: t.TempDir(),
			Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
		WithObjectStore(st),
	)
	if err != nil {
		t.Fatalf("PrepareServerWithOptions: %v", err)
	}
	if srv.ObjectStore() != st {
		t.Fatalf("ObjectStore() = %v, want %v", srv.ObjectStore(), st)
	}
	if srv.ownsObjStore {
		t.Fatal("expected caller ownership (ownsObjStore=false) for WithObjectStore")
	}
}

func TestServerOptions_ErrorPropagates(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("option failed")
	srv, err := PrepareServerWithOptions(
		Config{DataDir: t.TempDir()},
		nil,
		func(*Server) error { return wantErr },
	)
	if !errors.Is(err, wantErr) {
		t.Fatalf("err = %v, want %v", err, wantErr)
	}
	if srv != nil {
		t.Fatalf("expected nil server on option error, got %v", srv)
	}
}

func BenchmarkServerHandler_Health(b *testing.B) {
	srv, err := NewServer(Config{
		DataDir: b.TempDir(),
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		b.Fatal(err)
	}
	defer srv.closeDB()

	req := httptest.NewRequest(http.MethodGet, "/health", http.NoBody)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		w := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			b.Fatalf("status = %d", w.Code)
		}
	}
}

func BenchmarkServerHandler_Status(b *testing.B) {
	srv, err := NewServer(Config{
		DataDir: b.TempDir(),
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		b.Fatal(err)
	}
	defer srv.closeDB()

	req := httptest.NewRequest(http.MethodGet, "/api/v1/status", http.NoBody)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		w := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			b.Fatalf("status = %d", w.Code)
		}
	}
}
