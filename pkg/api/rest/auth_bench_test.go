package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/auth"
)

func BenchmarkKeyAuthMiddleware(b *testing.B) {
	ks, err := auth.OpenKeyStore(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer ks.Close()
	unrestricted, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{Name: "open", Scope: auth.ScopeQuery})
	if err != nil {
		b.Fatal(err)
	}
	scoped, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{
		Name:    "scoped",
		Scope:   auth.ScopeQuery,
		Indexes: auth.IndexAccess{Read: []string{"web-*", "api-*", "app-*"}},
	})
	if err != nil {
		b.Fatal(err)
	}

	noop := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})

	b.Run("auth_off", func(b *testing.B) {
		h := KeyAuthMiddleware(nil, noop)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/query", nil)
		w := httptest.NewRecorder()
		b.ReportAllocs()
		for b.Loop() {
			h.ServeHTTP(w, req)
		}
	})

	b.Run("unrestricted_key", func(b *testing.B) {
		h := KeyAuthMiddleware(ks, noop)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/query", nil)
		req.Header.Set("Authorization", "Bearer "+unrestricted.Token)
		w := httptest.NewRecorder()
		b.ReportAllocs()
		for b.Loop() {
			h.ServeHTTP(w, req)
		}
	})

	b.Run("scoped_key", func(b *testing.B) {
		h := KeyAuthMiddleware(ks, noop)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/query", nil)
		req.Header.Set("Authorization", "Bearer "+scoped.Token)
		w := httptest.NewRecorder()
		b.ReportAllocs()
		for b.Loop() {
			h.ServeHTTP(w, req)
		}
	})
}

func BenchmarkCompileQuery(b *testing.B) {
	ks, err := auth.OpenKeyStore(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer ks.Close()
	unrestricted, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{Name: "open", Scope: auth.ScopeQuery})
	if err != nil {
		b.Fatal(err)
	}
	scoped, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{
		Name:    "scoped",
		Scope:   auth.ScopeQuery,
		Indexes: auth.IndexAccess{Read: []string{"web-*", "api-*", "app-*"}},
	})
	if err != nil {
		b.Fatal(err)
	}

	pUnrestricted := ks.VerifyPrincipal(unrestricted.Token)
	pScoped := ks.VerifyPrincipal(scoped.Token)
	src := `source=app-1 | where status >= 500 | stats count() by host`
	qReq := QueryRequest{Q: src}

	b.Run("auth_off", func(b *testing.B) {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/query", nil)
		w := httptest.NewRecorder()
		b.ReportAllocs()
		for b.Loop() {
			cq, ok := compileQuery(w, req, src, qReq)
			if !ok || cq == nil {
				b.Fatal("compileQuery failed")
			}
		}
	})

	b.Run("unrestricted_principal", func(b *testing.B) {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/query", nil).WithContext(auth.WithPrincipal(context.Background(), pUnrestricted))
		w := httptest.NewRecorder()
		b.ReportAllocs()
		for b.Loop() {
			cq, ok := compileQuery(w, req, src, qReq)
			if !ok || cq == nil {
				b.Fatal("compileQuery failed")
			}
		}
	})

	b.Run("scoped_principal", func(b *testing.B) {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/query", nil).WithContext(auth.WithPrincipal(context.Background(), pScoped))
		w := httptest.NewRecorder()
		b.ReportAllocs()
		for b.Loop() {
			cq, ok := compileQuery(w, req, src, qReq)
			if !ok || cq == nil {
				b.Fatal("compileQuery failed")
			}
		}
	})
}
