package rest

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/config"
)

func checkReady(t *testing.T, base string, reasons ...string) {
	t.Helper()
	resp, err := http.Get(base + "/ready")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var result struct {
		Data struct {
			Ready   *bool    `json:"ready"`
			Reasons []string `json:"reasons"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	want := http.StatusOK
	if len(reasons) > 0 {
		want = http.StatusServiceUnavailable
	}
	got := result.Data
	if resp.StatusCode != want || got.Ready == nil || *got.Ready != (want == http.StatusOK) || !slices.Equal(got.Reasons, reasons) {
		t.Fatalf("GET /ready: %d %+v, want %d %v", resp.StatusCode, got, want, reasons)
	}
}

func TestReadyWithoutKeyOrRateLimit(t *testing.T) {
	t.Parallel()
	srv, _, _, cleanup := startAuthServerWithConfig(t, Config{HTTP: config.HTTPConfig{RateLimit: 1}})
	defer cleanup()
	for range 5 {
		checkReady(t, "http://"+srv.Addr())
	}
}

// Hold the startup error log while Open sets aside a damaged index.
type startupLog struct {
	entered, resume chan struct{}
}

func (l startupLog) Write(p []byte) (int, error) {
	select {
	case <-l.entered:
	default:
		close(l.entered)
		<-l.resume
	}
	return len(p), nil
}

func TestReadyWhileOpeningIndexes(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	first, stop := startTestServerWithConfig(t, Config{DataDir: dir})
	ingestNDJSON(t, first.Addr(), "broken", "{}\n")
	stop()
	parts := partFiles(t, dir)
	if len(parts) != 1 {
		t.Fatalf("expected one part, got %v", parts)
	}
	if err := os.Remove(parts[0]); err != nil {
		t.Fatal(err)
	}
	log := startupLog{make(chan struct{}), make(chan struct{})}
	resume := sync.OnceFunc(func() { close(log.resume) })
	defer resume()
	srv, err := PrepareServer(Config{Addr: "127.0.0.1:0", DataDir: dir,
		Logger: slog.New(slog.NewTextHandler(log, &slog.HandlerOptions{Level: slog.LevelError}))})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- srv.Start(ctx) }()
	select {
	case <-log.entered:
	case err := <-done:
		t.Fatalf("startup: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("index was not opened")
	}
	base := "http://" + srv.Addr()
	checkReady(t, base, "opening indexes")
	getData(t, base+"/health")
	resp, err := http.Get(base + "/api/v1/stats")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("startup stats: %s", resp.Status)
	}
	resume()
	select {
	case <-srv.ready:
	case <-time.After(5 * time.Second):
		t.Fatal("startup stalled")
	}
	checkReady(t, base)
	if h := getData(t, base+"/health"); h["status"] != "degraded" {
		t.Fatalf("health with an index set aside: %v", h)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestReadyWhileDraining(t *testing.T) {
	t.Parallel()
	srv, err := NewServer(Config{Addr: "127.0.0.1:0", Logger: testLogger()})
	if err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	next := srv.httpServer.Handler
	srv.httpServer.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/hold" {
			close(started)
			<-release
			return
		}
		next.ServeHTTP(w, r)
	})
	stop := serveTestServer(t, srv)
	t.Cleanup(stop)
	defer close(release)
	base := "http://" + srv.Addr()
	go func() {
		resp, err := http.Get(base + "/hold")
		if err == nil {
			resp.Body.Close()
		}
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("request did not start")
	}
	go stop()
	select {
	case <-srv.stopping:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not stop accepting requests")
	}
	checkReady(t, base, "shutting down")
	getData(t, base+"/health")
}
