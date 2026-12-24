package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/api/rest"
	"github.com/lynxbase/lynxdb/pkg/client"
	"github.com/lynxbase/lynxdb/pkg/config"
)

func TestPartitionsCLITransfer(t *testing.T) {
	source := setupServerWithData(t)
	destination := setupServerWithData(t)
	archive := filepath.Join(t.TempDir(), "detached web logs")

	run := func(server string, args ...string) string {
		t.Helper()
		stdout, _, err := runCmd(t, append([]string{"--server", server, "--format", "json", "partitions"}, args...)...)
		if err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		return stdout
	}
	partition := func(server string, args ...string) client.PartitionInfo {
		t.Helper()
		var p client.PartitionInfo
		if err := json.Unmarshal([]byte(run(server, args...)), &p); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		if p.Start == "" || p.End <= p.Start || p.Events != 1000 || p.Bytes <= 0 || p.Parts < 1 {
			t.Fatalf("%v: unexpected partition %+v", args, p)
		}
		return p
	}

	p := partition(source, "list", "main")
	partition(source, "detach", "main", p.Start, "--to", archive)
	if out := run(source, "list", "main"); out != "" {
		t.Fatalf("partitions after detach: %s", out)
	}

	if _, _, err := runCmd(t, "--server", destination, "partitions", "attach", "main", archive); err == nil {
		t.Fatal("attach over existing events succeeded")
	}
	start, err := time.Parse(time.RFC3339Nano, p.Start)
	if err != nil {
		t.Fatal(err)
	}
	partition(destination, "drop", "main", start.Format(time.DateOnly), "--yes")
	imported := partition(destination, "attach", "main", archive)
	if imported.Start != p.Start || imported.End != p.End {
		t.Fatalf("attached partition %+v, want span [%s, %s)", imported, p.Start, p.End)
	}

	stdout, _, err := runCmd(t, "--server", destination, "query", "--format", "json", "source=main level=ERROR | stats count()")
	if err != nil {
		t.Fatal(err)
	}
	if n := jsonCount(t, stdout); n != 294 {
		t.Fatalf("destination has %d error events, want 294", n)
	}
}

func TestPartitionsCLITimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()
	_, _, err := runCmd(t, "--server", srv.URL, "partitions", "list", "web", "--timeout", "20ms")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("list: %v, want deadline exceeded", err)
	}
}

func TestPartitionsCLIMove(t *testing.T) {
	cfg := rest.Config{
		Addr:    "127.0.0.1:0",
		DataDir: t.TempDir(),
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		Storage: config.StorageConfig{
			ColdLocalDir: t.TempDir(),
			Partition:    config.Duration(24 * time.Hour),
		},
	}
	srv, err := rest.NewServer(cfg)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		err := srv.Start(ctx)
		if ctx.Err() != nil {
			err = nil
		}
		done <- err
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	srv.WaitReady()
	baseURL := "http://" + srv.Addr()

	resp, err := http.Post(baseURL+"/api/v1/ingest?index=main", "application/x-ndjson",
		strings.NewReader("{\"_time\":\"2026-10-01T01:00:00Z\",\"msg\":\"move-me\"}\n"))
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("ingest status: %d", resp.StatusCode)
	}

	stdout, _, err := runCmd(t, "--server", baseURL, "--format", "json", "partitions", "move", "main", "2026-10-01", "--to", "cold_local")
	if err != nil {
		t.Fatalf("partitions move -> cold_local: %v", err)
	}
	var p client.PartitionInfo
	if err := json.Unmarshal([]byte(stdout), &p); err != nil {
		t.Fatalf("unmarshal move output %q: %v", stdout, err)
	}
	if p.Tier != "cold_local" || p.Events != 1 || p.Bytes <= 0 {
		t.Fatalf("unexpected partition after move: %+v", p)
	}

	stdout, _, err = runCmd(t, "--server", baseURL, "--format", "json", "partitions", "move", "main", "2026-10-01", "--to", "hot")
	if err != nil {
		t.Fatalf("partitions move -> hot: %v", err)
	}
	if err := json.Unmarshal([]byte(stdout), &p); err != nil {
		t.Fatalf("unmarshal reverse move output %q: %v", stdout, err)
	}
	if p.Tier != "hot" {
		t.Fatalf("expected tier hot after reverse move, got %+v", p)
	}

	// Verify lynxdb indexes reports local_hot_bytes and local_cold_bytes.
	idxOut, _, err := runCmd(t, "--server", baseURL, "--format", "json", "indexes")
	if err != nil {
		t.Fatalf("indexes: %v", err)
	}
	var idx client.IndexInfo
	if err := json.Unmarshal([]byte(idxOut), &idx); err != nil {
		t.Fatalf("unmarshal indexes %q: %v", idxOut, err)
	}
	if idx.LocalHotBytes <= 0 || idx.LocalColdBytes != 0 {
		t.Fatalf("unexpected index tier bytes: %+v", idx)
	}
}
