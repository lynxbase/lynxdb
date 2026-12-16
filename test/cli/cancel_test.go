//go:build clitest

package cli_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestQueryInterruption(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		poll, signal bool
	}{
		{"timeout at promotion", false, false}, {"timeout during poll", true, false},
		{"interrupt request", false, true}, {"interrupt poll", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ready := make(chan struct{})
			stopped := make(chan struct{})
			var started, finished sync.Once
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case "POST":
					var req struct{ Wait float64 }
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
						t.Error(err)
						return
					}
					if !tc.poll {
						if tc.signal {
							started.Do(func() { close(ready) })
							<-r.Context().Done()
							finished.Do(func() { close(stopped) })
							return
						}
						if req.Wait <= 0 || req.Wait > 0.15 {
							t.Errorf("wait %v", req.Wait)
							return
						}
						time.Sleep(time.Duration(req.Wait * float64(time.Second)))
					}
					w.WriteHeader(202)
					fmt.Fprint(w, `{"data":{"type":"job","job_id":"qry_test","status":"running"}}`)
				case "GET":
					started.Do(func() { close(ready) })
					fmt.Fprint(w, `{"data":{"job_id":"qry_test","status":"running"}}`)
				case "DELETE":
					if r.URL.Path != "/api/v1/query/jobs/qry_test" {
						t.Errorf("wrong target %s", r.URL.Path)
					}
					finished.Do(func() { close(stopped) })
					fmt.Fprint(w, `{"data":{"job_id":"qry_test","status":"canceled","canceled":true}}`)
				}
			}))
			defer srv.Close()
			args := []string{"--server", srv.URL, "query", "source=main | stats count()"}
			if tc.signal {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, lynxdbBin, args...)
				cmd.Env = cleanEnv(t.TempDir())
				var stderr strings.Builder
				cmd.Stderr = &stderr
				if err := cmd.Start(); err != nil {
					t.Fatal(err)
				}
				select {
				case <-ready:
				case <-ctx.Done():
					t.Fatal("query never started")
				}
				if err := cmd.Process.Signal(os.Interrupt); err != nil {
					t.Fatal(err)
				}
				if err := cmd.Wait(); err == nil || cmd.ProcessState.ExitCode() != 130 {
					t.Fatalf("signal: %v %s", err, stderr.String())
				}
			} else {
				r := runLynxDB(t, append(args, "--timeout", "150ms")...)
				if r.ExitCode != 5 || !strings.Contains(r.Stderr, "timed out after 150ms; job qry_test was canceled") {
					t.Fatalf("timeout: %+v", r)
				}
			}
			select {
			case <-stopped:
			case <-time.After(time.Second):
				t.Fatal("server did not see cancellation")
			}
		})
	}
}

func TestJobsCancelResult(t *testing.T) {
	t.Parallel()
	for status, want := range map[string]string{"canceling": "still stopping", "done": "already finished (done)", "error": "already finished (error)", "canceled": "was canceled"} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprintf(w, `{"data":{"job_id":"qry_test","status":%q,"canceled":%t}}`, status, status == "canceled")
		}))
		got := runLynxDB(t, "--server", srv.URL, "jobs", "qry_test", "--cancel")
		srv.Close()
		if got.ExitCode != 0 || !strings.Contains(got.Stderr, want) {
			t.Errorf("%s: %+v", status, got)
		}
	}
}

func TestInterruptIdleQueryInput(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, lynxdbBin, "query", "source=main | stats count()", "--file", "-")
	cmd.Env = cleanEnv(t.TempDir())
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	// Fill more than a pipe buffer so the child must start reading. Leave
	// the write end open and send no more data.
	if _, err := io.WriteString(in, strings.Repeat("{\"n\":1}\n", 65536)); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err == nil || cmd.ProcessState.ExitCode() != 130 {
		t.Fatalf("signal while waiting for input: %v", err)
	}
}
