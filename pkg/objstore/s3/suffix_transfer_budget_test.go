package s3

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestTailTransferBudget(t *testing.T) {
	// The transport bound is independent from how many bytes the caller keeps.
	const limit = 2*8192 + 19
	const window = 11
	for _, size := range []int{0, 7, window, 8192, limit, limit + 1, limit + 100} {
		for _, chunked := range []bool{false, true} {
			t.Run(strconv.Itoa(size)+"/chunked="+strconv.FormatBool(chunked), func(t *testing.T) {
				data := make([]byte, size)
				for i := range data {
					data[i] = byte(i ^ i>>9)
				}
				r := bytes.NewReader(data)
				declared := int64(size)
				if chunked {
					declared = -1
				}
				resp := &http.Response{ContentLength: declared, Body: io.NopCloser(r)}
				got, fetched, err := readResponseTail(resp, window, limit)
				consumed := size - r.Len()
				if size > limit {
					want := 0
					if chunked {
						want = limit + 1
					}
					if !errors.Is(err, objstore.ErrObjectTooLarge) || consumed != want || got != nil {
						t.Fatalf("over limit: read=%d want=%d err=%v", consumed, want, err)
					}
					return
				}
				if err != nil || fetched != int64(size) || consumed != size || cap(got) > window || !bytes.Equal(got, data[max(0, size-window):]) {
					t.Fatalf("read=%d fetched=%d len=%d cap=%d err=%v", consumed, fetched, len(got), cap(got), err)
				}
			})
		}
	}
	resp := &http.Response{ContentLength: 10, Body: io.NopCloser(bytes.NewReader([]byte("12345678")))}
	if _, _, err := readResponseTail(resp, 3, 10); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated suffix: %v", err)
	}
}

func TestTailCancelInFlight(t *testing.T) {
	started := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("partial"))
		w.(http.Flusher).Flush()
		close(started)
		<-r.Context().Done()
	}))
	defer srv.Close()
	cli, err := New(t.Context(), Config{Bucket: "test", Endpoint: srv.URL, Region: "us-east-1", ForcePathStyle: true, Anonymous: true})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, _, err := cli.GetTail(ctx, "object", 3, objstore.GetOptions{}); done <- err }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("request never started")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("in-flight cancel: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("request did not finish after cancellation")
	}
}
