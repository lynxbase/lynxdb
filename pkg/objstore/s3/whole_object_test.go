package s3

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestGetWholeObjectBeyondBufferedResponseLimit(t *testing.T) {
	// Distinct trailing bytes reveal a silently truncated but successful GET.
	payload := bytes.Repeat([]byte("abcd"), 8<<20)
	payload = append(payload, []byte("complete-object")...)
	var gets atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get("Range") != "" {
			t.Errorf("expected a whole-object GET, got %s Range=%q", r.Method, r.Header.Get("Range"))
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		gets.Add(1)
		w.Header().Set("ETag", "\"complete\"")
		if r.Header.Get("If-Match") != "\"complete\"" {
			t.Errorf("unexpected If-Match: %q", r.Header.Get("If-Match"))
		}
		if r.URL.Path == "/bucket/chunked" {
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
		} else {
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		}
		_, _ = w.Write(payload)
	}))
	defer srv.Close()
	client, err := New(t.Context(), Config{
		Bucket: "bucket", Endpoint: srv.URL, Region: "us-east-1",
		ForcePathStyle: true, Anonymous: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for _, key := range []string{"known-length", "chunked"} {
		t.Run(key, func(t *testing.T) {
			before := gets.Load()
			stats := &objstore.IOStats{}
			ctx := objstore.WithIOStats(t.Context(), stats)
			got, meta, err := objstore.GetObject(ctx, client, key, objstore.GetOptions{IfMatchETag: "complete"})
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, payload) || meta.Size != int64(len(payload)) || meta.ETag != "complete" {
				t.Fatalf("got %d bytes, size %d, ETag %q; want %d bytes and complete ETag", len(got), meta.Size, meta.ETag, len(payload))
			}
			if stats.S3BytesFetched.Load() != int64(len(payload)) || stats.S3GetsTotal.Load() != 1 {
				t.Fatalf("unexpected IO stats: %+v", stats.Snapshot())
			}
			if gets.Load()-before != 1 {
				t.Fatal("expected one GET")
			}
		})
	}
}

func TestBufferedResponseLimitRejectsOverflow(t *testing.T) {
	const limit = 16
	var gets atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gets.Add(1)
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		size := limit
		if r.URL.Path == "/bucket/overflow" {
			size++
		}
		_, _ = w.Write(bytes.Repeat([]byte("x"), size))
	}))
	defer srv.Close()
	client, err := New(t.Context(), Config{
		Bucket: "bucket", Endpoint: srv.URL, Region: "us-east-1",
		ForcePathStyle: true, Anonymous: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	got, _, err := client.doBufferedRequestWithLimit(t.Context(), http.MethodGet, "exact", "", nil, nil, client.emptyPayloadHash(), limit)
	if err != nil || len(got) != limit {
		t.Fatalf("exact limit: got %d bytes, err=%v", len(got), err)
	}
	got, _, err = client.doBufferedRequestWithLimit(t.Context(), http.MethodGet, "overflow", "", nil, nil, client.emptyPayloadHash(), limit)
	if err == nil || !strings.Contains(err.Error(), "16-byte buffer limit") || got != nil {
		t.Fatalf("overflow: got %d bytes, err=%v", len(got), err)
	}
	if gets.Load() != 2 {
		t.Fatalf("got %d requests, want 2", gets.Load())
	}
}

func TestGetMaxBytesKnownAndChunked(t *testing.T) {
	payload := []byte("complete object")
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("ETag", "\"complete\"")
		if r.URL.Path == "/bucket/chunked" {
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
		} else {
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		}
		_, _ = w.Write(payload)
	}))
	defer srv.Close()
	client, err := New(t.Context(), Config{
		Bucket: "bucket", Endpoint: srv.URL, Region: "us-east-1",
		ForcePathStyle: true, Anonymous: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for _, key := range []string{"known", "chunked"} {
		t.Run(key, func(t *testing.T) {
			for _, limit := range []int64{0, int64(len(payload)), int64(len(payload) - 1)} {
				before := requests.Load()
				got, meta, err := client.Get(t.Context(), key, objstore.GetOptions{MaxBytes: limit})
				if limit > 0 && limit < int64(len(payload)) {
					if !errors.Is(err, objstore.ErrObjectTooLarge) || got != nil {
						t.Fatalf("limit %d: body=%q err=%v", limit, got, err)
					}
				} else if err != nil || !bytes.Equal(got, payload) || meta.Size != int64(len(payload)) {
					t.Fatalf("limit %d: body=%q meta=%+v err=%v", limit, got, meta, err)
				}
				if requests.Load()-before != 1 {
					t.Fatalf("limit %d: expected exactly one request", limit)
				}
			}
		})
	}
}

func TestReadBufferedResponseStopsAtLimit(t *testing.T) {
	for _, tc := range []struct {
		name     string
		length   int64
		wantRead int
	}{
		{"known oversized", 1 << 40, 0},
		{"chunked oversized", -1, 17},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := strings.NewReader(strings.Repeat("x", 64))
			body := io.NopCloser(reader)
			resp := &http.Response{ContentLength: tc.length, Body: body}
			got, err := readBufferedResponse(resp, 16)
			if !errors.Is(err, objstore.ErrObjectTooLarge) || got != nil || 64-reader.Len() != tc.wantRead {
				t.Fatalf("got %d bytes, err=%v, read %d; want error and %d bytes read", len(got), err, 64-reader.Len(), tc.wantRead)
			}
		})
	}
}
