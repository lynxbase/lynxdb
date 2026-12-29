package objstore_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

func TestParseContentRange(t *testing.T) {
	start, end, total, ok := objstore.ParseContentRange("bytes 100-199/500")
	if !ok || start != 100 || end != 199 || total != 500 {
		t.Fatalf("got (%d,%d,%d,%v), want (100,199,500,true)", start, end, total, ok)
	}
	for _, bad := range []string{"", "bytes 0-10/*", "items 0-10/20", "bytes 10-5/20", "bytes 0-20/20"} {
		if _, _, _, ok := objstore.ParseContentRange(bad); ok {
			t.Fatalf("expected invalid Content-Range for %q", bad)
		}
	}
}

func TestMemStoreAndS3GetTail(t *testing.T) {
	payload := bytes.Repeat([]byte("0123456789abcdef"), 1024) // 16 KiB
	ms := objstore.NewMemStore()
	defer ms.Close()
	meta, err := ms.Put(t.Context(), "part.parquet", bytes.NewReader(payload), objstore.PutOptions{ContentLength: int64(len(payload))})
	if err != nil {
		t.Fatalf("Put: %v", err)
	}

	tail, gotMeta, err := objstore.GetTail(t.Context(), ms, "part.parquet", 256, objstore.GetOptions{IfMatchETag: meta.ETag})
	if err != nil {
		t.Fatalf("MemStore GetTail: %v", err)
	}
	if gotMeta.Size != int64(len(payload)) || gotMeta.ETag != meta.ETag || !bytes.Equal(tail, payload[len(payload)-256:]) {
		t.Fatalf("MemStore GetTail mismatch: meta=%+v len=%d", gotMeta, len(tail))
	}

	// Test S3 Client.GetTail with zero HEAD calls via httptest.
	var headCalls, getCalls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			headCalls++
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			getCalls++
			rng := r.Header.Get("Range")
			if !strings.HasPrefix(rng, "bytes=-") {
				t.Errorf("unexpected Range header: %q", rng)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			n, _ := strconv.ParseInt(strings.TrimPrefix(rng, "bytes=-"), 10, 64)
			if n > int64(len(payload)) {
				n = int64(len(payload))
			}
			start := int64(len(payload)) - n
			w.Header().Set("ETag", `"tail-etag-1"`)
			w.Header().Set("Content-Range", "bytes "+strconv.FormatInt(start, 10)+"-"+strconv.FormatInt(int64(len(payload)-1), 10)+"/"+strconv.FormatInt(int64(len(payload)), 10))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[start:])
		}
	}))
	defer srv.Close()

	cli, err := s3.New(t.Context(), s3.Config{
		Bucket:         "test-bucket",
		Endpoint:       srv.URL,
		Region:         "us-east-1",
		ForcePathStyle: true,
		Anonymous:      true,
	})
	if err != nil {
		t.Fatalf("s3.New: %v", err)
	}
	defer cli.Close()

	s3Tail, s3Meta, err := cli.GetTail(t.Context(), "part.parquet", 512, objstore.GetOptions{})
	if err != nil {
		t.Fatalf("s3.GetTail: %v", err)
	}
	if headCalls != 0 || getCalls != 1 {
		t.Fatalf("calls: head=%d get=%d, want head=0 get=1", headCalls, getCalls)
	}
	if s3Meta.Size != int64(len(payload)) || s3Meta.ETag != "tail-etag-1" || !bytes.Equal(s3Tail, payload[len(payload)-512:]) {
		t.Fatalf("s3.GetTail mismatch: meta=%+v len=%d", s3Meta, len(s3Tail))
	}
}

func TestS3RangeIgnoringGatewayTail(t *testing.T) {
	for _, chunked := range []bool{false, true} {
		for _, n := range []int{0, 7, 8192, 20000, 32769, 65561, 131101} {
			const window = 32769
			data := make([]byte, n)
			for i := range data {
				data[i] = byte(i ^ i>>9 ^ i>>16)
			}
			t.Run(strconv.FormatBool(chunked)+"/"+strconv.Itoa(n), func(t *testing.T) {
				var calls atomic.Int32
				s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodHead && r.URL.Path != "/test/obj" {
						w.WriteHeader(http.StatusOK)
						return
					}
					calls.Add(1)
					if r.Method != "GET" || r.Header.Get("Range") != "bytes=-32769" || r.Header.Get("If-Match") != `"v1"` {
						t.Errorf("unexpected request: %s %v", r.Method, r.Header)
					}
					w.Header().Set("ETag", `"v1"`)
					if !chunked {
						w.Header().Set("Content-Length", strconv.Itoa(n))
					}
					w.WriteHeader(200)
					if chunked {
						w.(http.Flusher).Flush()
					}
					_, _ = w.Write(data)
				}))
				defer s.Close()
				c, err := s3.New(t.Context(), s3.Config{Bucket: "test", Endpoint: s.URL, ForcePathStyle: true, Anonymous: true})
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				var stats objstore.IOStats
				got, meta, err := c.GetTail(objstore.WithIOStats(t.Context(), &stats), "obj", window, objstore.GetOptions{IfMatchETag: "v1"})
				if calls.Load() != 1 || stats.S3GetsTotal.Load() != 1 || stats.S3BytesFetched.Load() != int64(n) {
					t.Fatalf("requests=%d io=%+v", calls.Load(), stats.Snapshot())
				}
				if err != nil || meta.Size != int64(n) || meta.ETag != "v1" || !bytes.Equal(got, data[max(0, n-window):]) || cap(got) > window {
					t.Fatalf("len=%d cap=%d size=%d tag=%s err=%v", len(got), cap(got), meta.Size, meta.ETag, err)
				}
			})
		}
	}
}

func TestTailPinnedAndShortPartial(t *testing.T) {
	for _, chunk := range []bool{false, true} {
		t.Run(strconv.FormatBool(chunk), func(t *testing.T) {
			var prefixCalls, extraCalls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodHead {
					return
				}
				if r.Header.Get("If-Match") != `"v1"` {
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
				w.Header().Set("ETag", `"v1"`)
				body := "abc"
				switch r.URL.Path {
				case "/test/capped":
					w.Header().Set("Content-Range", "bytes 7-9/10")
				case "/test/prefix":
					prefixCalls.Add(1)
					w.Header().Set("Content-Range", "bytes 0-2/10")
				case "/test/extra":
					extraCalls.Add(1)
					w.Header().Set("Content-Range", "bytes 7-9/10")
					body = "abcd"
				default:
					w.Header().Set("Content-Range", "bytes 0-2/3")
				}
				if !chunk {
					w.Header().Set("Content-Length", strconv.Itoa(len(body)))
				}
				w.WriteHeader(http.StatusPartialContent)
				if chunk {
					w.(http.Flusher).Flush()
				}
				_, _ = w.Write([]byte(body))
			}))
			defer srv.Close()
			client, err := s3.New(t.Context(), s3.Config{Bucket: "test", Endpoint: srv.URL, ForcePathStyle: true, Anonymous: true})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			b, m, err := client.GetTail(t.Context(), "obj", 7, objstore.GetOptions{IfMatchETag: "v1"})
			if err != nil || string(b) != "abc" || m.Size != 3 || m.ETag != "v1" {
				t.Fatalf("body=%q meta=%+v err=%v", b, m, err)
			}
			b, m, err = client.GetTail(t.Context(), "capped", 7, objstore.GetOptions{IfMatchETag: "v1"})
			if err != nil || string(b) != "abc" || m.Size != 10 {
				t.Fatalf("short suffix: %q %+v %v", b, m, err)
			}
			if _, _, err := client.GetTail(t.Context(), "prefix", 7, objstore.GetOptions{IfMatchETag: "v1"}); !errors.Is(err, objstore.ErrInvalidRange) || prefixCalls.Load() != 1 {
				t.Fatalf("prefix is not a suffix: calls=%d err=%v", prefixCalls.Load(), err)
			}
			if _, _, err := client.GetTail(t.Context(), "extra", 7, objstore.GetOptions{IfMatchETag: "v1"}); !errors.Is(err, objstore.ErrInvalidRange) || extraCalls.Load() != 1 {
				t.Fatalf("extra bytes past suffix: calls=%d err=%v", extraCalls.Load(), err)
			}
			if _, _, err := client.GetTail(t.Context(), "obj", 7, objstore.GetOptions{IfMatchETag: "v0"}); !errors.Is(err, objstore.ErrPreconditionFailed) {
				t.Fatalf("stale ETag: %v", err)
			}
			if _, _, err := client.GetTail(t.Context(), "obj", 0, objstore.GetOptions{}); !errors.Is(err, objstore.ErrInvalidRange) {
				t.Fatalf("zero window: %v", err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if _, _, err := client.GetTail(ctx, "obj", 7, objstore.GetOptions{}); !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled: %v", err)
			}
		})
	}
}
