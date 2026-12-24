package objstore_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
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
