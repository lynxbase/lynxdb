package s3

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestClientCopyObjectSingleAndMultipart(t *testing.T) {
	var (
		mu          sync.Mutex
		copySources []string
		copyRanges  []string
		completed   bool
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodPut && r.Header.Get("X-Amz-Copy-Source") != "" && q.Get("uploadId") == "":
			mu.Lock()
			copySources = append(copySources, r.Header.Get("X-Amz-Copy-Source"))
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<CopyObjectResult><ETag>"copied-single-etag"</ETag></CopyObjectResult>`)
		case r.Method == http.MethodPost && q.Has("uploads"):
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<InitiateMultipartUploadResult><UploadId>up-123</UploadId></InitiateMultipartUploadResult>`)
		case r.Method == http.MethodPut && q.Get("uploadId") == "up-123" && r.Header.Get("X-Amz-Copy-Source") != "":
			mu.Lock()
			copyRanges = append(copyRanges, r.Header.Get("X-Amz-Copy-Source-Range"))
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			_, _ = fmt.Fprintf(w, `<CopyPartResult><ETag>"part-%s"</ETag></CopyPartResult>`, q.Get("partNumber"))
		case r.Method == http.MethodPost && q.Get("uploadId") == "up-123":
			mu.Lock()
			completed = true
			mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, `<CompleteMultipartUploadResult><ETag>"copied-mp-etag-2"</ETag></CompleteMultipartUploadResult>`)
		default:
			http.Error(w, "unexpected request: "+r.Method+" "+r.URL.String(), http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	c, err := New(t.Context(), Config{
		URI:             "s3://dst-bucket/backup",
		Endpoint:        srv.URL,
		Region:          "eu-north-1",
		ForcePathStyle:  true,
		AccessKeyID:     "AKIAIOSFODNN7EXAMPLE",
		SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	// Single-shot server-side CopyObject.
	meta, err := c.CopyObject(t.Context(), "src-bucket", "indexes/abc/parts/01.part", "parts/01.part", objstore.CopyOptions{
		SourceSize:  1024,
		SourceETag:  "src-etag",
		ContentType: "application/octet-stream",
	})
	if err != nil {
		t.Fatalf("CopyObject single: %v", err)
	}
	if meta.ETag != "copied-single-etag" || meta.Size != 1024 {
		t.Fatalf("single copy meta = %+v", meta)
	}
	if len(copySources) != 1 || copySources[0] != "/src-bucket/indexes/abc/parts/01.part" {
		t.Fatalf("copySources = %v", copySources)
	}

	// Multipart UploadPartCopy (> singleCopyMaxBytes).
	bigSize := int64(singleCopyMaxBytes + copyPartBytes)
	mpMeta, err := c.CopyObject(t.Context(), "src-bucket", "indexes/abc/parts/big.part", "parts/big.part", objstore.CopyOptions{
		SourceSize:  bigSize,
		ContentType: "application/octet-stream",
	})
	if err != nil {
		t.Fatalf("CopyObject multipart: %v", err)
	}
	if mpMeta.ETag != "copied-mp-etag-2" || mpMeta.Size != bigSize {
		t.Fatalf("multipart copy meta = %+v", mpMeta)
	}
	if !completed || len(copyRanges) < 2 || !strings.HasPrefix(copyRanges[0], "bytes=") {
		t.Fatalf("multipart copy ranges=%v completed=%v", copyRanges, completed)
	}
}
