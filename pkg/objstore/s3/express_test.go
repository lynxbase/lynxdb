package s3

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestParseExpressBucketAZAndAddressing(t *testing.T) {
	az, ok := parseExpressBucketAZ("lynxdb-wal--eun1-az1--x-s3")
	if !ok || az != "eun1-az1" {
		t.Fatalf("az=%q ok=%v want eun1-az1/true", az, ok)
	}
	if _, ok := parseExpressBucketAZ("regular-bucket"); ok {
		t.Fatal("regular bucket falsely parsed as S3EOZ")
	}
	addr, err := resolveEndpointAddressing("lynxdb-wal--eun1-az1--x-s3", "eu-north-1", "", false)
	if err != nil {
		t.Fatal(err)
	}
	wantHost := "lynxdb-wal--eun1-az1--x-s3.s3express-eun1-az1.eu-north-1.amazonaws.com"
	if addr.dialHost != wantHost || addr.pathStyle {
		t.Fatalf("addr=%+v want dialHost=%s pathStyle=false", addr, wantHost)
	}
}

func TestExpressSessionAuthAndDataPlane(t *testing.T) {
	var sessionCalls atomic.Int32
	var putSawExpressToken atomic.Bool
	var deleteSawCRC32C atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Query().Has("session") {
			sessionCalls.Add(1)
			if !strings.Contains(r.Header.Get("Authorization"), "/eu-north-1/s3express/aws4_request") {
				http.Error(w, "bad service in CreateSession", http.StatusForbidden)
				return
			}
			exp := time.Now().UTC().Add(5 * time.Minute).Format(time.RFC3339)
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<CreateSessionResult><Credentials>` +
				`<AccessKeyId>ASIAEXPRESS</AccessKeyId>` +
				`<SecretAccessKey>secret-express</SecretAccessKey>` +
				`<SessionToken>tok-express-123</SessionToken>` +
				`<Expiration>` + exp + `</Expiration>` +
				`</Credentials></CreateSessionResult>`))
			return
		}
		if r.Header.Get("X-Amz-S3session-Token") == "tok-express-123" &&
			strings.Contains(r.Header.Get("Authorization"), "/eu-north-1/s3express/aws4_request") {
			if r.Method == http.MethodPut {
				putSawExpressToken.Store(true)
				w.Header().Set("ETag", `"etag1"`)
				if crc := r.Header.Get("X-Amz-Checksum-Crc32c"); crc != "" {
					w.Header().Set("X-Amz-Checksum-Crc32c", crc)
				}
				w.WriteHeader(http.StatusOK)
				return
			}
			if r.Method == http.MethodPost && r.URL.Query().Has("delete") {
				if r.Header.Get("X-Amz-Checksum-Crc32c") != "" && r.Header.Get("Content-MD5") == "" {
					deleteSawCRC32C.Store(true)
				}
				w.Header().Set("Content-Type", "application/xml")
				_, _ = w.Write([]byte(`<DeleteResult></DeleteResult>`))
				return
			}
		}
		http.Error(w, "unauthorized", http.StatusForbidden)
	}))
	defer srv.Close()

	client, err := New(context.Background(), Config{
		Bucket:          "lynxdb-wal--eun1-az1--x-s3",
		Endpoint:        srv.URL,
		Region:          "eu-north-1",
		ForcePathStyle:  true,
		AccessKeyID:     "AKIAIAMBASE",
		SecretAccessKey: "base-secret",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ctx := context.Background()
	if _, err := client.PutIfNoneMatch(ctx, "_wal/0000000000000001-00000000000000000001.lwal",
		bytes.NewReader([]byte("hello")), objstore.PutOptions{IfNoneMatch: true, ContentLength: 5}); err != nil {
		t.Fatalf("PutIfNoneMatch failed: %v", err)
	}
	if err := client.DeleteBatch(ctx, []string{"_wal/0000000000000001-00000000000000000001.lwal"}); err != nil {
		t.Fatalf("DeleteBatch failed: %v", err)
	}
	if sessionCalls.Load() != 1 {
		t.Fatalf("CreateSession calls=%d want 1 (cached)", sessionCalls.Load())
	}
	if !putSawExpressToken.Load() {
		t.Fatal("PUT did not send X-Amz-S3session-Token with s3express SigV4")
	}
	if !deleteSawCRC32C.Load() {
		t.Fatal("DeleteBatch did not use X-Amz-Checksum-Crc32c without Content-MD5")
	}
}
