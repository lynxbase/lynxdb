package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestGetRangeProxyFullResponse(t *testing.T) {
	t.Parallel()
	payload := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !r.URL.IsAbs() || r.Method != http.MethodGet {
			t.Errorf("expected proxy GET, got %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch r.URL.Path {
		case "/range-bucket/partial":
			if got := r.Header.Get("Range"); got != "bytes=10-14" {
				t.Errorf("Range = %q", got)
			}
			w.Header().Set("Content-Range", "bytes 10-14/36")
			w.Header().Set("Content-Length", "5")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[10:15])
		case "/range-bucket/chunked":
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			_, _ = w.Write(payload)
		default:
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		}
	}))
	defer proxy.Close()

	ctx := context.Background()
	client, err := New(ctx, Config{
		Bucket:          "range-bucket",
		Endpoint:        "http://s3.mock.internal",
		Region:          "eu-north-1",
		AccessKeyID:     "AKIA_MOCK",
		SecretAccessKey: "SECRET_MOCK",
		Resolver:        staticIPResolver{ips: []net.IPAddr{{IP: net.ParseIP("10.254.0.1")}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	proxyURL, err := url.Parse(proxy.URL)
	if err != nil {
		t.Fatal(err)
	}
	// Select the real HTTP transport fallback without process-wide proxy
	// environment changes or net/http's cached ProxyFromEnvironment values.
	client.useProxy = true
	client.transport.Proxy = http.ProxyURL(proxyURL)

	for _, tc := range []struct {
		key            string
		offset, length int64
		want           string
		short          bool
	}{
		{"partial", 10, 5, "abcde", false},
		{"full", 0, 5, "01234", false},
		{"full", 10, 5, "abcde", false},
		{"chunked", 10, 5, "abcde", false},
		{"full", 31, 5, "vwxyz", false},
		{"full", 34, 5, "yz", true},
		{"full", 40, 5, "", true},
	} {
		t.Run(fmt.Sprintf("%s/%d/%d", tc.key, tc.offset, tc.length), func(t *testing.T) {
			dst := make([]byte, tc.length)
			n, err := client.GetRange(ctx, tc.key, objstore.ByteRange{Offset: tc.offset, Length: tc.length}, dst, objstore.GetOptions{})
			if tc.short {
				if !errors.Is(err, objstore.ErrShortRead) {
					t.Fatalf("got n=%d err=%v, want ErrShortRead", n, err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if n != len(tc.want) || !bytes.Equal(dst[:n], []byte(tc.want)) {
				t.Fatalf("got n=%d bytes=%q, want %q", n, dst[:n], tc.want)
			}
		})
	}
}
