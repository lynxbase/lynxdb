package s3

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestGetRangeAccountsForDiscardedPrefix(t *testing.T) {
	for _, proxied := range []bool{false, true} {
		t.Run(fmt.Sprintf("proxied=%v", proxied), func(t *testing.T) {
			const size = 1 << 20
			const requested = 8 << 10
			payload := bytes.Repeat([]byte{0xA7}, size)
			copy(payload[size-requested:], bytes.Repeat([]byte{0xB9}, requested))
			for _, status := range []int{206, 200} {
				t.Run(strconv.Itoa(status), func(t *testing.T) {
					var sent, requests atomic.Int64
					complete := make(chan struct{}, 1)
					proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						requests.Add(1)
						if r.Header.Get("Range") != fmt.Sprintf("bytes=%d-%d", size-requested, size-1) {
							t.Errorf("unexpected Range %q", r.Header.Get("Range"))
						}
						body := payload
						if status == 206 {
							body = payload[size-requested:]
							w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", size-requested, size-1, size))
						}
						w.Header().Set("Content-Length", strconv.Itoa(len(body)))
						w.WriteHeader(status)
						n, err := w.Write(body)
						sent.Add(int64(n))
						if err != nil {
							t.Errorf("server write: %v", err)
						}
						complete <- struct{}{}
					}))
					defer proxy.Close()
					st := &objstore.IOStats{}
					ctx := objstore.WithIOStats(context.Background(), st)
					cfg := Config{Bucket: "range-bucket", Endpoint: proxy.URL, Region: "eu-north-1", AccessKeyID: "AKIA_MOCK", SecretAccessKey: "SECRET_MOCK"}
					if proxied {
						cfg.Endpoint = "http://s3.mock.internal"
						cfg.Resolver = staticIPResolver{ips: []net.IPAddr{{IP: net.ParseIP("10.254.0.1")}}}
					}
					client, err := New(ctx, cfg)
					if err != nil {
						t.Fatal(err)
					}
					defer client.Close()
					u, err := url.Parse(proxy.URL)
					if err != nil {
						t.Fatal(err)
					}
					client.useProxy = proxied
					if proxied {
						client.transport.Proxy = http.ProxyURL(u)
					}
					dst := make([]byte, requested)
					n, err := client.GetRange(ctx, "fixture", objstore.ByteRange{Offset: size - requested, Length: requested}, dst, objstore.GetOptions{})
					if err != nil || n != requested || !bytes.Equal(dst, payload[size-requested:]) {
						t.Fatalf("invalid result n=%d err=%v", n, err)
					}
					<-complete
					expectedSent := int64(requested)
					if status == 200 {
						expectedSent = size
					}
					got := st.Snapshot()
					var instanceBytes int64
					for _, n := range client.MetricsSnapshot().S3BytesFetched {
						instanceBytes += n
					}
					t.Logf("instance bytes=%d", instanceBytes)
					if instanceBytes != sent.Load() {
						t.Errorf("instance metric %d differs from response body %d", instanceBytes, sent.Load())
					}
					t.Logf("HTTP %d: server body bytes=%d requests=%d exact returned bytes=%d query S3BytesFetched=%d S3GetsTotal=%d retries=%d", status, sent.Load(), requests.Load(), n, got.S3BytesFetched, got.S3GetsTotal, got.S3RetriesTotal)
					if sent.Load() != expectedSent || requests.Load() != 1 || got.S3GetsTotal != 1 || got.S3RetriesTotal != 0 {
						t.Fatal("unexpected fixture statistics")
					}
					if got.S3BytesFetched != sent.Load() {
						t.Errorf("fetched byte metric %d differs from body %d", got.S3BytesFetched, sent.Load())
					}
				})
			}
		})
	}
}
