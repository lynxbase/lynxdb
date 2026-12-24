package s3

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

type mockS3Object struct {
	data         []byte
	etag         string
	crc32c       string
	lastModified time.Time
}

type mockMultipart struct {
	key         string
	useCRC32C   bool
	parts       map[int]mockS3Object
	aborted     bool
	contentType string
}

// mockS3Server implements an in-process S3-compatible HTTP/1.1 & TLS server
// supporting range GETs, conditional PUTs, ListObjectsV2 pagination, multipart
// uploads/aborts, x-amz-bucket-region headers, and fault-injection hooks.
type mockS3Server struct {
	bucket string
	region string

	mu          sync.RWMutex
	objects     map[string]mockS3Object
	uploads     map[string]*mockMultipart
	seq         uint64
	abortsTotal atomic.Int64
	reqsTotal   atomic.Int64
	protosSeen  sync.Map

	intercept atomic.Pointer[mockInterceptFunc]
}

type mockInterceptFunc func(w http.ResponseWriter, r *http.Request, backendIP string) bool

func (m *mockS3Server) setIntercept(fn mockInterceptFunc) {
	if fn == nil {
		m.intercept.Store(nil)

		return
	}
	m.intercept.Store(&fn)
}

func newMockS3Server(bucket, region string) *mockS3Server {
	return &mockS3Server{
		bucket:  bucket,
		region:  region,
		objects: make(map[string]mockS3Object),
		uploads: make(map[string]*mockMultipart),
	}
}

func (m *mockS3Server) handlerForIP(backendIP string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.reqsTotal.Add(1)
		m.protosSeen.Store(r.Proto, true)
		w.Header().Set("X-Amz-Bucket-Region", m.region)
		w.Header().Set("X-Amz-Request-Id", "req-mock")

		if fn := m.intercept.Load(); fn != nil && (*fn)(w, r, backendIP) {
			return
		}
		m.serveS3(w, r)
	})
}

func (m *mockS3Server) extractKey(r *http.Request) (bucketOk bool, key string) {
	p := strings.TrimPrefix(r.URL.Path, "/")
	if strings.HasPrefix(r.Host, m.bucket+".") {
		return true, p
	}
	if p == m.bucket {
		return true, ""
	}
	if strings.HasPrefix(p, m.bucket+"/") {
		return true, strings.TrimPrefix(p, m.bucket+"/")
	}

	return false, ""
}

func (m *mockS3Server) serveS3(w http.ResponseWriter, r *http.Request) {
	ok, key := m.extractKey(r)
	if !ok {
		m.writeError(w, http.StatusNotFound, "NoSuchBucket", "bucket not found")

		return
	}

	q := r.URL.Query()

	// Bucket-level operations.
	if key == "" {
		switch r.Method {
		case http.MethodHead:
			w.WriteHeader(http.StatusOK)
		case http.MethodPut:
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			if q.Get("list-type") == "2" {
				m.handleListV2(w, q.Get("prefix"), q.Get("start-after"), q.Get("continuation-token"))

				return
			}
			w.WriteHeader(http.StatusOK)
		case http.MethodPost:
			if _, hasDelete := q["delete"]; hasDelete {
				m.handleDeleteBatch(w, r)

				return
			}
			w.WriteHeader(http.StatusMethodNotAllowed)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}

		return
	}

	// Multipart operations.
	if _, hasUploads := q["uploads"]; hasUploads && r.Method == http.MethodPost {
		m.mu.Lock()
		m.seq++
		uid := fmt.Sprintf("upload-%d", m.seq)
		m.uploads[uid] = &mockMultipart{
			key:         key,
			useCRC32C:   r.Header.Get("X-Amz-Checksum-Algorithm") == "CRC32C",
			parts:       make(map[int]mockS3Object),
			contentType: r.Header.Get("Content-Type"),
		}
		m.mu.Unlock()
		w.WriteHeader(http.StatusOK)
		fmt.Fprintf(w, `<InitiateMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key><UploadId>%s</UploadId></InitiateMultipartUploadResult>`,
			m.bucket, key, uid)

		return
	}

	if uid := q.Get("uploadId"); uid != "" {
		switch r.Method {
		case http.MethodPut:
			partNum, _ := strconv.Atoi(q.Get("partNumber"))
			data, err := io.ReadAll(r.Body)
			if err != nil {
				m.writeError(w, http.StatusBadRequest, "IncompleteBody", err.Error())

				return
			}
			crcB64 := FormatCRC32CBase64(ChecksumCRC32C(data))
			if sent := r.Header.Get("X-Amz-Checksum-Crc32c"); sent != "" && sent != crcB64 {
				m.writeError(w, http.StatusBadRequest, "BadDigest", "crc32c mismatch")

				return
			}
			m.mu.Lock()
			up, exists := m.uploads[uid]
			if !exists || up.aborted {
				m.mu.Unlock()
				m.writeError(w, http.StatusNotFound, "NoSuchUpload", "no such upload")

				return
			}
			m.seq++
			etag := fmt.Sprintf("part-%d-%d", partNum, m.seq)
			up.parts[partNum] = mockS3Object{data: data, etag: etag, crc32c: crcB64}
			m.mu.Unlock()
			w.Header().Set("ETag", `"`+etag+`"`)
			w.Header().Set("X-Amz-Checksum-Crc32c", crcB64)
			w.WriteHeader(http.StatusOK)
		case http.MethodPost:
			body, _ := io.ReadAll(r.Body)
			var reqXML struct {
				Parts []struct {
					PartNumber int    `xml:"PartNumber"`
					ETag       string `xml:"ETag"`
				} `xml:"Part"`
			}
			if err := xml.Unmarshal(body, &reqXML); err != nil {
				m.writeError(w, http.StatusBadRequest, "MalformedXML", err.Error())

				return
			}
			m.mu.Lock()
			up, exists := m.uploads[uid]
			if !exists || up.aborted {
				m.mu.Unlock()
				m.writeError(w, http.StatusNotFound, "NoSuchUpload", "no such upload")

				return
			}
			existingObj, keyExists := m.objects[key]
			if r.Header.Get("If-None-Match") == "*" && keyExists {
				m.mu.Unlock()
				m.writeError(w, http.StatusPreconditionFailed, "PreconditionFailed", "key exists")

				return
			}
			if ifm := r.Header.Get("If-Match"); ifm != "" {
				if !keyExists || objstore.NormalizeETag(ifm) != existingObj.etag {
					m.mu.Unlock()
					m.writeError(w, http.StatusPreconditionFailed, "PreconditionFailed", "etag mismatch")

					return
				}
			}
			var combined []byte
			for _, p := range reqXML.Parts {
				mp, ok := up.parts[p.PartNumber]
				if !ok || mp.etag != objstore.NormalizeETag(p.ETag) {
					m.mu.Unlock()
					m.writeError(w, http.StatusBadRequest, "InvalidPart", "invalid part")

					return
				}
				combined = append(combined, mp.data...)
			}
			m.seq++
			etag := fmt.Sprintf("mp-etag-%d", m.seq)
			m.objects[key] = mockS3Object{
				data:         combined,
				etag:         etag,
				lastModified: time.Now().UTC().Truncate(time.Second),
			}
			delete(m.uploads, uid)
			m.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			fmt.Fprintf(w, `<CompleteMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key><ETag>"%s"</ETag></CompleteMultipartUploadResult>`,
				m.bucket, key, etag)
		case http.MethodDelete:
			m.mu.Lock()
			if up, ok := m.uploads[uid]; ok {
				up.aborted = true
				delete(m.uploads, uid)
			}
			m.mu.Unlock()
			m.abortsTotal.Add(1)
			w.WriteHeader(http.StatusNoContent)
		}

		return
	}

	// Single-object operations.
	switch r.Method {
	case http.MethodPut:
		data, err := io.ReadAll(r.Body)
		if err != nil {
			m.writeError(w, http.StatusBadRequest, "IncompleteBody", err.Error())

			return
		}
		crcB64 := FormatCRC32CBase64(ChecksumCRC32C(data))
		if sent := r.Header.Get("X-Amz-Checksum-Crc32c"); sent != "" && sent != crcB64 {
			m.writeError(w, http.StatusBadRequest, "BadDigest", "crc32c mismatch")

			return
		}
		m.mu.Lock()
		existing, exists := m.objects[key]
		if r.Header.Get("If-None-Match") == "*" && exists {
			m.mu.Unlock()
			m.writeError(w, http.StatusPreconditionFailed, "PreconditionFailed", "object already exists")

			return
		}
		if ifm := r.Header.Get("If-Match"); ifm != "" {
			if !exists || objstore.NormalizeETag(ifm) != existing.etag {
				m.mu.Unlock()
				m.writeError(w, http.StatusPreconditionFailed, "PreconditionFailed", "etag mismatch")

				return
			}
		}
		m.seq++
		etag := fmt.Sprintf("etag-%d", m.seq)
		now := time.Now().UTC().Truncate(time.Second)
		m.objects[key] = mockS3Object{
			data:         data,
			etag:         etag,
			crc32c:       crcB64,
			lastModified: now,
		}
		m.mu.Unlock()

		w.Header().Set("ETag", `"`+etag+`"`)
		w.Header().Set("X-Amz-Checksum-Crc32c", crcB64)
		w.Header().Set("Last-Modified", now.Format(http.TimeFormat))
		w.WriteHeader(http.StatusOK)

	case http.MethodHead:
		m.mu.RLock()
		obj, exists := m.objects[key]
		m.mu.RUnlock()
		if !exists {
			w.WriteHeader(http.StatusNotFound)

			return
		}
		w.Header().Set("ETag", `"`+obj.etag+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
		w.Header().Set("Last-Modified", obj.lastModified.Format(http.TimeFormat))
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		m.mu.RLock()
		obj, exists := m.objects[key]
		m.mu.RUnlock()
		if !exists {
			m.writeError(w, http.StatusNotFound, "NoSuchKey", "key not found")

			return
		}
		if ifm := r.Header.Get("If-Match"); ifm != "" && objstore.NormalizeETag(ifm) != obj.etag {
			m.writeError(w, http.StatusPreconditionFailed, "PreconditionFailed", "etag mismatch")

			return
		}
		w.Header().Set("ETag", `"`+obj.etag+`"`)
		w.Header().Set("Last-Modified", obj.lastModified.Format(http.TimeFormat))

		rng := r.Header.Get("Range")
		if !strings.HasPrefix(rng, "bytes=") {
			w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(obj.data)

			return
		}
		spec := strings.TrimPrefix(rng, "bytes=")
		dash := strings.IndexByte(spec, '-')
		start, _ := strconv.ParseInt(spec[:dash], 10, 64)
		end, _ := strconv.ParseInt(spec[dash+1:], 10, 64)
		size := int64(len(obj.data))
		if start >= size {
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)

			return
		}
		if end >= size {
			end = size - 1
		}
		slice := obj.data[start : end+1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
		w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(slice)

	case http.MethodDelete:
		m.mu.Lock()
		delete(m.objects, key)
		m.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}
}

func (m *mockS3Server) handleDeleteBatch(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		m.writeError(w, http.StatusBadRequest, "IncompleteBody", err.Error())

		return
	}
	var req struct {
		Objects []struct {
			Key string `xml:"Key"`
		} `xml:"Object"`
	}
	if err := xml.Unmarshal(body, &req); err != nil {
		m.writeError(w, http.StatusBadRequest, "MalformedXML", err.Error())

		return
	}
	m.mu.Lock()
	for _, obj := range req.Objects {
		delete(m.objects, obj.Key)
	}
	m.mu.Unlock()
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`<DeleteResult></DeleteResult>`))
}

func (m *mockS3Server) handleListV2(w http.ResponseWriter, prefix, startAfter, token string) {
	m.mu.RLock()
	keys := make([]string, 0, len(m.objects))
	for k := range m.objects {
		if strings.HasPrefix(k, prefix) && (startAfter == "" || k > startAfter) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)

	startIdx := 0
	if token != "" {
		startIdx, _ = strconv.Atoi(token)
	}
	const pageSize = 2 // force multi-page pagination coverage
	endIdx := min(len(keys), startIdx+pageSize)
	truncated := endIdx < len(keys)

	var b bytes.Buffer
	b.WriteString(`<ListBucketResult>`)
	if truncated {
		fmt.Fprintf(&b, `<IsTruncated>true</IsTruncated><NextContinuationToken>%d</NextContinuationToken>`, endIdx)
	} else {
		b.WriteString(`<IsTruncated>false</IsTruncated>`)
	}
	for _, k := range keys[startIdx:endIdx] {
		obj := m.objects[k]
		fmt.Fprintf(&b, `<Contents><Key>%s</Key><Size>%d</Size><ETag>"%s"</ETag><LastModified>%s</LastModified></Contents>`,
			k, len(obj.data), obj.etag, obj.lastModified.Format(time.RFC3339))
	}
	b.WriteString(`</ListBucketResult>`)
	m.mu.RUnlock()

	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(b.Bytes())
}

func (m *mockS3Server) writeError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	fmt.Fprintf(w, `<Error><Code>%s</Code><Message>%s</Message><RequestId>req-mock</RequestId></Error>`, code, msg)
}

type staticIPResolver struct {
	ips []net.IPAddr
}

func (r staticIPResolver) LookupIPAddr(_ context.Context, _ string) ([]net.IPAddr, error) {
	return r.ips, nil
}

// multiIPCluster runs N independent httptest servers mapped to logical IPs
// 10.254.0.1 .. 10.254.0.N so the 64-IP DNS pool, unhealthy failover, and
// distinct-IP tail hedging execute deterministically on both macOS and Linux.
type multiIPCluster struct {
	mock    *mockS3Server
	servers []*httptest.Server
	ipToSrv map[string]string
	ips     []net.IPAddr
	tlsCfg  *tls.Config
	scheme  string
}

func newMultiIPCluster(t *testing.T, mock *mockS3Server, numIPs int, useTLS bool) *multiIPCluster {
	t.Helper()
	cl := &multiIPCluster{
		mock:    mock,
		ipToSrv: make(map[string]string, numIPs),
		scheme:  "http",
	}
	if useTLS {
		cl.scheme = "https"
	}
	for i := 1; i <= numIPs; i++ {
		logicalIP := fmt.Sprintf("10.254.0.%d", i)
		var srv *httptest.Server
		if useTLS {
			srv = httptest.NewUnstartedServer(mock.handlerForIP(logicalIP))
			srv.EnableHTTP2 = true // verify client refuses HTTP/2 ALPN even when server advertises h2
			srv.StartTLS()
			if cl.tlsCfg == nil {
				cl.tlsCfg = srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
				cl.tlsCfg.InsecureSkipVerify = true
			}
		} else {
			srv = httptest.NewServer(mock.handlerForIP(logicalIP))
		}
		cl.servers = append(cl.servers, srv)
		cl.ipToSrv[logicalIP] = srv.Listener.Addr().String()
		cl.ips = append(cl.ips, net.IPAddr{IP: net.ParseIP(logicalIP)})
	}
	t.Cleanup(func() {
		for _, srv := range cl.servers {
			srv.Close()
		}
	})

	return cl
}

func (cl *multiIPCluster) dialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	realAddr, ok := cl.ipToSrv[host]
	if !ok {
		return nil, fmt.Errorf("simulated unreachable IP %s", host)
	}
	var d net.Dialer

	return d.DialContext(ctx, network, realAddr)
}

func TestS3ClientCRUDConditionalRegionAndHTTP1OnlyTLS(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	mock := newMockS3Server("lynxdb-test", "eu-north-1")
	cluster := newMultiIPCluster(t, mock, 4, true)

	// Configure empty Region to verify automatic HEAD x-amz-bucket-region discovery,
	// TLS HTTP/1.1-only enforcement against an h2-capable server, and URI prefix scoping.
	client, err := New(ctx, Config{
		URI:             "s3://lynxdb-test/tenant-a/",
		Endpoint:        "https://s3.mock.internal",
		Region:          "",
		AccessKeyID:     "AKIA_MOCK",
		SecretAccessKey: "SECRET_MOCK",
		TLSConfig:       cluster.tlsCfg,
		Resolver:        staticIPResolver{ips: cluster.ips},
		DialContext:     cluster.dialContext,
	})
	if err != nil {
		t.Fatalf("New client: %v", err)
	}
	defer client.Close()

	if got := client.Region(); got != "eu-north-1" {
		t.Fatalf("auto-discovered region = %q, want eu-north-1", got)
	}

	payload1 := []byte("manifest-v1-payload-bytes-0123456789")
	m1, err := client.PutIfNoneMatch(ctx, "manifest/0001.manifest", bytes.NewReader(payload1), objstore.PutOptions{
		ContentType:   "application/octet-stream",
		CRC32C:        ChecksumCRC32C(payload1),
		HasCRC32C:     true,
		ContentLength: int64(len(payload1)),
	})
	if err != nil {
		t.Fatalf("PutIfNoneMatch initial: %v", err)
	}

	// Duplicate PutIfNoneMatch fails immediately without retries.
	reqsBefore := mock.reqsTotal.Load()
	_, err = client.PutIfNoneMatch(ctx, "manifest/0001.manifest", bytes.NewReader(payload1), objstore.PutOptions{})
	if !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("duplicate PutIfNoneMatch: got %v, want ErrPreconditionFailed", err)
	}
	if delta := mock.reqsTotal.Load() - reqsBefore; delta != 1 {
		t.Fatalf("412 PreconditionFailed must not retry: observed %d HTTP requests, want 1", delta)
	}

	// Stale PutIfMatch fails immediately; valid PutIfMatch succeeds.
	_, err = client.PutIfMatch(ctx, "manifest/0001.manifest", "wrong-etag", strings.NewReader("v2"), objstore.PutOptions{})
	if !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("stale PutIfMatch: got %v, want ErrPreconditionFailed", err)
	}

	payload2 := []byte("manifest-v2-updated-payload-ABCDEFGHIJ")
	m2, err := client.PutIfMatch(ctx, "manifest/0001.manifest", m1.ETag, bytes.NewReader(payload2), objstore.PutOptions{})
	if err != nil {
		t.Fatalf("valid PutIfMatch: %v", err)
	}

	// GetRange with stale ETag returns ErrPreconditionFailed immediately without retry.
	dst := make([]byte, 10)
	reqsBefore = mock.reqsTotal.Load()
	_, err = client.GetRange(ctx, "manifest/0001.manifest", objstore.ByteRange{Offset: 28, Length: 10}, dst, objstore.GetOptions{
		IfMatchETag: m1.ETag,
	})
	if !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("GetRange stale ETag: got %v, want ErrPreconditionFailed", err)
	}
	if delta := mock.reqsTotal.Load() - reqsBefore; delta != 1 {
		t.Fatalf("GetRange 412 must not retry: observed %d HTTP requests, want 1", delta)
	}

	n, err := client.GetRange(ctx, "manifest/0001.manifest", objstore.ByteRange{Offset: 28, Length: 10}, dst, objstore.GetOptions{
		IfMatchETag: m2.ETag,
	})
	if err != nil || n != 10 || string(dst) != "ABCDEFGHIJ" {
		t.Fatalf("GetRange valid: n=%d err=%v dst=%q", n, err, string(dst))
	}

	// Verify multi-page ListObjectsV2 pagination and prefix stripping.
	for i := range 5 {
		k := fmt.Sprintf("parts/%04d.part", i)
		if _, err := client.Put(ctx, k, strings.NewReader(fmt.Sprintf("part-%d", i)), objstore.PutOptions{}); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}
	var listed []string
	if err := client.List(ctx, "parts/", func(om objstore.ObjectMeta) error {
		listed = append(listed, om.Key)

		return nil
	}); err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(listed) != 5 || listed[0] != "parts/0000.part" || listed[4] != "parts/0004.part" {
		t.Fatalf("unexpected paginated List output: %v", listed)
	}

	var listedAfter []string
	if err := client.ListAfter(ctx, "parts/", "parts/0002.part", func(om objstore.ObjectMeta) error {
		listedAfter = append(listedAfter, om.Key)

		return nil
	}); err != nil {
		t.Fatalf("ListAfter: %v", err)
	}
	if len(listedAfter) != 2 || listedAfter[0] != "parts/0003.part" || listedAfter[1] != "parts/0004.part" {
		t.Fatalf("unexpected ListAfter output: %v", listedAfter)
	}

	gotAll, gotMeta, err := client.Get(ctx, "parts/0003.part", objstore.GetOptions{Class: objstore.ClassMetadata})
	if err != nil || string(gotAll) != "part-3" || gotMeta.ETag == "" {
		t.Fatalf("Get: (%q, %+v, %v)", gotAll, gotMeta, err)
	}

	head, err := client.Head(ctx, "parts/0002.part")
	if err != nil || head.Size != 6 {
		t.Fatalf("Head: meta=%+v err=%v", head, err)
	}
	if err := client.Delete(ctx, "parts/0002.part"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := client.Head(ctx, "parts/0002.part"); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("Head after Delete: got %v, want ErrNotFound", err)
	}
	if err := client.DeleteBatch(ctx, []string{"parts/0003.part", "parts/0004.part"}); err != nil {
		t.Fatalf("DeleteBatch: %v", err)
	}
	for _, k := range []string{"parts/0003.part", "parts/0004.part"} {
		if _, err := client.Head(ctx, k); !errors.Is(err, objstore.ErrNotFound) {
			t.Fatalf("Head %s after DeleteBatch: got %v, want ErrNotFound", k, err)
		}
	}

	// Confirm HTTP/2 was never negotiated over TLS despite EnableHTTP2=true on server.
	if _, sawH2 := mock.protosSeen.Load("HTTP/2.0"); sawH2 {
		t.Fatal("S3 transport negotiated HTTP/2.0; must enforce HTTP/1.1 only")
	}
	if _, sawH1 := mock.protosSeen.Load("HTTP/1.1"); !sawH1 {
		t.Fatal("expected HTTP/1.1 requests")
	}
}

func TestAIMDSlowDownStormAndRecovery(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	mock := newMockS3Server("aimd-bucket", "eu-north-1")
	cluster := newMultiIPCluster(t, mock, 4, false)

	const blobSize = 256 << 10
	blob := make([]byte, blobSize)
	for i := range blob {
		blob[i] = byte((i * 17) ^ (i >> 8))
	}

	var stormActive atomic.Bool
	var reqSeq atomic.Uint64
	mock.setIntercept(func(w http.ResponseWriter, r *http.Request, _ string) bool {
		if !stormActive.Load() || r.Method != http.MethodGet {
			return false
		}
		// Deterministic 20% 503 SlowDown storm across concurrent range reads.
		if reqSeq.Add(1)%5 == 0 {
			mock.writeError(w, http.StatusServiceUnavailable, "SlowDown", "Please reduce your request rate.")

			return true
		}

		return false
	})

	client, err := New(ctx, Config{
		Bucket:          "aimd-bucket",
		Endpoint:        "http://s3.mock.internal",
		Region:          "eu-north-1",
		AccessKeyID:     "AKIA_MOCK",
		SecretAccessKey: "SECRET_MOCK",
		MaxInflightGets: 32,
		HedgeEnabled:    true,
		HedgePauseOn503: 10 * time.Second,
		BaseBackoff:     2 * time.Millisecond,
		MaxBackoff:      15 * time.Millisecond,
		Resolver:        staticIPResolver{ips: cluster.ips},
		DialContext:     cluster.dialContext,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	if _, err := client.Put(ctx, "data.part", bytes.NewReader(blob), objstore.PutOptions{}); err != nil {
		t.Fatal(err)
	}

	st := &objstore.IOStats{}
	stormCtx := objstore.WithIOStats(ctx, st)
	stormActive.Store(true)

	var wg sync.WaitGroup
	for worker := range 16 {
		wg.Add(1)
		go func(wID int) {
			defer wg.Done()
			buf := make([]byte, 4096)
			for iter := range 10 {
				off := int64(((wID*10 + iter) * 4096) % (blobSize - 4096))
				n, gerr := client.GetRange(stormCtx, "data.part", objstore.ByteRange{Offset: off, Length: 4096}, buf, objstore.GetOptions{})
				if gerr != nil {
					t.Errorf("GetRange under 503 storm failed: %v", gerr)

					return
				}
				if n != 4096 || !bytes.Equal(buf, blob[off:off+4096]) {
					t.Errorf("corrupt bytes read at offset %d", off)

					return
				}
			}
		}(worker)
	}
	wg.Wait()

	throttledLimit := client.AIMDLimit()
	if throttledLimit >= 32 {
		t.Fatalf("expected AIMD to cut concurrency below 32 during 503 storm, got %d", throttledLimit)
	}
	if throttledLimit < defaultAIMDFloor {
		t.Fatalf("AIMD dropped below floor %d: got %d", defaultAIMDFloor, throttledLimit)
	}
	if !client.sched.IsHedgePaused() {
		t.Fatal("expected tail hedging to pause for 10s after 503 SlowDown")
	}
	if st.S3RetriesTotal.Load() == 0 {
		t.Fatal("expected IOStats.S3RetriesTotal > 0 during 503 storm")
	}

	// Stop 503 storm and verify additive AIMD recovery (+1 per 50 consecutive 2xx).
	stormActive.Store(false)
	needed2xx := (32 - throttledLimit) * defaultAIMDRecovery2xx
	buf := make([]byte, 64)
	for range needed2xx {
		if _, err := client.GetRange(ctx, "data.part", objstore.ByteRange{Offset: 0, Length: 64}, buf, objstore.GetOptions{}); err != nil {
			t.Fatalf("recovery GetRange: %v", err)
		}
	}
	if got := client.AIMDLimit(); got != 32 {
		t.Fatalf("expected AIMD to recover additively back to 32, got %d", got)
	}
}

func TestTailHedgeDistinctIPStallReductionAndZeroLeaks(t *testing.T) {
	// Not parallel so runtime.NumGoroutine() baseline check is deterministic.
	ctx := context.Background()

	mock := newMockS3Server("hedge-bucket", "eu-north-1")
	cluster := newMultiIPCluster(t, mock, 4, false)

	payload := bytes.Repeat([]byte("lynxdb-tail-hedge-payload-"), 256)
	const degradedIP = "10.254.0.1"
	var (
		injectStall   atomic.Bool
		degradedHits  atomic.Int64
		stalledConns  atomic.Int64
		canceledStall atomic.Int64
	)

	mock.setIntercept(func(w http.ResponseWriter, r *http.Request, backendIP string) bool {
		if !injectStall.Load() || r.Method != http.MethodGet || backendIP != degradedIP {
			return false
		}
		// 10.254.0.1 receives 25% of round-robin traffic across the 4-IP ring;
		// stalling every 12th hit on 10.254.0.1 injects ~2% overall 2s tail stalls
		// while alternate IPs (10.254.0.2..4) respond immediately (< 2ms).
		if degradedHits.Add(1)%12 == 1 {
			stalledConns.Add(1)
			timer := time.NewTimer(2 * time.Second)
			defer timer.Stop()
			select {
			case <-r.Context().Done():
				canceledStall.Add(1)

				return true
			case <-timer.C:
			}
		}

		return false
	})

	preClientGoroutines := runtime.NumGoroutine()

	client, err := New(ctx, Config{
		Bucket:          "hedge-bucket",
		Endpoint:        "http://s3.mock.internal",
		Region:          "eu-north-1",
		AccessKeyID:     "AKIA_MOCK",
		SecretAccessKey: "SECRET_MOCK",
		HedgeEnabled:    true,
		HedgeMinDelay:   150 * time.Millisecond,
		Resolver:        staticIPResolver{ips: cluster.ips},
		DialContext:     cluster.dialContext,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	if _, err := client.Put(ctx, "block.part", bytes.NewReader(payload), objstore.PutOptions{}); err != nil {
		t.Fatal(err)
	}

	countIdleH1Conns := func() int {
		r := client.pool.ring.Load()
		if r == nil {
			return 0
		}
		var total int
		for _, slot := range r.slots {
			slot.h1Idle.mu.Lock()
			total += len(slot.h1Idle.conns)
			slot.h1Idle.mu.Unlock()
		}

		return total
	}

	// Warm up TTFB histogram and 16-way keep-alive connection pool across all 4 IPs.
	startWarm := make(chan struct{})
	var warmReady, warmWG sync.WaitGroup
	for range 16 {
		warmReady.Add(1)
		warmWG.Add(1)
		go func() {
			defer warmWG.Done()
			warmBuf := make([]byte, 1024)
			warmReady.Done()
			<-startWarm
			for range 4 {
				if _, err := client.GetRange(ctx, "block.part", objstore.ByteRange{Offset: 0, Length: 1024}, warmBuf, objstore.GetOptions{}); err != nil {
					t.Errorf("warm GetRange: %v", err)

					return
				}
			}
		}()
	}
	warmReady.Wait()
	close(startWarm)
	warmWG.Wait()

	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	baseNonIdleGoroutines := runtime.NumGoroutine() - countIdleH1Conns()

	st := &objstore.IOStats{}
	hCtx := objstore.WithIOStats(ctx, st)
	injectStall.Store(true)
	reqsBefore := mock.reqsTotal.Load()

	const totalReads = 200 // 4 injected 2s stalls (2%)
	latencies := make([]time.Duration, totalReads)
	var latMu sync.Mutex

	var wg sync.WaitGroup
	sem := make(chan struct{}, 16)
	for i := range totalReads {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()
			buf := make([]byte, 1024)
			t0 := time.Now()
			n, gerr := client.GetRange(hCtx, "block.part", objstore.ByteRange{Offset: 0, Length: 1024}, buf, objstore.GetOptions{})
			elapsed := time.Since(t0)
			if gerr != nil || n != 1024 || !bytes.Equal(buf, payload[:1024]) {
				t.Errorf("GetRange %d failed: n=%d err=%v", idx, n, gerr)

				return
			}
			latMu.Lock()
			latencies[idx] = elapsed
			latMu.Unlock()
		}(i)
	}
	wg.Wait()

	slices.Sort(latencies)
	p99 := latencies[int(float64(totalReads)*0.99)]
	maxLat := latencies[totalReads-1]

	// Without hedging, 2% 2s stalls produce p99 >= 2000ms. With hedging at 150ms,
	// hedged reads finish in < 230ms (< 80ms after the 150ms hedge trigger, >= 8x < 2000ms).
	if p99 > 300*time.Millisecond || maxLat > 350*time.Millisecond {
		t.Fatalf("expected hedged p99 <= 300ms (>= 5x under 2000ms stall), got p99=%v max=%v", p99, maxLat)
	}
	if client.HedgesWon() == 0 || st.S3HedgesWon.Load() == 0 {
		t.Fatalf("expected hedges to win on 2s stalls: won=%d stats=%d", client.HedgesWon(), st.S3HedgesWon.Load())
	}

	totalWireGets := mock.reqsTotal.Load() - reqsBefore
	extraRatio := float64(totalWireGets-totalReads) / float64(totalReads)
	if extraRatio > 0.05 {
		t.Fatalf("extra hedged GET rate = %.2f%%, must be <= 5.0%%", extraRatio*100)
	}

	// Verify primary stalled sockets were canceled promptly and zero non-keepalive
	// goroutines leaked (each pooled idle h1Conn has 1 httptest.Server conn.serve goroutine).
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		nonIdle := runtime.NumGoroutine() - countIdleH1Conns()
		if canceledStall.Load() >= stalledConns.Load() && nonIdle <= baseNonIdleGoroutines+2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if canceledStall.Load() < stalledConns.Load() {
		t.Fatalf("stalled primary sockets not canceled: stalled=%d canceled=%d", stalledConns.Load(), canceledStall.Load())
	}
	if curNonIdle := runtime.NumGoroutine() - countIdleH1Conns(); curNonIdle-baseNonIdleGoroutines > 2 {
		t.Fatalf("goroutine leak detected after hedged burst: baseNonIdle=%d curNonIdle=%d (idleConns=%d)",
			baseNonIdleGoroutines, curNonIdle, countIdleH1Conns())
	}

	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for _, srv := range cluster.servers {
		srv.CloseClientConnections()
	}
	deadline = time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && runtime.NumGoroutine() > preClientGoroutines+2 {
		time.Sleep(10 * time.Millisecond)
	}
	if leaked := runtime.NumGoroutine() - preClientGoroutines; leaked > 2 {
		t.Fatalf("goroutine leak after client.Close: preClient=%d current=%d", preClientGoroutines, runtime.NumGoroutine())
	}
}

func TestMidBodyTCPResetUnhealthyIPFailoverAndMaxConnAge(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	mock := newMockS3Server("resilience-bucket", "eu-north-1")
	cluster := newMultiIPCluster(t, mock, 3, false)
	// Inject a dead 4th IP into DNS ring to verify 15s unhealthy mark + immediate failover.
	ipsWithDead := append([]net.IPAddr{{IP: net.ParseIP("10.254.0.99")}}, cluster.ips...)

	payload := make([]byte, 128<<10)
	for i := range payload {
		payload[i] = byte(i * 7)
	}

	var resetCount atomic.Int64
	mock.setIntercept(func(w http.ResponseWriter, r *http.Request, _ string) bool {
		if r.Method == http.MethodGet && resetCount.Add(1) == 1 {
			// Write 206 headers claiming 128 KiB, flush 16 KiB, then abruptly close raw TCP socket.
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(payload)-1, len(payload)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[:16<<10])
			if hj, ok := w.(http.Hijacker); ok {
				conn, _, herr := hj.Hijack()
				if herr == nil {
					_ = conn.Close()

					return true
				}
			}
		}

		return false
	})

	var clockMu sync.Mutex
	curNow := time.Date(2026, 12, 23, 16, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()

		return curNow
	}

	var dialsTotal atomic.Int64
	countingDial := func(dctx context.Context, network, addr string) (net.Conn, error) {
		dialsTotal.Add(1)

		return cluster.dialContext(dctx, network, addr)
	}

	client, err := New(ctx, Config{
		Bucket:          "resilience-bucket",
		Endpoint:        "http://s3.mock.internal",
		Region:          "eu-north-1",
		AccessKeyID:     "AKIA_MOCK",
		SecretAccessKey: "SECRET_MOCK",
		MaxConnAge:      120 * time.Second,
		BaseBackoff:     time.Millisecond,
		MaxBackoff:      5 * time.Millisecond,
		Resolver:        staticIPResolver{ips: ipsWithDead},
		DialContext:     countingDial,
		NowFn:           nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	if _, err := client.Put(ctx, "chunk.part", bytes.NewReader(payload), objstore.PutOptions{}); err != nil {
		t.Fatalf("Put (failing over past dead IP): %v", err)
	}

	dst := make([]byte, len(payload))
	n, err := client.GetRange(ctx, "chunk.part", objstore.ByteRange{Offset: 0, Length: int64(len(payload))}, dst, objstore.GetOptions{})
	if err != nil || n != len(payload) || !bytes.Equal(dst, payload) {
		t.Fatalf("GetRange recovery after mid-body TCP reset failed: n=%d err=%v", n, err)
	}

	// Verify maxConnAge = 120s retires connections on return to idle so fresh dials occur.
	dialsBeforeExpiry := dialsTotal.Load()
	clockMu.Lock()
	curNow = curNow.Add(125 * time.Second)
	clockMu.Unlock()

	for range 6 {
		if _, err := client.GetRange(ctx, "chunk.part", objstore.ByteRange{Offset: 0, Length: 64}, dst[:64], objstore.GetOptions{}); err != nil {
			t.Fatalf("GetRange after maxConnAge expiry: %v", err)
		}
	}
	if dialsTotal.Load() <= dialsBeforeExpiry {
		t.Fatalf("expected aged connections (>= 120s) to retire on idle and trigger fresh dials; dials stayed at %d", dialsBeforeExpiry)
	}
}

func TestMultipartUploadConditionalErrorsAndCancelAbort(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	mock := newMockS3Server("mp-bucket", "eu-north-1")
	cluster := newMultiIPCluster(t, mock, 2, false)

	// Use 256 KiB single-put threshold and 64 KiB parts in this unit test to
	// exercise parallel multipart assembly, mem.Budget charging, embedded 200-OK
	// XML errors, and automatic AbortMultipartUpload on cancellation quickly.
	// (Full > 64 MiB streaming is also exercised in TestMinIOIntegration below.)
	client, err := New(ctx, Config{
		Bucket:             "mp-bucket",
		Endpoint:           "http://s3.mock.internal",
		Region:             "eu-north-1",
		AccessKeyID:        "AKIA_MOCK",
		SecretAccessKey:    "SECRET_MOCK",
		SinglePutMaxBytes:  256 << 10,
		MultipartPartBytes: 64 << 10,
		MultipartWorkers:   4,
		Resolver:           staticIPResolver{ips: cluster.ips},
		DialContext:        cluster.dialContext,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	largeData := make([]byte, 600<<10) // 10 multipart chunks
	for i := range largeData {
		largeData[i] = byte(rand.IntN(256))
	}

	budget := mem.NewBudget(512<<10, nil)
	bCtx := mem.WithBudget(ctx, budget)

	meta, err := client.PutIfNoneMatch(bCtx, "big.part", bytes.NewReader(largeData), objstore.PutOptions{})
	if err != nil {
		t.Fatalf("multipart PutIfNoneMatch: %v", err)
	}
	if meta.Size != int64(len(largeData)) {
		t.Fatalf("size = %d, want %d", meta.Size, len(largeData))
	}
	if budget.Used() != 0 {
		t.Fatalf("expected mem.Budget used bytes to return to 0 after multipart upload, got %d", budget.Used())
	}

	got := make([]byte, len(largeData))
	if _, err := client.GetRange(ctx, "big.part", objstore.ByteRange{Offset: 0, Length: int64(len(largeData))}, got, objstore.GetOptions{}); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, largeData) {
		t.Fatal("multipart downloaded payload mismatch")
	}

	// Duplicate multipart PutIfNoneMatch returns ErrPreconditionFailed and aborts upload.
	_, err = client.PutIfNoneMatch(ctx, "big.part", bytes.NewReader(largeData), objstore.PutOptions{})
	if !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("duplicate multipart PutIfNoneMatch: got %v, want ErrPreconditionFailed", err)
	}

	// Test asynchronous 200-OK XML <Error><Code>PreconditionFailed</Code></Error> on CompleteMultipartUpload.
	var inject200Err atomic.Bool
	mock.setIntercept(func(w http.ResponseWriter, r *http.Request, _ string) bool {
		if inject200Err.Load() && r.Method == http.MethodPost && r.URL.Query().Get("uploadId") != "" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you specified did not hold</Message></Error>`))

			return true
		}

		return false
	})
	inject200Err.Store(true)
	_, err = client.PutIfMatch(ctx, "big.part", meta.ETag, bytes.NewReader(largeData), objstore.PutOptions{})
	if !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("200-OK XML Error PreconditionFailed: got %v, want ErrPreconditionFailed", err)
	}
	inject200Err.Store(false)

	// Test automatic AbortMultipartUpload when caller cancels context mid-upload.
	abortsBefore := mock.abortsTotal.Load()
	cancelCtx, cancel := context.WithCancel(ctx)
	pr, pw := io.Pipe()
	go func() {
		_, _ = pw.Write(largeData[:128<<10])
		time.Sleep(20 * time.Millisecond)
		cancel()
		_ = pw.CloseWithError(context.Canceled)
	}()

	_, err = client.Put(cancelCtx, "aborted.part", pr, objstore.PutOptions{ContentLength: 2 << 20})
	if err == nil {
		t.Fatal("expected canceled multipart upload to fail")
	}
	if mock.abortsTotal.Load() <= abortsBefore {
		t.Fatalf("expected AbortMultipartUpload on context cancellation (aborts before=%d after=%d)",
			abortsBefore, mock.abortsTotal.Load())
	}
}

func TestMinIOIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping MinIO container integration test in -short mode")
	}
	testcontainers.SkipIfProviderIsNotHealthy(t)

	ctx := context.Background()
	req := testcontainers.ContainerRequest{
		Image:        "pgsty/minio:RELEASE.2026-08-04T00-00-00Z",
		Cmd:          []string{"server", "/data"},
		ExposedPorts: []string{"9000/tcp"},
		Env: map[string]string{
			"MINIO_ROOT_USER":     "minioadmin",
			"MINIO_ROOT_PASSWORD": "minioadmin123",
		},
		WaitingFor: wait.ForHTTP("/minio/health/live").WithPort("9000/tcp").WithStartupTimeout(60 * time.Second),
	}
	ctr, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		t.Fatalf("start MinIO container: %v", err)
	}
	t.Cleanup(func() {
		_ = testcontainers.TerminateContainer(ctr)
	})

	endpoint, err := ctr.Endpoint(ctx, "http")
	if err != nil {
		t.Fatalf("MinIO endpoint: %v", err)
	}

	client, err := New(ctx, Config{
		URI:             "s3://lynxdb-it/it-prefix/",
		Endpoint:        endpoint,
		Region:          "us-east-1",
		AccessKeyID:     "minioadmin",
		SecretAccessKey: "minioadmin123",
	})
	if err != nil {
		t.Fatalf("New MinIO client: %v", err)
	}
	defer client.Close()

	// Create bucket on MinIO using signed PUT /lynxdb-it.
	if _, _, err := client.doBufferedRequest(ctx, http.MethodPut, "", "", nil, nil, client.emptyPayloadHash()); err != nil {
		t.Fatalf("CreateBucket on MinIO: %v", err)
	}

	// 1. PutIfNoneMatch & PutIfMatch CAS + CRC32C validation.
	manifest1 := []byte("LXMF-v1-initial-manifest-bytes")
	m1, err := client.PutIfNoneMatch(ctx, "manifest/0001.manifest", bytes.NewReader(manifest1), objstore.PutOptions{
		ContentType: "application/octet-stream",
		CRC32C:      ChecksumCRC32C(manifest1),
		HasCRC32C:   true,
	})
	if err != nil {
		t.Fatalf("MinIO PutIfNoneMatch: %v", err)
	}
	if _, err := client.PutIfNoneMatch(ctx, "manifest/0001.manifest", bytes.NewReader(manifest1), objstore.PutOptions{}); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("MinIO duplicate PutIfNoneMatch: got %v, want ErrPreconditionFailed", err)
	}
	if _, err := client.PutIfMatch(ctx, "manifest/0001.manifest", "deadbeef", strings.NewReader("bad"), objstore.PutOptions{}); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("MinIO stale PutIfMatch: got %v, want ErrPreconditionFailed", err)
	}
	manifest2 := []byte("LXMF-v1-cas-updated-manifest-bytes-v2")
	m2, err := client.PutIfMatch(ctx, "manifest/0001.manifest", m1.ETag, bytes.NewReader(manifest2), objstore.PutOptions{})
	if err != nil {
		t.Fatalf("MinIO valid PutIfMatch: %v", err)
	}

	buf := make([]byte, len(manifest2))
	if _, err := client.GetRange(ctx, "manifest/0001.manifest", objstore.ByteRange{Offset: 0, Length: int64(len(manifest2))}, buf, objstore.GetOptions{IfMatchETag: m2.ETag}); err != nil {
		t.Fatalf("MinIO GetRange: %v", err)
	}
	if !bytes.Equal(buf, manifest2) {
		t.Fatal("MinIO manifest payload mismatch")
	}

	// 2. Streaming MultipartPut (> 64 MiB: 66 MiB across 5 x 16 MiB parts) + boundary GetRange.
	const mpSize = 66 << 20
	mpPayload := make([]byte, mpSize)
	for i := 0; i < mpSize; i += 4096 {
		mpPayload[i] = byte((i >> 12) * 37)
		mpPayload[i+4095] = byte((i >> 12) ^ 0xa5)
	}

	mpMeta, err := client.Put(ctx, "parts/large-66mb.part", bytes.NewReader(mpPayload), objstore.PutOptions{
		ContentLength: mpSize,
	})
	if err != nil {
		t.Fatalf("MinIO 66 MiB MultipartPut: %v", err)
	}
	if mpMeta.Size != mpSize {
		t.Fatalf("MinIO MultipartPut size = %d, want %d", mpMeta.Size, mpSize)
	}

	head, err := client.Head(ctx, "parts/large-66mb.part")
	if err != nil || head.Size != mpSize {
		t.Fatalf("MinIO Head 66 MiB: meta=%+v err=%v", head, err)
	}

	// Verify range read straddling the 16 MiB part boundary [16 MiB - 4 KiB, 16 MiB + 4 KiB).
	const boundaryOff = (16 << 20) - 4096
	boundaryBuf := make([]byte, 8192)
	if _, err := client.GetRange(ctx, "parts/large-66mb.part", objstore.ByteRange{Offset: boundaryOff, Length: 8192}, boundaryBuf, objstore.GetOptions{}); err != nil {
		t.Fatalf("MinIO boundary GetRange: %v", err)
	}
	if !bytes.Equal(boundaryBuf, mpPayload[boundaryOff:boundaryOff+8192]) {
		t.Fatal("MinIO 16 MiB boundary GetRange byte mismatch")
	}

	// 3. List and Delete.
	var foundKeys []string
	if err := client.List(ctx, "", func(om objstore.ObjectMeta) error {
		foundKeys = append(foundKeys, om.Key)

		return nil
	}); err != nil {
		t.Fatalf("MinIO List: %v", err)
	}
	if len(foundKeys) != 2 {
		t.Fatalf("MinIO List expected 2 keys, got %v", foundKeys)
	}

	if err := client.Delete(ctx, "parts/large-66mb.part"); err != nil {
		t.Fatalf("MinIO Delete: %v", err)
	}
	if _, err := client.Head(ctx, "parts/large-66mb.part"); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("MinIO Head after Delete: got %v, want ErrNotFound", err)
	}
}

func TestClientGetRangesCoalescedAlignedBudgetAndFault(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mock := newMockS3Server("coal-bucket", "eu-north-1")
	cluster := newMultiIPClusterTB(t, mock, 4)

	client, err := New(ctx, Config{
		Bucket:              "coal-bucket",
		Endpoint:            "http://s3.mock.internal",
		Region:              "eu-north-1",
		AccessKeyID:         "AKIA_COAL",
		SecretAccessKey:     "SECRET_COAL",
		CoalesceGapMetadata: 128 << 10,
		CoalesceGapData:     256 << 10,
		MaxCoalescedRange:   8 << 20,
		Resolver:            staticIPResolver{ips: cluster.ips},
		DialContext:         cluster.dialContext,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	const objSize = 16 << 20
	blob := make([]byte, objSize)
	for i := range blob {
		blob[i] = byte(i*53 + (i >> 11))
	}
	if _, err := client.Put(ctx, "parts/01.part", bytes.NewReader(blob), objstore.PutOptions{ContentLength: objSize}); err != nil {
		t.Fatal(err)
	}

	// 1. Sparse 48 KiB filter-stripe fetch (128 ranges, 16-256 KiB gaps):
	// assert >= 4x S3 GET reduction, hole ratio <= 0.35, exact bytes, and 0 leaked Budget bytes.
	const numStripes = 128
	const stripeLen = 48 << 10
	gaps := []int64{16 << 10, 32 << 10, 16 << 10, 24 << 10, 16 << 10, 256 << 10}
	stripes := make([]objstore.ByteRange, numStripes)
	var off int64
	for i := range numStripes {
		stripes[i] = objstore.ByteRange{Offset: off, Length: stripeLen}
		off += stripeLen + gaps[i%len(gaps)]
	}

	st := &objstore.IOStats{}
	budget := mem.NewBudget(64<<20, nil)
	rctx := mem.WithBudget(objstore.WithIOStats(ctx, st), budget)
	mock.reqsTotal.Store(0)

	got := make([][]byte, numStripes)
	err = client.GetRangesCoalesced(rctx, "parts/01.part", stripes, objstore.GetOptions{Class: objstore.ClassIndex}, func(idx int, data []byte) error {
		// The first stripe in every coalesced span starts at RelOffset 0, which is 4 KiB-aligned.
		if idx%6 == 0 && uintptr(unsafe.Pointer(unsafe.SliceData(data)))%mem.AlignedPageSize != 0 {
			return fmt.Errorf("span start slice for idx %d is not 4 KiB aligned", idx)
		}
		got[idx] = bytes.Clone(data)

		return nil
	})
	if err != nil {
		t.Fatalf("GetRangesCoalesced sparse stripes: %v", err)
	}
	if budget.Used() != 0 {
		t.Fatalf("Budget.Used() = %d after GetRangesCoalesced, want 0", budget.Used())
	}

	snap := st.Snapshot()
	if snap.S3GetsTotal == 0 || float64(numStripes)/float64(snap.S3GetsTotal) < 4.0 {
		t.Fatalf("S3 GET reduction = %d / %d, want >= 4x", numStripes, snap.S3GetsTotal)
	}
	holeRatio := float64(snap.CoalescedHoleBytes) / float64(snap.S3BytesFetched)
	if holeRatio > 0.35 {
		t.Fatalf("coalesced_hole_bytes / s3_bytes_fetched = %.4f, want <= 0.35", holeRatio)
	}
	for i, r := range stripes {
		if !bytes.Equal(got[i], blob[r.Offset:r.Offset+r.Length]) {
			t.Fatalf("stripe %d payload mismatch", i)
		}
	}

	// 2. Mid-span HTTP 403 error releases all reserved Budget bytes and returns all AlignedBufs.
	disjoint := make([]objstore.ByteRange, 10)
	for i := range disjoint {
		disjoint[i] = objstore.ByteRange{Offset: int64(i) * (512 << 10), Length: 64 << 10}
	}
	var getSeq atomic.Int64
	mock.setIntercept(func(w http.ResponseWriter, r *http.Request, _ string) bool {
		if r.Method == http.MethodGet && getSeq.Add(1) == 4 {
			mock.writeError(w, http.StatusForbidden, "AccessDenied", "injected fault")

			return true
		}

		return false
	})

	faultBudget := mem.NewBudget(64<<20, nil)
	faultCtx := mem.WithBudget(ctx, faultBudget)
	err = client.GetRangesCoalesced(faultCtx, "parts/01.part", disjoint, objstore.GetOptions{Class: objstore.ClassIndex}, func(_ int, _ []byte) error {
		return nil
	})
	mock.setIntercept(nil)
	if !errors.Is(err, objstore.ErrAccessDenied) {
		t.Fatalf("expected ErrAccessDenied, got %v", err)
	}
	if used := faultBudget.Used(); used != 0 {
		t.Fatalf("leaked %d Budget bytes after mid-span S3 error", used)
	}

	// 3. Budget cap enforcement under concurrent 8 MiB coalesced reads: Peak() <= Limit.
	capBudget := mem.NewBudget(16<<20, nil) // 16 MiB cap (2 concurrent 8 MiB spans max)
	capCtx := objstore.WithQueryLimiter(mem.WithBudget(ctx, capBudget), objstore.NewQueryLimiter(2))
	two8MiB := []objstore.ByteRange{
		{Offset: 0, Length: 8 << 20},
		{Offset: 8 << 20, Length: 8 << 20},
	}
	err = client.GetRangesCoalesced(capCtx, "parts/01.part", two8MiB, objstore.GetOptions{Class: objstore.ClassColumnar}, func(idx int, data []byte) error {
		if uintptr(unsafe.Pointer(unsafe.SliceData(data)))%mem.AlignedPageSize != 0 {
			return fmt.Errorf("8 MiB span %d not 4 KiB aligned", idx)
		}
		if len(data) != 8<<20 {
			return fmt.Errorf("8 MiB span %d len=%d", idx, len(data))
		}

		return nil
	})
	if err != nil {
		t.Fatalf("capped 2x8MiB GetRangesCoalesced: %v", err)
	}
	if capBudget.Peak() > capBudget.Limit() {
		t.Fatalf("Budget.Peak() = %d > Limit = %d", capBudget.Peak(), capBudget.Limit())
	}
	if capBudget.Used() != 0 {
		t.Fatalf("Budget.Used() = %d, want 0", capBudget.Used())
	}
}

type s3TestPartSource struct {
	client *Client
	id     part.PartID
}

func (s *s3TestPartSource) ID() part.PartID { return s.id }
func (s *s3TestPartSource) Size() int64     { return s.id.Size }
func (s *s3TestPartSource) Close() error    { return nil }
func (s *s3TestPartSource) IOPolicy() part.IOPolicy {
	return part.IOPolicy{
		CoalesceGap:       256 << 10,
		MinReadSize:       64 << 10,
		MaxReadSize:       4 << 20,
		PrefetchGroups:    4,
		WholeDictRatio:    0.40,
		DictMacroPageSize: 256 << 10,
		SkipHeaderCheck:   true,
	}
}

func (s *s3TestPartSource) PinRange(ctx context.Context, off, length int64) (part.SectionView, error) {
	var out []byte
	err := s.client.GetRangesCoalesced(ctx, s.id.Key, []objstore.ByteRange{{Offset: off, Length: length}},
		objstore.GetOptions{Class: objstore.ClassMetadata, IfMatchETag: s.id.ETag},
		func(_ int, data []byte) error {
			out = bytes.Clone(data)

			return nil
		})
	if err != nil {
		return part.SectionView{}, err
	}

	return part.SectionView{Data: out}, nil
}

func (s *s3TestPartSource) PinTail(ctx context.Context, hint part.TailHint) (part.SectionView, int64, int64, error) {
	// Fetch one aligned 256 KiB tail suffix (or exact requested tail when hint specifies > 256 KiB).
	tailLen := int64(objstore.DataBlockSize)
	if hint.SpeculativeBytes > tailLen {
		tailLen = hint.SpeculativeBytes
	}
	if tailLen > s.id.Size {
		tailLen = s.id.Size
	}
	off := s.id.Size - tailLen
	view, err := s.PinRange(ctx, off, tailLen)
	if err != nil {
		return part.SectionView{}, 0, 0, err
	}

	return view, off, s.id.Size, nil
}

func (s *s3TestPartSource) PrefetchRanges(_ context.Context, _ []part.ByteRange) {}

func TestColdLXPTPartOpenOverS3GetBudget(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mock := newMockS3Server("lxpt-bucket", "eu-north-1")
	cluster := newMultiIPClusterTB(t, mock, 4)

	client, err := New(ctx, Config{
		Bucket:          "lxpt-bucket",
		Endpoint:        "http://s3.mock.internal",
		Region:          "eu-north-1",
		AccessKeyID:     "AKIA_LXPT",
		SecretAccessKey: "SECRET_LXPT",
		Resolver:        staticIPResolver{ips: cluster.ips},
		DialContext:     cluster.dialContext,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	// Build a valid LXPT v1 part whose [dirs][recent][footer][trailer] tail fits <= 256 KiB.
	var partBuf bytes.Buffer
	w := part.NewWriter(&partBuf, part.Options{Ordered: true, SortKey: []string{"svc"}, Dictionary: true})
	batch := shred.NewBatch(shred.Options{})
	baseTS := int64(1_700_000_000e9)
	for blk := range 4 {
		batch.Reset()
		for row := range 256 {
			seq := blk*256 + row
			doc := fmt.Sprintf(`{"svc":"checkout-%d","msg":"request completed with status 200 seq=%d"}`, row%8, seq)
			if err := batch.AddJSON([]byte(doc), baseTS+int64(seq)*1_000_000); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	rawPart := partBuf.Bytes()
	meta, err := client.Put(ctx, "indexes/idx/parts/0001.part", bytes.NewReader(rawPart), objstore.PutOptions{
		ContentLength: int64(len(rawPart)),
	})
	if err != nil {
		t.Fatal(err)
	}

	st := &objstore.IOStats{}
	openCtx := objstore.WithIOStats(ctx, st)
	src := &s3TestPartSource{
		client: client,
		id: part.PartID{
			Key:  "indexes/idx/parts/0001.part",
			ETag: meta.ETag,
			Size: meta.Size,
		},
	}

	opened, err := part.OpenSource(openCtx, src, part.TailHint{})
	if err != nil {
		t.Fatalf("OpenSource over S3: %v", err)
	}
	defer opened.Close()

	gets := st.S3GetsTotal.Load()
	if gets != 1 {
		t.Fatalf("cold LXPT v1 part open (size=%d, tail <= 256 KiB) took %d S3 GETs, want 1", meta.Size, gets)
	}
}
