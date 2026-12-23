package s3

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func BenchmarkSigV4AppendSignedWireGetRange(b *testing.B) {
	signer := NewS3Signer("eu-north-1")
	creds := objstore.Credentials{
		AccessKeyID:     "AKIAIOSFODNN7EXAMPLE",
		SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}
	now := time.Date(2026, 12, 23, 18, 0, 0, 0, time.UTC)
	scratch := make([]byte, 0, 2048)

	b.ReportAllocs()
	for b.Loop() {
		scratch = signer.appendSignedWireGetRange(
			scratch[:0],
			"lynxdb-clickbench-04c600b4.s3.eu-north-1.amazonaws.com",
			"/indexes/01JFX9ABCDEF/",
			"parts/01JFX9XYZ123.part",
			1048576,
			262144,
			`"etag-0123456789abcdef"`,
			UnsignedPayload,
			creds,
			false,
			now,
		)
	}
	_ = scratch
}

func BenchmarkSigV4BuildSignedGetRange(b *testing.B) {
	signer := NewS3Signer("eu-north-1")
	creds := objstore.Credentials{
		AccessKeyID:     "AKIAIOSFODNN7EXAMPLE",
		SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}
	ctx := context.Background()
	now := time.Date(2026, 12, 23, 18, 0, 0, 0, time.UTC)
	escaped := EscapeS3Path("/indexes/01JFX9ABCDEF/parts/01JFX9XYZ123.part")

	b.ReportAllocs()
	for b.Loop() {
		req, pgr := signer.buildSignedGetRange(
			ctx,
			"https",
			"52.95.170.12:443",
			"lynxdb-clickbench-04c600b4.s3.eu-north-1.amazonaws.com",
			escaped,
			1048576,
			262144,
			`"etag-0123456789abcdef"`,
			UnsignedPayload,
			creds,
			false,
			now,
		)
		_ = req
		releasePooledGetReq(pgr)
	}
}

func BenchmarkCRC32CThroughput(b *testing.B) {
	buf := make([]byte, 8<<20)
	for i := range buf {
		buf[i] = byte(i)
	}
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	for b.Loop() {
		_ = FormatCRC32CBase64(ChecksumCRC32C(buf))
	}
}

// startZeroAllocHTTP1RangeServer runs a minimal raw-TCP HTTP/1.1 keep-alive 206
// responder using pre-allocated byte buffers so testing.B measures only Client
// and net/http.Transport allocations rather than in-process net/http.Server overhead.
func startZeroAllocHTTP1RangeServer(tb testing.TB, rangeLen int) (addrs []string) {
	tb.Helper()
	respBytes := make([]byte, 0, 128+rangeLen)
	respBytes = append(respBytes, fmt.Sprintf(
		"HTTP/1.1 206 Partial Content\r\nETag: \"bench-etag\"\r\nContent-Length: %d\r\n\r\n",
		rangeLen,
	)...)
	for i := range rangeLen {
		respBytes = append(respBytes, byte(i))
	}

	const numBackends = 8
	listeners := make([]net.Listener, 0, numBackends)
	for range numBackends {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			tb.Fatal(err)
		}
		listeners = append(listeners, ln)
		addrs = append(addrs, ln.Addr().String())
		go func(l net.Listener) {
			for {
				conn, aerr := l.Accept()
				if aerr != nil {
					return
				}
				go serveZeroAllocConn(conn, respBytes)
			}
		}(ln)
	}
	tb.Cleanup(func() {
		for _, ln := range listeners {
			_ = ln.Close()
		}
	})

	return addrs
}

func serveZeroAllocConn(conn net.Conn, prebuiltResp []byte) {
	defer conn.Close()
	var reqBuf [4096]byte
	filled := 0
	for {
		n, err := conn.Read(reqBuf[filled:])
		if n > 0 {
			filled += n
			for {
				idx := bytes.Index(reqBuf[:filled], []byte("\r\n\r\n"))
				if idx < 0 {
					break
				}
				reqEnd := idx + 4
				if _, werr := conn.Write(prebuiltResp); werr != nil {
					return
				}
				copy(reqBuf[:], reqBuf[reqEnd:filled])
				filled -= reqEnd
			}
			if filled == len(reqBuf) {
				filled = 0
			}
		}
		if err != nil {
			return
		}
	}
}

func BenchmarkS3GetRangeSteadyStateAllocs(b *testing.B) {
	ctx := context.Background()
	const rangeLen = 64 << 10
	backendAddrs := startZeroAllocHTTP1RangeServer(b, rangeLen)

	ipToAddr := make(map[string]string, len(backendAddrs))
	ips := make([]net.IPAddr, 0, len(backendAddrs))
	for i, addr := range backendAddrs {
		logicalIP := fmt.Sprintf("10.254.2.%d", i+1)
		ipToAddr[logicalIP] = addr
		ips = append(ips, net.IPAddr{IP: net.ParseIP(logicalIP)})
	}
	dialFn := func(dctx context.Context, network, addr string) (net.Conn, error) {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		var d net.Dialer

		return d.DialContext(dctx, network, ipToAddr[host])
	}

	client, err := New(ctx, Config{
		Bucket:          "bench-bucket",
		Endpoint:        "http://s3.mock.internal",
		Region:          "eu-north-1",
		AccessKeyID:     "AKIA_BENCH",
		SecretAccessKey: "SECRET_BENCH",
		HedgeEnabled:    true,
		HedgeMinDelay:   150 * time.Millisecond,
		Resolver:        staticIPResolver{ips: ips},
		DialContext:     dialFn,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer client.Close()

	dst := make([]byte, rangeLen)
	// Warm connection pool across all 8 IPs before measuring steady-state allocations.
	for range 16 {
		if _, err := client.GetRange(ctx, "part.bin", objstore.ByteRange{Offset: 0, Length: rangeLen}, dst, objstore.GetOptions{}); err != nil {
			b.Fatal(err)
		}
	}

	b.SetBytes(rangeLen)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := client.GetRange(ctx, "part.bin", objstore.ByteRange{Offset: 0, Length: rangeLen}, dst, objstore.GetOptions{}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkS3GetRangesCoalescedSteadyStateAllocs(b *testing.B) {
	budget := mem.NewBudget(1<<30, nil)
	st := &objstore.IOStats{}
	ctx := mem.WithBudget(objstore.WithIOStats(context.Background(), st), budget)

	// Four 12 KiB ranges separated by 5.33 KiB gaps merge into one 64 KiB coalesced GET.
	const spanLen = 64 << 10
	ranges := []objstore.ByteRange{
		{Offset: 52 << 10, Length: 12 << 10},
		{Offset: 0, Length: 12 << 10},
		{Offset: 36 << 10, Length: 12 << 10},
		{Offset: 16 << 10, Length: 12 << 10},
	}
	backendAddrs := startZeroAllocHTTP1RangeServer(b, spanLen)

	ipToAddr := make(map[string]string, len(backendAddrs))
	ips := make([]net.IPAddr, 0, len(backendAddrs))
	for i, addr := range backendAddrs {
		logicalIP := fmt.Sprintf("10.254.3.%d", i+1)
		ipToAddr[logicalIP] = addr
		ips = append(ips, net.IPAddr{IP: net.ParseIP(logicalIP)})
	}
	dialFn := func(dctx context.Context, network, addr string) (net.Conn, error) {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		var d net.Dialer

		return d.DialContext(dctx, network, ipToAddr[host])
	}

	client, err := New(ctx, Config{
		Bucket:          "bench-coal-bucket",
		Endpoint:        "http://s3.mock.internal",
		Region:          "eu-north-1",
		AccessKeyID:     "AKIA_BENCH",
		SecretAccessKey: "SECRET_BENCH",
		HedgeEnabled:    true,
		HedgeMinDelay:   150 * time.Millisecond,
		Resolver:        staticIPResolver{ips: ips},
		DialContext:     dialFn,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer client.Close()

	var sink byte
	onRange := func(_ int, data []byte) error {
		sink ^= data[0]

		return nil
	}

	// Warm HTTP/1.1 keep-alive connections and 64 KiB AlignedPool class.
	for range 16 {
		if err := client.GetRangesCoalesced(ctx, "part.bin", ranges, objstore.GetOptions{Class: objstore.ClassIndex}, onRange); err != nil {
			b.Fatal(err)
		}
	}

	b.SetBytes(48 << 10)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := client.GetRangesCoalesced(ctx, "part.bin", ranges, objstore.GetOptions{Class: objstore.ClassIndex}, onRange); err != nil {
			b.Fatal(err)
		}
	}
	_ = sink
}

func BenchmarkS3CoalesceRangesFetch(b *testing.B) {
	ctx := context.Background()
	liveURI := os.Getenv("LYNXDB_BENCH_S3_URI")
	liveRegion := os.Getenv("LYNXDB_BENCH_S3_REGION")
	if liveRegion == "" {
		liveRegion = "eu-north-1"
	}

	const objectSize = 32 << 20
	var (
		client  *Client
		objKey  = "bench-coalesce-32mb.part"
		cleanup func()
	)

	if liveURI != "" {
		c, err := New(ctx, Config{
			URI:             liveURI,
			Region:          liveRegion,
			MaxInflightGets: 256,
			HedgeEnabled:    true,
			HedgeMinDelay:   150 * time.Millisecond,
		})
		if err != nil {
			b.Fatalf("New live S3 client: %v", err)
		}
		client = c
		blob := make([]byte, objectSize)
		if _, err := client.Put(ctx, objKey, bytes.NewReader(blob), objstore.PutOptions{ContentLength: objectSize}); err != nil {
			_ = client.Close()
			b.Fatalf("seed live S3 object: %v", err)
		}
		cleanup = func() {
			_ = client.Delete(context.Background(), objKey)
			_ = client.Close()
		}
	} else {
		mock := newMockS3Server("bench-coal-tp", "eu-north-1")
		cluster := newMultiIPClusterTB(b, mock, 16)
		c, err := New(ctx, Config{
			Bucket:          "bench-coal-tp",
			Endpoint:        "http://s3.mock.internal",
			Region:          "eu-north-1",
			AccessKeyID:     "AKIA_BENCH",
			SecretAccessKey: "SECRET_BENCH",
			MaxInflightGets: 256,
			HedgeEnabled:    true,
			HedgeMinDelay:   150 * time.Millisecond,
			Resolver:        staticIPResolver{ips: cluster.ips},
			DialContext:     cluster.dialContext,
		})
		if err != nil {
			b.Fatal(err)
		}
		client = c
		blob := make([]byte, objectSize)
		if _, err := client.Put(ctx, objKey, bytes.NewReader(blob), objstore.PutOptions{ContentLength: objectSize}); err != nil {
			_ = client.Close()
			b.Fatal(err)
		}
		cleanup = func() { _ = client.Close() }
	}
	defer cleanup()

	// 1. Sparse 48 KiB filter stripes (128 ranges, 16-256 KiB gaps).
	const numStripes = 128
	gaps := []int64{16 << 10, 32 << 10, 16 << 10, 24 << 10, 16 << 10, 256 << 10}
	stripes := make([]objstore.ByteRange, numStripes)
	var off int64
	for i := range numStripes {
		stripes[i] = objstore.ByteRange{Offset: off, Length: 48 << 10}
		off += (48 << 10) + gaps[i%len(gaps)]
	}

	b.Run("sparse_48K_x128", func(b *testing.B) {
		st := &objstore.IOStats{}
		budget := mem.NewBudget(256<<20, nil)
		rctx := mem.WithBudget(objstore.WithIOStats(ctx, st), budget)

		b.SetBytes(int64(numStripes) * (48 << 10))
		b.ReportAllocs()
		b.ResetTimer()
		var iters int64
		for b.Loop() {
			iters++
			if err := client.GetRangesCoalesced(rctx, objKey, stripes, objstore.GetOptions{Class: objstore.ClassIndex}, func(_ int, _ []byte) error {
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
		snap := st.Snapshot()
		if snap.S3GetsTotal > 0 {
			b.ReportMetric(float64(iters*numStripes)/float64(snap.S3GetsTotal), "get_reduction_x")
		}
		if snap.S3BytesFetched > 0 {
			b.ReportMetric(float64(snap.CoalescedHoleBytes)/float64(snap.S3BytesFetched), "hole_ratio")
		}
	})

	// 2. Dense 256 KiB column scan (32 blocks = 8 MiB -> 1 GET).
	dense := make([]objstore.ByteRange, 32)
	for i := range dense {
		dense[i] = objstore.ByteRange{Offset: int64(i) * (256 << 10), Length: 256 << 10}
	}

	b.Run("dense_256K_x32", func(b *testing.B) {
		st := &objstore.IOStats{}
		budget := mem.NewBudget(256<<20, nil)
		rctx := mem.WithBudget(objstore.WithIOStats(ctx, st), budget)

		b.SetBytes(8 << 20)
		b.ReportAllocs()
		b.ResetTimer()
		var iters int64
		for b.Loop() {
			iters++
			if err := client.GetRangesCoalesced(rctx, objKey, dense, objstore.GetOptions{Class: objstore.ClassColumnar}, func(_ int, _ []byte) error {
				return nil
			}); err != nil {
				b.Fatal(err)
			}
		}
		snap := st.Snapshot()
		if snap.S3GetsTotal > 0 {
			b.ReportMetric(float64(iters*32)/float64(snap.S3GetsTotal), "get_reduction_x")
		}
		if snap.S3BytesFetched > 0 {
			b.ReportMetric(float64(snap.CoalescedHoleBytes)/float64(snap.S3BytesFetched), "hole_ratio")
		}
	})
}

// BenchmarkS3GetRangeThroughput benchmarks concurrent GetRange throughput across
// range sizes {64 KiB, 256 KiB, 1 MiB, 8 MiB} and concurrency {16, 64, 128, 256}.
// When LYNXDB_BENCH_S3_URI (for example "s3://lynxdb-clickbench-04c600b4/bench/")
// is set, it runs against live AWS S3 in eu-north-1; otherwise it runs against a
// local 16-IP HTTP/1.1 cluster.
func BenchmarkS3GetRangeThroughput(b *testing.B) {
	ctx := context.Background()
	liveURI := os.Getenv("LYNXDB_BENCH_S3_URI")
	liveRegion := os.Getenv("LYNXDB_BENCH_S3_REGION")
	if liveRegion == "" {
		liveRegion = "eu-north-1"
	}

	const objectSize = 64 << 20 // 64 MiB backing object
	var (
		client  *Client
		objKey  = "bench-64mb.part"
		cleanup func()
	)

	if liveURI != "" {
		c, err := New(ctx, Config{
			URI:             liveURI,
			Region:          liveRegion,
			MaxInflightGets: 256,
			HedgeEnabled:    true,
			HedgeMinDelay:   150 * time.Millisecond,
		})
		if err != nil {
			b.Fatalf("New live S3 client: %v", err)
		}
		client = c
		if existingKey := os.Getenv("LYNXDB_BENCH_S3_KEY"); existingKey != "" {
			objKey = existingKey
			cleanup = func() { _ = client.Close() }
		} else {
			blob := make([]byte, objectSize)
			for i := 0; i < len(blob); i += 4096 {
				blob[i] = byte(i >> 12)
			}
			if _, err := client.Put(ctx, objKey, bytes.NewReader(blob), objstore.PutOptions{ContentLength: objectSize}); err != nil {
				_ = client.Close()
				b.Fatalf("seed live S3 benchmark object: %v", err)
			}
			cleanup = func() {
				_ = client.Delete(context.Background(), objKey)
				_ = client.Close()
			}
		}
	} else {
		mock := newMockS3Server("bench-tp", "eu-north-1")
		cluster := newMultiIPClusterTB(b, mock, 16)
		c, err := New(ctx, Config{
			Bucket:          "bench-tp",
			Endpoint:        "http://s3.mock.internal",
			Region:          "eu-north-1",
			AccessKeyID:     "AKIA_BENCH",
			SecretAccessKey: "SECRET_BENCH",
			MaxInflightGets: 256,
			HedgeEnabled:    true,
			HedgeMinDelay:   150 * time.Millisecond,
			Resolver:        staticIPResolver{ips: cluster.ips},
			DialContext:     cluster.dialContext,
		})
		if err != nil {
			b.Fatal(err)
		}
		client = c
		blob := make([]byte, objectSize)
		if _, err := client.Put(ctx, objKey, bytes.NewReader(blob), objstore.PutOptions{ContentLength: objectSize}); err != nil {
			_ = client.Close()
			b.Fatal(err)
		}
		cleanup = func() {
			_ = client.Close()
			for _, srv := range cluster.servers {
				srv.Close()
			}
		}
	}
	defer cleanup()

	rangeSizes := []int64{64 << 10, 256 << 10, 1 << 20, 8 << 20}
	concurrencies := []int{16, 64, 128, 256}
	if testing.Short() {
		rangeSizes = []int64{64 << 10, 1 << 20}
		concurrencies = []int{16, 64}
	}
	if onlySize := os.Getenv("LYNXDB_BENCH_RANGE_BYTES"); onlySize != "" {
		if parsed, err := strconv.ParseInt(onlySize, 10, 64); err == nil && parsed > 0 {
			rangeSizes = []int64{parsed}
		}
	}
	if onlyConc := os.Getenv("LYNXDB_BENCH_CONCURRENCY"); onlyConc != "" {
		if parsed, err := strconv.Atoi(onlyConc); err == nil && parsed > 0 {
			concurrencies = []int{parsed}
		}
	}

	for _, rSize := range rangeSizes {
		for _, conc := range concurrencies {
			name := fmt.Sprintf("size=%dK/conc=%d", rSize>>10, conc)
			b.Run(name, func(b *testing.B) {
				b.SetBytes(rSize)
				b.ReportAllocs()

				var seq atomic.Uint64
				maxBlocks := uint64(objectSize / rSize)
				bufPool := sync.Pool{
					New: func() any {
						s := make([]byte, rSize)

						return &s
					},
				}

				b.ResetTimer()
				start := time.Now()
				var totalBytes atomic.Int64

				var wg sync.WaitGroup
				workPerGoroutine := b.N / conc
				rem := b.N % conc
				for w := range conc {
					iters := workPerGoroutine
					if w < rem {
						iters++
					}
					if iters == 0 {
						continue
					}
					wg.Add(1)
					go func(n int) {
						defer wg.Done()
						bp := bufPool.Get().(*[]byte)
						dst := *bp
						defer bufPool.Put(bp)

						for range n {
							idx := (seq.Add(1) - 1) % maxBlocks
							off := int64(idx) * rSize
							readN, err := client.GetRange(ctx, objKey, objstore.ByteRange{Offset: off, Length: rSize}, dst, objstore.GetOptions{})
							if err != nil {
								b.Errorf("GetRange: %v", err)

								return
							}
							totalBytes.Add(int64(readN))
						}
					}(iters)
				}
				wg.Wait()
				elapsed := time.Since(start).Seconds()
				if elapsed > 0 {
					b.ReportMetric(float64(totalBytes.Load())/(elapsed*(1<<30)), "GiB/s")
				}
			})
		}
	}
}

func newMultiIPClusterTB(tb testing.TB, mock *mockS3Server, numIPs int) *multiIPCluster {
	tb.Helper()
	cl := &multiIPCluster{
		mock:    mock,
		ipToSrv: make(map[string]string, numIPs),
		scheme:  "http",
	}
	for i := 1; i <= numIPs; i++ {
		logicalIP := fmt.Sprintf("10.254.1.%d", i)
		srv := httptest.NewServer(mock.handlerForIP(logicalIP))
		cl.servers = append(cl.servers, srv)
		cl.ipToSrv[logicalIP] = srv.Listener.Addr().String()
		cl.ips = append(cl.ips, net.IPAddr{IP: net.ParseIP(logicalIP)})
	}
	tb.Cleanup(func() {
		for _, srv := range cl.servers {
			srv.Close()
		}
	})

	return cl
}
