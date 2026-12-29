package s3

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// Config configures a zero-dependency HTTP/1.1 multi-IP S3-compatible Client.
type Config struct {
	// URI is an optional "s3://<bucket>[/<prefix>]" URI; Bucket and Prefix take
	// precedence if set explicitly alongside or instead of URI.
	URI                     string
	Bucket                  string
	Prefix                  string
	Endpoint                string
	Region                  string
	ForcePathStyle          bool
	Anonymous               bool
	AllowAnonymous          bool
	AccessKeyID             string
	SecretAccessKey         string
	SessionToken            string
	RequirePayloadSHA256    bool
	MaxInflightGets         int
	PerQueryMaxInflightGets int
	HedgeEnabled            bool
	HedgeMinDelay           time.Duration
	CoalesceGapMetadata     int64
	CoalesceGapData         int64
	MaxCoalescedRange       int64
	MaxCoalesceHoleRatio    float64

	// CredentialsProvider overrides the built-in AWS credential chain when set.
	CredentialsProvider objstore.CredentialsProvider

	// Optional transport, sizing, and clock overrides for tests and custom environments.
	TLSConfig          *tls.Config
	Resolver           IPResolver
	DialContext        func(ctx context.Context, network, addr string) (net.Conn, error)
	DNSRefreshInterval time.Duration
	UnhealthyCooldown  time.Duration
	MaxConnAge         time.Duration
	MaxAttempts        int
	BaseBackoff        time.Duration
	MaxBackoff         time.Duration
	HedgePauseOn503    time.Duration
	SinglePutMaxBytes  int64
	MultipartPartBytes int64
	MultipartWorkers   int
	Getenv             func(string) string
	NowFn              func() time.Time
}

// ParseURI parses an "s3://bucket[/prefix]" object-store URI into its bucket
// name and normalized key prefix (without leading slash; trailing slash preserved
// as a directory separator when non-empty).
func ParseURI(raw string) (bucket, prefix string, err error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", "", fmt.Errorf("s3 uri is empty")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", "", fmt.Errorf("parse s3 uri %q: %w", raw, err)
	}
	if !strings.EqualFold(u.Scheme, "s3") {
		return "", "", fmt.Errorf("s3 uri %q must use s3:// scheme", raw)
	}
	if u.Host == "" {
		return "", "", fmt.Errorf("s3 uri %q is missing bucket name", raw)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return "", "", fmt.Errorf("s3 uri %q must not contain query parameters or fragments", raw)
	}

	pfx := strings.TrimPrefix(u.Path, "/")
	if pfx != "" && !strings.HasSuffix(pfx, "/") {
		pfx += "/"
	}

	return u.Host, pfx, nil
}

type connTracker struct {
	trace httptrace.ClientTrace
	ac    *agedConn
}

var connTrackerPool = sync.Pool{
	New: func() any {
		ct := &connTracker{}
		ct.trace.GotConn = ct.onGotConn

		return ct
	},
}

func (ct *connTracker) onGotConn(info httptrace.GotConnInfo) {
	if ac := unwrapAgedConn(info.Conn); ac != nil {
		ac.inUse.Add(1)
		ct.ac = ac
	}
}

func (ct *connTracker) release(nowNano int64) {
	if ct == nil {
		return
	}
	if ac := ct.ac; ac != nil {
		ct.ac = nil
		if ac.inUse.Add(-1) <= 0 {
			ac.retireIfExpired(nowNano)
		}
	}
	connTrackerPool.Put(ct)
}

func acquireConnTracker(ctx context.Context) (*connTracker, context.Context) {
	ct := connTrackerPool.Get().(*connTracker)
	ct.ac = nil

	return ct, httptrace.WithClientTrace(ctx, &ct.trace)
}

type hedgeSlot struct {
	client *Client
	timer  *time.Timer

	parentCtx      context.Context
	primaryConn    atomic.Pointer[h1Conn]
	primaryAborted atomic.Bool
	fallbackIP     string
	rawUserKey     string
	offset         int64
	length         int64
	ifMatchHdr     string
	payloadHash    string
	creds          objstore.Credentials
	anonymous      bool

	mu             sync.Mutex
	disarmed       bool
	hedged         bool
	winnerChosen   bool
	hedgeWon       bool
	hedgeSlotRef   *ipSlot
	hedgeConnRef   *h1Conn
	hedgeHdrs      h1ParsedHeaders
	hedgeActivePtr atomic.Pointer[h1Conn]
	hedgeAborted   atomic.Bool
	hedgeDone      chan struct{}
}

func (hs *hedgeSlot) resetFields() {
	hs.parentCtx = nil
	hs.primaryConn.Store(nil)
	hs.primaryAborted.Store(false)
	hs.fallbackIP = ""
	hs.rawUserKey = ""
	hs.ifMatchHdr = ""
	hs.payloadHash = ""
	hs.creds = objstore.Credentials{}
	hs.anonymous = false
	hs.disarmed = false
	hs.hedged = false
	hs.winnerChosen = false
	hs.hedgeWon = false
	hs.hedgeSlotRef = nil
	hs.hedgeConnRef = nil
	hs.hedgeHdrs = h1ParsedHeaders{}
	hs.hedgeActivePtr.Store(nil)
	hs.hedgeAborted.Store(false)
	hs.hedgeDone = nil
}

func (hs *hedgeSlot) abortPrimary() {
	hs.primaryAborted.Store(true)
	if pc := hs.primaryConn.Load(); pc != nil {
		pc.abort()
	}
}

func (hs *hedgeSlot) abortHedge() {
	hs.hedgeAborted.Store(true)
	if pc := hs.hedgeActivePtr.Load(); pc != nil {
		pc.abort()
	}
}

func (hs *hedgeSlot) onTimer() {
	c := hs.client
	if !c.enterBackgroundOp() {
		return
	}
	defer c.leaveBackgroundOp()

	hs.mu.Lock()
	if hs.disarmed || hs.winnerChosen || hs.parentCtx == nil || hs.parentCtx.Err() != nil {
		hs.mu.Unlock()

		return
	}
	primaryIP := hs.fallbackIP
	if pc := hs.primaryConn.Load(); pc != nil && pc.ip != "" {
		primaryIP = pc.ip
	}
	if c.sched.IsHedgePaused() || !c.pool.hasAlternateHealthyIP(primaryIP) || !c.hedger.tryAcquireHedge() {
		hs.mu.Unlock()

		return
	}

	parentCtx := hs.parentCtx
	rawUserKey := hs.rawUserKey
	r := objstore.ByteRange{Offset: hs.offset, Length: hs.length}
	ifMatchHdr := hs.ifMatchHdr
	payloadHash := hs.payloadHash
	creds := hs.creds
	anonymous := hs.anonymous

	doneCh := make(chan struct{})
	hs.hedged = true
	hs.hedgeDone = doneCh
	hs.mu.Unlock()

	defer func() {
		c.hedger.releaseHedgeSlot()
		close(doneCh)
	}()

	altSlot := c.pool.pick(primaryIP)
	t0 := c.now()
	pc, hdrs, err := c.sendH1GetRangeHeaders(
		parentCtx,
		altSlot,
		rawUserKey,
		r,
		ifMatchHdr,
		payloadHash,
		creds,
		anonymous,
		&hs.hedgeActivePtr,
		&hs.hedgeAborted,
	)
	ttfb := c.now().Sub(t0)

	hs.mu.Lock()
	if !hs.winnerChosen && err == nil && (hdrs.statusCode == http.StatusPartialContent || hdrs.statusCode == http.StatusOK) {
		c.hedger.recordTTFB(r.Length, ttfb)
		hs.winnerChosen = true
		hs.hedgeWon = true
		hs.hedgeSlotRef = altSlot
		hs.hedgeConnRef = pc
		hs.hedgeHdrs = hdrs
		hs.mu.Unlock()

		// Abort stalled primary socket immediately; caller goroutine now owns pc.
		hs.abortPrimary()

		return
	}
	hs.mu.Unlock()

	if pc != nil {
		pc.close()
	}
}

// Client implements objstore.Store over HTTP/1.1 with a 64-IP DNS ring, SigV4
// signing, AIMD 503 SlowDown backoff, and adaptive p95 tail hedging.
type Client struct {
	bucket               string
	prefix               string
	scheme               string
	endpointHost         string
	endpointPort         string
	basePathPrefix       string // e.g. "" or "/custom-base"
	escapedKeyPrefix     string // pre-escaped "/<bucket>/<prefix>" or "/<prefix>" for 0-alloc GetRange
	hostHeader           string
	tlsServerName        string
	pathStyle            bool
	isCustomEndpoint     bool
	isExpress            bool
	useProxy             bool
	anonymous            bool
	requirePayloadSHA256 bool
	perQueryMaxInFlight  int
	singlePutMaxBytes    int64
	multipartPartBytes   int64
	multipartWorkers     int
	coalesceGapMetadata  int64
	coalesceGapData      int64
	maxCoalescedRange    int64
	maxCoalesceHoleRatio float64
	nowFn                func() time.Time

	credsProvider objstore.CredentialsProvider
	signer        *Signer
	pool          *dnsPool
	transport     *http.Transport
	sched         *scheduler
	hedger        *tailHedger
	hedgePool     sync.Pool

	stateMu sync.Mutex // guards closed transitions with wg.Add
	closed  atomic.Bool
	wg      sync.WaitGroup

	metrics       objstore.MetricsRecorder
	coalescePool  mem.Pool[objstore.CoalesceScratch]
	alignedPool   mem.AlignedPool
	uploadBufPool sync.Pool
}

var _ objstore.MetricsProvider = (*Client)(nil)

// New constructs and initializes an S3-compatible Client.
// When Config.Region is empty, New performs a single unsigned HEAD against the
// bucket endpoint to auto-discover x-amz-bucket-region.
func New(ctx context.Context, cfg Config) (*Client, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	bucket := strings.TrimSpace(cfg.Bucket)
	prefix := cfg.Prefix
	if cfg.URI != "" {
		uBucket, uPrefix, err := ParseURI(cfg.URI)
		if err != nil {
			return nil, err
		}
		if bucket == "" {
			bucket = uBucket
		}
		if prefix == "" {
			prefix = uPrefix
		}
	}
	if bucket == "" {
		return nil, fmt.Errorf("s3 client: bucket name is required")
	}
	prefix = strings.TrimPrefix(prefix, "/")
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}

	nowFn := cfg.NowFn
	if nowFn == nil {
		nowFn = time.Now
	}

	globalMax := cfg.MaxInflightGets
	if globalMax <= 0 {
		globalMax = DefaultGlobalMaxInFlight()
	}
	perQueryMax := cfg.PerQueryMaxInflightGets
	if perQueryMax <= 0 {
		perQueryMax = DefaultPerQueryMaxInFlight(globalMax)
	}
	hedgeMax := max(16, globalMax/8)

	singlePutMax := cfg.SinglePutMaxBytes
	if singlePutMax <= 0 {
		singlePutMax = defaultSinglePutMaxBytes
	}
	mpPartBytes := cfg.MultipartPartBytes
	if mpPartBytes <= 0 {
		mpPartBytes = defaultMultipartPartBytes
	}
	mpWorkers := cfg.MultipartWorkers
	if mpWorkers <= 0 {
		mpWorkers = defaultMultipartWorkers
	}
	coalesceGapMeta := cfg.CoalesceGapMetadata
	if coalesceGapMeta == 0 {
		coalesceGapMeta = objstore.ClassMetadata.CoalesceGapBytes()
	} else if coalesceGapMeta < 0 {
		coalesceGapMeta = 0
	}
	coalesceGapData := cfg.CoalesceGapData
	if coalesceGapData == 0 {
		coalesceGapData = objstore.ClassColumnar.CoalesceGapBytes()
	} else if coalesceGapData < 0 {
		coalesceGapData = 0
	}
	maxCoalescedRange := cfg.MaxCoalescedRange
	if maxCoalescedRange <= 0 {
		maxCoalescedRange = objstore.DefaultMaxRangeBytes
	}
	maxCoalesceHoleRatio := cfg.MaxCoalesceHoleRatio
	if maxCoalesceHoleRatio <= 0 {
		maxCoalesceHoleRatio = objstore.DefaultMaxHoleRatio
	}

	_, isExpressBucket := parseExpressBucketAZ(bucket)
	isExpress := isExpressBucket || isExpressEndpoint(cfg.Endpoint)

	region := strings.TrimSpace(cfg.Region)
	if region == "" && isExpress {
		region = fallbackRegion(cfg, cfg.Endpoint)
	}

	addrInfo, err := resolveEndpointAddressing(bucket, region, cfg.Endpoint, cfg.ForcePathStyle)
	if err != nil {
		return nil, err
	}

	pool, tr := newDNSPool(dnsPoolOptions{
		host:            addrInfo.dialHost,
		port:            addrInfo.dialPort,
		tlsServerName:   addrInfo.tlsServerName,
		useTLS:          addrInfo.scheme == "https",
		tlsConfig:       cfg.TLSConfig,
		globalMaxConns:  globalMax,
		hedgeMaxConns:   hedgeMax,
		refreshInterval: cfg.DNSRefreshInterval,
		unhealthyWindow: cfg.UnhealthyCooldown,
		maxConnAge:      cfg.MaxConnAge,
		resolver:        cfg.Resolver,
		dialFn:          cfg.DialContext,
		nowFn:           nowFn,
	})

	if region == "" {
		discovered, derr := discoverBucketRegion(ctx, pool, tr, addrInfo, bucket)
		if derr == nil && discovered != "" {
			region = discovered
		} else {
			region = fallbackRegion(cfg, addrInfo.endpointHost)
		}
		// If using default AWS endpoint and region changed from us-east-1 bootstrap
		// host, rebuild pool targeting the regional S3 endpoint.
		if !addrInfo.isCustomEndpoint {
			regionalAddr, rerr := resolveEndpointAddressing(bucket, region, "", cfg.ForcePathStyle)
			if rerr == nil && regionalAddr.dialHost != addrInfo.dialHost {
				tr.CloseIdleConnections()
				pool.close()
				addrInfo = regionalAddr
				pool, tr = newDNSPool(dnsPoolOptions{
					host:            addrInfo.dialHost,
					port:            addrInfo.dialPort,
					tlsServerName:   addrInfo.tlsServerName,
					useTLS:          addrInfo.scheme == "https",
					tlsConfig:       cfg.TLSConfig,
					globalMaxConns:  globalMax,
					hedgeMaxConns:   hedgeMax,
					refreshInterval: cfg.DNSRefreshInterval,
					unhealthyWindow: cfg.UnhealthyCooldown,
					maxConnAge:      cfg.MaxConnAge,
					resolver:        cfg.Resolver,
					dialFn:          cfg.DialContext,
					nowFn:           nowFn,
				})
			}
		}
	}

	credsProv, anon, err := ResolveCredentialsProvider(ChainOptions{
		AccessKeyID:     cfg.AccessKeyID,
		SecretAccessKey: cfg.SecretAccessKey,
		SessionToken:    cfg.SessionToken,
		Region:          region,
		Anonymous:       cfg.Anonymous,
		AllowAnonymous:  cfg.AllowAnonymous,
		CustomProvider:  cfg.CredentialsProvider,
		Getenv:          cfg.Getenv,
		NowFn:           nowFn,
	})
	if err != nil {
		tr.CloseIdleConnections()
		pool.close()

		return nil, err
	}

	proxyURL, _ := http.ProxyFromEnvironment(&http.Request{
		URL: &url.URL{
			Scheme: addrInfo.scheme,
			Host:   addrInfo.hostHeader,
		},
	})

	var rawPrefixPath string
	if addrInfo.pathStyle {
		rawPrefixPath = addrInfo.basePath + "/" + bucket + "/" + prefix
	} else {
		rawPrefixPath = addrInfo.basePath + "/" + prefix
	}

	signer := NewS3Signer(region)
	if isExpress && !anon {
		signer = NewSigner(SignerOptions{
			Service:              "s3express",
			Region:               region,
			DoubleEncodePath:     false,
			NormalizePath:        false,
			ExpressSessionHeader: true,
		})
		credsProv = newExpressSessionProvider(credsProv, region, addrInfo, bucket, pool, tr, nowFn)
	}

	c := &Client{
		bucket:               bucket,
		prefix:               prefix,
		scheme:               addrInfo.scheme,
		endpointHost:         addrInfo.dialHost,
		endpointPort:         addrInfo.dialPort,
		basePathPrefix:       addrInfo.basePath,
		escapedKeyPrefix:     EscapeS3Path(rawPrefixPath),
		hostHeader:           addrInfo.hostHeader,
		tlsServerName:        addrInfo.tlsServerName,
		pathStyle:            addrInfo.pathStyle,
		isCustomEndpoint:     addrInfo.isCustomEndpoint,
		isExpress:            isExpress,
		useProxy:             proxyURL != nil,
		anonymous:            anon,
		requirePayloadSHA256: cfg.RequirePayloadSHA256,
		perQueryMaxInFlight:  perQueryMax,
		singlePutMaxBytes:    singlePutMax,
		multipartPartBytes:   mpPartBytes,
		multipartWorkers:     mpWorkers,
		coalesceGapMetadata:  coalesceGapMeta,
		coalesceGapData:      coalesceGapData,
		maxCoalescedRange:    maxCoalescedRange,
		maxCoalesceHoleRatio: maxCoalesceHoleRatio,
		nowFn:                nowFn,
		credsProvider:        credsProv,
		signer:               signer,
		pool:                 pool,
		transport:            tr,
		sched: newScheduler(schedulerOptions{
			maxInFlight:        globalMax,
			maxAttempts:        cfg.MaxAttempts,
			baseBackoff:        cfg.BaseBackoff,
			maxBackoff:         cfg.MaxBackoff,
			hedgePauseDuration: cfg.HedgePauseOn503,
			nowFn:              nowFn,
		}),
		hedger: newTailHedger(cfg.HedgeEnabled, cfg.HedgeMinDelay, hedgeMax),
	}
	c.hedgePool.New = func() any {
		hs := &hedgeSlot{client: c}
		hs.timer = time.AfterFunc(time.Hour, hs.onTimer)
		hs.timer.Stop()

		return hs
	}
	c.uploadBufPool.New = func() any {
		b := make([]byte, mpPartBytes)
		return &b
	}

	return c, nil
}

type endpointAddressing struct {
	scheme           string
	endpointHost     string
	dialHost         string
	dialPort         string
	hostHeader       string
	tlsServerName    string
	basePath         string
	pathStyle        bool
	isCustomEndpoint bool
}

func resolveEndpointAddressing(bucket, region, rawEndpoint string, forcePathStyle bool) (endpointAddressing, error) {
	rawEndpoint = strings.TrimSpace(rawEndpoint)
	if rawEndpoint == "" {
		if azID, ok := parseExpressBucketAZ(bucket); ok {
			reg := region
			if reg == "" || reg == "auto" {
				reg = "us-east-1"
			}
			host := "s3express-" + azID + "." + reg + ".amazonaws.com"
			dialHost := bucket + "." + host
			return endpointAddressing{
				scheme:           "https",
				endpointHost:     host,
				dialHost:         dialHost,
				dialPort:         "443",
				hostHeader:       dialHost,
				tlsServerName:    dialHost,
				pathStyle:        false,
				isCustomEndpoint: false,
			}, nil
		}
		host := "s3.amazonaws.com"
		if region != "" && region != "auto" {
			host = "s3." + region + ".amazonaws.com"
		}
		pathStyle := forcePathStyle || strings.Contains(bucket, ".")
		dialHost := host
		if !pathStyle {
			dialHost = bucket + "." + host
		}

		return endpointAddressing{
			scheme:           "https",
			endpointHost:     host,
			dialHost:         dialHost,
			dialPort:         "443",
			hostHeader:       dialHost,
			tlsServerName:    dialHost,
			pathStyle:        pathStyle,
			isCustomEndpoint: false,
		}, nil
	}

	if !strings.Contains(rawEndpoint, "://") {
		rawEndpoint = "https://" + rawEndpoint
	}
	u, err := url.Parse(rawEndpoint)
	if err != nil {
		return endpointAddressing{}, fmt.Errorf("parse s3 endpoint %q: %w", rawEndpoint, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return endpointAddressing{}, fmt.Errorf("s3 endpoint %q must use http or https scheme", rawEndpoint)
	}
	host := u.Hostname()
	if host == "" {
		return endpointAddressing{}, fmt.Errorf("s3 endpoint %q has empty host", rawEndpoint)
	}
	port := u.Port()
	defaultPort := "443"
	if u.Scheme == "http" {
		defaultPort = "80"
	}
	if port == "" {
		port = defaultPort
	}

	isAWS := strings.HasSuffix(strings.ToLower(host), ".amazonaws.com")
	_, ipErr := netip.ParseAddr(host)
	isIPOrLocal := ipErr == nil || strings.EqualFold(host, "localhost")

	// Automatic path-style for custom non-AWS endpoints (R2, MinIO, IP literals, localhost)
	// or dotted bucket names over HTTPS, or when force_path_style is true.
	pathStyle := forcePathStyle || !isAWS || isIPOrLocal || (u.Scheme == "https" && strings.Contains(bucket, "."))
	dialHost := host
	if !pathStyle && !strings.HasPrefix(strings.ToLower(host), strings.ToLower(bucket)+".") {
		dialHost = bucket + "." + host
	}
	hostHdr := dialHost
	if port != defaultPort {
		hostHdr = net.JoinHostPort(dialHost, port)
	}

	return endpointAddressing{
		scheme:           u.Scheme,
		endpointHost:     host,
		dialHost:         dialHost,
		dialPort:         port,
		hostHeader:       hostHdr,
		tlsServerName:    dialHost,
		basePath:         strings.TrimRight(u.Path, "/"),
		pathStyle:        pathStyle,
		isCustomEndpoint: !isAWS,
	}, nil
}

func discoverBucketRegion(ctx context.Context, pool *dnsPool, tr *http.Transport, addr endpointAddressing, bucket string) (string, error) {
	reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	slot := pool.pick("")
	path := addr.basePath + "/"
	if addr.pathStyle {
		path = addr.basePath + "/" + bucket
	}
	escaped := EscapeS3Path(path)

	req := &http.Request{
		Method:     http.MethodHead,
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		URL: &url.URL{
			Scheme:  addr.scheme,
			Host:    slot.addr,
			Path:    unescapeOrSame(escaped),
			RawPath: escaped,
		},
		Host:   addr.hostHeader,
		Header: make(http.Header),
	}
	req = req.WithContext(reqCtx)

	resp, err := tr.RoundTrip(req)
	if err != nil {
		return "", err
	}
	drainAndClose(resp.Body)

	if reg := strings.TrimSpace(resp.Header.Get("X-Amz-Bucket-Region")); reg != "" {
		return reg, nil
	}

	return "", nil
}

func fallbackRegion(cfg Config, endpointHost string) string {
	getenv := cfg.Getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	if r := strings.TrimSpace(getenv("AWS_REGION")); r != "" {
		return r
	}
	if r := strings.TrimSpace(getenv("AWS_DEFAULT_REGION")); r != "" {
		return r
	}
	if strings.HasSuffix(strings.ToLower(endpointHost), ".r2.cloudflarestorage.com") {
		return "auto"
	}

	return "us-east-1"
}

// Region returns the active signing region (after auto-discovery if configured empty).
func (c *Client) Region() string {
	return c.signer.Region()
}

// AIMDLimit returns the current dynamic global concurrency ceiling.
func (c *Client) AIMDLimit() int {
	return c.sched.AIMDLimit()
}

// HedgesFired returns total tail-hedged secondary GET requests dispatched by c.
func (c *Client) HedgesFired() int64 {
	return c.hedger.hedgesFired.Load()
}

// HedgesWon returns total tail-hedged secondary GET requests that beat the primary.
func (c *Client) HedgesWon() int64 {
	return c.hedger.hedgesWon.Load()
}

// MetricsSnapshot returns an atomic point-in-time snapshot of S3 request,
// byte, latency, AIMD, retry, and tail-hedging counters for Prometheus scraping (#409).
func (c *Client) MetricsSnapshot() objstore.MetricsSnapshot {
	if c == nil {
		return objstore.MetricsSnapshot{}
	}

	return c.metrics.Snapshot(int64(c.AIMDLimit()))
}

func (c *Client) endOp(op objstore.StoreOp, sc objstore.SizeClass, start time.Time) {
	c.metrics.EndOp(op, sc, c.now().Sub(start).Nanoseconds())
}

func (c *Client) endOpWithWait(op objstore.StoreOp, sc objstore.SizeClass, start time.Time, waitNS int64) {
	if waitNS < 0 {
		waitNS = c.now().Sub(start).Nanoseconds()
	}
	c.metrics.EndOp(op, sc, waitNS)
}

// CoalescePolicy returns the active range-coalescing policy for class on c.
func (c *Client) CoalescePolicy(class objstore.PriorityClass) objstore.CoalescePolicy {
	gap := c.coalesceGapData
	if class == objstore.ClassMetadata || class == objstore.ClassIndex {
		gap = c.coalesceGapMetadata
	}

	return objstore.CoalescePolicy{
		MaxGapBytes:   gap,
		MaxRangeBytes: c.maxCoalescedRange,
		MaxHoleRatio:  c.maxCoalesceHoleRatio,
	}
}

// WithQueryLimiter attaches a fresh per-query concurrency limiter using c's
// configured per_query_max_inflight_gets ceiling if ctx does not already carry one.
func (c *Client) WithQueryLimiter(ctx context.Context) context.Context {
	if objstore.QueryLimiterFrom(ctx) != nil {
		return ctx
	}

	return objstore.WithQueryLimiter(ctx, objstore.NewQueryLimiter(c.perQueryMaxInFlight))
}

func (c *Client) now() time.Time {
	return c.nowFn()
}

func (c *Client) useUnsignedPayload() bool {
	return c.scheme == "https" && !c.requirePayloadSHA256
}

func (c *Client) emptyPayloadHash() string {
	if c.useUnsignedPayload() {
		return UnsignedPayload
	}

	return EmptyPayloadSHA256
}

func (c *Client) objectFullKey(userKey string) string {
	userKey = strings.TrimPrefix(userKey, "/")
	if c.prefix == "" {
		return userKey
	}

	return c.prefix + userKey
}

func (c *Client) stripPrefix(fullKey string) string {
	if c.prefix != "" && strings.HasPrefix(fullKey, c.prefix) {
		return fullKey[len(c.prefix):]
	}

	return fullKey
}

func (c *Client) buildEscapedObjectPath(fullKey string) string {
	if c.pathStyle {
		if fullKey == "" {
			return EscapeS3Path(c.basePathPrefix + "/" + c.bucket)
		}

		return EscapeS3Path(c.basePathPrefix + "/" + c.bucket + "/" + fullKey)
	}
	if fullKey == "" {
		if c.basePathPrefix == "" {
			return "/"
		}

		return EscapeS3Path(c.basePathPrefix + "/")
	}

	return EscapeS3Path(c.basePathPrefix + "/" + fullKey)
}

func (c *Client) retrieveCreds(ctx context.Context) (objstore.Credentials, bool, error) {
	if c.anonymous || c.credsProvider == nil {
		return objstore.Credentials{}, true, nil
	}
	creds, err := c.credsProvider.Retrieve(ctx)
	if err != nil {
		return objstore.Credentials{}, false, err
	}
	if creds.AccessKeyID == "" && creds.SecretAccessKey == "" {
		return objstore.Credentials{}, true, nil
	}

	return creds, false, nil
}

func (c *Client) enterBackgroundOp() bool {
	c.stateMu.Lock()
	if c.closed.Load() {
		c.stateMu.Unlock()

		return false
	}
	c.wg.Add(1)
	c.stateMu.Unlock()

	return true
}

func (c *Client) leaveBackgroundOp() {
	c.wg.Done()
}

// GetRange reads [r.Offset, r.Offset+r.Length) of key directly into dst[:r.Length]
// with zero intermediate body buffering, two-level concurrency limiting, AIMD
// 503 SlowDown backoff, and adaptive multi-IP tail hedging.
func (c *Client) GetRange(ctx context.Context, key string, r objstore.ByteRange, dst []byte, opts objstore.GetOptions) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if c.closed.Load() {
		return 0, objstore.ErrClosed
	}
	if r.Offset < 0 || r.Length <= 0 {
		return 0, objstore.ErrInvalidRange
	}
	if int64(len(dst)) < r.Length {
		return 0, objstore.ErrBufferTooSmall
	}

	waitStart := c.now()
	sc := objstore.SizeClassForBytes(r.Length)
	c.metrics.BeginOp(objstore.StoreOpGetRange)

	ql, err := c.sched.acquire(ctx)
	if err != nil {
		c.endOp(objstore.StoreOpGetRange, sc, waitStart)

		return 0, err
	}
	waitNS := int64(-1)
	defer c.finishGetRange(ql, sc, waitStart, &waitNS)

	var n int
	n, waitNS, err = c.getRangeWithSlot(ctx, key, r, dst, opts, waitStart)

	return n, err
}

func (c *Client) finishGetRange(ql *objstore.QueryLimiter, sc objstore.SizeClass, start time.Time, waitNS *int64) {
	c.sched.release(ql)
	c.endOpWithWait(objstore.StoreOpGetRange, sc, start, *waitNS)
}

func (c *Client) getRangeWithSlot(
	ctx context.Context,
	key string,
	r objstore.ByteRange,
	dst []byte,
	opts objstore.GetOptions,
	waitStart time.Time,
) (int, int64, error) {
	rawUserKey := strings.TrimPrefix(key, "/")
	ifMatchHdr := ""
	if opts.IfMatchETag != "" {
		ifMatchHdr = objstore.FormatETagHeader(opts.IfMatchETag)
	}
	payloadHash := c.emptyPayloadHash()
	st := objstore.IOStatsFrom(ctx)
	cls := opts.Class
	if cls >= objstore.NumPriorityClasses {
		cls = objstore.ClassColumnar
	}

	var (
		lastErr    error
		prevReason objstore.RetryReason
	)
	for attempt := range c.sched.maxAttempts {
		if err := ctx.Err(); err != nil {
			return 0, -1, err
		}
		if c.closed.Load() {
			return 0, -1, objstore.ErrClosed
		}
		if attempt > 0 {
			st.AddRetry()
			c.metrics.RecordRetry(prevReason)
		}

		creds, anon, cerr := c.retrieveCreds(ctx)
		if cerr != nil {
			c.metrics.RecordGet(cls, objstore.GetStatusErr, 0)

			return 0, -1, fmt.Errorf("s3 get %s credentials: %w", key, cerr)
		}

		n, retryable, retryAfter, reason, rerr := c.doGetRangeAttempt(ctx, key, rawUserKey, r, dst[:r.Length], ifMatchHdr, payloadHash, creds, anon, cls)
		if rerr == nil {
			c.sched.onSuccess()
			ns := c.now().Sub(waitStart).Nanoseconds()
			st.RecordGet(int64(n), ns)

			return n, ns, nil
		}

		lastErr = rerr
		prevReason = reason
		if !retryable || attempt == c.sched.maxAttempts-1 {
			ns := c.now().Sub(waitStart).Nanoseconds()
			st.AddWaitNS(ns)

			return n, ns, lastErr
		}
		if berr := c.sched.sleepBackoff(ctx, attempt, retryAfter); berr != nil {
			ns := c.now().Sub(waitStart).Nanoseconds()
			st.AddWaitNS(ns)

			return 0, ns, berr
		}
	}

	return 0, -1, lastErr
}

func (c *Client) doGetRangeAttempt(
	ctx context.Context,
	userKey string,
	rawUserKey string,
	r objstore.ByteRange,
	target []byte,
	ifMatchHdr string,
	payloadHash string,
	creds objstore.Credentials,
	anonymous bool,
	cls objstore.PriorityClass,
) (n int, retryable bool, retryAfter string, retryReason objstore.RetryReason, err error) {
	if c.useProxy {
		escapedPath := c.buildEscapedObjectPath(c.objectFullKey(userKey))

		return c.doGetRangeViaHTTPTransport(ctx, userKey, escapedPath, r, target, ifMatchHdr, payloadHash, creds, anonymous, cls)
	}

	c.hedger.onPrimaryRequest()
	canHedge := c.hedger.enabled && !c.sched.IsHedgePaused() && c.pool.hasAlternateHealthyIP("")
	primarySlot := c.pool.pick("")

	var (
		winSlot   *ipSlot
		winConn   *h1Conn
		winHdrs   h1ParsedHeaders
		hedgeWait <-chan struct{}
	)

	if !canHedge {
		t0 := c.now()
		pc, hdrs, rerr := c.sendH1GetRangeHeaders(
			ctx,
			primarySlot,
			rawUserKey,
			r,
			ifMatchHdr,
			payloadHash,
			creds,
			anonymous,
			nil,
			nil,
		)
		ttfb := c.now().Sub(t0)
		if rerr != nil {
			c.metrics.RecordGet(cls, objstore.GetStatusErr, 0)

			return 0, isRetryableTransportError(ctx, rerr), "", classifyRetryReason(0, rerr), fmt.Errorf("s3 get %s: %w", userKey, rerr)
		}
		if hdrs.statusCode == http.StatusPartialContent || hdrs.statusCode == http.StatusOK {
			c.hedger.recordTTFB(r.Length, ttfb)
		}
		winSlot = primarySlot
		winConn = pc
		winHdrs = hdrs
	} else {
		hs := c.hedgePool.Get().(*hedgeSlot)
		hs.resetFields()
		hs.parentCtx = ctx
		hs.fallbackIP = primarySlot.ip
		hs.rawUserKey = rawUserKey
		hs.offset = r.Offset
		hs.length = r.Length
		hs.ifMatchHdr = ifMatchHdr
		hs.payloadHash = payloadHash
		hs.creds = creds
		hs.anonymous = anonymous
		hs.timer.Reset(c.hedger.delayFor(r.Length))

		t0 := c.now()
		primaryConn, primaryHdrs, primaryErr := c.sendH1GetRangeHeaders(
			ctx,
			primarySlot,
			rawUserKey,
			r,
			ifMatchHdr,
			payloadHash,
			creds,
			anonymous,
			&hs.primaryConn,
			&hs.primaryAborted,
		)
		ttfb := c.now().Sub(t0)
		stopped := hs.timer.Stop()

		hs.mu.Lock()
		if !hs.hedged {
			hs.disarmed = true
			hs.mu.Unlock()
			if stopped {
				hs.resetFields()
				c.hedgePool.Put(hs)
			}

			if primaryErr != nil {
				c.metrics.RecordGet(cls, objstore.GetStatusErr, 0)

				return 0, isRetryableTransportError(ctx, primaryErr), "", classifyRetryReason(0, primaryErr), fmt.Errorf("s3 get %s: %w", userKey, primaryErr)
			}
			if primaryHdrs.statusCode == http.StatusPartialContent || primaryHdrs.statusCode == http.StatusOK {
				c.hedger.recordTTFB(r.Length, ttfb)
			}
			winSlot = primarySlot
			winConn = primaryConn
			winHdrs = primaryHdrs
		} else if hs.hedgeWon {
			hSlot := hs.hedgeSlotRef
			hConn := hs.hedgeConnRef
			hHdrs := hs.hedgeHdrs
			hDone := hs.hedgeDone
			hs.mu.Unlock()

			<-hDone
			if primaryConn != nil {
				primaryConn.close()
			}
			c.hedger.hedgesWon.Add(1)
			c.metrics.RecordHedge(objstore.HedgeOutcomeWon)
			objstore.IOStatsFrom(ctx).AddHedgeWon()

			winSlot = hSlot
			winConn = hConn
			winHdrs = hHdrs
		} else {
			hs.winnerChosen = true
			hDone := hs.hedgeDone
			hs.mu.Unlock()

			hs.abortHedge()
			hedgeWait = hDone

			if primaryErr != nil {
				if hedgeWait != nil {
					<-hedgeWait
				}
				c.metrics.RecordHedge(objstore.HedgeOutcomeAborted)
				c.metrics.RecordGet(cls, objstore.GetStatusErr, 0)

				return 0, isRetryableTransportError(ctx, primaryErr), "", classifyRetryReason(0, primaryErr), fmt.Errorf("s3 get %s: %w", userKey, primaryErr)
			}
			if primaryHdrs.statusCode == http.StatusPartialContent || primaryHdrs.statusCode == http.StatusOK {
				c.hedger.recordTTFB(r.Length, ttfb)
				c.metrics.RecordHedge(objstore.HedgeOutcomeLost)
			} else {
				c.metrics.RecordHedge(objstore.HedgeOutcomeAborted)
			}
			winSlot = primarySlot
			winConn = primaryConn
			winHdrs = primaryHdrs
		}
	}

	recycleConn := false
	defer func() {
		if winConn != nil {
			if recycleConn {
				_ = winConn.conn.SetDeadline(time.Time{})
				c.releaseH1Conn(winSlot, winConn)
			} else {
				winConn.close()
			}
		}
		if hedgeWait != nil {
			<-hedgeWait
		}
	}()

	status := winHdrs.statusCode
	if status != http.StatusPartialContent && status != http.StatusOK {
		if winHdrs.bucketRegion != "" &&
			(status == http.StatusMovedPermanently || status == http.StatusTemporaryRedirect || status == http.StatusBadRequest) {
			c.signer.SetRegion(winHdrs.bucketRegion)
		}
		if isThrottleStatus(status) {
			c.sched.onThrottle()
		}
		errBody := readH1ErrorBody(winConn, winHdrs)
		recycleConn = !winConn.closeAfter
		apiErr := parseS3ErrorResponse(status, errBody, winHdrs.requestID)
		c.metrics.RecordGet(cls, getStatusFromHTTP(status), 0)

		return 0, isRetryableStatus(status), winHdrs.retryAfter, classifyRetryReason(status, nil), fmt.Errorf("s3 get %s: %w", userKey, apiErr)
	}

	var stopBodyCancel func() bool
	if ctx.Done() != nil {
		stopBodyCancel = context.AfterFunc(ctx, winConn.abort)
		defer stopBodyCancel()
	}
	bodyDeadline := time.Now().Add(h1BodyTransferTimeout)
	if dl, ok := ctx.Deadline(); ok && dl.Before(bodyDeadline) {
		bodyDeadline = dl
	}
	_ = winConn.conn.SetDeadline(bodyDeadline)

	var bodyReader io.Reader = winConn.br
	availContentLen := winHdrs.contentLength
	if winHdrs.chunked {
		bodyReader = httputil.NewChunkedReader(winConn.br)
		winConn.closeAfter = true
		availContentLen = -1
	}

	if status == http.StatusOK && r.Offset > 0 {
		skipped, serr := io.CopyN(io.Discard, bodyReader, r.Offset)
		if serr != nil || skipped < r.Offset {
			c.metrics.RecordGet(cls, objstore.GetStatusErr, 0)

			return 0, false, "", objstore.RetryReasonReset, fmt.Errorf("s3 get %s: %w", userKey, objstore.ErrShortRead)
		}
		if availContentLen >= r.Offset {
			availContentLen -= r.Offset
		}
	}

	if availContentLen >= 0 && availContentLen < r.Length {
		readN, _ := io.ReadFull(io.LimitReader(bodyReader, availContentLen), target[:availContentLen])
		recycleConn = readN == int(availContentLen) && !winConn.closeAfter
		c.metrics.RecordGet(cls, objstore.GetStatusErr, 0)

		return readN, false, "", objstore.RetryReasonReset, fmt.Errorf("s3 get %s: read %d of %d bytes: %w", userKey, readN, r.Length, objstore.ErrShortRead)
	}

	readN, readErr := io.ReadFull(bodyReader, target)
	if readErr != nil {
		c.metrics.RecordGet(cls, objstore.GetStatusErr, 0)
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			return 0, ctx.Err() == nil, "", objstore.RetryReasonReset, fmt.Errorf("s3 get %s mid-body eof after %d bytes: %w", userKey, readN, readErr)
		}

		return 0, isRetryableTransportError(ctx, readErr), "", classifyRetryReason(0, readErr), fmt.Errorf("s3 get %s read body: %w", userKey, readErr)
	}

	if availContentLen == r.Length && !winConn.closeAfter {
		recycleConn = true
	}
	fetchedN := int64(readN)
	if status == http.StatusOK && r.Offset > 0 {
		fetchedN += r.Offset
		objstore.IOStatsFrom(ctx).AddFetchedBytes(r.Offset)
	}
	c.metrics.RecordGet(cls, objstore.GetStatusOK, fetchedN)

	return readN, false, "", 0, nil
}

func (c *Client) doGetRangeViaHTTPTransport(
	ctx context.Context,
	userKey string,
	escapedPath string,
	r objstore.ByteRange,
	target []byte,
	ifMatchHdr string,
	payloadHash string,
	creds objstore.Credentials,
	anonymous bool,
	cls objstore.PriorityClass,
) (n int, retryable bool, retryAfter string, retryReason objstore.RetryReason, err error) {
	slot := c.pool.pick("")
	ct, reqCtx := acquireConnTracker(ctx)
	req, pgr := c.signer.buildSignedGetRange(
		reqCtx,
		c.scheme,
		slot.addr,
		c.hostHeader,
		escapedPath,
		r.Offset,
		r.Length,
		ifMatchHdr,
		payloadHash,
		creds,
		anonymous,
		c.now(),
	)
	resp, rtErr := c.transport.RoundTrip(req)
	if rtErr != nil {
		ct.release(c.now().UnixNano())
		c.metrics.RecordGet(cls, objstore.GetStatusErr, 0)

		return 0, isRetryableTransportError(ctx, rtErr), "", classifyRetryReason(0, rtErr), fmt.Errorf("s3 get %s: %w", userKey, rtErr)
	}
	clean := false
	defer func() {
		if resp.Body != nil {
			_ = resp.Body.Close()
		}
		resp.Request = nil
		ct.release(c.now().UnixNano())
		if clean {
			releasePooledGetReq(pgr)
		}
	}()
	if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
		if isThrottleStatus(resp.StatusCode) {
			c.sched.onThrottle()
		}
		retryAfter = resp.Header.Get("Retry-After")
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 32<<10))
		apiErr := parseS3ErrorResponse(resp.StatusCode, errBody, resp.Header.Get("X-Amz-Request-Id"))
		c.metrics.RecordGet(cls, getStatusFromHTTP(resp.StatusCode), 0)

		return 0, isRetryableStatus(resp.StatusCode), retryAfter, classifyRetryReason(resp.StatusCode, nil), fmt.Errorf("s3 get %s: %w", userKey, apiErr)
	}
	// A server or proxy may ignore Range and send the full object with 200.
	// As in the direct HTTP/1.1 path, skip its prefix before filling target.
	availContentLen := resp.ContentLength
	if resp.StatusCode == http.StatusOK && r.Offset > 0 {
		skipped, skipErr := io.CopyN(io.Discard, resp.Body, r.Offset)
		if skipErr != nil || skipped < r.Offset {
			c.metrics.RecordGet(cls, objstore.GetStatusErr, 0)
			if ctx.Err() != nil {
				return 0, false, "", objstore.RetryReasonReset, ctx.Err()
			}

			return 0, false, "", objstore.RetryReasonReset, fmt.Errorf("s3 get %s: %w", userKey, objstore.ErrShortRead)
		}
		if availContentLen >= r.Offset {
			availContentLen -= r.Offset
		}
	}
	readN, readErr := io.ReadFull(resp.Body, target)
	if readErr != nil {
		c.metrics.RecordGet(cls, objstore.GetStatusErr, 0)
		if (errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF)) &&
			availContentLen >= 0 && availContentLen < r.Length {
			return readN, false, "", objstore.RetryReasonReset, fmt.Errorf("s3 get %s: %w", userKey, objstore.ErrShortRead)
		}

		return 0, ctx.Err() == nil, "", classifyRetryReason(0, readErr), fmt.Errorf("s3 get %s: %w", userKey, readErr)
	}
	clean = true
	fetchedN := int64(readN)
	if resp.StatusCode == http.StatusOK && r.Offset > 0 {
		fetchedN += r.Offset
		objstore.IOStatsFrom(ctx).AddFetchedBytes(r.Offset)
	}
	c.metrics.RecordGet(cls, objstore.GetStatusOK, fetchedN)

	return readN, false, "", 0, nil
}

// GetRangesCoalesced merges nearby ranges within opts.Class's coalescing policy,
// reserves 4 KiB-aligned DMA buffers from c.alignedPool charged to mem.BudgetFrom(ctx),
// reads HTTP response bodies directly via zero-copy io.ReadFull, and invokes onRange
// for each requested range.
func (c *Client) GetRangesCoalesced(
	ctx context.Context,
	key string,
	ranges []objstore.ByteRange,
	opts objstore.GetOptions,
	onRange func(idx int, data []byte) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.closed.Load() {
		return objstore.ErrClosed
	}
	if len(ranges) == 0 {
		return nil
	}
	if err := objstore.ValidateRanges(ranges); err != nil {
		return err
	}

	policy := c.CoalescePolicy(opts.Class)
	var (
		sc    *objstore.CoalesceScratch
		spans []objstore.CoalescedSpan
	)
	if len(ranges) <= len(sc.Spans) {
		sc = c.coalescePool.Get()
		defer c.coalescePool.Put(sc)
		spans = objstore.CoalesceRangesInto(ranges, policy, sc.Spans[:0], sc.Items[:0])
	} else {
		spans = objstore.CoalesceRanges(ranges, policy)
	}
	if len(spans) == 0 {
		return nil
	}

	budget := mem.BudgetFrom(ctx)
	st := objstore.IOStatsFrom(ctx)
	if len(spans) == 1 {
		sp := spans[0]
		sc := objstore.SizeClassForBytes(sp.Range.Length)
		waitStart := c.now()
		c.metrics.BeginOp(objstore.StoreOpGetRange)
		ql, err := c.sched.acquire(ctx)
		if err != nil {
			c.endOp(objstore.StoreOpGetRange, sc, waitStart)

			return budget.Check(err)
		}
		abuf, err := c.alignedPool.Get(ctx, int(sp.Range.Length), "s3.coalesce")
		if err != nil {
			c.sched.release(ql)
			c.endOp(objstore.StoreOpGetRange, sc, waitStart)

			return budget.Check(err)
		}
		var waitNS int64
		_, waitNS, err = c.getRangeWithSlot(ctx, key, sp.Range, abuf.Bytes, opts, waitStart)
		c.sched.release(ql)
		c.endOpWithWait(objstore.StoreOpGetRange, sc, waitStart, waitNS)
		if err != nil {
			c.alignedPool.Put(abuf)

			return budget.Check(err)
		}

		st.AddCoalescedHoleBytes(sp.HoleBytes)
		c.metrics.AddCoalescedHoleBytes(opts.Class, sp.HoleBytes)
		for _, it := range sp.Items {
			end := it.RelOffset + it.Length
			if err := onRange(it.CallerIdx, abuf.Bytes[it.RelOffset:end:end]); err != nil {
				c.alignedPool.Put(abuf)

				return budget.Check(err)
			}
		}
		c.alignedPool.Put(abuf)

		return nil
	}

	return c.getRangesCoalescedParallel(ctx, key, spans, opts, st, budget, onRange)
}

func (c *Client) coalesceWorkerLimit(ctx context.Context) int {
	limit := c.perQueryMaxInFlight
	if limit <= 0 {
		limit = 64
	}
	if ql := objstore.QueryLimiterFrom(ctx); ql != nil && ql.Cap() > 0 && ql.Cap() < limit {
		limit = ql.Cap()
	}
	if aimd := c.AIMDLimit(); aimd > 0 && aimd < limit {
		limit = aimd
	}
	if limit < 1 {
		return 1
	}

	return limit
}

func (c *Client) getRangesCoalescedParallel(
	ctx context.Context,
	key string,
	spans []objstore.CoalescedSpan,
	opts objstore.GetOptions,
	st *objstore.IOStats,
	budget *mem.Budget,
	onRange func(idx int, data []byte) error,
) error {
	spanCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	workers := min(len(spans), c.coalesceWorkerLimit(ctx))
	var (
		nextIdx  atomic.Int64
		cbMu     sync.Mutex
		firstErr error
		errOnce  sync.Once
		wg       sync.WaitGroup
	)
	setErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(spans) || spanCtx.Err() != nil {
					return
				}
				sp := spans[idx]
				sc := objstore.SizeClassForBytes(sp.Range.Length)
				waitStart := c.now()
				c.metrics.BeginOp(objstore.StoreOpGetRange)
				ql, err := c.sched.acquire(spanCtx)
				if err != nil {
					c.endOp(objstore.StoreOpGetRange, sc, waitStart)
					setErr(err)

					return
				}
				abuf, err := c.alignedPool.Get(spanCtx, int(sp.Range.Length), "s3.coalesce")
				if err != nil {
					c.sched.release(ql)
					c.endOp(objstore.StoreOpGetRange, sc, waitStart)
					setErr(err)

					return
				}
				var waitNS int64
				_, waitNS, err = c.getRangeWithSlot(spanCtx, key, sp.Range, abuf.Bytes, opts, waitStart)
				c.sched.release(ql)
				c.endOpWithWait(objstore.StoreOpGetRange, sc, waitStart, waitNS)
				if err != nil {
					c.alignedPool.Put(abuf)
					setErr(err)

					return
				}

				st.AddCoalescedHoleBytes(sp.HoleBytes)
				c.metrics.AddCoalescedHoleBytes(opts.Class, sp.HoleBytes)
				cbMu.Lock()
				var cbErr error
				for _, it := range sp.Items {
					if spanCtx.Err() != nil {
						break
					}
					end := it.RelOffset + it.Length
					if err := onRange(it.CallerIdx, abuf.Bytes[it.RelOffset:end:end]); err != nil {
						cbErr = err

						break
					}
				}
				cbMu.Unlock()
				c.alignedPool.Put(abuf)

				if cbErr != nil {
					setErr(cbErr)

					return
				}
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return budget.Check(firstErr)
	}

	return nil
}

// Put writes key using a single-shot PUT for payloads <= 64 MiB and parallel
// streaming 16 MiB Multipart Upload for payloads > 64 MiB.
func (c *Client) Put(ctx context.Context, key string, body io.Reader, opts objstore.PutOptions) (objstore.ObjectMeta, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return objstore.ObjectMeta{}, err
	}
	if c.closed.Load() {
		return objstore.ObjectMeta{}, objstore.ErrClosed
	}
	if opts.IfNoneMatch && opts.IfMatchETag != "" {
		return objstore.ObjectMeta{}, fmt.Errorf("s3 put %s: cannot combine IfNoneMatch and IfMatchETag", key)
	}

	fullKey := c.objectFullKey(key)

	// Known content length > 64 MiB streams straight to multipart upload without pre-buffering 64 MiB.
	if opts.ContentLength > c.singlePutMaxBytes {
		return c.putMultipart(ctx, key, fullKey, nil, body, opts)
	}

	// Known content length <= 64 MiB with a seekable reader and TLS UNSIGNED-PAYLOAD
	// streams zero-copy directly from the reader without allocating a copy buffer.
	if opts.ContentLength > 0 && opts.ContentLength <= c.singlePutMaxBytes {
		if rs, ok := body.(io.ReadSeeker); ok && c.useUnsignedPayload() {
			return c.putSingleSeekable(ctx, key, fullKey, rs, opts)
		}
	}

	single, chunks, atEOF, err := readUpToThreshold(ctx, body, c.singlePutMaxBytes, c.multipartPartBytes)
	if err != nil {
		return objstore.ObjectMeta{}, fmt.Errorf("s3 put %s read payload: %w", key, err)
	}
	if !atEOF || len(chunks) > 0 {
		var rem io.Reader
		if !atEOF {
			rem = body
		}

		return c.putMultipart(ctx, key, fullKey, chunks, rem, opts)
	}

	if opts.ContentLength > 0 && int64(len(single)) != opts.ContentLength {
		return objstore.ObjectMeta{}, fmt.Errorf("s3 put %s: read %d bytes, want %d: %w",
			key, len(single), opts.ContentLength, objstore.ErrShortRead)
	}

	return c.putSingleBuffered(ctx, key, fullKey, single, opts)
}

func (c *Client) putSingleBuffered(
	ctx context.Context,
	userKey string,
	fullKey string,
	payload []byte,
	opts objstore.PutOptions,
) (objstore.ObjectMeta, error) {
	waitStart := c.now()
	c.metrics.BeginOp(objstore.StoreOpPut)
	defer c.endOp(objstore.StoreOpPut, objstore.SizeClassForBytes(int64(len(payload))), waitStart)

	computedCRC := ChecksumCRC32C(payload)
	if opts.HasCRC32C && computedCRC != opts.CRC32C {
		return objstore.ObjectMeta{}, fmt.Errorf("s3 put %s: payload crc32c %08x != expected %08x: %w",
			userKey, computedCRC, opts.CRC32C, objstore.ErrChecksumMismatch)
	}
	crcB64 := FormatCRC32CBase64(computedCRC)

	hdrs := make(http.Header, 4)
	if opts.ContentType != "" {
		hdrs.Set("Content-Type", opts.ContentType)
	}
	if opts.IfNoneMatch {
		hdrs.Set("If-None-Match", "*")
	}
	if opts.IfMatchETag != "" {
		hdrs.Set("If-Match", objstore.FormatETagHeader(opts.IfMatchETag))
	}
	hdrs.Set("X-Amz-Checksum-Crc32c", crcB64)

	payloadHash := UnsignedPayload
	if !c.useUnsignedPayload() {
		if len(payload) == 0 {
			payloadHash = EmptyPayloadSHA256
		} else {
			sum := sha256.Sum256(payload)
			payloadHash = hex.EncodeToString(sum[:])
		}
	}

	_, respHdr, err := c.doBufferedRequest(ctx, http.MethodPut, fullKey, "", hdrs, payload, payloadHash)
	if err != nil {
		return objstore.ObjectMeta{}, fmt.Errorf("s3 put %s: %w", userKey, err)
	}

	if echoed := respHdr.Get("X-Amz-Checksum-Crc32c"); echoed != "" && echoed != crcB64 {
		return objstore.ObjectMeta{}, fmt.Errorf("s3 put %s echoed crc32c %q != %q: %w",
			userKey, echoed, crcB64, objstore.ErrChecksumMismatch)
	}

	lastMod := parseS3Time(respHdr.Get("Last-Modified"))
	if lastMod.IsZero() {
		lastMod = c.now().UTC()
	}

	return objstore.ObjectMeta{
		Key:          userKey,
		Size:         int64(len(payload)),
		ETag:         objstore.NormalizeETag(respHdr.Get("ETag")),
		LastModified: lastMod,
	}, nil
}

func (c *Client) putSingleSeekable(
	ctx context.Context,
	userKey string,
	fullKey string,
	rs io.ReadSeeker,
	opts objstore.PutOptions,
) (objstore.ObjectMeta, error) {
	waitStart := c.now()
	c.metrics.BeginOp(objstore.StoreOpPut)
	defer c.endOp(objstore.StoreOpPut, objstore.SizeClassForBytes(opts.ContentLength), waitStart)

	startPos, err := rs.Seek(0, io.SeekCurrent)
	if err != nil {
		return objstore.ObjectMeta{}, fmt.Errorf("s3 put %s seek: %w", userKey, err)
	}

	crc := opts.CRC32C
	if !opts.HasCRC32C {
		h := crc32NewCastagnoli()
		copied, cerr := io.CopyN(h, rs, opts.ContentLength)
		if cerr != nil || copied != opts.ContentLength {
			return objstore.ObjectMeta{}, fmt.Errorf("s3 put %s checksum scan: %w", userKey, objstore.ErrShortRead)
		}
		crc = h.Sum32()
	}
	crcB64 := FormatCRC32CBase64(crc)

	hdrs := make(http.Header, 4)
	if opts.ContentType != "" {
		hdrs.Set("Content-Type", opts.ContentType)
	}
	if opts.IfNoneMatch {
		hdrs.Set("If-None-Match", "*")
	}
	if opts.IfMatchETag != "" {
		hdrs.Set("If-Match", objstore.FormatETagHeader(opts.IfMatchETag))
	}
	hdrs.Set("X-Amz-Checksum-Crc32c", crcB64)

	ql, err := c.sched.acquire(ctx)
	if err != nil {
		return objstore.ObjectMeta{}, err
	}
	defer c.sched.release(ql)

	escapedPath := c.buildEscapedObjectPath(fullKey)
	st := objstore.IOStatsFrom(ctx)
	var (
		lastErr    error
		prevReason objstore.RetryReason
	)
	for attempt := range c.sched.maxAttempts {
		if err := ctx.Err(); err != nil {
			return objstore.ObjectMeta{}, err
		}
		if attempt > 0 {
			st.AddRetry()
			c.metrics.RecordRetry(prevReason)
		}
		if _, serr := rs.Seek(startPos, io.SeekStart); serr != nil {
			return objstore.ObjectMeta{}, fmt.Errorf("s3 put %s rewind: %w", userKey, serr)
		}
		creds, anon, cerr := c.retrieveCreds(ctx)
		if cerr != nil {
			return objstore.ObjectMeta{}, cerr
		}

		slot := c.pool.pick("")
		ct, reqCtx := acquireConnTracker(ctx)
		req := &http.Request{
			Method:        http.MethodPut,
			Proto:         "HTTP/1.1",
			ProtoMajor:    1,
			ProtoMinor:    1,
			URL:           &url.URL{Scheme: c.scheme, Host: slot.addr, Path: unescapeOrSame(escapedPath), RawPath: escapedPath},
			Host:          c.hostHeader,
			Header:        hdrs.Clone(),
			Body:          io.NopCloser(io.LimitReader(rs, opts.ContentLength)),
			ContentLength: opts.ContentLength,
		}
		req = req.WithContext(reqCtx)
		if !anon {
			if serr := c.signer.SignRequest(req, creds, UnsignedPayload, c.now()); serr != nil {
				ct.release(c.now().UnixNano())

				return objstore.ObjectMeta{}, serr
			}
		}

		resp, rtErr := c.transport.RoundTrip(req)
		if rtErr != nil {
			ct.release(c.now().UnixNano())
			lastErr = rtErr
			prevReason = classifyRetryReason(0, rtErr)
			if !isRetryableTransportError(ctx, rtErr) || attempt == c.sched.maxAttempts-1 {
				return objstore.ObjectMeta{}, fmt.Errorf("s3 put %s: %w", userKey, lastErr)
			}
			if berr := c.sched.sleepBackoff(ctx, attempt, ""); berr != nil {
				return objstore.ObjectMeta{}, berr
			}

			continue
		}

		status := resp.StatusCode
		respHdr := resp.Header
		if status >= 200 && status < 300 {
			drainAndClose(resp.Body)
			ct.release(c.now().UnixNano())
			c.sched.onSuccess()

			if echoed := respHdr.Get("X-Amz-Checksum-Crc32c"); echoed != "" && echoed != crcB64 {
				return objstore.ObjectMeta{}, fmt.Errorf("s3 put %s echoed crc32c %q != %q: %w",
					userKey, echoed, crcB64, objstore.ErrChecksumMismatch)
			}
			lastMod := parseS3Time(respHdr.Get("Last-Modified"))
			if lastMod.IsZero() {
				lastMod = c.now().UTC()
			}

			return objstore.ObjectMeta{
				Key:          userKey,
				Size:         opts.ContentLength,
				ETag:         objstore.NormalizeETag(respHdr.Get("ETag")),
				LastModified: lastMod,
			}, nil
		}

		if isThrottleStatus(status) {
			c.sched.onThrottle()
		}
		retryAfter := respHdr.Get("Retry-After")
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 32<<10))
		_ = resp.Body.Close()
		ct.release(c.now().UnixNano())

		apiErr := parseS3ErrorResponse(status, errBody, respHdr.Get("X-Amz-Request-Id"))
		lastErr = apiErr
		prevReason = classifyRetryReason(status, nil)
		if !isRetryableStatus(status) || attempt == c.sched.maxAttempts-1 {
			return objstore.ObjectMeta{}, fmt.Errorf("s3 put %s: %w", userKey, lastErr)
		}
		if berr := c.sched.sleepBackoff(ctx, attempt, retryAfter); berr != nil {
			return objstore.ObjectMeta{}, berr
		}
	}

	return objstore.ObjectMeta{}, fmt.Errorf("s3 put %s: %w", userKey, lastErr)
}

// PutIfNoneMatch atomically creates key only if it does not exist (If-None-Match: *).
func (c *Client) PutIfNoneMatch(ctx context.Context, key string, body io.Reader, opts objstore.PutOptions) (objstore.ObjectMeta, error) {
	opts.IfNoneMatch = true
	opts.IfMatchETag = ""

	return c.Put(ctx, key, body, opts)
}

// PutIfMatch atomically updates key only if its current ETag matches etag (If-Match: "<etag>").
func (c *Client) PutIfMatch(ctx context.Context, key string, etag string, body io.Reader, opts objstore.PutOptions) (objstore.ObjectMeta, error) {
	if strings.TrimSpace(etag) == "" {
		return objstore.ObjectMeta{}, fmt.Errorf("s3 put %s: empty if-match etag: %w", key, objstore.ErrPreconditionFailed)
	}
	opts.IfNoneMatch = false
	opts.IfMatchETag = etag

	return c.Put(ctx, key, body, opts)
}

// Head fetches object metadata for key via HTTP HEAD without transferring object bytes.
func (c *Client) Head(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return objstore.ObjectMeta{}, err
	}
	if c.closed.Load() {
		return objstore.ObjectMeta{}, objstore.ErrClosed
	}

	fullKey := c.objectFullKey(key)
	waitStart := c.now()
	c.metrics.BeginOp(objstore.StoreOpHead)
	defer c.endOp(objstore.StoreOpHead, objstore.SizeClassLE256K, waitStart)

	_, hdr, err := c.doBufferedRequest(ctx, http.MethodHead, fullKey, "", nil, nil, c.emptyPayloadHash())
	if err != nil {
		return objstore.ObjectMeta{}, fmt.Errorf("s3 head %s: %w", key, err)
	}

	var size int64
	if cl := strings.TrimSpace(hdr.Get("Content-Length")); cl != "" {
		size, _ = strconv.ParseInt(cl, 10, 64)
	}

	return objstore.ObjectMeta{
		Key:          key,
		Size:         size,
		ETag:         objstore.NormalizeETag(hdr.Get("ETag")),
		LastModified: parseS3Time(hdr.Get("Last-Modified")),
	}, nil
}

func getStatusForErr(err error) objstore.GetStatus {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return getStatusFromHTTP(apiErr.StatusCode)
	}
	switch {
	case errors.Is(err, objstore.ErrNotFound):
		return objstore.GetStatus404
	case errors.Is(err, objstore.ErrPreconditionFailed):
		return objstore.GetStatus412
	default:
		return objstore.GetStatusErr
	}
}

// Get reads an entire object and its metadata in a single HTTP GET request.
func (c *Client) Get(ctx context.Context, key string, opts objstore.GetOptions) ([]byte, objstore.ObjectMeta, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, objstore.ObjectMeta{}, err
	}
	if c.closed.Load() {
		return nil, objstore.ObjectMeta{}, objstore.ErrClosed
	}

	fullKey := c.objectFullKey(key)
	var hdrs http.Header
	if opts.IfMatchETag != "" {
		hdrs = http.Header{
			"If-Match": []string{objstore.FormatETagHeader(opts.IfMatchETag)},
		}
	}

	waitStart := c.now()
	c.metrics.BeginOp(objstore.StoreOpGetRange)

	body, respHdr, err := c.doBufferedRequestWithLimit(ctx, http.MethodGet, fullKey, "", hdrs, nil, c.emptyPayloadHash(), opts.MaxBytes)
	if err != nil {
		c.endOp(objstore.StoreOpGetRange, objstore.SizeClassLE256K, waitStart)
		c.metrics.RecordGet(opts.Class, getStatusForErr(err), 0)

		return nil, objstore.ObjectMeta{}, fmt.Errorf("s3 get %s: %w", key, err)
	}

	elapsedNS := c.now().Sub(waitStart).Nanoseconds()
	c.endOp(objstore.StoreOpGetRange, objstore.SizeClassForBytes(int64(len(body))), waitStart)
	c.metrics.RecordGet(opts.Class, objstore.GetStatusOK, int64(len(body)))
	objstore.IOStatsFrom(ctx).RecordGet(int64(len(body)), elapsedNS)

	meta := objstore.ObjectMeta{
		Key:          key,
		Size:         int64(len(body)),
		ETag:         objstore.NormalizeETag(respHdr.Get("ETag")),
		LastModified: parseS3Time(respHdr.Get("Last-Modified")),
	}

	return body, meta, nil
}

// GetTail fetches up to maxBytes from the end of key in a single suffix-range
// GET (Range: bytes=-<maxBytes>), returning the tail bytes along with full
// object Size (from Content-Range) and ETag with zero HEAD requests.
func (c *Client) GetTail(ctx context.Context, key string, maxBytes int64, opts objstore.GetOptions) ([]byte, objstore.ObjectMeta, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, objstore.ObjectMeta{}, err
	}
	if c.closed.Load() {
		return nil, objstore.ObjectMeta{}, objstore.ErrClosed
	}
	if maxBytes <= 0 {
		return nil, objstore.ObjectMeta{}, objstore.ErrInvalidRange
	}

	fullKey := c.objectFullKey(key)
	hdrs := http.Header{
		"Range": []string{"bytes=-" + strconv.FormatInt(maxBytes, 10)},
	}
	if opts.IfMatchETag != "" {
		hdrs.Set("If-Match", objstore.FormatETagHeader(opts.IfMatchETag))
	}

	waitStart := c.now()
	c.metrics.BeginOp(objstore.StoreOpGetRange)

	var fetched, totalSize int64
	body, respHdr, err := c.doBufferedRequestWithReader(ctx, http.MethodGet, fullKey, "", hdrs, nil, c.emptyPayloadHash(), func(resp *http.Response) ([]byte, error) {
		out, n, size, err := readSuffixResponse(resp, maxBytes)
		fetched, totalSize = n, size
		return out, err
	})
	if err != nil {
		c.endOp(objstore.StoreOpGetRange, objstore.SizeClassForBytes(maxBytes), waitStart)
		c.metrics.RecordGet(opts.Class, getStatusForErr(err), 0)

		return nil, objstore.ObjectMeta{}, fmt.Errorf("s3 get tail %s: %w", key, err)
	}

	c.endOp(objstore.StoreOpGetRange, objstore.SizeClassForBytes(fetched), waitStart)
	c.metrics.RecordGet(opts.Class, objstore.GetStatusOK, fetched)
	objstore.IOStatsFrom(ctx).RecordGet(fetched, c.now().Sub(waitStart).Nanoseconds())

	meta := objstore.ObjectMeta{
		Key:          key,
		Size:         totalSize,
		ETag:         objstore.NormalizeETag(respHdr.Get("ETag")),
		LastModified: parseS3Time(respHdr.Get("Last-Modified")),
	}

	return body, meta, nil
}

// List iterates over every object matching prefix using S3 ListObjectsV2 pagination.
func (c *Client) List(ctx context.Context, prefix string, fn func(objstore.ObjectMeta) error) error {
	return c.ListAfter(ctx, prefix, "", fn)
}

// ListAfter iterates over objects matching prefix strictly greater than startAfter
// using S3 ListObjectsV2 start-after pagination.
func (c *Client) ListAfter(ctx context.Context, prefix, startAfter string, fn func(objstore.ObjectMeta) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.closed.Load() {
		return objstore.ErrClosed
	}

	fullPrefix := c.objectFullKey(prefix)
	fullStartAfter := ""
	if startAfter != "" {
		fullStartAfter = c.objectFullKey(startAfter)
	}
	continuation := ""
	waitStart := c.now()
	c.metrics.BeginOp(objstore.StoreOpList)
	defer c.endOp(objstore.StoreOpList, objstore.SizeClassLE256K, waitStart)

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var q strings.Builder
		q.WriteString("list-type=2")
		if fullPrefix != "" {
			q.WriteString("&prefix=")
			q.WriteString(encodeRFC3986String(fullPrefix, true))
		}
		if continuation != "" {
			q.WriteString("&continuation-token=")
			q.WriteString(encodeRFC3986String(continuation, true))
		} else if fullStartAfter != "" {
			q.WriteString("&start-after=")
			q.WriteString(encodeRFC3986String(fullStartAfter, true))
		}

		body, _, err := c.doBufferedRequest(ctx, http.MethodGet, "", q.String(), nil, nil, c.emptyPayloadHash())
		if err != nil {
			return fmt.Errorf("s3 list %s: %w", prefix, err)
		}

		page, err := parseListObjectsV2XML(body)
		if err != nil {
			return fmt.Errorf("s3 list %s: %w", prefix, err)
		}
		for _, item := range page.Contents {
			if err := ctx.Err(); err != nil {
				return err
			}
			meta := objstore.ObjectMeta{
				Key:          c.stripPrefix(item.Key),
				Size:         item.Size,
				ETag:         objstore.NormalizeETag(item.ETag),
				LastModified: parseS3Time(item.LastModified),
			}
			if err := fn(meta); err != nil {
				return err
			}
		}

		if !page.IsTruncated || page.NextContinuationToken == "" {
			return nil
		}
		continuation = page.NextContinuationToken
	}
}

// Delete removes key idempotently via HTTP DELETE.
func (c *Client) Delete(ctx context.Context, key string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.closed.Load() {
		return objstore.ErrClosed
	}

	fullKey := c.objectFullKey(key)
	waitStart := c.now()
	c.metrics.BeginOp(objstore.StoreOpDelete)
	defer c.endOp(objstore.StoreOpDelete, objstore.SizeClassLE256K, waitStart)

	_, _, err := c.doBufferedRequest(ctx, http.MethodDelete, fullKey, "", nil, nil, c.emptyPayloadHash())
	if errors.Is(err, objstore.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("s3 delete %s: %w", key, err)
	}

	return nil
}

const maxS3DeleteBatch = 1000

// DeleteBatch removes up to 1,000 keys per S3 DeleteObjects (POST /?delete)
// request idempotently.
func (c *Client) DeleteBatch(ctx context.Context, keys []string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.closed.Load() {
		return objstore.ErrClosed
	}
	if len(keys) == 0 {
		return nil
	}

	fullKeys := make([]string, len(keys))
	for i, k := range keys {
		fullKeys[i] = c.objectFullKey(k)
	}

	for off := 0; off < len(fullKeys); off += maxS3DeleteBatch {
		end := min(off+maxS3DeleteBatch, len(fullKeys))
		payload := encodeDeleteObjectsXML(fullKeys[off:end])
		hdrs := http.Header{
			"Content-Type": []string{"application/xml"},
		}
		if c.isExpress {
			var crcBytes [4]byte
			binary.BigEndian.PutUint32(crcBytes[:], crc32.Checksum(payload, castagnoliTable))
			hdrs["X-Amz-Checksum-Crc32c"] = []string{base64.StdEncoding.EncodeToString(crcBytes[:])}
		} else {
			sumMD5 := md5.Sum(payload)
			hdrs["Content-MD5"] = []string{base64.StdEncoding.EncodeToString(sumMD5[:])}
		}
		payloadHash := UnsignedPayload
		if !c.useUnsignedPayload() {
			sumSHA := sha256.Sum256(payload)
			payloadHash = hex.EncodeToString(sumSHA[:])
		}

		waitStart := c.now()
		c.metrics.BeginOp(objstore.StoreOpDelete)
		body, _, err := c.doBufferedRequest(ctx, http.MethodPost, "", "delete=", hdrs, payload, payloadHash)
		c.endOp(objstore.StoreOpDelete, objstore.SizeClassForBytes(int64(len(payload))), waitStart)
		if err != nil {
			return fmt.Errorf("s3 delete batch (%d keys): %w", end-off, err)
		}
		if err := parseDeleteObjectsXML(body); err != nil {
			return fmt.Errorf("s3 delete batch (%d keys): %w", end-off, err)
		}
	}

	return nil
}

var (
	_ objstore.ObjectGetter = (*Client)(nil)
	_ objstore.PrefixLister = (*Client)(nil)
	_ objstore.BatchDeleter = (*Client)(nil)
)

// Close stops background DNS refreshes, waits for any exiting hedge goroutines,
// and closes idle HTTP/1.1 connections.
func (c *Client) Close() error {
	c.stateMu.Lock()
	c.closed.Store(true)
	c.stateMu.Unlock()

	c.wg.Wait()
	c.transport.CloseIdleConnections()
	c.pool.close()

	return nil
}

// doBufferedRequest executes a control/write HTTP request (HEAD, PUT, POST,
// DELETE, ListObjectsV2 GET) through the two-level semaphore and AIMD retry loop.
func (c *Client) doBufferedRequest(
	ctx context.Context,
	method string,
	fullKey string,
	rawQuery string,
	extraHeaders http.Header,
	bodyBytes []byte,
	payloadHash string,
) (respBody []byte, respHeader http.Header, err error) {
	return c.doBufferedRequestWithLimit(ctx, method, fullKey, rawQuery, extraHeaders, bodyBytes, payloadHash, bufferedRequestLimit)
}

// doBufferedRequestWithLimit retains the response cap for control requests.
// Get can supply its own limit or opt out by passing zero. Never report
// a truncated response as a successful read.
func (c *Client) doBufferedRequestWithLimit(
	ctx context.Context,
	method string,
	fullKey string,
	rawQuery string,
	extraHeaders http.Header,
	bodyBytes []byte,
	payloadHash string,
	responseLimit int64,
) (respBody []byte, respHeader http.Header, err error) {
	return c.doBufferedRequestWithReader(ctx, method, fullKey, rawQuery, extraHeaders, bodyBytes, payloadHash, func(resp *http.Response) ([]byte, error) {
		return readBufferedResponse(resp, responseLimit)
	})
}

func (c *Client) doBufferedRequestWithReader(
	ctx context.Context,
	method string,
	fullKey string,
	rawQuery string,
	extraHeaders http.Header,
	bodyBytes []byte,
	payloadHash string,
	readBody func(*http.Response) ([]byte, error),
) (respBody []byte, respHeader http.Header, err error) {
	waitStart := c.now()
	ql, err := c.sched.acquire(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer c.sched.release(ql)

	escapedPath := c.buildEscapedObjectPath(fullKey)
	st := objstore.IOStatsFrom(ctx)

	var (
		lastErr    error
		prevReason objstore.RetryReason
	)
	for attempt := range c.sched.maxAttempts {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if c.closed.Load() {
			return nil, nil, objstore.ErrClosed
		}
		if attempt > 0 {
			st.AddRetry()
			c.metrics.RecordRetry(prevReason)
		}

		creds, anon, cerr := c.retrieveCreds(ctx)
		if cerr != nil {
			return nil, nil, cerr
		}

		slot := c.pool.pick("")
		ct, reqCtx := acquireConnTracker(ctx)

		hdr := make(http.Header, len(extraHeaders)+4)
		for k, vals := range extraHeaders {
			cp := make([]string, len(vals))
			copy(cp, vals)
			hdr[k] = cp
		}

		var bodyReader io.ReadCloser
		var getBody func() (io.ReadCloser, error)
		if len(bodyBytes) > 0 {
			bodyReader = io.NopCloser(bytes.NewReader(bodyBytes))
			getBody = func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(bodyBytes)), nil
			}
		}

		req := &http.Request{
			Method:        method,
			Proto:         "HTTP/1.1",
			ProtoMajor:    1,
			ProtoMinor:    1,
			URL:           &url.URL{Scheme: c.scheme, Host: slot.addr, Path: unescapeOrSame(escapedPath), RawPath: escapedPath, RawQuery: rawQuery},
			Host:          c.hostHeader,
			Header:        hdr,
			Body:          bodyReader,
			GetBody:       getBody,
			ContentLength: int64(len(bodyBytes)),
		}
		req = req.WithContext(reqCtx)

		if !anon {
			if serr := c.signer.SignRequest(req, creds, payloadHash, c.now()); serr != nil {
				ct.release(c.now().UnixNano())

				return nil, nil, serr
			}
		}

		resp, rtErr := c.transport.RoundTrip(req)
		if rtErr != nil {
			ct.release(c.now().UnixNano())
			lastErr = rtErr
			prevReason = classifyRetryReason(0, rtErr)
			if !isRetryableTransportError(ctx, rtErr) || attempt == c.sched.maxAttempts-1 {
				st.AddWaitNS(c.now().Sub(waitStart).Nanoseconds())

				return nil, nil, lastErr
			}
			if berr := c.sched.sleepBackoff(ctx, attempt, ""); berr != nil {
				st.AddWaitNS(c.now().Sub(waitStart).Nanoseconds())

				return nil, nil, berr
			}

			continue
		}

		status := resp.StatusCode
		rHdr := resp.Header
		if status >= 200 && status < 300 {
			var out []byte
			var rerr error
			if method != http.MethodHead && resp.Body != nil {
				out, rerr = readBody(resp)
			}
			if errors.Is(rerr, objstore.ErrObjectTooLarge) || errors.Is(rerr, objstore.ErrInvalidRange) {
				// Do not drain a response outside the requested bounds.
				_ = resp.Body.Close()
			} else {
				drainAndClose(resp.Body)
			}
			ct.release(c.now().UnixNano())

			if rerr != nil {
				lastErr = rerr
				prevReason = classifyRetryReason(0, rerr)
				if !isRetryableTransportError(ctx, rerr) || attempt == c.sched.maxAttempts-1 {
					st.AddWaitNS(c.now().Sub(waitStart).Nanoseconds())

					return nil, nil, lastErr
				}
				if berr := c.sched.sleepBackoff(ctx, attempt, ""); berr != nil {
					st.AddWaitNS(c.now().Sub(waitStart).Nanoseconds())

					return nil, nil, berr
				}

				continue
			}

			c.sched.onSuccess()
			st.AddWaitNS(c.now().Sub(waitStart).Nanoseconds())

			return out, rHdr, nil
		}

		if reg := strings.TrimSpace(rHdr.Get("X-Amz-Bucket-Region")); reg != "" &&
			(status == http.StatusMovedPermanently || status == http.StatusTemporaryRedirect || status == http.StatusBadRequest) {
			c.signer.SetRegion(reg)
		}
		if isThrottleStatus(status) {
			c.sched.onThrottle()
		}
		retryAfter := rHdr.Get("Retry-After")
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 32<<10))
		_ = resp.Body.Close()
		ct.release(c.now().UnixNano())

		apiErr := parseS3ErrorResponse(status, errBody, rHdr.Get("X-Amz-Request-Id"))
		lastErr = apiErr
		prevReason = classifyRetryReason(status, nil)
		if !isRetryableStatus(status) || attempt == c.sched.maxAttempts-1 {
			st.AddWaitNS(c.now().Sub(waitStart).Nanoseconds())

			return nil, nil, lastErr
		}
		if berr := c.sched.sleepBackoff(ctx, attempt, retryAfter); berr != nil {
			st.AddWaitNS(c.now().Sub(waitStart).Nanoseconds())

			return nil, nil, berr
		}
	}

	return nil, nil, lastErr
}

// readBufferedResponse checks known sizes before allocating and reads at most
// limit+1 bytes from unknown-length bodies, so an overflow cannot look like EOF.
func readBufferedResponse(resp *http.Response, limit int64) ([]byte, error) {
	if limit <= 0 || limit == math.MaxInt64 {
		return io.ReadAll(resp.Body)
	}
	if resp.ContentLength > limit {
		return nil, fmt.Errorf("%w: %d bytes exceeds %d-byte buffer limit", objstore.ErrObjectTooLarge, resp.ContentLength, limit)
	}
	if resp.ContentLength >= 0 {
		out := make([]byte, resp.ContentLength)
		_, err := io.ReadFull(resp.Body, out)
		return out, err
	}
	out, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err == nil && int64(len(out)) > limit {
		return nil, fmt.Errorf("%w: response exceeds %d-byte buffer limit", objstore.ErrObjectTooLarge, limit)
	}
	return out, err
}
