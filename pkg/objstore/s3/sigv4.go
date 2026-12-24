// Package s3 implements a zero-dependency HTTP/1.1 multi-IP S3-compatible
// object storage client with AWS SigV4 signing, full AWS credential chain
// resolution, AIMD 503 SlowDown concurrency control, and adaptive tail hedging.
package s3

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash"
	"hash/crc32"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	// UnsignedPayload is sent in X-Amz-Content-Sha256 over TLS so large writes
	// avoid double-scanning payloads for SHA-256 while CRC32C guards integrity.
	UnsignedPayload = "UNSIGNED-PAYLOAD"

	// EmptyPayloadSHA256 is the hex SHA-256 digest of a zero-byte body.
	EmptyPayloadSHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

	sigV4Algorithm   = "AWS4-HMAC-SHA256"
	sigV4Terminator  = "aws4_request"
	amzDateFormat    = "20060102T150405Z"
	amzDateDayFormat = "20060102"
)

var (
	castagnoliTable       = crc32.MakeTable(crc32.Castagnoli)
	unsignedPayloadHeader = []string{UnsignedPayload}
	emptySHA256Header     = []string{EmptyPayloadSHA256}
)

// SignerOptions configures service-specific canonicalization rules for AWS SigV4.
type SignerOptions struct {
	// Service is the AWS service identifier (defaults to "s3").
	Service string
	// Region is the target AWS region (for example "eu-north-1" or "auto" on R2).
	Region string
	// DoubleEncodePath URI-encodes path segments twice. Disabled for S3 per the
	// AWS S3 SigV4 specification; enabled for general AWS services such as STS.
	DoubleEncodePath bool
	// NormalizePath resolves "." / ".." segments and collapses repeated slashes.
	// Disabled for S3 object keys; enabled for general AWS services.
	NormalizePath bool
	// ExpressSessionHeader sends temporary session tokens in X-Amz-S3session-Token
	// instead of X-Amz-Security-Token (required by S3 Express One Zone data plane).
	ExpressSessionHeader bool
}

type cachedSigningKey struct {
	accessKeyID string
	secretKey   string
	date        string
	region      string
	service     string
	key         [32]byte
	ipad        [64]byte
	opad        [64]byte
}

type cachedTimestamp struct {
	sec       int64
	amzDate   string
	dateShort string
	hdrSlice  []string
}

type signScratch struct {
	buf     []byte
	headers []canonHeader
	qparams []queryKV
}

type canonHeader struct {
	lowerName string
	value     string
}

type queryKV struct {
	key string
	val string
}

var signScratchPool = sync.Pool{
	New: func() any {
		return &signScratch{
			buf:     make([]byte, 0, 2048),
			headers: make([]canonHeader, 0, 12),
			qparams: make([]queryKV, 0, 8),
		}
	},
}

// Signer computes AWS Signature Version 4 headers while caching daily derived
// signing keys and per-second UTC timestamps to avoid per-request allocations.
type Signer struct {
	service              string
	doubleEncodePath     bool
	normalizePath        bool
	expressSessionHeader bool

	region    atomic.Pointer[string]
	cachedKey atomic.Pointer[cachedSigningKey]
	cachedTS  atomic.Pointer[cachedTimestamp]
}

// NewSigner creates a SigV4 Signer configured with opts.
func NewSigner(opts SignerOptions) *Signer {
	service := opts.Service
	if service == "" {
		service = "s3"
	}
	r := opts.Region
	s := &Signer{
		service:              service,
		doubleEncodePath:     opts.DoubleEncodePath,
		normalizePath:        opts.NormalizePath,
		expressSessionHeader: opts.ExpressSessionHeader,
	}
	s.region.Store(&r)

	return s
}

func (s *Signer) sessionHeaderName() string {
	if s.expressSessionHeader {
		return "X-Amz-S3session-Token"
	}
	return "X-Amz-Security-Token"
}

func (s *Signer) sessionHeaderLower() string {
	if s.expressSessionHeader {
		return "x-amz-s3session-token"
	}
	return "x-amz-security-token"
}

// NewS3Signer creates a SigV4 Signer with S3 single-encode, unnormalized path rules.
func NewS3Signer(region string) *Signer {
	return NewSigner(SignerOptions{
		Service:          "s3",
		Region:           region,
		DoubleEncodePath: false,
		NormalizePath:    false,
	})
}

// Region returns the active signing region.
func (s *Signer) Region() string {
	if p := s.region.Load(); p != nil {
		return *p
	}

	return ""
}

// SetRegion atomically updates the signing region (used after x-amz-bucket-region discovery).
func (s *Signer) SetRegion(region string) {
	r := region
	s.region.Store(&r)
}

func (s *Signer) timestamp(now time.Time) (amzDate, dateShort string, hdrSlice []string) {
	u := now.UTC()
	sec := u.Unix()
	if ts := s.cachedTS.Load(); ts != nil && ts.sec == sec {
		return ts.amzDate, ts.dateShort, ts.hdrSlice
	}
	amz := u.Format(amzDateFormat)
	day := amz[:8]
	hdr := []string{amz}
	s.cachedTS.Store(&cachedTimestamp{
		sec:       sec,
		amzDate:   amz,
		dateShort: day,
		hdrSlice:  hdr,
	})

	return amz, day, hdr
}

func (s *Signer) signingKey(creds objstore.Credentials, dateShort, region string) *cachedSigningKey {
	if ck := s.cachedKey.Load(); ck != nil &&
		ck.date == dateShort &&
		ck.accessKeyID == creds.AccessKeyID &&
		ck.secretKey == creds.SecretAccessKey &&
		ck.region == region &&
		ck.service == s.service {
		return ck
	}

	var kSecretBuf [128]byte
	var kSecret []byte
	if 4+len(creds.SecretAccessKey) <= len(kSecretBuf) {
		copy(kSecretBuf[:4], "AWS4")
		copy(kSecretBuf[4:], creds.SecretAccessKey)
		kSecret = kSecretBuf[:4+len(creds.SecretAccessKey)]
	} else {
		kSecret = append([]byte("AWS4"), creds.SecretAccessKey...)
	}

	kDate := hmacSHA256String(kSecret, dateShort)
	kRegion := hmacSHA256String(kDate[:], region)
	kService := hmacSHA256String(kRegion[:], s.service)
	kSigning := hmacSHA256String(kService[:], sigV4Terminator)

	ck := &cachedSigningKey{
		accessKeyID: creds.AccessKeyID,
		secretKey:   creds.SecretAccessKey,
		date:        dateShort,
		region:      region,
		service:     s.service,
		key:         kSigning,
	}
	for i := range 64 {
		var b byte
		if i < 32 {
			b = kSigning[i]
		}
		ck.ipad[i] = b ^ 0x36
		ck.opad[i] = b ^ 0x5c
	}
	s.cachedKey.Store(ck)

	return ck
}

// hmacSHA256String computes HMAC-SHA256(key, msg) on the stack without escaping
// hash.Hash interfaces to the heap.
func hmacSHA256String(key []byte, msg string) [32]byte {
	var kBlock [64]byte
	if len(key) > 64 {
		sum := sha256.Sum256(key)
		copy(kBlock[:], sum[:])
	} else {
		copy(kBlock[:], key)
	}

	var innerBuf [256]byte
	var inner []byte
	if 64+len(msg) <= len(innerBuf) {
		for i := range 64 {
			innerBuf[i] = kBlock[i] ^ 0x36
		}
		copy(innerBuf[64:], msg)
		inner = innerBuf[:64+len(msg)]
	} else {
		inner = make([]byte, 64+len(msg))
		for i := range 64 {
			inner[i] = kBlock[i] ^ 0x36
		}
		copy(inner[64:], msg)
	}
	innerSum := sha256.Sum256(inner)

	var outer [96]byte
	for i := range 64 {
		outer[i] = kBlock[i] ^ 0x5c
	}
	copy(outer[64:], innerSum[:])

	return sha256.Sum256(outer[:])
}

// hmacSHA256Precomputed computes HMAC-SHA256 using pre-XORed ipad/opad blocks
// when scratch[:64] already holds ck.ipad followed by the message bytes.
func hmacSHA256Precomputed(ck *cachedSigningKey, ipadAndMsg []byte) [32]byte {
	innerSum := sha256.Sum256(ipadAndMsg)
	var outer [96]byte
	copy(outer[:64], ck.opad[:])
	copy(outer[64:], innerSum[:])

	return sha256.Sum256(outer[:])
}

// SignRequest signs req in place using creds, payloadHash (for example
// UnsignedPayload, EmptyPayloadSHA256, or a hex SHA-256 digest), and now.
func (s *Signer) SignRequest(req *http.Request, creds objstore.Credentials, payloadHash string, now time.Time) error {
	_, _, auth, err := s.SignRequestDetailed(req, creds, payloadHash, now)
	if err != nil {
		return err
	}
	req.Header["Authorization"] = []string{auth}

	return nil
}

// SignRequestDetailed signs req and also returns the intermediate CanonicalRequest,
// StringToSign, and Authorization header value for AWS SigV4 conformance vector tests.
func (s *Signer) SignRequestDetailed(
	req *http.Request,
	creds objstore.Credentials,
	payloadHash string,
	now time.Time,
) (canonicalRequest, stringToSign, authorization string, err error) {
	if req.Header == nil {
		req.Header = make(http.Header, 6)
	}
	if payloadHash == "" {
		payloadHash = UnsignedPayload
	}

	amzDate, dateShort, amzHdr := s.timestamp(now)
	// Respect an explicit X-Amz-Date or Date header already present on req
	// (such as official AWS SigV4 conformance test vectors).
	if existingAmz := req.Header.Get("X-Amz-Date"); existingAmz != "" && len(existingAmz) >= 8 {
		amzDate = existingAmz
		dateShort = existingAmz[:8]
	} else if req.Header.Get("Date") == "" {
		req.Header["X-Amz-Date"] = amzHdr
	}
	if (s.service == "s3" || s.service == "s3express") && req.Header.Get("X-Amz-Content-Sha256") == "" {
		switch payloadHash {
		case UnsignedPayload:
			req.Header["X-Amz-Content-Sha256"] = unsignedPayloadHeader
		case EmptyPayloadSHA256:
			req.Header["X-Amz-Content-Sha256"] = emptySHA256Header
		default:
			req.Header["X-Amz-Content-Sha256"] = []string{payloadHash}
		}
	}
	tokHdr := s.sessionHeaderName()
	if creds.SessionToken != "" && req.Header.Get(tokHdr) == "" {
		req.Header[tokHdr] = []string{creds.SessionToken}
	}

	sc := signScratchPool.Get().(*signScratch)
	defer func() {
		sc.buf = sc.buf[:0]
		sc.headers = sc.headers[:0]
		sc.qparams = sc.qparams[:0]
		signScratchPool.Put(sc)
	}()

	host := canonicalHost(req)
	sc.headers = collectCanonicalHeaders(req.Header, host, sc.headers[:0])

	// 1. Build CanonicalRequest in sc.buf.
	b := sc.buf[:0]
	b = append(b, req.Method...)
	b = append(b, '\n')
	b = appendCanonicalURI(b, req.URL, s.normalizePath, s.doubleEncodePath)
	b = append(b, '\n')
	b, sc.qparams = appendCanonicalQuery(b, req.URL.RawQuery, sc.qparams[:0])
	b = append(b, '\n')
	for _, h := range sc.headers {
		b = append(b, h.lowerName...)
		b = append(b, ':')
		b = append(b, h.value...)
		b = append(b, '\n')
	}
	b = append(b, '\n')
	for i, h := range sc.headers {
		if i > 0 {
			b = append(b, ';')
		}
		b = append(b, h.lowerName...)
	}
	b = append(b, '\n')
	b = append(b, payloadHash...)

	canonSum := sha256.Sum256(b)
	canonicalRequest = string(b)

	// 2. Build ipad || StringToSign directly in b.
	region := s.Region()
	if region == "" {
		region = "us-east-1"
	}
	ck := s.signingKey(creds, dateShort, region)

	b = b[:0]
	b = append(b, ck.ipad[:]...)
	b = append(b, sigV4Algorithm...)
	b = append(b, '\n')
	b = append(b, amzDate...)
	b = append(b, '\n')
	b = append(b, dateShort...)
	b = append(b, '/')
	b = append(b, region...)
	b = append(b, '/')
	b = append(b, s.service...)
	b = append(b, '/')
	b = append(b, sigV4Terminator...)
	b = append(b, '\n')
	var canonHex [64]byte
	hex.Encode(canonHex[:], canonSum[:])
	b = append(b, canonHex[:]...)

	stringToSign = string(b[64:])
	sig := hmacSHA256Precomputed(ck, b)
	var sigHex [64]byte
	hex.Encode(sigHex[:], sig[:])

	// 3. Build Authorization header value.
	b = b[:0]
	b = append(b, sigV4Algorithm...)
	b = append(b, " Credential="...)
	b = append(b, creds.AccessKeyID...)
	b = append(b, '/')
	b = append(b, dateShort...)
	b = append(b, '/')
	b = append(b, region...)
	b = append(b, '/')
	b = append(b, s.service...)
	b = append(b, '/')
	b = append(b, sigV4Terminator...)
	b = append(b, ", SignedHeaders="...)
	for i, h := range sc.headers {
		if i > 0 {
			b = append(b, ';')
		}
		b = append(b, h.lowerName...)
	}
	b = append(b, ", Signature="...)
	b = append(b, sigHex[:]...)

	sc.buf = b
	authorization = string(b)

	return canonicalRequest, stringToSign, authorization, nil
}

// pooledGetReq packs url.URL, pre-sized http.Header map, and backing
// single-element header value slices so steady-state GetRange reuses them
// across completed HTTP/1.1 round-trips without per-request map allocations.
type pooledGetReq struct {
	u          url.URL
	hdr        http.Header
	hdrVals    [4]string
	hadIfMatch bool
	hadToken   bool
}

var pooledGetReqPool = sync.Pool{
	New: func() any {
		return &pooledGetReq{
			hdr: make(http.Header, 6),
		}
	},
}

func releasePooledGetReq(pgr *pooledGetReq) {
	if pgr == nil {
		return
	}
	pgr.u = url.URL{}
	pgr.hdrVals = [4]string{}
	if pgr.hadIfMatch {
		delete(pgr.hdr, "If-Match")
		pgr.hadIfMatch = false
	}
	if pgr.hadToken {
		delete(pgr.hdr, "X-Amz-Security-Token")
		delete(pgr.hdr, "X-Amz-S3session-Token")
		pgr.hadToken = false
	}
	pooledGetReqPool.Put(pgr)
}

// buildSignedGetRange constructs and signs an S3 range GET request with minimal
// heap allocations by exploiting the fixed alphabetical header order of S3 range GETs.
// Callers may return the returned *pooledGetReq to releasePooledGetReq only after
// a successful synchronous RoundTrip and resp.Body.Close() have completed.
func (s *Signer) buildSignedGetRange(
	ctx context.Context,
	scheme string,
	dialAddr string,
	hostHeader string,
	escapedPath string,
	offset int64,
	length int64,
	ifMatchHeader string,
	payloadHash string,
	creds objstore.Credentials,
	anonymous bool,
	now time.Time,
) (*http.Request, *pooledGetReq) {
	uh := pooledGetReqPool.Get().(*pooledGetReq)
	uh.u.Scheme = scheme
	uh.u.Host = dialAddr
	uh.u.Path = unescapeOrSame(escapedPath)
	uh.u.RawPath = escapedPath

	var baseReq http.Request
	baseReq.Method = http.MethodGet
	baseReq.Proto = "HTTP/1.1"
	baseReq.ProtoMajor = 1
	baseReq.ProtoMinor = 1
	baseReq.URL = &uh.u
	baseReq.Host = hostHeader

	hdr := uh.hdr
	if uh.hadIfMatch && ifMatchHeader == "" {
		delete(hdr, "If-Match")
		uh.hadIfMatch = false
	}
	if uh.hadToken && (anonymous || creds.SessionToken == "") {
		delete(hdr, "X-Amz-Security-Token")
		delete(hdr, "X-Amz-S3session-Token")
		uh.hadToken = false
	}
	baseReq.Header = hdr

	sc := signScratchPool.Get().(*signScratch)
	b := sc.buf[:0]

	// Format Range value at the front of sc.buf.
	b = append(b, "bytes="...)
	b = strconv.AppendInt(b, offset, 10)
	b = append(b, '-')
	b = strconv.AppendInt(b, offset+length-1, 10)
	rangeEnd := len(b)

	if anonymous {
		rangeStr := string(b[:rangeEnd])
		sc.buf = b[:0]
		signScratchPool.Put(sc)

		delete(hdr, "Authorization")
		delete(hdr, "X-Amz-Date")
		delete(hdr, "X-Amz-Content-Sha256")
		uh.hdrVals[0] = rangeStr
		hdr["Range"] = uh.hdrVals[0:1:1]
		if ifMatchHeader != "" {
			uh.hdrVals[1] = ifMatchHeader
			hdr["If-Match"] = uh.hdrVals[1:2:2]
			uh.hadIfMatch = true
		}

		return baseReq.WithContext(ctx), uh
	}

	amzDate, dateShort, amzHdr := s.timestamp(now)
	region := s.Region()
	if region == "" {
		region = "us-east-1"
	}
	ck := s.signingKey(creds, dateShort, region)

	// Build CanonicalRequest directly after rangeEnd in sc.buf.
	creqStart := len(b)
	b = append(b, "GET\n"...)
	b = append(b, escapedPath...)
	b = append(b, "\n\nhost:"...)
	b = append(b, hostHeader...)
	b = append(b, '\n')
	if ifMatchHeader != "" {
		b = append(b, "if-match:"...)
		b = append(b, ifMatchHeader...)
		b = append(b, '\n')
	}
	b = append(b, "range:"...)
	b = append(b, b[:rangeEnd]...)
	b = append(b, "\nx-amz-content-sha256:"...)
	b = append(b, payloadHash...)
	b = append(b, "\nx-amz-date:"...)
	b = append(b, amzDate...)
	b = append(b, '\n')
	if creds.SessionToken != "" {
		b = append(b, s.sessionHeaderLower()...)
		b = append(b, ':')
		b = append(b, creds.SessionToken...)
		b = append(b, '\n')
	}
	b = append(b, '\n')

	signedHdrs := s.signedHeadersForGetRange(ifMatchHeader != "", creds.SessionToken != "")
	b = append(b, signedHdrs...)
	b = append(b, '\n')
	b = append(b, payloadHash...)

	canonSum := sha256.Sum256(b[creqStart:])

	// Reuse b[creqStart:] for ipad || StringToSign.
	b = b[:creqStart]
	b = append(b, ck.ipad[:]...)
	b = append(b, sigV4Algorithm...)
	b = append(b, '\n')
	b = append(b, amzDate...)
	b = append(b, '\n')
	b = append(b, dateShort...)
	b = append(b, '/')
	b = append(b, region...)
	b = append(b, '/')
	b = append(b, s.service...)
	b = append(b, '/')
	b = append(b, sigV4Terminator...)
	b = append(b, '\n')
	var canonHex [64]byte
	hex.Encode(canonHex[:], canonSum[:])
	b = append(b, canonHex[:]...)

	sig := hmacSHA256Precomputed(ck, b[creqStart:])
	var sigHex [64]byte
	hex.Encode(sigHex[:], sig[:])

	// Append Authorization directly after rangeEnd so Range and Authorization
	// share a single heap string allocation.
	b = b[:rangeEnd]
	b = append(b, sigV4Algorithm...)
	b = append(b, " Credential="...)
	b = append(b, creds.AccessKeyID...)
	b = append(b, '/')
	b = append(b, dateShort...)
	b = append(b, '/')
	b = append(b, region...)
	b = append(b, '/')
	b = append(b, s.service...)
	b = append(b, '/')
	b = append(b, sigV4Terminator...)
	b = append(b, ", SignedHeaders="...)
	b = append(b, signedHdrs...)
	b = append(b, ", Signature="...)
	b = append(b, sigHex[:]...)

	combined := string(b)
	sc.buf = b[:0]
	signScratchPool.Put(sc)

	rangeStr := combined[:rangeEnd]
	authStr := combined[rangeEnd:]

	uh.hdrVals[0] = rangeStr
	uh.hdrVals[1] = authStr
	hdr["Range"] = uh.hdrVals[0:1:1]
	hdr["Authorization"] = uh.hdrVals[1:2:2]
	hdr["X-Amz-Date"] = amzHdr
	switch payloadHash {
	case UnsignedPayload:
		hdr["X-Amz-Content-Sha256"] = unsignedPayloadHeader
	case EmptyPayloadSHA256:
		hdr["X-Amz-Content-Sha256"] = emptySHA256Header
	default:
		hdr["X-Amz-Content-Sha256"] = []string{payloadHash}
	}
	valIdx := 2
	if ifMatchHeader != "" {
		uh.hdrVals[valIdx] = ifMatchHeader
		hdr["If-Match"] = uh.hdrVals[valIdx : valIdx+1 : valIdx+1]
		uh.hadIfMatch = true
		valIdx++
	}
	if creds.SessionToken != "" {
		uh.hdrVals[valIdx] = creds.SessionToken
		hdr[s.sessionHeaderName()] = uh.hdrVals[valIdx : valIdx+1 : valIdx+1]
		uh.hadToken = true
	}

	return baseReq.WithContext(ctx), uh
}

func (s *Signer) signedHeadersForGetRange(hasIfMatch, hasToken bool) string {
	if s.expressSessionHeader && hasToken {
		if hasIfMatch {
			return "host;if-match;range;x-amz-content-sha256;x-amz-date;x-amz-s3session-token"
		}
		return "host;range;x-amz-content-sha256;x-amz-date;x-amz-s3session-token"
	}
	return signedHeadersForGetRange(hasIfMatch, hasToken)
}

func signedHeadersForGetRange(hasIfMatch, hasToken bool) string {
	switch {
	case !hasIfMatch && !hasToken:
		return "host;range;x-amz-content-sha256;x-amz-date"
	case hasIfMatch && !hasToken:
		return "host;if-match;range;x-amz-content-sha256;x-amz-date"
	case !hasIfMatch && hasToken:
		return "host;range;x-amz-content-sha256;x-amz-date;x-amz-security-token"
	default:
		return "host;if-match;range;x-amz-content-sha256;x-amz-date;x-amz-security-token"
	}
}

func canonicalHost(req *http.Request) string {
	h := req.Host
	if h == "" && req.URL != nil {
		h = req.URL.Host
	}
	h = trimAndCollapseSpaces(h)
	// Strip standard default ports (:80 for http, :443 for https) per SigV4 spec.
	if req.URL != nil {
		if req.URL.Scheme == "http" && strings.HasSuffix(h, ":80") {
			return h[:len(h)-3]
		}
		if req.URL.Scheme == "https" && strings.HasSuffix(h, ":443") {
			return h[:len(h)-4]
		}
	}

	return h
}

func collectCanonicalHeaders(hdr http.Header, host string, dst []canonHeader) []canonHeader {
	hasHost := false
	for k, vals := range hdr {
		if len(vals) == 0 {
			continue
		}
		lk := strings.ToLower(k)
		if isIgnoredHeader(lk) {
			continue
		}
		if lk == "host" {
			hasHost = true
			dst = append(dst, canonHeader{lowerName: "host", value: host})

			continue
		}
		var joined string
		if len(vals) == 1 {
			joined = trimAndCollapseSpaces(vals[0])
		} else {
			var sb strings.Builder
			for i, v := range vals {
				if i > 0 {
					sb.WriteByte(',')
				}
				sb.WriteString(trimAndCollapseSpaces(v))
			}
			joined = sb.String()
		}
		dst = append(dst, canonHeader{lowerName: lk, value: joined})
	}
	if !hasHost {
		dst = append(dst, canonHeader{lowerName: "host", value: host})
	}

	slices.SortFunc(dst, func(a, b canonHeader) int {
		return strings.Compare(a.lowerName, b.lowerName)
	})

	// Merge duplicate lower-cased header entries if caller inserted non-canonical keys.
	out := dst[:0]
	for _, h := range dst {
		if len(out) > 0 && out[len(out)-1].lowerName == h.lowerName {
			if h.lowerName != "host" {
				out[len(out)-1].value += "," + h.value
			}

			continue
		}
		out = append(out, h)
	}

	return out
}

func isIgnoredHeader(lowerKey string) bool {
	switch lowerKey {
	case "authorization", "user-agent", "connection", "keep-alive", "transfer-encoding", "upgrade":
		return true
	default:
		return false
	}
}

func trimAndCollapseSpaces(s string) string {
	// Fast path: already trimmed and no repeated or non-space whitespace.
	needFix := false
	if len(s) > 0 && (isSpaceByte(s[0]) || isSpaceByte(s[len(s)-1])) {
		needFix = true
	}
	if !needFix {
		prevSpace := false
		for i := 0; i < len(s); i++ {
			c := s[i]
			if isSpaceByte(c) {
				if c != ' ' || prevSpace {
					needFix = true

					break
				}
				prevSpace = true
			} else {
				prevSpace = false
			}
		}
	}
	if !needFix {
		return s
	}

	start := 0
	for start < len(s) && isSpaceByte(s[start]) {
		start++
	}
	end := len(s)
	for end > start && isSpaceByte(s[end-1]) {
		end--
	}
	if start == end {
		return ""
	}

	var sb strings.Builder
	sb.Grow(end - start)
	inSpace := false
	for i := start; i < end; i++ {
		if isSpaceByte(s[i]) {
			if !inSpace {
				sb.WriteByte(' ')
				inSpace = true
			}
		} else {
			sb.WriteByte(s[i])
			inSpace = false
		}
	}

	return sb.String()
}

func isSpaceByte(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

func appendCanonicalURI(dst []byte, u *url.URL, normalize, doubleEncode bool) []byte {
	if u == nil {
		return append(dst, '/')
	}
	// Prefer RawPath when present so pre-encoded characters (such as %2F inside
	// an S3 key segment or raw wire vectors) retain their exact segment boundaries.
	raw := u.RawPath
	fromEscaped := raw != ""
	if !fromEscaped {
		raw = u.Path
	}
	if raw == "" {
		return append(dst, '/')
	}

	if normalize {
		raw = normalizeURIPath(raw, fromEscaped)
		fromEscaped = true
	}

	// Canonicalize segment-by-segment.
	if raw[0] != '/' {
		dst = append(dst, '/')
	}
	start := 0
	for i := 0; i <= len(raw); i++ {
		if i == len(raw) || raw[i] == '/' {
			seg := raw[start:i]
			if fromEscaped {
				unesc := percentDecode(seg)
				if doubleEncode {
					var tmp [128]byte
					once := appendRFC3986(tmp[:0], unesc, true)
					dst = appendRFC3986Bytes(dst, once, true)
				} else {
					dst = appendRFC3986(dst, unesc, true)
				}
			} else {
				if doubleEncode {
					var tmp [128]byte
					once := appendRFC3986(tmp[:0], seg, true)
					dst = appendRFC3986Bytes(dst, once, true)
				} else {
					dst = appendRFC3986(dst, seg, true)
				}
			}
			if i < len(raw) {
				dst = append(dst, '/')
			}
			start = i + 1
		}
	}

	return dst
}

// normalizeURIPath collapses consecutive slashes and resolves "." and ".."
// segments according to RFC 3986 Section 5.2.4, returning single-encoded segments.
func normalizeURIPath(p string, inputEscaped bool) string {
	if p == "" || p == "/" {
		return "/"
	}
	trailingSlash := len(p) > 1 && p[len(p)-1] == '/'
	parts := strings.Split(p, "/")
	stack := make([]string, 0, len(parts))
	for idx, seg := range parts {
		if seg == "" {
			continue
		}
		decoded := seg
		if inputEscaped {
			decoded = percentDecode(seg)
		}
		switch decoded {
		case ".":
			if idx == len(parts)-1 {
				trailingSlash = true
			}
		case "..":
			if len(stack) > 0 {
				stack = stack[:len(stack)-1]
			}
			if idx == len(parts)-1 {
				trailingSlash = true
			}
		default:
			var b strings.Builder
			var tmp [64]byte
			b.Write(appendRFC3986(tmp[:0], decoded, true))
			stack = append(stack, b.String())
		}
	}
	if len(stack) == 0 {
		return "/"
	}
	out := "/" + strings.Join(stack, "/")
	if trailingSlash {
		out += "/"
	}

	return out
}

func appendCanonicalQuery(dst []byte, rawQuery string, scratch []queryKV) ([]byte, []queryKV) {
	if rawQuery == "" {
		return dst, scratch[:0]
	}
	pairs := scratch[:0]
	rem := rawQuery
	for rem != "" {
		var part string
		if amp := strings.IndexByte(rem, '&'); amp >= 0 {
			part = rem[:amp]
			rem = rem[amp+1:]
		} else {
			part = rem
			rem = ""
		}
		if part == "" {
			continue
		}
		var rawK, rawV string
		if eq := strings.IndexByte(part, '='); eq >= 0 {
			rawK = part[:eq]
			rawV = part[eq+1:]
		} else {
			rawK = part
		}
		encK := encodeRFC3986String(percentDecode(rawK), true)
		encV := encodeRFC3986String(percentDecode(rawV), true)
		pairs = append(pairs, queryKV{key: encK, val: encV})
	}

	slices.SortFunc(pairs, func(a, b queryKV) int {
		if c := strings.Compare(a.key, b.key); c != 0 {
			return c
		}

		return strings.Compare(a.val, b.val)
	})

	for i, kv := range pairs {
		if i > 0 {
			dst = append(dst, '&')
		}
		dst = append(dst, kv.key...)
		dst = append(dst, '=')
		dst = append(dst, kv.val...)
	}

	return dst, pairs
}

const upperHex = "0123456789ABCDEF"

func isUnreserved(c byte) bool {
	return (c >= 'A' && c <= 'Z') ||
		(c >= 'a' && c <= 'z') ||
		(c >= '0' && c <= '9') ||
		c == '-' || c == '_' || c == '.' || c == '~'
}

// EscapeS3Path RFC-3986 encodes an S3 URI path, preserving '/' path separators
// and ensuring a leading '/'. If path requires no escaping and already begins
// with '/', EscapeS3Path returns path without allocating.
func EscapeS3Path(path string) string {
	if path == "" {
		return "/"
	}
	allClean := path[0] == '/'
	if allClean {
		for i := 1; i < len(path); i++ {
			c := path[i]
			if c != '/' && !isUnreserved(c) {
				allClean = false

				break
			}
		}
		if allClean {
			return path
		}
	}

	var stack [256]byte
	b := stack[:0]
	if path[0] != '/' {
		b = append(b, '/')
	}
	b = appendRFC3986(b, path, false)

	return string(b)
}

func unescapeOrSame(escaped string) string {
	if strings.IndexByte(escaped, '%') < 0 {
		return escaped
	}

	return percentDecode(escaped)
}

func encodeRFC3986String(s string, encodeSlash bool) string {
	clean := true
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !isUnreserved(c) && (encodeSlash || c != '/') {
			clean = false

			break
		}
	}
	if clean {
		return s
	}
	var stack [128]byte
	b := appendRFC3986(stack[:0], s, encodeSlash)

	return string(b)
}

func appendRFC3986(dst []byte, s string, encodeSlash bool) []byte {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if isUnreserved(c) || (!encodeSlash && c == '/') {
			dst = append(dst, c)
		} else {
			dst = append(dst, '%', upperHex[c>>4], upperHex[c&0x0f])
		}
	}

	return dst
}

func appendRFC3986Bytes(dst, src []byte, encodeSlash bool) []byte {
	for _, c := range src {
		if isUnreserved(c) || (!encodeSlash && c == '/') {
			dst = append(dst, c)
		} else {
			dst = append(dst, '%', upperHex[c>>4], upperHex[c&0x0f])
		}
	}

	return dst
}

func percentDecode(s string) string {
	if strings.IndexByte(s, '%') < 0 {
		return s
	}
	var sb strings.Builder
	sb.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '%' && i+2 < len(s) {
			hi, ok1 := unhex(s[i+1])
			lo, ok2 := unhex(s[i+2])
			if ok1 && ok2 {
				sb.WriteByte((hi << 4) | lo)
				i += 2

				continue
			}
		}
		sb.WriteByte(s[i])
	}

	return sb.String()
}

func unhex(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	default:
		return 0, false
	}
}

// FormatCRC32CBase64 encodes crc in big-endian base64 per AWS S3 x-amz-checksum-crc32c.
func FormatCRC32CBase64(crc uint32) string {
	var raw [4]byte
	binary.BigEndian.PutUint32(raw[:], crc)
	var enc [8]byte
	const b64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
	enc[0] = b64[raw[0]>>2]
	enc[1] = b64[((raw[0]&0x03)<<4)|(raw[1]>>4)]
	enc[2] = b64[((raw[1]&0x0f)<<2)|(raw[2]>>6)]
	enc[3] = b64[raw[2]&0x3f]
	enc[4] = b64[raw[3]>>2]
	enc[5] = b64[(raw[3]&0x03)<<4]
	enc[6] = '='
	enc[7] = '='

	return string(enc[:])
}

// ChecksumCRC32C computes the hardware-accelerated Castagnoli CRC32C of data.
func ChecksumCRC32C(data []byte) uint32 {
	return crc32.Checksum(data, castagnoliTable)
}

func crc32NewCastagnoli() hash.Hash32 {
	return crc32.New(castagnoliTable)
}

func sha256Sum(b []byte) [32]byte {
	return sha256.Sum256(b)
}
