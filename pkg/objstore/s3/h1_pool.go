package s3

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	h1ReadBufSize           = 128 << 10 // 128 KiB socket read buffer matching transport spec
	h1ResponseHeaderTimeout = 10 * time.Second
	h1BodyTransferTimeout   = 60 * time.Second
	h1IdleConnTimeout       = 90 * time.Second
	h1MaxHeaderLines        = 128
	h1MaxHeaderLineBytes    = 16 << 10
)

// h1Conn is a pooled HTTP/1.1 keep-alive connection bound to a specific S3
// frontend IP slot. Direct wire framing eliminates net/http.Transport's ~2.6 KiB
// and ~35 allocations per RoundTrip plus 2 background goroutines per connection.
type h1Conn struct {
	conn       net.Conn
	aged       *agedConn
	ip         string
	addr       string
	br         *bufio.Reader
	idleSince  int64 // unixNano when returned to idle pool
	reused     bool
	closeAfter bool
	aborted    atomic.Bool
}

func (pc *h1Conn) abort() {
	if pc.aborted.CompareAndSwap(false, true) {
		_ = pc.conn.SetDeadline(time.Unix(1, 0))
		_ = pc.conn.Close()
	}
}

func (pc *h1Conn) close() {
	_ = pc.conn.Close()
}

type h1SlotPool struct {
	mu    sync.Mutex
	conns []*h1Conn
}

func (sp *h1SlotPool) pop(nowNano int64) *h1Conn {
	sp.mu.Lock()
	for len(sp.conns) > 0 {
		n := len(sp.conns) - 1
		pc := sp.conns[n]
		sp.conns[n] = nil
		sp.conns = sp.conns[:n]

		if pc.aborted.Load() ||
			(pc.aged != nil && nowNano >= pc.aged.expireAt) ||
			(pc.idleSince > 0 && nowNano-pc.idleSince >= int64(h1IdleConnTimeout)) {
			_ = pc.conn.Close()

			continue
		}
		sp.mu.Unlock()
		pc.reused = true

		return pc
	}
	sp.mu.Unlock()

	return nil
}

func (sp *h1SlotPool) push(pc *h1Conn, nowNano int64, maxIdlePerSlot int) {
	if pc == nil {
		return
	}
	if pc.closeAfter || pc.aborted.Load() || pc.br.Buffered() > 0 || (pc.aged != nil && nowNano >= pc.aged.expireAt) {
		_ = pc.conn.Close()

		return
	}
	pc.idleSince = nowNano

	sp.mu.Lock()
	if len(sp.conns) >= maxIdlePerSlot {
		// Evict oldest idle connection at index 0 to keep fresh sockets.
		oldest := sp.conns[0]
		copy(sp.conns, sp.conns[1:])
		sp.conns[len(sp.conns)-1] = pc
		sp.mu.Unlock()
		_ = oldest.conn.Close()

		return
	}
	sp.conns = append(sp.conns, pc)
	sp.mu.Unlock()
}

func (sp *h1SlotPool) closeAll() {
	sp.mu.Lock()
	conns := sp.conns
	sp.conns = nil
	sp.mu.Unlock()

	for _, pc := range conns {
		_ = pc.conn.Close()
	}
}

type h1ParsedHeaders struct {
	statusCode    int
	contentLength int64 // -1 if omitted or chunked
	chunked       bool
	connClose     bool
	retryAfter    string
	bucketRegion  string
	requestID     string
}

func (c *Client) acquireH1Conn(ctx context.Context, slot *ipSlot) (*h1Conn, error) {
	nowNano := c.now().UnixNano()
	if pc := slot.h1Idle.pop(nowNano); pc != nil {
		return pc, nil
	}

	rawConn, err := c.pool.DialContext(ctx, "tcp", slot.addr)
	if err != nil {
		return nil, err
	}
	ac := unwrapAgedConn(rawConn)
	actualIP := slot.ip
	if ac != nil && ac.ip != "" {
		actualIP = ac.ip
	}

	wireConn := rawConn
	if c.scheme == "https" {
		tlsCfg := c.transport.TLSClientConfig
		tc := tls.Client(rawConn, tlsCfg)
		hsCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := tc.HandshakeContext(hsCtx)
		cancel()
		if err != nil {
			_ = rawConn.Close()

			return nil, err
		}
		wireConn = tc
	}

	return &h1Conn{
		conn: wireConn,
		aged: ac,
		ip:   actualIP,
		addr: slot.addr,
		br:   bufio.NewReaderSize(wireConn, h1ReadBufSize),
	}, nil
}

func (c *Client) releaseH1Conn(slot *ipSlot, pc *h1Conn) {
	if pc == nil {
		return
	}
	if c.closed.Load() {
		pc.close()

		return
	}
	maxIdle := max(16, 2*c.sched.maxLimit)
	slot.h1Idle.push(pc, c.now().UnixNano(), maxIdle)
}

// appendSignedWireGetRange formats and signs a complete HTTP/1.1 GET range
// request directly into dst without allocating http.Request, url.URL, header maps,
// or escaped URI path strings.
func (s *Signer) appendSignedWireGetRange(
	dst []byte,
	hostHeader string,
	escapedKeyPrefix string,
	rawUserKey string,
	offset int64,
	length int64,
	ifMatchHeader string,
	payloadHash string,
	creds objstore.Credentials,
	anonymous bool,
	now time.Time,
) []byte {
	var rangeBuf [48]byte
	rb := append(rangeBuf[:0], "bytes="...)
	rb = strconv.AppendInt(rb, offset, 10)
	rb = append(rb, '-')
	rb = strconv.AppendInt(rb, offset+length-1, 10)

	if anonymous {
		b := dst[:0]
		b = append(b, "GET "...)
		b = append(b, escapedKeyPrefix...)
		b = appendRFC3986(b, rawUserKey, false)
		b = append(b, " HTTP/1.1\r\nHost: "...)
		b = append(b, hostHeader...)
		b = append(b, "\r\nRange: "...)
		b = append(b, rb...)
		if ifMatchHeader != "" {
			b = append(b, "\r\nIf-Match: "...)
			b = append(b, ifMatchHeader...)
		}
		b = append(b, "\r\n\r\n"...)

		return b
	}

	amzDate, dateShort, _ := s.timestamp(now)
	region := s.Region()
	if region == "" {
		region = "us-east-1"
	}
	ck := s.signingKey(creds, dateShort, region)

	// 1. CanonicalRequest in dst[:0].
	b := dst[:0]
	b = append(b, "GET\n"...)
	b = append(b, escapedKeyPrefix...)
	b = appendRFC3986(b, rawUserKey, false)
	b = append(b, "\n\nhost:"...)
	b = append(b, hostHeader...)
	b = append(b, '\n')
	if ifMatchHeader != "" {
		b = append(b, "if-match:"...)
		b = append(b, ifMatchHeader...)
		b = append(b, '\n')
	}
	b = append(b, "range:"...)
	b = append(b, rb...)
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

	canonSum := sha256Sum(b)

	// 2. ipad || StringToSign in b[:0].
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
	b = appendHex32(b, canonSum)

	sig := hmacSHA256Precomputed(ck, b)

	// 3. Final HTTP/1.1 wire bytes in b[:0].
	b = b[:0]
	b = append(b, "GET "...)
	b = append(b, escapedKeyPrefix...)
	b = appendRFC3986(b, rawUserKey, false)
	b = append(b, " HTTP/1.1\r\nHost: "...)
	b = append(b, hostHeader...)
	b = append(b, "\r\nRange: "...)
	b = append(b, rb...)
	b = append(b, "\r\nX-Amz-Content-Sha256: "...)
	b = append(b, payloadHash...)
	b = append(b, "\r\nX-Amz-Date: "...)
	b = append(b, amzDate...)
	if ifMatchHeader != "" {
		b = append(b, "\r\nIf-Match: "...)
		b = append(b, ifMatchHeader...)
	}
	if creds.SessionToken != "" {
		b = append(b, "\r\n"...)
		b = append(b, s.sessionHeaderName()...)
		b = append(b, ": "...)
		b = append(b, creds.SessionToken...)
	}
	b = append(b, "\r\nAuthorization: "...)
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
	b = appendHex32(b, sig)
	b = append(b, "\r\n\r\n"...)

	return b
}

func appendHex32(dst []byte, sum [32]byte) []byte {
	var tmp [64]byte
	hex.Encode(tmp[:], sum[:])

	return append(dst, tmp[:]...)
}

func (c *Client) sendH1GetRangeHeaders(
	ctx context.Context,
	slot *ipSlot,
	rawUserKey string,
	r objstore.ByteRange,
	ifMatchHdr string,
	payloadHash string,
	creds objstore.Credentials,
	anonymous bool,
	activeConn *atomic.Pointer[h1Conn],
	abortedFlag *atomic.Bool,
) (*h1Conn, h1ParsedHeaders, error) {
	// Retry once locally without backoff if a pooled idle keep-alive socket was
	// closed by the remote server between requests.
	for staleRetry := range 2 {
		if err := ctx.Err(); err != nil {
			return nil, h1ParsedHeaders{}, err
		}
		if abortedFlag != nil && abortedFlag.Load() {
			return nil, h1ParsedHeaders{}, context.Canceled
		}

		pc, err := c.acquireH1Conn(ctx, slot)
		if err != nil {
			return nil, h1ParsedHeaders{}, err
		}
		wasReused := pc.reused

		if activeConn != nil {
			activeConn.Store(pc)
			if abortedFlag != nil && abortedFlag.Load() {
				pc.abort()

				return nil, h1ParsedHeaders{}, context.Canceled
			}
		}

		var stopCancel func() bool
		if ctx.Done() != nil {
			stopCancel = context.AfterFunc(ctx, pc.abort)
		}

		hdrDeadline := time.Now().Add(h1ResponseHeaderTimeout)
		if dl, ok := ctx.Deadline(); ok && dl.Before(hdrDeadline) {
			hdrDeadline = dl
		}
		_ = pc.conn.SetDeadline(hdrDeadline)

		sc := signScratchPool.Get().(*signScratch)
		wireBytes := c.signer.appendSignedWireGetRange(
			sc.buf[:0],
			c.hostHeader,
			c.escapedKeyPrefix,
			rawUserKey,
			r.Offset,
			r.Length,
			ifMatchHdr,
			payloadHash,
			creds,
			anonymous,
			c.now(),
		)
		_, werr := pc.conn.Write(wireBytes)
		sc.buf = wireBytes[:0]
		signScratchPool.Put(sc)

		if werr != nil {
			if stopCancel != nil {
				stopCancel()
			}
			pc.close()
			if wasReused && staleRetry == 0 && ctx.Err() == nil && (abortedFlag == nil || !abortedFlag.Load()) {
				continue
			}

			return nil, h1ParsedHeaders{}, werr
		}

		hdrs, rerr := readH1ResponseHeaders(pc.br)
		if stopCancel != nil {
			stopCancel()
		}
		if rerr != nil {
			pc.close()
			if wasReused && staleRetry == 0 && isStaleKeepAliveErr(rerr) && ctx.Err() == nil && (abortedFlag == nil || !abortedFlag.Load()) {
				continue
			}

			return nil, h1ParsedHeaders{}, rerr
		}

		pc.closeAfter = hdrs.connClose

		return pc, hdrs, nil
	}

	return nil, h1ParsedHeaders{}, io.EOF
}

func isStaleKeepAliveErr(err error) bool {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	msg := err.Error()

	return strings.Contains(msg, "connection reset") || strings.Contains(msg, "broken pipe")
}

func readH1ResponseHeaders(br *bufio.Reader) (h1ParsedHeaders, error) {
	for {
		statusLine, err := readCRLFLine(br)
		if err != nil {
			return h1ParsedHeaders{}, err
		}
		code, ok := parseHTTP1StatusCode(statusLine)
		if !ok {
			return h1ParsedHeaders{}, fmt.Errorf("malformed HTTP/1.1 status line %q", string(statusLine))
		}

		out := h1ParsedHeaders{
			statusCode:    code,
			contentLength: -1,
		}
		isSuccess := code == http.StatusPartialContent || code == http.StatusOK

		for range h1MaxHeaderLines {
			line, lerr := readCRLFLine(br)
			if lerr != nil {
				return h1ParsedHeaders{}, lerr
			}
			if len(line) == 0 {
				// Skip intermediate 1xx informational responses (such as 100 Continue).
				if code >= 100 && code <= 199 && code != http.StatusSwitchingProtocols {
					goto nextResponse
				}

				return out, nil
			}

			colon := bytes.IndexByte(line, ':')
			if colon <= 0 {
				continue
			}
			name := trimASCIISpaceBytes(line[:colon])
			val := trimASCIISpaceBytes(line[colon+1:])

			switch len(name) {
			case len("content-length"):
				if asciiEqualFold(name, "content-length") {
					if cl, perr := parsePositiveInt64Bytes(val); perr == nil {
						out.contentLength = cl
					}
				}
			case len("connection"):
				if asciiEqualFold(name, "connection") && asciiContainsFold(val, "close") {
					out.connClose = true
				}
			case len("transfer-encoding"):
				if asciiEqualFold(name, "transfer-encoding") && asciiContainsFold(val, "chunked") {
					out.chunked = true
					out.contentLength = -1
				}
			case len("retry-after"):
				if !isSuccess && asciiEqualFold(name, "retry-after") {
					out.retryAfter = string(val)
				}
			case len("x-amz-request-id"):
				if !isSuccess && asciiEqualFold(name, "x-amz-request-id") {
					out.requestID = string(val)
				}
			case len("x-amz-bucket-region"):
				if !isSuccess && asciiEqualFold(name, "x-amz-bucket-region") {
					out.bucketRegion = string(val)
				}
			}
		}

		return h1ParsedHeaders{}, fmt.Errorf("HTTP response exceeded %d header lines", h1MaxHeaderLines)
	nextResponse:
	}
}

func readCRLFLine(br *bufio.Reader) ([]byte, error) {
	line, isPrefix, err := br.ReadLine()
	if err != nil {
		return nil, err
	}
	if !isPrefix {
		return line, nil
	}
	// Rare header line longer than 128 KiB buffer: accumulate bounded up to h1MaxHeaderLineBytes.
	var full []byte
	full = append(full, line...)
	for isPrefix {
		if len(full) > h1MaxHeaderLineBytes {
			return nil, fmt.Errorf("HTTP header line exceeds %d bytes", h1MaxHeaderLineBytes)
		}
		line, isPrefix, err = br.ReadLine()
		if err != nil {
			return nil, err
		}
		full = append(full, line...)
	}

	return full, nil
}

func parseHTTP1StatusCode(line []byte) (int, bool) {
	// "HTTP/1.1 206 Partial Content" or "HTTP/1.0 200 OK"
	if len(line) < 12 || line[0] != 'H' || line[1] != 'T' || line[2] != 'T' || line[3] != 'P' || line[4] != '/' {
		return 0, false
	}
	sp := bytes.IndexByte(line, ' ')
	if sp < 0 || sp+4 > len(line) {
		return 0, false
	}
	digits := line[sp+1 : sp+4]
	c0, c1, c2 := digits[0], digits[1], digits[2]
	if c0 < '0' || c0 > '9' || c1 < '0' || c1 > '9' || c2 < '0' || c2 > '9' {
		return 0, false
	}

	return int(c0-'0')*100 + int(c1-'0')*10 + int(c2-'0'), true
}

func trimASCIISpaceBytes(b []byte) []byte {
	for len(b) > 0 && (b[0] == ' ' || b[0] == '\t') {
		b = b[1:]
	}
	for len(b) > 0 && (b[len(b)-1] == ' ' || b[len(b)-1] == '\t') {
		b = b[:len(b)-1]
	}

	return b
}

func parsePositiveInt64Bytes(b []byte) (int64, error) {
	if len(b) == 0 {
		return 0, strconv.ErrSyntax
	}
	var n int64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, strconv.ErrSyntax
		}
		next := n*10 + int64(c-'0')
		if next < n {
			return 0, strconv.ErrRange
		}
		n = next
	}

	return n, nil
}

func asciiEqualFold(b []byte, lowerLiteral string) bool {
	if len(b) != len(lowerLiteral) {
		return false
	}
	if len(b) == 0 {
		return true
	}
	_ = lowerLiteral[len(b)-1]
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lowerLiteral[i] {
			return false
		}
	}

	return true
}

func asciiContainsFold(haystack []byte, lowerNeedle string) bool {
	n := len(lowerNeedle)
	if len(haystack) < n {
		return false
	}
	for i := 0; i <= len(haystack)-n; i++ {
		if asciiEqualFold(haystack[i:i+n], lowerNeedle) {
			return true
		}
	}

	return false
}

func readH1ErrorBody(pc *h1Conn, hdrs h1ParsedHeaders) []byte {
	var r io.Reader
	switch {
	case hdrs.chunked:
		r = httputil.NewChunkedReader(pc.br)
		pc.closeAfter = true
	case hdrs.contentLength == 0:
		_ = pc.conn.SetDeadline(time.Time{})

		return nil
	case hdrs.contentLength > 0 && hdrs.contentLength <= 32<<10:
		buf := make([]byte, hdrs.contentLength)
		n, err := io.ReadFull(pc.br, buf)
		if err != nil {
			pc.closeAfter = true
		} else {
			_ = pc.conn.SetDeadline(time.Time{})
		}

		return buf[:n]
	case hdrs.contentLength > 32<<10:
		r = io.LimitReader(pc.br, 32<<10)
		pc.closeAfter = true
	default:
		r = io.LimitReader(pc.br, 32<<10)
		pc.closeAfter = true
	}
	out, _ := io.ReadAll(r)

	return out
}
