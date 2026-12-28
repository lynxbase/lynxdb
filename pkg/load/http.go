package load

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

type httpIOStats struct {
	gets    atomic.Int64
	retries atomic.Int64
	bytes   atomic.Int64
}

func (s *httpIOStats) RecordGet(n int64) {
	if s == nil {
		return
	}
	s.gets.Add(1)
	if n > 0 {
		s.bytes.Add(n)
	}
}

func (s *httpIOStats) AddBytes(n int64) {
	if s == nil || n <= 0 {
		return
	}
	s.bytes.Add(n)
}

func (s *httpIOStats) AddRetry() {
	if s == nil {
		return
	}
	s.retries.Add(1)
}

const (
	httpMaxAttempts = 6
	httpBaseBackoff = 50 * time.Millisecond
	httpMaxBackoff  = 5 * time.Second
)

// httpRangeSource implements parquet.RangeSource over an SSRF-safe *http.Client
// with zero HEAD requests, strict 206 Partial Content enforcement, If-Match
// ETag pinning, and per-range exponential backoff retries with full jitter.
type httpRangeSource struct {
	client *http.Client
	uri    string
	stats  *httpIOStats

	mu   sync.RWMutex
	size int64
	etag string
}

func newHTTPRangeSource(client *http.Client, uri string, stats *httpIOStats) *httpRangeSource {
	return &httpRangeSource{
		client: client,
		uri:    uri,
		stats:  stats,
		size:   -1,
	}
}

func (h *httpRangeSource) URI() string { return h.uri }

func (h *httpRangeSource) Size() int64 {
	h.mu.RLock()
	v := h.size
	h.mu.RUnlock()
	return v
}

func (h *httpRangeSource) ETag() string {
	h.mu.RLock()
	v := h.etag
	h.mu.RUnlock()
	return v
}

func (h *httpRangeSource) FetchTail(ctx context.Context, maxBytes int64) ([]byte, int64, string, error) {
	rangeHeader := "bytes=-" + strconv.FormatInt(maxBytes, 10)
	data, total, etag, err := h.doRange(ctx, rangeHeader, "", -1)
	if err != nil {
		return nil, 0, "", err
	}
	h.mu.Lock()
	h.size = total
	if etag != "" {
		h.etag = etag
	}
	pinned := h.etag
	h.mu.Unlock()
	return data, total, pinned, nil
}

func (h *httpRangeSource) FetchRange(ctx context.Context, off int64, dst []byte) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	end := off + int64(len(dst)) - 1
	rangeHeader := fmt.Sprintf("bytes=%d-%d", off, end)
	data, _, _, err := h.doRange(ctx, rangeHeader, h.ETag(), len(dst))
	if err != nil {
		return 0, err
	}
	n := copy(dst, data)
	if n < len(dst) {
		return n, fmt.Errorf("%s: short read %d of %d bytes: %w", h.uri, n, len(dst), io.ErrUnexpectedEOF)
	}
	return n, nil
}

func (h *httpRangeSource) doRange(ctx context.Context, rangeHeader, ifMatchETag string, expectedLen int) ([]byte, int64, string, error) {
	var lastErr error
	for attempt := range httpMaxAttempts {
		if err := ctx.Err(); err != nil {
			return nil, 0, "", err
		}
		if attempt > 0 {
			h.stats.AddRetry()
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.uri, nil)
		if err != nil {
			return nil, 0, "", err
		}
		req.Header.Set("Range", rangeHeader)
		if ifMatchETag != "" {
			req.Header.Set("If-Match", objstore.FormatETagHeader(ifMatchETag))
		}

		resp, err := h.client.Do(req)
		if err != nil {
			// Policy / SSRF rejections are permanent and must not be retried.
			if errors.Is(err, ErrForbidden) {
				return nil, 0, "", err
			}
			lastErr = err
			if !isRetryableHTTPErr(ctx, err) || attempt == httpMaxAttempts-1 {
				return nil, 0, "", lastErr
			}
			if berr := sleepHTTPBackoff(ctx, attempt, ""); berr != nil {
				return nil, 0, "", berr
			}
			continue
		}

		// Strictly reject 200 OK on range requests before reading body.
		if resp.StatusCode == http.StatusOK {
			_ = resp.Body.Close()
			return nil, 0, "", httpStatusError{
				code: http.StatusOK,
				err:  fmt.Errorf("%w: %s responded 200 OK instead of 206 Partial Content", ErrRangeUnsupported, h.uri),
			}
		}
		if resp.StatusCode == http.StatusPreconditionFailed {
			_ = resp.Body.Close()
			return nil, 0, "", httpStatusError{
				code: http.StatusPreconditionFailed,
				err:  fmt.Errorf("%w: %s", ErrObjectModified, h.uri),
			}
		}
		if resp.StatusCode != http.StatusPartialContent {
			retryAfter := resp.Header.Get("Retry-After")
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 16<<10))
			_ = resp.Body.Close()
			statusErr := httpStatusError{
				code: resp.StatusCode,
				err:  fmt.Errorf("http get %s (%s): status %d", h.uri, rangeHeader, resp.StatusCode),
			}
			if !isRetryableHTTPStatus(resp.StatusCode) || attempt == httpMaxAttempts-1 {
				return nil, 0, "", statusErr
			}
			lastErr = statusErr
			if berr := sleepHTTPBackoff(ctx, attempt, retryAfter); berr != nil {
				return nil, 0, "", berr
			}
			continue
		}

		crStart, crEnd, total, ok := objstore.ParseContentRange(resp.Header.Get("Content-Range"))
		if !ok {
			_ = resp.Body.Close()
			return nil, 0, "", httpStatusError{
				code: http.StatusPartialContent,
				err:  fmt.Errorf("%w: %s returned 206 without valid Content-Range header", ErrRangeUnsupported, h.uri),
			}
		}
		want := int(crEnd - crStart + 1)
		if expectedLen > 0 && want != expectedLen {
			_ = resp.Body.Close()
			return nil, 0, "", httpStatusError{
				code: http.StatusPartialContent,
				err:  fmt.Errorf("http get %s (%s): unexpected range length %d (want %d)", h.uri, rangeHeader, want, expectedLen),
			}
		}

		buf := make([]byte, want)
		n, rerr := io.ReadFull(resp.Body, buf)
		_ = resp.Body.Close()
		if rerr != nil {
			lastErr = fmt.Errorf("http get %s (%s): read %d/%d bytes: %w", h.uri, rangeHeader, n, want, rerr)
			if attempt == httpMaxAttempts-1 || ctx.Err() != nil {
				return nil, 0, "", lastErr
			}
			if berr := sleepHTTPBackoff(ctx, attempt, ""); berr != nil {
				return nil, 0, "", berr
			}
			continue
		}

		etag := objstore.NormalizeETag(resp.Header.Get("ETag"))
		h.stats.RecordGet(int64(n))
		return buf, total, etag, nil
	}
	return nil, 0, "", lastErr
}

// openHTTPStream opens an HTTP(S) text/compressed source. It sends an initial
// 4 MiB range GET: if the origin supports 206 Partial Content, subsequent chunks
// stream via rangeStreamReader with If-Match + per-chunk retries; if the origin
// returns 200 OK, the body streams directly.
func openHTTPStream(ctx context.Context, client *http.Client, obj *SourceObject, stats *httpIOStats, onBytes func(int64)) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, obj.URI, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", streamChunkBytes-1))
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}

	etag := objstore.NormalizeETag(resp.Header.Get("ETag"))
	if etag != "" {
		obj.ETag = etag
	}

	switch resp.StatusCode {
	case http.StatusPartialContent:
		crStart, crEnd, total, ok := objstore.ParseContentRange(resp.Header.Get("Content-Range"))
		if !ok || crStart != 0 {
			_ = resp.Body.Close()
			return nil, fmt.Errorf("%w: %s returned invalid Content-Range", ErrRangeUnsupported, obj.URI)
		}
		want := int(crEnd - crStart + 1)
		first := make([]byte, want)
		n, rerr := io.ReadFull(resp.Body, first)
		_ = resp.Body.Close()
		if rerr != nil {
			return nil, fmt.Errorf("http stream %s: read initial chunk: %w", obj.URI, rerr)
		}
		obj.Size = total
		stats.RecordGet(int64(n))
		rs := newHTTPRangeSource(client, obj.URI, stats)
		rs.size = total
		rs.etag = obj.ETag
		return newRangeStreamReader(ctx, int64(n), total, first[:n], rs.FetchRange, onBytes), nil

	case http.StatusOK:
		if resp.ContentLength >= 0 {
			obj.Size = resp.ContentLength
		}
		return &countingReadCloser{rc: resp.Body, onBytes: onBytes, stats: stats}, nil

	default:
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 16<<10))
		_ = resp.Body.Close()
		return nil, httpStatusError{
			code: resp.StatusCode,
			err:  fmt.Errorf("http get %s: status %d", obj.URI, resp.StatusCode),
		}
	}
}

type countingReadCloser struct {
	rc      io.ReadCloser
	onBytes func(int64)
	stats   *httpIOStats
	started bool
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.rc.Read(p)
	if n > 0 {
		if !c.started {
			c.started = true
			c.stats.RecordGet(int64(n))
		} else if c.stats != nil {
			c.stats.AddBytes(int64(n))
		}
		if c.onBytes != nil {
			c.onBytes(int64(n))
		}
	}
	return n, err
}

func (c *countingReadCloser) Close() error { return c.rc.Close() }

func isRetryableHTTPStatus(code int) bool {
	switch code {
	case http.StatusRequestTimeout, http.StatusTooManyRequests,
		http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func isRetryableHTTPErr(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		strings.Contains(err.Error(), "connection reset") ||
		strings.Contains(err.Error(), "broken pipe")
}

func sleepHTTPBackoff(ctx context.Context, attempt int, retryAfter string) error {
	if retryAfter != "" {
		if secs, err := strconv.Atoi(strings.TrimSpace(retryAfter)); err == nil && secs > 0 {
			d := min(time.Duration(secs)*time.Second, httpMaxBackoff)
			return sleepWithContext(ctx, d)
		}
	}
	ceiling := httpBaseBackoff << min(attempt, 8)
	if ceiling > httpMaxBackoff {
		ceiling = httpMaxBackoff
	}
	// Full jitter in [0, ceiling].
	delay := time.Duration(rand.Int64N(int64(ceiling) + 1))
	return sleepWithContext(ctx, delay)
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
