package rest

import (
	"container/heap"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/ingest/limits"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlphttp"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
)

// The request log and metrics share the first final status sent to the client.
type statusWriter struct {
	http.ResponseWriter
	code   int
	reason ErrorCode
}

func (sw *statusWriter) status() int {
	if sw.code == 0 {
		return http.StatusOK
	}
	return sw.code
}

func (sw *statusWriter) WriteHeader(code int) {
	sw.ResponseWriter.WriteHeader(code)
	if sw.code == 0 && (code >= 200 || code == http.StatusSwitchingProtocols) {
		sw.code = code
	}
}

func (sw *statusWriter) Write(p []byte) (int, error) {
	sw.code = sw.status()
	return sw.ResponseWriter.Write(p)
}

func (sw *statusWriter) Unwrap() http.ResponseWriter { return sw.ResponseWriter }

// FlushError preserves disconnect errors for http.ResponseController.
func (sw *statusWriter) FlushError() error {
	sw.code = sw.status()
	return http.NewResponseController(sw.ResponseWriter).Flush()
}

func (sw *statusWriter) Flush() { _ = sw.FlushError() }

// LoggingMiddleware logs each HTTP request with method, path, status, duration,
// and query_id (when present in the response headers). The query_id allows
// correlating HTTP request logs with engine-level query execution logs (O1).
func LoggingMiddleware(logger *slog.Logger, next http.Handler) http.Handler {
	if logger == nil {
		return next
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Skip frequent probes.
		if r.URL.Path == "/health" || r.URL.Path == "/ready" {
			next.ServeHTTP(w, r)

			return
		}

		start := time.Now()
		sw, ok := w.(*statusWriter)
		if !ok {
			sw = &statusWriter{ResponseWriter: w}
		}
		next.ServeHTTP(sw, r)
		elapsed := time.Since(start)

		attrs := []any{
			"method", r.Method,
			"path", r.URL.Path,
			"status", sw.status(),
			"duration_ms", elapsed.Milliseconds(),
			"remote", r.RemoteAddr,
		}
		if qid := sw.Header().Get("X-Query-ID"); qid != "" {
			attrs = append(attrs, "query_id", qid)
		}
		if rid := sw.Header().Get("X-Request-ID"); rid != "" {
			attrs = append(attrs, "request_id", rid)
		}

		logger.Info("http request", attrs...)
	})
}

// RequestIDMiddleware generates a unique request ID for each request and sets
// it as the X-Request-ID response header. If the client provides an X-Request-ID
// header, that value is used instead (for end-to-end trace correlation).
func RequestIDMiddleware(next http.Handler) http.Handler {
	var counter atomic.Uint64

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqID := r.Header.Get("X-Request-ID")
		if reqID == "" {
			seq := counter.Add(1)
			reqID = fmt.Sprintf("%x-%04x", time.Now().UnixNano()>>20, seq&0xFFFF)
		}
		w.Header().Set("X-Request-ID", reqID)
		next.ServeHTTP(w, r)
	})
}

// KeyAuthMiddleware checks the API key of every request when a KeyStore is
// provided. The probes need no key, /metrics accepts an optional key and
// Splunk HEC routes check their own Authorization: Splunk header. Supports
// three schemes:
//
//   - Bearer <token>          — standard LynxDB token
//   - ApiKey <base64(id:secret)> — Elasticsearch/Filebeat compatible
//   - Basic <base64(user:pass)>  — password is used as token, username informational
//
// Verifies the token with the key store and attaches the authenticated
// principal to the request context.
//
// When ks is nil, auth is disabled and all requests pass through.
func KeyAuthMiddleware(ks *auth.KeyStore, next http.Handler) http.Handler {
	if ks == nil {
		return next
	}
	return AuthMiddleware(auth.NewKeyStoreAuthenticator(ks), nil, next)
}

// AuthMiddleware authenticates HTTP requests using a and optionally emits
// failure audit records to audit. When a is nil, auth is disabled and all
// requests pass through with zero overhead.
func AuthMiddleware(a auth.Authenticator, audit auth.AuditSink, next http.Handler) http.Handler {
	if a == nil {
		return next
	}
	_, isKeyStore := a.(*auth.KeyStoreAuthenticator)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if keyAuthExempt(r.URL.Path) || (r.URL.Path == "/metrics" && r.Header.Get("Authorization") == "") {
			next.ServeHTTP(w, r)

			return
		}

		principal, err := authenticateRequest(r.Context(), a, isKeyStore, r.Header.Get("Authorization"), r.Header)
		if err != nil {
			if audit != nil {
				audit.Emit(r.Context(), auth.AuditEvent{
					Timestamp:  time.Now().UTC(),
					RequestID:  r.Header.Get("X-Request-ID"),
					Action:     "auth.fail",
					Resource:   r.URL.Path,
					StatusCode: http.StatusUnauthorized,
					ErrorCode:  string(ErrCodeInvalidToken),
				})
			}
			respondAuthError(w, r, err)

			return
		}

		ctx := auth.WithPrincipal(r.Context(), principal)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// keyAuthExempt reports whether a path is served without an API key: the
// probes, ClickHouse HTTP routes (whose handler enforces auth with ClickHouse
// headers and error format), and the Splunk HEC routes, whose handlers check
// the key in the Authorization: Splunk header. Metrics accept an optional key
// for index labels.
func keyAuthExempt(path string) bool {
	switch path {
	case "/health", "/ready",
		"/ch", "/ch/", "/ch/ping",
		"/services/collector", "/services/collector/event", "/services/collector/event/1.0", "/services/collector/raw",
		"/services/collector/ack", "/services/collector/health", "/services/collector/health/1.0":
		return true
	}

	return false
}

var (
	errNoCredentials  = auth.ErrMissingCredentials
	errBadCredentials = auth.ErrBadCredentials
	errInvalidKey     = auth.ErrInvalidCredentials
)

func authenticateHeader(ctx context.Context, a auth.Authenticator, header string) (*auth.Principal, error) {
	return authenticateRequest(ctx, a, true, header, nil)
}

func authenticateRequest(ctx context.Context, a auth.Authenticator, keyStoreOnly bool, header string, headers http.Header) (*auth.Principal, error) {
	if header == "" {
		if !keyStoreOnly && headers != nil {
			if cookie := headers.Get("Cookie"); cookie != "" {
				p, err := a.Authenticate(ctx, auth.Credentials{
					Scheme: "Cookie",
					Header: cookie,
				})
				if err != nil || p == nil {
					return nil, errInvalidKey
				}
				return p, nil
			}
		}
		return nil, errNoCredentials
	}
	creds, ok := extractCredentials(header)
	if !ok {
		return nil, errBadCredentials
	}
	p, err := a.Authenticate(ctx, creds)
	if err != nil || p == nil {
		return nil, errInvalidKey
	}
	return p, nil
}

// Elasticsearch clients get the challenges Elasticsearch sends. Some
// clients send Basic credentials only after a challenge.
func respondAuthError(w http.ResponseWriter, r *http.Request, err error) {
	if r.URL.Path != "/metrics" && !strings.HasPrefix(r.URL.Path, "/api/") {
		setESHeaders(w)
		w.Header().Add("WWW-Authenticate", `Basic realm="lynxdb", charset="UTF-8"`)
		w.Header().Add("WWW-Authenticate", "ApiKey")
		respondESError(w, http.StatusUnauthorized, "security_exception", err.Error())

		return
	}
	switch {
	case errors.Is(err, errNoCredentials):
		respondError(w, ErrCodeAuthRequired, http.StatusUnauthorized,
			"Authentication required. Provide: Authorization: Bearer <key>",
			WithSuggestion("Run 'lynxdb login' or set LYNXDB_TOKEN environment variable"))
	case errors.Is(err, errBadCredentials):
		respondError(w, ErrCodeInvalidToken, http.StatusUnauthorized, "Invalid Authorization header format")
	default:
		respondError(w, ErrCodeInvalidToken, http.StatusUnauthorized, "Invalid API key")
	}
}

// otlpHTTPAuth requires a principal with the ingest scope on the OTLP/HTTP listener.
func (s *Server) otlpHTTPAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		encoding := otlphttp.RequestEncodingForHeader(r.Header.Get("Content-Type"))
		p, err := authenticateHeader(r.Context(), s.authenticator, r.Header.Get("Authorization"))
		if err != nil {
			s.emitAudit(r.Context(), r, auth.AuditEvent{
				Action:     "auth.fail",
				Resource:   r.URL.Path,
				StatusCode: http.StatusUnauthorized,
				ErrorCode:  string(ErrCodeInvalidToken),
			})
			otlphttp.WriteStatusError(w, encoding, http.StatusUnauthorized, codes.Unauthenticated, err.Error(), 0)

			return
		}
		if !p.Allows(auth.ScopeIngest) {
			s.emitAudit(auth.WithPrincipal(r.Context(), p), r, auth.AuditEvent{
				Action:     "ingest.reject",
				Resource:   r.URL.Path,
				StatusCode: http.StatusForbidden,
				ErrorCode:  string(ErrCodeForbidden),
			})
			otlphttp.WriteStatusError(w, encoding, http.StatusForbidden, codes.PermissionDenied, "the API key lacks the ingest scope", 0)

			return
		}
		next.ServeHTTP(w, r.WithContext(auth.WithPrincipal(r.Context(), p)))
	})
}

// otlpGRPCAuth requires a principal with the ingest scope, in the authorization
// metadata, on the OTLP/gRPC listener.
func (s *Server) otlpGRPCAuth(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	var header string
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if v := md.Get("authorization"); len(v) > 0 {
			header = v[0]
		}
	}
	p, err := authenticateHeader(ctx, s.authenticator, header)
	if err != nil {
		resource := "otlp/grpc"
		if info != nil {
			resource = info.FullMethod
		}
		s.emitAudit(ctx, nil, auth.AuditEvent{
			Action:     "auth.fail",
			Resource:   resource,
			StatusCode: http.StatusUnauthorized,
			ErrorCode:  string(ErrCodeInvalidToken),
		})
		return nil, status.Error(codes.Unauthenticated, err.Error())
	}
	if !p.Allows(auth.ScopeIngest) {
		resource := "otlp/grpc"
		if info != nil {
			resource = info.FullMethod
		}
		s.emitAudit(auth.WithPrincipal(ctx, p), nil, auth.AuditEvent{
			Action:     "ingest.reject",
			Resource:   resource,
			StatusCode: http.StatusForbidden,
			ErrorCode:  string(ErrCodeForbidden),
		})
		return nil, status.Error(codes.PermissionDenied, "the API key lacks the ingest scope")
	}

	return handler(auth.WithPrincipal(ctx, p), req)
}

// extractToken parses the Authorization header and returns (keyID, token, ok).
// keyID is non-empty only for the ApiKey scheme, whose id must name the key
// of the token.
func extractToken(header string) (keyID, token string, ok bool) {
	creds, ok := extractCredentials(header)
	if !ok {
		return "", "", false
	}
	return creds.KeyID, creds.Secret, true
}

// extractCredentials parses the Authorization header into auth.Credentials.
// On the Bearer fast path it performs zero heap allocations.
func extractCredentials(header string) (auth.Credentials, bool) {
	switch {
	case strings.HasPrefix(header, "Bearer "):
		return auth.Credentials{
			Scheme: "Bearer",
			Secret: strings.TrimSpace(header[7:]),
			Header: header,
		}, true

	case strings.HasPrefix(header, "ApiKey "):
		// Filebeat format: ApiKey <base64(id:secret)>
		decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(header[7:]))
		if err != nil {
			return auth.Credentials{}, false
		}
		parts := strings.SplitN(string(decoded), ":", 2)
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return auth.Credentials{}, false
		}
		return auth.Credentials{
			Scheme: "ApiKey",
			KeyID:  parts[0],
			Secret: parts[1],
			Header: header,
		}, true

	case strings.HasPrefix(header, "Basic "):
		// Basic base64(username:password) — password = token, username informational.
		decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(header[6:]))
		if err != nil {
			return auth.Credentials{}, false
		}
		parts := strings.SplitN(string(decoded), ":", 2)
		if len(parts) != 2 || parts[1] == "" {
			return auth.Credentials{}, false
		}
		return auth.Credentials{
			Scheme: "Basic",
			Secret: parts[1],
			Header: header,
		}, true
	}

	return auth.Credentials{}, false
}

// requireScope checks that the request was authenticated with a principal that
// has at least one of the required scopes. Root and full-scope principals pass
// all checks. Returns true if access is allowed; writes an error response and
// returns false otherwise.
func (s *Server) requireScope(w http.ResponseWriter, r *http.Request, required ...auth.Scope) bool {
	// When auth is disabled (no authenticator), all requests pass through.
	if !s.authEnabled() {
		return true
	}

	p := auth.PrincipalFromContext(r.Context())
	if p == nil {
		respondError(w, ErrCodeAuthRequired, http.StatusUnauthorized, "Authentication required")
		return false
	}

	for _, req := range required {
		if p.Allows(req) {
			return true
		}
	}

	s.emitAudit(r.Context(), r, auth.AuditEvent{
		Action:     "auth.forbid",
		Resource:   r.URL.Path,
		StatusCode: http.StatusForbidden,
		ErrorCode:  string(ErrCodeForbidden),
	})
	respondError(w, ErrCodeForbidden, http.StatusForbidden,
		fmt.Sprintf("This operation requires scope: %s (your key has scope: %s)", required[0], p.PrimaryScope()))
	return false
}

// RateLimiter implements a per-IP token bucket rate limiter.
type RateLimiter struct {
	mu      sync.Mutex
	buckets map[string]*rateBucket
	heap    rateBucketHeap // min-heap by lastTime for O(log n) eviction
	rate    float64        // tokens per second
	burst   int            // max tokens
	maxSize int            // max entries before eviction
	stopCh  chan struct{}
}

type rateBucket struct {
	ip       string
	tokens   float64
	lastTime time.Time
	heapIdx  int // index in heap, -1 if removed
}

const (
	rateLimiterMaxSize    = 100_000
	rateLimiterStaleAfter = 10 * time.Minute
	rateLimiterGCInterval = time.Minute
)

// rateBucketHeap is a min-heap ordered by lastTime (oldest first) for O(log n) eviction.
type rateBucketHeap []*rateBucket

func (h rateBucketHeap) Len() int           { return len(h) }
func (h rateBucketHeap) Less(i, j int) bool { return h[i].lastTime.Before(h[j].lastTime) }
func (h rateBucketHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i]; h[i].heapIdx = i; h[j].heapIdx = j }
func (h *rateBucketHeap) Push(x interface{}) {
	b := x.(*rateBucket)
	b.heapIdx = len(*h)
	*h = append(*h, b)
}
func (h *rateBucketHeap) Pop() interface{} {
	old := *h
	n := len(old)
	b := old[n-1]
	old[n-1] = nil
	b.heapIdx = -1
	*h = old[:n-1]
	return b
}

// NewRateLimiter creates a rate limiter. Rate is requests per second, burst is max burst.
// Call Stop() on shutdown to release the cleanup goroutine.
func NewRateLimiter(rate float64, burst int) *RateLimiter {
	rl := &RateLimiter{
		buckets: make(map[string]*rateBucket),
		rate:    rate,
		burst:   burst,
		maxSize: rateLimiterMaxSize,
		stopCh:  make(chan struct{}),
	}
	heap.Init(&rl.heap)
	go rl.cleanupLoop()

	return rl
}

// Stop releases the cleanup goroutine. Safe to call multiple times.
func (rl *RateLimiter) Stop() {
	select {
	case <-rl.stopCh:
		// Already stopped.
	default:
		close(rl.stopCh)
	}
}

// cleanupLoop periodically removes stale entries from the rate limiter.
func (rl *RateLimiter) cleanupLoop() {
	ticker := time.NewTicker(rateLimiterGCInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			rl.mu.Lock()
			now := time.Now()
			// Pop stale entries from the min-heap (oldest first).
			for rl.heap.Len() > 0 {
				oldest := rl.heap[0]
				if now.Sub(oldest.lastTime) <= rateLimiterStaleAfter {
					break
				}
				heap.Pop(&rl.heap)
				delete(rl.buckets, oldest.ip)
			}
			rl.mu.Unlock()
		case <-rl.stopCh:
			return
		}
	}
}

// Allow checks if a request from the given IP is allowed.
func (rl *RateLimiter) Allow(ip string) bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	b, ok := rl.buckets[ip]
	now := time.Now()
	if !ok {
		if len(rl.buckets) >= rl.maxSize {
			// Evict the oldest bucket via min-heap: O(log n) instead of O(n).
			if rl.heap.Len() > 0 {
				evicted := heap.Pop(&rl.heap).(*rateBucket)
				delete(rl.buckets, evicted.ip)
			}
		}
		b = &rateBucket{ip: ip, tokens: float64(rl.burst), lastTime: now}
		rl.buckets[ip] = b
		heap.Push(&rl.heap, b)
	}

	elapsed := now.Sub(b.lastTime).Seconds()
	b.tokens += elapsed * rl.rate
	if b.tokens > float64(rl.burst) {
		b.tokens = float64(rl.burst)
	}
	b.lastTime = now
	if b.heapIdx >= 0 {
		heap.Fix(&rl.heap, b.heapIdx)
	}

	if b.tokens < 1 {
		return false
	}
	b.tokens--

	return true
}

// MaxBodyMiddleware limits request body size to prevent OOM from oversized payloads.
func MaxBodyMiddleware(maxBytes int64, next http.Handler) http.Handler {
	if maxBytes <= 0 {
		return next
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
		next.ServeHTTP(w, r)
	})
}

// RateLimitMiddleware applies rate limiting to all requests.
func RateLimitMiddleware(rl *RateLimiter, next http.Handler) http.Handler {
	if rl == nil {
		return next
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" || r.URL.Path == "/ready" {
			next.ServeHTTP(w, r)

			return
		}

		ip, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			ip = r.RemoteAddr
		}

		if !rl.Allow(ip) {
			w.Header().Set("Retry-After", "1")
			limits.SetErrorReason(w, "RATE_LIMITED")
			respondError(w, ErrCodeTooManyRequests, http.StatusTooManyRequests, "rate limit exceeded")

			return
		}
		next.ServeHTTP(w, r)
	})
}

// RecoveryMiddleware catches panics in downstream handlers, logs the stack
// trace, and returns a 500 Internal Server Error. This prevents a single
// panicking handler from crashing the entire server process.
func RecoveryMiddleware(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				panicerr.Report(logger, "panic recovered in HTTP handler", panicerr.New(rec),
					"method", r.Method, "path", r.URL.Path)
				respondError(w, ErrCodeInternalError, http.StatusInternalServerError, "internal server error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}
