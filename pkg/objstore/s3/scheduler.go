package s3

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	defaultMinGlobalInFlight = 64
	defaultAIMDFloor         = 8
	defaultAIMDRecovery2xx   = 50
	defaultMaxAttempts       = 6
	defaultBaseBackoff       = 50 * time.Millisecond
	defaultMaxBackoff        = 5 * time.Second
	defaultHedgePauseOn503   = 10 * time.Second
)

// DefaultGlobalMaxInFlight returns max(64, 8*GOMAXPROCS) (256 on 32-vCPU hosts).
func DefaultGlobalMaxInFlight() int {
	return max(defaultMinGlobalInFlight, 8*runtime.GOMAXPROCS(0))
}

// DefaultPerQueryMaxInFlight returns min(64, globalMaxInFlight/2).
func DefaultPerQueryMaxInFlight(globalMaxInFlight int) int {
	if globalMaxInFlight <= 0 {
		globalMaxInFlight = DefaultGlobalMaxInFlight()
	}

	return min(64, max(1, globalMaxInFlight/2))
}

type waiterNode struct {
	ch      chan struct{}
	removed bool
}

var waiterChanPool = sync.Pool{
	New: func() any {
		return make(chan struct{}, 1)
	},
}

var timerPool = sync.Pool{
	New: func() any {
		t := time.NewTimer(time.Hour)
		t.Stop()

		return t
	},
}

type schedulerOptions struct {
	maxInFlight        int
	aimdFloor          int
	maxAttempts        int
	baseBackoff        time.Duration
	maxBackoff         time.Duration
	hedgePauseDuration time.Duration
	nowFn              func() time.Time
}

// scheduler enforces two-level concurrency limits (per-query + global dynamic
// AIMD ceiling), full-jitter exponential backoff, and 10s hedge suspension on 503/429.
type scheduler struct {
	maxLimit           int
	minLimit           int
	maxAttempts        int
	baseBackoff        time.Duration
	maxBackoff         time.Duration
	hedgePauseDuration time.Duration
	nowFn              func() time.Time

	currentLimit     atomic.Int64 // mirrors limit for lock-free fast-path checks
	hedgePausedUntil atomic.Int64 // unixNano

	mu        sync.Mutex // guards inFlight, limit, consec2xx, and waiters
	inFlight  int
	limit     int
	consec2xx int
	waiters   []*waiterNode
}

func newScheduler(opts schedulerOptions) *scheduler {
	maxLim := opts.maxInFlight
	if maxLim <= 0 {
		maxLim = DefaultGlobalMaxInFlight()
	}
	minLim := opts.aimdFloor
	if minLim <= 0 {
		minLim = min(defaultAIMDFloor, maxLim)
	}
	if minLim > maxLim {
		minLim = maxLim
	}
	maxAtt := opts.maxAttempts
	if maxAtt <= 0 {
		maxAtt = defaultMaxAttempts
	}
	baseBO := opts.baseBackoff
	if baseBO <= 0 {
		baseBO = defaultBaseBackoff
	}
	maxBO := opts.maxBackoff
	if maxBO <= 0 {
		maxBO = defaultMaxBackoff
	}
	hedgePause := opts.hedgePauseDuration
	if hedgePause <= 0 {
		hedgePause = defaultHedgePauseOn503
	}
	nowFn := opts.nowFn
	if nowFn == nil {
		nowFn = time.Now
	}

	s := &scheduler{
		maxLimit:           maxLim,
		minLimit:           minLim,
		maxAttempts:        maxAtt,
		baseBackoff:        baseBO,
		maxBackoff:         maxBO,
		hedgePauseDuration: hedgePause,
		nowFn:              nowFn,
		limit:              maxLim,
	}
	s.currentLimit.Store(int64(maxLim))

	return s
}

// AIMDLimit returns the current dynamic global concurrency ceiling.
func (s *scheduler) AIMDLimit() int {
	return int(s.currentLimit.Load())
}

// IsHedgePaused reports whether tail hedging is suspended following a 503/429 throttle.
func (s *scheduler) IsHedgePaused() bool {
	until := s.hedgePausedUntil.Load()

	return until > 0 && s.nowFn().UnixNano() < until
}

// acquire claims per-query (first) and global AIMD (second) concurrency slots
// so a query blocked on its per-query cap never holds scarce global slots.
func (s *scheduler) acquire(ctx context.Context) (*objstore.QueryLimiter, error) {
	ql := objstore.QueryLimiterFrom(ctx)
	if ql != nil {
		if err := ql.Acquire(ctx); err != nil {
			return nil, err
		}
	}
	if err := s.acquireGlobal(ctx); err != nil {
		if ql != nil {
			ql.Release()
		}

		return nil, err
	}

	return ql, nil
}

func (s *scheduler) release(ql *objstore.QueryLimiter) {
	s.releaseGlobal()
	if ql != nil {
		ql.Release()
	}
}

func (s *scheduler) acquireGlobal(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	if len(s.waiters) == 0 && s.inFlight < s.limit {
		s.inFlight++
		s.mu.Unlock()

		return nil
	}

	ch := waiterChanPool.Get().(chan struct{})
	node := &waiterNode{ch: ch}
	s.waiters = append(s.waiters, node)
	s.mu.Unlock()

	select {
	case <-ch:
		waiterChanPool.Put(ch)

		return nil
	case <-ctx.Done():
		s.mu.Lock()
		if !node.removed {
			node.removed = true
			for i, w := range s.waiters {
				if w == node {
					copy(s.waiters[i:], s.waiters[i+1:])
					s.waiters[len(s.waiters)-1] = nil
					s.waiters = s.waiters[:len(s.waiters)-1]

					break
				}
			}
			s.mu.Unlock()
			waiterChanPool.Put(ch)

			return ctx.Err()
		}
		s.mu.Unlock()
		// Slot was already handed to ch right as ctx canceled: drain ch and release slot.
		<-ch
		waiterChanPool.Put(ch)
		s.releaseGlobal()

		return ctx.Err()
	}
}

func (s *scheduler) releaseGlobal() {
	s.mu.Lock()
	s.inFlight--
	s.wakeLocked()
	s.mu.Unlock()
}

func (s *scheduler) wakeLocked() {
	for s.inFlight < s.limit && len(s.waiters) > 0 {
		w := s.waiters[0]
		copy(s.waiters, s.waiters[1:])
		s.waiters[len(s.waiters)-1] = nil
		s.waiters = s.waiters[:len(s.waiters)-1]
		if w.removed {
			continue
		}
		w.removed = true
		s.inFlight++
		w.ch <- struct{}{}
	}
}

// onThrottle applies AIMD multiplicative decrease (x0.75, floor minLimit) and
// pauses tail hedging for hedgePauseDuration (10s).
func (s *scheduler) onThrottle() {
	s.hedgePausedUntil.Store(s.nowFn().Add(s.hedgePauseDuration).UnixNano())

	s.mu.Lock()
	newLim := max(s.minLimit, (s.limit*3)/4)
	s.limit = newLim
	s.consec2xx = 0
	s.currentLimit.Store(int64(newLim))
	s.mu.Unlock()
}

// onSuccess records a 2xx completion and additively recovers +1 global slot per
// 50 consecutive 2xx responses whenever AIMD is below maxLimit.
func (s *scheduler) onSuccess() {
	if int(s.currentLimit.Load()) >= s.maxLimit {
		return
	}

	s.mu.Lock()
	if s.limit < s.maxLimit {
		s.consec2xx++
		if s.consec2xx >= defaultAIMDRecovery2xx {
			s.consec2xx = 0
			s.limit++
			s.currentLimit.Store(int64(s.limit))
			s.wakeLocked()
		}
	}
	s.mu.Unlock()
}

// sleepBackoff waits for full-jitter exponential backoff [0, min(maxBackoff, base * 2^attempt)],
// honoring Retry-After if larger.
func (s *scheduler) sleepBackoff(ctx context.Context, attempt int, retryAfterHeader string) error {
	shift := min(attempt, 20)
	capDur := s.baseBackoff << shift
	if capDur <= 0 || capDur > s.maxBackoff {
		capDur = s.maxBackoff
	}

	var delay time.Duration
	if capDur > 0 {
		delay = time.Duration(rand.Int64N(int64(capDur) + 1))
	}
	if ra := parseRetryAfter(retryAfterHeader, s.nowFn()); ra > delay {
		delay = ra
	}
	if delay <= 0 {
		return ctx.Err()
	}

	t := timerPool.Get().(*time.Timer)
	t.Reset(delay)
	select {
	case <-t.C:
		timerPool.Put(t)

		return nil
	case <-ctx.Done():
		if !t.Stop() {
			select {
			case <-t.C:
			default:
			}
		}
		timerPool.Put(t)

		return ctx.Err()
	}
}

func parseRetryAfter(val string, now time.Time) time.Duration {
	val = strings.TrimSpace(val)
	if val == "" {
		return 0
	}
	if secs, err := strconv.ParseInt(val, 10, 64); err == nil {
		if secs <= 0 {
			return 0
		}

		return time.Duration(secs) * time.Second
	}
	if ts, err := http.ParseTime(val); err == nil {
		if d := ts.Sub(now); d > 0 {
			return d
		}
	}

	return 0
}

func isRetryableStatus(code int) bool {
	switch code {
	case http.StatusRequestTimeout, // 408
		http.StatusTooManyRequests,     // 429
		http.StatusInternalServerError, // 500
		http.StatusBadGateway,          // 502
		http.StatusServiceUnavailable,  // 503 SlowDown
		http.StatusGatewayTimeout:      // 504
		return true
	default:
		return false
	}
}

func isThrottleStatus(code int) bool {
	return code == http.StatusServiceUnavailable || code == http.StatusTooManyRequests
}

func getStatusFromHTTP(code int) objstore.GetStatus {
	switch code {
	case http.StatusOK, http.StatusPartialContent:
		return objstore.GetStatusOK
	case http.StatusNotFound:
		return objstore.GetStatus404
	case http.StatusPreconditionFailed:
		return objstore.GetStatus412
	case http.StatusTooManyRequests:
		return objstore.GetStatus429
	case http.StatusServiceUnavailable:
		return objstore.GetStatus503
	default:
		return objstore.GetStatusErr
	}
}

func classifyRetryReason(code int, err error) objstore.RetryReason {
	switch {
	case code == http.StatusServiceUnavailable:
		return objstore.RetryReason503SlowDown
	case code == http.StatusTooManyRequests:
		return objstore.RetryReason429
	case code >= 500 && code < 600:
		return objstore.RetryReason5xx
	case code == http.StatusRequestTimeout:
		return objstore.RetryReasonTimeout
	}
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return objstore.RetryReasonTimeout
		}
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			return objstore.RetryReasonTimeout
		}
		if strings.Contains(err.Error(), "timeout") {
			return objstore.RetryReasonTimeout
		}
	}

	return objstore.RetryReasonReset
}

func isRetryableTransportError(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	// Never retry if caller's own context was canceled or timed out.
	if ctx.Err() != nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		// Internal per-request timeout (e.g. TLSHandshakeTimeout / ResponseHeaderTimeout)
		// while caller ctx is still alive is retryable.
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, errRetryableReset) {
		return true
	}
	if errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.ECONNREFUSED) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) {
		return true
	}
	msg := err.Error()
	if strings.Contains(msg, "EOF") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "server closed idle connection") ||
		strings.Contains(msg, "TLS handshake timeout") {
		return true
	}

	return false
}
