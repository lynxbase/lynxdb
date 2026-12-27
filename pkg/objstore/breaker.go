package objstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// CircuitState represents the availability state of a CircuitBreaker.
type CircuitState uint32

const (
	// CircuitClosed allows all requests through normally.
	CircuitClosed CircuitState = 0
	// CircuitOpen short-circuits requests immediately with ErrUnavailable.
	CircuitOpen CircuitState = 1
	// CircuitHalfOpen admits a single probe request after ProbeInterval to test recovery.
	CircuitHalfOpen CircuitState = 2
)

// String returns the canonical lowercase state label for logs and metrics.
func (s CircuitState) String() string {
	switch s {
	case CircuitClosed:
		return "closed"
	case CircuitOpen:
		return "open"
	case CircuitHalfOpen:
		return "half_open"
	default:
		return "unknown"
	}
}

const (
	defaultConsecutiveFailures = 5
	defaultErrorRateWindow     = 10 * time.Second
	defaultErrorRateThreshold  = 0.50
	defaultMinWindowSamples    = 5
	defaultProbeInterval       = 5 * time.Second
	windowBuckets              = 10
)

// CircuitBreakerConfig configures a CircuitBreaker. Zero values use defaults.
type CircuitBreakerConfig struct {
	// ConsecutiveFailures opens the circuit after this many back-to-back availability failures (default 5).
	ConsecutiveFailures int
	// ErrorRateWindow is the sliding time window over which error rate is computed (default 10s).
	ErrorRateWindow time.Duration
	// ErrorRateThreshold opens the circuit when window error rate >= threshold with >= MinWindowSamples (default 0.50).
	ErrorRateThreshold float64
	// MinWindowSamples prevents tripping on error rate before this many outcomes in the window (default 5).
	MinWindowSamples int
	// ProbeInterval is how long the circuit stays Open before allowing a HalfOpen probe (default 5s).
	ProbeInterval time.Duration
	// Now overrides time.Now for deterministic tests.
	Now func() time.Time
	// OnStateChange is invoked when the circuit transitions between states.
	OnStateChange func(from, to CircuitState)
}

// CircuitBreakerSnapshot captures current circuit breaker state and trip counters.
type CircuitBreakerSnapshot struct {
	State               CircuitState
	TripsTotal          int64
	RejectedTotal       int64
	ConsecutiveFailures int
}

type rateBucket struct {
	slot     int64
	total    int
	failures int
}

// CircuitBreaker isolates temporary S3 outages:
//   - Closed --(5 consecutive 5xx/net errs OR >=50% err rate over 10s)--> Open
//   - Open   --(probe interval 5s elapsed)------------------------------> HalfOpen
//   - HalfOpen --(probe succeeds)---> Closed | --(probe fails)----------> Open
type CircuitBreaker struct {
	consecutiveLimit int
	window           time.Duration
	bucketWidth      time.Duration
	rateThreshold    float64
	minSamples       int
	probeInterval    time.Duration
	nowFn            func() time.Time
	onStateChange    func(from, to CircuitState)

	stateAtom atomic.Uint32
	trips     atomic.Int64
	rejected  atomic.Int64

	mu          sync.Mutex
	state       CircuitState
	openedAt    time.Time
	probeActive bool
	consecutive int
	buckets     [windowBuckets]rateBucket
}

// NewCircuitBreaker creates a CircuitBreaker initialized in CircuitClosed.
func NewCircuitBreaker(cfg CircuitBreakerConfig) *CircuitBreaker {
	if cfg.ConsecutiveFailures <= 0 {
		cfg.ConsecutiveFailures = defaultConsecutiveFailures
	}
	if cfg.ErrorRateWindow <= 0 {
		cfg.ErrorRateWindow = defaultErrorRateWindow
	}
	if cfg.ErrorRateThreshold <= 0 || cfg.ErrorRateThreshold > 1 {
		cfg.ErrorRateThreshold = defaultErrorRateThreshold
	}
	if cfg.MinWindowSamples <= 0 {
		cfg.MinWindowSamples = defaultMinWindowSamples
	}
	if cfg.ProbeInterval <= 0 {
		cfg.ProbeInterval = defaultProbeInterval
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	bw := cfg.ErrorRateWindow / windowBuckets
	if bw <= 0 {
		bw = time.Millisecond
	}
	return &CircuitBreaker{
		consecutiveLimit: cfg.ConsecutiveFailures,
		window:           cfg.ErrorRateWindow,
		bucketWidth:      bw,
		rateThreshold:    cfg.ErrorRateThreshold,
		minSamples:       cfg.MinWindowSamples,
		probeInterval:    cfg.ProbeInterval,
		nowFn:            cfg.Now,
		onStateChange:    cfg.OnStateChange,
		state:            CircuitClosed,
	}
}

// State returns the current CircuitState via a lock-free atomic load.
func (cb *CircuitBreaker) State() CircuitState {
	if cb == nil {
		return CircuitClosed
	}
	return CircuitState(cb.stateAtom.Load())
}

// IsOpen reports whether the circuit is currently Open (S3 unreachable).
func (cb *CircuitBreaker) IsOpen() bool {
	return cb.State() == CircuitOpen
}

// Snapshot returns current state and cumulative trip/rejection counters.
func (cb *CircuitBreaker) Snapshot() CircuitBreakerSnapshot {
	if cb == nil {
		return CircuitBreakerSnapshot{}
	}
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return CircuitBreakerSnapshot{
		State:               cb.state,
		TripsTotal:          cb.trips.Load(),
		RejectedTotal:       cb.rejected.Load(),
		ConsecutiveFailures: cb.consecutive,
	}
}

// Allow checks whether a request may proceed. Returns (isProbe, nil) if allowed
// or (false, ErrUnavailable) when the circuit is Open.
func (cb *CircuitBreaker) Allow() (bool, error) {
	if cb == nil {
		return false, nil
	}
	// Fast path when closed.
	if CircuitState(cb.stateAtom.Load()) == CircuitClosed {
		return false, nil
	}

	now := cb.nowFn()
	var from, to CircuitState
	changed := false

	cb.mu.Lock()
	switch cb.state {
	case CircuitClosed:
		cb.mu.Unlock()
		return false, nil
	case CircuitOpen:
		if now.Sub(cb.openedAt) >= cb.probeInterval {
			from = cb.state
			cb.state = CircuitHalfOpen
			cb.stateAtom.Store(uint32(CircuitHalfOpen))
			cb.probeActive = true
			to = CircuitHalfOpen
			changed = true
			cb.mu.Unlock()
			if changed && cb.onStateChange != nil {
				cb.onStateChange(from, to)
			}
			return true, nil
		}
		cb.rejected.Add(1)
		cb.mu.Unlock()
		return false, ErrUnavailable
	case CircuitHalfOpen:
		if !cb.probeActive {
			cb.probeActive = true
			cb.mu.Unlock()
			return true, nil
		}
		cb.rejected.Add(1)
		cb.mu.Unlock()
		return false, ErrUnavailable
	}
	cb.mu.Unlock()
	return false, nil
}

// Record updates breaker health after an operation returns err.
// Logical responses (ErrNotFound, ErrPreconditionFailed, ErrAccessDenied) count
// as availability successes; context.Canceled is neutral.
func (cb *CircuitBreaker) Record(isProbe bool, err error) {
	if cb == nil {
		return
	}
	if errors.Is(err, context.Canceled) {
		if isProbe {
			cb.mu.Lock()
			cb.probeActive = false
			cb.mu.Unlock()
		}
		return
	}
	failed := isBreakerFailure(err)

	now := cb.nowFn()
	var from, to CircuitState
	changed := false

	cb.mu.Lock()
	if isProbe && cb.state == CircuitHalfOpen {
		cb.probeActive = false
		from = CircuitHalfOpen
		if !failed {
			cb.state = CircuitClosed
			cb.stateAtom.Store(uint32(CircuitClosed))
			cb.consecutive = 0
			clear(cb.buckets[:])
			to = CircuitClosed
			changed = true
		} else {
			cb.state = CircuitOpen
			cb.stateAtom.Store(uint32(CircuitOpen))
			cb.openedAt = now
			cb.trips.Add(1)
			to = CircuitOpen
			changed = true
		}
		cb.mu.Unlock()
		if changed && cb.onStateChange != nil {
			cb.onStateChange(from, to)
		}
		return
	}

	if cb.state != CircuitClosed {
		if isProbe {
			cb.probeActive = false
		}
		cb.mu.Unlock()
		return
	}

	cb.recordBucketLocked(now, failed)
	if !failed {
		cb.consecutive = 0
		cb.mu.Unlock()
		return
	}

	cb.consecutive++
	if cb.consecutive >= cb.consecutiveLimit || cb.errorRateExceededLocked(now) {
		from = CircuitClosed
		cb.state = CircuitOpen
		cb.stateAtom.Store(uint32(CircuitOpen))
		cb.openedAt = now
		cb.probeActive = false
		cb.trips.Add(1)
		to = CircuitOpen
		changed = true
	}
	cb.mu.Unlock()
	if changed && cb.onStateChange != nil {
		cb.onStateChange(from, to)
	}
}

func (cb *CircuitBreaker) recordBucketLocked(now time.Time, failed bool) {
	slot := now.UnixNano() / cb.bucketWidth.Nanoseconds()
	idx := int(slot % windowBuckets)
	if idx < 0 {
		idx += windowBuckets
	}
	b := &cb.buckets[idx]
	if b.slot != slot {
		b.slot = slot
		b.total = 0
		b.failures = 0
	}
	b.total++
	if failed {
		b.failures++
	}
}

func (cb *CircuitBreaker) errorRateExceededLocked(now time.Time) bool {
	curSlot := now.UnixNano() / cb.bucketWidth.Nanoseconds()
	minSlot := curSlot - windowBuckets + 1
	var total, failures int
	for i := range cb.buckets {
		b := &cb.buckets[i]
		if b.slot >= minSlot && b.slot <= curSlot {
			total += b.total
			failures += b.failures
		}
	}
	if total < cb.minSamples {
		return false
	}
	return float64(failures)/float64(total) >= cb.rateThreshold
}

func isBreakerFailure(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrNotFound) ||
		errors.Is(err, ErrPreconditionFailed) ||
		errors.Is(err, ErrAccessDenied) ||
		errors.Is(err, ErrInvalidRange) ||
		errors.Is(err, ErrBufferTooSmall) ||
		errors.Is(err, ErrObjectTooLarge) ||
		errors.Is(err, ErrChecksumMismatch) ||
		errors.Is(err, ErrShortRead) ||
		errors.Is(err, ErrClosed) ||
		errors.Is(err, context.Canceled) {
		return false
	}
	return true
}

// CircuitBreakerStore wraps a Store with a CircuitBreaker so outages fail fast
// with ErrUnavailable and automatically recover via HalfOpen probes.
type CircuitBreakerStore struct {
	inner   Store
	breaker *CircuitBreaker
}

var (
	_ Store           = (*CircuitBreakerStore)(nil)
	_ ObjectGetter    = (*CircuitBreakerStore)(nil)
	_ PrefixLister    = (*CircuitBreakerStore)(nil)
	_ BatchDeleter    = (*CircuitBreakerStore)(nil)
	_ MetricsProvider = (*CircuitBreakerStore)(nil)
)

// NewCircuitBreakerStore wraps inner with breaker (or default config if nil).
func NewCircuitBreakerStore(inner Store, breaker *CircuitBreaker) *CircuitBreakerStore {
	if breaker == nil {
		breaker = NewCircuitBreaker(CircuitBreakerConfig{})
	}
	return &CircuitBreakerStore{inner: inner, breaker: breaker}
}

// Breaker returns the underlying CircuitBreaker.
func (s *CircuitBreakerStore) Breaker() *CircuitBreaker { return s.breaker }

// Inner returns the wrapped Store.
func (s *CircuitBreakerStore) Inner() Store { return s.inner }

func (s *CircuitBreakerStore) wrapErr(err error) error {
	if err == nil {
		return nil
	}
	if isBreakerFailure(err) && !errors.Is(err, ErrUnavailable) {
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	return err
}

func (s *CircuitBreakerStore) Get(ctx context.Context, key string, opts GetOptions) ([]byte, ObjectMeta, error) {
	probe, err := s.breaker.Allow()
	if err != nil {
		return nil, ObjectMeta{}, err
	}
	data, meta, err := GetObject(ctx, s.inner, key, opts)
	s.breaker.Record(probe, err)
	return data, meta, s.wrapErr(err)
}

func (s *CircuitBreakerStore) GetRange(ctx context.Context, key string, r ByteRange, dst []byte, opts GetOptions) (int, error) {
	probe, err := s.breaker.Allow()
	if err != nil {
		return 0, err
	}
	n, err := s.inner.GetRange(ctx, key, r, dst, opts)
	s.breaker.Record(probe, err)
	return n, s.wrapErr(err)
}

func (s *CircuitBreakerStore) GetRangesCoalesced(ctx context.Context, key string, ranges []ByteRange, opts GetOptions, onRange func(idx int, data []byte) error) error {
	probe, err := s.breaker.Allow()
	if err != nil {
		return err
	}
	err = s.inner.GetRangesCoalesced(ctx, key, ranges, opts, onRange)
	s.breaker.Record(probe, err)
	return s.wrapErr(err)
}

func (s *CircuitBreakerStore) Put(ctx context.Context, key string, body io.Reader, opts PutOptions) (ObjectMeta, error) {
	probe, err := s.breaker.Allow()
	if err != nil {
		return ObjectMeta{}, err
	}
	meta, err := s.inner.Put(ctx, key, body, opts)
	s.breaker.Record(probe, err)
	return meta, s.wrapErr(err)
}

func (s *CircuitBreakerStore) PutIfNoneMatch(ctx context.Context, key string, body io.Reader, opts PutOptions) (ObjectMeta, error) {
	probe, err := s.breaker.Allow()
	if err != nil {
		return ObjectMeta{}, err
	}
	meta, err := s.inner.PutIfNoneMatch(ctx, key, body, opts)
	s.breaker.Record(probe, err)
	return meta, s.wrapErr(err)
}

func (s *CircuitBreakerStore) PutIfMatch(ctx context.Context, key string, etag string, body io.Reader, opts PutOptions) (ObjectMeta, error) {
	probe, err := s.breaker.Allow()
	if err != nil {
		return ObjectMeta{}, err
	}
	meta, err := s.inner.PutIfMatch(ctx, key, etag, body, opts)
	s.breaker.Record(probe, err)
	return meta, s.wrapErr(err)
}

func (s *CircuitBreakerStore) Head(ctx context.Context, key string) (ObjectMeta, error) {
	probe, err := s.breaker.Allow()
	if err != nil {
		return ObjectMeta{}, err
	}
	meta, err := s.inner.Head(ctx, key)
	s.breaker.Record(probe, err)
	return meta, s.wrapErr(err)
}

func (s *CircuitBreakerStore) List(ctx context.Context, prefix string, fn func(ObjectMeta) error) error {
	probe, err := s.breaker.Allow()
	if err != nil {
		return err
	}
	err = s.inner.List(ctx, prefix, fn)
	s.breaker.Record(probe, err)
	return s.wrapErr(err)
}

func (s *CircuitBreakerStore) ListAfter(ctx context.Context, prefix, startAfter string, fn func(ObjectMeta) error) error {
	probe, err := s.breaker.Allow()
	if err != nil {
		return err
	}
	err = ListAfter(ctx, s.inner, prefix, startAfter, fn)
	s.breaker.Record(probe, err)
	return s.wrapErr(err)
}

func (s *CircuitBreakerStore) Delete(ctx context.Context, key string) error {
	probe, err := s.breaker.Allow()
	if err != nil {
		return err
	}
	err = s.inner.Delete(ctx, key)
	s.breaker.Record(probe, err)
	return s.wrapErr(err)
}

func (s *CircuitBreakerStore) DeleteBatch(ctx context.Context, keys []string) error {
	probe, err := s.breaker.Allow()
	if err != nil {
		return err
	}
	err = DeleteBatch(ctx, s.inner, keys)
	s.breaker.Record(probe, err)
	return s.wrapErr(err)
}

func (s *CircuitBreakerStore) MetricsSnapshot() MetricsSnapshot {
	if mp, ok := s.inner.(MetricsProvider); ok {
		return mp.MetricsSnapshot()
	}
	return MetricsSnapshot{}
}

func (s *CircuitBreakerStore) CopyObject(ctx context.Context, srcBucket, srcFullKey, dstKey string, opts CopyOptions) (ObjectMeta, error) {
	copier, ok := UnwrapStore(s.inner).(ObjectCopier)
	if !ok {
		return ObjectMeta{}, fmt.Errorf("objstore: server-side copy unsupported")
	}
	probe, err := s.breaker.Allow()
	if err != nil {
		return ObjectMeta{}, err
	}
	meta, err := copier.CopyObject(ctx, srcBucket, srcFullKey, dstKey, opts)
	s.breaker.Record(probe, err)
	return meta, s.wrapErr(err)
}

func (s *CircuitBreakerStore) CreateMultipartUpload(ctx context.Context, key string, opts PutOptions) (MultipartUpload, error) {
	mp, ok := LookupMultipartUploader(s.inner)
	if !ok {
		return MultipartUpload{}, fmt.Errorf("objstore: multipart upload unsupported")
	}
	probe, err := s.breaker.Allow()
	if err != nil {
		return MultipartUpload{}, err
	}
	up, err := mp.CreateMultipartUpload(ctx, key, opts)
	s.breaker.Record(probe, err)
	return up, s.wrapErr(err)
}

func (s *CircuitBreakerStore) UploadPart(ctx context.Context, upload MultipartUpload, partNumber int, data []byte) (CompletedPart, error) {
	mp, ok := LookupMultipartUploader(s.inner)
	if !ok {
		return CompletedPart{}, fmt.Errorf("objstore: multipart upload unsupported")
	}
	probe, err := s.breaker.Allow()
	if err != nil {
		return CompletedPart{}, err
	}
	part, err := mp.UploadPart(ctx, upload, partNumber, data)
	s.breaker.Record(probe, err)
	return part, s.wrapErr(err)
}

func (s *CircuitBreakerStore) CompleteMultipartUpload(ctx context.Context, upload MultipartUpload, parts []CompletedPart, opts PutOptions) (ObjectMeta, error) {
	mp, ok := LookupMultipartUploader(s.inner)
	if !ok {
		return ObjectMeta{}, fmt.Errorf("objstore: multipart upload unsupported")
	}
	probe, err := s.breaker.Allow()
	if err != nil {
		return ObjectMeta{}, err
	}
	meta, err := mp.CompleteMultipartUpload(ctx, upload, parts, opts)
	s.breaker.Record(probe, err)
	return meta, s.wrapErr(err)
}

func (s *CircuitBreakerStore) AbortMultipartUpload(ctx context.Context, upload MultipartUpload) error {
	mp, ok := LookupMultipartUploader(s.inner)
	if !ok {
		return fmt.Errorf("objstore: multipart upload unsupported")
	}
	// Bypass circuit breaker on abort so cleanup runs even if the breaker just tripped.
	return mp.AbortMultipartUpload(ctx, upload)
}

func (s *CircuitBreakerStore) Close() error {
	return s.inner.Close()
}
