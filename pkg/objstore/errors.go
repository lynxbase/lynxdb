package objstore

import (
	"context"
	"errors"
	"net"
)

var (
	// ErrNotFound reports that the target object key (or upload) does not exist (HTTP 404).
	ErrNotFound = errors.New("objstore: object not found")

	// ErrPreconditionFailed reports that an If-Match or If-None-Match condition failed (HTTP 412).
	ErrPreconditionFailed = errors.New("objstore: precondition failed")

	// ErrAccessDenied reports an authorization or bucket policy denial (HTTP 403).
	ErrAccessDenied = errors.New("objstore: access denied")

	// ErrThrottled reports HTTP 503 SlowDown or 429 rate limiting after retry exhaustion.
	ErrThrottled = errors.New("objstore: request throttled")

	// ErrUnavailable reports that the object store is unreachable or its circuit breaker is open.
	ErrUnavailable = errors.New("objstore: object store unavailable")

	// ErrShortRead reports that the object ended before satisfying the requested ByteRange.
	ErrShortRead = errors.New("objstore: short read")

	// ErrInvalidRange reports a ByteRange with negative Offset or non-positive Length.
	ErrInvalidRange = errors.New("objstore: invalid byte range")

	// ErrObjectTooLarge reports a whole-object response larger than its byte limit.
	ErrObjectTooLarge = errors.New("objstore: object exceeds byte limit")

	// ErrBufferTooSmall reports that len(dst) is smaller than ByteRange.Length.
	ErrBufferTooSmall = errors.New("objstore: destination buffer too small")

	// ErrChecksumMismatch reports that a payload or response failed CRC32C validation.
	ErrChecksumMismatch = errors.New("objstore: crc32c checksum mismatch")

	// ErrClosed reports an operation attempted on a closed Store.
	ErrClosed = errors.New("objstore: store closed")
)

// IsUnavailable reports whether err indicates an object-store outage,
// open circuit breaker, throttling exhaustion, or network/timeout failure
// (as opposed to logical responses like 404, 412, 403, or caller cancellation).
func IsUnavailable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrUnavailable) || errors.Is(err, ErrThrottled) {
		return true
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
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var statusErr interface{ HTTPStatusCode() int }
	if errors.As(err, &statusErr) {
		code := statusErr.HTTPStatusCode()
		return code >= 500 || code == 429
	}

	return false
}
