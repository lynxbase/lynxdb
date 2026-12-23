package objstore

import "errors"

var (
	// ErrNotFound reports that the target object key (or upload) does not exist (HTTP 404).
	ErrNotFound = errors.New("objstore: object not found")

	// ErrPreconditionFailed reports that an If-Match or If-None-Match condition failed (HTTP 412).
	ErrPreconditionFailed = errors.New("objstore: precondition failed")

	// ErrAccessDenied reports an authorization or bucket policy denial (HTTP 403).
	ErrAccessDenied = errors.New("objstore: access denied")

	// ErrThrottled reports HTTP 503 SlowDown or 429 rate limiting after retry exhaustion.
	ErrThrottled = errors.New("objstore: request throttled")

	// ErrShortRead reports that the object ended before satisfying the requested ByteRange.
	ErrShortRead = errors.New("objstore: short read")

	// ErrInvalidRange reports a ByteRange with negative Offset or non-positive Length.
	ErrInvalidRange = errors.New("objstore: invalid byte range")

	// ErrBufferTooSmall reports that len(dst) is smaller than ByteRange.Length.
	ErrBufferTooSmall = errors.New("objstore: destination buffer too small")

	// ErrChecksumMismatch reports that a payload or response failed CRC32C validation.
	ErrChecksumMismatch = errors.New("objstore: crc32c checksum mismatch")

	// ErrClosed reports an operation attempted on a closed Store.
	ErrClosed = errors.New("objstore: store closed")
)
