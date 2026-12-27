// Package objstore defines backend-agnostic object storage contracts,
// context-propagated I/O statistics, per-query concurrency limiters, and
// deterministic in-memory and fault-injecting stores.
//
// All extension seams (Store, CredentialsProvider, PriorityClass, IOStats, and
// QueryLimiter) live in pkg/objstore so external or enterprise modules can
// provide custom credential brokers or alternative storage backends without
// modifying core packages.
package objstore

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

// PriorityClass governs cache tier floors, range-coalescing gaps, and
// tail-latency hedging policy across object-store reads.
type PriorityClass uint8

const (
	// ClassTextBlob covers paged _raw and large string blobs (1 MiB pages).
	ClassTextBlob PriorityClass = 0
	// ClassColumnar covers numeric, timestamp, and dict/flat/shared column chunks.
	ClassColumnar PriorityClass = 1
	// ClassIndex covers token/4-gram filter stripes, WordIndex dirs/lists, and part dictionaries.
	ClassIndex PriorityClass = 2
	// ClassMetadata covers LXMF manifests, LXPT v1 trailer+footer, block directories, and misses.
	ClassMetadata PriorityClass = 3
)

// String returns the bounded Prometheus label name for c.
func (c PriorityClass) String() string {
	switch c {
	case ClassTextBlob:
		return "text_blob"
	case ClassColumnar:
		return "columnar"
	case ClassIndex:
		return "index"
	case ClassMetadata:
		return "metadata"
	default:
		return "unknown"
	}
}

// CoalesceGapBytes returns the default read-hole coalescing gap for c.
func (c PriorityClass) CoalesceGapBytes() int64 {
	switch c {
	case ClassMetadata, ClassIndex:
		return 128 << 10
	default:
		return 256 << 10
	}
}

// ByteRange specifies a contiguous [Offset, Offset+Length) byte span inside an object.
type ByteRange struct {
	Offset int64
	Length int64 // > 0
}

// GetOptions configures object and byte-range reads.
type GetOptions struct {
	// IfMatchETag pins the read to an expected immutable object version and
	// returns ErrPreconditionFailed on HTTP 412 without retrying.
	IfMatchETag string
	// Class selects the range-coalescing gap and hedging policy.
	Class PriorityClass
	// MaxBytes bounds a whole-object Get/GetObject response. Zero (or a
	// negative value) means unlimited. Range and tail reads use their own
	// explicit lengths. Exceeding a positive limit returns ErrObjectTooLarge
	// instead of a partial object.
	MaxBytes int64
}

// PutOptions configures an object write.
//
// For future GCS backend portability, IfNoneMatch maps to ifGenerationMatch=0
// and IfMatchETag maps the opaque ETag carrying GCS generation to
// ifGenerationMatch=<generation>.
type PutOptions struct {
	ContentType   string
	IfNoneMatch   bool   // Sends If-None-Match: * (atomic create-if-absent)
	IfMatchETag   string // Sends If-Match: "<etag>" (atomic CAS update)
	CRC32C        uint32 // Optional Castagnoli checksum -> x-amz-checksum-crc32c
	HasCRC32C     bool
	ContentLength int64 // > 0 allows streaming single-shot PUT without buffering
}

// ObjectMeta describes stored object metadata returned by Head, Put, and List.
type ObjectMeta struct {
	Key          string
	Size         int64
	ETag         string
	LastModified time.Time
}

// Credentials holds static or temporary object-store signing credentials.
type Credentials struct {
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	ExpiresAt       time.Time
}

// Expired reports whether c has a non-zero expiration time at or before now.
func (c Credentials) Expired(now time.Time) bool {
	return !c.ExpiresAt.IsZero() && !now.Before(c.ExpiresAt)
}

// CredentialsProvider supplies signing credentials for object-store requests.
// Exported in pkg/objstore so external auth plugins (such as AWS SSO or custom
// STS/KMS brokers) can integrate without modifying core storage packages.
type CredentialsProvider interface {
	Retrieve(ctx context.Context) (Credentials, error)
}

// Store abstracts byte-range reads, atomic conditional writes, metadata
// queries, prefix listing, and object deletion over S3-compatible object stores.
type Store interface {
	// GetRange reads exactly r.Length bytes into dst[:r.Length] (len(dst) >= r.Length).
	// Returns n written; avoids heap allocations on the steady-state hot path.
	GetRange(ctx context.Context, key string, r ByteRange, dst []byte, opts GetOptions) (int, error)

	// GetRangesCoalesced fetches multiple disjoint ranges using read-hole merging.
	// Invokes onRange(idx, data) as each coalesced GET completes; data is valid only
	// for the duration of the callback unless copied or backed by caller buffers.
	GetRangesCoalesced(ctx context.Context, key string, ranges []ByteRange, opts GetOptions,
		onRange func(idx int, data []byte) error) error

	Put(ctx context.Context, key string, body io.Reader, opts PutOptions) (ObjectMeta, error)
	PutIfNoneMatch(ctx context.Context, key string, body io.Reader, opts PutOptions) (ObjectMeta, error)
	PutIfMatch(ctx context.Context, key string, etag string, body io.Reader, opts PutOptions) (ObjectMeta, error)
	Head(ctx context.Context, key string) (ObjectMeta, error)
	List(ctx context.Context, prefix string, fn func(ObjectMeta) error) error
	Delete(ctx context.Context, key string) error
	Close() error
}

// ObjectGetter is an optional extension implemented by stores that support
// single-RTT whole-object reads without a preceding Head request. Implementations
// must honor a positive GetOptions.MaxBytes before allocating the response.
type ObjectGetter interface {
	Get(ctx context.Context, key string, opts GetOptions) ([]byte, ObjectMeta, error)
}

// PrefixLister is an optional extension implemented by stores that support
// lexicographical StartAfter pagination (S3 ListObjectsV2 start-after).
type PrefixLister interface {
	ListAfter(ctx context.Context, prefix, startAfter string, fn func(ObjectMeta) error) error
}

// BatchDeleter is an optional extension implemented by stores that support
// batched multi-object deletion (S3 DeleteObjects, up to 1,000 keys/request).
type BatchDeleter interface {
	DeleteBatch(ctx context.Context, keys []string) error
}

// TailGetter is an optional extension implemented by stores that fetch up to
// maxBytes from the end of an object in a single suffix-range GET (zero HEAD
// requests), returning the tail slice along with total object Size and ETag.
type TailGetter interface {
	GetTail(ctx context.Context, key string, maxBytes int64, opts GetOptions) ([]byte, ObjectMeta, error)
}

// LocalPathStore is an optional extension implemented by local-filesystem
// stores (such as LocalFSStore) that resolve an object key to an immutable
// local file path suitable for direct zero-copy mmap readers.
type LocalPathStore interface {
	LocalPath(key string) (string, error)
}

// GetTail fetches up to maxBytes from the end of key. Stores implementing
// TailGetter complete this in a single GET without HEAD; others fall back to
// Head plus GetRange.
func GetTail(ctx context.Context, store Store, key string, maxBytes int64, opts GetOptions) ([]byte, ObjectMeta, error) {
	if maxBytes <= 0 {
		return nil, ObjectMeta{}, ErrInvalidRange
	}
	if tg, ok := store.(TailGetter); ok {
		return tg.GetTail(ctx, key, maxBytes, opts)
	}
	meta, err := store.Head(ctx, key)
	if err != nil {
		return nil, ObjectMeta{}, err
	}
	if meta.Size == 0 {
		return nil, meta, nil
	}
	n := min(meta.Size, maxBytes)
	off := meta.Size - n
	buf := make([]byte, n)
	got, err := store.GetRange(ctx, key, ByteRange{Offset: off, Length: n}, buf, opts)
	if err != nil {
		return nil, ObjectMeta{}, err
	}
	return buf[:got], meta, nil
}

// ParseContentRange parses an HTTP Content-Range header of the form
// "bytes start-end/total" and returns inclusive start, inclusive end, and total.
func ParseContentRange(hdr string) (start, end, total int64, ok bool) {
	s := strings.TrimSpace(hdr)
	if !strings.HasPrefix(s, "bytes ") {
		return 0, 0, 0, false
	}
	s = strings.TrimSpace(s[len("bytes "):])
	rangePart, totalPart, found := strings.Cut(s, "/")
	if !found || totalPart == "*" || totalPart == "" {
		return 0, 0, 0, false
	}
	startStr, endStr, found := strings.Cut(rangePart, "-")
	if !found {
		return 0, 0, 0, false
	}
	var err error
	start, err = strconv.ParseInt(startStr, 10, 64)
	if err != nil || start < 0 {
		return 0, 0, 0, false
	}
	end, err = strconv.ParseInt(endStr, 10, 64)
	if err != nil || end < start {
		return 0, 0, 0, false
	}
	total, err = strconv.ParseInt(totalPart, 10, 64)
	if err != nil || total <= end {
		return 0, 0, 0, false
	}
	return start, end, total, true
}

// CopyOptions configures a server-side CopyObject request.
type CopyOptions struct {
	// SourceSize optionally hints the source object byte length so large objects
	// automatically use parallel multipart UploadPartCopy instead of single PUT copy.
	SourceSize int64
	// SourceETag optionally pins the copy with x-amz-copy-source-if-match.
	SourceETag string
	// ContentType overrides the destination Content-Type when non-empty.
	ContentType string
}

// ObjectCopier is an optional extension implemented by stores that support
// server-side copy without streaming payload bytes through the client.
type ObjectCopier interface {
	CopyObject(ctx context.Context, srcBucket, srcFullKey, dstKey string, opts CopyOptions) (ObjectMeta, error)
}

// BucketInfo is an optional extension exposing the underlying bucket,
// prefix-resolved full object key, endpoint, and region so server-side copy
// can verify same-provider/same-region compatibility.
type BucketInfo interface {
	BucketName() string
	FullKey(key string) string
	EndpointURL() string
	RegionName() string
}

// UnwrapStore peels wrapper layers (such as CircuitBreakerStore) to reveal
// the underlying Store implementation.
func UnwrapStore(s Store) Store {
	for {
		u, ok := s.(interface{ Inner() Store })
		if !ok {
			return s
		}
		next := u.Inner()
		if next == nil || next == s {
			return s
		}
		s = next
	}
}

// SameProvider reports whether src and dst target the same S3-compatible
// endpoint and region so server-side CopyObject can run with zero client egress.
func SameProvider(src, dst Store) bool {
	if src == nil || dst == nil {
		return false
	}
	su := UnwrapStore(src)
	du := UnwrapStore(dst)
	if su == du {
		return true
	}
	sb, ok1 := su.(BucketInfo)
	db, ok2 := du.(BucketInfo)
	if !ok1 || !ok2 {
		return false
	}
	if sb.BucketName() == "" || db.BucketName() == "" {
		return false
	}
	return sb.EndpointURL() == db.EndpointURL() && sb.RegionName() == db.RegionName()
}

// GetObject reads the entire object at key. Stores implementing ObjectGetter
// serve this in a single request; others fall back to Head plus GetRange.
func GetObject(ctx context.Context, store Store, key string, opts GetOptions) ([]byte, ObjectMeta, error) {
	if og, ok := store.(ObjectGetter); ok {
		return og.Get(ctx, key, opts)
	}
	meta, err := store.Head(ctx, key)
	if err != nil {
		return nil, ObjectMeta{}, err
	}
	if opts.MaxBytes > 0 && meta.Size > opts.MaxBytes {
		return nil, ObjectMeta{}, fmt.Errorf("%w: %d bytes exceeds limit %d", ErrObjectTooLarge, meta.Size, opts.MaxBytes)
	}
	if meta.Size == 0 {
		return nil, meta, nil
	}
	buf := make([]byte, meta.Size)
	n, err := store.GetRange(ctx, key, ByteRange{Offset: 0, Length: meta.Size}, buf, opts)
	if err != nil {
		return nil, ObjectMeta{}, err
	}

	return buf[:n], meta, nil
}

// ListAfter iterates over keys matching prefix strictly greater than startAfter.
// Stores implementing PrefixLister pass startAfter natively; others filter List.
func ListAfter(ctx context.Context, store Store, prefix, startAfter string, fn func(ObjectMeta) error) error {
	if pl, ok := store.(PrefixLister); ok {
		return pl.ListAfter(ctx, prefix, startAfter, fn)
	}

	return store.List(ctx, prefix, func(meta ObjectMeta) error {
		if startAfter != "" && meta.Key <= startAfter {
			return nil
		}

		return fn(meta)
	})
}

// DeleteBatch removes keys idempotently using batch deletion when supported.
func DeleteBatch(ctx context.Context, store Store, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	if bd, ok := store.(BatchDeleter); ok {
		return bd.DeleteBatch(ctx, keys)
	}
	for _, k := range keys {
		if err := store.Delete(ctx, k); err != nil {
			return err
		}
	}

	return nil
}

// NormalizeETag strips optional weak prefix and surrounding ASCII double quotes
// so ETag values round-trip cleanly between HTTP headers, XML responses, and
// conditional If-Match calls.
func NormalizeETag(etag string) string {
	etag = strings.TrimSpace(etag)
	if strings.HasPrefix(etag, "W/") || strings.HasPrefix(etag, "w/") {
		etag = etag[2:]
	}
	if len(etag) >= 2 && etag[0] == '"' && etag[len(etag)-1] == '"' {
		return etag[1 : len(etag)-1]
	}

	return etag
}

// FormatETagHeader formats etag as an RFC 7232 quoted entity-tag suitable for
// HTTP If-Match headers unless it is already quoted or the wildcard "*".
func FormatETagHeader(etag string) string {
	etag = strings.TrimSpace(etag)
	if etag == "" || etag == "*" {
		return etag
	}
	if strings.HasPrefix(etag, `"`) || strings.HasPrefix(etag, `W/"`) || strings.HasPrefix(etag, `w/"`) {
		return etag
	}

	return `"` + etag + `"`
}
