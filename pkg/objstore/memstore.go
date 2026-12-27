package objstore

import (
	"bytes"
	"context"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

type memObject struct {
	data         []byte
	etag         string
	contentType  string
	lastModified time.Time
}

type memMultipart struct {
	key         string
	contentType string
	parts       map[int]memPart
}

type memPart struct {
	data []byte
	etag string
}

// MemStore is a deterministic, concurrency-safe in-memory Store implementation
// for unit and integration tests across storage and manifest layers.
type MemStore struct {
	mu           sync.RWMutex // guards objects, uploads, aborted, seq, and closed
	objects      map[string]memObject
	uploads      map[string]*memMultipart
	aborted      []string
	seq          uint64
	closed       bool
	nowFn        func() time.Time
	alignedPool  mem.AlignedPool
	coalescePool mem.Pool[CoalesceScratch]
}

// NewMemStore creates an empty in-memory object store.
func NewMemStore() *MemStore {
	return &MemStore{
		objects: make(map[string]memObject),
		uploads: make(map[string]*memMultipart),
		nowFn:   time.Now,
	}
}

// SetClock overrides the clock used to stamp LastModified timestamps in tests.
func (m *MemStore) SetClock(nowFn func() time.Time) {
	if nowFn == nil {
		nowFn = time.Now
	}
	m.mu.Lock()
	m.nowFn = nowFn
	m.mu.Unlock()
}

// Get reads the full payload and metadata for key in a single call.
func (m *MemStore) Get(ctx context.Context, key string, opts GetOptions) ([]byte, ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, ObjectMeta{}, err
	}
	if ql := QueryLimiterFrom(ctx); ql != nil {
		if err := ql.Acquire(ctx); err != nil {
			return nil, ObjectMeta{}, err
		}
		defer ql.Release()
	}

	start := time.Now()
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()

		return nil, ObjectMeta{}, ErrClosed
	}
	obj, ok := m.objects[key]
	if !ok {
		m.mu.RUnlock()

		return nil, ObjectMeta{}, fmt.Errorf("memstore get %s: %w", key, ErrNotFound)
	}
	if opts.IfMatchETag != "" && NormalizeETag(opts.IfMatchETag) != obj.etag {
		m.mu.RUnlock()

		return nil, ObjectMeta{}, fmt.Errorf("memstore get %s: etag mismatch: %w", key, ErrPreconditionFailed)
	}
	if size := int64(len(obj.data)); opts.MaxBytes > 0 && size > opts.MaxBytes {
		m.mu.RUnlock()

		return nil, ObjectMeta{}, fmt.Errorf("%w: %d bytes exceeds limit %d", ErrObjectTooLarge, size, opts.MaxBytes)
	}
	out := bytes.Clone(obj.data)
	meta := ObjectMeta{
		Key:          key,
		Size:         int64(len(obj.data)),
		ETag:         obj.etag,
		LastModified: obj.lastModified,
	}
	m.mu.RUnlock()

	IOStatsFrom(ctx).RecordGet(int64(len(out)), time.Since(start).Nanoseconds())

	return out, meta, nil
}

// GetTail reads up to maxBytes from the end of key in a single operation
// without issuing a separate Head call.
func (m *MemStore) GetTail(ctx context.Context, key string, maxBytes int64, opts GetOptions) ([]byte, ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, ObjectMeta{}, err
	}
	if maxBytes <= 0 {
		return nil, ObjectMeta{}, ErrInvalidRange
	}
	if ql := QueryLimiterFrom(ctx); ql != nil {
		if err := ql.Acquire(ctx); err != nil {
			return nil, ObjectMeta{}, err
		}
		defer ql.Release()
	}

	start := time.Now()
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()

		return nil, ObjectMeta{}, ErrClosed
	}
	obj, ok := m.objects[key]
	if !ok {
		m.mu.RUnlock()

		return nil, ObjectMeta{}, fmt.Errorf("memstore get tail %s: %w", key, ErrNotFound)
	}
	if opts.IfMatchETag != "" && NormalizeETag(opts.IfMatchETag) != obj.etag {
		m.mu.RUnlock()

		return nil, ObjectMeta{}, fmt.Errorf("memstore get tail %s: etag mismatch: %w", key, ErrPreconditionFailed)
	}
	size := int64(len(obj.data))
	tailLen := min(size, maxBytes)
	out := bytes.Clone(obj.data[size-tailLen:])
	meta := ObjectMeta{
		Key:          key,
		Size:         size,
		ETag:         obj.etag,
		LastModified: obj.lastModified,
	}
	m.mu.RUnlock()

	IOStatsFrom(ctx).RecordGet(int64(len(out)), time.Since(start).Nanoseconds())

	return out, meta, nil
}

// GetRange reads [r.Offset, r.Offset+r.Length) of key into dst.
func (m *MemStore) GetRange(ctx context.Context, key string, r ByteRange, dst []byte, opts GetOptions) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if r.Offset < 0 || r.Length <= 0 {
		return 0, ErrInvalidRange
	}
	if int64(len(dst)) < r.Length {
		return 0, ErrBufferTooSmall
	}
	if ql := QueryLimiterFrom(ctx); ql != nil {
		if err := ql.Acquire(ctx); err != nil {
			return 0, err
		}
		defer ql.Release()
	}

	start := time.Now()
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()

		return 0, ErrClosed
	}
	obj, ok := m.objects[key]
	if !ok {
		m.mu.RUnlock()

		return 0, fmt.Errorf("memstore get %s: %w", key, ErrNotFound)
	}
	if opts.IfMatchETag != "" && NormalizeETag(opts.IfMatchETag) != obj.etag {
		m.mu.RUnlock()

		return 0, fmt.Errorf("memstore get %s: etag mismatch: %w", key, ErrPreconditionFailed)
	}
	size := int64(len(obj.data))
	if r.Offset >= size {
		m.mu.RUnlock()

		return 0, fmt.Errorf("memstore get %s: offset %d >= size %d: %w", key, r.Offset, size, ErrShortRead)
	}
	end := r.Offset + r.Length
	if end > size {
		n := copy(dst, obj.data[r.Offset:size])
		m.mu.RUnlock()

		return n, fmt.Errorf("memstore get %s: read %d of %d bytes: %w", key, n, r.Length, ErrShortRead)
	}
	n := copy(dst[:r.Length], obj.data[r.Offset:end])
	m.mu.RUnlock()

	IOStatsFrom(ctx).RecordGet(int64(n), time.Since(start).Nanoseconds())

	return n, nil
}

// GetRangesCoalesced merges nearby ranges and invokes onRange for each requested slice.
func (m *MemStore) GetRangesCoalesced(
	ctx context.Context,
	key string,
	ranges []ByteRange,
	opts GetOptions,
	onRange func(idx int, data []byte) error,
) error {
	return executeCoalescedRanges(ctx, m, &m.alignedPool, &m.coalescePool, key, ranges, opts, DefaultCoalescePolicy(opts.Class), 16, onRange)
}

// Put writes key unconditionally unless opts specifies conditional flags.
func (m *MemStore) Put(ctx context.Context, key string, body io.Reader, opts PutOptions) (ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, err
	}
	if opts.IfNoneMatch && opts.IfMatchETag != "" {
		return ObjectMeta{}, fmt.Errorf("memstore put %s: cannot combine IfNoneMatch and IfMatchETag", key)
	}

	var data []byte
	if body != nil {
		var err error
		if opts.ContentLength > 0 {
			data = make([]byte, opts.ContentLength)
			if _, err = io.ReadFull(body, data); err != nil {
				if err == io.EOF || err == io.ErrUnexpectedEOF {
					return ObjectMeta{}, fmt.Errorf("memstore put %s: %w", key, ErrShortRead)
				}

				return ObjectMeta{}, fmt.Errorf("memstore put %s: %w", key, err)
			}
		} else {
			data, err = io.ReadAll(body)
			if err != nil {
				return ObjectMeta{}, fmt.Errorf("memstore put %s: %w", key, err)
			}
		}
	} else if opts.ContentLength > 0 {
		return ObjectMeta{}, fmt.Errorf("memstore put %s: nil body with content length %d: %w", key, opts.ContentLength, ErrShortRead)
	}

	sum := crc32.Checksum(data, castagnoliTable)
	if opts.HasCRC32C && sum != opts.CRC32C {
		return ObjectMeta{}, fmt.Errorf("memstore put %s: got crc32c %08x, want %08x: %w", key, sum, opts.CRC32C, ErrChecksumMismatch)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ObjectMeta{}, ErrClosed
	}

	existing, exists := m.objects[key]
	if opts.IfNoneMatch && exists {
		return ObjectMeta{}, fmt.Errorf("memstore put %s: key already exists: %w", key, ErrPreconditionFailed)
	}
	if opts.IfMatchETag != "" {
		if !exists || NormalizeETag(opts.IfMatchETag) != existing.etag {
			return ObjectMeta{}, fmt.Errorf("memstore put %s: etag mismatch: %w", key, ErrPreconditionFailed)
		}
	}

	m.seq++
	etag := fmt.Sprintf("%08x-%016x", sum, m.seq)
	now := m.nowFn().UTC()
	m.objects[key] = memObject{
		data:         bytes.Clone(data),
		etag:         etag,
		contentType:  opts.ContentType,
		lastModified: now,
	}

	return ObjectMeta{
		Key:          key,
		Size:         int64(len(data)),
		ETag:         etag,
		LastModified: now,
	}, nil
}

// PutIfNoneMatch writes key only if it does not currently exist.
func (m *MemStore) PutIfNoneMatch(ctx context.Context, key string, body io.Reader, opts PutOptions) (ObjectMeta, error) {
	opts.IfNoneMatch = true
	opts.IfMatchETag = ""

	return m.Put(ctx, key, body, opts)
}

// PutIfMatch overwrites key only if its current ETag matches etag.
func (m *MemStore) PutIfMatch(ctx context.Context, key string, etag string, body io.Reader, opts PutOptions) (ObjectMeta, error) {
	if strings.TrimSpace(etag) == "" {
		return ObjectMeta{}, fmt.Errorf("memstore put %s: empty if-match etag: %w", key, ErrPreconditionFailed)
	}
	opts.IfNoneMatch = false
	opts.IfMatchETag = etag

	return m.Put(ctx, key, body, opts)
}

// Head returns metadata for key without reading its payload.
func (m *MemStore) Head(ctx context.Context, key string) (ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return ObjectMeta{}, ErrClosed
	}
	obj, ok := m.objects[key]
	if !ok {
		return ObjectMeta{}, fmt.Errorf("memstore head %s: %w", key, ErrNotFound)
	}

	return ObjectMeta{
		Key:          key,
		Size:         int64(len(obj.data)),
		ETag:         obj.etag,
		LastModified: obj.lastModified,
	}, nil
}

// List invokes fn in lexicographical key order for every object matching prefix.
func (m *MemStore) List(ctx context.Context, prefix string, fn func(ObjectMeta) error) error {
	return m.ListAfter(ctx, prefix, "", fn)
}

// ListAfter invokes fn in lexicographical key order for every object matching
// prefix with key > startAfter.
func (m *MemStore) ListAfter(ctx context.Context, prefix, startAfter string, fn func(ObjectMeta) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()

		return ErrClosed
	}
	metas := make([]ObjectMeta, 0, len(m.objects))
	for k, obj := range m.objects {
		if strings.HasPrefix(k, prefix) && (startAfter == "" || k > startAfter) {
			metas = append(metas, ObjectMeta{
				Key:          k,
				Size:         int64(len(obj.data)),
				ETag:         obj.etag,
				LastModified: obj.lastModified,
			})
		}
	}
	m.mu.RUnlock()

	slices.SortFunc(metas, func(a, b ObjectMeta) int {
		return strings.Compare(a.Key, b.Key)
	})

	for _, meta := range metas {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(meta); err != nil {
			return err
		}
	}

	return nil
}

// Delete removes key idempotently (matching S3 DeleteObject 204 semantics).
func (m *MemStore) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	delete(m.objects, key)

	return nil
}

// DeleteBatch removes keys idempotently in one atomic lock acquisition.
func (m *MemStore) DeleteBatch(ctx context.Context, keys []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	for _, key := range keys {
		delete(m.objects, key)
	}

	return nil
}

// Close marks m closed; subsequent operations return ErrClosed.
func (m *MemStore) Close() error {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()

	return nil
}

// BucketName returns a synthetic bucket name for in-memory server-side copy tests.
func (m *MemStore) BucketName() string { return "memstore" }

// FullKey returns key unchanged for in-memory stores.
func (m *MemStore) FullKey(key string) string { return key }

// EndpointURL identifies the in-memory provider.
func (m *MemStore) EndpointURL() string { return "memstore://local" }

// RegionName returns the synthetic region name.
func (m *MemStore) RegionName() string { return "local" }

// CopyObject copies an object server-side within the same MemStore.
func (m *MemStore) CopyObject(ctx context.Context, _, srcFullKey, dstKey string, opts CopyOptions) (ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ObjectMeta{}, ErrClosed
	}
	src, ok := m.objects[srcFullKey]
	if !ok {
		return ObjectMeta{}, fmt.Errorf("memstore copy %s: %w", srcFullKey, ErrNotFound)
	}
	if opts.SourceETag != "" && NormalizeETag(opts.SourceETag) != src.etag {
		return ObjectMeta{}, fmt.Errorf("memstore copy %s: etag mismatch: %w", srcFullKey, ErrPreconditionFailed)
	}
	m.seq++
	now := m.nowFn().UTC()
	ct := src.contentType
	if opts.ContentType != "" {
		ct = opts.ContentType
	}
	m.objects[dstKey] = memObject{
		data:         bytes.Clone(src.data),
		etag:         src.etag,
		contentType:  ct,
		lastModified: now,
	}
	return ObjectMeta{
		Key:          dstKey,
		Size:         int64(len(src.data)),
		ETag:         src.etag,
		LastModified: now,
	}, nil
}

// CreateMultipartUpload starts an in-memory multipart upload for key.
func (m *MemStore) CreateMultipartUpload(ctx context.Context, key string, opts PutOptions) (MultipartUpload, error) {
	if err := ctx.Err(); err != nil {
		return MultipartUpload{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return MultipartUpload{}, ErrClosed
	}
	m.seq++
	uploadID := fmt.Sprintf("mpu-%d", m.seq)
	if m.uploads == nil {
		m.uploads = make(map[string]*memMultipart)
	}
	m.uploads[uploadID] = &memMultipart{
		key:         key,
		contentType: opts.ContentType,
		parts:       make(map[int]memPart),
	}
	return MultipartUpload{
		Key:      key,
		UploadID: uploadID,
	}, nil
}

// UploadPart stores one part of an active in-memory multipart upload.
func (m *MemStore) UploadPart(ctx context.Context, upload MultipartUpload, partNumber int, data []byte) (CompletedPart, error) {
	if err := ctx.Err(); err != nil {
		return CompletedPart{}, err
	}
	if partNumber <= 0 {
		return CompletedPart{}, fmt.Errorf("memstore upload part %s: invalid part number %d", upload.Key, partNumber)
	}
	copied := bytes.Clone(data)
	sum := crc32.Checksum(copied, castagnoliTable)
	etag := fmt.Sprintf("%08x-%d", sum, partNumber)

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return CompletedPart{}, ErrClosed
	}
	u, ok := m.uploads[upload.UploadID]
	if !ok || u.key != upload.Key {
		return CompletedPart{}, fmt.Errorf("memstore upload part %s (%s): %w", upload.Key, upload.UploadID, ErrNotFound)
	}
	u.parts[partNumber] = memPart{data: copied, etag: etag}
	return CompletedPart{
		PartNumber: partNumber,
		ETag:       etag,
	}, nil
}

// CompleteMultipartUpload assembles the uploaded parts in PartNumber order and
// publishes the resulting object atomically.
func (m *MemStore) CompleteMultipartUpload(ctx context.Context, upload MultipartUpload, parts []CompletedPart, opts PutOptions) (ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return ObjectMeta{}, err
	}
	if opts.IfNoneMatch && opts.IfMatchETag != "" {
		return ObjectMeta{}, fmt.Errorf("memstore complete multipart %s: cannot combine IfNoneMatch and IfMatchETag", upload.Key)
	}
	sorted := slices.Clone(parts)
	slices.SortFunc(sorted, func(a, b CompletedPart) int {
		return a.PartNumber - b.PartNumber
	})

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ObjectMeta{}, ErrClosed
	}
	u, ok := m.uploads[upload.UploadID]
	if !ok || u.key != upload.Key {
		return ObjectMeta{}, fmt.Errorf("memstore complete multipart %s (%s): %w", upload.Key, upload.UploadID, ErrNotFound)
	}
	existing, exists := m.objects[upload.Key]
	if opts.IfNoneMatch && exists {
		return ObjectMeta{}, fmt.Errorf("memstore complete multipart %s: already exists: %w", upload.Key, ErrPreconditionFailed)
	}
	if opts.IfMatchETag != "" {
		if !exists || NormalizeETag(opts.IfMatchETag) != existing.etag {
			return ObjectMeta{}, fmt.Errorf("memstore complete multipart %s: etag mismatch: %w", upload.Key, ErrPreconditionFailed)
		}
	}

	var total int
	for _, cp := range sorted {
		p, exists := u.parts[cp.PartNumber]
		if !exists {
			return ObjectMeta{}, fmt.Errorf("memstore complete multipart %s: missing part %d: %w", upload.Key, cp.PartNumber, ErrNotFound)
		}
		if cp.ETag != "" && NormalizeETag(cp.ETag) != p.etag {
			return ObjectMeta{}, fmt.Errorf("memstore complete multipart %s: part %d etag mismatch", upload.Key, cp.PartNumber)
		}
		total += len(p.data)
	}
	assembled := make([]byte, 0, total)
	for _, cp := range sorted {
		assembled = append(assembled, u.parts[cp.PartNumber].data...)
	}
	delete(m.uploads, upload.UploadID)

	m.seq++
	sum := crc32.Checksum(assembled, castagnoliTable)
	etag := fmt.Sprintf("%08x-%d-%d", sum, len(sorted), m.seq)
	now := m.nowFn().UTC()
	ct := u.contentType
	if opts.ContentType != "" {
		ct = opts.ContentType
	}
	m.objects[upload.Key] = memObject{
		data:         assembled,
		etag:         etag,
		contentType:  ct,
		lastModified: now,
	}
	return ObjectMeta{
		Key:          upload.Key,
		Size:         int64(len(assembled)),
		ETag:         etag,
		LastModified: now,
	}, nil
}

// AbortMultipartUpload discards an in-memory multipart upload and records its ID.
func (m *MemStore) AbortMultipartUpload(ctx context.Context, upload MultipartUpload) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	if _, ok := m.uploads[upload.UploadID]; ok {
		delete(m.uploads, upload.UploadID)
		m.aborted = append(m.aborted, upload.UploadID)
	}
	return nil
}

// ActiveMultipartUploads returns the UploadIDs of all uncommitted multipart uploads.
func (m *MemStore) ActiveMultipartUploads() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.uploads))
	for id := range m.uploads {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

// AbortedMultipartUploads returns the UploadIDs aborted via AbortMultipartUpload.
func (m *MemStore) AbortedMultipartUploads() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.Clone(m.aborted)
}
