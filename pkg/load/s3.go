package load

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"

	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

const (
	// streamChunkBytes is the 4 MiB read-ahead chunk size for remote compressed
	// or plain text/NDJSON/CSV/JSON/ESBulk streams.
	streamChunkBytes int64 = 4 << 20
	// streamPrefetchSlots bounds concurrent 4 MiB read-ahead GETs per stream.
	streamPrefetchSlots = 3
)

type httpStatusError struct {
	code int
	err  error
}

func (e httpStatusError) Error() string       { return e.err.Error() }
func (e httpStatusError) Unwrap() error       { return e.err }
func (e httpStatusError) HTTPStatusCode() int { return e.code }

// defaultS3ClientFactory constructs a production s3.Client with automatic
// bucket region discovery, credential chain (env/shared/pod/IRSA/IMDSv2), and
// anonymous unsigned request support for public buckets.
func defaultS3ClientFactory(ctx context.Context, bucket, endpoint, region string, anonymous bool) (objstore.Store, error) {
	return s3.New(ctx, s3.Config{
		Bucket:         bucket,
		Endpoint:       endpoint,
		Region:         region,
		Anonymous:      anonymous,
		AllowAnonymous: anonymous,
	})
}

// expandS3 lists objects matching res (prefix before first glob wildcard via
// ListObjectsV2, then glob-matched and sorted in deterministic name order).
func expandS3(ctx context.Context, store objstore.Store, res ResolvedURI) ([]SourceObject, error) {
	if !res.HasGlob {
		// Single concrete object: avoid HEAD so Parquet opens in 1 suffix GET.
		return []SourceObject{{
			URI:    res.Canonical,
			Scheme: SchemeS3,
			Bucket: res.Bucket,
			Key:    res.Key,
			Size:   -1,
		}}, nil
	}

	prefix := staticS3Prefix(res.Key)
	var out []SourceObject
	err := store.List(ctx, prefix, func(om objstore.ObjectMeta) error {
		if strings.HasSuffix(om.Key, "/") && om.Size == 0 {
			return nil
		}
		if matchDoublestar(res.Key, om.Key) {
			out = append(out, SourceObject{
				URI:    "s3://" + res.Bucket + "/" + om.Key,
				Scheme: SchemeS3,
				Bucket: res.Bucket,
				Key:    om.Key,
				Size:   om.Size,
				ETag:   objstore.NormalizeETag(om.ETag),
			})
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", res.Canonical, err)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: S3 glob %q matched 0 objects", ErrNoMatch, res.Canonical)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func staticS3Prefix(keyPattern string) string {
	idx := strings.IndexAny(keyPattern, "*?[")
	if idx < 0 {
		return keyPattern
	}
	return keyPattern[:idx]
}

// s3RangeSource adapts an objstore.Store object to parquet.RangeSource with
// single-GET tail footer opens, If-Match ETag pinning, and IOStats tracking.
type s3RangeSource struct {
	store objstore.Store
	uri   string
	key   string
	stats *objstore.IOStats

	mu   sync.RWMutex
	size int64
	etag string
}

func newS3RangeSource(store objstore.Store, obj SourceObject, stats *objstore.IOStats) *s3RangeSource {
	return &s3RangeSource{
		store: store,
		uri:   obj.URI,
		key:   obj.Key,
		stats: stats,
		size:  obj.Size,
		etag:  obj.ETag,
	}
}

func (s *s3RangeSource) URI() string { return s.uri }

func (s *s3RangeSource) Size() int64 {
	s.mu.RLock()
	v := s.size
	s.mu.RUnlock()
	return v
}

func (s *s3RangeSource) ETag() string {
	s.mu.RLock()
	v := s.etag
	s.mu.RUnlock()
	return v
}

func (s *s3RangeSource) FetchTail(ctx context.Context, maxBytes int64) ([]byte, int64, string, error) {
	ctx = objstore.WithIOStats(ctx, s.stats)
	s.mu.RLock()
	knownSize, knownETag := s.size, s.etag
	s.mu.RUnlock()

	if knownSize > 0 && knownETag != "" {
		n := min(knownSize, maxBytes)
		off := knownSize - n
		buf := make([]byte, n)
		got, err := s.store.GetRange(ctx, s.key, objstore.ByteRange{Offset: off, Length: n}, buf, objstore.GetOptions{
			IfMatchETag: knownETag,
			Class:       objstore.ClassMetadata,
		})
		if err != nil {
			return nil, 0, "", wrapS3Error(s.uri, err)
		}
		return buf[:got], knownSize, knownETag, nil
	}

	tail, meta, err := objstore.GetTail(ctx, s.store, s.key, maxBytes, objstore.GetOptions{
		IfMatchETag: knownETag,
		Class:       objstore.ClassMetadata,
	})
	if err != nil {
		return nil, 0, "", wrapS3Error(s.uri, err)
	}
	s.mu.Lock()
	if meta.Size > 0 {
		s.size = meta.Size
	}
	if meta.ETag != "" {
		s.etag = objstore.NormalizeETag(meta.ETag)
	}
	size, etag := s.size, s.etag
	s.mu.Unlock()
	return tail, size, etag, nil
}

func (s *s3RangeSource) FetchRange(ctx context.Context, off int64, dst []byte) (int, error) {
	ctx = objstore.WithIOStats(ctx, s.stats)
	n, err := s.store.GetRange(ctx, s.key, objstore.ByteRange{
		Offset: off,
		Length: int64(len(dst)),
	}, dst, objstore.GetOptions{
		IfMatchETag: s.ETag(),
		Class:       objstore.ClassColumnar,
	})
	if err != nil {
		return n, wrapS3Error(s.uri, err)
	}
	return n, nil
}

func wrapS3Error(uri string, err error) error {
	if errors.Is(err, objstore.ErrPreconditionFailed) {
		return httpStatusError{
			code: http.StatusPreconditionFailed,
			err:  fmt.Errorf("%w: %s: %v", ErrObjectModified, uri, err),
		}
	}
	var apiErr *s3.APIError
	if errors.As(err, &apiErr) {
		return httpStatusError{code: apiErr.StatusCode, err: err}
	}
	return err
}

// rangeChunkFetcher fetches [off, off+len(dst)) from a remote object.
type rangeChunkFetcher func(ctx context.Context, off int64, dst []byte) (int, error)

// rangeStreamReader streams a remote object sequentially using parallel 4 MiB
// ranged read-ahead chunks so network TTFB never stalls gzip/zstd decompression
// and transient errors retry per-chunk instead of restarting the file.
type rangeStreamReader struct {
	ctx       context.Context
	cancel    context.CancelFunc
	totalSize int64
	chunkSize int64
	fetch     rangeChunkFetcher
	onBytes   func(int64)

	chunks chan streamChunkResult
	cur    []byte
	eof    bool
	err    error
	wg     sync.WaitGroup
}

type streamChunkResult struct {
	data []byte
	err  error
}

func newRangeStreamReader(
	ctx context.Context,
	startOffset int64,
	totalSize int64,
	initial []byte,
	fetch rangeChunkFetcher,
	onBytes func(int64),
) *rangeStreamReader {
	rctx, cancel := context.WithCancel(ctx)
	r := &rangeStreamReader{
		ctx:       rctx,
		cancel:    cancel,
		totalSize: totalSize,
		chunkSize: streamChunkBytes,
		fetch:     fetch,
		onBytes:   onBytes,
		chunks:    make(chan streamChunkResult, streamPrefetchSlots),
		cur:       initial,
	}
	if len(initial) > 0 && onBytes != nil {
		onBytes(int64(len(initial)))
	}
	if startOffset < totalSize {
		r.wg.Add(1)
		go r.runPrefetch(startOffset)
	} else {
		close(r.chunks)
	}
	return r
}

func (r *rangeStreamReader) runPrefetch(startOffset int64) {
	defer r.wg.Done()
	defer close(r.chunks)

	type pendingSlot struct {
		done chan streamChunkResult
	}
	queue := make(chan pendingSlot, streamPrefetchSlots)

	var fetchWG sync.WaitGroup
	fetchWG.Add(1)
	go func() {
		defer fetchWG.Done()
		defer close(queue)
		for off := startOffset; off < r.totalSize && r.ctx.Err() == nil; off += r.chunkSize {
			length := min(r.chunkSize, r.totalSize-off)
			slot := pendingSlot{done: make(chan streamChunkResult, 1)}
			select {
			case queue <- slot:
			case <-r.ctx.Done():
				return
			}
			chunkOff, chunkLen := off, length
			fetchWG.Add(1)
			go func() {
				defer fetchWG.Done()
				buf := make([]byte, chunkLen)
				n, err := r.fetch(r.ctx, chunkOff, buf)
				if err != nil {
					slot.done <- streamChunkResult{err: err}
					return
				}
				slot.done <- streamChunkResult{data: buf[:n]}
			}()
		}
	}()

	for slot := range queue {
		select {
		case res := <-slot.done:
			select {
			case r.chunks <- res:
			case <-r.ctx.Done():
				return
			}
			if res.err != nil {
				r.cancel()
				fetchWG.Wait()
				return
			}
		case <-r.ctx.Done():
			fetchWG.Wait()
			return
		}
	}
	fetchWG.Wait()
}

func (r *rangeStreamReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for len(r.cur) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		if r.eof {
			return 0, io.EOF
		}
		res, ok := <-r.chunks
		if !ok {
			r.eof = true
			return 0, io.EOF
		}
		if res.err != nil {
			r.err = res.err
			return 0, res.err
		}
		r.cur = res.data
		if r.onBytes != nil && len(res.data) > 0 {
			r.onBytes(int64(len(res.data)))
		}
	}
	n := copy(p, r.cur)
	r.cur = r.cur[n:]
	return n, nil
}

func (r *rangeStreamReader) Close() error {
	r.cancel()
	for range r.chunks {
	}
	r.wg.Wait()
	return nil
}

// openS3Stream opens an S3 object as a parallel 4 MiB read-ahead ranged stream
// enforcing If-Match ETag and per-chunk retries.
func openS3Stream(ctx context.Context, store objstore.Store, obj *SourceObject, stats *objstore.IOStats, onBytes func(int64)) (io.ReadCloser, error) {
	ctx = objstore.WithIOStats(ctx, stats)
	var initial []byte
	var startOff int64

	if obj.Size < 0 || obj.ETag == "" {
		// Fetch first 4 MiB or tail to discover size/ETag without HEAD when
		// possible; for streaming text, a small suffix or Head gives exact size.
		meta, err := store.Head(ctx, obj.Key)
		if err != nil {
			return nil, wrapS3Error(obj.URI, err)
		}
		obj.Size = meta.Size
		obj.ETag = objstore.NormalizeETag(meta.ETag)
	}
	if obj.Size == 0 {
		return io.NopCloser(strings.NewReader("")), nil
	}
	etag := obj.ETag
	fetch := func(fctx context.Context, off int64, dst []byte) (int, error) {
		fctx = objstore.WithIOStats(fctx, stats)
		n, err := store.GetRange(fctx, obj.Key, objstore.ByteRange{
			Offset: off,
			Length: int64(len(dst)),
		}, dst, objstore.GetOptions{
			IfMatchETag: etag,
			Class:       objstore.ClassTextBlob,
		})
		if err != nil {
			return n, wrapS3Error(obj.URI, err)
		}
		return n, nil
	}
	return newRangeStreamReader(ctx, startOff, obj.Size, initial, fetch, onBytes), nil
}
