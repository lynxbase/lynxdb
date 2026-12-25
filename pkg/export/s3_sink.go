package export

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	initialSmallFillCap  = 64 << 10 // 64 KiB lazy fill buffer for small partitions
	promoteToPoolBytes   = 4 << 20  // switch active fill buffer to pooled PartSize at 4 MiB
	defaultRetryAttempts = 5
	defaultBaseBackoff   = 25 * time.Millisecond
	defaultMaxBackoff    = 2 * time.Second
)

// S3SinkOptions configures an S3MultipartSink.
type S3SinkOptions struct {
	Store               objstore.Store
	Prefix              string // object key prefix (or exact key when SingleObject is true)
	SingleObject        bool
	PartSize            int64 // default 16 MiB
	MaxInFlightPerShard int   // default 4
	MaxGlobalInFlight   int   // default 32 (512 MiB ceiling at 16 MiB/part)
	Budget              *mem.Budget
	ContentType         string
	ForceMultipart      bool // always use multipart upload even when shard size <= PartSize
	RetryAttempts       int  // per-part retry attempts on transient 503/429/5xx errors
	BaseBackoff         time.Duration
	MaxBackoff          time.Duration
	AbortTimeout        time.Duration // detached cleanup context timeout (default 10s)
}

// S3MultipartSink streams export shards directly to S3 Multipart Upload over
// pooled PartSize buffers strictly bounded by globalSem and pkg/mem.Budget,
// with guaranteed AbortMultipartUpload cleanup on error or cancellation.
type S3MultipartSink struct {
	store               objstore.Store
	uploader            objstore.MultipartUploader
	prefix              string
	singleObject        bool
	partSize            int64
	maxInFlightPerShard int
	globalSem           chan struct{}
	budget              *mem.Budget
	contentType         string
	forceMultipart      bool
	retryAttempts       int
	baseBackoff         time.Duration
	maxBackoff          time.Duration
	abortTimeout        time.Duration

	bufPool sync.Pool

	mu     sync.Mutex
	active map[*s3MultipartPipeWriter]struct{}
}

// NewS3MultipartSink constructs an S3MultipartSink backed by opts.Store.
func NewS3MultipartSink(opts S3SinkOptions) (*S3MultipartSink, error) {
	if opts.Store == nil {
		return nil, fmt.Errorf("%w: s3 export sink requires non-nil Store", ErrInvalidSpec)
	}
	mp, ok := objstore.LookupMultipartUploader(opts.Store)
	if !ok {
		return nil, fmt.Errorf("%w: store %T does not implement objstore.MultipartUploader", ErrInvalidSpec, opts.Store)
	}
	partSize := opts.PartSize
	if partSize <= 0 {
		partSize = DefaultPartSize
	}
	maxPerShard := opts.MaxInFlightPerShard
	if maxPerShard <= 0 {
		maxPerShard = DefaultMaxInFlightPerShard
	}
	maxGlobal := opts.MaxGlobalInFlight
	if maxGlobal <= 0 {
		maxGlobal = DefaultMaxGlobalInFlight
	}
	if opts.Budget != nil && opts.Budget.Limit() > 0 {
		// Keep in-flight upload buffers inside half of the active memory budget
		// so parquet-go page buffers, active fill buffers, and scan batches fit
		// without tripping Budget.Reserve.
		budgetParts := int((opts.Budget.Limit() / 2) / partSize)
		if budgetParts < 1 {
			budgetParts = 1
		}
		if budgetParts < maxGlobal {
			maxGlobal = budgetParts
		}
		if maxPerShard > maxGlobal {
			maxPerShard = maxGlobal
		}
	}
	retryAttempts := opts.RetryAttempts
	if retryAttempts <= 0 {
		retryAttempts = defaultRetryAttempts
	}
	baseBackoff := opts.BaseBackoff
	if baseBackoff <= 0 {
		baseBackoff = defaultBaseBackoff
	}
	maxBackoff := opts.MaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = defaultMaxBackoff
	}
	abortTimeout := opts.AbortTimeout
	if abortTimeout <= 0 {
		abortTimeout = DefaultAbortTimeout
	}
	prefix := strings.TrimLeft(opts.Prefix, "/")
	if !opts.SingleObject && prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	ct := opts.ContentType
	if ct == "" {
		ct = "application/vnd.apache.parquet"
	}

	s := &S3MultipartSink{
		store:               opts.Store,
		uploader:            mp,
		prefix:              prefix,
		singleObject:        opts.SingleObject,
		partSize:            partSize,
		maxInFlightPerShard: maxPerShard,
		globalSem:           make(chan struct{}, maxGlobal),
		budget:              opts.Budget,
		contentType:         ct,
		forceMultipart:      opts.ForceMultipart,
		retryAttempts:       retryAttempts,
		baseBackoff:         baseBackoff,
		maxBackoff:          maxBackoff,
		abortTimeout:        abortTimeout,
		active:              make(map[*s3MultipartPipeWriter]struct{}),
	}
	s.bufPool = sync.Pool{
		New: func() any {
			b := make([]byte, partSize)
			return &b
		},
	}
	return s, nil
}

// PartSize returns the configured multipart chunk size in bytes.
func (s *S3MultipartSink) PartSize() int64 { return s.partSize }

// MaxGlobalInFlight returns the effective global in-flight part concurrency.
func (s *S3MultipartSink) MaxGlobalInFlight() int { return cap(s.globalSem) }

func (s *S3MultipartSink) objectKey(relPath string) string {
	if s.singleObject {
		return s.prefix
	}
	return s.prefix + strings.TrimLeft(relPath, "/")
}

// OpenPart opens a streaming multipart pipe writer for relPath.
func (s *S3MultipartSink) OpenPart(ctx context.Context, relPath string) (PartWriter, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	budget := s.budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	uploadCtx, cancel := context.WithCancel(ctx)
	w := &s3MultipartPipeWriter{
		sink:      s,
		key:       s.objectKey(relPath),
		budget:    budget,
		uploadCtx: uploadCtx,
		cancel:    cancel,
		shardSem:  make(chan struct{}, s.maxInFlightPerShard),
	}
	if s.forceMultipart {
		up, err := s.createUploadWithRetry(uploadCtx, w.key)
		if err != nil {
			cancel()
			return nil, err
		}
		w.upload = up
		w.initiated = true
	}
	s.mu.Lock()
	s.active[w] = struct{}{}
	s.mu.Unlock()
	return w, nil
}

// WriteManifest writes relPath (typically _SUCCESS) as a JSON object under the sink prefix.
func (s *S3MultipartSink) WriteManifest(ctx context.Context, relPath string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.singleObject {
		return nil
	}
	key := s.objectKey(relPath)
	_, err := s.store.Put(ctx, key, bytes.NewReader(data), objstore.PutOptions{
		ContentType:   "application/json",
		ContentLength: int64(len(data)),
	})
	return err
}

// AbortAll aborts every uncommitted multipart writer opened on this sink.
func (s *S3MultipartSink) AbortAll(ctx context.Context) error {
	s.mu.Lock()
	writers := make([]*s3MultipartPipeWriter, 0, len(s.active))
	for w := range s.active {
		writers = append(writers, w)
	}
	s.mu.Unlock()

	var firstErr error
	for _, w := range writers {
		if err := w.Abort(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (s *S3MultipartSink) unregister(w *s3MultipartPipeWriter) {
	s.mu.Lock()
	delete(s.active, w)
	s.mu.Unlock()
}

func (s *S3MultipartSink) getPartBuf() *[]byte {
	bp := s.bufPool.Get().(*[]byte)
	if int64(cap(*bp)) < s.partSize {
		b := make([]byte, s.partSize)
		bp = &b
	}
	*bp = (*bp)[:s.partSize]
	return bp
}

func (s *S3MultipartSink) putPartBuf(bp *[]byte) {
	if bp == nil {
		return
	}
	if int64(cap(*bp)) == s.partSize {
		*bp = (*bp)[:s.partSize]
		s.bufPool.Put(bp)
	}
}

func (s *S3MultipartSink) createUploadWithRetry(ctx context.Context, key string) (objstore.MultipartUpload, error) {
	var lastErr error
	for attempt := range s.retryAttempts {
		up, err := s.uploader.CreateMultipartUpload(ctx, key, objstore.PutOptions{
			ContentType: s.contentType,
		})
		if err == nil {
			return up, nil
		}
		lastErr = err
		if !isRetryableUploadErr(err) || attempt+1 >= s.retryAttempts {
			return objstore.MultipartUpload{}, err
		}
		if err := sleepBackoff(ctx, s.baseBackoff, s.maxBackoff, attempt); err != nil {
			return objstore.MultipartUpload{}, err
		}
	}
	return objstore.MultipartUpload{}, lastErr
}

func (s *S3MultipartSink) uploadPartWithRetry(ctx context.Context, up objstore.MultipartUpload, partNum int, data []byte) (objstore.CompletedPart, error) {
	var lastErr error
	for attempt := range s.retryAttempts {
		cp, err := s.uploader.UploadPart(ctx, up, partNum, data)
		if err == nil {
			return cp, nil
		}
		lastErr = err
		if !isRetryableUploadErr(err) || attempt+1 >= s.retryAttempts {
			return objstore.CompletedPart{}, err
		}
		if err := sleepBackoff(ctx, s.baseBackoff, s.maxBackoff, attempt); err != nil {
			return objstore.CompletedPart{}, err
		}
	}
	return objstore.CompletedPart{}, lastErr
}

func isRetryableUploadErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, objstore.ErrAccessDenied) ||
		errors.Is(err, objstore.ErrPreconditionFailed) || errors.Is(err, objstore.ErrClosed) {
		return false
	}
	return errors.Is(err, objstore.ErrThrottled) || objstore.IsUnavailable(err)
}

func sleepBackoff(ctx context.Context, base, maxDur time.Duration, attempt int) error {
	shift := min(attempt, 10)
	dur := base << shift
	if dur > maxDur {
		dur = maxDur
	}
	// Full jitter in [dur/2, dur].
	half := dur / 2
	if half > 0 {
		dur = half + time.Duration(rand.Int64N(int64(half)+1))
	}
	timer := time.NewTimer(dur)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type s3MultipartPipeWriter struct {
	sink      *S3MultipartSink
	key       string
	budget    *mem.Budget
	uploadCtx context.Context
	cancel    context.CancelFunc
	shardSem  chan struct{}

	// Active fill buffer state (owned by single writer goroutine).
	fillBuf    []byte  // active buffer; may alias *fillPooled
	fillPooled *[]byte // non-nil when fillBuf is backed by sink.bufPool
	fillHeld   int64   // bytes currently reserved in budget for fillBuf
	totalBytes int64
	partNum    int
	initiated  bool
	upload     objstore.MultipartUpload

	// Async in-flight part uploads.
	wg        sync.WaitGroup
	partsMu   sync.Mutex
	parts     []objstore.CompletedPart
	errOnce   sync.Once
	firstErr  error
	failed    atomic.Bool
	abortOnce sync.Once
	abortErr  error
	done      bool
}

func (w *s3MultipartPipeWriter) setErr(err error) {
	if err == nil {
		return
	}
	w.errOnce.Do(func() {
		w.firstErr = err
		w.failed.Store(true)
		w.cancel()
	})
}

func (w *s3MultipartPipeWriter) Write(p []byte) (int, error) {
	if w.done {
		return 0, io.ErrClosedPipe
	}
	if w.failed.Load() {
		return 0, w.budget.Check(w.firstErr)
	}
	if err := w.uploadCtx.Err(); err != nil {
		w.setErr(err)
		return 0, w.budget.Check(err)
	}

	written := 0
	partSize := int(w.sink.partSize)
	for len(p) > 0 {
		if err := w.ensureFillBuf(len(p)); err != nil {
			w.setErr(err)
			return written, w.budget.Check(err)
		}
		space := partSize - len(w.fillBuf)
		take := min(len(p), space)
		w.fillBuf = append(w.fillBuf, p[:take]...)
		p = p[take:]
		written += take
		w.totalBytes += int64(take)

		if len(w.fillBuf) >= partSize {
			if err := w.flushActivePart(); err != nil {
				w.setErr(err)
				return written, w.budget.Check(err)
			}
		}
	}
	return written, nil
}

func (w *s3MultipartPipeWriter) ensureFillBuf(incoming int) error {
	partSize := int(w.sink.partSize)
	needed := len(w.fillBuf) + incoming
	if cap(w.fillBuf) >= min(needed, partSize) {
		return nil
	}
	// If we already initiated multipart or need >= promoteToPoolBytes, grab a
	// pooled PartSize buffer directly for zero-copy handoff to UploadPart.
	if w.initiated || needed >= promoteToPoolBytes || needed >= partSize {
		targetCap := int64(partSize)
		if delta := targetCap - w.fillHeld; delta > 0 && w.budget != nil {
			if err := w.budget.Reserve(delta, "export.s3_part"); err != nil {
				return err
			}
			w.fillHeld += delta
		}
		bp := w.sink.getPartBuf()
		buf := (*bp)[:0]
		if len(w.fillBuf) > 0 {
			buf = append(buf, w.fillBuf...)
		}
		w.fillBuf = buf
		w.fillPooled = bp
		return nil
	}
	// Lazy small growth for small partitions (64 KiB -> 256 KiB -> 1 MiB -> 4 MiB).
	newCap := cap(w.fillBuf) * 4
	if newCap < initialSmallFillCap {
		newCap = initialSmallFillCap
	}
	for newCap < needed && newCap < promoteToPoolBytes {
		newCap *= 4
	}
	if newCap > partSize {
		newCap = partSize
	}
	if delta := int64(newCap) - w.fillHeld; delta > 0 && w.budget != nil {
		if err := w.budget.Reserve(delta, "export.s3_part"); err != nil {
			return err
		}
		w.fillHeld += delta
	}
	buf := make([]byte, len(w.fillBuf), newCap)
	copy(buf, w.fillBuf)
	w.fillBuf = buf
	return nil
}

func (w *s3MultipartPipeWriter) releaseFillBuf() {
	if w.fillPooled != nil {
		w.sink.putPartBuf(w.fillPooled)
		w.fillPooled = nil
	}
	w.fillBuf = nil
	if w.fillHeld > 0 && w.budget != nil {
		w.budget.Release(w.fillHeld)
	}
	w.fillHeld = 0
}

func (w *s3MultipartPipeWriter) flushActivePart() error {
	if len(w.fillBuf) == 0 {
		return nil
	}
	if !w.initiated {
		up, err := w.sink.createUploadWithRetry(w.uploadCtx, w.key)
		if err != nil {
			return err
		}
		w.upload = up
		w.initiated = true
	}

	// Acquire per-shard and global upload semaphores BEFORE spawning the
	// upload goroutine so backpressure naturally slows down Zstd encoding and
	// exec.Each workers when S3 bandwidth is saturated.
	select {
	case w.shardSem <- struct{}{}:
	case <-w.uploadCtx.Done():
		return w.uploadCtx.Err()
	}
	select {
	case w.sink.globalSem <- struct{}{}:
	case <-w.uploadCtx.Done():
		<-w.shardSem
		return w.uploadCtx.Err()
	}

	// Hand off buffer ownership + budget reservation zero-copy to upload goroutine.
	data := w.fillBuf
	pooled := w.fillPooled
	held := w.fillHeld
	w.fillBuf = nil
	w.fillPooled = nil
	w.fillHeld = 0

	w.partNum++
	pnum := w.partNum
	up := w.upload

	w.wg.Add(1)
	go func() {
		defer func() {
			if pooled != nil {
				w.sink.putPartBuf(pooled)
			}
			if held > 0 && w.budget != nil {
				w.budget.Release(held)
			}
			<-w.sink.globalSem
			<-w.shardSem
			w.wg.Done()
		}()
		if w.uploadCtx.Err() != nil {
			return
		}
		cp, err := w.sink.uploadPartWithRetry(w.uploadCtx, up, pnum, data)
		if err != nil {
			w.setErr(err)
			return
		}
		w.partsMu.Lock()
		w.parts = append(w.parts, cp)
		w.partsMu.Unlock()
	}()
	return nil
}

func (w *s3MultipartPipeWriter) Commit(ctx context.Context) (CommittedPart, error) {
	if w.done {
		return CommittedPart{}, io.ErrClosedPipe
	}
	w.done = true
	defer w.sink.unregister(w)

	if w.failed.Load() {
		w.releaseFillBuf()
		w.wg.Wait()
		_ = w.abortUpload(ctx)
		w.cancel()
		return CommittedPart{}, w.budget.Check(w.firstErr)
	}
	if err := ctx.Err(); err != nil {
		w.setErr(err)
		w.releaseFillBuf()
		w.wg.Wait()
		_ = w.abortUpload(ctx)
		w.cancel()
		return CommittedPart{}, w.budget.Check(err)
	}

	// Single-shot PUT fast path for small shards (< PartSize) when multipart
	// was not forced or yet initiated: 1 S3 API call instead of 3.
	if !w.initiated {
		payload := w.fillBuf
		meta, err := w.sink.store.Put(ctx, w.key, bytes.NewReader(payload), objstore.PutOptions{
			ContentType:   w.sink.contentType,
			ContentLength: int64(len(payload)),
		})
		w.releaseFillBuf()
		w.cancel()
		if err != nil {
			return CommittedPart{}, w.budget.Check(err)
		}
		return CommittedPart{
			Path:  w.key,
			Bytes: w.totalBytes,
			ETag:  meta.ETag,
		}, nil
	}

	// Flush final tail part if any bytes remain buffered.
	if len(w.fillBuf) > 0 {
		if err := w.flushActivePart(); err != nil {
			w.setErr(err)
			w.releaseFillBuf()
			w.wg.Wait()
			_ = w.abortUpload(ctx)
			w.cancel()
			return CommittedPart{}, w.budget.Check(err)
		}
	}

	w.wg.Wait()
	if w.failed.Load() {
		_ = w.abortUpload(ctx)
		w.cancel()
		return CommittedPart{}, w.budget.Check(w.firstErr)
	}

	w.partsMu.Lock()
	parts := slices.Clone(w.parts)
	w.partsMu.Unlock()
	slices.SortFunc(parts, func(a, b objstore.CompletedPart) int {
		return a.PartNumber - b.PartNumber
	})

	meta, err := w.sink.uploader.CompleteMultipartUpload(ctx, w.upload, parts, objstore.PutOptions{
		ContentType: w.sink.contentType,
	})
	w.cancel()
	if err != nil {
		_ = w.abortUpload(ctx)
		return CommittedPart{}, w.budget.Check(err)
	}
	return CommittedPart{
		Path:  w.key,
		Bytes: w.totalBytes,
		ETag:  meta.ETag,
	}, nil
}

func (w *s3MultipartPipeWriter) Abort(ctx context.Context) error {
	w.done = true
	w.cancel()
	w.wg.Wait()
	w.releaseFillBuf()
	err := w.abortUpload(ctx)
	w.sink.unregister(w)
	return err
}

func (w *s3MultipartPipeWriter) abortUpload(ctx context.Context) error {
	if !w.initiated {
		return nil
	}
	w.abortOnce.Do(func() {
		if ctx == nil {
			ctx = context.Background()
		}
		abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.sink.abortTimeout)
		defer cancel()
		w.abortErr = w.sink.uploader.AbortMultipartUpload(abortCtx, w.upload)
	})
	return w.abortErr
}
