package objstore

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

// Op identifies a Store method invoked through FaultStore.
type Op string

const (
	OpGet               Op = "get"
	OpGetRange          Op = "get_range"
	OpPut               Op = "put"
	OpHead              Op = "head"
	OpList              Op = "list"
	OpDelete            Op = "delete"
	OpCreateMultipart   Op = "create_multipart"
	OpUploadPart        Op = "upload_part"
	OpCompleteMultipart Op = "complete_multipart"
	OpAbortMultipart    Op = "abort_multipart"
)

// FaultAction describes deterministic fault injection for one Store call.
type FaultAction struct {
	Delay       time.Duration // Optional artificial latency before running or failing
	Err         error         // If non-nil, fail the operation immediately with Err
	AfterErr    error         // If non-nil on OpPut, execute inner write first then return AfterErr (lost-success injection)
	CorruptByte bool          // If true on OpGet/OpGetRange, flip the first byte after reading
	ShortBytes  int           // If > 0 on OpGetRange, truncate read to ShortBytes and return ErrShortRead
}

// FaultHook inspects an incoming Store call (0-indexed callSeq for that Op) and
// returns a FaultAction. Returning a zero FaultAction lets the call proceed normally.
type FaultHook func(op Op, key string, callSeq int64) FaultAction

// FaultStore wraps a backing Store (typically MemStore or s3.Client) with
// deterministic latency, error, truncation, and byte-corruption injection plus
// atomic call counters and MetricsProvider telemetry.
type FaultStore struct {
	inner Store

	mu   sync.RWMutex // guards hook
	hook FaultHook

	gets         atomic.Int64
	puts         atomic.Int64
	heads        atomic.Int64
	lists        atomic.Int64
	deletes      atomic.Int64
	mpCreates    atomic.Int64
	mpUploads    atomic.Int64
	mpCompletes  atomic.Int64
	mpAborts     atomic.Int64
	metrics      MetricsRecorder
	alignedPool  mem.AlignedPool
	coalescePool mem.Pool[CoalesceScratch]
}

var (
	_ MetricsProvider   = (*FaultStore)(nil)
	_ holeBytesRecorder = (*FaultStore)(nil)
)

// NewFaultStore wraps inner with fault-injection capabilities.
func NewFaultStore(inner Store) *FaultStore {
	return &FaultStore{inner: inner}
}

// SetHook installs or clears (when hook is nil) the active FaultHook.
func (f *FaultStore) SetHook(hook FaultHook) {
	f.mu.Lock()
	f.hook = hook
	f.mu.Unlock()
}

// Counts returns total calls observed per operation class.
func (f *FaultStore) Counts() (gets, puts, heads, lists, deletes int64) {
	return f.gets.Load(), f.puts.Load(), f.heads.Load(), f.lists.Load(), f.deletes.Load()
}

// MetricsSnapshot returns operational telemetry for f, merging local fault and
// coalescing counters when the wrapped Store already implements MetricsProvider.
func (f *FaultStore) MetricsSnapshot() MetricsSnapshot {
	if mp, ok := f.inner.(MetricsProvider); ok {
		return mp.MetricsSnapshot().Add(f.metrics.Snapshot(0))
	}

	return f.metrics.Snapshot(0)
}

func (f *FaultStore) innerProvidesMetrics() bool {
	_, ok := f.inner.(MetricsProvider)
	return ok
}

func (f *FaultStore) recordCoalescedHoleBytes(class PriorityClass, bytes int64) {
	f.metrics.AddCoalescedHoleBytes(class, bytes)
}

func getStatusFromErr(err error) GetStatus {
	switch {
	case err == nil:
		return GetStatusOK
	case errors.Is(err, ErrNotFound):
		return GetStatus404
	case errors.Is(err, ErrPreconditionFailed):
		return GetStatus412
	default:
		return GetStatusErr
	}
}

func (f *FaultStore) eval(ctx context.Context, op Op, key string, seq int64) (FaultAction, error) {
	f.mu.RLock()
	hook := f.hook
	f.mu.RUnlock()
	if hook == nil {
		return FaultAction{}, nil
	}
	act := hook(op, key, seq)
	if act.Delay > 0 {
		timer := time.NewTimer(act.Delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()

			return FaultAction{}, ctx.Err()
		}
	}
	if act.Err != nil {
		return act, act.Err
	}

	return act, nil
}

// Get delegates whole-object reads to the wrapped Store unless intercepted.
func (f *FaultStore) Get(ctx context.Context, key string, opts GetOptions) ([]byte, ObjectMeta, error) {
	seq := f.gets.Add(1) - 1
	innerMetrics := f.innerProvidesMetrics()
	start := time.Now()
	if !innerMetrics {
		f.metrics.BeginOp(StoreOpGetRange)
	}

	act, err := f.eval(ctx, OpGet, key, seq)
	if err != nil {
		waitNS := time.Since(start).Nanoseconds()
		if innerMetrics {
			f.metrics.BeginOp(StoreOpGetRange)
		}
		f.metrics.EndOp(StoreOpGetRange, SizeClassLE256K, waitNS)
		f.metrics.RecordGet(opts.Class, getStatusFromErr(err), 0)
		IOStatsFrom(ctx).AddWaitNS(waitNS)

		return nil, ObjectMeta{}, err
	}

	data, meta, err := GetObject(ctx, f.inner, key, opts)
	if err != nil {
		if !innerMetrics {
			f.metrics.EndOp(StoreOpGetRange, SizeClassLE256K, time.Since(start).Nanoseconds())
			f.metrics.RecordGet(opts.Class, getStatusFromErr(err), 0)
		}

		return nil, ObjectMeta{}, err
	}
	if act.CorruptByte && len(data) > 0 {
		data[0] ^= 0xff
	}
	if !innerMetrics {
		f.metrics.EndOp(StoreOpGetRange, SizeClassForBytes(int64(len(data))), time.Since(start).Nanoseconds())
		f.metrics.RecordGet(opts.Class, GetStatusOK, int64(len(data)))
	}

	return data, meta, nil
}

// GetTail delegates suffix-range tail reads through FaultStore's fault hooks.
func (f *FaultStore) GetTail(ctx context.Context, key string, maxBytes int64, opts GetOptions) ([]byte, ObjectMeta, error) {
	seq := f.gets.Add(1) - 1
	innerMetrics := f.innerProvidesMetrics()
	start := time.Now()
	if !innerMetrics {
		f.metrics.BeginOp(StoreOpGetRange)
	}

	act, err := f.eval(ctx, OpGetRange, key, seq)
	if err != nil {
		waitNS := time.Since(start).Nanoseconds()
		if innerMetrics {
			f.metrics.BeginOp(StoreOpGetRange)
		}
		f.metrics.EndOp(StoreOpGetRange, SizeClassForBytes(maxBytes), waitNS)
		f.metrics.RecordGet(opts.Class, getStatusFromErr(err), 0)
		IOStatsFrom(ctx).AddWaitNS(waitNS)

		return nil, ObjectMeta{}, err
	}

	data, meta, err := GetTail(ctx, f.inner, key, maxBytes, opts)
	if err != nil {
		if !innerMetrics {
			f.metrics.EndOp(StoreOpGetRange, SizeClassForBytes(maxBytes), time.Since(start).Nanoseconds())
			f.metrics.RecordGet(opts.Class, getStatusFromErr(err), 0)
		}

		return nil, ObjectMeta{}, err
	}
	if act.CorruptByte && len(data) > 0 {
		data[0] ^= 0xff
	}
	if !innerMetrics {
		f.metrics.EndOp(StoreOpGetRange, SizeClassForBytes(int64(len(data))), time.Since(start).Nanoseconds())
		f.metrics.RecordGet(opts.Class, GetStatusOK, int64(len(data)))
	}

	return data, meta, nil
}

// GetRange delegates to the wrapped Store unless intercepted by the active FaultHook.
func (f *FaultStore) GetRange(ctx context.Context, key string, r ByteRange, dst []byte, opts GetOptions) (int, error) {
	seq := f.gets.Add(1) - 1
	innerMetrics := f.innerProvidesMetrics()
	start := time.Now()
	if !innerMetrics {
		f.metrics.BeginOp(StoreOpGetRange)
	}

	act, err := f.eval(ctx, OpGetRange, key, seq)
	if err != nil {
		waitNS := time.Since(start).Nanoseconds()
		if innerMetrics {
			f.metrics.BeginOp(StoreOpGetRange)
		}
		f.metrics.EndOp(StoreOpGetRange, SizeClassForBytes(r.Length), waitNS)
		f.metrics.RecordGet(opts.Class, getStatusFromErr(err), 0)
		IOStatsFrom(ctx).AddWaitNS(waitNS)

		return 0, err
	}

	n, err := f.inner.GetRange(ctx, key, r, dst, opts)
	if err != nil {
		if !innerMetrics {
			f.metrics.EndOp(StoreOpGetRange, SizeClassForBytes(r.Length), time.Since(start).Nanoseconds())
			f.metrics.RecordGet(opts.Class, getStatusFromErr(err), 0)
		}

		return n, err
	}
	if act.ShortBytes > 0 && act.ShortBytes < n {
		clear(dst[act.ShortBytes:n])
		if !innerMetrics {
			f.metrics.EndOp(StoreOpGetRange, SizeClassForBytes(r.Length), time.Since(start).Nanoseconds())
			f.metrics.RecordGet(opts.Class, GetStatusErr, 0)
		}

		return act.ShortBytes, ErrShortRead
	}
	if act.CorruptByte && n > 0 {
		dst[0] ^= 0xff
	}
	if !innerMetrics {
		f.metrics.EndOp(StoreOpGetRange, SizeClassForBytes(r.Length), time.Since(start).Nanoseconds())
		f.metrics.RecordGet(opts.Class, GetStatusOK, int64(n))
	}

	return n, nil
}

// GetRangesCoalesced runs coalesced range reads against f so per-GET hooks apply.
func (f *FaultStore) GetRangesCoalesced(
	ctx context.Context,
	key string,
	ranges []ByteRange,
	opts GetOptions,
	onRange func(idx int, data []byte) error,
) error {
	return executeCoalescedRanges(ctx, f, &f.alignedPool, &f.coalescePool, key, ranges, opts, DefaultCoalescePolicy(opts.Class), 16, onRange)
}

// Put delegates to the wrapped Store unless intercepted by the active FaultHook.
func (f *FaultStore) Put(ctx context.Context, key string, body io.Reader, opts PutOptions) (ObjectMeta, error) {
	seq := f.puts.Add(1) - 1
	innerMetrics := f.innerProvidesMetrics()
	start := time.Now()
	if !innerMetrics {
		f.metrics.BeginOp(StoreOpPut)
	}
	act, err := f.eval(ctx, OpPut, key, seq)
	if err != nil {
		if innerMetrics {
			f.metrics.BeginOp(StoreOpPut)
		}
		f.metrics.EndOp(StoreOpPut, SizeClassForBytes(opts.ContentLength), time.Since(start).Nanoseconds())

		return ObjectMeta{}, err
	}
	meta, err := f.inner.Put(ctx, key, body, opts)
	if !innerMetrics {
		sz := meta.Size
		if sz <= 0 {
			sz = opts.ContentLength
		}
		f.metrics.EndOp(StoreOpPut, SizeClassForBytes(sz), time.Since(start).Nanoseconds())
	}
	if err == nil && act.AfterErr != nil {
		return ObjectMeta{}, act.AfterErr
	}

	return meta, err
}

// PutIfNoneMatch delegates conditional creation to the wrapped Store.
func (f *FaultStore) PutIfNoneMatch(ctx context.Context, key string, body io.Reader, opts PutOptions) (ObjectMeta, error) {
	seq := f.puts.Add(1) - 1
	innerMetrics := f.innerProvidesMetrics()
	start := time.Now()
	if !innerMetrics {
		f.metrics.BeginOp(StoreOpPut)
	}
	act, err := f.eval(ctx, OpPut, key, seq)
	if err != nil {
		if innerMetrics {
			f.metrics.BeginOp(StoreOpPut)
		}
		f.metrics.EndOp(StoreOpPut, SizeClassForBytes(opts.ContentLength), time.Since(start).Nanoseconds())

		return ObjectMeta{}, err
	}
	meta, err := f.inner.PutIfNoneMatch(ctx, key, body, opts)
	if !innerMetrics {
		sz := meta.Size
		if sz <= 0 {
			sz = opts.ContentLength
		}
		f.metrics.EndOp(StoreOpPut, SizeClassForBytes(sz), time.Since(start).Nanoseconds())
	}
	if err == nil && act.AfterErr != nil {
		return ObjectMeta{}, act.AfterErr
	}

	return meta, err
}

// PutIfMatch delegates conditional CAS update to the wrapped Store.
func (f *FaultStore) PutIfMatch(ctx context.Context, key string, etag string, body io.Reader, opts PutOptions) (ObjectMeta, error) {
	seq := f.puts.Add(1) - 1
	innerMetrics := f.innerProvidesMetrics()
	start := time.Now()
	if !innerMetrics {
		f.metrics.BeginOp(StoreOpPut)
	}
	act, err := f.eval(ctx, OpPut, key, seq)
	if err != nil {
		if innerMetrics {
			f.metrics.BeginOp(StoreOpPut)
		}
		f.metrics.EndOp(StoreOpPut, SizeClassForBytes(opts.ContentLength), time.Since(start).Nanoseconds())

		return ObjectMeta{}, err
	}
	meta, err := f.inner.PutIfMatch(ctx, key, etag, body, opts)
	if !innerMetrics {
		sz := meta.Size
		if sz <= 0 {
			sz = opts.ContentLength
		}
		f.metrics.EndOp(StoreOpPut, SizeClassForBytes(sz), time.Since(start).Nanoseconds())
	}
	if err == nil && act.AfterErr != nil {
		return ObjectMeta{}, act.AfterErr
	}

	return meta, err
}

// Head delegates metadata lookup to the wrapped Store.
func (f *FaultStore) Head(ctx context.Context, key string) (ObjectMeta, error) {
	seq := f.heads.Add(1) - 1
	innerMetrics := f.innerProvidesMetrics()
	start := time.Now()
	if !innerMetrics {
		f.metrics.BeginOp(StoreOpHead)
	}
	if _, err := f.eval(ctx, OpHead, key, seq); err != nil {
		if innerMetrics {
			f.metrics.BeginOp(StoreOpHead)
		}
		f.metrics.EndOp(StoreOpHead, SizeClassLE256K, time.Since(start).Nanoseconds())

		return ObjectMeta{}, err
	}
	meta, err := f.inner.Head(ctx, key)
	if !innerMetrics {
		f.metrics.EndOp(StoreOpHead, SizeClassLE256K, time.Since(start).Nanoseconds())
	}

	return meta, err
}

// List delegates prefix listing to the wrapped Store.
func (f *FaultStore) List(ctx context.Context, prefix string, fn func(ObjectMeta) error) error {
	seq := f.lists.Add(1) - 1
	innerMetrics := f.innerProvidesMetrics()
	start := time.Now()
	if !innerMetrics {
		f.metrics.BeginOp(StoreOpList)
	}
	if _, err := f.eval(ctx, OpList, prefix, seq); err != nil {
		if innerMetrics {
			f.metrics.BeginOp(StoreOpList)
		}
		f.metrics.EndOp(StoreOpList, SizeClassLE256K, time.Since(start).Nanoseconds())

		return err
	}
	err := f.inner.List(ctx, prefix, fn)
	if !innerMetrics {
		f.metrics.EndOp(StoreOpList, SizeClassLE256K, time.Since(start).Nanoseconds())
	}

	return err
}

// ListAfter delegates StartAfter prefix listing to the wrapped Store.
func (f *FaultStore) ListAfter(ctx context.Context, prefix, startAfter string, fn func(ObjectMeta) error) error {
	seq := f.lists.Add(1) - 1
	innerMetrics := f.innerProvidesMetrics()
	start := time.Now()
	if !innerMetrics {
		f.metrics.BeginOp(StoreOpList)
	}
	if _, err := f.eval(ctx, OpList, prefix, seq); err != nil {
		if innerMetrics {
			f.metrics.BeginOp(StoreOpList)
		}
		f.metrics.EndOp(StoreOpList, SizeClassLE256K, time.Since(start).Nanoseconds())

		return err
	}
	err := ListAfter(ctx, f.inner, prefix, startAfter, fn)
	if !innerMetrics {
		f.metrics.EndOp(StoreOpList, SizeClassLE256K, time.Since(start).Nanoseconds())
	}

	return err
}

// Delete delegates object deletion to the wrapped Store.
func (f *FaultStore) Delete(ctx context.Context, key string) error {
	seq := f.deletes.Add(1) - 1
	innerMetrics := f.innerProvidesMetrics()
	start := time.Now()
	if !innerMetrics {
		f.metrics.BeginOp(StoreOpDelete)
	}
	if _, err := f.eval(ctx, OpDelete, key, seq); err != nil {
		if innerMetrics {
			f.metrics.BeginOp(StoreOpDelete)
		}
		f.metrics.EndOp(StoreOpDelete, SizeClassLE256K, time.Since(start).Nanoseconds())

		return err
	}
	err := f.inner.Delete(ctx, key)
	if !innerMetrics {
		f.metrics.EndOp(StoreOpDelete, SizeClassLE256K, time.Since(start).Nanoseconds())
	}

	return err
}

// DeleteBatch delegates batched deletion to the wrapped Store.
func (f *FaultStore) DeleteBatch(ctx context.Context, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	seq := f.deletes.Add(1) - 1
	innerMetrics := f.innerProvidesMetrics()
	start := time.Now()
	if !innerMetrics {
		f.metrics.BeginOp(StoreOpDelete)
	}
	if _, err := f.eval(ctx, OpDelete, keys[0], seq); err != nil {
		if innerMetrics {
			f.metrics.BeginOp(StoreOpDelete)
		}
		f.metrics.EndOp(StoreOpDelete, SizeClassLE256K, time.Since(start).Nanoseconds())

		return err
	}
	err := DeleteBatch(ctx, f.inner, keys)
	if !innerMetrics {
		f.metrics.EndOp(StoreOpDelete, SizeClassLE256K, time.Since(start).Nanoseconds())
	}

	return err
}

// Close closes the wrapped Store.
func (f *FaultStore) Close() error {
	return f.inner.Close()
}

// CreateMultipartUpload delegates multipart creation through the fault hook.
func (f *FaultStore) CreateMultipartUpload(ctx context.Context, key string, opts PutOptions) (MultipartUpload, error) {
	mp, ok := LookupMultipartUploader(f.inner)
	if !ok {
		return MultipartUpload{}, errors.New("objstore: multipart upload unsupported")
	}
	seq := f.mpCreates.Add(1) - 1
	if _, err := f.eval(ctx, OpCreateMultipart, key, seq); err != nil {
		return MultipartUpload{}, err
	}
	return mp.CreateMultipartUpload(ctx, key, opts)
}

// UploadPart delegates multipart part upload through the fault hook.
func (f *FaultStore) UploadPart(ctx context.Context, upload MultipartUpload, partNumber int, data []byte) (CompletedPart, error) {
	mp, ok := LookupMultipartUploader(f.inner)
	if !ok {
		return CompletedPart{}, errors.New("objstore: multipart upload unsupported")
	}
	seq := f.mpUploads.Add(1) - 1
	act, err := f.eval(ctx, OpUploadPart, upload.Key, seq)
	if err != nil {
		return CompletedPart{}, err
	}
	part, err := mp.UploadPart(ctx, upload, partNumber, data)
	if err != nil {
		return CompletedPart{}, err
	}
	if act.AfterErr != nil {
		return CompletedPart{}, act.AfterErr
	}
	return part, nil
}

// CompleteMultipartUpload delegates multipart completion through the fault hook.
func (f *FaultStore) CompleteMultipartUpload(ctx context.Context, upload MultipartUpload, parts []CompletedPart, opts PutOptions) (ObjectMeta, error) {
	mp, ok := LookupMultipartUploader(f.inner)
	if !ok {
		return ObjectMeta{}, errors.New("objstore: multipart upload unsupported")
	}
	seq := f.mpCompletes.Add(1) - 1
	act, err := f.eval(ctx, OpCompleteMultipart, upload.Key, seq)
	if err != nil {
		return ObjectMeta{}, err
	}
	meta, err := mp.CompleteMultipartUpload(ctx, upload, parts, opts)
	if err != nil {
		return ObjectMeta{}, err
	}
	if act.AfterErr != nil {
		return ObjectMeta{}, act.AfterErr
	}
	return meta, nil
}

// AbortMultipartUpload delegates multipart abort through the fault hook.
func (f *FaultStore) AbortMultipartUpload(ctx context.Context, upload MultipartUpload) error {
	mp, ok := LookupMultipartUploader(f.inner)
	if !ok {
		return errors.New("objstore: multipart upload unsupported")
	}
	seq := f.mpAborts.Add(1) - 1
	if _, err := f.eval(ctx, OpAbortMultipart, upload.Key, seq); err != nil {
		return err
	}
	return mp.AbortMultipartUpload(ctx, upload)
}
