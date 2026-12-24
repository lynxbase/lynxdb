package wal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const s3WALSubdir = "_wal/"

// S3Config configures a cross-index shared S3 WAL (s3_durable).
type S3Config struct {
	// Store is the underlying S3-compatible object store.
	Store objstore.Store
	// Prefix optionally scopes WAL objects under <Prefix>_wal/.
	Prefix string
	// Bucket and Endpoint are used to auto-detect S3 Express One Zone defaults
	// when BatchBytes or CommitInterval are zero.
	Bucket   string
	Endpoint string
	// Epoch is the writer fencing epoch. Zero automatically selects
	// maxDiscoveredEpoch + 1 (at least 1).
	Epoch uint64
	// BatchBytes flushes immediately once buffered uncompressed payload reaches
	// this size. Zero defaults to 4 MiB (Standard S3) or 2 MiB (S3EOZ).
	BatchBytes int
	// CommitInterval bounds group-commit wait before S3 PUT. Zero defaults to
	// 250 ms (Standard S3) or 50 ms (S3EOZ).
	CommitInterval time.Duration
	// PutTimeout bounds each individual S3 PutIfNoneMatch attempt. Zero defaults to 30s.
	PutTimeout time.Duration
	// Codec selects frame compression. Zero defaults to CodecLZ4.
	Codec Codec
	// InitialSeq sets a lower bound on the first sequence number assigned after
	// open so sequences stay strictly monotonic across restarts and truncations.
	InitialSeq uint64
	// MemPool optionally accounts for retained staging and compression buffers.
	MemPool *mem.BytePool
	// Observer optionally receives commit, error, and truncation metrics.
	Observer Observer
	// OnDurable is invoked synchronously by the leader flusher after
	// PutIfNoneMatch succeeds and before waking waiting callers or advancing DurableSeq.
	OnDurable func(entries []DurableEntry)
	// OnCanceled is invoked if a caller's ctx cancels while its staged record
	// still commits in the active batch.
	OnCanceled func(index string, seq uint64)
}

type s3Segment struct {
	key     string
	epoch   uint64
	lastSeq uint64
}

// S3WAL coalesces durable writes across all indexes into immutable S3 objects
// under _wal/<epoch_hex16>-<seq_dec20>.lwal written via PutIfNoneMatch.
type S3WAL struct {
	cfg       S3Config
	walPrefix string
	epoch     uint64
	maxBuf    int
	lz4Comp   lz4.Compressor
	zstdEnc   *zstd.Encoder
	reserved  atomic.Int64

	durableSeq atomic.Uint64
	fenced     atomic.Bool
	closed     atomic.Bool

	mu              sync.Mutex
	nextSeq         uint64
	pendingBuf      []byte
	spareBuf        []byte
	frameBuf        []byte
	wireBuf         []byte
	pendingChunks   []pendingChunk
	spareChunks     []pendingChunk
	pendingEntries  []DurableEntry
	spareEntries    []DurableEntry
	pendingFirstSeq uint64
	pendingLastSeq  uint64
	rawFirstSeq     uint64
	rawLastSeq      uint64
	rawCount        uint64
	pendingRawBytes int
	pendingSig      *batchSignal
	pendingFirstAt  time.Time

	segMu    sync.Mutex
	segments []s3Segment

	wakeCh chan struct{}
	fullCh chan struct{}
	stopCh chan struct{}
	doneCh chan struct{}
}

var (
	_ WAL                = (*S3WAL)(nil)
	_ BatchAppender      = (*S3WAL)(nil)
	_ AsyncAppender      = (*S3WAL)(nil)
	_ DurableSeqProvider = (*S3WAL)(nil)
)

// OpenS3 opens a shared S3 WAL backed by cfg.Store and discovers existing
// segments under _wal/.
func OpenS3(ctx context.Context, cfg S3Config) (*S3WAL, error) {
	if cfg.Store == nil {
		return nil, fmt.Errorf("%w: object store is nil", ErrUnavailable)
	}
	eoz := IsS3ExpressOneZone(cfg.Bucket, cfg.Endpoint)
	if cfg.BatchBytes <= 0 {
		if eoz {
			cfg.BatchBytes = DefaultS3EOZBatchBytes
		} else {
			cfg.BatchBytes = DefaultS3BatchBytes
		}
	}
	if cfg.CommitInterval <= 0 {
		if eoz {
			cfg.CommitInterval = DefaultS3EOZCommitInterval
		} else {
			cfg.CommitInterval = DefaultS3CommitInterval
		}
	}
	if cfg.PutTimeout <= 0 {
		cfg.PutTimeout = 30 * time.Second
	}
	if cfg.Codec == 0 {
		cfg.Codec = CodecLZ4
	}

	prefix := strings.TrimLeft(strings.TrimSpace(cfg.Prefix), "/")
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	walPrefix := prefix + s3WALSubdir

	var zstdEnc *zstd.Encoder
	if cfg.Codec == CodecZstd {
		var err error
		zstdEnc, err = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
		if err != nil {
			return nil, err
		}
	}

	initCap := max(minRetainedBufBytes, cfg.BatchBytes+payloadPrefixReserve)
	maxRetained := max(8*cfg.BatchBytes, 64<<20)

	w := &S3WAL{
		cfg:            cfg,
		walPrefix:      walPrefix,
		maxBuf:         maxRetained,
		zstdEnc:        zstdEnc,
		nextSeq:        cfg.InitialSeq,
		pendingBuf:     make([]byte, payloadPrefixReserve, initCap),
		spareBuf:       make([]byte, payloadPrefixReserve, initCap),
		frameBuf:       make([]byte, 0, initCap),
		wireBuf:        make([]byte, 0, initCap),
		pendingChunks:  make([]pendingChunk, 0, 64),
		spareChunks:    make([]pendingChunk, 0, 64),
		pendingEntries: make([]DurableEntry, 0, 256),
		spareEntries:   make([]DurableEntry, 0, 256),
		wakeCh:         make(chan struct{}, 1),
		fullCh:         make(chan struct{}, 1),
		stopCh:         make(chan struct{}),
		doneCh:         make(chan struct{}),
	}
	w.durableSeq.Store(cfg.InitialSeq)
	w.adjustPoolReservation(int64(cap(w.pendingBuf) + cap(w.spareBuf) + cap(w.frameBuf)))

	if err := w.discoverSegments(ctx); err != nil {
		w.releasePoolReservation()
		if zstdEnc != nil {
			zstdEnc.Close()
		}
		return nil, err
	}

	go w.flushLoop()
	return w, nil
}

func (w *S3WAL) adjustPoolReservation(want int64) {
	if w.cfg.MemPool == nil {
		return
	}
	cur := w.reserved.Load()
	delta := want - cur
	if delta > 0 {
		if w.cfg.MemPool.TryReserve(delta) {
			w.reserved.Add(delta)
		}
	} else if delta < 0 {
		release := min(cur, -delta)
		if release > 0 {
			w.cfg.MemPool.Release(release)
			w.reserved.Add(-release)
		}
	}
}

func (w *S3WAL) releasePoolReservation() {
	if w.cfg.MemPool == nil {
		return
	}
	if cur := w.reserved.Swap(0); cur > 0 {
		w.cfg.MemPool.Release(cur)
	}
}

func (w *S3WAL) discoverSegments(ctx context.Context) error {
	var (
		segs     []s3Segment
		maxEpoch uint64
		maxSeq   uint64 = w.cfg.InitialSeq
	)
	err := w.cfg.Store.List(ctx, w.walPrefix, func(meta objstore.ObjectMeta) error {
		ep, seq, ok := parseS3SegmentKey(meta.Key)
		if !ok {
			return nil
		}
		if ep > maxEpoch {
			maxEpoch = ep
		}
		if seq > maxSeq {
			maxSeq = seq
		}
		segs = append(segs, s3Segment{key: meta.Key, epoch: ep, lastSeq: seq})
		return nil
	})
	if err != nil {
		return fmt.Errorf("%w: list s3 wal: %w", ErrUnavailable, err)
	}
	sort.Slice(segs, func(i, j int) bool {
		if segs[i].lastSeq != segs[j].lastSeq {
			return segs[i].lastSeq < segs[j].lastSeq
		}
		return segs[i].epoch < segs[j].epoch
	})

	if w.cfg.Epoch > 0 {
		if maxEpoch > w.cfg.Epoch {
			w.fenced.Store(true)
			return fmt.Errorf("%w: discovered wal epoch %d > local epoch %d", ErrFenced, maxEpoch, w.cfg.Epoch)
		}
		w.epoch = w.cfg.Epoch
	} else {
		w.epoch = maxEpoch + 1
	}

	w.segments = segs
	if maxSeq > w.nextSeq {
		w.nextSeq = maxSeq
		w.durableSeq.Store(maxSeq)
	}
	return nil
}

// Epoch returns the active writer fencing epoch used for S3 WAL keys.
func (w *S3WAL) Epoch() uint64 { return w.epoch }

// Fenced reports whether this S3 WAL writer was fenced by a higher epoch.
func (w *S3WAL) Fenced() bool { return w.fenced.Load() }

// DurableSeq returns the highest WAL sequence number durably put to S3 so far.
func (w *S3WAL) DurableSeq() uint64 { return w.durableSeq.Load() }

// Append stages rec into the shared S3 WAL group-commit batch and blocks until
// PutIfNoneMatch completes or ctx is canceled.
func (w *S3WAL) Append(ctx context.Context, rec Record) (uint64, error) {
	seq, wait, err := w.Stage(ctx, rec)
	if err != nil {
		return 0, err
	}
	if err := wait(); err != nil {
		return 0, err
	}
	return seq, nil
}

// Stage enqueues rec into the active S3 WAL group-commit batch (pre-compressing
// payloads >= 4 KiB outside the mutex) and returns a wait function that blocks
// until PutIfNoneMatch completes or ctx cancels.
func (w *S3WAL) Stage(ctx context.Context, rec Record) (uint64, func() error, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
	}
	if w.closed.Load() {
		return 0, nil, ErrClosed
	}
	if w.fenced.Load() {
		return 0, nil, ErrFenced
	}

	var (
		precompPtr *[]byte
		precompRaw int
	)
	if len(rec.Lines) >= precompressMinBytes && w.cfg.Codec != CodecZstd {
		var perr error
		precompPtr, precompRaw, perr = precompressSingleRecordFrame(rec, w.cfg.Codec)
		if perr != nil {
			return 0, nil, perr
		}
	}

	w.mu.Lock()
	if w.closed.Load() {
		w.mu.Unlock()
		releasePrecompressedFrame(precompPtr)
		return 0, nil, ErrClosed
	}
	if w.fenced.Load() {
		w.mu.Unlock()
		releasePrecompressedFrame(precompPtr)
		return 0, nil, ErrFenced
	}
	w.nextSeq++
	seq := w.nextSeq
	now := time.Now()
	if w.pendingSig == nil {
		w.pendingSig = newBatchSignal()
		w.pendingFirstSeq = seq
		w.pendingFirstAt = now
	}
	w.pendingLastSeq = seq
	if precompPtr != nil {
		if w.rawCount > 0 {
			w.sealPendingRawLocked()
		}
		stampSingleRecordFrame(*precompPtr, seq, now.UnixNano())
		w.pendingChunks = append(w.pendingChunks, pendingChunk{framePtr: precompPtr})
		w.pendingRawBytes += precompRaw
	} else {
		if w.rawCount == 0 {
			w.rawFirstSeq = seq
		}
		w.rawLastSeq = seq
		w.rawCount++
		before := len(w.pendingBuf)
		w.pendingBuf = appendRecordPayload(w.pendingBuf, w.rawFirstSeq, seq, rec)
		w.pendingRawBytes += len(w.pendingBuf) - before
	}
	w.pendingEntries = append(w.pendingEntries, DurableEntry{Index: rec.Index, Seq: seq})
	sig := w.pendingSig
	isFirst := len(w.pendingEntries) == 1
	isFull := w.pendingRawBytes >= w.cfg.BatchBytes
	w.mu.Unlock()

	if isFirst {
		select {
		case w.wakeCh <- struct{}{}:
		default:
		}
	}
	if isFull {
		select {
		case w.fullCh <- struct{}{}:
		default:
		}
	}

	wait := func() error {
		if ctx == nil || ctx.Done() == nil {
			<-sig.done
			return sig.err
		}
		select {
		case <-sig.done:
			return sig.err
		case <-ctx.Done():
			if onCanceled := w.cfg.OnCanceled; onCanceled != nil {
				go func() {
					<-sig.done
					if sig.err == nil {
						onCanceled(rec.Index, seq)
					}
				}()
			}
			return ctx.Err()
		}
	}
	return seq, wait, nil
}

func (w *S3WAL) sealPendingRawLocked() {
	cp := make([]byte, len(w.pendingBuf))
	copy(cp, w.pendingBuf)
	w.pendingChunks = append(w.pendingChunks, pendingChunk{
		raw:      cp,
		firstSeq: w.rawFirstSeq,
		lastSeq:  w.rawLastSeq,
		count:    w.rawCount,
	})
	w.pendingBuf = w.pendingBuf[:payloadPrefixReserve]
	w.rawFirstSeq = 0
	w.rawLastSeq = 0
	w.rawCount = 0
}

// AppendBatch stages all records in recs into the same S3 WAL group-commit
// batch and blocks until PutIfNoneMatch succeeds.
func (w *S3WAL) AppendBatch(ctx context.Context, recs []Record) ([]uint64, error) {
	if len(recs) == 0 {
		return nil, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if w.closed.Load() {
		return nil, ErrClosed
	}
	if w.fenced.Load() {
		return nil, ErrFenced
	}

	seqs := make([]uint64, len(recs))
	w.mu.Lock()
	if w.closed.Load() {
		w.mu.Unlock()
		return nil, ErrClosed
	}
	if w.fenced.Load() {
		w.mu.Unlock()
		return nil, ErrFenced
	}
	wasEmpty := w.pendingSig == nil
	if wasEmpty {
		w.pendingSig = newBatchSignal()
		w.pendingFirstSeq = w.nextSeq + 1
		w.pendingFirstAt = time.Now()
	}
	before := len(w.pendingBuf)
	for i := range recs {
		w.nextSeq++
		seq := w.nextSeq
		seqs[i] = seq
		w.pendingLastSeq = seq
		if w.rawCount == 0 {
			w.rawFirstSeq = seq
		}
		w.rawLastSeq = seq
		w.rawCount++
		w.pendingBuf = appendRecordPayload(w.pendingBuf, w.rawFirstSeq, seq, recs[i])
		w.pendingEntries = append(w.pendingEntries, DurableEntry{Index: recs[i].Index, Seq: seq})
	}
	w.pendingRawBytes += len(w.pendingBuf) - before
	sig := w.pendingSig
	isFull := w.pendingRawBytes >= w.cfg.BatchBytes
	w.mu.Unlock()

	if wasEmpty {
		select {
		case w.wakeCh <- struct{}{}:
		default:
		}
	}
	if isFull {
		select {
		case w.fullCh <- struct{}{}:
		default:
		}
	}

	if ctx == nil || ctx.Done() == nil {
		<-sig.done
		if sig.err != nil {
			return nil, sig.err
		}
		return seqs, nil
	}
	select {
	case <-sig.done:
		if sig.err != nil {
			return nil, sig.err
		}
		return seqs, nil
	case <-ctx.Done():
		if onCanceled := w.cfg.OnCanceled; onCanceled != nil {
			go func() {
				<-sig.done
				if sig.err == nil {
					for i := range recs {
						onCanceled(recs[i].Index, seqs[i])
					}
				}
			}()
		}
		return nil, ctx.Err()
	}
}

func (w *S3WAL) flushLoop() {
	defer close(w.doneCh)
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()

	for {
		if !w.hasPending() {
			select {
			case <-w.wakeCh:
			case <-w.fullCh:
			case <-w.stopCh:
				w.drainOnClose()
				return
			}
		}

		for {
			wait := w.batchWaitRemaining()
			if wait <= 0 {
				break
			}
			timer.Reset(wait)
			select {
			case <-timer.C:
			case <-w.fullCh:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
			case <-w.stopCh:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				w.drainOnClose()
				return
			}
		}

		w.flushPendingOnce()
	}
}

func (w *S3WAL) drainOnClose() {
	for w.hasPending() {
		w.flushPendingOnce()
	}
}

func (w *S3WAL) hasPending() bool {
	w.mu.Lock()
	ok := w.pendingSig != nil
	w.mu.Unlock()
	return ok
}

func (w *S3WAL) batchWaitRemaining() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.pendingSig == nil {
		return 0
	}
	if w.pendingRawBytes >= w.cfg.BatchBytes || w.closed.Load() {
		return 0
	}
	elapsed := time.Since(w.pendingFirstAt)
	if elapsed >= w.cfg.CommitInterval {
		return 0
	}
	return w.cfg.CommitInterval - elapsed
}

func (w *S3WAL) flushPendingOnce() {
	w.mu.Lock()
	sig := w.pendingSig
	if sig == nil {
		w.mu.Unlock()
		return
	}
	staged := w.pendingBuf
	chunks := w.pendingChunks
	entries := w.pendingEntries
	lastSeq := w.pendingLastSeq
	rawFirstSeq := w.rawFirstSeq
	rawLastSeq := w.rawLastSeq
	rawCount := w.rawCount
	rawBytes := w.pendingRawBytes
	firstAt := w.pendingFirstAt

	w.pendingBuf = w.spareBuf[:payloadPrefixReserve]
	w.spareBuf = nil
	w.pendingChunks = w.spareChunks[:0]
	w.spareChunks = nil
	w.pendingEntries = w.spareEntries[:0]
	w.spareEntries = nil
	w.pendingSig = nil
	w.pendingFirstSeq = 0
	w.pendingLastSeq = 0
	w.rawFirstSeq = 0
	w.rawLastSeq = 0
	w.rawCount = 0
	w.pendingRawBytes = 0
	w.mu.Unlock()

	nowNs := time.Now().UnixNano()
	wire, err := assembleWireFrames(
		w.wireBuf[:0], chunks, staged,
		rawFirstSeq, rawLastSeq, rawCount,
		nowNs, w.cfg.Codec, &w.lz4Comp, w.zstdEnc, &w.frameBuf,
	)

	var key string
	if err == nil {
		w.wireBuf = wire
		key = formatS3SegmentKey(w.walPrefix, w.epoch, lastSeq)
		frameCRC := crc32.Checksum(wire, crc32cTable)
		putCtx, cancel := context.WithTimeout(context.Background(), w.cfg.PutTimeout)
		_, err = w.cfg.Store.PutIfNoneMatch(putCtx, key, bytes.NewReader(wire), objstore.PutOptions{
			ContentType:   "application/octet-stream",
			ContentLength: int64(len(wire)),
			IfNoneMatch:   true,
			CRC32C:        frameCRC,
			HasCRC32C:     true,
		})
		cancel()
	}

	elapsed := time.Since(firstAt)
	if err != nil {
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			w.fenced.Store(true)
			sig.err = fmt.Errorf("%w: %w", ErrFenced, err)
		} else {
			sig.err = fmt.Errorf("%w: %w", ErrUnavailable, err)
		}
		if w.cfg.Observer != nil {
			w.cfg.Observer.ObserveWALError("s3_durable")
		}
		close(sig.done)
	} else {
		w.segMu.Lock()
		w.segments = append(w.segments, s3Segment{key: key, epoch: w.epoch, lastSeq: lastSeq})
		w.segMu.Unlock()

		if w.cfg.OnDurable != nil {
			w.cfg.OnDurable(entries)
		}
		w.durableSeq.Store(lastSeq)
		close(sig.done)
		if w.cfg.Observer != nil {
			w.cfg.Observer.ObserveWALCommit("s3_durable", elapsed, len(entries), int64(rawBytes), int64(len(wire)), 1)
		}
	}

	if cap(staged) > w.maxBuf {
		staged = make([]byte, payloadPrefixReserve, max(minRetainedBufBytes, w.cfg.BatchBytes+payloadPrefixReserve))
	} else {
		staged = staged[:payloadPrefixReserve]
	}
	if cap(w.frameBuf) > w.maxBuf {
		w.frameBuf = make([]byte, 0, max(minRetainedBufBytes, w.cfg.BatchBytes))
	}
	if cap(w.wireBuf) > w.maxBuf {
		w.wireBuf = make([]byte, 0, max(minRetainedBufBytes, w.cfg.BatchBytes))
	}
	clear(chunks)
	chunks = chunks[:0]
	clear(entries)
	entries = entries[:0]

	w.mu.Lock()
	w.spareBuf = staged
	w.spareChunks = chunks
	w.spareEntries = entries
	totalCap := int64(cap(w.pendingBuf) + cap(w.spareBuf) + cap(w.frameBuf) + cap(w.wireBuf))
	w.mu.Unlock()

	w.adjustPoolReservation(totalCap)
}

// TruncateBefore batch-deletes all S3 WAL segments whose LastWALSeq <= watermarkSeq.
func (w *S3WAL) TruncateBefore(ctx context.Context, watermarkSeq uint64) error {
	if watermarkSeq == 0 {
		return nil
	}
	w.segMu.Lock()
	var keys []string
	var kept []s3Segment
	for _, seg := range w.segments {
		if seg.lastSeq <= watermarkSeq {
			keys = append(keys, seg.key)
		} else {
			kept = append(kept, seg)
		}
	}
	w.segMu.Unlock()

	if len(keys) == 0 {
		return nil
	}
	if err := objstore.DeleteBatch(ctx, w.cfg.Store, keys); err != nil {
		return err
	}

	w.segMu.Lock()
	// Retain any newly committed segments whose lastSeq > watermarkSeq.
	newKept := kept[:0]
	for _, seg := range w.segments {
		if seg.lastSeq > watermarkSeq {
			newKept = append(newKept, seg)
		}
	}
	w.segments = newKept
	w.segMu.Unlock()

	if w.cfg.Observer != nil {
		w.cfg.Observer.ObserveWALTruncate("s3_durable", len(keys))
	}
	return nil
}

// Replay lists S3 WAL segments with LastWALSeq > minWatermark in ascending
// order, validates CRC32C strictly (no torn tails on atomic S3 PUTs), and calls
// fn for every record with seq > minWatermark.
func (w *S3WAL) Replay(ctx context.Context, minWatermark uint64, fn func(seq uint64, rec Record) error) error {
	var segs []s3Segment
	err := w.cfg.Store.List(ctx, w.walPrefix, func(meta objstore.ObjectMeta) error {
		ep, seq, ok := parseS3SegmentKey(meta.Key)
		if !ok || seq <= minWatermark {
			return nil
		}
		segs = append(segs, s3Segment{key: meta.Key, epoch: ep, lastSeq: seq})
		return nil
	})
	if err != nil {
		return fmt.Errorf("%w: list s3 wal: %w", ErrUnavailable, err)
	}
	sort.Slice(segs, func(i, j int) bool {
		if segs[i].lastSeq != segs[j].lastSeq {
			return segs[i].lastSeq < segs[j].lastSeq
		}
		return segs[i].epoch < segs[j].epoch
	})

	for _, seg := range segs {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		data, _, gerr := objstore.GetObject(ctx, w.cfg.Store, seg.key, objstore.GetOptions{
			Class: objstore.ClassMetadata,
		})
		if gerr != nil {
			return fmt.Errorf("%w: get %s: %w", ErrUnavailable, seg.key, gerr)
		}
		if _, derr := DecodeFrames(data, false, func(_ FrameHeader, seq uint64, rec Record) error {
			if seq <= minWatermark {
				return nil
			}
			if fn != nil {
				rec.Lines = append([]byte(nil), rec.Lines...)
				return fn(seq, rec)
			}
			return nil
		}); derr != nil {
			return fmt.Errorf("s3 wal replay %s: %w", seg.key, derr)
		}
	}
	return nil
}

// SegmentCount returns the number of live S3 WAL segments currently tracked.
func (w *S3WAL) SegmentCount() int {
	w.segMu.Lock()
	n := len(w.segments)
	w.segMu.Unlock()
	return n
}

// Close flushes any pending batch, stops the flusher goroutine, and releases
// pooled memory reservations.
func (w *S3WAL) Close() error {
	if !w.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(w.stopCh)
	<-w.doneCh
	if w.zstdEnc != nil {
		w.zstdEnc.Close()
	}
	w.releasePoolReservation()
	return nil
}

func formatS3SegmentKey(walPrefix string, epoch, lastSeq uint64) string {
	return fmt.Sprintf("%s%016x-%020d%s", walPrefix, epoch, lastSeq, walFileSuffix)
}

func parseS3SegmentKey(key string) (epoch, lastSeq uint64, ok bool) {
	idx := strings.LastIndexByte(key, '/')
	name := key
	if idx >= 0 {
		name = key[idx+1:]
	}
	base, found := strings.CutSuffix(name, walFileSuffix)
	if !found {
		return 0, 0, false
	}
	dash := strings.IndexByte(base, '-')
	if dash <= 0 || dash >= len(base)-1 {
		return 0, 0, false
	}
	ep, err1 := strconv.ParseUint(base[:dash], 16, 64)
	seq, err2 := strconv.ParseUint(base[dash+1:], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return ep, seq, true
}
