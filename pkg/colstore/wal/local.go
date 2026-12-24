package wal

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

const (
	walFileSuffix = ".lwal"
	// minRetainedBufBytes avoids reallocating tiny buffers between batches.
	minRetainedBufBytes = 256 << 10
)

// LocalConfig configures a local NVMe group-committed WAL.
type LocalConfig struct {
	// Dir is the directory holding .lwal segment files (typically <data_dir>/wal).
	Dir string
	// BatchBytes flushes immediately once buffered uncompressed payload reaches
	// this size. Zero defaults to DefaultLocalBatchBytes (1 MiB).
	BatchBytes int
	// CommitInterval bounds how long the oldest waiting request waits for
	// coalescing before fdatasync. Zero defaults to DefaultLocalCommitInterval (5 ms).
	CommitInterval time.Duration
	// SegmentBytes rotates segment files once their on-disk size exceeds this
	// threshold. Zero defaults to DefaultLocalSegmentBytes (64 MiB).
	SegmentBytes int64
	// Codec selects frame compression. Zero defaults to CodecLZ4.
	Codec Codec
	// InitialSeq sets a lower bound on the first sequence number assigned after
	// open (e.g., max WALWatermarkSeq across open index manifests) so sequences
	// remain strictly monotonic even after all prior segments were truncated.
	InitialSeq uint64
	// MemPool optionally accounts for retained staging and compression buffers.
	MemPool *mem.BytePool
	// Observer optionally receives commit, error, and truncation metrics.
	Observer Observer
	// OnDurable is invoked synchronously by the leader flusher after fdatasync
	// succeeds and before waking waiting callers or advancing DurableSeq.
	OnDurable func(entries []DurableEntry)
	// OnCanceled is invoked if a caller's ctx cancels while its staged record
	// still commits in the active batch, allowing pending-apply cleanup.
	OnCanceled func(index string, seq uint64)
	// SyncFunc overrides fdatasync in tests; nil uses fdatasyncFile.
	SyncFunc func(*os.File) error
}

type localSegment struct {
	id       uint64
	path     string
	firstSeq uint64
	lastSeq  uint64
}

// LocalWAL is a shared cross-index group-committed WAL backed by preallocated
// local NVMe segments flushed via fdatasync.
type LocalWAL struct {
	cfg      LocalConfig
	syncFn   func(*os.File) error
	maxBuf   int
	lz4Comp  lz4.Compressor
	zstdEnc  *zstd.Encoder
	reserved atomic.Int64

	durableSeq atomic.Uint64
	closed     atomic.Bool

	// mu protects the active staging buffer and sequence generator.
	// Lock order: ioMu and mu are never held simultaneously except on Close.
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

	// ioMu serializes file writes, segment rotation, replay, and truncation.
	ioMu       sync.Mutex
	nextSegID  uint64
	segments   []localSegment
	activeSeg  *localSegment
	activeFile *os.File
	segOffset  int64

	// standbyMu guards one asynchronously pre-allocated next segment so
	// rotateLocked swaps it in without blocking ioMu on fallocate + dir fsync.
	standbyMu   sync.Mutex
	standbyFile *os.File
	standbyPath string
	standbyID   uint64

	preallocCh   chan uint64
	preallocDone chan struct{}
	wakeCh       chan struct{}
	fullCh       chan struct{}
	stopCh       chan struct{}
	doneCh       chan struct{}
}

var (
	_ WAL                = (*LocalWAL)(nil)
	_ BatchAppender      = (*LocalWAL)(nil)
	_ AsyncAppender      = (*LocalWAL)(nil)
	_ DurableSeqProvider = (*LocalWAL)(nil)
)

// OpenLocal opens or creates a local NVMe group-committed WAL under cfg.Dir.
func OpenLocal(cfg LocalConfig) (*LocalWAL, error) {
	if strings.TrimSpace(cfg.Dir) == "" {
		return nil, errors.New("wal: local dir must not be empty")
	}
	if cfg.BatchBytes <= 0 {
		cfg.BatchBytes = DefaultLocalBatchBytes
	}
	if cfg.CommitInterval <= 0 {
		cfg.CommitInterval = DefaultLocalCommitInterval
	}
	if cfg.SegmentBytes <= 0 {
		cfg.SegmentBytes = DefaultLocalSegmentBytes
	}
	if cfg.Codec == 0 {
		cfg.Codec = CodecLZ4
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}

	syncFn := cfg.SyncFunc
	if syncFn == nil {
		syncFn = fdatasyncFile
	}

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

	w := &LocalWAL{
		cfg:            cfg,
		syncFn:         syncFn,
		maxBuf:         maxRetained,
		zstdEnc:        zstdEnc,
		nextSeq:        cfg.InitialSeq,
		pendingBuf:     make([]byte, payloadPrefixReserve, initCap),
		spareBuf:       make([]byte, payloadPrefixReserve, initCap),
		frameBuf:       make([]byte, 0, initCap),
		wireBuf:        make([]byte, 0, initCap),
		pendingChunks:  make([]pendingChunk, 0, 64),
		spareChunks:    make([]pendingChunk, 0, 64),
		pendingEntries: make([]DurableEntry, 0, 128),
		spareEntries:   make([]DurableEntry, 0, 128),
		preallocCh:     make(chan uint64, 1),
		preallocDone:   make(chan struct{}),
		wakeCh:         make(chan struct{}, 1),
		fullCh:         make(chan struct{}, 1),
		stopCh:         make(chan struct{}),
		doneCh:         make(chan struct{}),
	}
	w.durableSeq.Store(cfg.InitialSeq)
	w.adjustPoolReservation(int64(cap(w.pendingBuf) + cap(w.spareBuf) + cap(w.frameBuf)))

	if err := w.discoverSegments(); err != nil {
		w.releasePoolReservation()
		if zstdEnc != nil {
			zstdEnc.Close()
		}
		return nil, err
	}

	go w.preallocLoop()
	go w.flushLoop()
	return w, nil
}

func (w *LocalWAL) adjustPoolReservation(want int64) {
	if w.cfg.MemPool == nil {
		return
	}
	cur := w.reserved.Load()
	delta := want - cur
	if delta > 0 {
		// Best-effort accounting against MemPool; WAL buffers are bounded by maxBuf.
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

func (w *LocalWAL) releasePoolReservation() {
	if w.cfg.MemPool == nil {
		return
	}
	if cur := w.reserved.Swap(0); cur > 0 {
		w.cfg.MemPool.Release(cur)
	}
}

func (w *LocalWAL) discoverSegments() error {
	entries, err := os.ReadDir(w.cfg.Dir)
	if err != nil {
		return err
	}
	type segFile struct {
		id   uint64
		path string
	}
	var found []segFile
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		id, ok := parseLocalSegmentID(e.Name())
		if !ok {
			continue
		}
		found = append(found, segFile{id: id, path: filepath.Join(w.cfg.Dir, e.Name())})
	}
	sort.Slice(found, func(i, j int) bool { return found[i].id < found[j].id })

	var maxSeq uint64 = w.cfg.InitialSeq
	for i, sf := range found {
		if sf.id > w.nextSegID {
			w.nextSegID = sf.id
		}
		data, rerr := os.ReadFile(sf.path)
		if rerr != nil {
			return rerr
		}
		isLast := i == len(found)-1
		firstSeq, lastSeq, valid, serr := ScanSegmentBounds(data, isLast)
		if serr != nil {
			return fmt.Errorf("wal segment %s: %w", filepath.Base(sf.path), serr)
		}
		if isLast && valid < len(data) {
			if terr := truncateAndSync(sf.path, int64(valid)); terr != nil {
				return terr
			}
		}
		if valid == 0 {
			// Empty segment left by crash right after segment creation.
			_ = os.Remove(sf.path)
			continue
		}
		if lastSeq > maxSeq {
			maxSeq = lastSeq
		}
		w.segments = append(w.segments, localSegment{
			id:       sf.id,
			path:     sf.path,
			firstSeq: firstSeq,
			lastSeq:  lastSeq,
		})
	}
	if maxSeq > w.nextSeq {
		w.nextSeq = maxSeq
		w.durableSeq.Store(maxSeq)
	}
	return nil
}

// DurableSeq returns the highest WAL sequence number durably flushed so far.
func (w *LocalWAL) DurableSeq() uint64 {
	return w.durableSeq.Load()
}

// Append stages rec into the active group-commit batch and blocks until the
// batch's LXWL frame is flushed via fdatasync or ctx is canceled.
func (w *LocalWAL) Append(ctx context.Context, rec Record) (uint64, error) {
	seq, wait, err := w.Stage(ctx, rec)
	if err != nil {
		return 0, err
	}
	if err := wait(); err != nil {
		return 0, err
	}
	return seq, nil
}

// Stage enqueues rec into the active group-commit batch (pre-compressing
// payloads >= 4 KiB outside the mutex so LZ4 scales across all cores) and
// returns a wait function that blocks until fdatasync completes or ctx cancels.
func (w *LocalWAL) Stage(ctx context.Context, rec Record) (uint64, func() error, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
	}
	if w.closed.Load() {
		return 0, nil, ErrClosed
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

func (w *LocalWAL) sealPendingRawLocked() {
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

// AppendBatch stages all records in recs into the same group-commit batch and
// blocks until their LXWL frame is durable via fdatasync.
func (w *LocalWAL) AppendBatch(ctx context.Context, recs []Record) ([]uint64, error) {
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

	seqs := make([]uint64, len(recs))
	w.mu.Lock()
	if w.closed.Load() {
		w.mu.Unlock()
		return nil, ErrClosed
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

func (w *LocalWAL) flushLoop() {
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

func (w *LocalWAL) drainOnClose() {
	for w.hasPending() {
		w.flushPendingOnce()
	}
}

func (w *LocalWAL) hasPending() bool {
	w.mu.Lock()
	ok := w.pendingSig != nil
	w.mu.Unlock()
	return ok
}

func (w *LocalWAL) batchWaitRemaining() time.Duration {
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

func (w *LocalWAL) flushPendingOnce() {
	w.mu.Lock()
	sig := w.pendingSig
	if sig == nil {
		w.mu.Unlock()
		return
	}
	// Swap double-buffered staging slices under mu in O(1).
	staged := w.pendingBuf
	chunks := w.pendingChunks
	entries := w.pendingEntries
	firstSeq := w.pendingFirstSeq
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
	if err == nil {
		w.wireBuf = wire
		err = w.writeAndSyncFrame(wire, firstSeq, lastSeq)
	}

	elapsed := time.Since(firstAt)
	if err != nil {
		sig.err = fmt.Errorf("%w: %w", ErrUnavailable, err)
		if w.cfg.Observer != nil {
			w.cfg.Observer.ObserveWALError("local_wal")
		}
		close(sig.done)
	} else {
		if w.cfg.OnDurable != nil {
			w.cfg.OnDurable(entries)
		}
		w.durableSeq.Store(lastSeq)
		close(sig.done)
		if w.cfg.Observer != nil {
			w.cfg.Observer.ObserveWALCommit("local_wal", elapsed, len(entries), int64(rawBytes), int64(len(wire)), 0)
		}
	}

	// Return staging buffers, shrinking any oversized spike back to normal cap.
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

func (w *LocalWAL) writeAndSyncFrame(frame []byte, firstSeq, lastSeq uint64) error {
	w.ioMu.Lock()
	defer w.ioMu.Unlock()

	if w.activeFile == nil || (w.segOffset > 0 && w.segOffset+int64(len(frame)) > w.cfg.SegmentBytes) {
		if err := w.rotateLocked(); err != nil {
			return err
		}
	}

	startOff := w.segOffset
	if err := writeFull(w.activeFile, frame); err != nil {
		_ = w.activeFile.Truncate(startOff)
		_, _ = w.activeFile.Seek(startOff, 0)
		return err
	}
	if err := w.syncFn(w.activeFile); err != nil {
		_ = w.activeFile.Truncate(startOff)
		_, _ = w.activeFile.Seek(startOff, 0)
		return err
	}

	w.segOffset += int64(len(frame))
	if w.activeSeg.firstSeq == 0 {
		w.activeSeg.firstSeq = firstSeq
	}
	w.activeSeg.lastSeq = lastSeq
	w.segments[len(w.segments)-1] = *w.activeSeg
	return nil
}

func (w *LocalWAL) preallocLoop() {
	defer close(w.preallocDone)
	for {
		select {
		case <-w.stopCh:
			return
		case id := <-w.preallocCh:
			if w.closed.Load() {
				return
			}
			w.standbyMu.Lock()
			already := w.standbyFile != nil
			w.standbyMu.Unlock()
			if already {
				continue
			}
			path := filepath.Join(w.cfg.Dir, formatLocalSegmentName(id))
			f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o644)
			if err != nil {
				continue
			}
			if err := preallocateFile(f, w.cfg.SegmentBytes); err != nil {
				_ = f.Close()
				_ = os.Remove(path)
				continue
			}
			if err := syncDirPath(w.cfg.Dir); err != nil {
				_ = f.Close()
				_ = os.Remove(path)
				continue
			}
			w.standbyMu.Lock()
			if w.closed.Load() || w.standbyFile != nil {
				w.standbyMu.Unlock()
				_ = f.Close()
				_ = os.Remove(path)
				continue
			}
			w.standbyFile = f
			w.standbyPath = path
			w.standbyID = id
			w.standbyMu.Unlock()
		}
	}
}

func (w *LocalWAL) rotateLocked() error {
	if w.activeFile != nil {
		err := w.activeFile.Close()
		w.activeFile = nil
		w.activeSeg = nil
		w.segOffset = 0
		if err != nil {
			return err
		}
	}

	var (
		id   uint64
		path string
		f    *os.File
	)
	w.standbyMu.Lock()
	if w.standbyFile != nil && w.standbyID > w.nextSegID {
		f = w.standbyFile
		path = w.standbyPath
		id = w.standbyID
		w.standbyFile = nil
		w.standbyPath = ""
		w.standbyID = 0
		w.nextSegID = id
	}
	w.standbyMu.Unlock()

	if f == nil {
		w.nextSegID++
		id = w.nextSegID
		path = filepath.Join(w.cfg.Dir, formatLocalSegmentName(id))
		var err error
		f, err = os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o644)
		if err != nil {
			return err
		}
		if err := preallocateFile(f, w.cfg.SegmentBytes); err != nil {
			_ = f.Close()
			_ = os.Remove(path)
			return err
		}
		if err := syncDirPath(w.cfg.Dir); err != nil {
			_ = f.Close()
			_ = os.Remove(path)
			return err
		}
	}

	seg := localSegment{id: id, path: path}
	w.segments = append(w.segments, seg)
	w.activeSeg = &w.segments[len(w.segments)-1]
	w.activeFile = f
	w.segOffset = 0

	// Asynchronously preallocate the next segment so the following rotation
	// does not block writeAndSyncFrame on fallocate + directory fsync.
	select {
	case w.preallocCh <- w.nextSegID + 1:
	default:
	}
	return nil
}

// TruncateBefore removes all local WAL segments whose LastWALSeq <= watermarkSeq.
func (w *LocalWAL) TruncateBefore(_ context.Context, watermarkSeq uint64) error {
	if watermarkSeq == 0 {
		return nil
	}
	w.ioMu.Lock()
	var kept []localSegment
	var toRemove []localSegment
	for i := range w.segments {
		seg := w.segments[i]
		isActive := w.activeSeg != nil && seg.id == w.activeSeg.id
		if seg.lastSeq > 0 && seg.lastSeq <= watermarkSeq {
			if isActive {
				if w.activeFile != nil {
					_ = w.activeFile.Close()
					w.activeFile = nil
				}
				w.activeSeg = nil
				w.segOffset = 0
			}
			toRemove = append(toRemove, seg)
			continue
		}
		kept = append(kept, seg)
	}
	w.segments = kept
	if w.activeSeg != nil && len(w.segments) > 0 {
		w.activeSeg = &w.segments[len(w.segments)-1]
	}
	w.ioMu.Unlock()

	if len(toRemove) == 0 {
		return nil
	}
	removed := 0
	var failed []localSegment
	for _, seg := range toRemove {
		if err := os.Remove(seg.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			failed = append(failed, seg)
			continue
		}
		removed++
	}
	if len(failed) > 0 {
		w.ioMu.Lock()
		w.segments = append(failed, w.segments...)
		sort.Slice(w.segments, func(i, j int) bool { return w.segments[i].id < w.segments[j].id })
		if w.activeSeg != nil && len(w.segments) > 0 {
			w.activeSeg = &w.segments[len(w.segments)-1]
		}
		w.ioMu.Unlock()
	}
	if removed > 0 {
		_ = syncDirPath(w.cfg.Dir)
		if w.cfg.Observer != nil {
			w.cfg.Observer.ObserveWALTruncate("local_wal", removed)
		}
	}
	return nil
}

// Replay scans all local WAL segments with LastWALSeq > minWatermark in
// ascending walSeq order, healing any torn trailing frame on the final segment,
// and calls fn for every record with seq > minWatermark.
func (w *LocalWAL) Replay(ctx context.Context, minWatermark uint64, fn func(seq uint64, rec Record) error) error {
	w.ioMu.Lock()
	defer w.ioMu.Unlock()

	for i := range w.segments {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		seg := w.segments[i]
		if seg.lastSeq > 0 && seg.lastSeq <= minWatermark {
			continue
		}
		data, err := os.ReadFile(seg.path)
		if err != nil {
			return err
		}
		isLast := i == len(w.segments)-1
		valid, err := DecodeFrames(data, isLast, func(_ FrameHeader, seq uint64, rec Record) error {
			if seq <= minWatermark {
				return nil
			}
			if fn != nil {
				rec.Lines = append([]byte(nil), rec.Lines...)
				return fn(seq, rec)
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("wal replay %s: %w", filepath.Base(seg.path), err)
		}
		if isLast && valid < len(data) {
			if terr := truncateAndSync(seg.path, int64(valid)); terr != nil {
				return terr
			}
		}
	}
	return nil
}

// SegmentCount returns the number of local .lwal segment files currently tracked.
func (w *LocalWAL) SegmentCount() int {
	w.ioMu.Lock()
	n := len(w.segments)
	w.ioMu.Unlock()
	return n
}

// Close flushes any pending staged batch, stops the flusher goroutine, closes
// the active segment file, and releases pooled memory reservations.
func (w *LocalWAL) Close() error {
	if !w.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(w.stopCh)
	<-w.doneCh
	<-w.preallocDone

	w.standbyMu.Lock()
	if w.standbyFile != nil {
		_ = w.standbyFile.Close()
		_ = os.Remove(w.standbyPath)
		w.standbyFile = nil
		w.standbyPath = ""
		w.standbyID = 0
	}
	w.standbyMu.Unlock()

	w.ioMu.Lock()
	var err error
	if w.activeFile != nil {
		err = w.activeFile.Close()
		w.activeFile = nil
		w.activeSeg = nil
	}
	w.ioMu.Unlock()

	if w.zstdEnc != nil {
		w.zstdEnc.Close()
	}
	w.releasePoolReservation()
	return err
}

func formatLocalSegmentName(id uint64) string {
	return fmt.Sprintf("%020d%s", id, walFileSuffix)
}

func parseLocalSegmentID(name string) (uint64, bool) {
	base, ok := strings.CutSuffix(name, walFileSuffix)
	if !ok || len(base) == 0 {
		return 0, false
	}
	id, err := strconv.ParseUint(base, 10, 64)
	return id, err == nil
}

func writeFull(f *os.File, p []byte) error {
	for len(p) > 0 {
		n, err := f.Write(p)
		if err != nil {
			return err
		}
		if n == 0 {
			return errors.New("wal: short write")
		}
		p = p[n:]
	}
	return nil
}

func truncateAndSync(path string, size int64) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	terr := f.Truncate(size)
	if terr == nil {
		terr = fdatasyncFile(f)
	}
	cerr := f.Close()
	if terr != nil {
		return terr
	}
	return cerr
}
