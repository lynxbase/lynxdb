package database

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/wal"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
)

// walMaxChunkBytes aligns single WAL records to colstore's appendPiece size
// (4 MiB) so each WAL sequence lands inside a single shard append piece.
const walMaxChunkBytes = 4 << 20

// walBatchBufPool pools scratch byte buffers used to encode OTLP shred.Batch
// records into NDJSON when durable WAL mode is active.
var walBatchBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 32<<10)
		return &b
	},
}

// walTracker tracks WAL sequence numbers that are durable in the WAL and have
// not yet completed AppendRowsWithSeq / AppendBatchWithSeq into colstore.Store.
type walTracker struct {
	active  atomic.Int64
	mu      sync.Mutex
	byIndex map[string]map[uint64]struct{}
}

func newWALTracker() *walTracker {
	return &walTracker{
		byIndex: make(map[string]map[uint64]struct{}),
	}
}

func (t *walTracker) RegisterBatch(entries []wal.DurableEntry) {
	if len(entries) == 0 {
		return
	}
	t.mu.Lock()
	for _, e := range entries {
		m := t.byIndex[e.Index]
		if m == nil {
			m = make(map[uint64]struct{}, 8)
			t.byIndex[e.Index] = m
		}
		if _, exists := m[e.Seq]; !exists {
			m[e.Seq] = struct{}{}
			t.active.Add(1)
		}
	}
	t.mu.Unlock()
}

func (t *walTracker) Complete(index string, seq uint64) {
	if seq == 0 {
		return
	}
	t.mu.Lock()
	if m := t.byIndex[index]; m != nil {
		if _, exists := m[seq]; exists {
			delete(m, seq)
			t.active.Add(-1)
			if len(m) == 0 {
				delete(t.byIndex, index)
			}
		}
	}
	t.mu.Unlock()
}

func (t *walTracker) MinPending(index string) uint64 {
	if t.active.Load() == 0 {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	m := t.byIndex[index]
	var best uint64
	for seq := range m {
		if best == 0 || seq < best {
			best = seq
		}
	}
	return best
}

func (t *walTracker) IsPending(index string, seq uint64) bool {
	if seq == 0 || t.active.Load() == 0 {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if m := t.byIndex[index]; m != nil {
		_, ok := m[seq]
		return ok
	}
	return false
}

func (t *walTracker) MinPendingAll() uint64 {
	if t.active.Load() == 0 {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	var best uint64
	for _, m := range t.byIndex {
		for seq := range m {
			if best == 0 || seq < best {
				best = seq
			}
		}
	}
	return best
}

func (db *DB) localWALDir() string {
	if strings.TrimSpace(db.cfg.WALDir) != "" {
		return db.cfg.WALDir
	}
	if strings.TrimSpace(db.cfg.DataDir) != "" {
		return filepath.Join(db.cfg.DataDir, "wal")
	}
	// Hidden directory inside temporary columnar Dir so columnar.Open ignores it.
	return filepath.Join(db.core.Dir(), ".wal")
}

func (db *DB) walMemPool() *mem.BytePool {
	if db.cfg.RootPool != nil {
		return db.cfg.RootPool.Ingest
	}
	return nil
}

func (db *DB) s3WALStore() objstore.Store {
	if db.cfg.WALObjStore != nil {
		return db.cfg.WALObjStore
	}
	return db.cfg.ObjStore
}

func hasLocalWALFiles(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".lwal") {
			return true
		}
	}
	return false
}

// initAndReplayWAL opens any configured or residual WAL segments at startup,
// replays unmaterialized records in exact-once walSeq order, flushes replayed
// stores to LXMF v1 manifests, and truncates replayed segments before Open returns.
func (db *DB) initAndReplayWAL() error {
	ctx := context.Background()
	initialSeq := db.core.MaxCommittedWALSeq()

	if db.cfg.CustomWAL != nil {
		if err := db.replayWAL(ctx, db.cfg.CustomWAL, "custom"); err != nil {
			return err
		}
		return nil
	}

	localDir := db.localWALDir()
	needLocal := db.cfg.Durability == wal.DurabilityLocalWAL || hasLocalWALFiles(localDir)
	if needLocal {
		lw, err := db.openLocalWAL(initialSeq)
		if err != nil {
			return fmt.Errorf("open local wal: %w", err)
		}
		if err := db.replayWAL(ctx, lw, "local_wal"); err != nil {
			_ = lw.Close()
			return fmt.Errorf("replay local wal: %w", err)
		}
		if seq := lw.DurableSeq(); seq > initialSeq {
			initialSeq = seq
		}
		if db.cfg.Durability == wal.DurabilityLocalWAL {
			db.localWAL.Store(lw)
		} else {
			// Residual segments from a previous local_wal run have been replayed
			// and truncated; keep zero background WAL goroutines in memory mode.
			_ = lw.Close()
		}
	}

	s3Store := db.s3WALStore()
	if s3Store != nil && (db.cfg.Durability == wal.DurabilityS3Durable || db.cfg.WALObjStore != nil) {
		sw, err := db.openS3WAL(ctx, s3Store, initialSeq)
		if err != nil {
			if db.cfg.Durability == wal.DurabilityS3Durable {
				return fmt.Errorf("open s3 wal: %w", err)
			}
			db.log.Warn("s3 wal startup check skipped", "error", err)
			return nil
		}
		if err := db.replayWAL(ctx, sw, "s3_durable"); err != nil {
			_ = sw.Close()
			if db.cfg.Durability == wal.DurabilityS3Durable {
				return fmt.Errorf("replay s3 wal: %w", err)
			}
			db.log.Warn("s3 wal replay failed", "error", err)
			return nil
		}
		if db.cfg.Durability == wal.DurabilityS3Durable {
			db.s3WAL.Store(sw)
		} else {
			_ = sw.Close()
		}
	}
	return nil
}

func (db *DB) replayWAL(ctx context.Context, w wal.WAL, mode string) error {
	touched := make(map[string]struct{})
	skippedUnavailable := make(map[string]struct{})
	var earliestSkippedSeq uint64
	var maxReplayedSeq uint64
	var replayedRecords int
	var replayedRows int64
	started := time.Now()

	err := w.Replay(ctx, 0, func(seq uint64, rec wal.Record) error {
		if seq > maxReplayedSeq {
			maxReplayedSeq = seq
		}
		index := rec.Index
		if index == "" {
			index = DefaultSource
		}
		if db.core.IsUnavailable(index) {
			if _, logged := skippedUnavailable[index]; !logged {
				skippedUnavailable[index] = struct{}{}
				db.log.Error("skipping wal replay for unavailable index",
					"mode", mode,
					"index", index,
					"error", db.core.UnavailableError(index))
			}
			if earliestSkippedSeq == 0 || seq < earliestSkippedSeq {
				earliestSkippedSeq = seq
			}
			return nil
		}
		if db.core.IsWALSeqCommitted(index, seq) {
			return nil
		}
		done, aerr := db.core.AppendRowsWithSeq(ctx, index, rec.Lines, rec.AtNS, colstore.Intake{
			Text:  rec.Text,
			Since: rec.Since,
		}, seq)
		if aerr != nil {
			return fmt.Errorf("replay index %s seq %d: %w", index, seq, aerr)
		}
		touched[index] = struct{}{}
		replayedRecords++
		replayedRows += done.Rows
		return nil
	})
	if err != nil {
		return err
	}

	if len(touched) > 0 {
		for index := range touched {
			if err := db.core.SyncIndex(index); err != nil {
				return fmt.Errorf("sync replayed index %s: %w", index, err)
			}
		}
		db.log.Info("replayed wal on startup",
			"mode", mode,
			"records", replayedRecords,
			"rows", replayedRows,
			"indexes", len(touched),
			"max_seq", maxReplayedSeq,
			"elapsed", time.Since(started))
	}

	truncateThrough := maxReplayedSeq
	if earliestSkippedSeq > 0 {
		// Retain WAL segments containing un-replayed records for set-aside indexes.
		truncateThrough = earliestSkippedSeq - 1
	}
	if truncateThrough > 0 {
		if err := w.TruncateBefore(ctx, truncateThrough); err != nil {
			return fmt.Errorf("truncate replayed wal: %w", err)
		}
	}
	return nil
}

func (db *DB) openLocalWAL(initialSeq uint64) (*wal.LocalWAL, error) {
	return wal.OpenLocal(wal.LocalConfig{
		Dir:            db.localWALDir(),
		BatchBytes:     db.cfg.WALBatchBytes,
		CommitInterval: db.cfg.WALCommitInterval,
		SegmentBytes:   db.cfg.WALSegmentBytes,
		InitialSeq:     initialSeq,
		MemPool:        db.walMemPool(),
		Observer:       db.cfg.WALObserver,
		OnDurable:      db.walTracker.RegisterBatch,
		OnCanceled:     db.walTracker.Complete,
	})
}

func (db *DB) openS3WAL(ctx context.Context, store objstore.Store, initialSeq uint64) (*wal.S3WAL, error) {
	var epoch uint64
	if db.cfg.Catalog != nil {
		epoch = db.cfg.Catalog.Epoch()
	}
	return wal.OpenS3(ctx, wal.S3Config{
		Store:          store,
		Prefix:         db.cfg.WALS3Prefix,
		Bucket:         db.cfg.WALS3Bucket,
		Endpoint:       db.cfg.WALS3Endpoint,
		Epoch:          epoch,
		BatchBytes:     db.cfg.WALBatchBytes,
		CommitInterval: db.cfg.WALCommitInterval,
		InitialSeq:     initialSeq,
		MemPool:        db.walMemPool(),
		Observer:       db.cfg.WALObserver,
		OnDurable:      db.walTracker.RegisterBatch,
		OnCanceled:     db.walTracker.Complete,
	})
}

func (db *DB) ensureWAL(ctx context.Context, dur wal.Durability) (wal.WAL, error) {
	if db.cfg.CustomWAL != nil {
		return db.cfg.CustomWAL, nil
	}
	switch dur {
	case wal.DurabilityLocalWAL:
		if lw := db.localWAL.Load(); lw != nil {
			return lw, nil
		}
		db.walMu.Lock()
		defer db.walMu.Unlock()
		if lw := db.localWAL.Load(); lw != nil {
			return lw, nil
		}
		if db.walClosed.Load() {
			return nil, wal.ErrClosed
		}
		lw, err := db.openLocalWAL(db.currentWALInitialSeqLocked())
		if err != nil {
			return nil, fmt.Errorf("%w: %w", wal.ErrUnavailable, err)
		}
		db.localWAL.Store(lw)
		return lw, nil

	case wal.DurabilityS3Durable:
		if sw := db.s3WAL.Load(); sw != nil {
			return sw, nil
		}
		store := db.s3WALStore()
		if store == nil {
			return nil, fmt.Errorf("%w: s3_durable requires storage.s3/object_store or ingest.wal.s3_bucket", wal.ErrUnavailable)
		}
		db.walMu.Lock()
		defer db.walMu.Unlock()
		if sw := db.s3WAL.Load(); sw != nil {
			return sw, nil
		}
		if db.walClosed.Load() {
			return nil, wal.ErrClosed
		}
		sw, err := db.openS3WAL(ctx, store, db.currentWALInitialSeqLocked())
		if err != nil {
			return nil, err
		}
		db.s3WAL.Store(sw)
		return sw, nil

	default:
		return nil, nil
	}
}

func (db *DB) currentWALInitialSeqLocked() uint64 {
	best := db.core.MaxCommittedWALSeq()
	if lw := db.localWAL.Load(); lw != nil {
		if seq := lw.DurableSeq(); seq > best {
			best = seq
		}
	}
	if sw := db.s3WAL.Load(); sw != nil {
		if seq := sw.DurableSeq(); seq > best {
			best = seq
		}
	}
	return best
}

// DefaultDurability returns the server-wide default ingest durability mode.
func (db *DB) DefaultDurability() wal.Durability {
	return db.cfg.Durability
}

// WALActive reports whether durable WAL mode is configured as the server default.
func (db *DB) WALActive() bool {
	return db.cfg.Durability != wal.DurabilityMemory || db.cfg.CustomWAL != nil
}

func (db *DB) hasAnyOpenWAL() bool {
	return db.cfg.CustomWAL != nil || db.localWAL.Load() != nil || db.s3WAL.Load() != nil
}

// truncateWAL computes the safe global WAL watermark across pendingApply and
// all open stores and removes WAL segments whose LastWALSeq <= safe.
func (db *DB) truncateWAL(ctx context.Context) {
	if !db.hasAnyOpenWAL() {
		return
	}
	truncateOne := func(w wal.WAL, lastAtom *atomic.Uint64) {
		if w == nil {
			return
		}
		var snapSeq uint64
		if dp, ok := w.(wal.DurableSeqProvider); ok {
			snapSeq = dp.DurableSeq()
		} else {
			snapSeq = db.core.MaxCommittedWALSeq()
		}
		if snapSeq == 0 {
			return
		}
		safe := snapSeq
		if mp := db.walTracker.MinPendingAll(); mp > 0 && mp-1 < safe {
			safe = mp - 1
		}
		if mu := db.core.MinUncommittedWALSeq(); mu > 0 && mu-1 < safe {
			safe = mu - 1
		}
		if safe == 0 || safe <= lastAtom.Load() {
			return
		}
		if err := w.TruncateBefore(ctx, safe); err != nil {
			db.log.Warn("wal truncation failed", "watermark", safe, "error", err)
			return
		}
		lastAtom.Store(safe)
	}

	if lw := db.localWAL.Load(); lw != nil {
		truncateOne(lw, &db.lastLocalTruncated)
	}
	if sw := db.s3WAL.Load(); sw != nil {
		truncateOne(sw, &db.lastS3Truncated)
	}
	if db.cfg.CustomWAL != nil {
		truncateOne(db.cfg.CustomWAL, &db.lastCustomTruncated)
	}
}

func (db *DB) closeWAL(coreClosedCleanly bool) error {
	db.walMu.Lock()
	db.walClosed.Store(true)
	lw := db.localWAL.Load()
	sw := db.s3WAL.Load()
	db.walMu.Unlock()

	if coreClosedCleanly {
		// All stores flushed cleanly on Close; remove fully-materialized WAL segments.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		db.truncateWAL(ctx)
		cancel()
	}

	var errs []error
	if lw != nil {
		errs = append(errs, lw.Close())
	}
	if sw != nil {
		errs = append(errs, sw.Close())
	}
	if db.cfg.CustomWAL != nil {
		errs = append(errs, db.cfg.CustomWAL.Close())
	}
	return errors.Join(errs...)
}

// AppendWithDurability appends NDJSON/raw lines to index under durability mode
// dur. When dur == DurabilityMemory, zero WAL code runs on the hot path.
func (db *DB) AppendWithDurability(
	ctx context.Context,
	index string,
	lines []byte,
	in colstore.Intake,
	dur wal.Durability,
) (colstore.Appended, uint64, error) {
	if dur == wal.DurabilityMemory {
		done, err := db.appendRows(ctx, index, lines, in)
		return done, 0, err
	}
	if index == "" {
		index = DefaultSource
	}
	if len(lines) == 0 {
		return colstore.Appended{}, 0, nil
	}
	if err := db.precheckDurableWrite(index, len(lines), func() int64 { return colstore.UnprocessedLines(lines) }); err != nil {
		return colstore.Appended{Unprocessed: colstore.UnprocessedLines(lines)}, 0, err
	}

	if err := db.core.AdmitIngest(ctx); err != nil {
		done := colstore.Appended{Unprocessed: colstore.UnprocessedLines(lines)}
		db.core.RecordIngest(index, done.IngestTotals(len(lines)))
		return done, 0, err
	}
	w, err := db.ensureWAL(ctx, dur)
	if err != nil {
		return colstore.Appended{Unprocessed: colstore.UnprocessedLines(lines)}, 0, db.writeError(err)
	}

	at := time.Now().UnixNano()
	since := in.Since
	if since == 0 {
		since = db.core.ResolveRetentionSince(index, at)
	}
	effectiveIn := colstore.Intake{Text: in.Text, Since: since, TrackExpired: in.TrackExpired}

	asyncWAL, hasAsync := w.(wal.AsyncAppender)
	shredOpts, partWidth, canPreShred := db.core.ShredOptions(index)

	var (
		total      colstore.Appended
		maxSeq     uint64
		rest       = lines
		lineOffset int
	)
	for len(rest) > 0 {
		chunk := rest
		if len(chunk) > walMaxChunkBytes {
			if nl := bytes.IndexByte(chunk[walMaxChunkBytes:], '\n'); nl >= 0 {
				chunk = chunk[:walMaxChunkBytes+nl+1]
			}
		}
		rec := wal.Record{
			Index: index,
			AtNS:  at,
			Text:  in.Text,
			Since: since,
			Lines: chunk,
		}
		if dur == wal.DurabilityS3Durable && hasAsync && canPreShred && len(chunk) >= 8<<10 {
			seq, waitDurable, werr := asyncWAL.Stage(ctx, rec)
			if werr != nil {
				total.Unprocessed += colstore.UnprocessedLines(rest)
				return total, maxSeq, db.writeError(werr)
			}
			// Overlap pure-CPU NDJSON shredding on this core with the background
			// WAL fdatasync / S3 PUT; rows never touch Store until waitDurable succeeds.
			b := shred.Get(shredOpts)
			cutoff := walPartitionCutoff(since, partWidth)
			var errs []shred.LineError
			var expired int
			var expiredLines []int
			if in.TrackExpired {
				errs, expired, expiredLines = b.AddNDJSONTrackExpired(chunk, at, shred.Intake{Text: in.Text, Since: cutoff}, nil, nil)
			} else {
				errs, expired = b.AddNDJSON(chunk, at, shred.Intake{Text: in.Text, Since: cutoff}, nil)
			}
			if werr := waitDurable(); werr != nil {
				shred.Put(b)
				total.Unprocessed += colstore.UnprocessedLines(rest)
				return total, maxSeq, db.writeError(werr)
			}
			var done colstore.Appended
			var aerr error
			if b.Rows > 0 {
				done, aerr = db.core.AppendBatchWithSeq(ctx, index, b, since, seq)
			}
			shred.Put(b)
			db.walTracker.Complete(index, seq)
			total.Rows += done.Rows
			total.Rejected += int64(len(errs))
			total.Expired += int64(expired) + done.Expired
			total.Unprocessed += done.Unprocessed
			if in.TrackExpired {
				for _, idx := range expiredLines {
					total.ExpiredLines = append(total.ExpiredLines, lineOffset+idx)
				}
				lineOffset += int(done.Rows) + len(errs) + expired + int(done.Expired)
			}
			if seq > maxSeq {
				maxSeq = seq
			}
			if exp := int64(expired) + done.Expired; exp > 0 {
				db.expired.Add(exp)
			}
			if aerr != nil {
				panicerr.ReportAll(db.log, "ingest panicked", aerr, "index", index)
				total.Unprocessed += colstore.UnprocessedLines(rest[len(chunk):])
				return total, maxSeq, db.writeError(aerr)
			}
			rest = rest[len(chunk):]
			continue
		}

		seq, werr := w.Append(ctx, rec)
		if werr != nil {
			total.Unprocessed += colstore.UnprocessedLines(rest)
			return total, maxSeq, db.writeError(werr)
		}
		done, aerr := db.core.AppendRowsWithSeq(ctx, index, chunk, at, effectiveIn, seq)
		db.walTracker.Complete(index, seq)
		total.Rows += done.Rows
		total.Rejected += done.Rejected
		total.Expired += done.Expired
		total.Unprocessed += done.Unprocessed
		if in.TrackExpired {
			for _, idx := range done.ExpiredLines {
				total.ExpiredLines = append(total.ExpiredLines, lineOffset+idx)
			}
			lineOffset += int(done.Rows + done.Rejected + done.Expired)
		}
		if seq > maxSeq {
			maxSeq = seq
		}
		if done.Expired > 0 {
			db.expired.Add(done.Expired)
		}
		if aerr != nil {
			panicerr.ReportAll(db.log, "ingest panicked", aerr, "index", index)
			total.Unprocessed += colstore.UnprocessedLines(rest[len(chunk):])
			return total, maxSeq, db.writeError(aerr)
		}
		rest = rest[len(chunk):]
	}
	return total, maxSeq, nil
}

func walPartitionCutoff(t, width int64) int64 {
	if width <= 0 || t == 0 {
		return 0
	}
	start := t - t%width
	if t < 0 && t%width != 0 {
		start -= width
	}
	return start
}

// DurableIndexInput pairs an index name and NDJSON payload for multi-index
// atomic group-commit batching (used by ES _bulk and Splunk HEC).
type DurableIndexInput struct {
	Index        string
	Lines        []byte
	Text         bool
	TrackExpired bool
}

// AppendMultiWithDurability commits multiple index payloads from one request
// into a single WAL batch before applying them to their stores.
func (db *DB) AppendMultiWithDurability(
	ctx context.Context,
	inputs []DurableIndexInput,
	dur wal.Durability,
) ([]colstore.Appended, uint64, error) {
	if len(inputs) == 0 {
		return nil, 0, nil
	}
	if len(inputs) == 1 {
		done, seq, err := db.AppendWithDurability(ctx, inputs[0].Index, inputs[0].Lines, colstore.Intake{
			Text:         inputs[0].Text,
			TrackExpired: inputs[0].TrackExpired,
		}, dur)
		return []colstore.Appended{done}, seq, err
	}
	if dur == wal.DurabilityMemory {
		results := make([]colstore.Appended, len(inputs))
		for i, in := range inputs {
			done, err := db.appendRows(ctx, in.Index, in.Lines, colstore.Intake{
				Text:         in.Text,
				TrackExpired: in.TrackExpired,
			})
			results[i] = done
			if err != nil {
				return results, 0, err
			}
		}
		return results, 0, nil
	}

	at := time.Now().UnixNano()
	recs := make([]wal.Record, len(inputs))
	for i, in := range inputs {
		index := in.Index
		if index == "" {
			index = DefaultSource
		}
		if err := db.precheckDurableWrite(index, len(in.Lines), func() int64 { return colstore.UnprocessedLines(in.Lines) }); err != nil {
			return nil, 0, err
		}
		recs[i] = wal.Record{
			Index: index,
			AtNS:  at,
			Text:  in.Text,
			Since: db.core.ResolveRetentionSince(index, at),
			Lines: in.Lines,
		}
	}

	if err := db.core.AdmitIngest(ctx); err != nil {
		results := make([]colstore.Appended, len(recs))
		for i, rec := range recs {
			results[i] = colstore.Appended{Unprocessed: colstore.UnprocessedLines(rec.Lines)}
			db.core.RecordIngest(rec.Index, results[i].IngestTotals(len(rec.Lines)))
		}
		return results, 0, err
	}
	w, err := db.ensureWAL(ctx, dur)
	if err != nil {
		return nil, 0, db.writeError(err)
	}

	var seqs []uint64
	if ba, ok := w.(wal.BatchAppender); ok {
		seqs, err = ba.AppendBatch(ctx, recs)
		if err != nil {
			return nil, 0, db.writeError(err)
		}
	} else {
		seqs = make([]uint64, len(recs))
		for i := range recs {
			seqs[i], err = w.Append(ctx, recs[i])
			if err != nil {
				for j := 0; j < i; j++ {
					db.walTracker.Complete(recs[j].Index, seqs[j])
				}
				return nil, 0, db.writeError(err)
			}
		}
	}

	results := make([]colstore.Appended, len(recs))
	var maxSeq uint64
	var firstErr error
	for i, rec := range recs {
		seq := seqs[i]
		if seq > maxSeq {
			maxSeq = seq
		}
		done, aerr := db.core.AppendRowsWithSeq(ctx, rec.Index, rec.Lines, rec.AtNS, colstore.Intake{
			Text:         rec.Text,
			Since:        rec.Since,
			TrackExpired: inputs[i].TrackExpired,
		}, seq)
		db.walTracker.Complete(rec.Index, seq)
		results[i] = done
		if done.Expired > 0 {
			db.expired.Add(done.Expired)
		}
		if aerr != nil {
			panicerr.ReportAll(db.log, "ingest panicked", aerr, "index", rec.Index)
			if firstErr == nil {
				firstErr = db.writeError(aerr)
			}
		}
	}
	return results, maxSeq, firstErr
}

// AppendBatchWithDurability commits a pre-shredded batch (e.g. OTLP logs) to
// the WAL as NDJSON before copying the already-shredded batch directly into
// colstore.Store. When dur == DurabilityMemory, zero WAL code runs.
func (db *DB) AppendBatchWithDurability(
	ctx context.Context,
	index string,
	b *shred.Batch,
	dur wal.Durability,
) (colstore.Appended, uint64, error) {
	if dur == wal.DurabilityMemory {
		done, err := db.AppendBatch(ctx, index, b)
		return done, 0, err
	}
	if index == "" {
		index = DefaultSource
	}
	if b == nil || b.Rows == 0 {
		return colstore.Appended{}, 0, nil
	}
	if err := db.precheckDurableWrite(index, b.Bytes, func() int64 { return int64(b.Rows) }); err != nil {
		return colstore.Appended{Unprocessed: int64(b.Rows)}, 0, err
	}

	if err := db.core.AdmitIngest(ctx); err != nil {
		done := colstore.Appended{Unprocessed: int64(b.Rows)}
		db.core.RecordIngest(index, done.IngestTotals(b.Bytes))
		return done, 0, err
	}
	w, err := db.ensureWAL(ctx, dur)
	if err != nil {
		return colstore.Appended{Unprocessed: int64(b.Rows)}, 0, db.writeError(err)
	}

	at := time.Now().UnixNano()
	since := db.core.ResolveRetentionSince(index, at)

	bp := walBatchBufPool.Get().(*[]byte)
	ndjsonLines := shred.AppendBatchNDJSON((*bp)[:0], b)
	seq, werr := w.Append(ctx, wal.Record{
		Index: index,
		AtNS:  at,
		Text:  false,
		Since: since,
		Lines: ndjsonLines,
	})
	if cap(ndjsonLines) <= 4<<20 {
		*bp = ndjsonLines[:0]
		walBatchBufPool.Put(bp)
	}
	if werr != nil {
		return colstore.Appended{Unprocessed: int64(b.Rows)}, 0, db.writeError(werr)
	}

	done, aerr := db.core.AppendBatchWithSeq(ctx, index, b, since, seq)
	db.walTracker.Complete(index, seq)
	if aerr != nil {
		panicerr.ReportAll(db.log, "ingest panicked", aerr, "index", index)
	}
	if done.Expired > 0 {
		db.expired.Add(done.Expired)
	}
	return done, seq, db.writeError(aerr)
}

func (db *DB) precheckDurableWrite(index string, rawBytes int, unprocessed func() int64) error {
	if err := db.core.CanWriteIndex(index); err != nil {
		return err
	}
	if db.pressure.Load() != nil {
		done := colstore.Appended{Unprocessed: unprocessed()}
		db.core.RecordIngest(index, done.IngestTotals(rawBytes))
		return ErrLowSpace
	}
	if db.cfg.StorageMode == colstore.StorageModeS3Primary && db.cfg.StagingMaxBytes > 0 &&
		(db.core.StagingFull() || db.core.StagingBacklogBytes() >= db.cfg.StagingMaxBytes) {
		done := colstore.Appended{Unprocessed: unprocessed()}
		db.core.RecordIngest(index, done.IngestTotals(rawBytes))
		return colstore.ErrStagingFull
	}
	return nil
}
