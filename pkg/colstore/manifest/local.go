package manifest

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// LocalManifestName is the local POSIX LXMF v1 append-only manifest filename.
	LocalManifestName = "MANIFEST"
	// LocalEndMarkName is the dual-slot end-mark filename guarding against lost manifest records.
	LocalEndMarkName = LocalManifestName + ".end"
	// DefaultLocalRewriteAfter is the default record threshold for compacting a local MANIFEST.
	DefaultLocalRewriteAfter = 1024

	endMarkSize = 16
)

var lxmfMagicBytes = [4]byte{'L', 'X', 'M', 'F'}

// EndMark records how far a local LXMF v1 manifest reached: the byte size of
// its valid records and the HeaderCRC32C of its first record, which
// distinguishes a rewritten manifest from the log it replaced.
type EndMark struct {
	Size  int64
	First uint32
}

// Bytes encodes m into a 16-byte little-endian CRC32C-checked slot.
func (m EndMark) Bytes() []byte {
	b := make([]byte, endMarkSize)
	binary.LittleEndian.PutUint64(b[0:], uint64(m.Size))
	binary.LittleEndian.PutUint32(b[8:], m.First)
	binary.LittleEndian.PutUint32(b[12:], crc32.Checksum(b[:12], castagnoli))

	return b
}

// ReadEndMark compares the manifest described by log against the end-mark slots
// in path. It returns the matching slot index (>= 0) when the manifest is
// proven whole, -1 when no mark speaks of it, and ErrCorrupt when the manifest
// is shorter than a mark claiming records for it.
func ReadEndMark(path string, log EndMark) (int, error) {
	data, err := os.ReadFile(filepath.Join(path, LocalEndMarkName))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, err
	}
	slot := -1
	for i := 0; len(data) >= (i+1)*endMarkSize; i++ {
		b := data[i*endMarkSize:]
		if crc32.Checksum(b[:12], castagnoli) != binary.LittleEndian.Uint32(b[12:]) {
			continue
		}
		size := int64(binary.LittleEndian.Uint64(b[0:]))
		first := binary.LittleEndian.Uint32(b[8:])
		switch {
		case size > log.Size && (first == log.First || log.Size == 0):
			return 0, fmt.Errorf("%w: %d bytes of records are left of %d", ErrCorrupt, log.Size, size)
		case first == log.First || size == 0:
			slot = i
		}
	}

	return slot, nil
}

// TornAppend reports whether tail (which did not validate as a complete LXMF v1
// record) matches what a crash mid-append leaves behind: all zeros, a partial
// header beginning with the LXMF magic prefix (< 104 bytes), or a valid
// HeaderCRC32C header whose payload was cut short before EOF with no complete
// record embedded later in tail. Any bit-flip or mid-log damage returns false.
func TornAppend(tail []byte) bool {
	if len(tail) == 0 || len(bytes.TrimLeft(tail, "\x00")) == 0 {
		return true
	}
	if len(tail) < HeaderSize {
		if len(tail) < len(lxmfMagicBytes) {
			return bytes.Equal(tail, lxmfMagicBytes[:len(tail)])
		}

		return bytes.Equal(tail[:4], lxmfMagicBytes[:])
	}
	h, err := DecodeHeader(tail)
	if err != nil {
		return false
	}
	total := HeaderSize + int(h.PayloadLen) + TrailerSize
	if total <= len(tail) {
		// All payload bytes were present, so WholeRecord failed due to
		// PayloadCRC32C corruption rather than truncation.
		return false
	}
	for at := 1; at <= len(tail)-MinRecordSize; at++ {
		if _, ok := WholeRecord(tail[at:]); ok {
			return false
		}
	}

	return true
}

type orderedPart struct {
	entry PartEntry
	order int
}

// ParseLog decodes a concatenated local LXMF v1 manifest log into a
// materialized Snapshot preserving live part addition order, along with the
// number of valid records and the exact valid byte length. Trailing torn-append
// bytes are tolerated and excluded from valid.
func ParseLog(data []byte) (snap Snapshot, records, valid int, err error) {
	liveIdx := make(map[string]int)
	var parts []PartEntry
	hasDead := false
	var pendingGC map[string]RetiredEntry
	var extensions []Extension
	snap.NextRunID = 1

	// Share one stringArena and a small reusable scratch slice across all
	// records in the log so replaying hundreds of single-part records incurs
	// O(1) allocations and checks each record's CRC32C exactly once.
	arena := newStringArena(min(len(data)/2+128, maxInitialArenaCap))
	var partScratch [8]PartEntry

	for valid < len(data) {
		rem := data[valid:]
		h, herr := DecodeHeader(rem)
		if herr != nil {
			if !TornAppend(rem) {
				return Snapshot{}, 0, 0, fmt.Errorf("%w: record %d is damaged", ErrCorrupt, records)
			}

			break
		}
		payloadEnd := HeaderSize + int(h.PayloadLen)
		recLen := payloadEnd + TrailerSize
		if recLen > len(rem) {
			if !TornAppend(rem) {
				return Snapshot{}, 0, 0, fmt.Errorf("%w: record %d is damaged", ErrCorrupt, records)
			}

			break
		}
		wirePayload := rem[HeaderSize:payloadEnd]
		if crc32.Checksum(wirePayload, castagnoli) != binary.LittleEndian.Uint32(rem[payloadEnd:]) {
			return Snapshot{}, 0, 0, fmt.Errorf("%w: record %d is damaged", ErrCorrupt, records)
		}

		var rec DeltaRecord
		var decErr error
		if h.Flags&(FlagZstdPayload|FlagColumnarPayload) == 0 {
			rec = DeltaRecord{
				Seq:             h.Seq,
				ParentSeq:       h.ParentSeq,
				WriterEpoch:     h.WriterEpoch,
				WriterID:        h.WriterID,
				CommitNonce:     h.CommitNonce,
				CommittedAtMs:   h.CommittedAtMs,
				WALWatermarkSeq: h.WALWatermarkSeq,
				GCWatermarkSeq:  h.GCWatermarkSeq,
				NextRunID:       h.NextRunID,
				IsCheckpoint:    h.Flags&FlagCheckpoint != 0,
				IsFenceOnly:     h.Flags&FlagFenceOnly != 0,
			}
			decErr = decodePayloadRowMajorWithArena(wirePayload, &rec, &arena, partScratch[:])
		} else {
			rec, _, decErr = DecodeRecordPrefixWithPool(rem[:recLen], nil)
		}
		if decErr != nil {
			return Snapshot{}, 0, 0, fmt.Errorf("%w: record %d: %w", ErrCorrupt, records, decErr)
		}
		if rec.IsCheckpoint {
			clear(liveIdx)
			parts = parts[:0]
			hasDead = false
			if pendingGC != nil {
				clear(pendingGC)
			}
			extensions = nil
		}
		for i := range rec.Add {
			p := rec.Add[i]
			if prev, exists := liveIdx[p.Key]; exists {
				parts[prev].Key = ""
				hasDead = true
			}
			liveIdx[p.Key] = len(parts)
			parts = append(parts, p)
			if p.Run >= snap.NextRunID {
				snap.NextRunID = p.Run + 1
			}
		}
		for i := range rec.Remove {
			r := rec.Remove[i]
			if idx, ok := liveIdx[r.Key]; ok {
				parts[idx].Key = ""
				delete(liveIdx, r.Key)
				hasDead = true
			}
			if r.Location == LocationS3 {
				if pendingGC == nil {
					pendingGC = make(map[string]RetiredEntry)
				}
				pendingGC[r.Key] = r
			}
		}
		for i := range rec.PendingGC {
			r := rec.PendingGC[i]
			if pendingGC == nil {
				pendingGC = make(map[string]RetiredEntry)
			}
			pendingGC[r.Key] = r
		}
		for _, k := range rec.PurgedGCKeys {
			delete(pendingGC, k)
		}
		if rec.Seq > snap.Seq {
			snap.Seq = rec.Seq
		}
		if rec.WriterEpoch > snap.WriterEpoch {
			snap.WriterEpoch = rec.WriterEpoch
		}
		if rec.WALWatermarkSeq > snap.WALWatermarkSeq {
			snap.WALWatermarkSeq = rec.WALWatermarkSeq
		}
		if rec.GCWatermarkSeq > snap.GCWatermarkSeq {
			snap.GCWatermarkSeq = rec.GCWatermarkSeq
		}
		if rec.NextRunID > snap.NextRunID {
			snap.NextRunID = rec.NextRunID
		}
		if len(rec.Extensions) > 0 {
			extensions = append(extensions, rec.Extensions...)
		}
		valid += recLen
		records++
	}

	if hasDead {
		n := 0
		for i := range parts {
			if parts[i].Key != "" {
				parts[n] = parts[i]
				n++
			}
		}
		parts = parts[:n]
	}
	if len(parts) > 0 {
		snap.Parts = parts
	}
	if len(pendingGC) > 0 {
		keys := slices.Sorted(maps.Keys(pendingGC))
		snap.PendingGC = make([]RetiredEntry, len(keys))
		for i, k := range keys {
			snap.PendingGC[i] = pendingGC[k]
		}
	}
	snap.Extensions = extensions

	return snap, records, valid, nil
}

// LocalOptions configures a LocalStore backed by a POSIX directory.
type LocalOptions struct {
	Dir          string
	RewriteAfter int
	SyncFile     func(*os.File) error
	Clock        func() time.Time
}

// LocalStore implements Store over a local POSIX directory using concatenated
// LXMF v1 records in MANIFEST with dual-slot MANIFEST.end protection.
type LocalStore struct {
	dir          string
	rewriteAfter int
	syncFile     func(*os.File) error
	clock        func() time.Time
	writerID     [16]byte

	mu         sync.Mutex
	opened     bool
	closed     bool
	failed     atomic.Pointer[error]
	log        *os.File
	end        *os.File
	slot       int
	size       int64
	first      uint32
	records    int
	seq        uint64
	epoch      uint64
	walSeq     uint64
	gcSeq      uint64
	nextRunID  uint64
	live       map[string]orderedPart
	nextOrder  int
	pendingGC  map[string]RetiredEntry
	extensions []Extension
	history    []DeltaRecord
}

var _ Store = (*LocalStore)(nil)

// NewLocalStore constructs a LocalStore for opts.Dir. Call Open before Commit.
func NewLocalStore(opts LocalOptions) *LocalStore {
	rewriteAfter := opts.RewriteAfter
	if rewriteAfter <= 0 {
		rewriteAfter = DefaultLocalRewriteAfter
	}
	syncFn := opts.SyncFile
	if syncFn == nil {
		syncFn = (*os.File).Sync
	}
	clockFn := opts.Clock
	if clockFn == nil {
		clockFn = time.Now
	}

	return &LocalStore{
		dir:          opts.Dir,
		rewriteAfter: rewriteAfter,
		syncFile:     syncFn,
		clock:        clockFn,
		writerID:     NewUUIDv7(),
		live:         make(map[string]orderedPart),
		pendingGC:    make(map[string]RetiredEntry),
		nextRunID:    1,
	}
}

// Open opens or creates MANIFEST and MANIFEST.end in the configured directory,
// verifies checksums and end marks, trims any torn append, and returns the
// materialized Snapshot.
func (s *LocalStore) Open(ctx context.Context) (Snapshot, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return Snapshot{}, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return Snapshot{}, ErrClosed
	}
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return Snapshot{}, err
	}

	file := filepath.Join(s.dir, LocalManifestName)
	data, err := os.ReadFile(file)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return Snapshot{}, err
	}

	snap, records, valid, err := ParseLog(data)
	if err != nil {
		return Snapshot{}, err
	}
	var first uint32
	if valid > 0 {
		first = HeaderCRC(data[:valid])
	}
	slot, err := ReadEndMark(s.dir, EndMark{Size: int64(valid), First: first})
	if err != nil {
		return Snapshot{}, err
	}
	if valid < len(data) {
		if err := os.Truncate(file, int64(valid)); err != nil {
			return Snapshot{}, err
		}
	}

	logFile, err := os.OpenFile(file, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		return Snapshot{}, err
	}
	endFile, err := os.OpenFile(filepath.Join(s.dir, LocalEndMarkName), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		_ = logFile.Close()

		return Snapshot{}, err
	}

	s.log = logFile
	s.end = endFile
	s.slot = max(slot, 0)
	s.size = int64(valid)
	s.first = first
	s.records = records
	s.seq = snap.Seq
	s.epoch = snap.WriterEpoch + 1
	s.walSeq = snap.WALWatermarkSeq
	s.gcSeq = snap.GCWatermarkSeq
	s.nextRunID = max(snap.NextRunID, 1)
	clear(s.live)
	s.nextOrder = 0
	for _, p := range snap.Parts {
		s.nextOrder++
		s.live[p.Key] = orderedPart{entry: p, order: s.nextOrder}
	}
	clear(s.pendingGC)
	for _, r := range snap.PendingGC {
		s.pendingGC[r.Key] = r
	}
	s.extensions = compactExtensions(snap.Extensions)
	s.opened = true
	s.markLocked(s.slot, EndMark{Size: s.size, First: s.first})
	if s.records > s.rewriteAfter {
		_ = s.rewriteLocked()
	}

	snap.WriterEpoch = s.epoch

	return snap, nil
}

// Commit encodes delta as an LXMF v1 record, appends and syncs it to MANIFEST,
// and compacts MANIFEST into a single checkpoint record once records exceed
// RewriteAfter.
func (s *LocalStore) Commit(ctx context.Context, delta CommitDelta) (uint64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrClosed
	}
	if failed := s.failed.Load(); failed != nil {
		return 0, *failed
	}
	if !s.opened {
		return 0, fmt.Errorf("%w: store not opened", ErrCorrupt)
	}

	nextSeq := s.seq + 1
	nextRun := max(s.nextRunID, delta.NextRunID)
	for _, p := range delta.Add {
		if p.Run >= nextRun {
			nextRun = p.Run + 1
		}
	}
	walSeq := max(s.walSeq, delta.WALWatermarkSeq)
	gcSeq := max(s.gcSeq, delta.GCWatermarkSeq)

	rec := DeltaRecord{
		Seq:             nextSeq,
		ParentSeq:       s.seq,
		WriterEpoch:     s.epoch,
		WriterID:        s.writerID,
		CommitNonce:     NewUUIDv7(),
		CommittedAtMs:   s.clock().UTC().UnixMilli(),
		WALWatermarkSeq: walSeq,
		GCWatermarkSeq:  gcSeq,
		NextRunID:       nextRun,
		IsFenceOnly:     delta.IsFenceOnly,
		Add:             delta.Add,
		Remove:          delta.Remove,
		PurgedGCKeys:    delta.PurgedGCKeys,
		Extensions:      delta.Extensions,
	}

	encoded, err := EncodeRecord(nil, &rec, false)
	if err != nil {
		return 0, err
	}
	if err := s.appendLocked(encoded); err != nil {
		return 0, err
	}

	s.seq = nextSeq
	s.walSeq = walSeq
	s.gcSeq = gcSeq
	s.nextRunID = nextRun
	for _, p := range delta.Add {
		s.nextOrder++
		s.live[p.Key] = orderedPart{entry: p, order: s.nextOrder}
	}
	for _, r := range delta.Remove {
		delete(s.live, r.Key)
		if r.Location == LocationS3 {
			s.pendingGC[r.Key] = r
		}
	}
	for _, k := range delta.PurgedGCKeys {
		delete(s.pendingGC, k)
	}
	if len(delta.Extensions) > 0 {
		s.extensions = compactExtensions(append(s.extensions, delta.Extensions...))
	}
	s.history = append(s.history, rec)
	if len(s.history) > s.rewriteAfter {
		s.history = s.history[len(s.history)-s.rewriteAfter:]
	}
	if s.records > s.rewriteAfter {
		_ = s.rewriteLocked()
	}

	return nextSeq, nil
}

// Poll returns committed DeltaRecords with Seq > sinceSeq.
func (s *LocalStore) Poll(ctx context.Context, sinceSeq uint64) ([]DeltaRecord, uint64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, 0, ErrClosed
	}
	var out []DeltaRecord
	for _, rec := range s.history {
		if rec.Seq > sinceSeq {
			out = append(out, rec)
		}
	}

	return out, s.seq, nil
}

// Epoch returns the active WriterEpoch for this store.
func (s *LocalStore) Epoch() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.epoch
}

// Close closes the underlying MANIFEST and MANIFEST.end descriptors.
func (s *LocalStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var errs []error
	if s.end != nil {
		errs = append(errs, s.end.Close())
	}
	if s.log != nil {
		errs = append(errs, s.log.Close())
	}

	return errors.Join(errs...)
}

func (s *LocalStore) markLocked(slot int, m EndMark) {
	if s.end != nil {
		_, _ = s.end.WriteAt(m.Bytes(), int64(slot)*endMarkSize)
	}
}

func (s *LocalStore) appendLocked(record []byte) error {
	_, err := s.log.Write(record)
	if err == nil {
		err = s.syncFile(s.log)
	}
	if err == nil {
		if s.size == 0 {
			s.first = HeaderCRC(record)
		}
		s.records++
		s.size += int64(len(record))
		s.markLocked(s.slot, EndMark{Size: s.size, First: s.first})

		return nil
	}
	undo := s.log.Truncate(s.size)
	if undo == nil {
		undo = s.syncFile(s.log)
	}
	if undo != nil {
		failure := fmt.Errorf("manifest: local write failed and rollback failed: %w", err)
		s.failed.Store(&failure)
	}

	return err
}

func (s *LocalStore) rewriteLocked() error {
	ordered := make([]orderedPart, 0, len(s.live))
	for _, op := range s.live {
		ordered = append(ordered, op)
	}
	slices.SortFunc(ordered, func(a, b orderedPart) int {
		return cmp.Compare(a.order, b.order)
	})
	parts := make([]PartEntry, len(ordered))
	for i, op := range ordered {
		parts[i] = op.entry
	}
	var pending []RetiredEntry
	if len(s.pendingGC) > 0 {
		keys := slices.Sorted(maps.Keys(s.pendingGC))
		pending = make([]RetiredEntry, len(keys))
		for i, k := range keys {
			pending[i] = s.pendingGC[k]
		}
	}

	rec := DeltaRecord{
		Seq:             s.seq,
		ParentSeq:       max(uint64(0), s.seq-1),
		WriterEpoch:     s.epoch,
		WriterID:        s.writerID,
		CommitNonce:     NewUUIDv7(),
		CommittedAtMs:   s.clock().UTC().UnixMilli(),
		WALWatermarkSeq: s.walSeq,
		GCWatermarkSeq:  s.gcSeq,
		NextRunID:       s.nextRunID,
		IsCheckpoint:    true,
		Add:             parts,
		PendingGC:       pending,
		Extensions:      slices.Clone(s.extensions),
	}
	record, err := EncodeRecord(nil, &rec, false)
	if err != nil {
		return err
	}

	file := filepath.Join(s.dir, LocalManifestName)
	tmp := file + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_APPEND|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	next := EndMark{Size: int64(len(record)), First: HeaderCRC(record)}
	if _, err = f.Write(record); err == nil {
		err = s.syncFile(f)
	}
	if err == nil {
		s.markLocked(1-s.slot, next)
		if next.First == s.first {
			s.markLocked(s.slot, EndMark{Size: min(next.Size, s.size), First: s.first})
		}
		err = os.Rename(tmp, file)
	}
	if err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)

		return err
	}
	_ = s.log.Close()
	s.log, s.records, s.size = f, 1, next.Size
	s.slot, s.first = 1-s.slot, next.First
	if named, openErr := os.OpenFile(file, os.O_WRONLY|os.O_APPEND, 0o644); openErr == nil {
		_ = f.Close()
		s.log = named
	}

	return syncLocalDir(s.dir, s.syncFile)
}

// PendingGC returns a snapshot of retired manifest entries awaiting GC.
func (s *LocalStore) PendingGC() []RetiredEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pendingGC) == 0 {
		return nil
	}
	keys := slices.Sorted(maps.Keys(s.pendingGC))
	out := make([]RetiredEntry, len(keys))
	for i, k := range keys {
		out[i] = s.pendingGC[k]
	}

	return out
}

func syncLocalDir(path string, syncFn func(*os.File) error) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	err = syncFn(f)
	if cerr := f.Close(); err == nil {
		err = cerr
	}

	return err
}
