package colstore

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// ErrPartitionNotFound reports a span with no events.
var ErrPartitionNotFound = errors.New("colstore: partition not found")

// ErrPartitionExists reports a span that already has events in the target index.
var ErrPartitionExists = errors.New("colstore: partition already exists")

// ErrInvalidPartition reports a start outside the index's partition boundaries.
var ErrInvalidPartition = errors.New("colstore: invalid partition")

// PartitionStats describes the parts in a half-open span of UTC event time.
type PartitionStats struct {
	Start          time.Time `json:"start"`
	End            time.Time `json:"end"`
	Events         uint64    `json:"events"`
	Bytes          int64     `json:"bytes"`
	LocalHotBytes  int64     `json:"local_hot_bytes"`
	LocalColdBytes int64     `json:"local_cold_bytes"`
	S3Bytes        int64     `json:"s3_bytes"`
	Parts          int       `json:"parts"`
	Tier           string    `json:"tier"`
}

func (st *PartitionStats) add(h *Handle) {
	sz := int64(h.MetaSize())
	st.Events += h.MetaRows()
	st.Bytes += sz
	st.Parts++
	switch h.Entry.Location {
	case manifest.LocationLocalCold:
		st.LocalColdBytes += sz
	case manifest.LocationS3:
		st.S3Bytes += sz
	default:
		st.LocalHotBytes += sz
	}
	tiers := 0
	if st.LocalHotBytes > 0 {
		tiers++
	}
	if st.LocalColdBytes > 0 {
		tiers++
	}
	if st.S3Bytes > 0 {
		tiers++
	}
	switch {
	case tiers > 1:
		st.Tier = "mixed"
	case st.S3Bytes > 0:
		st.Tier = "s3"
	case st.LocalColdBytes > 0:
		st.Tier = "cold_local"
	default:
		st.Tier = "hot"
	}
}

func partitionID(t int64, width time.Duration) int64 {
	id := t / int64(width)
	if t%int64(width) < 0 {
		id--
	}
	return id
}

func (s *Store) span(id int64) PartitionStats {
	width := s.opts.Partition
	// The partition containing the first representable event time may
	// begin outside the range of signed Unix nanoseconds.
	var start time.Time
	if id < math.MinInt64/int64(width) {
		start = time.Unix(0, (id+1)*int64(width)).UTC().Add(-width)
	} else {
		start = time.Unix(0, id*int64(width)).UTC()
	}
	return PartitionStats{Start: start, End: start.Add(width)}
}

func (s *Store) checkPartitions(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed.Load() {
		return ErrClosed
	}
	if s.opts.Partition <= 0 {
		return fmt.Errorf("%w: index is not partitioned by time", ErrInvalidPartition)
	}
	return nil
}

// ListPartitions flushes pending rows and returns partitions in ascending order
// of start time.
func (s *Store) ListPartitions(ctx context.Context) ([]PartitionStats, error) {
	if err := s.checkPartitions(ctx); err != nil {
		return nil, err
	}
	if err := s.Sync(); err != nil {
		return nil, err
	}
	snap := s.Table().Snapshot()
	defer snap.Release()
	if s.closed.Load() {
		return nil, ErrClosed
	}
	return s.partitionStats(snap.Parts()), nil
}

// StoredPartitions returns only committed parts, in time order. Retention
// must be able to reclaim space even when a flush would fail.
func (s *Store) StoredPartitions() []PartitionStats {
	if s.opts.Partition <= 0 {
		return nil
	}
	snap := s.Table().Snapshot()
	defer snap.Release()
	return s.partitionStats(snap.Parts())
}

func (s *Store) partitionStats(parts []*Handle) []PartitionStats {
	groups := make(map[int64]*PartitionStats)
	for _, h := range parts {
		st := groups[h.Partition]
		if st == nil {
			span := s.span(h.Partition)
			st = &span
			groups[h.Partition] = st
		}
		st.add(h)
	}
	out := make([]PartitionStats, 0, len(groups))
	for _, st := range groups {
		out = append(out, *st)
	}
	slices.SortFunc(out, func(a, b PartitionStats) int { return a.Start.Compare(b.Start) })
	return out
}

// DropPartition removes the partition whose first instant is start.
func (s *Store) DropPartition(ctx context.Context, start time.Time) (PartitionStats, error) {
	return s.removePartition(ctx, start, nil)
}

// DetachPartition saves a durable copy at dest before dropping the partition.
func (s *Store) DetachPartition(ctx context.Context, start time.Time, dest string) (PartitionStats, error) {
	return s.removePartition(ctx, start, &dest)
}

func (s *Store) removePartition(ctx context.Context, start time.Time, dest *string) (PartitionStats, error) {
	s.dropping.Lock()
	defer s.dropping.Unlock()
	if err := s.checkPartitions(ctx); err != nil {
		return PartitionStats{}, err
	}
	id := partitionID(start.UnixNano(), s.opts.Partition)
	if start.Before(time.Unix(0, math.MinInt64)) {
		id = partitionID(math.MinInt64, s.opts.Partition)
	}
	st := s.span(id)
	if !st.Start.Equal(start) {
		return PartitionStats{}, fmt.Errorf("%w: %s is not a partition start", ErrInvalidPartition, start.Format(time.RFC3339Nano))
	}
	// Drop fences appends through publication. Detach takes this fence
	// only after copying the initial parts, to include any late arrivals.
	if dest == nil {
		s.appending.Lock()
		defer s.appending.Unlock()
	}
	if err := s.Sync(); err != nil {
		return PartitionStats{}, err
	}
	resume := s.pauseMerges(ctx, func(p int64) bool { return p == id })
	defer resume()
	if err := ctx.Err(); err != nil {
		return PartitionStats{}, err
	}
	first := s.partitionSnapshot(id)
	defer first.Release()
	if len(first.Parts()) == 0 {
		return PartitionStats{}, ErrPartitionNotFound
	}
	if dest == nil {
		started := time.Now()
		dropped, err := s.dropParts(id, first.Parts())
		s.emitPartitionEvent("retention_drop", dropped, time.Since(started), err)
		return dropped, err
	}
	return s.detachParts(ctx, id, *dest, first)
}

// partitionSnapshot pins only the requested partition, so that merges in
// other partitions can reclaim their inputs throughout an archive copy.
func (s *Store) partitionSnapshot(id int64) *Snapshot {
	snap := s.Table().Snapshot()
	defer snap.Release()
	var parts []*Handle
	for _, h := range snap.Parts() {
		if h.Partition == id {
			parts = append(parts, h)
		}
	}
	return keep(parts)
}

// detachParts runs with merges paused for id. Its set of parts can only
// grow, even if other partitions are being flushed and merged.
func (s *Store) detachParts(ctx context.Context, id int64, dest string, first *Snapshot) (PartitionStats, error) {
	w, err := s.beginPartitionArchive(dest, id)
	if err != nil {
		return PartitionStats{}, err
	}
	defer w.close()
	if err := w.add(ctx, first.Parts()); err != nil {
		return PartitionStats{}, err
	}
	copied := make(map[*Handle]struct{}, len(first.Parts()))
	for _, h := range first.Parts() {
		copied[h] = struct{}{}
	}

	s.appending.Lock()
	defer s.appending.Unlock()
	if err := s.Sync(); err != nil {
		return PartitionStats{}, err
	}
	final := s.partitionSnapshot(id)
	defer final.Release()
	var arrivals []*Handle
	for _, h := range final.Parts() {
		if _, ok := copied[h]; !ok {
			arrivals = append(arrivals, h)
		}
	}
	if err := w.add(ctx, arrivals); err != nil {
		return PartitionStats{}, err
	}
	if err := w.publish(ctx); err != nil {
		return PartitionStats{}, err
	}
	return s.dropParts(id, final.Parts())
}

func (s *Store) dropParts(id int64, old []*Handle) (PartitionStats, error) {
	st := s.span(id)
	for _, h := range old {
		st.add(h)
	}
	if _, err := s.dir.Commit(nil, old); err != nil {
		return PartitionStats{}, err
	}
	s.mu.Lock()
	delete(s.arrived, id)
	delete(s.coldQuietSince, id)
	s.mu.Unlock()
	s.countRuns()
	return st, nil
}

// AttachPartition copies an archive into an empty span. All of its parts
// become visible together, and the source archive remains reusable.
func (s *Store) AttachPartition(ctx context.Context, src string) (PartitionStats, error) {
	s.dropping.Lock()
	defer s.dropping.Unlock()
	if err := s.checkPartitions(ctx); err != nil {
		return PartitionStats{}, err
	}
	id, files, err := s.readPartitionArchive(ctx, src)
	if err != nil {
		return PartitionStats{}, err
	}
	defer func() {
		for _, pf := range files {
			pf.Abort()
		}
	}()
	// Copying and validation run alongside ingest. Fence new writes only
	// to check for a conflict (including buffered rows) and publish.
	s.appending.Lock()
	defer s.appending.Unlock()
	if err := s.Sync(); err != nil {
		return PartitionStats{}, err
	}
	if s.hasPartition(id) {
		return PartitionStats{}, ErrPartitionExists
	}
	if err := ctx.Err(); err != nil {
		return PartitionStats{}, err
	}
	// There are no input runs for a merge in this span. Reserve it until
	// all newly published handles have been counted.
	resume := s.pauseMerges(ctx, func(p int64) bool { return p == id })
	defer resume()
	add := files
	files = nil // Commit owns the files, including recovery after a failed write.
	handles, err := s.dir.Commit(add, nil)
	if err != nil {
		return PartitionStats{}, err
	}
	st := s.span(id)
	for _, h := range handles {
		st.add(h)
	}
	s.noteArrival(add)
	s.countRuns()
	return st, nil
}

func (s *Store) hasPartition(id int64) bool {
	snap := s.Table().Snapshot()
	defer snap.Release()
	return slices.ContainsFunc(snap.Parts(), func(h *Handle) bool { return h.Partition == id })
}

// ErrInvalidTier reports an unsupported partition storage tier target.
var ErrInvalidTier = errors.New("colstore: invalid target tier")

// MoveFileFunc streams srcPath into dst (an open staging .tmp file), verifies
// that exactly expectedSize bytes were copied, and returns the Castagnoli
// CRC32C checksum of the copied bytes.
type MoveFileFunc func(ctx context.Context, dst *os.File, srcPath string, expectedSize int64) (uint32, error)

// MoveTestHooks lets fault-injection tests interrupt MovePartition at exact
// crash boundaries around the manifest commit.
type MoveTestHooks struct {
	BeforeManifestCommit    func() error
	AfterS3ManifestCommit   func() error
	AfterManifestCommit     func() error
	KeepStagedOnBeforeError bool
}

// MoveOptions customizes MovePartition I/O buffering/rate limiting and test hooks.
type MoveOptions struct {
	CopyFile   MoveFileFunc
	UploadFile UploadFileFunc
	OnMoved    func(moved PartitionStats)
	Hooks      *MoveTestHooks
}

const defaultMoveCopyBufSize = 4 << 20

var (
	moveCopyBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, defaultMoveCopyBufSize)
			return &b
		},
	}
	moveCRCTable = crc32.MakeTable(crc32.Castagnoli)
)

// MovePartition atomically moves the committed parts of the partition starting
// at start to target (LocationLocal, LocationLocalCold, or LocationS3) without
// holding appending or blocking concurrent queries.
func (s *Store) MovePartition(ctx context.Context, start time.Time, target manifest.Location, opts ...MoveOptions) (PartitionStats, error) {
	started := time.Now()
	if target != manifest.LocationLocal && target != manifest.LocationLocalCold && target != manifest.LocationS3 {
		return PartitionStats{}, fmt.Errorf("%w: unsupported location %d", ErrInvalidTier, target)
	}
	s.dropping.Lock()
	defer s.dropping.Unlock()
	if err := s.checkPartitions(ctx); err != nil {
		return PartitionStats{}, err
	}
	if target == manifest.LocationLocalCold && s.dir.ColdPath() == "" {
		return PartitionStats{}, ErrColdVolumeNotConfigured
	}
	if target == manifest.LocationS3 && (s.dir.objStore == nil || s.dir.s3Manifest == nil) {
		return PartitionStats{}, ErrS3Unavailable
	}
	if target != manifest.LocationS3 && s.dir.ColdUnavailable() {
		return PartitionStats{}, ErrColdVolumeUnavailable
	}

	id := partitionID(start.UnixNano(), s.opts.Partition)
	if start.Before(time.Unix(0, math.MinInt64)) {
		id = partitionID(math.MinInt64, s.opts.Partition)
	}
	st := s.span(id)
	if !st.Start.Equal(start) {
		return PartitionStats{}, fmt.Errorf("%w: %s is not a partition start", ErrInvalidPartition, start.Format(time.RFC3339Nano))
	}

	var opt MoveOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	copyFn := opt.CopyFile
	if copyFn == nil {
		copyFn = defaultMoveCopyFile
	}

	// Pause merges only for this partition ID; do not hold s.appending so
	// concurrent ingest and queries run uninterrupted.
	resume := s.pauseMerges(ctx, func(p int64) bool { return p == id })
	defer resume()
	if err := ctx.Err(); err != nil {
		return PartitionStats{}, err
	}

	snap := s.partitionSnapshot(id)
	if len(snap.Parts()) == 0 {
		snap.Release()
		if err := s.Sync(); err != nil {
			return PartitionStats{}, err
		}
		snap = s.partitionSnapshot(id)
	}
	defer snap.Release()
	if len(snap.Parts()) == 0 {
		return PartitionStats{}, ErrPartitionNotFound
	}

	var toMove []*Handle
	for _, h := range snap.Parts() {
		if h.Entry.Location != target {
			toMove = append(toMove, h)
		}
	}
	if len(toMove) == 0 {
		for _, h := range snap.Parts() {
			st.add(h)
		}
		return st, nil
	}

	if target == manifest.LocationS3 {
		return s.offloadPartitionToS3(ctx, id, st, toMove, opt, started)
	}

	destDir := s.dir.dirForLocation(target)
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return PartitionStats{}, err
	}
	destRoot, err := os.OpenRoot(destDir)
	if err != nil {
		return PartitionStats{}, err
	}
	defer destRoot.Close()

	stagedNames := make([]string, 0, len(toMove))
	committed := false
	defer func() {
		if committed {
			return
		}
		for _, name := range stagedNames {
			_ = destRoot.Remove(name)
			_ = destRoot.Remove(name + tmpSuffix)
		}
	}()

	for _, h := range toMove {
		key := h.Entry.Key
		tmpName := key + tmpSuffix
		srcPath := s.dir.partPath(key, h.Entry.Location)
		expectedSize := int64(h.MetaSize())

		// Clear any leftover temp file from an earlier aborted move.
		_ = destRoot.Remove(tmpName)
		dstFile, oerr := destRoot.OpenFile(tmpName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		if oerr != nil {
			return PartitionStats{}, oerr
		}
		_, cerr := copyFn(ctx, dstFile, srcPath, expectedSize)
		if cerr == nil {
			if fi, serr := dstFile.Stat(); serr != nil {
				cerr = serr
			} else if fi.Size() != expectedSize {
				cerr = fmt.Errorf("colstore: move copy size mismatch for %s: got %d, want %d", key, fi.Size(), expectedSize)
			}
		}
		if cerr == nil {
			cerr = syncFile(dstFile)
		}
		if cerr = errors.Join(cerr, dstFile.Close()); cerr != nil {
			_ = destRoot.Remove(tmpName)
			return PartitionStats{}, cerr
		}
		if rerr := s.dir.replaceStagedPart(destRoot, tmpName, key, target); rerr != nil {
			_ = destRoot.Remove(tmpName)
			return PartitionStats{}, rerr
		}
		stagedNames = append(stagedNames, key)
	}
	if err := syncDir(destDir); err != nil {
		return PartitionStats{}, err
	}

	var manifestCommitted bool
	if _, manifestCommitted, err = s.dir.CommitLocationSwap(toMove, target, opt.Hooks); err != nil {
		if manifestCommitted || (opt.Hooks != nil && opt.Hooks.KeepStagedOnBeforeError) {
			committed = true
		}
		return PartitionStats{}, err
	}
	committed = true
	s.countRuns()

	updated := s.partitionSnapshot(id)
	defer updated.Release()
	for _, h := range updated.Parts() {
		st.add(h)
	}
	movedSt := s.span(id)
	for _, h := range toMove {
		movedSt.add(h)
	}
	if opt.OnMoved != nil {
		opt.OnMoved(movedSt)
	}
	s.emitPartitionEvent("tier_move", movedSt, time.Since(started), nil)
	return st, nil
}

// offloadPartitionToS3 streams local/cold parts of partition id to S3, commits
// the S3 + local LXMF v1 manifests, pre-warms the NVMe L2 cache, and swaps
// handles atomically without holding appending.
func (s *Store) offloadPartitionToS3(
	ctx context.Context,
	id int64,
	st PartitionStats,
	toMove []*Handle,
	opt MoveOptions,
	started time.Time,
) (PartitionStats, error) {
	uploadFn := opt.UploadFile
	if uploadFn == nil {
		uploadFn = func(ctx context.Context, store objstore.Store, key, srcPath string, size int64) (objstore.ObjectMeta, [32]byte, error) {
			return s.dir.uploadFile(ctx, key, srcPath, size)
		}
	}

	s3Entries := make([]manifest.PartEntry, len(toMove))
	srcPaths := make([]string, len(toMove))
	for i, h := range toMove {
		srcPath := s.dir.partPath(h.Entry.Key, h.Entry.Location)
		expectedSize := int64(h.MetaSize())
		s3Key := manifest.FormatPartKey(s.dir.partsPrefix())
		entry := h.Entry
		meta, shaSum, uerr := uploadFn(ctx, s.dir.objStore, s3Key, srcPath, expectedSize)
		var folds string
		if uerr == nil {
			p, lease, perr := h.Pin(ctx)
			if perr != nil {
				return PartitionStats{}, perr
			}
			raw, tail, err := p.BuildImpacts(ctx)
			if err == nil {
				folds = remoteTimeFolds(p)
			}
			lease.Release()
			if err != nil {
				return PartitionStats{}, err
			}
			entry.Impacts, uerr = s.dir.uploadImpacts(ctx, s3Key, raw, tail)
		}
		if uerr != nil {
			if objstore.IsUnavailable(uerr) {
				return PartitionStats{}, fmt.Errorf("%w: %w", ErrS3Unavailable, uerr)
			}
			return PartitionStats{}, uerr
		}
		entry.Key = s3Key
		entry.ETag = meta.ETag
		entry.SHA256 = shaSum
		entry.Location = manifest.LocationS3
		entry.TimeFolds = folds
		entry.Size = uint64(expectedSize)
		s3Entries[i] = entry
		srcPaths[i] = srcPath
	}

	if _, _, err := s.dir.CommitS3Offload(ctx, toMove, s3Entries, srcPaths, opt.Hooks); err != nil {
		return PartitionStats{}, err
	}
	s.countRuns()

	updated := s.partitionSnapshot(id)
	defer updated.Release()
	for _, h := range updated.Parts() {
		st.add(h)
	}
	movedSt := s.span(id)
	for _, h := range toMove {
		movedSt.add(h)
	}
	if opt.OnMoved != nil {
		opt.OnMoved(movedSt)
	}
	s.emitPartitionEvent("tier_move", movedSt, time.Since(started), nil)
	return st, nil
}

// PartitionQuietForOffload reports whether the partition starting at start is
// closed past the late-arrival grace window (endsBy(p, now-grace)) and either
// quiet for >= closedQuiet or already compacted to Tier >= 1.
func (s *Store) PartitionQuietForOffload(start, now time.Time) bool {
	width := int64(s.opts.Partition)
	if width <= 0 {
		return false
	}
	id := partitionID(start.UnixNano(), s.opts.Partition)
	grace := min(width, int64(time.Hour))
	nowNS := now.UnixNano()
	if !s.endsBy(id, nowNS-grace) {
		return false
	}
	s.mu.Lock()
	lastArr := s.arrived[id]
	s.mu.Unlock()
	if lastArr == 0 || nowNS-lastArr >= int64(closedQuiet) {
		return true
	}
	snap := s.partitionSnapshot(id)
	defer snap.Release()
	for _, h := range snap.Parts() {
		if h.Tier >= 1 {
			return true
		}
	}
	return false
}

func defaultMoveCopyFile(ctx context.Context, dst *os.File, srcPath string, expectedSize int64) (uint32, error) {
	src, err := os.Open(srcPath)
	if err != nil {
		return 0, err
	}
	defer src.Close()

	bufPtr := moveCopyBufPool.Get().(*[]byte)
	buf := *bufPtr
	defer moveCopyBufPool.Put(bufPtr)

	var (
		written int64
		begun   int64
		sum     uint32
	)
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		n, rerr := src.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			sum = crc32.Update(sum, moveCRCTable, chunk)
			nw, werr := dst.Write(chunk)
			written += int64(nw)
			if werr != nil {
				return 0, werr
			}
			if nw != n {
				return 0, io.ErrShortWrite
			}
			if written-begun >= defaultMoveCopyBufSize {
				startWriteback(dst, begun, written-begun)
				begun = written
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return 0, rerr
		}
	}
	if written != expectedSize {
		return 0, fmt.Errorf("colstore: short copy for %s: copied %d bytes, want %d", srcPath, written, expectedSize)
	}
	return sum, nil
}
