package colstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blevesearch/mmap-go"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	stagingDirName       = "staging"
	stagingDrainInterval = 500 * time.Millisecond
)

var stagingCRC32CTable = crc32.MakeTable(crc32.Castagnoli)

// UploadFileFunc streams a local part file at srcPath (exact byte length size)
// to S3 under key, returning the uploaded ObjectMeta and SHA-256 digest.
type UploadFileFunc func(ctx context.Context, store objstore.Store, key, srcPath string, size int64) (objstore.ObjectMeta, [32]byte, error)

// StreamUploadPartFile uploads srcPath to store under key using an
// io.NewSectionReader over the open *os.File so the entire part is never
// buffered in memory. Computes SHA-256 (and CRC32C for single-PUT parts) while
// streaming. If pool is non-nil, attaches a memory budget to ctx.
func StreamUploadPartFile(
	ctx context.Context,
	store objstore.Store,
	key string,
	srcPath string,
	size int64,
	pool *mem.BytePool,
) (objstore.ObjectMeta, [32]byte, error) {
	if store == nil {
		return objstore.ObjectMeta{}, [32]byte{}, ErrS3Unavailable
	}
	f, err := os.Open(srcPath)
	if err != nil {
		return objstore.ObjectMeta{}, [32]byte{}, err
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		return objstore.ObjectMeta{}, [32]byte{}, err
	}
	if size <= 0 {
		size = fi.Size()
	} else if fi.Size() != size {
		return objstore.ObjectMeta{}, [32]byte{}, fmt.Errorf("colstore: upload size mismatch for %s: file=%d want=%d", srcPath, fi.Size(), size)
	}

	// Compute SHA-256 and Castagnoli CRC32C by streaming in fixed 256 KiB chunks
	// before upload so PutOptions carries the exact CRC32C for S3 verification
	// without loading the file into RAM.
	var (
		shaH = sha256.New()
		crcH = crc32.New(stagingCRC32CTable)
		buf  [256 << 10]byte
	)
	srHash := io.NewSectionReader(f, 0, size)
	for {
		if err := ctx.Err(); err != nil {
			return objstore.ObjectMeta{}, [32]byte{}, err
		}
		n, rerr := srHash.Read(buf[:])
		if n > 0 {
			_, _ = shaH.Write(buf[:n])
			_, _ = crcH.Write(buf[:n])
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return objstore.ObjectMeta{}, [32]byte{}, rerr
		}
	}
	var sum [32]byte
	shaH.Sum(sum[:0])
	crcVal := crcH.Sum32()

	putCtx := ctx
	if pool != nil && mem.BudgetFrom(ctx) == nil {
		putCtx = mem.WithBudget(ctx, mem.NewBudgetWithPool(0, pool, nil))
	}

	srPut := io.NewSectionReader(f, 0, size)
	meta, err := store.Put(putCtx, key, srPut, objstore.PutOptions{
		ContentType:   "application/octet-stream",
		ContentLength: size,
		CRC32C:        crcVal,
		HasCRC32C:     true,
	})
	if err != nil {
		return objstore.ObjectMeta{}, [32]byte{}, err
	}
	if meta.Size == 0 {
		meta.Size = size
	}
	return meta, sum, nil
}

// inspectLocalPartFile maps only while collecting the footer, word
// directories and scoring metadata. No column data or postings are decoded.
func inspectLocalPartFile(ctx context.Context, path, key string, meta PartMeta) (manifest.PartEntry, []byte, int, error) {
	f, err := os.Open(path)
	if err != nil {
		return manifest.PartEntry{}, nil, 0, err
	}
	defer f.Close()
	data, err := mmap.Map(f, mmap.RDONLY, 0)
	if err != nil {
		return manifest.PartEntry{}, nil, 0, err
	}
	defer func() { _ = data.Unmap() }()
	p, err := part.Open(data)
	if err != nil {
		return manifest.PartEntry{}, nil, 0, err
	}
	defer p.Close()
	entry := buildPartEntry(key, manifest.LocationS3, meta, p, uint64(len(data)))
	raw, tail, err := p.BuildImpacts(ctx)
	return entry, raw, tail, err
}

// Publish the immutable directory before the owning part enters the
// manifest. No HEAD is needed to discover the tail or cache identity.
func (d *Dir) uploadImpacts(ctx context.Context, key string, raw []byte, tail int) (*manifest.ImpactRef, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	meta, err := d.objStore.PutIfNoneMatch(ctx, manifest.ImpactKey(key), bytes.NewReader(raw), objstore.PutOptions{
		ContentType:   "application/octet-stream",
		ContentLength: int64(len(raw)),
		CRC32C:        crc32.Checksum(raw, stagingCRC32CTable),
		HasCRC32C:     true,
	})
	if err != nil {
		return nil, err
	}
	return &manifest.ImpactRef{Size: uint64(len(raw)), Tail: uint64(tail), ETag: meta.ETag}, nil
}

// stagedItem represents one locally staged flushed part awaiting FIFO upload
// to S3 in s3_primary mode when S3 is temporarily unreachable.
type stagedItem struct {
	seq      uint64
	filePath string
	metaPath string
	size     int64
	meta     PartMeta
	handle   *Handle
}

// s3StagingQueue durably stages flushed parts on local NVMe up to maxBytes
// during S3 outages in s3_primary mode and drains them FIFO once S3 recovers.
type s3StagingQueue struct {
	dir        *Dir
	stagingDir string
	maxBytes   int64

	backlogBytes atomic.Int64
	full         atomic.Bool
	nextSeq      atomic.Uint64

	mu     sync.Mutex
	items  []*stagedItem
	closed bool

	wake   chan struct{}
	stop   chan struct{}
	done   chan struct{}
	drainM sync.Mutex
}

func newS3StagingQueue(d *Dir, maxBytes int64) *s3StagingQueue {
	q := &s3StagingQueue{
		dir:        d,
		stagingDir: filepath.Join(d.path, stagingDirName),
		maxBytes:   maxBytes,
		wake:       make(chan struct{}, 1),
		stop:       make(chan struct{}),
		done:       make(chan struct{}),
	}
	return q
}

func (q *s3StagingQueue) start() {
	go q.drainLoop()
}

func (q *s3StagingQueue) close() {
	if q == nil {
		return
	}
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.closed = true
	close(q.stop)
	q.mu.Unlock()
	<-q.done
}

func (q *s3StagingQueue) backlog() int64 {
	if q == nil {
		return 0
	}
	return q.backlogBytes.Load()
}

func (q *s3StagingQueue) isFull() bool {
	if q == nil {
		return false
	}
	return q.full.Load()
}

func (q *s3StagingQueue) notify() {
	if q == nil {
		return
	}
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// recover opens any previously staged parts left on disk across a restart so
// they remain immediately queryable and resume FIFO upload to S3.
func (q *s3StagingQueue) recover() ([]*Handle, []*partFileRef, error) {
	entries, err := os.ReadDir(q.stagingDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	type diskItem struct {
		seq      uint64
		name     string
		filePath string
		metaPath string
	}
	var found []diskItem
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, partSuffix) {
			continue
		}
		seq := parseStagedSeq(name)
		if seq >= q.nextSeq.Load() {
			q.nextSeq.Store(seq + 1)
		}
		fp := filepath.Join(q.stagingDir, name)
		found = append(found, diskItem{
			seq:      seq,
			name:     name,
			filePath: fp,
			metaPath: fp + ".meta",
		})
	}
	slices.SortFunc(found, func(a, b diskItem) int {
		if a.seq < b.seq {
			return -1
		}
		if a.seq > b.seq {
			return 1
		}
		return strings.Compare(a.name, b.name)
	})

	var (
		handles []*Handle
		refs    []*partFileRef
	)
	for _, it := range found {
		meta, merr := readStagedMeta(it.metaPath)
		if merr != nil {
			// Incomplete staged file without metadata sidecar; discard cleanly.
			_ = os.Remove(it.filePath)
			_ = os.Remove(it.metaPath)
			continue
		}
		fi, serr := os.Stat(it.filePath)
		if serr != nil {
			_ = os.Remove(it.metaPath)
			continue
		}
		h, ref, oerr := q.dir.openStagedFile(it.filePath, it.name, meta)
		if oerr != nil {
			for _, oh := range handles {
				oh.release()
			}
			return nil, nil, oerr
		}
		handles = append(handles, h)
		refs = append(refs, ref)
		q.items = append(q.items, &stagedItem{
			seq:      it.seq,
			filePath: it.filePath,
			metaPath: it.metaPath,
			size:     fi.Size(),
			meta:     meta,
			handle:   h,
		})
		q.backlogBytes.Add(fi.Size())
	}
	return handles, refs, nil
}

// enqueue persists flushed PartFiles into <data_dir>/staging/ up to maxBytes,
// opens them via mmap for immediate queryability, and schedules FIFO drain.
func (q *s3StagingQueue) enqueue(add []*PartFile, publish func(add, remove []*Handle) error) ([]*Handle, error) {
	var totalBytes int64
	for _, pf := range add {
		totalBytes += pf.size
	}

	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return nil, ErrClosed
	}
	if q.maxBytes > 0 && q.backlogBytes.Load()+totalBytes > q.maxBytes {
		q.full.Store(true)
		q.mu.Unlock()
		return nil, fmt.Errorf("%w: backlog %d + %d exceeds staging_max_bytes %d",
			ErrStagingFull, q.backlogBytes.Load(), totalBytes, q.maxBytes)
	}
	q.mu.Unlock()

	if err := os.MkdirAll(q.stagingDir, 0o755); err != nil {
		return nil, err
	}

	staged := make([]*stagedItem, 0, len(add))
	handles := make([]*Handle, 0, len(add))
	refs := make([]*partFileRef, 0, len(add))
	cleanup := func() {
		for _, h := range handles {
			h.release()
		}
		for _, it := range staged {
			_ = os.Remove(it.filePath)
			_ = os.Remove(it.metaPath)
		}
	}

	for _, pf := range add {
		seq := q.nextSeq.Add(1)
		name := fmt.Sprintf("%020d_%s", seq, pf.name)
		dstPath := filepath.Join(q.stagingDir, name)
		metaPath := dstPath + ".meta"

		if err := pf.seal(dstPath); err != nil {
			cleanup()
			return nil, err
		}
		if err := writeStagedMeta(metaPath, pf.Meta); err != nil {
			_ = os.Remove(dstPath)
			cleanup()
			return nil, err
		}
		h, ref, err := q.dir.openStagedFile(dstPath, name, pf.Meta)
		if err != nil {
			_ = os.Remove(dstPath)
			_ = os.Remove(metaPath)
			cleanup()
			return nil, err
		}
		staged = append(staged, &stagedItem{
			seq:      seq,
			filePath: dstPath,
			metaPath: metaPath,
			size:     pf.size,
			meta:     pf.Meta,
			handle:   h,
		})
		handles = append(handles, h)
		refs = append(refs, ref)
	}
	if err := syncDir(q.stagingDir); err != nil {
		cleanup()
		return nil, err
	}

	q.dir.mu.Lock()
	if failed := q.dir.failed.Load(); failed != nil {
		q.dir.mu.Unlock()
		cleanup()
		return nil, *failed
	}
	for i, h := range handles {
		q.dir.live[h] = refs[i]
	}
	if err := publish(handles, nil); err != nil {
		for _, h := range handles {
			delete(q.dir.live, h)
		}
		q.dir.mu.Unlock()
		cleanup()
		return nil, err
	}
	q.dir.mu.Unlock()

	q.mu.Lock()
	q.items = append(q.items, staged...)
	q.backlogBytes.Add(totalBytes)
	q.mu.Unlock()

	q.notify()
	return handles, nil
}

// removeStaged drops a staged handle from the pending FIFO queue if it was
// retired before being drained (e.g., partition drop or retention).
func (q *s3StagingQueue) removeStaged(h *Handle) {
	if q == nil || h == nil {
		return
	}
	q.mu.Lock()
	for i, it := range q.items {
		if it.handle == h {
			q.items = slices.Delete(q.items, i, i+1)
			q.backlogBytes.Add(-it.size)
			q.full.Store(false)
			_ = os.Remove(it.metaPath)
			break
		}
	}
	q.mu.Unlock()
}

func (q *s3StagingQueue) drainLoop() {
	defer close(q.done)
	tick := time.NewTicker(stagingDrainInterval)
	defer tick.Stop()
	for {
		select {
		case <-q.stop:
			return
		case <-q.wake:
			_ = q.drainOnce(context.Background())
		case <-tick.C:
			_ = q.drainOnce(context.Background())
		}
	}
}

// drainOnce uploads queued staged parts to S3 strictly in FIFO order until the
// queue is empty or S3 returns an error.
func (q *s3StagingQueue) drainOnce(ctx context.Context) error {
	if q == nil {
		return nil
	}
	q.drainM.Lock()
	defer q.drainM.Unlock()

	for {
		select {
		case <-q.stop:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		q.mu.Lock()
		if len(q.items) == 0 {
			q.mu.Unlock()
			return nil
		}
		it := q.items[0]
		q.mu.Unlock()

		if err := q.drainItem(ctx, it); err != nil {
			return err
		}
	}
}

func (q *s3StagingQueue) drainItem(ctx context.Context, it *stagedItem) error {
	d := q.dir
	// Verify handle is still live before uploading.
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return ErrClosed
	}
	if d.live[it.handle] == nil {
		d.mu.Unlock()
		q.mu.Lock()
		if len(q.items) > 0 && q.items[0] == it {
			q.items = q.items[1:]
			q.backlogBytes.Add(-it.size)
		}
		q.mu.Unlock()
		_ = os.Remove(it.metaPath)
		return nil
	}
	d.mu.Unlock()

	s3Key := manifest.FormatPartKey(d.partsPrefix())
	meta, shaSum, err := d.uploadFile(ctx, s3Key, it.filePath, it.size)
	if err != nil {
		return err
	}

	entry := it.handle.Entry
	_, raw, tail, err := inspectLocalPartFile(ctx, it.filePath, entry.Key, it.meta)
	if err != nil {
		return err
	}
	entry.Impacts, err = d.uploadImpacts(ctx, s3Key, raw, tail)
	if err != nil {
		return err
	}
	entry.Key = s3Key
	entry.ETag = meta.ETag
	entry.SHA256 = shaSum
	entry.Location = manifest.LocationS3
	var folds string
	if p, lease, perr := it.handle.Pin(ctx); perr == nil && p != nil {
		folds = remoteTimeFolds(p)
		lease.Release()
	} else {
		lease.Release()
		if perr != nil {
			return perr
		}
	}
	entry.TimeFolds = folds
	entry.Size = uint64(it.size)

	// Warm NVMe L2 + L1 cache from the staged file before unlinking.
	if d.warmCache != nil {
		d.warmCache(ctx, objstore.ObjectMeta{
			Key:  entry.Key,
			Size: int64(entry.Size),
			ETag: entry.ETag,
		}, it.filePath)
	}

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return ErrClosed
	}
	if failed := d.failed.Load(); failed != nil {
		d.mu.Unlock()
		return *failed
	}
	// Re-check live under lock in case handle was dropped during upload.
	oldRef := d.live[it.handle]
	if oldRef == nil {
		d.mu.Unlock()
		q.removeStaged(it.handle)
		return nil
	}

	seq, cerr := d.s3Manifest.Commit(ctx, manifest.CommitDelta{
		Add:             []manifest.PartEntry{entry},
		WALWatermarkSeq: d.walWatermarkSeq.Load(),
		NextRunID:       d.nextRun.Load(),
	})
	if cerr != nil {
		if errors.Is(cerr, manifest.ErrFenced) {
			d.failed.Store(&cerr)
			if d.onFence != nil {
				d.onFence(cerr)
			}
		}
		d.mu.Unlock()
		return cerr
	}
	d.seq = seq

	remoteHandle, remoteRef := d.newRemoteHandle(entry)
	d.live[remoteHandle] = remoteRef
	delete(d.live, it.handle)
	d.retiredMu.Lock()
	d.retired[retiredKey{name: oldRef.name, loc: oldRef.loc}] = oldRef
	d.retiredMu.Unlock()

	if err := d.table.Apply([]*Handle{remoteHandle}, []*Handle{it.handle}); err != nil {
		failure := fmt.Errorf("%w: %w", ErrFailed, err)
		d.failed.Store(&failure)
		d.mu.Unlock()
		return failure
	}
	onDrain := d.onDrain
	d.mu.Unlock()
	if onDrain != nil {
		onDrain()
	}

	q.mu.Lock()
	if len(q.items) > 0 && q.items[0] == it {
		q.items = q.items[1:]
		q.backlogBytes.Add(-it.size)
		q.full.Store(false)
	}
	q.mu.Unlock()
	_ = os.Remove(it.metaPath)
	return nil
}

func writeStagedMeta(path string, meta PartMeta) error {
	var buf [24]byte
	binary.LittleEndian.PutUint64(buf[0:8], meta.Run)
	binary.LittleEndian.PutUint64(buf[8:16], uint64(meta.Tier))
	binary.LittleEndian.PutUint64(buf[16:24], uint64(meta.Partition))
	tmp := path + tmpSuffix
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(buf[:])
	if err == nil {
		err = syncFile(f)
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

func readStagedMeta(path string) (PartMeta, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return PartMeta{}, err
	}
	if len(b) != 24 {
		return PartMeta{}, ErrManifest
	}
	return PartMeta{
		Run:       binary.LittleEndian.Uint64(b[0:8]),
		Tier:      int(binary.LittleEndian.Uint64(b[8:16])),
		Partition: int64(binary.LittleEndian.Uint64(b[16:24])),
	}, nil
}

func parseStagedSeq(name string) uint64 {
	idx := strings.IndexByte(name, '_')
	if idx <= 0 {
		return 0
	}
	seq, err := strconv.ParseUint(name[:idx], 10, 64)
	if err != nil {
		return 0
	}
	return seq
}

// commitS3WithWAL uploads added PartFiles to S3, warms L1/L2 caches write-through,
// commits S3 LXMF v1 CAS (plus local LXMF v1 in hybrid mode) with WALWatermarkSeq,
// swaps lazy remote handles into Table, and deletes temporary files. In s3_primary
// mode, flush commits degrade to the local FIFO staging queue on S3 outage.
func (d *Dir) commitS3WithWALAndLedger(add []*PartFile, remove []*Handle, walFn walWatermarkFunc, ledger []manifest.LoadLedgerEntry, publish func(add, remove []*Handle) error) (handles []*Handle, err error) {
	ctx := context.Background()
	stagedFallback := false
	defer func() {
		if err == nil || stagedFallback {
			return
		}
		for _, h := range handles {
			h.release()
		}
		handles = nil
		for _, pf := range add {
			pf.Abort()
		}
	}()
	defer recoverWrite(&err)

	// Close writers before inspecting footers and streaming uploads.
	for _, pf := range add {
		if cerr := pf.closeUnparked(); cerr != nil {
			return nil, cerr
		}
	}

	s3Entries := make([]manifest.PartEntry, len(add))
	var stagedSidecarPaths []string
	for i, pf := range add {
		entry, impacts, tail, ierr := inspectLocalPartFile(ctx, pf.tmp, pf.name, pf.Meta)
		if ierr != nil {
			return nil, ierr
		}
		if entry.BlobSidecar != nil && entry.BlobSidecar.Name != "" {
			localSidecar := filepath.Join(filepath.Dir(pf.tmp), filepath.Base(entry.BlobSidecar.Name))
			if st, serr := os.Stat(localSidecar); serr == nil {
				sidecarKey := entry.BlobSidecar.Name
				if !strings.Contains(sidecarKey, "/") {
					sidecarKey = d.partsPrefix() + sidecarKey
				}
				if _, _, uerr := d.uploadFile(ctx, sidecarKey, localSidecar, st.Size()); uerr != nil {
					if objstore.IsUnavailable(uerr) {
						return nil, fmt.Errorf("%w: %w", ErrS3Unavailable, uerr)
					}
					return nil, uerr
				}
				entry.BlobSidecar.Name = sidecarKey
				stagedSidecarPaths = append(stagedSidecarPaths, localSidecar)
			}
		}
		s3Key := manifest.FormatPartKey(d.partsPrefix())
		meta, shaSum, uerr := d.uploadFile(ctx, s3Key, pf.tmp, pf.size)
		if uerr == nil {
			entry.Impacts, uerr = d.uploadImpacts(ctx, s3Key, impacts, tail)
		}
		if uerr != nil {
			if objstore.IsUnavailable(uerr) {
				if d.mode == StorageModeS3Primary && len(remove) == 0 && d.staging != nil {
					stagedFallback = true
					return d.staging.enqueue(add, publish)
				}
				return nil, fmt.Errorf("%w: %w", ErrS3Unavailable, uerr)
			}
			return nil, uerr
		}
		entry.Key = s3Key
		entry.ETag = meta.ETag
		entry.SHA256 = shaSum
		entry.Location = manifest.LocationS3
		entry.Size = uint64(pf.size)
		s3Entries[i] = entry

		if d.warmCache != nil {
			d.warmCache(ctx, objstore.ObjectMeta{
				Key:  entry.Key,
				Size: int64(entry.Size),
				ETag: entry.ETag,
			}, pf.tmp)
		}
	}

	d.mu.Lock()
	if failed := d.failed.Load(); failed != nil {
		d.mu.Unlock()
		return nil, *failed
	}
	nowMs := time.Now().UTC().UnixMilli()
	nextSeq := d.seq + 1
	allGone := make([]manifest.RetiredEntry, 0, len(remove))
	s3Gone := make([]manifest.RetiredEntry, 0, len(remove))
	if duplicateMergeInputs(remove) {
		d.mu.Unlock()
		return nil, ErrUnknownPart
	}
	for _, h := range remove {
		ref := d.live[h]
		if ref == nil {
			d.mu.Unlock()
			return nil, ErrUnknownPart
		}
		re := manifest.RetiredEntry{
			Key:          ref.name,
			Location:     h.Entry.Location,
			Size:         h.Entry.Size,
			RetiredAtMs:  nowMs,
			RetiredAtSeq: nextSeq,
		}
		allGone = append(allGone, re)
		if h.Entry.Location == manifest.LocationS3 {
			s3Gone = append(s3Gone, re)
		}
	}

	walWM := d.walWatermarkSeq.Load()
	var walAbove []uint64
	if walFn != nil {
		newWM, newAbove := walFn()
		if newWM > walWM {
			walWM = newWM
		}
		for _, seq := range newAbove {
			if seq > walWM {
				walAbove = append(walAbove, seq)
			}
		}
	}

	var s3Seq uint64
	if len(s3Entries) > 0 || len(s3Gone) > 0 || len(ledger) > 0 {
		if d.s3Manifest == nil {
			d.mu.Unlock()
			return nil, ErrS3Unavailable
		}
		var s3Exts []manifest.Extension
		if len(walAbove) > 0 {
			s3Exts = append(s3Exts, manifest.EncodeWALCommittedSeqs(walAbove))
		}
		if len(ledger) > 0 {
			s3Exts = append(s3Exts, manifest.EncodeLoadLedgerEntries(ledger))
		}
		seq, cerr := d.s3Manifest.Commit(ctx, manifest.CommitDelta{
			Add:             s3Entries,
			Remove:          s3Gone,
			WALWatermarkSeq: walWM,
			NextRunID:       d.nextRun.Load(),
			Extensions:      s3Exts,
		})
		if cerr != nil {
			if errors.Is(cerr, manifest.ErrFenced) {
				d.failed.Store(&cerr)
				if d.onFence != nil {
					d.onFence(cerr)
				}
			}
			d.mu.Unlock()
			if objstore.IsUnavailable(cerr) {
				if d.mode == StorageModeS3Primary && len(remove) == 0 && d.staging != nil {
					stagedFallback = true
					return d.staging.enqueue(add, publish)
				}
				return nil, fmt.Errorf("%w: %w", ErrS3Unavailable, cerr)
			}
			return nil, cerr
		}
		s3Seq = seq
	}

	if d.mode == StorageModeHybrid {
		var exts []manifest.Extension
		if s3Seq > 0 {
			d.s3SyncSeq = s3Seq
			exts = append(exts, manifest.EncodeS3SyncSeq(s3Seq))
		}
		if len(walAbove) > 0 {
			exts = append(exts, manifest.EncodeWALCommittedSeqs(walAbove))
		}
		if len(ledger) > 0 {
			exts = append(exts, manifest.EncodeLoadLedgerEntries(ledger))
		}
		rec := manifest.DeltaRecord{
			Seq:             nextSeq,
			ParentSeq:       d.seq,
			WriterEpoch:     d.epoch,
			WriterID:        d.writerID,
			CommitNonce:     manifest.NewUUIDv7(),
			CommittedAtMs:   nowMs,
			WALWatermarkSeq: walWM,
			NextRunID:       d.nextRun.Load(),
			Add:             s3Entries,
			Remove:          allGone,
			Extensions:      exts,
		}
		encoded, encErr := manifest.EncodeRecord(nil, &rec, false)
		if encErr != nil {
			d.mu.Unlock()
			return nil, encErr
		}
		if aerr := d.appendLog(encoded); aerr != nil {
			d.mu.Unlock()
			return nil, aerr
		}
		d.seq = nextSeq
	} else if s3Seq > 0 {
		d.seq = s3Seq
		d.s3SyncSeq = s3Seq
	}
	d.applyWALStateLocked(walWM, walAbove)
	if len(ledger) > 0 {
		d.loadLedger = manifest.MergeLoadLedgerEntries(d.loadLedger, ledger)
	}

	handles = make([]*Handle, len(s3Entries))
	refs := make([]*partFileRef, len(s3Entries))
	for i := range s3Entries {
		handles[i], refs[i] = d.newRemoteHandle(s3Entries[i])
		d.live[handles[i]] = refs[i]
	}

	d.retiredMu.Lock()
	for _, h := range remove {
		ref := d.live[h]
		if ref.loc != manifest.LocationS3 {
			d.retired[retiredKey{name: ref.name, loc: ref.loc}] = ref
		}
		delete(d.live, h)
		if ref.staged && d.staging != nil {
			d.staging.removeStaged(h)
		}
	}
	d.retiredMu.Unlock()

	if perr := publish(handles, remove); perr != nil {
		failure := fmt.Errorf("%w: %w", ErrFailed, perr)
		d.failed.Store(&failure)
		d.mu.Unlock()
		return nil, failure
	}
	if d.onRetire != nil {
		for _, h := range remove {
			if cid := h.MetaCacheID(); cid != 0 {
				d.onRetire(cid)
			}
		}
	}
	if d.mode == StorageModeHybrid {
		d.trim()
	}
	d.mu.Unlock()

	for _, pf := range add {
		_ = os.Remove(pf.tmp)
	}
	for _, sp := range stagedSidecarPaths {
		_ = os.Remove(sp)
	}
	written := &d.flushed
	if len(remove) > 0 {
		written = &d.merged
	}
	for _, pf := range add {
		written.Add(pf.size)
	}
	return handles, nil
}

// CommitS3Offload atomically transitions live local/cold parts in hybrid mode
// to S3:
//  1. Pre-warm NVMe L2 + L1 cache directly from local files (before unlinking).
//  2. Commit S3 LXMF v1 CAS adding remote PartEntries.
//  3. Append local LXMF v1 record replacing local entries with LocationS3 + s3_seq.
//  4. Swap lazy TieredReader handles into Table and retire old local files.
func (d *Dir) CommitS3Offload(
	ctx context.Context,
	old []*Handle,
	s3Entries []manifest.PartEntry,
	srcPaths []string,
	hooks *MoveTestHooks,
) (handles []*Handle, s3Committed bool, err error) {
	if len(old) == 0 {
		return nil, false, nil
	}
	if len(old) != len(s3Entries) || len(old) != len(srcPaths) {
		return nil, false, errors.New("colstore: mismatched offload slices")
	}
	if d.s3Manifest == nil {
		return nil, false, ErrS3Unavailable
	}
	defer recoverWrite(&err)

	// Pre-warm NVMe L2 + L1 cache from local files before swapping handles or
	// unlinking so immediate follow-up queries incur 0 cold S3 metadata GETs.
	if d.warmCache != nil {
		for i := range s3Entries {
			e := &s3Entries[i]
			d.warmCache(ctx, objstore.ObjectMeta{
				Key:  e.Key,
				Size: int64(e.Size),
				ETag: e.ETag,
			}, srcPaths[i])
		}
	}

	if hooks != nil && hooks.BeforeManifestCommit != nil {
		if herr := hooks.BeforeManifestCommit(); herr != nil {
			return nil, false, herr
		}
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if failed := d.failed.Load(); failed != nil {
		return nil, false, *failed
	}
	for i, h := range old {
		if d.live[h] == nil || slices.Contains(old[:i], h) {
			return nil, false, ErrUnknownPart
		}
	}

	// Step 3: Commit S3 LXMF v1 CAS adding remote PartEntries.
	s3Seq, cerr := d.s3Manifest.Commit(ctx, manifest.CommitDelta{
		Add:             s3Entries,
		WALWatermarkSeq: d.walWatermarkSeq.Load(),
		NextRunID:       d.nextRun.Load(),
	})
	if cerr != nil {
		if errors.Is(cerr, manifest.ErrFenced) {
			d.failed.Store(&cerr)
			if d.onFence != nil {
				d.onFence(cerr)
			}
		}
		if objstore.IsUnavailable(cerr) {
			return nil, false, fmt.Errorf("%w: %w", ErrS3Unavailable, cerr)
		}
		return nil, false, cerr
	}
	s3Committed = true

	if hooks != nil && hooks.AfterS3ManifestCommit != nil {
		if herr := hooks.AfterS3ManifestCommit(); herr != nil {
			return nil, true, herr
		}
	}

	// Step 4: Append local LXMF v1 record replacing local entries with LocationS3 + s3_seq.
	nowMs := time.Now().UTC().UnixMilli()
	nextSeq := d.seq + 1
	localGone := make([]manifest.RetiredEntry, len(old))
	for i, h := range old {
		ref := d.live[h]
		localGone[i] = manifest.RetiredEntry{
			Key:          ref.name,
			Location:     ref.loc,
			Size:         h.Entry.Size,
			RetiredAtMs:  nowMs,
			RetiredAtSeq: nextSeq,
		}
	}
	rec := manifest.DeltaRecord{
		Seq:             nextSeq,
		ParentSeq:       d.seq,
		WriterEpoch:     d.epoch,
		WriterID:        d.writerID,
		CommitNonce:     manifest.NewUUIDv7(),
		CommittedAtMs:   nowMs,
		WALWatermarkSeq: d.walWatermarkSeq.Load(),
		NextRunID:       d.nextRun.Load(),
		Add:             s3Entries,
		Remove:          localGone,
		Extensions:      []manifest.Extension{manifest.EncodeS3SyncSeq(s3Seq)},
	}
	encoded, encErr := manifest.EncodeRecord(nil, &rec, false)
	if encErr != nil {
		return nil, true, encErr
	}
	if aerr := d.appendLog(encoded); aerr != nil {
		return nil, true, aerr
	}
	d.seq = nextSeq
	d.s3SyncSeq = s3Seq

	if hooks != nil && hooks.AfterManifestCommit != nil {
		if herr := hooks.AfterManifestCommit(); herr != nil {
			return nil, true, herr
		}
	}

	// Step 6: Swap lazy remote handles into Table and retire local files.
	handles = make([]*Handle, len(s3Entries))
	refs := make([]*partFileRef, len(s3Entries))
	for i := range s3Entries {
		handles[i], refs[i] = d.newRemoteHandle(s3Entries[i])
		d.live[handles[i]] = refs[i]
	}
	d.retiredMu.Lock()
	for _, h := range old {
		ref := d.live[h]
		if ref.loc != manifest.LocationS3 {
			d.retired[retiredKey{name: ref.name, loc: ref.loc}] = ref
		}
		delete(d.live, h)
	}
	d.retiredMu.Unlock()

	if perr := d.table.Apply(handles, old); perr != nil {
		failure := fmt.Errorf("%w: %w", ErrFailed, perr)
		d.failed.Store(&failure)
		return nil, true, failure
	}
	if d.onRetire != nil {
		for _, h := range old {
			if cid := h.MetaCacheID(); cid != 0 {
				d.onRetire(cid)
			}
		}
	}
	d.trim()
	return handles, true, nil
}
