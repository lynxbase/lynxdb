package colstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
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
	manifestName = manifest.LocalManifestName
	// endName is the file of marks that say how far the manifest reached.
	endName = manifest.LocalEndMarkName
	// lostName is the directory for parts that no record names and that
	// no mark allows to be removed.
	lostName   = "lost+found"
	partSuffix = ".part"
	tmpSuffix  = ".tmp"
)

// readAdvice is cleared by benchmarks that measure reads without advice to
// the kernel.
var readAdvice = true

// manifestRewriteAfter is the number of manifest records after which the
// manifest is replaced by a single LXMF v1 checkpoint record listing live parts.
var manifestRewriteAfter = manifest.DefaultLocalRewriteAfter

// syncFile makes the bytes of a file or the entries of a directory durable;
// tests replace it to fail or to hold a write.
var syncFile = (*os.File).Sync

// ErrManifest reports a manifest that is damaged or names a part the
// directory cannot provide.
var ErrManifest = errors.New("colstore: manifest is damaged or names a missing or damaged part")

// ErrClosed reports the use of a store or a directory after its Close.
var ErrClosed = errors.New("colstore: closed")

// ErrFailed reports a directory that takes no further changes because its
// table and its manifest may have come apart: a record could be neither
// made durable nor taken back.
var ErrFailed = errors.New("colstore: directory takes no changes after a failed manifest write")

// ErrColdVolumeUnavailable reports that the configured cold local volume is
// missing, unmounted, or unreadable for parts stored with LocationLocalCold.
var ErrColdVolumeUnavailable = errors.New("colstore: cold local volume unavailable")

// ErrColdVolumeNotConfigured reports an operation targeting LocationLocalCold
// when no cold local volume directory is configured.
var ErrColdVolumeNotConfigured = errors.New("colstore: cold local volume is not configured")

// ColdVolumePolicy controls how OpenDirWithOptions responds when cold_local_dir
// is missing or unmounted for manifest entries stored at LocationLocalCold.
type ColdVolumePolicy uint8

const (
	// ColdOnMissingFail refuses to open the directory if any LocationLocalCold
	// part cannot be opened from the cold volume.
	ColdOnMissingFail ColdVolumePolicy = iota
	// ColdOnMissingSetAside opens hot LocationLocal parts and sets missing
	// LocationLocalCold parts aside so the server can start degraded.
	ColdOnMissingSetAside
)

// DirOptions configures OpenDirWithOptions.
type DirOptions struct {
	// ColdDir is the per-index directory on the second local volume
	// (<cold_local_dir>/indexes/<index_id>). Empty disables cold local tiering.
	ColdDir string
	// ColdOnMissing selects fail (default) or set_aside when cold parts are missing.
	ColdOnMissing ColdVolumePolicy
	// Mode selects local (default), hybrid, or s3_primary storage.
	Mode StorageMode
	// IndexName labels handles for multi-index degraded-read diagnostics.
	IndexName string
	// ObjStore provides S3-compatible object storage for hybrid and s3_primary modes.
	ObjStore objstore.Store
	// ObjPrefix is the per-index S3 prefix (e.g. "indexes/<index_id>").
	ObjPrefix string
	// S3Manifest is the per-index S3 LXMF v1 manifest store.
	S3Manifest *manifest.S3Store
	// OpenRemoteSource constructs a part.PartSource (such as *cache.TieredReader)
	// for lazy LocationS3 handles.
	OpenRemoteSource func(entry manifest.PartEntry) part.PartSource
	// WarmCache optionally pre-warms L1/L2 caches directly from a local part
	// file before unlinking it after an S3 upload or offload.
	WarmCache func(ctx context.Context, meta objstore.ObjectMeta, localPath string)
	// StagingMaxBytes caps local NVMe outage staging in s3_primary mode.
	StagingMaxBytes int64
	// UploadPool bounds multipart upload memory reservations.
	UploadPool *mem.BytePool
	// UploadFile optionally overrides the part upload function (e.g. paced StorageIOBudget).
	UploadFile UploadFileFunc
	// LedgerRetention controls how long committed LoadLedgerEntry records are
	// retained across manifest compaction/rewrites (default 30 days).
	LedgerRetention time.Duration
	// PartPool optionally bounds open local part FDs and active mmap mappings
	// across all directories of a server.
	PartPool *PartPool
	// Logger receives runtime diagnostics such as unreadable part errors.
	Logger *slog.Logger
}

const defaultLedgerRetention = 30 * 24 * time.Hour

type retiredKey struct {
	name string
	loc  manifest.Location
}

// Dir keeps a table's parts as files across its primary directory and an
// optional second local cold directory. A manifest, an append-only log of part
// set changes, names the live files and their Location; a change is visible to
// readers only after its record is on disk.
type Dir struct {
	path             string
	coldPath         string
	coldOnMissing    ColdVolumePolicy
	mode             StorageMode
	indexName        string
	objStore         objstore.Store
	objPrefix        string
	s3Manifest       *manifest.S3Store
	openRemoteSource func(entry manifest.PartEntry) part.PartSource
	warmCache        func(ctx context.Context, meta objstore.ObjectMeta, localPath string)
	uploadPool       *mem.BytePool
	uploadFileFn     UploadFileFunc
	logger           *slog.Logger
	pool             *PartPool
	staging          *s3StagingQueue
	table            *Table
	nextID           atomic.Uint64
	nextRun          atomic.Uint64
	// flushed and merged count the bytes of the part files committed
	// without and with parts they replace.
	flushed, merged atomic.Int64
	hasDamaged      atomic.Bool
	damagedMu       sync.Mutex
	damagedParts    map[*Handle]struct{}

	mu        sync.Mutex
	log       *os.File
	records   int
	seq       uint64
	s3SyncSeq uint64
	epoch     uint64
	writerID  [16]byte
	// size is the length of the records in the log and first the HeaderCRC32C
	// of the first of them, zero for an empty log.
	size  int64
	first uint32
	// end holds the marks; slot is the one of the log in use.
	end             *os.File
	slot            int
	lost            []string
	live            map[*Handle]*partFileRef
	mstore          manifest.Store
	coldUnavailable atomic.Bool
	missingCold     []manifest.PartEntry
	// Retired parts can outlive the directory through a snapshot. Close
	// unlinks those still pinned before a new directory can reuse their names.
	// Keyed by {name, loc} -> exact retired *partFileRef so replacing a file at
	// the same path (e.g. cold_local -> hot while an older hot snapshot is still
	// pinned) cancels the stale pending unlink and prevents ABA deletion.
	retiredMu sync.Mutex
	retired   map[retiredKey]*partFileRef
	// failed, once set, is what every further change returns.
	failed   atomic.Pointer[error] // read by health probes without waiting for a manifest sync
	onRetire func(cacheID uint64)
	onFence  func(error)
	onDrain  func()
	closed   bool

	// walWatermarkSeq is the highest WAL sequence number guaranteed committed in
	// LXMF v1 for this index; walCommittedAbove (guarded by mu) holds any sparse
	// sequences > walWatermarkSeq committed out of order so crash replay stays
	// exact-once with zero duplicates.
	walWatermarkSeq   atomic.Uint64
	walCommittedAbove map[uint64]struct{}

	// loadLedger (guarded by mu) tracks committed server-side load source
	// slices persisted atomically in LXMF v1 ExtTagLoadLedgerEntry extensions.
	loadLedger      []manifest.LoadLedgerEntry
	ledgerRetention time.Duration
}

// partFileRef ties a live handle to its file.
type partFileRef struct {
	name string
	loc  manifest.Location
	// staged is true for locally staged outage files in s3_primary mode.
	staged bool
	meta   PartMeta
	size   int64
	// data maps the part file, and blocks maps it once more for the
	// column chunks when they have advice of their own (nil when pooled).
	data   []byte
	blocks []byte
}

// PartMeta is what the manifest records about a part besides its name. Parts
// that share a Run hold one sorted sequence of rows cut by key range; Tier
// counts the merges that produced it; Partition numbers the span of time the
// rows belong to, zero for a table that is not partitioned.
type PartMeta struct {
	Run       uint64
	Tier      int
	Partition int64
}

// OpenDir opens the table stored in path, creating the directory when it
// does not exist and removing files no manifest record names. An open that
// fails with ErrManifest leaves every file as it found it. A part file is
// removed only under a mark that says the manifest has lost no record;
// without one it is moved to the lost+found directory, see Lost.
func OpenDir(path string) (*Dir, error) {
	return OpenDirWithOptions(path, DirOptions{})
}

// OpenDirWithOptions opens the table stored in path with optional cold local
// volume resolution for LocationLocalCold entries.
func OpenDirWithOptions(path string, opts DirOptions) (*Dir, error) {
	if err := os.MkdirAll(path, 0o755); err != nil {
		return nil, err
	}
	ledgerRetention := opts.LedgerRetention
	if ledgerRetention <= 0 {
		ledgerRetention = defaultLedgerRetention
	}
	d := &Dir{
		path:             path,
		coldPath:         opts.ColdDir,
		coldOnMissing:    opts.ColdOnMissing,
		mode:             opts.Mode,
		indexName:        opts.IndexName,
		objStore:         opts.ObjStore,
		objPrefix:        opts.ObjPrefix,
		s3Manifest:       opts.S3Manifest,
		openRemoteSource: opts.OpenRemoteSource,
		warmCache:        opts.WarmCache,
		uploadPool:       opts.UploadPool,
		uploadFileFn:     opts.UploadFile,
		ledgerRetention:  ledgerRetention,
		logger:           opts.Logger,
		pool:             opts.PartPool,
		table:            NewTableWithPool(opts.PartPool),
		writerID:         manifest.NewUUIDv7(),
		live:             map[*Handle]*partFileRef{},
		retired:          map[retiredKey]*partFileRef{},
	}
	// Run 0 is left to parts without a run.
	d.nextRun.Store(1)

	if d.mode == StorageModeS3Primary {
		return d.openS3Primary(opts.StagingMaxBytes)
	}

	file := filepath.Join(path, manifestName)
	log, err := os.ReadFile(file)
	missing := errors.Is(err, os.ErrNotExist)
	if err != nil && !missing {
		return nil, err
	}
	snap, records, valid, err := manifest.ParseLog(log)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrManifest, err)
	}
	d.records, d.size = records, int64(valid)
	d.seq = snap.Seq
	d.epoch = snap.WriterEpoch + 1
	d.walWatermarkSeq.Store(snap.WALWatermarkSeq)
	d.walCommittedAbove = manifest.DecodeWALCommittedSeqs(snap.Extensions, snap.WALWatermarkSeq)
	if ledger, lerr := manifest.DecodeLoadLedgerEntries(snap.Extensions); lerr == nil && len(ledger) > 0 {
		d.loadLedger = ledger
	}
	if s3Seq, ok := manifest.LatestS3SyncSeq(snap.Extensions); ok {
		d.s3SyncSeq = s3Seq
	}
	if snap.NextRunID > d.nextRun.Load() {
		d.nextRun.Store(snap.NextRunID)
	}
	if valid > 0 {
		d.first = manifest.HeaderCRC(log[:valid])
	}
	slot, err := manifest.ReadEndMark(path, manifest.EndMark{Size: d.size, First: d.first})
	if err != nil {
		if errors.Is(err, manifest.ErrCorrupt) {
			return nil, fmt.Errorf("%w: %w", ErrManifest, err)
		}

		return nil, err
	}

	// Hybrid dual-manifest reconciliation: if S3 holds newer LocationS3 commits
	// than local s3SyncSeq (crash between S3 CAS commit and local LXMF append),
	// reconcile live parts against S3 before opening handles.
	var reconcileAdd []manifest.PartEntry
	var reconcileRemove []manifest.RetiredEntry
	var reconcileS3Seq uint64
	if d.mode == StorageModeHybrid && d.s3Manifest != nil {
		s3Snap, rerr := d.s3Manifest.Open(context.Background())
		if rerr != nil {
			return nil, fmt.Errorf("open s3 manifest: %w", rerr)
		}
		if s3Snap.NextRunID > d.nextRun.Load() {
			d.nextRun.Store(s3Snap.NextRunID)
		}
		if s3Snap.WALWatermarkSeq > d.walWatermarkSeq.Load() {
			d.walWatermarkSeq.Store(s3Snap.WALWatermarkSeq)
		}
		if s3Above := manifest.DecodeWALCommittedSeqs(s3Snap.Extensions, d.walWatermarkSeq.Load()); len(s3Above) > 0 {
			if d.walCommittedAbove == nil {
				d.walCommittedAbove = s3Above
			} else {
				for seq := range s3Above {
					d.walCommittedAbove[seq] = struct{}{}
				}
			}
		}
		if s3Ledger, lerr := manifest.DecodeLoadLedgerEntries(s3Snap.Extensions); lerr == nil && len(s3Ledger) > 0 {
			d.loadLedger = manifest.MergeLoadLedgerEntries(d.loadLedger, s3Ledger)
		}
		if s3Snap.Seq > d.s3SyncSeq || len(s3Snap.Parts) > 0 {
			reconciledParts, addDiff, remDiff, changed := reconcileHybridManifest(snap.Parts, s3Snap.Parts)
			if changed || s3Snap.Seq > d.s3SyncSeq {
				snap.Parts = reconciledParts
				reconcileAdd = addDiff
				reconcileRemove = remDiff
				reconcileS3Seq = s3Snap.Seq
			}
		}
	}

	hasCold := false
	hasS3 := false
	for i := range snap.Parts {
		switch snap.Parts[i].Location {
		case manifest.LocationLocalCold:
			hasCold = true
		case manifest.LocationS3:
			hasS3 = true
		}
	}

	var liveNames map[string]struct{}
	var liveLoc map[string]manifest.Location
	if !hasCold && !hasS3 && d.coldPath == "" {
		liveNames = make(map[string]struct{}, len(snap.Parts))
		for i := range snap.Parts {
			liveNames[snap.Parts[i].Key] = struct{}{}
			if bs := snap.Parts[i].BlobSidecar; bs != nil && bs.Name != "" {
				liveNames[filepath.Base(bs.Name)] = struct{}{}
			}
		}
	} else {
		liveLoc = make(map[string]manifest.Location, len(snap.Parts))
		for i := range snap.Parts {
			pe := &snap.Parts[i]
			liveLoc[pe.Key] = pe.Location
			if bs := pe.BlobSidecar; bs != nil && bs.Name != "" {
				liveLoc[filepath.Base(bs.Name)] = pe.Location
			}
		}
	}

	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	// The names of parts set aside are not given to parts again.
	kept, _ := os.ReadDir(filepath.Join(path, lostName))
	for _, e := range kept {
		d.skipID(e.Name())
	}
	var unnamed []string
	var staleHot []string
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, partSuffix) && !strings.HasSuffix(name, part.BlobSidecarSuffix) && !strings.HasSuffix(name, tmpSuffix) {
			continue
		}
		d.skipID(name)
		if liveNames != nil {
			if _, ok := liveNames[name]; !ok {
				if missing && strings.HasSuffix(name, partSuffix) {
					return nil, fmt.Errorf("%w: part %s has no manifest", ErrManifest, name)
				}
				unnamed = append(unnamed, name)
			}
			continue
		}
		loc, ok := liveLoc[name]
		if !ok {
			// A finished part is written after the manifest exists, so one
			// without a manifest lost it and may be live.
			if missing && strings.HasSuffix(name, partSuffix) {
				return nil, fmt.Errorf("%w: part %s has no manifest", ErrManifest, name)
			}
			unnamed = append(unnamed, name)
		} else if loc != manifest.LocationLocal {
			// Part is live on another tier (e.g. crash after manifest commit
			// before unlinking the hot copy). Clean once the live copy opens.
			staleHot = append(staleHot, name)
		}
	}

	var staleCold []string
	var coldLost []string
	coldDirMissing := false
	if hasCold && d.coldPath == "" {
		if opts.ColdOnMissing != ColdOnMissingSetAside {
			return nil, fmt.Errorf("%w: manifest references cold parts but storage.cold_local_dir is not configured", ErrColdVolumeUnavailable)
		}
		coldDirMissing = true
		d.coldUnavailable.Store(true)
	} else if d.coldPath != "" {
		coldEntries, cerr := readDirEntries(d.coldPath)
		switch {
		case cerr == nil:
			for _, e := range coldEntries {
				name := e.Name()
				if !strings.HasSuffix(name, partSuffix) && !strings.HasSuffix(name, tmpSuffix) {
					continue
				}
				d.skipID(name)
				loc, ok := liveLoc[name]
				if !ok {
					if slot >= 0 || strings.HasSuffix(name, tmpSuffix) {
						staleCold = append(staleCold, name)
					} else {
						coldLost = append(coldLost, name)
					}
				} else if loc != manifest.LocationLocalCold {
					// Stale aborted move copy or un-unlinked reverse move copy.
					staleCold = append(staleCold, name)
				}
			}
		case errors.Is(cerr, os.ErrNotExist) && !hasCold:
			// Fresh cold directory with no cold parts yet; created lazily on first move.
		case hasCold:
			if opts.ColdOnMissing != ColdOnMissingSetAside {
				return nil, fmt.Errorf("%w: %s: %w", ErrColdVolumeUnavailable, d.coldPath, cerr)
			}
			coldDirMissing = true
			d.coldUnavailable.Store(true)
		}
	}

	// Restore the same part positions used by the live table before the restart.
	openParts := snap.Parts
	if coldDirMissing {
		openParts = make([]manifest.PartEntry, 0, len(snap.Parts))
		for i := range snap.Parts {
			pe := &snap.Parts[i]
			if pe.Run >= d.nextRun.Load() {
				d.nextRun.Store(pe.Run + 1)
			}
			d.skipEntryID(pe)
			if pe.Location == manifest.LocationLocalCold {
				d.missingCold = append(d.missingCold, *pe)
				continue
			}
			openParts = append(openParts, *pe)
		}
	} else {
		for i := range snap.Parts {
			pe := &snap.Parts[i]
			if pe.Run >= d.nextRun.Load() {
				d.nextRun.Store(pe.Run + 1)
			}
			d.skipEntryID(pe)
		}
	}
	handles, refs, missingEntries, badIdx, err := d.openManyEntries(openParts, opts.ColdOnMissing == ColdOnMissingSetAside)
	if err != nil {
		bad := &openParts[badIdx]
		if bad.Location == manifest.LocationLocalCold && errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s (%s): %w", ErrColdVolumeUnavailable, d.coldPath, bad.Key, err)
		}
		return nil, fmt.Errorf("%w: %s: %w", ErrManifest, bad.Key, err)
	}
	if len(missingEntries) > 0 {
		d.coldUnavailable.Store(true)
		d.missingCold = append(d.missingCold, missingEntries...)
	}
	for i, h := range handles {
		d.live[h] = refs[i]
	}
	if err := d.table.Apply(handles, nil); err != nil {
		return nil, err
	}
	// Files are cut and removed only once every live part has opened: when
	// one is missing, an unnamed file may hold the only copy of its rows.
	if d.lost, err = tidy(path, unnamed, valid, len(log), slot >= 0); err != nil {
		d.table.Close()

		return nil, err
	}
	// Clean stale duplicates whose live copy on the other volume opened cleanly.
	// If a cold part is set aside (missing), keep any stale hot copy untouched.
	var missingKeys map[string]struct{}
	if len(d.missingCold) > 0 {
		missingKeys = make(map[string]struct{}, len(d.missingCold))
		for i := range d.missingCold {
			missingKeys[d.missingCold[i].Key] = struct{}{}
		}
	}
	if len(staleHot) > 0 {
		removeFilesInDir(path, staleHot, missingKeys)
	}
	if len(staleCold) > 0 {
		removeFilesInDir(d.coldPath, staleCold, nil)
	}
	if len(coldLost) > 0 {
		if lostCold, lerr := tidy(d.coldPath, coldLost, 0, 0, false); lerr == nil {
			d.lost = append(d.lost, lostCold...)
		}
	}
	if d.log, err = os.OpenFile(file, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644); err != nil {
		d.table.Close()

		return nil, err
	}
	if d.end, err = os.OpenFile(filepath.Join(path, endName), os.O_RDWR|os.O_CREATE, 0o644); err != nil {
		d.log.Close()
		d.table.Close()

		return nil, err
	}
	d.slot = max(slot, 0)
	d.mark(d.slot, manifest.EndMark{Size: d.size, First: d.first})
	if reconcileS3Seq > d.s3SyncSeq || len(reconcileAdd) > 0 || len(reconcileRemove) > 0 {
		nextSeq := d.seq + 1
		rec := manifest.DeltaRecord{
			Seq:             nextSeq,
			ParentSeq:       d.seq,
			WriterEpoch:     d.epoch,
			WriterID:        d.writerID,
			CommitNonce:     manifest.NewUUIDv7(),
			CommittedAtMs:   time.Now().UTC().UnixMilli(),
			WALWatermarkSeq: d.walWatermarkSeq.Load(),
			NextRunID:       d.nextRun.Load(),
			Add:             reconcileAdd,
			Remove:          reconcileRemove,
			Extensions:      []manifest.Extension{manifest.EncodeS3SyncSeq(reconcileS3Seq)},
		}
		if encoded, encErr := manifest.EncodeRecord(nil, &rec, false); encErr != nil {
			d.Close()
			return nil, encErr
		} else if aerr := d.appendLog(encoded); aerr != nil {
			d.Close()
			return nil, aerr
		}
		d.seq = nextSeq
		d.s3SyncSeq = reconcileS3Seq
	}
	d.trim()

	return d, nil
}

// openS3Primary initializes a Dir backed solely by S3 LXMF v1 manifests with
// 0 .part GETs at startup, plus ephemeral local staging recovery.
func (d *Dir) openS3Primary(stagingMaxBytes int64) (*Dir, error) {
	if d.objStore == nil || d.s3Manifest == nil {
		return nil, fmt.Errorf("%w: s3_primary mode requires objstore and s3 manifest", ErrS3Unavailable)
	}
	s3Snap, err := d.s3Manifest.Open(context.Background())
	if err != nil {
		return nil, fmt.Errorf("open s3 primary manifest: %w", err)
	}
	d.mstore = d.s3Manifest
	d.seq = s3Snap.Seq
	d.s3SyncSeq = s3Snap.Seq
	d.epoch = s3Snap.WriterEpoch
	d.walWatermarkSeq.Store(s3Snap.WALWatermarkSeq)
	d.walCommittedAbove = manifest.DecodeWALCommittedSeqs(s3Snap.Extensions, s3Snap.WALWatermarkSeq)
	if s3Ledger, lerr := manifest.DecodeLoadLedgerEntries(s3Snap.Extensions); lerr == nil && len(s3Ledger) > 0 {
		d.loadLedger = s3Ledger
	}
	if s3Snap.NextRunID > d.nextRun.Load() {
		d.nextRun.Store(s3Snap.NextRunID)
	}

	// Clean any stray ephemeral .tmp files from an interrupted flush or merge.
	if entries, rerr := os.ReadDir(d.path); rerr == nil {
		for _, e := range entries {
			name := e.Name()
			if strings.HasSuffix(name, tmpSuffix) {
				_ = os.Remove(filepath.Join(d.path, name))
			}
		}
	}

	handles := make([]*Handle, 0, len(s3Snap.Parts))
	for i := range s3Snap.Parts {
		pe := s3Snap.Parts[i]
		if pe.Run >= d.nextRun.Load() {
			d.nextRun.Store(pe.Run + 1)
		}
		d.skipEntryID(&pe)
		h, ref := d.newRemoteHandle(pe)
		d.live[h] = ref
		handles = append(handles, h)
	}

	d.staging = newS3StagingQueue(d, stagingMaxBytes)
	stagedHandles, stagedRefs, err := d.staging.recover()
	if err != nil {
		d.table.Close()
		return nil, err
	}
	for i, h := range stagedHandles {
		d.live[h] = stagedRefs[i]
		handles = append(handles, h)
	}

	if err := d.table.Apply(handles, nil); err != nil {
		d.table.Close()
		return nil, err
	}
	d.staging.start()
	return d, nil
}

type hybridPartIdentity struct {
	partID    uint64
	run       uint64
	partition int64
	rows      uint64
	size      uint64
	minTime   int64
	maxTime   int64
}

func partIdentity(pe manifest.PartEntry) hybridPartIdentity {
	return hybridPartIdentity{
		partID:    pe.PartID,
		run:       pe.Run,
		partition: pe.Partition,
		rows:      pe.Rows,
		size:      pe.Size,
		minTime:   pe.MinTime,
		maxTime:   pe.MaxTime,
	}
}

// reconcileHybridManifest reconciles local LXMF v1 live parts against the
// authoritative S3 LXMF v1 live parts after a crash between S3 CAS commit and
// local manifest sync. S3 is authoritative for LocationS3 parts; local copies
// whose identity already committed to S3 are replaced by the S3 PartEntry.
func reconcileHybridManifest(localParts, s3Parts []manifest.PartEntry) (
	merged []manifest.PartEntry,
	add []manifest.PartEntry,
	remove []manifest.RetiredEntry,
	changed bool,
) {
	s3ByKey := make(map[string]manifest.PartEntry, len(s3Parts))
	s3ByIdentity := make(map[hybridPartIdentity]manifest.PartEntry, len(s3Parts))
	for _, pe := range s3Parts {
		s3ByKey[pe.Key] = pe
		s3ByIdentity[partIdentity(pe)] = pe
	}

	localS3Keys := make(map[string]struct{})
	merged = make([]manifest.PartEntry, 0, len(localParts)+len(s3Parts))
	nowMs := time.Now().UTC().UnixMilli()

	for _, pe := range localParts {
		if pe.Location == manifest.LocationS3 {
			if _, ok := s3ByKey[pe.Key]; !ok {
				// Retired on S3 before local manifest recorded the removal.
				remove = append(remove, manifest.RetiredEntry{
					Key:         pe.Key,
					Location:    pe.Location,
					Size:        pe.Size,
					RetiredAtMs: nowMs,
				})
				changed = true
				continue
			}
			localS3Keys[pe.Key] = struct{}{}
			merged = append(merged, pe)
			continue
		}
		if _, offloaded := s3ByIdentity[partIdentity(pe)]; offloaded {
			// Crash happened after S3 CAS commit and before local LXMF swap.
			remove = append(remove, manifest.RetiredEntry{
				Key:         pe.Key,
				Location:    pe.Location,
				Size:        pe.Size,
				RetiredAtMs: nowMs,
			})
			changed = true
			continue
		}
		merged = append(merged, pe)
	}

	for _, pe := range s3Parts {
		if _, ok := localS3Keys[pe.Key]; !ok {
			merged = append(merged, pe)
			add = append(add, pe)
			changed = true
		}
	}
	return merged, add, remove, changed
}

func (d *Dir) partsPrefix() string {
	p := strings.TrimRight(d.objPrefix, "/")
	if p == "" {
		return "parts/"
	}
	return p + "/parts/"
}

func (d *Dir) uploadFile(ctx context.Context, key, srcPath string, size int64) (objstore.ObjectMeta, [32]byte, error) {
	if d.uploadFileFn != nil {
		return d.uploadFileFn(ctx, d.objStore, key, srcPath, size)
	}
	return StreamUploadPartFile(ctx, d.objStore, key, srcPath, size, d.uploadPool)
}

// remoteSidecarSource adapts a remote part.PartSource to also implement
// part.BlobSidecarOpener so external .lxblob sidecars open lazily through
// Dir.openRemoteSource on the first cold blob read.
type remoteSidecarSource struct {
	part.PartSource
	open      func(entry manifest.PartEntry) part.PartSource
	impactKey string
	impacts   *manifest.ImpactRef
}

// OpenImpactSource constructs a lazy tiered reader with the companion's own
// cache identity. Only ranked queries call this method.
func (s *remoteSidecarSource) OpenImpactSource() (part.PartSource, int64, error) {
	ref := s.impacts
	if ref == nil {
		return nil, 0, nil
	}
	src := s.open(manifest.PartEntry{Key: s.impactKey, Size: ref.Size, ETag: ref.ETag, Location: manifest.LocationS3})
	if src == nil {
		return nil, 0, ErrS3Unavailable
	}
	return src, int64(ref.Tail), nil
}

func (s *remoteSidecarSource) PinSectionClass(ctx context.Context, off, length int64, class objstore.PriorityClass) (part.SectionView, error) {
	if cs, ok := s.PartSource.(part.ClassPartSource); ok {
		return cs.PinSectionClass(ctx, off, length, class)
	}

	return s.PartSource.PinRange(ctx, off, length)
}

func (s *remoteSidecarSource) PrefetchSectionClass(ctx context.Context, ranges []part.ByteRange, class objstore.PriorityClass) {
	if cs, ok := s.PartSource.(part.ClassPartSource); ok {
		cs.PrefetchSectionClass(ctx, ranges, class)

		return
	}
	s.PartSource.PrefetchRanges(ctx, ranges)
}

func (s *remoteSidecarSource) InvalidateRange(off, length int64) {
	if inv, ok := s.PartSource.(part.RangeInvalidator); ok {
		inv.InvalidateRange(off, length)
	}
}

func (s *remoteSidecarSource) OpenBlobSidecar(ctx context.Context, ref part.BlobSidecarRef) (part.PartSource, error) {
	if opener, ok := s.PartSource.(part.BlobSidecarOpener); ok {
		return opener.OpenBlobSidecar(ctx, ref)
	}
	if s.open == nil {
		return nil, ErrS3Unavailable
	}
	src := s.open(manifest.PartEntry{
		Key:      ref.Name,
		Size:     ref.Size,
		Location: manifest.LocationS3,
	})
	if src == nil {
		return nil, ErrS3Unavailable
	}

	return src, nil
}

// newRemoteHandle builds a lazy Handle backed by OpenRemoteSource +
// part.OpenSource with 0 S3 GETs until first query selection.
func (d *Dir) newRemoteHandle(entry manifest.PartEntry) (*Handle, *partFileRef) {
	var srcMu sync.Mutex
	var openedSrc part.PartSource
	openFn := func(ctx context.Context) (*part.Part, error) {
		if d.openRemoteSource == nil {
			return nil, ErrS3Unavailable
		}
		src := d.openRemoteSource(entry)
		if src == nil {
			return nil, ErrS3Unavailable
		}
		openSrc := src
		if entry.Impacts != nil || entry.BlobSidecar != nil && entry.BlobSidecar.Name != "" {
			wrapped := &remoteSidecarSource{PartSource: src, open: d.openRemoteSource, impacts: entry.Impacts}
			if entry.Impacts != nil {
				wrapped.impactKey = manifest.ImpactKey(entry.Key)
			}
			openSrc = wrapped
		}
		p, err := part.OpenSource(ctx, openSrc, ManifestTailHint(entry))
		if err != nil {
			_ = src.Close()
			return nil, err
		}
		srcMu.Lock()
		openedSrc = src
		srcMu.Unlock()
		return p, nil
	}
	releaseFn := func() {
		srcMu.Lock()
		src := openedSrc
		openedSrc = nil
		srcMu.Unlock()
		if src != nil {
			_ = src.Close()
		}
	}
	h := NewLazyHandle(entry, openFn, releaseFn)
	h.IndexName = d.indexName
	h.onDamaged = d.markHandleDamaged
	ref := &partFileRef{
		name: entry.Key,
		loc:  manifest.LocationS3,
		meta: PartMeta{Run: entry.Run, Tier: entry.Tier, Partition: entry.Partition},
	}
	return h, ref
}

// openStagedFile maps a locally staged s3_primary outage file so flushed rows
// remain immediately queryable while awaiting FIFO upload to S3.
func (d *Dir) openStagedFile(filePath, name string, meta PartMeta) (*Handle, *partFileRef, error) {
	if d.pool != nil {
		if err := d.pool.acquireFD(context.Background()); err != nil {
			return nil, nil, err
		}
	}
	f, err := os.Open(filePath)
	if err != nil {
		if d.pool != nil {
			d.pool.releaseFD()
		}
		return nil, nil, err
	}
	data, err := mmap.Map(f, mmap.RDONLY, 0)
	if err != nil {
		f.Close()
		if d.pool != nil {
			d.pool.releaseFD()
		}
		return nil, nil, err
	}
	f = closeFileAfterMmap(f)
	holdsFD := f != nil
	if !holdsFD && d.pool != nil {
		d.pool.releaseFD()
	}
	var hint part.TailHint
	if len(data) >= 64 {
		if h, herr := part.ParseTailHint(data[len(data)-64:], int64(len(data))); herr == nil {
			hint = h
		}
	}
	src := &localMMapSource{
		id:     part.PartID{Key: name, Size: int64(len(data))},
		data:   data,
		policy: part.LocalIOPolicy(),
		advise: false,
		pool:   d.pool,
	}
	p, err := part.OpenSource(context.Background(), src, hint)
	if err != nil {
		_ = data.Unmap()
		if f != nil {
			f.Close()
		}
		if holdsFD && d.pool != nil {
			d.pool.releaseFD()
		}
		return nil, nil, err
	}
	entry := buildPartEntry(name, manifest.LocationLocal, meta, p, uint64(len(data)))
	ref := &partFileRef{name: name, loc: manifest.LocationLocal, staged: true, meta: meta, size: int64(len(data)), data: data}
	rk := retiredKey{name: name, loc: manifest.LocationLocal}
	h := NewHandle(p, func() {
		_ = data.Unmap()
		if f != nil {
			f.Close()
		}
		if holdsFD && d.pool != nil {
			d.pool.releaseFD()
		}
		d.retiredMu.Lock()
		if d.retired[rk] == ref {
			_ = os.Remove(filePath)
			delete(d.retired, rk)
		}
		d.retiredMu.Unlock()
	})
	h.PartMeta = meta
	h.Entry = entry
	h.IndexName = d.indexName
	h.setMappedRanges(data, nil)
	h.onDamaged = d.markHandleDamaged
	return h, ref, nil
}

// Mode returns the configured StorageMode of this directory.
func (d *Dir) Mode() StorageMode { return d.mode }

// ObjStore returns the configured object store, or nil in local mode.
func (d *Dir) ObjStore() objstore.Store { return d.objStore }

// S3Manifest returns the configured S3 LXMF v1 manifest store, or nil.
func (d *Dir) S3Manifest() *manifest.S3Store { return d.s3Manifest }

// StagingBacklogBytes returns the bytes currently queued in local NVMe staging
// awaiting upload to S3 in s3_primary mode.
func (d *Dir) StagingBacklogBytes() int64 { return d.staging.backlog() }

// StagingFull reports whether local NVMe outage staging hit staging_max_bytes.
func (d *Dir) StagingFull() bool { return d.staging.isFull() }

// DrainStagingOnce synchronously drains queued s3_primary staged files FIFO.
func (d *Dir) DrainStagingOnce(ctx context.Context) error { return d.staging.drainOnce(ctx) }

// WALWatermarkSeq returns the highest contiguous WAL sequence number committed
// in LXMF v1 for this directory.
func (d *Dir) WALWatermarkSeq() uint64 { return d.walWatermarkSeq.Load() }

// IsWALSeqCommitted reports whether seq is already durably materialized in this
// directory's committed parts (either <= WALWatermarkSeq or in the sparse
// out-of-order committed set).
func (d *Dir) IsWALSeqCommitted(seq uint64) bool {
	if seq == 0 {
		return false
	}
	if seq <= d.walWatermarkSeq.Load() {
		return true
	}
	d.mu.Lock()
	_, ok := d.walCommittedAbove[seq]
	d.mu.Unlock()
	return ok
}

// MaxCommittedWALSeq returns the highest WAL sequence number committed in this
// directory, including any sparse out-of-order entries above WALWatermarkSeq.
func (d *Dir) MaxCommittedWALSeq() uint64 {
	best := d.walWatermarkSeq.Load()
	d.mu.Lock()
	for seq := range d.walCommittedAbove {
		if seq > best {
			best = seq
		}
	}
	d.mu.Unlock()
	return best
}

func (d *Dir) applyWALStateLocked(newWM uint64, newAbove []uint64) {
	if newWM > d.walWatermarkSeq.Load() {
		d.walWatermarkSeq.Store(newWM)
	}
	wm := d.walWatermarkSeq.Load()
	for _, seq := range newAbove {
		if seq > wm {
			if d.walCommittedAbove == nil {
				d.walCommittedAbove = make(map[uint64]struct{}, len(newAbove))
			}
			d.walCommittedAbove[seq] = struct{}{}
		}
	}
	if len(d.walCommittedAbove) > 0 {
		for seq := range d.walCommittedAbove {
			if seq <= wm {
				delete(d.walCommittedAbove, seq)
			}
		}
		if len(d.walCommittedAbove) == 0 {
			d.walCommittedAbove = nil
		}
	}
}

func (d *Dir) walCommittedAboveSliceLocked(wm uint64) []uint64 {
	if len(d.walCommittedAbove) == 0 {
		return nil
	}
	out := make([]uint64, 0, len(d.walCommittedAbove))
	for seq := range d.walCommittedAbove {
		if seq > wm {
			out = append(out, seq)
		}
	}
	return out
}

// OpenRemoteTable populates a Table with lazy *Handle entries from a remote
// LXMF v1 Snapshot using 0 .part GET requests. Each handle carries full
// PartEntry metadata (MinTime, MaxTime, Rows, Size, ETag, TailHint) and opens
// its underlying part on first query selection via opener.
func OpenRemoteTable(
	snap manifest.Snapshot,
	opener func(ctx context.Context, entry manifest.PartEntry) (*part.Part, error),
) (*Table, error) {
	tbl := NewTable()
	if len(snap.Parts) == 0 {
		return tbl, nil
	}
	handles := make([]*Handle, len(snap.Parts))
	for i := range snap.Parts {
		entry := snap.Parts[i]
		var openFn func(ctx context.Context) (*part.Part, error)
		if opener != nil {
			openFn = func(ctx context.Context) (*part.Part, error) {
				return opener(ctx, entry)
			}
		}
		handles[i] = NewLazyHandle(entry, openFn, nil)
	}
	if err := tbl.Apply(handles, nil); err != nil {
		tbl.Close()

		return nil, err
	}

	return tbl, nil
}

// tidy cuts the manifest to the size of its whole records and clears away
// the files it does not name. When no mark says the manifest is whole, a
// finished part may be one that a lost record named: it is moved aside and
// returned, not removed.
func tidy(path string, unnamed []string, valid, size int, whole bool) (lost []string, err error) {
	if valid < size {
		if err := os.Truncate(filepath.Join(path, manifestName), int64(valid)); err != nil {
			return nil, err
		}
	}
	for _, name := range unnamed {
		file := filepath.Join(path, name)
		if whole || !strings.HasSuffix(name, partSuffix) {
			if err := os.Remove(file); err != nil {
				return lost, err
			}

			continue
		}
		if err := os.MkdirAll(filepath.Join(path, lostName), 0o755); err != nil {
			return lost, err
		}
		if err := os.Rename(file, filepath.Join(path, lostName, name)); err != nil {
			return lost, err
		}
		lost = append(lost, name)
	}

	return lost, nil
}

// Lost returns the names of the part files that the open moved into the
// lost+found directory of the table.
func (d *Dir) Lost() []string { return d.lost }

// mark notes in a slot of the end file how far a manifest has reached. The
// file is not synced: a mark that is behind its manifest claims less. A mark
// follows the sync of its record, so a crash between the two that is followed
// by the loss of exactly that record goes unseen.
func (d *Dir) mark(slot int, m manifest.EndMark) {
	_, _ = d.end.WriteAt(m.Bytes(), int64(slot)*16)
}

// skipEntryID reserves a manifest part's ID even when its file is absent from
// local directory scans (unmounted cold volumes under set_aside or S3 parts).
func (d *Dir) skipEntryID(pe *manifest.PartEntry) {
	if pe.PartID >= d.nextID.Load() {
		d.nextID.Store(pe.PartID + 1)
	}
	d.skipID(pe.Key)
}

func (d *Dir) skipID(name string) {
	if id, ok := partID(name); ok && id >= d.nextID.Load() {
		d.nextID.Store(id + 1)
	}
}

func partID(name string) (uint64, bool) {
	name = strings.TrimSuffix(strings.TrimSuffix(name, tmpSuffix), partSuffix)
	id, err := strconv.ParseUint(name, 16, 64)

	return id, err == nil
}

// buildPartEntry constructs the self-describing LXMF v1 PartEntry for a local part.
func buildPartEntry(name string, loc manifest.Location, meta PartMeta, p *part.Part, size uint64) manifest.PartEntry {
	id, _ := partID(name)
	th := p.TailHint()
	firstKey, lastKey := p.KeyRange()
	var kb *manifest.PartKeyBounds
	if len(firstKey) > 0 && len(lastKey) > 0 &&
		len(firstKey) <= manifest.MaxPartKeyBoundBytes && len(lastKey) <= manifest.MaxPartKeyBoundBytes {
		kb = &manifest.PartKeyBounds{
			FirstKey: string(firstKey),
			LastKey:  string(lastKey),
		}
	}

	var blobSidecar *manifest.BlobSidecarRef
	if bs, ok := p.BlobSidecar(); ok {
		blobSidecar = &manifest.BlobSidecarRef{
			Name:         bs.Name,
			Size:         bs.Size,
			SHA256Prefix: bs.SHA256Prefix,
		}
	}

	var folds string
	if loc == manifest.LocationS3 {
		folds = remoteTimeFolds(p)
	}
	return manifest.PartEntry{
		TimeFolds: folds,
		PartID:    id,
		Key:       name,
		Location:  loc,
		Size:      size,
		Run:       meta.Run,
		Tier:      meta.Tier,
		Partition: meta.Partition,
		Rows:      p.Rows,
		RawBytes:  p.RawBytes,
		MinTime:   p.MinTime,
		MaxTime:   p.MaxTime,
		Tail: manifest.TailHint{
			FooterOff: uint64(max(0, th.FooterOff)),
			FooterLen: uint64(max(0, th.FooterLen)),
			DirsOff:   p.DirsOff(),
			DirsLen:   p.DirsLen(),
		},
		KeyBounds:       kb,
		BlobSidecar:     blobSidecar,
		DeferredIndexes: p.DeferredIndexes(),
	}
}

func (d *Dir) dirForLocation(loc manifest.Location) string {
	if loc == manifest.LocationLocalCold && d.coldPath != "" {
		return d.coldPath
	}
	return d.path
}

func (d *Dir) partPath(name string, loc manifest.Location) string {
	return filepath.Join(d.dirForLocation(loc), name)
}

// Path returns the primary (hot) directory path.
func (d *Dir) Path() string { return d.path }

// ColdPath returns the optional cold local directory path, or empty when unset.
func (d *Dir) ColdPath() string { return d.coldPath }

// ColdUnavailable reports whether cold parts were set aside at startup because
// the cold local volume was missing or unmounted.
func (d *Dir) ColdUnavailable() bool { return d.coldUnavailable.Load() }

// MissingColdParts returns a copy of the LocationLocalCold manifest entries
// that were set aside at startup under ColdOnMissingSetAside.
func (d *Dir) MissingColdParts() []manifest.PartEntry {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.missingCold) == 0 {
		return nil
	}
	return slices.Clone(d.missingCold)
}

// localMMapSource adapts a local memory-mapped part file to part.DirectPartSource.
type localMMapSource struct {
	id     part.PartID
	data   mmap.MMap
	blocks mmap.MMap
	policy part.IOPolicy
	advise bool
	dir    string
	pool   *PartPool
}

var (
	_ part.DirectPartSource  = (*localMMapSource)(nil)
	_ part.BlobSidecarOpener = (*localMMapSource)(nil)
)

func (s *localMMapSource) OpenBlobSidecar(ctx context.Context, ref part.BlobSidecarRef) (part.PartSource, error) {
	if s.dir == "" || ref.Name == "" {
		return nil, part.ErrCorrupt
	}
	path := filepath.Join(s.dir, filepath.Base(ref.Name))
	if s.pool == nil {
		return part.OpenLocalBlobSidecar(path, ref.Name)
	}
	s.pool.opening.Add(1)
	s.pool.makeRoomForMapping()
	if err := s.pool.acquireFD(ctx); err != nil {
		s.pool.opening.Add(-1)
		return nil, err
	}
	sc, err := part.OpenLocalBlobSidecar(path, ref.Name)
	if err != nil {
		s.pool.opening.Add(-1)
		s.pool.releaseFD()
		return nil, err
	}
	holdsFD := part.KeepFileOpenAfterMmap
	if !holdsFD {
		s.pool.releaseFD()
	}
	cur := s.pool.mapped.Add(1)
	s.pool.recordPeakMapped(cur)
	s.pool.opening.Add(-1)
	if maxM := s.pool.maxMapped.Load(); maxM > 0 && cur > maxM {
		s.pool.softOvershoots.Add(1)
		s.pool.evictIfOverCap()
	} else if s.pool.overCap() {
		s.pool.evictIfOverCap()
	}
	return &pooledSidecarSource{
		LocalFileBlobSidecarSource: sc,
		pool:                       s.pool,
		holdsFD:                    holdsFD,
	}, nil
}

func (s *localMMapSource) ID() part.PartID         { return s.id }
func (s *localMMapSource) Size() int64             { return int64(len(s.data)) }
func (s *localMMapSource) IOPolicy() part.IOPolicy { return s.policy }
func (s *localMMapSource) DirectData() []byte      { return s.data }
func (s *localMMapSource) DirectBlocks() []byte    { return s.blocks }

func (s *localMMapSource) Advise(off, length int) {
	if s.advise && s.blocks != nil {
		adviseWillNeed(s.blocks, off, length)
	}
}

func (s *localMMapSource) PinRange(ctx context.Context, off, length int64) (part.SectionView, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return part.SectionView{}, err
		}
	}
	if off < 0 || length < 0 || off+length > int64(len(s.data)) {
		return part.SectionView{}, part.ErrCorrupt
	}

	return part.SectionView{Data: s.data[off : off+length]}, nil
}

func (s *localMMapSource) PinTail(ctx context.Context, _ part.TailHint) (part.SectionView, int64, int64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return part.SectionView{}, 0, 0, err
		}
	}

	return part.SectionView{Data: s.data}, 0, int64(len(s.data)), nil
}

func (s *localMMapSource) PrefetchRanges(_ context.Context, ranges []part.ByteRange) {
	if !s.advise || s.blocks == nil {
		return
	}
	for _, r := range ranges {
		if r.Len > 0 {
			adviseWillNeed(s.blocks, int(r.Off), int(r.Len))
		}
	}
}

func (s *localMMapSource) Close() error { return nil }

// openManyEntries opens manifest PartEntries concurrently across up to
// GOMAXPROCS goroutines without copying key/meta slices. When setAsideCold is
// true, missing LocationLocalCold files are returned in missing instead of failing.
func (d *Dir) openManyEntries(
	entries []manifest.PartEntry,
	setAsideCold bool,
) ([]*Handle, []*partFileRef, []manifest.PartEntry, int, error) {
	n := len(entries)
	if n == 0 {
		return nil, nil, nil, -1, nil
	}
	if n == 1 {
		pe := &entries[0]
		if pe.Location == manifest.LocationS3 {
			h, ref := d.newRemoteHandle(*pe)
			return []*Handle{h}, []*partFileRef{ref}, nil, -1, nil
		}
		h, ref, err := d.openAt(pe.Key, pe.Location, PartMeta{Run: pe.Run, Tier: pe.Tier, Partition: pe.Partition})
		if err != nil {
			if setAsideCold && pe.Location == manifest.LocationLocalCold && errors.Is(err, os.ErrNotExist) {
				return nil, nil, []manifest.PartEntry{*pe}, -1, nil
			}
			return nil, nil, nil, 0, err
		}

		return []*Handle{h}, []*partFileRef{ref}, nil, -1, nil
	}
	handles := make([]*Handle, n)
	refs := make([]*partFileRef, n)
	errs := make([]error, n)
	workers := min(n, runtime.GOMAXPROCS(0))
	if d.pool != nil {
		if capM := d.pool.effectiveCap(); capM > 0 && workers > capM {
			workers = capM
		}
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := int(next.Add(1)) - 1; i < n; i = int(next.Add(1)) - 1 {
				pe := &entries[i]
				if pe.Location == manifest.LocationS3 {
					handles[i], refs[i] = d.newRemoteHandle(*pe)
					continue
				}
				handles[i], refs[i], errs[i] = d.openAt(pe.Key, pe.Location, PartMeta{Run: pe.Run, Tier: pe.Tier, Partition: pe.Partition})
			}
		}()
	}
	wg.Wait()
	var missing []manifest.PartEntry
	for i, err := range errs {
		if err == nil {
			continue
		}
		if setAsideCold && entries[i].Location == manifest.LocationLocalCold && errors.Is(err, os.ErrNotExist) {
			missing = append(missing, entries[i])
			continue
		}
		for _, h := range handles {
			if h != nil {
				h.release()
			}
		}

		return nil, nil, nil, i, err
	}
	if len(missing) > 0 {
		keptH := handles[:0]
		keptR := refs[:0]
		for i := range handles {
			if handles[i] != nil {
				keptH = append(keptH, handles[i])
				keptR = append(keptR, refs[i])
			}
		}
		handles, refs = keptH, keptR
	}

	return handles, refs, missing, -1, nil
}

// openManyAt opens names concurrently across up to GOMAXPROCS goroutines at
// their respective Location directories, preserving order and releasing every
// opened handle if any fails.
func (d *Dir) openManyAt(
	names []string,
	locs []manifest.Location,
	metas []PartMeta,
) ([]*Handle, []*partFileRef, int, error) {
	n := len(names)
	if n == 0 {
		return nil, nil, -1, nil
	}
	if n == 1 {
		h, ref, err := d.openAt(names[0], locs[0], metas[0])
		if err != nil {
			return nil, nil, 0, err
		}

		return []*Handle{h}, []*partFileRef{ref}, -1, nil
	}
	handles := make([]*Handle, n)
	refs := make([]*partFileRef, n)
	errs := make([]error, n)
	workers := min(n, runtime.GOMAXPROCS(0))
	if d.pool != nil {
		if capM := d.pool.effectiveCap(); capM > 0 && workers > capM {
			workers = capM
		}
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := int(next.Add(1)) - 1; i < n; i = int(next.Add(1)) - 1 {
				handles[i], refs[i], errs[i] = d.openAt(names[i], locs[i], metas[i])
			}
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			for _, h := range handles {
				if h != nil {
					h.release()
				}
			}

			return nil, nil, i, err
		}
	}

	return handles, refs, -1, nil
}

// open maps a part file in the primary directory.
func (d *Dir) open(name string, meta PartMeta) (*Handle, *partFileRef, error) {
	return d.openAt(name, manifest.LocationLocal, meta)
}

func (d *Dir) openLocalMapping(ctx context.Context, file, name string, loc manifest.Location) (*localMapping, error) {
	if d.pool != nil {
		if err := d.pool.acquireFD(ctx); err != nil {
			return nil, err
		}
	}
	f, err := os.Open(file)
	if err != nil {
		if d.pool != nil {
			d.pool.releaseFD()
		}
		return nil, err
	}
	data, err := mmap.Map(f, mmap.RDONLY, 0)
	if err != nil {
		f.Close()
		if d.pool != nil {
			d.pool.releaseFD()
		}
		return nil, err
	}
	var hint part.TailHint
	var blocks mmap.MMap
	if readAdvice {
		// Suppress kernel readahead on data before touching EOF so cold
		// opens never fault block 0, then prefetch only the exact hot tail.
		adviseRandom(data)
		if len(data) >= 64 {
			if h, herr := part.ParseTailHint(data[len(data)-64:], int64(len(data))); herr == nil {
				hint = h
				adviseWillNeed(data, int(hint.HotTailOff), len(data)-int(hint.HotTailOff))
			}
		}
		// Column chunks and token filter pages are read through a second
		// MADV_RANDOM mapping so their advice stays separate from data.
		if blocks, err = mmap.Map(f, mmap.RDONLY, 0); err != nil {
			_ = data.Unmap()
			f.Close()
			if d.pool != nil {
				d.pool.releaseFD()
			}
			return nil, err
		}
		adviseRandom(blocks)
	}
	var etag string
	if fi, serr := f.Stat(); serr == nil {
		etag = fmt.Sprintf("%x-%x", fi.ModTime().UnixNano(), fi.Size())
	}
	f = closeFileAfterMmap(f)
	holdsFD := f != nil
	if !holdsFD && d.pool != nil {
		d.pool.releaseFD()
	}
	src := &localMMapSource{
		id:     part.PartID{Key: name, ETag: etag, Size: int64(len(data))},
		data:   data,
		blocks: blocks,
		policy: part.LocalIOPolicy(),
		advise: readAdvice,
		dir:    d.dirForLocation(loc),
		pool:   d.pool,
	}
	p, err := part.OpenSource(ctx, src, hint)
	if err != nil {
		_ = data.Unmap()
		if blocks != nil {
			_ = blocks.Unmap()
		}
		if f != nil {
			f.Close()
		}
		if holdsFD && d.pool != nil {
			d.pool.releaseFD()
		}
		return nil, err
	}
	if readAdvice {
		p.Detach()
		p.SetDirReadAhead(func(off, n int) { adviseWillNeed(data, off, n) })
	}
	return &localMapping{
		part:    p,
		data:    data,
		blocks:  blocks,
		f:       f,
		holdsFD: holdsFD,
	}, nil
}

// openAt maps a part file at loc (LocationLocal or LocationLocalCold) using
// identical zero-copy mmap DirectPartSource and wraps it in a handle that
// unmaps it, and deletes it once dead, when its last reader is gone.
func (d *Dir) openAt(name string, loc manifest.Location, meta PartMeta) (*Handle, *partFileRef, error) {
	file := d.partPath(name, loc)
	if d.pool != nil {
		d.pool.opening.Add(1)
		d.pool.makeRoomForMapping()
	}
	m, err := d.openLocalMapping(context.Background(), file, name, loc)
	if err != nil {
		if d.pool != nil {
			d.pool.opening.Add(-1)
		}
		return nil, nil, err
	}
	entry := buildPartEntry(name, loc, meta, m.part, uint64(len(m.data)))
	rk := retiredKey{name: name, loc: loc}
	if d.pool != nil {
		ref := &partFileRef{name: name, loc: loc, meta: meta, size: int64(len(m.data))}
		h := newPooledHandle(
			entry,
			d.pool,
			m,
			func(ctx context.Context) (*localMapping, error) {
				return d.openLocalMapping(ctx, file, name, loc)
			},
			func() {
				d.retiredMu.Lock()
				if d.retired[rk] == ref {
					os.Remove(file)
					delete(d.retired, rk)
				}
				d.retiredMu.Unlock()
			},
		)
		d.pool.opening.Add(-1)
		h.IndexName = d.indexName
		h.onDamaged = d.markHandleDamaged
		return h, ref, nil
	}
	ref := &partFileRef{name: name, loc: loc, meta: meta, size: int64(len(m.data)), data: m.data, blocks: m.blocks}
	h := NewHandle(m.part, func() {
		_ = m.data.Unmap()
		if m.blocks != nil {
			_ = m.blocks.Unmap()
		}
		if m.f != nil {
			m.f.Close()
		}
		d.retiredMu.Lock()
		if d.retired[rk] == ref {
			os.Remove(file)
			delete(d.retired, rk)
		}
		d.retiredMu.Unlock()
	})
	h.PartMeta = meta
	h.Entry = entry
	h.IndexName = d.indexName
	h.setMappedRanges(m.data, m.blocks)
	h.onDamaged = d.markHandleDamaged

	return h, ref, nil
}

func (d *Dir) slog() *slog.Logger {
	if d.logger != nil {
		return d.logger
	}
	return slog.Default()
}

func (d *Dir) markHandleDamaged(h *Handle, err *PartReadError) {
	d.damagedMu.Lock()
	if d.damagedParts == nil {
		d.damagedParts = make(map[*Handle]struct{})
	}
	d.damagedParts[h] = struct{}{}
	d.hasDamaged.Store(true)
	d.damagedMu.Unlock()
	d.slog().Error("part unreadable during query",
		"index", err.Index,
		"part", err.Part,
		"error", err.Cause,
	)
}

func (d *Dir) clearRetiredDamaged(removed []*Handle) {
	if !d.hasDamaged.Load() || len(removed) == 0 {
		return
	}
	d.damagedMu.Lock()
	for _, h := range removed {
		delete(d.damagedParts, h)
	}
	d.hasDamaged.Store(len(d.damagedParts) > 0)
	d.damagedMu.Unlock()
}

// HasDamagedParts reports whether any live part failed to read at runtime.
func (d *Dir) HasDamagedParts() bool { return d.hasDamaged.Load() }

// DamagedPartCount returns how many live parts have failed to read at runtime.
func (d *Dir) DamagedPartCount() int {
	if !d.hasDamaged.Load() {
		return 0
	}
	d.damagedMu.Lock()
	n := len(d.damagedParts)
	d.damagedMu.Unlock()
	return n
}

// SetOnRetire registers a callback invoked when committed parts are retired
// by compaction, retention, or directory close.
func (d *Dir) SetOnRetire(fn func(cacheID uint64)) {
	d.mu.Lock()
	d.onRetire = fn
	d.mu.Unlock()
}

// SetOnFence registers a callback invoked when this directory is fenced by a
// higher manifest WriterEpoch so background flush and merge loops halt.
func (d *Dir) SetOnFence(fn func(error)) {
	d.mu.Lock()
	d.onFence = fn
	d.mu.Unlock()
}

// SetOnDrain registers a callback invoked after a staged S3 part finishes
// draining to LocationS3 and replaces its local staged handle.
func (d *Dir) SetOnDrain(fn func()) {
	d.mu.Lock()
	d.onDrain = fn
	d.mu.Unlock()
}

// SetManifestStore attaches an external manifest.Store (such as *manifest.S3Store)
// for synchronized CAS commits and writer fencing.
func (d *Dir) SetManifestStore(store manifest.Store) {
	d.mu.Lock()
	d.mstore = store
	d.mu.Unlock()
}

// Fence transitions d into the fenced state so all subsequent writes fail with
// manifest.ErrFenced and health probes report writer_fenced.
func (d *Dir) Fence(err error) {
	if err == nil {
		err = manifest.ErrFenced
	} else if !errors.Is(err, manifest.ErrFenced) {
		err = fmt.Errorf("%w: %w", manifest.ErrFenced, err)
	}
	if d.failed.CompareAndSwap(nil, &err) {
		d.mu.Lock()
		cb := d.onFence
		d.mu.Unlock()
		if cb != nil {
			cb(err)
		}
	}
}

// Fenced reports whether d has been fenced by a higher manifest WriterEpoch.
func (d *Dir) Fenced() bool {
	if f := d.failed.Load(); f != nil {
		return errors.Is(*f, manifest.ErrFenced)
	}

	return false
}

// NewRun returns a run number no part of the table has.
func (d *Dir) NewRun() uint64 { return d.nextRun.Add(1) - 1 }

// Table returns the table of live parts.
func (d *Dir) Table() *Table { return d.table }

// ReleasePages lets go of the pages of the live part files that this process
// holds in memory through their mappings; reads bring them back from the
// page cache or the disk. The kernel does not drop cached pages that a
// process still maps, so a cold read is measured after this call.
func (d *Dir) ReleasePages() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for h, ref := range d.live {
		if h.pool != nil {
			h.releasePages()
			continue
		}
		if ref.data != nil {
			adviseDontNeed(ref.data)
		}
		if ref.blocks != nil {
			adviseDontNeed(ref.blocks)
		}
		if h.IsOpen() {
			h.ForgetReadAhead()
		}
	}
}

// PartFile is a part being written; it becomes visible through Commit, which
// records Meta with it.
type PartFile struct {
	Meta PartMeta

	f    *os.File
	name string
	loc  manifest.Location
	tmp  string
	size int64
	// begun is how much of the file the device was asked to start on.
	begun int64
	// synced records that syncFile has completed for this file.
	synced bool
	// noWriteback skips background writeback for disposable staged files
	// that are expected to be merged and unlinked before Commit.
	noWriteback bool
	// before, when set, runs ahead of every write, which fails with what it
	// returns.
	before func() error
}

// writebackStep is the bytes written to a part file between requests to
// the device to start on them.
const writebackStep = 1 << 20

// Create starts a part file in the primary directory (or ephemeral staging in
// s3_primary mode) that is a run of its own. Any number of them can be written
// at once.
func (d *Dir) Create() (*PartFile, error) {
	if d.mode == StorageModeS3Primary {
		return d.CreateAt(manifest.LocationS3)
	}
	return d.CreateAt(manifest.LocationLocal)
}

// CreateAt starts a part file at loc (LocationLocal, LocationLocalCold, or
// LocationS3). LocationS3 files are staged as disposable .tmp files under
// d.path until Commit uploads them to S3.
func (d *Dir) CreateAt(loc manifest.Location) (*PartFile, error) {
	targetDir := d.path
	if loc == manifest.LocationLocalCold {
		if d.coldPath == "" {
			return nil, ErrColdVolumeNotConfigured
		}
		if d.coldUnavailable.Load() {
			return nil, ErrColdVolumeUnavailable
		}
		if err := os.MkdirAll(d.coldPath, 0o755); err != nil {
			return nil, err
		}
		targetDir = d.coldPath
	}
	name := fmt.Sprintf("%016x%s", d.nextID.Add(1)-1, partSuffix)
	tmp := filepath.Join(targetDir, name+tmpSuffix)
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}

	pf := &PartFile{Meta: PartMeta{Run: d.NewRun()}, f: f, name: name, loc: loc, tmp: tmp}
	if loc == manifest.LocationS3 {
		pf.noWriteback = true
	}
	return pf, nil
}

// createStaged starts a disposable part file whose writes stay in the OS page
// cache without triggering background writeback.
func (d *Dir) createStaged() (*PartFile, error) {
	pf, err := d.Create()
	if err != nil {
		return nil, err
	}
	pf.noWriteback = true

	return pf, nil
}

// Write appends part bytes to the file.
func (pf *PartFile) Write(p []byte) (int, error) {
	if pf.before != nil {
		if err := pf.before(); err != nil {
			return 0, err
		}
	}

	return pf.writeRaw(p)
}

func (pf *PartFile) writeRaw(p []byte) (int, error) {
	n, err := pf.f.Write(p)
	pf.size += int64(n)
	if !pf.noWriteback && pf.size-pf.begun >= writebackStep {
		startWriteback(pf.f, pf.begun, pf.size-pf.begun)
		pf.begun = pf.size
	}

	return n, err
}

const (
	asyncWriteBufSize = 1 << 20
	asyncWriteFlush   = 1 << 20
	asyncWriteReserve = 2 * asyncWriteBufSize
)

var asyncWritePool = sync.Pool{
	New: func() any {
		return &[2][]byte{
			make([]byte, 0, asyncWriteBufSize),
			make([]byte, 0, asyncWriteBufSize),
		}
	},
}

// asyncPartWriter overlaps one bounded file write with encoding the next block
// while running pf.before on the caller's goroutine. Small parts normally
// write directly, avoiding staging buffers and a background goroutine.
type asyncPartWriter struct {
	admission *IngestAdmission
	pf        *PartFile
	headBuf   [64]byte
	headLen   int
	inline    bool

	holder *[2][]byte
	cur    []byte
	spare  []byte

	started bool
	closed  bool
	jobs    chan []byte
	ready   chan []byte
	done    chan struct{}

	mu  sync.Mutex
	err error
}

func newAsyncPartWriter(pf *PartFile) *asyncPartWriter {
	return &asyncPartWriter{
		pf:     pf,
		inline: true,
	}
}

func (aw *asyncPartWriter) loadErr() error {
	aw.mu.Lock()
	err := aw.err
	aw.mu.Unlock()

	return err
}

func (aw *asyncPartWriter) setErr(err error) {
	aw.mu.Lock()
	if aw.err == nil {
		aw.err = err
	}
	aw.mu.Unlock()
}

func (aw *asyncPartWriter) promote() {
	holder := asyncWritePool.Get().(*[2][]byte)
	holder[0] = append(holder[0][:0], aw.headBuf[:aw.headLen]...)
	holder[1] = holder[1][:0]
	aw.holder = holder
	aw.cur = holder[0]
	aw.spare = holder[1]
	aw.headLen = 0
	aw.inline = false
}

func (aw *asyncPartWriter) Write(p []byte) (int, error) {
	if aw.pf.before != nil {
		if err := aw.pf.before(); err != nil {
			aw.setErr(err)

			return 0, err
		}
	}
	if err := aw.loadErr(); err != nil {
		return 0, err
	}
	// A merge may have just stopped yielding to ingest. Use its already
	// reserved buffers immediately so small writes don't tie up the newly
	// available permits in the kernel.
	if aw.inline && aw.admission.Active() {
		aw.promote()
	}
	if aw.inline {
		if aw.pf.size == 0 && aw.headLen+len(p) <= len(aw.headBuf) {
			copy(aw.headBuf[aw.headLen:], p)
			aw.headLen += len(p)

			return len(p), nil
		}
		if aw.pf.size+int64(aw.headLen+len(p)) < asyncWriteFlush {
			if aw.headLen > 0 {
				if _, err := aw.pf.writeRaw(aw.headBuf[:aw.headLen]); err != nil {
					aw.setErr(err)

					return 0, err
				}
				aw.headLen = 0
			}
			n, err := aw.pf.writeRaw(p)
			if err != nil {
				aw.setErr(err)
			}

			return n, err
		}
		aw.promote()
	}
	written := 0
	for len(p) > 0 {
		room := asyncWriteBufSize - len(aw.cur)
		k := min(len(p), room)
		aw.cur = append(aw.cur, p[:k]...)
		p = p[k:]
		written += k
		if len(aw.cur) >= asyncWriteFlush {
			if err := aw.flushCur(); err != nil {
				return written, err
			}
		}
	}

	return written, nil
}

func (aw *asyncPartWriter) flushCur() error {
	if len(aw.cur) == 0 {
		return aw.loadErr()
	}
	if !aw.started {
		aw.jobs = make(chan []byte, 1)
		aw.ready = make(chan []byte, 1)
		aw.done = make(chan struct{})
		aw.ready <- aw.spare[:0]
		aw.spare = nil
		aw.started = true
		go func() {
			defer close(aw.done)
			for buf := range aw.jobs {
				if aw.loadErr() == nil {
					if _, err := aw.pf.writeRaw(buf); err != nil {
						aw.setErr(err)
					}
				}
				aw.ready <- buf[:0]
			}
		}()
	}
	next := <-aw.ready
	if err := aw.loadErr(); err != nil {
		aw.cur = next

		return err
	}
	toWrite := aw.cur
	aw.cur = next
	aw.jobs <- toWrite

	return nil
}

func (aw *asyncPartWriter) Close() error {
	if aw.closed {
		return aw.loadErr()
	}
	if aw.loadErr() == nil {
		if aw.inline && aw.headLen > 0 {
			if _, err := aw.pf.writeRaw(aw.headBuf[:aw.headLen]); err != nil {
				aw.setErr(err)
			}
			aw.headLen = 0
		} else if len(aw.cur) > 0 {
			if !aw.started {
				if _, err := aw.pf.writeRaw(aw.cur); err != nil {
					aw.setErr(err)
				}
			} else {
				_ = aw.flushCur()
			}
		}
	}
	aw.finish()

	return aw.loadErr()
}

func (aw *asyncPartWriter) Abort() {
	if aw.closed {
		return
	}
	aw.finish()
}

func (aw *asyncPartWriter) finish() {
	if aw.started {
		close(aw.jobs)
		<-aw.done
	}
	if aw.holder != nil {
		aw.holder[0] = aw.holder[0][:0]
		aw.holder[1] = aw.holder[1][:0]
		asyncWritePool.Put(aw.holder)
		aw.holder, aw.cur, aw.spare = nil, nil, nil
	}
	aw.closed = true
}

// writeRecentFields adds a bounded copy of recent fields before the part is
// published. The source mapping is released before its footer is replaced.
func (pf *PartFile) writeRecentFields() error {
	data, err := mmap.Map(pf.f, mmap.RDONLY, 0)
	if err != nil {
		return err
	}
	var off int
	var tail []byte
	p, err := part.Open(data)
	if err == nil {
		off, tail, err = p.RecentSuffix()
	}
	if err = errors.Join(err, data.Unmap()); err != nil || len(tail) == 0 {
		return err
	}
	if _, err = pf.f.Seek(int64(off), io.SeekStart); err != nil {
		return err
	}
	pf.size = int64(off)
	_, err = pf.Write(tail)
	return err
}

// BeforeWrite makes fn run ahead of every write to the file, which lets a
// writer of less urgent parts wait its turn at the disk or give up: a write
// fails with the error fn returns.
func (pf *PartFile) BeforeWrite(fn func() error) { pf.before = fn }

// Abort discards the file.
func (pf *PartFile) Abort() {
	if pf.f != nil {
		pf.f.Close()
		pf.f = nil
	}
	os.Remove(pf.tmp)
}

// closeUnparked closes the descriptor without syncing so staged files hold no
// open descriptor while waiting to merge or be parked before Commit.
func (pf *PartFile) closeUnparked() error {
	if pf.f == nil {
		return nil
	}
	err := pf.f.Close()
	pf.f = nil

	return err
}

// park makes the written file durable and closes it, so that a load of many
// parts holds no descriptor for each until Commit publishes them. If the file
// was previously closed unparked, park reopens it read-write to sync it.
func (pf *PartFile) park() error {
	if pf.synced && pf.f == nil {
		return nil
	}
	if pf.f == nil {
		f, err := os.OpenFile(pf.tmp, os.O_RDWR, 0)
		if err != nil {
			return err
		}
		pf.f = f
	}
	if err := syncFile(pf.f); err != nil {
		return err
	}
	pf.synced = true

	return pf.closeUnparked()
}

var _ io.Writer = (*PartFile)(nil)

// Commit makes the written parts durable and swaps them for the removed
// ones in one manifest record, so a crash leaves either all of the change
// or none of it. It returns the handles of the added parts; when it fails,
// the table is unchanged and the files of the added parts are gone.
func (d *Dir) Commit(add []*PartFile, remove []*Handle) ([]*Handle, error) {
	return d.commit(add, remove, d.table.Apply)
}

// CommitWithLedger atomically commits added/removed parts together with one or
// more LoadLedgerEntry records in a single LXMF v1 manifest record.
func (d *Dir) CommitWithLedger(add []*PartFile, remove []*Handle, entries ...manifest.LoadLedgerEntry) ([]*Handle, error) {
	return d.commitWithWALAndLedger(add, remove, nil, entries, d.table.Apply)
}

// LoadedEntries returns a snapshot of all LoadLedgerEntry records currently
// tracked in this directory's manifest.
func (d *Dir) LoadedEntries() []manifest.LoadLedgerEntry {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.loadLedger) == 0 {
		return nil
	}
	out := make([]manifest.LoadLedgerEntry, len(d.loadLedger))
	copy(out, d.loadLedger)
	return out
}

// PruneLoadLedger removes LoadLedgerEntry records committed strictly before
// cutoffUnixNS and persists a checkpoint rewrite so pruned entries stay removed
// across restarts.
func (d *Dir) PruneLoadLedger(cutoffUnixNS int64) (int, error) {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return 0, ErrClosed
	}
	if failed := d.failed.Load(); failed != nil {
		d.mu.Unlock()
		return 0, *failed
	}
	kept, removed := manifest.PruneLoadLedgerEntries(d.loadLedger, cutoffUnixNS)
	if removed == 0 {
		d.mu.Unlock()
		return 0, nil
	}
	d.loadLedger = kept
	s3Manifest := d.s3Manifest
	isS3Primary := d.mode == StorageModeS3Primary
	var rewriteErr error
	if !isS3Primary {
		rewriteErr = d.rewrite()
	}
	d.mu.Unlock()

	if rewriteErr != nil {
		return 0, rewriteErr
	}
	if s3Manifest != nil {
		if _, err := s3Manifest.PruneLoadLedger(context.Background(), cutoffUnixNS); err != nil {
			return 0, err
		}
	}
	return removed, nil
}

func (d *Dir) commit(add []*PartFile, remove []*Handle, publish func(add, remove []*Handle) error) (handles []*Handle, err error) {
	return d.commitWithWALAndLedger(add, remove, nil, nil, publish)
}

type walWatermarkFunc func() (watermark uint64, committedAbove []uint64)

func (d *Dir) commitWithWAL(add []*PartFile, remove []*Handle, walFn walWatermarkFunc, publish func(add, remove []*Handle) error) (handles []*Handle, err error) {
	return d.commitWithWALAndLedger(add, remove, walFn, nil, publish)
}

// duplicateMergeInputs keeps duplicate retirement checks linear for large
// merges under the manifest lock while avoiding map allocations on small sets.
func duplicateMergeInputs(parts []*Handle) bool {
	if len(parts) <= 32 {
		for i, h := range parts {
			if slices.Contains(parts[:i], h) {
				return true
			}
		}
		return false
	}
	seen := make(map[*Handle]bool, len(parts))
	for _, h := range parts {
		if seen[h] {
			return true
		}
		seen[h] = true
	}
	return false
}

func (d *Dir) commitWithWALAndLedger(add []*PartFile, remove []*Handle, walFn walWatermarkFunc, ledger []manifest.LoadLedgerEntry, publish func(add, remove []*Handle) error) (handles []*Handle, err error) {
	if d.mode == StorageModeS3Primary || slices.ContainsFunc(add, func(pf *PartFile) bool { return pf.loc == manifest.LocationS3 }) {
		return d.commitS3WithWALAndLedger(add, remove, walFn, ledger, publish)
	}
	// Files a record may name stay for the next open to judge.
	recorded := false
	defer func() {
		if err == nil {
			return
		}
		for _, h := range handles {
			h.release()
		}
		handles = nil
		for _, pf := range add {
			if pf.f != nil {
				pf.f.Close()
			}
			if !recorded {
				os.Remove(pf.tmp)
				removeFileInDir(d.dirForLocation(pf.loc), pf.name)
			}
		}
	}()
	defer recoverWrite(&err)
	names := make([]string, len(add))
	locs := make([]manifest.Location, len(add))
	metas := make([]PartMeta, len(add))
	hasHot, hasCold := false, false
	for i, pf := range add {
		names[i], locs[i], metas[i] = pf.name, pf.loc, pf.Meta
		if pf.loc == manifest.LocationLocalCold {
			hasCold = true
		} else {
			hasHot = true
		}
	}
	if err := sideBySide(len(add), len(add), func(i int) error {
		return add[i].seal(d.partPath(names[i], locs[i]))
	}); err != nil {
		return nil, err
	}
	if hasHot || len(add) == 0 {
		if err := syncDir(d.path); err != nil {
			return nil, err
		}
	}
	if hasCold {
		if err := syncDir(d.coldPath); err != nil {
			return nil, err
		}
	}
	openedHandles, refs, _, err := d.openManyAt(names, locs, metas)
	if err != nil {
		return nil, err
	}
	handles = openedHandles

	d.mu.Lock()
	defer d.mu.Unlock()
	if failed := d.failed.Load(); failed != nil {
		return handles, *failed
	}
	nowMs := time.Now().UTC().UnixMilli()
	nextSeq := d.seq + 1
	addEntries := make([]manifest.PartEntry, len(handles))
	for i, h := range handles {
		addEntries[i] = h.Entry
	}
	gone := make([]manifest.RetiredEntry, 0, len(remove))
	if duplicateMergeInputs(remove) {
		return handles, ErrUnknownPart
	}
	for _, h := range remove {
		ref := d.live[h]
		if ref == nil {
			return handles, ErrUnknownPart
		}
		gone = append(gone, manifest.RetiredEntry{
			Key:          ref.name,
			Location:     h.Entry.Location,
			Size:         h.Entry.Size,
			RetiredAtMs:  nowMs,
			RetiredAtSeq: nextSeq,
		})
	}
	// Once the manifest may name the files, an interrupted commit is
	// unsafe to retry. Fence further writes before releasing the lock.
	published := false
	defer func() {
		if v := recover(); v != nil {
			p := reportWritePanic(v)
			if published {
				// A maintenance failure cannot undo an acknowledged commit.
				return
			}
			failure := fmt.Errorf("%w: %w", ErrFailed, p)
			d.failed.Store(&failure)
			handles, err = nil, failure
		}
	}()
	recorded = true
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
	if d.mstore != nil {
		var exts []manifest.Extension
		if len(walAbove) > 0 {
			exts = append(exts, manifest.EncodeWALCommittedSeqs(walAbove))
		}
		if len(ledger) > 0 {
			exts = append(exts, manifest.EncodeLoadLedgerEntries(ledger))
		}
		seq, cerr := d.mstore.Commit(context.Background(), manifest.CommitDelta{
			Add:             addEntries,
			Remove:          gone,
			WALWatermarkSeq: walWM,
			NextRunID:       d.nextRun.Load(),
			Extensions:      exts,
		})
		if cerr != nil {
			if errors.Is(cerr, manifest.ErrFenced) {
				d.failed.Store(&cerr)
				if d.onFence != nil {
					d.onFence(cerr)
				}
			}
			recorded = d.failed.Load() != nil

			return handles, cerr
		}
		d.seq = seq
	} else {
		var exts []manifest.Extension
		if d.mode == StorageModeHybrid && d.s3Manifest != nil {
			var s3Gone []manifest.RetiredEntry
			for _, r := range gone {
				if r.Location == manifest.LocationS3 {
					s3Gone = append(s3Gone, r)
				}
			}
			if len(s3Gone) > 0 {
				s3Seq, cerr := d.s3Manifest.Commit(context.Background(), manifest.CommitDelta{
					Remove:          s3Gone,
					WALWatermarkSeq: walWM,
					NextRunID:       d.nextRun.Load(),
				})
				if cerr != nil {
					if errors.Is(cerr, manifest.ErrFenced) {
						d.failed.Store(&cerr)
						if d.onFence != nil {
							d.onFence(cerr)
						}
					}
					recorded = d.failed.Load() != nil
					return handles, cerr
				}
				d.s3SyncSeq = s3Seq
				exts = append(exts, manifest.EncodeS3SyncSeq(s3Seq))
			}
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
			Add:             addEntries,
			Remove:          gone,
			Extensions:      exts,
		}
		encoded, encErr := manifest.EncodeRecord(nil, &rec, false)
		if encErr != nil {
			return handles, encErr
		}
		if err := d.appendLog(encoded); err != nil {
			recorded = d.failed.Load() != nil

			return handles, err
		}
		d.seq = nextSeq
	}
	d.applyWALStateLocked(walWM, walAbove)
	if len(ledger) > 0 {
		d.loadLedger = manifest.MergeLoadLedgerEntries(d.loadLedger, ledger)
	}
	for i, h := range handles {
		d.live[h] = refs[i]
	}
	d.retiredMu.Lock()
	for _, h := range remove {
		ref := d.live[h]
		if ref.loc != manifest.LocationS3 {
			d.retired[retiredKey{name: ref.name, loc: ref.loc}] = ref
		}
		delete(d.live, h)
	}
	d.retiredMu.Unlock()
	d.clearRetiredDamaged(remove)
	if err := publish(handles, remove); err != nil {
		// The record stands, so the table must follow it or stop.
		failure := fmt.Errorf("%w: %w", ErrFailed, err)
		d.failed.Store(&failure)

		return nil, failure
	}
	if d.onRetire != nil {
		for _, h := range remove {
			if cid := h.MetaCacheID(); cid != 0 {
				d.onRetire(cid)
			}
		}
	}
	published = true
	d.trim()
	written := &d.flushed
	if len(remove) > 0 {
		written = &d.merged
	}
	for _, pf := range add {
		written.Add(pf.size)
	}

	return handles, nil
}

// CommitLocationSwap atomically switches existing live parts to target
// (LocationLocal or LocationLocalCold) after their destination files have been
// written, verified, synced, renamed, and their destination directory synced.
// Old source files are marked retired and unlinked once all snapshots release
// their pinned mmap handles. committed reports whether the manifest may already
// reference the destination files.
func (d *Dir) CommitLocationSwap(old []*Handle, target manifest.Location, hooks *MoveTestHooks) (handles []*Handle, committed bool, err error) {
	if len(old) == 0 {
		return nil, false, nil
	}
	defer func() {
		if err == nil {
			return
		}
		for _, h := range handles {
			h.release()
		}
		handles = nil
	}()
	defer recoverWrite(&err)

	names := make([]string, len(old))
	locs := make([]manifest.Location, len(old))
	metas := make([]PartMeta, len(old))
	for i, h := range old {
		names[i] = h.Entry.Key
		locs[i] = target
		metas[i] = h.PartMeta
	}
	openedHandles, refs, _, err := d.openManyAt(names, locs, metas)
	if err != nil {
		return nil, false, err
	}
	handles = openedHandles

	if hooks != nil && hooks.BeforeManifestCommit != nil {
		if herr := hooks.BeforeManifestCommit(); herr != nil {
			return handles, false, herr
		}
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if failed := d.failed.Load(); failed != nil {
		return handles, false, *failed
	}
	for i, h := range old {
		if d.live[h] == nil || slices.Contains(old[:i], h) {
			return handles, false, ErrUnknownPart
		}
	}

	nowMs := time.Now().UTC().UnixMilli()
	nextSeq := d.seq + 1
	addEntries := make([]manifest.PartEntry, len(handles))
	for i, h := range handles {
		addEntries[i] = h.Entry
	}

	// Same-Key entries in Add atomically overwrite the previous Location in
	// LXMF v1 (ParseLog, LocalStore, S3Store); do not list the same Key in
	// Remove or replay would delete the newly moved part.
	if d.mstore != nil {
		seq, cerr := d.mstore.Commit(context.Background(), manifest.CommitDelta{
			Add:             addEntries,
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
			return handles, d.failed.Load() != nil, cerr
		}
		d.seq = seq
	} else {
		rec := manifest.DeltaRecord{
			Seq:             nextSeq,
			ParentSeq:       d.seq,
			WriterEpoch:     d.epoch,
			WriterID:        d.writerID,
			CommitNonce:     manifest.NewUUIDv7(),
			CommittedAtMs:   nowMs,
			WALWatermarkSeq: d.walWatermarkSeq.Load(),
			NextRunID:       d.nextRun.Load(),
			Add:             addEntries,
		}
		encoded, encErr := manifest.EncodeRecord(nil, &rec, false)
		if encErr != nil {
			return handles, false, encErr
		}
		if err := d.appendLog(encoded); err != nil {
			return handles, d.failed.Load() != nil, err
		}
		d.seq = nextSeq
	}
	committed = true

	if hooks != nil && hooks.AfterManifestCommit != nil {
		if herr := hooks.AfterManifestCommit(); herr != nil {
			// Manifest already points to target; skip marking old files retired
			// so tests can simulate a crash right after manifest commit before
			// source unlinking.
			return handles, true, herr
		}
	}

	for i, h := range handles {
		d.live[h] = refs[i]
	}
	d.retiredMu.Lock()
	for _, h := range old {
		ref := d.live[h]
		d.retired[retiredKey{name: ref.name, loc: ref.loc}] = ref
		delete(d.live, h)
	}
	d.retiredMu.Unlock()

	if err := d.table.Apply(handles, old); err != nil {
		failure := fmt.Errorf("%w: %w", ErrFailed, err)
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

// CommitPromoteParts atomically updates the Run and Tier metadata of existing
// live cold parts in place (same Key and Location, zero file/S3 data copy) so
// a non-overlapping cold delta part can join a disjoint cold base run without
// downloading or rewriting any data.
func (d *Dir) CommitPromoteParts(old []*Handle, run uint64, tier int) (handles []*Handle, err error) {
	if len(old) == 0 {
		return nil, nil
	}
	defer func() {
		if err == nil {
			return
		}
		for _, h := range handles {
			if h != nil {
				h.release()
			}
		}
		handles = nil
	}()
	defer recoverWrite(&err)

	ctx := context.Background()
	isS3 := old[0].Entry.Location == manifest.LocationS3
	entries := make([]manifest.PartEntry, len(old))
	for i, h := range old {
		if (h.Entry.Location == manifest.LocationS3) != isS3 {
			return nil, errors.New("colstore: mixed locations in CommitPromoteParts")
		}
		e := h.Entry
		e.Run = run
		e.Tier = tier
		entries[i] = e
	}

	var refs []*partFileRef
	if isS3 {
		handles = make([]*Handle, len(entries))
		refs = make([]*partFileRef, len(entries))
		for i := range entries {
			handles[i], refs[i] = d.newRemoteHandle(entries[i])
		}
	} else {
		names := make([]string, len(entries))
		locs := make([]manifest.Location, len(entries))
		metas := make([]PartMeta, len(entries))
		for i, e := range entries {
			names[i] = e.Key
			locs[i] = e.Location
			metas[i] = PartMeta{Run: e.Run, Tier: e.Tier, Partition: e.Partition}
		}
		var openedRefs []*partFileRef
		handles, openedRefs, _, err = d.openManyAt(names, locs, metas)
		if err != nil {
			return nil, err
		}
		refs = openedRefs
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if failed := d.failed.Load(); failed != nil {
		return handles, *failed
	}
	for i, h := range old {
		if d.live[h] == nil || slices.Contains(old[:i], h) {
			return handles, ErrUnknownPart
		}
	}

	nowMs := time.Now().UTC().UnixMilli()
	nextSeq := d.seq + 1
	var s3Seq uint64
	if isS3 {
		if d.s3Manifest == nil {
			return handles, ErrS3Unavailable
		}
		seq, cerr := d.s3Manifest.Commit(ctx, manifest.CommitDelta{
			Add:             entries,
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
				return handles, fmt.Errorf("%w: %w", ErrS3Unavailable, cerr)
			}
			return handles, cerr
		}
		s3Seq = seq
		if d.mode == StorageModeHybrid {
			d.s3SyncSeq = s3Seq
			rec := manifest.DeltaRecord{
				Seq:             nextSeq,
				ParentSeq:       d.seq,
				WriterEpoch:     d.epoch,
				WriterID:        d.writerID,
				CommitNonce:     manifest.NewUUIDv7(),
				CommittedAtMs:   nowMs,
				WALWatermarkSeq: d.walWatermarkSeq.Load(),
				NextRunID:       d.nextRun.Load(),
				Add:             entries,
				Extensions:      []manifest.Extension{manifest.EncodeS3SyncSeq(s3Seq)},
			}
			encoded, encErr := manifest.EncodeRecord(nil, &rec, false)
			if encErr != nil {
				return handles, encErr
			}
			if aerr := d.appendLog(encoded); aerr != nil {
				return handles, aerr
			}
			d.seq = nextSeq
		} else {
			d.seq = s3Seq
			d.s3SyncSeq = s3Seq
		}
	} else if d.mstore != nil {
		seq, cerr := d.mstore.Commit(ctx, manifest.CommitDelta{
			Add:             entries,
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
			return handles, cerr
		}
		d.seq = seq
	} else {
		rec := manifest.DeltaRecord{
			Seq:             nextSeq,
			ParentSeq:       d.seq,
			WriterEpoch:     d.epoch,
			WriterID:        d.writerID,
			CommitNonce:     manifest.NewUUIDv7(),
			CommittedAtMs:   nowMs,
			WALWatermarkSeq: d.walWatermarkSeq.Load(),
			NextRunID:       d.nextRun.Load(),
			Add:             entries,
		}
		encoded, encErr := manifest.EncodeRecord(nil, &rec, false)
		if encErr != nil {
			return handles, encErr
		}
		if aerr := d.appendLog(encoded); aerr != nil {
			return handles, aerr
		}
		d.seq = nextSeq
	}

	// Swap live handles without marking old files retired: the underlying
	// immutable object/file stays live under the promoted Run/Tier.
	for i, h := range handles {
		d.live[h] = refs[i]
	}
	for _, h := range old {
		delete(d.live, h)
	}
	if err := d.table.Apply(handles, old); err != nil {
		failure := fmt.Errorf("%w: %w", ErrFailed, err)
		d.failed.Store(&failure)
		return nil, failure
	}
	if d.mode != StorageModeS3Primary {
		d.trim()
	}

	return handles, nil
}

// replaceStagedPart atomically cancels any pending deferred unlink of
// {key, target} from an older retired handle and renames tmpName to key in
// destRoot under retiredMu, preventing a concurrently releasing pre-move
// snapshot from unlinking the newly staged destination file.
func (d *Dir) replaceStagedPart(destRoot *os.Root, tmpName, key string, target manifest.Location) error {
	d.retiredMu.Lock()
	delete(d.retired, retiredKey{name: key, loc: target})
	err := destRoot.Rename(tmpName, key)
	d.retiredMu.Unlock()
	return err
}

// Written returns the bytes of the part files committed so far: those that
// added rows and those that replaced other parts.
func (d *Dir) Written() (flushed, merged int64) { return d.flushed.Load(), d.merged.Load() }

// appendLog makes record the last of the manifest and durable. When it
// cannot, it cuts the log back to the records before; when that fails as
// well, the manifest may or may not hold the record after a restart, and the
// directory takes no further changes.
func (d *Dir) appendLog(record []byte) error {
	_, err := d.log.Write(record)
	if err == nil {
		err = syncManifest(d.log)
	}
	if err == nil {
		if d.size == 0 {
			d.first = manifest.HeaderCRC(record)
		}
		d.records++
		d.size += int64(len(record))
		d.mark(d.slot, manifest.EndMark{Size: d.size, First: d.first})

		return nil
	}
	undo := d.log.Truncate(d.size)
	if undo == nil {
		undo = syncManifest(d.log)
	}
	if undo != nil {
		failure := fmt.Errorf("%w: %w", ErrFailed, err)
		d.failed.Store(&failure)
	}

	return err
}

// A failed sync, including a panic, must run appendLog's rollback.
func syncManifest(f *os.File) (err error) {
	defer recoverWrite(&err)
	return syncFile(f)
}

// seal makes the file durable under its final name.
func (pf *PartFile) seal(name string) error {
	if !pf.synced || pf.f != nil {
		if err := pf.park(); err != nil {
			return err
		}
	}

	return os.Rename(pf.tmp, name)
}

// trim rewrites a manifest that has grown long. A rewrite that fails leaves
// a log that works, and the next change tries again.
func (d *Dir) trim() {
	if d.records > manifestRewriteAfter {
		_ = d.rewrite()
	}
}

// rewrite replaces the manifest by one LXMF v1 checkpoint record listing the live parts.
func (d *Dir) rewrite() error {
	if d.mstore != nil {
		return nil
	}
	entries := make([]manifest.PartEntry, 0, len(d.live)+len(d.missingCold))
	snap := d.table.metaSnapshot()
	defer snap.Release()
	for _, h := range snap.Parts() {
		entries = append(entries, h.Entry)
	}
	entries = append(entries, d.missingCold...)
	file := filepath.Join(d.path, manifestName)
	tmp := file + tmpSuffix
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_APPEND|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	var parentSeq uint64
	if d.seq > 0 {
		parentSeq = d.seq - 1
	}
	var exts []manifest.Extension
	if d.s3SyncSeq > 0 {
		exts = append(exts, manifest.EncodeS3SyncSeq(d.s3SyncSeq))
	}
	wm := d.walWatermarkSeq.Load()
	if above := d.walCommittedAboveSliceLocked(wm); len(above) > 0 {
		exts = append(exts, manifest.EncodeWALCommittedSeqs(above))
	}
	if len(d.loadLedger) > 0 {
		if d.ledgerRetention > 0 {
			cutoff := time.Now().Add(-d.ledgerRetention).UnixNano()
			d.loadLedger, _ = manifest.PruneLoadLedgerEntries(d.loadLedger, cutoff)
		}
		if len(d.loadLedger) > 0 {
			exts = append(exts, manifest.EncodeLoadLedgerEntries(d.loadLedger))
		}
	}
	rec := manifest.DeltaRecord{
		Seq:             d.seq,
		ParentSeq:       parentSeq,
		WriterEpoch:     d.epoch,
		WriterID:        d.writerID,
		CommitNonce:     manifest.NewUUIDv7(),
		CommittedAtMs:   time.Now().UTC().UnixMilli(),
		WALWatermarkSeq: wm,
		NextRunID:       d.nextRun.Load(),
		IsCheckpoint:    true,
		Add:             entries,
		Extensions:      exts,
	}
	record, err := manifest.EncodeRecord(nil, &rec, false)
	if err != nil {
		f.Close()
		os.Remove(tmp)

		return err
	}
	next := manifest.EndMark{Size: int64(len(record)), First: manifest.HeaderCRC(record)}
	if _, err = f.Write(record); err == nil {
		err = syncFile(f)
	}
	if err == nil {
		// The mark of the rewritten manifest is there before the manifest
		// is, in the slot that the manifest in use leaves alone.
		d.mark(1-d.slot, next)
		// A manifest that begins like the one in use cannot be told from
		// it, so no mark of that beginning may claim more than it holds.
		if next.First == d.first {
			d.mark(d.slot, manifest.EndMark{Size: min(next.Size, d.size), First: d.first})
		}
		err = os.Rename(tmp, file)
	}
	if err != nil {
		f.Close()
		os.Remove(tmp)

		return err
	}
	// The renamed file is the log from here on, also when the directory
	// cannot be synced: records appended to the file it replaced would be
	// lost. The next change syncs the directory before it adds a record.
	d.log.Close()
	d.log, d.records, d.size = f, 1, next.Size
	d.slot, d.first = 1-d.slot, next.First
	// Errors of the log then carry its name and not the temporary one.
	if named, err := os.OpenFile(file, os.O_WRONLY|os.O_APPEND, 0o644); err == nil {
		f.Close()
		d.log = named
	}

	return syncDir(d.path)
}

// Close releases the table's parts and the manifest; parts held by
// snapshots stay readable until those are released. A closed directory
// returns ErrClosed for every change.
func (d *Dir) Close() error {
	if d.staging != nil {
		d.staging.close()
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil
	}
	d.closed = true
	d.failed.CompareAndSwap(nil, &ErrClosed)
	if d.onRetire != nil {
		for h := range d.live {
			if cid := h.MetaCacheID(); cid != 0 {
				d.onRetire(cid)
			}
		}
	}
	d.table.Close()
	d.retiredMu.Lock()
	for rk := range d.retired {
		if rk.loc != manifest.LocationS3 {
			removeFileInDir(d.dirForLocation(rk.loc), rk.name)
		}
	}
	clear(d.retired)
	d.retiredMu.Unlock()
	var err error
	if d.end != nil {
		err = errors.Join(err, d.end.Close())
	}
	if d.log != nil {
		err = errors.Join(err, d.log.Close())
	}
	if d.s3Manifest != nil {
		err = errors.Join(err, d.s3Manifest.Close())
	}

	return err
}

func readDirEntries(dir string) ([]os.DirEntry, error) {
	root, err := os.OpenRoot(filepath.Clean(dir))
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return f.ReadDir(-1)
}

func removeFilesInDir(dir string, names []string, skip map[string]struct{}) {
	root, err := os.OpenRoot(filepath.Clean(dir))
	if err != nil {
		return
	}
	defer root.Close()
	for _, name := range names {
		if _, omitted := skip[name]; omitted {
			continue
		}
		if filepath.IsLocal(name) && filepath.Base(name) == name {
			_ = root.Remove(name)
		}
	}
}

func removeFileInDir(dir, name string) {
	if !filepath.IsLocal(name) || filepath.Base(name) != name {
		return
	}
	root, err := os.OpenRoot(filepath.Clean(dir))
	if err != nil {
		return
	}
	defer root.Close()
	_ = root.Remove(name)
}

// syncDir makes the directory's entries durable.
func syncDir(path string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	err = syncFile(f)
	if cerr := f.Close(); err == nil {
		err = cerr
	}

	return err
}
