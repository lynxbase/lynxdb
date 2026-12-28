package colstore

import (
	"context"
	"path/filepath"
	"sync"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// BackupSnapshot holds an immutable point-in-time view of one store's
// committed parts together with a self-contained LXMF v1 manifest snapshot.
// While pinned, local hot/cold mmap handles stay open (preventing physical
// unlinking of retired parts) and any S3 parts are protected from deferred GC
// sweeps until Release is called.
type BackupSnapshot struct {
	IndexName string
	Mode      StorageMode
	Snapshot  *Snapshot
	Manifest  manifest.Snapshot
	HotDir    string
	ColdDir   string
	ObjStore  objstore.Store

	stagedPaths map[string]string
	releaseOnce sync.Once
	releaseFn   func()
}

// PartPath returns the on-disk file path for a local or cold part entry.
func (b *BackupSnapshot) PartPath(e manifest.PartEntry) string {
	if b == nil {
		return ""
	}
	if p, ok := b.stagedPaths[e.Key]; ok {
		return p
	}
	if e.Location == manifest.LocationLocalCold && b.ColdDir != "" {
		return filepath.Join(b.ColdDir, e.Key)
	}
	return filepath.Join(b.HotDir, e.Key)
}

// Release releases the pinned table snapshot and any S3 GC key pin.
// Calling Release multiple times is safe.
func (b *BackupSnapshot) Release() {
	if b == nil {
		return
	}
	b.releaseOnce.Do(func() {
		if b.releaseFn != nil {
			b.releaseFn()
		}
		if b.Snapshot != nil {
			b.Snapshot.Release()
		}
	})
}

// PinBackupSnapshot pins an immutable point-in-time snapshot of s's committed
// parts for online backup. When syncFirst is true, s.Sync() runs first so all
// events acknowledged before this call are flushed into committed parts.
// Ingest, flushes, and compactions continue uninterrupted while pinned.
func (s *Store) PinBackupSnapshot(ctx context.Context, syncFirst bool) (*BackupSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if syncFirst {
		if err := s.Sync(); err != nil {
			return nil, err
		}
		if s.dir.Mode() == StorageModeS3Primary && s.StagingBacklogBytes() > 0 {
			_ = s.DrainStagingOnce(ctx)
		}
	}
	return s.dir.PinBackupSnapshot(ctx)
}

// PinBackupSnapshot pins the directory's current committed table version and
// builds a self-contained LXMF v1 manifest snapshot for its parts.
func (d *Dir) PinBackupSnapshot(ctx context.Context) (*BackupSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, ErrClosed
	}
	snap := d.table.metaSnapshot()
	seq := d.seq
	epoch := d.epoch
	walWM := d.walWatermarkSeq.Load()
	nextRun := d.nextRun.Load()
	if d.s3Manifest != nil {
		s3Seq, s3Wal, s3NextRun := d.s3Manifest.CurrentMeta()
		if s3Seq > seq {
			seq = s3Seq
		}
		if s3Wal > walWM {
			walWM = s3Wal
		}
		if s3NextRun > nextRun {
			nextRun = s3NextRun
		}
	}
	var stagedPaths map[string]string
	for h, ref := range d.live {
		if ref != nil && ref.staged && d.staging != nil {
			if stagedPaths == nil {
				stagedPaths = make(map[string]string)
			}
			stagedPaths[h.Entry.Key] = filepath.Join(d.path, stagingDirName, ref.name)
		}
	}
	d.mu.Unlock()

	handles := snap.Parts()
	parts := make([]manifest.PartEntry, 0, len(handles))
	var s3Keys []string
	for _, h := range handles {
		if h == nil || h.Transient {
			continue
		}
		e := h.Entry
		parts = append(parts, e)
		if e.Location == manifest.LocationS3 {
			s3Keys = append(s3Keys, e.Key)
		}
	}

	var unpinS3 func()
	if d.s3Manifest != nil && len(s3Keys) > 0 {
		unpinS3 = d.s3Manifest.PinKeys(s3Keys)
	}

	return &BackupSnapshot{
		IndexName: d.indexName,
		Mode:      d.mode,
		Snapshot:  snap,
		Manifest: manifest.Snapshot{
			Seq:             seq,
			WriterEpoch:     epoch,
			WALWatermarkSeq: walWM,
			NextRunID:       nextRun,
			Parts:           parts,
		},
		HotDir:      d.path,
		ColdDir:     d.coldPath,
		ObjStore:    d.objStore,
		stagedPaths: stagedPaths,
		releaseFn:   unpinS3,
	}, nil
}
