package columnar

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/backup"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/tier"
)

// PinBackupIndexes pins immutable point-in-time snapshots across the requested
// active indexes (or all active indexes when indexes is empty). The returned
// release function must always be called once the backup finishes or fails.
func (db *DB) PinBackupIndexes(ctx context.Context, indexes []string, syncFirst bool) ([]backup.PinnedIndex, func(), error) {
	type targetStore struct {
		name     string
		indexID  string
		store    *colstore.Store
		settings Settings
	}

	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return nil, func() {}, ErrClosed
	}
	var targets []targetStore
	if len(indexes) == 0 {
		names := make([]string, 0, len(db.stores))
		for name := range db.stores {
			names = append(names, name)
		}
		slices.Sort(names)
		for _, name := range names {
			targets = append(targets, targetStore{
				name:     name,
				indexID:  db.indexIDs[name],
				store:    db.stores[name],
				settings: db.settings[name].clone(),
			})
		}
	} else {
		seen := make(map[string]struct{}, len(indexes))
		for _, name := range indexes {
			if _, dup := seen[name]; dup {
				continue
			}
			seen[name] = struct{}{}
			if uerr := db.unavailable[name]; uerr != nil {
				db.mu.RUnlock()
				return nil, func() {}, uerr
			}
			s := db.stores[name]
			if s == nil {
				db.mu.RUnlock()
				return nil, func() {}, fmt.Errorf("%w: %s", ErrNoIndex, name)
			}
			targets = append(targets, targetStore{
				name:     name,
				indexID:  db.indexIDs[name],
				store:    s,
				settings: db.settings[name].clone(),
			})
		}
		slices.SortFunc(targets, func(a, b targetStore) int {
			if a.name < b.name {
				return -1
			}
			if a.name > b.name {
				return 1
			}
			return 0
		})
	}
	db.mu.RUnlock()

	pinned := make([]backup.PinnedIndex, 0, len(targets))
	releaseAll := func() {
		for _, p := range pinned {
			if p.Snap != nil {
				p.Snap.Release()
			}
		}
	}

	for _, tgt := range targets {
		snap, err := tgt.store.PinBackupSnapshot(ctx, syncFirst)
		if err != nil {
			releaseAll()
			return nil, func() {}, fmt.Errorf("columnar: pin backup snapshot for %s: %w", tgt.name, err)
		}
		rawSettings, err := encodeSettingsJSON(tgt.settings)
		if err != nil {
			snap.Release()
			releaseAll()
			return nil, func() {}, fmt.Errorf("columnar: encode settings for %s: %w", tgt.name, err)
		}
		pinned = append(pinned, backup.PinnedIndex{
			Name:         tgt.name,
			IndexID:      tgt.indexID,
			SettingsJSON: json.RawMessage(rawSettings),
			Snap:         snap,
		})
	}

	return pinned, releaseAll, nil
}

// BackupIndexes pins the requested active indexes and streams an online
// consistent backup into target without blocking ingest, flushes, or merges.
func (db *DB) BackupIndexes(
	ctx context.Context,
	target backup.Target,
	opts backup.Options,
	budget *tier.StorageIOBudget,
	progress *backup.Progress,
	configFiles []backup.ConfigFile,
) (*backup.Summary, error) {
	pinned, release, err := db.PinBackupIndexes(ctx, opts.Indexes, opts.SyncBeforePin)
	if err != nil {
		return nil, err
	}
	defer release()
	return backup.Run(ctx, pinned, target, opts, budget, progress, configFiles)
}

// RestoreIndex restores one index from a verified backup into targetName using
// db.creating reservation so unrelated indexes stay 100% online. Returns
// ErrIndexExists (HTTP 409 CONFLICT) immediately if targetName already exists.
func (db *DB) RestoreIndex(
	ctx context.Context,
	targetName string,
	settingsJSON []byte,
	snapMeta manifest.Snapshot,
	materialize backup.MaterializeFunc,
) error {
	if !validIndex(targetName) {
		return fmt.Errorf("%w: %q", ErrIndexName, targetName)
	}
	if db.unavailable[targetName] != nil {
		return fmt.Errorf("%w: index %s already exists (currently unavailable)", ErrIndexExists, targetName)
	}

	var want Settings
	if len(settingsJSON) > 0 {
		dec, err := decodeSettingsJSON(settingsJSON)
		if err != nil {
			return fmt.Errorf("columnar: restore %s settings: %w", targetName, err)
		}
		want = dec
	}
	// Clear any source IndexID so restored copies never collide with existing
	// cold local or S3 prefixes.
	want.IndexID = ""
	settings := want.fill(storeSettings(db.cfg.Store))
	if err := settings.Validate(); err != nil {
		return fmt.Errorf("columnar: restore %s settings: %w", targetName, err)
	}

	// Reserve targetName via lockCreate + db.creating without holding db.mu
	// across part streaming.
	if err := db.lockCreate(ctx, targetName); err != nil {
		return err
	}
	if db.stores[targetName] != nil {
		db.mu.Unlock()
		return fmt.Errorf("%w: index %s already exists", ErrIndexExists, targetName)
	}
	if limit := db.maxIndexes.Load(); limit > 0 && int64(len(db.stores)+len(db.creating)) >= limit {
		db.mu.Unlock()
		return fmt.Errorf("%w (%d)", ErrMaxIndexes, limit)
	}
	db.creating[targetName] = make(chan struct{})
	db.mu.Unlock()

	published := false
	defer func() {
		if !published {
			db.finishCreate(targetName, nil, Settings{}, "")
		}
	}()

	dirName := targetName
	var indexID string
	needIndexID := db.cfg.Catalog != nil || db.cfg.ColdLocalDir != "" ||
		(db.cfg.StorageMode != colstore.StorageModeLocal && db.cfg.ObjStore != nil)
	if needIndexID {
		indexID = manifest.NewULID()
		settings.IndexID = indexID
		if db.cfg.Catalog != nil {
			dirName = indexID
		}
	}

	if db.cfg.StorageMode == colstore.StorageModeS3Primary && db.cfg.ObjStore != nil {
		if err := db.restoreIndexS3Primary(ctx, targetName, dirName, indexID, settings, snapMeta, materialize); err != nil {
			return err
		}
		published = true
		return nil
	}

	if err := db.restoreIndexLocal(ctx, targetName, dirName, indexID, settings, snapMeta, materialize); err != nil {
		return err
	}
	published = true
	return nil
}

func (db *DB) restoreIndexLocal(
	ctx context.Context,
	targetName, dirName, indexID string,
	settings Settings,
	snapMeta manifest.Snapshot,
	materialize backup.MaterializeFunc,
) error {
	root, err := os.OpenRoot(db.cfg.Dir)
	if err != nil {
		return fmt.Errorf("columnar: restore %s: %w", targetName, err)
	}
	defer root.Close()

	stageName := "." + dirName + newSuffix
	_ = root.RemoveAll(stageName)
	if err := root.Mkdir(stageName, 0o755); err != nil {
		return fmt.Errorf("columnar: restore %s mkdir stage: %w", targetName, err)
	}
	cleanStage := true
	defer func() {
		if cleanStage {
			_ = root.RemoveAll(stageName)
		}
	}()

	if _, err := writeSettings(root, stageName, settings); err != nil {
		return fmt.Errorf("columnar: restore %s write settings: %w", targetName, err)
	}

	stagePath := filepath.Join(db.cfg.Dir, stageName)
	restoredParts, err := materialize(ctx, stagePath, nil, "", db.cfg.StorageMode)
	if err != nil {
		return fmt.Errorf("columnar: restore %s materialize parts: %w", targetName, err)
	}

	// Write a fresh self-contained LXMF v1 local MANIFEST + MANIFEST.end.
	if err := writeLocalRestoreManifest(root, stageName, restoredParts, snapMeta.NextRunID); err != nil {
		return fmt.Errorf("columnar: restore %s write manifest: %w", targetName, err)
	}
	if err := syncRootDir(root, stageName); err != nil {
		return fmt.Errorf("columnar: restore %s sync stage: %w", targetName, err)
	}

	// Publish into S3 catalog if configured (hybrid with catalog).
	if db.cfg.Catalog != nil {
		rawSettings, err := encodeSettingsJSON(settings)
		if err != nil {
			return fmt.Errorf("columnar: restore %s encode settings: %w", targetName, err)
		}
		if _, created, err := db.cfg.Catalog.CreateIndexWithID(ctx, targetName, indexID, rawSettings); err != nil {
			return fmt.Errorf("columnar: restore %s catalog commit: %w", targetName, err)
		} else if !created {
			return fmt.Errorf("%w: index %s already exists in catalog", ErrIndexExists, targetName)
		}
	}

	if err := root.Rename(stageName, dirName); err != nil {
		return fmt.Errorf("columnar: restore %s publish dir: %w", targetName, err)
	}
	cleanStage = false
	if err := syncRootDir(root, "."); err != nil {
		return fmt.Errorf("columnar: restore %s sync parent: %w", targetName, err)
	}

	s, openedSettings, err := db.openAt(targetName, dirName)
	if err != nil {
		_ = root.RemoveAll(dirName)
		return fmt.Errorf("columnar: restore %s open: %w", targetName, err)
	}

	db.finishCreate(targetName, s, openedSettings, indexID)
	return nil
}

func (db *DB) restoreIndexS3Primary(
	ctx context.Context,
	targetName, dirName, indexID string,
	settings Settings,
	snapMeta manifest.Snapshot,
	materialize backup.MaterializeFunc,
) error {
	objPrefix := "indexes/" + indexID
	if db.cfg.Catalog != nil {
		objPrefix = db.cfg.Catalog.IndexPrefix(indexID)
	}

	restoredParts, err := materialize(ctx, "", db.cfg.ObjStore, objPrefix, colstore.StorageModeS3Primary)
	if err != nil {
		return fmt.Errorf("columnar: restore %s materialize s3 parts: %w", targetName, err)
	}

	// Commit fresh LXMF v1 S3 manifest for the new indexID before making the
	// index visible in the catalog.
	var lease *manifest.LeaseManager
	if db.cfg.Catalog != nil {
		lease = db.cfg.Catalog.Lease()
	}
	s3m := manifest.NewS3Store(manifest.S3Options{
		Store:         db.cfg.ObjStore,
		Prefix:        objPrefix,
		Lease:         lease,
		GCGracePeriod: db.cfg.GCGracePeriod,
		MemPool:       db.cfg.UploadPool,
	})
	if _, err := s3m.Open(ctx); err != nil {
		_ = s3m.Close()
		return fmt.Errorf("columnar: restore %s open s3 manifest: %w", targetName, err)
	}
	nextRun := maxNextRunID(restoredParts, snapMeta.NextRunID)
	if _, err := s3m.Commit(ctx, manifest.CommitDelta{
		Add:       restoredParts,
		NextRunID: nextRun,
	}); err != nil {
		_ = s3m.Close()
		return fmt.Errorf("columnar: restore %s commit s3 manifest: %w", targetName, err)
	}
	_, _ = s3m.WriteCheckpoint(ctx)
	if err := s3m.Close(); err != nil {
		return fmt.Errorf("columnar: restore %s close s3 manifest: %w", targetName, err)
	}

	root, err := os.OpenRoot(db.cfg.Dir)
	if err != nil {
		return fmt.Errorf("columnar: restore %s: %w", targetName, err)
	}
	defer root.Close()

	if err := root.Mkdir(dirName, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		return fmt.Errorf("columnar: restore %s mkdir: %w", targetName, err)
	}
	if _, err := writeSettings(root, dirName, settings); err != nil {
		_ = root.RemoveAll(dirName)
		return fmt.Errorf("columnar: restore %s write settings: %w", targetName, err)
	}

	if db.cfg.Catalog != nil {
		rawSettings, err := encodeSettingsJSON(settings)
		if err != nil {
			_ = root.RemoveAll(dirName)
			return fmt.Errorf("columnar: restore %s encode settings: %w", targetName, err)
		}
		if _, created, err := db.cfg.Catalog.CreateIndexWithID(ctx, targetName, indexID, rawSettings); err != nil {
			_ = root.RemoveAll(dirName)
			return fmt.Errorf("columnar: restore %s catalog commit: %w", targetName, err)
		} else if !created {
			_ = root.RemoveAll(dirName)
			return fmt.Errorf("%w: index %s already exists in catalog", ErrIndexExists, targetName)
		}
	}

	s, openedSettings, err := db.openAt(targetName, dirName)
	if err != nil {
		_ = root.RemoveAll(dirName)
		return fmt.Errorf("columnar: restore %s open: %w", targetName, err)
	}
	db.finishCreate(targetName, s, openedSettings, indexID)
	return nil
}

func maxNextRunID(parts []manifest.PartEntry, hint uint64) uint64 {
	nextRun := max(uint64(1), hint)
	for _, p := range parts {
		if p.Run >= nextRun {
			nextRun = p.Run + 1
		}
	}
	return nextRun
}

func writeLocalRestoreManifest(root *os.Root, dirName string, parts []manifest.PartEntry, nextRunHint uint64) error {
	if len(parts) == 0 {
		return nil
	}
	rec := manifest.DeltaRecord{
		Seq:           1,
		WriterEpoch:   1,
		WriterID:      manifest.NewUUIDv7(),
		CommitNonce:   manifest.NewUUIDv7(),
		CommittedAtMs: time.Now().UTC().UnixMilli(),
		NextRunID:     maxNextRunID(parts, nextRunHint),
		IsCheckpoint:  true,
		Add:           parts,
	}
	data, err := manifest.EncodeRecord(nil, &rec, false)
	if err != nil {
		return err
	}
	mf, err := root.OpenFile(dirName+"/"+manifest.LocalManifestName, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := mf.Write(data); err != nil {
		_ = mf.Close()
		return err
	}
	if err := mf.Sync(); err != nil {
		_ = mf.Close()
		return err
	}
	if err := mf.Close(); err != nil {
		return err
	}

	endMark := manifest.EndMark{
		Size:  int64(len(data)),
		First: manifest.HeaderCRC(data),
	}.Bytes()
	ef, err := root.OpenFile(dirName+"/"+manifest.LocalEndMarkName, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := ef.Write(endMark); err != nil {
		_ = ef.Close()
		return err
	}
	if err := ef.Sync(); err != nil {
		_ = ef.Close()
		return err
	}
	return ef.Close()
}

func syncRootDir(root *os.Root, rel string) error {
	f, err := root.Open(rel)
	if err != nil {
		return err
	}
	serr := f.Sync()
	_ = f.Close()
	return serr
}
