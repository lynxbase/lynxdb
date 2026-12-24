package backup

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/tier"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// Restore streams verified index data from target into a live database via
// installer without blocking unrelated indexes. If any target index already
// exists, installer returns columnar.ErrIndexExists (HTTP 409 CONFLICT) before
// touching live data.
func Restore(
	ctx context.Context,
	target Target,
	opts RestoreOptions,
	budget *tier.StorageIOBudget,
	progress *Progress,
	installer RestoreInstaller,
) (*RestoreSummary, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if installer == nil {
		return nil, fmt.Errorf("backup: restore installer is required")
	}
	started := time.Now()
	concurrency := opts.Concurrency
	if concurrency <= 0 {
		concurrency = DefaultConcurrency
	}
	ioBudget, ownedBudget := effectiveBudget(budget, opts.BandwidthBytes)
	if ownedBudget {
		defer ioBudget.DropIdle()
	}

	src, err := openTarget(ctx, target, false)
	if err != nil {
		return nil, err
	}
	defer src.Close()

	m, err := resolveBackupManifest(ctx, src, opts.BackupID)
	if err != nil {
		return nil, err
	}

	byName := make(map[string]ManifestIndex, len(m.Indexes))
	for _, ix := range m.Indexes {
		byName[ix.Name] = ix
	}

	var selected []string
	if len(opts.Indexes) == 0 {
		for _, ix := range m.Indexes {
			selected = append(selected, ix.Name)
		}
	} else {
		seen := make(map[string]struct{}, len(opts.Indexes))
		for _, name := range opts.Indexes {
			if _, dup := seen[name]; dup {
				continue
			}
			if _, ok := byName[name]; !ok {
				return nil, fmt.Errorf("%w: %s", ErrIndexNotInBackup, name)
			}
			seen[name] = struct{}{}
			selected = append(selected, name)
		}
	}
	slices.Sort(selected)

	// Validate all destination names and detect duplicate target names upfront.
	type restoreItem struct {
		srcName string
		dstName string
	}
	items := make([]restoreItem, 0, len(selected))
	dstSeen := make(map[string]string, len(selected))
	for _, srcName := range selected {
		if !validIndexName(srcName) {
			return nil, fmt.Errorf("%w: source index %q", ErrInvalidName, srcName)
		}
		dstName := srcName
		if renamed, ok := opts.Rename[srcName]; ok && renamed != "" {
			dstName = renamed
		}
		if !validIndexName(dstName) {
			return nil, fmt.Errorf("%w: target index %q", ErrInvalidName, dstName)
		}
		if prev, dup := dstSeen[dstName]; dup {
			return nil, fmt.Errorf("%w: duplicate restore target %q (from %q and %q)", ErrInvalidName, dstName, prev, srcName)
		}
		dstSeen[dstName] = srcName
		items = append(items, restoreItem{srcName: srcName, dstName: dstName})
	}

	// Precompute total parts/bytes for progress tracking.
	var totalParts, totalBytes int64
	for _, it := range items {
		mi := byName[it.srcName]
		totalParts += int64(mi.Parts)
		totalBytes += mi.Bytes
	}
	if progress != nil {
		progress.PartsTotal.Store(totalParts)
		progress.BytesTotal.Store(totalBytes)
	}

	var (
		outIndexes    = make([]IndexSummary, 0, len(items))
		partsRestored int
		bytesRestored int64
	)

	for _, it := range items {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		settingsRaw, err := src.ReadFile(ctx, indexSettingsRelPath(m.BackupID, it.srcName))
		if err != nil {
			return nil, fmt.Errorf("%w: read settings.json for %s: %v", ErrCorruptBackup, it.srcName, err)
		}
		rec, err := readIndexCheckpoint(ctx, src, m.BackupID, it.srcName)
		if err != nil {
			return nil, err
		}
		for _, pe := range rec.Add {
			if !validPartName(pe.Key) {
				return nil, fmt.Errorf("%w: invalid part name %q in %s", ErrCorruptBackup, pe.Key, it.srcName)
			}
		}

		snapMeta := manifest.Snapshot{
			Seq:             rec.Seq,
			WriterEpoch:     rec.WriterEpoch,
			WALWatermarkSeq: rec.WALWatermarkSeq,
			NextRunID:       rec.NextRunID,
			Parts:           rec.Add,
		}

		materialize := func(
			mctx context.Context,
			dstDir string,
			dstObjStore objstore.Store,
			dstS3Prefix string,
			mode colstore.StorageMode,
		) ([]manifest.PartEntry, error) {
			return materializeParts(mctx, src, rec.Add, dstDir, dstObjStore, dstS3Prefix, mode, concurrency, ioBudget, progress)
		}

		if err := installer.RestoreIndex(ctx, it.dstName, settingsRaw, snapMeta, materialize); err != nil {
			return nil, err
		}

		var (
			events   uint64
			bytesSum int64
			first    time.Time
			last     time.Time
		)
		for _, pe := range rec.Add {
			events += pe.Rows
			bytesSum += int64(pe.Size)
			if pe.Rows > 0 {
				ft := time.Unix(0, pe.MinTime).UTC()
				lt := time.Unix(0, pe.MaxTime).UTC()
				if first.IsZero() || ft.Before(first) {
					first = ft
				}
				if last.IsZero() || lt.After(last) {
					last = lt
				}
			}
		}
		partsRestored += len(rec.Add)
		bytesRestored += bytesSum
		outIndexes = append(outIndexes, IndexSummary{
			Name:       it.dstName,
			SourceName: it.srcName,
			Parts:      len(rec.Add),
			Events:     events,
			Bytes:      bytesSum,
			FirstEvent: first,
			LastEvent:  last,
		})
	}

	elapsed := time.Since(started)
	return &RestoreSummary{
		BackupID:      m.BackupID,
		Indexes:       outIndexes,
		PartsRestored: partsRestored,
		BytesRestored: bytesRestored,
		Duration:      elapsed,
		DurationMS:    elapsed.Milliseconds(),
	}, nil
}

func materializeParts(
	ctx context.Context,
	src storeTarget,
	entries []manifest.PartEntry,
	dstDir string,
	dstObjStore objstore.Store,
	dstS3Prefix string,
	mode colstore.StorageMode,
	concurrency int,
	ioBudget *tier.StorageIOBudget,
	progress *Progress,
) ([]manifest.PartEntry, error) {
	n := len(entries)
	if n == 0 {
		return nil, nil
	}
	out := make([]manifest.PartEntry, n)
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		next         atomic.Int64
		firstErr     error
		errOnce      sync.Once
		wg           sync.WaitGroup
		uploadedMu   sync.Mutex
		uploadedKeys []string
	)
	setErr := func(e error) {
		errOnce.Do(func() {
			firstErr = e
			cancel()
		})
	}

	workers := min(concurrency, n)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= n || workCtx.Err() != nil {
					return
				}
				pe := entries[i]
				if mode == colstore.StorageModeS3Primary && dstObjStore != nil {
					newKey := strings.TrimRight(dstS3Prefix, "/") + "/parts/" + manifest.NewULID() + ".part"
					if dstS3Prefix == "" {
						newKey = "parts/" + manifest.NewULID() + ".part"
					}
					meta, err := src.CopyPartToS3(workCtx, pe.Key, dstObjStore, newKey, int64(pe.Size), pe.SHA256, pe.ETag, ioBudget)
					if err != nil {
						setErr(fmt.Errorf("restore part %s -> s3:%s: %w", pe.Key, newKey, err))
						return
					}
					uploadedMu.Lock()
					uploadedKeys = append(uploadedKeys, newKey)
					uploadedMu.Unlock()

					restored := pe
					restored.Key = newKey
					restored.Location = manifest.LocationS3
					restored.ETag = objstore.NormalizeETag(meta.ETag)
					if meta.Size > 0 {
						restored.Size = uint64(meta.Size)
					}
					out[i] = restored
					if progress != nil {
						progress.PartsCopied.Add(1)
						progress.BytesCopied.Add(int64(restored.Size))
					}
					continue
				}

				// Local or hybrid mode: restore parts as LocationLocal inside the staged directory.
				localName := fmt.Sprintf("%016x.part", uint64(i+1))
				dstPath := filepath.Join(dstDir, localName)
				written, err := src.ReadPartToLocal(workCtx, pe.Key, dstPath, int64(pe.Size), pe.SHA256, ioBudget)
				if err != nil {
					setErr(fmt.Errorf("restore part %s -> %s: %w", pe.Key, localName, err))
					return
				}
				restored := pe
				restored.PartID = uint64(i + 1)
				restored.Key = localName
				restored.Location = manifest.LocationLocal
				restored.Size = uint64(written)
				out[i] = restored
				if progress != nil {
					progress.PartsCopied.Add(1)
					progress.BytesCopied.Add(written)
				}
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		// Clean up any orphan S3 objects uploaded before the failure.
		if len(uploadedKeys) > 0 && dstObjStore != nil {
			cleanCtx, cleanCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			_ = objstore.DeleteBatch(cleanCtx, dstObjStore, uploadedKeys)
			cleanCancel()
		}
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		if len(uploadedKeys) > 0 && dstObjStore != nil {
			cleanCtx, cleanCancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			_ = objstore.DeleteBatch(cleanCtx, dstObjStore, uploadedKeys)
			cleanCancel()
		}
		return nil, err
	}
	return out, nil
}
