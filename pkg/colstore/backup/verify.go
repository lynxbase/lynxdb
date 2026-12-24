package backup

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/tier"
)

// ListBackups returns all complete backup manifests in target, sorted newest first.
func ListBackups(ctx context.Context, target Target) ([]Manifest, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	dst, err := openTarget(ctx, target, false)
	if err != nil {
		if errorsIsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer dst.Close()

	ids, err := dst.ListBackupIDs(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Manifest, 0, len(ids))
	for _, id := range ids {
		m, err := readBackupManifest(ctx, dst, id)
		if err != nil {
			continue
		}
		out = append(out, m)
	}
	return out, nil
}

func readBackupManifest(ctx context.Context, src storeTarget, backupID string) (Manifest, error) {
	if !validBackupID(backupID) {
		return Manifest{}, fmt.Errorf("%w: backup_id %q", ErrInvalidName, backupID)
	}
	raw, err := src.ReadFile(ctx, backupManifestRelPath(backupID))
	if err != nil {
		if errorsIsNotExist(err) {
			return Manifest{}, fmt.Errorf("%w: %s", ErrBackupNotFound, backupID)
		}
		return Manifest{}, fmt.Errorf("backup: read %s/backup.json: %w", backupID, err)
	}
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return Manifest{}, fmt.Errorf("%w: parse %s/backup.json: %v", ErrCorruptBackup, backupID, err)
	}
	if m.SchemaV != ManifestSchemaV1 {
		return Manifest{}, fmt.Errorf("%w: unsupported backup schema_v %d", ErrCorruptBackup, m.SchemaV)
	}
	if m.BackupID == "" {
		m.BackupID = backupID
	}
	return m, nil
}

func resolveBackupManifest(ctx context.Context, src storeTarget, backupID string) (Manifest, error) {
	backupID = strings.TrimSpace(backupID)
	if backupID == "" {
		ids, err := src.ListBackupIDs(ctx)
		if err != nil {
			return Manifest{}, err
		}
		if len(ids) == 0 {
			return Manifest{}, fmt.Errorf("%w: no complete backups found", ErrBackupNotFound)
		}
		backupID = ids[0]
	}
	return readBackupManifest(ctx, src, backupID)
}

func readIndexCheckpoint(ctx context.Context, src storeTarget, backupID, indexName string) (manifest.DeltaRecord, error) {
	if !validIndexName(indexName) {
		return manifest.DeltaRecord{}, fmt.Errorf("%w: index %q", ErrInvalidName, indexName)
	}
	raw, err := src.ReadFile(ctx, indexManifestRelPath(backupID, indexName))
	if err != nil {
		return manifest.DeltaRecord{}, fmt.Errorf("%w: read manifest.ckpt for %s: %v", ErrCorruptBackup, indexName, err)
	}
	rec, err := manifest.DecodeRecord(raw)
	if err != nil {
		return manifest.DeltaRecord{}, fmt.Errorf("%w: decode LXMF v1 manifest.ckpt for %s: %v", ErrCorruptBackup, indexName, err)
	}
	if !rec.IsCheckpoint {
		return manifest.DeltaRecord{}, fmt.Errorf("%w: manifest.ckpt for %s is not a checkpoint record", ErrCorruptBackup, indexName)
	}
	return rec, nil
}

// Verify runs offline verification against a local directory or S3 backup
// target with no server required. It verifies backup.json, every index's
// settings.json and LXMF v1 manifest.ckpt CRC32C, and streams every referenced
// .part file to verify byte length, SHA-256, optional ETag, and LXPT v1 header
// and footer checksums.
func Verify(ctx context.Context, target Target, opts VerifyOptions, budget *tier.StorageIOBudget) (*VerifyResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	started := time.Now()
	concurrency := opts.Concurrency
	if concurrency <= 0 {
		concurrency = DefaultConcurrency
	}
	ioBudget, ownedBudget := effectiveBudget(budget, 0)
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

	type verifyJob struct {
		index string
		entry manifest.PartEntry
	}

	var (
		jobs       []verifyJob
		indexSums  = make([]IndexSummary, 0, len(m.Indexes))
		totalParts int
		totalBytes int64
	)
	for _, ix := range m.Indexes {
		if !validIndexName(ix.Name) {
			return nil, fmt.Errorf("%w: index %q", ErrInvalidName, ix.Name)
		}
		// Verify settings.json parses cleanly.
		settingsRaw, serr := src.ReadFile(ctx, indexSettingsRelPath(m.BackupID, ix.Name))
		if serr != nil {
			return nil, fmt.Errorf("%w: read settings.json for %s: %v", ErrCorruptBackup, ix.Name, serr)
		}
		var settingsObj map[string]any
		if uerr := json.Unmarshal(settingsRaw, &settingsObj); uerr != nil {
			return nil, fmt.Errorf("%w: parse settings.json for %s: %v", ErrCorruptBackup, ix.Name, uerr)
		}

		// Verify LXMF v1 checkpoint CRC32C and decode PartEntries.
		rec, cerr := readIndexCheckpoint(ctx, src, m.BackupID, ix.Name)
		if cerr != nil {
			return nil, cerr
		}

		var (
			events   uint64
			bytesSum int64
			first    time.Time
			last     time.Time
		)
		for _, pe := range rec.Add {
			if !validPartName(pe.Key) {
				return nil, fmt.Errorf("%w: invalid part name %q in %s", ErrCorruptBackup, pe.Key, ix.Name)
			}
			jobs = append(jobs, verifyJob{index: ix.Name, entry: pe})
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
		totalParts += len(rec.Add)
		totalBytes += bytesSum
		indexSums = append(indexSums, IndexSummary{
			Name:       ix.Name,
			Parts:      len(rec.Add),
			Events:     events,
			Bytes:      bytesSum,
			FirstEvent: first,
			LastEvent:  last,
		})
	}

	// Verify all referenced parts concurrently.
	if len(jobs) > 0 {
		workCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		workers := min(concurrency, len(jobs))
		var (
			next     atomic.Int64
			firstErr error
			errOnce  sync.Once
			wg       sync.WaitGroup
		)
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					i := int(next.Add(1)) - 1
					if i >= len(jobs) || workCtx.Err() != nil {
						return
					}
					j := jobs[i]
					if verr := src.VerifyPart(workCtx, j.entry.Key, int64(j.entry.Size), j.entry.SHA256, j.entry.ETag, ioBudget); verr != nil {
						errOnce.Do(func() {
							firstErr = fmt.Errorf("backup verify index %s part %s: %w", j.index, j.entry.Key, verr)
							cancel()
						})
						return
					}
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return nil, firstErr
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	return &VerifyResult{
		BackupID:   m.BackupID,
		CreatedAt:  m.CreatedAt,
		Indexes:    indexSums,
		Parts:      totalParts,
		Bytes:      totalBytes,
		Verified:   true,
		DurationMS: time.Since(started).Milliseconds(),
	}, nil
}
