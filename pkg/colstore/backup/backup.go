package backup

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/tier"
)

// Run executes an online consistent backup of pinned index snapshots into
// target. Callers must keep every PinnedIndex.Snap pinned until Run returns
// and release them afterward.
func Run(
	ctx context.Context,
	pinned []PinnedIndex,
	target Target,
	opts Options,
	budget *tier.StorageIOBudget,
	progress *Progress,
	configFiles []ConfigFile,
) (*Summary, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	started := time.Now().UTC()

	backupID := strings.TrimSpace(opts.BackupID)
	if backupID == "" {
		backupID = manifest.NewULID()
	}
	if !validBackupID(backupID) {
		return nil, fmt.Errorf("%w: backup_id %q", ErrInvalidName, backupID)
	}
	concurrency := opts.Concurrency
	if concurrency <= 0 {
		concurrency = DefaultConcurrency
	}

	ioBudget, ownedBudget := effectiveBudget(budget, opts.BandwidthBytes)
	if ownedBudget {
		defer ioBudget.DropIdle()
	}

	dst, err := openTarget(ctx, target, true)
	if err != nil {
		return nil, err
	}
	defer dst.Close()

	if err := dst.EnsureLayout(ctx); err != nil {
		return nil, err
	}

	// Read existing shared parts/ inventory and latest complete backup manifest
	// for incremental deduplication.
	existingParts, err := dst.ListExistingParts(ctx)
	if err != nil {
		return nil, fmt.Errorf("backup: list existing parts: %w", err)
	}
	prevLocalHints := loadLatestLocalHints(ctx, dst)

	// Sort pinned indexes deterministically by name.
	ordered := slices.Clone(pinned)
	slices.SortFunc(ordered, func(a, b PinnedIndex) int {
		return strings.Compare(a.Name, b.Name)
	})

	type partJob struct {
		idxPos    int
		partPos   int
		pin       PinnedIndex
		entry     manifest.PartEntry
		poolName  string
		isLocal   bool
		srcPath   string
		footerCRC uint32
		trCRC     uint32
	}

	type indexPlan struct {
		pin        PinnedIndex
		parts      []manifest.PartEntry
		localHints []LocalPartHint
		events     uint64
		bytes      int64
		firstEvent time.Time
		lastEvent  time.Time
	}

	plans := make([]indexPlan, len(ordered))
	var jobs []partJob
	// Deduplicate identical S3 pool names within the same backup run.
	scheduledPool := make(map[string]struct{})
	var (
		partsReused int
		bytesReused int64
		totalParts  int64
		totalBytes  int64
	)

	for idxPos, pin := range ordered {
		if !validIndexName(pin.Name) {
			return nil, fmt.Errorf("%w: index %q", ErrInvalidName, pin.Name)
		}
		if pin.Snap == nil {
			continue
		}
		srcParts := pin.Snap.Manifest.Parts
		ip := indexPlan{
			pin:   pin,
			parts: make([]manifest.PartEntry, len(srcParts)),
		}
		idxHints := prevLocalHints[pin.Name]

		for partPos, pe := range srcParts {
			totalParts++
			totalBytes += int64(pe.Size)
			ip.events += pe.Rows
			ip.bytes += int64(pe.Size)
			if pe.Rows > 0 {
				ft := time.Unix(0, pe.MinTime).UTC()
				lt := time.Unix(0, pe.MaxTime).UTC()
				if ip.firstEvent.IsZero() || ft.Before(ip.firstEvent) {
					ip.firstEvent = ft
				}
				if ip.lastEvent.IsZero() || lt.After(ip.lastEvent) {
					ip.lastEvent = lt
				}
			}

			// Backups copy the authoritative part. Its derived ranking directory
			// belongs to the source key and is not part of the backup object pool.
			pe.Impacts = nil
			if pe.Location == manifest.LocationS3 {
				base := path.Base(pe.Key)
				poolName := base
				if !validPartName(poolName) {
					poolName = manifest.NewULID() + ".part"
				}
				if ex, ok := existingParts[poolName]; ok && ex.Size == int64(pe.Size) &&
					(pe.ETag == "" || ex.ETag == "" || !isSinglePartETag(pe.ETag) || !isSinglePartETag(ex.ETag) || objstoreEqualETag(pe.ETag, ex.ETag)) {
					// Already verified in shared target parts/ pool: reuse without copying.
					reused := pe
					reused.Key = poolName
					if ex.ETag != "" {
						reused.ETag = ex.ETag
					}
					ip.parts[partPos] = reused
					partsReused++
					bytesReused += int64(pe.Size)
					continue
				}
				if _, dup := scheduledPool[poolName]; dup {
					poolName = manifest.NewULID() + ".part"
				}
				scheduledPool[poolName] = struct{}{}
				ip.parts[partPos] = pe
				ip.parts[partPos].Key = poolName
				jobs = append(jobs, partJob{
					idxPos:   idxPos,
					partPos:  partPos,
					pin:      pin,
					entry:    pe,
					poolName: poolName,
					isLocal:  false,
				})
				continue
			}

			// Local or LocalCold part.
			srcPath := pin.Snap.PartPath(pe)
			footerCRC, trCRC, crcErr := readLocalLXPTCRCs(srcPath, int64(pe.Size))
			if crcErr != nil {
				return nil, fmt.Errorf("backup: inspect local part %s/%s: %w", pin.Name, pe.Key, crcErr)
			}

			// Check incremental hint match from latest complete backup.
			if hint, ok := idxHints[pe.Key]; ok &&
				hint.PartID == pe.PartID &&
				hint.Size == pe.Size &&
				hint.Rows == pe.Rows &&
				hint.MinTime == pe.MinTime &&
				hint.MaxTime == pe.MaxTime &&
				hint.FooterCRC == footerCRC &&
				hint.TrailerCRC == trCRC {
				if ex, exists := existingParts[hint.PoolKey]; exists && ex.Size == int64(pe.Size) {
					if shaBytes, derr := hex.DecodeString(hint.SHA256Hex); derr == nil && len(shaBytes) == 32 {
						reused := pe
						reused.Key = hint.PoolKey
						copy(reused.SHA256[:], shaBytes)
						if ex.ETag != "" {
							reused.ETag = ex.ETag
						} else if hint.ETag != "" {
							reused.ETag = hint.ETag
						}
						ip.parts[partPos] = reused
						ip.localHints = append(ip.localHints, hint)
						partsReused++
						bytesReused += int64(pe.Size)
						continue
					}
				}
			}

			poolName := manifest.NewULID() + ".part"
			ip.parts[partPos] = pe
			ip.parts[partPos].Key = poolName
			jobs = append(jobs, partJob{
				idxPos:    idxPos,
				partPos:   partPos,
				pin:       pin,
				entry:     pe,
				poolName:  poolName,
				isLocal:   true,
				srcPath:   srcPath,
				footerCRC: footerCRC,
				trCRC:     trCRC,
			})
		}
		plans[idxPos] = ip
	}

	if progress != nil {
		progress.PartsTotal.Store(totalParts)
		progress.BytesTotal.Store(totalBytes)
		progress.PartsReused.Store(int64(partsReused))
		progress.BytesReused.Store(bytesReused)
	}

	// Copy new parts concurrently with bounded workers and IO budget.
	var (
		partsCopied atomic.Int64
		bytesCopied atomic.Int64
		hintsMu     sync.Mutex
	)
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
		setErr := func(e error) {
			errOnce.Do(func() {
				firstErr = e
				cancel()
			})
		}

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
					var (
						res partWriteResult
						err error
					)
					if j.isLocal {
						res, err = dst.WritePartFromLocal(workCtx, j.poolName, j.srcPath, int64(j.entry.Size), ioBudget)
					} else {
						res, err = dst.WritePartFromS3(
							workCtx,
							j.poolName,
							j.pin.Snap.ObjStore,
							j.entry.Key,
							int64(j.entry.Size),
							j.entry.ETag,
							j.entry.SHA256,
							ioBudget,
						)
					}
					if err != nil {
						setErr(fmt.Errorf("backup: copy %s/%s -> %s: %w", j.pin.Name, j.entry.Key, j.poolName, err))
						return
					}

					// Update the plan's PartEntry at its disjoint slot (no race).
					plans[j.idxPos].parts[j.partPos].SHA256 = res.SHA256
					plans[j.idxPos].parts[j.partPos].ETag = res.ETag
					plans[j.idxPos].parts[j.partPos].Size = uint64(res.Size)

					if j.isLocal {
						hintsMu.Lock()
						plans[j.idxPos].localHints = append(plans[j.idxPos].localHints, LocalPartHint{
							SourceKey:  j.entry.Key,
							PoolKey:    j.poolName,
							PartID:     j.entry.PartID,
							Size:       uint64(res.Size),
							Rows:       j.entry.Rows,
							MinTime:    j.entry.MinTime,
							MaxTime:    j.entry.MaxTime,
							FooterCRC:  j.footerCRC,
							TrailerCRC: j.trCRC,
							SHA256Hex:  hex.EncodeToString(res.SHA256[:]),
							ETag:       res.ETag,
						})
						hintsMu.Unlock()
					}

					partsCopied.Add(1)
					bytesCopied.Add(res.Size)
					if progress != nil {
						progress.PartsCopied.Add(1)
						progress.BytesCopied.Add(res.Size)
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
		// Sync the parts/ directory once after all part renames finish.
		if err := dst.SyncPartsDir(ctx); err != nil {
			return nil, fmt.Errorf("backup: sync parts directory: %w", err)
		}
	}

	// Write per-index settings.json and self-contained LXMF v1 manifest.ckpt.
	manifestIndexes := make([]ManifestIndex, 0, len(plans))
	summaryIndexes := make([]IndexSummary, 0, len(plans))
	nowMs := started.UnixMilli()

	for _, ip := range plans {
		settingsData := ip.pin.SettingsJSON
		if len(settingsData) == 0 {
			settingsData = []byte("{}")
		}
		if err := dst.WriteFileAtomic(ctx, indexSettingsRelPath(backupID, ip.pin.Name), settingsData); err != nil {
			return nil, fmt.Errorf("backup: write settings for %s: %w", ip.pin.Name, err)
		}

		snap := ip.pin.Snap.Manifest
		seq := snap.Seq
		if seq == 0 {
			seq = 1
		}
		rec := manifest.DeltaRecord{
			Seq:             seq,
			WriterEpoch:     snap.WriterEpoch,
			WriterID:        manifest.NewUUIDv7(),
			CommitNonce:     manifest.NewUUIDv7(),
			CommittedAtMs:   nowMs,
			WALWatermarkSeq: snap.WALWatermarkSeq,
			NextRunID:       snap.NextRunID,
			IsCheckpoint:    true,
			Add:             ip.parts,
		}
		ckptBytes, err := manifest.EncodeRecord(nil, &rec, true)
		if err != nil {
			return nil, fmt.Errorf("backup: encode manifest checkpoint for %s: %w", ip.pin.Name, err)
		}
		if err := dst.WriteFileAtomic(ctx, indexManifestRelPath(backupID, ip.pin.Name), ckptBytes); err != nil {
			return nil, fmt.Errorf("backup: write manifest checkpoint for %s: %w", ip.pin.Name, err)
		}

		slices.SortFunc(ip.localHints, func(a, b LocalPartHint) int {
			return strings.Compare(a.SourceKey, b.SourceKey)
		})
		mi := ManifestIndex{
			Name:       ip.pin.Name,
			IndexID:    ip.pin.IndexID,
			Parts:      len(ip.parts),
			Events:     ip.events,
			Bytes:      ip.bytes,
			LocalParts: ip.localHints,
		}
		if ip.events > 0 {
			ft := ip.firstEvent
			lt := ip.lastEvent
			mi.FirstEvent = &ft
			mi.LastEvent = &lt
		}
		manifestIndexes = append(manifestIndexes, mi)
		summaryIndexes = append(summaryIndexes, IndexSummary{
			Name:       ip.pin.Name,
			Parts:      len(ip.parts),
			Events:     ip.events,
			Bytes:      ip.bytes,
			FirstEvent: ip.firstEvent,
			LastEvent:  ip.lastEvent,
		})
	}

	// Opt-in config/auth/TLS export (--include-config).
	var exportedConfig []string
	if opts.IncludeConfig && len(configFiles) > 0 {
		for _, cf := range configFiles {
			if cf.SrcPath == "" || cf.RelName == "" {
				continue
			}
			raw, rerr := os.ReadFile(cf.SrcPath)
			if rerr != nil {
				if os.IsNotExist(rerr) {
					continue
				}
				return nil, fmt.Errorf("backup: read config file %s: %w", cf.RelName, rerr)
			}
			if err := dst.WriteFileAtomic(ctx, configRelPath(backupID, cf.RelName), raw); err != nil {
				return nil, fmt.Errorf("backup: write config file %s: %w", cf.RelName, err)
			}
			exportedConfig = append(exportedConfig, cf.RelName)
		}
		slices.Sort(exportedConfig)
	}

	// Write backup.json LAST as the atomic commit marker.
	bManifest := Manifest{
		SchemaV:     ManifestSchemaV1,
		BackupID:    backupID,
		CreatedAt:   started,
		Indexes:     manifestIndexes,
		PartsCopied: int(partsCopied.Load()),
		PartsReused: partsReused,
		BytesCopied: bytesCopied.Load(),
		BytesReused: bytesReused,
		ConfigFiles: exportedConfig,
	}
	manifestJSON, err := json.MarshalIndent(bManifest, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("backup: marshal backup.json: %w", err)
	}
	manifestJSON = append(manifestJSON, '\n')
	if err := dst.WriteFileAtomic(ctx, backupManifestRelPath(backupID), manifestJSON); err != nil {
		return nil, fmt.Errorf("backup: commit backup.json: %w", err)
	}

	elapsed := time.Since(started)
	return &Summary{
		BackupID:    backupID,
		CreatedAt:   started,
		Indexes:     summaryIndexes,
		PartsCopied: int(partsCopied.Load()),
		PartsReused: partsReused,
		BytesCopied: bytesCopied.Load(),
		BytesReused: bytesReused,
		ConfigFiles: exportedConfig,
		Duration:    elapsed,
		DurationMS:  elapsed.Milliseconds(),
	}, nil
}

func loadLatestLocalHints(ctx context.Context, dst storeTarget) map[string]map[string]LocalPartHint {
	ids, err := dst.ListBackupIDs(ctx)
	if err != nil || len(ids) == 0 {
		return nil
	}
	raw, err := dst.ReadFile(ctx, backupManifestRelPath(ids[0]))
	if err != nil {
		return nil
	}
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil
	}
	out := make(map[string]map[string]LocalPartHint, len(m.Indexes))
	for _, ix := range m.Indexes {
		if len(ix.LocalParts) == 0 {
			continue
		}
		byKey := make(map[string]LocalPartHint, len(ix.LocalParts))
		for _, h := range ix.LocalParts {
			byKey[h.SourceKey] = h
		}
		out[ix.Name] = byKey
	}
	return out
}

func objstoreEqualETag(a, b string) bool {
	return strings.Trim(a, `"`) == strings.Trim(b, `"`)
}
