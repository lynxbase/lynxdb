package catalog

import (
	"cmp"
	"context"
	"fmt"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sync/errgroup"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

type manifestListRecord struct {
	ManifestPath    string
	ManifestLength  int64
	PartitionSpecID int32
	Content         int32
	SequenceNumber  int64
	MinSeqNumber    int64
	AddedSnapshotID int64
	Partitions      []fieldSummary
}

type manifestDataEntry struct {
	equalityPartition  map[string]any
	content            int32
	filePath           string
	fileFormat         string
	fileSizeInBytes    int64
	recordCount        int64
	sequenceNumber     int64
	partitionSpecID    int32
	partitionByID      map[int]any
	partitionByName    map[string]any
	valueCounts        map[int32]int64
	nullValueCounts    map[int32]int64
	nanValueCounts     map[int32]int64
	lowerBounds        map[int32][]byte
	upperBounds        map[int32][]byte
	equalityIDs        []int32
	referencedDataFile string
	contentOffset      int64
	contentSizeInBytes int64
}

type decodedManifest struct {
	partitionSpecID int32
	entries         []manifestDataEntry
}

// PlanScan traverses snap's manifest list and Avro manifests with two-tier
// pruning (Tier 1 manifest-list partition summary pruning + Tier 2 parallel
// manifest decode and per-file partition/column-bound pruning) and associates
// Iceberg v2 position/equality delete files and v3 Puffin deletion vectors
// with each surviving FileScanTask.
func PlanScan(
	ctx context.Context,
	snap *TableSnapshot,
	store objstore.Store,
	bucket string,
	keyPrefix string,
	metaCache *MetadataCache,
	opts LoadOptions,
) ([]FileScanTask, PlanStats, error) {
	var stats PlanStats
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, stats, err
	}
	if snap == nil || snap.ManifestListPath == "" {
		return nil, stats, nil
	}
	if store == nil {
		return nil, stats, fmt.Errorf("catalog: PlanScan requires a non-nil objstore.Store")
	}

	pruneExpr := BuildPruneExpr(snap, opts)

	// 1. Load manifest list (cached in MetadataCache + L1/NVMe).
	mlRecords, mlHit, err := loadManifestList(ctx, store, bucket, keyPrefix, metaCache, snap.ManifestListPath, opts)
	if err != nil {
		return nil, stats, err
	}
	stats.ManifestListsRead = 1
	if mlHit {
		stats.MetadataCacheHits++
	} else {
		stats.MetadataCacheMiss++
	}

	// 2. Tier 1: Prune data manifests via partition summaries before fetching them.
	var liveDataManifests []manifestListRecord
	var deleteManifests []manifestListRecord
	for _, ml := range mlRecords {
		if ml.Content == icebergManifestContentDelete {
			deleteManifests = append(deleteManifests, ml)

			continue
		}
		stats.ManifestsTotal++
		spec := snap.PartitionSpecs[ml.PartitionSpecID]
		if pruneManifestListEntry(pruneExpr, snap.Schema, spec, ml.Partitions) {
			stats.ManifestsPruned++

			continue
		}
		liveDataManifests = append(liveDataManifests, ml)
	}
	if len(liveDataManifests) == 0 {
		return nil, stats, nil
	}

	// 3. Tier 2: Decode surviving data manifests in parallel (bounded by budget/CPUs)
	// and apply per-file partition + column-bound pruning.
	toDecode := make([]manifestListRecord, 0, len(liveDataManifests)+len(deleteManifests))
	toDecode = append(toDecode, liveDataManifests...)
	toDecode = append(toDecode, deleteManifests...)

	decoded := make([]*decodedManifest, len(toDecode))
	cacheHits := make([]bool, len(toDecode))

	workers := min(len(toDecode), max(runtime.GOMAXPROCS(0), 2), 8)
	if workers <= 1 {
		for i, ml := range toDecode {
			dm, hit, derr := loadManifestFile(ctx, store, bucket, keyPrefix, metaCache, snap, ml, opts)
			if derr != nil {
				return nil, stats, derr
			}
			decoded[i] = dm
			cacheHits[i] = hit
		}
	} else {
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(workers)
		for i, ml := range toDecode {
			g.Go(func() error {
				dm, hit, derr := loadManifestFile(gctx, store, bucket, keyPrefix, metaCache, snap, ml, opts)
				if derr != nil {
					return derr
				}
				decoded[i] = dm
				cacheHits[i] = hit

				return nil
			})
		}
		if err := g.Wait(); err != nil {
			return nil, stats, err
		}
	}

	for _, hit := range cacheHits {
		if hit {
			stats.MetadataCacheHits++
		} else {
			stats.MetadataCacheMiss++
		}
	}

	// Collect surviving data files and all active delete file entries.
	var survivingData []manifestDataEntry
	var allDeletes []manifestDataEntry
	for i, dm := range decoded {
		if dm == nil {
			continue
		}
		ml := toDecode[i]
		spec := snap.PartitionSpecs[ml.PartitionSpecID]
		for j := range dm.entries {
			ent := &dm.entries[j]
			if ml.Content == icebergManifestContentData && ent.content == icebergFileContentData {
				stats.DataFilesTotal++
				if pruneDataFileEntry(pruneExpr, snap.Schema, spec, ent) {
					stats.DataFilesPruned++

					continue
				}
				survivingData = append(survivingData, *ent)
			} else {
				stats.DeleteFilesTotal++
				allDeletes = append(allDeletes, *ent)
			}
		}
	}

	if len(survivingData) == 0 {
		return nil, stats, nil
	}

	// Sort surviving data files deterministically by DataFilePath.
	slices.SortFunc(survivingData, func(a, b manifestDataEntry) int {
		return cmp.Compare(a.filePath, b.filePath)
	})

	tasks := make([]FileScanTask, len(survivingData))
	taskByPath := make(map[string]int, len(survivingData))
	var minDataSeq int64 = survivingData[0].sequenceNumber
	for i, df := range survivingData {
		if df.sequenceNumber < minDataSeq {
			minDataSeq = df.sequenceNumber
		}
		tasks[i] = FileScanTask{
			DataFilePath:    df.filePath,
			FileSizeBytes:   df.fileSizeInBytes,
			RecordCount:     df.recordCount,
			SequenceNumber:  df.sequenceNumber,
			PartitionValues: df.partitionByID,
			PartitionByName: df.partitionByName,
		}
		taskByPath[df.filePath] = i
	}

	// 4. Match delete entries to surviving FileScanTasks respecting Iceberg
	// sequence-number ordering, referenced_data_file, file_path bounds, and
	// partition tuple scoping.
	for _, del := range allDeletes {
		switch del.content {
		case icebergFileContentPosDeletes:
			if del.fileFormat == "PUFFIN" || del.contentSizeInBytes > 0 || strings.HasSuffix(strings.ToLower(del.filePath), ".puffin") {
				if del.referencedDataFile != "" {
					idx, ok := taskByPath[del.referencedDataFile]
					if !ok || del.sequenceNumber < tasks[idx].SequenceNumber {
						continue
					}
					tasks[idx].DeletionVector = &DeletionVectorRef{
						FilePath:           del.filePath,
						ContentOffset:      del.contentOffset,
						ContentSizeInBytes: del.contentSizeInBytes,
						Cardinality:        del.recordCount,
						SequenceNumber:     del.sequenceNumber,
						ReferencedDataFile: del.referencedDataFile,
					}
					stats.DeleteFilesMatched++
				} else {
					// Puffin file without referenced_data_file in manifest entry: attach to eligible tasks.
					matched := false
					for i := range tasks {
						if del.sequenceNumber < tasks[i].SequenceNumber {
							continue
						}
						if !deletePartitionsCompatible(del, survivingData[i]) {
							continue
						}
						tasks[i].DeletionVector = &DeletionVectorRef{
							FilePath:           del.filePath,
							ContentOffset:      del.contentOffset,
							ContentSizeInBytes: del.contentSizeInBytes,
							Cardinality:        del.recordCount,
							SequenceNumber:     del.sequenceNumber,
							ReferencedDataFile: tasks[i].DataFilePath,
						}
						matched = true
					}
					if matched {
						stats.DeleteFilesMatched++
					}
				}

				continue
			}

			// Iceberg v2 Positional Delete Parquet file.
			ref := makeDeleteFileRef(del)
			if del.referencedDataFile != "" {
				idx, ok := taskByPath[del.referencedDataFile]
				if !ok || del.sequenceNumber < tasks[idx].SequenceNumber {
					continue
				}
				tasks[idx].PosDeleteFiles = append(tasks[idx].PosDeleteFiles, ref)
				stats.DeleteFilesMatched++

				continue
			}

			// Check optional file_path lower/upper bounds (field ID 2147483546).
			pathLB := string(del.lowerBounds[2147483546])
			pathUB := string(del.upperBounds[2147483546])
			hasPathBounds := len(del.lowerBounds[2147483546]) > 0 && len(del.upperBounds[2147483546]) > 0
			matched := false
			for i := range tasks {
				if del.sequenceNumber < tasks[i].SequenceNumber {
					continue
				}
				if !deletePartitionsCompatible(del, survivingData[i]) {
					continue
				}
				if hasPathBounds && (tasks[i].DataFilePath < pathLB || tasks[i].DataFilePath > pathUB) {
					continue
				}
				tasks[i].PosDeleteFiles = append(tasks[i].PosDeleteFiles, ref)
				matched = true
			}
			if matched {
				stats.DeleteFilesMatched++
			}

		case icebergFileContentEqDeletes:
			// Iceberg spec: equality delete applies ONLY when deleteSeq > dataSeq.
			if del.sequenceNumber <= minDataSeq {
				continue
			}
			ref := makeDeleteFileRef(del)
			matched := false
			spec, known := snap.PartitionSpecs[del.partitionSpecID]
			scope := equalitySpecFromParsed(spec)
			for i := range tasks {
				if del.sequenceNumber <= tasks[i].SequenceNumber {
					continue
				}
				matches, err := equalityDeletePartitionMatches(del.partitionSpecID, del.equalityPartition, survivingData[i].partitionSpecID, survivingData[i].equalityPartition, scope.fields, known && spec.Fields != nil, scope.unpartitioned)
				if err != nil {
					return nil, stats, fmt.Errorf("catalog: equality delete %q: %w", del.filePath, err)
				}
				if !matches {
					continue
				}
				tasks[i].EqDeleteFiles = append(tasks[i].EqDeleteFiles, ref)
				matched = true
			}
			if matched {
				stats.DeleteFilesMatched++
			}
		}
	}

	// 5. Also check snapshot-level Puffin statistics files for deletion-vector-v1 blobs.
	for _, sf := range snap.Statistics {
		if sf.SnapshotID != snap.SnapshotID || sf.StatisticsPath == "" {
			continue
		}
		for _, bm := range sf.BlobMetadata {
			if bm.Type != PuffinDeletionVectorBlobType {
				continue
			}
			refPath := bm.Properties["referenced-data-file"]
			if refPath == "" {
				continue
			}
			canon := canonicalIcebergURI(refPath, bucket)
			if idx, ok := taskByPath[canon]; ok && tasks[idx].DeletionVector == nil {
				tasks[idx].DeletionVector = &DeletionVectorRef{
					FilePath:           canonicalIcebergURI(sf.StatisticsPath, bucket),
					SequenceNumber:     bm.SequenceNumber,
					ReferencedDataFile: canon,
				}
				stats.DeleteFilesMatched++
			}
		}
	}

	return tasks, stats, nil
}

func makeDeleteFileRef(del manifestDataEntry) DeleteFileRef {
	return DeleteFileRef{
		FilePath:           del.filePath,
		FileFormat:         del.fileFormat,
		FileSizeBytes:      del.fileSizeInBytes,
		RecordCount:        del.recordCount,
		SequenceNumber:     del.sequenceNumber,
		Content:            del.content,
		EqualityIDs:        del.equalityIDs,
		ReferencedDataFile: del.referencedDataFile,
		PartitionSpecID:    del.partitionSpecID,
		PartitionValues:    del.partitionByID,
		LowerBounds:        del.lowerBounds,
		UpperBounds:        del.upperBounds,
	}
}

func deletePartitionsCompatible(del, data manifestDataEntry) bool {
	if len(del.partitionByID) == 0 || len(data.partitionByID) == 0 {
		return true
	}
	if del.partitionSpecID != data.partitionSpecID {
		return true
	}
	for k, dv := range del.partitionByID {
		av, ok := data.partitionByID[k]
		if !ok {
			continue
		}
		if fmt.Sprint(dv) != fmt.Sprint(av) {
			return false
		}
	}

	return true
}

func loadManifestList(
	ctx context.Context,
	store objstore.Store,
	bucket string,
	keyPrefix string,
	metaCache *MetadataCache,
	manifestListURI string,
	opts LoadOptions,
) ([]manifestListRecord, bool, error) {
	canonURI := canonicalIcebergURI(manifestListURI, bucket)
	if metaCache != nil {
		if cached, ok := metaCache.getManifestList(canonURI); ok {
			return cached, true, nil
		}
	}
	_, key, err := storeKeyFromURI(manifestListURI, bucket, keyPrefix)
	if err != nil {
		return nil, false, err
	}
	raw, hit, err := metaCache.getImmutableObject(ctx, store, canonURI, key, opts.Budget, 0)
	if err != nil {
		return nil, false, fmt.Errorf("catalog: read manifest list %q: %w", manifestListURI, err)
	}
	defer opts.Budget.Release(int64(len(raw)))
	_, recs, err := decodeAvroOCF(raw)
	if err != nil {
		return nil, false, fmt.Errorf("catalog: decode manifest list %q: %w", manifestListURI, err)
	}
	out := make([]manifestListRecord, 0, len(recs))
	for _, r := range recs {
		mp, _ := r["manifest_path"].(string)
		if mp == "" {
			continue
		}
		mlr := manifestListRecord{
			ManifestPath:    canonicalIcebergURI(mp, bucket),
			ManifestLength:  toInt64(r["manifest_length"]),
			PartitionSpecID: manifestPartitionSpecID(r),
			Content:         int32(toInt64(r["content"])),
			SequenceNumber:  toInt64(r["sequence_number"]),
			MinSeqNumber:    toInt64(r["min_sequence_number"]),
			AddedSnapshotID: toInt64(r["added_snapshot_id"]),
		}
		if rawParts, ok := r["partitions"].([]any); ok && len(rawParts) > 0 {
			mlr.Partitions = make([]fieldSummary, len(rawParts))
			for i, rp := range rawParts {
				pm, ok := rp.(map[string]any)
				if !ok {
					continue
				}
				cn, _ := pm["contains_null"].(bool)
				cnan, hasNaN := pm["contains_nan"].(bool)
				lb, _ := pm["lower_bound"].([]byte)
				ub, _ := pm["upper_bound"].([]byte)
				mlr.Partitions[i] = fieldSummary{
					ContainsNull: cn,
					ContainsNaN:  cnan,
					HasNaN:       hasNaN,
					LowerBound:   lb,
					UpperBound:   ub,
				}
			}
		}
		out = append(out, mlr)
	}
	if metaCache != nil {
		metaCache.putManifestList(canonURI, out, int64(len(raw)))
	}

	return out, hit, nil
}

func loadManifestFile(
	ctx context.Context,
	store objstore.Store,
	bucket string,
	keyPrefix string,
	metaCache *MetadataCache,
	snap *TableSnapshot,
	ml manifestListRecord,
	opts LoadOptions,
) (*decodedManifest, bool, error) {
	canonURI := canonicalIcebergURI(ml.ManifestPath, bucket)
	if metaCache != nil {
		if cached, ok := metaCache.getManifest(canonURI); ok {
			return cached, true, nil
		}
	}
	_, key, err := storeKeyFromURI(ml.ManifestPath, bucket, keyPrefix)
	if err != nil {
		return nil, false, err
	}
	raw, hit, err := metaCache.getImmutableObject(ctx, store, canonURI, key, opts.Budget, ml.ManifestLength)
	if err != nil {
		return nil, false, fmt.Errorf("catalog: read manifest %q: %w", ml.ManifestPath, err)
	}
	defer opts.Budget.Release(int64(len(raw)))
	var manifestSchema *avroSchema
	_, entries, err := decodeAvroOCFWithSchema(raw, &manifestSchema)
	if err != nil {
		return nil, false, fmt.Errorf("catalog: decode manifest %q: %w", ml.ManifestPath, err)
	}

	spec := snap.PartitionSpecs[ml.PartitionSpecID]
	scope := equalitySpecFromParsed(spec)
	avroFields := manifestPartitionFields(manifestSchema)
	fieldIDByPartName := make(map[string]int, len(spec.Fields))
	for _, pf := range spec.Fields {
		fieldIDByPartName[pf.Name] = int(pf.FieldID)
	}

	dm := &decodedManifest{
		partitionSpecID: ml.PartitionSpecID,
		entries:         make([]manifestDataEntry, 0, len(entries)),
	}
	for _, ent := range entries {
		if toInt64(ent["status"]) == icebergEntryStatusDeleted {
			continue
		}
		seqNum := ml.SequenceNumber
		if sVal, ok := ent["sequence_number"]; ok && sVal != nil {
			seqNum = toInt64(sVal)
		}
		df, ok := ent["data_file"].(map[string]any)
		if !ok {
			continue
		}
		filePath, _ := df["file_path"].(string)
		if filePath == "" {
			continue
		}
		content := int32(toInt64(df["content"]))
		ff, _ := df["file_format"].(string)
		refFile, _ := df["referenced_data_file"].(string)
		if refFile != "" {
			refFile = canonicalIcebergURI(refFile, bucket)
		}

		var partByName map[string]any
		var partByID map[int]any
		if pm, ok := df["partition"].(map[string]any); ok && len(pm) > 0 {
			partByName = make(map[string]any, len(pm))
			partByID = make(map[int]any, len(pm))
			for k, v := range pm {
				partByName[k] = v
				if pid, found := fieldIDByPartName[k]; found {
					partByID[pid] = v
				}
			}
		}

		var eqIDs []int32
		if rawIDs, ok := df["equality_ids"].([]any); ok && len(rawIDs) > 0 {
			eqIDs = make([]int32, len(rawIDs))
			for i, id := range rawIDs {
				eqIDs[i] = int32(toInt64(id))
			}
		}

		dm.entries = append(dm.entries, manifestDataEntry{
			content:            content,
			filePath:           canonicalIcebergURI(filePath, bucket),
			fileFormat:         strings.ToUpper(strings.TrimSpace(ff)),
			fileSizeInBytes:    toInt64(df["file_size_in_bytes"]),
			recordCount:        toInt64(df["record_count"]),
			sequenceNumber:     seqNum,
			partitionSpecID:    ml.PartitionSpecID,
			partitionByID:      partByID,
			partitionByName:    partByName,
			equalityPartition:  scope.resolveTuple(partByName, avroFields),
			valueCounts:        decodeIcebergIntLongMap(df["value_counts"]),
			nullValueCounts:    decodeIcebergIntLongMap(df["null_value_counts"]),
			nanValueCounts:     decodeIcebergIntLongMap(df["nan_value_counts"]),
			lowerBounds:        decodeIcebergIntBytesMap(df["lower_bounds"]),
			upperBounds:        decodeIcebergIntBytesMap(df["upper_bounds"]),
			equalityIDs:        eqIDs,
			referencedDataFile: refFile,
			contentOffset:      toInt64(df["content_offset"]),
			contentSizeInBytes: toInt64(df["content_size_in_bytes"]),
		})
	}

	if metaCache != nil {
		metaCache.putManifest(canonURI, dm, int64(len(raw)))
	}

	return dm, hit, nil
}

// decodeIcebergIntLongMap decodes Iceberg's Avro representation of map<int, long>
// (which Iceberg encodes as array<record{key: int, value: long}> with logicalType="map",
// or as a string-keyed Avro map in simplified fixtures).
func decodeIcebergIntLongMap(raw any) map[int32]int64 {
	if raw == nil {
		return nil
	}
	switch m := raw.(type) {
	case []any:
		if len(m) == 0 {
			return nil
		}
		out := make(map[int32]int64, len(m))
		for _, item := range m {
			rec, ok := item.(map[string]any)
			if !ok {
				continue
			}
			k := int32(toInt64(rec["key"]))
			out[k] = toInt64(rec["value"])
		}

		return out
	case map[string]any:
		if len(m) == 0 {
			return nil
		}
		out := make(map[int32]int64, len(m))
		for ks, v := range m {
			k, err := strconv.ParseInt(ks, 10, 32)
			if err != nil {
				continue
			}
			out[int32(k)] = toInt64(v)
		}

		return out
	default:
		return nil
	}
}

// decodeIcebergIntBytesMap decodes Iceberg's Avro representation of map<int, bytes>
// (lower_bounds / upper_bounds).
func decodeIcebergIntBytesMap(raw any) map[int32][]byte {
	if raw == nil {
		return nil
	}
	switch m := raw.(type) {
	case []any:
		if len(m) == 0 {
			return nil
		}
		out := make(map[int32][]byte, len(m))
		for _, item := range m {
			rec, ok := item.(map[string]any)
			if !ok {
				continue
			}
			k := int32(toInt64(rec["key"]))
			if b, ok := rec["value"].([]byte); ok {
				out[k] = b
			}
		}

		return out
	case map[string]any:
		if len(m) == 0 {
			return nil
		}
		out := make(map[int32][]byte, len(m))
		for ks, v := range m {
			k, err := strconv.ParseInt(ks, 10, 32)
			if err != nil {
				continue
			}
			if b, ok := v.([]byte); ok {
				out[int32(k)] = b
			}
		}

		return out
	default:
		return nil
	}
}

func canonicalIcebergURI(raw, defaultBucket string) string {
	trimmed := strings.TrimSpace(raw)
	if strings.HasPrefix(strings.ToLower(trimmed), "file://") {
		return trimmed
	}
	if defaultBucket == "" && strings.HasPrefix(trimmed, "/") {
		return "file://" + trimmed
	}

	return canonicalIcebergPath(trimmed, defaultBucket)
}
