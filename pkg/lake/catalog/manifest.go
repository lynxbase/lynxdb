package catalog

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"math"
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
	PartitionSpecID int32 // -1 when omitted in manifest list
	Content         int32
	SequenceNumber  int64
	MinSeqNumber    int64
	AddedSnapshotID int64
	Partitions      []fieldSummary
}

const (
	manifestFlagHasRecordCount uint8 = 1 << iota
	manifestFlagHasContentOffset
	manifestFlagHasContentSize
)

type manifestDataEntry struct {
	filePath           string
	fileFormat         string
	referencedDataFile string
	equalityIDs        []int32
	partitionByID      map[int]any
	partitionByName    map[string]any
	valueCounts        map[int32]int64
	nullValueCounts    map[int32]int64
	nanValueCounts     map[int32]int64
	lowerBounds        map[int32][]byte
	upperBounds        map[int32][]byte
	fileSizeInBytes    int64
	recordCount        int64
	sequenceNumber     int64
	contentOffset      int64
	contentSizeInBytes int64
	content            int32
	partitionSpecID    int32
	flags              uint8
}

func (e *manifestDataEntry) hasRecordCount() bool   { return e.flags&manifestFlagHasRecordCount != 0 }
func (e *manifestDataEntry) hasContentOffset() bool { return e.flags&manifestFlagHasContentOffset != 0 }
func (e *manifestDataEntry) hasContentSize() bool   { return e.flags&manifestFlagHasContentSize != 0 }

type decodedManifest struct {
	entries         []manifestDataEntry
	headerSpec      *PartitionSpec
	partitionSpecID int32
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
	if snap == nil {
		return nil, stats, nil
	}
	if snap.FormatVersion != 0 {
		if err := validateIcebergFormatVersion(snap.FormatVersion); err != nil {
			return nil, stats, err
		}
	}
	if snap.ManifestListPath == "" {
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
	// Merge any partition specs discovered only in Avro manifest headers.
	specs := snap.PartitionSpecs
	var survivingData []manifestDataEntry
	var allDeletes []manifestDataEntry
	for i, dm := range decoded {
		if dm == nil {
			continue
		}
		ml := toDecode[i]
		specID := dm.partitionSpecID
		spec, hasSpec := specs[specID]
		if !hasSpec && dm.headerSpec != nil {
			if specs == nil || len(specs) == len(snap.PartitionSpecs) {
				cloned := make(map[int32]PartitionSpec, len(snap.PartitionSpecs)+1)
				for k, v := range snap.PartitionSpecs {
					cloned[k] = v
				}
				specs = cloned
			}
			specs[specID] = *dm.headerSpec
			spec = *dm.headerSpec
		}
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

	// 4a. Attach Iceberg v3 Puffin deletion vectors first so legacy v2
	// positional deletes are skipped for any file already covered by a DV.
	var v2PosDeletes []manifestDataEntry
	var eqDeletes []manifestDataEntry
	for _, del := range allDeletes {
		switch del.content {
		case icebergFileContentPosDeletes:
			if isPuffinDVEntry(del) {
				if del.fileFormat != "" && del.fileFormat != "PUFFIN" {
					return nil, stats, fmt.Errorf("%w: deletion vector %q has non-PUFFIN format %q",
						ErrInvalidDeletionVector, del.filePath, del.fileFormat)
				}
				if del.referencedDataFile == "" {
					return nil, stats, fmt.Errorf("%w: deletion vector %q missing referenced_data_file",
						ErrInvalidDeletionVector, del.filePath)
				}
				idx, ok := taskByPath[del.referencedDataFile]
				if !ok || del.sequenceNumber < tasks[idx].SequenceNumber {
					continue
				}
				if !deletePartitionsCompatible(del, survivingData[idx], false, specs, snap) {
					return nil, stats, fmt.Errorf("%w: deletion vector %q partition (spec %d) does not match referenced data file %q (spec %d)",
						ErrInvalidDeletionVector, del.filePath, del.partitionSpecID, del.referencedDataFile, survivingData[idx].partitionSpecID)
				}
				if !del.hasContentOffset() || del.contentOffset < puffinMagicBytesLen {
					return nil, stats, fmt.Errorf("%w: deletion vector %q invalid content_offset %d",
						ErrInvalidDeletionVector, del.filePath, del.contentOffset)
				}
				if !del.hasContentSize() || del.contentSizeInBytes < minDVFrameBytes {
					return nil, stats, fmt.Errorf("%w: deletion vector %q invalid content_size_in_bytes %d",
						ErrInvalidDeletionVector, del.filePath, del.contentSizeInBytes)
				}
				if !del.hasRecordCount() || del.recordCount < 0 {
					return nil, stats, fmt.Errorf("%w: deletion vector %q invalid record_count %d",
						ErrInvalidDeletionVector, del.filePath, del.recordCount)
				}
				if del.fileSizeInBytes > 0 && (del.contentOffset > del.fileSizeInBytes || del.contentSizeInBytes > del.fileSizeInBytes-del.contentOffset) {
					return nil, stats, fmt.Errorf("%w: deletion vector %q range [%d,+%d) exceeds file size %d",
						ErrInvalidDeletionVector, del.filePath, del.contentOffset, del.contentSizeInBytes, del.fileSizeInBytes)
				}
				if tasks[idx].DeletionVector != nil {
					return nil, stats, fmt.Errorf("%w: duplicate applicable deletion vector for %q",
						ErrInvalidDeletionVector, del.referencedDataFile)
				}
				tasks[idx].DeletionVector = &DeletionVectorRef{
					FilePath:               del.filePath,
					FileSizeBytes:          del.fileSizeInBytes,
					ContentOffset:          del.contentOffset,
					ContentSizeInBytes:     del.contentSizeInBytes,
					Cardinality:            del.recordCount,
					HasCardinality:         true,
					SequenceNumber:         del.sequenceNumber,
					ReferencedDataFile:     del.referencedDataFile,
					DataFileRecordCount:    tasks[idx].RecordCount,
					HasDataFileRecordCount: survivingData[idx].hasRecordCount(),
				}
				stats.DeleteFilesMatched++
			} else {
				v2PosDeletes = append(v2PosDeletes, del)
			}

		case icebergFileContentEqDeletes:
			eqDeletes = append(eqDeletes, del)
		}
	}

	// 4b. Check snapshot-level Puffin statistics files for deletion-vector-v1 blobs.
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
				return nil, stats, fmt.Errorf("%w: statistics puffin %q deletion-vector-v1 blob missing referenced-data-file",
					ErrInvalidDeletionVector, sf.StatisticsPath)
			}
			canon := canonicalIcebergURI(refPath, bucket)
			idx, ok := taskByPath[canon]
			if !ok || bm.SequenceNumber < tasks[idx].SequenceNumber {
				continue
			}
			if tasks[idx].DeletionVector != nil {
				return nil, stats, fmt.Errorf("%w: duplicate applicable deletion vector for %q",
					ErrInvalidDeletionVector, canon)
			}
			card, hasCard, err := parseFooterCardinality(bm.Properties)
			if err != nil {
				return nil, stats, err
			}
			tasks[idx].DeletionVector = &DeletionVectorRef{
				FilePath:               canonicalIcebergURI(sf.StatisticsPath, bucket),
				FileSizeBytes:          sf.FileSizeInBytes,
				Cardinality:            card,
				HasCardinality:         hasCard,
				SequenceNumber:         bm.SequenceNumber,
				ReferencedDataFile:     canon,
				DataFileRecordCount:    tasks[idx].RecordCount,
				HasDataFileRecordCount: survivingData[idx].hasRecordCount(),
			}
			stats.DeleteFilesMatched++
		}
	}

	// 4c. Attach legacy Iceberg v2 positional delete Parquet files ONLY to
	// surviving files without an applicable v3 DeletionVector. Per v3 spec, an
	// applicable DV already incorporates all prior positional deletes for its
	// target data file.
	for _, del := range v2PosDeletes {
		ref := makeDeleteFileRef(del)
		if del.referencedDataFile != "" {
			idx, ok := taskByPath[del.referencedDataFile]
			if !ok || del.sequenceNumber < tasks[idx].SequenceNumber || tasks[idx].DeletionVector != nil {
				continue
			}
			if !deletePartitionsCompatible(del, survivingData[idx], false, specs, snap) {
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
			if tasks[i].DeletionVector != nil || del.sequenceNumber < tasks[i].SequenceNumber {
				continue
			}
			if !deletePartitionsCompatible(del, survivingData[i], false, specs, snap) {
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
	}

	// 4d. Attach Iceberg v2 equality delete Parquet files independently of DVs,
	// enforcing strict deleteSeq > dataSeq and partition spec/tuple scoping.
	for _, del := range eqDeletes {
		if del.sequenceNumber <= minDataSeq {
			continue
		}
		ref := makeDeleteFileRef(del)
		matched := false
		for i := range tasks {
			if del.sequenceNumber <= tasks[i].SequenceNumber {
				continue
			}
			if !deletePartitionsCompatible(del, survivingData[i], true, specs, snap) {
				continue
			}
			tasks[i].EqDeleteFiles = append(tasks[i].EqDeleteFiles, ref)
			matched = true
		}
		if matched {
			stats.DeleteFilesMatched++
		}
	}

	return tasks, stats, nil
}

func isPuffinDVEntry(del manifestDataEntry) bool {
	return del.fileFormat == "PUFFIN" ||
		del.hasContentOffset() ||
		del.hasContentSize() ||
		strings.HasSuffix(strings.ToLower(del.filePath), ".puffin")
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

// deletePartitionsCompatible implements Apache Iceberg v2/v3 scan-planning
// partition scoping between a delete file and a data file:
//   - An equality delete stored under an unpartitioned spec (no active non-void
//     partition fields) is global and applies to all data files regardless of
//     their partition spec or values.
//   - Otherwise, a delete file applies only when the data file has the exact
//     same partition spec ID and equal values for every active partition field.
func deletePartitionsCompatible(del, data manifestDataEntry, isEquality bool, specs map[int32]PartitionSpec, snap *TableSnapshot) bool {
	delSpec, hasDelSpec := specs[del.partitionSpecID]
	if isEquality {
		if hasDelSpec {
			if delSpec.IsUnpartitioned() {
				return true
			}
		} else if len(del.partitionByID) == 0 && len(del.partitionByName) == 0 {
			return true
		}
	}

	if del.partitionSpecID != data.partitionSpecID {
		return false
	}

	if hasDelSpec {
		for _, pf := range delSpec.Fields {
			if pf.Kind == TransformVoid {
				continue
			}
			dv := lookupPartitionFieldValue(del, pf)
			av := lookupPartitionFieldValue(data, pf)
			if !partitionValueEqual(dv, av, isDecimalPartitionField(pf, snap)) {
				return false
			}
		}

		return true
	}

	if len(del.partitionByName) != len(data.partitionByName) {
		return false
	}
	for k, dv := range del.partitionByName {
		av, ok := data.partitionByName[k]
		if !ok || !partitionValueEqual(dv, av, false) {
			return false
		}
	}

	return true
}

func isDecimalPartitionField(pf PartitionField, snap *TableSnapshot) bool {
	if snap == nil || (pf.Kind != TransformIdentity && pf.Kind != TransformTruncate) {
		return false
	}
	if snap.Schema != nil {
		if sf := snap.Schema.ByID[pf.SourceID]; sf != nil {
			return strings.HasPrefix(sf.Type, "decimal(")
		}
	}
	for _, s := range snap.AllSchemas {
		if s == nil {
			continue
		}
		if sf := s.ByID[pf.SourceID]; sf != nil {
			return strings.HasPrefix(sf.Type, "decimal(")
		}
	}

	return false
}

func lookupPartitionFieldValue(ent manifestDataEntry, pf PartitionField) any {
	if ent.partitionByID != nil {
		if v, ok := ent.partitionByID[int(pf.FieldID)]; ok {
			return v
		}
	}
	if ent.partitionByName != nil {
		if v, ok := ent.partitionByName[pf.Name]; ok {
			return v
		}
	}

	return nil
}

func partitionValueEqual(a, b any, isDecimal bool) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	switch av := a.(type) {
	case string:
		bv, ok := b.(string)

		return ok && av == bv
	case []byte:
		bv, ok := b.([]byte)
		if !ok {
			return false
		}
		if isDecimal {
			return decimalBytesEqual(av, bv)
		}

		return bytes.Equal(av, bv)
	case bool:
		bv, ok := b.(bool)

		return ok && av == bv
	case int:
		bi, ok := asInt64Value(b)

		return ok && int64(av) == bi
	case int32:
		bi, ok := asInt64Value(b)

		return ok && int64(av) == bi
	case int64:
		bi, ok := asInt64Value(b)

		return ok && av == bi
	case float32:
		bf, ok := asFloat64Value(b)

		return ok && floatValuesEqual(float64(av), bf)
	case float64:
		bf, ok := asFloat64Value(b)

		return ok && floatValuesEqual(av, bf)
	default:
		return fmt.Sprint(a) == fmt.Sprint(b)
	}
}

func asInt64Value(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	default:
		return 0, false
	}
}

func asFloat64Value(v any) (float64, bool) {
	switch x := v.(type) {
	case float32:
		return float64(x), true
	case float64:
		return x, true
	default:
		return 0, false
	}
}

// floatValuesEqual compares Iceberg partition float/double values using
// Iceberg/Java Double.compare identity semantics: NaN == NaN, while -0.0 and
// +0.0 are distinct partition keys.
func floatValuesEqual(a, b float64) bool {
	if math.IsNaN(a) && math.IsNaN(b) {
		return true
	}

	return math.Float64bits(a) == math.Float64bits(b)
}

func decimalBytesEqual(a, b []byte) bool {
	return bytes.Equal(trimTwosComplement(a), trimTwosComplement(b))
}

// trimTwosComplement strips redundant leading sign-extension bytes from a
// big-endian two's-complement integer encoding (as used by Iceberg Avro
// decimal fixed/bytes fields across precision-widening schema evolution).
func trimTwosComplement(b []byte) []byte {
	if len(b) <= 1 {
		return b
	}
	if b[0]&0x80 != 0 {
		for len(b) > 1 && b[0] == 0xFF && b[1]&0x80 != 0 {
			b = b[1:]
		}
	} else {
		for len(b) > 1 && b[0] == 0x00 && b[1]&0x80 == 0 {
			b = b[1:]
		}
	}

	return b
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
		specID := int32(-1)
		if specVal, hasSpecID := r["partition_spec_id"]; hasSpecID && specVal != nil {
			specID = int32(toInt64(specVal))
		}
		mlr := manifestListRecord{
			ManifestPath:    canonicalIcebergURI(mp, bucket),
			ManifestLength:  toInt64(r["manifest_length"]),
			PartitionSpecID: specID,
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
		if cached, ok := metaCache.getManifest(canonURI, ml.PartitionSpecID); ok {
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
	meta, entrySchema, entries, err := decodeAvroOCFWithSchema(raw)
	if err != nil {
		return nil, false, fmt.Errorf("catalog: decode manifest %q: %w", ml.ManifestPath, err)
	}

	specID := ml.PartitionSpecID
	if specID < 0 {
		if rawID, ok := meta["partition-spec-id"]; ok {
			if parsed, perr := strconv.ParseInt(strings.TrimSpace(string(rawID)), 10, 32); perr == nil {
				specID = int32(parsed)
			}
		} else {
			specID = snap.DefaultSpecID
		}
	}

	spec, hasSpec := snap.PartitionSpecs[specID]
	var headerSpec *PartitionSpec
	if !hasSpec {
		if rawSpec, ok := meta["partition-spec"]; ok && len(bytes.TrimSpace(rawSpec)) > 0 {
			var rawFields []icebergPartitionFieldRaw
			if jerr := json.Unmarshal(rawSpec, &rawFields); jerr == nil {
				hs := PartitionSpec{
					SpecID: specID,
					Fields: make([]PartitionField, len(rawFields)),
				}
				for i, f := range rawFields {
					kind, arg := ParseTransform(f.Transform)
					hs.Fields[i] = PartitionField{
						SourceID:  f.SourceID,
						FieldID:   f.FieldID,
						Name:      f.Name,
						Transform: f.Transform,
						Kind:      kind,
						Arg:       arg,
					}
				}
				spec = hs
				headerSpec = &hs
			}
		}
	}

	fieldIDByPartName := make(map[string]int, len(spec.Fields))
	var partNameByFieldID map[int]string
	for _, pf := range spec.Fields {
		fieldIDByPartName[pf.Name] = int(pf.FieldID)
	}

	// Resolve Iceberg Avro partition field IDs (and optional Avro aliases) from
	// the manifest Avro schema so sanitized Avro names (e.g. "p-name" ->
	// "p_x2Dname") map back to their authoritative Iceberg field ID and name.
	var avroPartFieldIDByName map[string]int
	if partRec := findAvroRecordField(findAvroRecordField(entrySchema, "data_file"), "partition"); partRec != nil {
		for _, af := range partRec.Fields {
			pid := int(af.FieldID)
			if pid <= 0 && len(af.Aliases) > 0 {
				for _, alias := range af.Aliases {
					if id, ok := fieldIDByPartName[alias]; ok {
						pid = id

						break
					}
				}
			}
			if pid > 0 {
				if avroPartFieldIDByName == nil {
					avroPartFieldIDByName = make(map[string]int, len(partRec.Fields))
				}
				avroPartFieldIDByName[af.Name] = pid
			}
		}
	}
	if len(avroPartFieldIDByName) > 0 && len(spec.Fields) > 0 {
		partNameByFieldID = make(map[int]string, len(spec.Fields))
		for _, pf := range spec.Fields {
			partNameByFieldID[int(pf.FieldID)] = pf.Name
		}
	}

	dm := &decodedManifest{
		partitionSpecID: specID,
		headerSpec:      headerSpec,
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
				pid, found := avroPartFieldIDByName[k]
				if !found {
					pid, found = fieldIDByPartName[k]
				}
				if found {
					partByID[pid] = v
					if canonName, ok := partNameByFieldID[pid]; ok && canonName != "" {
						partByName[canonName] = v

						continue
					}
				}
				partByName[k] = v
			}
		}

		var eqIDs []int32
		if rawIDs, ok := df["equality_ids"].([]any); ok && len(rawIDs) > 0 {
			eqIDs = make([]int32, len(rawIDs))
			for i, id := range rawIDs {
				eqIDs[i] = int32(toInt64(id))
			}
		}

		recVal, hasRec := df["record_count"]
		offVal, hasOff := df["content_offset"]
		szVal, hasSz := df["content_size_in_bytes"]
		var entryFlags uint8
		if hasRec && recVal != nil {
			entryFlags |= manifestFlagHasRecordCount
		}
		if hasOff && offVal != nil {
			entryFlags |= manifestFlagHasContentOffset
		}
		if hasSz && szVal != nil {
			entryFlags |= manifestFlagHasContentSize
		}

		dm.entries = append(dm.entries, manifestDataEntry{
			content:            content,
			filePath:           canonicalIcebergURI(filePath, bucket),
			fileFormat:         strings.ToUpper(strings.TrimSpace(ff)),
			fileSizeInBytes:    toInt64(df["file_size_in_bytes"]),
			recordCount:        toInt64(recVal),
			sequenceNumber:     seqNum,
			partitionSpecID:    specID,
			partitionByID:      partByID,
			partitionByName:    partByName,
			valueCounts:        decodeIcebergIntLongMap(df["value_counts"]),
			nullValueCounts:    decodeIcebergIntLongMap(df["null_value_counts"]),
			nanValueCounts:     decodeIcebergIntLongMap(df["nan_value_counts"]),
			lowerBounds:        decodeIcebergIntBytesMap(df["lower_bounds"]),
			upperBounds:        decodeIcebergIntBytesMap(df["upper_bounds"]),
			equalityIDs:        eqIDs,
			referencedDataFile: refFile,
			contentOffset:      toInt64(offVal),
			contentSizeInBytes: toInt64(szVal),
			flags:              entryFlags,
		})
	}

	if metaCache != nil {
		metaCache.putManifest(canonURI, ml.PartitionSpecID, dm, int64(len(raw)))
	}

	return dm, hit, nil
}

func findAvroRecordField(rec *avroSchema, name string) *avroSchema {
	rec = unwrapAvroRecord(rec)
	if rec == nil {
		return nil
	}
	for i := range rec.Fields {
		if rec.Fields[i].Name == name {
			return unwrapAvroRecord(rec.Fields[i].Schema)
		}
	}

	return nil
}

func unwrapAvroRecord(s *avroSchema) *avroSchema {
	if s == nil {
		return nil
	}
	if s.Kind == avroRecord {
		return s
	}
	if s.Kind == avroUnion {
		for _, b := range s.Branches {
			if b != nil && b.Kind == avroRecord {
				return b
			}
		}
	}

	return nil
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
	if len(trimmed) >= 7 && strings.EqualFold(trimmed[:7], "file://") {
		return trimmed
	}
	if defaultBucket == "" && len(trimmed) > 0 && trimmed[0] == '/' {
		return "file://" + trimmed
	}

	return canonicalIcebergPath(trimmed, defaultBucket)
}
