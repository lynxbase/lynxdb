package catalog

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/RoaringBitmap/roaring/v2/roaring64"

	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// IcebergCatalog resolves Apache Iceberg v2/v3 tables stored in objstore.Store:
// table metadata JSON, schema FieldID evolution across renames, Avro manifest
// lists and manifests, positional delete files, Puffin deletion-vector-v1
// Roaring64 bitmaps, and equality delete files with Iceberg sequence-number rules.
type IcebergCatalog struct {
	Store     objstore.Store
	Bucket    string
	KeyPrefix string
}

var _ Catalog = (*IcebergCatalog)(nil)

// Iceberg table metadata JSON structures (v2 and v3 spec).
type icebergTableMetadata struct {
	FormatVersion     int                    `json:"format-version"`
	TableUUID         string                 `json:"table-uuid"`
	Location          string                 `json:"location"`
	CurrentSchemaID   int32                  `json:"current-schema-id"`
	Schemas           []icebergSchema        `json:"schemas"`
	CurrentSnapshotID int64                  `json:"current-snapshot-id"`
	Snapshots         []icebergSnapshot      `json:"snapshots"`
	Statistics        []icebergStatsFile     `json:"statistics"`
	PartitionStats    []icebergStatsFile     `json:"partition-statistics"`
	DefaultSpecID     int32                  `json:"default-spec-id"`
	PartitionSpecs    []icebergPartitionSpec `json:"partition-specs"`
}

type icebergSchema struct {
	SchemaID int32          `json:"schema-id"`
	Type     string         `json:"type"`
	Fields   []icebergField `json:"fields"`
}

type icebergField struct {
	ID       int32           `json:"id"`
	Name     string          `json:"name"`
	Required bool            `json:"required"`
	Type     json.RawMessage `json:"type"`
}

type icebergStructType struct {
	Type   string         `json:"type"`
	Fields []icebergField `json:"fields"`
}

type icebergSnapshot struct {
	SnapshotID     int64             `json:"snapshot-id"`
	SequenceNumber int64             `json:"sequence-number"`
	SchemaID       *int32            `json:"schema-id"`
	ManifestList   string            `json:"manifest-list"`
	Summary        map[string]string `json:"summary"`
}

type icebergStatsFile struct {
	SnapshotID      int64             `json:"snapshot-id"`
	StatisticsPath  string            `json:"statistics-path"`
	FileSizeInBytes int64             `json:"file-size-in-bytes"`
	BlobMetadata    []icebergBlobMeta `json:"blob-metadata"`
}

type icebergBlobMeta struct {
	Type           string            `json:"type"`
	SnapshotID     int64             `json:"snapshot-id"`
	SequenceNumber int64             `json:"sequence-number"`
	Fields         []int32           `json:"fields"`
	Properties     map[string]string `json:"properties"`
}

type icebergPartitionSpec struct {
	SpecID int32                      `json:"spec-id"`
	Fields []icebergPartitionFieldRaw `json:"fields"`
}

const (
	icebergManifestContentData   = 0
	icebergManifestContentDelete = 1

	icebergEntryStatusDeleted = 2

	icebergFileContentData       = 0
	icebergFileContentPosDeletes = 1
	icebergFileContentEqDeletes  = 2
)

type manifestListEntry struct {
	PartitionSpecID int32
	ManifestPath    string
	Content         int32
	SequenceNumber  int64
}

type rawDataFile struct {
	partitionScope  map[string]any
	partitionSpecID int32
	filePath        string
	fileSizeInBytes int64
	sequenceNumber  int64
	partition       map[string]any
}

type rawDeleteFile struct {
	partitionSpecID    int32
	partition          map[string]any
	filePath           string
	fileFormat         string
	content            int32
	sequenceNumber     int64
	equalityIDs        []int32
	referencedDataFile string
	contentOffset      int64
	contentSizeInBytes int64
}

func (c *IcebergCatalog) looksLikeIceberg(ctx context.Context, tableURI string) (bool, error) {
	if strings.HasSuffix(strings.ToLower(strings.TrimSpace(tableURI)), ".metadata.json") {
		return true, nil
	}
	_, keyPrefix, err := objectKeyFromURI(tableURI, c.Bucket, c.KeyPrefix)
	if err != nil {
		return false, err
	}
	if keyPrefix != "" && !strings.HasSuffix(keyPrefix, "/") {
		keyPrefix += "/"
	}
	metaPrefix := keyPrefix + "metadata/"
	found := false
	err = c.Store.List(ctx, metaPrefix, func(meta objstore.ObjectMeta) error {
		base := path.Base(meta.Key)
		if base == "version-hint.text" || strings.HasSuffix(base, ".metadata.json") {
			found = true

			return errStopList
		}

		return nil
	})
	if err != nil && !errors.Is(err, errStopList) {
		return false, err
	}

	return found, nil
}

var errStopList = errors.New("catalog: stop list")

// ListFiles resolves an Apache Iceberg v2/v3 table snapshot into immutable
// LakeFile entries with FieldID schema evolution maps and attached deletes.
func (c *IcebergCatalog) ListFiles(ctx context.Context, tableURI string, snapshotID int64) ([]LakeFile, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c == nil || c.Store == nil {
		return nil, fmt.Errorf("catalog: iceberg catalog requires a non-nil objstore.Store")
	}

	bucket, metaKey, err := c.resolveMetadataKey(ctx, tableURI)
	if err != nil {
		return nil, err
	}
	metaBytes, _, err := objstore.GetObject(ctx, c.Store, metaKey, objstore.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("catalog: read iceberg metadata %q: %w", metaKey, err)
	}
	var tbl icebergTableMetadata
	if err := json.Unmarshal(metaBytes, &tbl); err != nil {
		return nil, fmt.Errorf("catalog: parse iceberg metadata %q: %w", metaKey, err)
	}

	snap, err := selectIcebergSnapshot(&tbl, snapshotID)
	if err != nil {
		return nil, err
	}
	if snap == nil {
		// Empty Iceberg table with no snapshots yet.
		return nil, nil
	}

	schemaID := tbl.CurrentSchemaID
	if snap.SchemaID != nil {
		schemaID = *snap.SchemaID
	}
	fieldIDByName := buildFieldIDMap(&tbl, schemaID)

	manifests, err := c.readManifestList(ctx, snap.ManifestList, bucket)
	if err != nil {
		return nil, err
	}

	specFields := make(map[int32]equalityPartitionSpec, len(tbl.PartitionSpecs))
	for _, spec := range tbl.PartitionSpecs {
		if spec.Fields != nil {
			specFields[spec.SpecID] = equalitySpecFromFields(spec.Fields)
		}
	}

	var dataFiles []rawDataFile
	var deleteFiles []rawDeleteFile

	for _, ml := range manifests {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		_, mKey, err := objectKeyFromURI(ml.ManifestPath, bucket, c.KeyPrefix)
		if err != nil {
			return nil, err
		}
		mBytes, _, err := objstore.GetObject(ctx, c.Store, mKey, objstore.GetOptions{})
		if err != nil {
			return nil, fmt.Errorf("catalog: read manifest %q: %w", ml.ManifestPath, err)
		}
		var manifestSchema *avroSchema
		_, entries, err := decodeAvroOCFWithSchema(mBytes, &manifestSchema)
		if err != nil {
			return nil, fmt.Errorf("catalog: decode manifest %q: %w", ml.ManifestPath, err)
		}
		avroFields := manifestPartitionFields(manifestSchema)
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
			if ml.Content == icebergManifestContentData && content == icebergFileContentData {
				var partVals map[string]any
				if pm, ok := df["partition"].(map[string]any); ok && len(pm) > 0 {
					partVals = make(map[string]any, len(pm))
					for k, v := range pm {
						partVals[k] = v
					}
				}
				dataFiles = append(dataFiles, rawDataFile{
					partitionSpecID: ml.PartitionSpecID,
					partitionScope:  specFields[ml.PartitionSpecID].resolveTuple(partVals, avroFields),
					filePath:        canonicalIcebergPath(filePath, bucket),
					fileSizeInBytes: toInt64(df["file_size_in_bytes"]),
					sequenceNumber:  seqNum,
					partition:       partVals,
				})

				continue
			}

			// Delete file (positional delete Parquet, Puffin DV, or equality delete Parquet).
			ff, _ := df["file_format"].(string)
			refFile, _ := df["referenced_data_file"].(string)
			if refFile != "" {
				refFile = canonicalIcebergPath(refFile, bucket)
			}
			var eqIDs []int32
			if rawIDs, ok := df["equality_ids"].([]any); ok && len(rawIDs) > 0 {
				eqIDs = make([]int32, len(rawIDs))
				for i, id := range rawIDs {
					eqIDs[i] = int32(toInt64(id))
				}
			}
			partVals, _ := df["partition"].(map[string]any)
			deleteFiles = append(deleteFiles, rawDeleteFile{
				partitionSpecID:    ml.PartitionSpecID,
				partition:          specFields[ml.PartitionSpecID].resolveTuple(partVals, avroFields),
				filePath:           canonicalIcebergPath(filePath, bucket),
				fileFormat:         strings.ToUpper(strings.TrimSpace(ff)),
				content:            content,
				sequenceNumber:     seqNum,
				equalityIDs:        eqIDs,
				referencedDataFile: refFile,
				contentOffset:      toInt64(df["content_offset"]),
				contentSizeInBytes: toInt64(df["content_size_in_bytes"]),
			})
		}
	}

	// Build LakeFile entries and resolve exact object ETags/sizes via Head when needed.
	files := make([]LakeFile, len(dataFiles))
	for i, df := range dataFiles {
		size := df.fileSizeInBytes
		var etag string
		_, objKey, err := objectKeyFromURI(df.filePath, bucket, c.KeyPrefix)
		if err == nil && objKey != "" {
			if meta, herr := c.Store.Head(ctx, objKey); herr == nil {
				if size <= 0 {
					size = meta.Size
				}
				etag = objstore.NormalizeETag(meta.ETag)
			}
		}
		files[i] = LakeFile{
			URI:             df.filePath,
			Size:            size,
			ETag:            etag,
			PartitionValues: df.partition,
			FieldIDByName:   fieldIDByName,
			SequenceNumber:  df.sequenceNumber,
		}
	}

	// Attach positional deletes, Puffin deletion-vector-v1 bitmaps, and equality deletes.
	if err := c.attachDeletes(ctx, bucket, files, dataFiles, deleteFiles, specFields, tbl.Statistics, snap.SnapshotID); err != nil {
		return nil, err
	}

	slices.SortFunc(files, func(a, b LakeFile) int {
		return cmp.Compare(a.URI, b.URI)
	})

	return files, nil
}

// A hint contains a version or a metadata path. Missing or oversized
// hints fall back to listing the metadata directory.
func readVersionHint(ctx context.Context, store objstore.Store, metaDir string) string {
	raw, _, err := objstore.GetObject(ctx, store, metaDir+"version-hint.text", objstore.GetOptions{
		Class:    objstore.ClassMetadata,
		MaxBytes: 4 << 10,
	})
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(raw))
}

func (c *IcebergCatalog) resolveMetadataKey(ctx context.Context, tableURI string) (bucket, metaKey string, err error) {
	bucket, key, err := objectKeyFromURI(tableURI, c.Bucket, c.KeyPrefix)
	if err != nil {
		return "", "", err
	}
	if strings.HasSuffix(strings.ToLower(key), ".metadata.json") {
		return bucket, key, nil
	}
	if key != "" && !strings.HasSuffix(key, "/") {
		key += "/"
	}
	metaDir := key + "metadata/"

	if ver := readVersionHint(ctx, c.Store, metaDir); ver != "" {
		cand := metaDir + "v" + ver + ".metadata.json"
		if _, serr := c.Store.Head(ctx, cand); serr == nil {
			return bucket, cand, nil
		}
		cand2 := metaDir + ver + ".metadata.json"
		if _, serr := c.Store.Head(ctx, cand2); serr == nil {
			return bucket, cand2, nil
		}
	}

	// Scan metadata/ for the highest version *.metadata.json.
	var bestKey string
	bestVer := int64(-1)
	err = c.Store.List(ctx, metaDir, func(meta objstore.ObjectMeta) error {
		base := path.Base(meta.Key)
		if !strings.HasSuffix(base, ".metadata.json") {
			return nil
		}
		ver := parseMetadataVersion(base)
		if bestKey == "" || ver > bestVer || (ver == bestVer && meta.Key > bestKey) {
			bestVer = ver
			bestKey = meta.Key
		}

		return nil
	})
	if err != nil {
		return "", "", fmt.Errorf("catalog: list iceberg metadata %q: %w", metaDir, err)
	}
	if bestKey == "" {
		return "", "", fmt.Errorf("catalog: no iceberg metadata.json found under %q", tableURI)
	}

	return bucket, bestKey, nil
}

func parseMetadataVersion(base string) int64 {
	// Handles "v12.metadata.json" and "00012-<uuid>.metadata.json".
	trimmed := strings.TrimSuffix(base, ".metadata.json")
	trimmed = strings.TrimPrefix(trimmed, "v")
	if dash := strings.IndexByte(trimmed, '-'); dash > 0 {
		trimmed = trimmed[:dash]
	}
	v, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil {
		return -1
	}

	return v
}

func selectIcebergSnapshot(tbl *icebergTableMetadata, snapshotID int64) (*icebergSnapshot, error) {
	if len(tbl.Snapshots) == 0 {
		if snapshotID > 0 {
			return nil, fmt.Errorf("catalog: iceberg snapshot %d not found (table has no snapshots)", snapshotID)
		}

		return nil, nil
	}
	target := snapshotID
	if target <= 0 {
		target = tbl.CurrentSnapshotID
	}
	for i := range tbl.Snapshots {
		if tbl.Snapshots[i].SnapshotID == target {
			return &tbl.Snapshots[i], nil
		}
	}
	if snapshotID <= 0 {
		return &tbl.Snapshots[len(tbl.Snapshots)-1], nil
	}

	return nil, fmt.Errorf("catalog: iceberg snapshot %d not found", snapshotID)
}

func buildFieldIDMap(tbl *icebergTableMetadata, schemaID int32) map[string]int32 {
	var chosen *icebergSchema
	for i := range tbl.Schemas {
		if tbl.Schemas[i].SchemaID == schemaID {
			chosen = &tbl.Schemas[i]

			break
		}
	}
	if chosen == nil && len(tbl.Schemas) > 0 {
		chosen = &tbl.Schemas[len(tbl.Schemas)-1]
	}
	if chosen == nil {
		return nil
	}
	out := make(map[string]int32, len(chosen.Fields))
	var walk func(prefix string, fields []icebergField)
	walk = func(prefix string, fields []icebergField) {
		for _, f := range fields {
			name := f.Name
			if prefix != "" {
				name = prefix + "." + f.Name
			}
			if f.ID > 0 {
				out[name] = f.ID
			}
			if len(f.Type) > 0 && f.Type[0] == '{' {
				var st icebergStructType
				if err := json.Unmarshal(f.Type, &st); err == nil && st.Type == "struct" {
					walk(name, st.Fields)
				}
			}
		}
	}
	walk("", chosen.Fields)

	return out
}

func (c *IcebergCatalog) readManifestList(ctx context.Context, manifestListURI, bucket string) ([]manifestListEntry, error) {
	if manifestListURI == "" {
		return nil, nil
	}
	_, key, err := objectKeyFromURI(manifestListURI, bucket, c.KeyPrefix)
	if err != nil {
		return nil, err
	}
	data, _, err := objstore.GetObject(ctx, c.Store, key, objstore.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("catalog: read manifest list %q: %w", manifestListURI, err)
	}
	_, recs, err := decodeAvroOCF(data)
	if err != nil {
		return nil, fmt.Errorf("catalog: decode manifest list %q: %w", manifestListURI, err)
	}
	out := make([]manifestListEntry, 0, len(recs))
	for _, r := range recs {
		mp, _ := r["manifest_path"].(string)
		if mp == "" {
			continue
		}
		out = append(out, manifestListEntry{
			ManifestPath:    canonicalIcebergPath(mp, bucket),
			PartitionSpecID: manifestPartitionSpecID(r),
			Content:         int32(toInt64(r["content"])),
			SequenceNumber:  toInt64(r["sequence_number"]),
		})
	}

	return out, nil
}

func canonicalIcebergPath(raw, defaultBucket string) string {
	raw = strings.TrimSpace(raw)
	if strings.Contains(raw, "://") {
		return indexer.CanonicalURI(raw)
	}
	if defaultBucket != "" {
		return indexer.CanonicalS3URI(defaultBucket, raw)
	}

	return indexer.CanonicalURI(raw)
}

// mergeDeleteBitmap merges src into *dst, allocating *dst lazily.
func mergeDeleteBitmap(dst **roaring64.Bitmap, src *roaring64.Bitmap) {
	if src == nil || src.GetCardinality() == 0 {
		return
	}
	if *dst == nil {
		*dst = roaring64.New()
	}
	(*dst).Or(src)
}
