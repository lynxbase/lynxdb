package catalog

import (
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// IcebergCatalog resolves Apache Iceberg v2/v3 tables stored in objstore.Store:
// table metadata JSON, schema FieldID evolution across renames, Avro manifest
// lists and manifests, positional delete files, Puffin deletion-vector-v1
// Roaring64 bitmaps, and equality delete files with Iceberg sequence-number
// and partition-scoping rules.
type IcebergCatalog struct {
	Store     objstore.Store
	Bucket    string
	KeyPrefix string
}

var _ Catalog = (*IcebergCatalog)(nil)

const (
	icebergManifestContentData   = 0
	icebergManifestContentDelete = 1

	icebergEntryStatusDeleted = 2

	icebergFileContentData       = 0
	icebergFileContentPosDeletes = 1
	icebergFileContentEqDeletes  = 2
)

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
	metaURI := canonicalIcebergLocation(metaKey, bucket, c.KeyPrefix)
	snap, err := ParseTableMetadata(metaBytes, metaURI, snapshotID)
	if err != nil {
		return nil, err
	}
	if snap == nil || snap.ManifestListPath == "" {
		// Empty Iceberg table with no snapshots yet.
		return nil, nil
	}

	metaCache := NewMetadataCache(DefaultIcebergMetaCacheBytes, nil, nil)
	tasks, _, err := PlanScan(ctx, snap, c.Store, bucket, c.KeyPrefix, metaCache, LoadOptions{})
	if err != nil {
		return nil, err
	}
	if len(tasks) == 0 {
		return nil, nil
	}

	posDeletes, err := LoadPositionDeletes(ctx, c.Store, bucket, c.KeyPrefix, metaCache, tasks, nil)
	if err != nil {
		return nil, err
	}
	eqSetsByFile, err := loadEqualityDeleteSets(ctx, c.Store, bucket, c.KeyPrefix, metaCache, tasks)
	if err != nil {
		return nil, err
	}

	var fieldIDByName map[string]int32
	if snap.Schema != nil {
		fieldIDByName = snap.Schema.FieldIDByName()
	}

	files := make([]LakeFile, len(tasks))
	for i, t := range tasks {
		size := t.FileSizeBytes
		var etag string
		_, objKey, kerr := storeKeyFromURI(t.DataFilePath, bucket, c.KeyPrefix)
		if kerr == nil && objKey != "" {
			if meta, herr := c.Store.Head(ctx, objKey); herr == nil {
				if size <= 0 {
					size = meta.Size
				}
				etag = objstore.NormalizeETag(meta.ETag)
			}
		}

		eqSets := eqSetsByFile[t.DataFilePath]
		var eqCols []int32
		for _, set := range eqSets {
			for _, fid := range set.FieldIDs {
				if !slices.Contains(eqCols, fid) {
					eqCols = append(eqCols, fid)
				}
			}
		}

		files[i] = LakeFile{
			URI:                t.DataFilePath,
			Size:               size,
			ETag:               etag,
			PartitionValues:    t.PartitionByName,
			FieldIDByName:      fieldIDByName,
			PositionalDeletes:  posDeletes[t.DataFilePath],
			HasEqualityDeletes: len(eqSets) > 0,
			EqualityDeleteCols: eqCols,
			EqualityDeleteSets: eqSets,
			SequenceNumber:     t.SequenceNumber,
		}
	}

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
