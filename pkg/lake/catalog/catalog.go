// Package catalog defines open-core table discovery, Apache Iceberg v2/v3
// metadata/manifest resolution, FieldID schema evolution, and positional,
// Puffin deletion-vector-v1, and equality delete attachment for external
// Parquet lakes.
package catalog

import (
	"context"
	"fmt"
	"strings"

	"github.com/RoaringBitmap/roaring/v2/roaring64"

	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// EqualityValue holds one typed key value from an Apache Iceberg equality delete row.
type EqualityValue struct {
	IsNull bool
	Int    int64
	Float  float64
	Bool   bool
	String string
	Kind   EqualityValueKind
}

// EqualityValueKind identifies the logical comparison type of an EqualityValue.
type EqualityValueKind uint8

const (
	EqKindNull EqualityValueKind = iota
	EqKindBool
	EqKindInt
	EqKindFloat
	EqKindString
)

// EqualityDeleteSet groups equality delete tuples sharing the same set of
// Iceberg equality FieldIDs and delete sequence number.
type EqualityDeleteSet struct {
	SequenceNumber int64
	FieldIDs       []int32
	Rows           [][]EqualityValue // each inner slice has len == len(FieldIDs)
}

// LakeFile describes one immutable Parquet data file resolved from an S3
// prefix or Apache Iceberg snapshot, along with its schema evolution map and
// active delete metadata.
type LakeFile struct {
	RecordCount        int64 // Iceberg manifest row count; zero may mean unavailable
	URI                string
	Size               int64
	ETag               string
	PartitionValues    map[string]any
	FieldIDByName      map[string]int32    // Iceberg schema evolution remap
	PositionalDeletes  *roaring64.Bitmap   // nil when no positional deletes or Puffin DV apply
	HasEqualityDeletes bool                // forces Tier 0 off and adds equality-delete key cols to Stage 1
	EqualityDeleteCols []int32             // Iceberg FieldIDs required for equality-delete verification
	EqualityDeleteSets []EqualityDeleteSet // parsed active equality delete tuples for Tier 1/2 enforcement
	SequenceNumber     int64               // Iceberg data file sequence number
}

// Catalog enumerates immutable Parquet files belonging to a lake table or prefix.
// OSS implementations: S3PrefixCatalog, IcebergCatalog, AutoCatalog.
// Enterprise implementations: Iceberg REST Catalog, AWS Glue Data Catalog, Unity Catalog.
type Catalog interface {
	ListFiles(ctx context.Context, tableURI string, snapshotID int64) ([]LakeFile, error)
}

// ResolveSnapshot resolves the immutable LakeFile list for tableURI at
// snapshotID (0 selects the current snapshot for Iceberg tables or all files
// for raw S3 prefixes).
func ResolveSnapshot(ctx context.Context, cat Catalog, tableURI string, snapshotID int64) ([]LakeFile, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cat == nil {
		return nil, fmt.Errorf("catalog: nil catalog")
	}

	return cat.ListFiles(ctx, tableURI, snapshotID)
}

// AutoCatalog detects whether tableURI points to an Apache Iceberg table
// (direct .metadata.json, metadata/version-hint.text, or metadata/*.metadata.json)
// and dispatches to IcebergCatalog, otherwise falling back to S3PrefixCatalog.
type AutoCatalog struct {
	Store     objstore.Store
	Bucket    string
	KeyPrefix string // optional store-relative prefix when Store is scoped to a sub-prefix
}

var _ Catalog = (*AutoCatalog)(nil)

// ListFiles auto-detects Iceberg vs raw S3 prefix and returns the resolved files.
func (c *AutoCatalog) ListFiles(ctx context.Context, tableURI string, snapshotID int64) ([]LakeFile, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c == nil || c.Store == nil {
		return nil, fmt.Errorf("catalog: auto catalog requires a non-nil objstore.Store")
	}

	ic := &IcebergCatalog{
		Store:     c.Store,
		Bucket:    c.Bucket,
		KeyPrefix: c.KeyPrefix,
	}
	if ok, err := ic.looksLikeIceberg(ctx, tableURI); err != nil {
		return nil, err
	} else if ok || snapshotID > 0 {
		return ic.ListFiles(ctx, tableURI, snapshotID)
	}

	s3c := &S3PrefixCatalog{
		Store:     c.Store,
		Bucket:    c.Bucket,
		KeyPrefix: c.KeyPrefix,
	}

	return s3c.ListFiles(ctx, tableURI, 0)
}

// objectKeyFromURI resolves a canonical s3://bucket/key URI (or relative key)
// to a Store-relative object key, stripping optional storeKeyPrefix.
func objectKeyFromURI(rawURI, defaultBucket, storeKeyPrefix string) (bucket, key string, err error) {
	rawURI = strings.TrimSpace(rawURI)
	if rawURI == "" {
		return defaultBucket, "", nil
	}
	if strings.Contains(rawURI, "://") {
		canon := indexer.CanonicalURI(rawURI)
		if !strings.HasPrefix(canon, "s3://") {
			return "", "", fmt.Errorf("catalog: unsupported URI scheme in %q", rawURI)
		}
		rest := canon[len("s3://"):]
		slash := strings.IndexByte(rest, '/')
		if slash < 0 {
			bucket = rest
			key = ""
		} else {
			bucket = rest[:slash]
			key = rest[slash+1:]
		}
	} else {
		bucket = defaultBucket
		key = strings.TrimPrefix(indexer.CanonicalURI(rawURI), "/")
	}

	if storeKeyPrefix != "" {
		pfx := strings.TrimPrefix(strings.TrimSpace(storeKeyPrefix), "/")
		if pfx != "" && !strings.HasSuffix(pfx, "/") {
			pfx += "/"
		}
		key = strings.TrimPrefix(key, pfx)
	}

	return bucket, key, nil
}
