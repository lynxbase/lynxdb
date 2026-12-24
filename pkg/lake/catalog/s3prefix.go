package catalog

import (
	"cmp"
	"context"
	"fmt"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// S3PrefixCatalog discovers immutable Parquet files under a raw S3 or Hive-style
// partitioned prefix using objstore.Store.List.
type S3PrefixCatalog struct {
	Store     objstore.Store
	Bucket    string
	KeyPrefix string // optional prefix already baked into Store
}

var _ Catalog = (*S3PrefixCatalog)(nil)

// ListFiles lists all non-hidden, non-empty .parquet files under tableURI,
// parsing Hive-style key=value directory segments into PartitionValues.
func (c *S3PrefixCatalog) ListFiles(ctx context.Context, tableURI string, _ int64) ([]LakeFile, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c == nil || c.Store == nil {
		return nil, fmt.Errorf("catalog: s3 prefix catalog requires a non-nil objstore.Store")
	}

	bucket, keyPrefix, err := objectKeyFromURI(tableURI, c.Bucket, c.KeyPrefix)
	if err != nil {
		return nil, err
	}
	if keyPrefix != "" && !strings.HasSuffix(keyPrefix, "/") && !strings.HasSuffix(strings.ToLower(keyPrefix), ".parquet") {
		keyPrefix += "/"
	}

	var files []LakeFile
	err = c.Store.List(ctx, keyPrefix, func(meta objstore.ObjectMeta) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !isDataParquetKey(meta.Key, meta.Size) {
			return nil
		}
		fullKey := meta.Key
		if c.KeyPrefix != "" {
			pfx := strings.TrimPrefix(strings.TrimSpace(c.KeyPrefix), "/")
			if pfx != "" && !strings.HasSuffix(pfx, "/") {
				pfx += "/"
			}
			fullKey = pfx + strings.TrimPrefix(meta.Key, "/")
		}
		uri := indexer.CanonicalURI(fullKey)
		if bucket != "" {
			uri = indexer.CanonicalS3URI(bucket, fullKey)
		}

		rel := strings.TrimPrefix(meta.Key, keyPrefix)
		parts := parseHivePartitions(rel)

		files = append(files, LakeFile{
			URI:             uri,
			Size:            meta.Size,
			ETag:            objstore.NormalizeETag(meta.ETag),
			PartitionValues: parts,
		})

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("catalog: list %q: %w", tableURI, err)
	}

	slices.SortFunc(files, func(a, b LakeFile) int {
		return cmp.Compare(a.URI, b.URI)
	})

	return files, nil
}

func isDataParquetKey(key string, size int64) bool {
	if size <= 0 {
		return false
	}
	base := path.Base(key)
	if base == "" || base == "." || base == "/" || strings.HasPrefix(base, "_") || strings.HasPrefix(base, ".") {
		return false
	}

	return strings.HasSuffix(strings.ToLower(base), ".parquet")
}

// parseHivePartitions extracts Hive-style "col=val/" directory segments from a
// table-relative key path.
func parseHivePartitions(relPath string) map[string]any {
	dir := path.Dir(relPath)
	if dir == "." || dir == "/" || dir == "" {
		return nil
	}
	var out map[string]any
	for seg := range strings.SplitSeq(dir, "/") {
		k, v, ok := strings.Cut(seg, "=")
		if !ok || k == "" {
			continue
		}
		if unesc, err := url.PathUnescape(v); err == nil {
			v = unesc
		}
		if out == nil {
			out = make(map[string]any, 4)
		}
		if v == "__HIVE_DEFAULT_PARTITION__" || v == "" {
			out[k] = nil

			continue
		}
		out[k] = parseHivePartitionValue(v)
	}

	return out
}

func parseHivePartitionValue(raw string) any {
	// Keep ISO dates/strings with leading zeros as strings; only coerce exact
	// canonical integers/booleans when unambiguous.
	if raw == "true" {
		return true
	}
	if raw == "false" {
		return false
	}
	if len(raw) > 0 && (raw[0] != '0' || len(raw) == 1) {
		if iv, err := strconv.ParseInt(raw, 10, 64); err == nil {
			return iv
		}
	}

	return raw
}
