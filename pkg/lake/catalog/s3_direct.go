package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// ParsedIcebergURI describes a parsed direct-S3, local-filesystem, or REST
// Catalog Iceberg URI (including optional @snapshot=<id> time-travel suffix).
type ParsedIcebergURI struct {
	Raw         string
	IsREST      bool
	IsLocal     bool
	Scheme      string // "http" or "https" for REST, "s3" or "file" for direct
	Host        string // host[:port] for REST
	Bucket      string // S3 bucket for direct S3
	Key         string // S3 key prefix or local filesystem path
	Namespace   []string
	Table       string
	SnapshotID  int64
	HasSnapshot bool
}

// ParseIcebergURI parses an Iceberg source URI of any supported form:
//   - iceberg://bucket/warehouse/db/table[@snapshot=<id>]
//   - iceberg:///abs/local/path[@snapshot=<id>]
//   - iceberg://file:///abs/local/path[@snapshot=<id>]
//   - iceberg:rest://host[:port]/ns1.ns2.table[@snapshot=<id>]
//   - iceberg:rest+http://host[:port]/ns.table[@snapshot=<id>]
//   - iceberg:rest+https://host[:port]/ns.table[@snapshot=<id>]
//   - s3://bucket/warehouse/db/table[@snapshot=<id>]
//   - file:///abs/local/path[@snapshot=<id>]
func ParseIcebergURI(raw string) (ParsedIcebergURI, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ParsedIcebergURI{}, errors.New("catalog: empty iceberg URI")
	}

	base, snapID, hasSnap, err := SplitSnapshotSuffix(trimmed)
	if err != nil {
		return ParsedIcebergURI{}, err
	}
	out := ParsedIcebergURI{
		Raw:         trimmed,
		SnapshotID:  snapID,
		HasSnapshot: hasSnap,
	}

	lower := strings.ToLower(base)
	switch {
	case strings.HasPrefix(lower, "iceberg:rest://"),
		strings.HasPrefix(lower, "iceberg:rest+http://"),
		strings.HasPrefix(lower, "iceberg:rest+https://"):
		out.IsREST = true
		var rest string
		switch {
		case strings.HasPrefix(lower, "iceberg:rest+http://"):
			out.Scheme = "http"
			rest = base[len("iceberg:rest+http://"):]
		case strings.HasPrefix(lower, "iceberg:rest+https://"):
			out.Scheme = "https"
			rest = base[len("iceberg:rest+https://"):]
		default:
			out.Scheme = "https"
			rest = base[len("iceberg:rest://"):]
		}
		slash := strings.IndexByte(rest, '/')
		if slash <= 0 || slash == len(rest)-1 {
			return ParsedIcebergURI{}, fmt.Errorf("catalog: invalid iceberg REST URI %q (want iceberg:rest://host[:port]/namespace.table)", raw)
		}
		out.Host = rest[:slash]
		identRaw := strings.Trim(rest[slash+1:], "/")
		parts := strings.Split(identRaw, ".")
		if len(parts) < 2 {
			return ParsedIcebergURI{}, fmt.Errorf("catalog: invalid iceberg REST table identifier %q (want namespace.table)", identRaw)
		}
		for _, p := range parts {
			if p == "" {
				return ParsedIcebergURI{}, fmt.Errorf("catalog: empty namespace/table segment in %q", raw)
			}
		}
		out.Namespace = parts[:len(parts)-1]
		out.Table = parts[len(parts)-1]

		return out, nil

	case strings.HasPrefix(lower, "iceberg://file://"):
		return parseLocalIcebergPath(out, base[len("iceberg://"):])

	case strings.HasPrefix(lower, "iceberg:///"):
		out.IsLocal = true
		out.Scheme = "file"
		out.Key = base[len("iceberg://"):]

		return out, nil

	case strings.HasPrefix(lower, "file://"):
		return parseLocalIcebergPath(out, base)

	case strings.HasPrefix(lower, "iceberg://"):
		rest := base[len("iceberg://"):]
		bucket, key, ok := strings.Cut(rest, "/")
		if !ok || bucket == "" {
			return ParsedIcebergURI{}, fmt.Errorf("catalog: invalid iceberg S3 URI %q", raw)
		}
		out.Scheme = "s3"
		out.Bucket = bucket
		out.Key = strings.TrimPrefix(key, "/")

		return out, nil

	case strings.HasPrefix(lower, "s3://"):
		rest := base[len("s3://"):]
		bucket, key, ok := strings.Cut(rest, "/")
		if !ok || bucket == "" {
			return ParsedIcebergURI{}, fmt.Errorf("catalog: invalid S3 URI %q", raw)
		}
		out.Scheme = "s3"
		out.Bucket = bucket
		out.Key = strings.TrimPrefix(key, "/")

		return out, nil

	default:
		return ParsedIcebergURI{}, fmt.Errorf("catalog: unsupported iceberg URI scheme in %q", raw)
	}
}

func parseLocalIcebergPath(out ParsedIcebergURI, fileURI string) (ParsedIcebergURI, error) {
	u, err := url.Parse(fileURI)
	if err != nil || u.Path == "" {
		return ParsedIcebergURI{}, fmt.Errorf("catalog: invalid local iceberg URI %q", out.Raw)
	}
	out.IsLocal = true
	out.Scheme = "file"
	out.Key = u.Path

	return out, nil
}

// SplitSnapshotSuffix splits an optional "@snapshot=<id>" suffix from raw.
func SplitSnapshotSuffix(raw string) (base string, snapshotID int64, hasSnapshot bool, err error) {
	idx := strings.LastIndex(raw, "@snapshot=")
	if idx < 0 {
		return raw, 0, false, nil
	}
	idStr := strings.TrimSpace(raw[idx+len("@snapshot="):])
	if idStr == "" {
		return "", 0, false, fmt.Errorf("catalog: empty @snapshot= value in %q", raw)
	}
	id, parseErr := strconv.ParseInt(idStr, 10, 64)
	if parseErr != nil || id <= 0 {
		return "", 0, false, fmt.Errorf("catalog: invalid @snapshot=%q in %q", idStr, raw)
	}

	return raw[:idx], id, true, nil
}

// DirectS3Catalog implements TableCatalog for catalog-less Iceberg tables stored
// directly on S3 (or any objstore.Store, including LocalFileStore).
//
// Resolution protocol:
//  1. If location ends with ".metadata.json", load it directly.
//  2. Otherwise fetch metadata/version-hint.text (1 GET) and load
//     metadata/v<N>.metadata.json (or metadata/<N>.metadata.json).
//  3. If version-hint.text returns 404/not found, ListObjectsV2 on metadata/
//     for *.metadata.json and select the highest integer version (falling back
//     to latest LastModified with deterministic lexicographic tie-break).
type DirectS3Catalog struct {
	Store     objstore.Store
	Bucket    string
	KeyPrefix string
	Cache     *MetadataCache
}

var _ TableCatalog = (*DirectS3Catalog)(nil)

// LoadTable resolves metadata.json and returns the requested TableSnapshot.
func (c *DirectS3Catalog) LoadTable(ctx context.Context, ident TableIdent, opts LoadOptions) (*TableSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c == nil || c.Store == nil {
		return nil, errors.New("catalog: DirectS3Catalog requires a non-nil objstore.Store")
	}

	tableURI := ident.Location
	if tableURI == "" {
		return nil, errors.New("catalog: DirectS3Catalog requires TableIdent.Location")
	}
	baseURI, uriSnapID, hasURISnap, err := SplitSnapshotSuffix(tableURI)
	if err != nil {
		return nil, err
	}
	snapshotID := opts.SnapshotID
	if snapshotID <= 0 && hasURISnap {
		snapshotID = uriSnapID
	}

	bucket, metaKey, err := c.resolveMetadataKey(ctx, baseURI)
	if err != nil {
		return nil, err
	}
	metaURI := canonicalIcebergLocation(metaKey, bucket, c.KeyPrefix)

	// Fast path: check parsed metadata LRU cache first (0 S3 GETs).
	if c.Cache != nil {
		if doc, ok := c.Cache.getTableMetadata(metaURI); ok {
			return buildTableSnapshot(doc, metaURI, snapshotID)
		}
	}

	raw, _, err := c.Cache.getImmutableObject(ctx, c.Store, metaURI, metaKey, opts.Budget, 0)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return nil, fmt.Errorf("%w: %q", ErrTableNotFound, metaURI)
		}

		return nil, fmt.Errorf("catalog: read iceberg metadata %q: %w", metaURI, err)
	}
	defer opts.Budget.Release(int64(len(raw)))

	var doc icebergTableMetadataFull
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("catalog: parse iceberg metadata %q: %w", metaURI, err)
	}
	if c.Cache != nil {
		c.Cache.putTableMetadata(metaURI, &doc, int64(len(raw)))
	}

	return buildTableSnapshot(&doc, metaURI, snapshotID)
}

func (c *DirectS3Catalog) resolveMetadataKey(ctx context.Context, tableURI string) (bucket, metaKey string, err error) {
	bucket, key, err := storeKeyFromURI(tableURI, c.Bucket, c.KeyPrefix)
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

	// 1. Check metadata/version-hint.text (1 GET).
	hintKey := metaDir + "version-hint.text"
	if hintBytes, _, herr := objstore.GetObject(ctx, c.Store, hintKey, objstore.GetOptions{
		Class: objstore.ClassMetadata,
	}); herr == nil {
		ver := strings.TrimSpace(string(hintBytes))
		if ver != "" {
			if strings.HasSuffix(strings.ToLower(ver), ".metadata.json") {
				if strings.Contains(ver, "/") {
					return bucket, strings.TrimPrefix(ver, "/"), nil
				}

				return bucket, metaDir + ver, nil
			}
			cand := metaDir + "v" + ver + ".metadata.json"
			if _, serr := c.Store.Head(ctx, cand); serr == nil {
				return bucket, cand, nil
			}
			cand2 := metaDir + ver + ".metadata.json"
			if _, serr := c.Store.Head(ctx, cand2); serr == nil {
				return bucket, cand2, nil
			}
		}
	}

	// 2. Fallback: ListObjectsV2 on metadata/ for *.metadata.json.
	// Pick highest integer version; if versions tie (including non-numeric
	// names), pick latest LastModified with deterministic lexicographic tie-break.
	var (
		bestKey     string
		bestVer     int64 = -1
		bestModTime time.Time
	)
	err = c.Store.List(ctx, metaDir, func(meta objstore.ObjectMeta) error {
		base := path.Base(meta.Key)
		if !strings.HasSuffix(base, ".metadata.json") {
			return nil
		}
		ver := parseMetadataVersion(base)
		better := bestKey == "" ||
			ver > bestVer ||
			(ver == bestVer && meta.LastModified.After(bestModTime)) ||
			(ver == bestVer && meta.LastModified.Equal(bestModTime) && meta.Key > bestKey)
		if better {
			bestVer = ver
			bestModTime = meta.LastModified
			bestKey = meta.Key
		}

		return nil
	})
	if err != nil {
		return "", "", fmt.Errorf("catalog: list iceberg metadata %q: %w", metaDir, err)
	}
	if bestKey == "" {
		return "", "", fmt.Errorf("%w: no metadata.json under %q", ErrTableNotFound, tableURI)
	}

	return bucket, bestKey, nil
}

func storeKeyFromURI(rawURI, defaultBucket, storeKeyPrefix string) (bucket, key string, err error) {
	trimmed := strings.TrimSpace(rawURI)
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "iceberg://file://") {
		trimmed = trimmed[len("iceberg://"):]
		lower = strings.ToLower(trimmed)
	} else if strings.HasPrefix(lower, "iceberg:///") {
		return "", trimmed[len("iceberg://"):], nil
	} else if strings.HasPrefix(lower, "iceberg://") {
		trimmed = "s3://" + trimmed[len("iceberg://"):]
		lower = strings.ToLower(trimmed)
	}
	if strings.HasPrefix(lower, "file://") {
		u, uerr := url.Parse(trimmed)
		if uerr != nil {
			return "", "", fmt.Errorf("catalog: invalid file URI %q: %w", rawURI, uerr)
		}
		key = u.Path
		if storeKeyPrefix != "" {
			pfx := filepath.ToSlash(storeKeyPrefix)
			if !strings.HasSuffix(pfx, "/") {
				pfx += "/"
			}
			key = strings.TrimPrefix(key, pfx)
		}

		return "", key, nil
	}

	return objectKeyFromURI(trimmed, defaultBucket, storeKeyPrefix)
}

func canonicalIcebergLocation(key, bucket, keyPrefix string) string {
	if bucket == "" && strings.HasPrefix(key, "/") {
		return "file://" + filepath.ToSlash(key)
	}
	fullKey := key
	if keyPrefix != "" {
		pfx := strings.TrimPrefix(strings.TrimSpace(keyPrefix), "/")
		if pfx != "" && !strings.HasSuffix(pfx, "/") {
			pfx += "/"
		}
		if !strings.HasPrefix(fullKey, pfx) {
			fullKey = pfx + strings.TrimPrefix(fullKey, "/")
		}
	}

	return canonicalIcebergPath(fullKey, bucket)
}

// LocalFileStore adapts a local filesystem root (or absolute paths when Root is
// empty) to objstore.Store so DirectS3Catalog, PlanScan, and Puffin/delete
// loaders work identically over local Iceberg fixtures and S3 buckets.
type LocalFileStore struct {
	Root string
}

var _ objstore.Store = (*LocalFileStore)(nil)

func (s *LocalFileStore) resolve(key string) string {
	if s.Root == "" {
		return filepath.FromSlash(key)
	}
	if filepath.IsAbs(key) {
		return filepath.Clean(key)
	}

	return filepath.Join(s.Root, filepath.FromSlash(key))
}

func (s *LocalFileStore) Head(_ context.Context, key string) (objstore.ObjectMeta, error) {
	p := s.resolve(key)
	st, err := os.Stat(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return objstore.ObjectMeta{}, objstore.ErrNotFound
		}

		return objstore.ObjectMeta{}, err
	}

	return localObjectMeta(key, st), nil
}

func localObjectMeta(key string, st os.FileInfo) objstore.ObjectMeta {
	return objstore.ObjectMeta{
		Key:          filepath.ToSlash(key),
		Size:         st.Size(),
		ETag:         fmt.Sprintf("local:%d:%d", st.ModTime().UnixNano(), st.Size()),
		LastModified: st.ModTime().UTC(),
	}
}

func (s *LocalFileStore) Get(_ context.Context, key string, opts objstore.GetOptions) ([]byte, objstore.ObjectMeta, error) {
	f, err := os.Open(s.resolve(key))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, objstore.ObjectMeta{}, objstore.ErrNotFound
		}
		return nil, objstore.ObjectMeta{}, err
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		return nil, objstore.ObjectMeta{}, err
	}
	meta := localObjectMeta(key, st)
	if opts.IfMatchETag != "" && objstore.NormalizeETag(opts.IfMatchETag) != meta.ETag {
		return nil, objstore.ObjectMeta{}, objstore.ErrPreconditionFailed
	}
	if opts.MaxBytes > 0 && meta.Size > opts.MaxBytes {
		return nil, objstore.ObjectMeta{}, objstore.ErrObjectTooLarge
	}
	raw := make([]byte, meta.Size)
	if _, err := io.ReadFull(f, raw); err != nil {
		return nil, objstore.ObjectMeta{}, err
	}
	return raw, meta, nil
}

func (s *LocalFileStore) GetRange(_ context.Context, key string, r objstore.ByteRange, dst []byte, _ objstore.GetOptions) (int, error) {
	p := s.resolve(key)
	f, err := os.Open(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, objstore.ErrNotFound
		}

		return 0, err
	}
	defer func() { _ = f.Close() }()

	if r.Length < 0 {
		st, err := f.Stat()
		if err != nil {
			return 0, err
		}
		rem := st.Size() - r.Offset
		if rem <= 0 {
			return 0, nil
		}
		if int64(len(dst)) < rem {
			rem = int64(len(dst))
		}
		n, err := f.ReadAt(dst[:rem], r.Offset)
		if errors.Is(err, io.EOF) {
			return n, nil
		}

		return n, err
	}
	want := min(int(r.Length), len(dst))
	n, err := f.ReadAt(dst[:want], r.Offset)
	if errors.Is(err, io.EOF) {
		return n, nil
	}

	return n, err
}

func (s *LocalFileStore) GetRangesCoalesced(ctx context.Context, key string, ranges []objstore.ByteRange, opts objstore.GetOptions, onRange func(idx int, data []byte) error) error {
	for i, r := range ranges {
		buf := make([]byte, r.Length)
		n, err := s.GetRange(ctx, key, r, buf, opts)
		if err != nil {
			return err
		}
		if err := onRange(i, buf[:n]); err != nil {
			return err
		}
	}

	return nil
}

func (s *LocalFileStore) List(ctx context.Context, prefix string, fn func(objstore.ObjectMeta) error) error {
	dir := s.resolve(prefix)
	st, err := os.Stat(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}

		return err
	}
	if !st.IsDir() {
		return fn(objstore.ObjectMeta{
			Key:          filepath.ToSlash(prefix),
			Size:         st.Size(),
			ETag:         fmt.Sprintf("local:%d:%d", st.ModTime().UnixNano(), st.Size()),
			LastModified: st.ModTime().UTC(),
		})
	}

	return filepath.WalkDir(dir, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		key := filepath.ToSlash(p)
		if s.Root != "" {
			if rel, rerr := filepath.Rel(s.Root, p); rerr == nil {
				key = filepath.ToSlash(rel)
			}
		}

		return fn(objstore.ObjectMeta{
			Key:          key,
			Size:         info.Size(),
			ETag:         fmt.Sprintf("local:%d:%d", info.ModTime().UnixNano(), info.Size()),
			LastModified: info.ModTime().UTC(),
		})
	})
}

func (s *LocalFileStore) Put(context.Context, string, io.Reader, objstore.PutOptions) (objstore.ObjectMeta, error) {
	return objstore.ObjectMeta{}, errors.New("catalog: LocalFileStore is read-only")
}

func (s *LocalFileStore) PutIfNoneMatch(context.Context, string, io.Reader, objstore.PutOptions) (objstore.ObjectMeta, error) {
	return objstore.ObjectMeta{}, errors.New("catalog: LocalFileStore is read-only")
}

func (s *LocalFileStore) PutIfMatch(context.Context, string, string, io.Reader, objstore.PutOptions) (objstore.ObjectMeta, error) {
	return objstore.ObjectMeta{}, errors.New("catalog: LocalFileStore is read-only")
}

func (s *LocalFileStore) Delete(context.Context, string) error {
	return errors.New("catalog: LocalFileStore is read-only")
}

func (s *LocalFileStore) Close() error { return nil }
