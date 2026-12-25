package parquetscan

import (
	"bytes"
	"container/list"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/blevesearch/mmap-go"
	"github.com/lynxbase/parquet-go/encoding/thrift"
	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
)

const (
	// DefaultFooterTailBytes is the speculative tail GET size (128 KiB) used to
	// fetch a Parquet Thrift footer + 8-byte trailer in a single S3 request.
	DefaultFooterTailBytes int64 = 128 << 10

	// DefaultMetadataCacheBytes bounds the parsed FileMetaData / page-index LRU.
	DefaultMetadataCacheBytes int64 = 64 << 20

	// parquetMagicLen is len("PAR1").
	parquetMagicLen = 4
	// parquetTrailerLen is 4-byte uint32 footer length + 4-byte "PAR1".
	parquetTrailerLen = 8
)

var parquetMagic = [4]byte{'P', 'A', 'R', '1'}

// ScanMetrics records per-query pruning, late-materialization, and cache
// statistics when attached to a context via WithMetrics.
type ScanMetrics struct {
	FilesTotal               atomic.Int64
	FilesPrunedHive          atomic.Int64
	RowGroupsTotal           atomic.Int64
	RowGroupsPrunedStats     atomic.Int64
	RowGroupsPrunedBloom     atomic.Int64
	RowGroupsPrunedPageIndex atomic.Int64
	RowGroupsPrunedDict      atomic.Int64
	Stage1DataBytes          atomic.Int64
	Stage2DataBytes          atomic.Int64
	Stage2SkippedBatches     atomic.Int64
	PagesDecoded             atomic.Int64
	PagesSkipped             atomic.Int64
	FooterCacheHits          atomic.Int64
	FooterCacheMisses        atomic.Int64
}

type metricsCtxKey struct{}

// WithMetrics attaches m to ctx so parquetscan records pruning and I/O counters.
func WithMetrics(ctx context.Context, m *ScanMetrics) context.Context {
	if m == nil {
		return ctx
	}

	return context.WithValue(ctx, metricsCtxKey{}, m)
}

// MetricsFrom extracts the *ScanMetrics attached to ctx, or nil if none.
func MetricsFrom(ctx context.Context) *ScanMetrics {
	if ctx == nil {
		return nil
	}
	m, _ := ctx.Value(metricsCtxKey{}).(*ScanMetrics)

	return m
}

// PageIndexEntry caches decoded ColumnIndex, OffsetIndex, and/or synthesized
// PageLocations for one (rowGroup, leafCol) chunk of an immutable Parquet file.
type PageIndexEntry struct {
	ColIndex   *format.ColumnIndex
	OffIndex   *format.OffsetIndex
	Span       lxidx.PageSpan
	HasSpan    bool
	ColChecked bool
	OffChecked bool
}

type chunkKey struct {
	rgIdx   uint32
	leafCol uint32
}

// CachedFileMeta holds the parsed Thrift FileMetaData, parsed parquetpage.Schema,
// resolved _time leaf, and cached per-chunk page indexes for one immutable
// (uri, etag) Parquet file.
type CachedFileMeta struct {
	URI            string
	ETag           string
	Size           int64
	FileID         uint64
	BinaryAsString bool
	Meta           *format.FileMetaData
	Schema         *parquetpage.Schema
	HasFieldIDs    bool                           // true if any Parquet schema element carries a positive FieldID
	DupNodes       map[string][]*parquetpage.Node // non-nil only when >=2 schema sources share a dotted path
	EstBytes       int64

	idxMu   sync.RWMutex
	indexes map[chunkKey]*PageIndexEntry
}

func (m *CachedFileMeta) getChunkIndex(rgIdx, leafCol uint32) (*PageIndexEntry, bool) {
	m.idxMu.RLock()
	e, ok := m.indexes[chunkKey{rgIdx: rgIdx, leafCol: leafCol}]
	m.idxMu.RUnlock()

	return e, ok
}

func (m *CachedFileMeta) putChunkIndex(rgIdx, leafCol uint32, e *PageIndexEntry) {
	m.idxMu.Lock()
	if m.indexes == nil {
		m.indexes = make(map[chunkKey]*PageIndexEntry)
	}
	m.indexes[chunkKey{rgIdx: rgIdx, leafCol: leafCol}] = e
	m.idxMu.Unlock()
}

type metaCacheKey struct {
	uri            string
	etag           string
	binaryAsString bool
}

type metaCacheEntry struct {
	key  metaCacheKey
	meta *CachedFileMeta
}

// MetadataCache is a thread-safe, byte-bounded LRU cache of parsed Parquet
// FileMetaData footers and page indexes keyed by (uri, etag, binaryAsString).
type MetadataCache struct {
	mu       sync.Mutex
	maxBytes int64
	used     int64
	entries  map[metaCacheKey]*list.Element
	lru      *list.List
	nextID   atomic.Uint64
}

// NewMetadataCache creates a MetadataCache bounded by maxBytes (default 64 MiB).
func NewMetadataCache(maxBytes int64) *MetadataCache {
	if maxBytes <= 0 {
		maxBytes = DefaultMetadataCacheBytes
	}

	return &MetadataCache{
		maxBytes: maxBytes,
		entries:  make(map[metaCacheKey]*list.Element),
		lru:      list.New(),
	}
}

// Get retrieves a cached footer for (uri, etag, binaryAsString).
func (c *MetadataCache) Get(uri, etag string, binaryAsString bool) (*CachedFileMeta, bool) {
	if c == nil || etag == "" {
		return nil, false
	}
	k := metaCacheKey{uri: uri, etag: objstore.NormalizeETag(etag), binaryAsString: binaryAsString}
	c.mu.Lock()
	elem, ok := c.entries[k]
	if ok {
		c.lru.MoveToFront(elem)
		meta := elem.Value.(*metaCacheEntry).meta
		c.mu.Unlock()

		return meta, true
	}
	c.mu.Unlock()

	return nil, false
}

// Put inserts or updates a parsed footer in the LRU cache, evicting oldest
// entries until used <= maxBytes.
func (c *MetadataCache) Put(meta *CachedFileMeta) {
	if c == nil || meta == nil || meta.ETag == "" {
		return
	}
	k := metaCacheKey{uri: meta.URI, etag: objstore.NormalizeETag(meta.ETag), binaryAsString: meta.BinaryAsString}
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.entries[k]; ok {
		old := elem.Value.(*metaCacheEntry).meta
		c.used -= old.EstBytes
		elem.Value.(*metaCacheEntry).meta = meta
		c.used += meta.EstBytes
		c.lru.MoveToFront(elem)
	} else {
		elem = c.lru.PushFront(&metaCacheEntry{key: k, meta: meta})
		c.entries[k] = elem
		c.used += meta.EstBytes
	}
	for c.used > c.maxBytes && c.lru.Len() > 1 {
		back := c.lru.Back()
		if back == nil {
			break
		}
		ent := back.Value.(*metaCacheEntry)
		delete(c.entries, ent.key)
		c.lru.Remove(back)
		c.used -= ent.meta.EstBytes
	}
}

func (c *MetadataCache) allocFileID(uri, etag string) uint64 {
	if c != nil {
		return c.nextID.Add(1)
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(uri))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(etag))
	id := h.Sum64()
	if id == 0 {
		return 1
	}

	return id
}

// openFileHandle represents an opened Parquet file (local mmap/pread or remote
// S3 TieredReader) along with its parsed CachedFileMeta.
type openFileHandle struct {
	uri       string
	hiveParts map[string]string
	meta      *CachedFileMeta
	src       part.PartSource
	isRemote  bool
	closeFn   func() error
}

func (h *openFileHandle) Close() error {
	if h == nil || h.closeFn == nil {
		return nil
	}

	return h.closeFn()
}

// openLocalParquet opens a local Parquet file using read-only mmap (zero-copy
// DirectPartSource) with fallback to pread, and parses or retrieves its footer.
func openLocalParquet(
	ctx context.Context,
	localPath string,
	uri string,
	binaryAsString bool,
	metaCache *MetadataCache,
	budget *mem.Budget,
) (*openFileHandle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := os.Open(localPath)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()

		return nil, err
	}
	size := st.Size()
	if size < parquetMagicLen+parquetTrailerLen {
		_ = f.Close()

		return nil, fmt.Errorf("parquetscan: %s too small (%d bytes)", localPath, size)
	}
	etag := "local:" + strconv.FormatInt(st.ModTime().UnixNano(), 10) + ":" + strconv.FormatInt(size, 10)

	var src part.PartSource
	var closeFn func() error
	mapped, mapErr := mmap.Map(f, mmap.RDONLY, 0)
	if mapErr == nil && int64(len(mapped)) == size {
		src = &mmapPartSource{
			data: mapped,
			id:   part.PartID{Key: uri, ETag: etag, Size: size},
		}
		closeFn = func() error {
			uErr := mapped.Unmap()
			cErr := f.Close()
			if uErr != nil {
				return uErr
			}

			return cErr
		}
	} else {
		if mapErr == nil {
			_ = mapped.Unmap()
		}
		src = &filePartSource{
			f:    f,
			size: size,
			id:   part.PartID{Key: uri, ETag: etag, Size: size},
		}
		closeFn = f.Close
	}

	metrics := MetricsFrom(ctx)
	if cached, ok := metaCache.Get(uri, etag, binaryAsString); ok {
		if metrics != nil {
			metrics.FooterCacheHits.Add(1)
		}

		return &openFileHandle{
			uri:       uri,
			hiveParts: ParseHivePartitions(uri),
			meta:      cached,
			src:       src,
			isRemote:  false,
			closeFn:   closeFn,
		}, nil
	}
	if metrics != nil {
		metrics.FooterCacheMisses.Add(1)
	}

	fm, footerBytes, err := readParquetFooterFromSource(ctx, src, size, budget)
	if err != nil {
		_ = closeFn()

		return nil, fmt.Errorf("parquetscan: footer %s: %w", localPath, err)
	}
	schema, err := parquetpage.SchemaFromFileMetaData(fm, binaryAsString)
	if err != nil {
		_ = closeFn()

		return nil, fmt.Errorf("parquetscan: schema %s: %w", localPath, err)
	}
	cached := &CachedFileMeta{
		URI:            uri,
		ETag:           etag,
		Size:           size,
		FileID:         metaCache.allocFileID(uri, etag),
		BinaryAsString: binaryAsString,
		Meta:           fm,
		Schema:         schema,
		HasFieldIDs:    schemaHasFieldIDs(schema),
		DupNodes:       computeDupNodes(schema),
		EstBytes:       max(int64(footerBytes)*3, 4096),
	}
	metaCache.Put(cached)

	return &openFileHandle{
		uri:       uri,
		hiveParts: ParseHivePartitions(uri),
		meta:      cached,
		src:       src,
		isRemote:  false,
		closeFn:   closeFn,
	}, nil
}

// openRemoteParquet opens a remote S3/objstore Parquet object with a 1-GET
// speculative tail footer read, backed by pkg/objstore/cache TieredReader
// (RAM L1 + NVMe L2) keyed by (bucket/key, etag, offset, len).
func openRemoteParquet(
	ctx context.Context,
	store objstore.Store,
	bucket string,
	key string,
	uri string,
	knownSize int64,
	knownETag string,
	binaryAsString bool,
	l1 *cache.L1Cache,
	l2 *cache.NVMeCache,
	metaCache *MetadataCache,
	budget *mem.Budget,
) (*openFileHandle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if store == nil {
		return nil, errors.New("parquetscan: nil object store")
	}

	scoped := wrapBucketStore(store, bucket)
	cacheKey := scopedKey(bucket, key)
	etag := objstore.NormalizeETag(knownETag)
	size := knownSize
	metrics := MetricsFrom(ctx)

	// Fast path: known (Size, ETag) already in MetadataCache -> 0 S3 GETs to open!
	if size > 0 && etag != "" {
		if cached, ok := metaCache.Get(uri, etag, binaryAsString); ok {
			if metrics != nil {
				metrics.FooterCacheHits.Add(1)
			}
			tr := cache.NewTieredReader(scoped, l1, l2, objstore.ObjectMeta{
				Key:  cacheKey,
				Size: size,
				ETag: etag,
			})

			return &openFileHandle{
				uri:       uri,
				hiveParts: ParseHivePartitions(uri),
				meta:      cached,
				src:       tr,
				isRemote:  true,
				closeFn:   tr.Close,
			}, nil
		}
	}

	// If size or ETag is unknown, perform a single speculative tail GET (128 KiB)
	// which returns (tailBytes, totalSize, etag) without an extra HEAD round-trip.
	var (
		tr          *cache.TieredReader
		fm          *format.FileMetaData
		footerBytes int
		err         error
	)

	if size <= 0 || etag == "" {
		var acct mem.Account
		acct.Init(budget, "parquetscan.footer")
		if err := acct.ReserveNow(DefaultFooterTailBytes); err != nil {
			return nil, budget.Check(err)
		}
		tail, meta, tailErr := objstore.GetTail(ctx, store, key, DefaultFooterTailBytes, objstore.GetOptions{
			Class: objstore.ClassMetadata,
		})
		if tailErr != nil {
			acct.ReleaseAll()

			return nil, tailErr
		}
		size = meta.Size
		etag = objstore.NormalizeETag(meta.ETag)
		tr = cache.NewTieredReader(scoped, l1, l2, objstore.ObjectMeta{
			Key:  cacheKey,
			Size: size,
			ETag: etag,
		})
		// Check MetadataCache now that we have the authoritative ETag.
		if cached, ok := metaCache.Get(uri, etag, binaryAsString); ok {
			acct.ReleaseAll()
			if metrics != nil {
				metrics.FooterCacheHits.Add(1)
			}

			return &openFileHandle{
				uri:       uri,
				hiveParts: ParseHivePartitions(uri),
				meta:      cached,
				src:       tr,
				isRemote:  true,
				closeFn:   tr.Close,
			}, nil
		}
		if metrics != nil {
			metrics.FooterCacheMisses.Add(1)
		}
		fm, footerBytes, err = parseParquetFooterWithTail(ctx, tr, size, tail, budget)
		acct.ReleaseAll()
		if err != nil {
			_ = tr.Close()

			return nil, fmt.Errorf("parquetscan: footer %s: %w", uri, err)
		}
	} else {
		// Known (Size, ETag) missed MetadataCache -> read tail via TieredReader
		// so warm L1/NVMe cache hits serve the footer with 0 S3 GETs!
		if metrics != nil {
			metrics.FooterCacheMisses.Add(1)
		}
		tr = cache.NewTieredReader(scoped, l1, l2, objstore.ObjectMeta{
			Key:  cacheKey,
			Size: size,
			ETag: etag,
		})
		fm, footerBytes, err = readParquetFooterFromSource(ctx, tr, size, budget)
		if err != nil {
			_ = tr.Close()

			return nil, fmt.Errorf("parquetscan: footer %s: %w", uri, err)
		}
	}

	schema, err := parquetpage.SchemaFromFileMetaData(fm, binaryAsString)
	if err != nil {
		_ = tr.Close()

		return nil, fmt.Errorf("parquetscan: schema %s: %w", uri, err)
	}
	cached := &CachedFileMeta{
		URI:            uri,
		ETag:           etag,
		Size:           size,
		FileID:         metaCache.allocFileID(uri, etag),
		BinaryAsString: binaryAsString,
		Meta:           fm,
		Schema:         schema,
		HasFieldIDs:    schemaHasFieldIDs(schema),
		DupNodes:       computeDupNodes(schema),
		EstBytes:       max(int64(footerBytes)*3, 4096),
	}
	metaCache.Put(cached)

	return &openFileHandle{
		uri:       uri,
		hiveParts: ParseHivePartitions(uri),
		meta:      cached,
		src:       tr,
		isRemote:  true,
		closeFn:   tr.Close,
	}, nil
}

func readParquetFooterFromSource(
	ctx context.Context,
	src part.PartSource,
	size int64,
	budget *mem.Budget,
) (*format.FileMetaData, int, error) {
	if size < parquetMagicLen+parquetTrailerLen {
		return nil, 0, fmt.Errorf("file too small (%d bytes)", size)
	}
	tailLen := min(size, DefaultFooterTailBytes)
	tailOff := size - tailLen
	var view part.SectionView
	var err error
	if tr, ok := src.(*cache.TieredReader); ok {
		view, err = tr.PinSectionClass(ctx, tailOff, tailLen, objstore.ClassMetadata)
	} else {
		view, err = src.PinRange(ctx, tailOff, tailLen)
	}
	if err != nil {
		return nil, 0, budget.Check(err)
	}
	defer view.Release()

	return parseParquetFooterWithTail(ctx, src, size, view.Data, budget)
}

func parseParquetFooterWithTail(
	ctx context.Context,
	src part.PartSource,
	size int64,
	tail []byte,
	budget *mem.Budget,
) (*format.FileMetaData, int, error) {
	if len(tail) < parquetTrailerLen {
		return nil, 0, fmt.Errorf("short parquet tail (%d bytes)", len(tail))
	}
	if !bytes.Equal(tail[len(tail)-parquetMagicLen:], parquetMagic[:]) {
		return nil, 0, errors.New("invalid parquet trailing magic")
	}
	footerLen := int64(binary.LittleEndian.Uint32(tail[len(tail)-parquetTrailerLen : len(tail)-parquetMagicLen]))
	if footerLen <= 0 || footerLen > size-parquetMagicLen-parquetTrailerLen {
		return nil, 0, fmt.Errorf("invalid parquet footer length %d for file size %d", footerLen, size)
	}

	var footerBytes []byte
	var release func()
	if int64(len(tail)) >= footerLen+parquetTrailerLen {
		start := len(tail) - parquetTrailerLen - int(footerLen)
		footerBytes = tail[start : start+int(footerLen)]
	} else {
		footerOff := size - parquetTrailerLen - footerLen
		var acct mem.Account
		acct.Init(budget, "parquetscan.footer")
		if err := acct.ReserveNow(footerLen); err != nil {
			return nil, 0, budget.Check(err)
		}
		defer acct.ReleaseAll()
		var view part.SectionView
		var err error
		if tr, ok := src.(*cache.TieredReader); ok {
			view, err = tr.PinSectionClass(ctx, footerOff, footerLen, objstore.ClassMetadata)
		} else {
			view, err = src.PinRange(ctx, footerOff, footerLen)
		}
		if err != nil {
			return nil, 0, budget.Check(err)
		}
		footerBytes = view.Data
		release = view.Release
	}
	if release != nil {
		defer release()
	}

	fm := new(format.FileMetaData)
	if err := thrift.Unmarshal(new(thrift.CompactProtocol), footerBytes, fm); err != nil {
		return nil, 0, fmt.Errorf("unmarshal FileMetaData: %w", err)
	}

	return fm, int(footerLen), nil
}

// --- Local zero-copy mmap / pread PartSource implementations ---

type mmapPartSource struct {
	data mmap.MMap
	id   part.PartID
}

func (m *mmapPartSource) DirectData() []byte { return m.data }
func (m *mmapPartSource) ID() part.PartID    { return m.id }
func (m *mmapPartSource) Size() int64        { return int64(len(m.data)) }
func (m *mmapPartSource) IOPolicy() part.IOPolicy {
	return part.LocalIOPolicy()
}
func (m *mmapPartSource) PrefetchRanges(context.Context, []part.ByteRange) {}
func (m *mmapPartSource) Close() error                                     { return nil }

func (m *mmapPartSource) PinRange(_ context.Context, off, length int64) (part.SectionView, error) {
	if off < 0 || length < 0 || off+length > int64(len(m.data)) {
		return part.SectionView{}, io.ErrUnexpectedEOF
	}

	return part.SectionView{Data: m.data[off : off+length]}, nil
}

func (m *mmapPartSource) PinTail(_ context.Context, hint part.TailHint) (part.SectionView, int64, int64, error) {
	size := int64(len(m.data))
	tailLen := min(size, DefaultFooterTailBytes)
	if hint.HotTailOff > 0 && hint.HotTailOff < size {
		tailLen = size - hint.HotTailOff
	}
	off := size - tailLen

	return part.SectionView{Data: m.data[off:]}, off, size, nil
}

type filePartSource struct {
	f    *os.File
	size int64
	id   part.PartID
}

func (s *filePartSource) ID() part.PartID { return s.id }
func (s *filePartSource) Size() int64     { return s.size }
func (s *filePartSource) IOPolicy() part.IOPolicy {
	return part.LocalIOPolicy()
}
func (s *filePartSource) PrefetchRanges(context.Context, []part.ByteRange) {}
func (s *filePartSource) Close() error                                     { return nil }

func (s *filePartSource) PinRange(_ context.Context, off, length int64) (part.SectionView, error) {
	if off < 0 || length < 0 || off+length > s.size {
		return part.SectionView{}, io.ErrUnexpectedEOF
	}
	buf := make([]byte, length)
	n, err := s.f.ReadAt(buf, off)
	if err != nil && !errors.Is(err, io.EOF) {
		return part.SectionView{}, err
	}
	if int64(n) != length {
		return part.SectionView{}, io.ErrUnexpectedEOF
	}

	return part.SectionView{Data: buf}, nil
}

func (s *filePartSource) PinTail(ctx context.Context, hint part.TailHint) (part.SectionView, int64, int64, error) {
	tailLen := min(s.size, DefaultFooterTailBytes)
	if hint.HotTailOff > 0 && hint.HotTailOff < s.size {
		tailLen = s.size - hint.HotTailOff
	}
	off := s.size - tailLen
	v, err := s.PinRange(ctx, off, tailLen)
	if err != nil {
		return part.SectionView{}, 0, 0, err
	}

	return v, off, s.size, nil
}

// --- Bucket-scoped objstore wrapper for multi-bucket L1/NVMe cache safety ---

func scopedKey(bucket, key string) string {
	if bucket == "" {
		return key
	}

	return bucket + "\x00" + key
}

func wrapBucketStore(store objstore.Store, bucket string) objstore.Store {
	if bucket == "" {
		return store
	}

	return &bucketScopedStore{Store: store, prefix: bucket + "\x00"}
}

type bucketScopedStore struct {
	objstore.Store
	prefix string
}

func (b *bucketScopedStore) strip(key string) string {
	if len(key) >= len(b.prefix) && key[:len(b.prefix)] == b.prefix {
		return key[len(b.prefix):]
	}

	return key
}

func (b *bucketScopedStore) GetRange(ctx context.Context, key string, r objstore.ByteRange, dst []byte, opts objstore.GetOptions) (int, error) {
	return b.Store.GetRange(ctx, b.strip(key), r, dst, opts)
}

func (b *bucketScopedStore) GetRangesCoalesced(ctx context.Context, key string, ranges []objstore.ByteRange, opts objstore.GetOptions, onRange func(idx int, data []byte) error) error {
	return b.Store.GetRangesCoalesced(ctx, b.strip(key), ranges, opts, onRange)
}

func (b *bucketScopedStore) Head(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.Store.Head(ctx, b.strip(key))
}

// prefetchClassRanges dispatches a coalesced prefetch to src using class when
// src is a *cache.TieredReader, or via PartSource.PrefetchRanges otherwise.
func prefetchClassRanges(ctx context.Context, src part.PartSource, ranges []part.ByteRange, class objstore.PriorityClass) {
	if len(ranges) == 0 {
		return
	}
	if tr, ok := src.(*cache.TieredReader); ok {
		objRanges := make([]objstore.ByteRange, len(ranges))
		for i, r := range ranges {
			objRanges[i] = objstore.ByteRange{Offset: r.Off, Length: r.Len}
		}
		_ = tr.PrefetchRangesClass(ctx, objRanges, class)

		return
	}
	src.PrefetchRanges(ctx, ranges)
}
