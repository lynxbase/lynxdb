package indexer

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	mrand "math/rand/v2"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/klauspost/compress/zstd"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	// LXSM v1 Sidecar Manifest binary format constants.
	manifestMagic          = uint32(0x4d53584c) // "LXSM" little-endian
	manifestVersion        = uint32(1)
	manifestHeaderSize     = 32
	manifestEntryFixedSize = 40
	manifestFlagPuffin     = uint16(1 << 0)
	maxManifestUncompBytes = 256 << 20 // 256 MiB ceiling against corrupt/malicious manifests

	defaultManifestTTL      = 30 * time.Second
	manifestCASMaxRetries   = 8
	manifestCASBaseBackoff  = 20 * time.Millisecond
	manifestSubdir          = "v1/_lxidx_manifest/"
	manifestCurrentFileName = "CURRENT"
	puffinBlobFixedOffset   = 4 // len("PFA1")
)

// ErrManifestInvalid reports a corrupt or unsupported LXSM Sidecar Manifest.
var ErrManifestInvalid = errors.New("indexer: invalid or corrupt sidecar manifest")

var (
	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

	manifestZstdOnce sync.Once
	manifestZstdEnc  *zstd.Encoder
	manifestZstdDec  *zstd.Decoder
)

func manifestCodecs() (*zstd.Encoder, *zstd.Decoder) {
	manifestZstdOnce.Do(func() {
		manifestZstdEnc, _ = zstd.NewWriter(nil,
			zstd.WithEncoderLevel(zstd.SpeedDefault),
			zstd.WithEncoderCRC(false),
			zstd.WithWindowSize(1<<20),
		)
		manifestZstdDec, _ = zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(0),
			zstd.WithDecoderMaxMemory(maxManifestUncompBytes),
		)
	})

	return manifestZstdEnc, manifestZstdDec
}

// CanonicalURI normalizes an object URI (such as "s3://bucket//a//b.parquet")
// by collapsing redundant path slashes while preserving scheme and bucket.
func CanonicalURI(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	// Fast path: already-canonical lowercase "s3://bucket/key" with no "//" in path.
	if len(raw) > 5 && raw[0] == 's' && raw[1] == '3' && raw[2] == ':' && raw[3] == '/' && raw[4] == '/' {
		rest := raw[5:]
		if !strings.Contains(rest, "//") && (len(rest) == 0 || rest[len(rest)-1] != '/' || strings.IndexByte(rest, '/') != len(rest)-1) {
			return raw
		}
	}
	if idx := strings.Index(raw, "://"); idx > 0 {
		scheme := strings.ToLower(raw[:idx])
		rest := raw[idx+3:]
		slash := strings.IndexByte(rest, '/')
		if slash < 0 {
			return scheme + "://" + rest
		}
		host := rest[:slash]
		path := collapseSlashes(strings.TrimPrefix(rest[slash+1:], "/"))
		if path == "" {
			return scheme + "://" + host
		}

		return scheme + "://" + host + "/" + path
	}

	return collapseSlashes(raw)
}

// CanonicalS3URI builds a canonical "s3://<bucket>/<key>" URI with no duplicate slashes.
func CanonicalS3URI(bucket, key string) string {
	bucket = strings.TrimSpace(bucket)
	cleanKey := collapseSlashes(strings.TrimPrefix(strings.TrimSpace(key), "/"))
	if cleanKey == "" {
		return "s3://" + bucket
	}

	return "s3://" + bucket + "/" + cleanKey
}

// ParseS3Prefix splits an "s3://bucket[/prefix]" URI into its bucket and
// normalized key prefix (empty or ending with "/", no leading slash or double slashes).
func ParseS3Prefix(raw string) (bucket, prefix string, err error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", "", fmt.Errorf("s3 uri is empty")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", "", fmt.Errorf("parse s3 uri %q: %w", raw, err)
	}
	if !strings.EqualFold(u.Scheme, "s3") {
		return "", "", fmt.Errorf("s3 uri %q must use s3:// scheme", raw)
	}
	if u.Host == "" {
		return "", "", fmt.Errorf("s3 uri %q is missing bucket name", raw)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return "", "", fmt.Errorf("s3 uri %q must not contain query parameters or fragments", raw)
	}
	pfx := collapseSlashes(strings.TrimPrefix(u.Path, "/"))
	if pfx != "" && !strings.HasSuffix(pfx, "/") {
		pfx += "/"
	}

	return u.Host, pfx, nil
}

func collapseSlashes(s string) string {
	if !strings.Contains(s, "//") {
		return s
	}
	var sb strings.Builder
	sb.Grow(len(s))
	prevSlash := false
	for i := range len(s) {
		c := s[i]
		if c == '/' {
			if prevSlash {
				continue
			}
			prevSlash = true
		} else {
			prevSlash = false
		}
		sb.WriteByte(c)
	}

	return sb.String()
}

// SanitizeETag normalizes etag to lowercase ASCII alphanumeric characters plus
// '-' (for multipart ETags), stripping quotes and weak prefixes.
func SanitizeETag(etag string) string {
	norm := strings.ToLower(objstore.NormalizeETag(etag))
	var b strings.Builder
	b.Grow(len(norm))
	for i := range len(norm) {
		c := norm[i]
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || c == '-' {
			b.WriteByte(c)
		}
	}
	if b.Len() == 0 {
		return "0"
	}

	return b.String()
}

// SourceURIHashes computes the 4-hex shard prefix (65,536 partitions), 64-bit
// XXH64 hash, full SHA-256 hex digest, and low 8-byte SHA-256 collision guard
// for canonicalURI.
func SourceURIHashes(canonicalURI string) (shard4 string, uriHash uint64, shaHex string, shaLo uint64) {
	uriHash = xxhash.Sum64String(canonicalURI)
	var shardBuf [4]byte
	const hexDigits = "0123456789abcdef"
	top := uint16(uriHash >> 48)
	shardBuf[0] = hexDigits[(top>>12)&0xf]
	shardBuf[1] = hexDigits[(top>>8)&0xf]
	shardBuf[2] = hexDigits[(top>>4)&0xf]
	shardBuf[3] = hexDigits[top&0xf]
	shard4 = string(shardBuf[:])

	sum := sha256.Sum256([]byte(canonicalURI))
	shaHex = hex.EncodeToString(sum[:])
	shaLo = binary.LittleEndian.Uint64(sum[:8])

	return shard4, uriHash, shaHex, shaLo
}

// SidecarObjectKey derives the deterministic 4-hex-sharded shadow key under
// keyPrefix:
//
//	<keyPrefix>v1/<shard4>/<sha256_uri>_<size>_<sanitized_etag>.lxidx
//
// When isPuffin is true, the key uses the ".puffin" extension to avoid
// colliding with raw .lxidx objects.
func SidecarObjectKey(keyPrefix string, task Task, isPuffin bool) string {
	canonical := CanonicalURI(task.SourceURI)
	shard4, _, shaHex, _ := SourceURIHashes(canonical)
	etag := SanitizeETag(task.SourceETag)
	pfx := normalizeKeyPrefix(keyPrefix)
	ext := ".lxidx"
	if isPuffin {
		ext = ".puffin"
	}

	var b strings.Builder
	b.Grow(len(pfx) + 3 + 4 + 1 + 64 + 1 + 20 + 1 + len(etag) + len(ext))
	b.WriteString(pfx)
	b.WriteString("v1/")
	b.WriteString(shard4)
	b.WriteByte('/')
	b.WriteString(shaHex)
	b.WriteByte('_')
	b.WriteString(strconv.FormatInt(task.SourceSize, 10))
	b.WriteByte('_')
	b.WriteString(etag)
	b.WriteString(ext)

	return b.String()
}

func normalizeKeyPrefix(pfx string) string {
	pfx = collapseSlashes(strings.TrimPrefix(strings.TrimSpace(pfx), "/"))
	if pfx != "" && !strings.HasSuffix(pfx, "/") {
		pfx += "/"
	}

	return pfx
}

// manifestPointer is stored as JSON in v1/_lxidx_manifest/CURRENT.
type manifestPointer struct {
	ManifestKey     string `json:"manifest_key"`
	Epoch           uint64 `json:"epoch"`
	EntryCount      uint64 `json:"entry_count"`
	UpdatedAtUnixNS int64  `json:"updated_at_unix_ns"`
}

// manifestEntry is a pointer-free fixed-size record stored in manifestSnapshot.
// Ordered largest-alignment-first (48 bytes, zero heap pointers for O(1) GC).
type manifestEntry struct {
	uriHash     uint64
	uriShaLo    uint64
	sourceSize  uint64
	lxidxSize   uint64
	hotcacheLen uint32
	etagOff     uint32
	flags       uint16
	etagLen     uint16
}

type manifestRecord struct {
	uriHash     uint64
	uriShaLo    uint64
	sourceSize  uint64
	lxidxSize   uint64
	hotcacheLen uint32
	flags       uint16
	etag        string
}

type manifestSnapshot struct {
	key       string
	epoch     uint64
	fetchedAt time.Time
	entries   []manifestEntry
	etagArena []byte
}

func (s *manifestSnapshot) etagBytes(e *manifestEntry) []byte {
	return s.etagArena[e.etagOff : e.etagOff+uint32(e.etagLen)]
}

func bytesEqualString(b []byte, s string) bool {
	if len(b) != len(s) {
		return false
	}
	for i := range len(b) {
		if b[i] != s[i] {
			return false
		}
	}

	return true
}

// findByHash performs O(log N) binary search by uriHash, matching sourceSize
// and normalized ETag with zero heap allocations before the caller verifies
// the SHA-256 collision guard.
func (s *manifestSnapshot) findByHash(uriHash, sourceSize uint64, normETag string) (*manifestEntry, bool) {
	entries := s.entries
	if len(entries) == 0 {
		return nil, false
	}
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if entries[mid].uriHash < uriHash {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	for i := lo; i < len(entries); i++ {
		e := &entries[i]
		if e.uriHash != uriHash {
			break
		}
		if e.sourceSize == sourceSize && bytesEqualString(s.etagBytes(e), normETag) {
			return e, true
		}
	}

	return nil, false
}

func sha256String(s string) [32]byte {
	var stack [256]byte
	if len(s) <= len(stack) {
		n := copy(stack[:], s)

		return sha256.Sum256(stack[:n])
	}
	h := sha256.New()
	_, _ = io.WriteString(h, s)
	var sum [32]byte
	h.Sum(sum[:0])

	return sum
}

func appendSanitizedETag(dst []byte, normETag string) []byte {
	start := len(dst)
	for i := range len(normETag) {
		c := normETag[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || c == '-' {
			dst = append(dst, c)
		}
	}
	if len(dst) == start {
		dst = append(dst, '0')
	}

	return dst
}

func (r *ShadowPrefixRegistry) formatSidecarURIWithHash(uriHash uint64, shaSum [32]byte, sourceSize int64, normETag string, isPuffin bool) string {
	const hexDigits = "0123456789abcdef"
	var buf [384]byte
	out := buf[:0]
	if r.indexBucket != "" {
		out = append(out, "s3://"...)
		out = append(out, r.indexBucket...)
		out = append(out, '/')
	}
	out = append(out, r.indexPrefix...)
	out = append(out, "v1/"...)
	top := uint16(uriHash >> 48)
	out = append(out,
		hexDigits[(top>>12)&0xf],
		hexDigits[(top>>8)&0xf],
		hexDigits[(top>>4)&0xf],
		hexDigits[top&0xf],
		'/',
	)
	for _, b := range shaSum {
		out = append(out, hexDigits[b>>4], hexDigits[b&0xf])
	}
	out = append(out, '_')
	out = strconv.AppendInt(out, sourceSize, 10)
	out = append(out, '_')
	out = appendSanitizedETag(out, normETag)
	if isPuffin {
		out = append(out, ".puffin"...)
	} else {
		out = append(out, ".lxidx"...)
	}

	return string(out)
}

// encodeManifest encodes records into the LXSM v1 binary format (32-byte header
// + Zstd-compressed payload sorted ascending by uriHash, uriShaLo, sourceSize).
func encodeManifest(records []manifestRecord) ([]byte, error) {
	sorted := make([]manifestRecord, len(records))
	copy(sorted, records)
	slices.SortFunc(sorted, func(a, b manifestRecord) int {
		return cmp.Or(
			cmp.Compare(a.uriHash, b.uriHash),
			cmp.Compare(a.uriShaLo, b.uriShaLo),
			cmp.Compare(a.sourceSize, b.sourceSize),
			cmp.Compare(a.etag, b.etag),
		)
	})

	rawSize := 0
	for i := range sorted {
		if len(sorted[i].etag) > 0xffff {
			return nil, fmt.Errorf("%w: etag length %d exceeds uint16", ErrManifestInvalid, len(sorted[i].etag))
		}
		rawSize += manifestEntryFixedSize + len(sorted[i].etag)
	}
	if rawSize > maxManifestUncompBytes {
		return nil, fmt.Errorf("%w: uncompressed manifest %d bytes exceeds limit", ErrManifestInvalid, rawSize)
	}

	raw := make([]byte, rawSize)
	off := 0
	for i := range sorted {
		r := &sorted[i]
		binary.LittleEndian.PutUint64(raw[off+0:], r.uriHash)
		binary.LittleEndian.PutUint64(raw[off+8:], r.uriShaLo)
		binary.LittleEndian.PutUint64(raw[off+16:], r.sourceSize)
		binary.LittleEndian.PutUint64(raw[off+24:], r.lxidxSize)
		binary.LittleEndian.PutUint32(raw[off+32:], r.hotcacheLen)
		binary.LittleEndian.PutUint16(raw[off+36:], r.flags)
		binary.LittleEndian.PutUint16(raw[off+38:], uint16(len(r.etag)))
		copy(raw[off+manifestEntryFixedSize:], r.etag)
		off += manifestEntryFixedSize + len(r.etag)
	}

	enc, _ := manifestCodecs()
	comp := enc.EncodeAll(raw, make([]byte, 0, rawSize/3+64))
	crc := crc32.Checksum(comp, castagnoliTable)

	out := make([]byte, manifestHeaderSize+len(comp))
	binary.LittleEndian.PutUint32(out[0:], manifestMagic)
	binary.LittleEndian.PutUint32(out[4:], manifestVersion)
	binary.LittleEndian.PutUint32(out[8:], 0)
	binary.LittleEndian.PutUint32(out[12:], 0)
	binary.LittleEndian.PutUint64(out[16:], uint64(len(sorted)))
	binary.LittleEndian.PutUint32(out[24:], crc)
	binary.LittleEndian.PutUint32(out[28:], uint32(rawSize))
	copy(out[manifestHeaderSize:], comp)

	return out, nil
}

// decodeManifest validates and decodes an LXSM v1 binary payload into a
// pointer-free manifestSnapshot.
func decodeManifest(data []byte, key string, epoch uint64, now time.Time) (*manifestSnapshot, error) {
	if len(data) < manifestHeaderSize {
		return nil, fmt.Errorf("%w: truncated header (%d bytes)", ErrManifestInvalid, len(data))
	}
	if binary.LittleEndian.Uint32(data[0:]) != manifestMagic {
		return nil, fmt.Errorf("%w: bad magic", ErrManifestInvalid)
	}
	if ver := binary.LittleEndian.Uint32(data[4:]); ver != manifestVersion {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrManifestInvalid, ver)
	}
	entryCount := binary.LittleEndian.Uint64(data[16:])
	wantCRC := binary.LittleEndian.Uint32(data[24:])
	uncompLen := binary.LittleEndian.Uint32(data[28:])
	if uncompLen > maxManifestUncompBytes {
		return nil, fmt.Errorf("%w: uncompressed length %d exceeds ceiling", ErrManifestInvalid, uncompLen)
	}
	if entryCount > uint64(uncompLen)/manifestEntryFixedSize {
		return nil, fmt.Errorf("%w: entry count %d impossible for %d bytes", ErrManifestInvalid, entryCount, uncompLen)
	}

	comp := data[manifestHeaderSize:]
	if crc32.Checksum(comp, castagnoliTable) != wantCRC {
		return nil, fmt.Errorf("%w: payload crc32c mismatch", ErrManifestInvalid)
	}

	_, dec := manifestCodecs()
	raw, err := dec.DecodeAll(comp, make([]byte, 0, uncompLen))
	if err != nil {
		return nil, fmt.Errorf("%w: zstd decode: %w", ErrManifestInvalid, err)
	}
	if uint32(len(raw)) != uncompLen {
		return nil, fmt.Errorf("%w: decoded length %d != header %d", ErrManifestInvalid, len(raw), uncompLen)
	}

	entries := make([]manifestEntry, 0, entryCount)
	estArena := max(0, int(uncompLen)-int(entryCount)*manifestEntryFixedSize)
	arena := make([]byte, 0, estArena)

	pos := 0
	for range entryCount {
		if pos+manifestEntryFixedSize > len(raw) {
			return nil, fmt.Errorf("%w: truncated entry", ErrManifestInvalid)
		}
		etagLen := binary.LittleEndian.Uint16(raw[pos+38:])
		end := pos + manifestEntryFixedSize + int(etagLen)
		if end > len(raw) {
			return nil, fmt.Errorf("%w: truncated entry etag", ErrManifestInvalid)
		}
		etagOff := uint32(len(arena))
		arena = append(arena, raw[pos+manifestEntryFixedSize:end]...)
		entries = append(entries, manifestEntry{
			uriHash:     binary.LittleEndian.Uint64(raw[pos+0:]),
			uriShaLo:    binary.LittleEndian.Uint64(raw[pos+8:]),
			sourceSize:  binary.LittleEndian.Uint64(raw[pos+16:]),
			lxidxSize:   binary.LittleEndian.Uint64(raw[pos+24:]),
			hotcacheLen: binary.LittleEndian.Uint32(raw[pos+32:]),
			etagOff:     etagOff,
			flags:       binary.LittleEndian.Uint16(raw[pos+36:]),
			etagLen:     etagLen,
		})
		pos = end
	}
	if pos != len(raw) {
		return nil, fmt.Errorf("%w: %d trailing bytes in payload", ErrManifestInvalid, len(raw)-pos)
	}

	return &manifestSnapshot{
		key:       key,
		epoch:     epoch,
		fetchedAt: now,
		entries:   entries,
		etagArena: arena,
	}, nil
}

// ShadowRegistryOptions configures ShadowPrefixRegistry.
type ShadowRegistryOptions struct {
	Store objstore.Store

	// IndexBucket and IndexPrefix identify the shadow prefix URI
	// ("s3://<IndexBucket>/<IndexPrefix>") emitted in SidecarRef.SidecarURI.
	IndexBucket string
	IndexPrefix string

	// KeyPrefix is prepended to object keys passed to Store. Leave empty when
	// Store is already scoped to IndexPrefix; set to IndexPrefix when Store is
	// scoped to the bucket root.
	KeyPrefix string

	// ManifestTTL controls how long a fetched LXSM manifest stays fresh in RAM
	// before re-checking _lxidx_manifest/CURRENT. Defaults to 30s.
	ManifestTTL time.Duration

	// DeferManifestFlush buffers Publish calls in memory until Flush is called
	// explicitly, avoiding per-file CAS manifest rewrites during batch indexing.
	DeferManifestFlush bool

	// FallbackHeadProbe enables bounded HEAD probes for keys missing from the
	// cached manifest. Defaults to false (0 HEAD calls on Lookup).
	FallbackHeadProbe bool

	// FallbackPuffin probes ".puffin" sidecar keys (instead of ".lxidx") when
	// FallbackHeadProbe is enabled for a Puffin-configured lake export.
	FallbackPuffin bool

	// NowFn overrides the wall clock for TTL and manifest timestamps in tests.
	NowFn func() time.Time
}

type uriKey struct {
	uriHash  uint64
	uriShaLo uint64
}

// ShadowPrefixRegistry implements SidecarRegistry over a deterministic
// 4-hex-sharded shadow S3 prefix backed by an immutable Zstd-compressed LXSM v1
// Sidecar Manifest and CAS CURRENT pointer.
type ShadowPrefixRegistry struct {
	store              objstore.Store
	indexBucket        string
	indexPrefix        string
	keyPrefix          string
	manifestTTL        time.Duration
	deferManifestFlush bool
	fallbackHeadProbe  bool
	fallbackPuffin     bool
	nowFn              func() time.Time

	mu      sync.RWMutex
	snap    *manifestSnapshot
	pending map[uriKey]manifestRecord // buffered entries awaiting manifest compaction

	loadMu    sync.Mutex // serializes manifest refreshes across concurrent workers
	compactMu sync.Mutex // serializes CAS manifest compactions
}

var (
	_ SidecarRegistry = (*ShadowPrefixRegistry)(nil)
	_ ManifestFlusher = (*ShadowPrefixRegistry)(nil)
)

// NewShadowPrefixRegistry creates a ShadowPrefixRegistry backed by opts.Store.
func NewShadowPrefixRegistry(opts ShadowRegistryOptions) (*ShadowPrefixRegistry, error) {
	if opts.Store == nil {
		return nil, fmt.Errorf("indexer: shadow registry requires a non-nil objstore.Store")
	}
	ttl := opts.ManifestTTL
	if ttl <= 0 {
		ttl = defaultManifestTTL
	}
	nowFn := opts.NowFn
	if nowFn == nil {
		nowFn = time.Now
	}

	return &ShadowPrefixRegistry{
		store:              opts.Store,
		indexBucket:        strings.TrimSpace(opts.IndexBucket),
		indexPrefix:        normalizeKeyPrefix(opts.IndexPrefix),
		keyPrefix:          normalizeKeyPrefix(opts.KeyPrefix),
		manifestTTL:        ttl,
		deferManifestFlush: opts.DeferManifestFlush,
		fallbackHeadProbe:  opts.FallbackHeadProbe,
		fallbackPuffin:     opts.FallbackPuffin,
		nowFn:              nowFn,
		pending:            make(map[uriKey]manifestRecord),
	}, nil
}

// SidecarKey returns the object key relative to Store for task.
func (r *ShadowPrefixRegistry) SidecarKey(task Task, isPuffin bool) string {
	return SidecarObjectKey(r.keyPrefix, task, isPuffin)
}

// SidecarURI returns the canonical external URI for task's sidecar object.
func (r *ShadowPrefixRegistry) SidecarURI(task Task, isPuffin bool) string {
	rel := SidecarObjectKey(r.indexPrefix, task, isPuffin)
	if r.indexBucket == "" {
		return rel
	}

	return CanonicalS3URI(r.indexBucket, rel)
}

func (r *ShadowPrefixRegistry) currentKey() string {
	return r.keyPrefix + manifestSubdir + manifestCurrentFileName
}

func (r *ShadowPrefixRegistry) newManifestKey(epoch uint64) string {
	var rnd [6]byte
	_, _ = rand.Read(rnd[:])

	return fmt.Sprintf("%s%s%016x_%s.bin", r.keyPrefix, manifestSubdir, epoch, hex.EncodeToString(rnd[:]))
}

// PutSidecar uploads a .lxidx or Puffin payload to its deterministic shadow key
// via lock-free conditional PUT (If-None-Match: *). HTTP 412 Precondition Failed
// from a racing worker is treated as idempotent success (raced == true, err == nil).
func (r *ShadowPrefixRegistry) PutSidecar(
	ctx context.Context,
	task Task,
	isPuffin bool,
	body io.Reader,
	size int64,
	crc uint32,
) (key string, uri string, raced bool, err error) {
	key = r.SidecarKey(task, isPuffin)
	uri = r.SidecarURI(task, isPuffin)
	_, err = r.store.PutIfNoneMatch(ctx, key, body, objstore.PutOptions{
		ContentType:   "application/octet-stream",
		IfNoneMatch:   true,
		CRC32C:        crc,
		HasCRC32C:     true,
		ContentLength: size,
	})
	if err != nil {
		if errors.Is(err, objstore.ErrPreconditionFailed) {
			return key, uri, true, nil
		}

		return key, uri, false, err
	}

	return key, uri, false, nil
}

// Lookup resolves published sidecar locations for files using the cached Zstd
// Sidecar Manifest (<= 2 GETs on cold cache, 0 HEADs by default) and detects
// ETag or size drift immediately.
func (r *ShadowPrefixRegistry) Lookup(ctx context.Context, files []Task) (map[string]SidecarRef, error) {
	if len(files) == 0 {
		return map[string]SidecarRef{}, nil
	}
	snap, err := r.ensureSnapshot(ctx)
	if err != nil {
		return nil, err
	}

	result := make(map[string]SidecarRef, len(files))
	r.mu.RLock()
	hasPending := len(r.pending) > 0
	for _, task := range files {
		canonical := CanonicalURI(task.SourceURI)
		uriHash := xxhash.Sum64String(canonical)
		normETag := objstore.NormalizeETag(task.SourceETag)
		sizeU64 := uint64(max(task.SourceSize, 0))

		// Check locally buffered pending publications first (only when non-empty).
		if hasPending {
			shaSum := sha256String(canonical)
			shaLo := binary.LittleEndian.Uint64(shaSum[:8])
			if rec, ok := r.pending[uriKey{uriHash: uriHash, uriShaLo: shaLo}]; ok {
				if rec.sourceSize == sizeU64 && rec.etag == normETag {
					isPuffin := rec.flags&manifestFlagPuffin != 0
					ref := SidecarRef{
						SidecarURI:  r.formatSidecarURIWithHash(uriHash, shaSum, task.SourceSize, normETag, isPuffin),
						SidecarSize: int64(rec.lxidxSize),
						HotcacheLen: rec.hotcacheLen,
						SourceETag:  normETag,
						IsPuffin:    isPuffin,
					}
					if isPuffin {
						ref.PuffinOffset = puffinBlobFixedOffset
					}
					result[task.SourceURI] = ref
				}

				continue
			}
		}

		if snap != nil {
			if e, ok := snap.findByHash(uriHash, sizeU64, normETag); ok {
				shaSum := sha256String(canonical)
				if binary.LittleEndian.Uint64(shaSum[:8]) == e.uriShaLo {
					isPuffin := e.flags&manifestFlagPuffin != 0
					ref := SidecarRef{
						SidecarURI:  r.formatSidecarURIWithHash(uriHash, shaSum, task.SourceSize, normETag, isPuffin),
						SidecarSize: int64(e.lxidxSize),
						HotcacheLen: e.hotcacheLen,
						SourceETag:  normETag,
						IsPuffin:    isPuffin,
					}
					if isPuffin {
						ref.PuffinOffset = puffinBlobFixedOffset
					}
					result[task.SourceURI] = ref
				}
			}
		}
	}
	r.mu.RUnlock()

	if r.fallbackHeadProbe {
		type reconciled struct {
			key uriKey
			rec manifestRecord
		}
		var staged []reconciled
		for _, task := range files {
			if _, ok := result[task.SourceURI]; ok {
				continue
			}
			key := r.SidecarKey(task, r.fallbackPuffin)
			meta, herr := r.store.Head(ctx, key)
			if herr == nil {
				ref := SidecarRef{
					SidecarURI:  r.SidecarURI(task, r.fallbackPuffin),
					SidecarSize: meta.Size,
					SourceETag:  objstore.NormalizeETag(task.SourceETag),
					IsPuffin:    r.fallbackPuffin,
				}
				if r.fallbackPuffin {
					ref.PuffinOffset = puffinBlobFixedOffset
				}
				result[task.SourceURI] = ref
				k, rec := recordFromTaskRef(task, ref)
				staged = append(staged, reconciled{key: k, rec: rec})
			}
		}
		if len(staged) > 0 {
			r.mu.Lock()
			for _, item := range staged {
				if prev, exists := r.pending[item.key]; exists &&
					prev.sourceSize == item.rec.sourceSize &&
					prev.etag == item.rec.etag &&
					prev.hotcacheLen > 0 {
					continue
				}
				r.pending[item.key] = item.rec
			}
			r.mu.Unlock()
		}
	}

	return result, nil
}

// InvalidateCache clears the in-memory manifest cache so the next Lookup
// reloads CURRENT from Store.
func (r *ShadowPrefixRegistry) InvalidateCache() {
	r.mu.Lock()
	r.snap = nil
	r.mu.Unlock()
}

func (r *ShadowPrefixRegistry) ensureSnapshot(ctx context.Context) (*manifestSnapshot, error) {
	now := r.nowFn()
	r.mu.RLock()
	snap := r.snap
	r.mu.RUnlock()
	if snap != nil && now.Sub(snap.fetchedAt) < r.manifestTTL {
		return snap, nil
	}

	// Deduplicate concurrent manifest reloads across worker goroutines.
	r.loadMu.Lock()
	defer r.loadMu.Unlock()

	now = r.nowFn()
	r.mu.RLock()
	snap = r.snap
	r.mu.RUnlock()
	if snap != nil && now.Sub(snap.fetchedAt) < r.manifestTTL {
		return snap, nil
	}

	loaded, err := r.fetchManifest(ctx, snap)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.snap = loaded
	r.mu.Unlock()

	return loaded, nil
}

func (r *ShadowPrefixRegistry) fetchManifest(ctx context.Context, prev *manifestSnapshot) (*manifestSnapshot, error) {
	now := r.nowFn()
	curBytes, _, err := objstore.GetObject(ctx, r.store, r.currentKey(), objstore.GetOptions{
		Class: objstore.ClassMetadata,
	})
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return &manifestSnapshot{fetchedAt: now}, nil
		}

		return nil, fmt.Errorf("read sidecar manifest CURRENT: %w", err)
	}

	var ptr manifestPointer
	if err := json.Unmarshal(curBytes, &ptr); err != nil {
		return nil, fmt.Errorf("%w: decode CURRENT: %w", ErrManifestInvalid, err)
	}
	if ptr.ManifestKey == "" {
		return &manifestSnapshot{epoch: ptr.Epoch, fetchedAt: now}, nil
	}

	// If CURRENT still points at our cached manifest blob, refresh TTL with 1 GET total.
	if prev != nil && prev.key == ptr.ManifestKey && prev.epoch == ptr.Epoch {
		cp := *prev
		cp.fetchedAt = now

		return &cp, nil
	}

	blob, _, err := objstore.GetObject(ctx, r.store, ptr.ManifestKey, objstore.GetOptions{
		Class: objstore.ClassMetadata,
	})
	if err != nil {
		return nil, fmt.Errorf("read sidecar manifest %s: %w", ptr.ManifestKey, err)
	}

	return decodeManifest(blob, ptr.ManifestKey, ptr.Epoch, now)
}

func recordFromTaskRef(task Task, ref SidecarRef) (uriKey, manifestRecord) {
	canonical := CanonicalURI(task.SourceURI)
	_, uriHash, _, shaLo := SourceURIHashes(canonical)
	etag := objstore.NormalizeETag(task.SourceETag)
	if etag == "" {
		etag = objstore.NormalizeETag(ref.SourceETag)
	}
	var flags uint16
	if ref.IsPuffin {
		flags |= manifestFlagPuffin
	}

	return uriKey{uriHash: uriHash, uriShaLo: shaLo}, manifestRecord{
		uriHash:     uriHash,
		uriShaLo:    shaLo,
		sourceSize:  uint64(max(task.SourceSize, 0)),
		lxidxSize:   uint64(max(ref.SidecarSize, 0)),
		hotcacheLen: ref.HotcacheLen,
		flags:       flags,
		etag:        etag,
	}
}

// Publish records one newly indexed sidecar in the registry. When
// DeferManifestFlush is false, Publish compacts the Sidecar Manifest to Store
// immediately; otherwise callers batch multiple Publish calls and call Flush.
func (r *ShadowPrefixRegistry) Publish(ctx context.Context, task Task, ref SidecarRef) error {
	k, rec := recordFromTaskRef(task, ref)
	r.mu.Lock()
	r.pending[k] = rec
	r.mu.Unlock()

	if r.deferManifestFlush {
		return nil
	}

	return r.Flush(ctx)
}

// PublishBatch records multiple sidecars and compacts the Sidecar Manifest once.
func (r *ShadowPrefixRegistry) PublishBatch(ctx context.Context, tasks []Task, refs []SidecarRef) error {
	if len(tasks) != len(refs) {
		return fmt.Errorf("indexer: PublishBatch len mismatch (%d tasks vs %d refs)", len(tasks), len(refs))
	}
	if len(tasks) == 0 {
		return nil
	}
	r.mu.Lock()
	for i := range tasks {
		k, rec := recordFromTaskRef(tasks[i], refs[i])
		r.pending[k] = rec
	}
	r.mu.Unlock()

	return r.Flush(ctx)
}

// PendingCount returns the number of locally published entries awaiting Flush.
func (r *ShadowPrefixRegistry) PendingCount() int {
	r.mu.RLock()
	n := len(r.pending)
	r.mu.RUnlock()

	return n
}

// Epoch returns the latest known LXSM v1 manifest epoch cached in r (0 if none).
func (r *ShadowPrefixRegistry) Epoch() uint64 {
	r.mu.RLock()
	var ep uint64
	if r.snap != nil {
		ep = r.snap.epoch
	}
	r.mu.RUnlock()

	return ep
}

// Refresh forces a manifest check if no snapshot has been loaded yet and returns
// the current manifest epoch.
func (r *ShadowPrefixRegistry) Refresh(ctx context.Context) (uint64, error) {
	snap, err := r.ensureSnapshot(ctx)
	if err != nil {
		return 0, err
	}
	if snap == nil {
		return 0, nil
	}

	return snap.epoch, nil
}

// Flush compacts all buffered Publish entries into a new immutable Zstd
// Sidecar Manifest and atomically advances _lxidx_manifest/CURRENT via CAS PUT.
func (r *ShadowPrefixRegistry) Flush(ctx context.Context) error {
	r.compactMu.Lock()
	defer r.compactMu.Unlock()

	r.mu.RLock()
	if len(r.pending) == 0 {
		r.mu.RUnlock()

		return nil
	}
	batch := make(map[uriKey]manifestRecord, len(r.pending))
	for k, v := range r.pending {
		batch[k] = v
	}
	r.mu.RUnlock()

	for attempt := range manifestCASMaxRetries {
		if err := ctx.Err(); err != nil {
			return err
		}

		// Load current remote pointer + ETag for CAS.
		var (
			curETag  string
			hasCur   bool
			curEpoch uint64
			curSnap  *manifestSnapshot
		)
		curBytes, curMeta, err := objstore.GetObject(ctx, r.store, r.currentKey(), objstore.GetOptions{
			Class: objstore.ClassMetadata,
		})
		if err == nil {
			hasCur = true
			curETag = objstore.NormalizeETag(curMeta.ETag)
			var ptr manifestPointer
			if uerr := json.Unmarshal(curBytes, &ptr); uerr != nil {
				return fmt.Errorf("%w: decode CURRENT during flush: %w", ErrManifestInvalid, uerr)
			}
			curEpoch = ptr.Epoch
			if ptr.ManifestKey != "" {
				r.mu.RLock()
				cached := r.snap
				r.mu.RUnlock()
				if cached != nil && cached.key == ptr.ManifestKey && cached.epoch == ptr.Epoch {
					curSnap = cached
				} else {
					blob, _, berr := objstore.GetObject(ctx, r.store, ptr.ManifestKey, objstore.GetOptions{
						Class: objstore.ClassMetadata,
					})
					if berr != nil {
						return fmt.Errorf("read remote manifest %s during flush: %w", ptr.ManifestKey, berr)
					}
					curSnap, berr = decodeManifest(blob, ptr.ManifestKey, ptr.Epoch, r.nowFn())
					if berr != nil {
						return berr
					}
				}
			}
		} else if !errors.Is(err, objstore.ErrNotFound) {
			return fmt.Errorf("read CURRENT during flush: %w", err)
		}

		// Merge existing entries + new batch (latest entry per source URI wins).
		mergedMap := make(map[uriKey]manifestRecord, len(batch)+snapshotLen(curSnap))
		if curSnap != nil {
			for i := range curSnap.entries {
				e := &curSnap.entries[i]
				k := uriKey{uriHash: e.uriHash, uriShaLo: e.uriShaLo}
				mergedMap[k] = manifestRecord{
					uriHash:     e.uriHash,
					uriShaLo:    e.uriShaLo,
					sourceSize:  e.sourceSize,
					lxidxSize:   e.lxidxSize,
					hotcacheLen: e.hotcacheLen,
					flags:       e.flags,
					etag:        string(curSnap.etagBytes(e)),
				}
			}
		}
		for k, rec := range batch {
			mergedMap[k] = rec
		}

		records := make([]manifestRecord, 0, len(mergedMap))
		for _, rec := range mergedMap {
			records = append(records, rec)
		}
		payload, err := encodeManifest(records)
		if err != nil {
			return err
		}

		nextEpoch := curEpoch + 1
		manifestKey := r.newManifestKey(nextEpoch)
		payloadCRC := crc32.Checksum(payload, castagnoliTable)
		if _, err := r.store.PutIfNoneMatch(ctx, manifestKey, bytes.NewReader(payload), objstore.PutOptions{
			ContentType:   "application/octet-stream",
			IfNoneMatch:   true,
			CRC32C:        payloadCRC,
			HasCRC32C:     true,
			ContentLength: int64(len(payload)),
		}); err != nil {
			return fmt.Errorf("put manifest %s: %w", manifestKey, err)
		}

		now := r.nowFn()
		ptrBytes, err := json.Marshal(manifestPointer{
			ManifestKey:     manifestKey,
			Epoch:           nextEpoch,
			EntryCount:      uint64(len(records)),
			UpdatedAtUnixNS: now.UnixNano(),
		})
		if err != nil {
			return err
		}
		ptrCRC := crc32.Checksum(ptrBytes, castagnoliTable)
		putOpts := objstore.PutOptions{
			ContentType:   "application/json",
			CRC32C:        ptrCRC,
			HasCRC32C:     true,
			ContentLength: int64(len(ptrBytes)),
		}
		if hasCur {
			_, err = r.store.PutIfMatch(ctx, r.currentKey(), curETag, bytes.NewReader(ptrBytes), putOpts)
		} else {
			_, err = r.store.PutIfNoneMatch(ctx, r.currentKey(), bytes.NewReader(ptrBytes), putOpts)
		}
		if err == nil {
			newSnap, derr := decodeManifest(payload, manifestKey, nextEpoch, now)
			r.mu.Lock()
			if derr == nil {
				r.snap = newSnap
			}
			for k, sent := range batch {
				if cur, ok := r.pending[k]; ok && cur == sent {
					delete(r.pending, k)
				}
			}
			r.mu.Unlock()

			return nil
		}
		if !errors.Is(err, objstore.ErrPreconditionFailed) {
			return fmt.Errorf("cas update manifest CURRENT: %w", err)
		}

		// Clean up unreferenced candidate manifest blob on CAS race, best-effort.
		_ = r.store.Delete(ctx, manifestKey)
		if attempt < manifestCASMaxRetries-1 {
			capDur := manifestCASBaseBackoff << min(attempt, 6)
			delay := time.Duration(mrand.Int64N(int64(capDur) + 1))
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()

				return ctx.Err()
			}
		}
	}

	return fmt.Errorf("indexer: manifest CURRENT CAS failed after %d retries", manifestCASMaxRetries)
}

func snapshotLen(s *manifestSnapshot) int {
	if s == nil {
		return 0
	}

	return len(s.entries)
}
