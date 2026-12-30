package catalog

import (
	"bytes"
	"container/list"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lynxbase/goaring/goaring64"

	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// DefaultIcebergMetaCacheBytes bounds the in-memory parsed Iceberg metadata,
	// manifest, and deletion-vector LRU cache (32 MiB default).
	DefaultIcebergMetaCacheBytes int64 = 32 << 20

	minSupportedIcebergFormatVersion = 1
	maxSupportedIcebergFormatVersion = 3

	// Framed envelope header for caching arbitrary-length immutable Iceberg
	// metadata artifacts in L1Cache / NVMeCache 64 KiB ClassMetadata slots.
	icbgCacheMagic  = 0x47424349 // "ICBG" LE
	icbgHeaderBytes = 16
	maxCachedMeta   = 32 << 20
)

func validateIcebergFormatVersion(ver int) error {
	if ver < minSupportedIcebergFormatVersion || ver > maxSupportedIcebergFormatVersion {
		return fmt.Errorf("%w: %d (supported: %d..%d)",
			ErrUnsupportedFormatVersion, ver, minSupportedIcebergFormatVersion, maxSupportedIcebergFormatVersion)
	}

	return nil
}

// icebergTableMetadataFull extends the Iceberg v2/v3 metadata JSON schema with
// full partition specs, field initial-default/write-default values, and legacy
// v1 schema fallback.
type icebergTableMetadataFull struct {
	FormatVersion     int                        `json:"format-version"`
	TableUUID         string                     `json:"table-uuid"`
	Location          string                     `json:"location"`
	CurrentSchemaID   int32                      `json:"current-schema-id"`
	Schema            *icebergSchemaFull         `json:"schema"`
	Schemas           []icebergSchemaFull        `json:"schemas"`
	CurrentSnapshotID int64                      `json:"current-snapshot-id"`
	Snapshots         []icebergSnapshot          `json:"snapshots"`
	Statistics        []icebergStatsFile         `json:"statistics"`
	PartitionStats    []icebergStatsFile         `json:"partition-statistics"`
	DefaultSpecID     int32                      `json:"default-spec-id"`
	PartitionSpecs    []icebergPartitionSpecFull `json:"partition-specs"`
	PartitionSpec     []icebergPartitionFieldRaw `json:"partition-spec"`
	Properties        map[string]string          `json:"properties"`
}

type icebergSchemaFull struct {
	SchemaID int32              `json:"schema-id"`
	Type     string             `json:"type"`
	Fields   []icebergFieldFull `json:"fields"`
}

type icebergFieldFull struct {
	ID             int32           `json:"id"`
	Name           string          `json:"name"`
	Required       bool            `json:"required"`
	Type           json.RawMessage `json:"type"`
	InitialDefault json.RawMessage `json:"initial-default"`
	WriteDefault   json.RawMessage `json:"write-default"`
}

type icebergPartitionSpecFull struct {
	SpecID int32                      `json:"spec-id"`
	Fields []icebergPartitionFieldRaw `json:"fields"`
}

type icebergPartitionFieldRaw struct {
	SourceID  int32  `json:"source-id"`
	FieldID   int32  `json:"field-id"`
	Name      string `json:"name"`
	Transform string `json:"transform"`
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

// ParseTableMetadata parses an Iceberg v2/v3 metadata.json document and selects
// snapshotID (0 selects current-snapshot-id) into a TableSnapshot.
func ParseTableMetadata(raw []byte, metaLocation string, snapshotID int64) (*TableSnapshot, error) {
	var doc icebergTableMetadataFull
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("catalog: parse iceberg metadata %q: %w", metaLocation, err)
	}

	return buildTableSnapshot(&doc, metaLocation, snapshotID)
}

func buildTableSnapshot(doc *icebergTableMetadataFull, metaLocation string, snapshotID int64) (*TableSnapshot, error) {
	if err := validateIcebergFormatVersion(doc.FormatVersion); err != nil {
		return nil, err
	}
	allSchemas := make(map[int32]*TableSchema, max(len(doc.Schemas), 1))
	for i := range doc.Schemas {
		ts, err := parseTableSchema(&doc.Schemas[i])
		if err != nil {
			return nil, err
		}
		allSchemas[ts.SchemaID] = ts
	}
	if len(allSchemas) == 0 && doc.Schema != nil {
		ts, err := parseTableSchema(doc.Schema)
		if err != nil {
			return nil, err
		}
		allSchemas[ts.SchemaID] = ts
	}

	partSpecs := make(map[int32]PartitionSpec, max(len(doc.PartitionSpecs), 1))
	for _, rawSpec := range doc.PartitionSpecs {
		ps := PartitionSpec{
			SpecID: rawSpec.SpecID,
			Fields: make([]PartitionField, len(rawSpec.Fields)),
		}
		for i, f := range rawSpec.Fields {
			kind, arg := ParseTransform(f.Transform)
			ps.Fields[i] = PartitionField{
				SourceID:  f.SourceID,
				FieldID:   f.FieldID,
				Name:      f.Name,
				Transform: f.Transform,
				Kind:      kind,
				Arg:       arg,
			}
		}
		partSpecs[ps.SpecID] = ps
	}
	if len(partSpecs) == 0 && len(doc.PartitionSpec) > 0 {
		ps := PartitionSpec{
			SpecID: doc.DefaultSpecID,
			Fields: make([]PartitionField, len(doc.PartitionSpec)),
		}
		for i, f := range doc.PartitionSpec {
			kind, arg := ParseTransform(f.Transform)
			ps.Fields[i] = PartitionField{
				SourceID:  f.SourceID,
				FieldID:   f.FieldID,
				Name:      f.Name,
				Transform: f.Transform,
				Kind:      kind,
				Arg:       arg,
			}
		}
		partSpecs[ps.SpecID] = ps
	}

	stats := make([]StatsFile, len(doc.Statistics))
	for i, s := range doc.Statistics {
		bms := make([]BlobMeta, len(s.BlobMetadata))
		for j, b := range s.BlobMetadata {
			bms[j] = BlobMeta{
				Type:           b.Type,
				SnapshotID:     b.SnapshotID,
				SequenceNumber: b.SequenceNumber,
				Fields:         slices.Clone(b.Fields),
				Properties:     b.Properties,
			}
		}
		stats[i] = StatsFile{
			SnapshotID:      s.SnapshotID,
			StatisticsPath:  s.StatisticsPath,
			FileSizeInBytes: s.FileSizeInBytes,
			BlobMetadata:    bms,
		}
	}

	var chosenSnap *icebergSnapshot
	if len(doc.Snapshots) == 0 {
		if snapshotID > 0 {
			return nil, fmt.Errorf("%w: %d (table has no snapshots)", ErrSnapshotNotFound, snapshotID)
		}
	} else {
		target := snapshotID
		if target <= 0 {
			target = doc.CurrentSnapshotID
		}
		for i := range doc.Snapshots {
			if doc.Snapshots[i].SnapshotID == target {
				chosenSnap = &doc.Snapshots[i]

				break
			}
		}
		if chosenSnap == nil {
			if snapshotID > 0 {
				return nil, fmt.Errorf("%w: %d", ErrSnapshotNotFound, snapshotID)
			}
			chosenSnap = &doc.Snapshots[len(doc.Snapshots)-1]
		}
	}

	schemaID := doc.CurrentSchemaID
	if chosenSnap != nil && chosenSnap.SchemaID != nil {
		schemaID = *chosenSnap.SchemaID
	}
	activeSchema := allSchemas[schemaID]
	if activeSchema == nil {
		for _, s := range allSchemas {
			activeSchema = s

			break
		}
	}

	out := &TableSnapshot{
		FormatVersion:    doc.FormatVersion,
		TableUUID:        doc.TableUUID,
		Location:         doc.Location,
		MetadataLocation: metaLocation,
		Schema:           activeSchema,
		AllSchemas:       allSchemas,
		PartitionSpecs:   partSpecs,
		DefaultSpecID:    doc.DefaultSpecID,
		Statistics:       stats,
		TableConfig:      doc.Properties,
	}
	if chosenSnap != nil {
		out.SnapshotID = chosenSnap.SnapshotID
		out.SequenceNumber = chosenSnap.SequenceNumber
		out.ManifestListPath = chosenSnap.ManifestList
	}

	return out, nil
}

func parseTableSchema(raw *icebergSchemaFull) (*TableSchema, error) {
	ts := &TableSchema{
		SchemaID: raw.SchemaID,
		ByPath:   make(map[string]*SchemaField, len(raw.Fields)),
		ByID:     make(map[int32]*SchemaField, len(raw.Fields)),
	}
	var err error
	ts.Fields, err = parseSchemaFields("", raw.Fields, ts)
	if err != nil {
		return nil, err
	}
	// Populate ByPath and ByID pointers pointing into the finalized slice tree.
	var indexFields func(fields []SchemaField)
	indexFields = func(fields []SchemaField) {
		for i := range fields {
			f := &fields[i]
			if f.Path != "" {
				ts.ByPath[f.Path] = f
			}
			if f.ID > 0 {
				ts.ByID[f.ID] = f
			}
			if f.Type == "struct" && len(f.Fields) > 0 {
				indexFields(f.Fields)
			} else if f.Path != "" {
				ts.Paths = append(ts.Paths, f.Path)
			}
		}
	}
	indexFields(ts.Fields)
	slices.Sort(ts.Paths)

	return ts, nil
}

func parseSchemaFields(prefix string, raws []icebergFieldFull, _ *TableSchema) ([]SchemaField, error) {
	out := make([]SchemaField, len(raws))
	for i, rf := range raws {
		p := rf.Name
		if prefix != "" {
			p = prefix + "." + rf.Name
		}
		sf := SchemaField{
			ID:       rf.ID,
			Name:     rf.Name,
			Path:     p,
			RawType:  rf.Type,
			Required: rf.Required,
		}
		trimmed := bytes.TrimSpace(rf.Type)
		if len(trimmed) > 0 && trimmed[0] == '"' {
			var prim string
			if err := json.Unmarshal(trimmed, &prim); err != nil {
				return nil, fmt.Errorf("catalog: field %q type: %w", p, err)
			}
			sf.Type = strings.ToLower(strings.TrimSpace(prim))
			parsePrimitiveTypeParams(&sf)
		} else if len(trimmed) > 0 && trimmed[0] == '{' {
			var complexType struct {
				Type   string             `json:"type"`
				Fields []icebergFieldFull `json:"fields"`
			}
			if err := json.Unmarshal(trimmed, &complexType); err != nil {
				return nil, fmt.Errorf("catalog: field %q complex type: %w", p, err)
			}
			sf.Type = strings.ToLower(strings.TrimSpace(complexType.Type))
			if sf.Type == "struct" {
				children, err := parseSchemaFields(p, complexType.Fields, nil)
				if err != nil {
					return nil, err
				}
				sf.Fields = children
			}
		}

		if len(rf.InitialDefault) > 0 && !bytes.Equal(bytes.TrimSpace(rf.InitialDefault), []byte("null")) {
			dv, err := parseIcebergDefaultValue(sf, rf.InitialDefault)
			if err != nil {
				return nil, fmt.Errorf("catalog: field %q initial-default: %w", p, err)
			}
			sf.InitialDefault = dv
		}
		if len(rf.WriteDefault) > 0 && !bytes.Equal(bytes.TrimSpace(rf.WriteDefault), []byte("null")) {
			dv, err := parseIcebergDefaultValue(sf, rf.WriteDefault)
			if err != nil {
				return nil, fmt.Errorf("catalog: field %q write-default: %w", p, err)
			}
			sf.WriteDefault = dv
		}
		out[i] = sf
	}

	return out, nil
}

func parsePrimitiveTypeParams(sf *SchemaField) {
	t := sf.Type
	if strings.HasPrefix(t, "decimal(") && strings.HasSuffix(t, ")") {
		inner := t[len("decimal(") : len(t)-1]
		pStr, sStr, ok := strings.Cut(inner, ",")
		if ok {
			p, _ := strconv.Atoi(strings.TrimSpace(pStr))
			s, _ := strconv.Atoi(strings.TrimSpace(sStr))
			sf.DecimalPrecision = int32(p)
			sf.DecimalScale = int32(s)
		}
	} else if strings.HasPrefix(t, "fixed[") && strings.HasSuffix(t, "]") {
		n, _ := strconv.Atoi(strings.TrimSpace(t[len("fixed[") : len(t)-1]))
		sf.FixedLen = int32(n)
	}
}

// ParseTransform parses an Iceberg partition transform string such as
// "identity", "year", "month", "day", "hour", "bucket[16]", "truncate[4]", or "void".
func ParseTransform(raw string) (TransformKind, int) {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch s {
	case "identity":
		return TransformIdentity, 0
	case "year":
		return TransformYear, 0
	case "month":
		return TransformMonth, 0
	case "day":
		return TransformDay, 0
	case "hour":
		return TransformHour, 0
	case "void":
		return TransformVoid, 0
	}
	if strings.HasPrefix(s, "bucket[") && strings.HasSuffix(s, "]") {
		n, err := strconv.Atoi(strings.TrimSpace(s[len("bucket[") : len(s)-1]))
		if err == nil && n > 0 {
			return TransformBucket, n
		}
	}
	if strings.HasPrefix(s, "truncate[") && strings.HasSuffix(s, "]") {
		w, err := strconv.Atoi(strings.TrimSpace(s[len("truncate[") : len(s)-1]))
		if err == nil && w > 0 {
			return TransformTruncate, w
		}
	}

	return TransformUnknown, 0
}

// parseIcebergDefaultValue decodes an Iceberg v3 JSON single-value default per
// Iceberg Spec Appendix C (JSON Single-Value Serialization).
func parseIcebergDefaultValue(sf SchemaField, raw json.RawMessage) (*DefaultValue, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return &DefaultValue{IsNull: true, Kind: vec.KindNull}, nil
	}
	t := sf.Type
	switch {
	case t == "boolean":
		var b bool
		if err := json.Unmarshal(trimmed, &b); err != nil {
			return nil, err
		}

		return &DefaultValue{Kind: vec.KindBool, Bool: b}, nil
	case t == "int" || t == "long":
		var v int64
		if err := json.Unmarshal(trimmed, &v); err != nil {
			return nil, err
		}

		return &DefaultValue{Kind: vec.KindInt, Int: v}, nil
	case t == "float" || t == "double":
		var f float64
		if err := json.Unmarshal(trimmed, &f); err != nil {
			return nil, err
		}

		return &DefaultValue{Kind: vec.KindFloat, Float: f}, nil
	case t == "string" || t == "uuid" || t == "time":
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil, err
		}

		return &DefaultValue{Kind: vec.KindString, String: s}, nil
	case t == "binary" || strings.HasPrefix(t, "fixed["):
		var hexStr string
		if err := json.Unmarshal(trimmed, &hexStr); err != nil {
			return nil, err
		}
		if _, err := hex.DecodeString(hexStr); err != nil {
			return nil, err
		}

		return &DefaultValue{Kind: vec.KindString, String: strings.ToLower(hexStr)}, nil
	case t == "date":
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil, err
		}
		tm, err := time.Parse("2006-01-02", s)
		if err != nil {
			return nil, err
		}
		ns := tm.UTC().UnixNano()
		rfc := string(timestamp.AppendUnixRFC3339(nil, tm.UTC().Unix(), 0))

		return &DefaultValue{Kind: vec.KindString, String: rfc, UnixNanos: ns, HasUnixNanos: true}, nil
	case t == "timestamp" || t == "timestamptz" || t == "timestamp_ns" || t == "timestamptz_ns":
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil, err
		}
		tm, err := parseIcebergTimestampJSON(s)
		if err != nil {
			return nil, err
		}
		ns := tm.UTC().UnixNano()
		rfc := string(timestamp.AppendUnixRFC3339(nil, tm.UTC().Unix(), int64(tm.UTC().Nanosecond())))

		return &DefaultValue{Kind: vec.KindString, String: rfc, UnixNanos: ns, HasUnixNanos: true}, nil
	case strings.HasPrefix(t, "decimal("):
		var s string
		if trimmed[0] == '"' {
			if err := json.Unmarshal(trimmed, &s); err != nil {
				return nil, err
			}
		} else {
			s = string(trimmed)
		}
		if sf.DecimalScale == 0 {
			if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
				return &DefaultValue{Kind: vec.KindInt, Int: iv}, nil
			}
		} else if sf.DecimalPrecision > 0 && sf.DecimalPrecision <= parquetpage.MaxFloatDigits {
			if fv, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(fv) && !math.IsInf(fv, 0) {
				return &DefaultValue{Kind: vec.KindFloat, Float: fv}, nil
			}
		}

		return &DefaultValue{Kind: vec.KindString, String: s}, nil
	default:
		// Complex or unknown type: preserve JSON string representation.
		return &DefaultValue{Kind: vec.KindString, String: string(trimmed)}, nil
	}
}

func parseIcebergTimestampJSON(s string) (time.Time, error) {
	for _, layout := range []string{
		time.RFC3339Nano,
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
	} {
		if tm, err := time.Parse(layout, s); err == nil {
			return tm.UTC(), nil
		}
	}

	return time.Time{}, fmt.Errorf("invalid iceberg timestamp %q", s)
}

// --- Immutable Iceberg Metadata & Deletion Vector Cache ---

type cacheEntryKind uint8

const (
	entryTableMeta cacheEntryKind = iota + 1
	entryManifestList
	entryManifest
	entryPuffinFooter
	entryPuffinDV
	entryPosDeleteMap
)

type metaCacheKey struct {
	kind   cacheEntryKind
	uri    string
	offset int64
	length int64
}

type metaCacheItem struct {
	key      metaCacheKey
	val      any
	estBytes int64
}

// MetadataCache caches immutable Iceberg artifacts (parsed metadata.json,
// decoded manifest lists, decoded manifests, and decoded Puffin deletion
// vectors / positional delete maps) in a byte-bounded LRU backed by optional
// pkg/objstore/cache L1 RAM + NVMe tiers for raw immutable bytes.
type MetadataCache struct {
	mu       sync.Mutex
	maxBytes int64
	used     int64
	entries  map[metaCacheKey]*list.Element
	lru      *list.List
	l1       *cache.L1Cache
	l2       *cache.NVMeCache
}

// NewMetadataCache creates a MetadataCache bounded by maxBytes (default 32 MiB)
// optionally backed by l1 and l2 for raw immutable Iceberg metadata bytes.
func NewMetadataCache(maxBytes int64, l1 *cache.L1Cache, l2 *cache.NVMeCache) *MetadataCache {
	if maxBytes <= 0 {
		maxBytes = DefaultIcebergMetaCacheBytes
	}

	return &MetadataCache{
		maxBytes: maxBytes,
		entries:  make(map[metaCacheKey]*list.Element),
		lru:      list.New(),
		l1:       l1,
		l2:       l2,
	}
}

func (c *MetadataCache) get(k metaCacheKey) (any, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	elem, ok := c.entries[k]
	if ok {
		c.lru.MoveToFront(elem)
		val := elem.Value.(*metaCacheItem).val
		c.mu.Unlock()

		return val, true
	}
	c.mu.Unlock()

	return nil, false
}

func (c *MetadataCache) put(k metaCacheKey, val any, estBytes int64) {
	if c == nil || estBytes <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.entries[k]; ok {
		it := elem.Value.(*metaCacheItem)
		c.used -= it.estBytes
		it.val = val
		it.estBytes = estBytes
		c.used += estBytes
		c.lru.MoveToFront(elem)
	} else {
		elem = c.lru.PushFront(&metaCacheItem{key: k, val: val, estBytes: estBytes})
		c.entries[k] = elem
		c.used += estBytes
	}
	for c.used > c.maxBytes && c.lru.Len() > 1 {
		back := c.lru.Back()
		if back == nil {
			break
		}
		it := back.Value.(*metaCacheItem)
		delete(c.entries, it.key)
		c.lru.Remove(back)
		c.used -= it.estBytes
	}
}

// GetTableMetadata retrieves a parsed metadata.json document from the LRU.
func (c *MetadataCache) getTableMetadata(uri string) (*icebergTableMetadataFull, bool) {
	v, ok := c.get(metaCacheKey{kind: entryTableMeta, uri: uri})
	if !ok {
		return nil, false
	}

	return v.(*icebergTableMetadataFull), true
}

func (c *MetadataCache) putTableMetadata(uri string, doc *icebergTableMetadataFull, rawBytes int64) {
	c.put(metaCacheKey{kind: entryTableMeta, uri: uri}, doc, max(rawBytes*2, 4096))
}

func (c *MetadataCache) getManifestList(uri string) ([]manifestListRecord, bool) {
	v, ok := c.get(metaCacheKey{kind: entryManifestList, uri: uri})
	if !ok {
		return nil, false
	}

	return v.([]manifestListRecord), true
}

func (c *MetadataCache) putManifestList(uri string, recs []manifestListRecord, rawBytes int64) {
	c.put(metaCacheKey{kind: entryManifestList, uri: uri}, recs, max(rawBytes*2, 4096))
}

func (c *MetadataCache) getManifest(uri string, specID int32) (*decodedManifest, bool) {
	v, ok := c.get(metaCacheKey{kind: entryManifest, uri: uri, offset: int64(specID)})
	if !ok {
		return nil, false
	}

	return v.(*decodedManifest), true
}

func (c *MetadataCache) putManifest(uri string, specID int32, dm *decodedManifest, rawBytes int64) {
	c.put(metaCacheKey{kind: entryManifest, uri: uri, offset: int64(specID)}, dm, max(rawBytes*2, 4096))
}

func (c *MetadataCache) getPuffinFooter(uri string) (*parsedPuffinFooter, bool) {
	v, ok := c.get(metaCacheKey{kind: entryPuffinFooter, uri: uri})
	if !ok {
		return nil, false
	}

	return v.(*parsedPuffinFooter), true
}

func (c *MetadataCache) putPuffinFooter(uri string, footer *parsedPuffinFooter, estBytes int64) {
	c.put(metaCacheKey{kind: entryPuffinFooter, uri: uri}, footer, max(estBytes, 1024))
}

func (c *MetadataCache) getPuffinDV(uri string, off, length int64) (*goaring64.Bitmap, bool) {
	v, ok := c.get(metaCacheKey{kind: entryPuffinDV, uri: uri, offset: off, length: length})
	if !ok {
		return nil, false
	}

	return v.(*goaring64.Bitmap), true
}

func (c *MetadataCache) putPuffinDV(uri string, off, length int64, bm *goaring64.Bitmap) {
	est := int64(256)
	if bm != nil {
		est += int64(bm.MemSize())
	}
	c.put(metaCacheKey{kind: entryPuffinDV, uri: uri, offset: off, length: length}, bm, est)
}

func (c *MetadataCache) getPosDeleteMap(uri string) (map[string]*goaring64.Bitmap, bool) {
	v, ok := c.get(metaCacheKey{kind: entryPosDeleteMap, uri: uri})
	if !ok {
		return nil, false
	}

	return v.(map[string]*goaring64.Bitmap), true
}

func (c *MetadataCache) putPosDeleteMap(uri string, m map[string]*goaring64.Bitmap, rawBytes int64) {
	c.put(metaCacheKey{kind: entryPosDeleteMap, uri: uri}, m, max(rawBytes, 4096))
}

// getImmutableObject fetches an immutable Iceberg metadata/manifest object
// keyed by canonicalURI. Checks L1Cache -> NVMeCache (using 64 KiB
// ClassMetadata framed blocks) before falling back to store.GetObject, and
// admits fetched bytes into L1 + NVMe so warm queries incur 0 S3 GETs.
// A positive knownSize (manifest_length) avoids a HEAD. On success the
// caller must release len(raw) bytes after decoding the returned buffer.
func (c *MetadataCache) getImmutableObject(
	ctx context.Context,
	store objstore.Store,
	canonicalURI string,
	key string,
	budget *mem.Budget,
	knownSize int64,
) ([]byte, bool, error) {
	var l1 *cache.L1Cache
	var l2 *cache.NVMeCache
	if c != nil {
		l1, l2 = c.l1, c.l2
	}
	if l1 != nil || l2 != nil {
		raw, ok, err := readCachedFramedObject(ctx, l1, l2, canonicalURI, budget)
		if err != nil || ok {
			return raw, ok, err
		}
	}
	opts := objstore.GetOptions{Class: objstore.ClassMetadata}
	var size int64
	if budget.Limit() > 0 || budget.Parent().ElasticLimit() > 0 {
		// Reserve the immutable object's exact size before reading it. A
		// snapshot of remaining query bytes alone would allow concurrent
		// manifest reads to allocate against the same available capacity.
		size = knownSize
		if size <= 0 {
			meta, err := store.Head(ctx, key)
			if err != nil {
				return nil, false, err
			}
			size = meta.Size
			opts.IfMatchETag = meta.ETag
		}
		if size <= 0 {
			return nil, false, fmt.Errorf("catalog: invalid metadata object size %d for %q", size, key)
		}
		if size > math.MaxInt64-max(0, budget.Used()) {
			return nil, false, fmt.Errorf("catalog: oversized metadata object %q: %w", key, objstore.ErrObjectTooLarge)
		}
		if err := budget.Reserve(size, "iceberg.metadata"); err != nil {
			return nil, false, budget.Check(err)
		}
		opts.MaxBytes = size
	}
	raw, _, err := objstore.GetObject(ctx, store, key, opts)
	if err != nil {
		budget.Release(size)
		return nil, false, err
	}
	if size > 0 && int64(len(raw)) != size {
		budget.Release(size)
		return nil, false, fmt.Errorf("catalog: metadata object %q changed size: %w", key, objstore.ErrShortRead)
	}
	if size == 0 {
		if err := budget.Reserve(int64(len(raw)), "iceberg.metadata"); err != nil {
			return nil, false, budget.Check(err)
		}
	}
	if (l1 != nil || l2 != nil) && len(raw) > 0 && len(raw) <= maxCachedMeta {
		writeCachedFramedObject(l1, l2, canonicalURI, raw)
	}

	return raw, false, nil
}

// getImmutableRange fetches an exact byte range [off, off+length) of an
// immutable Iceberg object (such as a Puffin deletion-vector-v1 blob) via
// L1Cache -> NVMeCache -> store.GetRange.
func (c *MetadataCache) getImmutableRange(
	ctx context.Context,
	store objstore.Store,
	canonicalURI string,
	key string,
	off int64,
	length int64,
) ([]byte, bool, error) {
	if length <= 0 || off < 0 {
		return nil, false, fmt.Errorf("catalog: invalid byte range [%d, +%d)", off, length)
	}
	var l1 *cache.L1Cache
	var l2 *cache.NVMeCache
	if c != nil {
		l1, l2 = c.l1, c.l2
	}
	rangeURI := canonicalURI + "#r=" + strconv.FormatInt(off, 10) + "+" + strconv.FormatInt(length, 10)
	if l1 != nil || l2 != nil {
		if raw, ok, _ := readCachedFramedObject(ctx, l1, l2, rangeURI, nil); ok && int64(len(raw)) == length {
			return raw, true, nil
		}
	}
	buf := make([]byte, length)
	n, err := store.GetRange(ctx, key, objstore.ByteRange{
		Offset: off,
		Length: length,
	}, buf, objstore.GetOptions{Class: objstore.ClassMetadata})
	if err != nil {
		return nil, false, err
	}
	if int64(n) != length {
		return nil, false, fmt.Errorf("catalog: short range read %q [%d, +%d): got %d bytes: %w", canonicalURI, off, length, n, objstore.ErrShortRead)
	}
	raw := buf[:n]
	if (l1 != nil || l2 != nil) && len(raw) > 0 && len(raw) <= maxCachedMeta {
		writeCachedFramedObject(l1, l2, rangeURI, raw)
	}

	return raw, false, nil
}

func readCachedFramedObject(ctx context.Context, l1 *cache.L1Cache, l2 *cache.NVMeCache, canonicalURI string, budget *mem.Budget) ([]byte, bool, error) {
	lo, hi := cache.ComputeObjID("iceberg", canonicalURI, "immutable")
	slot := uint32(cache.MetaSlotBytes)
	blk0, ok := readCachedBlock(ctx, l1, l2, cache.NewBlockKey(lo, hi, 0, slot, objstore.ClassMetadata))
	if !ok || len(blk0) < icbgHeaderBytes {
		return nil, false, nil
	}
	if binary.LittleEndian.Uint32(blk0[0:4]) != icbgCacheMagic {
		return nil, false, nil
	}
	totalLen := int(binary.LittleEndian.Uint64(blk0[8:16]))
	if totalLen < 0 || totalLen > maxCachedMeta {
		return nil, false, nil
	}
	if err := budget.Reserve(int64(totalLen), "iceberg.metadata"); err != nil {
		return nil, false, budget.Check(err)
	}
	out := make([]byte, totalLen)
	firstCap := len(blk0) - icbgHeaderBytes
	copied := copy(out, blk0[icbgHeaderBytes:icbgHeaderBytes+min(totalLen, firstCap)])
	blkIdx := uint64(1)
	for copied < totalLen {
		off := blkIdx * uint64(slot)
		blk, ok := readCachedBlock(ctx, l1, l2, cache.NewBlockKey(lo, hi, off, slot, objstore.ClassMetadata))
		if !ok || len(blk) == 0 {
			budget.Release(int64(totalLen))
			return nil, false, nil
		}
		n := copy(out[copied:], blk)
		copied += n
		blkIdx++
	}

	return out, true, nil
}

func readCachedBlock(ctx context.Context, l1 *cache.L1Cache, l2 *cache.NVMeCache, key cache.BlockKey) ([]byte, bool) {
	if l1 != nil {
		if h, ok := l1.Get(key); ok {
			cp := bytes.Clone(h.Data)
			h.Release()

			return cp, true
		}
	}
	if l2 != nil {
		buf := make([]byte, key.Length)
		n, ok, err := l2.Get(ctx, key, buf)
		if err == nil && ok && n == int(key.Length) {
			if l1 != nil {
				if h, admitted := l1.Admit(key, buf, false); admitted {
					h.Release()
				}
			}

			return buf, true
		}
	}

	return nil, false
}

func writeCachedFramedObject(l1 *cache.L1Cache, l2 *cache.NVMeCache, canonicalURI string, raw []byte) {
	lo, hi := cache.ComputeObjID("iceberg", canonicalURI, "immutable")
	slot := cache.MetaSlotBytes
	buf := make([]byte, slot)
	binary.LittleEndian.PutUint32(buf[0:4], icbgCacheMagic)
	binary.LittleEndian.PutUint32(buf[4:8], 0)
	binary.LittleEndian.PutUint64(buf[8:16], uint64(len(raw)))

	written := copy(buf[icbgHeaderBytes:], raw)
	admitBlock(l1, l2, cache.NewBlockKey(lo, hi, 0, uint32(slot), objstore.ClassMetadata), buf)

	blkIdx := uint64(1)
	for written < len(raw) {
		clear(buf)
		n := copy(buf, raw[written:])
		written += n
		off := blkIdx * uint64(slot)
		admitBlock(l1, l2, cache.NewBlockKey(lo, hi, off, uint32(slot), objstore.ClassMetadata), buf)
		blkIdx++
	}
}

func admitBlock(l1 *cache.L1Cache, l2 *cache.NVMeCache, key cache.BlockKey, data []byte) {
	if l1 != nil {
		if h, admitted := l1.Admit(key, data, false); admitted {
			h.Release()
		}
	}
	if l2 != nil {
		l2.Admit(key, data)
	}
}
