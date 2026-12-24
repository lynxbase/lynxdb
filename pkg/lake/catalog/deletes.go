package catalog

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"strings"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/lynxbase/parquet-go/encoding/thrift"
	"github.com/lynxbase/parquet-go/format"
	"github.com/pierrec/lz4/v4"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// PuffinDeletionVectorBlobType is the Apache Iceberg v3 Puffin blob type
	// carrying a portable 64-bit Roaring bitmap of deleted row positions.
	PuffinDeletionVectorBlobType = "deletion-vector-v1"

	// Iceberg v3 deletion-vector-v1 binary magic bytes (0xD1D33964).
	dvMagic0 = 0xD1
	dvMagic1 = 0xD3
	dvMagic2 = 0x39
	dvMagic3 = 0x64
)

var (
	// ErrInvalidDeletionVector reports a corrupt or malformed Iceberg v3
	// Puffin deletion-vector-v1 payload (bad length, magic, CRC32, or Roaring64 bytes).
	ErrInvalidDeletionVector = errors.New("catalog: invalid deletion-vector-v1 payload")

	dvMagicBytes = [4]byte{dvMagic0, dvMagic1, dvMagic2, dvMagic3}
)

// ParseDeletionVectorV1 validates and decodes an Apache Iceberg v3
// deletion-vector-v1 blob payload into a *roaring64.Bitmap.
//
// Spec layout (iceberg.apache.org/puffin-spec/#deletion-vector-v1):
//   - 4-byte big-endian int32: length of (magic + roaring64 bytes)
//   - 4-byte magic: 0xD1 0xD3 0x39 0x64
//   - N-byte portable 64-bit Roaring bitmap
//   - 4-byte big-endian uint32: CRC-32 (IEEE) of (magic + roaring64 bytes)
func ParseDeletionVectorV1(blob []byte) (*roaring64.Bitmap, error) {
	if len(blob) < 4+4+4 {
		return nil, fmt.Errorf("%w: truncated blob (%d bytes)", ErrInvalidDeletionVector, len(blob))
	}
	payloadLen := int(binary.BigEndian.Uint32(blob[0:4]))
	if payloadLen < 4 || 4+payloadLen+4 > len(blob) {
		return nil, fmt.Errorf("%w: length %d out of range for %d-byte blob", ErrInvalidDeletionVector, payloadLen, len(blob))
	}
	payload := blob[4 : 4+payloadLen]
	if !bytes.Equal(payload[:4], dvMagicBytes[:]) {
		return nil, fmt.Errorf("%w: bad magic %x", ErrInvalidDeletionVector, payload[:4])
	}
	wantCRC := binary.BigEndian.Uint32(blob[4+payloadLen : 4+payloadLen+4])
	if gotCRC := crc32.ChecksumIEEE(payload); gotCRC != wantCRC {
		return nil, fmt.Errorf("%w: crc32 mismatch got %#x want %#x", ErrInvalidDeletionVector, gotCRC, wantCRC)
	}

	bm := roaring64.New()
	if _, err := bm.ReadFrom(bytes.NewReader(payload[4:])); err != nil {
		return nil, fmt.Errorf("%w: roaring64 decode: %v", ErrInvalidDeletionVector, err)
	}

	return bm, nil
}

// EncodeDeletionVectorV1 encodes bm into the Apache Iceberg v3 Puffin
// deletion-vector-v1 wire format (length + magic + portable Roaring64 + CRC32).
func EncodeDeletionVectorV1(bm *roaring64.Bitmap) ([]byte, error) {
	if bm == nil {
		bm = roaring64.New()
	}
	var rb bytes.Buffer
	if _, err := bm.WriteTo(&rb); err != nil {
		return nil, err
	}
	payloadLen := 4 + rb.Len()
	out := make([]byte, 4+payloadLen+4)
	binary.BigEndian.PutUint32(out[0:4], uint32(payloadLen))
	copy(out[4:8], dvMagicBytes[:])
	copy(out[8:4+payloadLen], rb.Bytes())
	crc := crc32.ChecksumIEEE(out[4 : 4+payloadLen])
	binary.BigEndian.PutUint32(out[4+payloadLen:], crc)

	return out, nil
}

// PuffinDeletionVectorEntry describes one deletion-vector-v1 blob to wrap in a
// Puffin (PFA1) container.
type PuffinDeletionVectorEntry struct {
	ReferencedDataFile string
	SnapshotID         int64
	SequenceNumber     int64
	Bitmap             *roaring64.Bitmap
}

// EncodePuffinDeletionVectors builds an Apache Iceberg v3 Puffin (PFA1) file
// containing one or more deletion-vector-v1 blobs, returning the file bytes and
// the per-blob (offset, length) coordinates.
func EncodePuffinDeletionVectors(entries []PuffinDeletionVectorEntry) (fileBytes []byte, offsets [][2]int64, err error) {
	var buf bytes.Buffer
	buf.WriteString(lxidx.PuffinMagic)

	blobs := make([]lxidx.PuffinBlobMetadata, 0, len(entries))
	offsets = make([][2]int64, 0, len(entries))

	for _, e := range entries {
		payload, err := EncodeDeletionVectorV1(e.Bitmap)
		if err != nil {
			return nil, nil, err
		}
		off := int64(buf.Len())
		buf.Write(payload)
		length := int64(len(payload))
		offsets = append(offsets, [2]int64{off, length})

		props := map[string]string{
			"referenced-data-file": e.ReferencedDataFile,
			"cardinality":          fmt.Sprintf("%d", e.Bitmap.GetCardinality()),
		}
		blobs = append(blobs, lxidx.PuffinBlobMetadata{
			Type:             PuffinDeletionVectorBlobType,
			SnapshotID:       e.SnapshotID,
			SequenceNumber:   e.SequenceNumber,
			Fields:           []int32{-1},
			Offset:           off,
			Length:           length,
			CompressionCodec: "none",
			Properties:       props,
		})
	}

	footerJSON, err := json.Marshal(lxidx.PuffinFileMetadata{Blobs: blobs})
	if err != nil {
		return nil, nil, err
	}
	buf.WriteString(lxidx.PuffinMagic)
	buf.Write(footerJSON)
	var tail [12]byte
	binary.LittleEndian.PutUint32(tail[0:4], uint32(len(footerJSON)))
	binary.LittleEndian.PutUint32(tail[4:8], 0)
	copy(tail[8:12], lxidx.PuffinMagic)
	buf.Write(tail[:])

	return buf.Bytes(), offsets, nil
}

// ReadPuffinDeletionVectors extracts all deletion-vector-v1 bitmaps keyed by
// their referenced-data-file URI from a Puffin (PFA1) file.
func ReadPuffinDeletionVectors(puffinBytes []byte, defaultBucket string) (map[string]*roaring64.Bitmap, error) {
	meta, err := lxidx.ParsePuffinFooter(puffinBytes)
	if err != nil {
		return nil, fmt.Errorf("catalog: parse puffin footer: %w", err)
	}
	out := make(map[string]*roaring64.Bitmap)
	for _, b := range meta.Blobs {
		if b.Type != PuffinDeletionVectorBlobType {
			continue
		}
		if b.Offset < 4 || b.Length <= 0 || b.Offset+b.Length > int64(len(puffinBytes)) {
			return nil, fmt.Errorf("%w: blob [%d,+%d) out of bounds", ErrInvalidDeletionVector, b.Offset, b.Length)
		}
		raw := puffinBytes[b.Offset : b.Offset+b.Length]
		if b.CompressionCodec == "lz4" {
			zr := lz4.NewReader(bytes.NewReader(raw))
			dec, err := io.ReadAll(io.LimitReader(zr, 64<<20))
			if err != nil {
				return nil, fmt.Errorf("%w: lz4 decompress: %v", ErrInvalidDeletionVector, err)
			}
			raw = dec
		} else if b.CompressionCodec != "" && b.CompressionCodec != "none" {
			return nil, fmt.Errorf("%w: unsupported codec %q", ErrInvalidDeletionVector, b.CompressionCodec)
		}
		bm, err := ParseDeletionVectorV1(raw)
		if err != nil {
			return nil, err
		}
		ref := b.Properties["referenced-data-file"]
		if ref == "" {
			continue
		}
		canon := canonicalIcebergPath(ref, defaultBucket)
		if existing := out[canon]; existing != nil {
			existing.Or(bm)
		} else {
			out[canon] = bm
		}
	}

	return out, nil
}

func (c *IcebergCatalog) attachDeletes(
	ctx context.Context,
	bucket string,
	files []LakeFile,
	deleteFiles []rawDeleteFile,
	statsFiles []icebergStatsFile,
	snapshotID int64,
) error {
	if len(files) == 0 {
		return nil
	}
	fileIdxByURI := make(map[string]int, len(files))
	for i := range files {
		fileIdxByURI[files[i].URI] = i
	}

	// 1. Process delete manifest entries (positional Parquet, Puffin DV, equality Parquet).
	for _, df := range deleteFiles {
		if err := ctx.Err(); err != nil {
			return err
		}
		switch df.content {
		case icebergFileContentPosDeletes:
			if df.fileFormat == "PUFFIN" || df.contentSizeInBytes > 0 || strings.HasSuffix(strings.ToLower(df.filePath), ".puffin") {
				if err := c.applyPuffinDVEntry(ctx, bucket, df, files, fileIdxByURI); err != nil {
					return err
				}
			} else {
				if err := c.applyPositionalDeleteParquet(ctx, bucket, df, files, fileIdxByURI); err != nil {
					return err
				}
			}
		case icebergFileContentEqDeletes:
			if err := c.applyEqualityDeleteParquet(ctx, bucket, df, files); err != nil {
				return err
			}
		}
	}

	// 2. Also inspect snapshot statistics Puffin files for deletion-vector-v1 blobs.
	for _, sf := range statsFiles {
		if sf.SnapshotID != snapshotID || sf.StatisticsPath == "" {
			continue
		}
		hasDV := false
		for _, bm := range sf.BlobMetadata {
			if bm.Type == PuffinDeletionVectorBlobType {
				hasDV = true

				break
			}
		}
		if !hasDV {
			continue
		}
		_, key, err := objectKeyFromURI(sf.StatisticsPath, bucket, c.KeyPrefix)
		if err != nil {
			return err
		}
		raw, _, err := objstore.GetObject(ctx, c.Store, key, objstore.GetOptions{})
		if err != nil {
			return fmt.Errorf("catalog: read puffin stats %q: %w", sf.StatisticsPath, err)
		}
		dvs, err := ReadPuffinDeletionVectors(raw, bucket)
		if err != nil {
			return err
		}
		for uri, bm := range dvs {
			if idx, ok := fileIdxByURI[uri]; ok {
				mergeDeleteBitmap(&files[idx].PositionalDeletes, bm)
			}
		}
	}

	return nil
}

func (c *IcebergCatalog) applyPuffinDVEntry(
	ctx context.Context,
	bucket string,
	df rawDeleteFile,
	files []LakeFile,
	fileIdxByURI map[string]int,
) error {
	_, key, err := objectKeyFromURI(df.filePath, bucket, c.KeyPrefix)
	if err != nil {
		return err
	}

	// Fast ranged fetch when manifest specifies content_offset & content_size_in_bytes.
	if df.contentSizeInBytes > 0 && df.referencedDataFile != "" {
		idx, ok := fileIdxByURI[df.referencedDataFile]
		if !ok || df.sequenceNumber < files[idx].SequenceNumber {
			return nil
		}
		buf := make([]byte, df.contentSizeInBytes)
		n, err := c.Store.GetRange(ctx, key, objstore.ByteRange{
			Offset: df.contentOffset,
			Length: df.contentSizeInBytes,
		}, buf, objstore.GetOptions{})
		if err != nil {
			return fmt.Errorf("catalog: read puffin dv %q: %w", df.filePath, err)
		}
		bm, err := ParseDeletionVectorV1(buf[:n])
		if err != nil {
			return fmt.Errorf("catalog: parse puffin dv %q: %w", df.filePath, err)
		}
		mergeDeleteBitmap(&files[idx].PositionalDeletes, bm)

		return nil
	}

	raw, _, err := objstore.GetObject(ctx, c.Store, key, objstore.GetOptions{})
	if err != nil {
		return fmt.Errorf("catalog: read puffin file %q: %w", df.filePath, err)
	}
	dvs, err := ReadPuffinDeletionVectors(raw, bucket)
	if err != nil {
		return fmt.Errorf("catalog: parse puffin file %q: %w", df.filePath, err)
	}
	for uri, bm := range dvs {
		idx, ok := fileIdxByURI[uri]
		if !ok || df.sequenceNumber < files[idx].SequenceNumber {
			continue
		}
		mergeDeleteBitmap(&files[idx].PositionalDeletes, bm)
	}

	return nil
}

func (c *IcebergCatalog) applyPositionalDeleteParquet(
	ctx context.Context,
	bucket string,
	df rawDeleteFile,
	files []LakeFile,
	fileIdxByURI map[string]int,
) error {
	_, key, err := objectKeyFromURI(df.filePath, bucket, c.KeyPrefix)
	if err != nil {
		return err
	}
	raw, _, err := objstore.GetObject(ctx, c.Store, key, objstore.GetOptions{})
	if err != nil {
		return fmt.Errorf("catalog: read positional delete file %q: %w", df.filePath, err)
	}

	fileMeta, schema, err := parseParquetBytes(raw)
	if err != nil {
		return fmt.Errorf("catalog: parse positional delete parquet %q: %w", df.filePath, err)
	}

	// Iceberg positional delete schema: file_path (field ID 2147483546) and pos (field ID 2147483545).
	pathLeaf, okPath := schema.LeafByFieldID(2147483546)
	if !okPath {
		if n, ok := schema.ByPath("file_path"); ok && n.Leaf != nil {
			pathLeaf = n.Leaf
			okPath = true
		}
	}
	posLeaf, okPos := schema.LeafByFieldID(2147483545)
	if !okPos {
		if n, ok := schema.ByPath("pos"); ok && n.Leaf != nil {
			posLeaf = n.Leaf
			okPos = true
		}
	}
	if !okPath || !okPos {
		return fmt.Errorf("catalog: positional delete file %q missing file_path/pos columns", df.filePath)
	}

	src := &memPartSource{data: raw}
	reader := parquetpage.NewReader(src, schema, parquetpage.DecodeOptions{BinaryAsString: true})
	defer reader.Close()
	sc := parquetpage.NewDecodeScratch(nil)
	defer sc.Close()

	var pathCol, posCol vec.Column
	for rgIdx := range fileMeta.RowGroups {
		rg := &fileMeta.RowGroups[rgIdx]
		if rg.NumRows <= 0 {
			continue
		}
		spans, err := synthesizeDeleteSpans(raw, rg, uint32(rgIdx), []*parquetpage.Leaf{pathLeaf, posLeaf})
		if err != nil {
			return fmt.Errorf("catalog: positional delete %q rg %d: %w", df.filePath, rgIdx, err)
		}
		rows := make([]uint32, rg.NumRows)
		for i := range rows {
			rows[i] = uint32(i)
		}
		if _, err := reader.DecodeColumnsWithScratch(ctx, sc, spans, rows, []*vec.Column{&pathCol, &posCol}); err != nil {
			return fmt.Errorf("catalog: decode positional delete %q rg %d: %w", df.filePath, rgIdx, err)
		}
		for i := range int(rg.NumRows) {
			if !pathCol.IsValid(i) || !posCol.IsValid(i) {
				continue
			}
			targetURI := canonicalIcebergPath(string(pathCol.Bytes(i)), bucket)
			idx, ok := fileIdxByURI[targetURI]
			if !ok {
				continue
			}
			// Iceberg spec: positional delete applies if deleteSeq >= dataSeq.
			if df.sequenceNumber < files[idx].SequenceNumber {
				continue
			}
			pos := posCol.Ints[i]
			if pos < 0 {
				continue
			}
			if files[idx].PositionalDeletes == nil {
				files[idx].PositionalDeletes = roaring64.New()
			}
			files[idx].PositionalDeletes.Add(uint64(pos))
		}
	}

	return nil
}

func (c *IcebergCatalog) applyEqualityDeleteParquet(
	ctx context.Context,
	bucket string,
	df rawDeleteFile,
	files []LakeFile,
) error {
	// Identify data files whose SequenceNumber < df.sequenceNumber (strictly less
	// per Apache Iceberg v2/v3 equality delete semantics).
	var affected []int
	for i := range files {
		if df.sequenceNumber > files[i].SequenceNumber {
			affected = append(affected, i)
		}
	}
	if len(affected) == 0 {
		return nil
	}

	_, key, err := objectKeyFromURI(df.filePath, bucket, c.KeyPrefix)
	if err != nil {
		return err
	}
	raw, _, err := objstore.GetObject(ctx, c.Store, key, objstore.GetOptions{})
	if err != nil {
		return fmt.Errorf("catalog: read equality delete file %q: %w", df.filePath, err)
	}
	fileMeta, schema, err := parseParquetBytes(raw)
	if err != nil {
		return fmt.Errorf("catalog: parse equality delete parquet %q: %w", df.filePath, err)
	}

	eqIDs := df.equalityIDs
	leaves := make([]*parquetpage.Leaf, 0, len(eqIDs))
	resolvedIDs := make([]int32, 0, len(eqIDs))
	if len(eqIDs) > 0 {
		for _, fid := range eqIDs {
			if lf, ok := schema.LeafByFieldID(fid); ok {
				leaves = append(leaves, lf)
				resolvedIDs = append(resolvedIDs, fid)
			}
		}
	} else {
		for _, lf := range schema.Leaves() {
			if lf.FieldID > 0 {
				leaves = append(leaves, lf)
				resolvedIDs = append(resolvedIDs, lf.FieldID)
			}
		}
	}
	if len(leaves) == 0 {
		return fmt.Errorf("catalog: equality delete file %q has no resolvable equality columns", df.filePath)
	}

	src := &memPartSource{data: raw}
	reader := parquetpage.NewReader(src, schema, parquetpage.DecodeOptions{BinaryAsString: true})
	defer reader.Close()
	sc := parquetpage.NewDecodeScratch(nil)
	defer sc.Close()

	outCols := make([]*vec.Column, len(leaves))
	for i := range outCols {
		outCols[i] = &vec.Column{}
	}

	var eqRows [][]EqualityValue
	for rgIdx := range fileMeta.RowGroups {
		rg := &fileMeta.RowGroups[rgIdx]
		if rg.NumRows <= 0 {
			continue
		}
		spans, err := synthesizeDeleteSpans(raw, rg, uint32(rgIdx), leaves)
		if err != nil {
			return fmt.Errorf("catalog: equality delete %q rg %d: %w", df.filePath, rgIdx, err)
		}
		rows := make([]uint32, rg.NumRows)
		for i := range rows {
			rows[i] = uint32(i)
		}
		if _, err := reader.DecodeColumnsWithScratch(ctx, sc, spans, rows, outCols); err != nil {
			return fmt.Errorf("catalog: decode equality delete %q rg %d: %w", df.filePath, rgIdx, err)
		}
		for r := range int(rg.NumRows) {
			tuple := make([]EqualityValue, len(outCols))
			for ci, col := range outCols {
				tuple[ci] = equalityValueFromCol(col, r)
			}
			eqRows = append(eqRows, tuple)
		}
	}

	eqSet := EqualityDeleteSet{
		SequenceNumber: df.sequenceNumber,
		FieldIDs:       resolvedIDs,
		Rows:           eqRows,
	}

	for _, idx := range affected {
		f := &files[idx]
		f.HasEqualityDeletes = true
		f.EqualityDeleteSets = append(f.EqualityDeleteSets, eqSet)
		for _, fid := range resolvedIDs {
			if !slices.Contains(f.EqualityDeleteCols, fid) {
				f.EqualityDeleteCols = append(f.EqualityDeleteCols, fid)
			}
		}
	}

	return nil
}

func equalityValueFromCol(col *vec.Column, row int) EqualityValue {
	if col == nil || !col.IsValid(row) {
		return EqualityValue{IsNull: true, Kind: EqKindNull}
	}
	switch col.Kind {
	case vec.KindBool:
		return EqualityValue{Kind: EqKindBool, Bool: col.Bools.Get(row)}
	case vec.KindInt:
		return EqualityValue{Kind: EqKindInt, Int: col.Ints[row]}
	case vec.KindFloat:
		return EqualityValue{Kind: EqKindFloat, Float: col.Floats[row]}
	case vec.KindString, vec.KindVariant:
		return EqualityValue{Kind: EqKindString, String: string(col.Bytes(row))}
	default:
		return EqualityValue{IsNull: true, Kind: EqKindNull}
	}
}

func parseParquetBytes(raw []byte) (*format.FileMetaData, *parquetpage.Schema, error) {
	if len(raw) < 12 || string(raw[len(raw)-4:]) != "PAR1" {
		return nil, nil, errors.New("not a valid parquet file")
	}
	footerLen := int(binary.LittleEndian.Uint32(raw[len(raw)-8 : len(raw)-4]))
	if footerLen <= 0 || footerLen+8 > len(raw) {
		return nil, nil, errors.New("invalid parquet footer length")
	}
	footerBytes := raw[len(raw)-8-footerLen : len(raw)-8]
	var proto thrift.CompactProtocol
	meta := new(format.FileMetaData)
	if err := thrift.NewDecoder(proto.NewReaderFromBytes(footerBytes)).Decode(meta); err != nil {
		return nil, nil, err
	}
	schema, err := parquetpage.SchemaFromFileMetaData(meta, true)
	if err != nil {
		return nil, nil, err
	}

	return meta, schema, nil
}

func synthesizeDeleteSpans(raw []byte, rg *format.RowGroup, rgIdx uint32, leaves []*parquetpage.Leaf) ([]lxidx.PageSpan, error) {
	var scan parquetpage.ScanScratch
	defer scan.Close()

	spans := make([]lxidx.PageSpan, len(leaves))
	for i, lf := range leaves {
		if int(lf.ColIdx) >= len(rg.Columns) {
			return nil, fmt.Errorf("leaf %d out of row group columns (%d)", lf.ColIdx, len(rg.Columns))
		}
		colMeta := &rg.Columns[lf.ColIdx].MetaData
		off, length, err := parquetpage.ChunkByteRange(colMeta)
		if err != nil {
			return nil, err
		}
		if off < 0 || off+length > int64(len(raw)) {
			return nil, errors.New("column chunk out of file bounds")
		}
		cm, err := parquetpage.SynthesizeChunkFromBytes(raw[off:off+length], uint64(off), colMeta, lf.MaxRepLevel, nil, &scan)
		if err != nil {
			return nil, err
		}
		cm.RowGroupIdx = rgIdx
		cm.LeafColIdx = lf.ColIdx
		spans[i] = cm.PageSpan()
	}

	return spans, nil
}

// memPartSource is a zero-copy DirectPartSource over an in-memory byte slice.
type memPartSource struct {
	data []byte
}

var _ part.DirectPartSource = (*memPartSource)(nil)

func (m *memPartSource) ID() part.PartID                                  { return part.PartID{Size: int64(len(m.data))} }
func (m *memPartSource) Size() int64                                      { return int64(len(m.data)) }
func (m *memPartSource) IOPolicy() part.IOPolicy                          { return part.LocalIOPolicy() }
func (m *memPartSource) Close() error                                     { return nil }
func (m *memPartSource) DirectData() []byte                               { return m.data }
func (m *memPartSource) DirectBlocks() []byte                             { return nil }
func (m *memPartSource) Advise(_, _ int)                                  {}
func (m *memPartSource) PrefetchRanges(context.Context, []part.ByteRange) {}
func (m *memPartSource) PinRange(_ context.Context, off, length int64) (part.SectionView, error) {
	if off < 0 || length < 0 || off+length > int64(len(m.data)) {
		return part.SectionView{}, part.ErrCorrupt
	}

	return part.SectionView{Data: m.data[off : off+length]}, nil
}
func (m *memPartSource) PinTail(_ context.Context, hint part.TailHint) (part.SectionView, int64, int64, error) {
	n := int64(len(m.data))
	spec := hint.SpeculativeBytes
	if spec <= 0 || spec > n {
		spec = n
	}

	return part.SectionView{Data: m.data[n-spec:]}, n - spec, n, nil
}
