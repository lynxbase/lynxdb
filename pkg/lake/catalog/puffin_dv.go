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
	"strconv"
	"strings"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/pierrec/lz4/v4"

	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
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

	// Minimum deletion-vector-v1 frame size: 4-byte length + 4-byte magic + 4-byte CRC32.
	minDVFrameBytes = 4 + 4 + 4

	// Maximum decompressed size of an LZ4-compressed deletion-vector-v1 Puffin blob.
	maxDecompressedDVBytes = 64 << 20

	// Puffin container constants matching the Puffin v1 spec.
	puffinMagicBytesLen        = 4
	puffinMinContainerBytes    = 4 + 4 + 12
	puffinSpeculativeTailBytes = 64 << 10
)

var (
	// ErrInvalidDeletionVector reports a corrupt or malformed Iceberg v3
	// Puffin deletion-vector-v1 payload (bad length, magic, CRC32, Roaring64 bytes,
	// or manifest/footer metadata mismatch).
	ErrInvalidDeletionVector = errors.New("catalog: invalid deletion-vector-v1 payload")

	dvMagicBytes = [4]byte{dvMagic0, dvMagic1, dvMagic2, dvMagic3}
)

type puffinBlobRangeKey struct {
	offset int64
	length int64
}

type parsedPuffinBlob struct {
	blobType       string
	codec          string
	refRaw         string
	refCanon       string // pre-canonicalized when refRaw carries an explicit scheme
	cardinality    int64
	hasCardinality bool
	cardErr        error
}

type parsedPuffinFooter struct {
	footerStart int64
	byRange     map[puffinBlobRangeKey]parsedPuffinBlob
}

type localPuffinFooterEntry struct {
	footer  *parsedPuffinFooter
	tailBuf []byte
	tailOff int64
}

func buildParsedPuffinFooter(meta lxidx.PuffinFileMetadata, footerStart int64) (*parsedPuffinFooter, error) {
	byRange := make(map[puffinBlobRangeKey]parsedPuffinBlob, len(meta.Blobs))
	for _, b := range meta.Blobs {
		if b.Type == PuffinDeletionVectorBlobType {
			if b.Offset < puffinMagicBytesLen || b.Length < minDVFrameBytes ||
				b.Offset > footerStart || b.Length > footerStart-b.Offset {
				return nil, fmt.Errorf("%w: puffin footer blob [%d,+%d) out of bounds (footer_start=%d)",
					ErrInvalidDeletionVector, b.Offset, b.Length, footerStart)
			}
		}
		key := puffinBlobRangeKey{offset: b.Offset, length: b.Length}
		if _, dup := byRange[key]; dup {
			return nil, fmt.Errorf("%w: duplicate puffin footer blob range [%d,+%d)",
				ErrInvalidDeletionVector, b.Offset, b.Length)
		}
		refRaw := b.Properties["referenced-data-file"]
		var refCanon string
		if strings.Contains(refRaw, "://") {
			refCanon = canonicalIcebergURI(refRaw, "")
		}
		card, hasCard, cardErr := parseFooterCardinality(b.Properties)
		byRange[key] = parsedPuffinBlob{
			blobType:       b.Type,
			codec:          b.CompressionCodec,
			refRaw:         refRaw,
			refCanon:       refCanon,
			cardinality:    card,
			hasCardinality: hasCard,
			cardErr:        cardErr,
		}
	}

	return &parsedPuffinFooter{
		footerStart: footerStart,
		byRange:     byRange,
	}, nil
}

// ParseDeletionVectorV1 validates and decodes an Apache Iceberg v3
// deletion-vector-v1 blob payload into a *roaring64.Bitmap.
//
// Spec layout (iceberg.apache.org/puffin-spec/#deletion-vector-v1):
//   - 4-byte big-endian uint32: length of (magic + roaring64 bytes)
//   - 4-byte magic: 0xD1 0xD3 0x39 0x64
//   - N-byte portable 64-bit Roaring bitmap
//   - 4-byte big-endian uint32: CRC-32 (IEEE) of (magic + roaring64 bytes)
func ParseDeletionVectorV1(blob []byte) (*roaring64.Bitmap, error) {
	if len(blob) < minDVFrameBytes {
		return nil, fmt.Errorf("%w: truncated blob (%d bytes)", ErrInvalidDeletionVector, len(blob))
	}
	payloadLen := uint64(binary.BigEndian.Uint32(blob[0:4]))
	if payloadLen < 4 || payloadLen+8 != uint64(len(blob)) {
		return nil, fmt.Errorf("%w: frame length %d does not match %d-byte blob", ErrInvalidDeletionVector, payloadLen+8, len(blob))
	}
	payload := blob[4 : 4+payloadLen]
	if !bytes.Equal(payload[:4], dvMagicBytes[:]) {
		return nil, fmt.Errorf("%w: bad magic %x", ErrInvalidDeletionVector, payload[:4])
	}
	wantCRC := binary.BigEndian.Uint32(blob[4+payloadLen : 4+payloadLen+4])
	if gotCRC := crc32.ChecksumIEEE(payload); gotCRC != wantCRC {
		return nil, fmt.Errorf("%w: crc32 mismatch got %#x want %#x", ErrInvalidDeletionVector, gotCRC, wantCRC)
	}

	roaringBytes := payload[4:]
	bm := roaring64.New()
	r := bytes.NewReader(roaringBytes)
	n, err := bm.ReadFrom(r)
	if err != nil {
		return nil, fmt.Errorf("%w: roaring64 decode: %v", ErrInvalidDeletionVector, err)
	}
	if n != int64(len(roaringBytes)) || r.Len() != 0 {
		return nil, fmt.Errorf("%w: roaring64 trailing bytes (%d unread)", ErrInvalidDeletionVector, r.Len())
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

func decodePuffinDVBlob(raw []byte, codec string) (*roaring64.Bitmap, error) {
	switch codec {
	case "", "none":
	case "lz4":
		zr := lz4.NewReader(bytes.NewReader(raw))
		dec, err := io.ReadAll(io.LimitReader(zr, maxDecompressedDVBytes+1))
		if err != nil {
			return nil, fmt.Errorf("%w: lz4 decompress: %v", ErrInvalidDeletionVector, err)
		}
		if len(dec) > maxDecompressedDVBytes {
			return nil, fmt.Errorf("%w: lz4 payload exceeds %d bytes", ErrInvalidDeletionVector, maxDecompressedDVBytes)
		}
		raw = dec
	default:
		return nil, fmt.Errorf("%w: unsupported codec %q", ErrInvalidDeletionVector, codec)
	}

	return ParseDeletionVectorV1(raw)
}

func parseFooterCardinality(props map[string]string) (val int64, present bool, err error) {
	cardStr, ok := props["cardinality"]
	if !ok {
		return 0, false, nil
	}
	v, perr := strconv.ParseInt(strings.TrimSpace(cardStr), 10, 64)
	if perr != nil || v < 0 {
		return 0, true, fmt.Errorf("%w: invalid puffin footer cardinality %q", ErrInvalidDeletionVector, cardStr)
	}

	return v, true, nil
}

// ReadPuffinDeletionVectors extracts and validates all deletion-vector-v1
// bitmaps keyed by their referenced-data-file URI from a Puffin (PFA1) file.
func ReadPuffinDeletionVectors(puffinBytes []byte, defaultBucket string) (map[string]*roaring64.Bitmap, error) {
	if len(puffinBytes) < puffinMinContainerBytes || string(puffinBytes[:puffinMagicBytesLen]) != lxidx.PuffinMagic {
		return nil, fmt.Errorf("%w: invalid puffin header", ErrInvalidDeletionVector)
	}
	meta, footerStart, err := lxidx.ParsePuffinFooterFromTail(puffinBytes, 0, int64(len(puffinBytes)))
	if err != nil {
		return nil, fmt.Errorf("%w: parse puffin footer: %v", ErrInvalidDeletionVector, err)
	}
	out := make(map[string]*roaring64.Bitmap)
	for _, b := range meta.Blobs {
		if b.Type != PuffinDeletionVectorBlobType {
			continue
		}
		if b.Offset < puffinMagicBytesLen || b.Length < minDVFrameBytes ||
			b.Offset > footerStart || b.Length > footerStart-b.Offset {
			return nil, fmt.Errorf("%w: blob [%d,+%d) out of bounds", ErrInvalidDeletionVector, b.Offset, b.Length)
		}
		ref := b.Properties["referenced-data-file"]
		if ref == "" {
			return nil, fmt.Errorf("%w: deletion-vector-v1 blob at [%d,+%d) missing referenced-data-file", ErrInvalidDeletionVector, b.Offset, b.Length)
		}
		canon := canonicalIcebergURI(ref, defaultBucket)
		if _, dup := out[canon]; dup {
			return nil, fmt.Errorf("%w: duplicate deletion-vector-v1 blob for %q", ErrInvalidDeletionVector, canon)
		}
		bm, err := decodePuffinDVBlob(puffinBytes[b.Offset:b.Offset+b.Length], b.CompressionCodec)
		if err != nil {
			return nil, err
		}
		footerCard, hasCard, err := parseFooterCardinality(b.Properties)
		if err != nil {
			return nil, err
		}
		if hasCard && bm.GetCardinality() != uint64(footerCard) {
			return nil, fmt.Errorf("%w: puffin blob cardinality %d != footer cardinality %d for %q",
				ErrInvalidDeletionVector, bm.GetCardinality(), footerCard, canon)
		}
		out[canon] = bm
	}

	return out, nil
}

// LoadDeletionVector loads and verifies a single Iceberg v3 Puffin
// deletion-vector-v1 blob into a *roaring64.Bitmap. It validates the blob
// coordinates, target data file reference, exact frame length, CRC32, decoded
// cardinality, and row-position bounds against both the manifest metadata and
// the Puffin footer (cached by immutable object identity).
func LoadDeletionVector(
	ctx context.Context,
	store objstore.Store,
	bucket string,
	keyPrefix string,
	metaCache *MetadataCache,
	dv *DeletionVectorRef,
	budget *mem.Budget,
) (*roaring64.Bitmap, error) {
	return loadDeletionVectorWithFooters(ctx, store, bucket, keyPrefix, metaCache, nil, dv, budget)
}

func loadDeletionVectorWithFooters(
	ctx context.Context,
	store objstore.Store,
	bucket string,
	keyPrefix string,
	metaCache *MetadataCache,
	localFooters map[string]localPuffinFooterEntry,
	dv *DeletionVectorRef,
	budget *mem.Budget,
) (*roaring64.Bitmap, error) {
	if dv == nil {
		return nil, nil
	}
	if dv.FilePath == "" {
		return nil, fmt.Errorf("%w: empty puffin file path", ErrInvalidDeletionVector)
	}
	if dv.Cardinality < 0 {
		return nil, fmt.Errorf("%w: negative cardinality %d for %q", ErrInvalidDeletionVector, dv.Cardinality, dv.FilePath)
	}
	if dv.ContentOffset < 0 || dv.ContentSizeInBytes < 0 {
		return nil, fmt.Errorf("%w: negative range [%d,+%d) for %q", ErrInvalidDeletionVector, dv.ContentOffset, dv.ContentSizeInBytes, dv.FilePath)
	}
	if dv.ContentOffset > 0 && dv.ContentSizeInBytes == 0 {
		return nil, fmt.Errorf("%w: content_offset %d set without content_size_in_bytes for %q", ErrInvalidDeletionVector, dv.ContentOffset, dv.FilePath)
	}
	if dv.ReferencedDataFile == "" {
		return nil, fmt.Errorf("%w: missing referenced_data_file for %q", ErrInvalidDeletionVector, dv.FilePath)
	}

	canonURI := canonicalIcebergURI(dv.FilePath, bucket)
	canonRef := canonicalIcebergURI(dv.ReferencedDataFile, bucket)

	// Ranged fast path (standard Iceberg v3 manifest DV with explicit offset & size).
	if dv.ContentSizeInBytes > 0 {
		if dv.ContentOffset < puffinMagicBytesLen || dv.ContentSizeInBytes < minDVFrameBytes {
			return nil, fmt.Errorf("%w: invalid blob range [%d,+%d) for %q",
				ErrInvalidDeletionVector, dv.ContentOffset, dv.ContentSizeInBytes, dv.FilePath)
		}
		if dv.FileSizeBytes > 0 && (dv.ContentOffset > dv.FileSizeBytes || dv.ContentSizeInBytes > dv.FileSizeBytes-dv.ContentOffset) {
			return nil, fmt.Errorf("%w: blob range [%d,+%d) exceeds file size %d for %q",
				ErrInvalidDeletionVector, dv.ContentOffset, dv.ContentSizeInBytes, dv.FileSizeBytes, dv.FilePath)
		}

		footer, tailBuf, tailOff, key, err := loadPuffinFooter(ctx, store, dv.FilePath, canonURI, bucket, keyPrefix, dv.FileSizeBytes, metaCache, localFooters)
		if err != nil {
			return nil, fmt.Errorf("catalog: load puffin footer %q: %w", dv.FilePath, err)
		}

		blobMeta, err := validateDVAgainstFooter(footer, dv, canonRef, bucket)
		if err != nil {
			return nil, fmt.Errorf("catalog: puffin dv %q: %w", dv.FilePath, err)
		}

		var bm *roaring64.Bitmap
		var hit bool
		if metaCache != nil {
			bm, hit = metaCache.getPuffinDV(canonURI, dv.ContentOffset, dv.ContentSizeInBytes)
		}
		if !hit {
			var raw []byte
			if len(tailBuf) > 0 && dv.ContentOffset >= tailOff && dv.ContentOffset+dv.ContentSizeInBytes <= tailOff+int64(len(tailBuf)) {
				rel := dv.ContentOffset - tailOff
				raw = tailBuf[rel : rel+dv.ContentSizeInBytes]
			} else {
				if key == "" {
					_, key, err = storeKeyFromURI(dv.FilePath, bucket, keyPrefix)
					if err != nil {
						return nil, err
					}
				}
				raw, _, err = metaCache.getImmutableRange(ctx, store, canonURI, key, dv.ContentOffset, dv.ContentSizeInBytes)
				if err != nil {
					if errors.Is(err, objstore.ErrShortRead) {
						return nil, fmt.Errorf("%w: read puffin dv %q [%d,+%d): %v",
							ErrInvalidDeletionVector, dv.FilePath, dv.ContentOffset, dv.ContentSizeInBytes, err)
					}

					return nil, fmt.Errorf("catalog: read puffin dv %q [%d,+%d): %w", dv.FilePath, dv.ContentOffset, dv.ContentSizeInBytes, err)
				}
			}
			bm, err = decodePuffinDVBlob(raw, blobMeta.codec)
			if err != nil {
				return nil, fmt.Errorf("catalog: parse puffin dv %q: %w", dv.FilePath, err)
			}
			if err := validateDecodedDV(bm, dv, true); err != nil {
				return nil, fmt.Errorf("catalog: validate puffin dv %q: %w", dv.FilePath, err)
			}
			if metaCache != nil {
				metaCache.putPuffinDV(canonURI, dv.ContentOffset, dv.ContentSizeInBytes, bm)
			}

			return bm, nil
		}

		if err := validateDecodedDV(bm, dv, true); err != nil {
			return nil, fmt.Errorf("catalog: validate puffin dv %q: %w", dv.FilePath, err)
		}

		return bm, nil
	}

	// Fallback when statistics metadata omits content_offset/content_size_in_bytes.
	_, key, err := storeKeyFromURI(dv.FilePath, bucket, keyPrefix)
	if err != nil {
		return nil, err
	}
	raw, _, err := metaCache.getImmutableObject(ctx, store, canonURI, key, budget, dv.FileSizeBytes)
	if err != nil {
		return nil, fmt.Errorf("catalog: read puffin file %q: %w", dv.FilePath, err)
	}
	defer budget.Release(int64(len(raw)))

	dvs, err := ReadPuffinDeletionVectors(raw, bucket)
	if err != nil {
		return nil, fmt.Errorf("catalog: parse puffin file %q: %w", dv.FilePath, err)
	}
	bm, ok := dvs[canonRef]
	if !ok {
		return nil, fmt.Errorf("%w: puffin file %q has no deletion-vector-v1 blob for %q",
			ErrInvalidDeletionVector, dv.FilePath, canonRef)
	}
	if err := validateDecodedDV(bm, dv, dv.HasCardinality || dv.Cardinality > 0); err != nil {
		return nil, fmt.Errorf("catalog: validate puffin dv %q: %w", dv.FilePath, err)
	}

	return bm, nil
}

func loadPuffinFooter(
	ctx context.Context,
	store objstore.Store,
	rawPath string,
	canonURI string,
	bucket string,
	keyPrefix string,
	knownSize int64,
	metaCache *MetadataCache,
	localFooters map[string]localPuffinFooterEntry,
) (footer *parsedPuffinFooter, tailBuf []byte, tailOff int64, key string, err error) {
	if localFooters != nil {
		if ent, ok := localFooters[canonURI]; ok {
			return ent.footer, ent.tailBuf, ent.tailOff, "", nil
		}
	}
	if metaCache != nil {
		if f, ok := metaCache.getPuffinFooter(canonURI); ok {
			if localFooters != nil {
				localFooters[canonURI] = localPuffinFooterEntry{footer: f}
			}

			return f, nil, 0, "", nil
		}
	}

	_, key, err = storeKeyFromURI(rawPath, bucket, keyPrefix)
	if err != nil {
		return nil, nil, 0, "", err
	}

	totalSize := knownSize
	if totalSize <= 0 {
		meta, herr := store.Head(ctx, key)
		if herr != nil {
			return nil, nil, 0, "", herr
		}
		totalSize = meta.Size
	}
	if totalSize < puffinMinContainerBytes {
		return nil, nil, 0, "", fmt.Errorf("%w: truncated puffin file (%d bytes)", ErrInvalidDeletionVector, totalSize)
	}

	tailLen := min(totalSize, puffinSpeculativeTailBytes)
	tailOff = totalSize - tailLen
	tailBuf, _, err = metaCache.getImmutableRange(ctx, store, canonURI, key, tailOff, tailLen)
	if err != nil {
		return nil, nil, 0, "", err
	}
	if tailOff == 0 && string(tailBuf[:puffinMagicBytesLen]) != lxidx.PuffinMagic {
		return nil, nil, 0, "", fmt.Errorf("%w: bad puffin header magic", ErrInvalidDeletionVector)
	}

	pfMeta, footerStart, perr := lxidx.ParsePuffinFooterFromTail(tailBuf, tailOff, totalSize)
	if errors.Is(perr, lxidx.ErrPuffinTailShort) {
		footerLen := totalSize - footerStart
		footerBuf, _, ferr := metaCache.getImmutableRange(ctx, store, canonURI, key, footerStart, footerLen)
		if ferr != nil {
			return nil, nil, 0, "", ferr
		}
		pfMeta, footerStart, perr = lxidx.ParsePuffinFooterFromTail(footerBuf, footerStart, totalSize)
	}
	if perr != nil {
		return nil, nil, 0, "", fmt.Errorf("%w: %v", ErrInvalidDeletionVector, perr)
	}

	footer, err = buildParsedPuffinFooter(pfMeta, footerStart)
	if err != nil {
		return nil, nil, 0, "", err
	}
	if metaCache != nil {
		est := int64(len(pfMeta.Blobs))*256 + 1024
		metaCache.putPuffinFooter(canonURI, footer, est)
	}
	if localFooters != nil {
		localFooters[canonURI] = localPuffinFooterEntry{
			footer:  footer,
			tailBuf: tailBuf,
			tailOff: tailOff,
		}
	}

	return footer, tailBuf, tailOff, key, nil
}

func validateDVAgainstFooter(
	footer *parsedPuffinFooter,
	dv *DeletionVectorRef,
	canonRef string,
	bucket string,
) (parsedPuffinBlob, error) {
	if dv.ContentOffset > footer.footerStart || dv.ContentSizeInBytes > footer.footerStart-dv.ContentOffset {
		return parsedPuffinBlob{}, fmt.Errorf("%w: blob range [%d,+%d) overlaps puffin footer at %d",
			ErrInvalidDeletionVector, dv.ContentOffset, dv.ContentSizeInBytes, footer.footerStart)
	}
	blobMeta, ok := footer.byRange[puffinBlobRangeKey{offset: dv.ContentOffset, length: dv.ContentSizeInBytes}]
	if !ok {
		return parsedPuffinBlob{}, fmt.Errorf("%w: no puffin footer blob matches [%d,+%d)",
			ErrInvalidDeletionVector, dv.ContentOffset, dv.ContentSizeInBytes)
	}
	if blobMeta.blobType != PuffinDeletionVectorBlobType {
		return parsedPuffinBlob{}, fmt.Errorf("%w: puffin blob type %q != %q",
			ErrInvalidDeletionVector, blobMeta.blobType, PuffinDeletionVectorBlobType)
	}
	if blobMeta.refRaw == "" {
		return parsedPuffinBlob{}, fmt.Errorf("%w: puffin footer blob missing referenced-data-file",
			ErrInvalidDeletionVector)
	}
	blobRef := blobMeta.refCanon
	if blobRef == "" {
		blobRef = canonicalIcebergURI(blobMeta.refRaw, bucket)
	}
	if blobRef != canonRef {
		return parsedPuffinBlob{}, fmt.Errorf("%w: puffin blob referenced-data-file %q != manifest %q",
			ErrInvalidDeletionVector, blobMeta.refRaw, dv.ReferencedDataFile)
	}
	if blobMeta.cardErr != nil {
		return parsedPuffinBlob{}, blobMeta.cardErr
	}
	if blobMeta.hasCardinality && blobMeta.cardinality != dv.Cardinality {
		return parsedPuffinBlob{}, fmt.Errorf("%w: puffin footer cardinality %d != manifest record_count %d",
			ErrInvalidDeletionVector, blobMeta.cardinality, dv.Cardinality)
	}

	return blobMeta, nil
}

func validateDecodedDV(bm *roaring64.Bitmap, dv *DeletionVectorRef, checkCardinality bool) error {
	if checkCardinality && bm.GetCardinality() != uint64(dv.Cardinality) {
		return fmt.Errorf("%w: decoded cardinality %d != manifest record_count %d",
			ErrInvalidDeletionVector, bm.GetCardinality(), dv.Cardinality)
	}
	if (dv.HasDataFileRecordCount || dv.DataFileRecordCount > 0) && !bm.IsEmpty() {
		if dv.DataFileRecordCount <= 0 || bm.Maximum() >= uint64(dv.DataFileRecordCount) {
			return fmt.Errorf("%w: deleted row position %d out of bounds for data file record_count %d",
				ErrInvalidDeletionVector, bm.Maximum(), dv.DataFileRecordCount)
		}
	}

	return nil
}
