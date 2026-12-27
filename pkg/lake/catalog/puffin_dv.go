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
//   - 4-byte big-endian uint32: length of (magic + roaring64 bytes)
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
	if err := bm.UnmarshalBinary(payload[4:]); err != nil {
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
		canon := canonicalIcebergURI(ref, defaultBucket)
		if existing := out[canon]; existing != nil {
			existing.Or(bm)
		} else {
			out[canon] = bm
		}
	}

	return out, nil
}

// LoadDeletionVector loads and verifies a single Iceberg v3 Puffin
// deletion-vector-v1 blob into a *roaring64.Bitmap. When ContentSizeInBytes > 0,
// it issues exactly 1 ranged GET (cached in MetadataCache + L1/NVMe) without
// reading the Puffin footer.
func LoadDeletionVector(
	ctx context.Context,
	store objstore.Store,
	bucket string,
	keyPrefix string,
	metaCache *MetadataCache,
	dv *DeletionVectorRef,
	budget *mem.Budget,
) (*roaring64.Bitmap, error) {
	if dv == nil || dv.FilePath == "" {
		return nil, nil
	}
	canonURI := canonicalIcebergURI(dv.FilePath, bucket)
	if metaCache != nil && dv.ContentSizeInBytes > 0 {
		if bm, ok := metaCache.getPuffinDV(canonURI, dv.ContentOffset, dv.ContentSizeInBytes); ok {
			return bm, nil
		}
	}
	_, key, err := storeKeyFromURI(dv.FilePath, bucket, keyPrefix)
	if err != nil {
		return nil, err
	}

	// Fast path: 1 ranged GET of the exact deletion-vector-v1 blob bytes.
	if dv.ContentSizeInBytes > 0 {
		raw, _, err := metaCache.getImmutableRange(ctx, store, canonURI, key, dv.ContentOffset, dv.ContentSizeInBytes)
		if err != nil {
			return nil, fmt.Errorf("catalog: read puffin dv %q [%d,+%d): %w", dv.FilePath, dv.ContentOffset, dv.ContentSizeInBytes, err)
		}
		bm, err := ParseDeletionVectorV1(raw)
		if err != nil {
			return nil, fmt.Errorf("catalog: parse puffin dv %q: %w", dv.FilePath, err)
		}
		if metaCache != nil {
			metaCache.putPuffinDV(canonURI, dv.ContentOffset, dv.ContentSizeInBytes, bm)
		}

		return bm, nil
	}

	// Fallback when manifest/statistics entry omits content_offset/content_size_in_bytes.
	raw, _, err := metaCache.getImmutableObject(ctx, store, canonURI, key, budget, 0)
	if err != nil {
		return nil, fmt.Errorf("catalog: read puffin file %q: %w", dv.FilePath, err)
	}
	defer budget.Release(int64(len(raw)))
	dvs, err := ReadPuffinDeletionVectors(raw, bucket)
	if err != nil {
		return nil, fmt.Errorf("catalog: parse puffin file %q: %w", dv.FilePath, err)
	}
	if dv.ReferencedDataFile != "" {
		ref := canonicalIcebergURI(dv.ReferencedDataFile, bucket)

		return dvs[ref], nil
	}

	return nil, nil
}
