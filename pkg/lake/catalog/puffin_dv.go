package catalog

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"strconv"

	"github.com/RoaringBitmap/roaring/v2/roaring64"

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
	payloadLen := uint64(binary.BigEndian.Uint32(blob[0:4]))
	if payloadLen < 4 || payloadLen != uint64(len(blob)-8) {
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

	// A bucket requires at least a key and the 32-bit bitmap header.
	// Reject impossible counts before the library reserves its container array.
	if len(payload) < 12 || binary.LittleEndian.Uint64(payload[4:12]) > uint64((len(payload)-12)/8) {
		return nil, fmt.Errorf("%w: impossible roaring64 bucket count", ErrInvalidDeletionVector)
	}
	bm := roaring64.New()
	r := bytes.NewReader(payload[4:])
	if _, err := bm.ReadFrom(r); err != nil || r.Len() != 0 {
		return nil, fmt.Errorf("%w: invalid roaring64 payload: %v", ErrInvalidDeletionVector, err)
	}
	if err := bm.Validate(); err != nil {
		return nil, fmt.Errorf("%w: invalid roaring64 structure: %v", ErrInvalidDeletionVector, err)
	}
	if !bm.IsEmpty() && bm.Maximum() > math.MaxInt64 {
		return nil, fmt.Errorf("%w: row position exceeds signed int64", ErrInvalidDeletionVector)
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
			Type:           PuffinDeletionVectorBlobType,
			SnapshotID:     e.SnapshotID,
			SequenceNumber: e.SequenceNumber,
			Fields:         []int32{-1},
			Offset:         off,
			Length:         length,
			Properties:     props,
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

// Deletion vectors are uncompressed. Keep the range and decoded footer
// bounded even when the caller has no query budget.
const maxDVBlobBytes int64 = 256 << 20

func puffinCardinality(b lxidx.PuffinBlobMetadata) (uint64, error) {
	n, err := strconv.ParseUint(b.Properties["cardinality"], 10, 63)
	if err != nil {
		return 0, fmt.Errorf("%w: missing or invalid footer cardinality", ErrInvalidDeletionVector)
	}
	return n, nil
}

func validateDVMetadata(b lxidx.PuffinBlobMetadata, footerStart int64) error {
	if b.Offset < 4 || b.Offset > footerStart || b.Length < 12 || b.Length > footerStart-b.Offset || b.Length > maxDVBlobBytes {
		return fmt.Errorf("%w: invalid blob range [%d,+%d)", ErrInvalidDeletionVector, b.Offset, b.Length)
	}
	if b.CompressionCodec != "" && b.CompressionCodec != "none" {
		return fmt.Errorf("%w: unsupported DV codec %q", ErrInvalidDeletionVector, b.CompressionCodec)
	}
	if b.Properties["referenced-data-file"] == "" {
		return fmt.Errorf("%w: missing referenced-data-file", ErrInvalidDeletionVector)
	}
	_, err := puffinCardinality(b)
	return err
}

// A selected DV cannot overlap any other blob, even one whose type we do
// not understand. Checking only the selected range avoids rejecting obsolete
// vectors for the same target when the manifest unambiguously picks one.
func validateDVRange(blobs []lxidx.PuffinBlobMetadata, match *lxidx.PuffinBlobMetadata, footerStart int64) error {
	for i := range blobs {
		b := &blobs[i]
		if b == match {
			continue
		}
		if b.Offset < 4 || b.Offset > footerStart || b.Length < 0 || b.Length > footerStart-b.Offset {
			return fmt.Errorf("%w: invalid footer range", ErrInvalidDeletionVector)
		}
		if b.Length > 0 && b.Offset < match.Offset+match.Length && match.Offset < b.Offset+b.Length {
			return fmt.Errorf("%w: overlapping Puffin blob ranges", ErrInvalidDeletionVector)
		}
	}
	return nil
}

func verifyDVCardinality(b lxidx.PuffinBlobMetadata, bm *roaring64.Bitmap) error {
	n, err := puffinCardinality(b)
	if err != nil {
		return err
	}
	if bm.GetCardinality() != n {
		return fmt.Errorf("%w: bitmap cardinality %d differs from footer %d", ErrInvalidDeletionVector, bm.GetCardinality(), n)
	}
	return nil
}

// ReadPuffinDeletionVectors extracts all deletion-vector-v1 bitmaps keyed by
// their referenced-data-file URI from a complete Puffin (PFA1) file.
func ReadPuffinDeletionVectors(puffinBytes []byte, defaultBucket string) (map[string]*roaring64.Bitmap, error) {
	if len(puffinBytes) < 20 || string(puffinBytes[:4]) != lxidx.PuffinMagic {
		return nil, fmt.Errorf("%w: invalid Puffin header", ErrInvalidDeletionVector)
	}
	meta, footerStart, err := lxidx.ParsePuffinFooterFromTail(puffinBytes, 0, int64(len(puffinBytes)))
	if err != nil {
		return nil, fmt.Errorf("%w: parse puffin footer: %v", ErrInvalidDeletionVector, err)
	}
	out := make(map[string]*roaring64.Bitmap)
	for i := range meta.Blobs {
		b := &meta.Blobs[i]
		if b.Type != PuffinDeletionVectorBlobType {
			continue
		}
		if err := validateDVMetadata(*b, footerStart); err != nil {
			return nil, err
		}
		if err := validateDVRange(meta.Blobs, b, footerStart); err != nil {
			return nil, err
		}
		ref := canonicalIcebergURI(b.Properties["referenced-data-file"], defaultBucket)
		if out[ref] != nil {
			return nil, fmt.Errorf("%w: duplicate DV for %q", ErrInvalidDeletionVector, ref)
		}
		bm, err := ParseDeletionVectorV1(puffinBytes[b.Offset : b.Offset+b.Length])
		if err != nil {
			return nil, err
		}
		if err := verifyDVCardinality(*b, bm); err != nil {
			return nil, err
		}
		out[ref] = bm
	}
	return out, nil
}

type puffinDVFooter struct {
	meta  lxidx.PuffinFileMetadata
	start int64
	etag  string
}

// Load only a bounded suffix, not the entire Puffin object. Header verification
// is an extra 4-byte read when the suffix doesn't contain it. Parsed metadata
// is shared by all DVs in the immutable file.
func loadDVFooter(ctx context.Context, store objstore.Store, uri, key string, mc *MetadataCache, budget *mem.Budget) (*puffinDVFooter, error) {
	ck := metaCacheKey{kind: entryPuffinFooter, uri: uri}
	if v, ok := mc.get(ck); ok {
		return v.(*puffinDVFooter), nil
	}
	obj, err := store.Head(ctx, key)
	if err != nil {
		return nil, err
	}
	if obj.Size < 20 {
		return nil, fmt.Errorf("%w: truncated Puffin", ErrInvalidDeletionVector)
	}
	read := func(off, n int64) ([]byte, error) {
		if err := budget.Reserve(n, "iceberg.puffin.footer"); err != nil {
			return nil, budget.Check(err)
		}
		raw, _, err := mc.getImmutableRange(ctx, store, uri, key, off, n, obj.ETag)
		if err != nil {
			budget.Release(n)
		}
		return raw, err
	}
	tailOff := max(int64(0), obj.Size-(64<<10))
	tail, err := read(tailOff, obj.Size-tailOff)
	if err != nil {
		return nil, err
	}
	if tailOff > 0 {
		header, e := read(0, 4)
		if e != nil {
			budget.Release(int64(len(tail)))
			return nil, e
		}
		ok := string(header) == lxidx.PuffinMagic
		budget.Release(4)
		if !ok {
			budget.Release(int64(len(tail)))
			return nil, fmt.Errorf("%w: invalid Puffin header", ErrInvalidDeletionVector)
		}
	} else if string(tail[:4]) != lxidx.PuffinMagic {
		budget.Release(int64(len(tail)))
		return nil, fmt.Errorf("%w: invalid Puffin header", ErrInvalidDeletionVector)
	}
	meta, start, err := lxidx.ParsePuffinFooterFromTail(tail, tailOff, obj.Size)
	budget.Release(int64(len(tail)))
	if err != nil && start >= 4 && start < tailOff {
		tail, err = read(start, obj.Size-start)
		if err != nil {
			return nil, err
		}
		meta, start, err = lxidx.ParsePuffinFooterFromTail(tail, start, obj.Size)
		budget.Release(int64(len(tail)))
	}
	if err != nil {
		return nil, fmt.Errorf("%w: parse Puffin footer: %v", ErrInvalidDeletionVector, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f := &puffinDVFooter{meta: meta, start: start, etag: obj.ETag}
	// Estimate decoded metadata, not compressed footer bytes. Do not retain
	// an oversized entry in the metadata cache.
	est := int64(4096)
	for _, b := range meta.Blobs {
		est += 256 + int64(len(b.Type)+len(b.CompressionCodec)+4*len(b.Fields))
		for k, v := range b.Properties {
			est += 64 + int64(len(k)+len(v))
		}
	}
	for k, v := range meta.Properties {
		est += 64 + int64(len(k)+len(v))
	}
	if mc != nil && est <= mc.maxBytes {
		mc.put(ck, f, est)
	}
	return f, nil
}

// LoadDeletionVector verifies the manifest against the Puffin footer before
// fetching the exact blob. Cached bitmaps never bypass reference/cardinality
// validation. A zero offset AND size is reserved for statistics metadata.
func LoadDeletionVector(ctx context.Context, store objstore.Store, bucket, keyPrefix string, metaCache *MetadataCache, dv *DeletionVectorRef, budget *mem.Budget) (*roaring64.Bitmap, error) {
	if dv == nil {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if dv.FilePath == "" || dv.ReferencedDataFile == "" || dv.ContentOffset < 0 || dv.ContentSizeInBytes < 0 || (dv.ContentSizeInBytes == 0 && dv.ContentOffset != 0) || dv.Cardinality < 0 {
		return nil, fmt.Errorf("%w: invalid deletion vector reference", ErrInvalidDeletionVector)
	}
	canon := canonicalIcebergURI(dv.FilePath, bucket)
	_, key, err := storeKeyFromURI(dv.FilePath, bucket, keyPrefix)
	if err != nil {
		return nil, err
	}
	f, err := loadDVFooter(ctx, store, canon, key, metaCache, budget)
	if err != nil {
		return nil, err
	}
	target := canonicalIcebergURI(dv.ReferencedDataFile, bucket)
	var match *lxidx.PuffinBlobMetadata
	for i := range f.meta.Blobs {
		b := &f.meta.Blobs[i]
		if b.Type != PuffinDeletionVectorBlobType {
			continue
		}
		if err := validateDVMetadata(*b, f.start); err != nil {
			return nil, err
		}
		if dv.ContentSizeInBytes > 0 && (b.Offset != dv.ContentOffset || b.Length != dv.ContentSizeInBytes) {
			continue
		}
		if canonicalIcebergURI(b.Properties["referenced-data-file"], bucket) != target {
			if dv.ContentSizeInBytes > 0 {
				return nil, fmt.Errorf("%w: referenced data file differs for range", ErrInvalidDeletionVector)
			}
			continue
		}
		if match != nil {
			return nil, fmt.Errorf("%w: duplicate DV for %q", ErrInvalidDeletionVector, target)
		}
		match = b
	}
	if match == nil {
		return nil, fmt.Errorf("%w: no DV for %q", ErrInvalidDeletionVector, target)
	}
	if err := validateDVRange(f.meta.Blobs, match, f.start); err != nil {
		return nil, err
	}
	card, err := puffinCardinality(*match)
	if err != nil {
		return nil, err
	}
	if uint64(dv.Cardinality) != card {
		return nil, fmt.Errorf("%w: manifest and footer cardinalities differ for %q", ErrInvalidDeletionVector, target)
	}
	bitmapURI := canon + "#etag=" + f.etag
	if bm, ok := metaCache.getPuffinDV(bitmapURI, match.Offset, match.Length); ok {
		if err := verifyDVCardinality(*match, bm); err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return bm, nil
	}
	if err := budget.Reserve(match.Length, "iceberg.puffin.dv"); err != nil {
		return nil, budget.Check(err)
	}
	defer budget.Release(match.Length)
	raw, _, err := metaCache.getImmutableRange(ctx, store, canon, key, match.Offset, match.Length, f.etag)
	if err != nil {
		return nil, err
	}
	bm, err := ParseDeletionVectorV1(raw)
	if err != nil {
		return nil, err
	}
	if err := verifyDVCardinality(*match, bm); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	metaCache.putPuffinDV(bitmapURI, match.Offset, match.Length, bm)
	return bm, nil
}
