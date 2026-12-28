package lxidx

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"

	"github.com/pierrec/lz4/v4"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

// Apache Iceberg Puffin v1 container constants (iceberg.apache.org/puffin-spec/).
const (
	PuffinMagic    = "PFA1"
	PuffinBlobType = "lynxdb-lxidx-v1"

	puffinMagicSize      = 4
	puffinFooterTailSize = 12 // FooterPayloadSize(4) + Flags(4) + Magic(4)
	puffinMinFileSize    = puffinMagicSize + puffinMagicSize + puffinFooterTailSize
	puffinMaxFooterBytes = 16 << 20
	PuffinFlagCompressed = uint32(1 << 0) // FooterPayload is LZ4-frame compressed
	puffinKnownFlagsMask = PuffinFlagCompressed
)

var puffinMagicBytes = [4]byte{'P', 'F', 'A', '1'}

// PuffinBlobMetadata matches the Apache Iceberg Puffin v1 BlobMetadata JSON schema.
type PuffinBlobMetadata struct {
	Type             string            `json:"type"`
	SnapshotID       int64             `json:"snapshot-id"`
	SequenceNumber   int64             `json:"sequence-number"`
	Fields           []int32           `json:"fields"`
	Offset           int64             `json:"offset"`
	Length           int64             `json:"length"`
	CompressionCodec string            `json:"compression-codec,omitempty"`
	Properties       map[string]string `json:"properties,omitempty"`
}

// PuffinFileMetadata matches the Apache Iceberg Puffin v1 FileMetadata JSON schema.
type PuffinFileMetadata struct {
	Blobs      []PuffinBlobMetadata `json:"blobs"`
	Properties map[string]string    `json:"properties,omitempty"`
}

// PuffinOptions configures WritePuffin container framing around a raw LXIX v1 blob.
type PuffinOptions struct {
	SnapshotID     int64
	SequenceNumber int64
	Fields         []int32
	CompressFooter bool              // LZ4-frame compress the JSON footer (Flag bit 0)
	FileProperties map[string]string // optional file-level Puffin properties
}

// WritePuffin wraps a raw LXIX v1 .lxidx byte payload inside a spec-compliant
// Apache Iceberg Puffin v1 (PFA1) container with blob type "lynxdb-lxidx-v1"
// stored verbatim and uncompressed for zero-copy ranged slicing.
func WritePuffin(w io.Writer, lxidxBytes []byte, src SourceBinding, opts PuffinOptions) (PuffinFileMetadata, error) {
	if w == nil || len(lxidxBytes) < HeaderSize+TrailerSize {
		return PuffinFileMetadata{}, ErrSidecarInvalid
	}
	tr, err := ParseTrailer(lxidxBytes[len(lxidxBytes)-TrailerSize:])
	if err != nil {
		return PuffinFileMetadata{}, err
	}
	if err := validateTrailerBounds(tr, int64(len(lxidxBytes))); err != nil {
		return PuffinFileMetadata{}, err
	}

	return WritePuffinReader(w, bytes.NewReader(lxidxBytes), int64(len(lxidxBytes)), tr.HotcacheLen, src, opts)
}

// WritePuffinReader streams an LXIX v1 .lxidx payload from lxidxReader into a
// spec-compliant Apache Iceberg Puffin v1 (PFA1) container without buffering
// the entire sidecar blob in memory.
func WritePuffinReader(
	w io.Writer,
	lxidxReader io.Reader,
	lxidxSize int64,
	hotcacheLen uint64,
	src SourceBinding,
	opts PuffinOptions,
) (PuffinFileMetadata, error) {
	if w == nil || lxidxReader == nil || lxidxSize < HeaderSize+TrailerSize || hotcacheLen == 0 {
		return PuffinFileMetadata{}, ErrSidecarInvalid
	}

	fields := opts.Fields
	if fields == nil {
		fields = []int32{}
	}
	props := map[string]string{
		"source-file-path": src.URI,
		"source-file-size": strconv.FormatInt(src.Size, 10),
		"source-etag":      src.ETag,
		"lxidx-version":    strconv.FormatUint(uint64(FormatVersion), 10),
		"hotcache-len":     strconv.FormatUint(hotcacheLen, 10),
	}
	meta := PuffinFileMetadata{
		Blobs: []PuffinBlobMetadata{
			{
				Type:             PuffinBlobType,
				SnapshotID:       opts.SnapshotID,
				SequenceNumber:   opts.SequenceNumber,
				Fields:           fields,
				Offset:           puffinMagicSize,
				Length:           lxidxSize,
				CompressionCodec: "none",
				Properties:       props,
			},
		},
		Properties: opts.FileProperties,
	}

	footerJSON, err := json.Marshal(meta)
	if err != nil {
		return PuffinFileMetadata{}, err
	}

	footerPayload := footerJSON
	var flags uint32
	if opts.CompressFooter {
		var comp bytes.Buffer
		zw := lz4.NewWriter(&comp)
		if err := zw.Apply(lz4.SizeOption(uint64(len(footerJSON)))); err != nil {
			return PuffinFileMetadata{}, err
		}
		if _, err := zw.Write(footerJSON); err != nil {
			return PuffinFileMetadata{}, err
		}
		if err := zw.Close(); err != nil {
			return PuffinFileMetadata{}, err
		}
		footerPayload = comp.Bytes()
		flags |= PuffinFlagCompressed
	}

	var tail [puffinFooterTailSize]byte
	binary.LittleEndian.PutUint32(tail[0:], uint32(len(footerPayload)))
	binary.LittleEndian.PutUint32(tail[4:], flags)
	copy(tail[8:], puffinMagicBytes[:])

	if err := writeAll(w, puffinMagicBytes[:]); err != nil {
		return PuffinFileMetadata{}, err
	}
	copied, err := io.Copy(w, io.LimitReader(lxidxReader, lxidxSize))
	if err != nil {
		return PuffinFileMetadata{}, err
	}
	if copied != lxidxSize {
		return PuffinFileMetadata{}, ErrSidecarInvalid
	}
	if err := writeAll(w, puffinMagicBytes[:]); err != nil {
		return PuffinFileMetadata{}, err
	}
	if err := writeAll(w, footerPayload); err != nil {
		return PuffinFileMetadata{}, err
	}
	if err := writeAll(w, tail[:]); err != nil {
		return PuffinFileMetadata{}, err
	}

	return meta, nil
}

// ParsePuffinFooter validates and decodes a complete Puffin file's footer from
// raw file bytes (useful for interop validation and inspection).
func ParsePuffinFooter(fileBytes []byte) (PuffinFileMetadata, error) {
	if len(fileBytes) < puffinMinFileSize {
		return PuffinFileMetadata{}, ErrSidecarInvalid
	}
	if !bytes.Equal(fileBytes[:puffinMagicSize], puffinMagicBytes[:]) {
		return PuffinFileMetadata{}, ErrSidecarInvalid
	}
	meta, _, err := ParsePuffinFooterFromTail(fileBytes, 0, int64(len(fileBytes)))

	return meta, err
}

// ParsePuffinFooterFromTail validates and decodes a Puffin v1 footer from a
// trailing slice covering [tailOff, totalSize). If the footer begins before
// tailOff, it returns footerStart with ErrPuffinTailShort so the caller can
// fetch [footerStart, totalSize) in one follow-up read.
func ParsePuffinFooterFromTail(tail []byte, tailOff, totalSize int64) (meta PuffinFileMetadata, footerStart int64, err error) {
	if totalSize < puffinMinFileSize || int64(len(tail)) < puffinFooterTailSize || tailOff+int64(len(tail)) != totalSize {
		return PuffinFileMetadata{}, 0, ErrSidecarInvalid
	}
	env := tail[len(tail)-puffinFooterTailSize:]
	if !bytes.Equal(env[8:12], puffinMagicBytes[:]) {
		return PuffinFileMetadata{}, 0, ErrSidecarInvalid
	}
	payloadSize := int32(binary.LittleEndian.Uint32(env[0:4]))
	flags := binary.LittleEndian.Uint32(env[4:8])
	if payloadSize < 0 || int64(payloadSize) > puffinMaxFooterBytes || flags&^puffinKnownFlagsMask != 0 {
		return PuffinFileMetadata{}, 0, ErrSidecarInvalid
	}
	footerStart = totalSize - puffinFooterTailSize - int64(payloadSize) - puffinMagicSize
	if footerStart < puffinMagicSize {
		return PuffinFileMetadata{}, 0, ErrSidecarInvalid
	}
	if footerStart < tailOff {
		// Caller must fetch [footerStart, totalSize).
		return PuffinFileMetadata{}, footerStart, ErrPuffinTailShort
	}

	relStart := footerStart - tailOff
	if !bytes.Equal(tail[relStart:relStart+puffinMagicSize], puffinMagicBytes[:]) {
		return PuffinFileMetadata{}, 0, ErrSidecarInvalid
	}
	payload := tail[relStart+puffinMagicSize : relStart+puffinMagicSize+int64(payloadSize)]
	if flags&PuffinFlagCompressed != 0 {
		zr := lz4.NewReader(bytes.NewReader(payload))
		decoded, derr := io.ReadAll(io.LimitReader(zr, puffinMaxFooterBytes+1))
		if derr != nil || len(decoded) > puffinMaxFooterBytes {
			return PuffinFileMetadata{}, 0, ErrSidecarInvalid
		}
		payload = decoded
	}

	if err := json.Unmarshal(payload, &meta); err != nil {
		return PuffinFileMetadata{}, 0, fmt.Errorf("%w: invalid puffin footer json: %v", ErrSidecarInvalid, err)
	}

	return meta, footerStart, nil
}

// ErrPuffinTailShort reports that the supplied tail buffer does not cover the
// start of the Puffin footer.
var ErrPuffinTailShort = errors.New("lxidx: puffin tail too short")

func findLxIdxBlob(meta *PuffinFileMetadata, footerStart int64) (*PuffinBlobMetadata, error) {
	for i := range meta.Blobs {
		b := &meta.Blobs[i]
		if b.Type != PuffinBlobType {
			continue
		}
		if b.CompressionCodec != "" && b.CompressionCodec != "none" {
			return nil, ErrSidecarInvalid
		}
		if b.Offset < puffinMagicSize || b.Length < HeaderSize+TrailerSize || b.Offset > footerStart || b.Length > footerStart-b.Offset {
			return nil, ErrSidecarInvalid
		}

		return b, nil
	}

	return nil, ErrSidecarInvalid
}

// OpenPuffin opens an LXIX v1 sidecar stored inside an Apache Iceberg Puffin
// (PFA1) container by locating the "lynxdb-lxidx-v1" blob and binding a
// zero-copy bounded PartSource over [blob.Offset, blob.Offset+blob.Length).
func OpenPuffin(ctx context.Context, src part.PartSource, expected SourceBinding, budget *mem.Budget) (*Index, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if src == nil {
		return nil, ErrSidecarInvalid
	}

	// Zero-copy direct path when src implements DirectPartSource.
	if ds, ok := src.(part.DirectPartSource); ok {
		raw := ds.DirectData()
		if len(raw) < puffinMinFileSize || !bytes.Equal(raw[:puffinMagicSize], puffinMagicBytes[:]) {
			return nil, ErrSidecarInvalid
		}
		meta, footerStart, err := ParsePuffinFooterFromTail(raw, 0, int64(len(raw)))
		if err != nil {
			return nil, ErrSidecarInvalid
		}
		blob, err := findLxIdxBlob(&meta, footerStart)
		if err != nil {
			return nil, err
		}
		sub := &directSubrangeSource{
			base:   ds,
			off:    blob.Offset,
			length: blob.Length,
		}

		return Open(ctx, sub, expected, 0, budget)
	}

	// Remote PartSource path: 1 speculative tail GET captures both the Puffin
	// footer AND the trailing LXIX HOTCACHE when both fit in 512 KiB.
	view, tailOff, totalSize, err := src.PinTail(ctx, part.TailHint{SpeculativeBytes: DefaultSpeculativeTailBytes})
	if err != nil {
		return nil, err
	}
	if tailOff == 0 && len(view.Data) >= puffinMagicSize && !bytes.Equal(view.Data[:puffinMagicSize], puffinMagicBytes[:]) {
		view.Release()

		return nil, ErrSidecarInvalid
	}

	meta, footerStart, err := ParsePuffinFooterFromTail(view.Data, tailOff, totalSize)
	if errors.Is(err, ErrPuffinTailShort) {
		view.Release()
		footerLen := totalSize - footerStart
		view, err = src.PinRange(ctx, footerStart, footerLen)
		if err != nil {
			return nil, err
		}
		tailOff = footerStart
		meta, footerStart, err = ParsePuffinFooterFromTail(view.Data, tailOff, totalSize)
	}
	if err != nil {
		view.Release()

		return nil, ErrSidecarInvalid
	}
	blob, err := findLxIdxBlob(&meta, footerStart)
	if err != nil {
		view.Release()

		return nil, err
	}

	var hintHotLen int64
	if s := blob.Properties["hotcache-len"]; s != "" {
		if v, perr := strconv.ParseInt(s, 10, 64); perr == nil && v > 0 && v <= MaxHotcacheBytes {
			hintHotLen = v
		}
	}

	// If the already-pinned tail window covers the end of the LXIX blob, seed it
	// into the subrange adapter so Open consumes it with 0 extra GETs.
	var cachedTail []byte
	var cachedBlobOff int64
	blobEnd := blob.Offset + blob.Length
	if tailOff <= blobEnd && tailOff+int64(len(view.Data)) >= blobEnd {
		startInFile := max(tailOff, blob.Offset)
		relStart := startInFile - tailOff
		relEnd := blobEnd - tailOff
		if relEnd > relStart {
			cachedTail = bytes.Clone(view.Data[relStart:relEnd])
			cachedBlobOff = startInFile - blob.Offset
		}
	}
	view.Release()

	sub := &remoteSubrangeSource{
		base:          src,
		off:           blob.Offset,
		length:        blob.Length,
		cachedTail:    cachedTail,
		cachedBlobOff: cachedBlobOff,
	}

	return Open(ctx, sub, expected, hintHotLen, budget)
}

type directSubrangeSource struct {
	base   part.DirectPartSource
	off    int64
	length int64
}

func (s *directSubrangeSource) ID() part.PartID {
	id := s.base.ID()
	id.Size = s.length

	return id
}
func (s *directSubrangeSource) Size() int64             { return s.length }
func (s *directSubrangeSource) IOPolicy() part.IOPolicy { return s.base.IOPolicy() }
func (s *directSubrangeSource) Close() error            { return nil }
func (s *directSubrangeSource) DirectData() []byte {
	return s.base.DirectData()[s.off : s.off+s.length]
}
func (s *directSubrangeSource) DirectBlocks() []byte {
	b := s.base.DirectBlocks()
	if len(b) == 0 {
		return nil
	}

	return b[s.off : s.off+s.length]
}
func (s *directSubrangeSource) Advise(off, length int) {
	s.base.Advise(int(s.off)+off, length)
}
func (s *directSubrangeSource) PinRange(ctx context.Context, off, length int64) (part.SectionView, error) {
	if off < 0 || length < 0 || off+length > s.length {
		return part.SectionView{}, part.ErrCorrupt
	}

	return s.base.PinRange(ctx, s.off+off, length)
}
func (s *directSubrangeSource) PinTail(ctx context.Context, hint part.TailHint) (part.SectionView, int64, int64, error) {
	spec := hint.SpeculativeBytes
	if spec <= 0 || spec > s.length {
		spec = s.length
	}
	off := s.length - spec
	v, err := s.base.PinRange(ctx, s.off+off, spec)

	return v, off, s.length, err
}
func (s *directSubrangeSource) PrefetchRanges(ctx context.Context, ranges []part.ByteRange) {
	shifted := make([]part.ByteRange, len(ranges))
	for i, r := range ranges {
		shifted[i] = part.ByteRange{Off: s.off + r.Off, Len: r.Len}
	}
	s.base.PrefetchRanges(ctx, shifted)
}

type remoteSubrangeSource struct {
	base          part.PartSource
	off           int64
	length        int64
	cachedTail    []byte // optional tail bytes already fetched during OpenPuffin
	cachedBlobOff int64  // blob-relative start offset of cachedTail
}

func (s *remoteSubrangeSource) ID() part.PartID {
	id := s.base.ID()
	id.Size = s.length

	return id
}
func (s *remoteSubrangeSource) Size() int64             { return s.length }
func (s *remoteSubrangeSource) IOPolicy() part.IOPolicy { return s.base.IOPolicy() }
func (s *remoteSubrangeSource) Close() error            { return nil }
func (s *remoteSubrangeSource) PinRange(ctx context.Context, off, length int64) (part.SectionView, error) {
	if off < 0 || length < 0 || off+length > s.length {
		return part.SectionView{}, part.ErrCorrupt
	}

	return s.base.PinRange(ctx, s.off+off, length)
}
func (s *remoteSubrangeSource) PinTail(ctx context.Context, hint part.TailHint) (part.SectionView, int64, int64, error) {
	if s.cachedTail != nil {
		buf := s.cachedTail
		off := s.cachedBlobOff
		s.cachedTail = nil

		return part.SectionView{Data: buf}, off, s.length, nil
	}
	spec := hint.SpeculativeBytes
	if spec <= 0 || spec > s.length {
		spec = s.length
	}
	off := s.length - spec
	v, err := s.base.PinRange(ctx, s.off+off, spec)

	return v, off, s.length, err
}
func (s *remoteSubrangeSource) PrefetchRanges(ctx context.Context, ranges []part.ByteRange) {
	shifted := make([]part.ByteRange, len(ranges))
	for i, r := range ranges {
		shifted[i] = part.ByteRange{Off: s.off + r.Off, Len: r.Len}
	}
	s.base.PrefetchRanges(ctx, shifted)
}
func (s *remoteSubrangeSource) InvalidateRange(off, length int64) {
	if inv, ok := s.base.(part.RangeInvalidator); ok {
		inv.InvalidateRange(s.off+off, length)
	}
}
