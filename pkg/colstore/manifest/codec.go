package manifest

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"strings"
	"sync"
	"unsafe"

	"github.com/klauspost/compress/zstd"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

const (
	// MagicLXMF is the 4-byte little-endian magic "LXMF" (0x464D584C).
	MagicLXMF uint32 = 0x464D584C
	// VersionV1 is the LXMF binary wire format version.
	VersionV1 uint16 = 1

	// HeaderSize is the fixed LXMF v1 header length in bytes.
	HeaderSize = 104
	// TrailerSize is the trailing PayloadCRC32C length in bytes.
	TrailerSize = 4
	// MinRecordSize is the minimum byte length of any valid LXMF v1 record.
	MinRecordSize = HeaderSize + TrailerSize

	// Header flag bits.
	FlagCheckpoint      uint16 = 1 << 0
	FlagZstdPayload     uint16 = 1 << 1
	FlagFenceOnly       uint16 = 1 << 2
	FlagColumnarPayload uint16 = 1 << 3
	knownFlags          uint16 = FlagCheckpoint | FlagZstdPayload | FlagFenceOnly | FlagColumnarPayload

	// columnarThreshold selects columnar SoA payload encoding for compressed
	// checkpoints so Zstd Huffman tables stay pure per field (Base32 keys,
	// hex ETags, delta-coded numbers) and 50,000-part checkpoints stay <= 2.5 MiB.
	columnarThreshold = 64

	// Fixed header field offsets.
	offMagic        = 0
	offVersion      = 4
	offFlags        = 6
	offSeq          = 8
	offParentSeq    = 16
	offWriterEpoch  = 24
	offWriterID     = 32
	offCommitNonce  = 48
	offCommittedAt  = 64
	offWALWatermark = 72
	offGCWatermark  = 80
	offNextRunID    = 88
	offPayloadLen   = 96
	offHeaderCRC    = 100

	// Minimum serialized bytes per entry used to bound slice preallocation
	// against corrupt varint counts before allocating.
	minPartEntryWireBytes         = 47 // row-major: 14 varints(>=1B) + 1 loc + 32 sha256
	minColumnarPartEntryWireBytes = 15 // columnar: 14 varints(>=1B) + 1 loc (SHA256 omitted via 1B flag)
	minRetiredEntryWireBytes      = 5  // keyLen(1) + loc(1) + size(1) + retiredAtMs(1) + retiredAtSeq(1)
	minExtensionWireBytes         = 2  // tag(1) + len(1)

	// maxPayloadBytes caps both raw and decompressed LXMF payload sizes to
	// guard against corrupt headers or decompression bombs.
	maxPayloadBytes    = 256 << 20
	maxPooledBufCap    = 32 << 20
	maxInitialArenaCap = 16 << 20
)

var (
	castagnoli = crc32.MakeTable(crc32.Castagnoli)

	zstdEncPool = sync.Pool{
		New: func() any {
			enc, err := zstd.NewWriter(nil,
				zstd.WithEncoderLevel(zstd.SpeedDefault),
				zstd.WithEncoderConcurrency(1),
				zstd.WithEncoderCRC(false),
			)
			if err != nil {
				panic(err)
			}

			return enc
		},
	}

	zstdDecPool = sync.Pool{
		New: func() any {
			dec, err := zstd.NewReader(nil,
				zstd.WithDecoderConcurrency(1),
				zstd.WithDecoderLowmem(false),
				zstd.WithDecoderMaxMemory(maxPayloadBytes),
			)
			if err != nil {
				panic(err)
			}

			return dec
		},
	}

	scratchPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, 64<<10)

			return &b
		},
	}
)

// RecordHeader holds the decoded fixed 104-byte LXMF v1 header.
type RecordHeader struct {
	Version         uint16
	Flags           uint16
	Seq             uint64
	ParentSeq       uint64
	WriterEpoch     uint64
	WriterID        [16]byte
	CommitNonce     [16]byte
	CommittedAtMs   int64
	WALWatermarkSeq uint64
	GCWatermarkSeq  uint64
	NextRunID       uint64
	PayloadLen      uint32
	HeaderCRC32C    uint32
}

// DecodeHeader validates and decodes the 104-byte LXMF v1 header at the start
// of data.
func DecodeHeader(data []byte) (RecordHeader, error) {
	if len(data) < HeaderSize {
		return RecordHeader{}, fmt.Errorf("%w: truncated header (%d bytes)", ErrCorrupt, len(data))
	}
	if binary.LittleEndian.Uint32(data[offMagic:]) != MagicLXMF {
		return RecordHeader{}, fmt.Errorf("%w: bad magic", ErrCorrupt)
	}
	wantCRC := binary.LittleEndian.Uint32(data[offHeaderCRC:])
	if crc32.Checksum(data[:offHeaderCRC], castagnoli) != wantCRC {
		return RecordHeader{}, fmt.Errorf("%w: header crc32c mismatch", ErrCorrupt)
	}
	ver := binary.LittleEndian.Uint16(data[offVersion:])
	if ver != VersionV1 {
		return RecordHeader{}, fmt.Errorf("%w: unsupported version %d", ErrCorrupt, ver)
	}
	flags := binary.LittleEndian.Uint16(data[offFlags:])
	if flags&^knownFlags != 0 {
		return RecordHeader{}, fmt.Errorf("%w: unknown header flags 0x%x", ErrCorrupt, flags)
	}
	payloadLen := binary.LittleEndian.Uint32(data[offPayloadLen:])
	if payloadLen > maxPayloadBytes {
		return RecordHeader{}, fmt.Errorf("%w: payload length %d exceeds limit", ErrCorrupt, payloadLen)
	}

	var h RecordHeader
	h.Version = ver
	h.Flags = flags
	h.Seq = binary.LittleEndian.Uint64(data[offSeq:])
	h.ParentSeq = binary.LittleEndian.Uint64(data[offParentSeq:])
	h.WriterEpoch = binary.LittleEndian.Uint64(data[offWriterEpoch:])
	copy(h.WriterID[:], data[offWriterID:offCommitNonce])
	copy(h.CommitNonce[:], data[offCommitNonce:offCommittedAt])
	h.CommittedAtMs = int64(binary.LittleEndian.Uint64(data[offCommittedAt:]))
	h.WALWatermarkSeq = binary.LittleEndian.Uint64(data[offWALWatermark:])
	h.GCWatermarkSeq = binary.LittleEndian.Uint64(data[offGCWatermark:])
	h.NextRunID = binary.LittleEndian.Uint64(data[offNextRunID:])
	h.PayloadLen = payloadLen
	h.HeaderCRC32C = wantCRC

	return h, nil
}

// HeaderCRC returns the HeaderCRC32C stored in bytes [100..104) of a valid
// LXMF v1 record, or 0 if data is shorter than HeaderSize.
func HeaderCRC(data []byte) uint32 {
	if len(data) < HeaderSize {
		return 0
	}

	return binary.LittleEndian.Uint32(data[offHeaderCRC:])
}

// WholeRecord validates the LXMF v1 header and payload CRC32C of the record
// starting at data[0] and returns its total byte length if complete and valid.
func WholeRecord(data []byte) (int, bool) {
	h, err := DecodeHeader(data)
	if err != nil {
		return 0, false
	}
	total := HeaderSize + int(h.PayloadLen) + TrailerSize
	if total > len(data) {
		return 0, false
	}
	payloadEnd := HeaderSize + int(h.PayloadLen)
	wantCRC := binary.LittleEndian.Uint32(data[payloadEnd:])
	if crc32.Checksum(data[HeaderSize:payloadEnd], castagnoli) != wantCRC {
		return 0, false
	}

	return total, true
}

// EncodeRecord appends one LXMF v1 record representing rec to dst.
// When compress is true, the payload is Zstd-compressed and FlagZstdPayload is set.
func EncodeRecord(dst []byte, rec *DeltaRecord, compress bool) ([]byte, error) {
	return EncodeRecordWithPool(dst, rec, compress, nil)
}

// EncodeRecordWithPool is EncodeRecord bounding temporary encode/compress
// scratch memory against pool when non-nil.
func EncodeRecordWithPool(dst []byte, rec *DeltaRecord, compress bool, pool *mem.BytePool) ([]byte, error) {
	if rec == nil {
		return nil, fmt.Errorf("%w: nil record", ErrCorrupt)
	}
	for i := range rec.Add {
		if rec.Add[i].Tier < 0 {
			return nil, fmt.Errorf("%w: negative tier %d", ErrCorrupt, rec.Add[i].Tier)
		}
		if rec.Add[i].Location > LocationS3 {
			return nil, fmt.Errorf("%w: invalid location %d", ErrCorrupt, rec.Add[i].Location)
		}
	}
	for i := range rec.Remove {
		if rec.Remove[i].Location > LocationS3 {
			return nil, fmt.Errorf("%w: invalid retired location %d", ErrCorrupt, rec.Remove[i].Location)
		}
	}
	for i := range rec.PendingGC {
		if rec.PendingGC[i].Location > LocationS3 {
			return nil, fmt.Errorf("%w: invalid pending GC location %d", ErrCorrupt, rec.PendingGC[i].Location)
		}
	}

	var flags uint16
	if rec.IsCheckpoint {
		flags |= FlagCheckpoint
	}
	if rec.IsFenceOnly {
		flags |= FlagFenceOnly
	}
	columnar := compress && len(rec.Add) >= columnarThreshold
	if compress {
		flags |= FlagZstdPayload
	}
	if columnar {
		flags |= FlagColumnarPayload
	}

	estRaw, hasKeyBounds, keyBoundsLen, hasBlobSidecars, blobSidecarsLen := estimatePayloadSize(rec)
	if !compress {
		start := len(dst)
		need := start + HeaderSize + estRaw + TrailerSize
		if cap(dst) < need {
			grown := make([]byte, start, need)
			copy(grown, dst)
			dst = grown
		}
		dst = append(dst, make([]byte, HeaderSize)...)
		payloadStart := len(dst)
		dst = appendPayloadRowMajor(dst, rec, hasKeyBounds, keyBoundsLen, hasBlobSidecars, blobSidecarsLen)
		payloadLen := len(dst) - payloadStart
		if payloadLen > maxPayloadBytes {
			return nil, fmt.Errorf("%w: payload length %d exceeds limit", ErrCorrupt, payloadLen)
		}
		writeHeader(dst[start:start+HeaderSize], rec, flags, uint32(payloadLen))
		payloadCRC := crc32.Checksum(dst[payloadStart:], castagnoli)
		dst = binary.LittleEndian.AppendUint32(dst, payloadCRC)

		return dst, nil
	}

	var reserved int64
	if pool != nil && estRaw > 0 {
		reserved = int64(estRaw)
		if err := pool.Reserve(reserved); err != nil {
			return nil, err
		}
	}

	rawHolder := scratchPool.Get().(*[]byte)
	raw := (*rawHolder)[:0]
	if cap(raw) < estRaw {
		raw = make([]byte, 0, estRaw)
	}
	if columnar {
		raw = appendPayloadColumnar(raw, rec, hasKeyBounds, keyBoundsLen, hasBlobSidecars, blobSidecarsLen)
	} else {
		raw = appendPayloadRowMajor(raw, rec, hasKeyBounds, keyBoundsLen, hasBlobSidecars, blobSidecarsLen)
	}
	if len(raw) > maxPayloadBytes {
		putScratch(rawHolder, raw)
		if reserved > 0 {
			pool.Release(reserved)
		}

		return nil, fmt.Errorf("%w: raw payload length %d exceeds limit", ErrCorrupt, len(raw))
	}

	enc := zstdEncPool.Get().(*zstd.Encoder)
	start := len(dst)
	dst = append(dst, make([]byte, HeaderSize)...)
	payloadStart := len(dst)
	dst = enc.EncodeAll(raw, dst)
	zstdEncPool.Put(enc)
	putScratch(rawHolder, raw)
	if reserved > 0 {
		pool.Release(reserved)
	}

	payloadLen := len(dst) - payloadStart
	if payloadLen > maxPayloadBytes {
		return nil, fmt.Errorf("%w: compressed payload length %d exceeds limit", ErrCorrupt, payloadLen)
	}
	writeHeader(dst[start:start+HeaderSize], rec, flags, uint32(payloadLen))
	payloadCRC := crc32.Checksum(dst[payloadStart:], castagnoli)
	dst = binary.LittleEndian.AppendUint32(dst, payloadCRC)

	return dst, nil
}

func putScratch(holder *[]byte, buf []byte) {
	if cap(buf) <= maxPooledBufCap {
		*holder = buf[:0]
		scratchPool.Put(holder)
	}
}

func estimatePayloadSize(rec *DeltaRecord) (size int, hasKeyBounds bool, keyBoundsLen int, hasBlobSidecars bool, blobSidecarsLen int) {
	n := 32
	for i := range rec.Add {
		p := &rec.Add[i]
		n += 76 + len(p.Key) + len(p.ETag)
		if ref := p.Impacts; ref != nil {
			n += 52 + len(ref.ETag)
		}
		if p.DeferredIndexes {
			n += 4
		}
		if p.TimeFolds != "" {
			n += 12 + len(p.TimeFolds)
		}
		if kb := p.KeyBounds; kb != nil && (len(kb.FirstKey) > 0 || len(kb.LastKey) > 0) {
			hasKeyBounds = true
		}
		if bs := p.BlobSidecar; bs != nil && len(bs.Name) > 0 {
			hasBlobSidecars = true
		}
	}
	if hasKeyBounds {
		for i := range rec.Add {
			var fkLen, lkLen int
			if kb := rec.Add[i].KeyBounds; kb != nil {
				fkLen, lkLen = len(kb.FirstKey), len(kb.LastKey)
			}
			keyBoundsLen += uvarintSize(uint64(fkLen)) + fkLen + uvarintSize(uint64(lkLen)) + lkLen
		}
		n += 12 + keyBoundsLen
	}
	if hasBlobSidecars {
		for i := range rec.Add {
			if bs := rec.Add[i].BlobSidecar; bs != nil && len(bs.Name) > 0 {
				blobSidecarsLen += uvarintSize(uint64(len(bs.Name))) + len(bs.Name) + uvarintSize(bs.Size) + 16
			} else {
				blobSidecarsLen++
			}
		}
		n += 12 + blobSidecarsLen
	}
	for i := range rec.Remove {
		n += 24 + len(rec.Remove[i].Key)
	}
	for i := range rec.PendingGC {
		n += 24 + len(rec.PendingGC[i].Key)
	}
	for _, k := range rec.PurgedGCKeys {
		n += 4 + len(k)
	}
	for i := range rec.Extensions {
		n += 12 + len(rec.Extensions[i].Value)
	}

	return n, hasKeyBounds, keyBoundsLen, hasBlobSidecars, blobSidecarsLen
}

func writeHeader(hdr []byte, rec *DeltaRecord, flags uint16, payloadLen uint32) {
	_ = hdr[HeaderSize-1]
	binary.LittleEndian.PutUint32(hdr[offMagic:], MagicLXMF)
	binary.LittleEndian.PutUint16(hdr[offVersion:], VersionV1)
	binary.LittleEndian.PutUint16(hdr[offFlags:], flags)
	binary.LittleEndian.PutUint64(hdr[offSeq:], rec.Seq)
	binary.LittleEndian.PutUint64(hdr[offParentSeq:], rec.ParentSeq)
	binary.LittleEndian.PutUint64(hdr[offWriterEpoch:], rec.WriterEpoch)
	copy(hdr[offWriterID:offCommitNonce], rec.WriterID[:])
	copy(hdr[offCommitNonce:offCommittedAt], rec.CommitNonce[:])
	binary.LittleEndian.PutUint64(hdr[offCommittedAt:], uint64(rec.CommittedAtMs))
	binary.LittleEndian.PutUint64(hdr[offWALWatermark:], rec.WALWatermarkSeq)
	binary.LittleEndian.PutUint64(hdr[offGCWatermark:], rec.GCWatermarkSeq)
	binary.LittleEndian.PutUint64(hdr[offNextRunID:], rec.NextRunID)
	binary.LittleEndian.PutUint32(hdr[offPayloadLen:], payloadLen)
	binary.LittleEndian.PutUint32(hdr[offHeaderCRC:], crc32.Checksum(hdr[:offHeaderCRC], castagnoli))
}

func appendPayloadRowMajor(dst []byte, rec *DeltaRecord, hasKeyBounds bool, keyBoundsLen int, hasBlobSidecars bool, blobSidecarsLen int) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(rec.Add)))
	for i := range rec.Add {
		p := &rec.Add[i]
		dst = binary.AppendUvarint(dst, p.PartID)
		dst = binary.AppendUvarint(dst, uint64(len(p.Key)))
		dst = append(dst, p.Key...)
		dst = binary.AppendUvarint(dst, uint64(len(p.ETag)))
		dst = append(dst, p.ETag...)
		dst = append(dst, p.SHA256[:]...)
		dst = append(dst, byte(p.Location))
		dst = binary.AppendUvarint(dst, p.Size)
		dst = binary.AppendUvarint(dst, p.Run)
		dst = binary.AppendUvarint(dst, uint64(p.Tier))
		dst = binary.AppendVarint(dst, p.Partition)
		dst = binary.AppendUvarint(dst, p.Rows)
		dst = binary.AppendUvarint(dst, p.RawBytes)
		dst = binary.AppendVarint(dst, p.MinTime)
		dst = binary.AppendVarint(dst, p.MaxTime)
		dst = binary.AppendUvarint(dst, p.Tail.FooterOff)
		dst = binary.AppendUvarint(dst, p.Tail.FooterLen)
		dst = binary.AppendUvarint(dst, p.Tail.DirsOff)
		dst = binary.AppendUvarint(dst, p.Tail.DirsLen)
	}

	return appendPayloadTail(dst, rec, hasKeyBounds, keyBoundsLen, hasBlobSidecars, blobSidecarsLen)
}

// appendPayloadColumnar encodes Add in field-grouped SoA order with common key
// prefix factoring, compact SHA256 presence bitmap, and delta-encoded monotonic
// integers so Zstd Huffman tables stay pure per field.
func appendPayloadColumnar(dst []byte, rec *DeltaRecord, hasKeyBounds bool, keyBoundsLen int, hasBlobSidecars bool, blobSidecarsLen int) []byte {
	parts := rec.Add
	n := len(parts)
	dst = binary.AppendUvarint(dst, uint64(n))
	if n > 0 {
		// 1. PartID (delta-varint)
		var prevU uint64
		for i := range parts {
			cur := parts[i].PartID
			dst = binary.AppendVarint(dst, int64(cur-prevU))
			prevU = cur
		}

		// 2. Keys: common prefix + suffix lengths + contiguous suffix bytes
		prefix := commonKeyPrefix(parts)
		dst = binary.AppendUvarint(dst, uint64(len(prefix)))
		dst = append(dst, prefix...)
		pLen := len(prefix)
		for i := range parts {
			dst = binary.AppendUvarint(dst, uint64(len(parts[i].Key)-pLen))
		}
		for i := range parts {
			dst = append(dst, parts[i].Key[pLen:]...)
		}

		// 3. ETags: lengths + contiguous bytes (pure hex alphabet for Zstd)
		for i := range parts {
			dst = binary.AppendUvarint(dst, uint64(len(parts[i].ETag)))
		}
		for i := range parts {
			dst = append(dst, parts[i].ETag...)
		}

		// 4. SHA256: 0 if all-zero, else 1 + bitset + non-zero 32-byte digests
		var zeroSHA [32]byte
		hasSHA := false
		for i := range parts {
			if parts[i].SHA256 != zeroSHA {
				hasSHA = true

				break
			}
		}
		if !hasSHA {
			dst = append(dst, 0)
		} else {
			dst = append(dst, 1)
			bmStart := len(dst)
			bmLen := (n + 7) >> 3
			dst = append(dst, make([]byte, bmLen)...)
			for i := range parts {
				if parts[i].SHA256 != zeroSHA {
					dst[bmStart+(i>>3)] |= 1 << (uint(i) & 7)
				}
			}
			for i := range parts {
				if parts[i].SHA256 != zeroSHA {
					dst = append(dst, parts[i].SHA256[:]...)
				}
			}
		}

		// 5. Location (raw bytes)
		for i := range parts {
			dst = append(dst, byte(parts[i].Location))
		}

		// 6. Size (delta-varint)
		prevU = 0
		for i := range parts {
			cur := parts[i].Size
			dst = binary.AppendVarint(dst, int64(cur-prevU))
			prevU = cur
		}

		// 7. Run (delta-varint)
		prevU = 0
		for i := range parts {
			cur := parts[i].Run
			dst = binary.AppendVarint(dst, int64(cur-prevU))
			prevU = cur
		}

		// 8. Tier (uvarint)
		for i := range parts {
			dst = binary.AppendUvarint(dst, uint64(parts[i].Tier))
		}

		// 9. Partition (delta-varint)
		var prevI int64
		for i := range parts {
			cur := parts[i].Partition
			dst = binary.AppendVarint(dst, cur-prevI)
			prevI = cur
		}

		// 10. Rows (delta-varint)
		prevU = 0
		for i := range parts {
			cur := parts[i].Rows
			dst = binary.AppendVarint(dst, int64(cur-prevU))
			prevU = cur
		}

		// 11. RawBytes (delta-varint)
		prevU = 0
		for i := range parts {
			cur := parts[i].RawBytes
			dst = binary.AppendVarint(dst, int64(cur-prevU))
			prevU = cur
		}

		// 12. MinTime (delta-varint) & MaxTime (delta from MinTime)
		prevI = 0
		for i := range parts {
			cur := parts[i].MinTime
			dst = binary.AppendVarint(dst, cur-prevI)
			prevI = cur
		}
		for i := range parts {
			dst = binary.AppendVarint(dst, parts[i].MaxTime-parts[i].MinTime)
		}

		// 13. TailHint: DirsOff (delta), DirsLen (delta), FooterOff-DirsOff, FooterLen (delta)
		prevU = 0
		for i := range parts {
			cur := parts[i].Tail.DirsOff
			dst = binary.AppendVarint(dst, int64(cur-prevU))
			prevU = cur
		}
		prevU = 0
		for i := range parts {
			cur := parts[i].Tail.DirsLen
			dst = binary.AppendVarint(dst, int64(cur-prevU))
			prevU = cur
		}
		for i := range parts {
			dst = binary.AppendVarint(dst, int64(parts[i].Tail.FooterOff-parts[i].Tail.DirsOff))
		}
		prevU = 0
		for i := range parts {
			cur := parts[i].Tail.FooterLen
			dst = binary.AppendVarint(dst, int64(cur-prevU))
			prevU = cur
		}
	}

	return appendPayloadTail(dst, rec, hasKeyBounds, keyBoundsLen, hasBlobSidecars, blobSidecarsLen)
}

func commonKeyPrefix(parts []PartEntry) string {
	if len(parts) == 0 {
		return ""
	}
	prefix := parts[0].Key
	if idx := strings.LastIndexByte(prefix, '/'); idx >= 0 {
		prefix = prefix[:idx+1]
	} else {
		return ""
	}
	for i := 1; i < len(parts); i++ {
		if !strings.HasPrefix(parts[i].Key, prefix) {
			return ""
		}
	}

	return prefix
}

func appendPayloadTail(dst []byte, rec *DeltaRecord, hasKeyBounds bool, keyBoundsLen int, hasBlobSidecars bool, blobSidecarsLen int) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(rec.Remove)))
	for i := range rec.Remove {
		dst = appendRetiredEntry(dst, &rec.Remove[i])
	}

	dst = binary.AppendUvarint(dst, uint64(len(rec.PendingGC)))
	for i := range rec.PendingGC {
		dst = appendRetiredEntry(dst, &rec.PendingGC[i])
	}

	dst = binary.AppendUvarint(dst, uint64(len(rec.PurgedGCKeys)))
	for _, k := range rec.PurgedGCKeys {
		dst = binary.AppendUvarint(dst, uint64(len(k)))
		dst = append(dst, k...)
	}

	// Sparse (index, size, tail length, ETag) records cost nothing for
	// local-only snapshots. The even tag lets older readers skip this cache.
	impactLen := 0
	for i := range rec.Add {
		if ref := rec.Add[i].Impacts; ref != nil {
			impactLen += uvarintSize(uint64(i)) + uvarintSize(ref.Size) + uvarintSize(ref.Tail) + uvarintSize(uint64(len(ref.ETag))) + len(ref.ETag)
		}
	}
	deferredLen := 0
	for i := range rec.Add {
		if rec.Add[i].DeferredIndexes {
			deferredLen += uvarintSize(uint64(i))
		}
	}
	extCount := len(rec.Extensions)
	if impactLen > 0 {
		extCount++
	}
	if deferredLen > 0 {
		extCount++
	}
	foldsLen := 0
	for i := range rec.Add {
		n := len(rec.Add[i].TimeFolds)
		foldsLen += uvarintSize(uint64(n)) + n
	}
	// Without a remote summary every length is a single zero byte.
	if foldsLen == len(rec.Add) {
		foldsLen = 0
	} else {
		extCount++
	}
	if hasKeyBounds {
		extCount++
	}
	if hasBlobSidecars {
		extCount++
	}
	dst = binary.AppendUvarint(dst, uint64(extCount))
	for i := range rec.Extensions {
		ext := &rec.Extensions[i]
		dst = binary.AppendUvarint(dst, ext.Tag)
		dst = binary.AppendUvarint(dst, uint64(len(ext.Value)))
		dst = append(dst, ext.Value...)
	}
	if impactLen > 0 {
		dst = binary.AppendUvarint(dst, ExtTagPartImpacts)
		dst = binary.AppendUvarint(dst, uint64(impactLen))
		for i := range rec.Add {
			if ref := rec.Add[i].Impacts; ref != nil {
				dst = binary.AppendUvarint(dst, uint64(i))
				dst = binary.AppendUvarint(dst, ref.Size)
				dst = binary.AppendUvarint(dst, ref.Tail)
				dst = binary.AppendUvarint(dst, uint64(len(ref.ETag)))
				dst = append(dst, ref.ETag...)
			}
		}
	}
	if deferredLen > 0 {
		dst = binary.AppendUvarint(dst, ExtTagPartDeferredIndexes)
		dst = binary.AppendUvarint(dst, uint64(deferredLen))
		for i := range rec.Add {
			if rec.Add[i].DeferredIndexes {
				dst = binary.AppendUvarint(dst, uint64(i))
			}
		}
	}
	if foldsLen > 0 {
		dst = binary.AppendUvarint(dst, ExtTagPartTimeFolds)
		dst = binary.AppendUvarint(dst, uint64(foldsLen))
		for i := range rec.Add {
			f := rec.Add[i].TimeFolds
			dst = binary.AppendUvarint(dst, uint64(len(f)))
			dst = append(dst, f...)
		}
	}
	if hasKeyBounds {
		dst = binary.AppendUvarint(dst, ExtTagPartKeyBounds)
		dst = binary.AppendUvarint(dst, uint64(keyBoundsLen))
		for i := range rec.Add {
			var fk, lk string
			if kb := rec.Add[i].KeyBounds; kb != nil {
				fk, lk = kb.FirstKey, kb.LastKey
			}
			dst = binary.AppendUvarint(dst, uint64(len(fk)))
			dst = append(dst, fk...)
			dst = binary.AppendUvarint(dst, uint64(len(lk)))
			dst = append(dst, lk...)
		}
	}
	if hasBlobSidecars {
		dst = binary.AppendUvarint(dst, ExtTagPartBlobSidecars)
		dst = binary.AppendUvarint(dst, uint64(blobSidecarsLen))
		for i := range rec.Add {
			if bs := rec.Add[i].BlobSidecar; bs != nil && len(bs.Name) > 0 {
				dst = binary.AppendUvarint(dst, uint64(len(bs.Name)))
				dst = append(dst, bs.Name...)
				dst = binary.AppendUvarint(dst, bs.Size)
				dst = append(dst, bs.SHA256Prefix[:]...)
			} else {
				dst = append(dst, 0)
			}
		}
	}

	return dst
}

func uvarintSize(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

func appendRetiredEntry(dst []byte, r *RetiredEntry) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(r.Key)))
	dst = append(dst, r.Key...)
	dst = append(dst, byte(r.Location))
	dst = binary.AppendUvarint(dst, r.Size)
	dst = binary.AppendVarint(dst, r.RetiredAtMs)
	dst = binary.AppendUvarint(dst, r.RetiredAtSeq)

	return dst
}

// DecodeRecord validates and decodes one complete LXMF v1 record from data.
// Trailing bytes past the single record are rejected as ErrCorrupt.
func DecodeRecord(data []byte) (DeltaRecord, error) {
	return DecodeRecordWithPool(data, nil)
}

// DecodeRecordWithPool decodes one complete LXMF v1 record, bounding Zstd
// decompression scratch against pool when non-nil.
func DecodeRecordWithPool(data []byte, pool *mem.BytePool) (DeltaRecord, error) {
	rec, consumed, err := DecodeRecordPrefixWithPool(data, pool)
	if err != nil {
		return DeltaRecord{}, err
	}
	if consumed != len(data) {
		return DeltaRecord{}, fmt.Errorf("%w: %d trailing bytes after record", ErrCorrupt, len(data)-consumed)
	}

	return rec, nil
}

// DecodeRecordPrefixWithPool decodes the first LXMF v1 record starting at
// data[0] and returns the decoded record along with the exact bytes consumed.
func DecodeRecordPrefixWithPool(data []byte, pool *mem.BytePool) (DeltaRecord, int, error) {
	h, err := DecodeHeader(data)
	if err != nil {
		return DeltaRecord{}, 0, err
	}
	payloadEnd := HeaderSize + int(h.PayloadLen)
	total := payloadEnd + TrailerSize
	if total > len(data) {
		return DeltaRecord{}, 0, fmt.Errorf("%w: truncated payload (%d of %d bytes)", ErrCorrupt, len(data), total)
	}
	wirePayload := data[HeaderSize:payloadEnd]
	wantCRC := binary.LittleEndian.Uint32(data[payloadEnd:])
	if crc32.Checksum(wirePayload, castagnoli) != wantCRC {
		return DeltaRecord{}, 0, fmt.Errorf("%w: payload crc32c mismatch", ErrCorrupt)
	}

	rec := DeltaRecord{
		Seq:             h.Seq,
		ParentSeq:       h.ParentSeq,
		WriterEpoch:     h.WriterEpoch,
		WriterID:        h.WriterID,
		CommitNonce:     h.CommitNonce,
		CommittedAtMs:   h.CommittedAtMs,
		WALWatermarkSeq: h.WALWatermarkSeq,
		GCWatermarkSeq:  h.GCWatermarkSeq,
		NextRunID:       h.NextRunID,
		IsCheckpoint:    h.Flags&FlagCheckpoint != 0,
		IsFenceOnly:     h.Flags&FlagFenceOnly != 0,
	}

	var (
		rawPayload    = wirePayload
		scratchHolder *[]byte
		decompressed  []byte
		reserved      int64
	)
	if h.Flags&FlagZstdPayload != 0 {
		dec := zstdDecPool.Get().(*zstd.Decoder)
		scratchHolder = scratchPool.Get().(*[]byte)
		scratch := (*scratchHolder)[:0]

		if pool != nil {
			est := min(int64(len(wirePayload))*4, maxPayloadBytes)
			if est > 0 {
				if err := pool.Reserve(est); err != nil {
					zstdDecPool.Put(dec)
					putScratch(scratchHolder, scratch)

					return DeltaRecord{}, 0, err
				}
				reserved = est
			}
		}

		var derr error
		decompressed, derr = dec.DecodeAll(wirePayload, scratch)
		zstdDecPool.Put(dec)
		if derr != nil {
			if reserved > 0 {
				pool.Release(reserved)
			}
			putScratch(scratchHolder, decompressed)

			return DeltaRecord{}, 0, fmt.Errorf("%w: zstd decode: %w", ErrCorrupt, derr)
		}
		if len(decompressed) > maxPayloadBytes {
			if reserved > 0 {
				pool.Release(reserved)
			}
			putScratch(scratchHolder, decompressed)

			return DeltaRecord{}, 0, fmt.Errorf("%w: decompressed payload %d exceeds limit", ErrCorrupt, len(decompressed))
		}
		rawPayload = decompressed
	}

	var decErr error
	if h.Flags&FlagColumnarPayload != 0 {
		decErr = decodePayloadColumnar(rawPayload, &rec)
	} else {
		decErr = decodePayloadRowMajor(rawPayload, &rec)
	}
	if scratchHolder != nil {
		if reserved > 0 {
			pool.Release(reserved)
		}
		putScratch(scratchHolder, decompressed)
	}
	if decErr != nil {
		return DeltaRecord{}, 0, decErr
	}

	return rec, total, nil
}

// stringArena packs all decoded Key and ETag strings into contiguous slabs so
// decoding a 50,000-part checkpoint issues O(1) heap allocations instead of
// 100,000 individual string allocations. Slabs are never mutated once written.
type stringArena struct {
	buf []byte
}

func newStringArena(est int) stringArena {
	if est <= 0 {
		return stringArena{}
	}
	if est > maxInitialArenaCap {
		est = maxInitialArenaCap
	}

	return stringArena{buf: make([]byte, 0, est)}
}

func (a *stringArena) clone(src []byte) string {
	n := len(src)
	if n == 0 {
		return ""
	}
	if cap(a.buf)-len(a.buf) < n {
		nextCap := max(len(a.buf)*2, n, 4096)
		a.buf = make([]byte, 0, nextCap)
	}
	off := len(a.buf)
	a.buf = append(a.buf, src...)

	return unsafe.String(&a.buf[off], n)
}

func (a *stringArena) clonePrefixed(prefix string, suffix []byte) string {
	n := len(prefix) + len(suffix)
	if n == 0 {
		return ""
	}
	if cap(a.buf)-len(a.buf) < n {
		nextCap := max(len(a.buf)*2, n, 4096)
		a.buf = make([]byte, 0, nextCap)
	}
	off := len(a.buf)
	a.buf = append(a.buf, prefix...)
	a.buf = append(a.buf, suffix...)

	return unsafe.String(&a.buf[off], n)
}

func zigzagDecode(ux uint64) int64 {
	return int64(ux>>1) ^ -int64(ux&1)
}

type payloadReader struct {
	buf []byte
	bad bool
}

func (r *payloadReader) uvarint() uint64 {
	v, n := binary.Uvarint(r.buf)
	if n <= 0 {
		r.bad = true

		return 0
	}
	r.buf = r.buf[n:]

	return v
}

func (r *payloadReader) varint() int64 {
	return zigzagDecode(r.uvarint())
}

func (r *payloadReader) readBytes(n uint64) []byte {
	if n > uint64(len(r.buf)) {
		r.bad = true

		return nil
	}
	out := r.buf[:n]
	r.buf = r.buf[n:]

	return out
}

func (r *payloadReader) readByte() byte {
	if len(r.buf) == 0 {
		r.bad = true

		return 0
	}
	b := r.buf[0]
	r.buf = r.buf[1:]

	return b
}

func decodePayloadRowMajor(payload []byte, rec *DeltaRecord) error {
	arena := newStringArena((len(payload)*5)/8 + 128)

	return decodePayloadRowMajorWithArena(payload, rec, &arena, nil)
}

// decodePayloadRowMajorWithArena decodes a row-major LXMF v1 payload using a
// caller-supplied stringArena and optional scratch PartEntry slice so
// sequential local MANIFEST log replay allocates O(1) objects across all records.
func decodePayloadRowMajorWithArena(payload []byte, rec *DeltaRecord, arena *stringArena, partScratch []PartEntry) error {
	r := payloadReader{buf: payload}

	addedCount := r.uvarint()
	if r.bad {
		return fmt.Errorf("%w: truncated added_count", ErrCorrupt)
	}
	if addedCount > 0 {
		maxAdded := uint64(len(r.buf)) / minPartEntryWireBytes
		if addedCount > maxAdded {
			return fmt.Errorf("%w: added_count %d exceeds payload capacity", ErrCorrupt, addedCount)
		}
		var added []PartEntry
		if partScratch != nil && int(addedCount) <= cap(partScratch) {
			added = partScratch[:addedCount]
			clear(added)
		} else {
			added = make([]PartEntry, addedCount)
		}
		for i := range added {
			p := &added[i]
			p.PartID = r.uvarint()
			keyLen := r.uvarint()
			p.Key = arena.clone(r.readBytes(keyLen))
			etagLen := r.uvarint()
			p.ETag = arena.clone(r.readBytes(etagLen))
			sha := r.readBytes(32)
			if r.bad {
				return fmt.Errorf("%w: truncated part entry %d", ErrCorrupt, i)
			}
			copy(p.SHA256[:], sha)
			loc := Location(r.readByte())
			if loc > LocationS3 {
				return fmt.Errorf("%w: invalid location %d", ErrCorrupt, loc)
			}
			p.Location = loc
			p.Size = r.uvarint()
			p.Run = r.uvarint()
			tier := r.uvarint()
			if tier > math.MaxInt {
				return fmt.Errorf("%w: tier overflow %d", ErrCorrupt, tier)
			}
			p.Tier = int(tier)
			p.Partition = r.varint()
			p.Rows = r.uvarint()
			p.RawBytes = r.uvarint()
			p.MinTime = r.varint()
			p.MaxTime = r.varint()
			p.Tail.FooterOff = r.uvarint()
			p.Tail.FooterLen = r.uvarint()
			p.Tail.DirsOff = r.uvarint()
			p.Tail.DirsLen = r.uvarint()
			if r.bad {
				return fmt.Errorf("%w: truncated part entry %d", ErrCorrupt, i)
			}
		}
		rec.Add = added
	}

	return decodePayloadTail(&r, arena, rec)
}

func decodePayloadColumnar(payload []byte, rec *DeltaRecord) error {
	r := payloadReader{buf: payload}
	addedCount := r.uvarint()
	if r.bad {
		return fmt.Errorf("%w: truncated columnar added_count", ErrCorrupt)
	}
	var arena stringArena
	if addedCount > 0 {
		maxAdded := uint64(len(r.buf)) / minColumnarPartEntryWireBytes
		if addedCount > maxAdded {
			return fmt.Errorf("%w: columnar added_count %d exceeds payload capacity", ErrCorrupt, addedCount)
		}
		n := int(addedCount)
		added := make([]PartEntry, n)

		// 1. PartID (delta-varint)
		buf := r.buf
		var prevU uint64
		for i := range added {
			ux, consumed := binary.Uvarint(buf)
			if consumed <= 0 {
				return fmt.Errorf("%w: truncated columnar PartID", ErrCorrupt)
			}
			buf = buf[consumed:]
			prevU += uint64(zigzagDecode(ux))
			added[i].PartID = prevU
		}
		r.buf = buf

		// 2. Keys: prefix + suffix lengths + contiguous suffix bytes
		prefixLen := r.uvarint()
		prefixBytes := r.readBytes(prefixLen)
		if r.bad {
			return fmt.Errorf("%w: truncated columnar key prefix", ErrCorrupt)
		}
		keyLensBuf := r.buf
		buf = r.buf
		var totalKeyBytes uint64
		for range n {
			v, consumed := binary.Uvarint(buf)
			if consumed <= 0 {
				return fmt.Errorf("%w: truncated columnar key lengths", ErrCorrupt)
			}
			buf = buf[consumed:]
			totalKeyBytes += v
		}
		r.buf = buf
		if totalKeyBytes > uint64(len(r.buf)) {
			return fmt.Errorf("%w: truncated columnar key lengths", ErrCorrupt)
		}
		keyData := r.readBytes(totalKeyBytes)

		// Peek total ETag bytes to size stringArena to the exact byte total in 1 alloc.
		etagLensBuf := r.buf
		buf = r.buf
		var totalETagBytes uint64
		for range n {
			v, consumed := binary.Uvarint(buf)
			if consumed <= 0 {
				return fmt.Errorf("%w: truncated columnar etag lengths", ErrCorrupt)
			}
			buf = buf[consumed:]
			totalETagBytes += v
		}
		r.buf = buf
		if totalETagBytes > uint64(len(r.buf)) {
			return fmt.Errorf("%w: truncated columnar etag lengths", ErrCorrupt)
		}
		etagData := r.readBytes(totalETagBytes)

		exactStringBytes := int(totalKeyBytes) + n*len(prefixBytes) + int(totalETagBytes) + 64
		arena = newStringArena(exactStringBytes)

		if len(prefixBytes) == 0 {
			kb := keyLensBuf
			off := 0
			for i := range added {
				l, consumed := binary.Uvarint(kb)
				kb = kb[consumed:]
				added[i].Key = arena.clone(keyData[off : off+int(l)])
				off += int(l)
			}
		} else {
			prefixStr := string(prefixBytes)
			kb := keyLensBuf
			off := 0
			for i := range added {
				l, consumed := binary.Uvarint(kb)
				kb = kb[consumed:]
				added[i].Key = arena.clonePrefixed(prefixStr, keyData[off:off+int(l)])
				off += int(l)
			}
		}
		eb := etagLensBuf
		eoff := 0
		for i := range added {
			l, consumed := binary.Uvarint(eb)
			eb = eb[consumed:]
			added[i].ETag = arena.clone(etagData[eoff : eoff+int(l)])
			eoff += int(l)
		}

		// 4. SHA256
		hasSHA := r.readByte()
		if r.bad || (hasSHA != 0 && hasSHA != 1) {
			return fmt.Errorf("%w: invalid columnar sha256 flag", ErrCorrupt)
		}
		if hasSHA == 1 {
			bm := r.readBytes(uint64((n + 7) >> 3))
			if r.bad {
				return fmt.Errorf("%w: truncated columnar sha256 bitmap", ErrCorrupt)
			}
			for i := range added {
				if bm[i>>3]&(1<<(uint(i)&7)) != 0 {
					sha := r.readBytes(32)
					if r.bad {
						return fmt.Errorf("%w: truncated columnar sha256 %d", ErrCorrupt, i)
					}
					copy(added[i].SHA256[:], sha)
				}
			}
		}

		// 5. Location
		locs := r.readBytes(uint64(n))
		if r.bad {
			return fmt.Errorf("%w: truncated columnar locations", ErrCorrupt)
		}
		for i, b := range locs {
			loc := Location(b)
			if loc > LocationS3 {
				return fmt.Errorf("%w: invalid location %d", ErrCorrupt, loc)
			}
			added[i].Location = loc
		}

		// 6..13. Numeric columns in tight register-resident varint loops.
		buf = r.buf
		var consumed int
		var ux uint64

		prevU = 0
		for i := range added {
			ux, consumed = binary.Uvarint(buf)
			if consumed <= 0 {
				return fmt.Errorf("%w: truncated columnar Size", ErrCorrupt)
			}
			buf = buf[consumed:]
			prevU += uint64(zigzagDecode(ux))
			added[i].Size = prevU
		}

		prevU = 0
		for i := range added {
			ux, consumed = binary.Uvarint(buf)
			if consumed <= 0 {
				return fmt.Errorf("%w: truncated columnar Run", ErrCorrupt)
			}
			buf = buf[consumed:]
			prevU += uint64(zigzagDecode(ux))
			added[i].Run = prevU
		}

		for i := range added {
			ux, consumed = binary.Uvarint(buf)
			if consumed <= 0 {
				return fmt.Errorf("%w: truncated columnar Tier", ErrCorrupt)
			}
			buf = buf[consumed:]
			if ux > math.MaxInt {
				return fmt.Errorf("%w: tier overflow %d", ErrCorrupt, ux)
			}
			added[i].Tier = int(ux)
		}

		var prevI int64
		for i := range added {
			ux, consumed = binary.Uvarint(buf)
			if consumed <= 0 {
				return fmt.Errorf("%w: truncated columnar Partition", ErrCorrupt)
			}
			buf = buf[consumed:]
			prevI += zigzagDecode(ux)
			added[i].Partition = prevI
		}

		prevU = 0
		for i := range added {
			ux, consumed = binary.Uvarint(buf)
			if consumed <= 0 {
				return fmt.Errorf("%w: truncated columnar Rows", ErrCorrupt)
			}
			buf = buf[consumed:]
			prevU += uint64(zigzagDecode(ux))
			added[i].Rows = prevU
		}

		prevU = 0
		for i := range added {
			ux, consumed = binary.Uvarint(buf)
			if consumed <= 0 {
				return fmt.Errorf("%w: truncated columnar RawBytes", ErrCorrupt)
			}
			buf = buf[consumed:]
			prevU += uint64(zigzagDecode(ux))
			added[i].RawBytes = prevU
		}

		prevI = 0
		for i := range added {
			ux, consumed = binary.Uvarint(buf)
			if consumed <= 0 {
				return fmt.Errorf("%w: truncated columnar MinTime", ErrCorrupt)
			}
			buf = buf[consumed:]
			prevI += zigzagDecode(ux)
			added[i].MinTime = prevI
		}
		for i := range added {
			ux, consumed = binary.Uvarint(buf)
			if consumed <= 0 {
				return fmt.Errorf("%w: truncated columnar MaxTime", ErrCorrupt)
			}
			buf = buf[consumed:]
			added[i].MaxTime = added[i].MinTime + zigzagDecode(ux)
		}

		prevU = 0
		for i := range added {
			ux, consumed = binary.Uvarint(buf)
			if consumed <= 0 {
				return fmt.Errorf("%w: truncated columnar DirsOff", ErrCorrupt)
			}
			buf = buf[consumed:]
			prevU += uint64(zigzagDecode(ux))
			added[i].Tail.DirsOff = prevU
		}
		prevU = 0
		for i := range added {
			ux, consumed = binary.Uvarint(buf)
			if consumed <= 0 {
				return fmt.Errorf("%w: truncated columnar DirsLen", ErrCorrupt)
			}
			buf = buf[consumed:]
			prevU += uint64(zigzagDecode(ux))
			added[i].Tail.DirsLen = prevU
		}
		for i := range added {
			ux, consumed = binary.Uvarint(buf)
			if consumed <= 0 {
				return fmt.Errorf("%w: truncated columnar FooterOff", ErrCorrupt)
			}
			buf = buf[consumed:]
			added[i].Tail.FooterOff = added[i].Tail.DirsOff + uint64(zigzagDecode(ux))
		}
		prevU = 0
		for i := range added {
			ux, consumed = binary.Uvarint(buf)
			if consumed <= 0 {
				return fmt.Errorf("%w: truncated columnar FooterLen", ErrCorrupt)
			}
			buf = buf[consumed:]
			prevU += uint64(zigzagDecode(ux))
			added[i].Tail.FooterLen = prevU
		}
		r.buf = buf
		rec.Add = added
	} else {
		arena = newStringArena(128)
	}

	return decodePayloadTail(&r, &arena, rec)
}

func decodePayloadTail(r *payloadReader, arena *stringArena, rec *DeltaRecord) error {
	removedCount := r.uvarint()
	if r.bad {
		return fmt.Errorf("%w: truncated removed_count", ErrCorrupt)
	}
	if removedCount > 0 {
		if removedCount > uint64(len(r.buf))/minRetiredEntryWireBytes {
			return fmt.Errorf("%w: removed_count %d exceeds payload capacity", ErrCorrupt, removedCount)
		}
		removed, err := decodeRetiredEntries(r, arena, int(removedCount))
		if err != nil {
			return err
		}
		rec.Remove = removed
	}

	pendingCount := r.uvarint()
	if r.bad {
		return fmt.Errorf("%w: truncated pending_gc_count", ErrCorrupt)
	}
	if pendingCount > 0 {
		if pendingCount > uint64(len(r.buf))/minRetiredEntryWireBytes {
			return fmt.Errorf("%w: pending_gc_count %d exceeds payload capacity", ErrCorrupt, pendingCount)
		}
		pending, err := decodeRetiredEntries(r, arena, int(pendingCount))
		if err != nil {
			return err
		}
		rec.PendingGC = pending
	}

	purgedCount := r.uvarint()
	if r.bad {
		return fmt.Errorf("%w: truncated purged_gc_count", ErrCorrupt)
	}
	if purgedCount > 0 {
		if purgedCount > uint64(len(r.buf)) {
			return fmt.Errorf("%w: purged_gc_count %d exceeds payload capacity", ErrCorrupt, purgedCount)
		}
		purged := make([]string, purgedCount)
		for i := range purged {
			kLen := r.uvarint()
			purged[i] = arena.clone(r.readBytes(kLen))
			if r.bad {
				return fmt.Errorf("%w: truncated purged_gc entry %d", ErrCorrupt, i)
			}
		}
		rec.PurgedGCKeys = purged
	}

	extCount := r.uvarint()
	if r.bad {
		return fmt.Errorf("%w: truncated ext_count", ErrCorrupt)
	}
	if extCount > 0 {
		if extCount > uint64(len(r.buf))/minExtensionWireBytes {
			return fmt.Errorf("%w: ext_count %d exceeds payload capacity", ErrCorrupt, extCount)
		}
		var exts []Extension
		for i := range extCount {
			tag := r.uvarint()
			valLen := r.uvarint()
			val := r.readBytes(valLen)
			if r.bad {
				return fmt.Errorf("%w: truncated extension %d", ErrCorrupt, i)
			}
			switch tag {
			case ExtTagLoadLedgerEntry, ExtTagDeleteMeta, ExtTagWALCommittedSeqs:
				cp := make([]byte, len(val))
				copy(cp, val)
				exts = append(exts, Extension{Tag: tag, Value: cp})
			case ExtTagPartTimeFolds:
				fr := payloadReader{buf: val}
				for j := range rec.Add {
					rec.Add[j].TimeFolds = arena.clone(fr.readBytes(fr.uvarint()))
				}
				if fr.bad || len(fr.buf) != 0 {
					return fmt.Errorf("%w: malformed part time folds", ErrCorrupt)
				}
			case ExtTagPartKeyBounds:
				if err := decodePartKeyBounds(val, arena, rec.Add); err != nil {
					return err
				}
			case ExtTagPartImpacts:
				ir := payloadReader{buf: val}
				for len(ir.buf) > 0 {
					idx, size, tail := ir.uvarint(), ir.uvarint(), ir.uvarint()
					etag := ir.readBytes(ir.uvarint())
					if ir.bad || idx >= uint64(len(rec.Add)) || rec.Add[idx].Impacts != nil || tail == 0 || tail > size || size > 1<<32 {
						return fmt.Errorf("%w: invalid impact directory reference", ErrCorrupt)
					}
					rec.Add[idx].Impacts = &ImpactRef{Size: size, Tail: tail, ETag: arena.clone(etag)}
				}
			case ExtTagPartDeferredIndexes:
				dr := payloadReader{buf: val}
				for len(dr.buf) > 0 {
					idx := dr.uvarint()
					if dr.bad || idx >= uint64(len(rec.Add)) {
						return fmt.Errorf("%w: invalid deferred index part reference", ErrCorrupt)
					}
					rec.Add[idx].DeferredIndexes = true
				}
			case ExtTagPartBlobSidecars:
				if err := decodePartBlobSidecars(val, arena, rec.Add); err != nil {
					return err
				}
			default:
				// Unknown mandatory tags (bit0 == 1) fail decode; optional tags
				// (bit0 == 0) are skipped by length for forward compatibility.
				if tag&1 != 0 {
					return fmt.Errorf("%w: tag %d", ErrUnsupportedExtension, tag)
				}
			}
		}
		rec.Extensions = exts
	}

	if len(r.buf) != 0 {
		return fmt.Errorf("%w: %d unparsed payload bytes", ErrCorrupt, len(r.buf))
	}

	return nil
}

func decodePartKeyBounds(val []byte, arena *stringArena, added []PartEntry) error {
	kr := payloadReader{buf: val}
	var slab []PartKeyBounds
	for i := range added {
		fkLen := kr.uvarint()
		fk := kr.readBytes(fkLen)
		lkLen := kr.uvarint()
		lk := kr.readBytes(lkLen)
		if kr.bad {
			return fmt.Errorf("%w: truncated part key bounds at %d", ErrCorrupt, i)
		}
		if len(fk) > 0 || len(lk) > 0 {
			if slab == nil {
				slab = make([]PartKeyBounds, len(added))
			}
			slab[i] = PartKeyBounds{
				FirstKey: arena.clone(fk),
				LastKey:  arena.clone(lk),
			}
			added[i].KeyBounds = &slab[i]
		}
	}
	if len(kr.buf) != 0 {
		return fmt.Errorf("%w: %d trailing bytes in part key bounds", ErrCorrupt, len(kr.buf))
	}
	return nil
}

func decodePartBlobSidecars(val []byte, arena *stringArena, added []PartEntry) error {
	br := payloadReader{buf: val}
	var slab []BlobSidecarRef
	for i := range added {
		nameLen := br.uvarint()
		name := br.readBytes(nameLen)
		if br.bad {
			return fmt.Errorf("%w: truncated part blob sidecar at %d", ErrCorrupt, i)
		}
		if len(name) == 0 {
			continue
		}
		size := br.uvarint()
		pfx := br.readBytes(16)
		if br.bad || len(pfx) != 16 {
			return fmt.Errorf("%w: truncated part blob sidecar payload at %d", ErrCorrupt, i)
		}
		if slab == nil {
			slab = make([]BlobSidecarRef, len(added))
		}
		slab[i] = BlobSidecarRef{
			Name: arena.clone(name),
			Size: size,
		}
		copy(slab[i].SHA256Prefix[:], pfx)
		added[i].BlobSidecar = &slab[i]
	}
	if len(br.buf) != 0 {
		return fmt.Errorf("%w: %d trailing bytes in part blob sidecars", ErrCorrupt, len(br.buf))
	}
	return nil
}

func decodeRetiredEntries(r *payloadReader, arena *stringArena, n int) ([]RetiredEntry, error) {
	out := make([]RetiredEntry, n)
	for i := range out {
		e := &out[i]
		kLen := r.uvarint()
		e.Key = arena.clone(r.readBytes(kLen))
		loc := Location(r.readByte())
		if r.bad {
			return nil, fmt.Errorf("%w: truncated retired entry %d", ErrCorrupt, i)
		}
		if loc > LocationS3 {
			return nil, fmt.Errorf("%w: invalid retired location %d", ErrCorrupt, loc)
		}
		e.Location = loc
		e.Size = r.uvarint()
		e.RetiredAtMs = r.varint()
		e.RetiredAtSeq = r.uvarint()
		if r.bad {
			return nil, fmt.Errorf("%w: truncated retired entry %d", ErrCorrupt, i)
		}
	}

	return out, nil
}
