package wal

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"slices"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

const (
	// FrameMagic is ASCII "LXWL" encoded as a little-endian uint32.
	FrameMagic uint32 = 0x4C57584C
	// FrameVersion is the current binary LXWL frame format version.
	FrameVersion uint8 = 1

	frameHeaderSize  = 44
	frameTrailerSize = 4

	// payloadPrefixReserve is the leading byte reserve in staging buffers so
	// uvarint(record_count) can be written right before the first record with
	// zero memmove and zero heap allocation.
	payloadPrefixReserve = binary.MaxVarintLen64

	// MaxFrameUncompressedBytes caps decoded payload allocation to protect
	// against corrupt length fields causing OOM.
	MaxFrameUncompressedBytes = 256 << 20

	// precompressMinBytes is the payload size threshold above which callers
	// pre-compress single-record LXWL frames in parallel on their own goroutines
	// outside the group-commit mutex, avoiding single-core LZ4 bottlenecks.
	precompressMinBytes = 4 << 10

	// maxPooledPrecompBytes caps buffers returned to the caller-side
	// pre-compression pools so oversized spikes do not stay pinned.
	maxPooledPrecompBytes = 8 << 20

	intakeFlagText uint8 = 1 << 0
)

// Codec identifies payload compression inside an LXWL frame.
type Codec uint8

const (
	CodecNone Codec = 0
	CodecLZ4  Codec = 1
	CodecZstd Codec = 2
)

var (
	crc32cTable = crc32.MakeTable(crc32.Castagnoli)
	lz4CompPool = sync.Pool{
		New: func() any { return new(lz4.Compressor) },
	}
	decodeBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, 256<<10)
			return &b
		},
	}
	precompRawPool = sync.Pool{
		New: func() any {
			b := make([]byte, payloadPrefixReserve, 128<<10)
			return &b
		},
	}
	precompFramePool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, 128<<10)
			return &b
		},
	}
)

// FrameHeader holds the fixed 44-byte LXWL frame header fields.
type FrameHeader struct {
	Magic           uint32
	Version         uint8
	Codec           Codec
	Flags           uint16
	FirstWALSeq     uint64
	LastWALSeq      uint64
	TimestampNs     int64
	PayloadLen      uint32
	UncompressedLen uint32
	HeaderCRC32C    uint32
}

// appendRecordPayload encodes one WAL record into dst with a single capacity
// check so the hot mutex-guarded staging path avoids per-field growslice checks.
func appendRecordPayload(dst []byte, firstSeq, seq uint64, rec Record) []byte {
	maxNeed := 5*binary.MaxVarintLen64 + 1 + len(rec.Index) + len(rec.Lines)
	base := len(dst)
	dst = slices.Grow(dst, maxNeed)[:base+maxNeed]
	buf := dst[base:]

	pos := binary.PutUvarint(buf, seq-firstSeq)
	pos += binary.PutUvarint(buf[pos:], uint64(len(rec.Index)))
	pos += copy(buf[pos:], rec.Index)
	if rec.Text {
		buf[pos] = intakeFlagText
	} else {
		buf[pos] = 0
	}
	pos++
	pos += binary.PutVarint(buf[pos:], rec.Since)
	pos += binary.PutVarint(buf[pos:], rec.AtNS)
	pos += binary.PutUvarint(buf[pos:], uint64(len(rec.Lines)))
	pos += copy(buf[pos:], rec.Lines)
	return dst[:base+pos]
}

// finalizeRawPayload writes uvarint(recordCount) immediately ahead of
// staged[payloadPrefixReserve:] and returns the contiguous raw payload slice.
func finalizeRawPayload(staged []byte, recordCount uint64) []byte {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], recordCount)
	start := payloadPrefixReserve - n
	copy(staged[start:payloadPrefixReserve], tmp[:n])
	return staged[start:]
}

// encodeFrameFromRaw compresses rawPayload into dst using the provided reusable
// compressor/encoder, writes the 44-byte LXWL header + 4-byte PayloadCRC32C
// trailer, and returns the resulting frame slice.
func encodeFrameFromRaw(
	dst []byte,
	rawPayload []byte,
	codec Codec,
	firstSeq, lastSeq uint64,
	tsNs int64,
	lz4Comp *lz4.Compressor,
	zstdEnc *zstd.Encoder,
) ([]byte, error) {
	if len(rawPayload) > MaxFrameUncompressedBytes {
		return nil, fmt.Errorf("wal: frame payload %d exceeds limit %d", len(rawPayload), MaxFrameUncompressedBytes)
	}
	uncompressedLen := len(rawPayload)
	actualCodec := codec

	var compressedLen int
	switch codec {
	case CodecNone:
		need := frameHeaderSize + uncompressedLen + frameTrailerSize
		dst = ensureCap(dst, need)[:need]
		copy(dst[frameHeaderSize:], rawPayload)
		compressedLen = uncompressedLen

	case CodecLZ4:
		bound := lz4.CompressBlockBound(uncompressedLen)
		need := frameHeaderSize + max(bound, uncompressedLen) + frameTrailerSize
		dst = ensureCap(dst, need)[:need]
		comp := lz4Comp
		if comp == nil {
			comp = lz4CompPool.Get().(*lz4.Compressor)
			defer lz4CompPool.Put(comp)
		}
		n, err := comp.CompressBlock(rawPayload, dst[frameHeaderSize:frameHeaderSize+bound])
		if err != nil || n <= 0 || n >= uncompressedLen {
			// Incompressible payload: store raw to avoid expansion.
			actualCodec = CodecNone
			copy(dst[frameHeaderSize:], rawPayload)
			compressedLen = uncompressedLen
		} else {
			compressedLen = n
		}

	case CodecZstd:
		need := frameHeaderSize + uncompressedLen + frameTrailerSize
		dst = ensureCap(dst, need)[:frameHeaderSize]
		var enc *zstd.Encoder
		if zstdEnc != nil {
			enc = zstdEnc
		} else {
			var err error
			enc, err = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
			if err != nil {
				return nil, err
			}
			defer enc.Close()
		}
		dst = enc.EncodeAll(rawPayload, dst)
		compressedLen = len(dst) - frameHeaderSize
		if compressedLen >= uncompressedLen {
			actualCodec = CodecNone
			need := frameHeaderSize + uncompressedLen + frameTrailerSize
			dst = ensureCap(dst, need)[:need]
			copy(dst[frameHeaderSize:], rawPayload)
			compressedLen = uncompressedLen
		} else {
			need := frameHeaderSize + compressedLen + frameTrailerSize
			dst = ensureCap(dst, need)[:need]
		}

	default:
		return nil, fmt.Errorf("%w: unsupported codec %d", ErrCorrupt, codec)
	}

	frameLen := frameHeaderSize + compressedLen + frameTrailerSize
	dst = dst[:frameLen]

	// Write 44-byte LXWL header.
	binary.LittleEndian.PutUint32(dst[0:4], FrameMagic)
	dst[4] = FrameVersion
	dst[5] = uint8(actualCodec)
	binary.LittleEndian.PutUint16(dst[6:8], 0)
	binary.LittleEndian.PutUint64(dst[8:16], firstSeq)
	binary.LittleEndian.PutUint64(dst[16:24], lastSeq)
	binary.LittleEndian.PutUint64(dst[24:32], uint64(tsNs))
	binary.LittleEndian.PutUint32(dst[32:36], uint32(compressedLen))
	binary.LittleEndian.PutUint32(dst[36:40], uint32(uncompressedLen))
	hdrCRC := crc32.Checksum(dst[0:40], crc32cTable)
	binary.LittleEndian.PutUint32(dst[40:44], hdrCRC)

	// Write 4-byte PayloadCRC32C trailer.
	payload := dst[frameHeaderSize : frameHeaderSize+compressedLen]
	payloadCRC := crc32.Checksum(payload, crc32cTable)
	binary.LittleEndian.PutUint32(dst[frameHeaderSize+compressedLen:frameLen], payloadCRC)

	return dst, nil
}

// precompressSingleRecordFrame encodes and compresses rec into a standalone
// LXWL v1 frame (with placeholder first_seq/last_seq/ts_ns) on the caller's
// goroutine outside the WAL mutex. The compressed payload and trailing
// PayloadCRC32C are independent of seq because a single-record frame always
// encodes seq_delta=0; callers later stamp seq and ts_ns in O(1) via
// stampSingleRecordFrame.
func precompressSingleRecordFrame(rec Record, codec Codec) (*[]byte, int, error) {
	rawPtr := precompRawPool.Get().(*[]byte)
	staged := appendRecordPayload((*rawPtr)[:payloadPrefixReserve], 0, 0, rec)
	raw := finalizeRawPayload(staged, 1)
	rawLen := len(raw)

	framePtr := precompFramePool.Get().(*[]byte)
	frame, err := encodeFrameFromRaw((*framePtr)[:0], raw, codec, 0, 0, 0, nil, nil)

	if cap(staged) <= maxPooledPrecompBytes {
		*rawPtr = staged[:payloadPrefixReserve]
		precompRawPool.Put(rawPtr)
	}
	if err != nil {
		if cap(frame) <= maxPooledPrecompBytes {
			*framePtr = frame[:0]
			precompFramePool.Put(framePtr)
		}
		return nil, 0, err
	}
	*framePtr = frame
	return framePtr, rawLen, nil
}

func releasePrecompressedFrame(p *[]byte) {
	if p == nil {
		return
	}
	if cap(*p) <= maxPooledPrecompBytes {
		*p = (*p)[:0]
		precompFramePool.Put(p)
	}
}

// stampSingleRecordFrame fills first_seq=last_seq=seq, ts_ns, and HeaderCRC32C
// on a pre-compressed LXWL frame in ~2 ns without touching the payload.
func stampSingleRecordFrame(frame []byte, seq uint64, tsNs int64) {
	binary.LittleEndian.PutUint64(frame[8:16], seq)
	binary.LittleEndian.PutUint64(frame[16:24], seq)
	binary.LittleEndian.PutUint64(frame[24:32], uint64(tsNs))
	hdrCRC := crc32.Checksum(frame[0:40], crc32cTable)
	binary.LittleEndian.PutUint32(frame[40:44], hdrCRC)
}

// pendingChunk preserves strict WAL sequence order when a group-commit batch
// mixes caller-precompressed single-record frames and coalesced small-record
// raw payloads.
type pendingChunk struct {
	framePtr *[]byte
	raw      []byte
	firstSeq uint64
	lastSeq  uint64
	count    uint64
}

// assembleWireFrames concatenates all pre-compressed and coalesced chunks in
// strict sequence order into dst, returning pre-compressed buffers to their pool.
func assembleWireFrames(
	dst []byte,
	chunks []pendingChunk,
	trailingRaw []byte,
	rawFirstSeq, rawLastSeq, rawCount uint64,
	tsNs int64,
	codec Codec,
	lz4Comp *lz4.Compressor,
	zstdEnc *zstd.Encoder,
	scratchFrame *[]byte,
) ([]byte, error) {
	// Pre-size dst to the exact known compressed frame bytes so concatenation
	// needs at most one growth even for large multi-writer waves.
	knownBytes := 0
	for i := range chunks {
		if chunks[i].framePtr != nil {
			knownBytes += len(*chunks[i].framePtr)
		}
	}
	if knownBytes > 0 {
		dst = slices.Grow(dst[:0], knownBytes)
	} else {
		dst = dst[:0]
	}

	var firstErr error
	for i := range chunks {
		c := chunks[i]
		if c.framePtr != nil {
			if firstErr == nil {
				dst = append(dst, (*c.framePtr)...)
			}
			releasePrecompressedFrame(c.framePtr)
			continue
		}
		if firstErr == nil && c.count > 0 {
			raw := finalizeRawPayload(c.raw, c.count)
			frame, err := encodeFrameFromRaw((*scratchFrame)[:0], raw, codec, c.firstSeq, c.lastSeq, tsNs, lz4Comp, zstdEnc)
			if err != nil {
				firstErr = err
				continue
			}
			*scratchFrame = frame
			dst = append(dst, frame...)
		}
	}
	if firstErr != nil {
		return nil, firstErr
	}
	if rawCount > 0 {
		raw := finalizeRawPayload(trailingRaw, rawCount)
		if len(dst) == 0 {
			frame, err := encodeFrameFromRaw(dst[:0], raw, codec, rawFirstSeq, rawLastSeq, tsNs, lz4Comp, zstdEnc)
			if err != nil {
				return nil, err
			}
			return frame, nil
		}
		frame, err := encodeFrameFromRaw((*scratchFrame)[:0], raw, codec, rawFirstSeq, rawLastSeq, tsNs, lz4Comp, zstdEnc)
		if err != nil {
			return nil, err
		}
		*scratchFrame = frame
		dst = append(dst, frame...)
	}
	return dst, nil
}

// EncodeFrame encodes recs with matching monotonic sequence numbers seqs into
// one binary LXWL frame appended to dst.
func EncodeFrame(dst []byte, codec Codec, seqs []uint64, recs []Record, tsNs int64) ([]byte, error) {
	if len(recs) == 0 || len(recs) != len(seqs) {
		return nil, fmt.Errorf("wal: invalid record/seq count (%d/%d)", len(recs), len(seqs))
	}
	firstSeq := seqs[0]
	lastSeq := seqs[len(seqs)-1]
	staged := make([]byte, payloadPrefixReserve, payloadPrefixReserve+64*len(recs))
	for i, rec := range recs {
		if seqs[i] < firstSeq {
			return nil, fmt.Errorf("wal: non-monotonic seq %d < %d", seqs[i], firstSeq)
		}
		staged = appendRecordPayload(staged, firstSeq, seqs[i], rec)
	}
	raw := finalizeRawPayload(staged, uint64(len(recs)))
	frame, err := encodeFrameFromRaw(nil, raw, codec, firstSeq, lastSeq, tsNs, nil, nil)
	if err != nil {
		return nil, err
	}
	return append(dst, frame...), nil
}

// DecodeFrameHeader parses and validates the 44-byte LXWL header at data[:44].
func DecodeFrameHeader(data []byte) (FrameHeader, error) {
	if len(data) < frameHeaderSize {
		return FrameHeader{}, fmt.Errorf("%w: truncated header (%d bytes)", ErrCorrupt, len(data))
	}
	hdr := FrameHeader{
		Magic:           binary.LittleEndian.Uint32(data[0:4]),
		Version:         data[4],
		Codec:           Codec(data[5]),
		Flags:           binary.LittleEndian.Uint16(data[6:8]),
		FirstWALSeq:     binary.LittleEndian.Uint64(data[8:16]),
		LastWALSeq:      binary.LittleEndian.Uint64(data[16:24]),
		TimestampNs:     int64(binary.LittleEndian.Uint64(data[24:32])),
		PayloadLen:      binary.LittleEndian.Uint32(data[32:36]),
		UncompressedLen: binary.LittleEndian.Uint32(data[36:40]),
		HeaderCRC32C:    binary.LittleEndian.Uint32(data[40:44]),
	}
	if hdr.Magic != FrameMagic {
		return FrameHeader{}, fmt.Errorf("%w: bad magic 0x%08x", ErrCorrupt, hdr.Magic)
	}
	if hdr.Version != FrameVersion {
		return FrameHeader{}, fmt.Errorf("%w: unsupported version %d", ErrCorrupt, hdr.Version)
	}
	if hdr.Codec > CodecZstd {
		return FrameHeader{}, fmt.Errorf("%w: unsupported codec %d", ErrCorrupt, hdr.Codec)
	}
	wantCRC := crc32.Checksum(data[0:40], crc32cTable)
	if hdr.HeaderCRC32C != wantCRC {
		return FrameHeader{}, fmt.Errorf("%w: header crc32c mismatch (got 0x%08x want 0x%08x)", ErrCorrupt, hdr.HeaderCRC32C, wantCRC)
	}
	if hdr.LastWALSeq < hdr.FirstWALSeq {
		return FrameHeader{}, fmt.Errorf("%w: last_wal_seq %d < first_wal_seq %d", ErrCorrupt, hdr.LastWALSeq, hdr.FirstWALSeq)
	}
	if hdr.UncompressedLen > MaxFrameUncompressedBytes {
		return FrameHeader{}, fmt.Errorf("%w: uncompressed length %d exceeds limit", ErrCorrupt, hdr.UncompressedLen)
	}
	return hdr, nil
}

// DecodeFrames decodes a sequence of concatenated LXWL frames from data,
// invoking fn for every record in frame order.
//
// When allowTornTail is true (used for the final local WAL segment during crash
// recovery), an incomplete trailing frame (truncated mid-header, mid-payload,
// or mid-trailer) or trailing zero-filled crash blocks stop decoding cleanly
// and return validBytes pointing to the end of the last intact frame. Any
// checksum mismatch on a complete frame or any damaged middle frame always
// returns ErrCorrupt.
func DecodeFrames(
	data []byte,
	allowTornTail bool,
	fn func(hdr FrameHeader, seq uint64, rec Record) error,
) (validBytes int, err error) {
	rawPtr := decodeBufPool.Get().(*[]byte)
	rawBuf := *rawPtr
	var zstdDec *zstd.Decoder
	defer func() {
		if cap(rawBuf) <= 16<<20 {
			*rawPtr = rawBuf[:0]
			decodeBufPool.Put(rawPtr)
		}
		if zstdDec != nil {
			zstdDec.Close()
		}
	}()

	off := 0
	for off < len(data) {
		rem := len(data) - off
		if rem < frameHeaderSize {
			if allowTornTail {
				return off, nil
			}
			return off, fmt.Errorf("%w: truncated trailing frame header at offset %d", ErrCorrupt, off)
		}
		hdr, herr := DecodeFrameHeader(data[off : off+frameHeaderSize])
		if herr != nil {
			if allowTornTail && allZero(data[off:]) {
				return off, nil
			}
			return off, fmt.Errorf("offset %d: %w", off, herr)
		}

		totalLen := frameHeaderSize + int(hdr.PayloadLen) + frameTrailerSize
		if totalLen < frameHeaderSize+frameTrailerSize || off+totalLen > len(data) {
			if allowTornTail {
				return off, nil
			}
			return off, fmt.Errorf("%w: truncated frame payload at offset %d (need %d, have %d)", ErrCorrupt, off, totalLen, rem)
		}

		payload := data[off+frameHeaderSize : off+frameHeaderSize+int(hdr.PayloadLen)]
		wantCRC := binary.LittleEndian.Uint32(data[off+frameHeaderSize+int(hdr.PayloadLen) : off+totalLen])
		gotCRC := crc32.Checksum(payload, crc32cTable)
		if gotCRC != wantCRC {
			return off, fmt.Errorf("%w: payload crc32c mismatch at offset %d (got 0x%08x want 0x%08x)", ErrCorrupt, off, gotCRC, wantCRC)
		}

		var raw []byte
		switch hdr.Codec {
		case CodecNone:
			if uint32(len(payload)) != hdr.UncompressedLen {
				return off, fmt.Errorf("%w: raw payload len %d != uncompressed %d", ErrCorrupt, len(payload), hdr.UncompressedLen)
			}
			raw = payload

		case CodecLZ4:
			rawBuf = ensureCap(rawBuf, int(hdr.UncompressedLen))[:int(hdr.UncompressedLen)]
			n, uerr := lz4.UncompressBlock(payload, rawBuf)
			if uerr != nil || uint32(n) != hdr.UncompressedLen {
				return off, fmt.Errorf("%w: lz4 uncompress failed at offset %d: %v", ErrCorrupt, off, uerr)
			}
			raw = rawBuf[:n]

		case CodecZstd:
			if zstdDec == nil {
				var derr error
				zstdDec, derr = zstd.NewReader(nil)
				if derr != nil {
					return off, derr
				}
			}
			rawBuf = ensureCap(rawBuf, int(hdr.UncompressedLen))[:0]
			var derr error
			rawBuf, derr = zstdDec.DecodeAll(payload, rawBuf)
			if derr != nil || uint32(len(rawBuf)) != hdr.UncompressedLen {
				return off, fmt.Errorf("%w: zstd decode failed at offset %d: %v", ErrCorrupt, off, derr)
			}
			raw = rawBuf
		}

		if err := decodeRecords(hdr, raw, fn); err != nil {
			return off, err
		}
		off += totalLen
	}
	return off, nil
}

// ScanSegmentBounds walks only frame headers and payload CRC trailers in data
// without decompressing payloads, returning (firstSeq, lastSeq, validBytes, err).
func ScanSegmentBounds(data []byte, allowTornTail bool) (firstSeq, lastSeq uint64, validBytes int, err error) {
	off := 0
	for off < len(data) {
		rem := len(data) - off
		if rem < frameHeaderSize {
			if allowTornTail {
				return firstSeq, lastSeq, off, nil
			}
			return firstSeq, lastSeq, off, fmt.Errorf("%w: truncated trailing header at offset %d", ErrCorrupt, off)
		}
		hdr, herr := DecodeFrameHeader(data[off : off+frameHeaderSize])
		if herr != nil {
			if allowTornTail && allZero(data[off:]) {
				return firstSeq, lastSeq, off, nil
			}
			return firstSeq, lastSeq, off, fmt.Errorf("offset %d: %w", off, herr)
		}
		totalLen := frameHeaderSize + int(hdr.PayloadLen) + frameTrailerSize
		if totalLen < frameHeaderSize+frameTrailerSize || off+totalLen > len(data) {
			if allowTornTail {
				return firstSeq, lastSeq, off, nil
			}
			return firstSeq, lastSeq, off, fmt.Errorf("%w: truncated frame at offset %d", ErrCorrupt, off)
		}
		payload := data[off+frameHeaderSize : off+frameHeaderSize+int(hdr.PayloadLen)]
		wantCRC := binary.LittleEndian.Uint32(data[off+frameHeaderSize+int(hdr.PayloadLen) : off+totalLen])
		if crc32.Checksum(payload, crc32cTable) != wantCRC {
			return firstSeq, lastSeq, off, fmt.Errorf("%w: payload crc32c mismatch at offset %d", ErrCorrupt, off)
		}
		if firstSeq == 0 {
			firstSeq = hdr.FirstWALSeq
		}
		if hdr.LastWALSeq > lastSeq {
			lastSeq = hdr.LastWALSeq
		}
		off += totalLen
	}
	return firstSeq, lastSeq, off, nil
}

func decodeRecords(hdr FrameHeader, raw []byte, fn func(hdr FrameHeader, seq uint64, rec Record) error) error {
	count, n := binary.Uvarint(raw)
	if n <= 0 {
		return fmt.Errorf("%w: invalid record count varint", ErrCorrupt)
	}
	pos := n
	for i := uint64(0); i < count; i++ {
		delta, dn := binary.Uvarint(raw[pos:])
		if dn <= 0 {
			return fmt.Errorf("%w: invalid wal_seq delta", ErrCorrupt)
		}
		pos += dn
		seq := hdr.FirstWALSeq + delta
		if seq > hdr.LastWALSeq {
			return fmt.Errorf("%w: record seq %d > frame last_wal_seq %d", ErrCorrupt, seq, hdr.LastWALSeq)
		}

		idxLen, in := binary.Uvarint(raw[pos:])
		if in <= 0 || idxLen > uint64(len(raw)-pos-in) {
			return fmt.Errorf("%w: invalid index_name length", ErrCorrupt)
		}
		pos += in
		index := string(raw[pos : pos+int(idxLen)])
		pos += int(idxLen)

		if pos >= len(raw) {
			return fmt.Errorf("%w: truncated intake_flags", ErrCorrupt)
		}
		flags := raw[pos]
		pos++

		sinceNS, sn := binary.Varint(raw[pos:])
		if sn <= 0 {
			return fmt.Errorf("%w: invalid since_ns", ErrCorrupt)
		}
		pos += sn

		atNS, an := binary.Varint(raw[pos:])
		if an <= 0 {
			return fmt.Errorf("%w: invalid at_ns", ErrCorrupt)
		}
		pos += an

		linesLen, ln := binary.Uvarint(raw[pos:])
		if ln <= 0 || linesLen > uint64(len(raw)-pos-ln) {
			return fmt.Errorf("%w: invalid lines length", ErrCorrupt)
		}
		pos += ln
		lines := raw[pos : pos+int(linesLen)]
		pos += int(linesLen)

		if fn != nil {
			rec := Record{
				Index: index,
				AtNS:  atNS,
				Text:  flags&intakeFlagText != 0,
				Since: sinceNS,
				Lines: lines,
			}
			if err := fn(hdr, seq, rec); err != nil {
				return err
			}
		}
	}
	if pos != len(raw) {
		return fmt.Errorf("%w: trailing %d unparsed payload bytes", ErrCorrupt, len(raw)-pos)
	}
	return nil
}

func allZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func ensureCap(b []byte, need int) []byte {
	if cap(b) >= need {
		return b
	}
	return make([]byte, 0, need)
}
