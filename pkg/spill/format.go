package spill

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"sync"

	"github.com/pierrec/lz4/v4"
)

var bufioReaderPool = sync.Pool{
	New: func() any { return bufio.NewReaderSize(nil, DefaultBufioBytes) },
}

var bufioWriterPool = sync.Pool{
	New: func() any { return bufio.NewWriterSize(nil, DefaultBufioBytes) },
}

const (
	// FileHeaderSize is the fixed 16-byte .lxsp file header size.
	FileHeaderSize = 16
	// FrameHeaderSize is the fixed 24-byte .lxsp chunk frame header size.
	FrameHeaderSize = 24
	// DefaultChunkBytes is the target uncompressed chunk size (128 KiB).
	DefaultChunkBytes = 128 << 10
	// DefaultBufioBytes is the sequential write/read buffer size (256 KiB).
	DefaultBufioBytes = 256 << 10

	lxspVersion uint8 = 1

	// CodecRaw stores uncompressed payloads.
	CodecRaw uint8 = 0
	// CodecLZ4 compresses frames with LZ4 block compression when beneficial.
	CodecLZ4 uint8 = 1

	// HeaderFlagEncrypted marks files whose frame payloads are sealed by Cipher.
	HeaderFlagEncrypted uint8 = 1 << 0

	// FrameFlagLZ4 marks a frame whose plaintext payload is LZ4-compressed.
	FrameFlagLZ4 uint32 = 1 << 0
	// FrameFlagEOF marks the trailing zero-payload end-of-stream sentinel frame.
	FrameFlagEOF uint32 = 1 << 1
	// FrameFlagEncrypted marks a frame whose stored payload was sealed by Cipher.
	FrameFlagEncrypted uint32 = 1 << 2
)

// FileKind identifies the operator payload type stored in a .lxsp file.
type FileKind uint8

const (
	KindAggPartition      FileKind = 1
	KindDistinctPartition FileKind = 2
	KindSortRun           FileKind = 3
	KindJoinPartition     FileKind = 4
)

var (
	lxspMagic       = [4]byte{'L', 'X', 'S', 'P'}
	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)
)

// FileHeader describes the 16-byte .lxsp file header.
type FileHeader struct {
	Version uint8
	Kind    FileKind
	Codec   uint8
	Flags   uint8
}

// EncodeFileHeader writes h into dst (must be >= 16 bytes).
func EncodeFileHeader(dst []byte, h FileHeader) {
	copy(dst[0:4], lxspMagic[:])
	dst[4] = h.Version
	dst[5] = uint8(h.Kind)
	dst[6] = h.Codec
	dst[7] = h.Flags
	binary.LittleEndian.PutUint64(dst[8:16], 0)
}

// DecodeFileHeader validates and decodes a 16-byte .lxsp file header.
func DecodeFileHeader(src []byte) (FileHeader, error) {
	if len(src) < FileHeaderSize {
		return FileHeader{}, fmt.Errorf("%w: truncated file header (%d bytes)", ErrCorruptSpill, len(src))
	}
	if src[0] != lxspMagic[0] || src[1] != lxspMagic[1] || src[2] != lxspMagic[2] || src[3] != lxspMagic[3] {
		return FileHeader{}, fmt.Errorf("%w: invalid magic %q", ErrCorruptSpill, src[0:4])
	}
	if src[4] != lxspVersion {
		return FileHeader{}, fmt.Errorf("%w: unsupported version %d", ErrCorruptSpill, src[4])
	}
	return FileHeader{
		Version: src[4],
		Kind:    FileKind(src[5]),
		Codec:   src[6],
		Flags:   src[7],
	}, nil
}

// FrameHeader describes the 24-byte header preceding every .lxsp chunk frame.
type FrameHeader struct {
	PartitionID uint32
	RowCount    uint32
	RawLen      uint32
	StoredLen   uint32
	Flags       uint32
	CRC32C      uint32
}

// EncodeFrameHeader writes h into dst (must be >= 24 bytes).
func EncodeFrameHeader(dst []byte, h FrameHeader) {
	binary.LittleEndian.PutUint32(dst[0:4], h.PartitionID)
	binary.LittleEndian.PutUint32(dst[4:8], h.RowCount)
	binary.LittleEndian.PutUint32(dst[8:12], h.RawLen)
	binary.LittleEndian.PutUint32(dst[12:16], h.StoredLen)
	binary.LittleEndian.PutUint32(dst[16:20], h.Flags)
	binary.LittleEndian.PutUint32(dst[20:24], h.CRC32C)
}

// DecodeFrameHeader parses a 24-byte .lxsp chunk frame header.
func DecodeFrameHeader(src []byte) (FrameHeader, error) {
	if len(src) < FrameHeaderSize {
		return FrameHeader{}, fmt.Errorf("%w: truncated frame header (%d bytes)", ErrCorruptSpill, len(src))
	}
	return FrameHeader{
		PartitionID: binary.LittleEndian.Uint32(src[0:4]),
		RowCount:    binary.LittleEndian.Uint32(src[4:8]),
		RawLen:      binary.LittleEndian.Uint32(src[8:12]),
		StoredLen:   binary.LittleEndian.Uint32(src[12:16]),
		Flags:       binary.LittleEndian.Uint32(src[16:20]),
		CRC32C:      binary.LittleEndian.Uint32(src[20:24]),
	}, nil
}

// encodeFramePayload optionally compresses payload with LZ4 (skipping if the
// compressed output is >= 92% of len(payload)) and seals with cipher when
// non-nil. Returns the stored payload slice (aliasing payload, compBuf, or
// encBuf), frame flags, and updated scratch buffers.
func encodeFramePayload(
	comp *lz4.Compressor,
	cipher Cipher,
	compress bool,
	payload []byte,
	frameSeq uint64,
	compBuf, encBuf []byte,
) (stored []byte, flags uint32, newCompBuf, newEncBuf []byte, err error) {
	stored = payload
	rawLen := len(payload)

	if compress && rawLen >= 64 {
		bound := lz4.CompressBlockBound(rawLen)
		if cap(compBuf) < bound {
			compBuf = make([]byte, bound)
		} else {
			compBuf = compBuf[:bound]
		}
		n, cerr := comp.CompressBlock(payload, compBuf)
		// Skip compression when output is >= 92% of RawLen (incompressible).
		if cerr == nil && n > 0 && n*100 < rawLen*92 {
			stored = compBuf[:n]
			flags |= FrameFlagLZ4
		}
	}

	if cipher != nil {
		sealed, serr := cipher.Seal(encBuf[:0], stored, frameSeq)
		if serr != nil {
			return nil, 0, compBuf, encBuf, serr
		}
		encBuf = sealed
		stored = sealed
		flags |= FrameFlagEncrypted
	}

	return stored, flags, compBuf, encBuf, nil
}

// decodeFramePayload verifies CRC32C over stored, opens cipher when encrypted,
// and decompresses LZ4 into dst.
func decodeFramePayload(
	h FrameHeader,
	stored []byte,
	cipher Cipher,
	frameSeq uint64,
	dst, scratch []byte,
) (out, newScratch []byte, err error) {
	if uint32(len(stored)) != h.StoredLen {
		return nil, scratch, fmt.Errorf("%w: short payload (%d != %d)", ErrCorruptSpill, len(stored), h.StoredLen)
	}
	gotCRC := crc32.Checksum(stored, castagnoliTable)
	if gotCRC != h.CRC32C {
		return nil, scratch, fmt.Errorf("%w: crc32c mismatch (got 0x%08x, want 0x%08x)", ErrCorruptSpill, gotCRC, h.CRC32C)
	}

	plain := stored
	if h.Flags&FrameFlagEncrypted != 0 {
		if cipher == nil {
			return nil, scratch, fmt.Errorf("%w: encrypted frame without cipher", ErrCorruptSpill)
		}
		opened, oerr := cipher.Open(scratch[:0], stored, frameSeq)
		if oerr != nil {
			return nil, scratch, fmt.Errorf("%w: cipher open: %v", ErrCorruptSpill, oerr)
		}
		scratch = opened
		plain = opened
	}

	if h.Flags&FrameFlagLZ4 != 0 {
		rawLen := int(h.RawLen)
		if cap(dst) < rawLen {
			dst = make([]byte, rawLen)
		} else {
			dst = dst[:rawLen]
		}
		n, uerr := lz4.UncompressBlock(plain, dst)
		if uerr != nil || n != rawLen {
			return nil, scratch, fmt.Errorf("%w: lz4 uncompress failed (n=%d want=%d err=%v)", ErrCorruptSpill, n, rawLen, uerr)
		}
		return dst[:n], scratch, nil
	}

	if uint32(len(plain)) != h.RawLen {
		return nil, scratch, fmt.Errorf("%w: raw length mismatch (%d != %d)", ErrCorruptSpill, len(plain), h.RawLen)
	}
	if cap(dst) < len(plain) {
		dst = make([]byte, len(plain))
	} else {
		dst = dst[:len(plain)]
	}
	copy(dst, plain)
	return dst, scratch, nil
}

// FrameReader streams .lxsp frames sequentially from a buffered reader,
// reusing internal scratch buffers with zero per-frame allocations in steady
// state.
type FrameReader struct {
	br      *bufio.Reader
	cipher  Cipher
	header  FileHeader
	offset  int64
	rawHdr  [FrameHeaderSize]byte
	stored  []byte
	scratch []byte
	eof     bool
}

// NewFrameReader validates the 16-byte .lxsp header from r and returns a
// sequential FrameReader. Call Close when finished to return the pooled
// 256 KiB bufio.Reader.
func NewFrameReader(r io.Reader, cipher Cipher) (*FrameReader, error) {
	br := bufioReaderPool.Get().(*bufio.Reader)
	br.Reset(r)
	var hdrBuf [FileHeaderSize]byte
	if _, err := io.ReadFull(br, hdrBuf[:]); err != nil {
		br.Reset(nil)
		bufioReaderPool.Put(br)
		return nil, fmt.Errorf("%w: read file header: %v", ErrCorruptSpill, err)
	}
	fh, err := DecodeFileHeader(hdrBuf[:])
	if err != nil {
		br.Reset(nil)
		bufioReaderPool.Put(br)
		return nil, err
	}
	return &FrameReader{
		br:     br,
		cipher: cipher,
		header: fh,
		offset: FileHeaderSize,
	}, nil
}

// Close releases the pooled bufio.Reader owned by r. Safe to call multiple times.
func (r *FrameReader) Close() {
	if r == nil || r.br == nil {
		return
	}
	r.br.Reset(nil)
	bufioReaderPool.Put(r.br)
	r.br = nil
}

// Header returns the decoded 16-byte .lxsp file header.
func (r *FrameReader) Header() FileHeader { return r.header }

// Next reads, checksums, and decodes the next chunk frame into dst[:0].
// Returns io.EOF when the EOF sentinel frame or underlying EOF is reached.
func (r *FrameReader) Next(dst []byte) (FrameHeader, []byte, error) {
	if r.eof {
		return FrameHeader{}, nil, io.EOF
	}
	if _, err := io.ReadFull(r.br, r.rawHdr[:]); err != nil {
		if err == io.EOF {
			r.eof = true
			return FrameHeader{}, nil, io.EOF
		}
		return FrameHeader{}, nil, fmt.Errorf("%w: read frame header: %v", ErrCorruptSpill, err)
	}
	fh, err := DecodeFrameHeader(r.rawHdr[:])
	if err != nil {
		return FrameHeader{}, nil, err
	}
	frameOffset := r.offset
	r.offset += FrameHeaderSize + int64(fh.StoredLen)

	if fh.Flags&FrameFlagEOF != 0 {
		r.eof = true
		return fh, nil, io.EOF
	}

	n := int(fh.StoredLen)
	if cap(r.stored) < n {
		r.stored = make([]byte, n)
	} else {
		r.stored = r.stored[:n]
	}
	if _, err := io.ReadFull(r.br, r.stored); err != nil {
		return FrameHeader{}, nil, fmt.Errorf("%w: read frame payload: %v", ErrCorruptSpill, err)
	}

	out, scratch, err := decodeFramePayload(fh, r.stored, r.cipher, uint64(frameOffset), dst, r.scratch)
	r.scratch = scratch
	if err != nil {
		return FrameHeader{}, nil, err
	}
	return fh, out, nil
}
