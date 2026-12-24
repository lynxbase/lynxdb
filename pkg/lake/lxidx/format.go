// Package lxidx implements the immutable .lxidx sidecar search index format
// (LXIX v1) for indexing external Apache Parquet and Apache Iceberg files in
// place with 1-GET tail hotcache opens, synthesized Parquet PageDir resolution,
// and optional Apache Iceberg Puffin (PFA1) container framing.
package lxidx

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"sync"

	"github.com/cespare/xxhash/v2"
	"github.com/klauspost/compress/zstd"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// On-disk LXIX v1 format constants.
const (
	Magic         = "LXIX"
	magicU32      = uint32(0x5849584c) // "LXIX" little-endian
	FormatVersion = uint32(1)

	HeaderSize            = 64
	TrailerSize           = 32
	VBlockEntrySize       = 48
	GroupEntrySize        = 20
	WordDirGroupEntrySize = 21

	FilterPageSize   = part.FilterPageSize
	WordDirGroupSize = 16

	DefaultVBlockRows = 16384
	MinVBlockRows     = 4096
	MaxVBlockRows     = 65536

	DefaultMaxOverheadRatio     = 0.055
	DefaultIndexShareRatio      = 0.025
	DefaultSpeculativeTailBytes = 512 << 10

	// Safety ceilings on untrusted sidecar allocations before decoding.
	MaxHotcacheBytes     = 64 << 20
	MaxWordDirGroupBytes = 32 << 20
	MaxPageDirBytes      = 64 << 20
	MaxHotcacheSection   = 64 << 20

	// NoLeafCol marks a logical column with no direct Parquet leaf column.
	NoLeafCol = ^uint32(0)
	// NoGroupIdx marks a vblock with no filter group or word-dir group.
	NoGroupIdx = ^uint16(0)

	// FlagRowSpanPrev marks a Parquet v1 repeated LIST/MAP DataPage whose
	// leading values have repetition level > 0, continuing the final row of
	// the preceding page.
	FlagRowSpanPrev uint8 = 1 << 0
)

// Header capability flags stored in bytes [8..12) of the 64-byte header.
const (
	FlagHasNumericFilters uint32 = 1 << 0
	FlagHasNgramFilters   uint32 = 1 << 1
	FlagHasWordIndex      uint32 = 1 << 2
	FlagHasPageDir        uint32 = 1 << 3
	FlagHasTimeCounts     uint32 = 1 << 4
	FlagHasCounts         uint32 = 1 << 5
)

// Per-vblock column statistics flags stored on VBlockColStat.Flags.
const (
	StatHasMinMaxInt   uint8 = 1 << 0
	StatHasMinMaxFloat uint8 = 1 << 1
	StatNoNaN          uint8 = 1 << 2
	StatHasConst       uint8 = 1 << 3
	StatHasWordIndex   uint8 = 1 << 4
)

// Tagged section IDs inside Region 4 (HOTCACHE).
const (
	hotSecSourceDesc uint16 = 1
	hotSecColumns    uint16 = 2
	hotSecVBlocks    uint16 = 3
	hotSecFilters    uint16 = 4
	hotSecCounts     uint16 = 5
	hotSecTimeCounts uint16 = 6
	hotSecColStats   uint16 = 7
	hotSecNumRanges  uint16 = 8
	hotSecPageDir    uint16 = 9

	hotSecFlagZstd uint16 = 1 << 0
	hotSecKnown    uint16 = hotSecFlagZstd

	hotTableHeaderSize = 4  // u16 count + u16 reserved(0)
	hotSecDescSize     = 16 // u16 id, u16 flags, u32 off, u32 storedLen, u32 rawLen
)

// Typed sentinel errors returned by .lxidx readers and writers.
var (
	// ErrSidecarInvalid reports corrupt magic, checksum, framing, or out-of-range offsets.
	ErrSidecarInvalid = errors.New("lxidx: invalid or corrupt sidecar")
	// ErrSourceMismatch reports that the sidecar's immutable source binding does
	// not match the expected Parquet/Iceberg object URI, size, ETag, or schema hash.
	ErrSourceMismatch = errors.New("lxidx: source binding mismatch")
	// ErrUnsupportedVersion reports an LXIX sidecar with an unsupported format version.
	ErrUnsupportedVersion = errors.New("lxidx: unsupported format version")
	// ErrInvalidConfig reports invalid writer or geometry configuration.
	ErrInvalidConfig = errors.New("lxidx: invalid configuration")
	// ErrOverheadExceeded reports that required metadata alone exceeds MaxOverheadRatio.
	ErrOverheadExceeded = errors.New("lxidx: overhead budget exceeded")
)

var (
	castagnoli = crc32.MakeTable(crc32.Castagnoli)

	zstdOnce sync.Once
	zstdEnc  *zstd.Encoder
	zstdDec  *zstd.Decoder
)

func zstdCodecs() (*zstd.Encoder, *zstd.Decoder) {
	zstdOnce.Do(func() {
		zstdEnc, _ = zstd.NewWriter(nil,
			zstd.WithEncoderLevel(zstd.SpeedDefault),
			zstd.WithEncoderCRC(false),
			zstd.WithWindowSize(1<<20),
		)
		zstdDec, _ = zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(0),
			zstd.WithDecoderMaxMemory(MaxHotcacheBytes),
		)
	})

	return zstdEnc, zstdDec
}

// SourceBinding immutably binds a sidecar to one exact Parquet/Iceberg object.
type SourceBinding struct {
	URI        string
	Size       int64
	ETag       string
	SchemaHash uint64
}

// URIHash returns the 64-bit XXH64 digest of s.URI.
func (s SourceBinding) URIHash() uint64 { return xxhash.Sum64String(s.URI) }

// ETagHash returns the 64-bit XXH64 digest of s.ETag.
func (s SourceBinding) ETagHash() uint64 { return xxhash.Sum64String(s.ETag) }

// Matches verifies that every non-zero field of expected matches actual.
func (expected SourceBinding) Matches(actual SourceBinding) error {
	if expected.Size > 0 && expected.Size != actual.Size {
		return fmt.Errorf("%w: size got %d want %d", ErrSourceMismatch, actual.Size, expected.Size)
	}
	if expected.ETag != "" && expected.ETag != actual.ETag {
		return fmt.Errorf("%w: etag got %q want %q", ErrSourceMismatch, actual.ETag, expected.ETag)
	}
	if expected.SchemaHash != 0 && expected.SchemaHash != actual.SchemaHash {
		return fmt.Errorf("%w: schema hash got %#x want %#x", ErrSourceMismatch, actual.SchemaHash, expected.SchemaHash)
	}
	if expected.URI != "" && expected.URI != actual.URI {
		return fmt.Errorf("%w: uri got %q want %q", ErrSourceMismatch, actual.URI, expected.URI)
	}

	return nil
}

// Header is the fixed 64-byte little-endian LXIX v1 file header at offset 0.
type Header struct {
	Version        uint32
	Flags          uint32
	SourceSize     uint64
	SourceURIHash  uint64
	SourceETagHash uint64
	SourceRows     uint64
	NumRowGroups   uint32
	NumVBlocks     uint32
	HotcacheOff    uint64
}

func headerChecksum(buf []byte) uint32 {
	c := crc32.Checksum(buf[:12], castagnoli)

	return crc32.Update(c, castagnoli, buf[16:HeaderSize])
}

// AppendMarshal appends the 64-byte little-endian encoding of h to dst.
func (h Header) AppendMarshal(dst []byte) []byte {
	var buf [HeaderSize]byte
	binary.LittleEndian.PutUint32(buf[0:], magicU32)
	binary.LittleEndian.PutUint32(buf[4:], h.Version)
	binary.LittleEndian.PutUint32(buf[8:], h.Flags)
	binary.LittleEndian.PutUint64(buf[16:], h.SourceSize)
	binary.LittleEndian.PutUint64(buf[24:], h.SourceURIHash)
	binary.LittleEndian.PutUint64(buf[32:], h.SourceETagHash)
	binary.LittleEndian.PutUint64(buf[40:], h.SourceRows)
	binary.LittleEndian.PutUint32(buf[48:], h.NumRowGroups)
	binary.LittleEndian.PutUint32(buf[52:], h.NumVBlocks)
	binary.LittleEndian.PutUint64(buf[56:], h.HotcacheOff)
	binary.LittleEndian.PutUint32(buf[12:], headerChecksum(buf[:]))

	return append(dst, buf[:]...)
}

// ParseHeader validates and decodes a 64-byte LXIX v1 file header.
func ParseHeader(src []byte) (Header, error) {
	if len(src) < HeaderSize {
		return Header{}, ErrSidecarInvalid
	}
	if binary.LittleEndian.Uint32(src[0:]) != magicU32 {
		return Header{}, ErrSidecarInvalid
	}
	ver := binary.LittleEndian.Uint32(src[4:])
	if ver != FormatVersion {
		return Header{}, fmt.Errorf("%w: version %d", ErrUnsupportedVersion, ver)
	}
	wantCRC := binary.LittleEndian.Uint32(src[12:])
	if headerChecksum(src[:HeaderSize]) != wantCRC {
		return Header{}, ErrSidecarInvalid
	}

	return Header{
		Version:        ver,
		Flags:          binary.LittleEndian.Uint32(src[8:]),
		SourceSize:     binary.LittleEndian.Uint64(src[16:]),
		SourceURIHash:  binary.LittleEndian.Uint64(src[24:]),
		SourceETagHash: binary.LittleEndian.Uint64(src[32:]),
		SourceRows:     binary.LittleEndian.Uint64(src[40:]),
		NumRowGroups:   binary.LittleEndian.Uint32(src[48:]),
		NumVBlocks:     binary.LittleEndian.Uint32(src[52:]),
		HotcacheOff:    binary.LittleEndian.Uint64(src[56:]),
	}, nil
}

// Trailer is the fixed 32-byte little-endian LXIX v1 trailer at EOF - 32.
type Trailer struct {
	HotcacheOff   uint64
	HotcacheLen   uint64
	HotcacheCRC32 uint32
	Region2Off    uint64
}

// AppendMarshal appends the 32-byte little-endian encoding of t to dst.
func (t Trailer) AppendMarshal(dst []byte) []byte {
	var buf [TrailerSize]byte
	binary.LittleEndian.PutUint64(buf[0:], t.HotcacheOff)
	binary.LittleEndian.PutUint64(buf[8:], t.HotcacheLen)
	binary.LittleEndian.PutUint32(buf[16:], t.HotcacheCRC32)
	binary.LittleEndian.PutUint64(buf[20:], t.Region2Off)
	binary.LittleEndian.PutUint32(buf[28:], magicU32)

	return append(dst, buf[:]...)
}

// ParseTrailer validates and decodes the 32-byte LXIX v1 trailer.
func ParseTrailer(src []byte) (Trailer, error) {
	if len(src) < TrailerSize {
		return Trailer{}, ErrSidecarInvalid
	}
	if binary.LittleEndian.Uint32(src[28:]) != magicU32 {
		return Trailer{}, ErrSidecarInvalid
	}

	return Trailer{
		HotcacheOff:   binary.LittleEndian.Uint64(src[0:]),
		HotcacheLen:   binary.LittleEndian.Uint64(src[8:]),
		HotcacheCRC32: binary.LittleEndian.Uint32(src[16:]),
		Region2Off:    binary.LittleEndian.Uint64(src[20:]),
	}, nil
}

// ColumnDesc describes one logical indexed column inside the sidecar.
type ColumnDesc struct {
	Path           string
	Kind           vec.Kind
	LeafColIdx     uint32 // Parquet leaf column index, or NoLeafCol
	IcebergFieldID int32  // Iceberg field ID, or -1 if unset
	NoWords        bool   // exclude from string token/word indexing
	ParentPath     string // optional Map/JSON shredded parent path
	SubKey         string // optional Map/JSON shredded sub-path key
}

// VBlockEntry is one fixed 48-byte entry in the HOTCACHE Virtual Block Index.
type VBlockEntry struct {
	RowGroupIdx     uint32
	RGRowOffset     uint32
	FileRowOffset   uint64
	Rows            uint32
	MinTime         int64
	MaxTime         int64
	FilterGroupIdx  uint16
	WordDirGroupIdx uint16
	FirstFilterIdx  uint32
	ColStatsOff     uint32
}

func appendVBlockEntry(dst []byte, vb VBlockEntry) []byte {
	var buf [VBlockEntrySize]byte
	binary.LittleEndian.PutUint32(buf[0:], vb.RowGroupIdx)
	binary.LittleEndian.PutUint32(buf[4:], vb.RGRowOffset)
	binary.LittleEndian.PutUint64(buf[8:], vb.FileRowOffset)
	binary.LittleEndian.PutUint32(buf[16:], vb.Rows)
	binary.LittleEndian.PutUint64(buf[20:], uint64(vb.MinTime))
	binary.LittleEndian.PutUint64(buf[28:], uint64(vb.MaxTime))
	binary.LittleEndian.PutUint16(buf[36:], vb.FilterGroupIdx)
	binary.LittleEndian.PutUint16(buf[38:], vb.WordDirGroupIdx)
	binary.LittleEndian.PutUint32(buf[40:], vb.FirstFilterIdx)
	binary.LittleEndian.PutUint32(buf[44:], vb.ColStatsOff)

	return append(dst, buf[:]...)
}

func decodeVBlockEntry(src []byte) VBlockEntry {
	return VBlockEntry{
		RowGroupIdx:     binary.LittleEndian.Uint32(src[0:]),
		RGRowOffset:     binary.LittleEndian.Uint32(src[4:]),
		FileRowOffset:   binary.LittleEndian.Uint64(src[8:]),
		Rows:            binary.LittleEndian.Uint32(src[16:]),
		MinTime:         int64(binary.LittleEndian.Uint64(src[20:])),
		MaxTime:         int64(binary.LittleEndian.Uint64(src[28:])),
		FilterGroupIdx:  binary.LittleEndian.Uint16(src[36:]),
		WordDirGroupIdx: binary.LittleEndian.Uint16(src[38:]),
		FirstFilterIdx:  binary.LittleEndian.Uint32(src[40:]),
		ColStatsOff:     binary.LittleEndian.Uint32(src[44:]),
	}
}

// FilterGroupEntry locates one striped filter group in Region 1.
type FilterGroupEntry struct {
	Off            uint64
	Size           uint64
	Stripes        uint32
	StripeBlocks   uint32 // derived from FilterEntries on Open
	FirstFilterIdx uint32 // derived from VBlocks on Open
	EndFilterIdx   uint32 // derived from VBlocks on Open
}

// WordDirGroupEntry locates one Zstd-compressed block-group of WordDirs in Region 2.
type WordDirGroupEntry struct {
	Off        uint64
	StoredLen  uint32
	RawLen     uint32
	CRC32C     uint32
	Compressed uint8
}

// VBlockColStat stores per-(vblock, column) statistics and decoupled WordIndex locators.
type VBlockColStat struct {
	WordListsOff uint64 // offset relative to Region3Off
	MinInt       int64
	MaxInt       int64
	MinFloat     float64
	MaxFloat     float64
	ConstVal     []byte // backed by Hotcache.constArena when StatHasConst
	ColID        uint32
	NullCount    uint32
	WordDirOff   uint32 // offset within uncompressed WORD_DIRS group payload
	WordDirLen   uint32
	WordListsLen uint32
	Flags        uint8
}

// Hotcache holds the decoded Region 4 metadata loaded in one tail GET on Open.
type Hotcache struct {
	Source           SourceBinding
	SourceRows       uint64
	NumRowGroups     uint32
	VBlockRows       uint32
	Flags            uint32
	Region1Off       uint64
	Region2Off       uint64
	Region3Off       uint64
	HotcacheOff      uint64
	ParquetFooterOff uint64
	ParquetFooterLen uint32
	IcebergSchemaID  int32

	Columns       []ColumnDesc
	pathToCol     map[string]uint32
	VBlocks       []VBlockEntry
	FilterBytes   []byte // flat 16-byte FilterEntry records
	FilterGroups  []FilterGroupEntry
	WordDirGroups []WordDirGroupEntry

	Counts     map[uint32]*part.Counts
	ColStats   []VBlockColStat
	constArena []byte
	numRanges  [][2]uint64
	numRangeAt []uint32
	PageDir    *PageDir

	timeCountsRaw []byte
	timeCountAt   []uint32
	timeCounts    []byte
	timeOnce      sync.Once
	timeErr       error
}

// binReader is a bounds-checked little-endian binary reader.
type binReader struct {
	buf []byte
	bad bool
}

func (r *binReader) u8() uint8 {
	if r.bad || len(r.buf) < 1 {
		r.bad = true

		return 0
	}
	v := r.buf[0]
	r.buf = r.buf[1:]

	return v
}

func (r *binReader) u32() uint32 {
	if r.bad || len(r.buf) < 4 {
		r.bad = true

		return 0
	}
	v := binary.LittleEndian.Uint32(r.buf)
	r.buf = r.buf[4:]

	return v
}

func (r *binReader) u64() uint64 {
	if r.bad || len(r.buf) < 8 {
		r.bad = true

		return 0
	}
	v := binary.LittleEndian.Uint64(r.buf)
	r.buf = r.buf[8:]

	return v
}

func (r *binReader) uvarint() uint64 {
	if r.bad {
		return 0
	}
	v, n := binary.Uvarint(r.buf)
	if n <= 0 {
		r.bad = true

		return 0
	}
	r.buf = r.buf[n:]

	return v
}

func (r *binReader) svarint() int64 {
	if r.bad {
		return 0
	}
	v, n := binary.Varint(r.buf)
	if n <= 0 {
		r.bad = true

		return 0
	}
	r.buf = r.buf[n:]

	return v
}

func (r *binReader) bytes(n uint64) []byte {
	if r.bad || n > uint64(len(r.buf)) {
		r.bad = true

		return nil
	}
	b := r.buf[:n]
	r.buf = r.buf[n:]

	return b
}

func (r *binReader) str() string {
	b := r.bytes(r.uvarint())
	if r.bad || len(b) == 0 {
		return ""
	}

	return string(b)
}

func appendStr(dst []byte, s string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(s)))

	return append(dst, s...)
}

func float64Bits(f float64) uint64 { return math.Float64bits(f) }
func float64FromBits(u uint64) float64 {
	return math.Float64frombits(u)
}
