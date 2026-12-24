package parquetpage

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/bits"

	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/lynxbase/parquet-go"
	"github.com/lynxbase/parquet-go/encoding"
	"github.com/lynxbase/parquet-go/encoding/bitpacked"
	"github.com/lynxbase/parquet-go/encoding/rle"
	"github.com/lynxbase/parquet-go/encoding/thrift"
	"github.com/lynxbase/parquet-go/format"
	"github.com/pierrec/lz4/v4"

	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
)

const (
	// maxPageUncompressedBytes bounds any single Parquet page decompression
	// allocation against corrupt or malicious Thrift headers.
	maxPageUncompressedBytes = 256 << 20 // 256 MiB
)

var (
	// ErrOffsetIndexMismatch reports a discrepancy between synthesized page
	// locations and a native Parquet OffsetIndex.
	ErrOffsetIndexMismatch = errors.New("parquetpage: synthesized page directory diverges from native offset index")

	compactProto thrift.CompactProtocol

	levelRLE = [...]rle.Encoding{
		0: {BitWidth: 1},
		1: {BitWidth: 2},
		2: {BitWidth: 3},
		3: {BitWidth: 4},
		4: {BitWidth: 5},
		5: {BitWidth: 6},
		6: {BitWidth: 7},
		7: {BitWidth: 8},
	}

	levelBitPacked = [...]bitpacked.Encoding{
		0: {BitWidth: 1},
		1: {BitWidth: 2},
		2: {BitWidth: 3},
		3: {BitWidth: 4},
		4: {BitWidth: 5},
		5: {BitWidth: 6},
		6: {BitWidth: 7},
		7: {BitWidth: 8},
	}
)

// ChunkMeta captures dictionary and page geometry for one (RowGroup, LeafCol)
// synthesized in a single streaming pass.
type ChunkMeta struct {
	RowGroupIdx uint32
	LeafColIdx  uint32
	DictOff     uint64
	DictLen     uint32
	Codec       uint8
	PageVersion uint8
	Pages       []lxidx.PageLocation
}

// PageDirEntry converts ChunkMeta to an lxidx.PageDirEntry for .lxidx serialization.
func (m ChunkMeta) PageDirEntry() lxidx.PageDirEntry {
	ver := m.PageVersion
	if ver != 1 && ver != 2 {
		ver = 1
	}

	return lxidx.PageDirEntry{
		RowGroupIdx:      m.RowGroupIdx,
		LeafColIdx:       m.LeafColIdx,
		DictPageOff:      m.DictOff,
		DictPageLen:      m.DictLen,
		CompressionCodec: m.Codec,
		PageVersion:      ver,
		Pages:            m.Pages,
	}
}

// PageSpan converts ChunkMeta to an lxidx.PageSpan covering all pages in the chunk.
func (m ChunkMeta) PageSpan() lxidx.PageSpan {
	return lxidx.PageSpan{
		DictOff:     m.DictOff,
		RowGroupIdx: m.RowGroupIdx,
		LeafColIdx:  m.LeafColIdx,
		DictLen:     m.DictLen,
		Codec:       m.Codec,
		PageVersion: m.PageVersion,
		Pages:       m.Pages,
	}
}

// Synthesizer records exact dictionary and data page byte offsets, row ranges,
// and v1 FlagRowSpanPrev flags for one Parquet column chunk in a single pass
// without requiring a native Parquet OffsetIndex.
type Synthesizer struct {
	colMeta         *format.ColumnMetaData
	maxRepLevel     int
	nativeOffsetIdx *format.OffsetIndex

	rgIdx       uint32
	leafColIdx  uint32
	codec       uint8
	pageVersion uint8
	dictOff     uint64
	dictLen     uint32
	hasDict     bool
	nextRow     uint32
	prevEndOff  uint64
	pages       []lxidx.PageLocation
}

// NewSynthesizer initializes a single-pass PageDir synthesizer for one column chunk.
func NewSynthesizer(colMeta *format.ColumnMetaData, maxRepLevel int, nativeOffsetIdx *format.OffsetIndex) *Synthesizer {
	var codec uint8
	if colMeta != nil && colMeta.Codec >= 0 && colMeta.Codec <= math.MaxUint8 {
		codec = uint8(colMeta.Codec)
	}
	initCap := 16
	if nativeOffsetIdx != nil && len(nativeOffsetIdx.PageLocations) > initCap {
		initCap = len(nativeOffsetIdx.PageLocations)
	}

	return &Synthesizer{
		colMeta:         colMeta,
		maxRepLevel:     maxRepLevel,
		nativeOffsetIdx: nativeOffsetIdx,
		codec:           codec,
		pages:           make([]lxidx.PageLocation, 0, initCap),
	}
}

// SetChunkIndex assigns the (RowGroupIdx, LeafColIdx) coordinates emitted by Finish.
func (s *Synthesizer) SetChunkIndex(rgIdx, leafColIdx uint32) {
	s.rgIdx = rgIdx
	s.leafColIdx = leafColIdx
}

// RecordPage records one Thrift PageHeader observed at fileOff with totalBytes
// (= header bytes + compressed_page_size). For repeated columns (maxRepLevel > 0),
// firstRepLevel is the first decoded repetition level of the page and rowsInPage
// is the count of entries with repetition level == 0 starting in the page.
func (s *Synthesizer) RecordPage(
	fileOff uint64,
	totalBytes uint32,
	hdr *format.PageHeader,
	firstRepLevel uint8,
	rowsInPage uint32,
) error {
	if hdr == nil || totalBytes == 0 {
		return fmt.Errorf("%w: empty page header or zero length", ErrCorruptPage)
	}
	if err := validatePageHeader(hdr); err != nil {
		return err
	}
	if fileOff > math.MaxUint64-uint64(totalBytes) {
		return fmt.Errorf("%w: page offset overflow at %d+%d", ErrCorruptPage, fileOff, totalBytes)
	}
	if len(s.pages) > 0 && fileOff < s.prevEndOff {
		return fmt.Errorf("%w: overlapping page offset %d < %d", ErrCorruptPage, fileOff, s.prevEndOff)
	}

	switch hdr.Type {
	case format.DictionaryPage:
		if !hdr.DictionaryPageHeader.Valid {
			return fmt.Errorf("%w: missing dictionary page header", ErrCorruptPage)
		}
		if s.hasDict {
			return fmt.Errorf("%w: duplicate dictionary page at offset %d", ErrCorruptPage, fileOff)
		}
		if len(s.pages) > 0 {
			return fmt.Errorf("%w: dictionary page after data page at offset %d", ErrCorruptPage, fileOff)
		}
		if s.colMeta != nil && s.colMeta.DictionaryPageOffset > 0 && uint64(s.colMeta.DictionaryPageOffset) != fileOff {
			return fmt.Errorf("%w: dictionary offset %d != metadata %d", ErrCorruptPage, fileOff, s.colMeta.DictionaryPageOffset)
		}
		s.dictOff = fileOff
		s.dictLen = totalBytes
		s.hasDict = true
		s.prevEndOff = fileOff + uint64(totalBytes)

		return nil

	case format.DataPage, format.DataPageV2:
		var ver uint8 = 1
		if hdr.Type == format.DataPageV2 {
			if !hdr.DataPageHeaderV2.Valid {
				return fmt.Errorf("%w: missing data page v2 header", ErrCorruptPage)
			}
			ver = 2
		} else if !hdr.DataPageHeader.Valid {
			return fmt.Errorf("%w: missing data page v1 header", ErrCorruptPage)
		}

		if s.pageVersion == 0 {
			s.pageVersion = ver
		} else if s.pageVersion != ver {
			// Preserve v1 compatibility when a chunk mixes v1 and v2 pages.
			s.pageVersion = 1
		}

		var flags uint8
		var firstRow uint32
		if firstRepLevel > 0 {
			if s.maxRepLevel == 0 {
				return fmt.Errorf("%w: non-zero repetition level %d on non-repeated column", ErrCorruptPage, firstRepLevel)
			}
			if hdr.Type == format.DataPageV2 {
				return fmt.Errorf("%w: data page v2 cannot start mid-row (rep=%d)", ErrCorruptPage, firstRepLevel)
			}
			if s.nextRow == 0 {
				return fmt.Errorf("%w: first data page starts mid-row (rep=%d)", ErrCorruptPage, firstRepLevel)
			}
			flags = lxidx.FlagRowSpanPrev
			firstRow = s.nextRow - 1
		} else {
			firstRow = s.nextRow
		}
		if uint64(s.nextRow)+uint64(rowsInPage) > math.MaxUint32 {
			return fmt.Errorf("%w: row count overflow in column chunk", ErrCorruptPage)
		}
		s.nextRow += rowsInPage
		s.prevEndOff = fileOff + uint64(totalBytes)
		s.pages = append(s.pages, lxidx.PageLocation{
			ByteOffset:     fileOff,
			FirstRowInRG:   firstRow,
			TotalPageBytes: totalBytes,
			NumRows:        rowsInPage,
			Flags:          flags,
		})

		return nil

	case format.IndexPage:
		s.prevEndOff = fileOff + uint64(totalBytes)

		return nil

	default:
		return fmt.Errorf("%w: unsupported page type %v", ErrCorruptPage, hdr.Type)
	}
}

// Finish finalizes ChunkMeta and cross-checks synthesized page locations
// against the native Parquet OffsetIndex when present.
func (s *Synthesizer) Finish() (ChunkMeta, error) {
	if s.nativeOffsetIdx != nil && len(s.nativeOffsetIdx.PageLocations) > 0 {
		nat := s.nativeOffsetIdx.PageLocations
		if len(nat) != len(s.pages) {
			return ChunkMeta{}, fmt.Errorf("%w: page count %d != native %d", ErrOffsetIndexMismatch, len(s.pages), len(nat))
		}
		for i, p := range s.pages {
			np := nat[i]
			if int64(p.ByteOffset) != np.Offset ||
				int32(p.TotalPageBytes) != np.CompressedPageSize ||
				int64(p.FirstRowInRG) != np.FirstRowIndex {
				return ChunkMeta{}, fmt.Errorf(
					"%w: page %d got (off=%d,len=%d,row=%d) want (off=%d,len=%d,row=%d)",
					ErrOffsetIndexMismatch, i,
					p.ByteOffset, p.TotalPageBytes, p.FirstRowInRG,
					np.Offset, np.CompressedPageSize, np.FirstRowIndex,
				)
			}
		}
	}

	ver := s.pageVersion
	if ver == 0 {
		ver = 1
	}

	return ChunkMeta{
		RowGroupIdx: s.rgIdx,
		LeafColIdx:  s.leafColIdx,
		DictOff:     s.dictOff,
		DictLen:     s.dictLen,
		Codec:       s.codec,
		PageVersion: ver,
		Pages:       s.pages,
	}, nil
}

// ChunkByteRange returns the file-absolute [offset, length) of a Parquet column chunk.
func ChunkByteRange(colMeta *format.ColumnMetaData) (off, length int64, err error) {
	if colMeta == nil || colMeta.TotalCompressedSize < 0 || colMeta.DataPageOffset < 0 {
		return 0, 0, fmt.Errorf("%w: invalid column chunk metadata", ErrCorruptPage)
	}
	off = colMeta.DataPageOffset
	if colMeta.DictionaryPageOffset > 0 && colMeta.DictionaryPageOffset < off {
		off = colMeta.DictionaryPageOffset
	}

	return off, colMeta.TotalCompressedSize, nil
}

// ReadNativeOffsetIndex reads the native Parquet OffsetIndex for chunk if present.
// Returns (nil, nil) when the chunk omits an OffsetIndex.
func ReadNativeOffsetIndex(r io.ReaderAt, chunk *format.ColumnChunk) (idx *format.OffsetIndex, err error) {
	if chunk == nil || chunk.OffsetIndexOffset <= 0 || chunk.OffsetIndexLength <= 0 {
		return nil, nil
	}
	defer func() {
		if p := recover(); p != nil {
			idx = nil
			err = fmt.Errorf("%w: %w", ErrCorruptPage, panicerr.New(p))
		}
	}()
	buf := make([]byte, chunk.OffsetIndexLength)
	if _, err := r.ReadAt(buf, chunk.OffsetIndexOffset); err != nil {
		return nil, fmt.Errorf("%w: reading offset index: %w", ErrCorruptPage, err)
	}
	out := new(format.OffsetIndex)
	pr := compactProto.NewReaderFromBytes(buf)
	if err := thrift.NewDecoder(pr).Decode(out); err != nil {
		return nil, fmt.Errorf("%w: decoding offset index: %w", ErrCorruptPage, err)
	}

	return out, nil
}

// ScanScratch holds reusable buffers for zero-allocation ScanChunk /
// SynthesizeChunkFromBytes calls across multiple chunks.
type ScanScratch struct {
	br      *bufio.Reader
	payload []byte
	decomp  []byte
	reps    []byte
	zstdDec *zstd.Decoder
}

// Close releases codec resources retained by s.
func (s *ScanScratch) Close() {
	if s.zstdDec != nil {
		s.zstdDec.Close()
		s.zstdDec = nil
	}
}

func (s *ScanScratch) ensureZstd() (*zstd.Decoder, error) {
	if s.zstdDec == nil {
		dec, err := zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderMaxMemory(maxPageUncompressedBytes),
		)
		if err != nil {
			return nil, err
		}
		s.zstdDec = dec
	}

	return s.zstdDec, nil
}

// countingBufReader wraps a *bufio.Reader and tracks the exact byte offset
// across Read, ReadByte, ReadFull, and Discard (parquet-go's compactReader
// calls ReadByte directly for varints without updating its own BytesRead).
type countingBufReader struct {
	br *bufio.Reader
	n  int64
}

func (c *countingBufReader) Read(p []byte) (int, error) {
	n, err := c.br.Read(p)
	c.n += int64(n)

	return n, err
}

func (c *countingBufReader) ReadByte() (byte, error) {
	b, err := c.br.ReadByte()
	if err == nil {
		c.n++
	}

	return b, err
}

func (c *countingBufReader) readFull(p []byte) error {
	n, err := io.ReadFull(c.br, p)
	c.n += int64(n)

	return err
}

func (c *countingBufReader) discard(n int) error {
	d, err := c.br.Discard(n)
	c.n += int64(d)

	return err
}

// ScanChunk scans one Parquet column chunk sequentially from r (starting at
// startFileOff) in a single pass and synthesizes ChunkMeta.
//
// For flat/optional columns (maxRepLevel == 0) and Parquet v2 pages, ScanChunk
// parses only Thrift PageHeaders without decompressing value payloads.
func ScanChunk(
	r io.Reader,
	startFileOff uint64,
	colMeta *format.ColumnMetaData,
	maxRepLevel int,
	nativeOffsetIdx *format.OffsetIndex,
	scratch *ScanScratch,
) (meta ChunkMeta, err error) {
	defer func() {
		if p := recover(); p != nil {
			meta = ChunkMeta{}
			err = fmt.Errorf("%w: %w", ErrCorruptPage, panicerr.New(p))
		}
	}()
	if colMeta == nil || colMeta.TotalCompressedSize < 0 {
		return ChunkMeta{}, fmt.Errorf("%w: invalid column metadata", ErrCorruptPage)
	}
	if scratch == nil {
		var local ScanScratch
		defer local.Close()
		scratch = &local
	}

	synth := NewSynthesizer(colMeta, maxRepLevel, nativeOffsetIdx)
	totalLen := colMeta.TotalCompressedSize
	if totalLen == 0 {
		return synth.Finish()
	}

	lr := io.LimitReader(r, totalLen)
	if scratch.br == nil {
		scratch.br = bufio.NewReaderSize(lr, 64<<10)
	} else {
		scratch.br.Reset(lr)
	}
	cr := countingBufReader{br: scratch.br}

	var hdr format.PageHeader
	for cr.n < totalLen {
		fileOff := startFileOff + uint64(cr.n)
		before := cr.n
		hdrBytes, err := decodePageHeaderStream(&cr, &hdr)
		if err != nil {
			if errors.Is(err, io.EOF) && cr.n == before {
				break
			}

			return ChunkMeta{}, fmt.Errorf("%w: decoding page header at %d: %w", ErrCorruptPage, fileOff, err)
		}
		if err := validatePageHeader(&hdr); err != nil {
			return ChunkMeta{}, err
		}
		compSize := int64(hdr.CompressedPageSize)
		totalPageBytes := hdrBytes + compSize
		if totalPageBytes <= 0 || totalPageBytes > math.MaxUint32 || before+totalPageBytes > totalLen {
			return ChunkMeta{}, fmt.Errorf("%w: truncated page at offset %d", ErrCorruptPage, fileOff)
		}

		needPayload := hdr.CRC != 0 ||
			(hdr.Type == format.DataPage && maxRepLevel > 0) ||
			(hdr.Type == format.DataPageV2 && maxRepLevel > 0 && hdr.DataPageHeaderV2.Valid && hdr.DataPageHeaderV2.V.RepetitionLevelsByteLength > 0)

		var payload []byte
		if needPayload {
			if cap(scratch.payload) < int(compSize) {
				scratch.payload = make([]byte, compSize)
			} else {
				scratch.payload = scratch.payload[:compSize]
			}
			if err := cr.readFull(scratch.payload); err != nil {
				return ChunkMeta{}, fmt.Errorf("%w: reading page payload at %d: %w", ErrCorruptPage, fileOff, err)
			}
			payload = scratch.payload
			if hdr.CRC != 0 && crc32.ChecksumIEEE(payload) != uint32(hdr.CRC) {
				return ChunkMeta{}, fmt.Errorf("%w: crc32 mismatch at offset %d", ErrCorruptPage, fileOff)
			}
		} else if compSize > 0 {
			if err := cr.discard(int(compSize)); err != nil {
				return ChunkMeta{}, fmt.Errorf("%w: skipping page payload at %d: %w", ErrCorruptPage, fileOff, err)
			}
		}

		firstRep, rowsInPage, err := inspectPageRows(&hdr, payload, colMeta.Codec, maxRepLevel, scratch)
		if err != nil {
			return ChunkMeta{}, err
		}
		if err := synth.RecordPage(fileOff, uint32(totalPageBytes), &hdr, firstRep, rowsInPage); err != nil {
			return ChunkMeta{}, err
		}
	}

	return synth.Finish()
}

// SynthesizeChunkFromBytes scans one column chunk directly from an in-memory
// byte slice without intermediate copies.
func SynthesizeChunkFromBytes(
	data []byte,
	startFileOff uint64,
	colMeta *format.ColumnMetaData,
	maxRepLevel int,
	nativeOffsetIdx *format.OffsetIndex,
	scratch *ScanScratch,
) (meta ChunkMeta, err error) {
	defer func() {
		if p := recover(); p != nil {
			meta = ChunkMeta{}
			err = fmt.Errorf("%w: %w", ErrCorruptPage, panicerr.New(p))
		}
	}()
	if colMeta == nil {
		return ChunkMeta{}, fmt.Errorf("%w: nil column metadata", ErrCorruptPage)
	}
	if scratch == nil {
		var local ScanScratch
		defer local.Close()
		scratch = &local
	}

	synth := NewSynthesizer(colMeta, maxRepLevel, nativeOffsetIdx)
	if len(data) == 0 {
		return synth.Finish()
	}

	var hdr format.PageHeader
	pos := 0

	for pos < len(data) {
		fileOff := startFileOff + uint64(pos)
		hdrBytes, err := decodePageHeaderBytes(data[pos:], &hdr)
		if err != nil {
			return ChunkMeta{}, fmt.Errorf("%w: decoding page header at %d: %w", ErrCorruptPage, fileOff, err)
		}
		if err := validatePageHeader(&hdr); err != nil {
			return ChunkMeta{}, err
		}
		compSize := int64(hdr.CompressedPageSize)
		totalPageBytes := int64(hdrBytes) + compSize
		if totalPageBytes <= 0 || totalPageBytes > math.MaxUint32 || int64(pos)+totalPageBytes > int64(len(data)) {
			return ChunkMeta{}, fmt.Errorf("%w: truncated page at offset %d", ErrCorruptPage, fileOff)
		}

		payload := data[pos+hdrBytes : pos+int(totalPageBytes)]
		if hdr.CRC != 0 && crc32.ChecksumIEEE(payload) != uint32(hdr.CRC) {
			return ChunkMeta{}, fmt.Errorf("%w: crc32 mismatch at offset %d", ErrCorruptPage, fileOff)
		}
		pos += int(totalPageBytes)

		firstRep, rowsInPage, err := inspectPageRows(&hdr, payload, colMeta.Codec, maxRepLevel, scratch)
		if err != nil {
			return ChunkMeta{}, err
		}
		if err := synth.RecordPage(fileOff, uint32(totalPageBytes), &hdr, firstRep, rowsInPage); err != nil {
			return ChunkMeta{}, err
		}
	}

	return synth.Finish()
}

// SynthesizeFile synthesizes ChunkMeta for every (RowGroup, LeafCol) in a
// Parquet file, cross-checking native OffsetIndexes whenever present.
func SynthesizeFile(r io.ReaderAt, size int64, meta *format.FileMetaData, schema *Schema) ([][]ChunkMeta, error) {
	if meta == nil || schema == nil {
		return nil, fmt.Errorf("%w: nil metadata or schema", ErrCorruptPage)
	}
	var scratch ScanScratch
	defer scratch.Close()

	leaves := schema.Leaves()
	out := make([][]ChunkMeta, len(meta.RowGroups))
	for rgIdx := range meta.RowGroups {
		rg := &meta.RowGroups[rgIdx]
		if len(rg.Columns) != len(leaves) {
			return nil, fmt.Errorf("%w: row group %d has %d columns, schema has %d", ErrCorruptPage, rgIdx, len(rg.Columns), len(leaves))
		}
		rgChunks := make([]ChunkMeta, len(leaves))
		for colIdx := range rg.Columns {
			cc := &rg.Columns[colIdx]
			off, length, err := ChunkByteRange(&cc.MetaData)
			if err != nil {
				return nil, err
			}
			if off < 0 || off+length > size {
				return nil, fmt.Errorf("%w: chunk (%d,%d) range [%d,%d) outside file size %d", ErrCorruptPage, rgIdx, colIdx, off, off+length, size)
			}
			nativeIdx, err := ReadNativeOffsetIndex(r, cc)
			if err != nil {
				return nil, err
			}
			sr := io.NewSectionReader(r, off, length)
			cm, err := ScanChunk(sr, uint64(off), &cc.MetaData, leaves[colIdx].MaxRepLevel, nativeIdx, &scratch)
			if err != nil {
				return nil, fmt.Errorf("row group %d col %d: %w", rgIdx, colIdx, err)
			}
			cm.RowGroupIdx = uint32(rgIdx)
			cm.LeafColIdx = uint32(colIdx)
			rgChunks[colIdx] = cm
		}
		out[rgIdx] = rgChunks
	}

	return out, nil
}

func inspectPageRows(
	hdr *format.PageHeader,
	payload []byte,
	codec format.CompressionCodec,
	maxRepLevel int,
	scratch *ScanScratch,
) (firstRep uint8, rowsInPage uint32, err error) {
	switch hdr.Type {
	case format.DictionaryPage, format.IndexPage:
		return 0, 0, nil

	case format.DataPage:
		if !hdr.DataPageHeader.Valid {
			return 0, 0, fmt.Errorf("%w: missing data page v1 header", ErrCorruptPage)
		}
		numValues := int(hdr.DataPageHeader.V.NumValues)
		if maxRepLevel == 0 || numValues == 0 {
			return 0, uint32(numValues), nil
		}
		var zdec *zstd.Decoder
		if codec == format.Zstd {
			zdec, err = scratch.ensureZstd()
			if err != nil {
				return 0, 0, err
			}
		}
		uncomp, err := decompressBytes(codec, scratch.decomp, payload, hdr.UncompressedPageSize, zdec)
		if err != nil {
			return 0, 0, err
		}
		if codec != format.Uncompressed {
			scratch.decomp = uncomp
		}
		reps, _, err := decodeLevelsV1Into(scratch.reps, hdr.DataPageHeader.V.RepetitionLevelEncoding, maxRepLevel, numValues, uncomp)
		if err != nil {
			return 0, 0, err
		}
		scratch.reps = reps

		return reps[0], countZeroBytes(reps[:numValues]), nil

	case format.DataPageV2:
		if !hdr.DataPageHeaderV2.Valid {
			return 0, 0, fmt.Errorf("%w: missing data page v2 header", ErrCorruptPage)
		}
		v2 := &hdr.DataPageHeaderV2.V
		if maxRepLevel > 0 && v2.RepetitionLevelsByteLength > 0 && v2.NumValues > 0 {
			repLen := int(v2.RepetitionLevelsByteLength)
			if repLen > len(payload) {
				return 0, 0, fmt.Errorf("%w: v2 repetition levels exceed payload", ErrCorruptPage)
			}
			reps, err := decodeLevelsV2Into(scratch.reps, format.RLE, maxRepLevel, int(v2.NumValues), payload[:repLen])
			if err != nil {
				return 0, 0, err
			}
			scratch.reps = reps
			firstRep = reps[0]
		}

		return firstRep, uint32(v2.NumRows), nil

	default:
		return 0, 0, fmt.Errorf("%w: unknown page type %v", ErrCorruptPage, hdr.Type)
	}
}

func validatePageHeader(hdr *format.PageHeader) error {
	if hdr.CompressedPageSize < 0 || hdr.UncompressedPageSize < 0 {
		return fmt.Errorf("%w: negative page sizes (%d, %d)", ErrCorruptPage, hdr.CompressedPageSize, hdr.UncompressedPageSize)
	}
	if hdr.UncompressedPageSize > maxPageUncompressedBytes {
		return fmt.Errorf("%w: uncompressed page size %d exceeds limit %d", ErrCorruptPage, hdr.UncompressedPageSize, maxPageUncompressedBytes)
	}
	if h := hdr.DataPageHeader; h.Valid && h.V.NumValues < 0 {
		return fmt.Errorf("%w: negative v1 num_values %d", ErrCorruptPage, h.V.NumValues)
	}
	if h := hdr.DictionaryPageHeader; h.Valid && h.V.NumValues < 0 {
		return fmt.Errorf("%w: negative dict num_values %d", ErrCorruptPage, h.V.NumValues)
	}
	if h := hdr.DataPageHeaderV2; h.Valid {
		if h.V.NumValues < 0 || h.V.NumNulls < 0 || h.V.NumRows < 0 ||
			h.V.NumNulls > h.V.NumValues ||
			h.V.RepetitionLevelsByteLength < 0 || h.V.DefinitionLevelsByteLength < 0 {
			return fmt.Errorf("%w: invalid v2 header counts", ErrCorruptPage)
		}
	}

	return nil
}

func decompressBytes(
	codec format.CompressionCodec,
	dst, src []byte,
	expectedSize int32,
	zdec *zstd.Decoder,
) ([]byte, error) {
	if expectedSize < 0 || expectedSize > maxPageUncompressedBytes {
		return nil, fmt.Errorf("%w: invalid uncompressed size %d", ErrCorruptPage, expectedSize)
	}
	want := int(expectedSize)
	if codec == format.Uncompressed {
		if len(src) != want {
			return nil, fmt.Errorf("%w: uncompressed length %d != header %d", ErrCorruptPage, len(src), want)
		}

		return src, nil
	}

	switch codec {
	case format.Zstd:
		if zdec == nil {
			var err error
			zdec, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(maxPageUncompressedBytes))
			if err != nil {
				return nil, err
			}
			defer zdec.Close()
		}
		if cap(dst) < want {
			dst = make([]byte, 0, want)
		} else {
			dst = dst[:0]
		}
		out, err := zdec.DecodeAll(src, dst)
		if err != nil {
			return nil, fmt.Errorf("%w: zstd decode: %w", ErrCorruptPage, err)
		}
		if len(out) != want {
			return nil, fmt.Errorf("%w: zstd decoded %d != header %d", ErrCorruptPage, len(out), want)
		}

		return out, nil

	case format.Snappy:
		decLen, err := snappy.DecodedLen(src)
		if err != nil {
			return nil, fmt.Errorf("%w: snappy length: %w", ErrCorruptPage, err)
		}
		if decLen != want {
			return nil, fmt.Errorf("%w: snappy decoded %d != header %d", ErrCorruptPage, decLen, want)
		}
		if cap(dst) < want {
			dst = make([]byte, want)
		} else {
			dst = dst[:want]
		}
		out, err := snappy.Decode(dst, src)
		if err != nil {
			return nil, fmt.Errorf("%w: snappy decode: %w", ErrCorruptPage, err)
		}
		if len(out) != want {
			return nil, fmt.Errorf("%w: snappy output %d != header %d", ErrCorruptPage, len(out), want)
		}

		return out, nil

	case format.Lz4Raw:
		if want == 0 {
			if len(src) != 0 {
				return nil, fmt.Errorf("%w: non-empty lz4_raw payload for empty page", ErrCorruptPage)
			}

			return dst[:0], nil
		}
		if cap(dst) < want {
			dst = make([]byte, want)
		} else {
			dst = dst[:want]
		}
		n, err := lz4.UncompressBlock(src, dst)
		if err != nil {
			return nil, fmt.Errorf("%w: lz4_raw decode: %w", ErrCorruptPage, err)
		}
		if n != want {
			return nil, fmt.Errorf("%w: lz4_raw decoded %d != header %d", ErrCorruptPage, n, want)
		}

		return dst[:n], nil

	case format.Gzip, format.Brotli, format.Lz4:
		c := parquet.LookupCompressionCodec(codec)
		if cap(dst) < want {
			dst = make([]byte, want)
		} else {
			dst = dst[:want]
		}
		out, err := c.Decode(dst, src)
		if err != nil {
			return nil, fmt.Errorf("%w: %s decode: %w", ErrCorruptPage, codec, err)
		}
		if len(out) != want {
			return nil, fmt.Errorf("%w: %s decoded %d != header %d", ErrCorruptPage, codec, len(out), want)
		}

		return out, nil

	default:
		return nil, fmt.Errorf("%w: unsupported compression codec %v", ErrCorruptPage, codec)
	}
}

func lookupLevelEnc(enc format.Encoding, maxLevel int) (encoding.Encoding, error) {
	if maxLevel <= 0 || maxLevel > 255 {
		return nil, fmt.Errorf("%w: invalid max level %d", ErrCorruptPage, maxLevel)
	}
	i := bits.Len8(uint8(maxLevel)) - 1
	switch enc {
	case format.RLE:
		return &levelRLE[i], nil
	case format.BitPacked:
		return &levelBitPacked[i], nil
	default:
		return nil, fmt.Errorf("%w: unsupported level encoding %v", ErrCorruptPage, enc)
	}
}

func decodeLevelsV1Into(dst []byte, enc format.Encoding, maxLevel, numValues int, data []byte) ([]byte, []byte, error) {
	if len(data) < 4 {
		return dst, nil, fmt.Errorf("%w: truncated v1 level length", ErrCorruptPage)
	}
	n := int(binary.LittleEndian.Uint32(data[:4]))
	if n < 0 || 4+n > len(data) {
		return dst, nil, fmt.Errorf("%w: v1 level length %d exceeds payload %d", ErrCorruptPage, n, len(data)-4)
	}
	levels, err := decodeLevelsV2Into(dst, enc, maxLevel, numValues, data[4:4+n])
	if err != nil {
		return dst, nil, err
	}

	return levels, data[4+n:], nil
}

func decodeLevelsV2Into(dst []byte, enc format.Encoding, maxLevel, numValues int, data []byte) ([]byte, error) {
	if numValues == 0 {
		return dst[:0], nil
	}
	le, err := lookupLevelEnc(enc, maxLevel)
	if err != nil {
		return dst, err
	}
	if cap(dst) < numValues {
		dst = make([]byte, numValues)
	} else {
		dst = dst[:numValues]
	}
	decoded, err := le.DecodeLevels(dst, data)
	if err != nil {
		return dst, fmt.Errorf("%w: level decode: %w", ErrCorruptPage, err)
	}
	if len(decoded) < numValues {
		return dst, fmt.Errorf("%w: decoded %d levels, want %d", ErrCorruptPage, len(decoded), numValues)
	}
	decoded = decoded[:numValues]
	maxB := uint8(maxLevel)
	for _, lv := range decoded {
		if lv > maxB {
			return dst, fmt.Errorf("%w: level %d exceeds max %d", ErrCorruptPage, lv, maxB)
		}
	}

	return decoded, nil
}

func countZeroBytes(b []byte) uint32 {
	return uint32(bytes.Count(b, zeroByte[:]))
}

var zeroByte = [1]byte{0}
