package part

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"os"
	"slices"
	"sync/atomic"

	"github.com/pierrec/lz4/v4"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// DefaultBlobMinAvgBytes is the default average value byte length from
	// which a flat string or variant column promotes to flagBlob.
	DefaultBlobMinAvgBytes = 4 << 10
	// DefaultBlobMinColBytes is the default total raw column byte length from
	// which a flat string or variant column promotes to flagBlob.
	DefaultBlobMinColBytes = 2 << 20
	// DefaultBlobSidecarBytes is the default [COLD REGION] byte size above
	// which compacted parts write an immutable .lxblob sidecar object.
	DefaultBlobSidecarBytes = 256 << 20

	// Frame packing and read-path constants.
	blobFrameTargetRaw        = 64 << 10
	blobSingleRowThreshold    = 32 << 10
	blobMaxFrames             = 65536
	blobFrameTableCompressMin = 64
	blobCoalesceGap           = 64 << 10
	blobWriterSpillBytes      = 32 << 20
	blobSpillBufBytes         = 256 << 10
	blobMaxPoolBufBytes       = 8 << 20
	blobBudgetThreshold       = 1 << 20

	// Fixed 28-byte little-endian BlobChunkHeader size.
	blobChunkHeaderSize = 28

	// BlobChunkHeader codec IDs (byte 22).
	blobCodecStored   uint8 = 0
	blobCodecZstd     uint8 = 1
	blobCodecLZ4      uint8 = 2
	blobCodecZstdDict uint8 = 4

	// BlobChunkHeader flags (byte 23).
	blobFlagExternal uint8 = 1 << 0

	// SEC_BLOB_TIER wire version and flags.
	blobTierVersion     uint8 = 1
	blobTierFlagInline  uint8 = 1 << 0
	blobTierFlagSidecar uint8 = 1 << 1
)

// BlobChunkHeader is the fixed 28-byte little-endian descriptor stored in the
// HOT block chunk of every flagBlob column (immediately after optional inline
// presence and before BlobFrameTable).
type BlobChunkHeader struct {
	BlobOff    uint64 // byte offset in [COLD REGION] or .lxblob sidecar
	BlobLen    uint64 // total compressed bytes across all frames
	FrameCount uint32 // 1 .. blobMaxFrames (65536)
	ZdictID    uint16 // 0 = no trained dict; 1..N = index into SEC_ZSTD_DICTS
	Codec      uint8  // blobCodecStored(0) | blobCodecZstd(1) | blobCodecLZ4(2) | blobCodecZstdDict(4)
	Flags      uint8  // bit 0: external .lxblob sidecar; bits 1..7: 0
	Reserved   uint32 // must be 0
}

// BlobFrameTable holds the decoded frame directory of one flagBlob column.
// FrameOffs holds cumulative compressed byte offsets relative to BlobOff.
type BlobFrameTable struct {
	FrameFirstVal []uint32
	FrameCompLen  []uint32
	FrameRawLen   []uint32
	FrameCRC      []uint32
	FrameOffs     []uint64
}

// FindFrame returns the 0-based frame index containing present-value ordinal
// valIdx using branchless binary search over strictly ascending FrameFirstVal.
func (t *BlobFrameTable) FindFrame(valIdx uint32) int {
	fv := t.FrameFirstVal
	n := len(fv)
	if n == 0 || valIdx < fv[0] {
		return -1
	}
	base := 0
	for n > 1 {
		half := n >> 1
		if fv[base+half] <= valIdx {
			base += half
		}
		n -= half
	}

	return base
}

// FrameValues returns the number of present values packed in frame f for a
// column with count total present values.
func (t *BlobFrameTable) FrameValues(f, count int) int {
	if f+1 < len(t.FrameFirstVal) {
		return int(t.FrameFirstVal[f+1] - t.FrameFirstVal[f])
	}

	return count - int(t.FrameFirstVal[f])
}

func appendBlobChunkHeader(dst []byte, h BlobChunkHeader) []byte {
	var raw [blobChunkHeaderSize]byte
	binary.LittleEndian.PutUint64(raw[0:8], h.BlobOff)
	binary.LittleEndian.PutUint64(raw[8:16], h.BlobLen)
	binary.LittleEndian.PutUint32(raw[16:20], h.FrameCount)
	binary.LittleEndian.PutUint16(raw[20:22], h.ZdictID)
	raw[22] = h.Codec
	raw[23] = h.Flags
	binary.LittleEndian.PutUint32(raw[24:28], h.Reserved)

	return append(dst, raw[:]...)
}

func parseBlobChunkHeader(src []byte) (BlobChunkHeader, []byte, error) {
	if len(src) < blobChunkHeaderSize {
		return BlobChunkHeader{}, nil, ErrCorrupt
	}
	h := BlobChunkHeader{
		BlobOff:    binary.LittleEndian.Uint64(src[0:8]),
		BlobLen:    binary.LittleEndian.Uint64(src[8:16]),
		FrameCount: binary.LittleEndian.Uint32(src[16:20]),
		ZdictID:    binary.LittleEndian.Uint16(src[20:22]),
		Codec:      src[22],
		Flags:      src[23],
		Reserved:   binary.LittleEndian.Uint32(src[24:28]),
	}
	if h.FrameCount == 0 || h.FrameCount > blobMaxFrames || h.BlobLen == 0 || h.Reserved != 0 || h.Flags&^blobFlagExternal != 0 {
		return BlobChunkHeader{}, nil, ErrCorrupt
	}
	switch h.Codec {
	case blobCodecStored, blobCodecZstd, blobCodecLZ4:
		if h.ZdictID != 0 {
			return BlobChunkHeader{}, nil, ErrCorrupt
		}
	case blobCodecZstdDict:
		if h.ZdictID == 0 {
			return BlobChunkHeader{}, nil, ErrCorrupt
		}
	default:
		return BlobChunkHeader{}, nil, ErrCorrupt
	}

	return h, src[blobChunkHeaderSize:], nil
}

// appendBlobFrameTable encodes tbl into rawTmp and appends it to dst as a
// blob section (compressed with w.blobs when frameCount > 64, stored raw
// otherwise so small frame tables decode with zero copies).
func appendBlobFrameTable(dst []byte, tbl *BlobFrameTable, bc *blobCodec, rawTmp, zbuf *[]byte) []byte {
	f := len(tbl.FrameFirstVal)
	raw := (*rawTmp)[:0]
	var prev uint32
	for i := range f {
		v := tbl.FrameFirstVal[i]
		if i == 0 {
			raw = binary.AppendUvarint(raw, uint64(v))
		} else {
			raw = binary.AppendUvarint(raw, uint64(v-prev))
		}
		prev = v
	}
	for i := range f {
		raw = binary.AppendUvarint(raw, uint64(tbl.FrameCompLen[i]))
	}
	for i := range f {
		raw = binary.AppendUvarint(raw, uint64(tbl.FrameRawLen[i]))
	}
	for i := range f {
		raw = binary.LittleEndian.AppendUint32(raw, tbl.FrameCRC[i])
	}
	*rawTmp = raw
	if f > blobFrameTableCompressMin {
		return bc.appendBlob(dst, raw, zbuf)
	}
	dst = binary.AppendUvarint(dst, uint64(len(raw))<<2|blobStored)

	return append(dst, raw...)
}

//go:noinline
func readMultiByteUvarint(b []byte) (uint64, int) {
	if len(b) == 0 {
		return 0, 0
	}
	b0 := b[0]
	if b0 < 0x80 {
		return uint64(b0), 1
	}
	if len(b) >= 2 {
		b1 := b[1]
		if b1 < 0x80 {
			return uint64(b0&0x7f) | uint64(b1)<<7, 2
		}
		if len(b) >= 3 {
			b2 := b[2]
			if b2 < 0x80 {
				return uint64(b0&0x7f) | uint64(b1&0x7f)<<7 | uint64(b2)<<14, 3
			}
		}
	}

	return binary.Uvarint(b)
}

// parseBlobFrameTable decodes and validates a BlobFrameTable from src (which
// must end immediately after the table section) into dst, reusing dst's slices.
func parseBlobFrameTable(src []byte, frameCount uint32, blobLen uint64, colCount int, zbuf *[]byte, dst *BlobFrameTable) error {
	if frameCount == 0 || frameCount > blobMaxFrames || colCount <= 0 || int(frameCount) > colCount {
		return ErrCorrupt
	}
	payload, rest, _, err := readBlob(src, zbuf)
	if err != nil || len(rest) != 0 {
		return ErrCorrupt
	}
	f := int(frameCount)
	// Minimum encoded size per frame: 1B firstVal + 1B compLen + 1B rawLen + 4B CRC.
	if len(payload) < f*7 {
		return ErrCorrupt
	}
	firstVal := grow(dst.FrameFirstVal, f)
	compLen := grow(dst.FrameCompLen, f)
	rawLen := grow(dst.FrameRawLen, f)
	crcs := grow(dst.FrameCRC, f)
	offs := grow(dst.FrameOffs, f)
	dst.FrameFirstVal = firstVal
	dst.FrameCompLen = compLen
	dst.FrameRawLen = rawLen
	dst.FrameCRC = crcs
	dst.FrameOffs = offs

	b := payload
	maxCol := uint64(colCount)
	var cur uint64
	for i := range firstVal {
		var d uint64
		if len(b) > 0 && b[0] < 0x80 {
			d = uint64(b[0])
			b = b[1:]
		} else {
			var n int
			d, n = readMultiByteUvarint(b)
			if n <= 0 {
				return ErrCorrupt
			}
			b = b[n:]
		}
		if i == 0 {
			if d != 0 {
				return ErrCorrupt
			}
			cur = 0
		} else {
			if d == 0 || d > maxCol-cur {
				return ErrCorrupt
			}
			cur += d
		}
		if cur >= maxCol {
			return ErrCorrupt
		}
		firstVal[i] = uint32(cur)
	}
	var sumComp uint64
	_ = offs[len(compLen)-1]
	for i := range compLen {
		var cl uint64
		if len(b) > 0 && b[0] < 0x80 {
			cl = uint64(b[0])
			b = b[1:]
		} else if len(b) >= 2 && b[1] < 0x80 {
			cl = uint64(b[0]&0x7f) | uint64(b[1])<<7
			b = b[2:]
		} else if len(b) >= 3 && b[2] < 0x80 {
			cl = uint64(b[0]&0x7f) | uint64(b[1]&0x7f)<<7 | uint64(b[2])<<14
			b = b[3:]
		} else {
			var n int
			cl, n = binary.Uvarint(b)
			if n <= 0 {
				return ErrCorrupt
			}
			b = b[n:]
		}
		if cl == 0 || cl > maxSectionSize || cl > blobLen-sumComp {
			return ErrCorrupt
		}
		offs[i] = sumComp
		compLen[i] = uint32(cl)
		sumComp += cl
	}
	if sumComp != blobLen {
		return ErrCorrupt
	}
	for i := range rawLen {
		var rl uint64
		if len(b) > 0 && b[0] < 0x80 {
			rl = uint64(b[0])
			b = b[1:]
		} else if len(b) >= 2 && b[1] < 0x80 {
			rl = uint64(b[0]&0x7f) | uint64(b[1])<<7
			b = b[2:]
		} else if len(b) >= 3 && b[2] < 0x80 {
			rl = uint64(b[0]&0x7f) | uint64(b[1]&0x7f)<<7 | uint64(b[2])<<14
			b = b[3:]
		} else {
			var n int
			rl, n = binary.Uvarint(b)
			if n <= 0 {
				return ErrCorrupt
			}
			b = b[n:]
		}
		if rl == 0 || rl > maxSectionSize {
			return ErrCorrupt
		}
		rawLen[i] = uint32(rl)
	}
	if len(b) != f*4 {
		return ErrCorrupt
	}
	for i := range crcs {
		crcs[i] = binary.LittleEndian.Uint32(b[:4])
		b = b[4:]
	}

	return nil
}

// blobTierMeta holds the decoded SEC_BLOB_TIER TLV footer section.
type blobTierMeta struct {
	ColdOff     uint64
	ColdLen     uint64
	BlobColumns uint64
	Sidecar     *BlobSidecarRef
}

func encodeBlobTierSection(m blobTierMeta) []byte {
	var flags uint8
	if m.ColdLen > 0 {
		flags |= blobTierFlagInline
	}
	if m.Sidecar != nil {
		flags |= blobTierFlagSidecar
	}
	buf := make([]byte, 0, 64)
	buf = append(buf, blobTierVersion, flags)
	buf = binary.AppendUvarint(buf, m.ColdOff)
	buf = binary.AppendUvarint(buf, m.ColdLen)
	buf = binary.AppendUvarint(buf, m.BlobColumns)
	if m.Sidecar != nil {
		buf = binary.AppendUvarint(buf, uint64(len(m.Sidecar.Name)))
		buf = append(buf, m.Sidecar.Name...)
		buf = binary.AppendUvarint(buf, m.Sidecar.Size)
		buf = append(buf, m.Sidecar.SHA256Prefix[:]...)
	}

	return buf
}

func decodeBlobTierSection(payload []byte, dirsOff uint64) (blobTierMeta, error) {
	if len(payload) < 2 {
		return blobTierMeta{}, ErrCorrupt
	}
	ver := payload[0]
	flags := payload[1]
	if ver != blobTierVersion || flags == 0 || flags&^(blobTierFlagInline|blobTierFlagSidecar) != 0 {
		return blobTierMeta{}, ErrCorrupt
	}
	r := reader{buf: payload[2:]}
	coldOff := r.uvarint()
	coldLen := r.uvarint()
	blobCols := r.uvarint()
	if r.bad {
		return blobTierMeta{}, ErrCorrupt
	}
	if flags&blobTierFlagInline != 0 {
		if coldLen == 0 || coldOff < headerSize || coldOff > dirsOff || coldLen > dirsOff-coldOff {
			return blobTierMeta{}, ErrCorrupt
		}
	} else if coldOff != 0 || coldLen != 0 {
		return blobTierMeta{}, ErrCorrupt
	}
	m := blobTierMeta{
		ColdOff:     coldOff,
		ColdLen:     coldLen,
		BlobColumns: blobCols,
	}
	if flags&blobTierFlagSidecar != 0 {
		nameLen := r.uvarint()
		if r.bad || nameLen == 0 || nameLen > 4096 {
			return blobTierMeta{}, ErrCorrupt
		}
		nameBytes := r.bytes(nameLen)
		size := r.uvarint()
		pfx := r.bytes(16)
		if r.bad || size == 0 || len(pfx) != 16 {
			return blobTierMeta{}, ErrCorrupt
		}
		var shaPfx [16]byte
		copy(shaPfx[:], pfx)
		m.Sidecar = &BlobSidecarRef{
			Name:         string(nameBytes),
			Size:         size,
			SHA256Prefix: shaPfx,
		}
	}
	if len(r.buf) != 0 {
		return blobTierMeta{}, ErrCorrupt
	}

	return m, nil
}

// blobSoundBits stores lazy per-frame CRC32C verification bits for one
// flagBlob column, allocated on first cold read so non-blob parts allocate
// zero bytes.
type blobSoundBits struct {
	words []atomic.Uint64
}

func (p *Part) blobSoundFor(slot uint32, frameCount uint32) *blobSoundBits {
	if p == nil || p.blob == nil || int(slot) >= len(p.blob.sound) {
		return nil
	}
	if sb := p.blob.sound[slot].Load(); sb != nil {
		return sb
	}
	sb := &blobSoundBits{words: make([]atomic.Uint64, (int(frameCount)+63)/64)}
	if p.blob.sound[slot].CompareAndSwap(nil, sb) {
		return sb
	}

	return p.blob.sound[slot].Load()
}

func (sb *blobSoundBits) isSet(frame int) bool {
	if sb == nil || frame>>6 >= len(sb.words) {
		return false
	}

	return sb.words[frame>>6].Load()&(uint64(1)<<(uint(frame)&63)) != 0
}

func (sb *blobSoundBits) set(frame int) {
	if sb == nil || frame>>6 >= len(sb.words) {
		return
	}
	sb.words[frame>>6].Or(uint64(1) << (uint(frame) & 63))
}

// blobFrameBuf is a pooled scratch buffer for decompressing cold blob frames.
type blobFrameBuf struct {
	b []byte
}

var blobFrameBufPool = mem.Pool[blobFrameBuf]{Reset: func(buf *blobFrameBuf) bool {
	buf.b = buf.b[:0]

	return cap(buf.b) <= blobMaxPoolBufBytes
}}

// blobStager stages encoded cold blob frames during Writer.WriteBatch and
// Writer.copyBlock, spilling to a temporary file once buffered bytes exceed
// spillLimit so writer peak RAM stays bounded regardless of total cold bytes.
type blobStager struct {
	spillDir   string
	spillLimit int64
	wantHash   bool

	memBuf    []byte
	spillFile *os.File
	spillW    *bufio.Writer
	spillPath string
	hasher    hash.Hash
	total     uint64
	cols      uint64
	memRes    mergeReservation
}

func (st *blobStager) reset(opts Options) {
	st.cleanupSpill()
	st.memRes.release(st.memRes.bytes)
	st.memRes = mergeReservation{budget: opts.DictionaryBudget}
	st.spillDir = opts.BlobSpillDir
	st.spillLimit = blobWriterSpillBytes
	if opts.MergeBytes > 0 && opts.MergeBytes/4 < st.spillLimit {
		st.spillLimit = max(int64(1<<20), opts.MergeBytes/4)
	}
	st.wantHash = opts.BlobSidecar != nil && opts.BlobSidecarBytes > 0
	st.memBuf = st.memBuf[:0]
	st.total = 0
	st.cols = 0
	if st.wantHash {
		if st.hasher == nil {
			st.hasher = sha256.New()
		} else {
			st.hasher.Reset()
		}
	}
}

func (st *blobStager) cleanupSpill() {
	if st.spillW != nil {
		st.spillW = nil
	}
	if st.spillFile != nil {
		_ = st.spillFile.Close()
		st.spillFile = nil
	}
	if st.spillPath != "" {
		_ = os.Remove(st.spillPath)
		st.spillPath = ""
	}
}

func (st *blobStager) close() {
	st.cleanupSpill()
	st.memRes.release(st.memRes.bytes)
	if cap(st.memBuf) > blobMaxPoolBufBytes {
		st.memBuf = nil
	} else {
		st.memBuf = st.memBuf[:0]
	}
	st.total = 0
	st.cols = 0
}

func (st *blobStager) ensureSpillFile() error {
	if st.spillFile != nil {
		return nil
	}
	f, err := os.CreateTemp(st.spillDir, "lynxdb-blob-*.tmp")
	if err != nil {
		return err
	}
	st.spillFile = f
	st.spillPath = f.Name()
	st.spillW = bufio.NewWriterSize(f, blobSpillBufBytes)
	if cap(st.memBuf) > 0 {
		if _, err := st.spillW.Write(st.memBuf); err != nil {
			return err
		}
		st.memBuf = nil
		st.memRes.release(st.memRes.bytes)
	}

	return nil
}

// A long column of small frames otherwise copies the entire cold region
// at each slice growth. Use the first frame's ratio as a capacity hint,
// capped at the spill limit. A failed reservation leaves staging incremental.
func (st *blobStager) hint(raw uint64, firstRaw, firstStored int) {
	if st.total != 0 || cap(st.memBuf) > 0 || raw < 1<<20 || firstRaw == 0 {
		return
	}
	n := raw * uint64(firstStored) / uint64(firstRaw)
	n = min(n+n/32, uint64(st.spillLimit))
	if n <= uint64(firstStored) {
		return
	}
	if st.memRes.budget == nil || st.memRes.take(int64(n)) {
		st.memBuf = make([]byte, 0, n)
	}
}

func (st *blobStager) appendBytes(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	if st.wantHash {
		_, _ = st.hasher.Write(p)
	}
	if st.spillFile != nil {
		if _, err := st.spillW.Write(p); err != nil {
			return err
		}
		st.total += uint64(len(p))

		return nil
	}
	nextLen := int64(len(st.memBuf)) + int64(len(p))
	if nextLen > st.spillLimit || (st.memRes.budget != nil && nextLen > st.memRes.bytes && !st.memRes.take(nextLen-st.memRes.bytes)) {
		if err := st.ensureSpillFile(); err != nil {
			return err
		}
		if _, err := st.spillW.Write(p); err != nil {
			return err
		}
		st.total += uint64(len(p))

		return nil
	}
	st.memBuf = append(st.memBuf, p...)
	st.total += uint64(len(p))

	return nil
}

func (st *blobStager) sha256Prefix() [16]byte {
	var pfx [16]byte
	if !st.wantHash || st.hasher == nil {
		return pfx
	}
	var sum [32]byte
	st.hasher.Sum(sum[:0])
	copy(pfx[:], sum[:16])

	return pfx
}

func (st *blobStager) reader() (io.Reader, error) {
	if st.spillFile != nil {
		if err := st.spillW.Flush(); err != nil {
			return nil, err
		}
		if _, err := st.spillFile.Seek(0, io.SeekStart); err != nil {
			return nil, err
		}

		return io.NewSectionReader(st.spillFile, 0, int64(st.total)), nil
	}

	return bytesReader(st.memBuf), nil
}

type sliceReader struct {
	b []byte
	i int
}

func bytesReader(b []byte) *sliceReader { return &sliceReader{b: b} }

func (r *sliceReader) Read(p []byte) (int, error) {
	if r.i >= len(r.b) {
		return 0, io.EOF
	}
	n := copy(p, r.b[r.i:])
	r.i += n

	return n, nil
}

// copyTo streams all staged cold blob bytes to dst using a fixed 256 KiB buffer.
func (st *blobStager) copyTo(dst func([]byte)) error {
	if st.total == 0 {
		return nil
	}
	if st.spillFile == nil {
		dst(st.memBuf)

		return nil
	}
	if err := st.spillW.Flush(); err != nil {
		return err
	}
	if _, err := st.spillFile.Seek(0, io.SeekStart); err != nil {
		return err
	}
	buf := make([]byte, blobSpillBufBytes)
	var rem = int64(st.total)
	for rem > 0 {
		n, err := st.spillFile.Read(buf[:min(int64(len(buf)), rem)])
		if n > 0 {
			dst(buf[:n])
			rem -= int64(n)
		}
		if err == io.EOF {
			if rem != 0 {
				return ErrCorrupt
			}

			break
		}
		if err != nil {
			return err
		}
	}

	return nil
}

// promotesToBlob reports whether flat string/variant column c qualifies for
// physical hot/cold separation under w.opts.
func (w *Writer) promotesToBlob(c *shred.Column) bool {
	if w.dry || c.Count <= 0 || !w.opts.BlobTier && w.zdicts == nil {
		return false
	}
	if c.Kind != vec.KindString && c.Kind != vec.KindVariant {
		return false
	}
	return w.zdicts.find(c.Path, c.Kind) != nil || w.opts.BlobTier && w.blobCandidate(c.Path, c.DataEnd(), c.Count)
}

func (w *Writer) blobCandidate(path string, totalBytes uint64, count int) bool {
	if totalBytes <= 0 {
		return false
	}
	minAvg := w.opts.BlobMinAvgBytes
	if minAvg <= 0 {
		minAvg = DefaultBlobMinAvgBytes
	}
	minCol := w.opts.BlobMinColBytes
	if minCol <= 0 {
		minCol = DefaultBlobMinColBytes
	}
	if totalBytes/uint64(count) >= uint64(minAvg) || totalBytes >= uint64(minCol) {
		return true
	}
	for _, p := range w.opts.BlobPaths {
		if p == path {
			return true
		}
	}

	return false
}

// blobCodecID maps Writer's Codec setting to BlobChunkHeader.Codec.
func blobCodecID(codec Codec) uint8 {
	switch codec {
	case CodecNone:
		return blobCodecStored
	case CodecLZ4:
		return blobCodecLZ4
	default:
		return blobCodecZstd
	}
}

// blobFrameEnd is shared by the writer and the held-out compression test.
func blobFrameEnd(c *shred.Column, from int) int {
	if c.Ends64 == nil {
		return frameEnd(c.Ends[:c.Count], from)
	}
	return frameEnd(c.Ends64[:c.Count], from)
}

func frameEnd[T uint32 | uint64](ends []T, from int) int {
	var start T
	if from > 0 {
		start = ends[from-1]
	}
	end := ends[from]
	to := from + 1
	if end-start >= blobSingleRowThreshold {
		return to
	}
	for to < len(ends) && end-start < blobFrameTargetRaw {
		next := ends[to]
		if next-end >= blobSingleRowThreshold || next-start > blobFrameTargetRaw {
			break
		}
		end = next
		to++
	}
	return to
}

// encodeBlobFrame encodes values [from..to) of c into the decompressed frame
// wire format: [uvarint rowCount][uvarint len_0 .. uvarint len_{k-1}][raw bytes].
func encodeBlobFrame(dst []byte, c *shred.Column, from, to int) []byte {
	rowCount := to - from
	dst = binary.AppendUvarint(dst[:0], uint64(rowCount))
	totalVal := 0
	for i := from; i < to; i++ {
		vLen := len(c.Bytes(i))
		dst = binary.AppendUvarint(dst, uint64(vLen))
		totalVal += vLen
	}
	if cap(dst)-len(dst) < totalVal {
		grown := make([]byte, len(dst), len(dst)+totalVal)
		copy(grown, dst)
		dst = grown
	}
	for i := from; i < to; i++ {
		dst = append(dst, c.Bytes(i)...)
	}

	return dst
}

// compressBlobFrame compresses raw according to codecID into compBuf, falling
// back to raw uncompressed bytes (compLen == rawLen) if compression does not
// shrink the frame.
func compressBlobFrame(bc *blobCodec, codecID uint8, raw []byte, compBuf *[]byte) []byte {
	switch codecID {
	case blobCodecStored:
		return raw
	case blobCodecLZ4:
		bound := lz4.CompressBlockBound(len(raw))
		if cap(*compBuf) < bound {
			*compBuf = make([]byte, bound)
		}
		n, err := bc.lz.CompressBlock(raw, (*compBuf)[:cap(*compBuf)])
		if err == nil && n > 0 && n < len(raw) {
			*compBuf = (*compBuf)[:n]

			return *compBuf
		}

		return raw
	default: // blobCodecZstd
		codecs()
		*compBuf = encoders[bc.level].EncodeAll(raw, (*compBuf)[:0])
		if len(*compBuf) > 0 && len(*compBuf) < len(raw) {
			return *compBuf
		}

		return raw
	}
}

// encodeBlobColumn packs c into independently compressed cold frames, stages
// them into w.blobStage (or worker-local w.blobParBuf during parallel encode),
// and appends the compact HOT BlobChunkHeader + BlobFrameTable to w.block.
func (w *Writer) encodeBlobColumn(ent *dirEntry, c *shred.Column) {
	codecID := blobCodecID(w.values.codec)
	var slot uint16
	plan := w.zdicts.find(c.Path, c.Kind)
	if plan != nil {
		codecID = blobCodecZstdDict
		if !w.parallelCol {
			slot = w.zdicts.use(plan)
		}
	}
	tbl := &w.blobTable
	tbl.FrameFirstVal = tbl.FrameFirstVal[:0]
	tbl.FrameCompLen = tbl.FrameCompLen[:0]
	tbl.FrameRawLen = tbl.FrameRawLen[:0]
	tbl.FrameCRC = tbl.FrameCRC[:0]

	var blobOff uint64
	if !w.parallelCol {
		blobOff = w.blobStage.total
	}
	var blobLen uint64
	flushFrame := func(from, to int) {
		if w.err != nil || from >= to {
			return
		}
		w.blobRawBuf = encodeBlobFrame(w.blobRawBuf, c, from, to)
		var stored []byte
		if plan != nil {
			stored = plan.compress(w.blobRawBuf, &w.e.zbuf)
		} else {
			stored = compressBlobFrame(&w.values, codecID, w.blobRawBuf, &w.e.zbuf)
		}
		if from == 0 && !w.parallelCol {
			w.blobStage.hint(c.DataEnd(), len(w.blobRawBuf), len(stored))
		}
		crc := crc32.Checksum(stored, castagnoli)
		tbl.FrameFirstVal = append(tbl.FrameFirstVal, uint32(from))
		tbl.FrameCompLen = append(tbl.FrameCompLen, uint32(len(stored)))
		tbl.FrameRawLen = append(tbl.FrameRawLen, uint32(len(w.blobRawBuf)))
		tbl.FrameCRC = append(tbl.FrameCRC, crc)
		blobLen += uint64(len(stored))
		if w.parallelCol {
			w.blobParBuf = append(w.blobParBuf, stored...)
		} else if err := w.blobStage.appendBytes(stored); err != nil {
			w.err = err
		}
	}

	for from := 0; from < c.Count && w.err == nil; {
		to := blobFrameEnd(c, from)
		flushFrame(from, to)
		from = to
	}
	if w.err != nil {
		return
	}

	hdr := BlobChunkHeader{
		BlobOff:    blobOff,
		BlobLen:    blobLen,
		FrameCount: uint32(len(tbl.FrameFirstVal)),
		Codec:      codecID,
		ZdictID:    slot,
	}
	w.block = appendBlobChunkHeader(w.block, hdr)
	w.block = appendBlobFrameTable(w.block, tbl, &w.blobs, &w.e.tmp, &w.e.zbuf)
	ent.extFlags |= flagBlob
	ent.blobLen = blobLen
	if !w.parallelCol {
		w.blobStage.cols++
		w.hasBlobTier = true
		w.blockBlobBytes += blobLen
	}
}

// copyBlobColumn transfers a flagBlob column's cold frames from src into w
// without decompressing or recompressing them. When w.opts.PassthroughSidecar
// matches src's external sidecar, zero cold bytes are copied and the header
// keeps pointing into the immutable sidecar.
func (w *Writer) copyBlobColumn(src *Part, ref *ColumnRef, chunk []byte) ([]byte, error) {
	rest, ok := skipInlinePresence(ref, chunk)
	if !ok {
		return nil, ErrCorrupt
	}
	presLen := len(chunk) - len(rest)
	hdr, _, err := parseBlobChunkHeader(rest)
	if err != nil {
		return nil, err
	}

	if src.blob == nil {
		return nil, ErrCorrupt
	}
	if hdr.Codec == blobCodecZstdDict {
		e, err := src.blobDict(ref, hdr)
		if err != nil {
			return nil, err
		}
		plan := w.zdicts.find(src.paths[ref.PathID], ref.Kind)
		if plan == nil || plan.id != e.ID || plan.crc != e.CRC32C {
			return nil, ErrCorrupt
		}
		hdr.ZdictID = w.zdicts.use(plan)
	}
	isExt := src.blobIsExternal(hdr)
	if isExt && w.opts.PassthroughSidecar != nil && src.blob.tier.Sidecar != nil &&
		*src.blob.tier.Sidecar == *w.opts.PassthroughSidecar {
		// Zero-copy sidecar passthrough: retain external pointer verbatim.
		out := append([]byte(nil), chunk...)
		binary.LittleEndian.PutUint16(out[presLen+20:], hdr.ZdictID)
		out[presLen+23] = hdr.Flags | blobFlagExternal
		w.hasBlobTier = true
		w.passthroughSidecarUsed = true
		w.blobStage.cols++

		return out, nil
	}

	// Stream raw compressed frame bytes from src's inline [COLD REGION] or
	// external .lxblob sidecar into w.blobStage with zero recompression.
	newRelOff := w.blobStage.total
	if isExt {
		sideSrc, direct, serr := src.resolveBlobSource(context.Background())
		if serr != nil {
			return nil, serr
		}
		if hdr.BlobOff > uint64(sideSrc.Size()) || hdr.BlobLen > uint64(sideSrc.Size())-hdr.BlobOff {
			return nil, ErrCorrupt
		}
		if direct != nil {
			if err := w.blobStage.appendBytes(direct[hdr.BlobOff : hdr.BlobOff+hdr.BlobLen]); err != nil {
				return nil, err
			}
		} else {
			if err := copyRemoteRangeToStager(context.Background(), sideSrc, hdr.BlobOff, hdr.BlobLen, &w.blobStage); err != nil {
				return nil, err
			}
		}
	} else {
		if hdr.BlobOff > src.blob.tier.ColdLen || hdr.BlobLen > src.blob.tier.ColdLen-hdr.BlobOff {
			return nil, ErrCorrupt
		}
		absOff := src.blob.tier.ColdOff + hdr.BlobOff
		if src.blocks != nil {
			if absOff > src.totalSize || hdr.BlobLen > src.totalSize-absOff {
				return nil, ErrCorrupt
			}
			if err := w.blobStage.appendBytes(src.blocks[absOff : absOff+hdr.BlobLen]); err != nil {
				return nil, err
			}
		} else if src.source != nil {
			if err := copyRemoteRangeToStager(context.Background(), src.source, absOff, hdr.BlobLen, &w.blobStage); err != nil {
				return nil, err
			}
		} else {
			return nil, ErrCorrupt
		}
	}

	out := make([]byte, len(chunk))
	copy(out, chunk)
	binary.LittleEndian.PutUint64(out[presLen:presLen+8], newRelOff)
	binary.LittleEndian.PutUint16(out[presLen+20:], hdr.ZdictID)
	out[presLen+23] = hdr.Flags &^ blobFlagExternal
	w.hasBlobTier = true
	w.blobStage.cols++

	return out, nil
}

func copyRemoteRangeToStager(ctx context.Context, src PartSource, absOff, length uint64, st *blobStager) error {
	const copyChunk = 4 << 20
	var done uint64
	for done < length {
		step := min(uint64(copyChunk), length-done)
		view, err := pinColdRange(ctx, src, int64(absOff+done), int64(step))
		if err != nil {
			return err
		}
		if uint64(len(view.Data)) != step {
			view.Release()

			return ErrCorrupt
		}
		aerr := st.appendBytes(view.Data)
		view.Release()
		if aerr != nil {
			return aerr
		}
		done += step
	}

	return nil
}

// blobIsExternal reports whether a flagBlob column's frames reside in p's
// external .lxblob sidecar rather than an inline [COLD REGION].
func (p *Part) blobIsExternal(hdr BlobChunkHeader) bool {
	if hdr.Flags&blobFlagExternal != 0 {
		return true
	}

	return p.blob != nil && p.blob.tier.ColdLen == 0 && p.blob.tier.Sidecar != nil
}

// validateBlobRange checks that [hdr.BlobOff, hdr.BlobOff+hdr.BlobLen) fits
// within p's inline [COLD REGION] or external .lxblob sidecar.
func (p *Part) validateBlobRange(hdr BlobChunkHeader) (isExternal bool, baseOff uint64, err error) {
	if !p.HasBlobTier() {
		return false, 0, ErrCorrupt
	}
	tier := &p.blob.tier
	if p.blobIsExternal(hdr) {
		if tier.Sidecar == nil {
			return true, 0, ErrCorrupt
		}
		if hdr.BlobOff > tier.Sidecar.Size || hdr.BlobLen > tier.Sidecar.Size-hdr.BlobOff {
			return true, 0, ErrCorrupt
		}

		return true, 0, nil
	}
	if hdr.BlobOff > tier.ColdLen || hdr.BlobLen > tier.ColdLen-hdr.BlobOff {
		return false, 0, ErrCorrupt
	}

	return false, tier.ColdOff, nil
}

func pinColdRange(ctx context.Context, src PartSource, off, length int64) (SectionView, error) {
	if cs, ok := src.(ClassPartSource); ok {
		return cs.PinSectionClass(ctx, off, length, objstore.ClassTextBlob)
	}

	return src.PinRange(ctx, off, length)
}

func prefetchColdRanges(ctx context.Context, src PartSource, ranges []ByteRange) {
	if len(ranges) == 0 || src == nil {
		return
	}
	if cs, ok := src.(ClassPartSource); ok {
		cs.PrefetchSectionClass(ctx, ranges, objstore.ClassTextBlob)

		return
	}
	src.PrefetchRanges(ctx, ranges)
}

// pinColdFrame reads and CRC32C-verifies one compressed cold blob frame,
// tagging remote reads objstore.ClassTextBlob and retrying once via
// RangeInvalidator on corruption.
func (b *Block) pinColdFrame(
	isExternal bool,
	baseOff uint64,
	frameOff uint64,
	compLen uint32,
	wantCRC uint32,
	frameIdx int,
	sound *blobSoundBits,
) (SectionView, []byte, error) {
	absOff := baseOff + frameOff
	cl := uint64(compLen)
	if !isExternal && b.part.blocks != nil {
		if absOff > b.part.totalSize || cl > b.part.totalSize-absOff {
			return SectionView{}, nil, ErrCorrupt
		}
		sec := b.part.blocks[absOff : absOff+cl]
		if !sound.isSet(frameIdx) {
			if crc32.Checksum(sec, castagnoli) != wantCRC {
				return SectionView{}, nil, ErrCorrupt
			}
			sound.set(frameIdx)
		}

		return SectionView{}, sec, nil
	}

	var (
		src    PartSource
		direct []byte
		err    error
	)
	if isExternal {
		src, direct, err = b.part.resolveBlobSource(b.context())
		if err != nil {
			return SectionView{}, nil, err
		}
		if direct != nil {
			if absOff > uint64(len(direct)) || cl > uint64(len(direct))-absOff {
				return SectionView{}, nil, ErrCorrupt
			}
			sec := direct[absOff : absOff+cl]
			if !sound.isSet(frameIdx) {
				if crc32.Checksum(sec, castagnoli) != wantCRC {
					return SectionView{}, nil, ErrCorrupt
				}
				sound.set(frameIdx)
			}

			return SectionView{}, sec, nil
		}
	} else {
		src = b.part.source
		if src == nil {
			return SectionView{}, nil, ErrCorrupt
		}
	}

	ctx := b.context()
	for attempt := range 2 {
		view, perr := pinColdRange(ctx, src, int64(absOff), int64(cl))
		if perr != nil {
			return SectionView{}, nil, perr
		}
		if uint64(len(view.Data)) == cl {
			if sound.isSet(frameIdx) {
				return view, view.Data, nil
			}
			if crc32.Checksum(view.Data, castagnoli) == wantCRC {
				sound.set(frameIdx)

				return view, view.Data, nil
			}
		}
		view.Release()
		if attempt == 0 {
			if inv, ok := src.(RangeInvalidator); ok {
				inv.InvalidateRange(int64(absOff), int64(cl))

				continue
			}
		}

		return SectionView{}, nil, ErrCorrupt
	}

	return SectionView{}, nil, ErrCorrupt
}

// blobFrameLease holds the pooled scratch buffer and optional memory budget
// reservation returned by decompressBlobFrame as a stack value (zero allocs).
type blobFrameLease struct {
	pooled   *blobFrameBuf
	acct     mem.Account
	reserved int64
}

func (l *blobFrameLease) release() {
	if l.pooled != nil {
		blobFrameBufPool.Put(l.pooled)
		l.pooled = nil
	}
	if l.reserved > 0 {
		l.acct.ReleaseAll()
		l.reserved = 0
	}
}

// decompressBlobFrame decompresses a verified cold blob frame into a pooled
// buffer (or returns sec directly with zero copies when stored uncompressed).
// Payloads > blobBudgetThreshold (1 MiB) are charged against query Budget.
func (p *Part) decompressBlobFrame(ctx context.Context, dict *ZstdDictEntry, codecID uint8, sec []byte, rawLen uint32) (raw []byte, lease blobFrameLease, err error) {
	if rawLen == 0 || rawLen > maxSectionSize {
		return nil, blobFrameLease{}, ErrCorrupt
	}
	switch codecID {
	case blobCodecStored:
		if uint32(len(sec)) != rawLen {
			return nil, blobFrameLease{}, ErrCorrupt
		}

		return sec, blobFrameLease{}, nil
	case blobCodecZstd, blobCodecLZ4, blobCodecZstdDict:
		if uint32(len(sec)) == rawLen {
			return sec, blobFrameLease{}, nil
		}
	default:
		return nil, blobFrameLease{}, ErrCorrupt
	}

	if rawLen > blobBudgetThreshold {
		if budget := mem.BudgetFrom(ctx); budget != nil {
			lease.acct = mem.NewAccount(budget, "part.blob")
			lease.reserved = int64(rawLen)
			if err := lease.acct.ReserveNow(lease.reserved); err != nil {
				return nil, blobFrameLease{}, err
			}
		}
	}

	pooled := blobFrameBufPool.Get()
	if cap(pooled.b) < int(rawLen) {
		pooled.b = make([]byte, 0, rawLen)
	}
	var out []byte
	if codecID != blobCodecLZ4 {
		var derr error
		if dict != nil {
			d, err := p.zstdDec(ctx)
			if err != nil {
				blobFrameBufPool.Put(pooled)
				lease.release()
				return nil, blobFrameLease{}, err
			}
			out, derr = d.decode(dict.ID, sec, pooled.b[:0:rawLen])
		} else {
			codecs()
			out, derr = decoder.DecodeAll(sec, pooled.b[:0])
		}
		if derr != nil || uint32(len(out)) != rawLen {
			pooled.b = out[:0]
			blobFrameBufPool.Put(pooled)
			lease.release()

			return nil, blobFrameLease{}, ErrCorrupt
		}
	} else {
		got, derr := lz4.UncompressBlock(sec, pooled.b[:rawLen])
		if derr != nil || uint32(got) != rawLen {
			pooled.b = pooled.b[:0]
			blobFrameBufPool.Put(pooled)
			lease.release()

			return nil, blobFrameLease{}, ErrCorrupt
		}
		out = pooled.b[:got]
	}
	pooled.b = out
	lease.pooled = pooled

	return out, lease, nil
}

// extractBlobFrameValues parses the decompressed frame wire format
// [uvarint rowCount][uvarint len_0 .. len_{k-1}][concatenated values] and
// appends the values at ascending localIdxs (each in [0, wantRows)) to dst.
func extractBlobFrameValues(frameRaw []byte, wantRows int, localIdxs []uint32, dst *vec.Column, lenScratch *[]uint32) error {
	return extractBlobFrameInto(frameRaw, wantRows, localIdxs, nil, nil, dst, lenScratch)
}

// extractBlobFrameInto extracts values at ascending localIdxs directly into
// dst.Data. When rowIDs == nil (BlobTextOf), offsets are appended densely to
// dst.Offsets; when rowIDs != nil (ReadBlobRows), dst.Offsets[*at..rowIDs[j]]
// are populated in place so callers avoid an intermediate copy.
func extractBlobFrameInto(frameRaw []byte, wantRows int, localIdxs []uint32, rowIDs []uint32, at *int, dst *vec.Column, lenScratch *[]uint32) error {
	var rowCount uint64
	var rest []byte
	if len(frameRaw) > 0 && frameRaw[0] < 0x80 {
		rowCount = uint64(frameRaw[0])
		rest = frameRaw[1:]
	} else {
		var n int
		rowCount, n = readMultiByteUvarint(frameRaw)
		if n <= 0 {
			return ErrCorrupt
		}
		rest = frameRaw[n:]
	}
	if rowCount != uint64(wantRows) {
		return ErrCorrupt
	}

	// Fast path for dedicated 1-row frames (heavy prompts >= 32 KiB): zero
	// length-table slice or offset scan.
	if wantRows == 1 {
		vLen, m := readMultiByteUvarint(rest)
		if m <= 0 || vLen != uint64(len(rest)-m) {
			return ErrCorrupt
		}
		val := rest[m:]
		if rowIDs == nil {
			for range localIdxs {
				if uint64(len(dst.Data))+uint64(len(val)) > math.MaxUint32 {
					return ErrCorrupt
				}
				dst.Data = append(dst.Data, val...)
				dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))
			}
		} else {
			curAt := *at
			offsets := dst.Offsets
			for j := range localIdxs {
				r := int(rowIDs[j])
				off32 := uint32(len(dst.Data))
				for ; curAt <= r; curAt++ {
					offsets[curAt] = off32
				}
				if uint64(len(dst.Data))+uint64(len(val)) > math.MaxUint32 {
					return ErrCorrupt
				}
				dst.Data = append(dst.Data, val...)
			}
			*at = curAt
		}

		return nil
	}

	if uint64(len(rest)) < uint64(wantRows) {
		return ErrCorrupt
	}
	lens := grow(*lenScratch, wantRows)
	var sum uint64
	for i := range lens {
		var l uint64
		if len(rest) > 0 && rest[0] < 0x80 {
			l = uint64(rest[0])
			rest = rest[1:]
		} else if len(rest) >= 2 && rest[1] < 0x80 {
			l = uint64(rest[0]&0x7f) | uint64(rest[1])<<7
			rest = rest[2:]
		} else {
			var m int
			l, m = readMultiByteUvarint(rest)
			if m <= 0 {
				return ErrCorrupt
			}
			rest = rest[m:]
		}
		if l > uint64(len(rest)) {
			return ErrCorrupt
		}
		lens[i] = uint32(l)
		sum += l
	}
	*lenScratch = lens
	if sum != uint64(len(rest)) {
		return ErrCorrupt
	}

	var off uint64
	cur := 0
	if rowIDs == nil {
		for _, want := range localIdxs {
			w := int(want)
			if w < cur || w >= wantRows {
				return ErrCorrupt
			}
			for ; cur < w; cur++ {
				off += uint64(lens[cur])
			}
			vLen := uint64(lens[w])
			if uint64(len(dst.Data))+vLen > math.MaxUint32 {
				return ErrCorrupt
			}
			dst.Data = append(dst.Data, rest[off:off+vLen]...)
			dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))
		}
	} else {
		curAt := *at
		offsets := dst.Offsets
		for j, want := range localIdxs {
			w := int(want)
			if w < cur || w >= wantRows {
				return ErrCorrupt
			}
			for ; cur < w; cur++ {
				off += uint64(lens[cur])
			}
			vLen := uint64(lens[w])
			r := int(rowIDs[j])
			off32 := uint32(len(dst.Data))
			for ; curAt <= r; curAt++ {
				offsets[curAt] = off32
			}
			if uint64(len(dst.Data))+vLen > math.MaxUint32 {
				return ErrCorrupt
			}
			dst.Data = append(dst.Data, rest[off:off+vLen]...)
		}
		*at = curAt
	}

	return nil
}

// prefetchColdFrames coalesces distinct needed cold frame ranges with gaps
// <= blobCoalesceGap (or local readAhead gap) and issues one PrefetchRanges
// call tagged objstore.ClassTextBlob.
func (b *Block) prefetchColdFrames(isExternal bool, baseOff uint64, blobOff uint64, tbl *BlobFrameTable, frames []uint32) {
	if len(frames) <= 1 || b.noAhead {
		return
	}
	p := b.part
	gap := uint64(blobCoalesceGap)
	if !isExternal && p.blocks != nil {
		if p.readAhead == nil {
			return
		}
		for i := 0; i < len(frames); {
			f := int(frames[i])
			from := baseOff + blobOff + tbl.FrameOffs[f]
			to := from + uint64(tbl.FrameCompLen[f])
			for i++; i < len(frames); i++ {
				nf := int(frames[i])
				nFrom := baseOff + blobOff + tbl.FrameOffs[nf]
				if nFrom > to+gap {
					break
				}
				to = max(to, nFrom+uint64(tbl.FrameCompLen[nf]))
			}
			p.readAhead(int(from), int(to-from))
		}

		return
	}

	var src PartSource
	if isExternal {
		var direct []byte
		var err error
		src, direct, err = p.resolveBlobSource(b.context())
		if err != nil || direct != nil || src == nil {
			return
		}
	} else {
		src = p.source
		if src == nil {
			return
		}
	}

	maxSpan := uint64(p.maxReadSize())
	ranges := b.d.blobSpans[:0]
	for i := 0; i < len(frames); {
		f := int(frames[i])
		from := baseOff + blobOff + tbl.FrameOffs[f]
		to := from + uint64(tbl.FrameCompLen[f])
		for i++; i < len(frames); i++ {
			nf := int(frames[i])
			nFrom := baseOff + blobOff + tbl.FrameOffs[nf]
			nTo := max(to, nFrom+uint64(tbl.FrameCompLen[nf]))
			if nFrom > to+gap || (maxSpan > 0 && nTo-from > maxSpan) {
				break
			}
			to = nTo
		}
		ranges = append(ranges, ByteRange{Off: int64(from), Len: int64(to - from)})
	}
	b.d.blobSpans = ranges
	prefetchColdRanges(b.context(), src, ranges)
}

// BlobTextOf fills dst with the values at ascending present-row IDs ids of a
// flagBlob string or variant column, fetching and decompressing only the cold
// blob frames holding ids. dst receives len(ids) values in Data/Offsets in the
// order of ids. It returns the number of frames decoded and the column's total
// frame count.
func (b *Block) BlobTextOf(ref *ColumnRef, ids []uint32, dst *vec.Column) (read, frames int, err error) {
	if ref.bad || !ref.Blob() || (ref.Kind != vec.KindString && ref.Kind != vec.KindVariant) {
		return 0, 0, ErrCorrupt
	}
	chunk, err := b.chunk(ref)
	if err != nil {
		return 0, 0, err
	}
	d := b.d
	rest := chunk
	var valid vec.Bitmap
	if ref.flags&flagSparse != 0 {
		if rest, err = b.readColPresence(ref, rest, ref.Count, &d.valid); err != nil {
			return 0, 0, err
		}
		valid = d.valid.Valid
	}
	// Map ascending present-row IDs to present-value ordinals.
	vals := d.vals[:0]
	v, row := 0, 0
	for k, id := range ids {
		if k > 0 && id <= ids[k-1] {
			return 0, 0, ErrCorrupt
		}
		if int(id) >= b.Rows {
			return 0, 0, ErrCorrupt
		}
		if valid != nil {
			if !valid.Get(int(id)) {
				return 0, 0, ErrCorrupt
			}
			v += bitsBetween(valid, row, int(id))
			row = int(id)
			vals = append(vals, uint32(v))
		} else {
			vals = append(vals, id)
		}
	}
	d.vals = vals

	return b.blobDecodeSelected(ref, rest, vals, nil, dst)
}

// blobDecodeSelected decodes the values at ascending present-value ordinals
// vals from rest (the HOT chunk slice starting at BlobChunkHeader) directly
// into dst. When rowIDs == nil, dst receives dense Offsets for len(vals)
// entries; when rowIDs != nil (same length as vals), dst.Offsets must already
// have length b.Rows+1 and values are placed directly at rowIDs without an
// intermediate buffer copy.
func (b *Block) blobDecodeSelected(ref *ColumnRef, rest []byte, vals []uint32, rowIDs []uint32, dst *vec.Column) (read, frames int, err error) {
	hdr, afterHdr, err := parseBlobChunkHeader(rest)
	if err != nil {
		return 0, 0, err
	}
	isExternal, baseOff, err := b.part.validateBlobRange(hdr)
	if err != nil {
		return 0, 0, err
	}
	d := b.d
	tbl := &d.blobTable
	if err := parseBlobFrameTable(afterHdr, hdr.FrameCount, hdr.BlobLen, ref.Count, &d.zbuf, tbl); err != nil {
		return 0, 0, err
	}
	frames = len(tbl.FrameFirstVal)

	if rowIDs == nil {
		dst.Kind, dst.Rows, dst.Layout, dst.Valid = ref.Kind, len(vals), vec.Flat, nil
		dst.Codes8, dst.Codes16 = dst.Codes8[:0], dst.Codes16[:0]
		dst.Data, dst.Offsets = dst.Data[:0], append(dst.Offsets[:0], 0)
	} else {
		dst.Data = dst.Data[:0]
	}
	if len(vals) == 0 {
		return 0, frames, nil
	}

	// Collect distinct frames needed in ascending order.
	needFrames := d.blobFrames[:0]
	curFrame := -1
	var nextFirst uint32
	for _, vi := range vals {
		if curFrame < 0 || vi >= nextFirst {
			f := tbl.FindFrame(vi)
			if f < 0 || f >= frames {
				return 0, frames, ErrCorrupt
			}
			curFrame = f
			needFrames = append(needFrames, uint32(f))
			if f+1 < frames {
				nextFirst = tbl.FrameFirstVal[f+1]
			} else {
				nextFirst = math.MaxUint32
			}
		}
	}
	d.blobFrames = needFrames

	// Coalesce multi-frame cold reads into 1 PrefetchRanges call.
	if len(needFrames) > 1 {
		b.prefetchColdFrames(isExternal, baseOff, hdr.BlobOff, tbl, needFrames)
	}

	dict, err := b.part.blobDict(ref, hdr)
	if err != nil {
		return 0, 0, err
	}
	sound := b.part.blobSoundFor(ref.slot, hdr.FrameCount)
	ctx := b.context()
	k := 0
	at := 0
	for _, f32 := range needFrames {
		f := int(f32)
		firstVal := tbl.FrameFirstVal[f]
		wantRows := tbl.FrameValues(f, ref.Count)
		endVal := firstVal + uint32(wantRows)

		startK := k
		localIdxs := d.blobLocalIdxs[:0]
		for ; k < len(vals) && vals[k] < endVal; k++ {
			localIdxs = append(localIdxs, vals[k]-firstVal)
		}
		d.blobLocalIdxs = localIdxs

		view, sec, perr := b.pinColdFrame(isExternal, baseOff, hdr.BlobOff+tbl.FrameOffs[f], tbl.FrameCompLen[f], tbl.FrameCRC[f], f, sound)
		if perr != nil {
			return read, frames, perr
		}
		frameRaw, lease, derr := b.part.decompressBlobFrame(ctx, dict, hdr.Codec, sec, tbl.FrameRawLen[f])
		if derr != nil {
			view.Release()

			return read, frames, derr
		}
		var sliceRowIDs []uint32
		if rowIDs != nil {
			sliceRowIDs = rowIDs[startK:k]
		}
		xerr := extractBlobFrameInto(frameRaw, wantRows, localIdxs, sliceRowIDs, &at, dst, &d.blobLens)
		lease.release()
		view.Release()
		if xerr != nil {
			return read, frames, xerr
		}
		read++
	}
	if k != len(vals) {
		return read, frames, ErrCorrupt
	}
	if rowIDs != nil {
		endOff := uint32(len(dst.Data))
		offsets := dst.Offsets
		for ; at <= b.Rows; at++ {
			offsets[at] = endOff
		}
	}

	return read, frames, nil
}

// ReadBlobRows reads only the requested rows (in any order, possibly with
// duplicates or absent rows) of a flagBlob string or variant column, placing
// each row's bytes at its original row index in dst (dst.Rows == b.Rows).
// Presence, BlobChunkHeader, and BlobFrameTable are read in a single HOT pin,
// followed by 1 PinRange (or 1 coalesced PrefetchRanges) against [COLD REGION].
func (b *Block) ReadBlobRows(ref *ColumnRef, rows []uint32, dst *vec.Column) error {
	if ref.bad || !ref.Blob() || (ref.Kind != vec.KindString && ref.Kind != vec.KindVariant) {
		return ErrCorrupt
	}
	chunk, err := b.chunk(ref)
	if err != nil {
		return err
	}
	dst.Kind, dst.Rows, dst.Layout, dst.Valid = ref.Kind, b.Rows, vec.Flat, nil
	dst.Codes8, dst.Codes16 = dst.Codes8[:0], dst.Codes16[:0]
	rest := chunk
	if ref.flags&flagSparse != 0 {
		if rest, err = b.readColPresence(ref, rest, ref.Count, dst); err != nil {
			return err
		}
	}
	d := b.d
	vals := d.vals[:0]
	if len(rows) == 1 {
		row := rows[0]
		r := int(row)
		if r < b.Rows && dst.IsValid(r) {
			b.pos = append(b.pos[:0], row)
			if dst.Valid != nil {
				vals = append(vals, uint32(bitsBetween(dst.Valid, 0, r)))
			} else {
				vals = append(vals, row)
			}
		} else {
			b.pos = b.pos[:0]
		}
	} else {
		b.pos = append(b.pos[:0], rows...)
		slices.Sort(b.pos)
		b.pos = slices.Compact(b.pos)
		n, v, prevRow := 0, 0, 0
		for _, row := range b.pos {
			r := int(row)
			if r < b.Rows && dst.IsValid(r) {
				b.pos[n] = row
				n++
				if dst.Valid != nil {
					v += bitsBetween(dst.Valid, prevRow, r)
					prevRow = r
					vals = append(vals, uint32(v))
				} else {
					vals = append(vals, row)
				}
			}
		}
		b.pos = b.pos[:n]
	}
	d.vals = vals
	dst.Offsets = grow(dst.Offsets, b.Rows+1)
	if len(b.pos) == 0 {
		dst.Data = dst.Data[:0]
		clear(dst.Offsets)

		return nil
	}
	_, _, err = b.blobDecodeSelected(ref, rest, vals, b.pos, dst)

	return err
}

// decodeBlob decodes every frame of a flagBlob column into dst (either dense
// or sparse over b.Rows, or by-value over ref.Count when sparse == false &&
// rows == ref.Count).
func (b *Block) decodeBlob(ref *ColumnRef, rest []byte, sparse bool, rows int, dst *vec.Column) error {
	hdr, afterHdr, err := parseBlobChunkHeader(rest)
	if err != nil {
		return err
	}
	isExternal, baseOff, err := b.part.validateBlobRange(hdr)
	if err != nil {
		return err
	}
	d := b.d
	tbl := &d.blobTable
	if err := parseBlobFrameTable(afterHdr, hdr.FrameCount, hdr.BlobLen, ref.Count, &d.zbuf, tbl); err != nil {
		return err
	}
	frames := len(tbl.FrameFirstVal)

	// Prefetch the contiguous cold blob range once before iterating frames.
	if frames > 1 {
		allFrames := grow(d.blobFrames, frames)
		for i := range frames {
			allFrames[i] = uint32(i)
		}
		d.blobFrames = allFrames
		b.prefetchColdFrames(isExternal, baseOff, hdr.BlobOff, tbl, allFrames)
	}

	// Pre-size dst.Data when total raw size is reasonable.
	var totalRaw uint64
	for i := range frames {
		totalRaw += uint64(tbl.FrameRawLen[i])
	}
	if totalRaw <= 64<<20 && cap(dst.Data) < int(totalRaw) {
		dst.Data = make([]byte, 0, totalRaw)
	} else {
		dst.Data = dst.Data[:0]
	}
	dst.Offsets = grow(dst.Offsets, rows+1)

	dict, err := b.part.blobDict(ref, hdr)
	if err != nil {
		return err
	}
	sound := b.part.blobSoundFor(ref.slot, hdr.FrameCount)
	ctx := b.context()
	outRow := 0
	for f := range frames {
		wantRows := tbl.FrameValues(f, ref.Count)
		view, sec, perr := b.pinColdFrame(isExternal, baseOff, hdr.BlobOff+tbl.FrameOffs[f], tbl.FrameCompLen[f], tbl.FrameCRC[f], f, sound)
		if perr != nil {
			return perr
		}
		frameRaw, lease, derr := b.part.decompressBlobFrame(ctx, dict, hdr.Codec, sec, tbl.FrameRawLen[f])
		if derr != nil {
			view.Release()

			return derr
		}

		// Parse frame wire format and scatter into dst.Data / dst.Offsets.
		rc, n := readMultiByteUvarint(frameRaw)
		if n <= 0 || rc != uint64(wantRows) {
			lease.release()
			view.Release()

			return ErrCorrupt
		}
		fRest := frameRaw[n:]
		lens := grow(d.blobLens, wantRows)
		var sum uint64
		bad := false
		for i := range lens {
			l, m := readMultiByteUvarint(fRest)
			if m <= 0 || l > uint64(len(fRest)-m) {
				bad = true

				break
			}
			fRest = fRest[m:]
			lens[i] = uint32(l)
			sum += l
		}
		d.blobLens = lens
		if bad || sum != uint64(len(fRest)) || uint64(len(dst.Data))+sum > math.MaxUint32 {
			lease.release()
			view.Release()

			return ErrCorrupt
		}
		baseDataOff := uint32(len(dst.Data))
		dst.Data = append(dst.Data, fRest...)
		valOff := baseDataOff
		if !sparse {
			for _, l := range lens {
				dst.Offsets[outRow] = valOff
				valOff += l
				outRow++
			}
		} else {
			for _, l := range lens {
				for outRow < rows && !dst.Valid.Get(outRow) {
					dst.Offsets[outRow] = valOff
					outRow++
				}
				if outRow >= rows {
					lease.release()
					view.Release()

					return ErrCorrupt
				}
				dst.Offsets[outRow] = valOff
				valOff += l
				outRow++
			}
		}

		lease.release()
		view.Release()
	}
	for ; outRow <= rows; outRow++ {
		dst.Offsets[outRow] = uint32(len(dst.Data))
	}

	return nil
}

// walkBlobChunk accounts for a flagBlob column's HOT chunk sections in Usage.
func walkBlobChunk(s *sectionWalk, count int) {
	if !s.ok || len(s.src) < blobChunkHeaderSize {
		s.ok = false

		return
	}
	hdr, rest, err := parseBlobChunkHeader(s.src)
	if err != nil {
		s.ok = false

		return
	}
	s.take("blob.header", blobChunkHeaderSize, count, blobChunkHeaderSize)
	_, n, raw, ok := blobSpan(rest)
	if !ok {
		s.ok = false

		return
	}
	s.take("blob.frame_table", n, int(hdr.FrameCount), int64(raw))
}
