package parquetpage

import (
	"bufio"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"

	"github.com/klauspost/compress/zstd"
	"github.com/lynxbase/parquet-go"
	"github.com/lynxbase/parquet-go/deprecated"
	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// StreamScratch holds reusable per-worker buffers for single-pass
// StreamColumnChunk calls across all column chunks and RowGroups of a file.
// All dynamic allocations are charged to Budget via acct.
type StreamScratch struct {
	scan    ScanScratch
	dec     DecodeScratch
	payload []byte

	// Reusable single-column virtual-block accumulators.
	strData   []byte
	strOffs   []uint32
	strRows   []uint16
	dictCodes []int32
	intVals   []int64
	fltVals   []float64
	timeVals  []int64

	// Budgeted memory accounting for buffers held in this scratch.
	acct       mem.Account
	budget     *mem.Budget
	dictOwned  int64
	bufTracked int64
}

// NewStreamScratch creates a reusable StreamScratch charging retained buffers
// to budget.
func NewStreamScratch(budget *mem.Budget) *StreamScratch {
	return &StreamScratch{
		acct:   mem.NewAccount(budget, "parquetpage.stream"),
		budget: budget,
	}
}

// ResetBudget rebinds s to budget for reuse across pooled workers while keeping
// pre-allocated slice capacities (releasing any oversized buffers > 4 MiB).
func (s *StreamScratch) ResetBudget(budget *mem.Budget) {
	s.acct.ReleaseAll()
	s.dictOwned = 0
	s.bufTracked = 0
	const maxRetain = 4 << 20
	if cap(s.strData) > maxRetain {
		s.strData = nil
	}
	if cap(s.payload) > maxRetain {
		s.payload = nil
	}
	if cap(s.dec.decompBuf) > maxRetain {
		s.dec.decompBuf = nil
	}
	if cap(s.dec.rawData) > maxRetain {
		s.dec.rawData = nil
	}
	s.budget = budget
	s.acct = mem.NewAccount(budget, "parquetpage.stream")
}

// ReleaseBudget releases budget holds while keeping pooled slice capacities intact.
func (s *StreamScratch) ReleaseBudget() {
	s.dictOwned = 0
	s.bufTracked = 0
	s.acct.ReleaseAll()
}

// Close releases codec resources and memory budget holds retained by s.
func (s *StreamScratch) Close() {
	s.scan.Close()
	s.dec.Close()
	s.dictOwned = 0
	s.bufTracked = 0
	s.acct.ReleaseAll()
}

func (s *StreamScratch) trackBufs() error {
	total := s.dictOwned +
		int64(cap(s.payload)) +
		int64(cap(s.dec.decompBuf)) +
		int64(cap(s.dec.defBuf)) +
		int64(cap(s.dec.repBuf)) +
		int64(cap(s.dec.idxBuf))*4 +
		int64(cap(s.dec.rawData)) +
		int64(cap(s.dec.rawOffs))*4 +
		int64(cap(s.strData)) +
		int64(cap(s.strOffs))*4 +
		int64(cap(s.strRows))*2 +
		int64(cap(s.dictCodes))*4 +
		int64(cap(s.intVals))*8 +
		int64(cap(s.fltVals))*8 +
		int64(cap(s.timeVals))*8
	s.bufTracked = total

	return s.acct.SetNow(total)
}

// StreamVBlockFunc receives one virtual block's decoded column values (and
// optional UTC nanosecond timestamps when extractTimes is true). Slices inside
// vc and times are owned by StreamScratch and reused after the callback returns.
type StreamVBlockFunc func(vbInRG int, vc lxidx.VBlockColumn, times []int64) error

// StreamColumnChunk reads one Parquet column chunk sequentially from r
// (starting at file offset startFileOff) in a single pass, synthesizing exact
// ChunkMeta (PageDir) and optionally streaming decoded values into non-straddling
// virtual blocks of vblockRows rows via onVBlock.
//
// When onVBlock is nil (for repeated or unindexed columns), StreamColumnChunk
// synthesizes PageDir without decoding values (skipping decompression entirely
// for flat columns and Parquet v2 pages).
func StreamColumnChunk(
	r io.Reader,
	startFileOff uint64,
	colMeta *format.ColumnMetaData,
	leaf *Leaf,
	vblockRows uint32,
	colID uint32,
	extractTimes bool,
	sc *StreamScratch,
	onVBlock StreamVBlockFunc,
) (meta ChunkMeta, err error) {
	defer func() {
		if p := recover(); p != nil {
			meta = ChunkMeta{}
			err = fmt.Errorf("%w: %w", ErrCorruptPage, panicerr.New(p))
		}
	}()
	if colMeta == nil || leaf == nil || colMeta.TotalCompressedSize < 0 {
		return ChunkMeta{}, fmt.Errorf("%w: invalid column metadata or leaf", ErrCorruptPage)
	}
	if sc == nil {
		sc = NewStreamScratch(nil)
		defer sc.Close()
	}
	if onVBlock != nil && (leaf.MaxRepLevel > 0 || vblockRows == 0 || vblockRows > lxidx.MaxVBlockRows) {
		return ChunkMeta{}, fmt.Errorf("%w: streaming value decode requires flat leaf and vblockRows in [1..%d]", ErrInvalidArgs, lxidx.MaxVBlockRows)
	}

	synth := NewSynthesizer(colMeta, leaf.MaxRepLevel, nil)
	totalLen := colMeta.TotalCompressedSize
	if totalLen == 0 {
		return synth.Finish()
	}

	lr := io.LimitReader(r, totalLen)
	if sc.scan.br == nil {
		sc.scan.br = bufio.NewReaderSize(lr, 64<<10)
	} else {
		sc.scan.br.Reset(lr)
	}
	cr := countingBufReader{br: sc.scan.br}

	var (
		hdr  format.PageHeader
		dict *decodedDict
		acc  vblockColAcc
	)
	if onVBlock != nil {
		if err := acc.init(sc, leaf, vblockRows, colID, extractTimes); err != nil {
			return ChunkMeta{}, err
		}
	}
	defer func() {
		sc.dictOwned = 0
		_ = sc.trackBufs()
	}()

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

		needDecode := onVBlock != nil && (hdr.Type == format.DictionaryPage || hdr.Type == format.DataPage || hdr.Type == format.DataPageV2)
		needPayload := needDecode ||
			hdr.CRC != 0 ||
			(hdr.Type == format.DataPage && leaf.MaxRepLevel > 0) ||
			(hdr.Type == format.DataPageV2 && leaf.MaxRepLevel > 0 && hdr.DataPageHeaderV2.Valid && hdr.DataPageHeaderV2.V.RepetitionLevelsByteLength > 0)

		var payload []byte
		if needPayload {
			if int64(cap(sc.payload)) < compSize {
				if err := sc.acct.ReserveNow(compSize - int64(cap(sc.payload))); err != nil {
					return ChunkMeta{}, sc.budget.Check(err)
				}
				sc.payload = make([]byte, compSize)
			} else {
				sc.payload = sc.payload[:compSize]
			}
			if err := cr.readFull(sc.payload); err != nil {
				return ChunkMeta{}, fmt.Errorf("%w: reading page payload at %d: %w", ErrCorruptPage, fileOff, err)
			}
			payload = sc.payload
			if hdr.CRC != 0 && crc32.ChecksumIEEE(payload) != uint32(hdr.CRC) {
				return ChunkMeta{}, fmt.Errorf("%w: crc32 mismatch at offset %d", ErrCorruptPage, fileOff)
			}
		} else if compSize > 0 {
			if err := cr.discard(int(compSize)); err != nil {
				return ChunkMeta{}, fmt.Errorf("%w: skipping page payload at %d: %w", ErrCorruptPage, fileOff, err)
			}
		}

		if !needDecode {
			firstRep, rowsInPage, err := inspectPageRows(&hdr, payload, colMeta.Codec, leaf.MaxRepLevel, &sc.scan)
			if err != nil {
				return ChunkMeta{}, err
			}
			if err := synth.RecordPage(fileOff, uint32(totalPageBytes), &hdr, firstRep, rowsInPage); err != nil {
				return ChunkMeta{}, err
			}

			continue
		}

		switch hdr.Type {
		case format.DictionaryPage:
			if err := synth.RecordPage(fileOff, uint32(totalPageBytes), &hdr, 0, 0); err != nil {
				return ChunkMeta{}, err
			}
			d, err := decodeStreamDictPage(sc, leaf, colMeta.Codec, &hdr, payload)
			if err != nil {
				return ChunkMeta{}, sc.budget.Check(err)
			}
			dict = d
			sc.dictOwned = d.ownedBytes
			if err := sc.trackBufs(); err != nil {
				return ChunkMeta{}, sc.budget.Check(err)
			}

		case format.DataPage, format.DataPageV2:
			var rowsInPage uint32
			if hdr.Type == format.DataPage {
				rowsInPage = uint32(hdr.DataPageHeader.V.NumValues)
			} else {
				rowsInPage = uint32(hdr.DataPageHeaderV2.V.NumValues)
			}
			if err := synth.RecordPage(fileOff, uint32(totalPageBytes), &hdr, 0, rowsInPage); err != nil {
				return ChunkMeta{}, err
			}
			if rowsInPage == 0 {
				continue
			}
			if err := decodeStreamDataPage(sc, leaf, colMeta.Codec, &hdr, payload, dict, &acc, onVBlock); err != nil {
				return ChunkMeta{}, sc.budget.Check(err)
			}
		}
	}

	if onVBlock != nil && acc.rowInVB > 0 {
		if err := acc.flush(onVBlock); err != nil {
			return ChunkMeta{}, sc.budget.Check(err)
		}
	}

	return synth.Finish()
}

func decodeStreamDictPage(
	sc *StreamScratch,
	leaf *Leaf,
	codec format.CompressionCodec,
	hdr *format.PageHeader,
	payload []byte,
) (*decodedDict, error) {
	if !hdr.DictionaryPageHeader.Valid {
		return nil, fmt.Errorf("%w: missing dict page header", ErrCorruptPage)
	}
	if int64(cap(sc.dec.decompBuf)) < int64(hdr.UncompressedPageSize) {
		if err := sc.acct.ReserveNow(int64(hdr.UncompressedPageSize) - int64(cap(sc.dec.decompBuf))); err != nil {
			return nil, err
		}
	}
	var zdec *zstd.Decoder
	if codec == format.Zstd {
		var err error
		zdec, err = sc.dec.ensureZstd()
		if err != nil {
			return nil, err
		}
	}
	uncomp, err := decompressBytes(codec, sc.dec.decompBuf, payload, hdr.UncompressedPageSize, zdec)
	if err != nil {
		return nil, err
	}
	if codec != format.Uncompressed {
		sc.dec.decompBuf = uncomp
	}

	numValues := int(hdr.DictionaryPageHeader.V.NumValues)
	enc := hdr.DictionaryPageHeader.V.Encoding
	//nolint:staticcheck // Parquet v1 dictionary pages use legacy PLAIN_DICTIONARY encoding.
	if enc == format.PlainDictionary {
		enc = format.Plain
	}
	if enc != format.Plain {
		return nil, fmt.Errorf("%w: unsupported dictionary encoding %v", ErrCorruptPage, enc)
	}

	d := &decodedDict{}
	d.raw.n = numValues
	d.raw.fixed = int(leaf.TypeLength)
	if numValues == 0 {
		return d, nil
	}

	pe := parquet.LookupEncoding(format.Plain)
	switch leaf.Conv.Physical {
	case format.Boolean:
		need := (numValues + 7) / 8
		if err := sc.acct.ReserveNow(int64(need)); err != nil {
			return nil, err
		}
		bits, err := pe.DecodeBoolean(make([]byte, 0, need), uncomp)
		if err != nil || len(bits)*8 < numValues {
			return nil, fmt.Errorf("%w: dict boolean decode: %v", ErrCorruptPage, err)
		}
		d.raw.bits = bits
		d.ownedBytes = int64(cap(bits))
	case format.Int32:
		if err := sc.acct.ReserveNow(int64(numValues) * 4); err != nil {
			return nil, err
		}
		vals, err := pe.DecodeInt32(make([]int32, 0, numValues), uncomp)
		if err != nil || len(vals) < numValues {
			return nil, fmt.Errorf("%w: dict int32 decode: %v", ErrCorruptPage, err)
		}
		d.raw.i32 = vals[:numValues]
		d.ownedBytes = int64(cap(vals)) * 4
	case format.Int64:
		if err := sc.acct.ReserveNow(int64(numValues) * 8); err != nil {
			return nil, err
		}
		vals, err := pe.DecodeInt64(make([]int64, 0, numValues), uncomp)
		if err != nil || len(vals) < numValues {
			return nil, fmt.Errorf("%w: dict int64 decode: %v", ErrCorruptPage, err)
		}
		d.raw.i64 = vals[:numValues]
		d.ownedBytes = int64(cap(vals)) * 8
	case format.Int96:
		if err := sc.acct.ReserveNow(int64(numValues) * 12); err != nil {
			return nil, err
		}
		vals, err := pe.DecodeInt96(make([]deprecated.Int96, 0, numValues), uncomp)
		if err != nil || len(vals) < numValues {
			return nil, fmt.Errorf("%w: dict int96 decode: %v", ErrCorruptPage, err)
		}
		d.raw.i96 = vals[:numValues]
		d.ownedBytes = int64(cap(vals)) * 12
	case format.Float:
		if err := sc.acct.ReserveNow(int64(numValues) * 4); err != nil {
			return nil, err
		}
		vals, err := pe.DecodeFloat(make([]float32, 0, numValues), uncomp)
		if err != nil || len(vals) < numValues {
			return nil, fmt.Errorf("%w: dict float decode: %v", ErrCorruptPage, err)
		}
		d.raw.f32 = vals[:numValues]
		d.ownedBytes = int64(cap(vals)) * 4
	case format.Double:
		if err := sc.acct.ReserveNow(int64(numValues) * 8); err != nil {
			return nil, err
		}
		vals, err := pe.DecodeDouble(make([]float64, 0, numValues), uncomp)
		if err != nil || len(vals) < numValues {
			return nil, fmt.Errorf("%w: dict double decode: %v", ErrCorruptPage, err)
		}
		d.raw.f64 = vals[:numValues]
		d.ownedBytes = int64(cap(vals)) * 8
	case format.ByteArray:
		estData := len(uncomp)
		if err := sc.acct.ReserveNow(int64(estData) + int64(numValues+1)*4); err != nil {
			return nil, err
		}
		data, offs, err := pe.DecodeByteArray(make([]byte, 0, estData), uncomp, make([]uint32, 0, numValues+1))
		if err != nil || len(offs)-1 < numValues {
			return nil, fmt.Errorf("%w: dict byte_array decode: %v", ErrCorruptPage, err)
		}
		d.raw.data = data
		d.raw.offs = offs[:numValues+1]
		d.ownedBytes = int64(cap(data)) + int64(cap(offs))*4
	case format.FixedLenByteArray:
		fixed := int(leaf.TypeLength)
		if fixed <= 0 {
			return nil, fmt.Errorf("%w: invalid fixed_len_byte_array length %d", ErrCorruptPage, fixed)
		}
		need := numValues * fixed
		if err := sc.acct.ReserveNow(int64(need)); err != nil {
			return nil, err
		}
		data, err := pe.DecodeFixedLenByteArray(make([]byte, 0, need), uncomp, fixed)
		if err != nil || len(data) < need {
			return nil, fmt.Errorf("%w: dict fixed_len decode: %v", ErrCorruptPage, err)
		}
		d.raw.data = data[:need]
		d.raw.fixed = fixed
		d.ownedBytes = int64(cap(data))
	default:
		return nil, fmt.Errorf("%w: unsupported physical type %v", ErrCorruptPage, leaf.Conv.Physical)
	}

	return d, nil
}

type vblockColAcc struct {
	sc           *StreamScratch
	leaf         *Leaf
	kind         vec.Kind
	vblockRows   uint32
	colID        uint32
	extractTimes bool

	vbInRG    int
	rowInVB   uint32
	nullCount uint32
	hasNulls  bool
	seenValid bool
	hasTimeMM bool
	minTime   int64
	maxTime   int64
	dictMode  bool
	dictRaw   *rawPage
}

func (a *vblockColAcc) init(sc *StreamScratch, leaf *Leaf, vblockRows uint32, colID uint32, extractTimes bool) error {
	n := int(vblockRows)
	if n <= 0 || n > lxidx.MaxVBlockRows {
		return fmt.Errorf("%w: vblockRows %d out of [1..%d]", ErrInvalidArgs, vblockRows, lxidx.MaxVBlockRows)
	}
	a.sc = sc
	a.leaf = leaf
	a.kind = leaf.Kind()
	a.vblockRows = vblockRows
	a.colID = colID
	a.extractTimes = extractTimes
	a.vbInRG = 0
	a.dictMode = false
	a.dictRaw = nil

	switch a.kind {
	case vec.KindString:
		if cap(sc.strOffs) < n+1 {
			sc.strOffs = make([]uint32, 0, n+1)
		}
	case vec.KindInt:
		if cap(sc.intVals) < n {
			sc.intVals = make([]int64, 0, n)
		}
	case vec.KindFloat:
		if cap(sc.fltVals) < n {
			sc.fltVals = make([]float64, 0, n)
		}
	}
	if extractTimes && cap(sc.timeVals) < n {
		sc.timeVals = make([]int64, 0, n)
	}
	a.resetVB()

	return nil
}

func (a *vblockColAcc) ensureDictCodes() {
	n := int(a.vblockRows)
	if n <= 0 || n > lxidx.MaxVBlockRows {
		return
	}
	if cap(a.sc.dictCodes) < n {
		a.sc.dictCodes = make([]int32, 0, n)
	}
}

func (a *vblockColAcc) resetVB() {
	a.rowInVB = 0
	a.nullCount = 0
	a.hasNulls = false
	a.seenValid = false
	a.hasTimeMM = false
	a.minTime = 0
	a.maxTime = 0
	a.dictMode = false
	a.dictRaw = nil
	a.sc.strData = a.sc.strData[:0]
	a.sc.strOffs = append(a.sc.strOffs[:0], 0)
	a.sc.strRows = a.sc.strRows[:0]
	a.sc.dictCodes = a.sc.dictCodes[:0]
	a.sc.intVals = a.sc.intVals[:0]
	a.sc.fltVals = a.sc.fltVals[:0]
	a.sc.timeVals = a.sc.timeVals[:0]
}

func (a *vblockColAcc) flush(onVBlock StreamVBlockFunc) error {
	vc := lxidx.VBlockColumn{
		ColID:     a.colID,
		NullCount: a.nullCount,
	}
	if a.hasTimeMM {
		vc.HasMinMaxInt = true
		vc.MinInt = a.minTime
		vc.MaxInt = a.maxTime
	}
	switch a.kind {
	case vec.KindString:
		if a.dictMode && a.dictRaw != nil && len(a.sc.dictCodes) > 0 {
			vc.DictData = a.dictRaw.data
			vc.DictOffs = a.dictRaw.offs
			vc.DictCodes = a.sc.dictCodes
			if a.hasNulls {
				vc.StringRows = a.sc.strRows
			}
		} else if len(a.sc.strOffs) >= 2 {
			vc.StringData = a.sc.strData
			vc.StringOffs = a.sc.strOffs
			if a.hasNulls {
				vc.StringRows = a.sc.strRows
			}
		}
	case vec.KindInt:
		vc.Ints = a.sc.intVals
	case vec.KindFloat:
		vc.Floats = a.sc.fltVals
	}

	var times []int64
	if a.extractTimes && len(a.sc.timeVals) > 0 {
		times = a.sc.timeVals
	}
	if err := a.sc.trackBufs(); err != nil {
		return err
	}
	if err := onVBlock(a.vbInRG, vc, times); err != nil {
		return err
	}
	a.vbInRG++
	a.resetVB()

	return nil
}

func (a *vblockColAcc) addTimeNanos(ns int64) {
	a.sc.timeVals = append(a.sc.timeVals, ns)
	if !a.hasTimeMM {
		a.hasTimeMM = true
		a.minTime = ns
		a.maxTime = ns
	} else {
		if ns < a.minTime {
			a.minTime = ns
		}
		if ns > a.maxTime {
			a.maxTime = ns
		}
	}
	a.seenValid = true
	a.rowInVB++
}

func (a *vblockColAcc) materializeDictToStrings() {
	if !a.dictMode || a.dictRaw == nil {
		return
	}
	dData := a.dictRaw.data
	dOffs := a.dictRaw.offs
	a.sc.strData = a.sc.strData[:0]
	a.sc.strOffs = append(a.sc.strOffs[:0], 0)
	for _, code := range a.sc.dictCodes {
		a.sc.strData = append(a.sc.strData, dData[dOffs[code]:dOffs[code+1]]...)
		a.sc.strOffs = append(a.sc.strOffs, uint32(len(a.sc.strData)))
	}
	a.sc.dictCodes = a.sc.dictCodes[:0]
	a.dictMode = false
	a.dictRaw = nil
}

func (a *vblockColAcc) addNull() {
	if !a.hasNulls && a.kind == vec.KindString {
		prev := len(a.sc.strOffs) - 1
		if a.dictMode {
			prev = len(a.sc.dictCodes)
		}
		if prev > 0 {
			a.sc.strRows = a.sc.strRows[:0]
			for r := range prev {
				a.sc.strRows = append(a.sc.strRows, uint16(r))
			}
		}
	}
	a.hasNulls = true
	a.nullCount++
	a.rowInVB++
}

func (a *vblockColAcc) addStringBytes(b []byte) {
	if a.dictMode {
		a.materializeDictToStrings()
	}
	if a.hasNulls {
		a.sc.strRows = append(a.sc.strRows, uint16(a.rowInVB))
	}
	a.sc.strData = append(a.sc.strData, b...)
	a.sc.strOffs = append(a.sc.strOffs, uint32(len(a.sc.strData)))
	a.seenValid = true
	a.rowInVB++
}

func (a *vblockColAcc) addDictCode(dict *rawPage, code int32) {
	if !a.dictMode {
		if len(a.sc.strOffs) > 1 {
			a.addStringBytes(dict.data[dict.offs[code]:dict.offs[code+1]])

			return
		}
		a.dictMode = true
		a.dictRaw = dict
		a.ensureDictCodes()
	}
	if a.hasNulls {
		a.sc.strRows = append(a.sc.strRows, uint16(a.rowInVB))
	}
	a.sc.dictCodes = append(a.sc.dictCodes, code)
	a.seenValid = true
	a.rowInVB++
}

func (a *vblockColAcc) addInt(v int64) {
	a.sc.intVals = append(a.sc.intVals, v)
	if a.extractTimes {
		a.sc.timeVals = append(a.sc.timeVals, normalizeEpochNanos(v, &a.leaf.Conv))
	}
	a.seenValid = true
	a.rowInVB++
}

func (a *vblockColAcc) addFloat(v float64) {
	a.sc.fltVals = append(a.sc.fltVals, v)
	a.seenValid = true
	a.rowInVB++
}

func (a *vblockColAcc) addBool() {
	a.seenValid = true
	a.rowInVB++
}

func normalizeEpochNanos(v int64, conv *Conversion) int64 {
	if conv.Op == OpTimestamp {
		if ns, ok := ScaledNanos(v, conv.Unit); ok {
			return ns
		}
		return 0
	}
	// Heuristic for plain integer epoch columns named as a TimeField.
	var scale int64
	switch {
	case v >= 1e17 || v <= -1e17:
		return v
	case v >= 1e14 || v <= -1e14:
		scale = 1e3
	case v >= 1e11 || v <= -1e11:
		scale = 1e6
	default:
		scale = 1e9
	}
	if ns, ok := ScaledNanos(v, scale); ok {
		return ns
	}
	return 0
}

func decodeStreamDataPage(
	sc *StreamScratch,
	leaf *Leaf,
	codec format.CompressionCodec,
	hdr *format.PageHeader,
	payload []byte,
	dict *decodedDict,
	acc *vblockColAcc,
	onVBlock StreamVBlockFunc,
) error {
	var (
		numValues int
		present   int
		valEnc    format.Encoding
		defs      []byte
		valData   []byte
		err       error
	)

	switch hdr.Type {
	case format.DataPage:
		v1 := &hdr.DataPageHeader.V
		numValues = int(v1.NumValues)
		valEnc = v1.Encoding
		if int64(cap(sc.dec.decompBuf)) < int64(hdr.UncompressedPageSize) {
			if err := sc.acct.ReserveNow(int64(hdr.UncompressedPageSize) - int64(cap(sc.dec.decompBuf))); err != nil {
				return err
			}
		}
		var zdec *zstd.Decoder
		if codec == format.Zstd {
			zdec, err = sc.dec.ensureZstd()
			if err != nil {
				return err
			}
		}
		uncomp, err := decompressBytes(codec, sc.dec.decompBuf, payload, hdr.UncompressedPageSize, zdec)
		if err != nil {
			return err
		}
		if codec != format.Uncompressed {
			sc.dec.decompBuf = uncomp
		}
		rem := uncomp
		if leaf.MaxDefLevel > 0 {
			defs, rem, err = decodeLevelsV1Into(sc.dec.defBuf, v1.DefinitionLevelEncoding, leaf.MaxDefLevel, numValues, rem)
			if err != nil {
				return err
			}
			sc.dec.defBuf = defs
			present = countByteEqual(defs, uint8(leaf.MaxDefLevel))
		} else {
			present = numValues
		}
		valData = rem

	case format.DataPageV2:
		v2 := &hdr.DataPageHeaderV2.V
		numValues = int(v2.NumValues)
		valEnc = v2.Encoding
		repLen := int(v2.RepetitionLevelsByteLength)
		defLen := int(v2.DefinitionLevelsByteLength)
		levelsLen := repLen + defLen
		if levelsLen > len(payload) || levelsLen > int(hdr.UncompressedPageSize) {
			return fmt.Errorf("%w: v2 level byte lengths (%d+%d) exceed page size", ErrCorruptPage, repLen, defLen)
		}
		if defLen > 0 && leaf.MaxDefLevel > 0 {
			defs, err = decodeLevelsV2Into(sc.dec.defBuf, format.RLE, leaf.MaxDefLevel, numValues, payload[repLen:levelsLen])
			if err != nil {
				return err
			}
			sc.dec.defBuf = defs
		} else if leaf.MaxDefLevel > 0 && numValues > 0 {
			return fmt.Errorf("%w: v2 optional page missing definition levels", ErrCorruptPage)
		}
		expectedValSize := hdr.UncompressedPageSize - int32(levelsLen)
		compVals := payload[levelsLen:]
		isComp := codec != format.Uncompressed && (!v2.IsCompressed.Valid || v2.IsCompressed.V)
		if isComp {
			if int64(cap(sc.dec.decompBuf)) < int64(expectedValSize) {
				if err := sc.acct.ReserveNow(int64(expectedValSize) - int64(cap(sc.dec.decompBuf))); err != nil {
					return err
				}
			}
			var zdec *zstd.Decoder
			if codec == format.Zstd {
				zdec, err = sc.dec.ensureZstd()
				if err != nil {
					return err
				}
			}
			uncomp, err := decompressBytes(codec, sc.dec.decompBuf, compVals, expectedValSize, zdec)
			if err != nil {
				return err
			}
			sc.dec.decompBuf = uncomp
			valData = uncomp
		} else {
			if len(compVals) != int(expectedValSize) {
				return fmt.Errorf("%w: v2 uncompressed value length %d != header %d", ErrCorruptPage, len(compVals), expectedValSize)
			}
			valData = compVals
		}
		present = numValues - int(v2.NumNulls)
	}

	if numValues == 0 {
		return nil
	}

	// Null logical type leaf: count nulls only.
	if leaf.Conv.Op == OpNull {
		for range numValues {
			acc.addNull()
			if acc.rowInVB == acc.vblockRows {
				if err := acc.flush(onVBlock); err != nil {
					return err
				}
			}
		}

		return nil
	}

	//nolint:staticcheck // Parquet v1 data pages use legacy PLAIN_DICTIONARY encoding.
	isDict := valEnc == format.PlainDictionary || valEnc == format.RLEDictionary
	maxDef := uint8(leaf.MaxDefLevel)

	// Fast path 1: PLAIN ByteArray OpString -> scan directly from valData without intermediate copies.
	if valEnc == format.Plain && leaf.Conv.Physical == format.ByteArray && leaf.Conv.Op == OpString {
		return streamPlainByteArrayStrings(valData, defs, maxDef, numValues, present, acc, onVBlock)
	}

	// Fast path 2: Dictionary-encoded ByteArray OpString -> read directly from dict.raw.
	if isDict && leaf.Conv.Physical == format.ByteArray && leaf.Conv.Op == OpString {
		if dict == nil {
			return fmt.Errorf("%w: dictionary-encoded page without dictionary for leaf %d", ErrCorruptPage, leaf.ColIdx)
		}
		var idx []int32
		if present > 0 {
			idx, err = decodeDictIndices(&sc.dec, valData, present, dict.raw.n)
			if err != nil {
				return err
			}
		}

		return streamDictByteArrayStrings(&dict.raw, idx, defs, maxDef, numValues, acc, onVBlock)
	}

	// Fast path 3: PLAIN Int64 / Timestamp -> direct little-endian reads.
	if valEnc == format.Plain && leaf.Conv.Physical == format.Int64 && (leaf.Conv.Op == OpInt64 || leaf.Conv.Op == OpTimestamp) {
		return streamPlainInt64(valData, defs, maxDef, numValues, present, &leaf.Conv, acc, onVBlock)
	}

	// Fast path 4: PLAIN Float64 -> direct little-endian reads.
	if valEnc == format.Plain && leaf.Conv.Physical == format.Double && leaf.Conv.Op == OpFloat64 {
		return streamPlainFloat64(valData, defs, maxDef, numValues, present, acc, onVBlock)
	}

	// General path: decode dictionary indices or physical values into rawPage, then convert.
	var (
		srcRaw *rawPage
		idx    []int32
	)
	if isDict {
		if dict == nil {
			return fmt.Errorf("%w: dictionary-encoded page without dictionary for leaf %d", ErrCorruptPage, leaf.ColIdx)
		}
		if present > 0 {
			idx, err = decodeDictIndices(&sc.dec, valData, present, dict.raw.n)
			if err != nil {
				return err
			}
		}
		srcRaw = &dict.raw
	} else if present > 0 {
		var pageRaw rawPage
		if err := decodePhysicalValues(&sc.dec, leaf, valEnc, valData, present, &pageRaw, &sc.acct); err != nil {
			return err
		}
		srcRaw = &pageRaw
	}

	return streamRawValues(sc, leaf, defs, maxDef, numValues, srcRaw, idx, acc, onVBlock)
}

func streamPlainByteArrayStrings(
	valData []byte,
	defs []byte,
	maxDef uint8,
	numValues, present int,
	acc *vblockColAcc,
	onVBlock StreamVBlockFunc,
) error {
	off := 0
	vIdx := 0
	for i := range numValues {
		if defs != nil && defs[i] != maxDef {
			acc.addNull()
		} else {
			if vIdx >= present || off+4 > len(valData) {
				return fmt.Errorf("%w: truncated plain byte_array at %d", ErrCorruptPage, vIdx)
			}
			n := int(binary.LittleEndian.Uint32(valData[off:]))
			off += 4
			if n < 0 || off+n > len(valData) {
				return fmt.Errorf("%w: truncated plain byte_array body (%d bytes) at %d", ErrCorruptPage, n, vIdx)
			}
			acc.addStringBytes(valData[off : off+n])
			off += n
			vIdx++
		}
		if acc.rowInVB == acc.vblockRows {
			if err := acc.flush(onVBlock); err != nil {
				return err
			}
		}
	}

	return nil
}

func streamDictByteArrayStrings(
	dict *rawPage,
	idx []int32,
	defs []byte,
	maxDef uint8,
	numValues int,
	acc *vblockColAcc,
	onVBlock StreamVBlockFunc,
) error {
	if defs == nil && !acc.hasNulls && len(acc.sc.strOffs) <= 1 {
		pos := 0
		for pos < numValues {
			if !acc.dictMode {
				acc.dictMode = true
				acc.dictRaw = dict
				acc.ensureDictCodes()
			}
			space := int(acc.vblockRows - acc.rowInVB)
			take := min(numValues-pos, space)
			acc.sc.dictCodes = append(acc.sc.dictCodes, idx[pos:pos+take]...)
			acc.rowInVB += uint32(take)
			acc.seenValid = true
			pos += take
			if acc.rowInVB == acc.vblockRows {
				if err := acc.flush(onVBlock); err != nil {
					return err
				}
			}
		}

		return nil
	}

	vIdx := 0
	for i := range numValues {
		if defs != nil && defs[i] != maxDef {
			acc.addNull()
		} else {
			code := idx[vIdx]
			vIdx++
			acc.addDictCode(dict, code)
		}
		if acc.rowInVB == acc.vblockRows {
			if err := acc.flush(onVBlock); err != nil {
				return err
			}
		}
	}

	return nil
}

func streamPlainInt64(
	valData []byte,
	defs []byte,
	maxDef uint8,
	numValues, present int,
	conv *Conversion,
	acc *vblockColAcc,
	onVBlock StreamVBlockFunc,
) error {
	if len(valData) < present*8 {
		return fmt.Errorf("%w: truncated plain int64 page (%d < %d)", ErrCorruptPage, len(valData), present*8)
	}
	vIdx := 0
	isTS := conv.Op == OpTimestamp
	unit := conv.Unit
	for i := range numValues {
		if defs != nil && defs[i] != maxDef {
			acc.addNull()
		} else {
			raw := int64(binary.LittleEndian.Uint64(valData[vIdx*8:]))
			vIdx++
			if isTS {
				if acc.extractTimes {
					if ns, ok := ScaledNanos(raw, unit); ok {
						acc.addTimeNanos(ns)
					} else {
						acc.rowInVB++
					}
				} else {
					perSec := int64(1e9) / unit
					secs, steps := FloorDiv(raw, perSec)
					acc.sc.dec.textBuf = appendTSWithBudget(acc.sc.dec.textBuf[:0], secs, steps*unit)
					acc.addStringBytes(acc.sc.dec.textBuf)
				}
			} else {
				acc.addInt(raw)
			}
		}
		if acc.rowInVB == acc.vblockRows {
			if err := acc.flush(onVBlock); err != nil {
				return err
			}
		}
	}

	return nil
}

func streamPlainFloat64(
	valData []byte,
	defs []byte,
	maxDef uint8,
	numValues, present int,
	acc *vblockColAcc,
	onVBlock StreamVBlockFunc,
) error {
	if len(valData) < present*8 {
		return fmt.Errorf("%w: truncated plain double page (%d < %d)", ErrCorruptPage, len(valData), present*8)
	}
	vIdx := 0
	for i := range numValues {
		if defs != nil && defs[i] != maxDef {
			acc.addNull()
		} else {
			acc.addFloat(math.Float64frombits(binary.LittleEndian.Uint64(valData[vIdx*8:])))
			vIdx++
		}
		if acc.rowInVB == acc.vblockRows {
			if err := acc.flush(onVBlock); err != nil {
				return err
			}
		}
	}

	return nil
}

func streamRawValues(
	sc *StreamScratch,
	leaf *Leaf,
	defs []byte,
	maxDef uint8,
	numValues int,
	src *rawPage,
	idx []int32,
	acc *vblockColAcc,
	onVBlock StreamVBlockFunc,
) error {
	conv := &leaf.Conv
	vIdx := 0
	for i := range numValues {
		if defs != nil && defs[i] != maxDef {
			acc.addNull()
		} else {
			elemIdx := vIdx
			if idx != nil {
				elemIdx = int(idx[vIdx])
			}
			vIdx++
			if err := emitStreamConvertedValue(&sc.dec, conv, src, elemIdx, acc); err != nil {
				return err
			}
		}
		if acc.rowInVB == acc.vblockRows {
			if err := acc.flush(onVBlock); err != nil {
				return err
			}
		}
	}

	return nil
}

func emitStreamConvertedValue(
	sc *DecodeScratch,
	conv *Conversion,
	src *rawPage,
	elemIdx int,
	acc *vblockColAcc,
) error {
	switch conv.Op {
	case OpInt32:
		acc.addInt(int64(src.i32[elemIdx]))
	case OpUint32:
		acc.addInt(int64(uint32(src.i32[elemIdx])))
	case OpInt64:
		acc.addInt(src.i64[elemIdx])
	case OpUint64:
		u := uint64(src.i64[elemIdx])
		if u <= math.MaxInt64 {
			acc.addInt(int64(u))
		} else {
			acc.rowInVB++
		}
	case OpFloat32:
		acc.addFloat(float64(src.f32[elemIdx]))
	case OpFloat64:
		acc.addFloat(src.f64[elemIdx])
	case OpFloat16:
		b := src.bytesAt(elemIdx)
		acc.addFloat(HalfFloat(binary.LittleEndian.Uint16(b)))
	case OpBool:
		acc.addBool()
	case OpString:
		acc.addStringBytes(src.bytesAt(elemIdx))
	case OpUTF8:
		sc.textBuf = AppendValidUTF8(sc.textBuf[:0], src.bytesAt(elemIdx))
		acc.addStringBytes(sc.textBuf)
	case OpHex:
		raw := src.bytesAt(elemIdx)
		need := hex.EncodedLen(len(raw))
		if cap(sc.textBuf) < need {
			sc.textBuf = make([]byte, need)
		} else {
			sc.textBuf = sc.textBuf[:need]
		}
		hex.Encode(sc.textBuf, raw)
		acc.addStringBytes(sc.textBuf)
	case OpUUID:
		sc.textBuf = AppendUUID(sc.textBuf[:0], src.bytesAt(elemIdx))
		acc.addStringBytes(sc.textBuf)
	case OpTimestamp:
		raw := src.i64[elemIdx]
		if acc.extractTimes {
			if ns, ok := ScaledNanos(raw, conv.Unit); ok {
				acc.addTimeNanos(ns)
			} else {
				acc.rowInVB++
			}
		} else {
			perSec := int64(1e9) / conv.Unit
			secs, steps := FloorDiv(raw, perSec)
			sc.textBuf = appendTSWithBudget(sc.textBuf[:0], secs, steps*conv.Unit)
			acc.addStringBytes(sc.textBuf)
		}
	case OpInt96:
		raw := src.i96[elemIdx]
		if acc.extractTimes {
			if ns, ok := Int96Nanos(raw); ok {
				acc.addTimeNanos(ns)
			} else {
				acc.rowInVB++
			}
		} else {
			secs, frac := Int96Seconds(raw)
			sc.textBuf = appendTSWithBudget(sc.textBuf[:0], secs, frac)
			acc.addStringBytes(sc.textBuf)
		}
	case OpDate:
		raw := src.i32[elemIdx]
		if acc.extractTimes {
			if ns, ok := ScaledNanos(int64(raw), 86400e9); ok {
				acc.sc.timeVals = append(acc.sc.timeVals, ns)
			}
		}
		sc.textBuf = appendTSWithBudget(sc.textBuf[:0], int64(raw)*86400, 0)
		acc.addStringBytes(sc.textBuf)
	case OpTime:
		var raw int64
		if conv.Physical == format.Int32 {
			raw = int64(src.i32[elemIdx])
		} else {
			raw = src.i64[elemIdx]
		}
		nanos, _ := ScaledNanos(raw, conv.Unit)
		sc.textBuf = AppendTimeOfDay(sc.textBuf[:0], nanos)
		acc.addStringBytes(sc.textBuf)
	case OpDecimal:
		switch conv.Physical {
		case format.Int32, format.Int64:
			var small int64
			if conv.Physical == format.Int32 {
				small = int64(src.i32[elemIdx])
			} else {
				small = src.i64[elemIdx]
			}
			switch conv.Out {
			case OutNumber:
				acc.addInt(small)
			case OutFloat:
				acc.addFloat(float64(small) / math.Pow10(int(conv.Scale)))
			default:
				sc.bigInt.SetInt64(small)
				sc.textBuf = AppendScaledDecimal(sc.textBuf[:0], &sc.bigInt, int(conv.Scale))
				acc.addStringBytes(sc.textBuf)
			}
		default:
			b := src.bytesAt(elemIdx)
			if len(b) > MaxDecimalBytes {
				return fmt.Errorf("%w: decimal of %d bytes", ErrCorruptPage, len(b))
			}
			small, fits := TwosComplement(b, &sc.bigInt)
			switch conv.Out {
			case OutNumber:
				if fits {
					acc.addInt(small)
				} else {
					acc.rowInVB++
				}
			case OutFloat:
				if fits {
					acc.addFloat(float64(small) / math.Pow10(int(conv.Scale)))
				} else {
					f, _ := sc.bigInt.Float64()
					acc.addFloat(f / math.Pow10(int(conv.Scale)))
				}
			default:
				if fits {
					sc.bigInt.SetInt64(small)
				}
				sc.textBuf = AppendScaledDecimal(sc.textBuf[:0], &sc.bigInt, int(conv.Scale))
				acc.addStringBytes(sc.textBuf)
			}
		}
	default:
		acc.rowInVB++
	}

	return nil
}
