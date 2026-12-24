package lxidx

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Index is an opened immutable .lxidx sidecar backed by a local mmap
// DirectPartSource or a remote S3+NVMe PartSource.
//
// An opened Index is safe for concurrent calls to PruneBlocks, WordDir,
// WordLists, ResolvePages, and metadata accessors with zero locks on hot paths.
type Index struct {
	src       part.PartSource
	direct    []byte // non-nil when src implements part.DirectPartSource
	totalSize int64
	hot       *Hotcache
	sourceID  SourceBinding
	budget    *mem.Budget
	acct      mem.Account
}

// Open loads an immutable .lxidx sidecar from src in a single suffix GET when
// hotcache_len + 32 <= speculative tail window (default 512 KiB, or exact
// hintHotcacheLen + 32 when provided). On mismatch against expected, Open
// returns ErrSourceMismatch. All decoded metadata is charged to budget (falling
// back to mem.BudgetFrom(ctx)).
func Open(ctx context.Context, src part.PartSource, expected SourceBinding, hintHotcacheLen int64, budget *mem.Budget) (*Index, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if src == nil {
		return nil, ErrSidecarInvalid
	}
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}

	if ds, ok := src.(part.DirectPartSource); ok {
		return openDirect(ds, expected, budget)
	}

	return openRemote(ctx, src, expected, hintHotcacheLen, budget)
}

func openDirect(ds part.DirectPartSource, expected SourceBinding, budget *mem.Budget) (*Index, error) {
	data := ds.DirectData()
	totalSize := int64(len(data))
	if totalSize < HeaderSize+TrailerSize {
		return nil, ErrSidecarInvalid
	}
	hdr, err := ParseHeader(data[:HeaderSize])
	if err != nil {
		return nil, err
	}
	tr, err := ParseTrailer(data[totalSize-TrailerSize:])
	if err != nil {
		return nil, err
	}
	if err := validateTrailerBounds(tr, totalSize); err != nil {
		return nil, err
	}
	if hdr.HotcacheOff != tr.HotcacheOff {
		return nil, ErrSidecarInvalid
	}
	hotSlice := data[tr.HotcacheOff : tr.HotcacheOff+tr.HotcacheLen]
	if crc32.Checksum(hotSlice, castagnoli) != tr.HotcacheCRC32 {
		return nil, ErrSidecarInvalid
	}

	acct := mem.NewAccount(budget, "lxidx.open")
	hot, err := decodeHotcache(hotSlice, tr, &acct)
	if err != nil {
		acct.ReleaseAll()

		return nil, err
	}
	if err := crossCheckHeader(hdr, hot); err != nil {
		acct.ReleaseAll()

		return nil, err
	}
	if err := expected.Matches(hot.Source); err != nil {
		acct.ReleaseAll()

		return nil, err
	}

	return &Index{
		src:       ds,
		direct:    data,
		totalSize: totalSize,
		hot:       hot,
		sourceID:  hot.Source,
		budget:    budget,
		acct:      acct,
	}, nil
}

func openRemote(ctx context.Context, src part.PartSource, expected SourceBinding, hintHotcacheLen int64, budget *mem.Budget) (*Index, error) {
	specBytes := int64(DefaultSpeculativeTailBytes)
	if hintHotcacheLen > 0 {
		if hintHotcacheLen > MaxHotcacheBytes {
			return nil, ErrSidecarInvalid
		}
		specBytes = hintHotcacheLen + TrailerSize
	}

	retried := false
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		view, off, totalSize, err := src.PinTail(ctx, part.TailHint{SpeculativeBytes: specBytes})
		if err != nil {
			return nil, err
		}
		viewLen := int64(len(view.Data))
		if off < 0 || totalSize < HeaderSize+TrailerSize || off+viewLen != totalSize || viewLen < TrailerSize {
			view.Release()
			if !retried && off >= 0 && viewLen > 0 {
				if inv, ok := src.(part.RangeInvalidator); ok {
					retried = true
					inv.InvalidateRange(off, viewLen)

					continue
				}
			}

			return nil, ErrSidecarInvalid
		}

		tr, err := ParseTrailer(view.Data[viewLen-TrailerSize:])
		if err != nil || validateTrailerBounds(tr, totalSize) != nil {
			view.Release()
			if !retried {
				if inv, ok := src.(part.RangeInvalidator); ok {
					retried = true
					inv.InvalidateRange(off, viewLen)

					continue
				}
			}

			return nil, ErrSidecarInvalid
		}

		hotOff := int64(tr.HotcacheOff)
		hotLen := int64(tr.HotcacheLen)
		acct := mem.NewAccount(budget, "lxidx.open")

		var hotBuf []byte
		var hdr *Header

		if hotOff >= off {
			// Single-GET open: the entire HOTCACHE sits inside view.Data.
			if off == 0 {
				h, herr := ParseHeader(view.Data[:HeaderSize])
				if herr != nil {
					view.Release()
					acct.ReleaseAll()
					if !retried {
						if inv, ok := src.(part.RangeInvalidator); ok {
							retried = true
							inv.InvalidateRange(0, viewLen)

							continue
						}
					}

					return nil, herr
				}
				hdr = &h
			}
			rel := hotOff - off
			hotSlice := view.Data[rel : rel+hotLen]
			if crc32.Checksum(hotSlice, castagnoli) != tr.HotcacheCRC32 {
				view.Release()
				acct.ReleaseAll()
				if !retried {
					if inv, ok := src.(part.RangeInvalidator); ok {
						retried = true
						inv.InvalidateRange(off, viewLen)

						continue
					}
				}

				return nil, ErrSidecarInvalid
			}
			hotBuf = hotSlice
		} else {
			// Speculative window was shorter than hotcache_len + 32: fetch ONLY
			// the missing leading bytes [hotOff, off) in exactly one follow-up GET.
			missingLen := off - hotOff
			if err := acct.ReserveNow(hotLen); err != nil {
				view.Release()
				acct.ReleaseAll()

				return nil, err
			}
			leadView, lerr := src.PinRange(ctx, hotOff, missingLen)
			if lerr != nil {
				view.Release()
				acct.ReleaseAll()

				return nil, lerr
			}
			if int64(len(leadView.Data)) != missingLen {
				leadView.Release()
				view.Release()
				acct.ReleaseAll()

				return nil, ErrSidecarInvalid
			}
			combined := make([]byte, hotLen)
			copy(combined, leadView.Data)
			copy(combined[missingLen:], view.Data[:viewLen-TrailerSize])
			leadView.Release()
			view.Release()

			if crc32.Checksum(combined, castagnoli) != tr.HotcacheCRC32 {
				acct.ReleaseAll()
				if !retried {
					if inv, ok := src.(part.RangeInvalidator); ok {
						retried = true
						inv.InvalidateRange(hotOff, hotLen+TrailerSize)
						specBytes = hotLen + TrailerSize

						continue
					}
				}

				return nil, ErrSidecarInvalid
			}
			hotBuf = combined
			view = part.SectionView{} // already released
		}

		hot, derr := decodeHotcache(hotBuf, tr, &acct)
		view.Release()
		if derr != nil {
			acct.ReleaseAll()

			return nil, derr
		}
		if hdr != nil {
			if err := crossCheckHeader(*hdr, hot); err != nil {
				acct.ReleaseAll()

				return nil, err
			}
		}
		if err := expected.Matches(hot.Source); err != nil {
			acct.ReleaseAll()

			return nil, err
		}

		return &Index{
			src:       src,
			totalSize: totalSize,
			hot:       hot,
			sourceID:  hot.Source,
			budget:    budget,
			acct:      acct,
		}, nil
	}
}

func validateTrailerBounds(tr Trailer, totalSize int64) error {
	if tr.HotcacheLen == 0 || tr.HotcacheLen > MaxHotcacheBytes {
		return ErrSidecarInvalid
	}
	if tr.HotcacheOff < HeaderSize || tr.HotcacheOff > uint64(totalSize-TrailerSize) {
		return ErrSidecarInvalid
	}
	if tr.HotcacheOff+tr.HotcacheLen != uint64(totalSize-TrailerSize) {
		return ErrSidecarInvalid
	}
	if tr.Region2Off < HeaderSize || tr.Region2Off > tr.HotcacheOff {
		return ErrSidecarInvalid
	}

	return nil
}

func crossCheckHeader(hdr Header, hot *Hotcache) error {
	if hdr.Flags != hot.Flags ||
		hdr.SourceSize != uint64(hot.Source.Size) ||
		hdr.SourceURIHash != hot.Source.URIHash() ||
		hdr.SourceETagHash != hot.Source.ETagHash() ||
		hdr.SourceRows != hot.SourceRows ||
		hdr.NumRowGroups != hot.NumRowGroups ||
		hdr.NumVBlocks != uint32(len(hot.VBlocks)) ||
		hdr.HotcacheOff != hot.HotcacheOff {
		return ErrSidecarInvalid
	}

	return nil
}

func decodeHotcache(buf []byte, tr Trailer, acct *mem.Account) (*Hotcache, error) {
	if len(buf) < hotTableHeaderSize {
		return nil, ErrSidecarInvalid
	}
	secCount := int(binary.LittleEndian.Uint16(buf[0:]))
	rsvd := binary.LittleEndian.Uint16(buf[2:])
	if rsvd != 0 || secCount == 0 || secCount > 32 {
		return nil, ErrSidecarInvalid
	}
	tableEnd := hotTableHeaderSize + secCount*hotSecDescSize
	if tableEnd > len(buf) {
		return nil, ErrSidecarInvalid
	}

	type rawSec struct {
		flags     uint16
		off       uint32
		storedLen uint32
		rawLen    uint32
		present   bool
	}
	var secs [16]rawSec
	for i := range secCount {
		at := hotTableHeaderSize + i*hotSecDescSize
		id := binary.LittleEndian.Uint16(buf[at:])
		flags := binary.LittleEndian.Uint16(buf[at+2:])
		off := binary.LittleEndian.Uint32(buf[at+4:])
		storedLen := binary.LittleEndian.Uint32(buf[at+8:])
		rawLen := binary.LittleEndian.Uint32(buf[at+12:])
		if flags&^hotSecKnown != 0 {
			return nil, ErrSidecarInvalid
		}
		if uint64(off) < uint64(tableEnd) || uint64(off) > uint64(len(buf)) || uint64(storedLen) > uint64(len(buf))-uint64(off) {
			return nil, ErrSidecarInvalid
		}
		if rawLen > MaxHotcacheSection {
			return nil, ErrSidecarInvalid
		}
		if int(id) >= len(secs) || secs[id].present {
			return nil, ErrSidecarInvalid
		}
		secs[id] = rawSec{
			flags:     flags,
			off:       off,
			storedLen: storedLen,
			rawLen:    rawLen,
			present:   true,
		}
	}

	if !secs[hotSecSourceDesc].present {
		return nil, ErrSidecarInvalid
	}

	_, dec := zstdCodecs()
	loadSec := func(id uint16, detach bool) ([]byte, error) {
		s := &secs[id]
		if !s.present {
			return nil, nil
		}
		stored := buf[s.off : s.off+s.storedLen]
		if s.flags&hotSecFlagZstd != 0 {
			if err := acct.ReserveNow(int64(s.rawLen)); err != nil {
				return nil, err
			}
			out, err := dec.DecodeAll(stored, make([]byte, 0, s.rawLen))
			if err != nil || uint32(len(out)) != s.rawLen {
				return nil, ErrSidecarInvalid
			}

			return out, nil
		}
		if uint32(len(stored)) != s.rawLen {
			return nil, ErrSidecarInvalid
		}
		if detach {
			if err := acct.ReserveNow(int64(len(stored))); err != nil {
				return nil, err
			}

			return bytes.Clone(stored), nil
		}

		return stored, nil
	}

	hot := &Hotcache{}

	// Section 1: Source Descriptor.
	s1, err := loadSec(hotSecSourceDesc, false)
	if err != nil {
		return nil, err
	}
	r1 := binReader{buf: s1}
	uri := r1.str()
	srcSize := r1.u64()
	etag := r1.str()
	schemaHash := r1.u64()
	srcRows := r1.u64()
	numRG := r1.u32()
	numVB := r1.u32()
	vbRows := r1.u32()
	flags := r1.u32()
	region1Off := r1.u64()
	region2Off := r1.u64()
	region3Off := r1.u64()
	hotOff := r1.u64()
	pqOff := r1.u64()
	pqLen := r1.u32()
	iceSchemaID := r1.svarint()
	if r1.bad || len(r1.buf) != 0 || srcSize > math.MaxInt64 || iceSchemaID < math.MinInt32 || iceSchemaID > math.MaxInt32 {
		return nil, ErrSidecarInvalid
	}
	if hotOff != tr.HotcacheOff || region2Off != tr.Region2Off {
		return nil, ErrSidecarInvalid
	}
	if region1Off < HeaderSize || region1Off > region2Off || region2Off > region3Off || region3Off > hotOff {
		return nil, ErrSidecarInvalid
	}
	hot.Source = SourceBinding{
		URI:        uri,
		Size:       int64(srcSize),
		ETag:       etag,
		SchemaHash: schemaHash,
	}
	hot.SourceRows = srcRows
	hot.NumRowGroups = numRG
	hot.VBlockRows = vbRows
	hot.Flags = flags
	hot.Region1Off = region1Off
	hot.Region2Off = region2Off
	hot.Region3Off = region3Off
	hot.HotcacheOff = hotOff
	hot.ParquetFooterOff = pqOff
	hot.ParquetFooterLen = pqLen
	hot.IcebergSchemaID = int32(iceSchemaID)

	// Section 2: Path & Column Table.
	if secs[hotSecColumns].present {
		s2, err := loadSec(hotSecColumns, false)
		if err != nil {
			return nil, err
		}
		r2 := binReader{buf: s2}
		nCols := r2.uvarint()
		if r2.bad || nCols > uint64(len(s2)) {
			return nil, ErrSidecarInvalid
		}
		if err := acct.ReserveNow(int64(nCols) * 64); err != nil {
			return nil, err
		}
		hot.Columns = make([]ColumnDesc, nCols)
		hot.pathToCol = make(map[string]uint32, nCols)
		for i := range nCols {
			path := r2.str()
			kind := vec.Kind(r2.u8())
			cflags := r2.u8()
			leaf := r2.uvarint()
			fieldID := r2.svarint()
			var parentPath, subKey string
			if cflags&2 != 0 {
				parentPath = r2.str()
				subKey = r2.str()
			}
			if r2.bad || leaf > math.MaxUint32 || fieldID < math.MinInt32 || fieldID > math.MaxInt32 {
				return nil, ErrSidecarInvalid
			}
			hot.Columns[i] = ColumnDesc{
				Path:           path,
				Kind:           kind,
				LeafColIdx:     uint32(leaf),
				IcebergFieldID: int32(fieldID),
				NoWords:        cflags&1 != 0,
				ParentPath:     parentPath,
				SubKey:         subKey,
			}
			if path != "" {
				hot.pathToCol[path] = uint32(i)
			}
		}
		if r2.bad || len(r2.buf) != 0 {
			return nil, ErrSidecarInvalid
		}
	}

	// Section 3: Virtual Block Index (fixed 48B/vblock).
	if secs[hotSecVBlocks].present {
		s3, err := loadSec(hotSecVBlocks, false)
		if err != nil {
			return nil, err
		}
		if len(s3) != int(numVB)*VBlockEntrySize {
			return nil, ErrSidecarInvalid
		}
		if err := acct.ReserveNow(int64(numVB) * VBlockEntrySize); err != nil {
			return nil, err
		}
		hot.VBlocks = make([]VBlockEntry, numVB)
		for i := range numVB {
			vb := decodeVBlockEntry(s3[int(i)*VBlockEntrySize:])
			if vb.Rows == 0 || vb.Rows > MaxVBlockRows {
				return nil, ErrSidecarInvalid
			}
			hot.VBlocks[i] = vb
		}
	} else if numVB != 0 {
		return nil, ErrSidecarInvalid
	}

	// Section 4: Filter, Group & WordDirGroup Directory.
	if secs[hotSecFilters].present {
		s4, err := loadSec(hotSecFilters, false)
		if err != nil {
			return nil, err
		}
		r4 := binReader{buf: s4}
		nFilters := r4.uvarint()
		if r4.bad || nFilters > math.MaxUint32/part.FilterEntrySize {
			return nil, ErrSidecarInvalid
		}
		fBytes := r4.bytes(nFilters * part.FilterEntrySize)
		nGroups := r4.uvarint()
		if r4.bad || nGroups > math.MaxUint16 {
			return nil, ErrSidecarInvalid
		}
		if err := acct.ReserveNow(int64(len(fBytes)) + int64(nGroups)*48); err != nil {
			return nil, err
		}
		hot.FilterBytes = bytes.Clone(fBytes)
		hot.FilterGroups = make([]FilterGroupEntry, nGroups)
		for i := range nGroups {
			off := r4.u64()
			sz := r4.u64()
			stripes := r4.u32()
			if r4.bad || off < HeaderSize || sz == 0 || off > hot.Region2Off || sz > hot.Region2Off-off {
				return nil, ErrSidecarInvalid
			}
			hot.FilterGroups[i] = FilterGroupEntry{
				Off:     off,
				Size:    sz,
				Stripes: stripes,
			}
		}
		nWordGroups := r4.uvarint()
		if r4.bad || nWordGroups > math.MaxUint16 {
			return nil, ErrSidecarInvalid
		}
		hot.WordDirGroups = make([]WordDirGroupEntry, nWordGroups)
		for i := range nWordGroups {
			off := r4.u64()
			storedLen := r4.u32()
			rawLen := r4.u32()
			crc := r4.u32()
			comp := r4.u8()
			if r4.bad || comp > 1 || rawLen > MaxWordDirGroupBytes ||
				off < hot.Region2Off || off > hot.Region3Off || uint64(storedLen) > hot.Region3Off-off {
				return nil, ErrSidecarInvalid
			}
			hot.WordDirGroups[i] = WordDirGroupEntry{
				Off:        off,
				StoredLen:  storedLen,
				RawLen:     rawLen,
				CRC32C:     crc,
				Compressed: comp,
			}
		}
		if r4.bad || len(r4.buf) != 0 {
			return nil, ErrSidecarInvalid
		}

		// Derive each FilterGroup's [FirstFilterIdx, EndFilterIdx) and StripeBlocks
		// and cross-validate against part.FilterGroupEncodedSize.
		if err := validateAndBindFilterGroups(hot); err != nil {
			return nil, err
		}
	} else {
		for i := range hot.VBlocks {
			if hot.VBlocks[i].FilterGroupIdx != NoGroupIdx || hot.VBlocks[i].WordDirGroupIdx != NoGroupIdx {
				return nil, ErrSidecarInvalid
			}
		}
	}

	// Section 5: File-Level Low-Cardinality Counts.
	if secs[hotSecCounts].present {
		s5, err := loadSec(hotSecCounts, false)
		if err != nil {
			return nil, err
		}
		r5 := binReader{buf: s5}
		nCols := r5.uvarint()
		if r5.bad || nCols > uint64(len(hot.Columns)) {
			return nil, ErrSidecarInvalid
		}
		hot.Counts = make(map[uint32]*part.Counts, nCols)
		for range nCols {
			colID := r5.uvarint()
			nVals := r5.uvarint()
			if r5.bad || colID >= uint64(len(hot.Columns)) || nVals == 0 || nVals > part.MaxCounted {
				return nil, ErrSidecarInvalid
			}
			c := &part.Counts{
				Values: make([][]byte, 0, nVals),
				Rows:   make([]uint64, 0, nVals),
			}
			for range nVals {
				vLen := r5.uvarint()
				v := r5.bytes(vLen)
				rows := r5.uvarint()
				if r5.bad {
					return nil, ErrSidecarInvalid
				}
				c.Values = append(c.Values, bytes.Clone(v))
				c.Rows = append(c.Rows, rows)
				c.Held += rows
			}
			if c.Held > hot.SourceRows {
				return nil, ErrSidecarInvalid
			}
			hot.Counts[uint32(colID)] = c
		}
		if r5.bad || len(r5.buf) != 0 {
			return nil, ErrSidecarInvalid
		}
	}

	// Section 6: Per-VBlock TimeCounts (kept detached for lazy sync.Once parse).
	if secs[hotSecTimeCounts].present {
		s6, err := loadSec(hotSecTimeCounts, true)
		if err != nil {
			return nil, err
		}
		hot.timeCountsRaw = s6
	}

	// Section 7: Per-VBlock Column Stats.
	if secs[hotSecColStats].present {
		s7, err := loadSec(hotSecColStats, false)
		if err != nil {
			return nil, err
		}
		r7 := binReader{buf: s7}
		nStats := r7.uvarint()
		if r7.bad || nStats > uint64(len(s7)) {
			return nil, ErrSidecarInvalid
		}
		if err := acct.ReserveNow(int64(nStats) * 96); err != nil {
			return nil, err
		}
		hot.ColStats = make([]VBlockColStat, nStats)
		var constOffsets []struct {
			idx int
			off int
			ln  int
		}
		region3Len := hot.HotcacheOff - hot.Region3Off
		for i := range nStats {
			colID := r7.uvarint()
			flags := r7.u8()
			nulls := r7.uvarint()
			if r7.bad || colID >= uint64(len(hot.Columns)) || nulls > math.MaxUint32 {
				return nil, ErrSidecarInvalid
			}
			st := VBlockColStat{
				ColID:     uint32(colID),
				Flags:     flags,
				NullCount: uint32(nulls),
			}
			if flags&StatHasMinMaxInt != 0 {
				st.MinInt = r7.svarint()
				st.MaxInt = r7.svarint()
			}
			if flags&StatHasMinMaxFloat != 0 {
				st.MinFloat = float64FromBits(r7.u64())
				st.MaxFloat = float64FromBits(r7.u64())
			}
			if flags&StatHasConst != 0 {
				clen := r7.uvarint()
				cb := r7.bytes(clen)
				if r7.bad {
					return nil, ErrSidecarInvalid
				}
				off := len(hot.constArena)
				hot.constArena = append(hot.constArena, cb...)
				constOffsets = append(constOffsets, struct{ idx, off, ln int }{int(i), off, len(cb)})
			}
			if flags&StatHasWordIndex != 0 {
				dOff := r7.uvarint()
				dLen := r7.uvarint()
				lOff := r7.uvarint()
				lLen := r7.uvarint()
				if r7.bad || dOff > math.MaxUint32 || dLen > math.MaxUint32 || lLen > math.MaxUint32 ||
					lOff > region3Len || lLen > region3Len-lOff {
					return nil, ErrSidecarInvalid
				}
				st.WordDirOff = uint32(dOff)
				st.WordDirLen = uint32(dLen)
				st.WordListsOff = lOff
				st.WordListsLen = uint32(lLen)
			}
			hot.ColStats[i] = st
		}
		if r7.bad || len(r7.buf) != 0 {
			return nil, ErrSidecarInvalid
		}
		for _, co := range constOffsets {
			hot.ColStats[co.idx].ConstVal = hot.constArena[co.off : co.off+co.ln]
		}
		// Validate VBlock.ColStatsOff monotonicity and WordDirGroupIdx bounds.
		prevOff := uint32(0)
		for i := range hot.VBlocks {
			vb := &hot.VBlocks[i]
			if vb.ColStatsOff < prevOff || uint64(vb.ColStatsOff) > nStats {
				return nil, ErrSidecarInvalid
			}
			prevOff = vb.ColStatsOff
			if vb.WordDirGroupIdx != NoGroupIdx && int(vb.WordDirGroupIdx) >= len(hot.WordDirGroups) {
				return nil, ErrSidecarInvalid
			}
		}
	} else {
		for i := range hot.VBlocks {
			if hot.VBlocks[i].ColStatsOff != 0 {
				return nil, ErrSidecarInvalid
			}
		}
	}

	// Section 8: Per-VBlock Fallback NumRanges.
	if secs[hotSecNumRanges].present {
		s8, err := loadSec(hotSecNumRanges, false)
		if err != nil {
			return nil, err
		}
		hot.numRangeAt = make([]uint32, len(hot.VBlocks)+1)
		rem := s8
		for i := range hot.VBlocks {
			hot.numRangeAt[i] = uint32(len(hot.numRanges))
			var derr error
			hot.numRanges, rem, derr = part.DecodeNumRanges(rem, hot.numRanges)
			if derr != nil {
				return nil, ErrSidecarInvalid
			}
		}
		hot.numRangeAt[len(hot.VBlocks)] = uint32(len(hot.numRanges))
		if len(rem) != 0 {
			return nil, ErrSidecarInvalid
		}
	}

	// Section 9: Synthesized Parquet PageDir.
	if secs[hotSecPageDir].present {
		s9, err := loadSec(hotSecPageDir, false)
		if err != nil {
			return nil, err
		}
		pd, err := DecodePageDir(s9, hot.NumRowGroups, acct)
		if err != nil {
			return nil, err
		}
		hot.PageDir = pd
	}

	return hot, nil
}

func validateAndBindFilterGroups(hot *Hotcache) error {
	totalFilters := uint32(len(hot.FilterBytes) / part.FilterEntrySize)
	prevFirst := uint32(0)
	for i := range hot.VBlocks {
		vb := &hot.VBlocks[i]
		if vb.FirstFilterIdx < prevFirst || vb.FirstFilterIdx > totalFilters {
			return ErrSidecarInvalid
		}
		prevFirst = vb.FirstFilterIdx
		if vb.FilterGroupIdx != NoGroupIdx && int(vb.FilterGroupIdx) >= len(hot.FilterGroups) {
			return ErrSidecarInvalid
		}
	}
	for gi := range hot.FilterGroups {
		g := &hot.FilterGroups[gi]
		firstVB, lastVB := -1, -1
		for vi := range hot.VBlocks {
			if int(hot.VBlocks[vi].FilterGroupIdx) == gi {
				if firstVB < 0 {
					firstVB = vi
				}
				lastVB = vi
			} else if firstVB >= 0 {
				break
			}
		}
		if firstVB < 0 {
			return ErrSidecarInvalid
		}
		g.FirstFilterIdx = hot.VBlocks[firstVB].FirstFilterIdx
		if lastVB+1 < len(hot.VBlocks) {
			g.EndFilterIdx = hot.VBlocks[lastVB+1].FirstFilterIdx
		} else {
			g.EndFilterIdx = totalFilters
		}
		if g.EndFilterIdx <= g.FirstFilterIdx {
			return ErrSidecarInvalid
		}
		var stripeBlocks uint64
		for fi := g.FirstFilterIdx; fi < g.EndFilterIdx; fi++ {
			e, ok := part.DecodeFilterEntry(hot.FilterBytes, int(fi))
			if !ok {
				return ErrSidecarInvalid
			}
			stripeBlocks += uint64(e.Pieces)
		}
		if stripeBlocks > math.MaxUint32 {
			return ErrSidecarInvalid
		}
		wantSize, ok := part.FilterGroupEncodedSize(stripeBlocks, uint64(g.Stripes))
		if !ok || wantSize != g.Size {
			return ErrSidecarInvalid
		}
		g.StripeBlocks = uint32(stripeBlocks)
	}

	return nil
}

// Close releases all memory-budget reservations held by ix.
func (ix *Index) Close() error {
	ix.acct.ReleaseAll()

	return nil
}

// Source returns the verified SourceBinding of ix.
func (ix *Index) Source() SourceBinding { return ix.sourceID }

// Hotcache returns the decoded immutable Hotcache metadata.
func (ix *Index) Hotcache() *Hotcache { return ix.hot }

// NumVBlocks returns the number of virtual blocks in the sidecar.
func (ix *Index) NumVBlocks() int { return len(ix.hot.VBlocks) }

// VBlock returns the metadata entry for virtual block i.
func (ix *Index) VBlock(i int) VBlockEntry { return ix.hot.VBlocks[i] }

// NumColumns returns the number of logical columns in the sidecar.
func (ix *Index) NumColumns() int { return len(ix.hot.Columns) }

// Column returns the ColumnDesc for logical column i.
func (ix *Index) Column(i int) ColumnDesc { return ix.hot.Columns[i] }

// ColumnID looks up a logical column ID by path name.
func (ix *Index) ColumnID(path string) (uint32, bool) {
	id, ok := ix.hot.pathToCol[path]

	return id, ok
}

// Counts returns file-level low-cardinality string counts for colID if tracked.
func (ix *Index) Counts(colID uint32) (*part.Counts, bool) {
	if ix.hot.Counts == nil {
		return nil, false
	}
	c, ok := ix.hot.Counts[colID]

	return c, ok
}

// NumRanges returns the fallback numeric [lo, hi] intervals for vblockIdx.
func (ix *Index) NumRanges(vblockIdx int) [][2]uint64 {
	if vblockIdx < 0 || vblockIdx+1 >= len(ix.hot.numRangeAt) {
		return nil
	}

	return ix.hot.numRanges[ix.hot.numRangeAt[vblockIdx]:ix.hot.numRangeAt[vblockIdx+1]]
}

// ColStats returns the per-vblock column statistics for (vblockIdx, colID).
func (ix *Index) ColStats(vblockIdx int, colID uint32) (VBlockColStat, bool) {
	stats := ix.vblockColStats(vblockIdx)
	if len(stats) == 0 {
		return VBlockColStat{}, false
	}
	// Binary search ascending ColID.
	lo, hi := 0, len(stats)
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if stats[m].ColID < colID {
			lo = m + 1
		} else {
			hi = m
		}
	}
	if lo < len(stats) && stats[lo].ColID == colID {
		return stats[lo], true
	}

	return VBlockColStat{}, false
}

func (ix *Index) vblockColStats(vblockIdx int) []VBlockColStat {
	if vblockIdx < 0 || vblockIdx >= len(ix.hot.VBlocks) || len(ix.hot.ColStats) == 0 {
		return nil
	}
	start := ix.hot.VBlocks[vblockIdx].ColStatsOff
	end := uint32(len(ix.hot.ColStats))
	if vblockIdx+1 < len(ix.hot.VBlocks) {
		end = ix.hot.VBlocks[vblockIdx+1].ColStatsOff
	}
	if start >= end {
		return nil
	}

	return ix.hot.ColStats[start:end]
}

func (ix *Index) ensureTimeCounts() error {
	h := ix.hot
	if h.timeCountsRaw == nil {
		return nil
	}
	h.timeOnce.Do(func() {
		raw := h.timeCountsRaw
		nVB := len(h.VBlocks)
		offs := make([]uint32, 0, 2*nVB)
		at := 0
		for range nVB {
			n, used := binary.Uvarint(raw[at:])
			if used <= 0 || n > uint64(len(raw)-at-used) {
				h.timeErr = ErrSidecarInvalid

				return
			}
			at += used
			offs = append(offs, uint32(at), uint32(at+int(n)))
			at += int(n)
		}
		if at != len(raw) {
			h.timeErr = ErrSidecarInvalid

			return
		}
		h.timeCounts = raw
		h.timeCountAt = offs
	})

	return h.timeErr
}

// TimeCounts appends the UTC time-bucket counts of vblockIdx at the widest
// granularity dividing granule ns (or narrowest when granule == 0).
func (ix *Index) TimeCounts(vblockIdx int, granule int64, dst []part.TimeCount) ([]part.TimeCount, int64) {
	if ix.ensureTimeCounts() != nil || vblockIdx < 0 || 2*vblockIdx+1 >= len(ix.hot.timeCountAt) {
		return dst, 0
	}
	rec := ix.hot.timeCounts[ix.hot.timeCountAt[2*vblockIdx]:ix.hot.timeCountAt[2*vblockIdx+1]]
	counts, width, err := part.DecodeTimeCounts(rec, granule, dst)
	if err != nil {
		return dst, 0
	}

	return counts, width
}

// NoneWithin reports whether vblockIdx's TimeCounts prove zero rows fall in [lo, hi].
func (ix *Index) NoneWithin(vblockIdx int, lo, hi int64) bool {
	if ix.ensureTimeCounts() != nil || vblockIdx < 0 || 2*vblockIdx+1 >= len(ix.hot.timeCountAt) {
		return false
	}
	rec := ix.hot.timeCounts[ix.hot.timeCountAt[2*vblockIdx]:ix.hot.timeCountAt[2*vblockIdx+1]]

	return part.TimeCountsNoneWithin(rec, lo, hi)
}

// VerifyHeader reads and validates the 64-byte file header at offset 0 against
// the opened Hotcache metadata. Useful for full-file integrity checks without
// adding an offset-0 GET to cold Open.
func (ix *Index) VerifyHeader(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var hdrBuf []byte
	var view part.SectionView
	if ix.direct != nil {
		hdrBuf = ix.direct[:HeaderSize]
	} else {
		var err error
		view, err = ix.src.PinRange(ctx, 0, HeaderSize)
		if err != nil {
			return err
		}
		defer view.Release()
		hdrBuf = view.Data
	}
	hdr, err := ParseHeader(hdrBuf)
	if err != nil {
		return err
	}

	return crossCheckHeader(hdr, ix.hot)
}

func (ix *Index) vblockFilterSpan(vbIdx int) (first, end int) {
	vb := &ix.hot.VBlocks[vbIdx]
	if vb.FilterGroupIdx == NoGroupIdx {
		return 0, 0
	}
	g := &ix.hot.FilterGroups[vb.FilterGroupIdx]
	first = int(vb.FirstFilterIdx)
	if vbIdx+1 < len(ix.hot.VBlocks) && ix.hot.VBlocks[vbIdx+1].FilterGroupIdx == vb.FilterGroupIdx {
		end = int(ix.hot.VBlocks[vbIdx+1].FirstFilterIdx)
	} else {
		end = int(g.EndFilterIdx)
	}

	return first, end
}

// PruneBlocks returns the virtual block indices that may satisfy spec within
// [minT, maxT] (pass minT > maxT to disable time pruning), appending to dst.
//
// For remote PartSources, all vblocks in a filter group share a single
// coalesced stripe PinRange per distinct hash stripe (<= 2 total GETs on a cold
// open + single-token probe).
func (ix *Index) PruneBlocks(ctx context.Context, spec part.FilterProbe, minT, maxT int64, dst []int) ([]int, error) {
	return ix.pruneBlocksInternal(ctx, part.NoPath, 0, spec, false, 0, minT, maxT, dst)
}

// PruneBlocksInColumn prunes virtual blocks against a specific logical column
// (colID, kind) and spec within [minT, maxT], falling back to the block's
// shared string filter when colID has no dedicated column filter.
func (ix *Index) PruneBlocksInColumn(ctx context.Context, colID uint32, kind vec.Kind, spec part.FilterProbe, minT, maxT int64, dst []int) ([]int, error) {
	return ix.pruneBlocksInternal(ctx, colID, uint8(kind), spec, false, 0, minT, maxT, dst)
}

// PruneBlocksNumber prunes virtual blocks against a signed integer literal n
// using fallback NumRanges and per-block numeric token filters.
func (ix *Index) PruneBlocksNumber(ctx context.Context, n int64, minT, maxT int64, dst []int) ([]int, error) {
	return ix.pruneBlocksInternal(ctx, part.NoPath, uint8(vec.KindInt), part.FilterProbe{}, true, n, minT, maxT, dst)
}

func (ix *Index) timeSurvives(vbIdx int, minT, maxT int64) bool {
	if minT > maxT {
		return true
	}
	vb := &ix.hot.VBlocks[vbIdx]
	if vb.MinTime == 0 && vb.MaxTime == 0 && ix.hot.Flags&FlagHasTimeCounts == 0 {
		return true
	}
	if vb.MaxTime < minT || vb.MinTime > maxT {
		return false
	}

	return !ix.NoneWithin(vbIdx, minT, maxT)
}

func (ix *Index) pruneBlocksInternal(
	ctx context.Context,
	colID uint32,
	kind uint8,
	spec part.FilterProbe,
	isNumber bool,
	number int64,
	minT, maxT int64,
	dst []int,
) ([]int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return dst[:0], err
	}
	out := dst[:0]
	nVB := len(ix.hot.VBlocks)
	if nVB == 0 {
		return out, nil
	}

	// Fast path: no filter probe -> time-range pruning from HOTCACHE alone (0 I/O).
	if !isNumber && spec.Empty() {
		for vi := range nVB {
			if ix.timeSurvives(vi, minT, maxT) {
				out = append(out, vi)
			}
		}

		return out, nil
	}

	// Prepare numeric hashes if numeric pruning.
	var numHashes [2]uint64
	numHashCount := 0
	if isNumber {
		u := part.AbsInt64(number)
		if u > part.MaxSearchNumber {
			return out, nil
		}
		nf := uint64(float64(u))
		numHashes[0] = tokenfilter.NumberHash(u)
		numHashCount = 1
		if nf != u {
			numHashes[1] = tokenfilter.NumberHash(nf)
			numHashCount = 2
		}
	}

	// Process vblocks group-by-group so remote PartSources coalesce stripes
	// across all vblocks in each filter group into 1 PinRange per stripe.
	vi := 0
	for vi < nVB {
		gi := ix.hot.VBlocks[vi].FilterGroupIdx
		// Find contiguous run of vblocks sharing FilterGroupIdx gi.
		runEnd := vi + 1
		for runEnd < nVB && ix.hot.VBlocks[runEnd].FilterGroupIdx == gi {
			runEnd++
		}

		// VBlocks with no filter group cannot be filter-pruned (keep time-surviving).
		if gi == NoGroupIdx {
			for k := vi; k < runEnd; k++ {
				if ix.timeSurvives(k, minT, maxT) {
					out = append(out, k)
				}
			}
			vi = runEnd

			continue
		}

		// Check if any vblock in this group survives time pruning (and for numeric,
		// short-circuit vblocks already matched by in-memory NumRanges).
		anyNeedFilter := false
		for k := vi; k < runEnd; k++ {
			if !ix.timeSurvives(k, minT, maxT) {
				continue
			}
			if isNumber && part.MayContainNumRange(ix.NumRanges(k), number) {
				continue
			}
			anyNeedFilter = true

			break
		}
		if !anyNeedFilter {
			// Emit any numeric vblocks that matched NumRanges without touching Region 1.
			if isNumber {
				for k := vi; k < runEnd; k++ {
					if ix.timeSurvives(k, minT, maxT) && part.MayContainNumRange(ix.NumRanges(k), number) {
						out = append(out, k)
					}
				}
			}
			vi = runEnd

			continue
		}

		g := &ix.hot.FilterGroups[gi]
		meta := part.FilterGroupMeta{
			Stripes:      g.Stripes,
			StripeBlocks: g.StripeBlocks,
			Entries:      ix.hot.FilterBytes[int(g.FirstFilterIdx)*part.FilterEntrySize : int(g.EndFilterIdx)*part.FilterEntrySize],
		}

		var err error
		if isNumber {
			out, err = ix.pruneGroupNumeric(ctx, g, meta, vi, runEnd, number, numHashes[:numHashCount], minT, maxT, out)
		} else {
			out, err = ix.pruneGroupProbe(ctx, g, meta, vi, runEnd, colID, kind, spec, minT, maxT, out)
		}
		if err != nil {
			return out, err
		}
		vi = runEnd
	}

	return out, nil
}

// stripePinCache holds pinned stripe views for a single filter group during one
// PruneBlocks call (stack-allocated for <= 8 distinct stripes, 0 heap allocs).
type stripeSpan struct {
	off  uint64 // relative to group start
	end  uint64
	view part.SectionView
	data []byte
}

func (ix *Index) pinGroupStripes(ctx context.Context, g *FilterGroupEntry, meta part.FilterGroupMeta, hashes []uint64, spans []stripeSpan) ([]stripeSpan, error) {
	spans = spans[:0]
	if ix.direct != nil {
		spans = append(spans, stripeSpan{
			off:  0,
			end:  g.Size,
			data: ix.direct[g.Off : g.Off+g.Size],
		})

		return spans, nil
	}

	// Compute deduplicated 4 KiB-aligned stripe spans needed for hashes.
	stripes := int(g.Stripes)
	for _, h := range hashes {
		st := uint64(tokenfilter.Block(h, stripes))
		off, end, ok := part.FilterStripeSpan(meta, g.Size, st)
		if !ok {
			return spans, ErrSidecarInvalid
		}
		merged := false
		for i := range spans {
			if spans[i].off <= off && spans[i].end >= end {
				merged = true

				break
			}
			// Coalesce adjacent or overlapping stripe spans into one GET.
			if off <= spans[i].end && end >= spans[i].off {
				if off < spans[i].off {
					spans[i].off = off
				}
				if end > spans[i].end {
					spans[i].end = end
				}
				merged = true

				break
			}
		}
		if !merged {
			spans = append(spans, stripeSpan{off: off, end: end})
		}
	}

	if len(spans) > 1 {
		// Sort and coalesce overlapping/adjacent spans, then advise via PrefetchRanges.
		for i := 1; i < len(spans); i++ {
			cur := spans[i]
			j := i
			for j > 0 && spans[j-1].off > cur.off {
				spans[j] = spans[j-1]
				j--
			}
			spans[j] = cur
		}
		w := 0
		for i := 1; i < len(spans); i++ {
			if spans[i].off <= spans[w].end {
				if spans[i].end > spans[w].end {
					spans[w].end = spans[i].end
				}
			} else {
				w++
				spans[w] = spans[i]
			}
		}
		spans = spans[:w+1]

		if len(spans) > 1 {
			var prefStack [8]part.ByteRange
			pref := prefStack[:0]
			for i := range spans {
				pref = append(pref, part.ByteRange{
					Off: int64(g.Off + spans[i].off),
					Len: int64(spans[i].end - spans[i].off),
				})
			}
			ix.src.PrefetchRanges(ctx, pref)
		}
	}

	for i := range spans {
		sp := &spans[i]
		length := int64(sp.end - sp.off)
		view, err := ix.src.PinRange(ctx, int64(g.Off+sp.off), length)
		if err != nil {
			for j := range i {
				spans[j].view.Release()
			}

			return nil, err
		}
		if int64(len(view.Data)) != length {
			view.Release()
			for j := range i {
				spans[j].view.Release()
			}

			return nil, ErrSidecarInvalid
		}
		sp.view = view
		sp.data = view.Data
	}

	return spans, nil
}

func releaseStripeSpans(spans []stripeSpan) {
	for i := range spans {
		spans[i].view.Release()
	}
}

func (ix *Index) probeEntryInSpans(
	ctx context.Context,
	g *FilterGroupEntry,
	meta part.FilterGroupMeta,
	spans []stripeSpan,
	localFilterIdx int,
	hashes []uint64,
	matchAll bool,
	verified []uint64,
) (bool, error) {
	if len(hashes) == 0 {
		return true, nil
	}
	for _, h := range hashes {
		off, end, ok := part.FilterStripeRange(meta, g.Size, localFilterIdx, h)
		if !ok {
			return false, ErrSidecarInvalid
		}
		spIdx := -1
		for i := range spans {
			if spans[i].off <= off && spans[i].end >= end {
				spIdx = i

				break
			}
		}
		if spIdx < 0 {
			return false, ErrSidecarInvalid
		}
		var one [1]uint64
		one[0] = h
		may, err := part.ProbeFilterGroupSlice(meta, g.Size, spans[spIdx].off, spans[spIdx].data, localFilterIdx, one[:], true, verified)
		if err != nil {
			// On corrupt cached page for remote PartSource, invalidate and retry once.
			if ix.direct == nil {
				if inv, ok := ix.src.(part.RangeInvalidator); ok {
					sp := &spans[spIdx]
					absOff := int64(g.Off + sp.off)
					length := int64(sp.end - sp.off)
					sp.view.Release()
					inv.InvalidateRange(absOff, length)
					view, rerr := ix.src.PinRange(ctx, absOff, length)
					if rerr != nil {
						return false, rerr
					}
					if int64(len(view.Data)) != length {
						view.Release()

						return false, ErrSidecarInvalid
					}
					sp.view = view
					sp.data = view.Data
					may, err = part.ProbeFilterGroupSlice(meta, g.Size, sp.off, sp.data, localFilterIdx, one[:], true, verified)
				}
			}
			if err != nil {
				return false, ErrSidecarInvalid
			}
		}
		if matchAll {
			if !may {
				return false, nil
			}
		} else if may {
			return true, nil
		}
	}

	return matchAll, nil
}

func (ix *Index) pruneGroupNumeric(
	ctx context.Context,
	g *FilterGroupEntry,
	meta part.FilterGroupMeta,
	viStart, viEnd int,
	number int64,
	hashes []uint64,
	minT, maxT int64,
	dst []int,
) ([]int, error) {
	var spanStack [8]stripeSpan
	spans, err := ix.pinGroupStripes(ctx, g, meta, hashes, spanStack[:0])
	if err != nil {
		return dst, err
	}
	defer releaseStripeSpans(spans)

	var verifiedStack [64]uint64
	pages := (g.Size + FilterPageSize - 1) / FilterPageSize
	var verified []uint64
	if int((pages+63)/64) <= len(verifiedStack) {
		verified = verifiedStack[:(pages+63)/64]
	}

	for vbIdx := viStart; vbIdx < viEnd; vbIdx++ {
		if !ix.timeSurvives(vbIdx, minT, maxT) {
			continue
		}
		if part.MayContainNumRange(ix.NumRanges(vbIdx), number) {
			dst = append(dst, vbIdx)

			continue
		}
		first, end := ix.vblockFilterSpan(vbIdx)
		numFilter := -1
		for fi := first; fi < end; fi++ {
			e, ok := part.DecodeFilterEntry(ix.hot.FilterBytes, fi)
			if ok && e.ColumnID == part.NoPath && e.Kind == uint8(vec.KindInt) {
				numFilter = fi - int(g.FirstFilterIdx)

				break
			}
		}
		if numFilter < 0 {
			if ix.hot.Flags&FlagHasNumericFilters == 0 {
				dst = append(dst, vbIdx)
			}

			continue
		}
		may, err := ix.probeEntryInSpans(ctx, g, meta, spans, numFilter, hashes, false, verified)
		if err != nil {
			return dst, err
		}
		if may {
			dst = append(dst, vbIdx)
		}
	}

	return dst, nil
}

func (ix *Index) pruneGroupProbe(
	ctx context.Context,
	g *FilterGroupEntry,
	meta part.FilterGroupMeta,
	viStart, viEnd int,
	colID uint32,
	kind uint8,
	spec part.FilterProbe,
	minT, maxT int64,
	dst []int,
) ([]int, error) {
	// Collect all distinct hashes that may be probed in this group so we pin
	// their stripes up front in minimal coalesced GETs.
	var hashStack [16]uint64
	allHashes := hashStack[:0]
	allHashes = append(allHashes, spec.Hashes...)
	allHashes = append(allHashes, spec.Prefixes...)
	allHashes = append(allHashes, spec.Ngrams...)
	allHashes = append(allHashes, spec.Chars...)

	var spanStack [8]stripeSpan
	spans, err := ix.pinGroupStripes(ctx, g, meta, allHashes, spanStack[:0])
	if err != nil {
		return dst, err
	}
	defer releaseStripeSpans(spans)

	var verifiedStack [64]uint64
	pages := (g.Size + FilterPageSize - 1) / FilterPageSize
	var verified []uint64
	if int((pages+63)/64) <= len(verifiedStack) {
		verified = verifiedStack[:(pages+63)/64]
	}

	for vbIdx := viStart; vbIdx < viEnd; vbIdx++ {
		if !ix.timeSurvives(vbIdx, minT, maxT) {
			continue
		}
		may, err := ix.probeVBlock(ctx, g, meta, spans, vbIdx, colID, kind, spec, verified)
		if err != nil {
			return dst, err
		}
		if may {
			dst = append(dst, vbIdx)
		}
	}

	return dst, nil
}

func (ix *Index) probeVBlock(
	ctx context.Context,
	g *FilterGroupEntry,
	meta part.FilterGroupMeta,
	spans []stripeSpan,
	vbIdx int,
	colID uint32,
	kind uint8,
	spec part.FilterProbe,
	verified []uint64,
) (bool, error) {
	first, end := ix.vblockFilterSpan(vbIdx)
	if first >= end {
		return true, nil
	}

	// Specific column lookup: prefer own column filter, else shared filter (NoPath, 0).
	if colID != part.NoPath {
		if len(spec.Hashes) > 0 || len(spec.Prefixes) > 0 {
			fIdx, fFlags := ix.findColumnFilter(g, first, end, colID, kind, false)
			if fIdx >= 0 {
				if len(spec.Hashes) > 0 {
					may, err := ix.probeEntryInSpans(ctx, g, meta, spans, fIdx, spec.Hashes, true, verified)
					if err != nil || !may {
						return false, err
					}
				}
				if len(spec.Prefixes) > 0 && fFlags&part.FilterPrefix4 != 0 {
					may, err := ix.probeEntryInSpans(ctx, g, meta, spans, fIdx, spec.Prefixes, true, verified)
					if err != nil || !may {
						return false, err
					}
				}
			}
		}
		if len(spec.Ngrams) > 0 {
			fIdx, fFlags := ix.findColumnFilter(g, first, end, colID, kind, true)
			if fIdx >= 0 {
				var probe []uint64
				if fFlags&part.FilterCharsOnly != 0 {
					probe = spec.Chars
				} else {
					probe = spec.Ngrams
				}
				if len(probe) > 0 {
					may, err := ix.probeEntryInSpans(ctx, g, meta, spans, fIdx, probe, true, verified)
					if err != nil || !may {
						return false, err
					}
				}
			}
		}

		return true, nil
	}

	// All-columns free-text probe (colID == part.NoPath):
	// Every required hash must match at least one string filter in the vblock
	// (own filters + shared filter) so cross-column AND predicates never false-negative.
	if len(spec.Hashes) > 0 {
		ok, err := ix.probeAllStringFilters(ctx, g, meta, spans, first, end, spec.Hashes, 0, verified)
		if err != nil || !ok {
			return false, err
		}
	}
	if len(spec.Prefixes) > 0 {
		ok, err := ix.probeAllStringFilters(ctx, g, meta, spans, first, end, spec.Prefixes, part.FilterPrefix4, verified)
		if err != nil || !ok {
			return false, err
		}
	}
	if len(spec.Ngrams) > 0 {
		ok, err := ix.probeAllNgramFilters(ctx, g, meta, spans, first, end, spec.Ngrams, spec.Chars, verified)
		if err != nil || !ok {
			return false, err
		}
	}

	return true, nil
}

func (ix *Index) findColumnFilter(g *FilterGroupEntry, first, end int, colID uint32, kind uint8, ngram bool) (localIdx int, flags uint8) {
	sharedIdx := -1
	var sharedFlags uint8
	for fi := first; fi < end; fi++ {
		e, ok := part.DecodeFilterEntry(ix.hot.FilterBytes, fi)
		if !ok {
			continue
		}
		isNgram := e.Flags&part.FilterNgram != 0
		if isNgram != ngram {
			continue
		}
		if e.ColumnID == colID && (kind == 0 || e.Kind == kind) {
			return fi - int(g.FirstFilterIdx), e.Flags
		}
		if e.ColumnID == part.NoPath && e.Kind == 0 {
			sharedIdx = fi - int(g.FirstFilterIdx)
			sharedFlags = e.Flags
		}
	}

	return sharedIdx, sharedFlags
}

func (ix *Index) probeAllStringFilters(
	ctx context.Context,
	g *FilterGroupEntry,
	meta part.FilterGroupMeta,
	spans []stripeSpan,
	first, end int,
	hashes []uint64,
	reqFlag uint8,
	verified []uint64,
) (bool, error) {
	for _, h := range hashes {
		var one [1]uint64
		one[0] = h
		sawFilter := false
		matched := false
		for fi := first; fi < end; fi++ {
			e, ok := part.DecodeFilterEntry(ix.hot.FilterBytes, fi)
			if !ok || e.Kind == uint8(vec.KindInt) || e.Flags&part.FilterNgram != 0 {
				continue
			}
			sawFilter = true
			if reqFlag != 0 && e.Flags&reqFlag == 0 {
				// Filter lacks required prefix hashes; conservatively keep block.
				matched = true

				break
			}
			may, err := ix.probeEntryInSpans(ctx, g, meta, spans, fi-int(g.FirstFilterIdx), one[:], true, verified)
			if err != nil {
				return false, err
			}
			if may {
				matched = true

				break
			}
		}
		if sawFilter && !matched {
			return false, nil
		}
	}

	return true, nil
}

func (ix *Index) probeAllNgramFilters(
	ctx context.Context,
	g *FilterGroupEntry,
	meta part.FilterGroupMeta,
	spans []stripeSpan,
	first, end int,
	ngrams, chars []uint64,
	verified []uint64,
) (bool, error) {
	sawNgram := false
	for fi := first; fi < end; fi++ {
		e, ok := part.DecodeFilterEntry(ix.hot.FilterBytes, fi)
		if !ok || e.Flags&part.FilterNgram == 0 {
			continue
		}
		sawNgram = true
		probe := ngrams
		if e.Flags&part.FilterCharsOnly != 0 {
			if len(chars) == 0 {
				return true, nil
			}
			probe = chars
		}
		may, err := ix.probeEntryInSpans(ctx, g, meta, spans, fi-int(g.FirstFilterIdx), probe, true, verified)
		if err != nil {
			return false, err
		}
		if may {
			return true, nil
		}
	}

	return !sawNgram, nil
}

// WordDir loads and verifies the decoupled WordIndex directory for (vblockIdx,
// colID) from Region 2 (WORD_DIRS) without reading any Region 3 (WORD_LISTS)
// bytes. Returns (false, nil) when the column has no WordIndex in this vblock.
func (ix *Index) WordDir(ctx context.Context, vblockIdx int, colID uint32, dst *part.WordIndex) (bool, error) {
	ok, _, err := ix.WordDirInto(ctx, vblockIdx, colID, dst, nil)

	return ok, err
}

// WordDirInto is like WordDir but reuses caller-owned dirScratch to hold the
// decoded WordDir slice with zero heap allocations on steady-state calls.
func (ix *Index) WordDirInto(ctx context.Context, vblockIdx int, colID uint32, dst *part.WordIndex, dirScratch []byte) (bool, []byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, dirScratch, err
	}
	if dst == nil || vblockIdx < 0 || vblockIdx >= len(ix.hot.VBlocks) {
		return false, dirScratch, ErrSidecarInvalid
	}
	st, ok := ix.ColStats(vblockIdx, colID)
	if !ok || st.Flags&StatHasWordIndex == 0 || st.WordDirLen == 0 {
		return false, dirScratch, nil
	}
	vb := &ix.hot.VBlocks[vblockIdx]
	if vb.WordDirGroupIdx == NoGroupIdx || int(vb.WordDirGroupIdx) >= len(ix.hot.WordDirGroups) {
		return false, dirScratch, ErrSidecarInvalid
	}
	wg := &ix.hot.WordDirGroups[vb.WordDirGroupIdx]
	if uint64(st.WordDirOff)+uint64(st.WordDirLen) > uint64(wg.RawLen) {
		return false, dirScratch, ErrSidecarInvalid
	}

	// Fast path for uncompressed local direct mapping: zero copy, zero alloc.
	if ix.direct != nil && wg.Compressed == 0 {
		stored := ix.direct[wg.Off : wg.Off+uint64(wg.StoredLen)]
		if crc32.Checksum(stored, castagnoli) != wg.CRC32C {
			return false, dirScratch, ErrSidecarInvalid
		}
		dirSlice := stored[st.WordDirOff : st.WordDirOff+st.WordDirLen]
		if err := part.DecodeWordDir(dirSlice, int(vb.Rows), false, dst); err != nil {
			return false, dirScratch, ErrSidecarInvalid
		}

		return true, dirScratch, nil
	}

	rawGroup, err := ix.loadWordDirGroup(ctx, wg)
	if err != nil {
		return false, dirScratch, err
	}
	dirSlice := rawGroup[st.WordDirOff : st.WordDirOff+st.WordDirLen]
	dirScratch = append(dirScratch[:0], dirSlice...)
	if err := part.DecodeWordDir(dirScratch, int(vb.Rows), false, dst); err != nil {
		return false, dirScratch, ErrSidecarInvalid
	}

	return true, dirScratch, nil
}

func (ix *Index) loadWordDirGroup(ctx context.Context, wg *WordDirGroupEntry) ([]byte, error) {
	if wg.RawLen > MaxWordDirGroupBytes {
		return nil, ErrSidecarInvalid
	}
	budget := ix.budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	var acct mem.Account
	acct.Init(budget, "lxidx.word_dir")
	defer acct.ReleaseAll()

	if ix.direct != nil {
		stored := ix.direct[wg.Off : wg.Off+uint64(wg.StoredLen)]
		if crc32.Checksum(stored, castagnoli) != wg.CRC32C {
			return nil, ErrSidecarInvalid
		}
		if wg.Compressed == 0 {
			return stored, nil
		}
		if err := acct.ReserveNow(int64(wg.RawLen)); err != nil {
			return nil, err
		}
		_, dec := zstdCodecs()
		out, err := dec.DecodeAll(stored, make([]byte, 0, wg.RawLen))
		if err != nil || uint32(len(out)) != wg.RawLen {
			return nil, ErrSidecarInvalid
		}

		return out, nil
	}

	for attempt := range 2 {
		view, err := ix.src.PinRange(ctx, int64(wg.Off), int64(wg.StoredLen))
		if err != nil {
			return nil, err
		}
		if uint32(len(view.Data)) != wg.StoredLen || crc32.Checksum(view.Data, castagnoli) != wg.CRC32C {
			view.Release()
			if attempt == 0 {
				if inv, ok := ix.src.(part.RangeInvalidator); ok {
					inv.InvalidateRange(int64(wg.Off), int64(wg.StoredLen))

					continue
				}
			}

			return nil, ErrSidecarInvalid
		}
		if wg.Compressed == 0 {
			if err := acct.ReserveNow(int64(len(view.Data))); err != nil {
				view.Release()

				return nil, err
			}
			out := bytes.Clone(view.Data)
			view.Release()

			return out, nil
		}
		if err := acct.ReserveNow(int64(wg.RawLen)); err != nil {
			view.Release()

			return nil, err
		}
		_, dec := zstdCodecs()
		out, derr := dec.DecodeAll(view.Data, make([]byte, 0, wg.RawLen))
		view.Release()
		if derr != nil || uint32(len(out)) != wg.RawLen {
			return nil, ErrSidecarInvalid
		}

		return out, nil
	}

	return nil, ErrSidecarInvalid
}

// WordLists fetches the exact Region 3 (WORD_LISTS) mini-section (or monolithic
// blob) needed for wordIdx in dir, verifies its CRC32C, and appends vblock-local
// uint16 row IDs to dst. Inline singleton words require 0 Region 3 reads.
func (ix *Index) WordLists(ctx context.Context, vblockIdx int, colID uint32, dir *part.WordIndex, wordIdx int, dst []uint16) ([]uint16, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return dst, err
	}
	if dir == nil || wordIdx < 0 || wordIdx >= dir.Words() {
		return dst, ErrSidecarInvalid
	}
	// Fast path: inline single-row posting or already-decompressed section needs
	// zero Region 3 reads and zero redundant CRC32C/Zstd work.
	if dir.IsInlineSingle(wordIdx) || dir.HasListsLoaded(wordIdx) {
		out, err := dir.AppendListU16(wordIdx, dst)
		if err != nil {
			return dst, ErrSidecarInvalid
		}

		return out, nil
	}

	st, ok := ix.ColStats(vblockIdx, colID)
	if !ok || st.Flags&StatHasWordIndex == 0 || st.WordListsLen == 0 {
		return dst, ErrSidecarInvalid
	}
	absListsOff := ix.hot.Region3Off + st.WordListsOff

	sec := dir.WordSection(wordIdx)
	secOff, secLen, ok := dir.ListSectionRange(sec)
	if !ok || uint64(secOff)+uint64(secLen) > uint64(st.WordListsLen) {
		return dst, ErrSidecarInvalid
	}
	if err := ix.bindWordListSlice(ctx, dir, absListsOff+uint64(secOff), secLen); err != nil {
		return dst, err
	}
	if codesOff, codesLen, hasCodes := dir.CodesSectionRange(); hasCodes {
		if uint64(codesOff)+uint64(codesLen) > uint64(st.WordListsLen) {
			return dst, ErrSidecarInvalid
		}
		if err := ix.bindWordListSlice(ctx, dir, absListsOff+uint64(codesOff), codesLen); err != nil {
			return dst, err
		}
	}

	out, err := dir.AppendListU16(wordIdx, dst)
	if err != nil {
		if errors.Is(err, part.ErrCorrupt) {
			return dst, ErrSidecarInvalid
		}

		return dst, err
	}

	return out, nil
}

func (ix *Index) bindWordListSlice(ctx context.Context, dir *part.WordIndex, absOff uint64, length uint32) error {
	if ix.direct != nil {
		if absOff+uint64(length) > uint64(len(ix.direct)) {
			return ErrSidecarInvalid
		}
		if err := part.DecodeWordLists(dir, ix.direct[absOff:absOff+uint64(length)]); err != nil {
			return ErrSidecarInvalid
		}

		return nil
	}

	budget := ix.budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	var acct mem.Account
	acct.Init(budget, "lxidx.word_lists")
	defer acct.ReleaseAll()

	for attempt := range 2 {
		view, err := ix.src.PinRange(ctx, int64(absOff), int64(length))
		if err != nil {
			return err
		}
		if uint32(len(view.Data)) != length {
			view.Release()
			if attempt == 0 {
				if inv, ok := ix.src.(part.RangeInvalidator); ok {
					inv.InvalidateRange(int64(absOff), int64(length))

					continue
				}
			}

			return ErrSidecarInvalid
		}
		if err := acct.ReserveNow(int64(length)); err != nil {
			view.Release()

			return err
		}
		// Copy out so SectionView can be released safely before returning.
		cp := bytes.Clone(view.Data)
		view.Release()
		if err := part.DecodeWordLists(dir, cp); err != nil {
			if attempt == 0 {
				if inv, ok := ix.src.(part.RangeInvalidator); ok {
					inv.InvalidateRange(int64(absOff), int64(length))

					continue
				}
			}

			return ErrSidecarInvalid
		}

		return nil
	}

	return ErrSidecarInvalid
}

// ResolvePages resolves vblock-local uint16 row IDs to minimal Parquet PageSpans
// across leafCols using the HOTCACHE synthesized PageDir, expanding any
// FlagRowSpanPrev multi-page rows.
func (ix *Index) ResolvePages(vblockIdx int, localRows []uint16, leafCols []uint32) ([]PageSpan, error) {
	spans, _, err := ix.ResolvePagesInto(vblockIdx, localRows, leafCols, nil, nil)

	return spans, err
}

// ResolvePagesInto is the allocation-free variant of ResolvePages reusing
// caller-supplied dstSpans and dstPages scratch slices (0 allocs/op on steady state).
func (ix *Index) ResolvePagesInto(
	vblockIdx int,
	localRows []uint16,
	leafCols []uint32,
	dstSpans []PageSpan,
	dstPages []PageLocation,
) ([]PageSpan, []PageLocation, error) {
	if vblockIdx < 0 || vblockIdx >= len(ix.hot.VBlocks) {
		return dstSpans[:0], dstPages[:0], fmt.Errorf("%w: vblock index %d out of range", ErrSidecarInvalid, vblockIdx)
	}
	vb := &ix.hot.VBlocks[vblockIdx]
	for _, r := range localRows {
		if uint32(r) >= vb.Rows {
			return dstSpans[:0], dstPages[:0], fmt.Errorf("%w: local row %d >= vblock rows %d", ErrSidecarInvalid, r, vb.Rows)
		}
	}
	if ix.hot.PageDir == nil {
		return dstSpans[:0], dstPages[:0], nil
	}

	return ix.hot.PageDir.ResolveRowsInto(vb.RowGroupIdx, vb.RGRowOffset, localRows, leafCols, dstSpans, dstPages)
}
