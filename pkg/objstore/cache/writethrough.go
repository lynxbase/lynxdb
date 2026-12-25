package cache

import (
	"cmp"
	"context"
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"slices"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// SectionClass labels a contiguous byte span [Offset, Offset+Length) of an
// immutable object with its cache PriorityClass for write-through warming and
// TieredReader range classification.
type SectionClass struct {
	Offset int64
	Length int64
	Class  objstore.PriorityClass
}

// WriteThroughMetricsSnapshot captures cumulative L2 NVMe write-through admitted
// and dropped byte totals (#409).
type WriteThroughMetricsSnapshot struct {
	AdmittedBytes int64
	DroppedBytes  int64
}

// WriteThroughMetrics returns an atomic snapshot of write-through byte counters
// on l2 (zero when l2 is nil).
func WriteThroughMetrics(l2 *NVMeCache) WriteThroughMetricsSnapshot {
	if l2 == nil {
		return WriteThroughMetricsSnapshot{}
	}
	return WriteThroughMetricsSnapshot{
		AdmittedBytes: l2.wtAdmittedBytes.Load(),
		DroppedBytes:  l2.wtDroppedBytes.Load(),
	}
}

var (
	wtBufPool   mem.AlignedPool
	lxptZstdDec *zstd.Decoder
	lxptZstdMu  sync.Once
)

func getLXPTZstdDecoder() *zstd.Decoder {
	lxptZstdMu.Do(func() {
		lxptZstdDec, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	})
	return lxptZstdDec
}

// AdmitLocalFile warms L1 (Metadata + Index) and L2 NVMe (Metadata + Index ->
// Stream A; Columnar + TextBlob -> Stream B) from a local immutable part file
// using strictly non-blocking backpressure so flush/merge S3 commits are never
// delayed when L2 staging queues are saturated or disk headroom is tight.
//
// When len(ranges) == 0, AdmitLocalFile inspects the trailing bytes of path and
// classifies LXPT v1 sections automatically.
func AdmitLocalFile(
	ctx context.Context,
	l1 *L1Cache,
	l2 *NVMeCache,
	meta objstore.ObjectMeta,
	path string,
	ranges []SectionClass,
) {
	if (l1 == nil && l2 == nil) || path == "" {
		return
	}
	if ctx != nil && ctx.Err() != nil {
		return
	}

	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()

	size := meta.Size
	if size <= 0 {
		info, err := f.Stat()
		if err != nil || info.Size() <= 0 {
			return
		}
		size = info.Size()
	}

	sections := normalizeSectionClasses(ranges, size)
	if len(sections) == 0 {
		sections = extractSectionsFromFile(f, size)
	}
	if len(sections) == 0 {
		sections = []SectionClass{{Offset: 0, Length: size, Class: objstore.ClassColumnar}}
	}

	objIDLo, objIDHi := ComputeObjID("", meta.Key, meta.ETag)

	abuf, err := wtBufPool.Get(context.Background(), DataSlotBytes, "")
	if err != nil {
		return
	}
	defer wtBufPool.Put(abuf)

	var snapScratch [64]objstore.ByteRange
	for _, sc := range sections {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		aligned := objstore.SnapToBlocks(
			[]objstore.ByteRange{{Offset: sc.Offset, Length: sc.Length}},
			size,
			sc.Class,
			snapScratch[:0],
		)
		for _, blk := range aligned {
			if ctx != nil && ctx.Err() != nil {
				return
			}
			buf := abuf.Bytes[:blk.Length]
			if _, rerr := f.ReadAt(buf, blk.Offset); rerr != nil && rerr != io.EOF {
				return
			}
			key := NewBlockKey(objIDLo, objIDHi, uint64(blk.Offset), uint32(blk.Length), sc.Class)
			admitWriteThroughBlock(l1, l2, key, buf)
		}
	}
}

// AdmitFromReader streams an immutable object sequentially from src in 256 KiB
// aligned windows, warming L1 (Metadata + Index) and L2 NVMe (Stream A + B) in
// a single forward pass with zero seeks and strictly non-blocking backpressure.
//
// Even when Stream B staging is saturated and drops data blocks, AdmitFromReader
// continues draining src so tee/pipe uploaders never stall and trailing
// ClassMetadata/ClassIndex blocks at EOF still warm L1 and L2 Stream A.
func AdmitFromReader(
	ctx context.Context,
	l1 *L1Cache,
	l2 *NVMeCache,
	meta objstore.ObjectMeta,
	src io.Reader,
	ranges []SectionClass,
) {
	if src == nil || (l1 == nil && l2 == nil && len(ranges) == 0) {
		if src != nil {
			_, _ = io.Copy(io.Discard, src)
		}
		return
	}

	abuf, err := wtBufPool.Get(context.Background(), DataSlotBytes, "")
	if err != nil {
		_, _ = io.Copy(io.Discard, src)
		return
	}
	defer wtBufPool.Put(abuf)

	objIDLo, objIDHi := ComputeObjID("", meta.Key, meta.ETag)
	sections := normalizeSectionClasses(ranges, meta.Size)

	winStart := int64(0)
	for {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		wantWin := DataSlotBytes
		if meta.Size > 0 {
			rem := meta.Size - winStart
			if rem <= 0 {
				return
			}
			if rem < int64(wantWin) {
				wantWin = int(rem)
			}
		}

		n, rerr := io.ReadFull(src, abuf.Bytes[:wantWin])
		if n == 0 {
			return
		}
		winEnd := winStart + int64(n)
		winData := abuf.Bytes[:n]

		if len(sections) == 0 {
			key := NewBlockKey(objIDLo, objIDHi, uint64(winStart), uint32(n), objstore.ClassColumnar)
			admitWriteThroughBlock(l1, l2, key, winData)
		} else {
			// 1. Admit any 256 KiB Data classes (ClassTextBlob, ClassColumnar) overlapping [winStart, winEnd).
			dataMask := classesInSpanMask(sections, winStart, winEnd) & ((1 << objstore.ClassTextBlob) | (1 << objstore.ClassColumnar))
			for cls := objstore.ClassTextBlob; cls <= objstore.ClassColumnar; cls++ {
				if dataMask&(1<<cls) != 0 {
					key := NewBlockKey(objIDLo, objIDHi, uint64(winStart), uint32(n), cls)
					admitWriteThroughBlock(l1, l2, key, winData)
				}
			}
			// 2. Admit any 64 KiB Hot/Control classes (ClassIndex, ClassMetadata) overlapping each 64 KiB sub-block.
			for subOff := int64(0); subOff < int64(n); subOff += MetaSlotBytes {
				subStart := winStart + subOff
				subLen := min(int64(MetaSlotBytes), int64(n)-subOff)
				subEnd := subStart + subLen
				hotMask := classesInSpanMask(sections, subStart, subEnd) & ((1 << objstore.ClassIndex) | (1 << objstore.ClassMetadata))
				for cls := objstore.ClassIndex; cls <= objstore.ClassMetadata; cls++ {
					if hotMask&(1<<cls) != 0 {
						key := NewBlockKey(objIDLo, objIDHi, uint64(subStart), uint32(subLen), cls)
						admitWriteThroughBlock(l1, l2, key, winData[subOff:subOff+subLen])
					}
				}
			}
		}

		winStart = winEnd
		if rerr != nil {
			return
		}
	}
}

func admitWriteThroughBlock(l1 *L1Cache, l2 *NVMeCache, key BlockKey, data []byte) {
	promoted := false
	if l2 != nil {
		_, promoted = l2.TryAdmitWriteThrough(key, data)
	}
	if l1 != nil && IsHotControlClass(key.Class) {
		h, _ := l1.Admit(key, data, promoted)
		h.Release()
	}
}

func normalizeSectionClasses(in []SectionClass, size int64) []SectionClass {
	if len(in) == 0 {
		return nil
	}
	out := make([]SectionClass, 0, len(in))
	for _, sc := range in {
		if sc.Offset < 0 || sc.Length <= 0 || sc.Class > objstore.PriorityClass(3) {
			continue
		}
		off := sc.Offset
		length := sc.Length
		if size > 0 {
			if off >= size {
				continue
			}
			if length > size-off {
				length = size - off
			}
		}
		if length > 0 {
			out = append(out, SectionClass{Offset: off, Length: length, Class: sc.Class})
		}
	}
	slices.SortFunc(out, func(a, b SectionClass) int {
		if a.Offset != b.Offset {
			return cmp.Compare(a.Offset, b.Offset)
		}
		return cmp.Compare(b.Class, a.Class)
	})
	return out
}

func classesInSpanMask(sections []SectionClass, start, end int64) uint8 {
	var mask uint8
	lo, hi := 0, len(sections)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if sections[mid].Offset+sections[mid].Length <= start {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	for i := lo; i < len(sections); i++ {
		sc := sections[i]
		if sc.Offset >= end {
			break
		}
		if sc.Offset+sc.Length <= start {
			continue
		}
		if sc.Class <= objstore.ClassMetadata {
			mask |= 1 << sc.Class
		}
	}
	return mask
}

func dominantClassInSpan(sections []SectionClass, start, end int64, wantHot bool) (objstore.PriorityClass, bool) {
	found := false
	var best objstore.PriorityClass
	// Binary search first section whose end > start.
	lo, hi := 0, len(sections)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if sections[mid].Offset+sections[mid].Length <= start {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	for i := lo; i < len(sections); i++ {
		sc := sections[i]
		if sc.Offset >= end {
			break
		}
		if sc.Offset+sc.Length <= start {
			continue
		}
		if IsHotControlClass(sc.Class) != wantHot {
			continue
		}
		if !found || sc.Class > best {
			best = sc.Class
			found = true
		}
	}
	return best, found
}

// --- Automatic LXPT v1 Section Layout Extraction ---

const (
	lxptMagic                  uint32 = 0x5450584c // "LXPT"
	lxptVersion                uint32 = 1
	lxptHeaderBytes                   = 8
	lxptTrailerBytes                  = 64
	lxptSecFilters             uint16 = 0x0004
	lxptSecTotals              uint16 = 0x0005
	lxptSecDictionaries        uint16 = 0x0008
	lxptSecBlobTier            uint16 = 0x000E
	lxptFlagZstd               uint16 = 1 << 1
	lxptIncompatPartDict       uint64 = 1 << 0
	lxptIncompatGroupWordIndex uint64 = 1 << 3
	lxptIncompatBlobTier       uint64 = 1 << 10
)

func extractSectionsFromFile(f *os.File, totalSize int64) []SectionClass {
	if totalSize < lxptHeaderBytes+lxptTrailerBytes {
		return nil
	}
	var tr [lxptTrailerBytes]byte
	if _, err := f.ReadAt(tr[:], totalSize-lxptTrailerBytes); err != nil {
		return nil
	}
	footerOff, footerLen, _, ok := parseLXPTTrailer(tr[:], uint64(totalSize))
	if !ok {
		return nil
	}
	tailLen := totalSize - int64(footerOff)
	if tailLen <= lxptTrailerBytes || tailLen > 32<<20 {
		return nil
	}
	tail := make([]byte, tailLen)
	if _, err := f.ReadAt(tail, int64(footerOff)); err != nil {
		return nil
	}
	_ = footerLen
	sections, ok := ExtractLXPTSections(tail, int64(footerOff), totalSize)
	if !ok {
		return nil
	}
	return sections
}

func parseLXPTTrailer(tr []byte, totalSize uint64) (footerOff, footerLen, incompat uint64, ok bool) {
	if len(tr) != lxptTrailerBytes || totalSize < lxptHeaderBytes+lxptTrailerBytes {
		return 0, 0, 0, false
	}
	if binary.LittleEndian.Uint32(tr[60:64]) != lxptMagic ||
		binary.LittleEndian.Uint32(tr[56:60]) != lxptVersion ||
		binary.LittleEndian.Uint16(tr[48:50]) != lxptTrailerBytes {
		return 0, 0, 0, false
	}
	crc := crc32.Checksum(tr[0:44], crc32cTable)
	crc = crc32.Update(crc, crc32cTable, tr[48:64])
	if crc != binary.LittleEndian.Uint32(tr[44:48]) {
		return 0, 0, 0, false
	}
	footerOff = binary.LittleEndian.Uint64(tr[0:8])
	footerLen = binary.LittleEndian.Uint64(tr[8:16])
	incompat = binary.LittleEndian.Uint64(tr[32:40])
	limit := totalSize - lxptTrailerBytes
	if footerOff < lxptHeaderBytes || footerOff > limit || footerLen != limit-footerOff {
		return 0, 0, 0, false
	}
	return footerOff, footerLen, incompat, true
}

// ExtractLXPTSections parses the trailing slice [tailOff, totalSize) of an
// LXPT v1 part file into sorted disjoint SectionClass intervals covering
// ClassMetadata (header + block dirs + recent + footer + trailer), ClassIndex
// (filter stripes + group word indexes + part dictionaries), and ClassColumnar
// (block column chunks).
func ExtractLXPTSections(tail []byte, tailOff, totalSize int64) ([]SectionClass, bool) {
	if tailOff < 0 || totalSize < lxptHeaderBytes+lxptTrailerBytes ||
		int64(len(tail)) < lxptTrailerBytes || tailOff+int64(len(tail)) != totalSize {
		return nil, false
	}
	tr := tail[len(tail)-lxptTrailerBytes:]
	footerOff, footerLen, incompat, ok := parseLXPTTrailer(tr, uint64(totalSize))
	if !ok || int64(footerOff) < tailOff {
		return nil, false
	}

	relFooter := int64(footerOff) - tailOff
	footer := tail[relFooter : relFooter+int64(footerLen)]
	wantFooterCRC := binary.LittleEndian.Uint32(tr[40:44])
	if crc32.Checksum(footer, crc32cTable) != wantFooterCRC || len(footer) < 4 {
		return nil, false
	}

	secCount := int(binary.LittleEndian.Uint16(footer[0:2]))
	if binary.LittleEndian.Uint16(footer[2:4]) != 0 || 4+secCount*16 > len(footer) {
		return nil, false
	}

	decodeTLV := func(flags uint16, off, storedLen, rawLen uint32) ([]byte, bool) {
		if uint64(off)+uint64(storedLen) > uint64(len(footer)) {
			return nil, false
		}
		raw := footer[off : off+storedLen]
		if flags&lxptFlagZstd == 0 {
			return raw, rawLen == storedLen
		}
		if rawLen > 64<<20 {
			return nil, false
		}
		dec := getLXPTZstdDecoder()
		if dec == nil {
			return nil, false
		}
		out, err := dec.DecodeAll(raw, make([]byte, 0, rawLen))
		return out, err == nil && uint32(len(out)) == rawLen
	}

	var (
		dirsOff        uint64
		hasTotals      bool
		specialRegions []SectionClass
		minDictOff     uint64 = ^uint64(0)
	)

	for i := range secCount {
		ent := footer[4+i*16 : 4+(i+1)*16]
		id := binary.LittleEndian.Uint16(ent[0:2])
		flags := binary.LittleEndian.Uint16(ent[2:4])
		off := binary.LittleEndian.Uint32(ent[4:8])
		storedLen := binary.LittleEndian.Uint32(ent[8:12])
		rawLen := binary.LittleEndian.Uint32(ent[12:16])

		switch id {
		case lxptSecTotals:
			payload, ok := decodeTLV(flags, off, storedLen, rawLen)
			if !ok {
				return nil, false
			}
			var r lxptVarReader
			r.buf = payload
			_ = r.uvarint() // Rows
			_ = r.uvarint() // RawBytes
			_ = r.uvarint() // MinTime
			_ = r.uvarint() // MaxTime
			dirsOff = r.uvarint()
			_ = r.uvarint() // dirsLen
			if r.bad || dirsOff < lxptHeaderBytes || dirsOff > footerOff {
				return nil, false
			}
			hasTotals = true

		case lxptSecFilters:
			payload, ok := decodeTLV(flags, off, storedLen, rawLen)
			if !ok {
				continue
			}
			var r lxptVarReader
			r.buf = payload
			nFilters := r.uvarint()
			nGroups := r.uvarint()
			if r.bad || nFilters > uint64(len(payload))/16 {
				continue
			}
			_ = r.take(nFilters * 16)
			hasGroupWI := incompat&lxptIncompatGroupWordIndex != 0
			gSize := uint64(20)
			if hasGroupWI {
				gSize = 52
			}
			gBytes := r.take(nGroups * gSize)
			if r.bad {
				continue
			}
			for g := uint64(0); g < nGroups; g++ {
				ge := gBytes[g*gSize:]
				gStart := binary.LittleEndian.Uint64(ge[0:8])
				gLen := binary.LittleEndian.Uint64(ge[8:16])
				gEnd := gStart + gLen
				if hasGroupWI {
					wDirsOff := binary.LittleEndian.Uint64(ge[20:28])
					wDirsLen := binary.LittleEndian.Uint64(ge[28:36])
					wListsOff := binary.LittleEndian.Uint64(ge[36:44])
					wListsLen := binary.LittleEndian.Uint64(ge[44:52])
					if wDirsLen > 0 && wDirsOff == gEnd {
						gEnd = wListsOff + wListsLen
					}
				}
				if gLen > 0 && gEnd <= footerOff {
					specialRegions = append(specialRegions, SectionClass{
						Offset: int64(gStart),
						Length: int64(gEnd - gStart),
						Class:  objstore.ClassIndex,
					})
				}
			}

		case lxptSecDictionaries:
			if incompat&lxptIncompatPartDict == 0 {
				continue
			}
			payload, ok := decodeTLV(flags, off, storedLen, rawLen)
			if !ok {
				continue
			}
			var r lxptVarReader
			r.buf = payload
			nDicts := r.uvarint()
			if !r.bad && nDicts > 0 {
				_ = r.uvarint() // id
				_ = r.uvarint() // codes
				_ = r.uvarint() // stored
				_ = r.uvarint() // values
				_ = r.uvarint() // flat
				firstOff := r.uvarint()
				if !r.bad && firstOff >= lxptHeaderBytes && firstOff < footerOff {
					minDictOff = firstOff
				}
			}

		case lxptSecBlobTier:
			if incompat&lxptIncompatBlobTier == 0 {
				continue
			}
			payload, ok := decodeTLV(flags, off, storedLen, rawLen)
			if !ok || len(payload) < 2 || payload[0] != 1 || payload[1]&1 == 0 {
				continue
			}
			var r lxptVarReader
			r.buf = payload[2:]
			coldOff := r.uvarint()
			coldLen := r.uvarint()
			if !r.bad && coldLen > 0 && coldOff >= lxptHeaderBytes && coldOff <= footerOff && coldLen <= footerOff-coldOff {
				specialRegions = append(specialRegions, SectionClass{
					Offset: int64(coldOff),
					Length: int64(coldLen),
					Class:  objstore.ClassTextBlob,
				})
			}
		}
	}

	if !hasTotals {
		return nil, false
	}

	metaStart := dirsOff
	if minDictOff < dirsOff {
		specialRegions = append(specialRegions, SectionClass{
			Offset: int64(minDictOff),
			Length: int64(dirsOff - minDictOff),
			Class:  objstore.ClassIndex,
		})
	}
	slices.SortFunc(specialRegions, func(a, b SectionClass) int {
		return cmp.Compare(a.Offset, b.Offset)
	})

	var out []SectionClass
	out = append(out, SectionClass{Offset: 0, Length: lxptHeaderBytes, Class: objstore.ClassMetadata})

	cursor := uint64(lxptHeaderBytes)
	for _, sr := range specialRegions {
		start := max(cursor, uint64(sr.Offset))
		end := min(metaStart, uint64(sr.Offset+sr.Length))
		if end <= start {
			continue
		}
		if start > cursor {
			out = append(out, SectionClass{
				Offset: int64(cursor),
				Length: int64(start - cursor),
				Class:  objstore.ClassColumnar,
			})
		}
		out = append(out, SectionClass{
			Offset: int64(start),
			Length: int64(end - start),
			Class:  sr.Class,
		})
		cursor = end
	}
	if cursor < metaStart {
		out = append(out, SectionClass{
			Offset: int64(cursor),
			Length: int64(metaStart - cursor),
			Class:  objstore.ClassColumnar,
		})
	}
	if uint64(totalSize) > metaStart {
		out = append(out, SectionClass{
			Offset: int64(metaStart),
			Length: totalSize - int64(metaStart),
			Class:  objstore.ClassMetadata,
		})
	}

	return out, true
}

type lxptVarReader struct {
	buf []byte
	bad bool
}

func (r *lxptVarReader) uvarint() uint64 {
	v, n := binary.Uvarint(r.buf)
	if n <= 0 {
		r.bad = true
		return 0
	}
	r.buf = r.buf[n:]
	return v
}

func (r *lxptVarReader) take(n uint64) []byte {
	if n > uint64(len(r.buf)) {
		r.bad = true
		return nil
	}
	out := r.buf[:n]
	r.buf = r.buf[n:]
	return out
}
