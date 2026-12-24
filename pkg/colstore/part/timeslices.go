package part

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"math"
	"slices"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// timeSliceVersion is the version byte of SEC_TIME_SLICES.
	timeSliceVersion = 1
	// timeSliceCRCSize is the trailing CRC32C size of each minute slice.
	timeSliceCRCSize = 4
	// maxTimeSliceMinutes caps distinct populated minutes in a part (~368 days,
	// comfortably covering maxPartition = 366d at 1-minute resolution).
	maxTimeSliceMinutes = 530_000
	// maxTimeSlicesBodyBytes caps the uncompressed time_slices body per part.
	maxTimeSlicesBodyBytes = 64 << 20
	// minuteNanos is one UTC minute in nanoseconds.
	minuteNanos int64 = 60_000_000_000
	// secondNanos is one second in nanoseconds.
	secondNanos int64 = 1_000_000_000
)

// BlockTimeBound holds a block's 1-second-clamped time bounds and row count
// inside a query time window, derived from the part's minute time slices.
type BlockTimeBound struct {
	First int64
	Last  int64
	Rows  uint32
	// Exact is true when every contributing minute slice entry for this block
	// lay completely inside [lo, hi], so Rows is exact without decoding _time.
	Exact bool
}

// WindowBlocksBuf holds reusable per-block time window bounds populated by
// Part.WindowBlocks. A generation stamp avoids clearing the entire slice
// between parts.
type WindowBlocksBuf struct {
	Bounds  []BlockTimeBound
	seenGen []uint32
	gen     uint32
}

// Has reports whether block blk has at least one row overlapping the window
// of the most recent WindowBlocks call on b.
func (b *WindowBlocksBuf) Has(blk int) bool {
	return uint(blk) < uint(len(b.seenGen)) && b.seenGen[blk] == b.gen
}

// At returns the bounds for block blk (valid when b.Has(blk) is true).
func (b *WindowBlocksBuf) At(blk int) BlockTimeBound {
	return b.Bounds[blk]
}

func (b *WindowBlocksBuf) nextGen(numBlocks int) uint32 {
	if cap(b.Bounds) < numBlocks {
		b.Bounds = make([]BlockTimeBound, numBlocks)
		b.seenGen = make([]uint32, numBlocks)
		b.gen = 1

		return 1
	}
	b.Bounds = b.Bounds[:numBlocks]
	b.seenGen = b.seenGen[:numBlocks]
	b.gen++
	if b.gen == 0 {
		clear(b.seenGen)
		b.gen = 1
	}

	return b.gen
}

// timeSlicesDir is the lazily decoded SEC_TIME_SLICES footer directory.
type timeSlicesDir struct {
	bodyOff    uint64
	bodyLen    uint64
	baseMinute int64
	// relMin stores minute[k] - baseMinute when the span fits in uint32
	// (~8,171 years); otherwise absMin holds full int64 minutes.
	relMin     []uint32
	absMin     []int64
	offsets    []uint32 // len = numMinutes + 1, offsets[numMinutes] == bodyLen
	minuteRows []uint32
	sound      []atomic.Uint64
	advised    []atomic.Uint64
}

func (d *timeSlicesDir) numMinutes() int {
	return len(d.minuteRows)
}

func (d *timeSlicesDir) minuteAt(idx int) int64 {
	if d.absMin != nil {
		return d.absMin[idx]
	}

	return d.baseMinute + int64(d.relMin[idx])
}

// sliceRange returns the half-open slice index range [s0, s1) covering UTC
// minutes [loMin, hiMin] inclusive.
func (d *timeSlicesDir) sliceRange(loMin, hiMin int64) (s0, s1 int) {
	m := d.numMinutes()
	if m == 0 || loMin > hiMin {
		return 0, 0
	}
	if d.absMin == nil {
		first := d.baseMinute
		last := first + int64(d.relMin[m-1])
		if hiMin < first || loMin > last {
			return 0, 0
		}
		if loMin <= first {
			s0 = 0
		} else {
			target := uint32(loMin - first)
			lo, hi := 0, m
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if d.relMin[mid] < target {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			s0 = lo
		}
		if hiMin >= last {
			s1 = m
		} else {
			target := uint32(hiMin - first)
			lo, hi := s0, m
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if d.relMin[mid] <= target {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			s1 = lo
		}

		return s0, s1
	}
	first, last := d.absMin[0], d.absMin[m-1]
	if hiMin < first || loMin > last {
		return 0, 0
	}
	if loMin <= first {
		s0 = 0
	} else {
		lo, hi := 0, m
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if d.absMin[mid] < loMin {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		s0 = lo
	}
	if hiMin >= last {
		s1 = m
	} else {
		lo, hi := s0, m
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if d.absMin[mid] <= hiMin {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		s1 = lo
	}

	return s0, s1
}

// appendTimeSliceEntry appends one (blockDelta, rows, minSec, maxSec) entry
// to dst using the compact 1..3 byte rows/seconds packing.
func appendTimeSliceEntry(dst []byte, blockDelta, rows uint32, minSec, maxSec uint8) []byte {
	dst = binary.AppendUvarint(dst, uint64(blockDelta))

	return appendTimeSlicePayload(dst, rows, minSec, maxSec)
}

func appendTimeSlicePayload(dst []byte, rows uint32, minSec, maxSec uint8) []byte {
	if minSec == maxSec {
		switch rows {
		case 1:
			return append(dst, minSec)
		case 2:
			return append(dst, 0x40|minSec)
		default:
			dst = append(dst, 0x80|minSec)

			return binary.AppendUvarint(dst, uint64(rows-3))
		}
	}
	dst = append(dst, 0xC0|minSec)
	switch rows {
	case 2:
		return append(dst, maxSec)
	case 3:
		return append(dst, 0x40|maxSec)
	case 4:
		return append(dst, 0x80|maxSec)
	default:
		dst = append(dst, 0xC0|maxSec)

		return binary.AppendUvarint(dst, uint64(rows-5))
	}
}

func timeSlicePayloadLen(rows uint32, minSec, maxSec uint8) int {
	if minSec == maxSec {
		if rows <= 2 {
			return 1
		}

		return 1 + uvarintLen(uint64(rows-3))
	}
	if rows <= 4 {
		return 2
	}

	return 2 + uvarintLen(uint64(rows-5))
}

func timeSliceEntryLen(blockDelta, rows uint32, minSec, maxSec uint8) int {
	return uvarintLen(uint64(blockDelta)) + timeSlicePayloadLen(rows, minSec, maxSec)
}

// decodeTimeSlicePayload reads (rows, minSec, maxSec) from buf[pos:] and
// returns the updated offset, or ok=false if corrupt. The 1-byte rows=1/2
// fast path stays below Go's inlining budget.
func decodeTimeSlicePayload(buf []byte, pos int) (rows uint32, minSec, maxSec uint8, next int, ok bool) {
	if uint(pos) >= uint(len(buf)) {
		return 0, 0, 0, pos, false
	}
	b0 := buf[pos]
	if b0 < 0x80 {
		sec := b0 & 0x3F
		if sec >= 60 {
			return 0, 0, 0, pos, false
		}

		return uint32(b0>>6) + 1, sec, sec, pos + 1, true
	}

	return decodeTimeSlicePayloadMulti(buf, pos, b0)
}

func decodeTimeSlicePayloadMulti(buf []byte, pos int, b0 byte) (rows uint32, minSec, maxSec uint8, next int, ok bool) {
	pos++
	minSec = b0 & 0x3F
	if minSec >= 60 {
		return 0, 0, 0, pos, false
	}
	if b0 < 0xC0 {
		if uint(pos) < uint(len(buf)) && buf[pos] < 0x80 {
			return uint32(buf[pos]) + 3, minSec, minSec, pos + 1, true
		}
		v, n := binary.Uvarint(buf[pos:])
		if n <= 0 || v > math.MaxUint32-3 {
			return 0, 0, 0, pos, false
		}

		return uint32(v) + 3, minSec, minSec, pos + n, true
	}
	if uint(pos) >= uint(len(buf)) {
		return 0, 0, 0, pos, false
	}
	b1 := buf[pos]
	pos++
	maxSec = b1 & 0x3F
	if maxSec >= 60 || maxSec <= minSec {
		return 0, 0, 0, pos, false
	}
	switch b1 >> 6 {
	case 0:
		return 2, minSec, maxSec, pos, true
	case 1:
		return 3, minSec, maxSec, pos, true
	case 2:
		return 4, minSec, maxSec, pos, true
	default:
		if uint(pos) < uint(len(buf)) && buf[pos] < 0x80 {
			return uint32(buf[pos]) + 5, minSec, maxSec, pos + 1, true
		}
		v, n := binary.Uvarint(buf[pos:])
		if n <= 0 || v > math.MaxUint32-5 {
			return 0, 0, 0, pos, false
		}

		return uint32(v) + 5, minSec, maxSec, pos + n, true
	}
}

// ensureTimeSlices lazily decompresses (if Zstd-compressed) and parses
// SEC_TIME_SLICES at most once across concurrent readers.
func (p *Part) ensureTimeSlices() error {
	if p.timeSlicesRaw == nil {
		return nil
	}
	p.timeSlicesOnce.Do(func() {
		section := p.timeSlicesRaw
		var reserved int64
		if p.timeSlicesZstd {
			if uint64(p.timeSlicesRawLen) > maxFooterSectionBytes {
				p.timeSlicesErr = ErrCorrupt

				return
			}
			if p.memBudget != nil {
				if err := p.memBudget.Reserve(int64(p.timeSlicesRawLen), "part.time_slices"); err != nil {
					p.timeSlicesErr = err

					return
				}
				reserved = int64(p.timeSlicesRawLen)
			}
			codecs()
			out, derr := decoder.DecodeAll(p.timeSlicesRaw, make([]byte, 0, p.timeSlicesRawLen))
			if derr != nil || uint64(len(out)) != uint64(p.timeSlicesRawLen) {
				if reserved > 0 {
					p.memBudget.Release(reserved)
				}
				p.timeSlicesErr = ErrCorrupt

				return
			}
			section = out
		}
		dir, ok := p.parseTimeSlices(section)
		if reserved > 0 {
			// The raw decompressed byte buffer is discarded after parsing into dir.
			p.memBudget.Release(reserved)
		}
		if !ok {
			p.timeSlicesErr = ErrCorrupt

			return
		}
		p.timeSlices.Store(dir)
	})

	return p.timeSlicesErr
}

func (p *Part) parseTimeSlices(section []byte) (*timeSlicesDir, bool) {
	if len(section) < 1 || section[0] != timeSliceVersion {
		return nil, false
	}
	r := reader{buf: section[1:]}
	bodyOff := r.uvarint()
	bodyLen := r.uvarint()
	numMin := r.uvarint()
	firstMin := unzigzag(r.uvarint())
	if r.bad || numMin == 0 || numMin > maxTimeSliceMinutes || bodyLen > maxTimeSlicesBodyBytes {
		return nil, false
	}
	dirsOff := uint64(p.dirsOff)
	if bodyOff < headerSize || bodyOff > dirsOff || bodyLen > dirsOff-bodyOff {
		return nil, false
	}
	const minMinute = math.MinInt64 / minuteNanos
	const maxMinute = math.MaxInt64/minuteNanos - 1
	if firstMin < minMinute || firstMin > maxMinute {
		return nil, false
	}
	if p.Rows > 0 && firstMin != floorDiv(p.MinTime, minuteNanos) {
		return nil, false
	}

	m := int(numMin)
	offsets := make([]uint32, m+1)
	minuteRows := make([]uint32, m)
	relMin := make([]uint32, m)
	var absMin []int64

	curMin := firstMin
	var totalRows uint64
	var curOff uint64
	for i := range m {
		delta := r.uvarint()
		sLen := r.uvarint()
		rows := r.uvarint()
		if r.bad || (delta == 0) != (i == 0) || sLen <= timeSliceCRCSize || rows == 0 || rows > math.MaxUint32 {
			return nil, false
		}
		if delta > uint64(maxMinute-curMin) {
			return nil, false
		}
		curMin += int64(delta)
		if absMin == nil {
			diff := uint64(curMin - firstMin)
			if diff <= math.MaxUint32 {
				relMin[i] = uint32(diff)
			} else {
				absMin = make([]int64, m)
				for j := range i {
					absMin[j] = firstMin + int64(relMin[j])
				}
				absMin[i] = curMin
				relMin = nil
			}
		} else {
			absMin[i] = curMin
		}
		if sLen > bodyLen-curOff {
			return nil, false
		}
		offsets[i] = uint32(curOff)
		curOff += sLen
		minuteRows[i] = uint32(rows)
		totalRows += rows
	}
	if r.bad || len(r.buf) != 0 || curOff != bodyLen {
		return nil, false
	}
	if p.Rows > 0 && (totalRows != p.Rows || curMin != floorDiv(p.MaxTime, minuteNanos)) {
		return nil, false
	}
	offsets[m] = uint32(curOff)
	words := (m + 63) / 64

	return &timeSlicesDir{
		bodyOff:    bodyOff,
		bodyLen:    bodyLen,
		baseMinute: firstMin,
		relMin:     relMin,
		absMin:     absMin,
		offsets:    offsets,
		minuteRows: minuteRows,
		sound:      make([]atomic.Uint64, words),
		advised:    make([]atomic.Uint64, words),
	}, true
}

// HasTimeSlices reports whether the part carries a SEC_TIME_SLICES minute
// directory.
func (p *Part) HasTimeSlices() bool {
	return p.timeSlicesRaw != nil
}

// timeSliceWindowIndices maps [lo, hi] (nanoseconds, inclusive) to slice
// indices [s0, s1) after lazily decoding SEC_TIME_SLICES.
func (p *Part) timeSliceWindowIndices(lo, hi int64) (d *timeSlicesDir, s0, s1 int, ok bool) {
	if p.timeSlicesRaw == nil || lo > hi {
		return nil, 0, 0, false
	}
	if p.ensureTimeSlices() != nil {
		return nil, 0, 0, false
	}
	d = p.timeSlices.Load()
	if d == nil {
		return nil, 0, 0, false
	}
	loMin := floorDiv(lo, minuteNanos)
	hiMin := floorDiv(hi, minuteNanos)
	s0, s1 = d.sliceRange(loMin, hiMin)

	return d, s0, s1, true
}

// TimeSliceWindowInfo reports how many minute slices and body bytes overlap
// [lo, hi] (inclusive). ok is false when the part has no valid time_slices.
func (p *Part) TimeSliceWindowInfo(lo, hi int64) (slices int, bodyBytes int64, ok bool) {
	d, s0, s1, ok := p.timeSliceWindowIndices(lo, hi)
	if !ok {
		return 0, 0, false
	}
	if s0 >= s1 {
		return 0, 0, true
	}

	return s1 - s0, int64(d.offsets[s1] - d.offsets[s0]), true
}

// TimeSliceMinuteRows iterates every populated minute overlapping [lo, hi]
// using only the footer directory (zero body I/O). full is true when the
// entire UTC minute lies inside [lo, hi].
func (p *Part) TimeSliceMinuteRows(lo, hi int64, fn func(minute int64, rows uint32, full bool) bool) bool {
	d, s0, s1, ok := p.timeSliceWindowIndices(lo, hi)
	if !ok {
		return false
	}
	for s := s0; s < s1; s++ {
		m := d.minuteAt(s)
		mStart := m * minuteNanos
		mEnd := mStart + minuteNanos - 1
		if !fn(m, d.minuteRows[s], mStart >= lo && mEnd <= hi) {
			break
		}
	}

	return true
}

// readTimeSliceRange pins or slices the contiguous byte range covering slices
// [s0, s1) and returns the byte slice plus an optional release callback.
func (p *Part) readTimeSliceRange(ctx context.Context, d *timeSlicesDir, s0, s1 int) (raw []byte, baseOff uint32, release func(), err error) {
	startOff := d.offsets[s0]
	endOff := d.offsets[s1]
	spanLen := int(endOff - startOff)
	absOff := d.bodyOff + uint64(startOff)
	if p.blocks != nil {
		if absOff+uint64(spanLen) > uint64(len(p.blocks)) {
			return nil, 0, nil, ErrCorrupt
		}
		if p.readAhead != nil && spanLen >= minReadAhead {
			needAdvise := false
			for s := s0; s < s1; s++ {
				if d.advised[s>>6].Load()&(uint64(1)<<(uint(s)&63)) == 0 {
					needAdvise = true

					break
				}
			}
			if needAdvise {
				p.readAhead(int(absOff), spanLen)
				for s := s0; s < s1; s++ {
					d.advised[s>>6].Or(uint64(1) << (uint(s) & 63))
				}
			}
		}

		return p.blocks[absOff : absOff+uint64(spanLen)], startOff, nil, nil
	}
	if p.source == nil {
		return nil, 0, nil, ErrCorrupt
	}
	view, perr := p.source.PinRange(ctx, int64(absOff), int64(spanLen))
	if perr != nil {
		return nil, 0, nil, perr
	}
	if len(view.Data) != spanLen {
		view.Release()

		return nil, 0, nil, ErrCorrupt
	}

	return view.Data, startOff, view.Release, nil
}

// verifyTimeSlice checks the trailing CRC32C of slice s when not yet marked
// sound in d.sound.
func verifyTimeSlice(d *timeSlicesDir, s int, sliceBytes []byte) error {
	if len(sliceBytes) <= timeSliceCRCSize {
		return ErrCorrupt
	}
	bit := uint64(1) << (uint(s) & 63)
	word := &d.sound[s>>6]
	if word.Load()&bit != 0 {
		return nil
	}
	payloadEnd := len(sliceBytes) - timeSliceCRCSize
	want := binary.LittleEndian.Uint32(sliceBytes[payloadEnd:])
	if crc32.Checksum(sliceBytes[:payloadEnd], castagnoli) != want {
		return ErrCorrupt
	}
	word.Or(bit)

	return nil
}

// WindowBlocks populates dst with 1-second-clamped time bounds and row counts
// for every block that has at least one row overlapping [lo, hi] (inclusive).
// Returns (false, nil) when the part has no time_slices.
func (p *Part) WindowBlocks(ctx context.Context, lo, hi int64, dst *WindowBlocksBuf) (bool, error) {
	if p.timeSlicesRaw == nil {
		return false, nil
	}
	if err := p.ensureTimeSlices(); err != nil {
		return false, err
	}
	d := p.timeSlices.Load()
	if d == nil {
		return false, nil
	}
	numBlocks := p.NumBlocks()
	gen := dst.nextGen(numBlocks)
	if lo > hi || numBlocks == 0 {
		return true, nil
	}
	s0, s1 := d.sliceRange(floorDiv(lo, minuteNanos), floorDiv(hi, minuteNanos))
	if s0 >= s1 {
		return true, nil
	}
	raw, baseOff, release, err := p.readTimeSliceRange(ctx, d, s0, s1)
	if err != nil {
		return false, err
	}
	if release != nil {
		defer release()
	}

	bounds := dst.Bounds
	seenGen := dst.seenGen
	nBlk := uint64(numBlocks)
	for s := s0; s < s1; s++ {
		off := d.offsets[s] - baseOff
		end := d.offsets[s+1] - baseOff
		sliceBytes := raw[off:end]
		if err := verifyTimeSlice(d, s, sliceBytes); err != nil {
			return false, err
		}
		payload := sliceBytes[:len(sliceBytes)-timeSliceCRCSize]
		mStart := d.minuteAt(s) * minuteNanos
		mEnd := mStart + minuteNanos - 1
		interior := mStart >= lo && mEnd <= hi

		pos := 0
		var blk uint64
		first := true
		for pos < len(payload) {
			var delta uint64
			if b := payload[pos]; b < 0x80 {
				delta = uint64(b)
				pos++
			} else {
				var n int
				delta, n = binary.Uvarint(payload[pos:])
				if n <= 0 {
					return false, ErrCorrupt
				}
				pos += n
			}
			if !first && delta == 0 {
				return false, ErrCorrupt
			}
			if first {
				blk = delta
				first = false
			} else {
				if delta > nBlk-1-blk {
					return false, ErrCorrupt
				}
				blk += delta
			}
			if blk >= nBlk {
				return false, ErrCorrupt
			}
			var rows uint32
			var minSec, maxSec uint8
			if uint(pos) >= uint(len(payload)) {
				return false, ErrCorrupt
			}
			if b0 := payload[pos]; b0 < 0x80 {
				sec := b0 & 0x3F
				if sec >= 60 {
					return false, ErrCorrupt
				}
				rows = uint32(b0>>6) + 1
				minSec, maxSec = sec, sec
				pos++
			} else {
				var nextPos int
				var ok bool
				rows, minSec, maxSec, nextPos, ok = decodeTimeSlicePayloadMulti(payload, pos, b0)
				if !ok {
					return false, ErrCorrupt
				}
				pos = nextPos
			}
			eLo := mStart + int64(minSec)*secondNanos
			eHi := mStart + int64(maxSec+1)*secondNanos - 1
			if interior {
				if seenGen[blk] != gen {
					seenGen[blk] = gen
					bounds[blk] = BlockTimeBound{First: eLo, Last: eHi, Rows: rows, Exact: true}
				} else {
					b := &bounds[blk]
					if eLo < b.First {
						b.First = eLo
					}
					if eHi > b.Last {
						b.Last = eHi
					}
					b.Rows += rows
				}
			} else {
				if eHi < lo || eLo > hi {
					continue
				}
				exact := eLo >= lo && eHi <= hi
				cLo := max(eLo, lo)
				cHi := min(eHi, hi)
				if seenGen[blk] != gen {
					seenGen[blk] = gen
					bounds[blk] = BlockTimeBound{First: cLo, Last: cHi, Rows: rows, Exact: exact}
				} else {
					b := &bounds[blk]
					if cLo < b.First {
						b.First = cLo
					}
					if cHi > b.Last {
						b.Last = cHi
					}
					b.Rows += rows
					if !exact {
						b.Exact = false
					}
				}
			}
		}
		if first {
			return false, ErrCorrupt
		}
	}

	return true, nil
}

// ForEachTimeSlice streams every (minute, block, rows, minSec, maxSec) entry
// from minute slices overlapping [lo, hi] (inclusive). Returns (false, nil)
// when the part has no time_slices.
func (p *Part) ForEachTimeSlice(ctx context.Context, lo, hi int64, fn func(minute int64, blk uint32, rows uint32, minSec, maxSec uint8) bool) (bool, error) {
	if p.timeSlicesRaw == nil {
		return false, nil
	}
	if err := p.ensureTimeSlices(); err != nil {
		return false, err
	}
	d := p.timeSlices.Load()
	if d == nil {
		return false, nil
	}
	numBlocks := p.NumBlocks()
	if lo > hi || numBlocks == 0 {
		return true, nil
	}
	s0, s1 := d.sliceRange(floorDiv(lo, minuteNanos), floorDiv(hi, minuteNanos))
	if s0 >= s1 {
		return true, nil
	}
	raw, baseOff, release, err := p.readTimeSliceRange(ctx, d, s0, s1)
	if err != nil {
		return false, err
	}
	if release != nil {
		defer release()
	}

	nBlk := uint64(numBlocks)
	for s := s0; s < s1; s++ {
		off := d.offsets[s] - baseOff
		end := d.offsets[s+1] - baseOff
		sliceBytes := raw[off:end]
		if err := verifyTimeSlice(d, s, sliceBytes); err != nil {
			return false, err
		}
		payload := sliceBytes[:len(sliceBytes)-timeSliceCRCSize]
		m := d.minuteAt(s)
		pos := 0
		var blk uint64
		first := true
		for pos < len(payload) {
			var delta uint64
			if b := payload[pos]; b < 0x80 {
				delta = uint64(b)
				pos++
			} else {
				var n int
				delta, n = binary.Uvarint(payload[pos:])
				if n <= 0 {
					return false, ErrCorrupt
				}
				pos += n
			}
			if !first && delta == 0 {
				return false, ErrCorrupt
			}
			if first {
				blk = delta
				first = false
			} else {
				if delta > nBlk-1-blk {
					return false, ErrCorrupt
				}
				blk += delta
			}
			if blk >= nBlk {
				return false, ErrCorrupt
			}
			var rows uint32
			var minSec, maxSec uint8
			if uint(pos) >= uint(len(payload)) {
				return false, ErrCorrupt
			}
			if b0 := payload[pos]; b0 < 0x80 {
				sec := b0 & 0x3F
				if sec >= 60 {
					return false, ErrCorrupt
				}
				rows = uint32(b0>>6) + 1
				minSec, maxSec = sec, sec
				pos++
			} else {
				var nextPos int
				var ok bool
				rows, minSec, maxSec, nextPos, ok = decodeTimeSlicePayloadMulti(payload, pos, b0)
				if !ok {
					return false, ErrCorrupt
				}
				pos = nextPos
			}
			if !fn(m, uint32(blk), rows, minSec, maxSec) {
				return true, nil
			}
		}
		if first {
			return false, ErrCorrupt
		}
	}

	return true, nil
}

// --- Writer side ---

type copiedTimeSlice struct {
	src      *Part
	srcBlock uint32
	dstBlock uint32
}

type tsEntry struct {
	minute int64
	block  uint32
	rows   uint32
	minSec uint8
	maxSec uint8
}

type timeSliceWriter struct {
	disabled  bool
	buf       []byte
	copied    []copiedTimeSlice
	copiedRaw []tsEntry
	minMin    int64
	maxMin    int64
	hasRange  bool
	// Reusable scratch for single-pass minute+second extraction.
	secMin []uint8
	secMax []uint8
	wide   []tsWidePoint
}

type tsWidePoint struct {
	minute int64
	sec    uint8
}

func (ts *timeSliceWriter) reset() {
	ts.disabled = false
	ts.buf = ts.buf[:0]
	clear(ts.copied)
	ts.copied = ts.copied[:0]
	ts.copiedRaw = ts.copiedRaw[:0]
	ts.minMin, ts.maxMin, ts.hasRange = 0, 0, false
}

func (ts *timeSliceWriter) clearRefs() {
	clear(ts.copied[:cap(ts.copied)])
	ts.copied = ts.copied[:0]
}

func (ts *timeSliceWriter) capBytes() int {
	return cap(ts.buf) + cap(ts.secMin) + cap(ts.secMax) + 24*cap(ts.copied) + 24*cap(ts.copiedRaw) + 16*cap(ts.wide)
}

func (ts *timeSliceWriter) noteMinuteRange(loMin, hiMin int64) {
	if !ts.hasRange {
		ts.minMin, ts.maxMin, ts.hasRange = loMin, hiMin, true

		return
	}
	if loMin < ts.minMin {
		ts.minMin = loMin
	}
	if hiMin > ts.maxMin {
		ts.maxMin = hiMin
	}
}

// appendDenseBlock appends a block's non-empty minute buckets (already counted
// in rows/secMin/secMax starting at loMin) into ts.buf.
func (ts *timeSliceWriter) appendDenseBlock(blockIdx uint32, loMin int64, rows []uint32, secMin, secMax []uint8) {
	if ts.disabled {
		return
	}
	count := 0
	firstIdx := -1
	lastIdx := -1
	for k, n := range rows {
		if n != 0 {
			if firstIdx < 0 {
				firstIdx = k
			}
			lastIdx = k
			count++
		}
	}
	if count == 0 {
		return
	}
	firstMin := loMin + int64(firstIdx)
	lastMin := loMin + int64(lastIdx)
	ts.noteMinuteRange(firstMin, lastMin)

	buf := ts.buf
	buf = binary.AppendUvarint(buf, uint64(blockIdx))
	buf = binary.AppendUvarint(buf, uint64(count))
	buf = binary.AppendUvarint(buf, zigzag(firstMin))
	prev := firstIdx
	for k := firstIdx; k <= lastIdx; k++ {
		n := rows[k]
		if n == 0 {
			continue
		}
		buf = binary.AppendUvarint(buf, uint64(k-prev))
		buf = appendTimeSlicePayload(buf, n, secMin[k], secMax[k])
		prev = k
	}
	ts.buf = buf
}

// appendWideBlock extracts exact per-minute (rows, minSec, maxSec) for a block
// whose span exceeds maxTimeBuckets minutes (45.5 days) without allocating a
// dense array over the span.
func (ts *timeSliceWriter) appendWideBlock(blockIdx uint32, times []int64, minT, maxT int64) {
	if ts.disabled || len(times) == 0 || minT > maxT {
		return
	}
	const minAllowed = math.MinInt64 / minuteNanos
	const maxAllowed = math.MaxInt64/minuteNanos - 1
	loMin, hiMin := floorDiv(minT, minuteNanos), floorDiv(maxT, minuteNanos)
	if loMin < minAllowed || hiMin > maxAllowed {
		ts.disabled = true

		return
	}
	if cap(ts.wide) < len(times) {
		ts.wide = make([]tsWidePoint, len(times))
	}
	pts := ts.wide[:len(times)]
	for i, t := range times {
		m := floorDiv(t, minuteNanos)
		sec := uint8(uint64(t-m*minuteNanos) / uint64(secondNanos))
		pts[i] = tsWidePoint{minute: m, sec: sec}
	}
	slices.SortFunc(pts, func(a, b tsWidePoint) int {
		if a.minute < b.minute {
			return -1
		}
		if a.minute > b.minute {
			return 1
		}
		if a.sec < b.sec {
			return -1
		}
		if a.sec > b.sec {
			return 1
		}

		return 0
	})
	// Count distinct minutes.
	count := 1
	for i := 1; i < len(pts); i++ {
		if pts[i].minute != pts[i-1].minute {
			count++
		}
	}
	ts.noteMinuteRange(pts[0].minute, pts[len(pts)-1].minute)

	buf := ts.buf
	buf = binary.AppendUvarint(buf, uint64(blockIdx))
	buf = binary.AppendUvarint(buf, uint64(count))
	buf = binary.AppendUvarint(buf, zigzag(pts[0].minute))
	prevMin := pts[0].minute
	for i := 0; i < len(pts); {
		m := pts[i].minute
		minSec := pts[i].sec
		j := i + 1
		for j < len(pts) && pts[j].minute == m {
			j++
		}
		maxSec := pts[j-1].sec
		buf = binary.AppendUvarint(buf, uint64(m-prevMin))
		buf = appendTimeSlicePayload(buf, uint32(j-i), minSec, maxSec)
		prevMin = m
		i = j
	}
	ts.buf = buf
}

// copyTimeSliceBlock records a copied block for linear collection at the end
// of Merge, or decodes _time immediately when src is a legacy part without
// SEC_TIME_SLICES.
func (w *Writer) copyTimeSliceBlock(src *Part, srcBlock int, dstBlock uint32) error {
	if w.dry || w.ts.disabled {
		return nil
	}
	if src.HasTimeSlices() {
		w.ts.copied = append(w.ts.copied, copiedTimeSlice{
			src:      src,
			srcBlock: uint32(srcBlock),
			dstBlock: dstBlock,
		})

		return nil
	}
	// Legacy part without SEC_TIME_SLICES: decode _time once so the output
	// part upgrades seamlessly to carry time_slices while keeping copyBlock.
	rows, minT, maxT := src.BlockStats(srcBlock)
	if rows == 0 {
		return nil
	}
	if err := src.OpenBlock(srcBlock, &w.copiedBlock); err != nil {
		return err
	}
	defer w.copiedBlock.ReleaseBlock()
	id, ok := src.PathID(TimePath)
	if !ok {
		w.ts.disabled = true

		return nil
	}
	ref, ok := w.copiedBlock.Column(id, vec.KindInt)
	if !ok || ref == nil {
		w.ts.disabled = true

		return nil
	}
	if err := w.copiedBlock.Decode(ref, &w.copyCol); err != nil {
		return err
	}
	var times []int64
	if w.copyCol.Layout == vec.Const {
		// All rows share one timestamp.
		t := w.copyCol.Ints[0]
		const minAllowed = math.MinInt64 / minuteNanos
		const maxAllowed = math.MaxInt64/minuteNanos - 1
		m := floorDiv(t, minuteNanos)
		if m < minAllowed || m > maxAllowed {
			w.ts.disabled = true

			return nil
		}
		sec := uint8(uint64(t-m*minuteNanos) / uint64(secondNanos))
		w.ts.noteMinuteRange(m, m)
		buf := w.ts.buf
		buf = binary.AppendUvarint(buf, uint64(dstBlock))
		buf = binary.AppendUvarint(buf, 1)
		buf = binary.AppendUvarint(buf, zigzag(m))
		buf = binary.AppendUvarint(buf, 0)
		buf = appendTimeSlicePayload(buf, uint32(rows), sec, sec)
		w.ts.buf = buf

		return nil
	}
	times = w.copyCol.Ints[:rows]
	loMin, hiMin := floorDiv(minT, minuteNanos), floorDiv(maxT, minuteNanos)
	const minAllowed = math.MinInt64 / minuteNanos
	const maxAllowed = math.MaxInt64/minuteNanos - 1
	if loMin < minAllowed || hiMin > maxAllowed {
		w.ts.disabled = true

		return nil
	}
	if hiMin-loMin < maxTimeBuckets {
		span := int(hiMin-loMin) + 1
		if cap(w.timeBuckets.rows) < span {
			w.timeBuckets.rows = make([]uint32, span)
		}
		if cap(w.ts.secMin) < span {
			w.ts.secMin = make([]uint8, span)
			w.ts.secMax = make([]uint8, span)
		}
		rowCounts := w.timeBuckets.rows[:span]
		secMin := w.ts.secMin[:span]
		secMax := w.ts.secMax[:span]
		clear(rowCounts)
		countMinuteSecBuckets(rowCounts, secMin, secMax, times, loMin*minuteNanos)
		w.ts.appendDenseBlock(dstBlock, loMin, rowCounts, secMin, secMax)

		return nil
	}
	w.ts.appendWideBlock(dstBlock, times, minT, maxT)

	return nil
}

// flushCopiedTimeSlices walks each source Part referenced by copied blocks
// once linearly so source Part references are released before Merge returns.
func (w *Writer) flushCopiedTimeSlices() error {
	if len(w.ts.copied) == 0 {
		return nil
	}
	defer func() {
		clear(w.ts.copied)
		w.ts.copied = w.ts.copied[:0]
	}()
	if w.ts.disabled || w.dry {
		return nil
	}
	// Group copied blocks by source *Part.
	type srcGroup struct {
		src      *Part
		dstOfSrc []int32
	}
	groups := make([]srcGroup, 0, 4)
	groupIdx := make(map[*Part]int, 4)
	for _, c := range w.ts.copied {
		idx, ok := groupIdx[c.src]
		if !ok {
			idx = len(groups)
			groupIdx[c.src] = idx
			m := make([]int32, c.src.NumBlocks())
			for i := range m {
				m[i] = -1
			}
			groups = append(groups, srcGroup{src: c.src, dstOfSrc: m})
		}
		groups[idx].dstOfSrc[c.srcBlock] = int32(c.dstBlock)
	}
	ctx := context.Background()
	for i := range groups {
		g := &groups[i]
		if err := g.src.ensureTimeSlices(); err != nil {
			return err
		}
		d := g.src.timeSlices.Load()
		if d == nil {
			w.ts.disabled = true

			return nil
		}
		loT := d.minuteAt(0) * minuteNanos
		hiT := (d.minuteAt(d.numMinutes()-1)+1)*minuteNanos - 1
		_, err := g.src.ForEachTimeSlice(ctx, loT, hiT, func(minute int64, blk uint32, rows uint32, minSec, maxSec uint8) bool {
			if dstBlk := g.dstOfSrc[blk]; dstBlk >= 0 {
				w.ts.noteMinuteRange(minute, minute)
				w.ts.copiedRaw = append(w.ts.copiedRaw, tsEntry{
					minute: minute,
					block:  uint32(dstBlk),
					rows:   rows,
					minSec: minSec,
					maxSec: maxSec,
				})
			}

			return true
		})
		if err != nil {
			return err
		}
	}

	return nil
}

// writeTimeSlices builds and writes the contiguous time_slices body right
// before dirsOff, returning the encoded SEC_TIME_SLICES footer section payload.
func (w *Writer) writeTimeSlices() (footerSec []byte, ok bool) {
	if w.dry || w.ts.disabled || w.rows == 0 || !w.ts.hasRange || w.err != nil {
		return nil, false
	}
	if len(w.ts.copied) > 0 {
		if err := w.flushCopiedTimeSlices(); err != nil {
			w.err = err

			return nil, false
		}
	}
	if w.ts.disabled || (len(w.ts.buf) == 0 && len(w.ts.copiedRaw) == 0) {
		return nil, false
	}

	var body []byte
	var minutes []int64
	var sliceLens []uint32
	var minuteRows []uint32

	if len(w.ts.copiedRaw) == 0 {
		// Fast path: all entries in w.ts.buf arrive in strictly ascending
		// block order. Two-pass O(N) counting scatter directly into body.
		body, minutes, sliceLens, minuteRows, ok = w.buildTimeSlicesScatter()
	} else {
		body, minutes, sliceLens, minuteRows, ok = w.buildTimeSlicesGeneral()
	}
	if !ok || len(minutes) == 0 || len(body) == 0 || len(body) > maxTimeSlicesBodyBytes {
		return nil, false
	}

	bodyOff := w.off
	bodyLen := uint64(len(body))
	w.write(body)
	if w.err != nil {
		return nil, false
	}

	footerSec = make([]byte, 0, 32+len(minutes)*6)
	footerSec = append(footerSec, timeSliceVersion)
	footerSec = binary.AppendUvarint(footerSec, bodyOff)
	footerSec = binary.AppendUvarint(footerSec, bodyLen)
	footerSec = binary.AppendUvarint(footerSec, uint64(len(minutes)))
	footerSec = binary.AppendUvarint(footerSec, zigzag(minutes[0]))
	prevMin := minutes[0]
	for i, m := range minutes {
		footerSec = binary.AppendUvarint(footerSec, uint64(m-prevMin))
		footerSec = binary.AppendUvarint(footerSec, uint64(sliceLens[i]))
		footerSec = binary.AppendUvarint(footerSec, uint64(minuteRows[i]))
		prevMin = m
	}

	return footerSec, true
}

// buildTimeSlicesScatter builds the time-major body in two linear passes over
// w.ts.buf with zero O(N log N) sorting and zero per-minute heap slices.
func (w *Writer) buildTimeSlicesScatter() (body []byte, minutes []int64, sliceLens []uint32, minuteRows []uint32, ok bool) {
	buf := w.ts.buf
	spanU := uint64(w.ts.maxMin - w.ts.minMin)

	type minMeta struct {
		lastBlock uint32
		byteLen   uint32
		rows      uint32
		seen      bool
	}

	// Fast dense indexing when the part's minute span is <= 65,536 (~45.5 days).
	if spanU < maxTimeBuckets {
		span := int(spanU) + 1
		baseMin := w.ts.minMin
		metas := make([]minMeta, span)
		distinct := 0

		// Pass 1: compute exact encoded byte length and row total per minute.
		pos := 0
		for pos < len(buf) {
			blk, n := binary.Uvarint(buf[pos:])
			pos += n
			cnt, n := binary.Uvarint(buf[pos:])
			pos += n
			firstZ, n := binary.Uvarint(buf[pos:])
			pos += n
			curMin := unzigzag(firstZ)
			blk32 := uint32(blk)
			for range cnt {
				dm, n := binary.Uvarint(buf[pos:])
				pos += n
				curMin += int64(dm)
				rows, minSec, maxSec, nextPos, decOK := decodeTimeSlicePayload(buf, pos)
				if !decOK {
					return nil, nil, nil, nil, false
				}
				pos = nextPos
				idx := int(curMin - baseMin)
				mm := &metas[idx]
				var delta uint32
				if !mm.seen {
					mm.seen = true
					distinct++
					delta = blk32
				} else {
					delta = blk32 - mm.lastBlock
				}
				mm.lastBlock = blk32
				mm.byteLen += uint32(timeSliceEntryLen(delta, rows, minSec, maxSec))
				mm.rows += rows
			}
		}
		if distinct == 0 || distinct > maxTimeSliceMinutes {
			return nil, nil, nil, nil, false
		}

		minutes = make([]int64, 0, distinct)
		sliceLens = make([]uint32, 0, distinct)
		minuteRows = make([]uint32, 0, distinct)
		writeOff := make([]uint32, span)
		lastBlk := make([]uint32, span)
		hasWritten := make([]bool, span)
		var totalBytes uint64
		for i := range span {
			if !metas[i].seen {
				continue
			}
			sLen := metas[i].byteLen + timeSliceCRCSize
			if totalBytes+uint64(sLen) > maxTimeSlicesBodyBytes {
				return nil, nil, nil, nil, false
			}
			writeOff[i] = uint32(totalBytes)
			totalBytes += uint64(sLen)
			minutes = append(minutes, baseMin+int64(i))
			sliceLens = append(sliceLens, sLen)
			minuteRows = append(minuteRows, metas[i].rows)
		}

		// Pass 2: scatter entries directly into body in ascending block order.
		body = make([]byte, totalBytes)
		var scratch [16]byte
		pos = 0
		for pos < len(buf) {
			blk, n := binary.Uvarint(buf[pos:])
			pos += n
			cnt, n := binary.Uvarint(buf[pos:])
			pos += n
			firstZ, n := binary.Uvarint(buf[pos:])
			pos += n
			curMin := unzigzag(firstZ)
			blk32 := uint32(blk)
			for range cnt {
				dm, n := binary.Uvarint(buf[pos:])
				pos += n
				curMin += int64(dm)
				rows, minSec, maxSec, nextPos, _ := decodeTimeSlicePayload(buf, pos)
				pos = nextPos
				idx := int(curMin - baseMin)
				var delta uint32
				if !hasWritten[idx] {
					hasWritten[idx] = true
					delta = blk32
				} else {
					delta = blk32 - lastBlk[idx]
				}
				lastBlk[idx] = blk32
				enc := appendTimeSliceEntry(scratch[:0], delta, rows, minSec, maxSec)
				off := writeOff[idx]
				copy(body[off:], enc)
				writeOff[idx] = off + uint32(len(enc))
			}
		}

		// Stamp trailing CRC32C on every minute slice.
		var curOff uint32
		for _, sLen := range sliceLens {
			payloadEnd := curOff + sLen - timeSliceCRCSize
			crc := crc32.Checksum(body[curOff:payloadEnd], castagnoli)
			binary.LittleEndian.PutUint32(body[payloadEnd:], crc)
			curOff += sLen
		}

		return body, minutes, sliceLens, minuteRows, true
	}

	// Sparse map path when minute span > 45.5 days.
	minToID := make(map[int64]int, 1024)
	var metas []minMeta
	var idMinutes []int64

	pos := 0
	for pos < len(buf) {
		blk, n := binary.Uvarint(buf[pos:])
		pos += n
		cnt, n := binary.Uvarint(buf[pos:])
		pos += n
		firstZ, n := binary.Uvarint(buf[pos:])
		pos += n
		curMin := unzigzag(firstZ)
		blk32 := uint32(blk)
		for range cnt {
			dm, n := binary.Uvarint(buf[pos:])
			pos += n
			curMin += int64(dm)
			rows, minSec, maxSec, nextPos, decOK := decodeTimeSlicePayload(buf, pos)
			if !decOK {
				return nil, nil, nil, nil, false
			}
			pos = nextPos
			id, exists := minToID[curMin]
			if !exists {
				if len(metas) >= maxTimeSliceMinutes {
					return nil, nil, nil, nil, false
				}
				id = len(metas)
				minToID[curMin] = id
				metas = append(metas, minMeta{})
				idMinutes = append(idMinutes, curMin)
			}
			mm := &metas[id]
			var delta uint32
			if !mm.seen {
				mm.seen = true
				delta = blk32
			} else {
				delta = blk32 - mm.lastBlock
			}
			mm.lastBlock = blk32
			mm.byteLen += uint32(timeSliceEntryLen(delta, rows, minSec, maxSec))
			mm.rows += rows
		}
	}
	if len(metas) == 0 {
		return nil, nil, nil, nil, false
	}

	order := make([]int, len(metas))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		if idMinutes[a] < idMinutes[b] {
			return -1
		}
		if idMinutes[a] > idMinutes[b] {
			return 1
		}

		return 0
	})

	minutes = make([]int64, len(order))
	sliceLens = make([]uint32, len(order))
	minuteRows = make([]uint32, len(order))
	writeOff := make([]uint32, len(metas))
	lastBlk := make([]uint32, len(metas))
	hasWritten := make([]bool, len(metas))
	var totalBytes uint64
	for rank, id := range order {
		sLen := metas[id].byteLen + timeSliceCRCSize
		if totalBytes+uint64(sLen) > maxTimeSlicesBodyBytes {
			return nil, nil, nil, nil, false
		}
		writeOff[id] = uint32(totalBytes)
		totalBytes += uint64(sLen)
		minutes[rank] = idMinutes[id]
		sliceLens[rank] = sLen
		minuteRows[rank] = metas[id].rows
	}

	body = make([]byte, totalBytes)
	var scratch [16]byte
	pos = 0
	for pos < len(buf) {
		blk, n := binary.Uvarint(buf[pos:])
		pos += n
		cnt, n := binary.Uvarint(buf[pos:])
		pos += n
		firstZ, n := binary.Uvarint(buf[pos:])
		pos += n
		curMin := unzigzag(firstZ)
		blk32 := uint32(blk)
		for range cnt {
			dm, n := binary.Uvarint(buf[pos:])
			pos += n
			curMin += int64(dm)
			rows, minSec, maxSec, nextPos, _ := decodeTimeSlicePayload(buf, pos)
			pos = nextPos
			id := minToID[curMin]
			var delta uint32
			if !hasWritten[id] {
				hasWritten[id] = true
				delta = blk32
			} else {
				delta = blk32 - lastBlk[id]
			}
			lastBlk[id] = blk32
			enc := appendTimeSliceEntry(scratch[:0], delta, rows, minSec, maxSec)
			off := writeOff[id]
			copy(body[off:], enc)
			writeOff[id] = off + uint32(len(enc))
		}
	}

	var curOff uint32
	for _, sLen := range sliceLens {
		payloadEnd := curOff + sLen - timeSliceCRCSize
		crc := crc32.Checksum(body[curOff:payloadEnd], castagnoli)
		binary.LittleEndian.PutUint32(body[payloadEnd:], crc)
		curOff += sLen
	}

	return body, minutes, sliceLens, minuteRows, true
}

// buildTimeSlicesGeneral combines copied-block entries and written-block
// entries, sorting by (minute, block) before encoding.
func (w *Writer) buildTimeSlicesGeneral() (body []byte, minutes []int64, sliceLens []uint32, minuteRows []uint32, ok bool) {
	all := w.ts.copiedRaw
	buf := w.ts.buf
	pos := 0
	for pos < len(buf) {
		blk, n := binary.Uvarint(buf[pos:])
		pos += n
		cnt, n := binary.Uvarint(buf[pos:])
		pos += n
		firstZ, n := binary.Uvarint(buf[pos:])
		pos += n
		curMin := unzigzag(firstZ)
		blk32 := uint32(blk)
		for range cnt {
			dm, n := binary.Uvarint(buf[pos:])
			pos += n
			curMin += int64(dm)
			rows, minSec, maxSec, nextPos, decOK := decodeTimeSlicePayload(buf, pos)
			if !decOK {
				return nil, nil, nil, nil, false
			}
			pos = nextPos
			all = append(all, tsEntry{
				minute: curMin,
				block:  blk32,
				rows:   rows,
				minSec: minSec,
				maxSec: maxSec,
			})
		}
	}
	w.ts.copiedRaw = all
	if len(all) == 0 {
		return nil, nil, nil, nil, false
	}
	slices.SortFunc(all, func(a, b tsEntry) int {
		if a.minute < b.minute {
			return -1
		}
		if a.minute > b.minute {
			return 1
		}
		if a.block < b.block {
			return -1
		}
		if a.block > b.block {
			return 1
		}

		return 0
	})

	body = make([]byte, 0, len(all)*3)
	for i := 0; i < len(all); {
		if len(minutes) >= maxTimeSliceMinutes {
			return nil, nil, nil, nil, false
		}
		m := all[i].minute
		sliceStart := len(body)
		var mRows uint32
		prevBlk := uint32(0)
		j := i
		for j < len(all) && all[j].minute == m {
			e := &all[j]
			delta := e.block
			if j > i {
				delta = e.block - prevBlk
			}
			prevBlk = e.block
			body = appendTimeSliceEntry(body, delta, e.rows, e.minSec, e.maxSec)
			mRows += e.rows
			j++
		}
		crc := crc32.Checksum(body[sliceStart:], castagnoli)
		body = binary.LittleEndian.AppendUint32(body, crc)
		if len(body) > maxTimeSlicesBodyBytes {
			return nil, nil, nil, nil, false
		}
		minutes = append(minutes, m)
		sliceLens = append(sliceLens, uint32(len(body)-sliceStart))
		minuteRows = append(minuteRows, mRows)
		i = j
	}

	return body, minutes, sliceLens, minuteRows, true
}

// countMinuteSecBuckets counts rows and 1-second [minSec, maxSec] bounds per
// UTC minute in a single pass over times, where base <= t for every t in times.
func countMinuteSecBuckets(rows []uint32, secMin, secMax []uint8, times []int64, base int64) {
	if len(rows) == 0 {
		return
	}
	// Prove equal lengths to eliminate redundant bounds checks on secMin/secMax.
	secMin = secMin[:len(rows):len(rows)]
	secMax = secMax[:len(rows):len(rows)]
	for _, t := range times {
		secTotal := uint64(t-base) / uint64(secondNanos)
		m := secTotal / 60
		sec := uint8(secTotal - m*60)
		if m >= uint64(len(rows)) {
			continue
		}
		if rows[m] == 0 {
			rows[m] = 1
			secMin[m] = sec
			secMax[m] = sec
		} else {
			rows[m]++
			if sec < secMin[m] {
				secMin[m] = sec
			}
			if sec > secMax[m] {
				secMax[m] = sec
			}
		}
	}
}
