package part

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

const (
	// packedExceptions is bit 7 of the symbol-count byte in a blobPacked body.
	// When set, the section stores slotCount (uvarint) before the packed codes
	// and appends a sorted exception trailer for length or alphabet outliers.
	packedExceptions uint8 = 0x80

	// packedExcHasSameLen is bit 0 of the exception trailer's flags byte.
	// When clear, every outlier differs in byte length from stride, so
	// FindEqual(want) with len(want) == stride skips decompressing excData.
	packedExcHasSameLen uint8 = 1 << 0

	// maxPackedSlots bounds slotCount so outlier indices fit in uint16.
	maxPackedSlots = 1 << 16
)

// maxPackedOutliers returns the outlier budget for a block of nonEmpty values
// (~1.6%, at least 4).
func maxPackedOutliers(nonEmpty int) int {
	return max(nonEmpty/60, 4)
}

// modalLength returns the modal non-empty byte length across lens when at most
// maxPackedOutliers(nonEmpty) non-empty values differ from it, along with the
// counts of non-empty values and length outliers. It returns stride == 0 when
// the values are too few, too many for uint16 indices, or lack a modal length.
func modalLength(lens []int64) (stride, nonEmpty, lenOutliers int) {
	cand, votes, first := 0, 0, 0
	uniform := true
	for _, v := range lens {
		n := int(v)
		if n <= 0 {
			continue
		}
		nonEmpty++
		if first == 0 {
			first = n
		} else if n != first {
			uniform = false
		}
		if votes == 0 {
			cand, votes = n, 1
		} else if n == cand {
			votes++
		} else {
			votes--
		}
	}
	if nonEmpty < minPackedStrings || cand <= 0 {
		return 0, nonEmpty, 0
	}
	if uniform {
		return first, nonEmpty, 0
	}
	if nonEmpty > maxPackedSlots {
		return 0, nonEmpty, 0
	}
	for _, v := range lens {
		n := int(v)
		if n > 0 && n != cand {
			lenOutliers++
		}
	}
	maxOut := maxPackedOutliers(nonEmpty)
	if lenOutliers > maxOut || nonEmpty-lenOutliers < minPackedStrings {
		return 0, nonEmpty, lenOutliers
	}

	return cand, nonEmpty, lenOutliers
}

// packStrideInfo returns the modal non-empty byte length of c and how many
// non-empty values differ in length, or (0, 0) when c cannot be packed.
func packStrideInfo(c *shred.Column) (stride, lenOutliers int) {
	cand, votes, nonEmpty, first := 0, 0, 0, 0
	uniform := true
	if c.Ends64 == nil {
		start := uint32(0)
		for _, end := range c.Ends[:c.Count] {
			n := int(end - start)
			start = end
			if n == 0 {
				continue
			}
			nonEmpty++
			if first == 0 {
				first = n
			} else if n != first {
				uniform = false
			}
			if votes == 0 {
				cand, votes = n, 1
			} else if n == cand {
				votes++
			} else {
				votes--
			}
		}
	} else {
		start := uint64(0)
		for _, end := range c.Ends64[:c.Count] {
			n := int(end - start)
			start = end
			if n == 0 {
				continue
			}
			nonEmpty++
			if first == 0 {
				first = n
			} else if n != first {
				uniform = false
			}
			if votes == 0 {
				cand, votes = n, 1
			} else if n == cand {
				votes++
			} else {
				votes--
			}
		}
	}
	if nonEmpty < minPackedStrings || cand <= 0 {
		return 0, 0
	}
	if uniform {
		return first, 0
	}
	if nonEmpty > maxPackedSlots {
		return 0, 0
	}
	if c.Ends64 == nil {
		start := uint32(0)
		for _, end := range c.Ends[:c.Count] {
			n := int(end - start)
			start = end
			if n > 0 && n != cand {
				lenOutliers++
			}
		}
	} else {
		start := uint64(0)
		for _, end := range c.Ends64[:c.Count] {
			n := int(end - start)
			start = end
			if n > 0 && n != cand {
				lenOutliers++
			}
		}
	}
	maxOut := maxPackedOutliers(nonEmpty)
	if lenOutliers > maxOut || nonEmpty-lenOutliers < minPackedStrings {
		return 0, 0
	}

	return cand, lenOutliers
}

// packedSlotCount returns the number of packed non-empty slots encoded in a
// blobPacked section body of rawLen uncompressed bytes, whether it carries an
// exception trailer, and whether the header is structurally valid.
func packedSlotCount(body []byte, rawLen uint64) (slots int, hasExc, ok bool) {
	stride, used := binary.Uvarint(body)
	if used <= 0 || stride == 0 || stride > uint64(len(body)) || len(body)-used < 1 {
		return 0, false, false
	}
	symByte := body[used]
	hasExc = symByte&packedExceptions != 0
	n := int(symByte &^ packedExceptions)
	if n < 1 || n > 1<<maxPackedBits {
		return 0, false, false
	}
	rest := body[used+1:]
	headBytes := uint64(n) + 3*stride
	if headBytes > uint64(len(rest)) {
		return 0, false, false
	}
	if !hasExc {
		if rawLen%stride != 0 {
			return 0, false, false
		}
		cnt := rawLen / stride
		if cnt > maxSectionSize {
			return 0, false, false
		}

		return int(cnt), false, true
	}
	slotCount, m := binary.Uvarint(rest[headBytes:])
	if m <= 0 || slotCount == 0 || slotCount > maxPackedSlots {
		return 0, false, false
	}

	return int(slotCount), true, true
}

// bodyHasPackedExceptions reports whether a blobPacked body carries an
// exception trailer without scanning past its symbol count byte.
func bodyHasPackedExceptions(body []byte) bool {
	_, used := binary.Uvarint(body)

	return used > 0 && used < len(body) && body[used]&packedExceptions != 0
}

// appendSymbolsWithOutliers appends payload, the non-empty strings whose
// lengths are lens (zeros mark empty strings), as a packedExceptions body
// using modal length stride and compact exception trailer for length or
// alphabet outliers. It reports false (leaving dst unchanged) when outliers
// exceed budget or packing does not meet the entropy gate.
func appendSymbolsWithOutliers(dst, payload []byte, lens []int64, stride int, bc *blobCodec) ([]byte, bool) {
	s := &bc.pack
	if stride <= 0 {
		return dst, false
	}
	nonEmpty, lenOutliers := 0, 0
	for _, v := range lens {
		if v <= 0 {
			continue
		}
		nonEmpty++
		if int(v) != stride {
			lenOutliers++
		}
	}
	if nonEmpty < minPackedStrings || nonEmpty > maxPackedSlots {
		return dst, false
	}
	maxOut := maxPackedOutliers(nonEmpty)
	if lenOutliers > maxOut || nonEmpty-lenOutliers < minPackedStrings {
		return dst, false
	}

	s.excMark = growBytes(s.excMark, nonEmpty)
	mark := s.excMark
	clear(mark)
	off, slot := 0, 0
	for _, v := range lens {
		n := int(v)
		if n <= 0 {
			continue
		}
		if n != stride {
			mark[slot] = 1
		}
		off += n
		slot++
	}
	if off != len(payload) {
		return dst, false
	}

	totalOutliers := lenOutliers
	var hist [256]uint32
	var first []byte
	var varPos []int
	var conforming int

	scanConforming := func() bool {
		s.differ = growBytes(s.differ, stride)
		differ := s.differ
		clear(differ)
		clear(hist[:])
		first = nil
		conforming = 0
		off, slot := 0, 0
		for _, v := range lens {
			n := int(v)
			if n <= 0 {
				continue
			}
			if mark[slot] == 0 {
				val := payload[off : off+stride : off+stride]
				if first == nil {
					first = val
				} else {
					i := 0
					for ; i+8 <= stride; i += 8 {
						d := binary.LittleEndian.Uint64(differ[i:]) | (binary.LittleEndian.Uint64(val[i:]) ^ binary.LittleEndian.Uint64(first[i:]))
						binary.LittleEndian.PutUint64(differ[i:], d)
					}
					for ; i < stride; i++ {
						differ[i] |= val[i] ^ first[i]
					}
				}
				i := 0
				for ; i+4 <= stride; i += 4 {
					b := val[i : i+4 : i+4]
					hist[b[0]]++
					hist[b[1]]++
					hist[b[2]]++
					hist[b[3]]++
				}
				for ; i < stride; i++ {
					hist[val[i]]++
				}
				conforming++
			}
			off += n
			slot++
		}
		if conforming < minPackedStrings || first == nil {
			return false
		}
		s.varPos = s.varPos[:0]
		for i, d := range differ {
			if d != 0 {
				s.varPos = append(s.varPos, i)
			} else {
				hist[first[i]] -= uint32(conforming)
			}
		}
		varPos = s.varPos

		return len(varPos) > 0
	}

	if !scanConforming() {
		return dst, false
	}

	countDistinct := func() int {
		n := 0
		for _, seen := range hist {
			if seen != 0 {
				n++
			}
		}

		return n
	}

	countRowFreq := func(freq *[256]uint32) {
		clear(freq[:])
		off, slot := 0, 0
		for _, v := range lens {
			n := int(v)
			if n <= 0 {
				continue
			}
			if mark[slot] == 0 {
				val := payload[off : off+stride : off+stride]
				var seen [4]uint64
				for _, p := range varPos {
					c := val[p]
					seen[c>>6] |= 1 << (c & 63)
				}
				for w, word := range seen {
					base := w << 6
					for word != 0 {
						freq[base+bits.TrailingZeros64(word)]++
						word &= word - 1
					}
				}
			}
			off += n
			slot++
		}
	}

	// Eject alphabet outliers when conforming values exceed 64 distinct symbols.
	if distinctSyms := countDistinct(); distinctSyms > 1<<maxPackedBits {
		remBudget := maxOut - totalOutliers
		if remBudget <= 0 {
			return dst, false
		}
		var rowFreq [256]uint32
		countRowFreq(&rowFreq)
		type symCount struct {
			sym  byte
			rows uint32
		}
		var syms [256]symCount
		ns := 0
		for c, r := range rowFreq {
			if r > 0 {
				syms[ns] = symCount{sym: byte(c), rows: r}
				ns++
			}
		}
		slices.SortFunc(syms[:ns], func(a, b symCount) int {
			if a.rows != b.rows {
				if a.rows > b.rows {
					return -1
				}

				return 1
			}
			if a.sym < b.sym {
				return -1
			}
			if a.sym > b.sym {
				return 1
			}

			return 0
		})
		var allowed [256]bool
		for i := 0; i < 1<<maxPackedBits && i < ns; i++ {
			allowed[syms[i].sym] = true
		}
		off, slot := 0, 0
		for _, v := range lens {
			n := int(v)
			if n <= 0 {
				continue
			}
			if mark[slot] == 0 {
				val := payload[off : off+stride : off+stride]
				for _, p := range varPos {
					if !allowed[val[p]] {
						mark[slot] = 1
						totalOutliers++
						if totalOutliers > maxOut {
							return dst, false
						}

						break
					}
				}
			}
			off += n
			slot++
		}
		if !scanConforming() || countDistinct() > 1<<maxPackedBits {
			return dst, false
		}
	}

	var code [256]uint8
	var symbols [1 << maxPackedBits]byte
	var symCount, bitsPerString int

	measureConforming := func() (ok bool) {
		s.lo, s.hi = growBytes(s.lo, stride), growBytes(s.hi, stride)
		lo, hi := s.lo, s.hi
		copy(lo, first)
		copy(hi, first)
		words := stride / 8
		s.loWords, s.hiWords = growWords(s.loWords, words), growWords(s.hiWords, words)
		loW, hiW := s.loWords[:words], s.hiWords[:words]
		for w := range loW {
			loW[w] = binary.LittleEndian.Uint64(first[8*w:])
			hiW[w] = loW[w]
		}
		off, slot := 0, 0
		for _, v := range lens {
			n := int(v)
			if n <= 0 {
				continue
			}
			if mark[slot] == 0 {
				val := payload[off : off+stride : off+stride]
				for w := range loW {
					x := binary.LittleEndian.Uint64(val[8*w:])
					below := (lessBytes(x, loW[w]) >> 7) * 0xFF
					above := (lessBytes(hiW[w], x) >> 7) * 0xFF
					loW[w] = x&below | loW[w]&^below
					hiW[w] = x&above | hiW[w]&^above
				}
				for p := 8 * words; p < stride; p++ {
					c := val[p]
					lo[p], hi[p] = min(lo[p], c), max(hi[p], c)
				}
			}
			off += n
			slot++
		}
		for w := range loW {
			binary.LittleEndian.PutUint64(lo[8*w:], loW[w])
			binary.LittleEndian.PutUint64(hi[8*w:], hiW[w])
		}
		symCount = 0
		entropy, total := 0.0, float64(conforming*len(varPos))
		for c, seen := range hist {
			if seen == 0 {
				continue
			}
			if symCount == len(symbols) {
				return false
			}
			code[c], symbols[symCount] = uint8(symCount), byte(c)
			symCount++
			p := float64(seen) / total
			entropy -= p * math.Log2(p)
		}
		bitsPerString = 0
		for _, p := range varPos {
			bitsPerString += bits.Len8(code[hi[p]] - code[lo[p]])
		}

		return bitsPerString > 0 && float64(bitsPerString)/float64(len(varPos))-entropy <= maxPackedSlack
	}

	if !measureConforming() {
		// Rare symbols inside a <= 64 alphabet (e.g. a few uppercase hex rows
		// among lowercase hex) can inflate position bit widths past
		// maxPackedSlack. Try ejecting strictly rare symbols within budget.
		remBudget := maxOut - totalOutliers
		if remBudget <= 0 {
			return dst, false
		}
		var rowFreq [256]uint32
		countRowFreq(&rowFreq)
		type symRow struct {
			sym  byte
			rows uint32
		}
		var rare [256]symRow
		nr := 0
		for c, r := range rowFreq {
			if r > 0 && int(r) <= remBudget && int(r)*20 < conforming {
				rare[nr] = symRow{sym: byte(c), rows: r}
				nr++
			}
		}
		if nr == 0 {
			return dst, false
		}
		slices.SortFunc(rare[:nr], func(a, b symRow) int {
			if a.rows != b.rows {
				if a.rows < b.rows {
					return -1
				}

				return 1
			}
			if a.sym < b.sym {
				return -1
			}
			if a.sym > b.sym {
				return 1
			}

			return 0
		})
		ejected := false
		for i := 0; i < nr && totalOutliers < maxOut; i++ {
			c := rare[i].sym
			// Count how many still-conforming rows contain c.
			added := 0
			off, slot := 0, 0
			for _, v := range lens {
				n := int(v)
				if n <= 0 {
					continue
				}
				if mark[slot] == 0 {
					val := payload[off : off+stride : off+stride]
					for _, p := range varPos {
						if val[p] == c {
							added++

							break
						}
					}
				}
				off += n
				slot++
			}
			if added == 0 || totalOutliers+added > maxOut || nonEmpty-(totalOutliers+added) < minPackedStrings {
				continue
			}
			off, slot = 0, 0
			for _, v := range lens {
				n := int(v)
				if n <= 0 {
					continue
				}
				if mark[slot] == 0 {
					val := payload[off : off+stride : off+stride]
					for _, p := range varPos {
						if val[p] == c {
							mark[slot] = 1
							totalOutliers++

							break
						}
					}
				}
				off += n
				slot++
			}
			ejected = true
		}
		if !ejected || !scanConforming() || !measureConforming() {
			return dst, false
		}
	}

	if totalOutliers == 0 {
		return dst, false
	}

	lo, hi := s.lo, s.hi
	dst = binary.AppendUvarint(dst, uint64(stride))
	dst = append(dst, byte(symCount)|packedExceptions)
	dst = append(dst, symbols[:symCount]...)
	dst = append(dst, first...)
	for p := 0; p < stride; p++ {
		dst = append(dst, code[lo[p]], byte(bits.Len8(code[hi[p]]-code[lo[p]])))
	}
	dst = binary.AppendUvarint(dst, uint64(nonEmpty))

	bases, widths := lo[:len(varPos)], s.differ[:len(varPos)]
	for k, p := range varPos {
		bases[k], widths[k] = code[lo[p]], byte(bits.Len8(code[hi[p]]-code[lo[p]]))
	}
	s.steps = packSchedule(s.steps[:0], varPos, bases, widths)
	need := (nonEmpty*bitsPerString+7)/8 + 8
	start := len(dst)
	if cap(dst)-start < need {
		grown := make([]byte, start, start+need)
		copy(grown, dst)
		dst = grown
	}
	out := dst[start : start+need]
	clear(out)

	s.excIdx = s.excIdx[:0]
	s.excLens = s.excLens[:0]
	s.excZbuf = s.excZbuf[:0]
	var excFlags uint8
	bitPos := 0
	off, slot = 0, 0
	for _, v := range lens {
		n := int(v)
		if n <= 0 {
			continue
		}
		var val []byte
		if mark[slot] != 0 {
			val = first
			s.excIdx = append(s.excIdx, uint16(slot))
			s.excLens = append(s.excLens, n)
			s.excZbuf = append(s.excZbuf, payload[off:off+n]...)
			if n == stride {
				excFlags |= packedExcHasSameLen
			}
		} else {
			val = payload[off : off+stride : off+stride]
		}
		for _, step := range s.steps {
			var w uint64
			if step.width != 0 {
				b := val[step.at : step.at+8 : step.at+8]
				w = uint64(code[b[0]]) | uint64(code[b[1]])<<8 | uint64(code[b[2]])<<16 | uint64(code[b[3]])<<24 |
					uint64(code[b[4]])<<32 | uint64(code[b[5]])<<40 | uint64(code[b[6]])<<48 | uint64(code[b[7]])<<56
				w = squeeze(w-step.base, uint(step.width))
			} else {
				shift := uint(0)
				for k := step.first; k < step.first+step.count; k++ {
					w |= uint64(code[val[varPos[k]]]-bases[k]) << shift
					shift += uint(widths[k])
				}
			}
			word := out[bitPos>>3:]
			binary.LittleEndian.PutUint64(word, binary.LittleEndian.Uint64(word)|w<<(bitPos&7))
			bitPos += step.bits
		}
		off += n
		slot++
	}
	dst = dst[:start+(bitPos+7)/8]

	// Append the exception trailer: count, flags, sorted uint16 indices, blob(lens+bytes).
	dst = binary.AppendUvarint(dst, uint64(len(s.excIdx)))
	dst = append(dst, excFlags)
	for _, idx := range s.excIdx {
		dst = binary.LittleEndian.AppendUint16(dst, idx)
	}
	s.excRaw = s.excRaw[:0]
	for _, l := range s.excLens {
		s.excRaw = binary.AppendUvarint(s.excRaw, uint64(l))
	}
	s.excRaw = append(s.excRaw, s.excZbuf...)
	dst = bc.appendBlob(dst, s.excRaw, &s.excZbuf)

	return dst, true
}

// packedExcTable represents a parsed exception trailer of a packedExceptions
// section. Its compressed payload blob stays untouched until decode is called.
type packedExcTable struct {
	count    int
	flags    uint8
	idxBytes []byte // count * 2 bytes, strictly ascending uint16 LE
	blob     []byte

	decoded bool
	lens    []int
	offs    []int
	data    []byte
}

func (t *packedExcTable) parse(trailer []byte, slotCount int) error {
	cnt64, n := binary.Uvarint(trailer)
	if n <= 0 || cnt64 == 0 || cnt64 > uint64(slotCount) {
		return ErrCorrupt
	}
	rest := trailer[n:]
	cnt := int(cnt64)
	if len(rest) < 1+2*cnt {
		return ErrCorrupt
	}
	flags := rest[0]
	if flags&^packedExcHasSameLen != 0 {
		return ErrCorrupt
	}
	idxBytes := rest[1 : 1+2*cnt]
	prev := -1
	for k := 0; k < cnt; k++ {
		idx := int(binary.LittleEndian.Uint16(idxBytes[2*k:]))
		if idx <= prev || idx >= slotCount {
			return ErrCorrupt
		}
		prev = idx
	}
	blob := rest[1+2*cnt:]
	blobHead, bn := binary.Uvarint(blob)
	if bn <= 0 || blobHead&3 == blobPacked {
		return ErrCorrupt
	}
	after, _, ok := skipBlob(blob)
	if !ok || len(after) != 0 {
		return ErrCorrupt
	}
	*t = packedExcTable{
		count:    cnt,
		flags:    flags,
		idxBytes: idxBytes,
		blob:     blob,
	}

	return nil
}

func (t *packedExcTable) index(k int) int {
	return int(binary.LittleEndian.Uint16(t.idxBytes[2*k:]))
}

// findSlot binary-searches the sorted uint16 exception indices for slot.
func (t *packedExcTable) findSlot(slot int) (int, bool) {
	lo, hi := 0, t.count
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		v := t.index(mid)
		if v < slot {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < t.count && t.index(lo) == slot {
		return lo, true
	}

	return -1, false
}

func (t *packedExcTable) decode(s *packScratch) error {
	if t.decoded {
		return nil
	}
	payload, rest, _, err := readBlob(t.blob, &s.excRaw)
	if err != nil || len(rest) != 0 {
		return ErrCorrupt
	}
	lens := s.excLens[:0]
	offs := s.excOffs[:0]
	off := uint64(0)
	for k := 0; k < t.count; k++ {
		l, n := binary.Uvarint(payload)
		if n <= 0 || l == 0 || l > maxSectionSize {
			return ErrCorrupt
		}
		payload = payload[n:]
		lens = append(lens, int(l))
		offs = append(offs, int(off))
		off += l
	}
	if off != uint64(len(payload)) {
		return ErrCorrupt
	}
	s.excLens, s.excOffs = lens, offs
	t.lens, t.offs, t.data = lens, offs, payload
	t.decoded = true

	return nil
}

func (t *packedExcTable) value(k int) []byte {
	return t.data[t.offs[k] : t.offs[k]+t.lens[k]]
}

// readSymbolsWithExceptions decodes a packedExceptions body of rawLen bytes
// into dst, using bulk SWAR unpacking for conforming runs between outliers.
func readSymbolsWithExceptions(dst []byte, r *packedReader, excTrailer []byte, rawLen int, s *packScratch) ([]byte, error) {
	var exc packedExcTable
	if err := exc.parse(excTrailer, r.count); err != nil {
		return dst, err
	}
	if err := exc.decode(s); err != nil {
		return dst, err
	}
	wantRaw := uint64(r.count-exc.count)*uint64(r.stride) + uint64(len(exc.data))
	if wantRaw != uint64(rawLen) {
		return dst, ErrCorrupt
	}
	start := len(dst)
	if cap(dst)-start < rawLen {
		grown := make([]byte, start, start+rawLen)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:start+rawLen]
	out := dst[start:]
	outOff, prev := 0, 0
	stride := r.stride
	for k := 0; k < exc.count; k++ {
		idx := exc.index(k)
		if idx > prev {
			runBytes := (idx - prev) * stride
			r.put(out[outOff:outOff+runBytes], prev, idx)
			outOff += runBytes
		}
		val := exc.value(k)
		copy(out[outOff:], val)
		outOff += len(val)
		prev = idx + 1
	}
	if prev < r.count {
		runBytes := (r.count - prev) * stride
		r.put(out[outOff:outOff+runBytes], prev, r.count)
		outOff += runBytes
	}
	if outOff != rawLen {
		return dst[:start], ErrCorrupt
	}

	return dst, nil
}

// findPackedWithExceptions implements findPacked for a packedExceptions body.
// When len(want) != stride it searches only the exception table; when
// len(want) == stride it scans packed codes (skipping exception slots) and
// decompresses the exception blob only if packedExcHasSameLen is set.
func findPackedWithExceptions(dst []uint32, src []byte, rawLen int, want []byte) ([]uint32, error) {
	stride64, used := binary.Uvarint(src)
	if used <= 0 || stride64 == 0 || stride64 > uint64(len(src)) || len(src)-used < 1 {
		return dst, ErrCorrupt
	}
	stride := int(stride64)
	symByte := src[used]
	if symByte&packedExceptions == 0 {
		return dst, ErrCorrupt
	}
	n := int(symByte &^ packedExceptions)
	src = src[used+1:]
	if n < 1 || n > 1<<maxPackedBits || len(src) < n+3*stride {
		return dst, ErrCorrupt
	}
	symbols, template, positions, rest := src[:n], src[n:n+stride], src[n+stride:n+3*stride], src[n+3*stride:]
	slotCount64, m := binary.Uvarint(rest)
	if m <= 0 || slotCount64 == 0 || slotCount64 > maxPackedSlots {
		return dst, ErrCorrupt
	}
	count := int(slotCount64)
	codes := rest[m:]

	bitsPerString := 0
	for p := 0; p < stride; p++ {
		base, width := positions[2*p], uint(positions[2*p+1])
		if width == 0 {
			continue
		}
		if width > maxPackedBits || base >= 1<<maxPackedBits {
			return dst, ErrCorrupt
		}
		bitsPerString += int(width)
	}
	need := (uint64(count)*uint64(bitsPerString) + 7) / 8
	if bitsPerString == 0 || uint64(len(codes)) < need {
		return dst, ErrCorrupt
	}
	excTrailer := codes[need:]
	codes = codes[:need]

	var exc packedExcTable
	if err := exc.parse(excTrailer, count); err != nil {
		return dst, err
	}

	if len(want) != stride {
		scratch := unpackers.Get().(*packScratch)
		defer unpackers.Put(scratch)
		if err := exc.decode(scratch); err != nil {
			return dst, err
		}
		if uint64(count-exc.count)*uint64(stride)+uint64(len(exc.data)) != uint64(rawLen) {
			return dst, ErrCorrupt
		}
		for k := 0; k < exc.count; k++ {
			if bytes.Equal(exc.value(k), want) {
				dst = append(dst, uint32(exc.index(k)))
			}
		}

		return dst, nil
	}

	// len(want) == stride: scan conforming packed slots if want fits the packed
	// alphabet/template, skipping outlier slots in O(1) amortized via excCur.
	from := len(dst)
	var codeOf [256]uint8
	for i := range codeOf {
		codeOf[i] = 0xFF
	}
	for c, b := range symbols {
		codeOf[b] = uint8(c)
	}
	var few [8]uint64
	needle := few[:]
	if chunks := (bitsPerString + packedChunk - 1) / packedChunk; chunks > len(few) {
		needle = make([]uint64, chunks)
	}
	const chunkMask = 1<<packedChunk - 1
	canMatchPacked := true
	bitAt := 0
	for p := 0; p < stride; p++ {
		base, width := positions[2*p], uint(positions[2*p+1])
		if width == 0 {
			if want[p] != template[p] {
				canMatchPacked = false

				break
			}

			continue
		}
		c := codeOf[want[p]]
		if c == 0xFF || c < base || uint(c-base) >= 1<<width {
			canMatchPacked = false

			break
		}
		v := uint64(c - base)
		chunk, at := bitAt/packedChunk, uint(bitAt%packedChunk)
		needle[chunk] |= v << at & chunkMask
		if at+width > packedChunk {
			needle[chunk+1] |= v >> (packedChunk - at)
		}
		bitAt += int(width)
	}
	if canMatchPacked {
		chunks := (bitsPerString + packedChunk - 1) / packedChunk
		firstMask, lastMask := uint64(chunkMask), uint64(1)<<uint(bitsPerString-packedChunk*(chunks-1))-1
		if chunks == 1 {
			firstMask = lastMask
		}
		whole := 8*len(codes) - 64
		excCur := 0
		nextExc := exc.index(0)
		for i := 0; i < count; i++ {
			if i == nextExc {
				excCur++
				if excCur < exc.count {
					nextExc = exc.index(excCur)
				} else {
					nextExc = count
				}

				continue
			}
			off := i * bitsPerString
			var w uint64
			if off <= whole {
				w = binary.LittleEndian.Uint64(codes[off>>3:]) >> uint(off&7)
			} else {
				w = packedBits(codes, off)
			}
			if w&firstMask != needle[0] {
				continue
			}
			equal := true
			for k := 1; k < chunks && equal; k++ {
				mask := uint64(chunkMask)
				if k == chunks-1 {
					mask = lastMask
				}
				equal = packedBits(codes, off+packedChunk*k)&mask == needle[k]
			}
			if equal {
				dst = append(dst, uint32(i))
			}
		}
	}

	if exc.flags&packedExcHasSameLen == 0 {
		return dst, nil
	}

	scratch := unpackers.Get().(*packScratch)
	defer unpackers.Put(scratch)
	if err := exc.decode(scratch); err != nil {
		return dst[:from], err
	}
	if uint64(count-exc.count)*uint64(stride)+uint64(len(exc.data)) != uint64(rawLen) {
		return dst[:from], ErrCorrupt
	}
	packedEnd := len(dst)
	for k := 0; k < exc.count; k++ {
		if exc.lens[k] == stride && bytes.Equal(exc.value(k), want) {
			dst = append(dst, uint32(exc.index(k)))
		}
	}
	if len(dst) > packedEnd && packedEnd > from {
		slices.Sort(dst[from:])
	}

	return dst, nil
}
