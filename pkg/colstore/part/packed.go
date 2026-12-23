package part

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// A packed section holds byte strings of one length whose bytes, where they
// differ from string to string, come from at most 64 symbols: identifiers,
// hashes, base32 and hexadecimal keys. A differing byte takes the bits that
// the symbols seen at its position need instead of eight, with no entropy
// coding to undo on a read.
//
//	stride     uvarint, the length of every string
//	symbols    count byte, then the alphabet in code order
//	template   stride bytes, the first string
//	positions  per byte position its lowest code and the width in bits of
//	           its codes above that, zero where every string has one byte
//	codes      the codes of every string, low bits first
const (
	maxPackedBits = 6
	// minPackedStrings keeps the fixed cost of a section worth paying.
	minPackedStrings = 16
	// maxPackedSlack is how far the mean width of a symbol may exceed the
	// entropy of the symbols before the general codec is the better choice.
	maxPackedSlack = 0.4
)

// packScratch holds what packing reuses between sections.
type packScratch struct {
	differ           []byte
	lo, hi           []byte
	loWords, hiWords []uint64
	varPos           []int
	width            []uint8
	schedule         []packStep
	steps            []codeStep
	// table holds, for every varying position, the byte of each of its 64
	// possible codes.
	table []byte
	// pairs holds the tables of the steps whose positions share their
	// lowest code, pairOf locates them by that code and width plus one.
	pairs  []pairTable
	pairOf [1 << maxPackedBits][maxPackedBits + 1]int16
	// Scratch buffers for packedExceptions encoding and decoding.
	excIdx  []uint16
	excMark []uint8
	excRaw  []byte
	excZbuf []byte
	excLens []int
	excOffs []int
}

// pairTable holds the two bytes that the codes of two adjacent positions
// spell, by the codes of both, the first lowest; codes of the widest width
// take all of it.
type pairTable [pairCodes]uint16

const pairCodes = 1 << (2 * maxPackedBits)

// packStep reads, from one word of codes, count symbols of one width that
// fill adjacent bytes of a string starting at byte at; first numbers the
// first of them among the varying positions. When the positions share their
// lowest code, pair numbers the table that spells two of them at a time, and
// is -1 otherwise.
type packStep struct {
	first, count int
	width        uint8
	at           int
	pair         int
}

// codeStep packs, into one word, the codes of count varying positions from
// the first on, which take bits bits: when width is set, eight adjacent
// positions from byte at on whose base codes are the bytes of base, and
// otherwise any positions, one at a time.
type codeStep struct {
	first, count, at, bits int
	width                  uint8
	base                   uint64
}

func growBytes(b []byte, n int) []byte {
	if cap(b) < n {
		return make([]byte, n)
	}

	return b[:n]
}

func growWords(b []uint64, n int) []uint64 {
	if cap(b) < n {
		return make([]uint64, n)
	}

	return b[:n]
}

// lessBytes returns, in each of the eight bytes of the result, 0x80 where
// the byte of x is below the byte of y as unsigned numbers and 0 elsewhere.
func lessBytes(x, y uint64) uint64 {
	const high = 0x8080808080808080
	// Bit 7 of each byte of low is set where the low seven bits of x are at
	// least those of y; setting them in x keeps borrows within each byte.
	low := (x | high) - (y &^ high)

	return (^x&y | ^(x^y)&^low) & high
}

// appendSymbols appends payload, strings of length stride laid end to end,
// as a packed section body and reports whether packing suits it.
func appendSymbols(dst, payload []byte, stride int, s *packScratch) ([]byte, bool) {
	if stride <= 0 || len(payload)%stride != 0 || len(payload)/stride < minPackedStrings {
		return dst, false
	}
	count := len(payload) / stride
	first := payload[:stride]
	s.differ = growBytes(s.differ, stride)
	differ := s.differ
	clear(differ)
	for at := stride; at < len(payload); at += stride {
		val := payload[at : at+stride]
		i := 0
		for ; i+8 <= stride; i += 8 {
			d := binary.LittleEndian.Uint64(differ[i:]) | (binary.LittleEndian.Uint64(val[i:]) ^ binary.LittleEndian.Uint64(first[i:]))
			binary.LittleEndian.PutUint64(differ[i:], d)
		}
		for ; i < stride; i++ {
			differ[i] |= val[i] ^ first[i]
		}
	}
	s.varPos = s.varPos[:0]
	for i, d := range differ {
		if d != 0 {
			s.varPos = append(s.varPos, i)
		}
	}
	varPos := s.varPos
	if len(varPos) == 0 {
		return dst, false
	}

	// The alphabet: the bytes of every position are counted in one pass over
	// the payload, four tables taking turns so that equal neighbours do not
	// wait on each other, and those of the positions that hold one byte are
	// taken back out.
	var hists [4][256]uint32
	i := 0
	for ; i+4 <= len(payload); i += 4 {
		b := payload[i : i+4 : i+4]
		hists[0][b[0]]++
		hists[1][b[1]]++
		hists[2][b[2]]++
		hists[3][b[3]]++
	}
	for ; i < len(payload); i++ {
		hists[0][payload[i]]++
	}
	var hist [256]uint32
	for c := range hist {
		hist[c] = hists[0][c] + hists[1][c] + hists[2][c] + hists[3][c]
	}
	for p, d := range differ {
		if d == 0 {
			hist[first[p]] -= uint32(count)
		}
	}
	// Each position's range of bytes, eight positions to a word.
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
	for at := 0; at < len(payload); at += stride {
		val := payload[at : at+stride : at+stride]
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
	for w := range loW {
		binary.LittleEndian.PutUint64(lo[8*w:], loW[w])
		binary.LittleEndian.PutUint64(hi[8*w:], hiW[w])
	}
	var code [256]uint8
	var symbols [1 << maxPackedBits]byte
	n := 0
	entropy, total := 0.0, float64(count*len(varPos))
	for c, seen := range hist {
		if seen == 0 {
			continue
		}
		if n == len(symbols) {
			return dst, false
		}
		code[c], symbols[n] = uint8(n), byte(c)
		n++
		p := float64(seen) / total
		entropy -= p * math.Log2(p)
	}
	bitsPerString := 0
	for _, p := range varPos {
		bitsPerString += bits.Len8(code[hi[p]] - code[lo[p]])
	}
	if float64(bitsPerString)/float64(len(varPos))-entropy > maxPackedSlack {
		return dst, false
	}

	dst = binary.AppendUvarint(dst, uint64(stride))
	dst = append(dst, byte(n))
	dst = append(dst, symbols[:n]...)
	dst = append(dst, first...)
	for p := 0; p < stride; p++ {
		dst = append(dst, code[lo[p]], byte(bits.Len8(code[hi[p]]-code[lo[p]])))
	}
	// lo and differ are reused for each varying position's base code and
	// width, in the order of varPos.
	bases, widths := lo[:len(varPos)], differ[:len(varPos)]
	for k, p := range varPos {
		bases[k], widths[k] = code[lo[p]], byte(bits.Len8(code[hi[p]]-code[lo[p]]))
	}
	s.steps = packSchedule(s.steps[:0], varPos, bases, widths)
	need := (count*bitsPerString+7)/8 + 8
	start := len(dst)
	if cap(dst)-start < need {
		grown := make([]byte, start, start+need)
		copy(grown, dst)
		dst = grown
	}
	out := dst[start : start+need]
	clear(out)
	bitPos := 0
	for at := 0; at < len(payload); at += stride {
		val := payload[at : at+stride : at+stride]
		for _, step := range s.steps {
			var v uint64
			if step.width != 0 {
				b := val[step.at : step.at+8 : step.at+8]
				v = uint64(code[b[0]]) | uint64(code[b[1]])<<8 | uint64(code[b[2]])<<16 | uint64(code[b[3]])<<24 |
					uint64(code[b[4]])<<32 | uint64(code[b[5]])<<40 | uint64(code[b[6]])<<48 | uint64(code[b[7]])<<56
				v = squeeze(v-step.base, uint(step.width))
			} else {
				shift := uint(0)
				for k := step.first; k < step.first+step.count; k++ {
					v |= uint64(code[val[varPos[k]]]-bases[k]) << shift
					shift += uint(widths[k])
				}
			}
			word := out[bitPos>>3:]
			binary.LittleEndian.PutUint64(word, binary.LittleEndian.Uint64(word)|v<<(bitPos&7))
			bitPos += step.bits
		}
	}

	return dst[:start+(bitPos+7)/8], true
}

// packSchedule appends the steps that pack the codes of a string: eight
// adjacent varying positions of one width at a time where there are, and
// the others a few at a time.
func packSchedule(dst []codeStep, varPos []int, bases, widths []byte) []codeStep {
	for k := 0; k < len(varPos); {
		run := 1
		for run < 8 && k+run < len(varPos) && varPos[k+run] == varPos[k]+run && widths[k+run] == widths[k] {
			run++
		}
		if run == 8 {
			step := codeStep{first: k, count: 8, width: widths[k], at: varPos[k], bits: 8 * int(widths[k])}
			for j := range 8 {
				step.base |= uint64(bases[k+j]) << (8 * j)
			}
			dst = append(dst, step)
			k += 8

			continue
		}
		step := codeStep{first: k}
		for k < len(varPos) && step.bits+int(widths[k]) <= 57 && (k == step.first || !startsEight(varPos, widths, k)) {
			step.bits += int(widths[k])
			k++
		}
		step.count = k - step.first
		dst = append(dst, step)
	}

	return dst
}

// startsEight reports whether eight adjacent varying positions of one width
// begin at the k-th.
func startsEight(varPos []int, widths []byte, k int) bool {
	if k+8 > len(varPos) {
		return false
	}
	for j := 1; j < 8; j++ {
		if varPos[k+j] != varPos[k]+j || widths[k+j] != widths[k] {
			return false
		}
	}

	return true
}

// squeeze packs the eight bytes of v, each below 1<<width, into the low
// 8*width bits of the result, the lowest byte lowest.
func squeeze(v uint64, width uint) uint64 {
	v = v&0x00FF00FF00FF00FF | (v>>8&0x00FF00FF00FF00FF)<<width
	v = v&0x0000FFFF0000FFFF | (v>>16&0x0000FFFF0000FFFF)<<(2*width)

	return v&0x00000000FFFFFFFF | (v>>32)<<(4*width)
}

// readSymbols appends the strings of a packed section body, rawLen bytes in
// all.
func readSymbols(dst, src []byte, rawLen int, s *packScratch) ([]byte, error) {
	var r packedReader
	excTrailer, err := r.openEx(src, rawLen, s)
	if err != nil {
		return dst, err
	}
	if excTrailer != nil {
		return readSymbolsWithExceptions(dst, &r, excTrailer, rawLen, s)
	}
	start := len(dst)
	if cap(dst)-start < rawLen {
		grown := make([]byte, start, start+rawLen)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:start+rawLen]
	r.put(dst[start:], 0, r.count)

	return dst, nil
}

// packedReader writes the strings of a packed section body from where the
// body lies, any run of them at a time. The codes of string i begin lead bits
// into slot i of slot bits, which in a section body is the bits of a string.
type packedReader struct {
	stride, count, bitsPerString int
	slot, lead                   int
	template, codes              []byte
	schedule                     []packStep
	table                        []byte
	pairs                        []pairTable
	// varies is set when every byte of a string has codes, and the template
	// holds none of them; uniform, when they also have one width and one
	// lowest code, is the pair table that spells them all, and -1 otherwise.
	varies  bool
	uniform int
	// runs is set when the uniform codes are of four bits and their sixteen
	// bytes are at most two runs of consecutive bytes, as hexadecimal
	// digits are: the first byte of the first run in every byte of first,
	// codes from split on in the second run, which begins gap higher.
	runs       bool
	first, gap uint64
	split      uint64
}

// open readies r for a packed section body of rawLen bytes (without exception
// trailer), whose tables it keeps in s.
func (r *packedReader) open(src []byte, rawLen int, s *packScratch) error {
	excTrailer, err := r.openEx(src, rawLen, s)
	if err != nil {
		return err
	}
	if excTrailer != nil {
		return ErrCorrupt
	}

	return nil
}

// openEx readies r for a packed section body of rawLen bytes, with or without
// a packedExceptions trailer, returning the raw trailer slice (or nil).
func (r *packedReader) openEx(src []byte, rawLen int, s *packScratch) ([]byte, error) {
	codes, hasExc, err := r.readHeadEx(src, s)
	if err != nil {
		return nil, err
	}
	if !hasExc {
		if r.stride > rawLen || rawLen%r.stride != 0 {
			return nil, ErrCorrupt
		}
		count := rawLen / r.stride
		if need := (uint64(count)*uint64(r.bitsPerString) + 7) / 8; r.bitsPerString == 0 || uint64(len(codes)) < need {
			return nil, ErrCorrupt
		}
		r.count, r.codes = count, codes

		return nil, nil
	}
	slotCount, m := binary.Uvarint(codes)
	if m <= 0 || slotCount == 0 || slotCount > maxPackedSlots {
		return nil, ErrCorrupt
	}
	codes = codes[m:]
	need := (slotCount*uint64(r.bitsPerString) + 7) / 8
	if r.bitsPerString == 0 || uint64(len(codes)) < need {
		return nil, ErrCorrupt
	}
	r.count, r.codes = int(slotCount), codes[:need]

	return codes[need:], nil
}

// decodePackedRows uses the bit offset of each selected identifier to
// avoid spelling the other identifiers in its column.
// pickedDictionaryRows unpacks only the entries named by the selected row codes.
// Both halves of the column are checksummed before any value is returned.
func (b *Block) pickedDictionaryRows(ref *ColumnRef, rows []uint32, dst *vec.Column) (bool, error) {
	whole, err := b.span(ref.off, ref.length)
	if err != nil {
		return false, err
	}
	dict, ok := skipInlinePresence(ref, whole[:ref.head])
	if !ok {
		return false, ErrCorrupt
	}
	size, n := binary.Uvarint(dict)
	if n <= 0 || size < 2 || size > maxDictSize {
		return false, ErrCorrupt
	}
	body, rest, rawLen, ok := packedSection(dict[n:], int(size))
	if !ok {
		return false, nil
	}
	if ref.flags&flagCounts != 0 {
		rest, ok = skipCounts(rest, int(size))
	}
	if !ok || len(rest) != 0 {
		return false, ErrCorrupt
	}
	if b.data != nil {
		if !b.checked(ref, whole) {
			return false, ErrCorrupt
		}
	} else {
		whole, err = b.chunk(ref)
		if err != nil {
			return false, err
		}
		dict, _ = skipInlinePresence(ref, whole[:ref.head])
		_, dn := binary.Uvarint(dict)
		body, _, rawLen, ok = packedSection(dict[dn:], int(size))
		if !ok {
			return false, ErrCorrupt
		}
	}
	codeData := whole[ref.head:]
	if len(codeData) == 0 {
		return false, ErrCorrupt
	}
	width := uint(bits.Len64(size - 1))
	if codeData[0] > codesRuns || codeData[0] == codesPacked && len(codeData)-1 != packedSize(ref.Count, width) {
		return false, ErrCorrupt
	}
	b.d.codes16 = grow(b.d.codes16, ref.Count)
	if !readCodes(b.d.codes16, codeData[1:], codeData[0], width, int(size), unpack16) {
		return false, ErrCorrupt
	}
	return true, b.decodePackedRows(ref, rows, dst, body, rawLen, int(size), b.d.codes16, nil)
}

// decodePackedRows spells the strings of the rows listed from a packed
// section body of rawLen bytes: the entries values in order or, when codes
// are given, the entries of a dictionary, of which the section may leave out
// the first, which is then empty.
func (b *Block) decodePackedRows(ref *ColumnRef, rows []uint32, dst *vec.Column, body []byte, rawLen, entries int, codes []uint16, lengths []byte) error {
	if b.data != nil {
		if !b.checked(ref, b.data[ref.off:ref.off+ref.length]) {
			return ErrCorrupt
		}
	} else {
		whole, err := b.chunk(ref)
		if err != nil {
			return err
		}
		// Refresh body if RangeInvalidator re-pinned the chunk.
		if codes == nil {
			chunk, ok := skipInlinePresence(ref, whole)
			if !ok {
				return ErrCorrupt
			}
			lengths = chunk
			b2, _, rl2, ok := packedSection(chunk, entries)
			if !ok {
				return ErrCorrupt
			}
			body, rawLen = b2, rl2
		}
	}
	if err := b.DecodePresence(ref, dst); err != nil {
		return err
	}
	scratch := unpackers.Get().(*packScratch)
	defer unpackers.Put(scratch)
	var r packedReader
	excTrailer, err := r.openEx(body, rawLen, scratch)
	if err != nil {
		return err
	}
	var exc packedExcTable
	hasExc := excTrailer != nil
	if hasExc {
		if err := exc.parse(excTrailer, r.count); err != nil {
			return err
		}
	}
	empty := entries - r.count
	if empty < 0 || (codes != nil && empty > 1) {
		return ErrCorrupt
	}
	var lens []int64
	if codes == nil && empty > 0 {
		lens, _, err = readInts(b.d.ints, lengths, entries, b.d)
		if err != nil {
			return err
		}
		b.d.ints = lens
	}
	stride := r.stride
	scanAt, packedIdx := 0, 0
	var decErr error
	b.selectedStrings(rows, dst, func(data []byte, i int) []byte {
		if decErr != nil {
			return data
		}
		var slot int
		switch {
		case codes != nil:
			slot = int(codes[i]) - empty
			if slot < 0 {
				return data
			}
		case lens != nil:
			for ; scanAt < i; scanAt++ {
				if lens[scanAt] != 0 {
					packedIdx++
				}
			}
			scanAt = i + 1
			if lens[i] == 0 {
				return data
			}
			slot = packedIdx
			packedIdx++
		default:
			slot = i
		}
		if slot < 0 || slot >= r.count {
			decErr = ErrCorrupt

			return data
		}
		if hasExc {
			if k, isExc := exc.findSlot(slot); isExc {
				if !exc.decoded {
					if err := exc.decode(scratch); err != nil {
						decErr = err

						return data
					}
					if uint64(r.count-exc.count)*uint64(stride)+uint64(len(exc.data)) != uint64(rawLen) {
						decErr = ErrCorrupt

						return data
					}
				}

				return append(data, exc.value(k)...)
			}
		}
		off := len(data)
		data = slices.Grow(data, stride)[:off+stride]
		r.put(data[off:], slot, slot+1)
		return data
	})
	return decErr
}

// DecodePackedCodes reads the presence and codes of a non-paged encDict string
// column whose dictionary is stored as blobPacked, without unpacking the
// dictionary entries. It returns (entries, true, nil) when ref is stored that
// way, or (0, false, nil) otherwise.
func (b *Block) DecodePackedCodes(ref *ColumnRef, dst *vec.Column) (int, bool, error) {
	if ref.bad {
		return 0, false, ErrCorrupt
	}
	if ref.Kind != vec.KindString || ref.enc != encDict || ref.flags&flagPaged != 0 {
		return 0, false, nil
	}
	whole, err := b.span(ref.off, ref.length)
	if err != nil {
		return 0, false, err
	}
	dict, ok := skipInlinePresence(ref, whole[:ref.head])
	if !ok {
		return 0, false, ErrCorrupt
	}
	size, n := binary.Uvarint(dict)
	if n <= 0 || size < 2 || size > maxDictSize {
		return 0, false, ErrCorrupt
	}
	_, rest, _, ok := packedSection(dict[n:], int(size))
	if !ok {
		return 0, false, nil
	}
	if ref.flags&flagCounts != 0 {
		rest, ok = skipCounts(rest, int(size))
	}
	if !ok || len(rest) != 0 {
		return 0, true, ErrCorrupt
	}
	if b.data != nil {
		if !b.checked(ref, whole) {
			return 0, true, ErrCorrupt
		}
	} else {
		whole, err = b.chunk(ref)
		if err != nil {
			return 0, true, err
		}
	}
	dst.Kind, dst.Rows, dst.Layout, dst.Valid = ref.Kind, b.Rows, vec.Dict, nil
	dst.Data, dst.Offsets, dst.Codes8, dst.Codes16 = dst.Data[:0], dst.Offsets[:0], dst.Codes8[:0], dst.Codes16[:0]
	sparse := ref.flags&flagSparse != 0
	if sparse {
		if _, err := b.readColPresence(ref, whole, ref.Count, dst); err != nil {
			return 0, true, err
		}
	}

	return int(size), true, b.readDictCodes(whole[ref.head:], size, ref.Count, sparse, b.Rows, dst)
}

// PackedTextOf fills dst densely with the strings of ids from a blobPacked
// string column (encFlat or encDict) without unpacking unselected values.
// For encFlat, ids must be strictly ascending row indices that hold a value;
// for encDict, ids must be strictly ascending dictionary entry indices. It
// reports false when ref is not stored as a packed section.
func (b *Block) PackedTextOf(ref *ColumnRef, ids []uint32, dst *vec.Column) (bool, error) {
	if ref.bad {
		return false, ErrCorrupt
	}
	if ref.Kind != vec.KindString || (ref.enc != encFlat && ref.enc != encDict) || ref.flags&flagPaged != 0 {
		return false, nil
	}
	whole, err := b.span(ref.off, ref.length)
	if err != nil {
		return false, err
	}
	chunk, ok := skipInlinePresence(ref, whole)
	texts := ref.Count
	if ok && ref.enc == encDict {
		entries, n := binary.Uvarint(chunk)
		if n <= 0 || entries < 2 || entries > maxDictSize {
			return false, ErrCorrupt
		}
		chunk, texts = chunk[n:], int(entries)
	}
	lengths := chunk
	if ok {
		chunk, ok = skipInts(chunk, texts)
	}
	head, n := binary.Uvarint(chunk)
	if !ok || n <= 0 || head&3 != blobPacked {
		return false, nil
	}
	size := head >> 2
	rawLen, m := binary.Uvarint(chunk[n:])
	if m <= 0 || size > uint64(len(chunk)-n-m) || rawLen > maxSectionSize {
		return true, ErrCorrupt
	}
	b.ahead(ref)
	if b.data != nil {
		if !b.checked(ref, whole) {
			return true, ErrCorrupt
		}
	} else {
		whole, err = b.chunk(ref)
		if err != nil {
			return true, err
		}
		chunk, ok = skipInlinePresence(ref, whole)
		if ok && ref.enc == encDict {
			_, dn := binary.Uvarint(chunk)
			chunk = chunk[dn:]
		}
		lengths = chunk
		if ok {
			chunk, ok = skipInts(chunk, texts)
		}
		if !ok {
			return true, ErrCorrupt
		}
	}
	body := chunk[n+m : n+m+int(size)]
	scratch := unpackers.Get().(*packScratch)
	defer unpackers.Put(scratch)
	var r packedReader
	excTrailer, err := r.openEx(body, int(rawLen), scratch)
	if err != nil {
		return true, err
	}
	var exc packedExcTable
	hasExc := excTrailer != nil
	if hasExc {
		if err := exc.parse(excTrailer, r.count); err != nil {
			return true, err
		}
	}
	empty := texts - r.count
	if empty < 0 || (ref.enc == encDict && empty > 1) {
		return true, ErrCorrupt
	}
	dst.Kind, dst.Rows, dst.Layout, dst.Valid = ref.Kind, len(ids), vec.Flat, nil
	dst.Data = dst.Data[:0]
	dst.Offsets = append(dst.Offsets[:0], 0)
	if len(ids) == 0 {
		return true, nil
	}
	stride := r.stride
	appendSlot := func(slot int) error {
		if hasExc {
			if k, isExc := exc.findSlot(slot); isExc {
				if !exc.decoded {
					if err := exc.decode(scratch); err != nil {
						return err
					}
					if uint64(r.count-exc.count)*uint64(stride)+uint64(len(exc.data)) != rawLen {
						return ErrCorrupt
					}
				}
				dst.Data = append(dst.Data, exc.value(k)...)

				return nil
			}
		}
		off := len(dst.Data)
		dst.Data = slices.Grow(dst.Data, stride)[:off+stride]
		r.put(dst.Data[off:], slot, slot+1)

		return nil
	}
	if ref.enc == encDict {
		if need := len(ids) * stride; cap(dst.Data) < need {
			dst.Data = make([]byte, 0, need)
		}
		for k, id := range ids {
			if (k > 0 && id <= ids[k-1]) || int(id) >= texts {
				return true, ErrCorrupt
			}
			idx := int(id) - empty
			if idx >= 0 {
				if err := appendSlot(idx); err != nil {
					return true, err
				}
			}
			dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))
		}

		return true, nil
	}
	var valid vec.Bitmap
	if ref.flags&flagSparse != 0 {
		if err := b.DecodePresence(ref, &b.present); err != nil {
			return true, err
		}
		valid = b.present.Valid
	}
	if empty == 0 {
		if need := len(ids) * stride; cap(dst.Data) < need {
			dst.Data = make([]byte, 0, need)
		}
		if !hasExc {
			dst.Offsets = grow(dst.Offsets, len(ids)+1)
			dst.Offsets[0] = 0
			data := dst.Data[:len(ids)*stride]
			v, prevRow := 0, 0
			for k, id := range ids {
				if (k > 0 && id <= ids[k-1]) || int(id) >= b.Rows {
					return true, ErrCorrupt
				}
				valIdx := int(id)
				if valid != nil {
					v += bitsBetween(valid, prevRow, valIdx)
					prevRow = valIdx
					valIdx = v
				}
				if valIdx >= r.count {
					return true, ErrCorrupt
				}
				off := k * stride
				r.put(data[off:], valIdx, valIdx+1)
				dst.Offsets[k+1] = uint32(off + stride)
			}
			dst.Data = data

			return true, nil
		}
		v, prevRow := 0, 0
		for k, id := range ids {
			if (k > 0 && id <= ids[k-1]) || int(id) >= b.Rows {
				return true, ErrCorrupt
			}
			valIdx := int(id)
			if valid != nil {
				v += bitsBetween(valid, prevRow, valIdx)
				prevRow = valIdx
				valIdx = v
			}
			if valIdx >= r.count {
				return true, ErrCorrupt
			}
			if err := appendSlot(valIdx); err != nil {
				return true, err
			}
			dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))
		}

		return true, nil
	}
	lens, _, err := readInts(b.d.ints, lengths, texts, b.d)
	b.d.ints = lens
	if err != nil {
		return true, err
	}
	if need := len(ids) * stride; cap(dst.Data) < need {
		dst.Data = make([]byte, 0, need)
	}
	v, prevRow := 0, 0
	scanAt, packedIdx := 0, 0
	for k, id := range ids {
		if (k > 0 && id <= ids[k-1]) || int(id) >= b.Rows {
			return true, ErrCorrupt
		}
		valIdx := int(id)
		if valid != nil {
			v += bitsBetween(valid, prevRow, valIdx)
			prevRow = valIdx
			valIdx = v
		}
		if valIdx >= len(lens) {
			return true, ErrCorrupt
		}
		for ; scanAt < valIdx; scanAt++ {
			if lens[scanAt] != 0 {
				packedIdx++
			}
		}
		if lens[valIdx] != 0 {
			if packedIdx >= r.count {
				return true, ErrCorrupt
			}
			if err := appendSlot(packedIdx); err != nil {
				return true, err
			}
			packedIdx++
		}
		scanAt = valIdx + 1
		dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))
	}

	return true, nil
}

// readHead readies r for strings laid out as the head of a packed section
// body at the start of src tells, keeping its tables in s, and returns the
// bytes after the head. It rejects packedExceptions headers.
func (r *packedReader) readHead(src []byte, s *packScratch) ([]byte, error) {
	codes, hasExc, err := r.readHeadEx(src, s)
	if err != nil || hasExc {
		return nil, ErrCorrupt
	}

	return codes, nil
}

// readHeadEx is readHead allowing the packedExceptions bit (0x80) in the
// symbol count byte and reporting whether it was set.
func (r *packedReader) readHeadEx(src []byte, s *packScratch) ([]byte, bool, error) {
	stride64, used := binary.Uvarint(src)
	if used <= 0 || stride64 == 0 || stride64 > uint64(len(src)) || len(src)-used < 1 {
		return nil, false, ErrCorrupt
	}
	stride := int(stride64)
	symByte := src[used]
	hasExc := symByte&packedExceptions != 0
	n := int(symByte &^ packedExceptions)
	src = src[used+1:]
	if n < 1 || n > 1<<maxPackedBits || len(src) < n+3*stride {
		return nil, false, ErrCorrupt
	}
	var symbols [2 << maxPackedBits]byte
	copy(symbols[:], src[:n])
	template, positions, codes := src[n:n+stride], src[n+stride:n+3*stride], src[n+3*stride:]
	s.varPos, s.width, s.table = s.varPos[:0], s.width[:0], s.table[:0]
	bitsPerString := 0
	for p := 0; p < stride; p++ {
		base, width := positions[2*p], positions[2*p+1]
		if width == 0 {
			continue
		}
		// A code is a base below 64 plus up to 6 bits, inside symbols.
		if width > maxPackedBits || base >= 1<<maxPackedBits {
			return nil, false, ErrCorrupt
		}
		s.varPos = append(s.varPos, p)
		s.width = append(s.width, width)
		s.table = append(s.table, symbols[base:int(base)+1<<maxPackedBits]...)
		bitsPerString += int(width)
	}
	varPos, widths := s.varPos, s.width
	// One word of codes yields at least 57 bits wherever it starts. A step
	// ends where the width changes or the bytes stop being adjacent, so
	// that the steps of a key's body all take the fast path below.
	s.schedule, s.pairs = s.schedule[:0], s.pairs[:0]
	clear(s.pairOf[:])
	for k := 0; k < len(varPos); {
		step, used := packStep{first: k, width: widths[k], at: varPos[k]}, 0
		for k < len(varPos) && used+int(widths[k]) <= 57 &&
			widths[k] == step.width && varPos[k] == step.at+k-step.first {
			used += int(widths[k])
			k++
		}
		step.count = k - step.first
		step.pair = s.pairTable(&step, positions, &symbols)
		s.schedule = append(s.schedule, step)
	}
	*r = packedReader{
		stride: stride, bitsPerString: bitsPerString, slot: bitsPerString,
		template: template, schedule: s.schedule, table: s.table, pairs: s.pairs,
		varies: len(varPos) == stride, uniform: -1,
	}
	// A string of which every byte varies has a step.
	if r.varies && s.schedule[0].pair >= 0 {
		first := s.schedule[0]
		r.uniform = first.pair
		for _, step := range s.schedule {
			if step.pair != first.pair || step.width != first.width {
				r.uniform = -1
			}
		}
		if r.uniform >= 0 && first.width == 4 {
			r.runsOf(symbols[positions[2*varPos[0]]:])
		}
	}

	return codes, hasExc, nil
}

// pairTable returns the number of the table that spells two positions of
// step at a time, building it the first time a section asks for it, or -1
// when the positions of step do not all have one lowest code. Spelling two
// bytes a lookup and eight a store, a step at a time over the strings, reads
// base32 identifiers behind a constant prefix at 3.7 GB/s on one core,
// against 2.3 GB/s for a lookup a byte and a string at a time.
func (s *packScratch) pairTable(step *packStep, positions []byte, symbols *[2 << maxPackedBits]byte) int {
	base := positions[2*s.varPos[step.first]]
	for k := step.first + 1; k < step.first+step.count; k++ {
		if positions[2*s.varPos[k]] != base {
			return -1
		}
	}
	at := &s.pairOf[base][step.width]
	if *at == 0 {
		s.pairs = append(s.pairs, pairTable{})
		t, width := &s.pairs[len(s.pairs)-1], uint(step.width)
		for i := range 1 << (2 * width) {
			t[i] = uint16(symbols[int(base)+i&(1<<width-1)]) | uint16(symbols[int(base)+i>>width])<<8
		}
		*at = int16(len(s.pairs))
	}

	return int(*at) - 1
}

// putBit writes one packed string whose slot begins at bitOff within r.codes
// into out[:r.stride].
func (r *packedReader) putBit(out []byte, bitOff int) {
	out = out[:r.stride]
	if !r.varies {
		copy(out, r.template)
	}
	start := uint64(bitOff) + uint64(r.lead)
	for _, step := range r.schedule {
		width, mask := uint(step.width), uint64(1)<<step.width-1
		w := r.word(start)
		start += uint64(step.count) * uint64(width)
		run := out[step.at : step.at+step.count]
		tab := r.table[step.first<<maxPackedBits : (step.first+step.count)<<maxPackedBits]
		for j := range run {
			run[j] = tab[j<<maxPackedBits|int(w&mask)]
			w >>= width
		}
	}
}

// put writes the strings from from to to, below count, one after another
// into out. It reads one step of every string before the next step, so that
// what a step needs is set up once.
func (r *packedReader) put(out []byte, from, to int) {
	stride, n := r.stride, to-from
	out = out[:n*stride]
	if r.uniform >= 0 && r.lead == 0 && r.slot == r.bitsPerString {
		r.putUniform(out, from*stride)

		return
	}
	if !r.varies {
		for i := 0; i < n; i++ {
			copy(out[i*stride:(i+1)*stride], r.template)
		}
	}
	// A slot is its lead bits and then the bits of a string, whose steps
	// take them in order.
	slot := uint64(r.slot)
	start := uint64(from)*slot + uint64(r.lead)
	for _, step := range r.schedule {
		width, mask := uint(step.width), uint64(1)<<step.width-1
		at, count, bitPos := step.at, step.count, start
		start += uint64(count) * uint64(width)
		if step.pair < 0 {
			tab := r.table[step.first<<maxPackedBits : (step.first+count)<<maxPackedBits]
			for i := 0; i < n; i++ {
				w := r.word(bitPos)
				bitPos += slot
				run := out[i*stride+at : i*stride+at+count]
				for j := range run {
					run[j] = tab[j<<maxPackedBits|int(w&mask)]
					w >>= width
				}
			}

			continue
		}
		// The index is masked to the table's size, which lets the compiler
		// drop its bounds check.
		pt, pw := &r.pairs[step.pair], 2*width
		pm := uint64(1)<<pw - 1
		for i := 0; i < n; i++ {
			w := r.word(bitPos)
			bitPos += slot
			run := out[i*stride+at : i*stride+at+count]
			j := 0
			for ; j+8 <= len(run); j += 8 {
				binary.LittleEndian.PutUint64(run[j:], spellPairs(pt, w, pw, pm))
				w >>= 4 * pw
			}
			for ; j+2 <= len(run); j += 2 {
				binary.LittleEndian.PutUint16(run[j:], pt[w&pm&(pairCodes-1)])
				w >>= pw
			}
			if j < len(run) {
				run[j] = byte(pt[w&mask&(pairCodes-1)])
			}
		}
	}
}

// runsOf sets runs when the sixteen bytes of sym are at most two runs of
// consecutive bytes.
func (r *packedReader) runsOf(sym []byte) {
	split := 1
	for split < 16 && sym[split] == sym[0]+byte(split) {
		split++
	}
	for c := split; c < 16; c++ {
		if sym[c] != sym[split]+byte(c-split) {
			return
		}
	}
	const ones = 0x0101010101010101
	r.runs, r.first, r.split = true, uint64(sym[0])*ones, uint64(0x80-split)*ones
	if split < 16 {
		r.gap = uint64(sym[split] - sym[0] - byte(split))
	}
}

// spellRuns returns the eight bytes that eight codes of four bits, the
// first lowest, spell in a reader whose runs is set, of which low, split and
// gap are first, split and gap: each code goes to a byte of its own and
// becomes the byte of its run, with no table to read.
func spellRuns(codes uint32, low, split, gap uint64) uint64 {
	v := uint64(codes)
	v = (v | v<<16) & 0x0000FFFF0000FFFF
	v = (v | v<<8) & 0x00FF00FF00FF00FF
	v = (v | v<<4) & 0x0F0F0F0F0F0F0F0F
	// The high bit of a byte is set where its code is in the second run.
	second := (v + split) & 0x8080808080808080 >> 7

	return v + low + second*gap
}

// spellPairs returns the eight bytes that the codes of eight positions in
// the low bits of w spell, two of width pw/2 at a time; pm masks pw bits.
// The index is masked to the table's size as well, which lets the compiler
// drop its bounds checks.
func spellPairs(pt *pairTable, w uint64, pw uint, pm uint64) uint64 {
	return uint64(pt[w&pm&(pairCodes-1)]) | uint64(pt[w>>pw&pm&(pairCodes-1)])<<16 |
		uint64(pt[w>>(2*pw)&pm&(pairCodes-1)])<<32 | uint64(pt[w>>(3*pw)&pm&(pairCodes-1)])<<48
}

// putUniform writes into out the bytes from the first on of strings whose
// bytes all take codes of one width and one lowest code. The codes of the
// strings then follow one another, and every eight bytes from a multiple of
// eight on take as many bytes of codes as a code has bits: a word of codes
// spells them in four lookups and one store, or, for codes of four bits in
// two runs of bytes, sixteen of them with no lookup. On one core it spells
// random 32-digit hexadecimal identifiers at 9.5 GB/s, against 1.9 GB/s
// for a lookup a byte.
func (r *packedReader) putUniform(out []byte, first int) {
	pt := &r.pairs[r.uniform]
	width := uint(r.schedule[0].width)
	pw, mask := 2*width, uint64(1)<<width-1
	pm := uint64(1)<<pw - 1
	k := 0
	for ; k < len(out) && (first+k)&7 != 0; k++ {
		out[k] = byte(pt[r.word(uint64(first+k)*uint64(width))&mask&(pairCodes-1)])
	}
	// The loops walk slices, which spares the bounds checks of indexes.
	if at := (first + k) / 8 * int(width); at < len(r.codes) {
		src, dst := r.codes[at:], out[k:]
		switch {
		case r.runs:
			low, split, gap := r.first, r.split, r.gap
			for len(src) >= 8 && len(dst) >= 16 {
				w := binary.LittleEndian.Uint64(src)
				binary.LittleEndian.PutUint64(dst, spellRuns(uint32(w), low, split, gap))
				binary.LittleEndian.PutUint64(dst[8:], spellRuns(uint32(w>>32), low, split, gap))
				src, dst = src[8:], dst[16:]
			}
		case width <= 4:
			// Sixteen codes fill at most the 64 bits of a word.
			for len(src) >= 8 && len(dst) >= 16 {
				w := binary.LittleEndian.Uint64(src)
				binary.LittleEndian.PutUint64(dst, spellPairs(pt, w, pw, pm))
				binary.LittleEndian.PutUint64(dst[8:], spellPairs(pt, w>>(4*pw), pw, pm))
				src, dst = src[2*width:], dst[16:]
			}
		}
		for len(src) >= 8 && len(dst) >= 8 {
			binary.LittleEndian.PutUint64(dst, spellPairs(pt, binary.LittleEndian.Uint64(src), pw, pm))
			src, dst = src[width:], dst[8:]
		}
		k = len(out) - len(dst)
	}
	for ; k < len(out); k++ {
		out[k] = byte(pt[r.word(uint64(first+k)*uint64(width))&mask&(pairCodes-1)])
	}
}

// word returns the codes from bit bitPos on, at least 57 of them.
func (r *packedReader) word(bitPos uint64) uint64 {
	if at := int(bitPos >> 3); at+8 <= len(r.codes) {
		return binary.LittleEndian.Uint64(r.codes[at:]) >> (bitPos & 7)
	}

	return r.lastWord(bitPos)
}

// lastWord is word for the last bytes of the codes, read from a copy padded
// with zeros.
func (r *packedReader) lastWord(bitPos uint64) uint64 {
	var tail [8]byte
	copy(tail[:], r.codes[min(int(bitPos>>3), len(r.codes)):])

	return binary.LittleEndian.Uint64(tail[:]) >> (bitPos & 7)
}

// packedChunk is the number of code bits compared at once: a word read at
// any byte holds that many whichever bit it starts at.
const packedChunk = 56

// findPacked appends to dst the numbers of the strings of a packed section
// body of rawLen bytes that equal want, comparing the codes as they are
// stored instead of unpacking the strings.
func findPacked(dst []uint32, src []byte, rawLen int, want []byte) ([]uint32, error) {
	stride64, used := binary.Uvarint(src)
	if used <= 0 || stride64 == 0 || stride64 > uint64(len(src)) || len(src)-used < 1 {
		return dst, ErrCorrupt
	}
	if src[used]&packedExceptions != 0 {
		return findPackedWithExceptions(dst, src, rawLen, want)
	}
	if stride64 > uint64(rawLen) || uint64(rawLen)%stride64 != 0 {
		return dst, ErrCorrupt
	}
	stride, count := int(stride64), rawLen/int(stride64)
	n := int(src[used])
	src = src[used+1:]
	if n < 1 || n > 1<<maxPackedBits || len(src) < n+3*stride {
		return dst, ErrCorrupt
	}
	symbols, template, positions, codes := src[:n], src[n:n+stride], src[n+stride:n+3*stride], src[n+3*stride:]
	if len(want) != stride {
		return dst, nil
	}
	var codeOf [256]uint8
	for i := range codeOf {
		codeOf[i] = 0xFF
	}
	for c, b := range symbols {
		codeOf[b] = uint8(c)
	}
	// The codes of want, in chunks as they are compared.
	var few [8]uint64
	needle := few[:]
	if chunks := (maxPackedBits*stride + packedChunk - 1) / packedChunk; chunks > len(few) {
		needle = make([]uint64, chunks)
	}
	const chunkMask = 1<<packedChunk - 1
	bitsPerString := 0
	for p := 0; p < stride; p++ {
		base, width := positions[2*p], uint(positions[2*p+1])
		if width == 0 {
			// A position where every string has the byte of the first.
			if want[p] != template[p] {
				return dst, nil
			}

			continue
		}
		if width > maxPackedBits || base >= 1<<maxPackedBits {
			return dst, ErrCorrupt
		}
		c := codeOf[want[p]]
		if c == 0xFF || c < base || uint(c-base) >= 1<<width {
			return dst, nil
		}
		v := uint64(c - base)
		chunk, at := bitsPerString/packedChunk, uint(bitsPerString%packedChunk)
		needle[chunk] |= v << at & chunkMask
		if at+width > packedChunk {
			needle[chunk+1] |= v >> (packedChunk - at)
		}
		bitsPerString += int(width)
	}
	if need := (uint64(count)*uint64(bitsPerString) + 7) / 8; bitsPerString == 0 || uint64(len(codes)) < need {
		return dst, ErrCorrupt
	}
	chunks := (bitsPerString + packedChunk - 1) / packedChunk
	firstMask, lastMask := uint64(chunkMask), uint64(1)<<uint(bitsPerString-packedChunk*(chunks-1))-1
	if chunks == 1 {
		firstMask = lastMask
	}
	// A word read whole lies inside codes up to this bit.
	whole := 8*len(codes) - 64
	for i := 0; i < count; i++ {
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

	return dst, nil
}

// findWithEmpty is findPacked for values whose lengths are lens, of which
// the packed section body of rawLen bytes holds those that are not empty: it
// appends to dst the numbers of the values that equal want.
func findWithEmpty(dst []uint32, lens []int64, body []byte, rawLen int, want []byte) ([]uint32, error) {
	if len(want) == 0 {
		for i, n := range lens {
			if n == 0 {
				dst = append(dst, uint32(i))
			}
		}

		return dst, nil
	}
	from := len(dst)
	dst, err := findPacked(dst, body, rawLen, want)
	if err != nil {
		return dst, err
	}
	// The strings found are numbered among the values that are not empty,
	// in order, and each becomes the number of its value in place.
	at, held := from, uint32(0)
	for i := 0; i < len(lens) && at < len(dst); i++ {
		if lens[i] == 0 {
			continue
		}
		if held == dst[at] {
			dst[at] = uint32(i)
			at++
		}
		held++
	}
	if at != len(dst) {
		return dst[:from], ErrCorrupt
	}

	return dst, nil
}

// packedBits returns the bits of codes from bit off on, at least
// packedChunk of them where codes has that many left.
func packedBits(codes []byte, off int) uint64 {
	at := off >> 3
	if at+8 <= len(codes) {
		return binary.LittleEndian.Uint64(codes[at:]) >> uint(off&7)
	}
	var tail [8]byte
	if at < len(codes) {
		copy(tail[:], codes[at:])
	}

	return binary.LittleEndian.Uint64(tail[:]) >> uint(off&7)
}
